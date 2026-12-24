/*
 * Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 *
 * This program is free software: you can use, redistribute, and/or modify
 * it under the terms of the GNU Affero General Public License, version 3
 * or later ("AGPL"), as published by the Free Software Foundation.
 *
 * This program is distributed in the hope that it will be useful, but WITHOUT
 * ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
 * FITNESS FOR A PARTICULAR PURPOSE.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program. If not, see <http://www.gnu.org/licenses/>.
 */

#include "blockHandoff.h"
#include "filter.h"
#include "function.h"
#include "nodes.h"
#include "os.h"
#include "querynodes.h"
#include "tfill.h"
#include "tname.h"

#include "executorInt.h"
#include "index.h"
#include "operator.h"
#include "query.h"
#include "querytask.h"
#include "tcompare.h"
#include "tdatablock.h"
#include "tglobal.h"
#include "thash.h"
#include "ttypes.h"

typedef struct {
  bool    hasAgg;
  int32_t numOfRows;
  int32_t startOffset;
} SFunctionCtxStatus;

typedef struct SAggOperatorInfo {
  SOptrBasicInfo   binfo;
  SAggSupporter    aggSup;
  STableQueryInfo* current;
  uint64_t         groupId;
  SGroupResInfo    groupResInfo;
  SExprSupp        scalarExprSup;
  bool             groupKeyOptimized;
  bool             hasGroupKeys;
  bool             partialAgg;
  bool             hasValidBlock;
  SSDataBlock*     pNewGroupBlock;
  SSDataBlock*     pMergedRes;
  bool             hasPendingResult;
  bool             hasCountFunc;
  SOperatorInfo*   pOperator;
  bool             cleanGroupResInfo;
} SAggOperatorInfo;

static void destroyAggOperatorInfo(void* param);
static void cleanupAggregateRowState(void* param);
static int32_t setExecutionContext(SOperatorInfo* pOperator, int32_t numOfOutput, uint64_t groupId);

static int32_t createDataBlockForEmptyInput(SOperatorInfo* pOperator, SSDataBlock** ppBlock);
static void    destroyDataBlockForEmptyInput(bool blockAllocated, SSDataBlock** ppBlock);

static int32_t doAggregateImpl(SOperatorInfo* pOperator, SqlFunctionCtx* pCtx);
static int32_t getAggregateResultNext(SOperatorInfo* pOperator, SSDataBlock** ppRes);
static int32_t doInitAggInfoSup(SAggSupporter* pAggSup, SqlFunctionCtx* pCtx, int32_t numOfOutput, size_t keyBufSize,
                                const char* pKey, int64_t minInMemBufSize);

// static int32_t addNewResultRowBuf(SResultRow* pWindowRes, SDiskbasedBuf* pResultBuf, uint32_t size);

static int32_t doSetTableGroupOutputBuf(SOperatorInfo* pOperator, int32_t numOfOutput, uint64_t groupId);

static void functionCtxSave(SqlFunctionCtx* pCtx, SFunctionCtxStatus* pStatus);
static void functionCtxRestore(SqlFunctionCtx* pCtx, SFunctionCtxStatus* pStatus);

static int32_t resetAggregateOperatorState(SOperatorInfo* pOper);

typedef struct {
  int32_t slotId;
  bool    referenced;
} SConstTagSlotCheck;

static EDealRes constTagSlotWalker(SNode* pNode, void* pContext) {
  SConstTagSlotCheck* pCheck = pContext;
  if (nodeType(pNode) == QUERY_NODE_COLUMN && ((SColumnNode*)pNode)->slotId == pCheck->slotId) {
    pCheck->referenced = true;
    return DEAL_RES_END;
  }
  return DEAL_RES_CONTINUE;
}

// Negotiate a local representation with an immediate aggregate consumer. Tag
// slots referenced by filters, scalar expressions or other functions stay dense.
static int32_t enableConstTagInputs(SOperatorInfo* pScan, SExprSupp* pAggSup, const SAggPhysiNode* pAggNode) {
  STableScanInfo* pScanInfo = pScan->info;
  const STableScanPhysiNode* pScanNode = pScan->pPhyNode;
  if (pScanNode == NULL || pScanNode->scan.node.dynamicOp || pScan->dynamicTask ||
      optrTransfersResult(pScan->pTaskInfo->pRoot) || pScanInfo->virtualStableScan || pScanInfo->pBatchColMap ||
      pAggNode->pExprs != NULL || pScanNode->scan.node.pLimit != NULL) {
    return TSDB_CODE_SUCCESS;
  }

  SSDataBlock* pBlock = pScanInfo->pResBlock;
  SExprSupp* pPseudoSup = &pScanInfo->base.pseudoSup;
  for (int32_t i = 0; i < pPseudoSup->numOfExprs; ++i) {
    const SExprInfo* pTagExpr = &pPseudoSup->pExprInfo[i];
    if (pTagExpr->pExpr->nodeType != QUERY_NODE_COLUMN || pTagExpr->base.numOfParams != 1 ||
        pTagExpr->base.pParam[0].pCol->colType != COLUMN_TYPE_TAG) {
      continue;
    }
    int32_t slotId = pTagExpr->base.resSchema.slotId;
    SConstTagSlotCheck check = {.slotId = slotId};
    nodesWalkExpr(pScanNode->scan.node.pConditions, constTagSlotWalker, &check);
    if (check.referenced) {
      continue;
    }

    bool used = false;
    bool supported = true;
    for (int32_t j = 0; j < pAggSup->numOfExprs && supported; ++j) {
      const SqlFunctionCtx* pCtx = &pAggSup->pCtx[j];
      const SExprInfo* pExpr = &pAggSup->pExprInfo[j];
      for (int32_t k = 0; k < pExpr->base.numOfParams; ++k) {
        const SFunctParam* pParam = &pExpr->base.pParam[k];
        if (pParam->type != FUNC_PARAM_TYPE_COLUMN || pParam->pCol->slotId != slotId) {
          continue;
        }
        used = true;
        int32_t type = fmGetFuncTypeFromId(pCtx->functionId);
        supported = !pCtx->isDistinctFunc && k == 0 && pExpr->base.numOfParams == 1 &&
                    (type == FUNCTION_TYPE_COUNT || type == FUNCTION_TYPE_SUM ||
                     type == FUNCTION_TYPE_AVG || type == FUNCTION_TYPE_AVG_PARTIAL);
        if (!supported) {
          break;
        }
      }
    }
    SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, slotId);
    if (!used || !supported || pCol == NULL || IS_DECIMAL_TYPE(pCol->info.type) ||
        pCol->info.type == TSDB_DATA_TYPE_JSON) {
      continue;
    }
    if (pBlock->pConstTagCols == NULL) {
      pBlock->pConstTagCols = taosArrayInit(1, sizeof(SConstTagColumn));
      if (pBlock->pConstTagCols == NULL) return terrno;
    }
    SConstTagColumn col = {.slotId = slotId, .column = {.info = pCol->info}};
    col.column.info.noData = false;
    int32_t code = colInfoDataEnsureCapacity(&col.column, 1, false);
    if (code != TSDB_CODE_SUCCESS) {
      colDataDestroy(&col.column);
      return code;
    }
    if (taosArrayPush(pBlock->pConstTagCols, &col) == NULL) {
      colDataDestroy(&col.column);
      return terrno;
    }
  }
  return TSDB_CODE_SUCCESS;
}

int32_t createAggregateOperatorInfo(SOperatorInfo** pDownstreams, int32_t numDownstreams,
                                    SAggPhysiNode* pAggNode, SExecTaskInfo* pTaskInfo,
                                    SOperatorInfo** pOptrInfo) {
  QRY_PARAM_CHECK(pOptrInfo);

  int32_t    lino = 0;
  int32_t    code = 0;
  int32_t    num = 0;
  SExprInfo* pExprInfo = NULL;
  int32_t    numOfScalarExpr = 0;
  SExprInfo* pScalarExprInfo = NULL;

  SAggOperatorInfo* pInfo = taosMemoryCalloc(1, sizeof(SAggOperatorInfo));
  SOperatorInfo*    pOperator = taosMemoryCalloc(1, sizeof(SOperatorInfo));
  if (pInfo == NULL || pOperator == NULL) {
    code = terrno;
    goto _error;
  }
  initOperatorCostInfo(pOperator);

  pOperator->exprSupp.hasWindowOrGroup = false;

  SSDataBlock* pResBlock = createDataBlockFromDescNode(pAggNode->node.pOutputDataBlockDesc);
  QUERY_CHECK_NULL(pResBlock, code, lino, _error, terrno);
  initBasicInfo(&pInfo->binfo, pResBlock);

  size_t keyBufSize = sizeof(int64_t) + sizeof(int64_t) + POINTER_BYTES;
  initResultSizeInfo(&pOperator->resultInfo, 4096);


  code = createExprInfo(pAggNode->pAggFuncs, pAggNode->pGroupKeys, &pExprInfo, &num);
  TSDB_CHECK_CODE(code, lino, _error);

  code = initAggSup(&pOperator->exprSupp, &pInfo->aggSup, pExprInfo, num, keyBufSize, pTaskInfo->id.str,
                               NULL, &pTaskInfo->storageAPI.functionStore);
  TSDB_CHECK_CODE(code, lino, _error);

  if (pAggNode->pExprs != NULL) {
    code = createExprInfo(pAggNode->pExprs, NULL, &pScalarExprInfo, &numOfScalarExpr);
    TSDB_CHECK_CODE(code, lino, _error);
  }

  code = initExprSupp(&pInfo->scalarExprSup, pScalarExprInfo, numOfScalarExpr, &pTaskInfo->storageAPI.functionStore);
  TSDB_CHECK_CODE(code, lino, _error);

  code = filterInitFromNode((SNode*)pAggNode->node.pConditions, &pOperator->exprSupp.pFilterInfo, 0,
                            GET_STM_RTINFO(pTaskInfo));
  TSDB_CHECK_CODE(code, lino, _error);
  filterSetExecContext(pOperator->exprSupp.pFilterInfo, pTaskInfo, isTaskKilled);

  pInfo->binfo.mergeResultBlock = pAggNode->mergeDataBlock;
  pInfo->groupKeyOptimized = pAggNode->groupKeyOptimized;
  pInfo->hasGroupKeys = (pAggNode->pGroupKeys != NULL && LIST_LENGTH(pAggNode->pGroupKeys) > 0);
  pInfo->partialAgg = pAggNode->partialAgg;
  pInfo->groupId = UINT64_MAX;
  setOptrBasicInfoOrder(&pInfo->binfo, &pAggNode->node);
  pInfo->hasCountFunc = pAggNode->hasCountLikeFunc;
  pInfo->pOperator = pOperator;
  pInfo->cleanGroupResInfo = false;

  setOperatorInfo(pOperator, "TableAggregate", QUERY_NODE_PHYSICAL_PLAN_HASH_AGG,
                  !pAggNode->node.forceCreateNonBlockingOptr, OP_NOT_OPENED, pInfo, pTaskInfo);
  // Cross-group batching is allocated for every non-blocking aggregate that may merge its
  // result groups; whether a given operator actually batches is decided at run time
  // (getAggregateResultNext): only the task root and the cache-scan aggregation do, because
  // nothing downstream of them interprets the block's group id. Without batching a window join
  // emits one row per block -- one million blocks for a million windows -- and the client pays
  // a per-block fetch on every one of them.
  if (!pOperator->blocking && numDownstreams == 1 && pInfo->binfo.mergeResultBlock &&
      pAggNode->node.pLimit == NULL && pAggNode->node.pSlimit == NULL) {
    code = createOneDataBlock(pResBlock, false, &pInfo->pMergedRes);
    TSDB_CHECK_CODE(code, lino, _error);
    // Groups are merged one at a time and colDataMergeCol reallocs to the
    // exact new size. Pre-size fixed-length columns and var-length offsets
    // for the first batch; var-length payloads still grow on demand.
    code = blockDataEnsureCapacity(pInfo->pMergedRes,
                                   pOperator->resultInfo.capacity);
    TSDB_CHECK_CODE(code, lino, _error);
  }
  pOperator->fpSet = createOperatorFpSet(optrDummyOpenFn, getAggregateResultNext, NULL, destroyAggOperatorInfo,
                                         optrDefaultBufFn, NULL, optrDefaultGetNextExtFn, NULL);
  setOperatorRowStateCleanupFn(pOperator, cleanupAggregateRowState);
  setOperatorResetStateFn(pOperator, resetAggregateOperatorState);
  // The aggregate operator writes every result block into binfo.pRes and returns it directly.
  optrRegisterResField(pOperator, &pInfo->binfo.pRes);
  // A batching root returns its merged block instead; register it too so handoff refills the
  // field that was actually published rather than leaving the producer writing into a block the
  // sink already returned to its pool.
  if (pInfo->pMergedRes != NULL) {
    optrRegisterResField(pOperator, &pInfo->pMergedRes);
  }

  pOperator->pPhyNode = pAggNode;

  if (pDownstreams[0]->operatorType == QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN) {
    STableScanInfo* pTableScanInfo = pDownstreams[0]->info;
    pTableScanInfo->base.pdInfo.pExprSup = &pOperator->exprSupp;
    pTableScanInfo->base.pdInfo.pAggSup = &pInfo->aggSup;
    if (numDownstreams == 1) {
      code = enableConstTagInputs(pDownstreams[0], &pOperator->exprSupp, pAggNode);
      TSDB_CHECK_CODE(code, lino, _error);
    }
  }

  code = appendDownstream(pOperator, pDownstreams, numDownstreams);
  if (code != TSDB_CODE_SUCCESS) {
    goto _error;
  }

  *pOptrInfo = pOperator;
  return TSDB_CODE_SUCCESS;

_error:
  qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  if (pInfo != NULL) {
    destroyAggOperatorInfo(pInfo);
  }
  destroyOperatorAndDownstreams(pOperator, pDownstreams, numDownstreams);
  pTaskInfo->code = code;
  return code;
}

static void cleanupAggregateRowState(void* param) {
  SAggOperatorInfo* pInfo = (SAggOperatorInfo*)param;
  if (pInfo == NULL || pInfo->pOperator == NULL) {
    return;
  }
  cleanupResultInfo(pInfo->pOperator->pTaskInfo, &pInfo->pOperator->exprSupp, &pInfo->groupResInfo, &pInfo->aggSup,
                    pInfo->cleanGroupResInfo);
}

void destroyAggOperatorInfo(void* param) {
  if (param == NULL) {
    return;
  }
  SAggOperatorInfo* pInfo = (SAggOperatorInfo*)param;
  cleanupBasicInfo(&pInfo->binfo);
  blockDataDestroy(pInfo->pMergedRes);

  if (pInfo->pOperator) {
    cleanupAggregateRowState(pInfo);
    pInfo->pOperator = NULL;
  }
  cleanupAggSup(&pInfo->aggSup);
  cleanupExprSuppWithoutFilter(&pInfo->scalarExprSup);
  cleanupGroupResInfo(&pInfo->groupResInfo);
  taosMemoryFreeClear(param);
}

static bool exprSuppNeedCleanup(const SExprSupp* pSup) {
  for (int32_t i = 0; i < pSup->numOfExprs; ++i) {
    if (pSup->pCtx[i].needCleanup) {
      return true;
    }
  }
  return false;
}

// Once a non-blocking group's result has been copied out, its result row
// will not be revisited. Reclaim those pages before starting the next group
// so finished groups do not spill. Preserve the existing cleanup lifecycle
// for functions with external state.
static void recycleGroupResultBuf(SOperatorInfo* pOperator) {
  SAggOperatorInfo* pAggInfo = pOperator->info;
  SExprSupp*        pSup = &pOperator->exprSupp;

  if (hasRemainResults(&pAggInfo->groupResInfo) ||
      exprSuppNeedCleanup(pSup)) {
    return;
  }

  clearDiskbasedBuf(pAggInfo->aggSup.pResultBuf);

  // Reset every reference to a page of the cleared buffer.
  pAggInfo->aggSup.currentPageId = -1;
  pAggInfo->aggSup.currentPage = NULL;
  initResultRowInfo(&pAggInfo->binfo.resultRowInfo);
  for (int32_t i = 0; i < pSup->numOfExprs; ++i) {
    pSup->pCtx[i].resultInfo = NULL;
    pSup->pCtx[i].saveHandle.currentPage = -1;
  }
}

/**
 * @brief get blocks from downstream and fill results into groupedRes after aggragation
 * @retval false if no more groups
 * @retval true if there could have new groups coming
 * @note if pOperator.blocking is true, scan all blocks from downstream, all groups are handled
 *       if false, fill results of ONE GROUP
 * */
static bool nextGroupedResult(SOperatorInfo* pOperator) {
  int32_t           code = TSDB_CODE_SUCCESS;
  int32_t           lino = 0;
  SExecTaskInfo*    pTaskInfo = pOperator->pTaskInfo;
  SAggOperatorInfo* pAggInfo = pOperator->info;

  if(!pAggInfo) {
    qError("function:%s, pAggInfo is NULL", __func__);
    return false;
  }
  if (pOperator->blocking && pAggInfo->hasValidBlock) {
    return false;
  }

  SExprSupp*   pSup = &pOperator->exprSupp;
  int32_t      order = pAggInfo->binfo.inputTsOrder;

  // Mixed distinct mode: two downstream children
  // child[0] feeds non-distinct functions, child[1] feeds distinct functions
  // Detect mixed mode by numOfDownstream >= 2 (flag is a hint; downstream count is authoritative)
  bool isMixedDistinct = (pOperator->numOfDownstream >= 2);
  if (isMixedDistinct) {
    int32_t numTotal = pSup->numOfExprs;

    // Phase 1: pull all blocks from downstream[0], execute non-distinct functions
    SSDataBlock* pBlock = NULL;
    while (1) {
      pBlock = getNextBlockFromDownstreamRemainDetach(pOperator, 0);
      if (pBlock == NULL) {
        if (!pAggInfo->hasValidBlock) {
          code = createDataBlockForEmptyInput(pOperator, &pBlock);
          QUERY_CHECK_CODE(code, lino, _end);
          if (pBlock == NULL) break;
          pAggInfo->hasValidBlock = true;
          code = setExecutionContext(pOperator, numTotal, pBlock->info.id.groupId);
          QUERY_CHECK_CODE(code, lino, _end);
          code = setInputDataBlock(pSup, pBlock, order, pBlock->info.scanFlag, true);
          QUERY_CHECK_CODE(code, lino, _end);
          // Execute only non-distinct functions
          for (int32_t k = 0; k < numTotal; ++k) {
            SExprInfo* pExprInfo = &pSup->pExprInfo[k];
            if (pExprInfo->pExpr->nodeType == QUERY_NODE_FUNCTION &&
                pExprInfo->pExpr->_function.pFunctNode &&
                pExprInfo->pExpr->_function.pFunctNode->isDistinct) {
              continue;
            }
            if (functionNeedToExecute(&pSup->pCtx[k]) && pSup->pCtx[k].fpSet.process != NULL) {
              if (pSup->pCtx[k].input.pData[0] != NULL) {
                code = pSup->pCtx[k].fpSet.process(&pSup->pCtx[k]);
                QUERY_CHECK_CODE(code, lino, _end);
              }
            }
          }
          destroyDataBlockForEmptyInput(true, &pBlock);
          break;
        }
        break;
      }
      pAggInfo->hasValidBlock = true;
      pAggInfo->binfo.pRes->info.scanFlag = pBlock->info.scanFlag;

      if (pAggInfo->scalarExprSup.pExprInfo != NULL) {
        SExprSupp* pSup1 = &pAggInfo->scalarExprSup;
        code = projectApplyFunctions(pSup1->pExprInfo, pBlock, pBlock, pSup1->pCtx, pSup1->numOfExprs, NULL, GET_STM_RTINFO(pTaskInfo), pTaskInfo);
        QUERY_CHECK_CODE(code, lino, _end);
      }

      code = setExecutionContext(pOperator, numTotal, pBlock->info.id.groupId);
      QUERY_CHECK_CODE(code, lino, _end);
      code = setInputDataBlock(pSup, pBlock, order, pBlock->info.scanFlag, true);
      QUERY_CHECK_CODE(code, lino, _end);

      // Execute only non-distinct functions
      for (int32_t k = 0; k < numTotal; ++k) {
        SExprInfo* pExprInfo = &pSup->pExprInfo[k];
        if (pExprInfo->pExpr->nodeType == QUERY_NODE_FUNCTION &&
            pExprInfo->pExpr->_function.pFunctNode &&
            pExprInfo->pExpr->_function.pFunctNode->isDistinct) {
          continue;
        }
        if (functionNeedToExecute(&pSup->pCtx[k]) && pSup->pCtx[k].fpSet.process != NULL) {
          if (pSup->pCtx[k].input.pData[0] == NULL) {
            code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
            QUERY_CHECK_CODE(code, lino, _end);
          }
          code = pSup->pCtx[k].fpSet.process(&pSup->pCtx[k]);
          QUERY_CHECK_CODE(code, lino, _end);
        }
      }
    }

    // Phase 2: pull all blocks from downstream[1] (DistinctFilter), execute distinct functions
    // Legacy physical plans already deduplicate in DistinctFilter. Normalize the context so the
    // function layer does not build a second SSpillDistinctSet for the same rows.
    for (int32_t k = 0; k < numTotal; ++k) {
      SExprInfo* pExprInfo = &pSup->pExprInfo[k];
      if (pExprInfo->pExpr->nodeType == QUERY_NODE_FUNCTION &&
          pExprInfo->pExpr->_function.pFunctNode &&
          pExprInfo->pExpr->_function.pFunctNode->isDistinct) {
        pSup->pCtx[k].isDistinctFunc = false;
      }
    }
    while (1) {
      pBlock = getNextBlockFromDownstreamRemainDetach(pOperator, 1);
      if (pBlock == NULL) break;

      if (pAggInfo->scalarExprSup.pExprInfo != NULL) {
        SExprSupp* pSup1 = &pAggInfo->scalarExprSup;
        code = projectApplyFunctions(pSup1->pExprInfo, pBlock, pBlock, pSup1->pCtx, pSup1->numOfExprs, NULL, GET_STM_RTINFO(pTaskInfo), pTaskInfo);
        QUERY_CHECK_CODE(code, lino, _end);
      }

      code = setExecutionContext(pOperator, numTotal, pBlock->info.id.groupId);
      QUERY_CHECK_CODE(code, lino, _end);
      code = setInputDataBlock(pSup, pBlock, order, pBlock->info.scanFlag, true);
      QUERY_CHECK_CODE(code, lino, _end);

      // Execute only distinct functions
      for (int32_t k = 0; k < numTotal; ++k) {
        SExprInfo* pExprInfo = &pSup->pExprInfo[k];
        if (!(pExprInfo->pExpr->nodeType == QUERY_NODE_FUNCTION &&
              pExprInfo->pExpr->_function.pFunctNode &&
              pExprInfo->pExpr->_function.pFunctNode->isDistinct)) {
          continue;
        }
        if (functionNeedToExecute(&pSup->pCtx[k]) && pSup->pCtx[k].fpSet.process != NULL) {
          if (pSup->pCtx[k].input.pData[0] == NULL) {
            code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
            QUERY_CHECK_CODE(code, lino, _end);
          }
          code = pSup->pCtx[k].fpSet.process(&pSup->pCtx[k]);
          QUERY_CHECK_CODE(code, lino, _end);
        }
      }
    }

    if (pTaskInfo->code != TSDB_CODE_SUCCESS) {
      T_LONG_JMP(pTaskInfo->env, pTaskInfo->code);
    }

    code = initGroupedResultInfo(&pAggInfo->groupResInfo, pAggInfo->aggSup.pResultRowHashTable, 0);
    QUERY_CHECK_CODE(code, lino, _end);
    pAggInfo->cleanGroupResInfo = true;
    return pAggInfo->hasValidBlock;
  }

  // Standard (non-mixed) path
  SSDataBlock* pBlock = pAggInfo->pNewGroupBlock;

  pAggInfo->cleanGroupResInfo = false;
  if (pBlock) {
    pAggInfo->pNewGroupBlock = NULL;
    tSimpleHashClear(pAggInfo->aggSup.pResultRowHashTable);
    recycleGroupResultBuf(pOperator);
    qTrace("%s EXEC_GROUP_TRACE agg_resume blockGroupId:%" PRIu64 " currentGroupId:%" PRIu64
           " blocking:%d groupKeyOptimized:%d rows:%" PRId64,
           GET_TASKID(pTaskInfo), pBlock->info.id.groupId, pAggInfo->groupId, pOperator->blocking,
           pAggInfo->groupKeyOptimized, pBlock->info.rows);
    code = setExecutionContext(pOperator, pOperator->exprSupp.numOfExprs, pBlock->info.id.groupId);
    QUERY_CHECK_CODE(code, lino, _end);
    code = setInputDataBlock(pSup, pBlock, order, pBlock->info.scanFlag, true);
    QUERY_CHECK_CODE(code, lino, _end);

    code = doAggregateImpl(pOperator, pSup->pCtx);
    QUERY_CHECK_CODE(code, lino, _end);
  }
  while (1) {
    bool blockAllocated = false;
    pBlock = getNextBlockFromDownstreamRemainDetach(pOperator, 0);
    if (pBlock != NULL && pBlock->info.rows == 0) {
      qDebug("%s agg received zero-row input block, groupId:%" PRIu64 " scanFlag:%d",
             GET_TASKID(pTaskInfo), pBlock->info.id.groupId, pBlock->info.scanFlag);
    }
    if (pBlock == NULL) {
      if (!pAggInfo->hasValidBlock) {
        code = createDataBlockForEmptyInput(pOperator, &pBlock);
        QUERY_CHECK_CODE(code, lino, _end);

        if (pBlock == NULL) {
          break;
        }
        blockAllocated = true;
      } else {
        break;
      }
    }
    pAggInfo->hasValidBlock = true;
    pAggInfo->binfo.pRes->info.scanFlag = pBlock->info.scanFlag;
    qTrace("%s EXEC_GROUP_TRACE agg_input blockGroupId:%" PRIu64 " currentGroupId:%" PRIu64
           " blocking:%d groupKeyOptimized:%d rows:%" PRId64,
           GET_TASKID(pTaskInfo), pBlock->info.id.groupId, pAggInfo->groupId, pOperator->blocking,
           pAggInfo->groupKeyOptimized, pBlock->info.rows);

    printDataBlock(pBlock, __func__, pTaskInfo->id.str, pTaskInfo->id.queryId, pTaskInfo->charsetCxt);

    // there is an scalar expression that needs to be calculated before apply the group aggregation.
    if (pAggInfo->scalarExprSup.pExprInfo != NULL && !blockAllocated) {
      SExprSupp* pSup1 = &pAggInfo->scalarExprSup;
      code = projectApplyFunctions(pSup1->pExprInfo, pBlock, pBlock, pSup1->pCtx, pSup1->numOfExprs, NULL, GET_STM_RTINFO(pOperator->pTaskInfo), pOperator->pTaskInfo);
      if (code != TSDB_CODE_SUCCESS) {
        destroyDataBlockForEmptyInput(blockAllocated, &pBlock);
        T_LONG_JMP(pTaskInfo->env, code);
      }
    }
    // if non-blocking mode and new group arrived, save the block and break
    if (!pOperator->blocking && pAggInfo->groupId != UINT64_MAX && pBlock->info.id.groupId != pAggInfo->groupId) {
      qTrace("%s EXEC_GROUP_TRACE agg_new_group currentGroupId:%" PRIu64 " nextBlockGroupId:%" PRIu64
             " rows:%" PRId64 " groupKeyOptimized:%d",
             GET_TASKID(pTaskInfo), pAggInfo->groupId, pBlock->info.id.groupId, pBlock->info.rows,
             pAggInfo->groupKeyOptimized);
      pAggInfo->pNewGroupBlock = pBlock;
      break;
    }
    // the pDataBlock are always the same one, no need to call this again
    code = setExecutionContext(pOperator, pOperator->exprSupp.numOfExprs, pBlock->info.id.groupId);
    if (code != TSDB_CODE_SUCCESS) {
      destroyDataBlockForEmptyInput(blockAllocated, &pBlock);
      T_LONG_JMP(pTaskInfo->env, code);
    }
    code = setInputDataBlock(pSup, pBlock, order, pBlock->info.scanFlag, true);
    if (code != TSDB_CODE_SUCCESS) {
      destroyDataBlockForEmptyInput(blockAllocated, &pBlock);
      T_LONG_JMP(pTaskInfo->env, code);
    }

    code = doAggregateImpl(pOperator, pSup->pCtx);
    if (code != TSDB_CODE_SUCCESS) {
      destroyDataBlockForEmptyInput(blockAllocated, &pBlock);
      T_LONG_JMP(pTaskInfo->env, code);
    }

    destroyDataBlockForEmptyInput(blockAllocated, &pBlock);
  }

  // the downstream operator may return with error code, so let's check the code before generating results.
  if (pTaskInfo->code != TSDB_CODE_SUCCESS) {
    T_LONG_JMP(pTaskInfo->env, pTaskInfo->code);
  }

  qDebug("%s agg done, result rows:%d hasGroupKeys:%d", GET_TASKID(pTaskInfo),
         tSimpleHashGetSize(pAggInfo->aggSup.pResultRowHashTable), pAggInfo->hasGroupKeys);
  code = initGroupedResultInfo(&pAggInfo->groupResInfo, pAggInfo->aggSup.pResultRowHashTable, 0);
  QUERY_CHECK_CODE(code, lino, _end);
  pAggInfo->cleanGroupResInfo = true;

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    pTaskInfo->code = code;
    T_LONG_JMP(pTaskInfo->env, code);
  }
  return pBlock != NULL;
}

static int32_t getAggregateGroupResultNext(SOperatorInfo* pOperator,
                                         SSDataBlock** ppRes) {
  int32_t           code = TSDB_CODE_SUCCESS;
  int32_t           lino = 0;
  SAggOperatorInfo* pAggInfo = pOperator->info;
  SOptrBasicInfo*   pInfo = &pAggInfo->binfo;

  if (pOperator->status == OP_EXEC_DONE && !pOperator->pOperatorGetParam) {
    (*ppRes) = NULL;
    return code;
  }

  if (pOperator->pOperatorGetParam) {
    if (pOperator->status == OP_EXEC_DONE) {
      pOperator->status = OP_OPENED;
      tSimpleHashClear(pAggInfo->aggSup.pResultRowHashTable);
      pAggInfo->groupId = UINT64_MAX;
      pAggInfo->hasValidBlock = false;
    }
    freeOperatorParam(pOperator->pOperatorGetParam, OP_GET_PARAM);
    pOperator->pOperatorGetParam = NULL;

  }

  SExecTaskInfo* pTaskInfo = pOperator->pTaskInfo;
  bool           hasNewGroups = false;
  do {
    hasNewGroups = nextGroupedResult(pOperator);
    code = blockDataEnsureCapacity(pInfo->pRes, pOperator->resultInfo.capacity);
    QUERY_CHECK_CODE(code, lino, _end);

    while (1) {
      doBuildResultDatablock(pOperator, pInfo, &pAggInfo->groupResInfo, pAggInfo->aggSup.pResultBuf);
      code = doFilterWithTaskCorrelation(pInfo->pRes, pOperator->exprSupp.pFilterInfo, NULL, NULL,
                                         pTaskInfo);
      QUERY_CHECK_CODE(code, lino, _end);

      if (!hasRemainResults(&pAggInfo->groupResInfo)) {
        if (!hasNewGroups) setOperatorCompleted(pOperator);
        break;
      }

      if (pInfo->pRes->info.rows > 0) {
        break;
      }
    }
  } while (pInfo->pRes->info.rows == 0 && hasNewGroups);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    pTaskInfo->code = code;
    T_LONG_JMP(pTaskInfo->env, code);
  }

  printDataBlock(pInfo->pRes, __func__, pTaskInfo->id.str, pTaskInfo->id.queryId, pTaskInfo->charsetCxt);

  (*ppRes) = (pInfo->pRes->info.rows == 0) ? NULL : pInfo->pRes;
  return code;
}

static int32_t getAggregateResultNext(SOperatorInfo* pOperator,
                                    SSDataBlock** ppRes) {
  SAggOperatorInfo* pAggInfo = pOperator->info;
  SSDataBlock*     pMergedRes = pAggInfo->pMergedRes;
  /*
   * Batch a group's rows into full result blocks only when the consumer does not read the
   * block's group id: the task root hands them straight to the result sink, and the cache-scan
   * aggregation consumes them in the same task. Any other consumer keeps one group per block.
   */
  bool batchGroups = (pOperator->pTaskInfo->pRoot == pOperator) ||
                     (pOperator->numOfDownstream == 1 && pOperator->pDownstream != NULL &&
                      pOperator->pDownstream[0] != NULL &&
                      pOperator->pDownstream[0]->operatorType == QUERY_NODE_PHYSICAL_PLAN_LAST_ROW_SCAN);
  if (pMergedRes == NULL || !batchGroups) {
    return getAggregateGroupResultNext(pOperator, ppRes);
  }

  int32_t        code = TSDB_CODE_SUCCESS;
  int32_t        lino = 0;
  SExecTaskInfo* pTaskInfo = pOperator->pTaskInfo;
  blockDataCleanup(pMergedRes);

  while (1) {
    SSDataBlock* pRes = pAggInfo->binfo.pRes;
    if (!pAggInfo->hasPendingResult) {
      code = getAggregateGroupResultNext(pOperator, &pRes);
      QUERY_CHECK_CODE(code, lino, _end);
    }
    pAggInfo->hasPendingResult = false;
    if (pRes == NULL) {
      break;
    }

    // Keep the filtered group until the next call if this batch is full.
    // It may be the final group, with the operator already marked done.
    if (pMergedRes->info.rows > 0 &&
        blockDataMergeExceedLimit(pMergedRes, pRes)) {
      pAggInfo->hasPendingResult = true;
      break;
    }

    if (pMergedRes->info.rows == 0) {
      code = copyDataBlock(pMergedRes, pRes);
    } else {
      code = blockDataMerge(pMergedRes, pRes);
    }
    QUERY_CHECK_CODE(code, lino, _end);

    if (pMergedRes->info.rows >= pOperator->resultInfo.threshold) {
      break;
    }
  }

  code = blockDataUpdateTsWindow(pMergedRes, 0);
  QUERY_CHECK_CODE(code, lino, _end);
  *ppRes = pMergedRes->info.rows > 0 ? pMergedRes : NULL;

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino,
           tstrerror(code));
    pTaskInfo->code = code;
    T_LONG_JMP(pTaskInfo->env, code);
  }
  return code;
}

int32_t doAggregateImpl(SOperatorInfo* pOperator, SqlFunctionCtx* pCtx) {
  int32_t code = TSDB_CODE_SUCCESS;
  if (!pOperator || (pOperator->exprSupp.numOfExprs > 0 && pCtx == NULL)) {
    qError("%s failed at line %d since pCtx is NULL.", __func__, __LINE__);
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  for (int32_t k = 0; k < pOperator->exprSupp.numOfExprs; ++k) {
    if (functionNeedToExecute(&pCtx[k])) {
      // todo add a dummy function to avoid process check
      if (pCtx[k].fpSet.process == NULL) {
        continue;
      }

      if ((&pCtx[k])->input.pData[0] == NULL) {
        code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
        qError("%s aggregate function error happens, input data is NULL.", GET_TASKID(pOperator->pTaskInfo));
      } else {
        code = pCtx[k].fpSet.process(&pCtx[k]);
      }

      if (code != TSDB_CODE_SUCCESS) {
        if (pCtx[k].fpSet.cleanup != NULL) {
          pCtx[k].fpSet.cleanup(&pCtx[k]);
        }
        qError("%s aggregate function error happens, code:%s", GET_TASKID(pOperator->pTaskInfo), tstrerror(code));
        return code;
      }
    }
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t createDataBlockForEmptyInput(SOperatorInfo* pOperator, SSDataBlock** ppBlock) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  SSDataBlock* pBlock = NULL;
  if (!tsCountAlwaysReturnValue) {
    return TSDB_CODE_SUCCESS;
  }

  SAggOperatorInfo* pAggInfo = pOperator->info;
  if (pAggInfo->groupKeyOptimized) {
    return TSDB_CODE_SUCCESS;
  }
  /*
   * The partial half of a two-phase aggregate publishes mergeable group states, not rows: a
   * producer shard whose time range holds no rows must not invent a NULL-key group for the
   * final merge to consume. A serial -- or the final half of a two-phase -- grouped aggregate
   * keeps answering empty input the way the serial plan always did: one row for the
   * single-group identity that PARTITION BY a constant key and HAVING on it rely on.
   */
  if (pAggInfo->partialAgg) {
    qDebug("%s skip empty-input block, partial aggregate, grouped:%d groupKeyOptimized:%d hasCountFunc:%d downstream:%d",
           GET_TASKID(pOperator->pTaskInfo), pAggInfo->hasGroupKeys, pAggInfo->groupKeyOptimized,
           pAggInfo->hasCountFunc, pOperator->pDownstream[0]->operatorType);
    return TSDB_CODE_SUCCESS;
  }

  SOperatorInfo* downstream = pOperator->pDownstream[0];
  if (downstream->operatorType == QUERY_NODE_PHYSICAL_PLAN_PARTITION ||
      downstream->operatorType == QUERY_NODE_PHYSICAL_PLAN_SORT ||
      (downstream->operatorType == QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN &&
       ((STableScanInfo*)downstream->info)->hasGroupByTag == true)) {
    return TSDB_CODE_SUCCESS;
  }

  SqlFunctionCtx* pCtx = pOperator->exprSupp.pCtx;

  if (!pAggInfo->hasCountFunc) {
    return TSDB_CODE_SUCCESS;
  }

  code = createDataBlock(&pBlock);
  if (code) {
    return code;
  }

  pBlock->info.rows = 1;
  pBlock->info.capacity = 0;
  // The synthetic row carries no input data; mark it blank-fill so constant arguments are
  // materialized as NULL and row-based aggregates keep returning NULL on empty input.
  pBlock->info.blankFill = true;

  for (int32_t i = 0; i < pOperator->exprSupp.numOfExprs; ++i) {
    SColumnInfoData colInfo = {0};
    colInfo.hasNull = true;
    colInfo.info.type = TSDB_DATA_TYPE_NULL;
    colInfo.info.bytes = 1;

    SExprInfo* pOneExpr = &pOperator->exprSupp.pExprInfo[i];
    for (int32_t j = 0; j < pOneExpr->base.numOfParams; ++j) {
      SFunctParam* pFuncParam = &pOneExpr->base.pParam[j];
      if (pFuncParam->type == FUNC_PARAM_TYPE_COLUMN) {
        int32_t slotId = pFuncParam->pCol->slotId;
        int32_t numOfCols = taosArrayGetSize(pBlock->pDataBlock);
        if (slotId >= numOfCols) {
          code = taosArrayEnsureCap(pBlock->pDataBlock, slotId + 1);
          QUERY_CHECK_CODE(code, lino, _end);

          for (int32_t k = numOfCols; k < slotId + 1; ++k) {
            void* tmp = taosArrayPush(pBlock->pDataBlock, &colInfo);
            QUERY_CHECK_NULL(tmp, code, lino, _end, terrno);
          }
        }
      } else if (pFuncParam->type == FUNC_PARAM_TYPE_VALUE) {
        // do nothing
      }
    }
  }

  qDebug("%s create empty-input block for global aggregate, downstream:%d rows:%" PRId64,
         GET_TASKID(pOperator->pTaskInfo), pOperator->pDownstream[0]->operatorType, pBlock->info.rows);

  code = blockDataEnsureCapacity(pBlock, pBlock->info.rows);
  QUERY_CHECK_CODE(code, lino, _end);

  for (int32_t i = 0; i < blockDataGetNumOfCols(pBlock); ++i) {
    SColumnInfoData* pColInfoData = taosArrayGet(pBlock->pDataBlock, i);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
    colDataSetNULL(pColInfoData, 0);
  }
  *ppBlock = pBlock;

_end:
  if (code != TSDB_CODE_SUCCESS) {
    blockDataDestroy(pBlock);
    qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
  }
  return code;
}

void destroyDataBlockForEmptyInput(bool blockAllocated, SSDataBlock** ppBlock) {
  if (!blockAllocated) {
    return;
  }

  blockDataDestroy(*ppBlock);
  *ppBlock = NULL;
}

int32_t setExecutionContext(SOperatorInfo* pOperator, int32_t numOfOutput, uint64_t groupId) {
  int32_t           code = TSDB_CODE_SUCCESS;
  SAggOperatorInfo* pAggInfo = pOperator->info;
  if (pAggInfo->groupId != UINT64_MAX && pAggInfo->groupId == groupId) {
    return code;
  }

  qTrace("%s EXEC_GROUP_TRACE agg_set_context oldGroupId:%" PRIu64 " newGroupId:%" PRIu64
         " groupKeyOptimized:%d numOutput:%d",
         GET_TASKID(pOperator->pTaskInfo), pAggInfo->groupId, groupId, pAggInfo->groupKeyOptimized, numOfOutput);

  code = doSetTableGroupOutputBuf(pOperator, numOfOutput, groupId);

  // record the current active group id
  pAggInfo->groupId = groupId;
  return code;
}

int32_t doSetTableGroupOutputBuf(SOperatorInfo* pOperator, int32_t numOfOutput, uint64_t groupId) {
  // for simple group by query without interval, all the tables belong to one group result.
  int32_t           code = TSDB_CODE_SUCCESS;
  int32_t           lino = 0;
  SExecTaskInfo*    pTaskInfo = pOperator->pTaskInfo;
  SAggOperatorInfo* pAggInfo = pOperator->info;

  SResultRowInfo* pResultRowInfo = &pAggInfo->binfo.resultRowInfo;
  SqlFunctionCtx* pCtx = pOperator->exprSupp.pCtx;
  int32_t*        rowEntryInfoOffset = pOperator->exprSupp.rowEntryInfoOffset;

  SResultRow* pResultRow =
      doSetResultOutBufByKey(pAggInfo->aggSup.pResultBuf, pResultRowInfo, (char*)&groupId, sizeof(groupId), true,
                             groupId, pTaskInfo, false, &pAggInfo->aggSup, true);
  if (pResultRow == NULL || pTaskInfo->code != 0) {
    code = pTaskInfo->code;
    lino = __LINE__;
    goto _end;
  }
  /*
   * not assign result buffer yet, add new result buffer
   * all group belong to one result set, and each group result has different group id so set the id to be one
   */
  if (pResultRow->pageId == -1) {
    code = addNewResultRowBuf(pResultRow, pAggInfo->aggSup.pResultBuf, pAggInfo->binfo.pRes->info.rowSize);
    QUERY_CHECK_CODE(code, lino, _end);
  }

  code = setResultRowInitCtx(pResultRow, pCtx, numOfOutput, rowEntryInfoOffset);
  QUERY_CHECK_CODE(code, lino, _end);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

// a new buffer page for each table. Needs to opt this design
int32_t addNewResultRowBuf(SResultRow* pWindowRes, SDiskbasedBuf* pResultBuf, uint32_t size) {
  if (pWindowRes->pageId != -1) {
    return 0;
  }

  int32_t pageSize = getBufPageSize(pResultBuf);
  if (!resultRowFitsPage(sizeof(SFilePage), size, pageSize)) {
    return TSDB_CODE_QRY_NOT_ENOUGH_BUFFER;
  }
  SFilePage* pData = NULL;

  // in the first scan, new space needed for results
  int32_t pageId = -1;
  SArray* list = getDataBufPagesIdList(pResultBuf);

  if (taosArrayGetSize(list) == 0) {
    pData = getNewBufPage(pResultBuf, &pageId);
    if (pData == NULL) {
      qError("failed to get buffer, code:%s", tstrerror(terrno));
      return terrno;
    }
    pData->num = sizeof(SFilePage);
  } else {
    SPageInfo* pi = getLastPageInfo(list);
    pData = getBufPage(pResultBuf, getPageId(pi));
    if (pData == NULL) {
      qError("failed to get buffer, code:%s", tstrerror(terrno));
      return terrno;
    }

    pageId = getPageId(pi);

    if (!resultRowFitsPage(pData->num, size, pageSize)) {
      // release current page first, and prepare the next one
      releaseBufPageInfo(pResultBuf, pi);

      pData = getNewBufPage(pResultBuf, &pageId);
      if (pData == NULL) {
        qError("failed to get buffer, code:%s", tstrerror(terrno));
        return terrno;
      }
      pData->num = sizeof(SFilePage);
    }
  }

  if (pData == NULL) {
    return -1;
  }

  // set the number of rows in current disk page
  if (pWindowRes->pageId == -1) {  // not allocated yet, allocate new buffer
    pWindowRes->pageId = pageId;
    pWindowRes->offset = (int32_t)pData->num;

    pData->num += size;
  }

  return 0;
}

int32_t doInitAggInfoSup(SAggSupporter* pAggSup, SqlFunctionCtx* pCtx, int32_t numOfOutput, size_t keyBufSize,
                         const char* pKey, int64_t minInMemBufSize) {
  int32_t code = 0;
  //  _hash_fn_t hashFn = taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY);

  pAggSup->currentPageId = -1;
  pAggSup->currentPage = NULL;
  code = getResultRowLayout(pCtx, numOfOutput, NULL, &pAggSup->resultRowSize);
  if (code != TSDB_CODE_SUCCESS) return code;
  pAggSup->keyBuf = taosMemoryCalloc(1, keyBufSize + POINTER_BYTES + sizeof(int64_t));
  _hash_fn_t hashFn =
      pAggSup->indexMode == AGG_INDEX_RAW ? taosFastHash : taosPrefixedKeyHash;
  pAggSup->pResultRowHashTable = tSimpleHashInit(100, hashFn);

  if (pAggSup->keyBuf == NULL || pAggSup->pResultRowHashTable == NULL) {
    return terrno;
  }
  if (TSDB_CODE_SUCCESS != tSimpleHashEnableArena(pAggSup->pResultRowHashTable, 1 << 18)) {
    qDebug("group result hash table arena unavailable, falling back to per-node allocation");
  }

  uint32_t defaultPgsz = 0;
  int64_t defaultBufsz = 0;
  code = getBufferPgSize(pAggSup->resultRowSize, &defaultPgsz, &defaultBufsz);
  if (code) {
    qError("failed to get buff page size, rowSize:%d", pAggSup->resultRowSize);
    return code;
  }

  if (!osTempSpaceAvailable()) {
    code = TSDB_CODE_NO_DISKSPACE;
    qError("Init stream agg supporter failed since %s, key:%s, tempDir:%s", tstrerror(code), pKey, tsTempDir);
    return code;
  }

  if (minInMemBufSize > defaultBufsz) {
    defaultBufsz = minInMemBufSize;
  }
  code = createDiskbasedBuf(&pAggSup->pResultBuf, defaultPgsz, defaultBufsz, pKey, tsTempDir);
  if (code != TSDB_CODE_SUCCESS) {
    qError("Create agg result buf failed since %s, %s", tstrerror(code), pKey);
    return code;
  }

  return code;
}

void cleanupResultInfoInGroupResInfo(SExecTaskInfo* pTaskInfo, SExprSupp* pSup, SDiskbasedBuf* pBuf,
                                  SGroupResInfo* pGroupResInfo) {
  int32_t numOfRows = getNumOfTotalRes(pGroupResInfo);

  if (!exprSuppNeedCleanup(pSup)) {
    return;
  }

  for (int32_t i = pGroupResInfo->index; i < numOfRows; i += 1) {
    SResultRow*        pRow = NULL;
    SResKeyPos*        pPos = taosArrayGetP(pGroupResInfo->pRows, i);
    SFilePage*         page = getBufPage(pBuf, pPos->pos.pageId);
    if (page == NULL) {
      qError("failed to get buffer, code:%s, %s", tstrerror(terrno), GET_TASKID(pTaskInfo));
      continue;
    }
    pRow = (SResultRow*)((char*)page + pPos->pos.offset);

    cleanupResultRowFunctionState(pSup, pRow);
    releaseBufPage(pBuf, page);
  }

  // This traversal finishes the rows' lifetime. The helper restores bindings for
  // reusable callers, but here their pages may have been evicted during cleanup.
  for (int32_t i = 0; i < pSup->numOfExprs; ++i) {
    pSup->pCtx[i].resultInfo = NULL;
  }
}

void cleanupResultInfoInHashMap(SExecTaskInfo* pTaskInfo, SExprSupp* pSup, SDiskbasedBuf* pBuf,
                       SGroupResInfo* pGroupResInfo, SSHashObj* pHashmap, int32_t resultRowSize) {
  if (pHashmap == NULL) {
    return;
  }
  if (!exprSuppNeedCleanup(pSup)) {
    return;
  }

  if (pGroupResInfo->pageIterUsed && resultRowSize > 0) {
    /*
     * The output pass walked the result pages in allocation order. Every row before the cursor
     * (pageIndex/pageOffset) was already cleaned when it was emitted; clean only the remaining
     * rows from the cursor to the end of the buffer.
     */
    SArray* pPages = getDataBufPagesIdList(pBuf);
    int32_t pageCount = pPages != NULL ? (int32_t)taosArrayGetSize(pPages) : 0;
    for (int32_t pageIdx = pGroupResInfo->pageIndex; pageIdx < pageCount; ++pageIdx) {
      SPageInfo* pPageInfo = (SPageInfo*)taosArrayGetP(pPages, pageIdx);
      if (pPageInfo == NULL) {
        continue;
      }
      SFilePage* page = getBufPage(pBuf, getPageId(pPageInfo));
      if (page == NULL) {
        qError("failed to get buffer, code:%s, %s", tstrerror(terrno), GET_TASKID(pTaskInfo));
        continue;
      }
      int32_t startOff = (pageIdx == pGroupResInfo->pageIndex && pGroupResInfo->pageOffset > 0)
                             ? pGroupResInfo->pageOffset
                             : (int32_t)sizeof(SFilePage);
      for (int32_t off = startOff; off + resultRowSize <= page->num; off += resultRowSize) {
        SResultRow* pRow = (SResultRow*)((char*)page + off);
        cleanupResultRowFunctionState(pSup, pRow);
      }
      releaseBufPage(pBuf, page);
    }
    for (int32_t i = 0; i < pSup->numOfExprs; ++i) {
      pSup->pCtx[i].resultInfo = NULL;
    }
    return;
  }

  // begin from last iter
  void*   pData = pGroupResInfo->dataPos;
  int32_t iter = pGroupResInfo->iter;
  while ((pData = tSimpleHashIterate(pHashmap, pData, &iter)) != NULL) {
    SResultRowPosition* pos = pData;

    SFilePage* page = getBufPage(pBuf, pos->pageId);
    if (page == NULL) {
      qError("failed to get buffer, code:%s, %s", tstrerror(terrno), GET_TASKID(pTaskInfo));
      continue;
    }

    SResultRow* pRow = (SResultRow*)((char*)page + pos->offset);

    cleanupResultRowFunctionState(pSup, pRow);

    releaseBufPage(pBuf, page);
  }

  // Hash traversal can reuse the cache frame of the saved binding. Do not let
  // context destruction revisit that address after the remaining rows are freed.
  for (int32_t i = 0; i < pSup->numOfExprs; ++i) {
    pSup->pCtx[i].resultInfo = NULL;
  }
}

void cleanupResultInfo(SExecTaskInfo* pTaskInfo, SExprSupp* pSup, SGroupResInfo* pGroupResInfo,
                       SAggSupporter *pAggSup, bool cleanGroupResInfo) {
  if (cleanGroupResInfo) {
    cleanupResultInfoInGroupResInfo(pTaskInfo, pSup, pAggSup->pResultBuf, pGroupResInfo);
  } else {
    cleanupResultInfoInHashMap(pTaskInfo, pSup, pAggSup->pResultBuf, pGroupResInfo, pAggSup->pResultRowHashTable,
                               pAggSup->resultRowSize);
  }
}
void cleanupAggSup(SAggSupporter* pAggSup) {
  taosMemoryFreeClear(pAggSup->keyBuf);
  tSimpleHashCleanup(pAggSup->pResultRowHashTable);
  destroyDiskbasedBuf(pAggSup->pResultBuf);
  memset(pAggSup, 0, sizeof(SAggSupporter));
}

static int32_t initAggSupImpl(SExprSupp* pSup, SAggSupporter* pAggSup, SExprInfo* pExprInfo, int32_t numOfCols,
                              size_t keyBufSize, const char* pkey, void* pState, SFunctionStateStore* pStore,
                              int64_t minInMemBufSize) {
  int32_t code = initExprSupp(pSup, pExprInfo, numOfCols, pStore);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  code = doInitAggInfoSup(pAggSup, pSup->pCtx, numOfCols, keyBufSize, pkey, minInMemBufSize);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  for (int32_t i = 0; i < numOfCols; ++i) {
    pSup->pCtx[i].hasWindowOrGroup = pSup->hasWindowOrGroup;
    pSup->pCtx[i].hasWindow= pSup->hasWindow;
    if (pState) {
      pSup->pCtx[i].saveHandle.pBuf = NULL;
      pSup->pCtx[i].saveHandle.pState = pState;
      pSup->pCtx[i].exprIdx = i;
    } else {
      pSup->pCtx[i].saveHandle.pBuf = pAggSup->pResultBuf;
    }
  }

  return TSDB_CODE_SUCCESS;
}

int32_t initAggSup(SExprSupp* pSup, SAggSupporter* pAggSup, SExprInfo* pExprInfo, int32_t numOfCols, size_t keyBufSize,
                   const char* pkey, void* pState, SFunctionStateStore* pStore) {
  return initAggSupImpl(pSup, pAggSup, pExprInfo, numOfCols, keyBufSize, pkey, pState, pStore, 0);
}

int32_t initAggSupWithMemBudget(SExprSupp* pSup, SAggSupporter* pAggSup, SExprInfo* pExprInfo, int32_t numOfCols,
                                size_t keyBufSize, const char* pkey, void* pState, SFunctionStateStore* pStore,
                                int64_t minInMemBufSize) {
  return initAggSupImpl(pSup, pAggSup, pExprInfo, numOfCols, keyBufSize, pkey, pState, pStore, minInMemBufSize);
}

int32_t applyAggFunctionOnPartialTuples(SExecTaskInfo* taskInfo, SqlFunctionCtx* pCtx, SColumnInfoData* pTimeWindowData,
                                        int32_t offset, int32_t forwardStep, int32_t numOfTotal, int32_t numOfOutput) {
  int32_t code = TSDB_CODE_SUCCESS, lino = 0;
  for (int32_t k = 0; k < numOfOutput; ++k) {
    // keep it temporarily
    SFunctionCtxStatus status = {0};
    functionCtxSave(&pCtx[k], &status);

    pCtx[k].input.startRowIndex = offset;
    pCtx[k].input.numOfRows = forwardStep;

    // not a whole block involved in query processing, statistics data can not be used
    // NOTE: the original value of isSet have been changed here
    if (pCtx[k].input.colDataSMAIsSet && forwardStep < numOfTotal) {
      pCtx[k].input.colDataSMAIsSet = false;
    }

    if (pCtx[k].functionId == -1) {
      SResultRowEntryInfo* pEntryInfo = GET_RES_INFO(&pCtx[k]);
      SColumnInfoData*     pColInfoData = pCtx[k].input.pData[0];
      int32_t              rowIndex = offset < numOfTotal ? offset : 0;

      if (pColInfoData != NULL && rowIndex >= 0 && rowIndex < numOfTotal &&
          !colDataIsNull(pColInfoData, numOfTotal, rowIndex, NULL)) {
        char* dest = GET_ROWCELL_INTERBUF(pEntryInfo);
        char* data = colDataGetData(pColInfoData, rowIndex);

        if (IS_VAR_DATA_TYPE(pColInfoData->info.type)) {
          // The interbuf cell is sized by the expression's declared result width; a
          // virtual table column may carry a value wider than declared (the full source
          // value is returned by design) -- refuse to overrun it.
          code = copyVarLenCellChecked(dest, pColInfoData->info.type, data,
                                       (int32_t)pCtx[k].resDataInfo.interBufSize, NULL);
          if (TSDB_CODE_SUCCESS != code) {
            TAOS_CHECK_EXIT(code);
          }
        } else {
          memcpy(dest, data, pColInfoData->info.bytes);
        }

        pEntryInfo->isNullRes = 0;
      } else {
        pEntryInfo->isNullRes = 1;
      }

      pEntryInfo->numOfRes = 1;
    } else if (fmIsPlaceHolderFunc(pCtx[k].functionId)) {
      SResultRowEntryInfo* pEntryInfo = GET_RES_INFO(&pCtx[k]);
      char* p = GET_ROWCELL_INTERBUF(pEntryInfo);

      TAOS_CHECK_EXIT(fmSetStreamPseudoFuncParamVal(pCtx[k].functionId, pCtx[k].pExpr->base.pParamList, &taskInfo->pStreamRuntimeInfo->funcInfo));

      SValueNode *valueNode = (SValueNode *)nodesListGetNode(pCtx[k].pExpr->base.pParamList, 0);
      pEntryInfo->isNullRes = 0;
      if (TSDB_DATA_TYPE_NULL == valueNode->node.resType.type || valueNode->isNull) {
        pEntryInfo->isNullRes = 1;
      } else if (IS_VAR_DATA_TYPE(pCtx[k].pExpr->base.resSchema.type)){
        void* v = nodesGetValueFromNode(valueNode);
        memcpy(p, v, varDataTLen(v));
      } else {
        memcpy(p, nodesGetValueFromNode(valueNode), pCtx[k].pExpr->base.resSchema.bytes);
      }
      
      pEntryInfo->numOfRes = 1;
    } else if (pCtx[k].isPseudoFunc) {
      SResultRowEntryInfo* pEntryInfo = GET_RES_INFO(&pCtx[k]);

      char* p = GET_ROWCELL_INTERBUF(pEntryInfo);

      SColumnInfoData idata = {0};
      idata.info.type = TSDB_DATA_TYPE_BIGINT;
      idata.info.bytes = tDataTypes[TSDB_DATA_TYPE_BIGINT].bytes;
      idata.pData = p;

      SScalarParam out = {.columnData = &idata};
      SScalarParam tw = {.numOfRows = 5, .columnData = pTimeWindowData};
      TAOS_CHECK_EXIT(pCtx[k].sfp.process(&tw, 1, &out));
      pEntryInfo->isNullRes = colDataIsNull_s(&idata, 0);
      pEntryInfo->numOfRes = 1;
    } else {
      if (functionNeedToExecute(&pCtx[k]) && pCtx[k].fpSet.process != NULL) {
        if ((&pCtx[k])->input.pData[0] == NULL) {
          code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
          qError("%s apply functions error, input data is NULL.", GET_TASKID(taskInfo));
        } else {
          code = pCtx[k].fpSet.process(&pCtx[k]);
        }

        if (code != TSDB_CODE_SUCCESS) {
          if (pCtx[k].fpSet.cleanup != NULL) {
            pCtx[k].fpSet.cleanup(&pCtx[k]);
          }
          TAOS_CHECK_EXIT(code);
        }
      }

      // restore it
      functionCtxRestore(&pCtx[k], &status);
    }
  }

_exit:

  if (code) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    taskInfo->code = code;
  }

  return code;
}

void functionCtxSave(SqlFunctionCtx* pCtx, SFunctionCtxStatus* pStatus) {
  pStatus->hasAgg = pCtx->input.colDataSMAIsSet;
  pStatus->numOfRows = pCtx->input.numOfRows;
  pStatus->startOffset = pCtx->input.startRowIndex;
}

void functionCtxRestore(SqlFunctionCtx* pCtx, SFunctionCtxStatus* pStatus) {
  pCtx->input.colDataSMAIsSet = pStatus->hasAgg;
  pCtx->input.numOfRows = pStatus->numOfRows;
  pCtx->input.startRowIndex = pStatus->startOffset;
}

static int32_t resetAggregateOperatorState(SOperatorInfo* pOper) {
  SAggOperatorInfo* pAgg = pOper->info;
  SAggPhysiNode*   pAggNode = (SAggPhysiNode*)pOper->pPhyNode;
  
  pOper->status = OP_NOT_OPENED;
  size_t keyBufSize = sizeof(int64_t) + sizeof(int64_t) + POINTER_BYTES;
  SExecTaskInfo*  pTaskInfo = pOper->pTaskInfo;
  cleanupResultInfo(pTaskInfo, &pOper->exprSupp, &pAgg->groupResInfo, &pAgg->aggSup,
                      pAgg->cleanGroupResInfo);
  cleanupGroupResInfo(&pAgg->groupResInfo);
  resetBasicOperatorState(&pAgg->binfo);
  blockDataCleanup(pAgg->pMergedRes);
  pAgg->hasPendingResult = false;
  
  pAgg->pNewGroupBlock = NULL;

  int32_t code = resetAggSup(&pOper->exprSupp, &pAgg->aggSup, pTaskInfo, pAggNode->pAggFuncs, pAggNode->pGroupKeys,
    keyBufSize, pTaskInfo->id.str, NULL, &pTaskInfo->storageAPI.functionStore);

  if (code == 0) {
    code = resetExprSupp(&pAgg->scalarExprSup, pTaskInfo, pAggNode->pExprs, NULL,
                          &pTaskInfo->storageAPI.functionStore);
  }

  pAgg->groupId = UINT64_MAX;
  pAgg->cleanGroupResInfo = false;
  pAgg->hasValidBlock = false;
  return 0;
}
