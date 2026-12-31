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

#include "executorInt.h"
#include "blockHandoff.h"
#include "executor.h"
#include "function.h"
#include "filter.h"
#include "operator.h"
#include "osTime.h"
#include "query.h"
#include "querytask.h"
#include "storageapi.h"
#include "taoserror.h"
#include "tdatablock.h"
#include "tdef.h"
#include "tglobal.h"
#include "tutil.h"

static int32_t optrGetNextFnWithExecRecord(SOperatorInfo* pOperator,
                                           SSDataBlock** pResBlock);
static int32_t optrGetNextExtFnWithExecRecord(SOperatorInfo* pOperator,
                                              SOperatorParam* pParam,
                                              SSDataBlock** pResBlock);
static int32_t optrResetStateFnWithExecRecord(SOperatorInfo* pParam);

static int32_t createParaSliceTableRuntime(SExecTaskInfo* pTaskInfo, const SPhysiNode* pPhyNode,
                                           SScanTableRuntime** ppRuntime) {
  if (pTaskInfo == NULL || pPhyNode == NULL || ppRuntime == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  *ppRuntime = NULL;
  if (pTaskInfo->pScanSlices == NULL) {
    return TSDB_CODE_SUCCESS;
  }
  if (pPhyNode->pOutputDataBlockDesc == NULL) {
    qError("%s missing physical scan data block descriptor, %s", __func__, GET_TASKID(pTaskInfo));
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }

  int64_t scanNodeId = pPhyNode->pOutputDataBlockDesc->dataBlockId;
  SScanTableListSlice* pScanSlice = taosHashGet(pTaskInfo->pScanSlices, &scanNodeId, sizeof(scanNodeId));
  if (pScanSlice == NULL) {
    qError("%s missing immutable scan slice, scanNodeId:%" PRId64 ", %s", __func__, scanNodeId,
           GET_TASKID(pTaskInfo));
    return TSDB_CODE_INVALID_PARA;
  }

  return qCreateScanTableRuntime(&pScanSlice->slice, ppRuntime);
}

SOperatorFpSet createOperatorFpSet(__optr_open_fn_t openFn, __optr_fn_t nextFn, __optr_fn_t cleanup,
                                   __optr_close_fn_t closeFn, __optr_reqBuf_fn_t reqBufFn, __optr_explain_fn_t explain,
                                   __optr_get_ext_fn_t nextExtFn, __optr_notify_fn_t notifyFn) {
  SOperatorFpSet fpSet = {
      ._openFn = openFn,
      ._nextFn = nextFn,
      .getNextFn = (nextFn != NULL) ? optrGetNextFnWithExecRecord : NULL,
      .cleanupFn = cleanup,
      .closeFn = closeFn,
      .reqBufFn = reqBufFn,
      .getExplainFn = explain,
      ._nextExtFn = nextExtFn,
      .getNextExtFn = (nextExtFn != NULL) ? optrGetNextExtFnWithExecRecord : NULL,
      .notifyFn = notifyFn,
      .releaseStreamStateFn = NULL,
      .reloadStreamStateFn = NULL,
      ._resetFn = NULL,
      .resetStateFn = NULL,
      // Every operator starts without block-handoff capability. A constructor that supports it
      // must call setOperatorRefillResultFn(); anything else fails loudly if the plan asks for
      // TRANSFER, instead of silently degrading to a copy.
      .refillResultFn = optrRefillUnsupported,
  };

  return fpSet;
}

static int32_t optrGetNextFnWithExecRecord(SOperatorInfo* pOperator,
                                           SSDataBlock** pResBlock) {
  QRY_PARAM_CHECK(pResBlock);

  recordOpExecBegin(pOperator);
  int32_t code = pOperator->fpSet._nextFn(pOperator, pResBlock);
  size_t  rows = (TSDB_CODE_SUCCESS == code && *pResBlock != NULL) ?
                 (*pResBlock)->info.rows : 0;
  recordOpExecEnd(pOperator, rows);
  return code;
}

static int32_t optrGetNextExtFnWithExecRecord(SOperatorInfo* pOperator,
                                              SOperatorParam* pParam,
                                              SSDataBlock** pResBlock) {
  QRY_PARAM_CHECK(pResBlock);

  recordOpExecBegin(pOperator);
  int32_t code = pOperator->fpSet._nextExtFn(pOperator, pParam, pResBlock);
  size_t  rows = (TSDB_CODE_SUCCESS == code && *pResBlock != NULL) ?
                 (*pResBlock)->info.rows : 0;
  recordOpExecEnd(pOperator, rows);
  return code;
}

static int32_t optrResetStateFnWithExecRecord(SOperatorInfo* pOperator) {
  int32_t code = pOperator->fpSet._resetFn(pOperator);
  resetOperatorCostInfo(pOperator);
  return code;
}

void setOperatorStreamStateFn(SOperatorInfo* pOperator, __optr_state_fn_t relaseFn, __optr_state_fn_t reloadFn) {
  pOperator->fpSet.releaseStreamStateFn = relaseFn;
  pOperator->fpSet.reloadStreamStateFn = reloadFn;
}

void setOperatorResetStateFn(SOperatorInfo* pOperator, __optr_reset_state_fn_t resetFn) {
  pOperator->fpSet._resetFn = resetFn;
  pOperator->fpSet.resetStateFn = (resetFn != NULL) ? optrResetStateFnWithExecRecord : NULL;
}

void setOperatorRowStateCleanupFn(SOperatorInfo* pOperator, __optr_close_fn_t cleanupFn) {
  pOperator->fpSet.rowStateCleanupFn = cleanupFn;
}

// A stream Runner task runs on a snode, which has no vnode attached: stRunnerBuildTask()
// builds the task from a zeroed SReadHandle, so the task's storage API carries no meta reader.
// TagRefSource must then resolve the referenced tags over RPC instead of scanning local meta.
// createOperator() uses this predicate to choose the execution path; buildTagRefSourceScanNode()
// keeps its own full three-pointer check as defence in depth on the local path only.
static bool tagRefSourceNeedsRemoteResolve(SExecTaskInfo* pTaskInfo) {
  return pTaskInfo != NULL && pTaskInfo->storageAPI.metaReaderFn.initReader == NULL;
}

static int32_t buildTagRefSourceScanNode(SReadHandle* pHandle, STagRefSourcePhysiNode* pTagRefSourceNode,
                                         SExecTaskInfo* pTaskInfo, SScanPhysiNode* pScanNode) {
  if (pHandle == NULL || pTagRefSourceNode == NULL || pTaskInfo == NULL || pScanNode == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  SMetaReader  mr = {0};
  SStorageAPI* pAPI = &pTaskInfo->storageAPI;

  // Defence in depth: this builder reaches every meta reader entry point below, so verify the
  // whole set instead of only the one used to make the remote/local decision. getTableEntryByUid
  // and metaFn.extractTagVal are checked as well because tagRefSourceScanOneTable() needs them
  // once the table list has been built.
  if (pAPI->metaReaderFn.initReader == NULL || pAPI->metaReaderFn.clearReader == NULL ||
      pAPI->metaReaderFn.getTableEntryByName == NULL || pAPI->metaReaderFn.getTableEntryByUid == NULL ||
      pAPI->metaFn.extractTagVal == NULL) {
    qError("%s: storage API not initialized, a TagRefSource plan cannot be executed here", __func__);
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }

  pAPI->metaReaderFn.initReader(&mr, pHandle->vnode, META_READER_LOCK, &pAPI->metaFn, pHandle->txnId);
  int32_t code = pAPI->metaReaderFn.getTableEntryByName(&mr, pTagRefSourceNode->sourceTableName.tname);
  if (code != TSDB_CODE_SUCCESS) {
    pAPI->metaReaderFn.clearReader(&mr);
    return code;
  }

  memset(pScanNode, 0, sizeof(*pScanNode));
  pScanNode->pScanCols = pTagRefSourceNode->pScanCols;
  pScanNode->uid = mr.me.uid;
  pScanNode->tableType = mr.me.type;
  pScanNode->tableName = pTagRefSourceNode->sourceTableName;
  if (mr.me.type == TSDB_CHILD_TABLE || mr.me.type == TSDB_VIRTUAL_CHILD_TABLE) {
    pScanNode->suid = mr.me.ctbEntry.suid;
  } else {
    pScanNode->suid = pTagRefSourceNode->sourceSuid;
  }

  pAPI->metaReaderFn.clearReader(&mr);
  return TSDB_CODE_SUCCESS;
}

int32_t optrDummyOpenFn(SOperatorInfo* pOperator) {
  OPTR_SET_OPENED(pOperator);
  return TSDB_CODE_SUCCESS;
}

int32_t appendDownstream(SOperatorInfo* p, SOperatorInfo** pDownstream, int32_t num) {
  p->pDownstream = taosMemoryCalloc(1, num * POINTER_BYTES);
  if (p->pDownstream == NULL) {
    return terrno;
  }

  memcpy(p->pDownstream, pDownstream, num * POINTER_BYTES);
  p->numOfDownstream = num;
  p->numOfRealDownstream = num;
  return TSDB_CODE_SUCCESS;
}

void setOperatorCompleted(SOperatorInfo* pOperator) {
  pOperator->status = OP_EXEC_DONE;
  setTaskStatus(pOperator->pTaskInfo, TASK_COMPLETED);
}

void setOperatorInfo(SOperatorInfo* pOperator, const char* name, int32_t type, bool blocking, int32_t status,
                     void* pInfo, SExecTaskInfo* pTaskInfo) {
  pOperator->name = (char*)name;
  pOperator->operatorType = type;
  pOperator->blocking = blocking;
  pOperator->status = status;
  pOperator->info = pInfo;
  pOperator->pTaskInfo = pTaskInfo;
}

// each operator should be set their own function to return total cost buffer
int32_t optrDefaultBufFn(SOperatorInfo* pOperator) {
  if (pOperator->blocking) {
    return -1;
  } else {
    return 0;
  }
}


typedef enum {
  OPTR_FN_RET_CONTINUE = 0x1,
  OPTR_FN_RET_ABORT = 0x2,
} ERetType;

typedef struct STraverParam {
  void*   pRet;
  int32_t code;
  void*   pParam;
} STraverParam;

// iterate the operator tree helper
typedef ERetType (*optr_fn_t)(SOperatorInfo* pOperator, STraverParam* pParam, const char* pIdstr);

void traverseOperatorTree(SOperatorInfo* pOperator, optr_fn_t fn, STraverParam* pParam, const char* id) {
  if (pOperator == NULL) {
    return;
  }

  ERetType ret = fn(pOperator, pParam, id);
  if (ret == OPTR_FN_RET_ABORT || pParam->code != TSDB_CODE_SUCCESS) {
    return;
  }

  for (int32_t i = 0; i < pOperator->numOfDownstream; ++i) {
    traverseOperatorTree(pOperator->pDownstream[i], fn, pParam, id);
    if (pParam->code != 0) {
      break;
    }
  }
}

ERetType extractOperatorInfo(SOperatorInfo* pOperator, STraverParam* pParam, const char* pIdStr) {
  STraverParam* p = pParam;
  if (pOperator->operatorType == *(int32_t*)p->pParam) {
    p->pRet = pOperator;
    return OPTR_FN_RET_ABORT;
  } else {
    return OPTR_FN_RET_CONTINUE;
  }
}

// QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN
int32_t extractOperatorInTree(SOperatorInfo* pOperator, int32_t type, const char* id, SOperatorInfo** pOptrInfo) {
  QRY_PARAM_CHECK(pOptrInfo);

  if (pOperator == NULL) {
    qError("invalid operator, failed to find tableScanOperator %s", id);
    return TSDB_CODE_STREAM_INTERNAL_ERROR;
  }

  STraverParam p = {.pParam = &type, .pRet = NULL};
  traverseOperatorTree(pOperator, extractOperatorInfo, &p, id);
  if (p.code == 0) {
    *pOptrInfo = p.pRet;
  }
  return p.code;
}

typedef struct SExtScanInfo {
  int32_t order;
  int32_t scanFlag;
  int32_t inheritUsOrder;
} SExtScanInfo;

static ERetType extractScanInfo(SOperatorInfo* pOperator, STraverParam* pParam, const char* pIdStr) {
  int32_t       type = pOperator->operatorType;
  SExtScanInfo* pInfo = pParam->pParam;

  if (type == QUERY_NODE_PHYSICAL_PLAN_SYSTABLE_SCAN || type == QUERY_NODE_PHYSICAL_PLAN_STREAM_SCAN ||
      type == QUERY_NODE_PHYSICAL_PLAN_TAG_SCAN || type == QUERY_NODE_PHYSICAL_PLAN_BLOCK_DIST_SCAN ||
      type == QUERY_NODE_PHYSICAL_PLAN_LAST_ROW_SCAN || type == QUERY_NODE_PHYSICAL_PLAN_TABLE_COUNT_SCAN ||
      type == QUERY_NODE_PHYSICAL_PLAN_TABLE_COUNT_SCAN_BY_TYPE) {
    pInfo->order = TSDB_ORDER_ASC;
    pInfo->scanFlag = MAIN_SCAN;
    return OPTR_FN_RET_ABORT;
  } else if (type == QUERY_NODE_PHYSICAL_PLAN_EXCHANGE) {
    if (!pInfo->inheritUsOrder) {
      pInfo->order = TSDB_ORDER_ASC;
    }
    pInfo->scanFlag = MAIN_SCAN;
    return OPTR_FN_RET_ABORT;
  } else if (type == QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN) {
    STableScanInfo* pTableScanInfo = pOperator->info;
    pInfo->order = pTableScanInfo->base.cond.order;
    pInfo->scanFlag = pTableScanInfo->base.scanFlag;
    return OPTR_FN_RET_ABORT;
  } else if (type == QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN) {
    STableMergeScanInfo* pTableScanInfo = pOperator->info;
    pInfo->order = pTableScanInfo->base.cond.order;
    pInfo->scanFlag = pTableScanInfo->base.scanFlag;
    return OPTR_FN_RET_ABORT;
  } else {
    return OPTR_FN_RET_CONTINUE;
  }
}

int32_t getTableScanInfo(SOperatorInfo* pOperator, int32_t* order, int32_t* scanFlag, bool inheritUsOrder) {
  SExtScanInfo info = {.inheritUsOrder = inheritUsOrder, .order = *order};
  STraverParam p = {.pParam = &info};

  traverseOperatorTree(pOperator, extractScanInfo, &p, NULL);
  *order = info.order;
  *scanFlag = info.scanFlag;

  if (p.code == TSDB_CODE_SUCCESS) {
    if (!(*order == TSDB_ORDER_ASC || *order == TSDB_ORDER_DESC)) {
      qError("operator failed at: %s:%d", __func__, __LINE__);
      p.code = TSDB_CODE_INVALID_PARA;
    }
  }
  return p.code;
}

static ERetType doStopDataReader(SOperatorInfo* pOperator, STraverParam* pParam, const char* pIdStr) {
  SStorageAPI* pAPI = pParam->pParam;
  if (pOperator->operatorType == QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN) {
    STableScanInfo* pInfo = pOperator->info;

    if (pInfo->base.dataReader != NULL) {
      pAPI->tsdReader.tsdReaderNotifyClosing(pInfo->base.dataReader);
    }
    return OPTR_FN_RET_ABORT;
  } else if (pOperator->operatorType == QUERY_NODE_PHYSICAL_PLAN_STREAM_SCAN) {
    STmqQueryScanInfo* pInfo = pOperator->info;

    if (pInfo->pTableScanOp != NULL) {
      STableScanInfo* pTableScanInfo = pInfo->pTableScanOp->info;
      if (pTableScanInfo != NULL && pTableScanInfo->base.dataReader != NULL) {
        pAPI->tsdReader.tsdReaderNotifyClosing(pTableScanInfo->base.dataReader);
      }
    }

    return OPTR_FN_RET_ABORT;
  }

  return OPTR_FN_RET_CONTINUE;
}

int32_t stopTableScanOperator(SOperatorInfo* pOperator, const char* pIdStr, SStorageAPI* pAPI) {
  STraverParam p = {.pParam = pAPI};
  traverseOperatorTree(pOperator, doStopDataReader, &p, pIdStr);
  return p.code;
}

/*
 * Common tail for every operator the tree builder produces.
 *
 * Two things happen here, and both must happen for every operator, not just the ones whose
 * constructor remembered to do them:
 *
 *   1. pPhyNode is published. Every framework-level decision (block handoff refill, result block
 *      identity, explain output) reads it, so a constructor that forgets to set it silently
 *      disables all of them.
 *   2. The plan's block handoff decision is checked against the operator's actual capability. A
 *      plan that says TRANSFER on an operator without a refill hook fails here, at construction
 *      time, instead of corrupting memory later. There is no fallback.
 */
static int32_t optrAdoptPhyNode(SOperatorInfo* pOperator, SPhysiNode* pPhyNode, int16_t resultBlockId) {
  if (pOperator == NULL) {
    return TSDB_CODE_SUCCESS;
  }

  pOperator->pPhyNode = pPhyNode;
  pOperator->resultDataBlockId = resultBlockId;

  int32_t code = optrVerifyBlockHandoffSupport(pOperator, pPhyNode);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  if (pOperator->pBlockPool == NULL && pOperator->pTaskInfo != NULL) {
    pOperator->pBlockPool = &pOperator->pTaskInfo->blockPool;
  }
  return TSDB_CODE_SUCCESS;
}

// The child is the completed LEFT JOIN. A missing group already has a
// typed NULL candidate. Only rows reaching this scalar call are checked.
typedef struct {
  int16_t countSlotId;
  int16_t valueSlotId;
} SScalarCheckOperatorInfo;

static void destroyScalarCheckInfo(void* info) { taosMemoryFree(info); }

static int32_t nextScalarCheck(SOperatorInfo* op, SSDataBlock** result) {
  const SScalarCheckOperatorInfo* info = op->info;
  *result = NULL;
  for (;;) {
    SSDataBlock* block = NULL;
    int32_t code = getNextBlockFromDownstreamChecked(op, 0, true, &block);
    if (code) T_LONG_JMP(op->pTaskInfo->env, code);
    if (block == NULL) {
      setOperatorCompleted(op);
      return TSDB_CODE_SUCCESS;
    }
    SColumnInfoData* col = taosArrayGet(block->pDataBlock, info->countSlotId);
    SColumnInfoData* candidate = taosArrayGet(block->pDataBlock, info->valueSlotId);
    if (!candidate || !col || col->info.type != TSDB_DATA_TYPE_BIGINT)
      T_LONG_JMP(op->pTaskInfo->env, TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR);
    for (int32_t row = 0; row < block->info.rows; ++row) {
      int64_t rows = colDataIsNull_s(col, row) ? 0 : GET_INT64_VAL(colDataGetData(col, row));
      if (rows > 1) T_LONG_JMP(op->pTaskInfo->env, TSDB_CODE_PAR_INVALID_SCALAR_SUBQ_RES_ROWS);
      if (rows == 0) colDataSetNULL(candidate, row);
    }
    code = doFilter(block, op->exprSupp.pFilterInfo, NULL, NULL);
    if (code) T_LONG_JMP(op->pTaskInfo->env, code);
    if (block->info.rows) {
      *result = block;
      return TSDB_CODE_SUCCESS;
    }
  }
}

static int32_t createScalarCheck(SScalarCheckPhysiNode* check, SOperatorInfo* child,
                                 SExecTaskInfo* task, SOperatorInfo** result) {
  SNode* count = nodesListGetNode(check->pProjections, 0);
  SNode* value = nodesListGetNode(check->pProjections, 1);
  if (LIST_LENGTH(check->pProjections) != 2 || !value || nodeType(value) != QUERY_NODE_COLUMN ||
      ((SColumnNode*)value)->slotId < 0 || !count || nodeType(count) != QUERY_NODE_COLUMN ||
      ((SColumnNode*)count)->slotId < 0 || ((SColumnNode*)count)->node.resType.type != TSDB_DATA_TYPE_BIGINT)
    return TSDB_CODE_QRY_INVALID_MSG;
  SScalarCheckOperatorInfo slots = {.countSlotId = ((SColumnNode*)count)->slotId,
                                    .valueSlotId = ((SColumnNode*)value)->slotId};
  SOperatorInfo* op = taosMemoryCalloc(1, sizeof(SOperatorInfo));
  if (!op) return terrno;
  SScalarCheckOperatorInfo* info = taosMemoryMalloc(sizeof(*info));
  if (info == NULL) {
    int32_t code = terrno;
    taosMemoryFree(op);
    return code;
  }
  *info = slots;
  op->pPhyNode = check;
  setOperatorInfo(op, "Scalar Row Check", QUERY_NODE_PHYSICAL_PLAN_SCALAR_CHECK, false, OP_NOT_OPENED, info, task);
  initOperatorCostInfo(op);
  op->fpSet = createOperatorFpSet(optrDummyOpenFn, nextScalarCheck, NULL, destroyScalarCheckInfo, optrDefaultBufFn, NULL,
                                  optrDefaultGetNextExtFn, NULL);
  int32_t code = filterInitFromNode(check->node.pConditions, &op->exprSupp.pFilterInfo, 0, NULL);
  if (!code) code = appendDownstream(op, &child, 1);
  if (code) destroyOperator(op);
  else *result = op;
  return code;
}

static SNode* operatorScanTagCond(const SScanPhysiNode* pScan, SNode* pFallback) {
  return (NULL != pScan && pScan->tagCondOnScans) ? pScan->pTagCond : pFallback;
}

static SNode* operatorScanTagIndexCond(const SScanPhysiNode* pScan, SNode* pFallback) {
  return (NULL != pScan && pScan->tagCondOnScans) ? pScan->pTagIndexCond : pFallback;
}

int32_t createOperator(SPhysiNode* pPhyNode, SExecTaskInfo* pTaskInfo, SReadHandle* pHandle, SNode* pTagCond,
                       SNode* pTagIndexCond, const char* pUser, const char* dbname, SOperatorInfo** pOptrInfo,
                       EOPTR_EXEC_MODEL model) {
  QRY_PARAM_CHECK(pOptrInfo);

  int32_t     code = 0;
  int32_t     type = nodeType(pPhyNode);
  const char* idstr = GET_TASKID(pTaskInfo);

  // Capture dataBlockId before any heap allocations.  On the mnode (16+ concurrent query
  // threads), a concurrent nodesDestroyNode() can free pPhyNode's heap block while an
  // internal calloc() (e.g. taosArrayInit for column data) picks up the same coalesced
  // address and zero-fills it. Reading the id here -- before any operator constructor runs
  // -- guarantees we hold the correct value even if pPhyNode is later corrupted.
  if (pPhyNode->pOutputDataBlockDesc == NULL) {
    qError("%s %s: pPhyNode->pOutputDataBlockDesc is NULL, type=%d", __func__, idstr, type);
    pTaskInfo->code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  int16_t resultBlockId = pPhyNode->pOutputDataBlockDesc->dataBlockId;

  if (pPhyNode->pChildren == NULL || LIST_LENGTH(pPhyNode->pChildren) == 0) {
    SOperatorInfo* pOperator = NULL;
    if (QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN == type) {
      STableScanPhysiNode* pTableScanNode = (STableScanPhysiNode*)pPhyNode;
      // NOTE: this is an patch to fix the physical plan
      // TODO remove it later
      if (pTableScanNode->scan.node.pLimit != NULL) {
        pTableScanNode->groupSort = true;
      }

      SScanTableRuntime* pTableRuntime = NULL;
      code = createParaSliceTableRuntime(pTaskInfo, pPhyNode, &pTableRuntime);
      if (code != TSDB_CODE_SUCCESS) {
        pTaskInfo->code = code;
        return code;
      }
      STableListInfo* pTableListInfo = NULL == pTableRuntime ? NULL : pTableRuntime->pLegacy;
      bool            tableListFromParaSlice = NULL != pTableRuntime;
      if (pTableListInfo == NULL) {
        pTableListInfo = tableListCreate();
        if (!pTableListInfo) {
          pTaskInfo->code = terrno;
          qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(terrno));
          return terrno;
        }
      }

      // Virtual stable scans should not resolve queried schema from local uid metadata here.
      if (!pTableScanNode->scan.virtualStableScan) {
        code = initQueriedTableSchemaInfo(pHandle, &pTableScanNode->scan, dbname, pTaskInfo);
        if (code) {
          pTaskInfo->code = code;
          if (NULL != pTableRuntime) {
            qDestroyScanTableRuntime(pTableRuntime);
          } else {
            tableListDestroy(pTableListInfo);
          }
          return code;
        }
      }

      if (pTableScanNode->scan.node.dynamicOp) {
        if (tableListFromParaSlice) {
          qDestroyScanTableRuntime(pTableRuntime);
          qError("%s does not support dynamic scan with immutable parallel slice, %s", __func__, idstr);
          return TSDB_CODE_INVALID_PARA;
        }
        pTaskInfo->dynamicTask = true;
        pTableListInfo->idInfo.suid = pTableScanNode->scan.suid;
        pTableListInfo->idInfo.tableType = pTableScanNode->scan.tableType;
      } else if (!tableListFromParaSlice) {
        code = createScanTableListInfo(&pTableScanNode->scan, pTableScanNode->pGroupTags, pTableScanNode->groupSort,
                                       pHandle, pTableListInfo,
                                       operatorScanTagCond(&pTableScanNode->scan, pTagCond),
                                       operatorScanTagIndexCond(&pTableScanNode->scan, pTagIndexCond), pTaskInfo, NULL);
        if (code) {
          pTaskInfo->code = code;
          tableListDestroy(pTableListInfo);
          qError("failed to createScanTableListInfo, code:%s, %s", tstrerror(code), idstr);
          return code;
        }
      }

      code = createTableScanOperatorInfo(pTableScanNode, pHandle, pTableListInfo, pTaskInfo, &pOperator);
      if (NULL == pOperator || code != 0) {
        pTaskInfo->code = code;
        if (NULL != pTableRuntime) {
          qDestroyScanTableRuntime(pTableRuntime);
        } else {
          tableListDestroy(pTableListInfo);
        }
        return code;
      }

      STableScanInfo* pScanInfo = pOperator->info;
      pScanInfo->base.pTableRuntime = pTableRuntime;
      pScanInfo->base.tableListFromParaSlice = tableListFromParaSlice;
      pTaskInfo->cost.pRecoder = &pScanInfo->base.readRecorder;
    } else if (QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN == type) {
      STableMergeScanPhysiNode* pTableScanNode = (STableMergeScanPhysiNode*)pPhyNode;
      SScanTableRuntime*        pTableRuntime = NULL;
      code = createParaSliceTableRuntime(pTaskInfo, pPhyNode, &pTableRuntime);
      if (code != TSDB_CODE_SUCCESS) {
        pTaskInfo->code = code;
        return code;
      }
      STableListInfo* pTableListInfo = NULL == pTableRuntime ? NULL : pTableRuntime->pLegacy;
      bool            tableListFromParaSlice = NULL != pTableRuntime;
      if (pTableListInfo == NULL) {
        pTableListInfo = tableListCreate();
        if (!pTableListInfo) {
          pTaskInfo->code = terrno;
          qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(terrno));
          return terrno;
        }
      }

      if (pTableScanNode->scan.node.dynamicOp) {
        if (tableListFromParaSlice) {
          qDestroyScanTableRuntime(pTableRuntime);
          qError("%s does not support dynamic merge scan with immutable parallel slice, %s", __func__, idstr);
          return TSDB_CODE_INVALID_PARA;
        }
        pTaskInfo->dynamicTask = true;
        pTableListInfo->idInfo.suid = pTableScanNode->scan.suid;
        pTableListInfo->idInfo.tableType = pTableScanNode->scan.tableType;
      } else if (!tableListFromParaSlice) {
        code = createScanTableListInfo(&pTableScanNode->scan, pTableScanNode->pGroupTags, true, pHandle, pTableListInfo,
                                       operatorScanTagCond(&pTableScanNode->scan, pTagCond),
                                       operatorScanTagIndexCond(&pTableScanNode->scan, pTagIndexCond), pTaskInfo, NULL);
        if (code) {
          pTaskInfo->code = code;
          tableListDestroy(pTableListInfo);
          qError("failed to createScanTableListInfo, code:%s, %s", tstrerror(code), idstr);
          return code;
        }

        if (!pTableScanNode->scan.virtualStableScan) {
          code = initQueriedTableSchemaInfo(pHandle, &pTableScanNode->scan, dbname, pTaskInfo);
          if (code) {
            pTaskInfo->code = code;
            tableListDestroy(pTableListInfo);
            return code;
          }
        }
      }

      code = createTableMergeScanOperatorInfo(pTableScanNode, pHandle, pTableListInfo, pTaskInfo, &pOperator);
      if (NULL == pOperator || code != 0) {
        pTaskInfo->code = code;
        if (NULL != pTableRuntime) {
          qDestroyScanTableRuntime(pTableRuntime);
        } else {
          tableListDestroy(pTableListInfo);
        }
        return code;
      }

      STableMergeScanInfo* pScanInfo = pOperator->info;
      pScanInfo->base.pTableRuntime = pTableRuntime;
      pScanInfo->base.tableListFromParaSlice = tableListFromParaSlice;
      pTaskInfo->cost.pRecoder = &pScanInfo->base.readRecorder;
    } else if (QUERY_NODE_PHYSICAL_PLAN_EXCHANGE == type) {
      code = createExchangeOperatorInfo(pHandle ? pHandle->pMsgCb->clientRpc : NULL, (SExchangePhysiNode*)pPhyNode,
                                        pTaskInfo, &pOperator);
    } else if (QUERY_NODE_PHYSICAL_PLAN_STREAM_SCAN == type) {
      STableScanPhysiNode* pTableScanNode = (STableScanPhysiNode*)pPhyNode;
      STableListInfo*      pTableListInfo = tableListCreate();
      if (!pTableListInfo) {
        pTaskInfo->code = terrno;
        qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(terrno));
        return terrno;
      }

      SNode* pScanTagCond = operatorScanTagCond(&pTableScanNode->scan, pTagCond);
      SNode* pScanTagIndexCond = operatorScanTagIndexCond(&pTableScanNode->scan, pTagIndexCond);
      if (pHandle->vnode && (pTaskInfo->pSubplan->pVTables == NULL)) {
        code = createScanTableListInfo(&pTableScanNode->scan, pTableScanNode->pGroupTags, pTableScanNode->groupSort,
                                       pHandle, pTableListInfo, pScanTagCond, pScanTagIndexCond, pTaskInfo, NULL);
        if (code) {
          pTaskInfo->code = code;
          tableListDestroy(pTableListInfo);
          qError("failed to createScanTableListInfo, code:%s", tstrerror(code));
          return code;
        }
      }

      code = createTmqScanOperatorInfo(pHandle, pTableScanNode, pScanTagCond, pTableListInfo, pTaskInfo, &pOperator);
      if (code) {
        pTaskInfo->code = code;
        tableListDestroy(pTableListInfo);
        return code;
      }
    } else if (QUERY_NODE_PHYSICAL_PLAN_SYSTABLE_SCAN == type) {
      SSystemTableScanPhysiNode* pSysScanPhyNode = (SSystemTableScanPhysiNode*)pPhyNode;
      SNode* pScanTagCond = operatorScanTagCond(&pSysScanPhyNode->scan, pTagCond);
      SNode* pScanTagIndexCond = operatorScanTagIndexCond(&pSysScanPhyNode->scan, pTagIndexCond);
      if (pSysScanPhyNode->scan.node.dynamicOp) {
        pTaskInfo->dynamicTask = true;
      }
      if (pSysScanPhyNode->scan.virtualStableScan &&
          (!sysTableScanHasStreamRootUid(pHandle, &pSysScanPhyNode->scan) || pScanTagCond || pScanTagIndexCond)) {
        STableListInfo*           pTableListInfo = tableListCreate();
        if (!pTableListInfo) {
          pTaskInfo->code = terrno;
          qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(terrno));
          return terrno;
        }

        // Temporarily clear dynamicOp so createScanTableListInfo populates the table list.
        // The systable scan for ins_vc_cols needs the full child table list even when the
        // operator itself is dynamic (virtualChildTableNeedCollect depends on it).
        bool savedDynamicOp = pSysScanPhyNode->scan.node.dynamicOp;
        pSysScanPhyNode->scan.node.dynamicOp = false;
        code = createScanTableListInfo((SScanPhysiNode*)pSysScanPhyNode, NULL, false, pHandle, pTableListInfo,
                                       pScanTagCond, pScanTagIndexCond, pTaskInfo, NULL);
        pSysScanPhyNode->scan.node.dynamicOp = savedDynamicOp;
        if (code != TSDB_CODE_SUCCESS) {
          pTaskInfo->code = code;
          tableListDestroy(pTableListInfo);
          return code;
        }

        code = createSysTableScanOperatorInfo(pHandle, pSysScanPhyNode, pTableListInfo, pUser, pTaskInfo, &pOperator);
      } else {
        code = createSysTableScanOperatorInfo(pHandle, pSysScanPhyNode, NULL, pUser, pTaskInfo, &pOperator);
      }
    } else if (QUERY_NODE_PHYSICAL_PLAN_TABLE_COUNT_SCAN == type ||
               QUERY_NODE_PHYSICAL_PLAN_TABLE_COUNT_SCAN_BY_TYPE == type) {
      STableCountScanPhysiNode* pTblCountScanNode = (STableCountScanPhysiNode*)pPhyNode;
      code = createTableCountScanOperatorInfo(pHandle, pTblCountScanNode, pTaskInfo, &pOperator);
    } else if (QUERY_NODE_PHYSICAL_PLAN_TAG_SCAN == type) {
      STagScanPhysiNode* pTagScanPhyNode = (STagScanPhysiNode*)pPhyNode;
      if (pHandle->vnode != NULL && pTaskInfo->execModel == OPTR_EXEC_MODEL_BATCH &&
          pTaskInfo->pStreamRuntimeInfo == NULL &&
          pTaskInfo->storageAPI.metaFn.isVirtualSuperTable != NULL &&
          pTaskInfo->storageAPI.metaFn.isVirtualSuperTable(pHandle->vnode, pTagScanPhyNode->scan.suid,
                                                        pHandle->txnId)) {
        // The ctb index only contains stored tags, not resolved tag-ref values.
        pTagScanPhyNode->onlyMetaCtbIdx = false;
      }
      SScanTableRuntime* pTableRuntime = NULL;
      code = createParaSliceTableRuntime(pTaskInfo, pPhyNode, &pTableRuntime);
      if (code != TSDB_CODE_SUCCESS) {
        pTaskInfo->code = code;
        return code;
      }
      STableListInfo*    pTableListInfo = (NULL != pTableRuntime) ? pTableRuntime->pLegacy : tableListCreate();
      bool               tableListFromParaSlice = (NULL != pTableRuntime);
      if (!pTableListInfo) {
        pTaskInfo->code = terrno;
        qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(terrno));
        return terrno;
      }

      if (!pTagScanPhyNode->scan.virtualStableScan &&
          pTagScanPhyNode->scan.tableType != TSDB_VIRTUAL_CHILD_TABLE &&
          pTagScanPhyNode->scan.tableType != TSDB_VIRTUAL_NORMAL_TABLE) {
        code = initQueriedTableSchemaInfo(pHandle, &pTagScanPhyNode->scan, dbname, pTaskInfo);
        if (code != TSDB_CODE_SUCCESS) {
          pTaskInfo->code = code;
          tableListDestroy(pTableListInfo);
          return code;
        }
      }

      SNode* pScanTagCond = operatorScanTagCond(&pTagScanPhyNode->scan, pTagCond);
      SNode* pScanTagIndexCond = operatorScanTagIndexCond(&pTagScanPhyNode->scan, pTagIndexCond);
      if (tableListFromParaSlice) {
        /* The catalog cursor has no table list to slice, so a sliced scan must use the
         * table-list iteration path. */
        pTagScanPhyNode->onlyMetaCtbIdx = false;
      } else if (!pTagScanPhyNode->onlyMetaCtbIdx) {
        code = createScanTableListInfo((SScanPhysiNode*)pTagScanPhyNode, pTagScanPhyNode->pGroupTags,
                                       pTagScanPhyNode->groupSort, pHandle, pTableListInfo, pScanTagCond,
                                       pScanTagIndexCond, pTaskInfo, NULL);
        if (code != TSDB_CODE_SUCCESS) {
          pTaskInfo->code = code;
          qError("failed to getTableList, code:%s", tstrerror(code));
          tableListDestroy(pTableListInfo);
          return code;
        }
      }

      if (pTagScanPhyNode->scan.node.dynamicOp) {
        pTaskInfo->dynamicTask = true;
        pTableListInfo->idInfo.suid = pTagScanPhyNode->scan.suid;
        pTableListInfo->idInfo.tableType = pTagScanPhyNode->scan.tableType;
      }

      code = createTagScanOperatorInfo(pHandle, pTagScanPhyNode, pTableListInfo, pScanTagCond, pScanTagIndexCond,
                                       pTaskInfo, &pOperator);
      if (code) {
        pTaskInfo->code = code;
        if (NULL != pTableRuntime) {
          qDestroyScanTableRuntime(pTableRuntime);
        } else {
          tableListDestroy(pTableListInfo);
        }
        return code;
      }
      ((STagScanInfo*)pOperator->info)->pTableRuntime = pTableRuntime;
    } else if (QUERY_NODE_PHYSICAL_PLAN_TAG_REF_SOURCE == type) {
      STagRefSourcePhysiNode* pTagRefSourceNode = (STagRefSourcePhysiNode*)pPhyNode;
      SScanPhysiNode          sourceScan = {0};

      // A stream Runner task executes on a snode, which has no vnode attached: the read
      // handle carries a zeroed storage API, so the local meta scans below are unavailable.
      // The operator then resolves the referenced tags over RPC from the source table's
      // config (tagRefSourceResolveRemote), which needs neither a table list nor vg mapping.
      bool            remoteTagRef = tagRefSourceNeedsRemoteResolve(pTaskInfo);
      STableListInfo* pTableListInfo = remoteTagRef ? NULL : tableListCreate();
      if (!remoteTagRef && !pTableListInfo) {
        pTaskInfo->code = terrno;
        qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(terrno));
        return terrno;
      }

      if (!remoteTagRef) {
        code = buildTagRefSourceScanNode(pHandle, pTagRefSourceNode, pTaskInfo, &sourceScan);
        if (code != TSDB_CODE_SUCCESS) {
          pTaskInfo->code = code;
          tableListDestroy(pTableListInfo);
          return code;
        }

        code = initQueriedTableSchemaInfo(pHandle, &sourceScan, dbname, pTaskInfo);
        if (code != TSDB_CODE_SUCCESS) {
          pTaskInfo->code = code;
          tableListDestroy(pTableListInfo);
          return code;
        }

        if (pHandle) {
          code = createScanTableListInfo(&sourceScan, NULL, false, pHandle, pTableListInfo, pTagCond, pTagIndexCond,
                                         pTaskInfo, NULL);
          if (code != TSDB_CODE_SUCCESS) {
            pTaskInfo->code = code;
            qError("failed to getTableList for TagRefSource, code:%s", tstrerror(code));
            tableListDestroy(pTableListInfo);
            return code;
          }
        }
      }

      code = createTagRefSourceOperatorInfo(pTagRefSourceNode, pHandle, pTableListInfo, remoteTagRef,
                                            pTaskInfo, &pOperator);
      if (code) {
        pTaskInfo->code = code;
        if (pTableListInfo != NULL) {
          tableListDestroy(pTableListInfo);
        }
        return code;
      }
    } else if (QUERY_NODE_PHYSICAL_PLAN_BLOCK_DIST_SCAN == type) {
      SBlockDistScanPhysiNode* pBlockNode = (SBlockDistScanPhysiNode*)pPhyNode;
      STableListInfo*          pTableListInfo = tableListCreate();
      if (!pTableListInfo) {
        pTaskInfo->code = terrno;
        qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(terrno));
        return terrno;
      }

      if (pBlockNode->tableType == TSDB_SUPER_TABLE) {
        SArray* pList = taosArrayInit(4, sizeof(uint64_t));
        code = pTaskInfo->storageAPI.metaFn.getChildTableList(pHandle->vnode, pBlockNode->uid, pList);
        if (code != TSDB_CODE_SUCCESS) {
          pTaskInfo->code = code;
          taosArrayDestroy(pList);
          tableListDestroy(pTableListInfo);
          return code;
        }

        size_t num = taosArrayGetSize(pList);
        for (int32_t i = 0; i < num; ++i) {
          uint64_t* id = taosArrayGet(pList, i);
          if (id == NULL) {
            continue;
          }

          code = tableListAddTableInfo(pTableListInfo, *id, 0);
          if (code) {
            pTaskInfo->code = code;
            tableListDestroy(pTableListInfo);
            taosArrayDestroy(pList);
            return code;
          }
        }

        taosArrayDestroy(pList);
      } else {  // Create group with only one table
        code = tableListAddTableInfo(pTableListInfo, pBlockNode->uid, 0);
        if (code) {
          pTaskInfo->code = code;
          tableListDestroy(pTableListInfo);
          return code;
        }
      }

      code = createDataBlockInfoScanOperator(pHandle, pBlockNode, pTableListInfo, pTaskInfo, &pOperator);
      if (code) {
        pTaskInfo->code = code;
        tableListDestroy(pTableListInfo);
        return code;
      }
    } else if (QUERY_NODE_PHYSICAL_PLAN_LAST_ROW_SCAN == type) {
      SLastRowScanPhysiNode* pScanNode = (SLastRowScanPhysiNode*)pPhyNode;
      STableListInfo*        pTableListInfo = tableListCreate();
      if (!pTableListInfo) {
        pTaskInfo->code = terrno;
        qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(terrno));
        return terrno;
      }

      code = createScanTableListInfo(&pScanNode->scan, pScanNode->pGroupTags, true, pHandle, pTableListInfo,
                                     operatorScanTagCond(&pScanNode->scan, pTagCond),
                                     operatorScanTagIndexCond(&pScanNode->scan, pTagIndexCond), pTaskInfo, NULL);
      if (code != TSDB_CODE_SUCCESS) {
        pTaskInfo->code = code;
        tableListDestroy(pTableListInfo);
        return code;
      }

      code = initQueriedTableSchemaInfo(pHandle, &pScanNode->scan, dbname, pTaskInfo);
      if (code != TSDB_CODE_SUCCESS) {
        pTaskInfo->code = code;
        tableListDestroy(pTableListInfo);
        return code;
      }

      code = createCacherowsScanOperator(pScanNode, pHandle, pTableListInfo, pTaskInfo, &pOperator);
      if (code) {
        tableListDestroy(pTableListInfo);
        pTaskInfo->code = code;
        return code;
      }
    } else if (QUERY_NODE_PHYSICAL_PLAN_PROJECT == type) {
      code = createProjectOperatorInfo(NULL, (SProjectPhysiNode*)pPhyNode, pTaskInfo, &pOperator);
    } else if (QUERY_NODE_PHYSICAL_PLAN_VIRTUAL_TABLE_SCAN == type) {
      // NOTE: this is an patch to fix the physical plan
      code = createVirtualTableMergeOperatorInfo(NULL, 0, (SVirtualScanPhysiNode*)pPhyNode, pTaskInfo, &pOperator);
    } else if (QUERY_NODE_PHYSICAL_PLAN_FEDERATED_SCAN == type) {
      SFederatedScanPhysiNode* pFedScan = (SFederatedScanPhysiNode*)pPhyNode;
      code = createFederatedScanOperatorInfo(NULL, pFedScan, pTaskInfo, &pOperator);
    } else if (QUERY_NODE_PHYSICAL_PLAN_ROWSET_SOURCE == type) {
      code = createRowsetSourceOperatorInfo(pPhyNode, pTaskInfo, &pOperator);
    } else {
      code = TSDB_CODE_INVALID_PARA;
      pTaskInfo->code = code;
      return code;
    }

    if (pOperator != NULL) {  // todo moved away
      pOperator->resultDataBlockId = resultBlockId;
      code = optrAdoptPhyNode(pOperator, pPhyNode, resultBlockId);
      if (code != TSDB_CODE_SUCCESS) {
        pTaskInfo->code = code;
        destroyOperator(pOperator);
        return code;
      }
    }

    *pOptrInfo = pOperator;
    return code;
  }

  size_t          size = LIST_LENGTH(pPhyNode->pChildren);
  SOperatorInfo** ops = taosMemoryCalloc(size, POINTER_BYTES);
  if (ops == NULL) {
    code = terrno;
    pTaskInfo->code = code;
    return code;
  }

  SListCell* pChildrenCell = NULL != pPhyNode->pChildren ? pPhyNode->pChildren->pHead : NULL;
  for (int32_t i = 0; i < size;
       ++i, pChildrenCell = (NULL != pChildrenCell ? pChildrenCell->pNext : NULL)) {
    SPhysiNode* pChildNode = (SPhysiNode*)(NULL != pChildrenCell ? pChildrenCell->pNode : NULL);
    pChildNode->pParent = pPhyNode;
    code = createOperator(pChildNode, pTaskInfo, pHandle, pTagCond, pTagIndexCond, pUser, dbname, &ops[i], model);
    if (ops[i] == NULL || code != 0) {
      qError("%s failed at line %d, code:0x%x, error:%s, task:%s, "
             "parentType:%d(%s), childIdx:%d, childType:%d(%s), childOp:%p",
             __func__, __LINE__, code, tstrerror(code), GET_TASKID(pTaskInfo),
             type, nodesNodeName(type), i, nodeType(pChildNode),
             nodesNodeName(nodeType(pChildNode)), ops[i]);
      for (int32_t j = 0; j < i; ++j) {
        destroyOperator(ops[j]);
      }
      taosMemoryFree(ops);
      return code;
    }
  }

  SOperatorInfo* pOptr = NULL;
  if (QUERY_NODE_PHYSICAL_PLAN_SCALAR_CHECK == type) {
    code = size == 1 ? createScalarCheck((SScalarCheckPhysiNode*)pPhyNode, ops[0], pTaskInfo, &pOptr)
                     : TSDB_CODE_QRY_INVALID_MSG;
    if (code) {
      for (size_t i = 0; i < size; ++i) destroyOperator(ops[i]);
    }
  } else if (QUERY_NODE_PHYSICAL_PLAN_PROJECT == type) {
    code = createProjectOperatorInfo(ops[0], (SProjectPhysiNode*)pPhyNode, pTaskInfo, &pOptr);
  } else if (QUERY_NODE_PHYSICAL_PLAN_HASH_AGG == type) {
    SAggPhysiNode* pAggNode = (SAggPhysiNode*)pPhyNode;
    if (pAggNode->pGroupKeys != NULL) {
      code = createGroupOperatorInfo(ops[0], pAggNode, pTaskInfo, &pOptr);
    } else {
      code = createAggregateOperatorInfo(ops, size, pAggNode, pTaskInfo, &pOptr);
    }
  } else if (QUERY_NODE_PHYSICAL_PLAN_HASH_INTERVAL == type) {
    SIntervalPhysiNode* pIntervalPhyNode = (SIntervalPhysiNode*)pPhyNode;
    code = createIntervalOperatorInfo(ops[0], pIntervalPhyNode, pTaskInfo, &pOptr);
  } else if (QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_INTERVAL == type) {
    SMergeAlignedIntervalPhysiNode* pIntervalPhyNode = (SMergeAlignedIntervalPhysiNode*)pPhyNode;
    code = createMergeAlignedIntervalOperatorInfo(ops[0], pIntervalPhyNode, pTaskInfo, &pOptr);
  } else if (QUERY_NODE_PHYSICAL_PLAN_MERGE_INTERVAL == type) {
    SMergeIntervalPhysiNode* pIntervalPhyNode = (SMergeIntervalPhysiNode*)pPhyNode;
    code = createMergeIntervalOperatorInfo(ops[0], pIntervalPhyNode, pTaskInfo, &pOptr);
  } else if (QUERY_NODE_PHYSICAL_PLAN_SORT == type) {
    code = createSortOperatorInfo(ops[0], (SSortPhysiNode*)pPhyNode, pTaskInfo, &pOptr);
  } else if (QUERY_NODE_PHYSICAL_PLAN_GROUP_SORT == type) {
    code = createGroupSortOperatorInfo(ops[0], (SGroupSortPhysiNode*)pPhyNode, pTaskInfo, &pOptr);
  } else if (QUERY_NODE_PHYSICAL_PLAN_DISTINCT_FILTER == type) {
    code = createDistinctFilterOperatorInfo(ops[0], (SDistinctFilterPhysiNode*)pPhyNode, pTaskInfo, &pOptr);
  } else if (QUERY_NODE_PHYSICAL_PLAN_MERGE == type) {
    SMergePhysiNode* pMergePhyNode = (SMergePhysiNode*)pPhyNode;
    code = createMultiwayMergeOperatorInfo(ops, size, pMergePhyNode, pTaskInfo, &pOptr);
  } else if (QUERY_NODE_PHYSICAL_PLAN_MERGE_SESSION == type) {
    SSessionWinodwPhysiNode* pSessionNode = (SSessionWinodwPhysiNode*)pPhyNode;
    code = createSessionAggOperatorInfo(ops[0], pSessionNode, pTaskInfo, &pOptr);
  } else if (QUERY_NODE_PHYSICAL_PLAN_PARTITION == type) {
    code = createPartitionOperatorInfo(ops[0], (SPartitionPhysiNode*)pPhyNode, pTaskInfo, &pOptr);
  } else if (QUERY_NODE_PHYSICAL_PLAN_MERGE_STATE == type) {
    SStateWindowPhysiNode* pStateNode = (SStateWindowPhysiNode*)pPhyNode;
    code = createStatewindowOperatorInfo(ops[0], pStateNode, pTaskInfo, &pOptr);
  } else if (QUERY_NODE_PHYSICAL_PLAN_MERGE_JOIN == type) {
    code = createMergeJoinOperatorInfo(ops, size, (SSortMergeJoinPhysiNode*)pPhyNode, pTaskInfo, &pOptr);
  } else if (QUERY_NODE_PHYSICAL_PLAN_HASH_JOIN == type) {
    code = createHashJoinOperatorInfo(ops, size, (SHashJoinPhysiNode*)pPhyNode, pTaskInfo, &pOptr);
  } else if (QUERY_NODE_PHYSICAL_PLAN_THETA_JOIN == type) {
    code = createThetaJoinOperatorInfo(ops, size, (SThetaJoinPhysiNode*)pPhyNode, pTaskInfo, &pOptr);
  } else if (QUERY_NODE_PHYSICAL_PLAN_FILL == type) {
    code = createFillOperatorInfo(ops[0], (SFillPhysiNode*)pPhyNode, pTaskInfo, &pOptr);
  } else if (QUERY_NODE_PHYSICAL_PLAN_INDEF_ROWS_FUNC == type) {
    code = createIndefinitOutputOperatorInfo(ops[0], pPhyNode, pTaskInfo, &pOptr);
  } else if (QUERY_NODE_PHYSICAL_PLAN_INTERP_FUNC == type) {
    code = createTimeSliceOperatorInfo(ops[0], pPhyNode, pTaskInfo, &pOptr);
  } else if (QUERY_NODE_PHYSICAL_PLAN_FORECAST_FUNC == type) {
    code = createForecastOperatorInfo(ops[0], pPhyNode, pTaskInfo, &pOptr);
  } else if (QUERY_NODE_PHYSICAL_PLAN_ANALYSIS_FUNC == type) {
    code = createGenericAnalysisOperatorInfo(ops[0], pPhyNode, pTaskInfo, &pOptr);
  } else if (QUERY_NODE_PHYSICAL_PLAN_MERGE_EVENT == type) {
    code = createEventwindowOperatorInfo(ops[0], pPhyNode, pTaskInfo, &pOptr);
  } else if (QUERY_NODE_PHYSICAL_PLAN_GROUP_CACHE == type) {
    code = createGroupCacheOperatorInfo(ops, size, (SGroupCachePhysiNode*)pPhyNode, pTaskInfo, &pOptr);
  } else if (QUERY_NODE_PHYSICAL_PLAN_DYN_QUERY_CTRL == type) {
    code = createDynQueryCtrlOperatorInfo(ops, size, (SDynQueryCtrlPhysiNode*)pPhyNode, pTaskInfo, &pOptr);
  } else if (QUERY_NODE_PHYSICAL_PLAN_MERGE_COUNT == type) {
    code = createCountwindowOperatorInfo(ops[0], pPhyNode, pTaskInfo, &pOptr);
  } else if (QUERY_NODE_PHYSICAL_PLAN_WINDOW_FUNC == type) {
    code = createWindowFuncOperatorInfo(ops[0], (SWindowFuncPhysiNode*)pPhyNode, pTaskInfo, &pOptr);
  } else if (QUERY_NODE_PHYSICAL_PLAN_MERGE_ANOMALY == type) {
    code = createAnomalywindowOperatorInfo(ops[0], pPhyNode, pTaskInfo, &pOptr);
  } else if (QUERY_NODE_PHYSICAL_PLAN_VIRTUAL_TABLE_SCAN == type) {
    SVirtualScanPhysiNode* pVirtualTableScanNode = (SVirtualScanPhysiNode*)pPhyNode;
    // NOTE: this is an patch to fix the physical plan

    if (pVirtualTableScanNode->scan.node.pLimit != NULL) {
      pVirtualTableScanNode->groupSort = true;
    }
    code = createVirtualTableMergeOperatorInfo(ops, size, (SVirtualScanPhysiNode*)pPhyNode, pTaskInfo, &pOptr);
  } else if (QUERY_NODE_PHYSICAL_PLAN_HASH_EXTERNAL == type) {
    code = createExternalWindowOperator(ops[0], pPhyNode, pTaskInfo, &pOptr);
  } else if (QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_EXTERNAL == type) {
    code = createMergeAlignedExternalWindowOperator(ops[0], pPhyNode, pTaskInfo, &pOptr);
  } else {
    code = TSDB_CODE_INVALID_PARA;
    pTaskInfo->code = code;
    for (int32_t i = 0; i < size; ++i) {
      destroyOperator(ops[i]);
    }
    taosMemoryFree(ops);
    qError("invalid operator type %d", type);
    return code;
  }

  if (code != TSDB_CODE_SUCCESS || pOptr == NULL) {
      qError("%s failed at line %d, code:0x%x, error:%s, task:%s, type:%d(%s), "
             "op:%p",
             __func__, __LINE__, code, tstrerror(code), GET_TASKID(pTaskInfo),
             type, nodesNodeName(type), pOptr);
  }

  taosMemoryFree(ops);
  if (code == TSDB_CODE_SUCCESS && pOptr != NULL) {
    int32_t adoptCode = optrAdoptPhyNode(pOptr, pPhyNode, resultBlockId);
    if (adoptCode != TSDB_CODE_SUCCESS) {
      qError("adopt failed, type:%d, adoptCode:0x%x", (int)type, adoptCode);
      pTaskInfo->code = adoptCode;
      destroyOperator(pOptr);
      *pOptrInfo = NULL;
      return adoptCode;
    }
  }

  *pOptrInfo = pOptr;
  return code;
}

void destroyOperator(SOperatorInfo* pOperator) {
  if (pOperator == NULL) {
    return;
  }

  freeResetOperatorParams(pOperator, OP_GET_PARAM, true);
  freeResetOperatorParams(pOperator, OP_NOTIFY_PARAM, true);

  if (pOperator->pDownstream != NULL) {
    for (int32_t i = 0; i < pOperator->numOfRealDownstream; ++i) {
      destroyOperator(pOperator->pDownstream[i]);
    }

    taosMemoryFreeClear(pOperator->pDownstream);
    pOperator->numOfDownstream = 0;
  }

  // Three-phase teardown, because per-result-row function state needs both the expression supp and
  // the result-row buffer alive at once:
  //
  //   1. cleanupFn  -- release per-result-row state (DISTINCT dedup sets and their spill files).
  //                    Both exprSupp and the result rows are still valid here.
  //   2. cleanupExprSupp -- destroySqlFunctionCtx() dereferences pCtx->resultInfo, which points into
  //                    the result-row buffer, so this must precede closeFn.
  //   3. closeFn    -- frees the result-row buffer itself (cleanupAggSup) and the operator info.
  //
  // Doing (1) from closeFn instead would be too late: cleanupExprSupp() memsets the supp, leaving
  // numOfExprs == 0, so cleanupResultRowFunctionState() would iterate nothing and silently leak
  // every set still attached to an unemitted row on an early cancel or LIMIT short-circuit.
  if (pOperator->fpSet.rowStateCleanupFn != NULL && pOperator->info != NULL) {
    pOperator->fpSet.rowStateCleanupFn(pOperator->info);
  }

  cleanupExprSupp(&pOperator->exprSupp);

  if (pOperator->fpSet.closeFn != NULL && pOperator->info != NULL) {
    pOperator->fpSet.closeFn(pOperator->info);
    pOperator->info = NULL;
  }

  taosMemoryFreeClear(pOperator);
}

void destroyOperatorAndDownstreams(SOperatorInfo* pOperator, SOperatorInfo** downstreams, int32_t num) {
  if (downstreams != NULL) {
    for (int i = 0; i < num; i++) {
      destroyOperator(downstreams[i]);
    }
  }

  if (pOperator != NULL) {
    pOperator->info = NULL;
    if (pOperator->pDownstream != NULL) {
      taosMemoryFreeClear(pOperator->pDownstream);
      pOperator->pDownstream = NULL;
    }
    destroyOperator(pOperator);
  }
}

int32_t getOperatorExplainExecInfo(SOperatorInfo* operatorInfo, SArray* pExecInfoList) {
  SExplainExecInfo  execInfo = {0};
  SExplainExecInfo* pExplainInfo = taosArrayPush(pExecInfoList, &execInfo);
  if (pExplainInfo == NULL) {
    return terrno;
  }

  pExplainInfo->numOfRows = operatorInfo->resultInfo.totalRows;
  pExplainInfo->verboseLen = 0;
  pExplainInfo->verboseInfo = NULL;
  pExplainInfo->vgId = operatorInfo->pTaskInfo->id.vgId;
  pExplainInfo->execCreate = operatorInfo->cost.execCreate;

  /*
    For the start, first and last row ts, we need to subtract the execCreate time
    to compute the real elapsed time since the operator is created.
  */
  if (operatorInfo->resultInfo.totalRows > 0) {
    /*
      When there is no data returned, keep execFirstRow and execLastRow as 0.
    */
    int64_t firstRowDiff = operatorInfo->cost.execFirstRow - operatorInfo->cost.execCreate;
    int64_t lastRowDiff = operatorInfo->cost.execLastRow - operatorInfo->cost.execCreate;
    pExplainInfo->execFirstRow = firstRowDiff > 0 ? firstRowDiff : 0;
    pExplainInfo->execLastRow = lastRowDiff > 0 ? lastRowDiff : 0;
  }

  pExplainInfo->execTimes = operatorInfo->cost.execTimes;
  if (operatorInfo->cost.execTimes > 0) {
    int64_t startDiff = operatorInfo->cost.execStart - operatorInfo->cost.execCreate;
    pExplainInfo->execStart = startDiff > 0 ? startDiff : 0;
    pExplainInfo->execElapsed = operatorInfo->cost.execElapsed;
    pExplainInfo->inputWaitElapsed = operatorInfo->cost.inputWaitElapsed;
    pExplainInfo->outputWaitElapsed = operatorInfo->cost.outputWaitElapsed;
    pExplainInfo->inputRows = operatorInfo->cost.inputRows;
  }

  // Proof that the handoff path ran, not just that the plan asked for it. Reported for every
  // operator so EXPLAIN ANALYZE of a split query can assert a non-zero count.
  pExplainInfo->numOfBlockHandoffs = operatorInfo->numBlockHandoffs;

  // Closes the loop. A handoff count alone says blocks left the operator; it cannot say whether
  // they came back. Returns below handoffs is a leak; hits == 0 means the pool never served a
  // block, so every round allocated a new one. Read from the pool the operator refills from, and
  // only reported by the operator that actually handed blocks off -- the pool is task-scoped, so
  // every other operator in the task would print the same numbers.
  if (operatorInfo->pBlockPool != NULL && operatorInfo->numBlockHandoffs > 0) {
    pExplainInfo->numOfBlockReturns = (uint64_t)atomic_load_64(&operatorInfo->pBlockPool->numPuts);
    pExplainInfo->numOfBlockPoolHits = (uint64_t)atomic_load_64(&operatorInfo->pBlockPool->numHits);
  }

  if (operatorInfo->fpSet.getExplainFn) {
    int32_t code =
        operatorInfo->fpSet.getExplainFn(operatorInfo, &pExplainInfo->verboseInfo, &pExplainInfo->verboseLen);
    if (code) {
      qError("%s operator getExplainFn failed, code:%s", GET_TASKID(operatorInfo->pTaskInfo), tstrerror(code));
      return code;
    }
  }

  int32_t statNum = taosArrayGetSize(operatorInfo->pTaskInfo->pCorrelationStats);
  if (statNum > 0) {
    pExplainInfo->pCorrelationStats = taosMemoryMalloc((size_t)statNum * sizeof(SExplainCorrelationStat));
    if (NULL == pExplainInfo->pCorrelationStats) {
      return terrno;
    }
    memcpy(pExplainInfo->pCorrelationStats, taosArrayGet(operatorInfo->pTaskInfo->pCorrelationStats, 0),
           (size_t)statNum * sizeof(SExplainCorrelationStat));
    pExplainInfo->correlationStatNum = statNum;
  }

  qDebug("%s explain exec collected, opType=%d(%s) blockId=%" PRId64 " rows=%" PRIu64 " verboseLen=%u phyNode=%p",
         GET_TASKID(operatorInfo->pTaskInfo), operatorInfo->operatorType, nodesNodeName(operatorInfo->operatorType),
         operatorInfo->resultDataBlockId, pExplainInfo->numOfRows, pExplainInfo->verboseLen, operatorInfo->pPhyNode);

  int32_t code = 0;
  for (int32_t i = 0; i < operatorInfo->numOfDownstream; ++i) {
    code = getOperatorExplainExecInfo(operatorInfo->pDownstream[i], pExecInfoList);
    if (code != TSDB_CODE_SUCCESS) {
      //      taosMemoryFreeClear(*pRes);
      return code;
    }
  }

  return TSDB_CODE_SUCCESS;
}

int32_t mergeOperatorParams(SOperatorParam* pDst, SOperatorParam* pSrc) {
  if (pDst->opType != pSrc->opType) {
    qError("different optype %d:%d for merge operator params", pDst->opType, pSrc->opType);
    return TSDB_CODE_INVALID_PARA;
  }

  switch (pDst->opType) {
    case QUERY_NODE_PHYSICAL_PLAN_EXCHANGE: {
      SExchangeOperatorParam* pDExc = pDst->value;
      SExchangeOperatorParam* pSExc = pSrc->value;
      if (pSExc->basic.paramType != DYN_TYPE_EXCHANGE_PARAM) {
        qError("%s, invalid exchange operator param type %d for "
          "source operator", __func__, pSExc->basic.paramType);
        return TSDB_CODE_INVALID_PARA;
      }
      if (!pDExc->multiParams) {
        if (pDExc->basic.paramType != DYN_TYPE_EXCHANGE_PARAM) {
          qError("%s, invalid exchange operator param type %d for "
            "destination operator", __func__, pDExc->basic.paramType);
          return TSDB_CODE_INVALID_PARA;
        }
        if (pSExc->basic.vgId != pDExc->basic.vgId) {
          SExchangeOperatorBatchParam* pBatch = taosMemoryMalloc(sizeof(SExchangeOperatorBatchParam));
          if (NULL == pBatch) {
            return terrno;
          }

          pBatch->multiParams = true;
          pBatch->pBatchs = tSimpleHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT));
          if (NULL == pBatch->pBatchs) {
            taosMemoryFree(pBatch);
            return terrno;
          }

          tSimpleHashSetFreeFp(pBatch->pBatchs, freeExchangeGetBasicOperatorParam);

          int32_t code = tSimpleHashPut(pBatch->pBatchs, &pDExc->basic.vgId, sizeof(pDExc->basic.vgId), &pDExc->basic,
                                        sizeof(pDExc->basic));
          if (code) {
            return code;
          }

          code = tSimpleHashPut(pBatch->pBatchs, &pSExc->basic.vgId, sizeof(pSExc->basic.vgId), &pSExc->basic,
                                sizeof(pSExc->basic));
          if (code) {
            return code;
          }

          taosMemoryFree(pDst->value);
          pDst->value = pBatch;
        } else {
          void* p = taosArrayAddAll(pDExc->basic.uidList, pSExc->basic.uidList);
          if (p == NULL) {
            return terrno;
          }
        }
      } else {
        SExchangeOperatorBatchParam* pBatch = pDst->value;
        SExchangeOperatorBasicParam* pBasic =
            tSimpleHashGet(pBatch->pBatchs, &pSExc->basic.vgId, sizeof(pSExc->basic.vgId));
        if (pBasic) {
          void* p = taosArrayAddAll(pBasic->uidList, pSExc->basic.uidList);
          if (p == NULL) {
            return terrno;
          }
        } else {
          int32_t code = tSimpleHashPut(pBatch->pBatchs, &pSExc->basic.vgId, sizeof(pSExc->basic.vgId), &pSExc->basic,
                                        sizeof(pSExc->basic));
          if (code) {
            return code;
          }
        }
      }
      break;
    }
    default:
      qError("invalid optype %d for merge operator params", pDst->opType);
      return TSDB_CODE_INVALID_PARA;
  }

  return TSDB_CODE_SUCCESS;
}

int32_t setOperatorParams(struct SOperatorInfo* pOperator, SOperatorParam* pInput, SOperatorParamType type) {
  SOperatorParam**  ppParam = NULL;
  SOperatorParam*** pppDownstramParam = NULL;
  switch (type) {
    case OP_GET_PARAM:
      ppParam = &pOperator->pOperatorGetParam;
      pppDownstramParam = &pOperator->pDownstreamGetParams;
      break;
    case OP_NOTIFY_PARAM:
      ppParam = &pOperator->pOperatorNotifyParam;
      pppDownstramParam = &pOperator->pDownstreamNotifyParams;
      break;
    default:
      return TSDB_CODE_INVALID_PARA;
  }

  freeResetOperatorParams(pOperator, type, false);

  if (NULL == pInput) {
    return TSDB_CODE_SUCCESS;
  }

  *ppParam = (pInput->opType == pOperator->operatorType) ? pInput : NULL;

  if (NULL == *pppDownstramParam) {
    *pppDownstramParam = taosMemoryCalloc(pOperator->numOfDownstream, POINTER_BYTES);
    if (NULL == *pppDownstramParam) {
      int32_t code = terrno;
      if (*ppParam == NULL && type == OP_GET_PARAM && isDetachedScanTimeRangeParam(pInput)) {
        freeOperatorParam(pInput, type);
      }
      return code;
    }
  }

  if (NULL == *ppParam) {
    if (pOperator->numOfDownstream <= 0 && type == OP_GET_PARAM && isDetachedScanTimeRangeParam(pInput)) {
      freeOperatorParam(pInput, type);
      return TSDB_CODE_SUCCESS;
    }
    for (int32_t i = 0; i < pOperator->numOfDownstream; ++i) {
      (*pppDownstramParam)[i] = pInput;
    }
    return TSDB_CODE_SUCCESS;
  }

  memset(*pppDownstramParam, 0, pOperator->numOfDownstream * POINTER_BYTES);

  int32_t childrenNum = taosArrayGetSize((*ppParam)->pChildren);
  if (childrenNum <= 0) {
    return TSDB_CODE_SUCCESS;
  }
  if ((*ppParam)->opType == QUERY_NODE_PHYSICAL_PLAN_PARTITION &&
      childrenNum != 1) {
    return TSDB_CODE_INVALID_PARA;
  }

  int32_t code = TSDB_CODE_SUCCESS;
  for (int32_t i = 0; i < childrenNum; ++i) {
    SOperatorParam* pChild =
        *(SOperatorParam**)taosArrayGet((*ppParam)->pChildren, i);
    if (pChild == NULL || pChild->downstreamIdx < 0 ||
        pChild->downstreamIdx >= pOperator->numOfDownstream) {
      code = TSDB_CODE_INVALID_PARA;
      goto _error;
    }

    SOperatorParam** ppSlot = &(*pppDownstramParam)[pChild->downstreamIdx];
    if (*ppSlot != NULL) {
      code = mergeOperatorParams(*ppSlot, pChild);
      if (code) {
        goto _error;
      }
    } else {
      *ppSlot = pChild;
    }
  }

  taosArrayDestroy((*ppParam)->pChildren);
  (*ppParam)->pChildren = NULL;

  return TSDB_CODE_SUCCESS;

_error:
  // Route nothing on failure, so the child tree stays solely owned by
  // (*ppParam)->pChildren and is freed exactly once with its parent.
  memset(*pppDownstramParam, 0, pOperator->numOfDownstream * POINTER_BYTES);
  return code;
}

void detachOperatorRoutingParam(SOperatorInfo* pOperator) {
  SOperatorParam* pParam = pOperator->pOperatorGetParam;
  if (pParam == NULL || pParam->value != NULL ||
      pParam->pChildren != NULL) {
    return;
  }

  // A reused routing shell is still owned by the parent pull.
  bool shouldFreeHere = !pParam->reUse;
  pParam->reUse = false;
  pOperator->pOperatorGetParam = NULL;
  if (shouldFreeHere) {
    freeOperatorParam(pParam, OP_GET_PARAM);
  }
}

int32_t getNextBlockFromDownstreamChecked(SOperatorInfo* pOperator,
                                          int32_t idx, bool clearParam,
                                          SSDataBlock** ppBlock) {
  QRY_PARAM_CHECK(ppBlock);
  *ppBlock = NULL;

  recordOpExecBeforeDownstream(pOperator);
  int32_t code = getNextBlockFromDownstreamImpl(pOperator, idx, clearParam,
                                                ppBlock);
  if (code == TSDB_CODE_SUCCESS) {
    code = blockDataCheck(*ppBlock);
    if (code != TSDB_CODE_SUCCESS) {
      qError("%s, %s failed at line %d, code:%s", GET_TASKID(pOperator->pTaskInfo),
             __func__, __LINE__, tstrerror(code));
    }
  }
  recordOpExecAfterDownstream(pOperator,
                              *ppBlock && code == TSDB_CODE_SUCCESS ?
                                  (*ppBlock)->info.rows : 0);
  return code;
}

SSDataBlock* getNextBlockFromDownstream(struct SOperatorInfo* pOperator, int32_t idx) {
  SSDataBlock* p = NULL;
  int32_t      code = getNextBlockFromDownstreamChecked(pOperator, idx, true,
                                                        &p);
  return (code == TSDB_CODE_SUCCESS) ? p : NULL;
}

/*
 * Fetch one block from downstream without preserving reused get-param ownership.
 *
 * @param pOperator Current operator.
 * @param idx Downstream index.
 * @param pResBlock Output result block pointer.
 *
 * @return TSDB_CODE_SUCCESS on success, otherwise error code.
 */
static FORCE_INLINE int32_t getNextBlockFromDownstreamRemainDetachImpl(struct SOperatorInfo* pOperator, int32_t idx,
                                                                       SSDataBlock** pResBlock) {
  QRY_PARAM_CHECK(pResBlock);

  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  if (pOperator->pDownstreamGetParams && pOperator->pDownstreamGetParams[idx]) {
    SOperatorParam* pGetParam = pOperator->pDownstreamGetParams[idx];
    pOperator->pDownstreamGetParams[idx] = NULL;
    // A detached param is one-shot. Federated scan only borrows it for this call;
    // other downstream operators take ownership when reUse is false.
    pGetParam->reUse = false;
    bool freeDetachedParam = pGetParam->opType == QUERY_NODE_PHYSICAL_PLAN_FEDERATED_SCAN;

    qDebug("DynOp: op %s start to get block from downstream %s", pOperator->name, pOperator->pDownstream[idx]->name);
    code = pOperator->pDownstream[idx]->fpSet.getNextExtFn(pOperator->pDownstream[idx], pGetParam, pResBlock);
    if (freeDetachedParam) {
      freeOperatorParam(pGetParam, OP_GET_PARAM);
      pGetParam = NULL;
    }
    QUERY_CHECK_CODE(code, lino, _return);
  } else {
    code = pOperator->pDownstream[idx]->fpSet.getNextFn(pOperator->pDownstream[idx], pResBlock);
    QUERY_CHECK_CODE(code, lino, _return);
  }

_return:
  if (code) {
    qError("failed to get next data block from upstream at %s, line:%d code:%s", __func__, lino, tstrerror(code));
  }
  return code;
}

/*
 * Fetch and validate one downstream block while detaching one-shot get-param.
 *
 * @param pOperator Current operator.
 * @param idx Downstream index.
 *
 * @return Valid block pointer on success, or NULL on failure.
 */
SSDataBlock* getNextBlockFromDownstreamRemainDetach(struct SOperatorInfo* pOperator, int32_t idx) {
  SSDataBlock* p = NULL;
  return getNextBlockFromDownstreamRemainDetachChecked(pOperator, idx, &p) == TSDB_CODE_SUCCESS ? p : NULL;
}

int32_t getNextBlockFromDownstreamRemainDetachChecked(SOperatorInfo* pOperator, int32_t idx,
                                                     SSDataBlock** pResBlock) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  recordOpExecBeforeDownstream(pOperator);

  code = getNextBlockFromDownstreamRemainDetachImpl(pOperator, idx, pResBlock);
  QUERY_CHECK_CODE(code, lino, _return);

  code = blockDataCheck(*pResBlock);
  QUERY_CHECK_CODE(code, lino, _return);

_return:
  recordOpExecAfterDownstream(pOperator, code == TSDB_CODE_SUCCESS && *pResBlock ? (*pResBlock)->info.rows : 0);
  if (code) {
    qError("failed to get next data block from downstream at %s, line:%d code:%s", __func__, lino, tstrerror(code));
  }
  return code;
}

int32_t optrDefaultGetNextExtFn(struct SOperatorInfo* pOperator, SOperatorParam* pParam, SSDataBlock** pRes) {
  QRY_PARAM_CHECK(pRes);

  int32_t lino = 0;
  int32_t code = setOperatorParams(pOperator, pParam, OP_GET_PARAM);
  QUERY_CHECK_CODE(code, lino, _end);
  code = pOperator->fpSet.getNextFn(pOperator, pRes);
  QUERY_CHECK_CODE(code, lino, _end);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
    pOperator->pTaskInfo->code = code;
    T_LONG_JMP(pOperator->pTaskInfo->env, code);
  }

  return code;
}

int32_t optrDefaultNotifyFn(struct SOperatorInfo* pOperator, SOperatorParam* pParam) {
  int32_t code = setOperatorParams(pOperator, pParam, OP_NOTIFY_PARAM);
  if (TSDB_CODE_SUCCESS == code && pOperator->fpSet.notifyFn && pOperator->pOperatorNotifyParam) {
    code = pOperator->fpSet.notifyFn(pOperator, pOperator->pOperatorNotifyParam);
  }
  if (TSDB_CODE_SUCCESS == code) {
    for (int32_t i = 0; i < pOperator->numOfDownstream; ++i) {
      if (pOperator->pDownstreamNotifyParams[i]) {
        code = optrDefaultNotifyFn(pOperator->pDownstream[i], pOperator->pDownstreamNotifyParams[i]);
        if (TSDB_CODE_SUCCESS != code) {
          break;
        }
        pOperator->pDownstreamNotifyParams[i] = NULL;
      }
    }
  }
  if (TSDB_CODE_SUCCESS != code) {
    pOperator->pTaskInfo->code = code;
    T_LONG_JMP(pOperator->pTaskInfo->env, pOperator->pTaskInfo->code);
  }

  return code;
}

int64_t getOperatorResultBlockId(struct SOperatorInfo* pOperator, int32_t idx) {
  if (pOperator->transparent) {
    return getOperatorResultBlockId(pOperator->pDownstream[idx], 0);
  }
  return pOperator->resultDataBlockId;
}

void resetOperatorState(SOperatorInfo *pOper) {
  pOper->status = OP_NOT_OPENED;
}

void resetBasicOperatorState(SOptrBasicInfo *pBasicInfo) {
  if (pBasicInfo->pRes) blockDataCleanup(pBasicInfo->pRes);
  initResultRowInfo(&pBasicInfo->resultRowInfo);
}

int32_t resetAggSup(SExprSupp* pExprSupp, SAggSupporter* pSup, SExecTaskInfo* pTaskInfo,
                    SNodeList* pNodeList, SNodeList* pGroupKeys, size_t keyBufSize, const char* pKey, void* pState,
                    SFunctionStateStore* pStore) {
  int32_t    code = 0, lino = 0, num = 0;
  SExprInfo* pExprInfo = NULL;
  bool       hasWindowOrGroup = pExprSupp->hasWindowOrGroup;
  cleanupExprSuppWithoutFilter(pExprSupp);
  pExprSupp->hasWindowOrGroup = hasWindowOrGroup;
  EAggIndexMode mode = pSup->indexMode;
  cleanupAggSup(pSup);
  pSup->indexMode = mode;
  code = createExprInfo(pNodeList, pGroupKeys, &pExprInfo, &num);
  QUERY_CHECK_CODE(code, lino, _error);
  code = initAggSup(pExprSupp, pSup, pExprInfo, num, keyBufSize, pKey, pState, pStore);
  QUERY_CHECK_CODE(code, lino, _error);
  return code;
_error:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
    pTaskInfo->code = code;
  }
  return code;
}

int32_t resetExprSupp(SExprSupp* pExprSupp, SExecTaskInfo* pTaskInfo, SNodeList* pNodeList,
                      SNodeList* pGroupKeys, SFunctionStateStore* pStore) {
  int32_t code = 0, lino = 0, num = 0;
  SExprInfo* pExprInfo = NULL;
  cleanupExprSuppWithoutFilter(pExprSupp);
  code = createExprInfo(pNodeList, pGroupKeys, &pExprInfo, &num);
  QUERY_CHECK_CODE(code, lino, _error);
  code = initExprSupp(pExprSupp, pExprInfo, num, pStore);
  QUERY_CHECK_CODE(code, lino, _error);
  return code;
_error:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
    pTaskInfo->code = code;
  }
  return code;
}

int32_t copyColumnsValue(SNodeList* pNodeList, int64_t targetBlkId, SSDataBlock* pDst, SSDataBlock* pSrc, int32_t totalRows) {
  bool    isNull = (NULL == pSrc || pSrc->info.rows <= 0);
  int64_t numOfRows = isNull ? 0 : pSrc->info.rows;
  int32_t code = 0;
  int32_t lino = 0;

  SNode* pListNode = NULL;
  FOREACH(pListNode, pNodeList) {
    STargetNode* pNode = (STargetNode*)pListNode;
    if (nodeType(pNode->pExpr) == QUERY_NODE_COLUMN && ((SColumnNode*)pNode->pExpr)->dataBlockId == targetBlkId) {
      SColumnInfoData* pDstCol = taosArrayGet(pDst->pDataBlock, pNode->slotId);
      QUERY_CHECK_NULL(pDstCol, code, lino, _return, terrno)

      if (isNull) {
        colDataSetNNULL(pDstCol, 0, totalRows);
      } else {
        SColumnInfoData* pSrcCol = taosArrayGet(pSrc->pDataBlock, ((SColumnNode*)pNode->pExpr)->slotId);
        QUERY_CHECK_NULL(pSrcCol, code, lino, _return, terrno)

        code = colDataAssign(pDstCol, pSrcCol, pSrc->info.rows, &pDst->info);

        QUERY_CHECK_CODE(code, lino, _return);
        if (pSrc->info.rows < totalRows) {
          colDataSetNNULL(pDstCol, pSrc->info.rows, totalRows - pSrc->info.rows);
        }
      }
    }
  }

  return code;
_return:
  qError("failed to copy columns value, line:%d code:%s", lino, tstrerror(code));
  return code;
}

/**
  @brief Record the create time of the operator and do initialization
  to other metrics. This function will be called at the beginning of
  creation of operators.
*/
void initOperatorCostInfo(SOperatorInfo* pOperator) {
  pOperator->cost.execCreate = taosGetTimestampUs();
  resetOperatorCostInfo(pOperator);
}

/**
  @brief Record the performance metrics at the beginning of the
  operator execution:
  - record the start time of the operator execution
  - calculate the output wait time (time since last call returned)
  - record the first time nextFn interface is called
  Only record the metrics in explain analyze mode.
*/
void recordOpExecBegin(SOperatorInfo* pOperator) {
  if (pOperator->cost.execDepth++ > 0) {
    // A nested public next call belongs to the same pull. The outermost call
    // records the complete execution, so skip duplicate accounting here.
    return;
  }

  if (QUERY_ENABLE_EXPLAIN(pOperator->pTaskInfo)) {
    pOperator->cost.startTs = taosGetTimestampUs();
    // calculate output wait time (time since last call returned)
    if (pOperator->cost.execLastRow > 0) {
      pOperator->cost.outputWaitElapsed +=
        pOperator->cost.startTs - pOperator->cost.execLastRow;
    }
    // record the first time nextFn is called
    if (pOperator->cost.execStart == 0) {
      pOperator->cost.execStart = pOperator->cost.startTs;
    }
  }
}

/**
  @brief Record the performance metrics before the downstream execution:
  - record the elapsed time since the operator execution started
  - update the start time of the operator execution
  Only record the metrics in explain analyze mode.
*/
void recordOpExecBeforeDownstream(SOperatorInfo* pOperator) {
  if (QUERY_ENABLE_EXPLAIN(pOperator->pTaskInfo)) {
    pOperator->cost.endTs = taosGetTimestampUs();
    if (UNLIKELY(pOperator->cost.startTs == 0)) {
      /**
        As long as getNextBlockFromDownstream() is called inside getNextFn(),
        startTs must be initialized before endTs so that this condition should
        always be false.
      */
      pOperator->cost.startTs = pOperator->cost.endTs;
    }
    pOperator->cost.execElapsed +=
      pOperator->cost.endTs - pOperator->cost.startTs;
  }
}

/**
  @brief Record the performance metrics after the downstream execution:
  - record the elapsed time since the downstream execution started
  - update the end time of the downstream execution
  Only record the metrics in explain analyze mode.
*/
void recordOpExecAfterDownstream(SOperatorInfo* pOperator, size_t inputRows) {
  if (QUERY_ENABLE_EXPLAIN(pOperator->pTaskInfo)) {
    pOperator->cost.startTs = taosGetTimestampUs();
    pOperator->cost.inputWaitElapsed +=
      pOperator->cost.startTs - pOperator->cost.endTs;
    pOperator->cost.inputRows += inputRows;
  }
}

/**
  @brief Record the performance metrics at the end of the
  operator execution:
  - record the number of times the operator's next interface is called
  - record the elapsed time for executing the operator's nextFn interface
  - record the time when the first row is returned
  - record the time when the last row is returned
  Only record the metrics in explain analyze mode.
*/
void recordOpExecEnd(SOperatorInfo* pOperator, size_t rows) {
  if (pOperator->cost.execDepth == 0) {
    return;
  }

  if (--pOperator->cost.execDepth > 0) {
    return;
  }

  if (QUERY_ENABLE_EXPLAIN(pOperator->pTaskInfo)) {
    pOperator->cost.endTs = taosGetTimestampUs();
    pOperator->cost.execTimes++;
    pOperator->cost.execElapsed +=
      pOperator->cost.endTs - pOperator->cost.startTs;

    if (rows > 0) {
      // record the first time data is returned
      if (pOperator->cost.execFirstRow == 0) {
        pOperator->cost.execFirstRow = pOperator->cost.endTs;
      }
      pOperator->cost.execLastRow = pOperator->cost.endTs;
    }
  }
  
  /* accumulate output total rows even not in explain mode */
  pOperator->resultInfo.totalRows += rows;
}

/**
  @brief Reset operator's cost info but keep create time unchanged.
*/
void resetOperatorCostInfo(SOperatorInfo* pOperator) {
  /* keep execCreate UNCHANGED!!! */
  pOperator->cost.execDepth = 0;
  pOperator->cost.execStart = 0;
  pOperator->cost.execFirstRow = 0;
  pOperator->cost.execLastRow = 0;
  pOperator->cost.execTimes = 0;
  pOperator->cost.execElapsed = 0;
  pOperator->cost.inputWaitElapsed = 0;
  pOperator->cost.outputWaitElapsed = 0;
  pOperator->cost.inputRows = 0;
}

int32_t optrResolveStreamJoinFilter(SOperatorInfo* pProbe, SStreamJoinFilterSpec* pSpec, bool* pEligible) {
  if (pProbe == NULL || pSpec == NULL || pEligible == NULL || pSpec->pColumns == NULL ||
      pSpec->pColumns->elemSize != sizeof(SStreamJoinFilterColumn))
    return TSDB_CODE_INVALID_PARA;
  *pEligible = false;
  pSpec->inputBlockId = pSpec->probeBlockId;
  for (int32_t i = 0; i < taosArrayGetSize(pSpec->pColumns); ++i) {
    SStreamJoinFilterColumn* pCol = taosArrayGet(pSpec->pColumns, i);
    pCol->inputSlot = pCol->probeSlot;
  }
  switch (pProbe->operatorType) {
    case QUERY_NODE_PHYSICAL_PLAN_PROJECT:
      return projectResolveStreamJoinFilter(pProbe, pSpec, pEligible);
    case QUERY_NODE_PHYSICAL_PLAN_HASH_EXTERNAL:
      return extWinResolveStreamJoinFilter(pProbe, pSpec, pEligible);
    default:
      return TSDB_CODE_SUCCESS;
  }
}

int32_t optrInstallStreamJoinFilter(SOperatorInfo* pProbe, SStreamJoinFilter** ppFilter) {
  if (pProbe == NULL || ppFilter == NULL || *ppFilter == NULL) return TSDB_CODE_INVALID_PARA;
  switch (pProbe->operatorType) {
    case QUERY_NODE_PHYSICAL_PLAN_PROJECT:
      return projectInstallStreamJoinFilter(pProbe, ppFilter);
    case QUERY_NODE_PHYSICAL_PLAN_HASH_EXTERNAL:
      return extWinInstallStreamJoinFilter(pProbe, ppFilter);
    default:
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
}
