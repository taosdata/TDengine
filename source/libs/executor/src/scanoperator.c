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

#include "executor.h"
#include "alignstage.h"
#include "tdTestSeam.h"
#include "executorInt.h"
#include "blockHandoff.h"
#include "filter.h"
#include "function.h"
#include "functionMgt.h"
#include "os.h"
#include "querynodes.h"
#include "streamReader.h"
#include "streamexecutorInt.h"
#include "systable.h"
#include "taoserror.h"
#include "tarray.h"
#include "tdef.h"
#include "tname.h"

#include "tdatablock.h"
#include "tmsg.h"
#include "ttime.h"

#include "operator.h"
#include "query.h"
#include "querytask.h"
#include "tcompare.h"
#include "thash.h"
#include "ttypes.h"

#include "function.h"
#include "storageapi.h"
#include "wal.h"

int32_t scanDebug = 0;

#define MULTI_READER_MAX_TABLE_NUM     5000
#define SET_REVERSE_SCAN_FLAG(_info)   ((_info)->scanFlag = REVERSE_SCAN)
#define SWITCH_ORDER(n)                (((n) = ((n) == TSDB_ORDER_ASC) ? TSDB_ORDER_DESC : TSDB_ORDER_ASC))
#define STREAM_SCAN_OP_NAME            "StreamScanOperator"
#define STREAM_SCAN_OP_STATE_NAME      "StreamScanFillHistoryState"
#define STREAM_SCAN_OP_CHECKPOINT_NAME "StreamScanOperator_Checkpoint"

typedef struct STableMergeScanExecInfo {
  SFileBlockLoadRecorder blockRecorder;
  SSortExecInfo          sortExecInfo;
} STableMergeScanExecInfo;

typedef struct STableMergeScanSortSourceParam {
  SOperatorInfo* pOperator;
  int32_t        readerIdx;
  uint64_t       uid;
  STsdbReader*   reader;
} STableMergeScanSortSourceParam;

typedef struct STableCountScanOperatorInfo {
  SReadHandle  readHandle;
  SSDataBlock* pRes;

  STableCountScanSupp supp;

  int32_t currGrpIdx;
  SArray* stbUidList;  // when group by db_name and/or stable_name
} STableCountScanOperatorInfo;

static bool    processBlockWithProbability(const SSampleExecInfo* pInfo);
static int32_t doTableCountScanNext(SOperatorInfo* pOperator, SSDataBlock** ppRes);
static int32_t setTagValFromTagList(SOperatorInfo* pOperator, SSDataBlock* pRes);
static void    clearCachedTagList(STableScanInfo* pInfo);

/*
 * Refresh the refill template for a scan's output block.
 *
 * A scan publishes the very block its reader writes into, so after a handoff it has to build the
 * next block without looking at the one it just gave away. pResProto is that replacement's
 * template: a twin of the output block that is never published and never returned to a consumer.
 * It must be refreshed wherever the output block is rebuilt with a different layout -- for a
 * dynamic virtual-table scan that happens once per source table.
 *
 * Only ever called on a block this operator still owns, before it can be handed off.
 */
static int32_t refreshScanProtoBlock(SSDataBlock** ppProto, SSDataBlock* pResBlock) {
  SSDataBlock* pProto = NULL;
  if (pResBlock != NULL) {
    int32_t code = createOneDataBlock(pResBlock, false, &pProto);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
  }

  blockDataDestroy(*ppProto);
  *ppProto = pProto;
  return TSDB_CODE_SUCCESS;
}

bool processBlockWithProbability(const SSampleExecInfo* pInfo) {
#if 0
  if (pInfo->sampleRatio == 1) {
    return true;
  }

  uint32_t val = taosRandR((uint32_t*) &pInfo->seed);
  return (val % ((uint32_t)(1/pInfo->sampleRatio))) == 0;
#else
  return true;
#endif
}

static void switchCtxOrder(SqlFunctionCtx* pCtx, int32_t numOfOutput) {
  for (int32_t i = 0; i < numOfOutput; ++i) {
    SWITCH_ORDER(pCtx[i].order);
  }
}

static int32_t overlapWithTimeWindow(SInterval* pInterval, SDataBlockInfo* pBlockInfo, int32_t order, bool* overlap) {
  int32_t     code = TSDB_CODE_SUCCESS;
  STimeWindow w = {0};

  // 0 by default, which means it is not a interval operator of the upstream operator.
  if (pInterval->interval == 0) {
    *overlap = false;
    return code;
  }

  if (order == TSDB_ORDER_ASC) {
    w = getAlignQueryTimeWindow(pInterval, pBlockInfo->window.skey);
    if (w.ekey < pBlockInfo->window.skey) {
      qError("w.ekey:%" PRId64 " < pBlockInfo->window.skey:%" PRId64, w.ekey, pBlockInfo->window.skey);
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }

    if (w.ekey < pBlockInfo->window.ekey) {
      *overlap = true;
      return code;
    }

    while (1) {
      TSKEY prevSkey = w.skey;
      getNextTimeWindow(pInterval, &w, order);
      if (w.skey == prevSkey) {
        qError("interval window cannot advance, skey:%" PRId64 " blockEkey:%" PRId64, w.skey,
               pBlockInfo->window.ekey);
        return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      }
      if (w.skey > pBlockInfo->window.ekey) {
        break;
      }

      if (w.ekey <= pBlockInfo->window.ekey) {
        qError("w.ekey:%" PRId64 " <= pBlockInfo->window.ekey:%" PRId64, w.ekey, pBlockInfo->window.ekey);
        return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      }
      if (TMAX(w.skey, pBlockInfo->window.skey) <= pBlockInfo->window.ekey) {
        *overlap = true;
        return code;
      }
    }
  } else {
    w = getAlignQueryTimeWindow(pInterval, pBlockInfo->window.ekey);
    if (w.skey > pBlockInfo->window.ekey) {
      qError("w.skey:%" PRId64 " > pBlockInfo->window.skey:%" PRId64, w.skey, pBlockInfo->window.ekey);
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }

    if (w.skey > pBlockInfo->window.skey) {
      *overlap = true;
      return code;
    }

    while (1) {
      TSKEY prevSkey = w.skey;
      getNextTimeWindow(pInterval, &w, order);
      if (w.skey == prevSkey) {
        qError("interval window cannot advance, skey:%" PRId64 " blockSkey:%" PRId64, w.skey,
               pBlockInfo->window.skey);
        return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      }
      if (w.ekey < pBlockInfo->window.skey) {
        break;
      }

      if (w.skey >= pBlockInfo->window.skey) {
        qError("w.skey:%" PRId64 " >= pBlockInfo->window.skey:%" PRId64, w.skey, pBlockInfo->window.skey);
        return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      }
      if (pBlockInfo->window.skey <= TMIN(w.ekey, pBlockInfo->window.ekey)) {
        *overlap = true;
        return code;
      }
    }
  }

  *overlap = false;
  return code;
}

// this function is for table scanner to extract temporary results of upstream aggregate results.
static SResultRow* getTableGroupOutputBuf(SOperatorInfo* pOperator, uint64_t groupId, SFilePage** pPage) {
  if (pOperator->operatorType != QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN) {
    return NULL;
  }

  // Result-row writers append one 8-byte key part after the group id
  // (aggregate: group id; interval: window start). Windowed writers are
  // excluded from dynamic pruning before this lookup, so only the aggregate
  // writer's [group id][group id] key is addressed here. Keep both halves at
  // the writer's 8-byte part length, as used by GET_RES_WINDOW_KEY_LEN.
  const int32_t keyPartLen = (int32_t)sizeof(uint64_t);
  int64_t       buf[2] = {0};
  SET_RES_WINDOW_KEY((char*)buf, &groupId, keyPartLen, groupId);

  STableScanInfo* pTableScanInfo = pOperator->info;

  SResultRowPosition* p1 = (SResultRowPosition*)tSimpleHashGet(pTableScanInfo->base.pdInfo.pAggSup->pResultRowHashTable,
                                                               buf, GET_RES_WINDOW_KEY_LEN(keyPartLen));

  if (p1 == NULL) {
    return NULL;
  }

  *pPage = getBufPage(pTableScanInfo->base.pdInfo.pAggSup->pResultBuf, p1->pageId);
  if (NULL == *pPage) {
    return NULL;
  }

  return (SResultRow*)((char*)(*pPage) + p1->offset);
}

static int32_t insertTableToScanIgnoreList(STableScanInfo* pTableScanInfo, uint64_t uid) {
  if (NULL == pTableScanInfo->pIgnoreTables) {
    int32_t tableNum = taosArrayGetSize(pTableScanInfo->base.pTableListInfo->pTableList);
    pTableScanInfo->pIgnoreTables =
        taosHashInit(tableNum, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), true, HASH_NO_LOCK);
    if (NULL == pTableScanInfo->pIgnoreTables) {
      return terrno;
    }
  }

  int32_t tempRes = taosHashPut(pTableScanInfo->pIgnoreTables, &uid, sizeof(uid), &pTableScanInfo->scanTimes,
                                sizeof(pTableScanInfo->scanTimes));
  if (tempRes != TSDB_CODE_SUCCESS && tempRes != TSDB_CODE_DUP_KEY) {
    qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(tempRes));
    return tempRes;
  }
  return TSDB_CODE_SUCCESS;
}

typedef struct STableIntervalLimitState {
  TSKEY   windowStart;
  TSKEY   windowEnd;
  int64_t windows;
} STableIntervalLimitState;

static int32_t getTableIntervalLimitState(STableScanInfo* pInfo, uint64_t uid,
                                          STableIntervalLimitState** ppState) {
  if (pInfo->pIntervalLimitStates == NULL) {
    int32_t tables = taosArrayGetSize(pInfo->base.pTableListInfo->pTableList);
    pInfo->pIntervalLimitStates = taosHashInit(
        tables, taosGetDefaultHashFunction(TSDB_DATA_TYPE_UBIGINT), false,
        HASH_NO_LOCK);
    if (pInfo->pIntervalLimitStates == NULL) return terrno;
  }
  *ppState = taosHashGet(pInfo->pIntervalLimitStates, &uid, sizeof(uid));
  if (*ppState == NULL) {
    STableIntervalLimitState state = {0};
    int32_t code = taosHashPut(pInfo->pIntervalLimitStates, &uid, sizeof(uid),
                                &state, sizeof(state));
    if (code != TSDB_CODE_SUCCESS) return code;
    *ppState = taosHashGet(pInfo->pIntervalLimitStates, &uid, sizeof(uid));
    if (*ppState == NULL) return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t applyTableIntervalLimit(STableScanInfo* pInfo,
                                        SSDataBlock* pBlock) {
  if (pInfo->intervalLimit <= 0 || pInfo->intervalTsSlot < 0 ||
      pBlock->info.rows == 0 || pBlock->info.id.uid == 0) {
    return TSDB_CODE_SUCCESS;
  }

  STableIntervalLimitState* pState = NULL;
  int32_t code = getTableIntervalLimitState(pInfo, pBlock->info.id.uid, &pState);
  if (code != TSDB_CODE_SUCCESS || pState->windows < 0) return code;

  const SInterval* pInterval = &pInfo->base.pdInfo.interval;
  bool loaded = pBlock->info.dataLoad;
  SColumnInfoData* pTs = loaded
      ? taosArrayGet(pBlock->pDataBlock, pInfo->intervalTsSlot) : NULL;
  if ((!loaded && taosTimeTruncate(pBlock->info.window.skey, pInterval) !=
                      taosTimeTruncate(pBlock->info.window.ekey, pInterval)) ||
      (loaded && (pTs == NULL || pTs->pData == NULL))) {
    // A metadata-only block must belong to one window to count it safely.
    pState->windows = -1;
    return TSDB_CODE_SUCCESS;
  }

  int32_t rows = loaded ? (int32_t)pBlock->info.rows : 1;
  for (int32_t i = 0; i < rows;) {
    TSKEY ts = loaded ? *(TSKEY*)colDataGetData(pTs, i)
                      : pBlock->info.window.skey;
    if (pState->windows == 0 || ts < pState->windowStart ||
        ts > pState->windowEnd) {
      if (pState->windows == pInfo->intervalLimit) {
        // Seeing a later window proves the retained one is complete for this
        // UID. The shared ignore list skips its remaining file/STT/mem blocks.
        code = insertTableToScanIgnoreList(pInfo, pBlock->info.id.uid);
        if (code != TSDB_CODE_SUCCESS) return code;
        blockDataKeepFirstNRows(pBlock, loaded ? i : 0);
        if (loaded && pBlock->info.rows > 0) {
          code = blockDataUpdateTsWindow(pBlock, pInfo->intervalTsSlot);
        }
        return code;
      }
      pState->windows += 1;
      pState->windowStart = taosTimeTruncate(ts, pInterval);
      pState->windowEnd = taosTimeGetIntervalEnd(pState->windowStart, pInterval);
    }
    if (!loaded) break;
    // Reuse the interval operator's ordered range lookup instead of
    // recalculating the window for every row in the block.
    int32_t order = pInfo->base.cond.order;
    TSKEY end = order == TSDB_ORDER_ASC ? pState->windowEnd
                                      : pState->windowStart;
    int32_t forward = getNumOfRowsInTimeWindow(
        &pBlock->info, (TSKEY*)pTs->pData, i, end, binarySearchForKey, NULL, order);
    if (forward <= 0) return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    i += forward;
  }
  return TSDB_CODE_SUCCESS;
}

static bool isLastColumnExpr(const SqlFunctionCtx* pCtx) {
  if (NULL == pCtx) {
    return false;
  }

  return fmIsIgnoreNullFunc(pCtx->functionId) &&
         (fmIsLastFunc(pCtx->functionId) ||
          pCtx->functionId == fmGetFuncId("_last_partial")) &&
         pCtx->numOfParams > 0 && NULL != pCtx->param && FUNC_PARAM_TYPE_COLUMN == pCtx->param[0].type &&
         NULL != pCtx->param[0].pCol;
}

static EFuncDataRequired lastScanDynDataRequired(
    const STableScanInfo* pInfo, int32_t functionId, void* pEntry,
    SDataBlockInfo* pBlockInfo) {
  ELastScanType mode = pInfo->base.cond.lastScanType;
  if ((mode < LAST_SCAN_LAST_ONLY || mode > LAST_SCAN_MIXED) &&
      (functionId == fmGetFuncId("last_row") ||
       functionId == fmGetFuncId("_last_row_partial"))) {
    return fmFuncDynDataRequired(fmGetFuncId("last"), pEntry, pBlockInfo);
  }
  return fmFuncDynDataRequired(functionId, pEntry, pBlockInfo);
}

static bool isMaxColumnExpr(const SqlFunctionCtx* pCtx) {
  if (NULL == pCtx) {
    return false;
  }

  return FUNCTION_TYPE_MAX == fmGetFuncTypeFromId(pCtx->functionId) && pCtx->numOfParams > 0 &&
         NULL != pCtx->param && FUNC_PARAM_TYPE_COLUMN == pCtx->param[0].type && NULL != pCtx->param[0].pCol;
}

static bool isTopBotFuncCtx(const SqlFunctionCtx* pCtx) {
  if (NULL == pCtx) {
    return false;
  }

  int32_t type = fmGetFuncTypeFromId(pCtx->functionId);
  return FUNCTION_TYPE_TOP == type || FUNCTION_TYPE_BOTTOM == type;
}

static bool isTopBotColumnExpr(const SqlFunctionCtx* pCtx) {
  return isTopBotFuncCtx(pCtx) && pCtx->numOfParams > 0 && NULL != pCtx->param &&
         FUNC_PARAM_TYPE_COLUMN == pCtx->param[0].type && NULL != pCtx->param[0].pCol;
}

static bool isGroupKeyExpr(const SqlFunctionCtx* pCtx) {
  return NULL != pCtx && FUNCTION_TYPE_GROUP_KEY == fmGetFuncTypeFromId(pCtx->functionId);
}

// Classifies the block-level prune candidates once per scan pass. A candidate
// must aggregate a real column; the caller handles the interval and mixed-case
// fallbacks. Returns every kind so callers do not walk the contexts twice.
static void getAggPruneExprKinds(const SExprSupp* pExprSup, bool* pHasMax, bool* pHasTopBot, bool* pHasLast,
                                 bool* pHasFirst, bool* pOnlyFirst) {
  *pHasMax = false;
  *pHasTopBot = false;
  *pHasLast = false;
  *pHasFirst = false;
  *pOnlyFirst = false;
  if (NULL == pExprSup || NULL == pExprSup->pCtx) {
    return;
  }

  bool hasCheckedFirst = false;
  *pOnlyFirst = true;
  for (int32_t i = 0; i < pExprSup->numOfExprs; ++i) {
    const SqlFunctionCtx* pCtx = &pExprSup->pCtx[i];
    // Pseudo and non-function contexts have no registered dynamic callback,
    // even when they carry a column parameter. Skip them here exactly like
    // doDynamicPruneDataBlock does, so both paths classify the same contexts.
    if (pCtx->isPseudoFunc || pCtx->functionId < 0) {
      continue;
    }
    int32_t funcType = fmGetFuncTypeFromId(pCtx->functionId);
    bool    hasColumn = pCtx->numOfParams > 0 && NULL != pCtx->param &&
                        FUNC_PARAM_TYPE_COLUMN == pCtx->param[0].type && NULL != pCtx->param[0].pCol;
    if (!hasColumn) {
      if (!pCtx->skipDynDataCheck && FUNCTION_TYPE_GROUP_KEY != funcType) {
        *pOnlyFirst = false;
      }
      continue;
    }

    if (FUNCTION_TYPE_MAX == funcType) {
      *pHasMax = true;
      if (!pCtx->skipDynDataCheck) {
        *pOnlyFirst = false;
      }
    } else if (FUNCTION_TYPE_TOP == funcType || FUNCTION_TYPE_BOTTOM == funcType) {
      *pHasTopBot = true;
      if (!pCtx->skipDynDataCheck) {
        *pOnlyFirst = false;
      }
    } else if (fmIsLastFunc(pCtx->functionId) || FUNCTION_TYPE_LAST_PARTIAL == funcType) {
      *pHasLast = true;
      if (!pCtx->skipDynDataCheck) {
        *pOnlyFirst = false;
      }
    } else if (FUNCTION_TYPE_FIRST == funcType || FUNCTION_TYPE_FIRST_PARTIAL == funcType) {
      if (!pCtx->skipDynDataCheck) {
        *pHasFirst = true;
        hasCheckedFirst = true;
      }
    } else if (!pCtx->skipDynDataCheck && FUNCTION_TYPE_GROUP_KEY != funcType) {
      *pOnlyFirst = false;
    }
  }
  if (!hasCheckedFirst) {
    *pOnlyFirst = false;
  }
}

// One LAST_NULL_ONLY SMA read serves every request in the block. In that mode
// a column without block SMA stays unknown (colId -1) and never drives
// pruning; the all-null aggregate it synthesizes only covers SMA-enabled
// columns absent from the block record, which MAX and LAST may prune as a
// real all-null block. TOP/BOTTOM reject every all-null aggregate in
// topBotDynDataReq. Keeping the prune kinds apart is therefore a conservative
// simplification, not a correctness requirement.
static bool aggPruneKindsConflict(bool hasMax, bool hasTopBot, bool hasLast) {
  return (int32_t)hasMax + (int32_t)hasTopBot + (int32_t)hasLast >= 2;
}

static bool needsAggSmaForDynamicPrune(SOperatorInfo* pOperator) {
  if (pOperator->operatorType != QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN) {
    return false;
  }

  // Block SMA describes the whole block, while a filter changes the set of
  // rows contributing to the aggregate. Keep filtered queries on the regular
  // data path.
  if (pOperator->exprSupp.pFilterInfo != NULL) {
    return false;
  }

  STableScanInfo* pTableScanInfo = pOperator->info;
  if (pTableScanInfo->base.pdInfo.interval.interval > 0) {
    // Windowed aggregates store one result row per window start while this
    // lookup is keyed by group id, so block SMA cannot address the right state.
    // MAX-only interval queries use the separate SMA_LOAD path instead.
    return false;
  }

  bool hasMax = false;
  bool hasTopBot = false;
  bool hasLast = false;
  bool hasFirst = false;
  bool onlyFirst = false;
  getAggPruneExprKinds(pTableScanInfo->base.pdInfo.pExprSup, &hasMax, &hasTopBot, &hasLast, &hasFirst, &onlyFirst);
  if (aggPruneKindsConflict(hasMax, hasTopBot, hasLast)) {
    // See aggPruneKindsConflict: do not share the synthesized SMA read across
    // prune kinds that would treat it as real block statistics.
    return false;
  }
  return hasMax || hasTopBot;
}

// One-row SMA blocks retain their physical source row count only in
// SDataBlockInfo::smaSourceRows, which is intentionally not serialized. Keep
// this representation on the local handoff path of a batch query, where the
// downstream aggregate consumes the block in-process. Stream tasks and remote
// exchanges must retain the ordinary per-row representation.
static bool canMaterializeSmaAsOneRow(const SOperatorInfo* pOperator, const STableScanBase* pTableScanInfo) {
  if (pOperator == NULL || pOperator->pTaskInfo == NULL || pTableScanInfo == NULL ||
      pTableScanInfo->dataBlockLoadFlag != FUNC_DATA_REQUIRED_SMA_LOAD) {
    return false;
  }
  /*
   * A non-root scan is consumed by its parent inside the same task, so the one-row SMA block
   * never crosses a serialization boundary and keeps its source row count in memory. Only a
   * root scan must be handed off locally (batch model + TRANSFER) for the same guarantee.
   */
  if (pOperator != pOperator->pTaskInfo->pRoot) {
    return true;
  }
  return pOperator->pTaskInfo->execModel == OPTR_EXEC_MODEL_BATCH && optrTransfersResult(pOperator);
}

#if defined(BUILD_TEST)
bool scanTestCanMaterializeSmaAsOneRow(const SOperatorInfo* pOperator, const STableScanBase* pTableScanInfo) {
  return canMaterializeSmaAsOneRow(pOperator, pTableScanInfo);
}
#endif

/*
 * A rows-only (NOT_LOAD) block stands for one whole storage block and carries the physical row
 * count only in SDataBlockInfo::smaSourceRows, which is not serialized. The one-row form is
 * therefore valid only while the block stays inside this task: an in-task parent consumes it
 * directly, or the task root hands the whole block over in-process (local block handoff).
 * Published through a data sink (an ordinary exchange) the count is gone, and a downstream
 * COUNT(*) would count one row per block.
 */
static bool canMaterializeCountAsOneRow(const SOperatorInfo* pOperator) {
  if (pOperator == NULL || pOperator->pTaskInfo == NULL) {
    return false;
  }
  if (pOperator != pOperator->pTaskInfo->pRoot) {
    return true;
  }
  return pOperator->pTaskInfo->execModel == OPTR_EXEC_MODEL_BATCH && optrTransfersResult(pOperator);
}

static bool canUseSmaForIntervalMax(SOperatorInfo* pOperator) {
  if (pOperator->operatorType != QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN) {
    return false;
  }

  STableScanInfo* pTableScanInfo = pOperator->info;
  if (pTableScanInfo->virtualStableScan) {
    return false;
  }
  if (!canMaterializeSmaAsOneRow(pOperator, &pTableScanInfo->base)) {
    return false;
  }
  SExprSupp*      pExprSup = pTableScanInfo->base.pdInfo.pExprSup;
  if (pTableScanInfo->base.pdInfo.interval.interval <= 0 || NULL == pExprSup || NULL == pExprSup->pCtx) {
    return false;
  }

  bool hasMax = false;
  for (int32_t i = 0; i < pExprSup->numOfExprs; ++i) {
    if (pExprSup->pCtx[i].isPseudoFunc || pExprSup->pCtx[i].functionId == -1) {
      continue;
    }

    if (isGroupKeyExpr(&pExprSup->pCtx[i])) {
      continue;
    }

    if (!isMaxColumnExpr(&pExprSup->pCtx[i]) ||
        !IS_MATHABLE_TYPE(pExprSup->pCtx[i].param[0].pCol->type)) {
      return false;
    }
    hasMax = true;
  }

  return hasMax;
}

static bool needsLastNullSmaForDynamicPrune(SOperatorInfo* pOperator, SSDataBlock* pBlock) {
  STableScanInfo* pTableScanInfo = pOperator->info;
  SExprSupp*      pExprSup = pTableScanInfo->base.pdInfo.pExprSup;
  SFilePage*      pPage = NULL;
  SResultRow*     pRow = NULL;
  bool            hasSatisfiedLastExpr = false;
  bool            hasUnsatisfiedLastExpr = false;

  if (NULL == pExprSup || NULL == pExprSup->pCtx) {
    return false;
  }

  // A conflicting query never prunes (see aggPruneKindsConflict), so it must
  // not trigger the LAST_NULL_ONLY SMA read either.
  bool hasMax = false;
  bool hasTopBot = false;
  bool hasLast = false;
  bool hasFirst = false;
  bool onlyFirst = false;
  getAggPruneExprKinds(pExprSup, &hasMax, &hasTopBot, &hasLast, &hasFirst, &onlyFirst);
  if (aggPruneKindsConflict(hasMax, hasTopBot, hasLast)) {
    return false;
  }

  pRow = getTableGroupOutputBuf(pOperator, pBlock->info.id.groupId, &pPage);
  if (NULL == pRow && !pBlock->info.lastScanCandidate) {
    return false;
  }

  for (int32_t i = 0; i < pExprSup->numOfExprs; ++i) {
    SResultRowEntryInfo* pEntry = NULL;
    if (pRow != NULL) {
      pEntry = getResultEntryInfo(pRow, i, pExprSup->rowEntryInfoOffset);
    }
    EFuncDataRequired reqStatus = lastScanDynDataRequired(
        pTableScanInfo, pExprSup->pCtx[i].functionId, pEntry, &pBlock->info);

    if (reqStatus == FUNC_DATA_REQUIRED_NOT_LOAD || pExprSup->pCtx[i].skipDynDataCheck) {
      if (isLastColumnExpr(&pExprSup->pCtx[i])) {
        hasSatisfiedLastExpr = true;
      }
      continue;
    }

    if (!isLastColumnExpr(&pExprSup->pCtx[i])) {
      hasUnsatisfiedLastExpr = false;
      hasSatisfiedLastExpr = false;
      break;
    }

    hasUnsatisfiedLastExpr = true;
  }

  if (pPage != NULL) {
    releaseBufPage(pTableScanInfo->base.pdInfo.pAggSup->pResultBuf, pPage);
  }
  return hasUnsatisfiedLastExpr &&
         (pBlock->info.lastScanCandidate || hasSatisfiedLastExpr);
}

static int32_t doDynamicPruneDataBlock(SOperatorInfo* pOperator,
                                      SSDataBlock* pBlock, uint32_t* status,
                                      int64_t sourceRows) {
  STableScanInfo* pTableScanInfo = pOperator->info;
  int32_t         code = TSDB_CODE_SUCCESS;
  int32_t         blockerExprIdx = -1;
  int32_t         blockerFuncId = -1;
  int32_t         blockerReqStatus = FUNC_DATA_REQUIRED_NOT_LOAD;
  SDataBlockInfo  blockInfo = pBlock->info;
  SDataBlockInfo* pBlockInfo = &blockInfo;

  // Aggregate timestamps use virtual-table precision while reader bounds use source precision.
  if (pTableScanInfo->virtualStableScan && pTableScanInfo->srcPrecision != pTableScanInfo->vtablePrecision) {
    pBlockInfo->window.skey =
        convertTimePrecision(pBlockInfo->window.skey, pTableScanInfo->srcPrecision, pTableScanInfo->vtablePrecision);
    pBlockInfo->window.ekey =
        convertTimePrecision(pBlockInfo->window.ekey, pTableScanInfo->srcPrecision, pTableScanInfo->vtablePrecision);
  }

  if (pTableScanInfo->base.pdInfo.pExprSup == NULL) {
    return TSDB_CODE_SUCCESS;
  }

  // A FIRST reader reversed for a finer runtime binding must visit the
  // entire source. Equal converted keys cannot prove older blocks irrelevant.
  if (pTableScanInfo->lastSampleTs && pTableScanInfo->base.orgCond.order == TSDB_ORDER_ASC) {
    return TSDB_CODE_SUCCESS;
  }

  SExprSupp* pSup1 = pTableScanInfo->base.pdInfo.pExprSup;

  // See needsAggSmaForDynamicPrune: windowed results are keyed per window and
  // mixing prune kinds shares an SMA mode that can synthesize all-null stats
  // for MAX and LAST columns. Keep both cases on the data path.
  bool hasMax = false;
  bool hasTopBot = false;
  bool hasLast = false;
  bool hasFirst = false;
  bool onlyFirst = false;
  getAggPruneExprKinds(pSup1, &hasMax, &hasTopBot, &hasLast, &hasFirst, &onlyFirst);
  if (pTableScanInfo->base.pdInfo.interval.interval > 0 || aggPruneKindsConflict(hasMax, hasTopBot, hasLast)) {
    return TSDB_CODE_SUCCESS;
  }

  SFilePage*  pPage = NULL;
  SResultRow* pRow = getTableGroupOutputBuf(pOperator, pBlockInfo->id.groupId, &pPage);

  if (pRow == NULL && !pBlockInfo->lastScanCandidate) {
    return TSDB_CODE_SUCCESS;
  }

  bool notLoadBlock = true;
  bool blockNullLast = false;
  bool currentBlockOnly = false;
  for (int32_t i = 0; i < pSup1->numOfExprs; ++i) {
    int32_t functionId = pSup1->pCtx[i].functionId;

    SResultRowEntryInfo* pEntry = NULL;
    if (pRow != NULL) {
      pEntry = getResultEntryInfo(pRow, i, pSup1->rowEntryInfoOffset);
    }

    pBlockInfo->pBlockAgg = NULL;
    // Pseudo and non-function contexts (functionId == -1) have no registered
    // dynamic-data callback; handing them to fmFuncDynDataRequired would read
    // an uninitialized interbuf. Same filter as the SMA request path.
    if (pSup1->pCtx[i].isPseudoFunc || pSup1->pCtx[i].functionId < 0) {
      // The threshold of a skipped TOP/BOTTOM was not consulted. Never let
      // the remaining expressions turn this into a table-level ignore; load
      // the block so the aggregate still sees it.
      if (isTopBotFuncCtx(&pSup1->pCtx[i])) {
        notLoadBlock = false;
      }
      continue;
    }
    // Interval and mixed-kind queries returned above, so TOP/BOTTOM here
    // always addresses the group-keyed aggregate result.
    if ((isLastColumnExpr(&pSup1->pCtx[i]) ||
         ((isMaxColumnExpr(&pSup1->pCtx[i]) || isTopBotColumnExpr(&pSup1->pCtx[i])) &&
          pOperator->exprSupp.pFilterInfo == NULL)) &&
        NULL != pBlock->pBlockAgg && NULL != pBlock->pDataBlock) {
      int32_t slotId = pSup1->pCtx[i].param[0].pCol->slotId;
      int32_t numOfBlockCols = (int32_t)taosArrayGetSize(pBlock->pDataBlock);
      if (slotId >= 0 && slotId < numOfBlockCols) {
        pBlockInfo->pBlockAgg = &pBlock->pBlockAgg[slotId];
      }
    }

    EFuncDataRequired reqStatus = lastScanDynDataRequired(
        pTableScanInfo, functionId, pEntry, pBlockInfo);
    if (isLastColumnExpr(&pSup1->pCtx[i]) && reqStatus != FUNC_DATA_REQUIRED_NOT_LOAD &&
        NULL != pBlockInfo->pBlockAgg && sourceRows > 0 &&
        pBlockInfo->pBlockAgg->colId != -1 &&
        pBlockInfo->pBlockAgg->numOfNull == sourceRows) {
      reqStatus = FUNC_DATA_REQUIRED_NOT_LOAD;
      blockNullLast = true;
    }
    if (reqStatus != FUNC_DATA_REQUIRED_NOT_LOAD && !pSup1->pCtx[i].skipDynDataCheck) {
      blockerExprIdx = i;
      blockerFuncId = functionId;
      blockerReqStatus = reqStatus;
      notLoadBlock = false;
      break;
    }
    if (reqStatus == FUNC_DATA_REQUIRED_NOT_LOAD && isTopBotColumnExpr(&pSup1->pCtx[i])) {
      currentBlockOnly = true;
    }
  }

  // The loop resets pBlockAgg at the start of every iteration and the break
  // path can leave a pointer into this block, so clear it once more before
  // returning: the caller must not keep a pointer into a released block.
  pBlockInfo->pBlockAgg = NULL;

  // release buffer pages
  if (pPage != NULL) {
    releaseBufPage(pTableScanInfo->base.pdInfo.pAggSup->pResultBuf, pPage);
  }

  // An all-NULL block may be needed to establish the group result row.
  if (notLoadBlock && (!blockNullLast || pRow != NULL)) {
    *status = FUNC_DATA_REQUIRED_NOT_LOAD;
    // A TOP/BOTTOM threshold may change in a later block, so currentBlockOnly
    // limits that pruning to the current block. An ascending LAST scan can be
    // followed by newer rows. A descending scan can ignore the remaining
    // blocks of this table for LAST/MAX once no active FIRST still needs older
    // blocks, while an ascending scan can end once every active aggregate is
    // FIRST and all of them already have a result.
    bool ignoreRemaining =
        !blockNullLast && !currentBlockOnly &&
        ((pTableScanInfo->base.cond.order == TSDB_ORDER_DESC && !hasFirst) ||
         (pTableScanInfo->base.cond.order == TSDB_ORDER_ASC && onlyFirst));
    if (ignoreRemaining) {
      code = insertTableToScanIgnoreList(pTableScanInfo, pBlockInfo->id.uid);
    }
  }

  return code;
}

static int32_t validateLastScanFilterView(const SQueryTableDataCond* pCond,
                                         const SSDataBlock* pView) {
  if (pCond->pFilterInputColIds == NULL || pView == NULL ||
      pView->pDataBlock == NULL || pView->info.rows <= 0 ||
      pView->info.rows > INT32_MAX) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  int32_t slots = taosArrayGetSize(pView->pDataBlock);
  if (slots > INT16_MAX) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  for (int32_t i = 0; i < taosArrayGetSize(pCond->pFilterInputColIds);
       ++i) {
    int16_t id = *(int16_t*)taosArrayGet(pCond->pFilterInputColIds, i);
    bool found = false;
    for (int32_t j = 0; j < pCond->numOfCols; ++j) {
      if (pCond->colList[j].colId != id) {
        continue;
      }
      int32_t slot = pCond->pSlotList[j];
      if (slot < 0 || slot >= slots) {
        return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      }
      SColumnInfoData* pCol = taosArrayGet(pView->pDataBlock, slot);
      if (pCol == NULL || pCol->info.type != pCond->colList[j].type ||
          (IS_VAR_DATA_TYPE(pCol->info.type)
               ? pCol->varmeta.offset == NULL
               : pCol->pData == NULL && pCol->nullbitmap == NULL)) {
        return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      }
      found = true;
    }
    if (!found) {
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t loadLastScanFilteredBlock(SOperatorInfo* pOperator,
                                         STableScanBase* pBase,
                                         SSDataBlock* pBlock,
                                         uint32_t* status,
                                         int64_t sourceRows,
                                         bool* pRetrieved) {
  SStorageAPI* pAPI = &pOperator->pTaskInfo->storageAPI;
  SSDataBlock* pView = NULL;
  const int32_t* pRowMap = NULL;
  SColumnInfoData* pResult = NULL;
  int32_t* pSelected = NULL;
  int32_t code = pAPI->tsdReader.tsdReaderGetFilterBlock(
      pBase->dataReader, &pView, &pRowMap);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  code = validateLastScanFilterView(&pBase->cond, pView);
  if (code != TSDB_CODE_SUCCESS || pRowMap == NULL) {
    return code != TSDB_CODE_SUCCESS
               ? code : TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  SFilterColumnParam param = {
      .numOfCols = taosArrayGetSize(pView->pDataBlock),
      .pDataBlock = pView->pDataBlock};
  code = filterSetDataFromSlotId(pOperator->exprSupp.pFilterInfo, &param);
  if (code != TSDB_CODE_SUCCESS) {
    goto _end;
  }
  int32_t filterStatus = 0;
  code = filterExecuteWithTaskCorrelation(pOperator->exprSupp.pFilterInfo,
                                          pView, &pResult, NULL,
                                          param.numOfCols, &filterStatus,
                                          pOperator->pTaskInfo);
  if (code != TSDB_CODE_SUCCESS) {
    goto _end;
  }
  pBase->readRecorder.checkRows += pView->info.rows;
  if (filterStatus == FILTER_RESULT_NONE_QUALIFIED) {
    *status = FUNC_DATA_REQUIRED_FILTEROUT;
    goto _end;
  }
  if (filterStatus != FILTER_RESULT_ALL_QUALIFIED &&
      (filterStatus != FILTER_RESULT_PARTIAL_QUALIFIED ||
       pResult == NULL || pResult->pData == NULL)) {
    code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    goto _end;
  }
  pSelected = taosMemoryMalloc(pView->info.rows * sizeof(int32_t));
  if (pSelected == NULL) {
    code = terrno;
    goto _end;
  }
  int32_t count = 0;
  for (int32_t i = 0; i < pView->info.rows; ++i) {
    if (pRowMap[i] < 0 ||
        (i > 0 && (int64_t)pRowMap[i] != (int64_t)pRowMap[i - 1] + 1)) {
      code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      goto _end;
    }
    if (filterStatus == FILTER_RESULT_ALL_QUALIFIED ||
        (!colDataIsNull_s(pResult, i) &&
         ((int8_t*)pResult->pData)[i] == 1)) {
      pSelected[count++] = pRowMap[i];
    }
  }
  if (count == 0) {
    *status = FUNC_DATA_REQUIRED_FILTEROUT;
    goto _end;
  }
  code = pAPI->tsdReader.tsdReaderSetLastScanCandidate(pBase->dataReader,
                                                     pSelected[count - 1]);
  if (code != TSDB_CODE_SUCCESS) {
    goto _end;
  }
  code = doDynamicPruneDataBlock(pOperator, pBlock, status, sourceRows);
  if (code != TSDB_CODE_SUCCESS ||
      *status == FUNC_DATA_REQUIRED_NOT_LOAD) {
    goto _end;
  }
  SSDataBlock* pOutput = NULL;
  // Retrieve owns releasing the reader even when materialization fails.
  *pRetrieved = true;
  code = pAPI->tsdReader.tsdReaderRetrieveSelectedDataBlock(
      pBase->dataReader, pSelected, count, &pOutput);
  if (code == TSDB_CODE_SUCCESS && pOutput != pBlock) {
    code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }

_end:
  colDataDestroy(pResult);
  taosMemoryFree(pResult);
  taosMemoryFree(pSelected);
  return code;
}

static int32_t doFilterByBlockSMA(SFilterInfo* pFilterInfo, SColumnDataAgg* pColsAgg, int32_t numOfCols,
                                  int32_t numOfRows, bool* keep) {
  if (pColsAgg == NULL || pFilterInfo == NULL) {
    *keep = true;
    return TSDB_CODE_SUCCESS;
  }

  return filterRangeExecute(pFilterInfo, pColsAgg, numOfCols, numOfRows, keep);
}

static int32_t doLoadBlockSMA(STableScanBase* pTableScanInfo, SSDataBlock* pBlock, SExecTaskInfo* pTaskInfo,
                              ETsdReaderBlockSmaMode mode, bool* pLoad, int64_t* pSourceRows, bool* pPartial) {
  SStorageAPI* pAPI = &pTaskInfo->storageAPI;
  bool         allColumnsHaveAgg = true;
  bool         hasNullSMA = false;
  int32_t      code = TSDB_CODE_SUCCESS;
  if (pLoad != NULL) {
    *pLoad = false;
  }

  if (pAPI->tsdReader.tsdReaderSetBlockSmaMode != NULL) {
    code = pAPI->tsdReader.tsdReaderSetBlockSmaMode(pTableScanInfo->dataReader, mode);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
  }

  code = pAPI->tsdReader.tsdReaderRetrieveBlockSMAInfo(pTableScanInfo->dataReader, pBlock, &allColumnsHaveAgg,
                                                       &hasNullSMA,
                                                       pSourceRows);
  if (pAPI->tsdReader.tsdReaderSetBlockSmaMode != NULL && mode != TSD_READER_BLOCK_SMA_MODE_NORMAL) {
    int32_t resetCode =
        pAPI->tsdReader.tsdReaderSetBlockSmaMode(pTableScanInfo->dataReader, TSD_READER_BLOCK_SMA_MODE_NORMAL);
    if (resetCode != TSDB_CODE_SUCCESS) {
      qError("%s failed to reset block SMA mode, code:%s", GET_TASKID(pTaskInfo), tstrerror(resetCode));
      if (code == TSDB_CODE_SUCCESS) {
        code = resetCode;
      }
    }
  }

  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  *pLoad = allColumnsHaveAgg && !hasNullSMA;
  if (pPartial != NULL) {
    *pPartial = mode == TSD_READER_BLOCK_SMA_MODE_REMOTE_FILTER && !allColumnsHaveAgg && !hasNullSMA &&
                pBlock->pBlockAgg != NULL;
  }

  return code;
}

static int32_t doSetTagColumnData(STableScanBase* pTableScanInfo, SSDataBlock* pBlock, SExecTaskInfo* pTaskInfo,
                                  int32_t rows) {
  int32_t    code = 0;
  SExprSupp* pSup = &pTableScanInfo->pseudoSup;
  if (pSup->numOfExprs > 0) {
    code = addTagPseudoColumnData(&pTableScanInfo->readHandle, pSup->pExprInfo, pSup->numOfExprs, pBlock, rows,
                                  pTaskInfo, pTableScanInfo->pTableListInfo, &pTableScanInfo->metaCache);
                                  // ignore the table not exists error, since this table may have been dropped during the scan procedure.
    if (code == TSDB_CODE_PAR_TABLE_NOT_EXIST) {
      code = 0;
    }
  }

  return code;
}

static int32_t convertScanBlockTimestamps(const STableScanInfo* pTableScanInfo, SSDataBlock* pBlock) {
  if (pTableScanInfo->outputTsPrecision <= TSDB_TIME_PRECISION_NANO) {
    uint8_t srcPrecision = pTableScanInfo->srcPrecision;
    uint8_t dstPrecision = pTableScanInfo->outputTsPrecision;
    if (srcPrecision <= TSDB_TIME_PRECISION_NANO && srcPrecision != dstPrecision) {
      for (int32_t colIdx = 0; colIdx < taosArrayGetSize(pBlock->pDataBlock); ++colIdx) {
        SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, colIdx);
        if (NULL == pCol || TSDB_DATA_TYPE_TIMESTAMP != pCol->info.type || NULL == pCol->pData) {
          continue;
        }
        int64_t* pTimestamps = (int64_t*)pCol->pData;
        for (int32_t row = 0; row < pBlock->info.rows; ++row) {
          if (!colDataIsNull_s(pCol, row)) {
            QRY_ERR_RET(convertTimePrecisionChecked(pTimestamps[row], srcPrecision, dstPrecision, &pTimestamps[row]));
          }
        }
        pCol->info.precision = dstPrecision;
      }
    }
  }
  return TSDB_CODE_SUCCESS;
}

typedef struct SAlignSeedSlot {
  int32_t slot;
  col_id_t colId;
  bool found;
} SAlignSeedSlot;

static bool alignSeedTracksId(const STableScanPhysiNode* node, col_id_t id, bool prev) {
  SNode* expr = NULL;
  FOREACH(expr, node->pAlignCols) {
    const SColumnNode* col = (const SColumnNode*)expr;
    if (col->colId == id) {
      if (col->alignMethod == ALIGN_METHOD_LINEAR) return true;
      if ((col->alignMethod == ALIGN_METHOD_PREV) == prev) return true;
    }
  }
  const SArray* ids = prev ? node->pAlignSeedPrevCols : node->pAlignSeedNextCols;
  for (int32_t i = 0; i < taosArrayGetSize(ids); ++i) {
    if (*(col_id_t*)taosArrayGet(ids, i) == id) return true;
  }
  return false;
}

static bool alignSeedTracksOrigin(const STableScanPhysiNode* node, const STableScanBase* base,
                                  const SArray* map, col_id_t id, bool prev) {
  if (!map) return alignSeedTracksId(node, id, prev);
  for (int32_t i = 0; i < taosArrayGetSize(map); ++i) {
    const SColIdSlotIdPair* pair = taosArrayGet(map, i);
    if (pair->orgColId != id) continue;
    for (int32_t j = 0; j < taosArrayGetSize(base->matchInfo.pList); ++j) {
      const SColMatchItem* match = taosArrayGet(base->matchInfo.pList, j);
      if (match->dstSlotId == pair->vtbSlotId && alignSeedTracksId(node, match->colId, prev)) return true;
    }
  }
  return false;
}

// Storage only initializes the requested slots. Align outputs and pseudo columns
// in the template can be variable-length and have no backing data yet.
static int32_t appendAlignSeedRow(const SQueryTableDataCond* cond, SSDataBlock* dst,
                                  const SSDataBlock* src, int32_t row) {
  int32_t out = dst->info.rows;
  for (int32_t slot = 0; slot < taosArrayGetSize(dst->pDataBlock); ++slot) {
    colDataSetNULL(taosArrayGet(dst->pDataBlock, slot), out);
  }
  for (int32_t i = 0; i < cond->numOfCols; ++i) {
    int32_t slot = cond->pSlotList ? cond->pSlotList[i] : i;
    const SColumnInfoData* col = taosArrayGet(src->pDataBlock, slot);
    if (!colDataIsNull_s(col, row)) {
      SColumnInfoData* target = taosArrayGet(dst->pDataBlock, slot);
      TAOS_CHECK_RETURN(colDataSetVal(target, out, colDataGetData(col, row), false));
    }
  }
  ++dst->info.rows;
  return TSDB_CODE_SUCCESS;
}

static int32_t collectAlignSeedRows(STableScanBase* seed, SExecTaskInfo* task, SSDataBlock* tmp,
                                    SArray* slots, SSDataBlock* result) {
  TsdReader* api = &seed->readerAPI;
  int32_t remaining = taosArrayGetSize(slots);
  while (remaining > 0 && !isTaskKilled(task)) {
    bool next = false;
    TAOS_CHECK_RETURN(api->tsdNextDataBlock(seed->dataReader, &next));
    if (!next) break;
    bool complete = false;
    int64_t sourceRows = 0;
    int32_t code = doLoadBlockSMA(seed, tmp, task, TSD_READER_BLOCK_SMA_MODE_LAST_NULL_ONLY,
                                  &complete, &sourceRows, NULL);
    bool skip = tmp->pBlockAgg != NULL && sourceRows > 0;
    for (int32_t i = 0; skip && i < taosArrayGetSize(slots); ++i) {
      SAlignSeedSlot* track = taosArrayGet(slots, i);
      SColumnDataAgg* agg = &tmp->pBlockAgg[track->slot];
      skip = track->found || (agg->colId == track->colId && agg->numOfNull == sourceRows);
    }
    if (skip || code) {
      api->tsdReaderReleaseDataBlock(seed->dataReader);
      if (code) return code;
      continue;
    }
    SSDataBlock* block = NULL;
    TAOS_CHECK_RETURN(api->tsdReaderRetrieveDataBlock(seed->dataReader, &block));
    if (!block) return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    for (int32_t row = 0; row < block->info.rows && remaining > 0; ++row) {
      bool keep = false;
      for (int32_t i = 0; i < taosArrayGetSize(slots); ++i) {
        SAlignSeedSlot* track = taosArrayGet(slots, i);
        SColumnInfoData* col = taosArrayGet(block->pDataBlock, track->slot);
        if (!track->found && !colDataIsNull_s(col, row)) {
          track->found = true;
          --remaining;
          keep = true;
        }
      }
      if (keep) TAOS_CHECK_RETURN(appendAlignSeedRow(&seed->cond, result, block, row));
    }
    seed->readRecorder.checkRows += block->info.rows;
  }
  return isTaskKilled(task) ? task->code : TSDB_CODE_SUCCESS;
}

// The storage reader returns rows in seek order, including composite keys.
// Reverse only the selected rows when emitting a seed before the main window.
static int32_t fetchAlignBoundarySeedBlock(SOperatorInfo* op, STableScanBase* base, SQueryTableDataCond* cond,
                                           STableKeyInfo key, SSDataBlock* shape, const SArray* map,
                                           STimeWindow window, bool before, SSDataBlock** output) {
  *output = NULL;
  const STableScanPhysiNode* node = op->pPhyNode;
  bool prev = (cond->order == TSDB_ORDER_ASC) == before;
  if (!(node->alignSeedMode & (prev ? ALIGN_SEED_PREV : ALIGN_SEED_NEXT)) ||
      window.skey > window.ekey || (prev ? window.skey == TSKEY_MIN : window.ekey == TSKEY_MAX)) {
    return TSDB_CODE_SUCCESS;
  }
  STableScanBase seed = {.readerAPI = base->readerAPI, .cond = *cond, .readHandle = base->readHandle};
  seed.cond.twindows = prev ? (STimeWindow){TSKEY_MIN, window.skey - 1} : (STimeWindow){window.ekey + 1, TSKEY_MAX};
  seed.cond.order = prev ? TSDB_ORDER_DESC : TSDB_ORDER_ASC;
  seed.cond.type = TIMEWINDOW_RANGE_CONTAINED;
  seed.cond.notLoadData = false;
  seed.cond.blockRowLimit = 0;
  seed.cond.mainFirst = false;
  seed.cond.lastScanType = LAST_SCAN_NONE;
  SArray* slots = taosArrayInit(1, sizeof(SAlignSeedSlot));
  if (!slots) return terrno;
  SSDataBlock* tmp = NULL;
  SSDataBlock* rows = NULL;
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t tsSlot = -1;
  for (int32_t i = 0; i < cond->numOfCols; ++i) {
    SAlignSeedSlot track = {.slot = cond->pSlotList ? cond->pSlotList[i] : i, .colId = cond->colList[i].colId};
    if (cond->colList[i].colId == PRIMARYKEY_TIMESTAMP_COL_ID) tsSlot = track.slot;
    if (alignSeedTracksOrigin(node, base, map, cond->colList[i].colId, prev) &&
        !taosArrayPush(slots, &track)) { code = terrno; goto _end; }
  }
  if (taosArrayGetSize(slots) == 0) goto _end;
  code = createOneDataBlock(shape, false, &tmp);
  if (!code) code = createOneDataBlock(shape, false, &rows);
  if (!code) code = blockDataEnsureCapacity(rows, taosArrayGetSize(slots));
  if (code) goto _end;
  taosRLockLatch(&op->pTaskInfo->lock);
  code = seed.readerAPI.tsdReaderOpen(base->readHandle.vnode, &seed.cond, &key, 1, tmp,
                                      (void**)&seed.dataReader, GET_TASKID(op->pTaskInfo), NULL);
  taosRUnLockLatch(&op->pTaskInfo->lock);
  if (code) goto _end;
  cond->endVersion = seed.cond.endVersion;
  code = collectAlignSeedRows(&seed, op->pTaskInfo, tmp, slots, rows);
  if (code || rows->info.rows == 0) goto _end;
  if (before && rows->info.rows > 1) {
    SSDataBlock* reversed = NULL;
    code = createOneDataBlock(rows, false, &reversed);
    if (!code) code = blockDataEnsureCapacity(reversed, rows->info.rows);
    for (int32_t i = rows->info.rows - 1; !code && i >= 0; --i) code = blockDataMergeNRows(reversed, rows, i, 1);
    blockDataDestroy(rows);
    rows = reversed;
    if (code) goto _end;
  }
  rows->info.id.uid = key.uid;
  rows->info.id.groupId = key.groupId;
  rows->info.id.baseGId = key.baseGId;
  rows->info.dataLoad = 1;
  code = blockDataUpdateTsWindow(rows, tsSlot);
  if (!code && !map && !node->pAlignCols) code = doSetTagColumnData(base, rows, op->pTaskInfo, rows->info.rows);
  if (!code) { *output = rows; rows = NULL; }
_end:
  if (seed.dataReader) {
    seed.readerAPI.tsdReaderSetExecInfo(seed.dataReader, &base->readRecorder);
    base->readRecorder.checkRows += seed.readRecorder.checkRows;
    seed.readerAPI.tsdReaderClose(seed.dataReader);
  }
  blockDataDestroy(tmp);
  blockDataDestroy(rows);
  taosArrayDestroy(slots);
  return code;
}

bool applyLimitOffset(SLimitInfo* pLimitInfo, SSDataBlock* pBlock, SExecTaskInfo* pTaskInfo) {
  SLimit*     pLimit = &pLimitInfo->limit;
  const char* id = GET_TASKID(pTaskInfo);

  if (pLimitInfo->remainOffset > 0) {
    if (pLimitInfo->remainOffset >= pBlock->info.rows) {
      pLimitInfo->remainOffset -= pBlock->info.rows;
      blockDataEmpty(pBlock);
      qDebug("current block ignore due to offset, current:%" PRId64 ", %s", pLimitInfo->remainOffset, id);
      return false;
    } else {
      int32_t code = blockDataTrimFirstRows(pBlock, pLimitInfo->remainOffset);
      if (code != TSDB_CODE_SUCCESS) {
        qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
        pTaskInfo->code = code;
        T_LONG_JMP(pTaskInfo->env, code);
      }
      pLimitInfo->remainOffset = 0;
    }
  }

  if (pLimit->limit != -1 && pLimit->limit <= (pLimitInfo->numOfOutputRows + pBlock->info.rows)) {
    // limit the output rows
    int32_t keep = (int32_t)(pLimit->limit - pLimitInfo->numOfOutputRows);
    blockDataKeepFirstNRows(pBlock, keep);

    pLimitInfo->numOfOutputRows += pBlock->info.rows;
    qDebug("output limit %" PRId64 " has reached, %s", pLimit->limit, id);
    return true;
  }

  pLimitInfo->numOfOutputRows += pBlock->info.rows;
  return false;
}

static bool skipSetTagColumnData(SOperatorInfo* pOperator) {
  return (pOperator->operatorType == QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN) &&
         ((STableScanInfo*)pOperator->info)->ignoreTag;
}

static int32_t saveVtableReaderLimit(SOperatorInfo* pOperator) {
  if (QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN != pOperator->operatorType ||
      !pOperator->dynamicTask) {
    return TSDB_CODE_SUCCESS;
  }
  STableScanInfo* pInfo = pOperator->info;
  if (!pInfo->virtualStableScan || NULL == pInfo->pVtableReaderLimits) {
    return TSDB_CODE_SUCCESS;
  }
  STableKeyInfo* pTable = tableListGetInfo(pInfo->base.pTableListInfo, 0);
  if (NULL == pTable) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  SLimitInfo* pSaved = taosHashGet(pInfo->pVtableReaderLimits, &pTable->uid,
                                  sizeof(pTable->uid));
  if (NULL != pSaved) {
    *pSaved = pInfo->base.limitInfo;
    return TSDB_CODE_SUCCESS;
  }
  return taosHashPut(pInfo->pVtableReaderLimits, &pTable->uid, sizeof(pTable->uid),
                     &pInfo->base.limitInfo, sizeof(pInfo->base.limitInfo));
}

static void bindScanRemoteFilter(STableScanBase* base, STableScanPhysiNode* scan, SExecTaskInfo* task,
                                 SFilterInfo* filter) {
  if (task->pSubJobCtx && !IS_STREAM_MODE(task) && !task->pStreamRuntimeInfo && !base->readHandle.streamRtInfo &&
      !scan->scan.virtualStableScan && scan->scan.outputTsPrecision > TSDB_TIME_PRECISION_NANO &&
      !scan->scan.node.dynamicOp && !scan->pAlignCols &&
      !interpModeUsesPhasedProtocol(scan->interpMode) && !scan->pExtScanRange && !base->readHandle.extWinRangeValid &&
      base->cond.type == TIMEWINDOW_RANGE_CONTAINED) {
    base->remoteFilter = filter;
    base->remoteCtx = task->pSubJobCtx;
  }
}

static int32_t prepareScanRemoteWindow(STableScanBase* base, STimeWindow* window) {
  if (!base->remoteFilter) return TSDB_CODE_SUCCESS;
  return filterPrepareRemoteRange(base->remoteFilter, base->remoteCtx, qPeekRemoteResult, window);
}

static int32_t resetScanReaderWindow(STableScanBase* base, TsdReader* api) {
  STimeWindow original = base->cond.twindows;
  int32_t code = prepareScanRemoteWindow(base, &base->cond.twindows);
  if (!code) code = api->tsdReaderResetStatus(base->dataReader, &base->cond);
  base->cond.twindows = original;
  return code;
}

static void tableMergeScanDoSkipTable(uint64_t uid, void* pTableMergeOpInfo);

/*
 * A rows-only (not-load) block stands for one storage block: the aggregate consumes it as one
 * group, reads the group's tbname from its first row, and takes the physical row count from
 * smaSourceRows. Give the block that representation explicitly -- one row plus a synthesized
 * primary-timestamp aggregate (the ts column is never null) -- so no column is materialized for
 * rows that do not exist.
 */
static int32_t setCountOneRowBlock(STableScanBase* pTableScanInfo, SSDataBlock* pBlock) {
  int32_t tsSlot = -1;
  for (int32_t i = 0; i < pTableScanInfo->cond.numOfCols; ++i) {
    if (pTableScanInfo->cond.colList[i].colId == PRIMARYKEY_TIMESTAMP_COL_ID) {
      tsSlot = pTableScanInfo->cond.pSlotList ? pTableScanInfo->cond.pSlotList[i] : i;
      break;
    }
  }
  int32_t num = (int32_t)taosArrayGetSize(pBlock->pDataBlock);
  if (tsSlot < 0 || tsSlot >= num) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  if (pBlock->pBlockAggBuf == NULL || pBlock->pBlockAggBufSize != (uint32_t)num) {
    SColumnDataAgg* pBuf = taosMemoryRealloc(pBlock->pBlockAggBuf, num * sizeof(SColumnDataAgg));
    if (NULL == pBuf) {
      return terrno;
    }
    pBlock->pBlockAggBuf = pBuf;
    pBlock->pBlockAggBufSize = (uint32_t)num;
  }
  for (int32_t i = 0; i < num; ++i) {
    pBlock->pBlockAggBuf[i].colId = -1;
  }
  SColumnDataAgg* pAgg = &pBlock->pBlockAggBuf[tsSlot];
  *pAgg = (SColumnDataAgg){0};
  pAgg->colId = PRIMARYKEY_TIMESTAMP_COL_ID;
  pAgg->numOfNull = 0;
  pBlock->pBlockAgg = pBlock->pBlockAggBuf;
  return TSDB_CODE_SUCCESS;
}

static bool paraBlockInRange(const SExecTaskInfo* pTaskInfo, uint64_t uid, int64_t skey, int32_t rows);

static int32_t loadDataBlock(SOperatorInfo* pOperator,
                             STableScanBase* pTableScanInfo,
                             SSDataBlock* pBlock, uint32_t* status,
                             const SSortHandle* pPruneSort) {
  int32_t        code = TSDB_CODE_SUCCESS;
  int32_t        lino = 0;
  SExecTaskInfo* pTaskInfo = pOperator->pTaskInfo;
  SStorageAPI*   pAPI = &pTaskInfo->storageAPI;
  bool           loadSMA = false;
  int64_t        sourceRows = pBlock->info.rows;
  bool           filterApplied = false;
  bool           readerReleased = false;
  bool           smaLoadAttempted = false;
  bool           overlap = false;
  bool           maxInterval = false;
  bool           virtualStableScan =
      pOperator->operatorType == QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN &&
      ((STableScanInfo*)pOperator->info)->virtualStableScan;
  // TIME_ALIGN must see every row: no block pruning/SMA/filter/limit may run
  // before the align stage.  They are applied to the published block instead.
  bool alignActive = false;
  if (pOperator->operatorType == QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN) {
    alignActive = ((STableScanInfo*)pOperator->info)->pAlignStage != NULL;
  } else if (pOperator->operatorType == QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN) {
    alignActive = ((STableMergeScanInfo*)pOperator->info)->pAlignStage != NULL;
  }

  SFileBlockLoadRecorder* pCost = &pTableScanInfo->readRecorder;

  pCost->totalBlocks += 1;
  *status = pTableScanInfo->dataBlockLoadFlag;
  if ((virtualStableScan || pBlock->info.lastScanCandidate) &&
      *status == FUNC_DATA_REQUIRED_SMA_LOAD) {
    *status = FUNC_DATA_REQUIRED_DATA_LOAD;
  }

  if (alignActive) {
    (*status) = FUNC_DATA_REQUIRED_DATA_LOAD;
  } else if (pOperator->exprSupp.pFilterInfo != NULL) {
    (*status) = FUNC_DATA_REQUIRED_DATA_LOAD;
  } else {
    int  ret =
        overlapWithTimeWindow(&pTableScanInfo->pdInfo.interval, &pBlock->info, pTableScanInfo->cond.order, &overlap);
    if (ret != TSDB_CODE_SUCCESS) {
      return ret;
    }
    if (overlap) {
      (*status) = FUNC_DATA_REQUIRED_DATA_LOAD;
    } else if ((maxInterval = canUseSmaForIntervalMax(pOperator))) {
      (*status) = FUNC_DATA_REQUIRED_SMA_LOAD;
    }
  }

  SDataBlockInfo* pBlockInfo = &pBlock->info;
  pBlock->pBlockAgg = NULL;
  pBlockInfo->pBlockAgg = NULL;

  // A LAST candidate exposes only its latest key, while an earlier row can satisfy the filter.
  if (pTableScanInfo->remoteFilter && !pBlockInfo->lastScanCandidate && pBlockInfo->rows > 0 &&
      pBlockInfo->window.skey <= pBlockInfo->window.ekey) {
    STimeWindow window = pBlockInfo->window;
    code = prepareScanRemoteWindow(pTableScanInfo, &window);
    if (code) {
      pAPI->tsdReader.tsdReaderReleaseDataBlock(pTableScanInfo->dataReader);
      return code;
    }
    if (window.skey > window.ekey) *status = FUNC_DATA_REQUIRED_FILTEROUT;
  }

  if (*status != FUNC_DATA_REQUIRED_FILTEROUT &&
      !paraBlockInRange(pTaskInfo, pBlockInfo->id.uid, pBlockInfo->window.skey, pBlockInfo->rows)) {
    *status = FUNC_DATA_REQUIRED_FILTEROUT;
  }

  if (*status == FUNC_DATA_REQUIRED_FILTEROUT) {
    qDebug("%s data block filter out, brange:%" PRId64 "-%" PRId64 ", rows:%" PRId64, GET_TASKID(pTaskInfo),
           pBlockInfo->window.skey, pBlockInfo->window.ekey, pBlockInfo->rows);
    pCost->filterOutBlocks += 1;
    pAPI->tsdReader.tsdReaderReleaseDataBlock(pTableScanInfo->dataReader);
    return TSDB_CODE_SUCCESS;
  } else if (*status == FUNC_DATA_REQUIRED_NOT_LOAD) {
    if (!canMaterializeCountAsOneRow(pOperator)) {
      qDebug("%s rows-only block crosses a data sink, materializing source rows", GET_TASKID(pTaskInfo));
      *status = FUNC_DATA_REQUIRED_DATA_LOAD;
    } else {
      qDebug("%s data block skipped, brange:%" PRId64 "-%" PRId64 ", rows:%" PRId64 ", uid:%" PRIu64,
             GET_TASKID(pTaskInfo), pBlockInfo->window.skey, pBlockInfo->window.ekey, pBlockInfo->rows,
             pBlockInfo->id.uid);
      if (!skipSetTagColumnData(pOperator)) {
        /* One output row per storage block; group-key functions read only the first row. */
        code = doSetTagColumnData(pTableScanInfo, pBlock, pTaskInfo, 1);
      }
      if (code == TSDB_CODE_SUCCESS && pBlockInfo->rows > 0) {
        int64_t physicalRows = pBlockInfo->rows;
        if (physicalRows > INT32_MAX) {
          pAPI->tsdReader.tsdReaderReleaseDataBlock(pTableScanInfo->dataReader);
          qError("%s rows-only source rows:%" PRId64 " exceeds int32 range", GET_TASKID(pTaskInfo), physicalRows);
          return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
        }
        code = setCountOneRowBlock(pTableScanInfo, pBlock);
        if (code == TSDB_CODE_SUCCESS) {
          pBlockInfo->smaSourceRows = (int32_t)physicalRows;
          pBlockInfo->rows = 1;
        }
      }
      pCost->skipBlocks += 1;
      pAPI->tsdReader.tsdReaderReleaseDataBlock(pTableScanInfo->dataReader);
      return code;
    }
  }
  if (*status == FUNC_DATA_REQUIRED_SMA_LOAD &&
      !canMaterializeSmaAsOneRow(pOperator, pTableScanInfo)) {
    // The one-row SMA form stands for a whole storage block only while the block stays inside
    // this task (or is handed off locally). Published through a data sink, its source row count
    // is lost, so load the ordinary data block instead.
    *status = FUNC_DATA_REQUIRED_DATA_LOAD;
  }
  if (*status == FUNC_DATA_REQUIRED_SMA_LOAD) {
    loadSMA = true;  // mark the operation of load sma;
    smaLoadAttempted = true;
    bool success = true;
    ETsdReaderBlockSmaMode smaMode = maxInterval ? TSD_READER_BLOCK_SMA_MODE_MAX_ONLY
                                                 : TSD_READER_BLOCK_SMA_MODE_NORMAL;
    code = doLoadBlockSMA(pTableScanInfo, pBlock, pTaskInfo, smaMode, &success, NULL, NULL);
    if (code) {
      pAPI->tsdReader.tsdReaderReleaseDataBlock(pTableScanInfo->dataReader);
      qError("%s failed to retrieve sma info", GET_TASKID(pTaskInfo));
      QUERY_CHECK_CODE(code, lino, _end);
    }

    if (success) {
      qDebug("%s data block SMA loaded, brange:%" PRId64 "-%" PRId64 ", rows:%" PRId64, GET_TASKID(pTaskInfo),
             pBlockInfo->window.skey, pBlockInfo->window.ekey, pBlockInfo->rows);

      if (pBlockInfo->rows > INT32_MAX) {
        pAPI->tsdReader.tsdReaderReleaseDataBlock(pTableScanInfo->dataReader);
        qError("%s SMA source rows:%" PRId64 " exceeds int32 range", GET_TASKID(pTaskInfo), pBlockInfo->rows);
        return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      }

      pBlockInfo->smaSourceRows = (int32_t)pBlockInfo->rows;
      pBlockInfo->rows = 1;

      if (!skipSetTagColumnData(pOperator)) {
        code = doSetTagColumnData(pTableScanInfo, pBlock, pTaskInfo, pBlock->info.rows);
      }
      pAPI->tsdReader.tsdReaderReleaseDataBlock(pTableScanInfo->dataReader);
      return code;
    } else {
      // failed to load the block sma data,
      // data block statistics does not exist, load data block instead
      qDebug("%s failed to load SMA, since not all columns have SMA", GET_TASKID(pTaskInfo));
      *status = FUNC_DATA_REQUIRED_DATA_LOAD;
    }
  }

  if (*status != FUNC_DATA_REQUIRED_DATA_LOAD) {
    pAPI->tsdReader.tsdReaderReleaseDataBlock(pTableScanInfo->dataReader);
    qError("%s loadDataBlock invalid status:%d", GET_TASKID(pTaskInfo), *status);
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }

  if (pBlockInfo->lastScanCandidate) {
    // Candidate rows cannot prove all physical rows NULL; compare keys first.
    code = doDynamicPruneDataBlock(pOperator, pBlock, status, 0);
    if (code != TSDB_CODE_SUCCESS ||
        *status == FUNC_DATA_REQUIRED_NOT_LOAD) {
      goto _dynamic_prune_done;
    }
  }

  // try to filter data block according to sma info
  if (!virtualStableScan && !alignActive && !loadSMA &&
      pOperator->exprSupp.pFilterInfo != NULL) {
    ETsdReaderBlockSmaMode blockSmaMode = TSD_READER_BLOCK_SMA_MODE_NORMAL;
    bool candidate = pBlockInfo->lastScanCandidate;
    if (!candidate && filterHasRemoteRange(pTableScanInfo->remoteFilter)) {
      blockSmaMode = TSD_READER_BLOCK_SMA_MODE_REMOTE_FILTER;
    } else if (filterBlockSmaOnlyUsesNumOfNull(pOperator->exprSupp.pFilterInfo)) {
      blockSmaMode = TSD_READER_BLOCK_SMA_MODE_NUM_OF_NULL_ONLY;
    }

    bool success = true;
    bool partial = false;
    code = doLoadBlockSMA(pTableScanInfo, pBlock, pTaskInfo, blockSmaMode,
                          &success, candidate ? &sourceRows : NULL, &partial);
    if (code) {
      pAPI->tsdReader.tsdReaderReleaseDataBlock(pTableScanInfo->dataReader);
      qError("%s failed to retrieve sma info", GET_TASKID(pTaskInfo));
      QUERY_CHECK_CODE(code, lino, _end);
    }

    // A candidate describes one key; its SMA describes the physical block.
    // NULL counts in SColumnDataAgg are signed 16-bit values.
    if (candidate) {
      smaLoadAttempted = success;
      if (!success) pBlock->pBlockAgg = NULL;
      success = success && sourceRows > 0 && sourceRows <= INT16_MAX;
    }
    if (success || partial) {
      size_t size = taosArrayGetSize(pBlock->pDataBlock);
      bool   keep = false;
      if (partial) {
        // The runtime range treats missing column statistics as unknown.
        code = filterRemoteRangeMayMatch(pTableScanInfo->remoteFilter, pBlock->pBlockAgg, size, sourceRows, &keep);
      } else {
        code = doFilterByBlockSMA(pOperator->exprSupp.pFilterInfo, pBlock->pBlockAgg, size, sourceRows, &keep);
      }
      if (code) {
        pAPI->tsdReader.tsdReaderReleaseDataBlock(pTableScanInfo->dataReader);
        qError("%s failed to do filter by block sma, code:%s", GET_TASKID(pTaskInfo), tstrerror(code));
        QUERY_CHECK_CODE(code, lino, _end);
      }

      if (!keep) {
        qDebug("%s data block filter out by block SMA, brange:%" PRId64 "-%" PRId64 ", rows:%" PRId64,
               GET_TASKID(pTaskInfo), pBlockInfo->window.skey, pBlockInfo->window.ekey, pBlockInfo->rows);
        pCost->filterOutBlocks += 1;
        (*status) = FUNC_DATA_REQUIRED_FILTEROUT;
        pBlock->pBlockAgg = NULL;
        pBlockInfo->pBlockAgg = NULL;

        pAPI->tsdReader.tsdReaderReleaseDataBlock(pTableScanInfo->dataReader);
        return TSDB_CODE_SUCCESS;
      }
    }
  }

  // A block crossing interval boundaries must be read as data. Its SMA cannot
  // prune the per-window aggregation, so avoid a redundant SMA read.
  // Only TableScan receives the aggregate result state used by dynamic
  // pruning. TableMergeScan still uses the shared filter-SMA path above.
  bool aggDynamicPrune =
      pOperator->operatorType == QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN;
  if (aggDynamicPrune && !virtualStableScan && !overlap && !maxInterval && !smaLoadAttempted &&
      (needsLastNullSmaForDynamicPrune(pOperator, pBlock) || needsAggSmaForDynamicPrune(pOperator))) {
    bool success = false;
    pBlock->pBlockAgg = NULL;
    pBlockInfo->pBlockAgg = NULL;
    code = doLoadBlockSMA(pTableScanInfo, pBlock, pTaskInfo, TSD_READER_BLOCK_SMA_MODE_LAST_NULL_ONLY,
                          &success, &sourceRows, NULL);
    if (code) {
      pAPI->tsdReader.tsdReaderReleaseDataBlock(pTableScanInfo->dataReader);
      qError("%s failed to retrieve SMA for dynamic prune", GET_TASKID(pTaskInfo));
      QUERY_CHECK_CODE(code, lino, _end);
    }
  }

  // Virtual scans can prune by timestamp after LAST has a result for each source column.
  if (aggDynamicPrune && !maxInterval && !alignActive) {
    code = doDynamicPruneDataBlock(pOperator, pBlock, status, sourceRows);
  }
  if (code == TSDB_CODE_SUCCESS && pBlockInfo->lastScanCandidate &&
      *status != FUNC_DATA_REQUIRED_NOT_LOAD &&
      pOperator->exprSupp.pFilterInfo != NULL) {
    code = loadLastScanFilteredBlock(pOperator, pTableScanInfo, pBlock,
                                      status, sourceRows,
                                      &readerReleased);
    filterApplied = true;
  }

_dynamic_prune_done:
  pBlock->pBlockAgg = NULL;
  pBlockInfo->pBlockAgg = NULL;
  if (code) {
    if (!readerReleased) {
      pAPI->tsdReader.tsdReaderReleaseDataBlock(pTableScanInfo->dataReader);
    }
    QUERY_CHECK_CODE(code, lino, _end);
  }

  if (*status == FUNC_DATA_REQUIRED_FILTEROUT) {
    pCost->filterOutBlocks += 1;
    pAPI->tsdReader.tsdReaderReleaseDataBlock(pTableScanInfo->dataReader);
    return TSDB_CODE_SUCCESS;
  }

  if (*status == FUNC_DATA_REQUIRED_NOT_LOAD) {
    qDebug("%s data block skipped due to dynamic prune, brange:%" PRId64 "-%" PRId64 ", rows:%" PRId64,
           GET_TASKID(pTaskInfo), pBlockInfo->window.skey, pBlockInfo->window.ekey, pBlockInfo->rows);
    pCost->skipBlocks += 1;
    pAPI->tsdReader.tsdReaderReleaseDataBlock(pTableScanInfo->dataReader);

    STableScanInfo* p1 = pOperator->info;
    if (taosHashGetSize(p1->pIgnoreTables) == taosArrayGetSize(p1->base.pTableListInfo->pTableList)) {
      *status = FUNC_DATA_REQUIRED_ALL_FILTEROUT;
    } else {
      *status = FUNC_DATA_REQUIRED_FILTEROUT;
    }
    return TSDB_CODE_SUCCESS;
  }

  if (!filterApplied) {
    bool wasCandidate = pBlock->info.lastScanCandidate;
    if (!wasCandidate) {
      pCost->checkRows += pBlock->info.rows;
    }
    SSDataBlock* p = NULL;
    code = pAPI->tsdReader.tsdReaderRetrieveDataBlock(
        pTableScanInfo->dataReader, &p);
    if (code != TSDB_CODE_SUCCESS || p != pBlock) {
      return code != TSDB_CODE_SUCCESS
                 ? code : TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
    if (wasCandidate) {
      pCost->checkRows += pBlock->info.rows;
    }
  }

  if (pPruneSort != NULL) {
    int64_t loadedRows = pBlock->info.rows;
    if (tsortTrimMergeBlock(pPruneSort, pBlock)) {
      pCost->checkRows -= loadedRows - pBlock->info.rows;
      // The discarded suffix proves that later rows of this table also lose.
      tableMergeScanDoSkipTable(pBlock->info.id.uid, pOperator);
    }
  }

  if (!skipSetTagColumnData(pOperator)) {
    code = doSetTagColumnData(pTableScanInfo, pBlock, pTaskInfo, pBlock->info.rows);
    QUERY_CHECK_CODE(code, lino, _end);
  }

  if (pOperator->exprSupp.pFilterInfo != NULL && !alignActive &&
      !filterApplied) {
    int64_t st = taosGetTimestampUs();
    code = doFilterWithTaskCorrelation(pBlock, pOperator->exprSupp.pFilterInfo, &pTableScanInfo->matchInfo, NULL,
                                       pTaskInfo);
    QUERY_CHECK_CODE(code, lino, _end);
    double  el = (taosGetTimestampUs() - st) / 1000.0;
    pTableScanInfo->readRecorder.filterTime += el;

    if (pBlock->info.rows == 0) {
      pCost->filterOutBlocks += 1;
      qDebug("%s data block filter out, brange:%" PRId64 "-%" PRId64 ", rows:%" PRId64 ", elapsed time:%.2f ms",
             GET_TASKID(pTaskInfo), pBlockInfo->window.skey, pBlockInfo->window.ekey, pBlockInfo->rows, el);
    } else {
      qDebug("%s data block filter applied, elapsed time:%.2f ms", GET_TASKID(pTaskInfo), el);
    }
  }

  bool limitReached = alignActive ? false : applyLimitOffset(&pTableScanInfo->limitInfo, pBlock, pTaskInfo);
  if (limitReached) {  // set operator flag is done
    setOperatorCompleted(pOperator);
  }
  code = saveVtableReaderLimit(pOperator);
  QUERY_CHECK_CODE(code, lino, _end);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

#if defined(BUILD_TEST)
EFuncDataRequired scanTestLastScanDynDataRequired(STableScanInfo* pInfo,
                                                int32_t functionId,
                                                void* pEntry,
                                                SDataBlockInfo* pBlock) {
  return lastScanDynDataRequired(pInfo, functionId, pEntry, pBlock);
}
#endif

#if defined(BUILD_TEST)
int32_t scanTestLoadDataBlock(SOperatorInfo* pOperator,
                              STableScanBase* pBase, SSDataBlock* pBlock,
                              uint32_t* status) {
  return loadDataBlock(pOperator, pBase, pBlock, status, NULL);
}
#endif

static void prepareForDescendingScan(STableScanBase* pTableScanInfo, SqlFunctionCtx* pCtx, int32_t numOfOutput) {
  SET_REVERSE_SCAN_FLAG(pTableScanInfo);

  switchCtxOrder(pCtx, numOfOutput);
  pTableScanInfo->cond.order = TSDB_ORDER_DESC;
  // STimeWindow* pTWindow = &pTableScanInfo->cond.twindows;
  // TSWAP(pTWindow->skey, pTWindow->ekey);
}

typedef struct STableCachedVal {
  const char* pName;
  STag*       pTags;
} STableCachedVal;

static void freeTableCachedVal(void* param) {
  if (param == NULL) {
    return;
  }

  STableCachedVal* pVal = param;
  taosMemoryFree((void*)pVal->pName);
  taosMemoryFree(pVal->pTags);
  taosMemoryFree(pVal);
}

static int32_t createTableCacheVal(const SMetaReader* pMetaReader, STableCachedVal** ppResVal) {
  int32_t          code = TSDB_CODE_SUCCESS;
  int32_t          lino = 0;
  STableCachedVal* pVal = taosMemoryMalloc(sizeof(STableCachedVal));
  QUERY_CHECK_NULL(pVal, code, lino, _end, terrno);

  pVal->pTags = NULL;
  pVal->pName = taosStrdup(pMetaReader->me.name);
  QUERY_CHECK_NULL(pVal->pName, code, lino, _end, terrno);

  // only child table has tag value in ctbEntry; normal/virtual-normal tables keep owned tags in
  // ntbEntry.pTags (same union  -  reading ctbEntry.pTags there is garbage)
  if (pMetaReader->me.type == TSDB_CHILD_TABLE || pMetaReader->me.type == TSDB_VIRTUAL_CHILD_TABLE) {
    STag* pTag = (STag*)pMetaReader->me.ctbEntry.pTags;
    if (pTag != NULL) {
      pVal->pTags = taosMemoryMalloc(pTag->len);
      QUERY_CHECK_NULL(pVal->pTags, code, lino, _end, terrno);
      memcpy(pVal->pTags, pTag, pTag->len);
    }
  } else if (pMetaReader->me.type == TSDB_NORMAL_TABLE || pMetaReader->me.type == TSDB_VIRTUAL_NORMAL_TABLE) {
    STag* pTag = (STag*)pMetaReader->me.ntbEntry.pTags;
    if (pTag != NULL) {
      pVal->pTags = taosMemoryMalloc(pTag->len);
      QUERY_CHECK_NULL(pVal->pTags, code, lino, _end, terrno);
      memcpy(pVal->pTags, pTag, pTag->len);
    }
  }

  (*ppResVal) = pVal;

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    freeTableCachedVal(pVal);
  }
  return code;
}

// const void *key, size_t keyLen, void *value
static void freeCachedMetaItem(const void* key, size_t keyLen, void* value, void* ud) {
  (void)key;
  (void)keyLen;
  (void)ud;
  freeTableCachedVal(value);
}

// The placeholder retains ordinary NULL metadata for diagnostics and checks;
// its payload is omitted. Only the immediate aggregate reads the owned value.
static SColumnInfoData* getConstTagOutputColumn(SSDataBlock* pBlock, int32_t slotId) {
  SConstTagColumn* pConst = blockDataGetConstTagColumn(pBlock, slotId);
  if (pConst == NULL || pBlock->info.id.uid == 0 || pBlock->info.blankFill) {
    if (pConst != NULL) {
      pConst->uid = 0;
      SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, slotId);
      pCol->info.noData = false;
    }
    return NULL;
  }
  SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, slotId);
  // Empty-table placeholders reuse this block and write NULL fixed-width
  // values. Keep their buffer even while only the owned constant is read.
  pCol->hasNull = true;
  pCol->info.noData = true;
  if (IS_VAR_DATA_TYPE(pCol->info.type)) {
    taosMemoryFreeClear(pCol->pData);
    pCol->varmeta.length = 0;
    pCol->varmeta.allocLen = 0;
  }
  colInfoDataCleanup(&pConst->column, 1);
  pConst->uid = pBlock->info.id.uid;
  return &pConst->column;
}

static void doSetNullValue(SSDataBlock* pBlock, const SExprInfo* pExpr, int32_t numOfExpr) {
  for (int32_t j = 0; j < numOfExpr; ++j) {
    int32_t dstSlotId = pExpr[j].base.resSchema.slotId;

    SColumnInfoData* pColInfoData = taosArrayGet(pBlock->pDataBlock, dstSlotId);
    SColumnInfoData* pConstCol = getConstTagOutputColumn(pBlock, dstSlotId);
    colDataSetNNULL(pConstCol ? pConstCol : pColInfoData, 0, pConstCol ? 1 : pBlock->info.rows);
  }
}

static bool requiresTableMetaForPseudoColumns(const SExprInfo* pExpr, int32_t numOfExpr, const char* pTbname) {
  for (int32_t i = 0; i < numOfExpr; ++i) {
    int32_t functionId = pExpr[i].pExpr->_function.functionId;
    if (!fmIsScanPseudoColumnFunc(functionId)) {
      return true;
    }

    int32_t functionType = pExpr[i].pExpr->_function.functionType;
    if (functionType == FUNCTION_TYPE_TBNAME && pTbname == NULL) {
      return true;
    }
    if (functionType != FUNCTION_TYPE_TBNAME && functionType != FUNCTION_TYPE_VGID &&
        functionType != FUNCTION_TYPE_VGVER) {
      return true;
    }
  }
  return false;
}

// Make sure a destination column can take `rows` values before it is filled.
// Fixed-width columns need both the payload buffer and the NULL bitmap (the
// NULL filler writes the bitmap and memsets the payload); variable-width ones
// need the per-row offset array, because colDataSetNItems only grows the
// payload and then writes varmeta.offset[i]. Capacity is only grown on a column
// that was never allocated: colInfoDataEnsureCapacity sizes the column to
// exactly `rows`, which would shrink a block column that was allocated for the
// larger block capacity, and variable-width payload is reserved by
// colDataSetNItems itself.
static int32_t ensureScalarGroupDstCapacity(SColumnInfoData* pDst, int32_t rows) {
  if (IS_VAR_DATA_TYPE(pDst->info.type)) {
    if (pDst->varmeta.offset == NULL) {
      return colInfoDataEnsureCapacity(pDst, rows, false);
    }
    return TSDB_CODE_SUCCESS;
  }
  if (pDst->pData == NULL || pDst->nullbitmap == NULL) {
    return colInfoDataEnsureCapacity(pDst, rows, false);
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t setScalarGroupColumnData(const STableListInfo* pTableListInfo, int32_t slotId, uint64_t uid,
                                        SColumnInfoData* pDst, int32_t rows, bool* pSet) {
  *pSet = false;
  if (pTableListInfo == NULL || pTableListInfo->pGroupDataSlots == NULL) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t* pDataIndex = taosHashGet(pTableListInfo->pGroupDataSlots, &slotId, sizeof(slotId));
  if (pDataIndex == NULL) {
    return TSDB_CODE_SUCCESS;
  }
  int32_t* pRow = pTableListInfo->pGroupDataRows
                      ? taosHashGet(pTableListInfo->pGroupDataRows, &uid, sizeof(uid))
                      : NULL;
  int32_t groupDataSize = pTableListInfo->pGroupData ? taosArrayGetSize(pTableListInfo->pGroupData) : 0;
  // A missing per-table row or a released group column is a normal fallback
  // case (for example a cache-hit path or an aggregate block whose uid is not
  // a table uid): leave the column unset so the caller evaluates it from the
  // table's own tags instead of failing the whole query. The data index is
  // validated independently because the slot map and group data are built in
  // separate steps.
  if (pRow == NULL || *pDataIndex < 0 || *pDataIndex >= groupDataSize || *pRow < 0 ||
      *pRow >= taosArrayGetSize(pTableListInfo->pTableList)) {
    qTrace("no reusable scalar group result, uid:%" PRIu64 " slot:%d, fallback to table tags", uid, slotId);
    return TSDB_CODE_SUCCESS;
  }
  SColumnInfoData* pSrc = taosArrayGetP(pTableListInfo->pGroupData, *pDataIndex);
  if (pSrc == NULL) {
    qTrace("no reusable scalar group result, uid:%" PRIu64 " slot:%d, fallback to table tags", uid, slotId);
    return TSDB_CODE_SUCCESS;
  }

  // The cached result must be schema compatible with the output column.
  // Variable-length values carry their own length and colDataSetNItems sizes
  // the destination from the data, so a wider declared output column (e.g.
  // virtual-table widening) is safe to fill. Fixed-width values are copied
  // with the destination width, so a width mismatch could over-read the
  // source; fall back to the table tags instead.
  if (pSrc->info.type != pDst->info.type) {
    return TSDB_CODE_SUCCESS;
  }
  // Precision/scale carry semantics for TIMESTAMP and DECIMAL even when the
  // type and width match, so a differently declared output must fall back as
  // well instead of copying values with another time unit or scale.
  if (pSrc->info.precision != pDst->info.precision || pSrc->info.scale != pDst->info.scale) {
    return TSDB_CODE_SUCCESS;
  }
  if (!IS_VAR_DATA_TYPE(pSrc->info.type) && pSrc->info.bytes != pDst->info.bytes) {
    return TSDB_CODE_SUCCESS;
  }

  // Both fill paths write through the payload/bitmap (fixed-width) or the
  // offset array (variable-width), so size the destination once for the rows
  // being filled before branching on the source value.
  int32_t code = ensureScalarGroupDstCapacity(pDst, rows);
  if (code == TSDB_CODE_SUCCESS) {
    if (colDataIsNull_s(pSrc, *pRow)) {
      colDataSetNNULL(pDst, 0, rows);
    } else {
      // colDataSetNItems only writes payload. A reused output column may still
      // carry NULL bits from an earlier fill, so clear them before overwriting
      // those rows; otherwise the copied values would be read back as NULL.
      if (!IS_VAR_DATA_TYPE(pDst->info.type) && pDst->nullbitmap != NULL) {
        memset(pDst->nullbitmap, 0, BitmapLen(rows));
      }
      pDst->hasNull = false;
      code = colDataSetNItems(pDst, 0, colDataGetData(pSrc, *pRow), rows, 1, false);
    }
  }
  // Only claim the column has data once the fill succeeded, so a failed fill
  // cannot leave a half-initialized column marked as fully populated.
  if (code == TSDB_CODE_SUCCESS) {
    pDst->info.noData = false;
  }
  *pSet = code == TSDB_CODE_SUCCESS;
  return code;
}

#if defined(BUILD_TEST)
int32_t scanTestSetScalarGroupColumnData(const STableListInfo* pTableListInfo, int32_t slotId, uint64_t uid,
                                         SColumnInfoData* pDst, int32_t rows, bool* pSet) {
  return setScalarGroupColumnData(pTableListInfo, slotId, uid, pDst, rows, pSet);
}
#endif

int32_t addTagPseudoColumnData(SReadHandle* pHandle, const SExprInfo* pExpr, int32_t numOfExpr, SSDataBlock* pBlock,
                               int32_t rows, SExecTaskInfo* pTask, const STableListInfo* pTableListInfo,
                               STableMetaCacheInfo* pCache) {
  int32_t          code = TSDB_CODE_SUCCESS;
  int32_t          lino = 0;
  bool             freeReader = false;
  LRUHandle*       h = NULL;
  STableCachedVal  val = {0};
  SMetaReader      mr = {0};
  const char*      idStr = pTask->id.str;
  int32_t          insertRet = TAOS_LRU_STATUS_OK;
  STableCachedVal* pVal = NULL;
  const char*       pTbname = tableListGetTbname(pTableListInfo, pBlock->info.id.uid);
  bool              useTableListTbname = false;

  // currently only the tbname pseudo column
  if (numOfExpr <= 0) {
    return TSDB_CODE_SUCCESS;
  }

  // todo: opt if only require the vgId and the vgVer;

  // backup the rows
  int32_t backupRows = pBlock->info.rows;
  pBlock->info.rows = rows;

  // todo refactor: extract method
  // the handling of the null data should be packed in the extracted method

  if (pTbname != NULL && !requiresTableMetaForPseudoColumns(pExpr, numOfExpr, pTbname)) {
    val.pName = pTbname;
    useTableListTbname = true;
  } else if (pCache == NULL || pCache->pTableMetaEntryCache == NULL) {
    // Check the per-scan meta cache before reading table metadata from vnode.
    pHandle->api.metaReaderFn.initReader(&mr, pHandle->vnode, META_READER_LOCK, &pHandle->api.metaFn, pHandle->txnId);
    code = pHandle->api.metaReaderFn.getEntryGetUidCache(&mr, pBlock->info.id.uid);
    if (code != TSDB_CODE_SUCCESS) {
      // when encounter the TSDB_CODE_PAR_TABLE_NOT_EXIST error, we proceed.
      if (code == TSDB_CODE_PAR_TABLE_NOT_EXIST) {
        qWarn("failed to get table meta, table may have been dropped, uid:0x%" PRIx64 ", code:%s, %s",
              pBlock->info.id.uid, tstrerror(code), idStr);

        // append null value before return to caller, since the caller will ignore this error code and proceed
        doSetNullValue(pBlock, pExpr, numOfExpr);
      } else {
        qError("failed to get table meta, uid:0x%" PRIx64 ", code:%s, %s", pBlock->info.id.uid, tstrerror(code), idStr);
      }
      pHandle->api.metaReaderFn.clearReader(&mr);
      return code;
    }

    val.pName = mr.me.name;
    // ctbEntry/ntbEntry share a union: child tables carry tags in ctbEntry.pTags, normal and
    // virtual-normal tables carry owned tags in ntbEntry.pTags  -  pick by entry type.
    if (mr.me.type == TSDB_NORMAL_TABLE || mr.me.type == TSDB_VIRTUAL_NORMAL_TABLE) {
      val.pTags = (STag*)mr.me.ntbEntry.pTags;
    } else {
      val.pTags = (STag*)mr.me.ctbEntry.pTags;
    }

    freeReader = true;
  } else {
    pCache->metaFetch += 1;

    h = taosLRUCacheLookup(pCache->pTableMetaEntryCache, &pBlock->info.id.uid, sizeof(pBlock->info.id.uid));
    if (h == NULL) {
      pHandle->api.metaReaderFn.initReader(&mr, pHandle->vnode, META_READER_LOCK, &pHandle->api.metaFn, pHandle->txnId);
      freeReader = true;
      code = pHandle->api.metaReaderFn.getEntryGetUidCache(&mr, pBlock->info.id.uid);
      if (code != TSDB_CODE_SUCCESS) {
        if (code == TSDB_CODE_PAR_TABLE_NOT_EXIST) {
          qWarn("failed to get table meta, table may have been dropped, uid:0x%" PRIx64 ", code:%s, %s",
                pBlock->info.id.uid, tstrerror(code), idStr);
          // append null value before return to caller, since the caller will ignore this error code and proceed
          doSetNullValue(pBlock, pExpr, numOfExpr);
        } else {
          qError("failed to get table meta, uid:0x%" PRIx64 ", code:%s, %s", pBlock->info.id.uid, tstrerror(code),
                 idStr);
        }
        pHandle->api.metaReaderFn.clearReader(&mr);
        return code;
      }

      code = createTableCacheVal(&mr, &pVal);
      pHandle->api.metaReaderFn.readerReleaseLock(&mr);
      QUERY_CHECK_CODE(code, lino, _end);

      val = *pVal;
    } else {
      pCache->cacheHit += 1;
      STableCachedVal* pValTmp = taosLRUCacheValue(pCache->pTableMetaEntryCache, h);
      val = *pValTmp;
    }

    qDebug("retrieve table meta from cache:%" PRIu64 ", hit:%" PRIu64 " miss:%" PRIu64 ", %s", pCache->metaFetch,
           pCache->cacheHit, (pCache->metaFetch - pCache->cacheHit), idStr);
  }

  for (int32_t j = 0; j < numOfExpr; ++j) {
    const SExprInfo* pExpr1 = &pExpr[j];
    int32_t          dstSlotId = pExpr1->base.resSchema.slotId;

    SColumnInfoData* pColInfoData = taosArrayGet(pBlock->pDataBlock, dstSlotId);
    QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
    int32_t functionId = pExpr1->pExpr->_function.functionId;
    bool constGroupKey = pBlock->info.id.uid != 0 && !pBlock->info.blankFill &&
                         blockDataGetConstTagColumn(pBlock, dstSlotId) != NULL;
    if (!constGroupKey) {
      pColInfoData->info.noData = false;
      colInfoDataCleanup(pColInfoData, pBlock->info.rows);
    }

    // A scalar group output is materialized once per group key and then reused
    // for every row of the block, which skips the per-row pseudo-column path.
    // With a constant group key the value belongs to the owned const tag column
    // (one row, uid handshake done by getConstTagOutputColumn), not to the
    // block placeholder that consumers of that slot never read. Scan pseudo
    // functions keep their own const handling below.
    // The const column is resolved once here and handed to the tag fallback
    // below, so a failed reuse continues from the exact same prepared column
    // instead of re-preparing a second one.
    SColumnInfoData* pGroupDst = pColInfoData;
    SColumnInfoData* pConstGroupCol = NULL;
    int32_t          groupRows = pBlock->info.rows;
    if (constGroupKey && !fmIsScanPseudoColumnFunc(functionId)) {
      pConstGroupCol = getConstTagOutputColumn(pBlock, dstSlotId);
      if (pConstGroupCol != NULL) {
        pGroupDst = pConstGroupCol;
        groupRows = 1;
      }
    }
    bool groupDataSet = false;
    code = setScalarGroupColumnData(pTableListInfo, dstSlotId, pBlock->info.id.uid, pGroupDst, groupRows, &groupDataSet);
    QUERY_CHECK_CODE(code, lino, _end);
    if (groupDataSet) {
      continue;
    }

    // this is to handle the tbname
    if (fmIsScanPseudoColumnFunc(functionId)) {
      int32_t fType = pExpr1->pExpr->_function.functionType;
      if (fType == FUNCTION_TYPE_TBNAME) {
        const char* pName = useTableListTbname ? pTbname : val.pName;
        if (constGroupKey) {
          SColumnInfoData* pConstCol = getConstTagOutputColumn(pBlock, dstSlotId);
          if (pConstCol == NULL) {
            pColInfoData->info.noData = false;
            code = setTbNameColData(pBlock, pColInfoData, functionId, pName);
          } else {
            char buf[TSDB_TABLE_FNAME_LEN + VARSTR_HEADER_SIZE] = {0};
            QUERY_CHECK_NULL(pName, code, lino, _end, TSDB_CODE_INVALID_PARA);
            size_t nameLen = strlen(pName);
            QUERY_CHECK_CONDITION(nameLen <= sizeof(buf) - VARSTR_HEADER_SIZE, code, lino, _end,
                                  TSDB_CODE_QRY_NOT_ENOUGH_BUFFER);
            STR_WITH_MAXSIZE_TO_VARSTR(buf, pName, sizeof(buf));
            if (varDataTLen(buf) > pConstCol->info.bytes) {
              // Match the ordinary tbname path when the scan schema is narrower than the value.
              SConstTagColumn* pConst = blockDataGetConstTagColumn(pBlock, dstSlotId);
              pConst->uid = 0;
              pColInfoData->info.noData = false;
              code = setTbNameColData(pBlock, pColInfoData, functionId, pName);
            } else {
              code = colDataSetVal(pConstCol, 0, buf, false);
            }
          }
        } else {
          code = setTbNameColData(pBlock, pColInfoData, functionId, pName);
        }
        QUERY_CHECK_CODE(code, lino, _end);
      } else if (fType == FUNCTION_TYPE_VGID) {
        code = setVgIdColData(pBlock, pColInfoData, functionId, pTask->id.vgId);
        QUERY_CHECK_CODE(code, lino, _end);
      } else if (fType == FUNCTION_TYPE_VGVER) {
        code = setVgVerColData(pBlock, pColInfoData, functionId, pBlock->info.version);
        QUERY_CHECK_CODE(code, lino, _end);
      }
    } else {  // these are tags
      // Reuse the const column resolved before the reuse attempt (NULL when
      // this is a block column) so the fallback keeps the state prepared there.
      SColumnInfoData* pConstCol = pConstGroupCol;
      int32_t tagRows = pBlock->info.rows;
      if (pConstCol != NULL) {
        pColInfoData = pConstCol;
        tagRows = 1;
      } else {
        pColInfoData->info.noData = false;
      }
      STagVal tagVal = {0};
      tagVal.cid = pExpr1->base.pParam[0].pCol->colId;
      const char* p = NULL;
      if (val.pTags != NULL) {
        p = pHandle->api.metaFn.extractTagVal(val.pTags, pColInfoData->info.type, &tagVal);
      }

      char* data = NULL;
      if (pColInfoData->info.type != TSDB_DATA_TYPE_JSON && p != NULL) {
        data = tTagValToData((const STagVal*)p, false);
      } else {
        data = (char*)p;
      }

      bool isNullVal = (data == NULL) || (pColInfoData->info.type == TSDB_DATA_TYPE_JSON && tTagIsJsonNull(data));
      if (isNullVal) {
        colDataSetNNULL(pColInfoData, 0, tagRows);
      } else if (pColInfoData->info.type != TSDB_DATA_TYPE_JSON) {
        if (pColInfoData->pData == NULL && !IS_VAR_DATA_TYPE(pColInfoData->info.type)) {
          code = colInfoDataEnsureCapacity(pColInfoData, tagRows, false);
          QUERY_CHECK_CODE(code, lino, _end);
        }
        code = colDataSetNItems(pColInfoData, 0, data, tagRows, 1, false);
        if (IS_VAR_DATA_TYPE(((const STagVal*)p)->type)) {
          taosMemoryFree(data);
        }
        QUERY_CHECK_CODE(code, lino, _end);
      } else {  // JSON: per-row set
        for (int32_t i = 0; i < pBlock->info.rows; ++i) {
          code = colDataSetVal(pColInfoData, i, data, false);
          QUERY_CHECK_CODE(code, lino, _end);
        }
      }
    }
  }

  // restore the rows
  pBlock->info.rows = backupRows;

_end:

  if (NULL != pVal) {
    insertRet =
        taosLRUCacheInsert(pCache->pTableMetaEntryCache, &pBlock->info.id.uid, sizeof(uint64_t), pVal,
                           sizeof(STableCachedVal), freeCachedMetaItem, NULL, NULL, TAOS_LRU_PRIORITY_LOW, NULL);
    if (insertRet != TAOS_LRU_STATUS_OK) {
      qWarn("failed to put meta into lru cache, code:%d, %s", insertRet, idStr);
    }
  }

  if (h != NULL) {
    bool bRes = taosLRUCacheRelease(pCache->pTableMetaEntryCache, h, false);
    qTrace("release LRU cache, res %d", bRes);
  }
  
  if (freeReader) {
    pHandle->api.metaReaderFn.clearReader(&mr);
  }
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

int32_t setTbNameColData(const SSDataBlock* pBlock, SColumnInfoData* pColInfoData, int32_t functionId,
                         const char* name) {
  int32_t                     code = TSDB_CODE_SUCCESS;
  int32_t                     lino = 0;
  struct SScalarFuncExecFuncs fpSet = {0};
  SColumnInfoData             infoData = {0};

  if (pBlock == NULL || pColInfoData == NULL || name == NULL || pBlock->info.rows <= 0) {
    qError("%s invalid parameter, block:%p column:%p name:%p rows:%" PRId64, __func__, pBlock, pColInfoData, name,
           pBlock == NULL ? 0 : pBlock->info.rows);
    return TSDB_CODE_INVALID_PARA;
  }

  code = fmGetScalarFuncExecFuncs(functionId, &fpSet);
  QUERY_CHECK_CODE(code, lino, _end);

  char buf[TSDB_TABLE_FNAME_LEN + VARSTR_HEADER_SIZE] = {0};
  STR_TO_VARSTR(buf, name)

  infoData = createColumnInfoData(TSDB_DATA_TYPE_VARCHAR, sizeof(buf), 1);
  code = colInfoDataEnsureCapacity(&infoData, 1, false);
  QUERY_CHECK_CODE(code, lino, _end);

  code = colDataSetVal(&infoData, 0, buf, false);
  QUERY_CHECK_CODE(code, lino, _end);

  SScalarParam srcParam = {.numOfRows = pBlock->info.rows, .columnData = &infoData};
  SScalarParam param = {.columnData = pColInfoData};
  if (fpSet.process == NULL) {
    qError("failed to get the corresponding callback function, functionId:%d", functionId);
    code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    goto _end;
  }

  code = fpSet.process(&srcParam, 1, &param);

_end:
  colDataDestroy(&infoData);
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

int32_t setVgIdColData(const SSDataBlock* pBlock, SColumnInfoData* pColInfoData, int32_t functionId, int32_t vgId) {
  int32_t                     code = TSDB_CODE_SUCCESS;
  int32_t                     lino = 0;
  struct SScalarFuncExecFuncs fpSet = {0};
  code = fmGetScalarFuncExecFuncs(functionId, &fpSet);
  QUERY_CHECK_CODE(code, lino, _end);

  SColumnInfoData infoData = createColumnInfoData(pColInfoData->info.type, pColInfoData->info.bytes, 1);

  code = colInfoDataEnsureCapacity(&infoData, 1, false);
  QUERY_CHECK_CODE(code, lino, _end);

  code = colDataSetVal(&infoData, 0, (const char*)&vgId, false);
  QUERY_CHECK_CODE(code, lino, _end);

  SScalarParam srcParam = {.numOfRows = pBlock->info.rows, .columnData = &infoData};
  SScalarParam param = {.columnData = pColInfoData};

  if (fpSet.process != NULL) {
    code = fpSet.process(&srcParam, 1, &param);
    QUERY_CHECK_CODE(code, lino, _end);
  } else {
    qError("failed to get the corresponding callback function, functionId:%d", functionId);
  }

_end:
  colDataDestroy(&infoData);
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

int32_t setVgVerColData(const SSDataBlock* pBlock, SColumnInfoData* pColInfoData, int32_t functionId, int64_t vgVer) {
  int32_t                     code = TSDB_CODE_SUCCESS;
  int32_t                     lino = 0;
  struct SScalarFuncExecFuncs fpSet = {0};
  code = fmGetScalarFuncExecFuncs(functionId, &fpSet);
  QUERY_CHECK_CODE(code, lino, _end);

  SColumnInfoData infoData = createColumnInfoData(pColInfoData->info.type, pColInfoData->info.bytes, 1);

  code = colInfoDataEnsureCapacity(&infoData, 1, false);
  QUERY_CHECK_CODE(code, lino, _end);

  code = colDataSetVal(&infoData, 0, (const char*)&vgVer, false);
  QUERY_CHECK_CODE(code, lino, _end);

  SScalarParam srcParam = {.numOfRows = pBlock->info.rows, .columnData = &infoData};
  SScalarParam param = {.columnData = pColInfoData};

  if (fpSet.process != NULL) {
    code = fpSet.process(&srcParam, 1, &param);
    QUERY_CHECK_CODE(code, lino, _end);
  } else {
    qError("failed to get the corresponding callback function, functionId:%d", functionId);
  }

_end:
  colDataDestroy(&infoData);
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t initNextGroupScan(STableScanInfo* pInfo, STableKeyInfo** pKeyInfo, int32_t* size) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  code = tableListGetGroupList(pInfo->base.pTableListInfo, pInfo->currentGroupId, pKeyInfo, size);
  QUERY_CHECK_CODE(code, lino, _end);

  pInfo->tableStartIndex = TARRAY_ELEM_IDX(pInfo->base.pTableListInfo->pTableList, *pKeyInfo);
  pInfo->tableEndIndex = (pInfo->tableStartIndex + (*size) - 1);
  pInfo->base.emptyScanCursor =
      pInfo->base.pTableListInfo->groupOffset ? pInfo->tableStartIndex : 0;
  pInfo->pResBlock->info.blankFill = false;
  pInfo->pResBlock->pBlockAgg = NULL;

  if (!pInfo->needCountEmptyTable) {
    pInfo->countState = TABLE_COUNT_STATE_END;
  } else {
    pInfo->countState = TABLE_COUNT_STATE_SCAN;
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

void markGroupProcessed(STableScanInfo* pInfo, uint64_t groupId) {
  if (pInfo->countState == TABLE_COUNT_STATE_END ||
      pInfo->base.pTableListInfo->pEmptyGroupBitmap) {
    return;
  }
  if (pInfo->base.pTableListInfo->groupOffset) {
    pInfo->countState = TABLE_COUNT_STATE_PROCESSED;
  } else {
    int32_t code = taosHashRemove(pInfo->base.pTableListInfo->remainGroups, &groupId, sizeof(groupId));
    if (code != TSDB_CODE_SUCCESS) {
      qDebug("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
    }
  }
}

static SSDataBlock* getOneRowResultBlock(SExecTaskInfo* pTaskInfo, STableScanBase* pBase, SSDataBlock* pBlock,
                                         const STableKeyInfo* tbInfo) {
  blockDataEmpty(pBlock);
  pBlock->info.rows = 1;
  pBlock->info.id.uid = tbInfo->uid;
  pBlock->info.id.groupId = tbInfo->groupId;
  pBlock->info.id.baseGId = tbInfo->baseGId;
  pBlock->info.blankFill = true;

  // only one row: set all col data to null & hasNull
  int32_t col_num = blockDataGetNumOfCols(pBlock);
  for (int32_t i = 0; i < col_num; ++i) {
    SColumnInfoData* pColInfoData = taosArrayGet(pBlock->pDataBlock, i);
    colDataSetNULL(pColInfoData, 0);
  }

  // set tag/tbname
  terrno = doSetTagColumnData(pBase, pBlock, pTaskInfo, 1);

  return pBlock;
}

static uint32_t emptyGroupSlot(const STableListInfo* list, int32_t index) {
  return list->pEmptyGroupSlot ? list->pEmptyGroupSlot[index] : (uint32_t)index;
}

// Mark before merging. The merged output can span several child tables.
static int32_t markTagGroupSeen(STableListInfo* list, uint64_t uid) {
  if (!list || !list->pEmptyGroupBitmap) return TSDB_CODE_SUCCESS;
  int32_t* index = taosHashGet(list->map, &uid, sizeof(uid));
  if (!index) return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  uint32_t slot = emptyGroupSlot(list, *index);
  list->pEmptyGroupBitmap[slot >> 3] |= 1u << (slot & 7);
  return TSDB_CODE_SUCCESS;
}

static int32_t nextEmptyTagGroup(SExecTaskInfo* task, STableScanBase* base,
                                 SSDataBlock* buf, int32_t end,
                                 SSDataBlock** out) {
  STableListInfo* list = base->pTableListInfo;
  *out = NULL;
  while (base->emptyScanCursor <= end) {
    int32_t index = base->emptyScanCursor++;
    uint32_t slot = emptyGroupSlot(list, index);
    uint8_t mask = 1u << (slot & 7);
    if (list->pEmptyGroupBitmap[slot >> 3] & mask) continue;

    STableKeyInfo* table = tableListGetInfo(list, index);
    if (!table) return terrno ? terrno : TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    *out = getOneRowResultBlock(task, base, buf, table);
    if (terrno) return terrno;
    list->pEmptyGroupBitmap[slot >> 3] |= mask;
    break;
  }
  return TSDB_CODE_SUCCESS;
}

static SSDataBlock* getBlockForEmptyTable(SOperatorInfo* pOperator, const STableKeyInfo* tbInfo) {
  STableScanInfo* pTableScanInfo = pOperator->info;
  SSDataBlock*    pBlock =
      getOneRowResultBlock(pOperator->pTaskInfo, &pTableScanInfo->base, pTableScanInfo->pResBlock, tbInfo);

  return pBlock;
}

static bool isEmptyQueryTimeWindow(const STimeWindow* pWindow) {
  return (pWindow == NULL) || (pWindow->skey > pWindow->ekey);
}

static bool isMainFirstGroupSort(const STableScanInfo* pInfo) {
  return pInfo->base.cond.mainFirst && pInfo->groupSort;
}

// The window the current MAIN_FIRST phase scans. Sole owner of the
// phase -> condition window mapping.
static const STimeWindow* currentPhaseWindow(const STableScanInfo* pInfo) {
  if (pInfo->currentPhase == SCAN_PHASE_NEXT) {
    return &pInfo->base.cond.extTwindows[1];
  }
  if (pInfo->currentPhase == SCAN_PHASE_PREV) {
    return &pInfo->base.cond.extTwindows[0];
  }
  return &pInfo->base.cond.twindows;
}

static int8_t tableScanInterpMode(const SOperatorInfo* pOperator) {
  const STableScanPhysiNode* pScanNode =
      (const STableScanPhysiNode*)pOperator->pPhyNode;
  return pScanNode == NULL ? INTERP_MODE_LEGACY
                           : pScanNode->interpMode;
}

static bool tableScanUsesPhasedProtocol(const STableScanPhysiNode* pScanNode, const SReadHandle* pReadHandle) {
  const SStreamRuntimeInfo* pRuntime = pReadHandle == NULL ? NULL : pReadHandle->streamRtInfo;
  return interpModeUsesPhasedProtocol(pScanNode->interpMode) ||
         (pRuntime != NULL && pRuntime->funcInfo.withExternalWindow &&
          pRuntime->funcInfo.externalWindowNeedsPrevRow);
}

// A grouped MAIN_FIRST multi-group scan drains every phase of one outer
// group before moving to the next. The table scan and the table merge scan
// share that contract, so they share one predicate. A NULL phys node maps
// to INTERP_MODE_LEGACY, so the mode test already covers it.
static bool interpUsesOuterGroupCursor(const SOperatorInfo* pOperator,
                                       const STableScanBase* pBase) {
  const STableScanPhysiNode* pScanNode =
      (const STableScanPhysiNode*)pOperator->pPhyNode;
  return tableScanInterpMode(pOperator) == INTERP_MODE_MULTI_GROUP &&
         pBase->cond.mainFirst && pScanNode->groupSort;
}

static bool tableScanNotifyMatchesSource(
    const SOperatorInfo* pOperator,
    const STableScanOperatorParam* pNotify) {
  const STableScanInfo* pInfo = pOperator->info;
  uint64_t scanGroupId = 0;
  uint64_t outerEpoch = 0;
  bool multiGroup =
      tableScanInterpMode(pOperator) == INTERP_MODE_MULTI_GROUP;
  if (!multiGroup || interpUsesOuterGroupCursor(pOperator, &pInfo->base)) {
    STableKeyInfo* pGroup = NULL;
    int32_t numOfTables = 0;
    if (tableListGetGroupList(
            pInfo->base.pTableListInfo, pInfo->currentGroupId,
            &pGroup, &numOfTables) != TSDB_CODE_SUCCESS ||
        pGroup == NULL || numOfTables <= 0) {
      return false;
    }
    if (multiGroup) {
      outerEpoch = pGroup->groupId;
    } else {
      scanGroupId = pGroup->groupId;
    }
  }

  return interpMainFirstNotifyMatchesSource(
      pInfo->currentPhase, scanGroupId, currentPhaseWindow(pInfo),
      outerEpoch, pNotify);
}

static void applyStaticScanTimeRange(STableScanBase* pBase, const STimeWindow* pRange) {
  STimeWindow* pWindow = &pBase->cond.twindows;
  pWindow->skey = TMAX(pWindow->skey, pRange->skey);
  pWindow->ekey = TMIN(pWindow->ekey, pRange->ekey);
  // Only dynamic scans start with a separate orgCond. Save the effective static range here.
  pBase->orgCond.twindows = *pWindow;
}

/**
  @brief prepare table scan, if the get param contains notify info,
  notify the table scan operator's reader that current step is done
*/
static int32_t prepareTableScan(SOperatorInfo* pOperator) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  qDebug("%s, prepareTableScan start", GET_TASKID(pOperator->pTaskInfo));
  SOperatorParam* pGetParam = pOperator->pOperatorGetParam;
  if (NULL != pGetParam && NULL != pGetParam->value &&
      ((STableScanOperatorParam*)pGetParam->value)->paramType ==
         NOTIFY_TYPE_SCAN_PARAM &&
      ((STableScanOperatorParam*)pGetParam->value)->notifyToProcess) {
    STableScanOperatorParam* pNotify =
      (STableScanOperatorParam*)pGetParam->value;

    STableScanInfo* pTableScanInfo = pOperator->info;
    SExecTaskInfo*  pTaskInfo = pOperator->pTaskInfo;
    SStorageAPI*    pAPI = &pTaskInfo->storageAPI;
    bool            notifyConsumed = false;
    if (pTableScanInfo->base.cond.mainFirst) {
      if (tableScanNotifyMatchesSource(pOperator, pNotify)) {
        if (isMainFirstGroupSort(pTableScanInfo)) {
          // groupSort opens one contained reader per cursor. Resolving the
          // active cursor makes the next fetch advance the configured
          // group/phase order.
          pTableScanInfo->groupDone = true;
        } else {
          code = pAPI->tsdReader.tsdReaderStepDone(
              pTableScanInfo->base.dataReader, pNotify->notifyTs);
          QUERY_CHECK_CODE(code, lino, _end);
        }
        notifyConsumed = true;
      } else {
        qDebug("%s discarded stale scan notification outerEpoch=%" PRIu64
               " phase=%d scanGroupId=%" PRIu64 " notifyTs=%" PRId64,
               GET_TASKID(pTaskInfo), pNotify->groupid,
               pNotify->notifyPhase, pNotify->notifyScanGroupId,
               pNotify->notifyTs);
      }
    } else {
      code = pAPI->tsdReader.tsdReaderStepDone(
          pTableScanInfo->base.dataReader, pNotify->notifyTs);
      QUERY_CHECK_CODE(code, lino, _end);
      notifyConsumed = true;
    }

    if (notifyConsumed && pTableScanInfo->base.cond.mainFirst) {
      qDebug("%s MAIN_FIRST early-stop consumed target=table "
             "notifyTs=%" PRId64,
             GET_TASKID(pTaskInfo), pNotify->notifyTs);
    }

    if (!pGetParam->reUse) {
      freeOperatorParam(pOperator->pOperatorGetParam, OP_GET_PARAM);
    } else {
      /**
        The param is referenced by getParam, and it will be freed by
        the parent operator after getting next block.
      */
      pGetParam->reUse = false;
    }
    /**
      Set getParam to NULL to avoid impacting following table scan operation.
    */
    pOperator->pOperatorGetParam = NULL;
  } else if (pGetParam != NULL && pGetParam->value != NULL &&
             ((STableScanOperatorParam*)pGetParam->value)->paramType == TIME_RANGE_SCAN_PARAM) {
    STableScanOperatorParam* pRangeParam = (STableScanOperatorParam*)pGetParam->value;
    STableScanInfo*          pTableScanInfo = pOperator->info;
    if (pTableScanInfo != NULL && pTableScanInfo->base.dataReader == NULL &&
        pRangeParam->window.skey != INT64_MAX && pRangeParam->window.ekey != INT64_MIN &&
        pRangeParam->window.skey <= pRangeParam->window.ekey) {
      if (pRangeParam->includePredecessor) {
        if (!pOperator->dynamicTask && pTableScanInfo->scanInfo.numOfAsc == 1 &&
            pTableScanInfo->scanInfo.numOfDesc == 0 && pTableScanInfo->base.cond.order == TSDB_ORDER_ASC &&
            pTableScanInfo->base.cond.type == TIMEWINDOW_RANGE_CONTAINED) {
          STimeWindow sourceRange = pTableScanInfo->base.cond.twindows;
          applyStaticScanTimeRange(&pTableScanInfo->base, &pRangeParam->window);
          SQueryTableDataCond* pCond = &pTableScanInfo->base.cond;
          pCond->type = TIMEWINDOW_RANGE_EXTERNAL;
          pCond->mainFirst = true;
          pCond->extTwindows[0] = (STimeWindow){.skey = INT64_MAX, .ekey = INT64_MIN};
          pCond->extTwindows[1] = (STimeWindow){.skey = INT64_MAX, .ekey = INT64_MIN};
          if (pRangeParam->window.skey > INT64_MIN) {
            sourceRange.ekey = TMIN(sourceRange.ekey, pRangeParam->window.skey - 1);
            if (sourceRange.skey <= sourceRange.ekey) {
              pCond->extTwindows[0] = sourceRange;
            }
          }
        } else {
          STimeWindow fallbackRange = {.skey = INT64_MIN, .ekey = pRangeParam->window.ekey};
          applyStaticScanTimeRange(&pTableScanInfo->base, &fallbackRange);
        }
      } else {
        applyStaticScanTimeRange(&pTableScanInfo->base, &pRangeParam->window);
      }
    }
    if (!pGetParam->reUse) {
      freeOperatorParam(pOperator->pOperatorGetParam, OP_GET_PARAM);
    } else {
      pGetParam->reUse = false;
    }
    pOperator->pOperatorGetParam = NULL;
  }

  qDebug("%s, prepareTableScan end", GET_TASKID(pOperator->pTaskInfo));
_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s, %s failed at line %d since %s",
           GET_TASKID(pOperator->pTaskInfo), __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t setTableScanBlockGroupId(const STableScanInfo* pInfo, SSDataBlock* pBlock) {
  STableListInfo* pTableList = pInfo->base.pTableListInfo;
  if (pTableList->groupOffset != NULL && !pInfo->streamScanBatchCollecting) {
    const STableKeyInfo* pGroup = tableListGetInfo(pTableList, pInfo->tableStartIndex);
    if (pGroup == NULL) return TSDB_CODE_INVALID_PARA;
    pBlock->info.id.groupId = pGroup->groupId;
    pBlock->info.id.baseGId = pGroup->baseGId;
    return TSDB_CODE_SUCCESS;
  }
  return tableListGetTableGroupId(pTableList, pBlock->info.id.uid, &pBlock->info.id.groupId, &pBlock->info.id.baseGId);
}

#if defined(BUILD_TEST)
int32_t scanTestSetTableScanBlockGroupId(const STableScanInfo* pInfo, SSDataBlock* pBlock) {
  return setTableScanBlockGroupId(pInfo, pBlock);
}
#endif

bool isVirtualAlignSeedScan(const SOperatorInfo* op) {
  if (op->operatorType != QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN || !op->pPhyNode) return false;
  const STableScanPhysiNode* node = op->pPhyNode;
  return node->alignSeedMode && !node->pAlignCols;
}

static int32_t rotateTableScanResultBlock(SOperatorInfo* op, bool rebindReader) {
  STableScanInfo* info = op->info;
  SSDataBlock* block = info->pResBlock;
  // The current block becomes the consumer's, so the scan continues on a fresh one. Take it from
  // the task's handoff block pool, which only ever holds blocks of this root scan's own layout;
  // copy the layout when the pool is empty. The block handed off keeps the id the consumer sees.
  SSDataBlock* next = optrBlockPoolGet(op->pBlockPool);
  int32_t      code = TSDB_CODE_SUCCESS;
  if (next == NULL) {
    code = createOneDataBlock(block, false, &next);
    TAOS_CHECK_RETURN(code);
  } else {
    next->info.id.blockId = block->info.id.blockId;
  }
  int32_t capacity = op->handoffCapacity > 0 ? op->handoffCapacity : op->resultInfo.capacity;
  code = blockDataEnsureCapacity(next, (uint32_t)(capacity > 0 ? capacity : 1));
  if (code == TSDB_CODE_SUCCESS && rebindReader && info->base.dataReader) {
    code = op->pTaskInfo->storageAPI.tsdReader.tsdReaderSetDatablock(info->base.dataReader, next);
  }
  if (code != TSDB_CODE_SUCCESS) {
    blockDataDestroy(next);
    return code;
  }
  info->pResBlock = next;
  return TSDB_CODE_SUCCESS;
}

// The local sink can release the block as soon as it is published. Drop only
// the reference to the final output; a remapped seed's input stays scan-owned.
int32_t detachVirtualAlignScanBlock(SOperatorInfo* op, SSDataBlock* block) {
  STableScanInfo* info = op->info;
  if (block == info->pBoundaryBlock) {
    info->pBoundaryBlock = NULL;
  } else if (block == info->pVstbOutputBlock) {
    info->pVstbOutputBlock = NULL;
  } else if (block == info->pResBlock) {
    if (info->pBatchColMap) {
      // The batch scanner builds the next result from the next source schema.
      info->pResBlock = NULL;
    } else {
      // A dynamic seed scan binds its reader immediately before each main read.
      return rotateTableScanResultBlock(op, info->pVtbAlignSeedStates == NULL);
    }
  } else {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  return TSDB_CODE_SUCCESS;
}

/*
 * Fetch the single carried row of a time-sliced ASOF build scan: the newest row inside the
 * lookback range (initTemporalCarry). Reading backwards from the window edge touches one block;
 * the row is written into pResBlock -- the block this scan's reader bound itself to -- so the
 * ordinary handoff/refill path applies unchanged.
 */
static int32_t fetchTemporalCarryRow(SOperatorInfo* pOperator, bool* pServed) {
  STableScanInfo* pInfo = pOperator->info;
  STableScanBase* pBase = &pInfo->base;
  SExecTaskInfo*  pTaskInfo = pOperator->pTaskInfo;
  TsdReader*      pAPI = &pBase->readerAPI;
  *pServed = false;

  if (pBase->cond.order != TSDB_ORDER_ASC) {
    /* The carry belongs to the backward ASOF's ascending matched stream; any other order would
     * silently miss matches, so refuse it loudly instead. */
    qError("%s ASOF carry scan is not ascending, order:%d, %s", __func__, pBase->cond.order,
           GET_TASKID(pTaskInfo));
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }

  if (NULL == pBase->pTableListInfo) {
    return TSDB_CODE_SUCCESS;
  }
  STableKeyInfo key = {0};
  bool          haveKey = false;
  int32_t       numOfTables = 0;
  taosRLockLatch(&pTaskInfo->lock);
  int32_t code = tableListGetSize(pBase->pTableListInfo, &numOfTables);
  if (TSDB_CODE_SUCCESS == code && 1 == numOfTables) {
    STableKeyInfo* pKey = tableListGetInfo(pBase->pTableListInfo, 0);
    if (NULL != pKey) {
      key = *pKey;
      haveKey = true;
    }
  }
  taosRUnLockLatch(&pTaskInfo->lock);
  TAOS_CHECK_RETURN(code);
  if (!haveKey) {
    if (numOfTables > 1) {
      qError("%s ASOF carry scan sees %d tables, %s", __func__, numOfTables, GET_TASKID(pTaskInfo));
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
    return TSDB_CODE_SUCCESS;  /* an empty table list has no rows to carry */
  }

  SQueryTableDataCond cond = pBase->cond;
  cond.twindows = pInfo->carryWindow;
  cond.order = TSDB_ORDER_DESC;
  cond.type = TIMEWINDOW_RANGE_CONTAINED;
  cond.notLoadData = false;
  cond.blockRowLimit = 0;
  cond.mainFirst = false;
  cond.lastScanType = LAST_SCAN_NONE;

  SSDataBlock* tmp = NULL;
  code = createOneDataBlock(pInfo->pResBlock, false, &tmp);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  code = blockDataEnsureCapacity(tmp, 4096);
  if (TSDB_CODE_SUCCESS != code) {
    blockDataDestroy(tmp);
    return code;
  }

  void* reader = NULL;
  taosRLockLatch(&pTaskInfo->lock);
  code = pAPI->tsdReaderOpen(pBase->readHandle.vnode, &cond, &key, 1, tmp, &reader,
                             GET_TASKID(pTaskInfo), NULL);
  taosRUnLockLatch(&pTaskInfo->lock);

  /*
   * Walk the lookback range backwards until a row survives the scan's own conditions: the build
   * stream the serial join saw contains only rows that passed them, so the carried row is the
   * newest such row, not simply the newest row.
   */
  SSDataBlock* pBlock = pInfo->pResBlock;
  bool         hasNext = false;
  while (TSDB_CODE_SUCCESS == code) {
    code = pAPI->tsdNextDataBlock(reader, &hasNext);
    if (TSDB_CODE_SUCCESS != code || !hasNext) {
      break;
    }
    SSDataBlock* src = NULL;
    code = pAPI->tsdReaderRetrieveDataBlock(reader, &src);
    if (TSDB_CODE_SUCCESS != code) {
      break;
    }
    int32_t srcRows = (NULL != src) ? (int32_t)src->info.rows : 0;
    if (srcRows > 0) {
      blockDataEmpty(pBlock);
      code = blockDataEnsureCapacity(pBlock, (uint32_t)srcRows);
      if (TSDB_CODE_SUCCESS == code) {
        code = blockDataMergeNRows(pBlock, src, 0, srcRows);
      }
    }
    if (NULL != src) {
      pAPI->tsdReaderReleaseDataBlock(reader);
    }
    if (TSDB_CODE_SUCCESS != code || srcRows <= 0) {
      break;
    }
    pBlock->info.id.uid = key.uid;
    pBlock->info.id.groupId = key.groupId;
    pBlock->info.id.baseGId = key.baseGId;
    if (!skipSetTagColumnData(pOperator)) {
      code = doSetTagColumnData(pBase, pBlock, pTaskInfo, pBlock->info.rows);
      if (TSDB_CODE_SUCCESS != code) {
        break;
      }
    }
    if (NULL != pOperator->exprSupp.pFilterInfo) {
      code = doFilterWithTaskCorrelation(pBlock, pOperator->exprSupp.pFilterInfo, &pBase->matchInfo, NULL,
                                         pTaskInfo);
      if (TSDB_CODE_SUCCESS != code) {
        break;
      }
      if (pBlock->info.rows <= 0) {
        continue;  /* every row of this block is filtered out; keep looking backwards */
      }
    }
    break;  /* row 0 is the newest surviving row */
  }
  if (NULL != reader) {
    pAPI->tsdReaderClose(reader);
  }
  blockDataDestroy(tmp);
  TAOS_CHECK_RETURN(code);

  if (pBlock->info.rows <= 0) {
    return TSDB_CODE_SUCCESS;  /* the build side starts at the window; nothing earlier */
  }
  /* Only the newest surviving row travels: the serial match never looks further back. */
  pBlock->info.rows = 1;
  pBlock->info.pBlockAgg = NULL;
  pBlock->info.dataLoad = true;
  pBlock->info.scanFlag = (uint8_t)pBase->scanFlag;
  if (pInfo->intervalTsSlot >= 0) {
    code = blockDataUpdateTsWindow(pBlock, pInfo->intervalTsSlot);
  }
  if (TSDB_CODE_SUCCESS == code) {
    convertScanBlockTimestamps(pInfo, pBlock);
  }
  if (TSDB_CODE_SUCCESS == code) {
    *pServed = true;
  }
  return code;
}

/*
 * Block-range parallel shards partition the scan's data blocks by a hash of the block
 * identifier: the table uid plus the block's first timestamp. The identifier only has to name
 * the block, not carry an ordinal, and it is deterministic for every shard that opens a reader
 * over the same table list, so exactly one shard publishes each block.
 */
static uint64_t paraBlockHash(uint64_t uid, int64_t skey) {
  uint64_t h = UINT64_C(1469598103934665603);
  uint64_t values[2] = {uid, (uint64_t)skey};
  for (int32_t j = 0; j < 2; ++j) {
    for (int32_t i = 0; i < 8; ++i) {
      h ^= (values[j] >> (i * 8)) & 0xFFU;
      h *= UINT64_C(1099511628211);
    }
  }
  return h;
}

static bool paraBlockInRange(const SExecTaskInfo* pTaskInfo, uint64_t uid, int64_t skey, int32_t rows) {
  if (NULL == pTaskInfo || PARA_EXEC_BLOCK_RANGE != pTaskInfo->paraRange.type) {
    return true;
  }
  uint64_t h = paraBlockHash(uid, skey);
  bool keep = h >= pTaskInfo->paraRange.range.blockRange.begin && h <= pTaskInfo->paraRange.range.blockRange.end;
  /*
   * Coverage diagnostics: partitioning whole blocks is only correct when every shard enumerates
   * the same blocks, so log each candidate with the identifier it hashed and the decision taken.
   */
  qDebug("BLOCK_RANGE filter, task:%s, uid:%" PRIu64 ", skey:%" PRId64 ", rows:%d, hash:%" PRIu64
         ", range:[%" PRIu64 ",%" PRIu64 "], keep:%d",
         GET_TASKID(pTaskInfo), uid, skey, rows, h, pTaskInfo->paraRange.range.blockRange.begin,
         pTaskInfo->paraRange.range.blockRange.end, (int)keep);
  return keep;
}

static int32_t doTableScanImplNext(SOperatorInfo* pOperator, SSDataBlock** ppRes) {
  int32_t         code = TSDB_CODE_SUCCESS;
  int32_t         lino = 0;
  STableScanInfo* pTableScanInfo = pOperator->info;
  SExecTaskInfo*  pTaskInfo = pOperator->pTaskInfo;
  SStorageAPI*    pAPI = &pTaskInfo->storageAPI;
  SSDataBlock*    pBlock = pTableScanInfo->pResBlock;
  bool            hasNext = false;

  QRY_PARAM_CHECK(ppRes);

  // Refilling after a handoff is done by the operator's refillResultFn (see blockHandoff.c), not
  // here: by the time this is called, pResBlock is already a fresh block that nothing else owns.
  // A virtual alignment seed scan is no exception: the executor detaches the published block
  // through detachVirtualAlignScanBlock(), which rotates pResBlock when that is the one handed off.
  pBlock->info.dataLoad = false;

  if (pTableScanInfo->carryValid && !pTableScanInfo->carryDone) {
    pTableScanInfo->carryDone = true;
    bool served = false;
    code = fetchTemporalCarryRow(pOperator, &served);
    QUERY_CHECK_CODE(code, lino, _end);
    if (served) {
      *ppRes = pBlock;
      return TSDB_CODE_SUCCESS;
    }
  }

  while (true) {
    code = pAPI->tsdReader.tsdNextDataBlock(pTableScanInfo->base.dataReader, &hasNext);
    if (code != TSDB_CODE_SUCCESS) {
      // tsdNextDataBlock has already released the reader lock when it fails, do not release it again.
      QUERY_CHECK_CODE(code, lino, _end);
    }

    if (!hasNext) {
      break;
    }

    if (isTaskKilled(pTaskInfo)) {
      pAPI->tsdReader.tsdReaderReleaseDataBlock(pTableScanInfo->base.dataReader);
      code = pTaskInfo->code;
      QUERY_CHECK_CODE(code, lino, _end);
    }

    if (pOperator->status == OP_EXEC_DONE) {
      pAPI->tsdReader.tsdReaderReleaseDataBlock(pTableScanInfo->base.dataReader);
      break;
    }

    // process this data block based on the probabilities
    bool processThisBlock = processBlockWithProbability(&pTableScanInfo->sample);
    if (!processThisBlock) {
      continue;
    }

    if (pBlock->info.id.uid) {
      code = setTableScanBlockGroupId(pTableScanInfo, pBlock);
      QUERY_CHECK_CODE(code, lino, _end);
    }

    uint32_t status = 0;
    code = loadDataBlock(pOperator, &pTableScanInfo->base, pBlock, &status,
                         NULL);
    QUERY_CHECK_CODE(code, lino, _end);

    if (status == FUNC_DATA_REQUIRED_ALL_FILTEROUT) {
      break;
    }

    if (status != FUNC_DATA_REQUIRED_FILTEROUT) {
      code = applyTableIntervalLimit(pTableScanInfo, pBlock);
      QUERY_CHECK_CODE(code, lino, _end);
    }

    // current block is filter out according to filter condition, continue load the next block
    if (status == FUNC_DATA_REQUIRED_FILTEROUT || pBlock->info.rows == 0) {
      continue;
    }

    /* checkRows is accumulative */
    pOperator->cost.inputRows = pTableScanInfo->base.readRecorder.checkRows;
    pBlock->info.scanFlag = (uint8_t)pTableScanInfo->base.scanFlag;
    if (pTableScanInfo->base.cond.mainFirst &&
        !pTableScanInfo->groupSort) {
      pTableScanInfo->currentPhase = pBlock->info.scanPhase;
    }

    code = markTagGroupSeen(pTableScanInfo->base.pTableListInfo,
                            pBlock->info.id.uid);
    QUERY_CHECK_CODE(code, lino, _end);
    if (pTableScanInfo->fastInterval) {
      int32_t tableIndex = tableListFind(pTableScanInfo->base.pTableListInfo, pBlock->info.id.uid, 0);
      if (tableIndex < 0) {
        qError("%s FAST_INTERVAL cannot find table uid:%" PRIu64 " in table list", GET_TASKID(pTaskInfo),
               pBlock->info.id.uid);
        code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
        QUERY_CHECK_CODE(code, lino, _end);
      }
      pBlock->info.id.uid = (uint64_t)tableIndex;
    }

    code = convertScanBlockTimestamps(pTableScanInfo, pBlock);
    QUERY_CHECK_CODE(code, lino, _end);
    (*ppRes) = pBlock;
    return code;
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    pTaskInfo->code = code;
    T_LONG_JMP(pTaskInfo->env, code);
  }
  return code;
}

static int32_t doGroupedTableScan(SOperatorInfo* pOperator, SSDataBlock** pBlock) {
  int32_t         code = TSDB_CODE_SUCCESS;
  int32_t         lino = 0;
  STableScanInfo* pTableScanInfo = pOperator->info;
  SExecTaskInfo*  pTaskInfo = pOperator->pTaskInfo;
  SStorageAPI*    pAPI = &pTaskInfo->storageAPI;

  QRY_PARAM_CHECK(pBlock);

  // The read handle is not initialized yet, since no qualified tables exists
  if (pTableScanInfo->base.dataReader == NULL || pOperator->status == OP_EXEC_DONE) {
    return code;
  }

  // do the ascending order traverse in the first place.
  while (pTableScanInfo->scanTimes < pTableScanInfo->scanInfo.numOfAsc) {
    SSDataBlock* p = NULL;
    code = doTableScanImplNext(pOperator, &p);
    QUERY_CHECK_CODE(code, lino, _end);

    if (p != NULL) {
      markGroupProcessed(pTableScanInfo, p->info.id.groupId);
      *pBlock = p;
      return code;
    }

    pTableScanInfo->scanTimes += 1;
    taosHashClear(pTableScanInfo->pIgnoreTables);

    if (pTableScanInfo->scanTimes < pTableScanInfo->scanInfo.numOfAsc) {
      setTaskStatus(pTaskInfo, TASK_NOT_COMPLETED);
      pTableScanInfo->base.scanFlag = MAIN_SCAN;
      pTableScanInfo->base.dataBlockLoadFlag = FUNC_DATA_REQUIRED_DATA_LOAD;
      qDebug("start to repeat ascending order scan data blocks due to query func required, %s", GET_TASKID(pTaskInfo));

      // do prepare for the next round table scan operation
      code = resetScanReaderWindow(&pTableScanInfo->base, &pAPI->tsdReader);
      QUERY_CHECK_CODE(code, lino, _end);
    }
  }

  int32_t total = pTableScanInfo->scanInfo.numOfAsc + pTableScanInfo->scanInfo.numOfDesc;
  if (pTableScanInfo->scanTimes < total) {
    if (pTableScanInfo->base.cond.order == TSDB_ORDER_ASC) {
      prepareForDescendingScan(&pTableScanInfo->base, pOperator->exprSupp.pCtx, 0);
      code = resetScanReaderWindow(&pTableScanInfo->base, &pAPI->tsdReader);
      QUERY_CHECK_CODE(code, lino, _end);
      qDebug("%s start to descending order scan data blocks due to query func required", GET_TASKID(pTaskInfo));
    }

    while (pTableScanInfo->scanTimes < total) {
      SSDataBlock* p = NULL;
      code = doTableScanImplNext(pOperator, &p);
      QUERY_CHECK_CODE(code, lino, _end);

      if (p != NULL) {
        markGroupProcessed(pTableScanInfo, p->info.id.groupId);
        *pBlock = p;
        return code;
      }

      pTableScanInfo->scanTimes += 1;
      taosHashClear(pTableScanInfo->pIgnoreTables);

      if (pTableScanInfo->scanTimes < total) {
        setTaskStatus(pTaskInfo, TASK_NOT_COMPLETED);
        pTableScanInfo->base.scanFlag = MAIN_SCAN;

        qDebug("%s start to repeat descending order scan data blocks", GET_TASKID(pTaskInfo));
        code = resetScanReaderWindow(&pTableScanInfo->base, &pAPI->tsdReader);
        QUERY_CHECK_CODE(code, lino, _end);
      }
    }
  }

  if (pTableScanInfo->countState < TABLE_COUNT_STATE_END) {
    STableListInfo* pTableListInfo = pTableScanInfo->base.pTableListInfo;
    if (pTableListInfo->pEmptyGroupBitmap) {
      int32_t end = pTableScanInfo->tableEndIndex;
      if (pTableListInfo->groupOffset ||
          end + 1 >= taosArrayGetSize(pTableListInfo->pTableList)) {
        code = nextEmptyTagGroup(pTaskInfo, &pTableScanInfo->base,
                                 pTableScanInfo->pResBlock, end, pBlock);
        QUERY_CHECK_CODE(code, lino, _end);
        if (*pBlock) return code;
      }
    } else if (pTableListInfo->groupOffset) {
      if (pTableScanInfo->countState < TABLE_COUNT_STATE_PROCESSED) {
        pTableScanInfo->countState = TABLE_COUNT_STATE_PROCESSED;
        STableKeyInfo* pStart =
            (STableKeyInfo*)tableListGetInfo(pTableScanInfo->base.pTableListInfo, pTableScanInfo->tableStartIndex);

        if (NULL == pStart) {
          return code;
        }

        *pBlock = getBlockForEmptyTable(pOperator, pStart);
        return code;
      }
    } else {  // group by tag + no sort
      int32_t numOfTables = 0;
      code = tableListGetSize(pTableListInfo, &numOfTables);
      QUERY_CHECK_CODE(code, lino, _end);

      if (pTableScanInfo->tableEndIndex + 1 >= numOfTables) {
        // get empty group, mark processed & rm from hash
        void* pIte = taosHashIterate(pTableListInfo->remainGroups, NULL);
        if (pIte != NULL) {
          size_t        keySize = 0;
          uint64_t*     pGroupId = taosHashGetKey(pIte, &keySize);
          STableKeyInfo info = {.uid = *(uint64_t*)pIte, .groupId = *pGroupId};
          taosHashCancelIterate(pTableListInfo->remainGroups, pIte);
          markGroupProcessed(pTableScanInfo, *pGroupId);
          *pBlock = getBlockForEmptyTable(pOperator, &info);

          return code;
        }
      }
    }
    pTableScanInfo->countState = TABLE_COUNT_STATE_END;
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    pTaskInfo->code = code;
  }

  return code;
}

static int32_t createTableListInfoFromParam(SOperatorInfo* pOperator) {
  STableScanInfo*          pInfo = pOperator->info;
  SExecTaskInfo*           pTaskInfo = pOperator->pTaskInfo;
  int32_t                  code = 0;
  STableListInfo*          pListInfo = pInfo->base.pTableListInfo;
  STableScanOperatorParam* pParam = (STableScanOperatorParam*)pOperator->pOperatorGetParam->value;
  int32_t                  num = taosArrayGetSize(pParam->pUidList);
  if (num <= 0) {
    qError("empty table scan uid list");
    return TSDB_CODE_INVALID_PARA;
  }

  qDebug("vgId:%d add total %d dynamic tables to scan, tableSeq:%d, exist num:%" PRId64 ", operator status:%d",
         pTaskInfo->id.vgId, num, pParam->tableSeq, (int64_t)taosArrayGetSize(pListInfo->pTableList),
         pOperator->status);

  if (pParam->tableSeq) {
    pListInfo->oneTableForEachGroup = true;
    if (taosArrayGetSize(pListInfo->pTableList) > 0) {
      taosHashClear(pListInfo->map);
      taosArrayClear(pListInfo->pTableList);
      pOperator->status = OP_EXEC_DONE;
    }
  } else {
    pListInfo->oneTableForEachGroup = false;
    pListInfo->numOfOuputGroups = 1;
  }
  if (pParam->window.skey == INT64_MAX && pParam->window.ekey == INT64_MIN) {
    // do nothing
  } else {
    pInfo->base.cond.twindows.skey = pParam->window.skey;
    pInfo->base.cond.twindows.ekey = pParam->window.ekey;
  }

  STableKeyInfo info = {.groupId = 0};
  int32_t       tableIdx = 0;
  for (int32_t i = 0; i < num; ++i) {
    uint64_t* pUid = taosArrayGet(pParam->pUidList, i);
    if (!pUid) {
      qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(terrno));
      return terrno;
    }

    if (taosHashPut(pListInfo->map, pUid, sizeof(uint64_t), &tableIdx, sizeof(int32_t))) {
      if (TSDB_CODE_DUP_KEY == terrno) {
        continue;
      }
      return terrno;
    }

    info.uid = *pUid;
    void* p = taosArrayPush(pListInfo->pTableList, &info);
    if (p == NULL) {
      return terrno;
    }

    tableIdx++;
    qDebug("add dynamic table scan uid:%" PRIu64 ", %s", info.uid, GET_TASKID(pTaskInfo));
  }

  return code;
}

static void    bindFreshReaderStats(STableScanBase* pBase);
static void    bindExistingReaderStats(STableScanBase* pBase);
static int32_t deactivateTableScanReader(STableScanBase* pBase);
static int32_t closeActiveVtableReader(STableScanInfo* pInfo);

static int32_t doInitReader(STableScanInfo* pInfo, SExecTaskInfo* pTaskInfo, int32_t* pNum, STableKeyInfo** pList) {
  const char* idStr = GET_TASKID(pTaskInfo);
  int32_t     code = initNextGroupScan(pInfo, pList, pNum);
  if (code) {
    qError("%s failed to init groupScan Info, code:%s at line:%d", idStr, tstrerror(code), __LINE__);
    return code;
  }

  // The phase window and order are applied in place because tsdbReaderOpen2
  // pins the effective endVersion back through pCond; a local copy would drop
  // that pin for the following group and phase reopens.
  SQueryTableDataCond* pCond = &pInfo->base.cond;
  int32_t              savedType = pCond->type;
  int32_t              savedOrder = pCond->order;
  STimeWindow          savedWindow = pCond->twindows;

  if (isMainFirstGroupSort(pInfo)) {
    pCond->type = TIMEWINDOW_RANGE_CONTAINED;
    pCond->twindows = *currentPhaseWindow(pInfo);
    if (pInfo->currentPhase == SCAN_PHASE_NEXT) {
      pCond->order = TSDB_ORDER_ASC;
    } else if (pInfo->currentPhase == SCAN_PHASE_PREV) {
      pCond->order = TSDB_ORDER_DESC;
    } else if (pInfo->currentPhase == SCAN_PHASE_MAIN) {
      pCond->order = TSDB_ORDER_ASC;
    }
  }

  bool opened = false;
  code = openOrRebindTableReader(&pInfo->base, *pList, *pNum,
                                 pInfo->pResBlock, idStr,
                                 &pInfo->pIgnoreTables, &opened);

  pCond->type = savedType;
  pCond->order = savedOrder;
  pCond->twindows = savedWindow;
  if (code) {
    qError("%s failed to initialize tsdbReader, code:%s at line:%d", idStr, tstrerror(code), __LINE__);
  }

  return code;
}

int32_t openOrRebindTableReader(STableScanBase* pBase, STableKeyInfo* pTables, int32_t numOfTables, SSDataBlock* pBlock,
                                const char* pTaskId, SHashObj** ppIgnoreTables, bool* pOpened) {
  *pOpened = false;
  STimeWindow original = pBase->cond.twindows;
  int32_t code = prepareScanRemoteWindow(pBase, &pBase->cond.twindows);
  if (code) return code;
  if (pBase->dataReader == NULL) {
    code = pBase->readerAPI.tsdReaderOpen(pBase->readHandle.vnode, &pBase->cond, pTables, numOfTables, pBlock,
                                          (void**)&pBase->dataReader, pTaskId, ppIgnoreTables);
    if (code == TSDB_CODE_SUCCESS) {
      *pOpened = true;
      bindFreshReaderStats(pBase);
    }
  } else {
    code = pBase->readerAPI.tsdSetQueryTableList(pBase->dataReader, pTables, numOfTables);
    if (!code) code = pBase->readerAPI.tsdReaderResetStatus(pBase->dataReader, &pBase->cond);
  }
  // Keep the reader's pinned endVersion, but always rederive the window on reopen.
  pBase->cond.twindows = original;
  return code;
}

#if defined(BUILD_TEST)
int32_t scanTestDoInitReader(STableScanInfo* pInfo, SExecTaskInfo* pTaskInfo, int32_t* pNum, STableKeyInfo** pList) {
  return doInitReader(pInfo, pTaskInfo, pNum, pList);
}

int32_t scanTestOpenOrRebindTableReader(STableScanBase* pBase, STableKeyInfo* pTables, int32_t numOfTables,
                                        SSDataBlock* pBlock, const char* pTaskId, SHashObj** ppIgnoreTables,
                                        bool* pOpened) {
  return openOrRebindTableReader(pBase, pTables, numOfTables, pBlock, pTaskId, ppIgnoreTables, pOpened);
}
#endif

int compareColIdPair(const void* elem1, const void* elem2) {
  SColIdPair* node1 = (SColIdPair*)elem1;
  SColIdPair* node2 = (SColIdPair*)elem2;

  if (node1->orgColId == node2->orgColId) {
    return 0;
  }

  return node1->orgColId < node2->orgColId ? -1 : 1;
}

int compareColIdSlotIdPair(const void* elem1, const void* elem2) {
  SColIdSlotIdPair* node1 = (SColIdSlotIdPair*)elem1;
  SColIdSlotIdPair* node2 = (SColIdSlotIdPair*)elem2;

  if (node1->orgColId == node2->orgColId) {
    return 0;
  }

  return node1->orgColId < node2->orgColId ? -1 : 1;
}

static int compareColIdSlotIdPairByOrgColIdAndSlotId(const void* elem1, const void* elem2) {
  const SColIdSlotIdPair* node1 = (const SColIdSlotIdPair*)elem1;
  const SColIdSlotIdPair* node2 = (const SColIdSlotIdPair*)elem2;

  if (node1->orgColId != node2->orgColId) {
    return node1->orgColId < node2->orgColId ? -1 : 1;
  }
  if (node1->vtbSlotId == node2->vtbSlotId) {
    return 0;
  }
  return node1->vtbSlotId < node2->vtbSlotId ? -1 : 1;
}

static int compareColMatchItemByColId(const void* elem1, const void* elem2) {
  const SColMatchItem* node1 = (const SColMatchItem*)elem1;
  const SColMatchItem* node2 = (const SColMatchItem*)elem2;

  if (node1->colId == node2->colId) {
    return 0;
  }

  return node1->colId < node2->colId ? -1 : 1;
}

static SColMatchItem* findMatchItemByColId(SArray* pList, col_id_t colId) {
  if (pList == NULL) {
    return NULL;
  }

  int32_t left = 0;
  int32_t right = taosArrayGetSize(pList) - 1;
  while (left <= right) {
    int32_t mid = left + (right - left) / 2;
    SColMatchItem* pItem = taosArrayGet(pList, mid);
    if (pItem->colId == colId) {
      // return the first matched item in sorted order
      while (mid > 0) {
        SColMatchItem* pPrev = taosArrayGet(pList, mid - 1);
        if (pPrev->colId != colId) {
          break;
        }
        mid--;
      }
      return taosArrayGet(pList, mid);
    }

    if (pItem->colId < colId) {
      left = mid + 1;
    } else {
      right = mid - 1;
    }
  }

  return NULL;
}

static bool isNewScanParam(STableScanOperatorParam* pParam) {
  return pParam->isNewParam;
}

static void setVtableScanPrecisions(STableScanInfo* pInfo, const SOrgTbInfo* pOrgTbInfo) {
  pInfo->srcPrecision = pOrgTbInfo->srcPrecision;
  pInfo->vtablePrecision = pOrgTbInfo->dstPrecision;
  pInfo->outputTsPrecision = pOrgTbInfo->dstPrecision;
}

static void disableVtableLastTailForPrecisionCollapse(STableScanInfo* pInfo) {
  if (pInfo->srcPrecision > pInfo->vtablePrecision ||
      pInfo->srcPrecision > TSDB_TIME_PRECISION_NANO) {
    pInfo->base.cond.lastScanType = LAST_SCAN_NONE;
    pInfo->base.cond.allowLastScanTail = false;
  }
}

static bool vtableScanNeedsColumn(const SOperatorInfo* pOperator, col_id_t colId) {
  const STableScanInfo* pInfo = pOperator->info;
  // Only batch virtual-stable scans save the template columns in orgCond.
  // Stream readers and ordinary virtual tables keep their existing mappings.
  if (!pInfo->virtualStableScan || pOperator->pTaskInfo->execModel != OPTR_EXEC_MODEL_BATCH ||
      pOperator->pTaskInfo->pStreamRuntimeInfo != NULL) {
    return true;
  }
  for (int32_t i = 0; i < pInfo->base.orgCond.numOfCols; ++i) {
    if (pInfo->base.orgCond.colList[i].colId == colId) return true;
  }
  return false;
}

static void setVtableExprNeedScan(SExprSupp* pSup, const SArray* pColArray) {
  if (NULL == pSup || NULL == pColArray) {
    return;
  }
  for (int32_t i = 0; i < pSup->numOfExprs; i++) {
    SqlFunctionCtx* ctx = &pSup->pCtx[i];
    bool            needScan = false;
    for (int32_t j = 0; j < (fmIsImplicitTsFunc(ctx->functionId) ? ctx->numOfParams - 1 : ctx->numOfParams); j++) {
      SFunctParam pParam = ctx->param[j];
      for (int32_t k = 0; k < taosArrayGetSize(pColArray); k++) {
        const SColIdPair* pPair = (const SColIdPair*)taosArrayGet(pColArray, k);
        if (pParam.pCol && pParam.pCol->colId == pPair->vtbColId) {
          needScan = true;
          break;
        }
      }
    }
    ctx->skipDynDataCheck = !needScan;
  }
}

// Several virtual columns can reference the same physical source column,
// including ordinary TIMESTAMP columns that alias the source primary
// timestamp. Evaluate expressions against the complete mapping before
// deduplicating the physical read columns.
static void finalizeVtableColArray(SExprSupp* pSup, SArray* pColArray) {
  setVtableExprNeedScan(pSup, pColArray);
  taosArraySort(pColArray, compareColIdPair);
  taosArrayRemoveDuplicate(pColArray, compareColIdPair, NULL);
}

static void convertVtableScanWindow(STableScanInfo* info, bool aligned) {
  STimeWindow* window = &info->base.cond.twindows;
  uint8_t      from = info->vtablePrecision, to = info->srcPrecision;
  if (from > TSDB_TIME_PRECISION_NANO || to > TSDB_TIME_PRECISION_NANO || from == to || isEmptyQueryTimeWindow(window))
    return;
  if (window->skey != TSKEY_MIN && window->skey != TSKEY_MAX) {
    window->skey = aligned ? convertTimeAlignBound(window->skey, from, to, false)
                           : convertVtableScanBound(window->skey, from, to, false);
  }
  if (window->ekey != TSKEY_MIN && window->ekey != TSKEY_MAX) {
    window->ekey = aligned ? convertTimeAlignBound(window->ekey, from, to, true)
                           : convertVtableScanBound(window->ekey, from, to, true);
  }
}

static void advanceVtableContinuationWindow(STableScanInfo* pInfo, const STimeWindow* prev, bool aligned) {
  bool desc = pInfo->base.cond.order == TSDB_ORDER_DESC;
  if (desc) {
    pInfo->base.cond.twindows.ekey = prev->ekey == TSKEY_MIN ? TSKEY_MIN : prev->ekey - 1;
  } else {
    pInfo->base.cond.twindows.skey = prev->ekey == TSKEY_MAX ? TSKEY_MAX : prev->ekey + 1;
  }
  if (aligned) {
    convertVtableScanWindow(pInfo, true);
  } else if (pInfo->srcPrecision <= TSDB_TIME_PRECISION_NANO && pInfo->vtablePrecision <= TSDB_TIME_PRECISION_NANO &&
             pInfo->srcPrecision != pInfo->vtablePrecision) {
    int64_t* pBound = desc ? &pInfo->base.cond.twindows.ekey : &pInfo->base.cond.twindows.skey;
    if (TSKEY_MIN != *pBound && TSKEY_MAX != *pBound) {
      *pBound = convertVtableScanBound(*pBound, pInfo->vtablePrecision, pInfo->srcPrecision, desc);
    }
  }
}

static bool streamSelectorsNeedCollapse(const STableScanInfo* info) {
  const SExprSupp* exprs = info->base.pdInfo.pExprSup;
  if (!exprs || !exprs->pCtx || exprs->numOfExprs == 0 || info->srcPrecision > TSDB_TIME_PRECISION_NANO ||
      info->srcPrecision <= info->outputTsPrecision) {
    return false;
  }
  for (int32_t i = 0; i < exprs->numOfExprs; ++i) {
    const SqlFunctionCtx* ctx = &exprs->pCtx[i];
    if (!isLastColumnExpr(ctx) && ctx->functionId != fmGetFuncId("_first_partial")) return false;
  }
  return true;
}

static int8_t initialVtableScanFlag(const STableScanInfo* pInfo) {
  return pInfo->scanInfo.numOfAsc > 1 ? PRE_SCAN : MAIN_SCAN;
}

static int32_t setVtableReaderState(STableScanInfo* pInfo, uint64_t uid, const SVtableReaderState* state) {
  if (pInfo->pVtableReaderStates == NULL) {
    return TSDB_CODE_SUCCESS;
  }
  return taosHashPut(pInfo->pVtableReaderStates, &uid, sizeof(uid), state, sizeof(*state));
}

static bool getVtableReaderState(const STableScanInfo* pInfo, uint64_t uid, SVtableReaderState* state) {
  if (pInfo->pVtableReaderStates == NULL || state == NULL) {
    return false;
  }
  SVtableReaderState* pSaved = taosHashGet(pInfo->pVtableReaderStates, &uid, sizeof(uid));
  if (pSaved == NULL) {
    return false;
  }
  *state = *pSaved;
  return true;
}

static int32_t saveActiveVtableReaderState(STableScanInfo* pInfo) {
  if (pInfo->pVtableReaderStates == NULL || pInfo->activeVtableReaderUid == 0) {
    return TSDB_CODE_SUCCESS;
  }
  SVtableReaderState state = {
      .window = pInfo->base.cond.twindows,
      .scanTimes = pInfo->scanTimes,
      .scanFlag = pInfo->base.scanFlag,
      .order = pInfo->base.cond.order,
  };
  return setVtableReaderState(pInfo, pInfo->activeVtableReaderUid, &state);
}

static void removeVtableReaderState(STableScanInfo* pInfo, uint64_t uid) {
  if (taosHashGetSize(pInfo->pVtableReaderStates) > 0) {
    int32_t code = taosHashRemove(pInfo->pVtableReaderStates, &uid, sizeof(uid));
    if (code != TSDB_CODE_SUCCESS && code != TSDB_CODE_NOT_FOUND) {
      qError("failed to remove vtable reader state, uid:%" PRIu64 " since %s", uid, tstrerror(code));
    }
  }
  if (pInfo->activeVtableReaderUid == uid) {
    pInfo->activeVtableReaderUid = 0;
    qTrace("cleared active vtable reader uid:%" PRIu64, uid);
  }
}

enum { STREAM_VTABLE_BINDING_MAX_COLS = 16, STREAM_VTABLE_BINDING_MAX_ENTRIES = 4096 };

typedef struct {
  char         table[TSDB_TABLE_FNAME_LEN];
  bool         batch;
  SColIdNameKV projection[STREAM_VTABLE_BINDING_MAX_COLS];
} SVtableBindingKey;

typedef struct {
  uint64_t uid;
  uint64_t suid;
  SArray*  cols;
  SArray*  slots;
  int64_t  bytes;
} SVtableSourceBinding;

static void destroyVtableSourceBinding(void* value) {
  SVtableSourceBinding* binding = value;
  taosArrayDestroy(binding->cols);
  taosArrayDestroy(binding->slots);
  stStreamVcColsCacheRelease(binding->bytes);
}

static bool getVtableBindingGeneration(SOperatorInfo* op, int64_t generation[2]) {
  const STableScanInfo* scan = op->info;
  const SStoreMeta* meta = &op->pTaskInfo->storageAPI.metaFn;
  return meta->getStreamLiteralTagGeneration != NULL &&
         meta->getStreamLiteralTagGeneration(scan->base.readHandle.vnode, 0, 0, generation);
}

static size_t prepareVtableBindingKey(SOperatorInfo* op, const SOrgTbInfo* source, bool batch,
                                     SVtableBindingKey* key) {
  STableScanInfo* scan = op->info;
  const SStreamRuntimeFuncInfo* runtime = GET_STM_RTINFO(op->pTaskInfo);
  const STableScanPhysiNode* node = op->pPhyNode;
  size_t count = taosArrayGetSize(source->colMap);
  if (!tsStreamVcColsCache || runtime == NULL || !runtime->withExternalWindow ||
      (runtime->sessionId != STREAM_TRIGGER_HISTORY_SESSIONID &&
       (runtime->sessionId < STREAM_TRIGGER_FIRST_RECALC_SESSIONID ||
        runtime->sessionId >= STREAM_TRIGGER_FIRST_RECALC_SESSIONID + STREAM_TRIGGER_RECALC_SESSIONS)) ||
      !scan->virtualStableScan || scan->base.readHandle.txnId != 0 || scan->base.readHandle.vnode == NULL ||
      node->alignSourceRange || node->alignSeedMode || count > STREAM_VTABLE_BINDING_MAX_COLS ||
      (batch && scan->base.pdInfo.pExprSup != NULL)) {
    return 0;
  }

  int64_t generation[2] = {0};
  if (!getVtableBindingGeneration(op, generation)) return 0;
  if (scan->pVtableBindingVnode != scan->base.readHandle.vnode ||
      memcmp(scan->vtableBindingGeneration, generation, sizeof(generation)) != 0) {
    if (taosHashGetSize(scan->pVtableSourceBindings) > 0) {
      qDebug("%s invalidated stream vtable source bindings, vgId:%d, entries:%d",
             GET_TASKID(op->pTaskInfo), op->pTaskInfo->id.vgId, taosHashGetSize(scan->pVtableSourceBindings));
      taosHashClear(scan->pVtableSourceBindings);
    }
    scan->pVtableBindingVnode = scan->base.readHandle.vnode;
    memcpy(scan->vtableBindingGeneration, generation, sizeof(generation));
  }
  tstrncpy(key->table, source->tbName, sizeof(key->table));
  key->batch = batch;
  for (size_t i = 0; i < count; ++i) {
    const SColIdNameKV* col = taosArrayGet(source->colMap, i);
    key->projection[i].colId = col->colId;
    tstrncpy(key->projection[i].colName, col->colName, sizeof(key->projection[i].colName));
  }
  return offsetof(SVtableBindingKey, projection) + count * sizeof(key->projection[0]);
}

static bool reuseVtableSourceBinding(SOperatorInfo* op, const SVtableBindingKey* key, size_t size,
                                    SVtableSourceBinding* binding) {
  STableScanInfo* scan = op->info;
  const SVtableSourceBinding* saved = size > 0 ? taosHashGet(scan->pVtableSourceBindings, key, size) : NULL;
  if (saved == NULL) return false;
  SArray* cols = taosArrayDup(saved->cols, NULL);
  SArray* slots = taosArrayDup(saved->slots, NULL);
  SArray* blockMap = taosArrayDup(saved->slots, NULL);
  int64_t generation[2] = {0};
  if (cols == NULL || slots == NULL || blockMap == NULL || !getVtableBindingGeneration(op, generation) ||
      memcmp(scan->vtableBindingGeneration, generation, sizeof(generation)) != 0) {
    taosArrayDestroy(cols);
    taosArrayDestroy(slots);
    taosArrayDestroy(blockMap);
    return false;
  }
  *binding = (SVtableSourceBinding){.uid = saved->uid, .suid = saved->suid, .cols = cols, .slots = slots};
  taosArrayRemoveDuplicate(slots, compareColIdSlotIdPair, NULL);
  taosArrayDestroy(scan->pBlockColMap);
  scan->pBlockColMap = blockMap;
  qDebug("%s reused stream vtable source binding, uid:%" PRIu64 ", suid:%" PRIu64 ", batch:%d, columns:%zu",
         GET_TASKID(op->pTaskInfo), binding->uid, binding->suid, key->batch, taosArrayGetSize(slots));
  return true;
}

static void cacheVtableSourceBinding(SOperatorInfo* op, const SVtableBindingKey* key, size_t size,
                                     const SVtableSourceBinding* binding) {
  STableScanInfo* scan = op->info;
  int64_t generation[2] = {0};
  if (size == 0 || taosHashGetSize(scan->pVtableSourceBindings) >= STREAM_VTABLE_BINDING_MAX_ENTRIES ||
      !getVtableBindingGeneration(op, generation) ||
      memcmp(scan->vtableBindingGeneration, generation, sizeof(generation)) != 0) {
    return;
  }
  if (scan->pVtableSourceBindings == NULL) {
    scan->pVtableSourceBindings = taosHashInit(16, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false,
                                              HASH_NO_LOCK);
    if (scan->pVtableSourceBindings == NULL) return;
    taosHashSetFreeFp(scan->pVtableSourceBindings, destroyVtableSourceBinding);
  }
  SVtableSourceBinding saved = *binding;
  saved.bytes = size + sizeof(saved) + 3 * sizeof(SArray) +
                taosArrayGetSize(binding->cols) * sizeof(SColIdPair) +
                taosArrayGetSize(binding->slots) * sizeof(SColIdSlotIdPair);
  if (!stStreamVcColsCacheTryReserve(saved.bytes)) return;
  saved.cols = taosArrayDup(binding->cols, NULL);
  saved.slots = taosArrayDup(binding->slots, NULL);
  if (saved.cols == NULL || saved.slots == NULL ||
      taosHashPut(scan->pVtableSourceBindings, key, size, &saved, sizeof(saved)) != TSDB_CODE_SUCCESS) {
    destroyVtableSourceBinding(&saved);
    return;
  }
  qDebug("%s cached stream vtable source binding, uid:%" PRIu64 ", batch:%d, columns:%zu",
         GET_TASKID(op->pTaskInfo), saved.uid, key->batch, taosArrayGetSize(saved.slots));
}

static int32_t setVtableSourceUid(STableListInfo* list, uint64_t uid, uint64_t groupId) {
  list->oneTableForEachGroup = true;
  taosHashClear(list->map);
  taosArrayClear(list->pTableList);
  const int32_t index = 0;
  STableKeyInfo info = {.uid = uid, .groupId = groupId};
  TAOS_CHECK_RETURN(taosHashPut(list->map, &uid, sizeof(uid), &index, sizeof(index)));
  return taosArrayPush(list->pTableList, &info) != NULL ? TSDB_CODE_SUCCESS : terrno;
}

static int32_t createVTableScanInfoFromBatchParam(SOperatorInfo* pOperator) {
  int32_t                  code = 0;
  int32_t                  lino = 0;
  STableScanInfo*          pInfo = pOperator->info;
  SExecTaskInfo*           pTaskInfo = pOperator->pTaskInfo;
  SStorageAPI*             pAPI = &pTaskInfo->storageAPI;
  STableListInfo*          pListInfo = pInfo->base.pTableListInfo;
  SMetaReader              orgTable = {0};
  SMetaReader              superTable = {0};
  SSchemaWrapper*          schema = NULL;
  SArray*                  pColArray = NULL;
  SArray*                  pBlockColArray = NULL;
  int32_t                  num = 0;
  STableKeyInfo*           pList = NULL;
  SOrgTbInfo*              pOrgTbInfo;
  bool                     isNewTable;
  uint64_t                 tableUid = 0;
  uint64_t                 sourceSuid = 0;

  code = saveActiveVtableReaderState(pInfo);
  QUERY_CHECK_CODE(code, lino, _return);
  cleanupQueryTableDataCond(&pInfo->base.cond);

  SOperatorParam* pGetParam = pOperator->pOperatorGetParam;
  if (pGetParam &&
      *(ETableScanGetParamType*)pGetParam->value == DYN_TYPE_SCAN_PARAM) {
    STableScanOperatorParam* pParam =
      (STableScanOperatorParam*)pGetParam->value;
    pInfo->pBatchColMap = pParam->pBatchTbInfo;
    pParam->pBatchTbInfo = NULL;
    pInfo->cachedTimeWindow = pParam->window;
    pInfo->currentBatchIdx = 0;
    pInfo->lastBatchIdx = -1;
    pInfo->cachedTagList = pParam->pTagList;
    pParam->pTagList = NULL;
    pInfo->cachedGroupId = pParam->groupid;
    pInfo->batchReturnsSourceIndex = pParam->dynType == DYN_TYPE_VSTB_SOURCE_BATCH_SCAN;

    qDebug("vgId:%d dynamic vtable scan with batch param, total %zd tables to scan, groupid:%" PRIu64 ", %s",
           pTaskInfo->id.vgId, taosArrayGetSize(pInfo->pBatchColMap), pInfo->cachedGroupId, GET_TASKID(pTaskInfo));
    taosHashClear(pInfo->pIgnoreTables);

    if (pInfo->base.pdInfo.pExprSup) {
      SExprSupp* pSup = pInfo->base.pdInfo.pExprSup;
      for (int32_t i = 0; i < pSup->numOfExprs; i++) {
        pSup->pCtx[i].skipDynDataCheck = false;
      }
    }
  }

  pOrgTbInfo = taosArrayGet(pInfo->pBatchColMap, pInfo->currentBatchIdx);
  QUERY_CHECK_NULL(pOrgTbInfo, code, lino, _return, terrno);

  if (pInfo->currentBatchIdx == pInfo->lastBatchIdx) {
    isNewTable = false;
  } else {
    isNewTable = true;
    pInfo->lastBatchIdx = pInfo->currentBatchIdx;
  }

  if (isNewTable) {
    taosMemoryFreeClear(pInfo->lastSampleTs);
    SVtableBindingKey bindingKey = {0};
    size_t bindingKeySize = prepareVtableBindingKey(pOperator, pOrgTbInfo, true, &bindingKey);
    SVtableSourceBinding binding = {0};
    if (reuseVtableSourceBinding(pOperator, &bindingKey, bindingKeySize, &binding)) {
      tableUid = binding.uid;
      sourceSuid = binding.suid;
      pColArray = binding.cols;
      pBlockColArray = binding.slots;
      goto setBatchSource;
    }
    pAPI->metaReaderFn.initReader(&orgTable, pInfo->base.readHandle.vnode, META_READER_LOCK, &pAPI->metaFn, pInfo->base.readHandle.txnId);
    code = pAPI->metaReaderFn.getTableEntryByName(&orgTable, strstr(pOrgTbInfo->tbName, ".") + 1);
    pAPI->metaReaderFn.readerReleaseLock(&orgTable);
    qDebug("dynamic vtable scan for origin table:%s, %s", pOrgTbInfo->tbName, GET_TASKID(pTaskInfo));
    QUERY_CHECK_CODE(code, lino, _return);
    SExtSchema *extSchema = NULL;
    switch (orgTable.me.type) {
      case TSDB_CHILD_TABLE:
        pAPI->metaReaderFn.initReader(&superTable, pInfo->base.readHandle.vnode, META_READER_LOCK, &pAPI->metaFn, pInfo->base.readHandle.txnId);
        code = pAPI->metaReaderFn.getTableEntryByUid(&superTable, orgTable.me.ctbEntry.suid);
        pAPI->metaReaderFn.readerReleaseLock(&superTable);
        QUERY_CHECK_CODE(code, lino, _return);
        schema = &superTable.me.stbEntry.schemaRow;
        extSchema = superTable.me.pExtSchemas;
        sourceSuid = superTable.me.uid;
        break;
      case TSDB_NORMAL_TABLE:
        schema = &orgTable.me.ntbEntry.schemaRow;
        extSchema = orgTable.me.pExtSchemas;
        sourceSuid = 0;
        break;
      default:
        qError("invalid table type:%d", orgTable.me.type);
        code = TSDB_CODE_INVALID_PARA;
        goto _return;
    }

    tableUid = orgTable.me.uid;

    pColArray = taosArrayInit(schema->nCols, sizeof(SColIdPair));
    QUERY_CHECK_NULL(pColArray, code, lino, _return, terrno);
    pBlockColArray = taosArrayInit(schema->nCols, sizeof(SColIdSlotIdPair));
    QUERY_CHECK_NULL(pBlockColArray, code, lino, _return, terrno);

    // virtual table's origin table scan do not has ts column.
    SColIdPair tsPair = {.vtbColId = PRIMARYKEY_TIMESTAMP_COL_ID,
                         .orgColId = (col_id_t)schema->pSchema[0].colId,
                         .type.type = TSDB_DATA_TYPE_TIMESTAMP,
                         .type.bytes = 8};
    QUERY_CHECK_NULL(taosArrayPush(pColArray, &tsPair), code, lino, _return, terrno);

    for (int32_t i = 0; i < taosArrayGetSize(pOrgTbInfo->colMap); ++i) {
      SColIdNameKV* kv = taosArrayGet(pOrgTbInfo->colMap, i);
      if (!vtableScanNeedsColumn(pOperator, kv->colId)) continue;
      for (int32_t j = 0; j < schema->nCols; j++) {
        if (strcmp(kv->colName, schema->pSchema[j].name) == 0) {
          SDataType refType = {0};
          schemaToRefDataType(&schema->pSchema[j], extSchema ? extSchema[j].typeMod : 0, &refType);
          SColIdPair pPair = {.vtbColId = kv->colId,
                              .orgColId = (col_id_t)(schema->pSchema[j].colId),
                              .type = refType};
          QUERY_CHECK_NULL(taosArrayPush(pColArray, &pPair), code, lino, _return, terrno);
          qDebug("dynamic vtable scan map col:%s, orgColId:%d, vtbColId:%d, %s", kv->colName, pPair.orgColId,
                 pPair.vtbColId, GET_TASKID(pTaskInfo));
          break;
        }
      }
    }

    for (int32_t i = 0; i < taosArrayGetSize(pColArray); i++) {
      SColIdPair* pPair = (SColIdPair*)taosArrayGet(pColArray, i);
      for (int32_t j = 0; j < taosArrayGetSize(pInfo->base.matchInfo.pList); j++) {
        SColMatchItem* pItem = taosArrayGet(pInfo->base.matchInfo.pList, j);
        bool match = pPair->vtbColId == PRIMARYKEY_TIMESTAMP_COL_ID
                         ? pItem->dataType.type == TSDB_DATA_TYPE_TIMESTAMP
                         : pItem->colId == pPair->vtbColId;
        if (match) {
          if (pItem->dataType.type != pPair->type.type) {
            qError("column type does not match for vtable colId:%d, org colId:%d, org table name:%s",
                   pPair->vtbColId, pPair->orgColId, orgTable.me.name);
            code = TSDB_CODE_VTABLE_COLUMN_TYPE_MISMATCH;
            goto _return;
          }
          if (!IS_VAR_DATA_TYPE(pItem->dataType.type) &&
              pItem->dataType.bytes != pPair->type.bytes) {
            qError("column bytes does not match for vtable colId:%d, org colId:%d, org table name:%s",
                   pPair->vtbColId, pPair->orgColId, orgTable.me.name);
            code = TSDB_CODE_VTABLE_COLUMN_TYPE_MISMATCH;
            goto _return;
          }
          if (IS_DECIMAL_TYPE(pItem->dataType.type) &&
              (pItem->dataType.precision != pPair->type.precision ||
               pItem->dataType.scale != pPair->type.scale)) {
            qError("column decimal type does not match for vtable colId:%d, org colId:%d, org table name:%s",
                   pPair->vtbColId, pPair->orgColId, orgTable.me.name);
            code = TSDB_CODE_VTABLE_COLUMN_TYPE_MISMATCH;
            goto _return;
          }
          SColIdSlotIdPair colIdSlotIdPair = {.orgColId = pPair->orgColId, .vtbSlotId = pItem->dstSlotId};
          QUERY_CHECK_NULL(taosArrayPush(pBlockColArray, &colIdSlotIdPair), code, lino, _return, terrno);
          qDebug("dynamic vtable scan block col map orgColId:%d, vtbSlotId:%d, %s", colIdSlotIdPair.orgColId,
                 colIdSlotIdPair.vtbSlotId, GET_TASKID(pTaskInfo));
          break;
        }
      }
    }

    finalizeVtableColArray(pInfo->base.pdInfo.pExprSup, pColArray);
    taosArraySort(pBlockColArray, compareColIdSlotIdPairByOrgColIdAndSlotId);
    if (pInfo->pBlockColMap) {
      taosArrayDestroy(pInfo->pBlockColMap);
      pInfo->pBlockColMap = NULL;
    }
    pInfo->pBlockColMap = taosArrayDup(pBlockColArray, NULL);
    QUERY_CHECK_NULL(pInfo->pBlockColMap, code, lino, _return, terrno)
    taosArrayRemoveDuplicate(pBlockColArray, compareColIdSlotIdPair, NULL);
    binding = (SVtableSourceBinding){.uid = tableUid, .suid = sourceSuid, .cols = pColArray,
                                     .slots = pInfo->pBlockColMap};
    cacheVtableSourceBinding(pOperator, &bindingKey, bindingKeySize, &binding);

  setBatchSource:
    code = setVtableSourceUid(pListInfo, tableUid, pInfo->cachedGroupId);
    QUERY_CHECK_CODE(code, lino, _return);
  } else {
    pColArray = pInfo->lastColArray;
    pBlockColArray = pInfo->lastBlockColArray;
  }

  code = initQueryTableDataCondWithColArray(&pInfo->base.cond, &pInfo->base.orgCond, &pInfo->base.readHandle, pColArray);
  QUERY_CHECK_CODE(code, lino, _return);
  SVtableReaderState savedReaderState = {0};
  if (isNewTable) {
    pInfo->scanTimes = 0;
    pInfo->base.scanFlag = initialVtableScanFlag(pInfo);
  } else {
    STableKeyInfo* keyInfo = taosArrayGet(pListInfo->pTableList, 0);
    QUERY_CHECK_NULL(keyInfo, code, lino, _return, terrno);
    tableUid = keyInfo->uid;
    if (!getVtableReaderState(pInfo, tableUid, &savedReaderState)) {
      code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      QUERY_CHECK_CODE(code, lino, _return);
    }
    pInfo->scanTimes = savedReaderState.scanTimes;
    pInfo->base.scanFlag = savedReaderState.scanFlag;
    pInfo->base.cond.order = savedReaderState.order;
  }

  if (pInfo->pResBlock) {
    blockDataDestroy(pInfo->pResBlock);
    pInfo->pResBlock = NULL;
  }

  qDebug("dynamic vtable scan isNewTable:%d, order:%d, lastTimeWindow:[%" PRId64 ", %" PRId64 "], "
         "cachedTimeWindow:[%" PRId64 ", %" PRId64 "] , "
         "orgCondWindow: :[%" PRId64 ", %" PRId64 "], %s",
         isNewTable, pInfo->base.orgCond.order,
         pInfo->lastTimeWindow.skey, pInfo->lastTimeWindow.ekey,
         pInfo->cachedTimeWindow.skey, pInfo->cachedTimeWindow.ekey,
         pInfo->base.orgCond.twindows.skey, pInfo->base.orgCond.twindows.ekey, GET_TASKID(pTaskInfo));

  const STableScanPhysiNode* scan = pOperator->pPhyNode;
  bool                       streamAlign = scan->alignSourceRange && pTaskInfo->pStreamRuntimeInfo;
  setVtableScanPrecisions(pInfo, pOrgTbInfo);
  disableVtableLastTailForPrecisionCollapse(pInfo);
  if (pTaskInfo->pStreamRuntimeInfo && !streamAlign && scan->scanSeq[0] + scan->scanSeq[1] == 1) {
    if (isNewTable) {
      // A live rebind can invalidate the precision checked when FIRST was
      // planned. Read newest first within each virtual tick, just as for LAST.
      pInfo->scanInfo = (SScanInfo){.numOfAsc = scan->scanSeq[0], .numOfDesc = scan->scanSeq[1]};
      if (streamSelectorsNeedCollapse(pInfo)) {
        size_t count = taosArrayGetSize(pBlockColArray);
        pInfo->lastSampleTs = taosMemoryMalloc(count * sizeof(TSKEY));
        QUERY_CHECK_NULL(pInfo->lastSampleTs, code, lino, _return, terrno);
        for (size_t i = 0; i < count; ++i) pInfo->lastSampleTs[i] = TSKEY_MIN;
        pInfo->scanInfo = (SScanInfo){.numOfDesc = 1};
      }
    }
    if (pInfo->lastSampleTs) pInfo->base.cond.order = TSDB_ORDER_DESC;
  }
  if (isNewTable) {
    if (streamAlign || (pInfo->cachedTimeWindow.skey == INT64_MAX && pInfo->cachedTimeWindow.ekey == INT64_MIN)) {
      pInfo->base.cond.twindows.skey = pInfo->base.orgCond.twindows.skey;
      pInfo->base.cond.twindows.ekey = pInfo->base.orgCond.twindows.ekey;
    } else {
      pInfo->base.cond.twindows.skey = pInfo->cachedTimeWindow.skey;
      pInfo->base.cond.twindows.ekey = pInfo->cachedTimeWindow.ekey;
    }
    convertVtableScanWindow(pInfo, streamAlign);
    SVtableReaderState state = {
        .window = pInfo->base.cond.twindows,
        .scanTimes = pInfo->scanTimes,
        .scanFlag = pInfo->base.scanFlag,
        .order = pInfo->base.cond.order,
    };
    code = setVtableReaderState(pInfo, tableUid, &state);
    QUERY_CHECK_CODE(code, lino, _return);
  } else {
    pInfo->base.cond.twindows = savedReaderState.window;
    pInfo->activeVtableReaderUid = tableUid;
  }

  pInfo->base.cond.suid = sourceSuid;
  pInfo->currentGroupId = 0;
  pInfo->ignoreTag = true;

  code = createOneDataBlockWithColArray(pInfo->pOrgBlock, pBlockColArray, &pInfo->pResBlock);
  QUERY_CHECK_CODE(code, lino, _return);

  // For variable-length types, update pResBlock column info.bytes to use the source table's bytes.
  // This ensures tsdb reader's doCopyColVal length check won't fail when source data is longer
  // than the virtual table's defined length.
  for (int32_t i = 0; i < pInfo->base.cond.numOfCols; ++i) {
    SColumnInfo* pCondCol = &pInfo->base.cond.colList[i];
    if (IS_VAR_DATA_TYPE(pCondCol->type)) {
      for (int32_t j = 0; j < taosArrayGetSize(pInfo->pResBlock->pDataBlock); ++j) {
        SColumnInfoData* pColData = taosArrayGet(pInfo->pResBlock->pDataBlock, j);
        if (pColData && pColData->info.colId == pCondCol->colId) {
          pColData->info.bytes = pCondCol->bytes;
          break;
        }
      }
    }
  }

  // The output block is per source table here, so the refill template follows it.
  code = refreshScanProtoBlock(&pInfo->pResProto, pInfo->pResBlock);
  QUERY_CHECK_CODE(code, lino, _return);

  if (isNewTable) {
    code = closeActiveVtableReader(pInfo);
    QUERY_CHECK_CODE(code, lino, _return);

    taosRLockLatch(&pTaskInfo->lock);
    code = doInitReader(pInfo, pTaskInfo, &num, &pList);
    taosRUnLockLatch(&pTaskInfo->lock);
    QUERY_CHECK_CODE(code, lino, _return);

    pInfo->activeVtableReaderUid = tableUid;
    pInfo->newReader = true;
    if (pInfo->lastColArray) {
      taosArrayDestroy(pInfo->lastColArray);
      pInfo->lastColArray = NULL;
    }
    if (pInfo->lastBlockColArray) {
      taosArrayDestroy(pInfo->lastBlockColArray);
      pInfo->lastBlockColArray = NULL;
    }
    pInfo->lastColArray = pColArray;
    pInfo->lastBlockColArray = pBlockColArray;
  } else {
    code = blockDataEnsureCapacity(pInfo->pResBlock, pOperator->resultInfo.capacity);
    QUERY_CHECK_CODE(code, lino, _return);

    code = pAPI->tsdReader.tsdReaderSetDatablock(pInfo->base.dataReader, pInfo->pResBlock);

    QUERY_CHECK_CODE(code, lino, _return);
    pInfo->newReader = false;
  }

  pOperator->status = OP_OPENED;

  if (pInfo->pResBlock->info.capacity > pOperator->resultInfo.capacity) {
    pOperator->resultInfo.capacity = pInfo->pResBlock->info.capacity;
  }

  pInfo->currentGroupId = -1;
_return:
  if (code) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    if (pInfo->lastColArray == pColArray) {
      pInfo->lastColArray = NULL;
    }
    if (pInfo->lastBlockColArray == pBlockColArray) {
      pInfo->lastBlockColArray = NULL;
    }
    taosArrayDestroy(pColArray);
    taosArrayDestroy(pBlockColArray);
  }
  pAPI->metaReaderFn.clearReader(&superTable);
  pAPI->metaReaderFn.clearReader(&orgTable);
  return code;
}

static int32_t restoreVtableReaderLimit(SOperatorInfo* pOperator, uint64_t uid,
                                          bool newParam) {
  STableScanInfo* pInfo = pOperator->info;
  const STableScanPhysiNode* pScan = pOperator->pPhyNode;
  SLimitInfo* pSaved = NULL;
  if (!newParam && NULL != pInfo->pVtableReaderLimits) {
    pSaved = taosHashGet(pInfo->pVtableReaderLimits, &uid, sizeof(uid));
  }
  if (NULL != pSaved) {
    pInfo->base.limitInfo = *pSaved;
    return TSDB_CODE_SUCCESS;
  }
  initLimitInfo(pScan->scan.node.pLimit, pScan->scan.node.pSlimit,
                &pInfo->base.limitInfo);
  // A finer source precision can collapse several rows into one virtual
  // timestamp. A raw-row cap cannot bound the required virtual-row prefix.
  if (pInfo->srcPrecision > pInfo->vtablePrecision ||
      pInfo->srcPrecision > TSDB_TIME_PRECISION_NANO) {
    pInfo->base.limitInfo.limit.limit = -1;
  }
  if (pInfo->base.limitInfo.limit.limit >= 0 &&
      NULL == pInfo->pVtableReaderLimits) {
    pInfo->pVtableReaderLimits = taosHashInit(
        16, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
    if (NULL == pInfo->pVtableReaderLimits) {
      return terrno;
    }
  }
  return TSDB_CODE_SUCCESS;
}

typedef enum {
  ALIGN_BEFORE_SEED,
  ALIGN_MAIN_PENDING,
  ALIGN_MAIN_RUNNING,
  ALIGN_SEED_DONE,
} EAlignSourcePhase;

typedef struct {
  STableScanInfo* owner;
  SMetaReader     table;
  SMetaReader     stable;
  void (*clearReader)(SMetaReader*);
} SVtableSourceMeta;

typedef struct {
  STimeWindow window;
  int64_t endVersion;
  EAlignSourcePhase phase;
  SVtableSourceMeta* source;
  bool               startMainGroup;
} SAlignSourceState;

static void forceCloseTableScanReader(STableScanBase* pBase);

static void destroyAlignSourceState(void* value) {
  SAlignSourceState* state = value;
  if (state->source) {
    // Reset or a fresh binding can abandon an already-open body mid-scan.
    STableScanInfo* info = state->source->owner;
    uint64_t        uid = state->source->table.me.uid;
    void**          reader = taosHashGet(info->readerCache, &uid, sizeof(uid));
    if (state->phase == ALIGN_MAIN_RUNNING && reader) {
      if (*reader == info->base.dataReader) {
        int32_t code = closeTableScanReader(&info->base);
        if (code) {
          qError("failed to flush aligned source reader since %s", tstrerror(code));
          forceCloseTableScanReader(&info->base);
        }
      } else {
        info->base.readerAPI.tsdReaderClose(*reader);
      }
      int32_t code = taosHashRemove(info->readerCache, &uid, sizeof(uid));
      if (code) {
        qError("failed to remove aligned source reader from cache, uid:%" PRIu64 " since %s", uid, tstrerror(code));
      }
    }
    state->source->clearReader(&state->source->table);
    state->source->clearReader(&state->source->stable);
    taosMemoryFree(state->source);
  }
}

static int32_t getAlignSourceState(STableScanInfo* info, bool first, const void* key, size_t size,
                                   SAlignSourceState** state) {
  if (!info->pVtbAlignSeedStates) {
    info->pVtbAlignSeedStates = taosHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_NO_LOCK);
    if (!info->pVtbAlignSeedStates) return terrno;
    taosHashSetFreeFp(info->pVtbAlignSeedStates, destroyAlignSourceState);
  }
  if (first) {
    SAlignSourceState initial = {.phase = ALIGN_BEFORE_SEED};
    TAOS_CHECK_RETURN(taosHashPut(info->pVtbAlignSeedStates, key, size, &initial, sizeof(initial)));
  }
  *state = taosHashGet(info->pVtbAlignSeedStates, key, size);
  return *state ? TSDB_CODE_SUCCESS : TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
}

// The released readers own the decoded schema and tags. A seeded stream
// keeps them with the source state so every page maps the original UID.
static int32_t getVtableSourceMeta(SOperatorInfo* op, const char* name, bool first, SAlignSourceState* state,
                                   SVtableSourceMeta* local, SVtableSourceMeta** result) {
  STableScanInfo*    info = op->info;
  SStorageAPI*       api = &op->pTaskInfo->storageAPI;
  SVtableSourceMeta* src = local;
  if (state) {
    if (!first) {
      *result = state->source;
      return *result ? TSDB_CODE_SUCCESS : TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
    state->source = taosMemoryCalloc(1, sizeof(*src));
    if (!state->source) return terrno;
    src = state->source;
  }
  src->owner = info;
  src->clearReader = api->metaReaderFn.clearReader;
  api->metaReaderFn.initReader(&src->table, info->base.readHandle.vnode, META_READER_LOCK, &api->metaFn,
                               info->base.readHandle.txnId);
  int32_t code = api->metaReaderFn.getTableEntryByName(&src->table, name);
  api->metaReaderFn.readerReleaseLock(&src->table);
  TAOS_CHECK_RETURN(code);
  if (src->table.me.type == TSDB_CHILD_TABLE || src->table.me.type == TSDB_VIRTUAL_CHILD_TABLE) {
    api->metaReaderFn.initReader(&src->stable, info->base.readHandle.vnode, META_READER_LOCK, &api->metaFn,
                                 info->base.readHandle.txnId);
    code = api->metaReaderFn.getTableEntryByUid(&src->stable, src->table.me.ctbEntry.suid);
    api->metaReaderFn.readerReleaseLock(&src->stable);
    TAOS_CHECK_RETURN(code);
  }
  *result = src;
  return TSDB_CODE_SUCCESS;
}

static int32_t mergeVtickBlock(STableScanInfo* pInfo, const SSDataBlock* pBlock, SSDataBlock** ppOut);

#if defined(BUILD_TEST)
void scanTestConvertVtableScanWindow(STableScanInfo* info) { convertVtableScanWindow(info, true); }

void scanTestConvertVtableScanWindowBounds(STableScanInfo* info, bool aligned) {
  convertVtableScanWindow(info, aligned);
}

void scanTestFinalizeVtableColArray(SExprSupp* pSup, SArray* pColArray) {
  finalizeVtableColArray(pSup, pColArray);
}

int32_t scanTestMergeVtickBlock(STableScanInfo* pInfo, const SSDataBlock* pBlock, SSDataBlock** ppOut) {
  return mergeVtickBlock(pInfo, pBlock, ppOut);
}

SSDataBlock* scanTestTakeVtickCarry(STableScanInfo* pInfo) {
  SSDataBlock* pCarry = pInfo->pVtickCarry;
  pInfo->pVtickCarry = NULL;
  return pCarry;
}

int32_t scanTestAddPendingAlignSource(SHashObj* states, uint64_t uid, STimeWindow window) {
  SAlignSourceState state = {.window = window, .phase = ALIGN_MAIN_PENDING};
  return taosHashPut(states, &uid, sizeof(uid), &state, sizeof(state));
}
#endif

static int32_t readVirtualAlignSeed(SOperatorInfo* op, STableKeyInfo key, STimeWindow window, bool before,
                                    SSDataBlock** result) {
  STableScanInfo* info = op->info;
  blockDataDestroy(info->pBoundaryBlock);
  info->pBoundaryBlock = NULL;
  TAOS_CHECK_RETURN(fetchAlignBoundarySeedBlock(op, &info->base, &info->base.cond, key, info->pResBlock,
                                                info->pBlockColMap, window, before, &info->pBoundaryBlock));
  *result = info->pBoundaryBlock;
  if (*result) {
    convertScanBlockTimestamps(info, *result);
    (*result)->info.scanFlag = info->base.scanFlag;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t openPendingAlignReader(SOperatorInfo* op, SAlignSourceState* state, uint64_t uid) {
  STableScanInfo* info = op->info;
  STableScanBase* base = &info->base;
  int32_t num = 0;
  STableKeyInfo* tables = NULL;
  TAOS_CHECK_RETURN(deactivateTableScanReader(base));
  base->cond.twindows = state->window;
  base->cond.endVersion = state->endVersion;
  taosRLockLatch(&op->pTaskInfo->lock);
  int32_t code = doInitReader(info, op->pTaskInfo, &num, &tables);
  taosRUnLockLatch(&op->pTaskInfo->lock);
  if (code) return code;
  code = taosHashPut(info->readerCache, &uid, sizeof(uid), &base->dataReader, POINTER_BYTES);
  if (code != TSDB_CODE_SUCCESS) {
    (void)closeTableScanReader(base);
    return code;
  }
  state->phase = ALIGN_MAIN_RUNNING;
  state->endVersion = base->cond.endVersion;
  info->newReader = true;
  info->currentGroupId = -1;
  op->status = OP_OPENED;
  return TSDB_CODE_SUCCESS;
}

static int32_t finishVirtualAlignSeed(SOperatorInfo* op, SAlignSourceState* state, uint64_t uid, bool publish) {
  STableScanInfo* info = op->info;
  state->endVersion = info->base.cond.endVersion;
  state->phase = ALIGN_MAIN_PENDING;
  if (!publish || !state->source) return TSDB_CODE_SUCCESS;

  // Keep the body reader's storage schema and version across the seed handoff.
  TAOS_CHECK_RETURN(openPendingAlignReader(op, state, uid));
  TAOS_CHECK_RETURN(op->pTaskInfo->storageAPI.tsdReader.tsdReaderSetDatablock(info->base.dataReader, NULL));
  state->startMainGroup = true;
  return TSDB_CODE_SUCCESS;
}

static void attachHistoryScanBlock(STableScanInfo* pInfo, SExecTaskInfo* pTaskInfo) {
  const SStreamRuntimeFuncInfo* runtime = pTaskInfo->pStreamRuntimeInfo ? GET_STM_RTINFO(pTaskInfo) : NULL;
  if (runtime != NULL && runtime->sessionId >= STREAM_TRIGGER_HISTORY_SESSIONID &&
      runtime->triggerType == STREAM_TRIGGER_SLIDING && !runtime->withExternalWindow &&
      !runtime->isMultiGroupCalc && pInfo->base.cond.type == TIMEWINDOW_RANGE_CONTAINED &&
      pInfo->base.readerAPI.tsdReaderAttachHistoryBlock != NULL) {
    pInfo->base.readerAPI.tsdReaderAttachHistoryBlock(pInfo->base.dataReader, &pInfo->pHistoryBlock);
  }
}

static int32_t createVTableScanInfoFromParam(SOperatorInfo* pOperator) {
  int32_t                  code = 0;
  int32_t                  lino = 0;
  STableScanInfo*          pInfo = pOperator->info;
  SExecTaskInfo*           pTaskInfo = pOperator->pTaskInfo;
  SStorageAPI*             pAPI = &pTaskInfo->storageAPI;
  STableListInfo*          pListInfo = pInfo->base.pTableListInfo;
  STableScanOperatorParam* pParam = (STableScanOperatorParam*)pOperator->pOperatorGetParam->value;
  SVtableSourceMeta          localMeta = {0};
  SVtableSourceMeta*         source = NULL;
  const STableScanPhysiNode* node = pOperator->pPhyNode;
  bool                       streamAlign = node->alignSourceRange && pTaskInfo->pStreamRuntimeInfo;
  SAlignSourceState*         state = NULL;
  SSchemaWrapper*          schema = NULL;
  SArray*                  pColArray = NULL;
  SArray*                  pBlockColArray = NULL;
  int32_t                  num = 0;
  STableKeyInfo*           pList = NULL;
  SOrgTbInfo*              pOrgTbInfo;
  SArray*                  pMatchList = NULL;
  uint64_t                 pUid = 0;
  uint64_t                 sourceSuid = 0;

  code = saveActiveVtableReaderState(pInfo);
  QUERY_CHECK_CODE(code, lino, _return);
  cleanupQueryTableDataCond(&pInfo->base.cond);
  clearCachedTagList(pInfo);

  pOrgTbInfo = pParam->pOrgTbInfo;
  pInfo->cachedTagList = pParam->pTagList;
  pParam->pTagList = NULL;

  QUERY_CHECK_NULL(pOrgTbInfo, code, lino, _return, terrno);

  pInfo->activeAlignSource[0] = 0;
  SVtableBindingKey bindingKey = {0};
  size_t bindingKeySize = prepareVtableBindingKey(pOperator, pOrgTbInfo, false, &bindingKey);
  size_t inputTagCount = taosArrayGetSize(pInfo->cachedTagList);
  SVtableSourceBinding binding = {0};
  if (reuseVtableSourceBinding(pOperator, &bindingKey, bindingKeySize, &binding)) {
    pUid = binding.uid;
    sourceSuid = binding.suid;
    pColArray = binding.cols;
    pBlockColArray = binding.slots;
    goto setSingleSource;
  }
  const char* name = strchr(pOrgTbInfo->tbName, '.') + 1;
  if (streamAlign && node->alignSeedMode) {
    code = getAlignSourceState(pInfo, isNewScanParam(pParam), name, strlen(name) + 1, &state);
    QUERY_CHECK_CODE(code, lino, _return);
    tstrncpy(pInfo->activeAlignSource, name, sizeof(pInfo->activeAlignSource));
  }
  code = getVtableSourceMeta(pOperator, name, isNewScanParam(pParam), state, &localMeta, &source);
  QUERY_CHECK_CODE(code, lino, _return);
  qDebug("dynamic vtable scan for origin table:%s, %s", pOrgTbInfo->tbName, GET_TASKID(pTaskInfo));
  switch (source->table.me.type) {
    case TSDB_CHILD_TABLE:
    case TSDB_VIRTUAL_CHILD_TABLE:
      schema = &source->stable.me.stbEntry.schemaRow;
      sourceSuid = source->stable.me.uid;
      break;
    case TSDB_NORMAL_TABLE:
    case TSDB_VIRTUAL_NORMAL_TABLE:
      schema = &source->table.me.ntbEntry.schemaRow;
      break;
    default:
      qError("invalid table type:%d", source->table.me.type);
      code = TSDB_CODE_INVALID_PARA;
      goto _return;
  }

  pUid = source->table.me.uid;

  pColArray = taosArrayInit(schema->nCols, sizeof(SColIdPair));
  QUERY_CHECK_NULL(pColArray, code, lino, _return, terrno);
  pBlockColArray = taosArrayInit(schema->nCols, sizeof(SColIdSlotIdPair));
  QUERY_CHECK_NULL(pBlockColArray, code, lino, _return, terrno);
  if (pInfo->pBlockColMap) {
    taosArrayClear(pInfo->pBlockColMap);
  } else {
    pInfo->pBlockColMap = taosArrayInit(schema->nCols, sizeof(SColIdSlotIdPair));
    QUERY_CHECK_NULL(pInfo->pBlockColMap, code, lino, _return, terrno);
    qTrace("created virtual table scan column map, %s", GET_TASKID(pTaskInfo));
  }
  SExtSchema *extSchema = NULL;
  if (source->table.me.type == TSDB_CHILD_TABLE || source->table.me.type == TSDB_VIRTUAL_CHILD_TABLE) {
    extSchema = source->stable.me.pExtSchemas;
  } else {
    extSchema = source->table.me.pExtSchemas;
  }

  // virtual table's origin table scan do not has ts column.
  SColIdPair tsPair = {.vtbColId = PRIMARYKEY_TIMESTAMP_COL_ID,
                       .orgColId = (col_id_t)schema->pSchema[0].colId,
                       .type.type = TSDB_DATA_TYPE_TIMESTAMP,
                       .type.bytes = 8};
  QUERY_CHECK_NULL(taosArrayPush(pColArray, &tsPair), code, lino, _return, terrno);

  for (int32_t i = 0; i < taosArrayGetSize(pOrgTbInfo->colMap); ++i) {
    SColIdNameKV* kv = taosArrayGet(pOrgTbInfo->colMap, i);
    // All refs can be needed to enumerate timestamp sources while the scan
    // template requests only ts. Do not add unused payload columns to reader.
    if (!vtableScanNeedsColumn(pOperator, kv->colId)) continue;
    // Resolve referenced tag values from source child-table metadata first.
    if ((source->table.me.type == TSDB_CHILD_TABLE || source->table.me.type == TSDB_VIRTUAL_CHILD_TABLE) &&
        source->stable.me.stbEntry.schemaTag.pSchema && source->table.me.ctbEntry.pTags) {
      SSchemaWrapper* pTagSchema = &source->stable.me.stbEntry.schemaTag;
      bool            isTagRef = false;
      for (int32_t j = 0; j < pTagSchema->nCols; ++j) {
        if (strcmp(kv->colName, pTagSchema->pSchema[j].name) == 0) {
          isTagRef = true;
          if (pInfo->cachedTagList == NULL) {
            pInfo->cachedTagList = taosArrayInit(1, sizeof(STagVal));
            QUERY_CHECK_NULL(pInfo->cachedTagList, code, lino, _return, terrno);
          }

          STagVal src = {.cid = pTagSchema->pSchema[j].colId};
          STagVal dst = {.type = pTagSchema->pSchema[j].type, .cid = kv->colId};
          const char* p = pAPI->metaFn.extractTagVal(source->table.me.ctbEntry.pTags, dst.type, &src);
          if (p != NULL) {
            const STagVal* pExtracted = (const STagVal*)p;
            if (IS_VAR_DATA_TYPE(dst.type)) {
              dst.nData = pExtracted->nData;
              dst.pData = taosMemoryMalloc(dst.nData);
              QUERY_CHECK_NULL(dst.pData, code, lino, _return, terrno);
              memcpy(dst.pData, pExtracted->pData, dst.nData);
            } else {
              dst.i64 = pExtracted->i64;
            }
          } else {
            // Use nData=-1 as a fixed-type null marker.
            dst.nData = -1;
          }

          if (NULL == taosArrayPush(pInfo->cachedTagList, &dst)) {
            if (IS_VAR_DATA_TYPE(dst.type) && dst.pData) {
              taosMemoryFreeClear(dst.pData);
            }
            code = terrno;
            goto _return;
          }
          break;
        }
      }
      if (isTagRef) {
        continue;
      }
    }

    for (int32_t j = 0; j < schema->nCols; j++) {
      if (strcmp(kv->colName, schema->pSchema[j].name) == 0) {
        SDataType refType = {0};
        schemaToRefDataType(&schema->pSchema[j], extSchema ? extSchema[j].typeMod : 0, &refType);
        SColIdPair pPair = {.vtbColId = kv->colId,
                            .orgColId = (col_id_t)(schema->pSchema[j].colId),
                            .type = refType};
        QUERY_CHECK_NULL(taosArrayPush(pColArray, &pPair), code, lino, _return, terrno);
        break;
      }
    }
  }

  if (pInfo->base.matchInfo.pList) {
    if (!pInfo->base.matchInfo.colIdOrdered) {
      pMatchList = taosArrayDup(pInfo->base.matchInfo.pList, NULL);
      QUERY_CHECK_NULL(pMatchList, code, lino, _return, terrno);
      taosArraySort(pMatchList, compareColMatchItemByColId);
    } else {
      pMatchList = pInfo->base.matchInfo.pList;
    }
  }

  for (int32_t i = 0; i < taosArrayGetSize(pColArray); i++) {
    SColIdPair* pPair = (SColIdPair*)taosArrayGet(pColArray, i);
    SColMatchItem* pItem = NULL;
    if (pPair->vtbColId == PRIMARYKEY_TIMESTAMP_COL_ID) {
      for (int32_t j = 0; j < taosArrayGetSize(pMatchList); ++j) {
        SColMatchItem* pCandidate = taosArrayGet(pMatchList, j);
        if (pCandidate != NULL && pCandidate->dataType.type == TSDB_DATA_TYPE_TIMESTAMP) {
          pItem = pCandidate;
          break;
        }
      }
    } else {
      pItem = findMatchItemByColId(pMatchList, pPair->vtbColId);
    }
    if (pItem) {
      if (pItem->dataType.type != pPair->type.type) {
        qError("column type does not match for vtable colId:%d, org colId:%d, org table name:%s", pPair->vtbColId,
               pPair->orgColId, source->table.me.name);
        code = TSDB_CODE_VTABLE_COLUMN_TYPE_MISMATCH;
        goto _return;
      }
      if (!IS_VAR_DATA_TYPE(pItem->dataType.type) && pItem->dataType.bytes != pPair->type.bytes) {
        qError("column bytes does not match for vtable colId:%d, org colId:%d, org table name:%s", pPair->vtbColId,
               pPair->orgColId, source->table.me.name);
        code = TSDB_CODE_VTABLE_COLUMN_TYPE_MISMATCH;
        goto _return;
      }
      if (IS_DECIMAL_TYPE(pItem->dataType.type) &&
          (pItem->dataType.precision != pPair->type.precision ||
           pItem->dataType.scale != pPair->type.scale)) {
        qError("column decimal type does not match for vtable colId:%d, org colId:%d, org table name:%s",
               pPair->vtbColId, pPair->orgColId, source->table.me.name);
        code = TSDB_CODE_VTABLE_COLUMN_TYPE_MISMATCH;
        goto _return;
      }
      SColIdSlotIdPair colIdSlotIdPair = {.orgColId = pPair->orgColId, .vtbSlotId = pItem->dstSlotId};
      QUERY_CHECK_NULL(taosArrayPush(pBlockColArray, &colIdSlotIdPair), code, lino, _return, terrno);
      QUERY_CHECK_NULL(taosArrayPush(pInfo->pBlockColMap, &colIdSlotIdPair), code, lino, _return, terrno);
    }
  }

  taosArraySort(pColArray, compareColIdPair);
  taosArraySort(pBlockColArray, compareColIdSlotIdPairByOrgColIdAndSlotId);
  taosArraySort(pInfo->pBlockColMap, compareColIdSlotIdPairByOrgColIdAndSlotId);

  taosArrayRemoveDuplicate(pColArray, compareColIdPair, NULL);
  taosArrayRemoveDuplicate(pBlockColArray, compareColIdSlotIdPair, NULL);

  // TAG values are statement input. Keep only physical data-column mappings.
  if (inputTagCount == taosArrayGetSize(pInfo->cachedTagList) &&
      (source->table.me.type == TSDB_CHILD_TABLE || source->table.me.type == TSDB_NORMAL_TABLE)) {
    binding = (SVtableSourceBinding){.uid = pUid, .suid = sourceSuid, .cols = pColArray,
                                     .slots = pInfo->pBlockColMap};
    cacheVtableSourceBinding(pOperator, &bindingKey, bindingKeySize, &binding);
  }

setSingleSource:
  code = setVtableSourceUid(pListInfo, pUid, 0);
  QUERY_CHECK_CODE(code, lino, _return);
  code = initQueryTableDataCondWithColArray(&pInfo->base.cond, &pInfo->base.orgCond, &pInfo->base.readHandle, pColArray);
  QUERY_CHECK_CODE(code, lino, _return);
  int8_t initialScanFlag = initialVtableScanFlag(pInfo);
  pInfo->base.cond.cacheLogicalScan = pTaskInfo->pStreamRuntimeInfo != NULL &&
                                     pInfo->base.cond.cacheSttStatis && !streamAlign && node->alignSeedMode == 0;
  SVtableReaderState savedReaderState = {0};
  bool hasSavedReaderState = getVtableReaderState(pInfo, pUid, &savedReaderState);

  if (node->alignSeedMode && !state) {
    code = getAlignSourceState(pInfo, isNewScanParam(pParam), &pUid, sizeof(pUid), &state);
    QUERY_CHECK_CODE(code, lino, _return);
  }
  setVtableScanPrecisions(pInfo, pOrgTbInfo);
  disableVtableLastTailForPrecisionCollapse(pInfo);
  void** reader = taosHashGet(pInfo->readerCache, &pUid, sizeof(pUid));
  bool continueCachedReader = false;
  if (state && state->phase != ALIGN_BEFORE_SEED) {
    pInfo->base.cond.twindows = state->window;
    pInfo->base.cond.endVersion = state->endVersion;
  } else if (isNewScanParam(pParam)) {
    // A cached reader can still have physical rows within the last virtual tick.
    if (!streamAlign && (pParam->window.skey != INT64_MAX || pParam->window.ekey != INT64_MIN)) {
      pInfo->base.cond.twindows = pParam->window;
    }
    convertVtableScanWindow(pInfo, node->alignSourceRange);
  } else if (streamAlign && reader) {
    // A cached reader can still have physical rows within the last virtual tick.
    convertVtableScanWindow(pInfo, node->alignSourceRange);
  } else if (reader != NULL) {
    if (hasSavedReaderState) {
      pInfo->base.cond.twindows = savedReaderState.window;
      continueCachedReader = true;
    } else {
      advanceVtableContinuationWindow(pInfo, &pParam->window, false);
    }
  } else {
    advanceVtableContinuationWindow(pInfo, &pParam->window, streamAlign);
  }
  if (continueCachedReader) {
    pInfo->scanTimes = savedReaderState.scanTimes;
    pInfo->base.scanFlag = savedReaderState.scanFlag;
    pInfo->base.cond.order = savedReaderState.order;
  } else {
    pInfo->scanTimes = 0;
    pInfo->base.scanFlag = initialScanFlag;
  }
  pInfo->base.cond.suid = sourceSuid;
  pInfo->currentGroupId = 0;
  pInfo->ignoreTag = true;

  // The previous source reader can stay cached while another source runs.
  if (pInfo->pResBlock != NULL && pInfo->base.dataReader != NULL) {
    code = pAPI->tsdReader.tsdReaderSetDatablock(pInfo->base.dataReader, NULL);
    QUERY_CHECK_CODE(code, lino, _return);
  }
  blockDataDestroy(pInfo->pResBlock);
  pInfo->pResBlock = NULL;
  code = createOneDataBlockWithColArray(pInfo->pOrgBlock, pBlockColArray, &pInfo->pResBlock);
  QUERY_CHECK_CODE(code, lino, _return);

  // For variable-length types, update pResBlock column info.bytes to use the source table's bytes.
  // This ensures tsdb reader's doCopyColVal length check won't fail when source data is longer
  // than the virtual table's defined length.
  for (int32_t i = 0; i < pInfo->base.cond.numOfCols; ++i) {
    SColumnInfo* pCondCol = &pInfo->base.cond.colList[i];
    if (IS_VAR_DATA_TYPE(pCondCol->type)) {
      for (int32_t j = 0; j < taosArrayGetSize(pInfo->pResBlock->pDataBlock); ++j) {
        SColumnInfoData* pColData = taosArrayGet(pInfo->pResBlock->pDataBlock, j);
        if (pColData && pColData->info.colId == pCondCol->colId) {
          pColData->info.bytes = pCondCol->bytes;
          break;
        }
      }
    }
  }

  // The output block is per source table here, so the refill template follows it.
  code = refreshScanProtoBlock(&pInfo->pResProto, pInfo->pResBlock);
  QUERY_CHECK_CODE(code, lino, _return);

  code = restoreVtableReaderLimit(pOperator, pUid, isNewScanParam(pParam));
  QUERY_CHECK_CODE(code, lino, _return);
  pInfo->base.cond.blockRowLimit = pInfo->base.limitInfo.limit.limit >= 0 ?
      pInfo->base.orgCond.blockRowLimit : 0;

  bool emptyWindow = !continueCachedReader && pInfo->base.cond.type == TIMEWINDOW_RANGE_CONTAINED &&
                     isEmptyQueryTimeWindow(&pInfo->base.cond.twindows);
  if (emptyWindow || (state && state->phase == ALIGN_BEFORE_SEED)) {
    if (reader) {
      if (*reader == pInfo->base.dataReader) {
        code = closeTableScanReader(&pInfo->base);
        QUERY_CHECK_CODE(code, lino, _return);
      } else {
        pAPI->tsdReader.tsdReaderClose(*reader);
      }
      code = taosHashRemove(pInfo->readerCache, &pUid, sizeof(pUid));
      QUERY_CHECK_CODE(code, lino, _return);
    }
    if (state) {
      state->window = pInfo->base.cond.twindows;
      state->endVersion = pInfo->base.cond.endVersion;
    }
    removeVtableReaderState(pInfo, pUid);
  }
  if (emptyWindow || (state && state->phase != ALIGN_MAIN_RUNNING)) {
    if (!emptyWindow) {
      removeVtableReaderState(pInfo, pUid);
    }
    pOperator->status = OP_OPENED;
    goto _return;
  }
  if (reader) {
    if (isNewScanParam(pParam)) {
      if (*reader == pInfo->base.dataReader) {
        code = closeTableScanReader(&pInfo->base);
        QUERY_CHECK_CODE(code, lino, _return);
      } else {
        code = deactivateTableScanReader(&pInfo->base);
        QUERY_CHECK_CODE(code, lino, _return);
        pAPI->tsdReader.tsdReaderClose(*reader);
      }

      code = taosHashRemove(pInfo->readerCache, &pUid, sizeof(uint64_t));
      QUERY_CHECK_CODE(code, lino, _return);

      taosRLockLatch(&pTaskInfo->lock);
      code = doInitReader(pInfo, pTaskInfo, &num, &pList);
      taosRUnLockLatch(&pTaskInfo->lock);
      QUERY_CHECK_CODE(code, lino, _return);

      code = taosHashPut(pInfo->readerCache, &pUid, sizeof(uint64_t), &pInfo->base.dataReader, POINTER_BYTES);
      QUERY_CHECK_CODE(code, lino, _return);
      pInfo->newReader = true;
    } else {
      if (pInfo->base.dataReader != *reader) {
        code = deactivateTableScanReader(&pInfo->base);
        QUERY_CHECK_CODE(code, lino, _return);
        pInfo->base.dataReader = *reader;
        bindExistingReaderStats(&pInfo->base);
      }
      code = blockDataEnsureCapacity(pInfo->pResBlock, pOperator->resultInfo.capacity);
      QUERY_CHECK_CODE(code, lino, _return);

      code = pAPI->tsdReader.tsdReaderSetDatablock(pInfo->base.dataReader, pInfo->pResBlock);

      QUERY_CHECK_CODE(code, lino, _return);
      pInfo->newReader = false;
    }
  } else {
    code = deactivateTableScanReader(&pInfo->base);
    QUERY_CHECK_CODE(code, lino, _return);

    taosRLockLatch(&pTaskInfo->lock);
    code = doInitReader(pInfo, pTaskInfo, &num, &pList);
    taosRUnLockLatch(&pTaskInfo->lock);
    QUERY_CHECK_CODE(code, lino, _return);

    code = taosHashPut(pInfo->readerCache, &pUid, sizeof(uint64_t), &pInfo->base.dataReader, POINTER_BYTES);
    QUERY_CHECK_CODE(code, lino, _return);
    pInfo->newReader = true;
  }
  if (pInfo->newReader && !state) attachHistoryScanBlock(pInfo, pTaskInfo);
  pInfo->activeVtableReaderUid = pUid;
  SVtableReaderState stateToSave = {
      .window = pInfo->base.cond.twindows,
      .scanTimes = pInfo->scanTimes,
      .scanFlag = pInfo->base.scanFlag,
      .order = pInfo->base.cond.order,
  };
  code = setVtableReaderState(pInfo, pUid, &stateToSave);
  QUERY_CHECK_CODE(code, lino, _return);
  pOperator->status = OP_OPENED;

  if (pInfo->pResBlock->info.capacity > pOperator->resultInfo.capacity) {
    pOperator->resultInfo.capacity = pInfo->pResBlock->info.capacity;
  }

  pInfo->currentGroupId = -1;
_return:
  if (code) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  if (!pInfo->base.matchInfo.colIdOrdered) {
    taosArrayDestroy(pMatchList);
  }
  taosArrayDestroy(pColArray);
  taosArrayDestroy(pBlockColArray);
  pAPI->metaReaderFn.clearReader(&localMeta.stable);
  pAPI->metaReaderFn.clearReader(&localMeta.table);
  return code;
}

#if defined(BUILD_TEST)
int32_t scanTestPrepareVtableSource(SOperatorInfo* op) { return createVTableScanInfoFromParam(op); }

int32_t scanTestFinishVtableSeed(SOperatorInfo* op) {
  STableScanInfo*    info = op->info;
  const char*        name = info->activeAlignSource;
  SAlignSourceState* state = taosHashGet(info->pVtbAlignSeedStates, name, strlen(name) + 1);
  STableKeyInfo*     key = tableListGetInfo(info->base.pTableListInfo, 0);
  return finishVirtualAlignSeed(op, state, key->uid, true);
}
#endif

static int32_t startNextGroupScan(SOperatorInfo* pOperator, SSDataBlock** pResult) {
  int32_t         code = TSDB_CODE_SUCCESS;
  int32_t         lino = 0;
  STableScanInfo* pInfo = pOperator->info;
  SExecTaskInfo*  pTaskInfo = pOperator->pTaskInfo;
  SStorageAPI*    pAPI = &pTaskInfo->storageAPI;
  int32_t         numOfTables = 0;

  QRY_PARAM_CHECK(pResult);

  code = tableListGetSize(pInfo->base.pTableListInfo, &numOfTables);
  QUERY_CHECK_CODE(code, lino, _end);

  if ((++pInfo->currentGroupId) >= tableListGetOutputGroups(pInfo->base.pTableListInfo)) {
    setOperatorCompleted(pOperator);
    if (pOperator->dynamicTask) {
      taosArrayClear(pInfo->base.pTableListInfo->pTableList);
      taosHashClear(pInfo->base.pTableListInfo->map);
    }
    return code;
  }

  // reset value for the next group data output
  pOperator->status = OP_OPENED;
  resetLimitInfoForNextGroup(&pInfo->base.limitInfo);

  int32_t        num = 0;
  STableKeyInfo* pList = NULL;
  code = initNextGroupScan(pInfo, &pList, &num);
  QUERY_CHECK_CODE(code, lino, _end);

  if (TIMEWINDOW_RANGE_EXTERNAL == pInfo->base.cond.type) {
    bool cachedReader = false;
    if (pInfo->readerCache != NULL && num > 0) {
      void** reader = taosHashGet(pInfo->readerCache, &pList[0].uid, sizeof(uint64_t));
      cachedReader = reader != NULL && *reader == pInfo->base.dataReader;
    }
    // Virtual source scans also retain the active reader in this cache. Remove
    // that alias before closing it, including when reopening subsequently fails.
    if (cachedReader) {
      code = taosHashRemove(pInfo->readerCache, &pList[0].uid, sizeof(uint64_t));
      QUERY_CHECK_CODE(code, lino, _end);
    }
    // An interp RANGE query opens an external (3-segment prev/main/next)
    // reader. tsdbReaderReset2 cannot reset it across groups: it would drop
    // to a contained reader and orphan the prev/next inner readers, silently
    // losing the fill-reference rows for every group after the first. Open a
    // fresh reader for the new group instead, matching table merge scan's
    // close-and-reopen reader lifecycle when switching groups.
    code = closeTableScanReader(&pInfo->base);
    QUERY_CHECK_CODE(code, lino, _end);
    taosHashClear(pInfo->pIgnoreTables);  // discard any stale UIDs from the previous group
    code = pAPI->tsdReader.tsdReaderOpen(pInfo->base.readHandle.vnode, &pInfo->base.cond, pList, num, pInfo->pResBlock,
                                         (void**)&pInfo->base.dataReader, GET_TASKID(pTaskInfo), &pInfo->pIgnoreTables);
    QUERY_CHECK_CODE(code, lino, _end);
    bindFreshReaderStats(&pInfo->base);
    if (cachedReader) {
      code = taosHashPut(pInfo->readerCache, &pList[0].uid, sizeof(uint64_t), &pInfo->base.dataReader, POINTER_BYTES);
      QUERY_CHECK_CODE(code, lino, _end);
    }
  } else {
    code = pAPI->tsdReader.tsdSetQueryTableList(pInfo->base.dataReader, pList, num);
    QUERY_CHECK_CODE(code, lino, _end);

    code = resetScanReaderWindow(&pInfo->base, &pAPI->tsdReader);
    QUERY_CHECK_CODE(code, lino, _end);
  }
  pInfo->scanTimes = 0;

  code = doGroupedTableScan(pOperator, pResult);
  QUERY_CHECK_CODE(code, lino, _end);

  if (*pResult != NULL) {
    if (pOperator->dynamicTask) {
      (*pResult)->info.id.groupId = (*pResult)->info.id.uid;
    }
    return code;
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    pTaskInfo->code = code;
  }
  return code;
}

static int32_t flushAndCloseTmsReader(STableScanBase* pBase,
                                      STsdbReader** ppReader,
                                      bool sharedReader);

static int32_t startMainFirstGroup(SOperatorInfo* pOperator,
                                   bool* pStarted) {
  int32_t         code = TSDB_CODE_SUCCESS;
  int32_t         lino = 0;
  STableScanInfo* pInfo = pOperator->info;
  SExecTaskInfo*  pTaskInfo = pOperator->pTaskInfo;
  SStorageAPI*    pAPI = &pTaskInfo->storageAPI;
  int32_t         num = 0;
  STableKeyInfo*  pList = NULL;

  *pStarted = false;
  if (pInfo->currentGroupId >=
      tableListGetOutputGroups(pInfo->base.pTableListInfo)) {
    return code;
  }

  pOperator->status = OP_OPENED;
  resetLimitInfoForNextGroup(&pInfo->base.limitInfo);
  taosHashClear(pInfo->pIgnoreTables);

  taosRLockLatch(&pTaskInfo->lock);
  code = doInitReader(pInfo, pTaskInfo, &num, &pList);
  taosRUnLockLatch(&pTaskInfo->lock);
  QUERY_CHECK_CODE(code, lino, _end);

  if (pInfo->filesetDelimited) {
    pAPI->tsdReader.tsdSetFilesetDelimited(pInfo->base.dataReader);
  }
  if (pInfo->pResBlock->info.capacity > pOperator->resultInfo.capacity) {
    pOperator->resultInfo.capacity = pInfo->pResBlock->info.capacity;
  }
  if (pInfo->currentPhase != SCAN_PHASE_MAIN) {
    pInfo->countState = TABLE_COUNT_STATE_END;
  }
  pInfo->scanTimes = 0;
  *pStarted = true;

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino,
           tstrerror(code));
    pTaskInfo->code = code;
  }
  return code;
}

// GROUP_FIRST and mixed grouping drain phases within each group. Existing
// MAIN_FIRST plans retain their group-within-phase cursor.
static int32_t advanceMainFirstGroupCursor(SOperatorInfo* pOperator) {
  STableScanInfo* pInfo = pOperator->info;
  int32_t numGroups =
      tableListGetOutputGroups(pInfo->base.pTableListInfo);

  pInfo->groupDone = false;
  int32_t code = flushAndCloseTmsReader(
      &pInfo->base, &pInfo->base.dataReader, true);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  if (tableScanInterpMode(pOperator) == INTERP_MODE_GROUP_FIRST ||
      interpUsesOuterGroupCursor(pOperator, &pInfo->base)) {
    // Phase within group: drain every phase, then step to the next group.
    if (pInfo->currentPhase < SCAN_PHASE_PREV) {
      pInfo->currentPhase += 1;
      return TSDB_CODE_SUCCESS;
    }
    pInfo->currentPhase = SCAN_PHASE_MAIN;
    pInfo->currentGroupId += 1;
    if (pInfo->currentGroupId >= numGroups) {
      setOperatorCompleted(pOperator);
    }
    return TSDB_CODE_SUCCESS;
  }

  // Group within phase: drain every group, then step to the next phase.
  pInfo->currentGroupId += 1;
  if (pInfo->currentGroupId < numGroups) {
    return TSDB_CODE_SUCCESS;
  }
  pInfo->currentGroupId = 0;
  if (pInfo->currentPhase == SCAN_PHASE_PREV) {
    setOperatorCompleted(pOperator);
    return TSDB_CODE_SUCCESS;
  }
  pInfo->currentPhase += 1;
  return TSDB_CODE_SUCCESS;
}

// An empty phase is global for the ordinary group-within-phase cursor, so
// advance it without walking every group. The outer cursor cannot use this
// shortcut because it drains phases within each outer group.
static int32_t advanceMainFirstEmptyPhase(SOperatorInfo* pOperator) {
  STableScanInfo* pInfo = pOperator->info;

  pInfo->groupDone = false;
  pInfo->currentGroupId = 0;
  int32_t code = flushAndCloseTmsReader(
      &pInfo->base, &pInfo->base.dataReader, true);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  if (pInfo->currentPhase == SCAN_PHASE_PREV) {
    setOperatorCompleted(pOperator);
    return TSDB_CODE_SUCCESS;
  }
  pInfo->currentPhase += 1;
  return TSDB_CODE_SUCCESS;
}

// groupSort never returns NULL at a phase or group boundary. GROUP_FIRST and
// mixed grouping finish one group before starting the next group's MAIN.
static int32_t mainFirstGroupSeqTableScan(SOperatorInfo* pOperator,
                                          SSDataBlock** ppResBlock) {
  int32_t         code = TSDB_CODE_SUCCESS;
  int32_t         lino = 0;
  STableScanInfo* pInfo = pOperator->info;

  // scanInfo counts outer passes from physical scanSeq, not phase reader
  // directions. MAIN_FIRST owns one outer ASC pass and opens PREV with DESC
  // internally. Repeated or runtime-fed scans cannot share that lifecycle.
  QUERY_CHECK_CONDITION(pInfo->scanInfo.numOfAsc == 1 &&
                            pInfo->scanInfo.numOfDesc == 0 &&
                            !pOperator->dynamicTask,
                        code, lino, _end,
                        TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR);

  if (pInfo->currentGroupId < 0) {
    pInfo->currentGroupId = 0;
  }
  if (tableListGetOutputGroups(pInfo->base.pTableListInfo) <= 0) {
    setOperatorCompleted(pOperator);
  }

  while (pOperator->status != OP_EXEC_DONE) {
    if (isEmptyQueryTimeWindow(currentPhaseWindow(pInfo))) {
      if (tableScanInterpMode(pOperator) == INTERP_MODE_GROUP_FIRST ||
          interpUsesOuterGroupCursor(pOperator, &pInfo->base)) {
        code = advanceMainFirstGroupCursor(pOperator);
      } else {
        code = advanceMainFirstEmptyPhase(pOperator);
      }
      QUERY_CHECK_CODE(code, lino, _end);
      continue;
    }

    if (pInfo->groupDone) {
      code = advanceMainFirstGroupCursor(pOperator);
      QUERY_CHECK_CODE(code, lino, _end);
      continue;
    }

    if (pInfo->base.dataReader == NULL) {
      bool started = false;
      code = startMainFirstGroup(pOperator, &started);
      QUERY_CHECK_CODE(code, lino, _end);
      if (!started) {
        code = advanceMainFirstGroupCursor(pOperator);
        QUERY_CHECK_CODE(code, lino, _end);
      }
      continue;
    }

    SSDataBlock* pResult = NULL;
    code = doGroupedTableScan(pOperator, &pResult);
    QUERY_CHECK_CODE(code, lino, _end);
    if (pResult != NULL) {
      pResult->info.scanPhase = pInfo->currentPhase;
      *ppResBlock = pResult;
      return code;
    }

    code = advanceMainFirstGroupCursor(pOperator);
    QUERY_CHECK_CODE(code, lino, _end);
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino,
           tstrerror(code));
    pOperator->pTaskInfo->code = code;
  }
  return code;
}

static void clearReaderGroupOutput(STableScanInfo* pInfo) {
  taosArrayDestroy(pInfo->pReaderGroups);
  pInfo->pReaderGroups = NULL;
  blockDataDestroy(pInfo->pGroupEndBlock);
  pInfo->pGroupEndBlock = NULL;
  pInfo->readerGroupIndex = 0;
  pInfo->readerSubgroupActive = false;
}

static int32_t compareReaderGroupId(const void* lhs, const void* rhs) {
  uint64_t left = *(const uint64_t*)lhs;
  uint64_t right = *(const uint64_t*)rhs;
  return left < right ? -1 : left > right;
}

int32_t qEnableReaderGroupOutput(qTaskInfo_t task, bool requested, bool* pEnabled) {
  TD_SEAM_RET(qEnableReaderGroupOutput, int32_t (*)(qTaskInfo_t, bool, bool*), (task, requested, pEnabled));
  if (task == NULL || pEnabled == NULL) return TSDB_CODE_INVALID_PARA;
  SExecTaskInfo* pTask = task;
  *pEnabled = false;
  pTask->readerGroupOutput = false;
  SOperatorInfo* pRoot = pTask->pRoot;
  if (pRoot == NULL || pRoot->operatorType != QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN) return TSDB_CODE_SUCCESS;
  STableScanInfo* pInfo = pRoot->info;
  clearReaderGroupOutput(pInfo);
  if (!requested) return TSDB_CODE_SUCCESS;
  SStreamRuntimeInfo*  pRuntime = pTask->pStreamRuntimeInfo;
  STableScanPhysiNode* pNode = (STableScanPhysiNode*)pTask->pSubplan->pNode;
  if (pNode->scan.node.dynamicOp || pRoot->dynamicTask || pInfo->virtualStableScan || pInfo->pBatchColMap ||
      pRoot->pOperatorGetParam || pTask->pOpParam || pInfo->scanMode == TABLE_SCAN__TABLE_ORDER ||
      pNode->scan.node.pLimit || pNode->scan.node.pSlimit || pInfo->needCountEmptyTable ||
      pInfo->base.cond.type == TIMEWINDOW_RANGE_EXTERNAL || pRuntime == NULL || !pRuntime->funcInfo.isMultiGroupCalc ||
      taosArrayGetSize(pRuntime->funcInfo.curGrpRead) == 0 || pInfo->currentGroupId != -1) {
    return TSDB_CODE_SUCCESS;
  }
  STableListInfo* pTables = pInfo->base.pTableListInfo;
  if (pTables == NULL || (taosArrayGetSize(pTables->pTableList) > 0 && pTables->groupOffset == NULL)) {
    return TSDB_CODE_SUCCESS;
  }
  int32_t code = TSDB_CODE_SUCCESS;
  pInfo->pReaderGroups = taosArrayInit(taosArrayGetSize(pRuntime->funcInfo.curGrpRead), sizeof(uint64_t));
  if (pInfo->pReaderGroups == NULL) return terrno;
  for (int32_t i = 0; i < taosArrayGetSize(pRuntime->funcInfo.curGrpRead); ++i) {
    const SSTriggerGroupReadInfo* pRead = taosArrayGet(pRuntime->funcInfo.curGrpRead, i);
    uint64_t                      gid = (uint64_t)pRead->gid;
    if (gid == 0) {
      code = TSDB_CODE_INVALID_PARA;
      goto _error;
    }
    if (taosArrayPush(pInfo->pReaderGroups, &gid) == NULL) {
      code = terrno;
      goto _error;
    }
  }
  taosArraySort(pInfo->pReaderGroups, compareReaderGroupId);
  taosArrayRemoveDuplicate(pInfo->pReaderGroups, compareReaderGroupId, NULL);
  // Every local table must belong to the canonical request, in unsigned order.
  int32_t  group = 0;
  uint64_t previous = 0;
  for (int32_t i = 0; i < taosArrayGetSize(pTables->pTableList); ++i) {
    const STableKeyInfo* pKey = tableListGetInfo(pTables, i);
    while (group < taosArrayGetSize(pInfo->pReaderGroups) &&
           *(uint64_t*)taosArrayGet(pInfo->pReaderGroups, group) < pKey->baseGId)
      ++group;
    if (pKey->baseGId < previous || group == taosArrayGetSize(pInfo->pReaderGroups) ||
        *(uint64_t*)taosArrayGet(pInfo->pReaderGroups, group) != pKey->baseGId) {
      code = TSDB_CODE_INVALID_PARA;
      goto _error;
    }
    previous = pKey->baseGId;
  }
  code = createDataBlock(&pInfo->pGroupEndBlock);
  if (code != TSDB_CODE_SUCCESS) goto _error;
  // A reusable legacy Reader has no group-range contract. Start this batch with a group Reader.
  code = closeTableScanReader(&pInfo->base);
  if (code != TSDB_CODE_SUCCESS) goto _error;
  pTask->readerGroupOutput = true;
  *pEnabled = true;
  return TSDB_CODE_SUCCESS;
_error:
  clearReaderGroupOutput(pInfo);
  return code;
}

static int32_t readerGroupTableScan(SOperatorInfo* pOperator, SSDataBlock** ppRes) {
  STableScanInfo* pInfo = pOperator->info;
  SExecTaskInfo*  pTask = pOperator->pTaskInfo;
  int32_t         code = TSDB_CODE_SUCCESS;
  *ppRes = NULL;
  while (pInfo->readerGroupIndex < taosArrayGetSize(pInfo->pReaderGroups)) {
    uint64_t expected = *(uint64_t*)taosArrayGet(pInfo->pReaderGroups, pInfo->readerGroupIndex);
    if (pInfo->readerSubgroupActive) {
      code = doGroupedTableScan(pOperator, ppRes);
      if (code != TSDB_CODE_SUCCESS || *ppRes != NULL) return code;
      pInfo->readerSubgroupActive = false;
    }
    STableKeyInfo* pList = NULL;
    int32_t        num = 0;
    int32_t        next = pInfo->currentGroupId + 1;
    // Empty multi-group construction can retain a legacy nonzero output-group count.
    if (taosArrayGetSize(pInfo->base.pTableListInfo->pTableList) > 0 &&
        next < tableListGetOutputGroups(pInfo->base.pTableListInfo)) {
      code = tableListGetGroupList(pInfo->base.pTableListInfo, next, &pList, &num);
      if (code != TSDB_CODE_SUCCESS) return code;
      if (num <= 0 || pList->baseGId < expected) return TSDB_CODE_INVALID_PARA;
    }
    if (pList == NULL || pList->baseGId > expected) {
      code = qSetMultiGroupEogBlock(pInfo->pGroupEndBlock, expected);
      if (code != TSDB_CODE_SUCCESS) return code;
      ++pInfo->readerGroupIndex;
      *ppRes = pInfo->pGroupEndBlock;
      return TSDB_CODE_SUCCESS;
    }
    // Advance only after the previous subgroup's complete scan, without fetching next DATA.
    pInfo->currentGroupId = next;
    pOperator->status = OP_OPENED;
    resetLimitInfoForNextGroup(&pInfo->base.limitInfo);
    pInfo->scanTimes = 0;
    pInfo->base.cond.order = pInfo->scanInfo.numOfAsc > 0 ? TSDB_ORDER_ASC : TSDB_ORDER_DESC;
    pInfo->base.scanFlag = pInfo->scanInfo.numOfAsc > 1 ? PRE_SCAN : MAIN_SCAN;
    bool opened = false;
    taosRLockLatch(&pTask->lock);
    code = initNextGroupScan(pInfo, &pList, &num);
    if (code == TSDB_CODE_SUCCESS) {
      const STableScanRange* ranges = NULL;
      code = qGetReaderTableRangeView(pTask, pInfo->tableStartIndex, num, &ranges);
      if (code == TSDB_CODE_SUCCESS && pInfo->base.dataReader == NULL) {
        code = pInfo->base.readerAPI.tsdReaderOpenGroup(pInfo->base.readHandle.vnode, &pInfo->base.cond, ranges, num,
                                                        pInfo->pResBlock, (void**)&pInfo->base.dataReader,
                                                        GET_TASKID(pTask), &pInfo->pIgnoreTables);
        if (code == TSDB_CODE_SUCCESS) {
          opened = true;
          bindFreshReaderStats(&pInfo->base);
        }
      } else if (code == TSDB_CODE_SUCCESS) {
        code = pInfo->base.readerAPI.tsdReaderActivateGroup(pInfo->base.dataReader, ranges, num);
      }
    }
    taosRUnLockLatch(&pTask->lock);
    if (code != TSDB_CODE_SUCCESS) return code;
    if (opened && pInfo->filesetDelimited) pTask->storageAPI.tsdReader.tsdSetFilesetDelimited(pInfo->base.dataReader);
    pInfo->readerSubgroupActive = true;
  }
  setOperatorCompleted(pOperator);
  return code;
}

enum {
  STREAM_SCAN_BATCH_TABLES = 128,
  STREAM_SCAN_BATCH_BLOCKS = 1024,
  STREAM_SCAN_BATCH_BYTES = 8 * 1024 * 1024,
};

typedef struct {
  SSDataBlock* block;
  int32_t      tableIndex;
  int32_t      sequence;
} SStreamScanBatchBlock;

static void destroyStreamScanBatchBlock(void* value) {
  blockDataDestroy(((SStreamScanBatchBlock*)value)->block);
}

static void clearStreamScanBatch(STableScanInfo* info) {
  taosArrayClearEx(info->pStreamScanBatch, destroyStreamScanBatchBlock);
  info->streamScanBatchIndex = 0;
  info->streamScanBatchCollecting = false;
}

static void destroyStreamScanBatch(STableScanInfo* info) {
  taosArrayDestroyEx(info->pStreamScanBatch, destroyStreamScanBatchBlock);
  info->pStreamScanBatch = NULL;
  info->streamScanBatchIndex = 0;
  info->streamScanBatchCollecting = false;
}

static int32_t compareStreamScanBatchBlocks(const void* left, const void* right) {
  const SStreamScanBatchBlock* first = left;
  const SStreamScanBatchBlock* second = right;
  return first->tableIndex == second->tableIndex ? first->sequence - second->sequence
                                                : (first->tableIndex < second->tableIndex ? -1 : 1);
}

static bool canBatchStreamTableScan(const SOperatorInfo* op) {
  const STableScanInfo* info = op->info;
  const SExecTaskInfo* task = op->pTaskInfo;
  const STableScanPhysiNode* node = op->pPhyNode;
  const SStreamRuntimeFuncInfo* runtime = task->pStreamRuntimeInfo == NULL ? NULL : GET_STM_RTINFO(task);
  if (task->execModel != OPTR_EXEC_MODEL_STREAM || task->pRoot != op ||
      optrTransfersResult(task->pRoot) || node == NULL || !node->scan.useTriggerTableList || op->dynamicTask ||
      node->scan.node.dynamicOp || node->scan.node.pLimit || node->scan.node.pSlimit || info->virtualStableScan ||
      info->fastInterval || info->filesetDelimited || info->needCountEmptyTable || info->intervalLimit > 0 ||
      info->pAlignStage != NULL || info->base.remoteFilter != NULL || info->base.cond.type != TIMEWINDOW_RANGE_CONTAINED ||
      info->base.cond.order != TSDB_ORDER_ASC || info->scanInfo.numOfAsc != 1 || info->scanInfo.numOfDesc != 0 ||
      info->sample.sampleRatio != 1 || info->base.dataBlockLoadFlag != FUNC_DATA_REQUIRED_DATA_LOAD ||
      runtime == NULL || !runtime->isMultiGroupCalc || taosArrayGetSize(runtime->curGrpRead) < 2) {
    return false;
  }
  const SSTriggerGroupReadInfo* first = taosArrayGet(runtime->curGrpRead, 0);
  for (int32_t index = 1; index < taosArrayGetSize(runtime->curGrpRead); ++index) {
    const SSTriggerGroupReadInfo* group = taosArrayGet(runtime->curGrpRead, index);
    if (group->firstParam.wstart != first->firstParam.wstart || group->firstParam.wend != first->firstParam.wend ||
        group->lastParam.wstart != first->lastParam.wstart || group->lastParam.wend != first->lastParam.wend) {
      return false;
    }
  }
  return true;
}

static int32_t collectStreamScanBatch(SOperatorInfo* op, int32_t first, int32_t count) {
  STableScanInfo* info = op->info;
  STableListInfo* tables = info->base.pTableListInfo;
  STableKeyInfo* keys = tableListGetInfo(tables, first);
  bool opened = false;
  if (info->pStreamScanBatch == NULL) {
    info->pStreamScanBatch = taosArrayInit(count, sizeof(SStreamScanBatchBlock));
    if (info->pStreamScanBatch == NULL) return terrno;
  }
  TAOS_CHECK_RETURN(openOrRebindTableReader(&info->base, keys, count, info->pResBlock, GET_TASKID(op->pTaskInfo),
                                          &info->pIgnoreTables, &opened));
  taosHashClear(info->pIgnoreTables);
  info->streamScanBatchCollecting = true;
  size_t bytes = 0;
  for (;;) {
    SSDataBlock* block = NULL;
    TAOS_CHECK_RETURN(doTableScanImplNext(op, &block));
    if (block == NULL) break;
    int32_t* index = taosHashGet(tables->map, &block->info.id.uid, sizeof(block->info.id.uid));
    if (index == NULL || *index < first || *index >= first + count) return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    int32_t sequence = taosArrayGetSize(info->pStreamScanBatch);
    if (sequence >= STREAM_SCAN_BATCH_BLOCKS || blockDataGetSize(block) > STREAM_SCAN_BATCH_BYTES - bytes) {
      qDebug("%s stream table scan batch exceeded buffer limit, first:%d, tables:%d",
             GET_TASKID(op->pTaskInfo), first, count);
      info->streamScanBatchDisabled = true;
      clearStreamScanBatch(info);
      return TSDB_CODE_SUCCESS;
    }
    SStreamScanBatchBlock entry = {.tableIndex = *index, .sequence = sequence};
    TAOS_CHECK_RETURN(createOneDataBlock(block, true, &entry.block));
    size_t memory = blockDataGetMemorySize(entry.block);
    if (memory > STREAM_SCAN_BATCH_BYTES - bytes) {
      blockDataDestroy(entry.block);
      qDebug("%s stream table scan batch exceeded memory limit, first:%d, tables:%d",
             GET_TASKID(op->pTaskInfo), first, count);
      info->streamScanBatchDisabled = true;
      clearStreamScanBatch(info);
      return TSDB_CODE_SUCCESS;
    }
    if (taosArrayPush(info->pStreamScanBatch, &entry) == NULL) {
      blockDataDestroy(entry.block);
      return terrno;
    }
    bytes += memory;
  }
  info->streamScanBatchCollecting = false;
  taosArraySort(info->pStreamScanBatch, compareStreamScanBatchBlocks);
  qDebug("%s stream table scan batch read tables:%d, blocks:%d, bytes:%" PRIzu, GET_TASKID(op->pTaskInfo), count,
         (int32_t)taosArrayGetSize(info->pStreamScanBatch), bytes);
  return TSDB_CODE_SUCCESS;
}

static int32_t nextStreamScanBatch(SOperatorInfo* op, SSDataBlock** result, bool* handled) {
  STableScanInfo* info = op->info;
  *handled = false;
  *result = NULL;
  if (info->streamScanBatchDisabled || (info->currentGroupId >= 0 && info->pStreamScanBatch == NULL)) {
    return TSDB_CODE_SUCCESS;
  }
  if (info->pStreamScanBatch == NULL && !canBatchStreamTableScan(op)) {
    info->streamScanBatchDisabled = true;
    const SStreamRuntimeFuncInfo* runtime =
        op->pTaskInfo->pStreamRuntimeInfo == NULL ? NULL : GET_STM_RTINFO(op->pTaskInfo);
    if (runtime != NULL && runtime->isMultiGroupCalc && taosArrayGetSize(runtime->curGrpRead) > 1) {
      const STableScanPhysiNode* node = op->pPhyNode;
      qDebug("%s stream table scan batch ineligible, triggerTables:%d, dynamic:%d, order:%d, loadFlag:%d, groups:%d",
             GET_TASKID(op->pTaskInfo), node != NULL && node->scan.useTriggerTableList, op->dynamicTask,
             info->base.cond.order, info->base.dataBlockLoadFlag, (int32_t)taosArrayGetSize(runtime->curGrpRead));
    }
    return TSDB_CODE_SUCCESS;
  }
  // The batch path drives every group itself. Keep the per-group empty-table counter inactive so
  // a mid-scan fallback to the sequential path does not emit a blank block for an earlier group.
  info->countState = TABLE_COUNT_STATE_END;
  STableListInfo* tables = info->base.pTableListInfo;
  int32_t groups = tableListGetOutputGroups(tables);
  while (info->streamScanBatchIndex >= taosArrayGetSize(info->pStreamScanBatch)) {
    clearStreamScanBatch(info);
    int32_t firstGroup = info->currentGroupId + 1;
    if (firstGroup >= groups) {
      setOperatorCompleted(op);
      *handled = true;
      return TSDB_CODE_SUCCESS;
    }
    int32_t total = taosArrayGetSize(tables->pTableList);
    if (tables->groupOffset == NULL || groups != total || taosHashGetSize(tables->map) != total ||
        groups - firstGroup < 2) {
      info->streamScanBatchDisabled = true;
      return TSDB_CODE_SUCCESS;
    }
    int32_t count = TMIN(groups - firstGroup, STREAM_SCAN_BATCH_TABLES);
    TAOS_CHECK_RETURN(collectStreamScanBatch(op, firstGroup, count));
    if (info->streamScanBatchDisabled) return TSDB_CODE_SUCCESS;
    info->currentGroupId += count;
    info->scanTimes = 1;
  }
  SStreamScanBatchBlock* entry = taosArrayGet(info->pStreamScanBatch, info->streamScanBatchIndex++);
  *result = entry->block;
  *handled = true;
  return TSDB_CODE_SUCCESS;
}

static int32_t groupSeqTableScan(SOperatorInfo* pOperator, SSDataBlock** pResBlock) {
  int32_t         code = TSDB_CODE_SUCCESS;
  int32_t         lino = 0;
  STableScanInfo* pInfo = pOperator->info;
  SExecTaskInfo*  pTaskInfo = pOperator->pTaskInfo;
  SStorageAPI*    pAPI = &pTaskInfo->storageAPI;
  int32_t         num = 0;
  STableKeyInfo*  pList = NULL;
  SSDataBlock*    pResult = NULL;
  const char*     idStr = GET_TASKID(pTaskInfo);

  QRY_PARAM_CHECK(pResBlock);

  if (isMainFirstGroupSort(pInfo)) {
    return mainFirstGroupSeqTableScan(pOperator, pResBlock);
  }

  bool batchHandled = false;
  code = nextStreamScanBatch(pOperator, pResBlock, &batchHandled);
  QUERY_CHECK_CODE(code, lino, _end);
  if (batchHandled) return TSDB_CODE_SUCCESS;

  if (pInfo->currentGroupId == -1) {
    if ((++pInfo->currentGroupId) >= tableListGetOutputGroups(pInfo->base.pTableListInfo)) {
      setOperatorCompleted(pOperator);
      return code;
    }

    bool opened = false;
    taosRLockLatch(&pTaskInfo->lock);
    code = initNextGroupScan(pInfo, &pList, &num);
    if (code == TSDB_CODE_SUCCESS) {
      code = openOrRebindTableReader(&pInfo->base, pList, num, pInfo->pResBlock, GET_TASKID(pTaskInfo),
                                     &pInfo->pIgnoreTables, &opened);
    }
    taosRUnLockLatch(&pTaskInfo->lock);
    QUERY_CHECK_CODE(code, lino, _end);

    if (opened && num == 1 && !pOperator->dynamicTask && !pInfo->virtualStableScan) {
      attachHistoryScanBlock(pInfo, pTaskInfo);
    }
    if (opened && pInfo->filesetDelimited) {
      pAPI->tsdReader.tsdSetFilesetDelimited(pInfo->base.dataReader);
    }

    if (pInfo->pResBlock->info.capacity > pOperator->resultInfo.capacity) {
      pOperator->resultInfo.capacity = pInfo->pResBlock->info.capacity;
    }
  }

  code = doGroupedTableScan(pOperator, &pResult);
  QUERY_CHECK_CODE(code, lino, _end);

  if (pResult != NULL) {
    if (pOperator->dynamicTask) {
      pResult->info.id.groupId = pResult->info.id.uid;
    }

    *pResBlock = pResult;
    return code;
  }

  while (true) {
    code = startNextGroupScan(pOperator, &pResult);
    QUERY_CHECK_CODE(code, lino, _end);

    if (pResult || pOperator->status == OP_EXEC_DONE) {
      *pResBlock = pResult;
      return code;
    }
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s %s failed at line %d since %s", idStr, __func__, lino, tstrerror(code));
    pTaskInfo->code = code;
  }

  return code;
}

static int32_t doStbJoinDynamicTableScanNext(SOperatorInfo* pOperator, SSDataBlock** ppRes) {
  int32_t                  code = TSDB_CODE_SUCCESS;
  int32_t                  lino = 0;
  STableScanInfo*          pInfo = pOperator->info;
  SExecTaskInfo*           pTaskInfo = pOperator->pTaskInfo;
  SStorageAPI*             pAPI = &pTaskInfo->storageAPI;
  STableScanOperatorParam* pParam = (STableScanOperatorParam*)pOperator->pOperatorGetParam->value;

  code = createTableListInfoFromParam(pOperator);
  freeOperatorParam(pOperator->pOperatorGetParam, OP_GET_PARAM);
  pOperator->pOperatorGetParam = NULL;
  QUERY_CHECK_CODE(code, lino, _end);

  if (pOperator->status == OP_EXEC_DONE) {
    pInfo->currentGroupId = -1;
    pOperator->status = OP_OPENED;
    SSDataBlock* result = NULL;

    while (true) {
      code = startNextGroupScan(pOperator, &result);
      QUERY_CHECK_CODE(code, lino, _end);

      if (result || pOperator->status == OP_EXEC_DONE) {
        (*ppRes) = result;
        return code;
      }
    }
  }
_end:
  if (code) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t blockSetVstbSlotId(const SSDataBlock* pSrcBlock, SArray* pColMap) {
  int32_t      code = TSDB_CODE_SUCCESS;
  int32_t      lino = 0;
  bool         found = false;

  QUERY_CHECK_NULL(pSrcBlock, code, lino, _return, TSDB_CODE_INVALID_PARA);
  QUERY_CHECK_NULL(pColMap, code, lino, _return, TSDB_CODE_INVALID_PARA);

  // The dynamic reader block is created from the same sorted, deduplicated
  // mapping array.  After a read, SColumnInfo's colId/slotId union may contain
  // the reader output position rather than the physical column id, so matching
  // that value as a colId can collide with another physical column.  Convert
  // the reader schema to virtual slots by the authoritative positional map.
  if (taosArrayGetSize(pSrcBlock->pDataBlock) == taosArrayGetSize(pColMap)) {
    for (int32_t i = 0; i < taosArrayGetSize(pColMap); ++i) {
      SColumnInfoData*  pSrcCol = taosArrayGet(pSrcBlock->pDataBlock, i);
      SColIdSlotIdPair* pColPair = taosArrayGet(pColMap, i);
      QUERY_CHECK_NULL(pSrcCol, code, lino, _return, terrno);
      QUERY_CHECK_NULL(pColPair, code, lino, _return, terrno);
      pSrcCol->info.slotId = (int16_t)pColPair->vtbSlotId;
    }
    return code;
  }

  for (int32_t i = 0; i < taosArrayGetSize(pSrcBlock->pDataBlock); i++) {
    SColumnInfoData* pSrcCol = taosArrayGet(pSrcBlock->pDataBlock, i);
    QUERY_CHECK_NULL(pSrcCol, code, lino, _return, terrno);
    found = false;
    for (int32_t j = 0; j < taosArrayGetSize(pColMap); j++) {
      SColIdSlotIdPair* pColPair = taosArrayGet(pColMap, j);
      QUERY_CHECK_NULL(pColPair, code, lino, _return, terrno);
      if (pSrcCol->info.colId == pColPair->orgColId) {
        pSrcCol->info.slotId = (int16_t)pColPair->vtbSlotId;
        found = true;
        break;
      }
    }
    if (!found) {
      if (pSrcCol->info.type == TSDB_DATA_TYPE_TIMESTAMP) {
        for (int32_t j = 0; j < taosArrayGetSize(pColMap); ++j) {
          SColIdSlotIdPair* pColPair = taosArrayGet(pColMap, j);
          if (pColPair != NULL && pColPair->orgColId == PRIMARYKEY_TIMESTAMP_COL_ID) {
            pSrcCol->info.colId = pColPair->orgColId;
            pSrcCol->info.slotId = (int16_t)pColPair->vtbSlotId;
            found = true;
            break;
          }
        }
      }
      if (!found && pSrcCol->info.colId == PRIMARYKEY_TIMESTAMP_COL_ID) {
        pSrcCol->info.slotId = -1;
      } else if (!found) {
        qError("cannot find vstb slotId for org colId:%d (pColMap size:%d)", pSrcCol->info.colId,
               (int32_t)taosArrayGetSize(pColMap));
        code = TSDB_CODE_QRY_VSTB_SLOTID_NOT_FOUND;
      }
    }
  }

  return code;
_return:
  uError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  return code;
}

static int32_t validateVstbDirectBlockSchema(const SSDataBlock* pBlock, const SSDataBlock* pTemplate) {
  if (pBlock == NULL || pTemplate == NULL || pBlock->pDataBlock == NULL || pTemplate->pDataBlock == NULL) {
    return TSDB_CODE_INVALID_MSG;
  }

  size_t numOfCols = taosArrayGetSize(pTemplate->pDataBlock);
  if (taosArrayGetSize(pBlock->pDataBlock) != numOfCols) return TSDB_CODE_INVALID_MSG;

  for (size_t i = 0; i < numOfCols; ++i) {
    const SColumnInfoData* pSrc = taosArrayGet(pBlock->pDataBlock, i);
    const SColumnInfoData* pDst = taosArrayGet(pTemplate->pDataBlock, i);
    if (pSrc == NULL || pDst == NULL || pSrc->info.slotId != pDst->info.slotId ||
        pSrc->info.type != pDst->info.type ||
        (!IS_VAR_DATA_TYPE(pDst->info.type) && pSrc->info.bytes != pDst->info.bytes) ||
        (IS_DECIMAL_TYPE(pDst->info.type) &&
         (pSrc->info.precision != pDst->info.precision || pSrc->info.scale != pDst->info.scale))) {
      return TSDB_CODE_INVALID_MSG;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t createVstbSchemaSlotMap(const SSDataBlock* pTemplate, SSHashObj** ppSlots) {
  if (pTemplate == NULL || pTemplate->pDataBlock == NULL || ppSlots == NULL) return TSDB_CODE_INVALID_MSG;

  size_t dstCols = taosArrayGetSize(pTemplate->pDataBlock);
  if (dstCols == 0 || dstCols > TSDB_MAX_COLUMNS) return TSDB_CODE_INVALID_MSG;
  SSHashObj* pSlots = tSimpleHashInit(dstCols, taosGetDefaultHashFunction(TSDB_DATA_TYPE_SMALLINT));
  if (pSlots == NULL) return terrno;

  for (size_t i = 0; i < dstCols; ++i) {
    const SColumnInfoData* pCol = taosArrayGet(pTemplate->pDataBlock, i);
    if (pCol == NULL || pCol->info.slotId < 0 ||
        tSimpleHashGet(pSlots, &pCol->info.slotId, sizeof(pCol->info.slotId)) != NULL) {
      tSimpleHashCleanup(pSlots);
      return TSDB_CODE_INVALID_MSG;
    }
    int32_t index = (int32_t)i;
    int32_t code = tSimpleHashPut(pSlots, &pCol->info.slotId, sizeof(pCol->info.slotId), &index, sizeof(index));
    if (code != TSDB_CODE_SUCCESS) {
      tSimpleHashCleanup(pSlots);
      return code;
    }
  }

  *ppSlots = pSlots;
  return TSDB_CODE_SUCCESS;
}

static int32_t validateVstbMappedBlockSchema(const SSDataBlock* pBlock, const SSDataBlock* pTemplate,
                                             SSHashObj* pSlots, bool* pDirect) {
  if (pBlock == NULL || pTemplate == NULL || pSlots == NULL || pBlock->pDataBlock == NULL ||
      pTemplate->pDataBlock == NULL || pDirect == NULL) {
    return TSDB_CODE_INVALID_MSG;
  }

  size_t srcCols = taosArrayGetSize(pBlock->pDataBlock);
  size_t dstCols = taosArrayGetSize(pTemplate->pDataBlock);
  if (dstCols > TSDB_MAX_COLUMNS) return TSDB_CODE_INVALID_MSG;
  *pDirect = srcCols == dstCols;
  uint8_t seen[(TSDB_MAX_COLUMNS + 7) / 8] = {0};
  size_t mappedCols = 0;
  bool ignoredTimestamp = false;

  for (size_t i = 0; i < srcCols; ++i) {
    const SColumnInfoData* pSrc = taosArrayGet(pBlock->pDataBlock, i);
    if (pSrc == NULL) return TSDB_CODE_INVALID_MSG;
    if (pSrc->info.slotId == -1 && pSrc->info.type == TSDB_DATA_TYPE_TIMESTAMP) {
      if (ignoredTimestamp) return TSDB_CODE_INVALID_MSG;
      ignoredTimestamp = true;
      *pDirect = false;
      continue;
    }

    if (++mappedCols > dstCols) return TSDB_CODE_INVALID_MSG;
    int32_t* pIndex = tSimpleHashGet(pSlots, &pSrc->info.slotId, sizeof(pSrc->info.slotId));
    if (pIndex == NULL || *pIndex < 0 || (size_t)*pIndex >= dstCols) return TSDB_CODE_INVALID_MSG;
    uint8_t mask = (uint8_t)(1U << (*pIndex & 7));
    if (seen[*pIndex >> 3] & mask) return TSDB_CODE_INVALID_MSG;
    seen[*pIndex >> 3] |= mask;
    if ((size_t)*pIndex != i) *pDirect = false;

    const SColumnInfoData* pDst = taosArrayGet(pTemplate->pDataBlock, *pIndex);
    if (pDst == NULL || pSrc->info.type != pDst->info.type ||
        (!IS_VAR_DATA_TYPE(pDst->info.type) && pSrc->info.bytes != pDst->info.bytes) ||
        (IS_DECIMAL_TYPE(pDst->info.type) &&
         (pSrc->info.precision != pDst->info.precision || pSrc->info.scale != pDst->info.scale))) {
      return TSDB_CODE_INVALID_MSG;
    }
  }
  return TSDB_CODE_SUCCESS;
}

#if defined(BUILD_TEST)
int32_t scanTestValidateVstbDirectBlockSchema(const SSDataBlock* pBlock, const SSDataBlock* pTemplate) {
  return validateVstbDirectBlockSchema(pBlock, pTemplate);
}

int32_t scanTestValidateVstbMappedBlockSchema(const SSDataBlock* pBlock, const SSDataBlock* pTemplate) {
  SSHashObj* pSlots = NULL;
  int32_t code = createVstbSchemaSlotMap(pTemplate, &pSlots);
  bool direct = false;
  if (code == TSDB_CODE_SUCCESS) code = validateVstbMappedBlockSchema(pBlock, pTemplate, pSlots, &direct);
  tSimpleHashCleanup(pSlots);
  return code;
}
#endif

static int32_t doVstbSingleDynamicTableScanNext(SOperatorInfo* pOperator, SSDataBlock** ppRes) {
  int32_t                  code = TSDB_CODE_SUCCESS;
  int32_t                  lino = 0;
  STableScanInfo*          pInfo = pOperator->info;
  SExecTaskInfo*           pTaskInfo = pOperator->pTaskInfo;
  SStorageAPI*             pAPI = &pTaskInfo->storageAPI;
  SSDataBlock* result = NULL;
  QRY_PARAM_CHECK(ppRes);
  if (pOperator->pOperatorGetParam) {
    code = createVTableScanInfoFromParam(pOperator);
    freeOperatorParam(pOperator->pOperatorGetParam, OP_GET_PARAM);
    pOperator->pOperatorGetParam = NULL;
    QUERY_CHECK_CODE(code, lino, _end);
  }
  STableKeyInfo* key = taosArrayGet(pInfo->base.pTableListInfo->pTableList, 0);
  QUERY_CHECK_NULL(key, code, lino, _end, TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR);
  const void* stateKey = pInfo->activeAlignSource[0] ? (const void*)pInfo->activeAlignSource : (const void*)&key->uid;
  size_t      keySize = pInfo->activeAlignSource[0] ? strlen(pInfo->activeAlignSource) + 1 : sizeof(key->uid);
  SAlignSourceState* state = taosHashGet(pInfo->pVtbAlignSeedStates, stateKey, keySize);
  const STimeWindow* window = state ? &state->window : &pInfo->base.cond.twindows;
  if ((state && state->phase == ALIGN_SEED_DONE) ||
      (pInfo->base.cond.type == TIMEWINDOW_RANGE_CONTAINED && isEmptyQueryTimeWindow(window))) {
    *ppRes = NULL;
    return state ? taosHashRemove(pInfo->pVtbAlignSeedStates, stateKey, keySize) : TSDB_CODE_SUCCESS;
  }
  if (state && state->phase == ALIGN_BEFORE_SEED) {
    code = readVirtualAlignSeed(pOperator, *key, state->window, true, &result);
    QUERY_CHECK_CODE(code, lino, _end);
    code = finishVirtualAlignSeed(pOperator, state, key->uid, result != NULL);
    QUERY_CHECK_CODE(code, lino, _end);
    if (result) goto publish;
  }
  if (state && state->phase == ALIGN_MAIN_PENDING) {
    code = openPendingAlignReader(pOperator, state, key->uid);
    QUERY_CHECK_CODE(code, lino, _end);
  }
  // A dynamic parameter may reuse a cached reader with a different result block.
  code = pAPI->tsdReader.tsdReaderSetDatablock(pInfo->base.dataReader, pInfo->pResBlock);
  QUERY_CHECK_CODE(code, lino, _end);

  if (pInfo->base.limitInfo.limit.limit >= 0 &&
      pInfo->base.limitInfo.numOfOutputRows >= pInfo->base.limitInfo.limit.limit) {
    setOperatorCompleted(pOperator);
  } else if (pInfo->newReader || (state && state->startMainGroup)) {
    pInfo->newReader = false;
    if (state) state->startMainGroup = false;
    code = startNextGroupScan(pOperator, &result);
    QUERY_CHECK_CODE(code, lino, _end);
  } else {
    code = doGroupedTableScan(pOperator, &result);
    QUERY_CHECK_CODE(code, lino, _end);
  }

  if (result && state) {
    // A later request may replace the source buffer or switch to another cached reader.
    code = pAPI->tsdReader.tsdReaderSetDatablock(pInfo->base.dataReader, NULL);
    QUERY_CHECK_CODE(code, lino, _end);
  }
  if (!result) {
    STableKeyInfo *keyInfo = taosArrayGet(pInfo->base.pTableListInfo->pTableList, 0);
    QUERY_CHECK_NULL(keyInfo, code, lino, _end, terrno)

    void** reader = taosHashGet(pInfo->readerCache, &keyInfo->uid, sizeof(uint64_t));
    if (reader) {
      if (*reader == pInfo->base.dataReader) {
        code = pAPI->tsdReader.tsdReaderSetDatablock(pInfo->base.dataReader, NULL);
        QUERY_CHECK_CODE(code, lino, _end);
        code = closeTableScanReader(&pInfo->base);
        QUERY_CHECK_CODE(code, lino, _end);
      } else if (pAPI->tsdReader.tsdReaderClose) {
        pAPI->tsdReader.tsdReaderClose(*reader);
      }
    }

    code = taosHashRemove(pInfo->readerCache, &keyInfo->uid, sizeof(uint64_t));
    QUERY_CHECK_CODE(code, lino, _end);
    removeVtableReaderState(pInfo, keyInfo->uid);
    if (state) {
      state->phase = ALIGN_SEED_DONE;
      code = readVirtualAlignSeed(pOperator, *key, state->window, false, &result);
      QUERY_CHECK_CODE(code, lino, _end);
      if (result) pOperator->status = OP_OPENED;
      else {
        code = taosHashRemove(pInfo->pVtbAlignSeedStates, stateKey, keySize);
        QUERY_CHECK_CODE(code, lino, _end);
      }
    }
    blockDataDestroy(pInfo->pResBlock);
    pInfo->pResBlock = NULL;
  }
publish:
  *ppRes = NULL;
  if (result) {
    SSDataBlock* res = NULL;
    pInfo->lastTimeWindow.skey = result->info.window.skey;
    pInfo->lastTimeWindow.ekey = result->info.window.ekey;

    code = blockSetVstbSlotId(result, pInfo->pBlockColMap);
    QUERY_CHECK_CODE(code, lino, _end);

    // A dynamic source may provide only a sparse subset of the virtual columns.
    // Rebuild when slots are missing or out of order so Exchange and VirtualScan
    // see the template schema; unmapped slots stay NULL.  This also covers the
    // existing VStableAgg tag-pseudo-column case.
    bool direct = false;
    code = validateVstbMappedBlockSchema(result, pInfo->pOrgBlock, pInfo->pVstbSchemaSlots, &direct);
    QUERY_CHECK_CODE(code, lino, _end);
    if (!direct) {
      blockDataDestroy(pInfo->pVstbOutputBlock);
      pInfo->pVstbOutputBlock = NULL;
      code = createOneDataBlockWithTwoBlock(result, pInfo->pOrgBlock, pInfo->pBlockColMap, &res);
      QUERY_CHECK_CODE(code, lino, _end);

      pInfo->pVstbOutputBlock = res;
      if (pInfo->cachedTagList && taosArrayGetSize(pInfo->cachedTagList) > 0) {
        code = setTagValFromTagList(pOperator, res);
        QUERY_CHECK_CODE(code, lino, _end);
      }

      (*ppRes) = res;
    } else {
      if (pInfo->cachedTagList) {
        code = setTagValFromTagList(pOperator, result);
        QUERY_CHECK_CODE(code, lino, _end);
      }
      (*ppRes) = result;
    }
  }

_end:
  if (code) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t setTagValFromTagList(SOperatorInfo* pOperator, SSDataBlock* pRes) {
  int32_t                  code = TSDB_CODE_SUCCESS;
  int32_t                  lino = 0;
  STableScanInfo*          pInfo = pOperator->info;
  int32_t                  index = 0;
  char*                    tagVal = NULL;

  // Positional matching: ordinary dynamic scans place tag pseudo columns in
  // the last N slots. VStableAgg appends _tbuid after those slots.
  int32_t totalCols = taosArrayGetSize(pRes->pDataBlock);
  int32_t tagCols = taosArrayGetSize(pInfo->cachedTagList);
  int32_t trailingCols = 0;
  for (int32_t i = 0; i < pInfo->base.pseudoSup.numOfExprs; ++i) {
    SExprInfo* pExpr = &pInfo->base.pseudoSup.pExprInfo[i];
    if (FUNCTION_TYPE_TBUID == pExpr->pExpr->_function.functionType &&
        totalCols - 1 == pExpr->base.resSchema.slotId) {
      trailingCols = 1;
      break;
    }
  }
  if (totalCols < tagCols + trailingCols) {
    qError("%s %s found data block columns %d smaller than cached tag columns %d", GET_TASKID(pOperator->pTaskInfo),
           __func__, totalCols, tagCols);
  }
  QUERY_CHECK_CONDITION(totalCols >= tagCols + trailingCols, code, lino, _return, TSDB_CODE_INVALID_PARA);
  int32_t firstTagSlot = totalCols - tagCols - trailingCols;
  for (int32_t i = firstTagSlot; i < firstTagSlot + tagCols; i++) {
    SColumnInfoData* pTagCol = taosArrayGet(pRes->pDataBlock, i);
    STagVal*         pTagVal = taosArrayGet(pInfo->cachedTagList, index);

    QUERY_CHECK_NULL(pTagVal, code, lino, _return, terrno);
    QUERY_CHECK_NULL(pTagCol, code, lino, _return, terrno);

    for (int32_t j = 0; j < pRes->info.rows; j++) {
      if (IS_VAR_DATA_TYPE(pTagVal->type)) {
        if (pTagVal->pData == NULL) {
          colDataSetNULL(pTagCol, j);
          continue;
        }
        // Build VARSTR once, then set for all rows
        if (tagVal == NULL) {
          tagVal = taosMemoryMalloc(pTagVal->nData + VARSTR_HEADER_SIZE + 1);
          QUERY_CHECK_NULL(tagVal, code, lino, _return, terrno);
          varDataSetLen(tagVal, pTagVal->nData);
          memcpy(tagVal + VARSTR_HEADER_SIZE, pTagVal->pData, pTagVal->nData);
        }
        code = colDataSetVal(pTagCol, j, tagVal, false);
        QUERY_CHECK_CODE(code, lino, _return);
      } else {
        if (pTagVal->nData == -1) {
          colDataSetNULL(pTagCol, j);
          continue;
        }
        code = colDataSetVal(pTagCol, j, (const char*)&pTagVal->i64, false);
        QUERY_CHECK_CODE(code, lino, _return);
      }
    }
    taosMemoryFreeClear(tagVal);
    index++;
  }
  return code;
_return:
  qError("%s %s failed at line %d since %s", GET_TASKID(pOperator->pTaskInfo), __func__, lino, tstrerror(code));
  taosMemoryFreeClear(tagVal);
  return code;
}

static void clearCachedTagList(STableScanInfo* pInfo) {
  if (pInfo->cachedTagList) {
    for (int32_t i = 0; i < taosArrayGetSize(pInfo->cachedTagList); i++) {
      STagVal* pTagVal = (STagVal*)taosArrayGet(pInfo->cachedTagList, i);
      if (IS_VAR_DATA_TYPE(pTagVal->type)) {
        taosMemoryFreeClear(pTagVal->pData);
      }
    }
    taosArrayDestroy(pInfo->cachedTagList);
    pInfo->cachedTagList = NULL;
  }
}

// A cross-precision batch virtual-stable scan converts every physical row to
// the virtual-table timestamp precision before partial aggregation or window
// calculation. When the source precision is finer, several physical rows can
// map to one virtual row. Aggregating or windowing those raw rows would
// double-count COUNT/SUM and keep an overwritten value for LAST. Merge adjacent
// equal converted timestamps before the block leaves the scan.
static bool vtableAggNeedsVtickMerge(const STableScanInfo* pInfo) {
  if (NULL == pInfo || !pInfo->virtualStableScan) {
    return false;
  }
  return pInfo->srcPrecision <= TSDB_TIME_PRECISION_NANO &&
         pInfo->outputTsPrecision <= TSDB_TIME_PRECISION_NANO &&
         pInfo->srcPrecision > pInfo->outputTsPrecision;
}

static int32_t vtickPrimaryTsSlot(const SSDataBlock* pBlock) {
  int32_t numOfCols = (int32_t)taosArrayGetSize(pBlock->pDataBlock);
  if (numOfCols > 0) {
    const SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, 0);
    if (pCol != NULL && pCol->info.type == TSDB_DATA_TYPE_TIMESTAMP) {
      return 0;
    }
  }
  for (int32_t i = 0; i < numOfCols; ++i) {
    const SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, i);
    if (pCol != NULL && pCol->info.type == TSDB_DATA_TYPE_TIMESTAMP &&
        pCol->info.colId == PRIMARYKEY_TIMESTAMP_COL_ID) {
      return i;
    }
  }
  return -1;
}

static bool vtickBlocksHaveSameSchema(const SSDataBlock* pLeft, const SSDataBlock* pRight) {
  if (NULL == pLeft || NULL == pRight ||
      taosArrayGetSize(pLeft->pDataBlock) != taosArrayGetSize(pRight->pDataBlock)) {
    return false;
  }
  for (int32_t i = 0; i < taosArrayGetSize(pLeft->pDataBlock); ++i) {
    const SColumnInfoData* a = taosArrayGet(pLeft->pDataBlock, i);
    const SColumnInfoData* b = taosArrayGet(pRight->pDataBlock, i);
    if (NULL == a || NULL == b || a->info.type != b->info.type ||
        a->info.bytes != b->info.bytes || a->info.precision != b->info.precision ||
        a->info.scale != b->info.scale) {
      return false;
    }
  }
  return true;
}

// Write one merged virtual row. Each destination column is written exactly
// once, selecting the first non-NULL physical value in descending order or the
// last non-NULL value in ascending order. Re-writing a variable-length row
// would append its old payloads and can exhaust the column buffer.
static int32_t vtickWriteMergedRow(SSDataBlock* pDst, int32_t dstRow, const SSDataBlock* pCarry,
                                   const SSDataBlock* pSrc, int32_t startRow, int32_t endRow, bool overwrite) {
  int32_t numOfCols = (int32_t)taosArrayGetSize(pDst->pDataBlock);
  if (taosArrayGetSize(pSrc->pDataBlock) != numOfCols ||
      (pCarry != NULL && taosArrayGetSize(pCarry->pDataBlock) != numOfCols)) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  for (int32_t i = 0; i < numOfCols; ++i) {
    SColumnInfoData*       pDstCol = taosArrayGet(pDst->pDataBlock, i);
    const SColumnInfoData* pSrcCol = taosArrayGet(pSrc->pDataBlock, i);
    if (NULL == pDstCol || NULL == pSrcCol) {
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }

    const char* pData = NULL;
    bool        isNull = true;
    const SColumnInfoData* pCarryCol =
        pCarry != NULL ? (const SColumnInfoData*)taosArrayGet(pCarry->pDataBlock, i) : NULL;
    if (pCarryCol != NULL && !colDataIsNull_s(pCarryCol, 0)) {
      pData = colDataGetData(pCarryCol, 0);
      isNull = false;
    }

    if (isNull || overwrite) {
      for (int32_t row = startRow; row < endRow; ++row) {
        if (colDataIsNull_s(pSrcCol, row)) {
          continue;
        }
        pData = colDataGetData(pSrcCol, row);
        isNull = false;
        if (!overwrite) {
          break;
        }
      }
    }
    int32_t code = colDataSetVal(pDstCol, dstRow, pData, isNull);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int64_t vtickRowTimestamp(const SSDataBlock* pBlock, int32_t tsSlot, int32_t row) {
  const SColumnInfoData* pTsCol = taosArrayGet(pBlock->pDataBlock, tsSlot);
  return *(const int64_t*)colDataGetData(pTsCol, row);
}

static int32_t mergeVtickBlock(STableScanInfo* pInfo, const SSDataBlock* pBlock, SSDataBlock** ppOut) {
  int32_t code = TSDB_CODE_SUCCESS;
  *ppOut = NULL;
  if (!vtableAggNeedsVtickMerge(pInfo) || NULL == pBlock || pBlock->info.rows <= 0) {
    return code;
  }
  if (pInfo->pVtickCarry != NULL && !vtickBlocksHaveSameSchema(pInfo->pVtickCarry, pBlock)) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }

  int32_t tsSlot = vtickPrimaryTsSlot(pBlock);
  if (tsSlot < 0) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }

  int32_t rows = (int32_t)pBlock->info.rows;
  int32_t groupCount = 0;
  for (int32_t row = 0; row < rows;) {
    int64_t ts = vtickRowTimestamp(pBlock, tsSlot, row++);
    while (row < rows && vtickRowTimestamp(pBlock, tsSlot, row) == ts) {
      row++;
    }
    groupCount++;
  }

  bool carryMatchesFirst =
      pInfo->pVtickCarry != NULL && pInfo->pVtickCarry->info.id.uid == pBlock->info.id.uid &&
      vtickRowTimestamp(pInfo->pVtickCarry, tsSlot, 0) == vtickRowTimestamp(pBlock, tsSlot, 0);
  int32_t outCount = groupCount - 1 + (pInfo->pVtickCarry != NULL && !carryMatchesFirst ? 1 : 0);
  bool    overwrite = pInfo->base.cond.order != TSDB_ORDER_DESC;

  SSDataBlock* out = NULL;
  if (outCount > 0) {
    code = createOneDataBlock(pBlock, false, &out);
    if (code == TSDB_CODE_SUCCESS) {
      code = blockDataEnsureCapacity(out, (uint32_t)outCount);
    }
    if (code != TSDB_CODE_SUCCESS) {
      blockDataDestroy(out);
      return code;
    }
  }

  SSDataBlock* carry = NULL;
  code = createOneDataBlock(pBlock, false, &carry);
  if (code == TSDB_CODE_SUCCESS) {
    code = blockDataEnsureCapacity(carry, 1);
  }
  if (code != TSDB_CODE_SUCCESS) {
    blockDataDestroy(out);
    blockDataDestroy(carry);
    return code;
  }

  int32_t outRows = 0;
  if (pInfo->pVtickCarry != NULL && !carryMatchesFirst) {
    code = vtickWriteMergedRow(out, outRows++, pInfo->pVtickCarry, pBlock, 0, 0, overwrite);
  }

  for (int32_t row = 0; code == TSDB_CODE_SUCCESS && row < rows;) {
    int32_t start = row;
    int64_t ts = vtickRowTimestamp(pBlock, tsSlot, row++);
    while (row < rows && vtickRowTimestamp(pBlock, tsSlot, row) == ts) {
      row++;
    }
    const SSDataBlock* pGroupCarry =
        (start == 0 && carryMatchesFirst) ? pInfo->pVtickCarry : NULL;
    if (row == rows) {
      code = vtickWriteMergedRow(carry, 0, pGroupCarry, pBlock, start, row, overwrite);
    } else {
      code = vtickWriteMergedRow(out, outRows++, pGroupCarry, pBlock, start, row, overwrite);
    }
  }

  if (code != TSDB_CODE_SUCCESS) {
    blockDataDestroy(out);
    blockDataDestroy(carry);
    return code;
  }

  carry->info.rows = 1;
  carry->info.id.uid = pBlock->info.id.uid;
  carry->info.window = pBlock->info.window;
  blockDataDestroy(pInfo->pVtickCarry);
  pInfo->pVtickCarry = carry;

  if (outRows == 0) {
    blockDataDestroy(out);
    return TSDB_CODE_SUCCESS;
  }

  out->info.rows = outRows;
  out->info.id.uid = pBlock->info.id.uid;
  out->info.window = pBlock->info.window;
  *ppOut = out;
  return TSDB_CODE_SUCCESS;
}

static void clearVstbBatchDynamicTableScanInfo(STableScanInfo* pInfo) {
  pInfo->batchReturnsSourceIndex = false;
  if (pInfo->pBatchColMap != NULL) {
    (void)closeActiveVtableReader(pInfo);
  }
  taosMemoryFreeClear(pInfo->lastSampleTs);
  if (pInfo->pBatchColMap) {
    for (int32_t i = 0; i < taosArrayGetSize(pInfo->pBatchColMap); i++) {
      SOrgTbInfo* pOrgTbInfo = (SOrgTbInfo*)taosArrayGet(pInfo->pBatchColMap, i);
      taosArrayDestroy(pOrgTbInfo->colMap);
    }
    taosArrayDestroy(pInfo->pBatchColMap);
    pInfo->pBatchColMap = NULL;
  }
  clearCachedTagList(pInfo);
  if (pInfo->lastColArray) {
    taosArrayDestroy(pInfo->lastColArray);
    pInfo->lastColArray = NULL;
  }
  if (pInfo->lastBlockColArray) {
    taosArrayDestroy(pInfo->lastBlockColArray);
    pInfo->lastBlockColArray = NULL;
  }

  blockDataDestroy(pInfo->pResBlock);
  pInfo->pResBlock = NULL;
  blockDataDestroy(pInfo->pVtickCarry);
  pInfo->pVtickCarry = NULL;
  taosHashClear(pInfo->pVtableReaderStates);
  pInfo->activeVtableReaderUid = 0;
}

// Multiple samples can map to one virtual timestamp. In a descending
// stream selector scan only the newest non-NULL sample per column is visible,
// even if CASE or a scalar function subsequently turns it into NULL.
static int32_t maskOlderStreamSamples(STableScanInfo* info, SSDataBlock* block) {
  if (!info->lastSampleTs) return TSDB_CODE_SUCCESS;
  int32_t count = taosArrayGetSize(block->pDataBlock);
  if (count != taosArrayGetSize(info->lastBlockColArray)) return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  SColumnInfoData* ts = taosArrayGet(block->pDataBlock, 0);
  if (!ts || !ts->pData || ts->info.colId != PRIMARYKEY_TIMESTAMP_COL_ID) return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;

  const TSKEY* keys = (const TSKEY*)ts->pData;
  for (int32_t i = 1; i < count; ++i) {
    SColumnInfoData* col = taosArrayGet(block->pDataBlock, i);
    for (int32_t row = 0; row < block->info.rows; ++row) {
      if (colDataIsNull_s(col, row)) continue;
      if (info->lastSampleTs[i] == keys[row]) {
        colDataSetNULL(col, row);
      } else {
        info->lastSampleTs[i] = keys[row];
      }
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t doVstbBatchDynamicTableScanNext(SOperatorInfo* pOperator, SSDataBlock** ppRes) {
  int32_t                  code = TSDB_CODE_SUCCESS;
  int32_t                  lino = 0;
  STableScanInfo*          pInfo = pOperator->info;
  SExecTaskInfo*           pTaskInfo = pOperator->pTaskInfo;
  SStorageAPI*             pAPI = &pTaskInfo->storageAPI;
  SSDataBlock*             result = NULL;
  SSDataBlock*             pendingResult = NULL;

  QRY_PARAM_CHECK(ppRes);
  qTrace("%s call", __FUNCTION__);

  while (!result) {
    code = createVTableScanInfoFromBatchParam(pOperator);
    freeOperatorParam(pOperator->pOperatorGetParam, OP_GET_PARAM);
    pOperator->pOperatorGetParam = NULL;
    QUERY_CHECK_CODE(code, lino, _end);

    // See doVstbSingleDynamicTableScanNext(): every returned block is detached
    // from the reader, including between tables in a runtime batch.
    code = pAPI->tsdReader.tsdReaderSetDatablock(pInfo->base.dataReader, pInfo->pResBlock);
    QUERY_CHECK_CODE(code, lino, _end);

    if (pInfo->newReader) {
      code = startNextGroupScan(pOperator, &result);
      QUERY_CHECK_CODE(code, lino, _end);
    } else {
      code = doGroupedTableScan(pOperator, &result);
      QUERY_CHECK_CODE(code, lino, _end);
    }

    bool mergeVticks = vtableAggNeedsVtickMerge(pInfo);
    if (mergeVticks) {
      if (result != NULL) {
        pInfo->lastTimeWindow = result->info.window;
        SSDataBlock* merged = NULL;
        code = mergeVtickBlock(pInfo, result, &merged);
        QUERY_CHECK_CODE(code, lino, _end);
        if (merged == NULL) {
          // The whole block was folded into the pending virtual row. Continue
          // with the same batch entry so the next block can extend that row.
          result = NULL;
          code = pAPI->tsdReader.tsdReaderSetDatablock(pInfo->base.dataReader, NULL);
          QUERY_CHECK_CODE(code, lino, _end);
          continue;
        }
        result = merged;
        pendingResult = merged;
      } else if (pInfo->pVtickCarry != NULL) {
        result = pInfo->pVtickCarry;
        pInfo->pVtickCarry = NULL;
        pendingResult = result;
      }
    }

    if (!result) {
      qDebug("%s, finished batch scan for current table, switch to next table, idx:%d,  %s",
             __func__ , pInfo->currentBatchIdx, GET_TASKID(pTaskInfo));
      pInfo->currentBatchIdx++;
      if (pInfo->currentBatchIdx >= taosArrayGetSize(pInfo->pBatchColMap)) {
        // all batch scan finished
        break;
      }
    }
  }

  if (result) {
    SSDataBlock* res = NULL;
    SSDataBlock* sourceBlock = pInfo->pResBlock;
    code = pAPI->tsdReader.tsdReaderSetDatablock(pInfo->base.dataReader, NULL);
    QUERY_CHECK_CODE(code, lino, _end);
    pInfo->lastTimeWindow.skey = result->info.window.skey;
    pInfo->lastTimeWindow.ekey = result->info.window.ekey;

    code = maskOlderStreamSamples(pInfo, result);
    QUERY_CHECK_CODE(code, lino, _end);
    code = blockSetVstbSlotId(result, pInfo->pBlockColMap);
    QUERY_CHECK_CODE(code, lino, _end);

    code = createOneDataBlockWithTwoBlock(result, pInfo->pOrgBlock, pInfo->pBlockColMap, &res);
    QUERY_CHECK_CODE(code, lino, _end);

    if (pInfo->cachedTagList) {
      code = setTagValFromTagList(pOperator, res);
      QUERY_CHECK_CODE(code, lino, _end);
    }

    res->info.id.groupId = pInfo->batchReturnsSourceIndex ? (uint64_t)pInfo->currentBatchIdx + 1 : pInfo->cachedGroupId;
    pInfo->pResBlock = res;
    // This is the block the operator publishes, and it was just rebuilt for this table, so the
    // refill template has to follow it. `res` is still ours here.
    code = refreshScanProtoBlock(&pInfo->pResProto, pInfo->pResBlock);
    QUERY_CHECK_CODE(code, lino, _end);
    if (pendingResult != NULL) {
      if (sourceBlock != NULL && sourceBlock != pendingResult) {
        blockDataDestroy(sourceBlock);
      }
      blockDataDestroy(pendingResult);
      pendingResult = NULL;
    } else {
      blockDataDestroy(result);
    }
    result = NULL;
    (*ppRes) = res;

    printDataBlock(res, __func__, pTaskInfo->id.str, pTaskInfo->id.queryId, pTaskInfo->charsetCxt);
  } else {
    clearVstbBatchDynamicTableScanInfo(pInfo);
    setOperatorCompleted(pOperator);
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    blockDataDestroy(pendingResult);
    clearVstbBatchDynamicTableScanInfo(pInfo);
  }
  return code;
}

static int32_t doDynamicTableScanNext(SOperatorInfo* pOperator, ETableScanDynType type, SSDataBlock** ppRes) {
  int32_t                  code = TSDB_CODE_SUCCESS;
  int32_t                  lino = 0;
  STableScanInfo*          pInfo = pOperator->info;
  SExecTaskInfo*           pTaskInfo = pOperator->pTaskInfo;
  SStorageAPI*             pAPI = &pTaskInfo->storageAPI;

  QRY_PARAM_CHECK(ppRes);
  qTrace("%s call", __FUNCTION__);

  pOperator->dynamicTask = true;

  switch (type) {
    case DYN_TYPE_VSTB_WIN_SCAN:
    case DYN_TYPE_STB_JOIN: {
      code = doStbJoinDynamicTableScanNext(pOperator, ppRes);
      QUERY_CHECK_CODE(code, lino, _end);
      break;
    }
    case DYN_TYPE_VSTB_SINGLE_SCAN: {
      code = doVstbSingleDynamicTableScanNext(pOperator, ppRes);
      QUERY_CHECK_CODE(code, lino, _end);
      break;
    }
    case DYN_TYPE_VSTB_BATCH_SCAN:
    case DYN_TYPE_VSTB_SOURCE_BATCH_SCAN:
      code = doVstbBatchDynamicTableScanNext(pOperator, ppRes);
      QUERY_CHECK_CODE(code, lino, _end);
      break;
    default:
      code = TSDB_CODE_INVALID_PARA;
      QUERY_CHECK_CODE(code, lino, _end);
      break;
  }

_end:
  return code;
}

static int32_t rewindTwoPassScan(SOperatorInfo* op) {
  STableScanInfo* info = op->info;
  info->scanTimes = 0;
  STableListInfo* list = info->base.pTableListInfo;
  if (list && list->pEmptyGroupBitmap) {
    memset(list->pEmptyGroupBitmap, 0, (list->numEmptyGroups + 7) / 8);
    info->base.emptyScanCursor = list->groupOffset ? info->tableStartIndex : 0;
    info->pResBlock->info.blankFill = false;
    info->countState = TABLE_COUNT_STATE_SCAN;
  }
  TAOS_CHECK_RETURN(resetScanReaderWindow(&info->base, &op->pTaskInfo->storageAPI.tsdReader));
  info->staticSeedPhase = ALIGN_BEFORE_SEED;
  op->status = OP_OPENED;
  freeOperatorParam(op->pOperatorGetParam, OP_GET_PARAM);
  op->pOperatorGetParam = NULL;
  return TSDB_CODE_SUCCESS;
}

static int32_t doTableScanNextRaw(SOperatorInfo* pOperator, SSDataBlock** ppRes) {
  int32_t         code = TSDB_CODE_SUCCESS;
  int32_t         lino = 0;
  STableScanInfo* pInfo = pOperator->info;
  SExecTaskInfo*  pTaskInfo = pOperator->pTaskInfo;
  SStorageAPI*    pAPI = &pTaskInfo->storageAPI;
  QRY_PARAM_CHECK(ppRes);
  qTrace("%s call", __FUNCTION__);

  code = pOperator->fpSet._openFn(pOperator);
  QUERY_CHECK_CODE(code, lino, _end);

  SOperatorParam* pGetParam = pOperator->pOperatorGetParam;
  if (pGetParam || pInfo->pBatchColMap) {
    ETableScanDynType type = pGetParam ?
      ((STableScanOperatorParam*)pGetParam->value)->dynType :
      DYN_TYPE_VSTB_BATCH_SCAN;

    if (type == DYN_TYPE_TWO_PASS_RESCAN) {
      // vtable two-pass phase-2 rescan: reuse the phase-1 reader (tsdReaderResetStatus keeps
      // pReadSnap/verRange -- version-stable), rewind cursor, then rescan via the normal path below.
      code = rewindTwoPassScan(pOperator);
      QUERY_CHECK_CODE(code, lino, _end);
    } else {
      code = doDynamicTableScanNext(pOperator, type, ppRes);
      QUERY_CHECK_CODE(code, lino, _end);

      if (*ppRes != NULL || (type != DYN_TYPE_STB_JOIN && type != DYN_TYPE_VSTB_WIN_SCAN)) {
        return code;
      }
    }
  }

  /*
   * A dynamic vstable child scan builds its result block from the parameter that names the
   * source table (createVTableScanInfoFromParam) and drops it once that table is exhausted.
   * An execution that arrives with no parameter has no source and no block to fill: the next
   * child always arrives with a parameter fetch, so report no data for this round instead of
   * falling into the ordinary table-list path, whose group scan requires the operator's own
   * result block (and which would re-scan tables the parameters already covered).
   */
  if (NULL == pInfo->pResBlock && pInfo->virtualStableScan && pOperator->dynamicTask) {
    *ppRes = NULL;
    return TSDB_CODE_SUCCESS;
  }

  if (pTaskInfo->readerGroupOutput) {
    code = readerGroupTableScan(pOperator, ppRes);
    QUERY_CHECK_CODE(code, lino, _end);
    return code;
  }

  // scan table one by one sequentially
  if (pInfo->scanMode == TABLE_SCAN__TABLE_ORDER) {
    int32_t       numOfTables = 0;
    STableKeyInfo tInfo = {0};
    pInfo->countState = TABLE_COUNT_STATE_END;

    if (pInfo->currentTable < pInfo->paraTableBegin) pInfo->currentTable = pInfo->paraTableBegin;
    while (1) {
      SSDataBlock* result = NULL;
      code = doGroupedTableScan(pOperator, &result);
      QUERY_CHECK_CODE(code, lino, _end);

      if (result || (pOperator->status == OP_EXEC_DONE) || isTaskKilled(pTaskInfo)) {
        (*ppRes) = result;
        return code;
      }

      // if no data, switch to next table and continue scan
      pInfo->currentTable++;

      taosRLockLatch(&pTaskInfo->lock);
      numOfTables = 0;
      code = tableListGetSize(pInfo->base.pTableListInfo, &numOfTables);
      if (code != TSDB_CODE_SUCCESS) {
        taosRUnLockLatch(&pTaskInfo->lock);
        TSDB_CHECK_CODE(code, lino, _end);
      }

      int32_t scanEnd = TMIN(numOfTables, pInfo->paraTableEnd);
      if (pInfo->currentTable >= scanEnd) {
        qDebug("all table checked in table list, total:%d, return NULL, %s", numOfTables, GET_TASKID(pTaskInfo));
        taosRUnLockLatch(&pTaskInfo->lock);
        (*ppRes) = NULL;
        return code;
      }

      STableKeyInfo* tmp = (STableKeyInfo*)tableListGetInfo(pInfo->base.pTableListInfo, pInfo->currentTable);
      if (!tmp) {
        taosRUnLockLatch(&pTaskInfo->lock);
        (*ppRes) = NULL;
        QUERY_CHECK_NULL(tmp, code, lino, _end, terrno);
      }

      tInfo = *tmp;
      taosRUnLockLatch(&pTaskInfo->lock);

      code = pAPI->tsdReader.tsdSetQueryTableList(pInfo->base.dataReader, &tInfo, 1);
      QUERY_CHECK_CODE(code, lino, _end);
      qDebug("set uid:%" PRIu64 " into scanner, total tables:%d, index:%d/%d %s", tInfo.uid, scanEnd,
             pInfo->currentTable, numOfTables, GET_TASKID(pTaskInfo));

      code = resetScanReaderWindow(&pInfo->base, &pAPI->tsdReader);
      QUERY_CHECK_CODE(code, lino, _end);
      pInfo->scanTimes = 0;
    }
  } else {  // scan table group by group sequentially
    code = groupSeqTableScan(pOperator, ppRes);
    QUERY_CHECK_CODE(code, lino, _end);

    // The first block of a single dynamic virtual-table scan is normalized in
    // doVstbSingleDynamicTableScanNext().  Later blocks arrive through this
    // ordinary continuation path and must obey the same slot contract.
    if (pOperator->dynamicTask && pInfo->virtualStableScan && NULL != *ppRes) {
      code = blockSetVstbSlotId(*ppRes, pInfo->pBlockColMap);
      QUERY_CHECK_CODE(code, lino, _end);
      bool direct = false;
      code = validateVstbMappedBlockSchema(*ppRes, pInfo->pOrgBlock, pInfo->pVstbSchemaSlots, &direct);
      QUERY_CHECK_CODE(code, lino, _end);
      if (!direct) {
        SSDataBlock* pDense = NULL;
        blockDataDestroy(pInfo->pVstbOutputBlock);
        pInfo->pVstbOutputBlock = NULL;
        code = createOneDataBlockWithTwoBlock(*ppRes, pInfo->pOrgBlock, pInfo->pBlockColMap, &pDense);
        QUERY_CHECK_CODE(code, lino, _end);
        if (pInfo->cachedTagList && taosArrayGetSize(pInfo->cachedTagList) > 0) {
          code = setTagValFromTagList(pOperator, pDense);
          QUERY_CHECK_CODE(code, lino, _end);
        }
        pInfo->pVstbOutputBlock = pDense;
        *ppRes = pDense;
      }
    }
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s %s failed at line %d since %s", GET_TASKID(pTaskInfo), __func__, lino, tstrerror(code));
    pTaskInfo->code = code;
    T_LONG_JMP(pTaskInfo->env, code);
  }

  return code;
}

static int32_t tableScanAlignApplyFilter(SOperatorInfo* pOperator, STableScanInfo* pInfo, SSDataBlock* pBlock,
                                         bool* pEmpty) {
  *pEmpty = false;
  if (pBlock == NULL) return TSDB_CODE_SUCCESS;
  if (pOperator->exprSupp.pFilterInfo != NULL) {
    int32_t code = doFilterWithTaskCorrelation(pBlock, pOperator->exprSupp.pFilterInfo, &pInfo->base.matchInfo, NULL,
                                               pOperator->pTaskInfo);
    if (TSDB_CODE_SUCCESS != code) return code;
  }
  if (pBlock->info.rows == 0) {
    *pEmpty = true;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t doTableScanNextWithConstGroupKey(SOperatorInfo* pOperator, SSDataBlock** ppRes) {
  int32_t code = doTableScanNext(pOperator, ppRes);
  if (code != TSDB_CODE_SUCCESS || *ppRes == NULL || (*ppRes)->pConstTagCols == NULL ||
      (*ppRes)->info.rows == 0 || (*ppRes)->info.blankFill || skipSetTagColumnData(pOperator)) {
    return code;
  }

  bool needsValue = false;
  for (int32_t i = 0; i < taosArrayGetSize((*ppRes)->pConstTagCols); ++i) {
    SConstTagColumn* pConst = taosArrayGet((*ppRes)->pConstTagCols, i);
    SColumnInfoData* pCol = pConst == NULL ? NULL : taosArrayGet((*ppRes)->pDataBlock, pConst->slotId);
    if (pCol != NULL && pCol->info.noData && pConst->uid != (*ppRes)->info.id.uid) {
      needsValue = true;
      break;
    }
  }
  if (!needsValue) {
    return TSDB_CODE_SUCCESS;
  }
  STableScanInfo* pInfo = pOperator->info;
  // Some scan paths return a block without passing through loadDataBlock.
  // Fill only a negotiated constant whose value was not supplied there.
  code = doSetTagColumnData(&pInfo->base, *ppRes, pOperator->pTaskInfo, (*ppRes)->info.rows);
  if (code != TSDB_CODE_SUCCESS) {
    pOperator->pTaskInfo->code = code;
    qError("failed to set constant group key, code:%s", tstrerror(code));
    T_LONG_JMP(pOperator->pTaskInfo->env, code);
  }
  return TSDB_CODE_SUCCESS;
}

// TIME_ALIGN host for TableScan: pull raw (unfiltered, unlimited) scan blocks,
// run the align stage over them, and publish the held block only when no NEXT
// column is still pending.  WHERE is evaluated on the published block, i.e.
// after interpolation, as required by the table-function semantics.
static int32_t seedPhysicalSeries(SOperatorInfo* op, STableScanBase* base, SQueryTableDataCond* cond,
                                  SAlignStage* stage, SSDataBlock* shape, uint64_t uid, int8_t phase,
                                  bool before) {
  const STableScanPhysiNode* node = op->pPhyNode;
  if (!node->alignSeedMode) return TSDB_CODE_SUCCESS;
  if (before ? alignStageSeriesStarted(stage, uid, phase) : !alignStageSeriesHasPending(stage, uid)) {
    return TSDB_CODE_SUCCESS;
  }
  STableKeyInfo key = {.uid = uid};
  SSDataBlock* seed = NULL;
  int32_t code = fetchAlignBoundarySeedBlock(op, base, cond, key, shape, NULL, node->scanRange, before, &seed);
  if (!code && seed) {
    code = before ? alignStageSeedForward(stage, uid, phase, seed) : alignStageResolvePending(stage, uid, phase, seed);
  }
  blockDataDestroy(seed);
  return code;
}

static int32_t finishPhysicalSeeds(SOperatorInfo* op, STableScanBase* base, SAlignStage* stage, SSDataBlock* shape,
                                   int8_t order, int8_t phase) {
  SQueryTableDataCond cond = base->cond;
  cond.order = order;
  const STableScanPhysiNode* node = op->pPhyNode;
  if (!(node->alignSeedMode & (order == TSDB_ORDER_ASC ? ALIGN_SEED_NEXT : ALIGN_SEED_PREV))) {
    return TSDB_CODE_SUCCESS;
  }
  SArray* uids = taosArrayInit(1, sizeof(uint64_t));
  if (!uids) return terrno;
  int32_t code = alignStageCollectPendingUids(stage, uids);
  for (int32_t i = 0; !code && i < taosArrayGetSize(uids); ++i) {
    uint64_t uid = *(uint64_t*)taosArrayGet(uids, i);
    code = seedPhysicalSeries(op, base, &cond, stage, shape, uid, phase, false);
  }
  taosArrayDestroy(uids);
  return code;
}

static int32_t flushTableScanAlignPhase(SOperatorInfo* op, SSDataBlock** ready) {
  STableScanInfo* info = op->info;
  if (info->alignPhaseValid && !info->alignAfterSeeded) {
    TAOS_CHECK_RETURN(finishPhysicalSeeds(op, &info->base, info->pAlignStage, info->pResBlock,
                                          info->alignOrder, info->alignPhase));
    info->alignAfterSeeded = true;
  }
  return alignStageFlushNext(info->pAlignStage, ready);
}

static int32_t doTableScanAlignNextImpl(SOperatorInfo* pOperator, SSDataBlock** ppRes) {
  STableScanInfo* pInfo = pOperator->info;
  SExecTaskInfo*  pTaskInfo = pOperator->pTaskInfo;
  int32_t         code = TSDB_CODE_SUCCESS;

  *ppRes = NULL;
  while (1) {
    SSDataBlock* pIn = pInfo->pAlignPendingIn;
    pInfo->pAlignPendingIn = NULL;
    if (pIn == NULL) {
      code = doTableScanNextRaw(pOperator, &pIn);
      if (TSDB_CODE_SUCCESS != code) return code;
    }

    if (pIn == NULL) {
      // End of input: publish every remaining held block (unresolved NEXT
      // positions keep their temporary NULLs).
      SSDataBlock* pReady = NULL;
      code = flushTableScanAlignPhase(pOperator, &pReady);
      if (TSDB_CODE_SUCCESS != code) return code;
      if (pReady == NULL) {
        setOperatorCompleted(pOperator);
        return TSDB_CODE_SUCCESS;
      }
      bool empty = false;
      code = tableScanAlignApplyFilter(pOperator, pInfo, pReady, &empty);
      if (TSDB_CODE_SUCCESS != code) return code;
      if (empty) continue;
      *ppRes = pReady;
      return TSDB_CODE_SUCCESS;
    }

    int8_t phase = pIn->info.scanFlag;
    if (pInfo->alignPhaseValid && phase != pInfo->alignPhase) {
      // Two-pass scan restarted: drain the previous phase before consuming the
      // first block of the new one.  Keep the input block for the next call.
      SSDataBlock* pReady = NULL;
      code = flushTableScanAlignPhase(pOperator, &pReady);
      if (TSDB_CODE_SUCCESS != code) return code;
      if (pReady != NULL) {
        pInfo->pAlignPendingIn = pIn;
        bool empty = false;
        code = tableScanAlignApplyFilter(pOperator, pInfo, pReady, &empty);
        if (TSDB_CODE_SUCCESS != code) return code;
        if (empty) continue;
        *ppRes = pReady;
        return TSDB_CODE_SUCCESS;
      }
    }
    if (!pInfo->alignPhaseValid || phase != pInfo->alignPhase) {
      pInfo->alignAfterSeeded = false;
      pInfo->alignOrder = pInfo->base.cond.order;
      pInfo->alignPhase = phase;
      pInfo->alignPhaseValid = true;
    }

    SSDataBlock* pReady = NULL;
    TAOS_CHECK_RETURN(seedPhysicalSeries(pOperator, &pInfo->base, &pInfo->base.cond, pInfo->pAlignStage,
                                         pIn, pIn->info.id.uid, phase, true));
    code = alignStageFeed(pInfo->pAlignStage, pIn->info.id.uid, phase, pIn, &pReady);
    if (TSDB_CODE_SUCCESS != code) return code;
    if (pReady == NULL) {
      continue;  // successor not known yet; keep pulling blocks
    }

    bool empty = false;
    code = tableScanAlignApplyFilter(pOperator, pInfo, pReady, &empty);
    if (TSDB_CODE_SUCCESS != code) return code;
    if (empty) continue;
    *ppRes = pReady;
    return TSDB_CODE_SUCCESS;
  }
}

static int32_t doTableScanAlignNext(SOperatorInfo* pOperator, SSDataBlock** ppRes) {
  int32_t code = doTableScanAlignNextImpl(pOperator, ppRes);
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
    pOperator->pTaskInfo->code = code;
    T_LONG_JMP(pOperator->pTaskInfo->env, code);
  }
  return code;
}

int32_t doTableScanNext(SOperatorInfo* pOperator, SSDataBlock** ppRes) {
  STableScanInfo* pInfo = pOperator->info;
  const STableScanPhysiNode* node = pOperator->pPhyNode;
  if (node && node->alignSeedMode && !pInfo->pAlignStage) {
    if (pInfo->virtualStableScan) {
      if (!pOperator->pOperatorGetParam && taosHashGetSize(pInfo->pVtbAlignSeedStates) > 0) {
        return doVstbSingleDynamicTableScanNext(pOperator, ppRes);
      }
    } else {
      *ppRes = NULL;
      if (pOperator->pOperatorGetParam &&
          ((STableScanOperatorParam*)pOperator->pOperatorGetParam->value)->dynType == DYN_TYPE_TWO_PASS_RESCAN) {
        TAOS_CHECK_RETURN(rewindTwoPassScan(pOperator));
      }
      STableKeyInfo* key = tableListGetInfo(pInfo->base.pTableListInfo, 0);
      if (!key || pInfo->staticSeedPhase == ALIGN_SEED_DONE) return TSDB_CODE_SUCCESS;
      if (pInfo->staticSeedPhase == ALIGN_BEFORE_SEED) {
        pInfo->staticSeedPhase = ALIGN_MAIN_RUNNING;
        TAOS_CHECK_RETURN(readVirtualAlignSeed(pOperator, *key, node->scanRange, true, ppRes));
        if (*ppRes) return TSDB_CODE_SUCCESS;
      }
      TAOS_CHECK_RETURN(doTableScanNextRaw(pOperator, ppRes));
      if (*ppRes) return TSDB_CODE_SUCCESS;
      pInfo->staticSeedPhase = ALIGN_SEED_DONE;
      TAOS_CHECK_RETURN(readVirtualAlignSeed(pOperator, *key, node->scanRange, false, ppRes));
      return TSDB_CODE_SUCCESS;
    }
  }
  if (pInfo->pAlignStage == NULL) {
    return doTableScanNextRaw(pOperator, ppRes);
  }
  return doTableScanAlignNext(pOperator, ppRes);
}

static void captureReaderCost(const STableScanBase* pBase, SFileBlockLoadRecorder* pCurrent) {
  *pCurrent = (SFileBlockLoadRecorder){0};
  if (pBase->dataReader != NULL && pBase->readerAPI.tsdReaderSetExecInfo != NULL) {
    pBase->readerAPI.tsdReaderSetExecInfo(pBase->dataReader, pCurrent);
  }
}

static void invalidateReaderCostBaseline(STableScanBase* pBase) {
  pBase->readerCostBaseline = (SFileBlockLoadRecorder){0};
  pBase->readerCostBaselineReader = NULL;
}

static void bindFreshReaderStats(STableScanBase* pBase) {
  pBase->readerCostBaseline = (SFileBlockLoadRecorder){0};
  pBase->readerCostBaselineReader = pBase->dataReader;
}

static void bindExistingReaderStats(STableScanBase* pBase) {
  captureReaderCost(pBase, &pBase->readerCostBaseline);
  pBase->readerCostBaselineReader = pBase->dataReader;
}

static int32_t validateReaderCostMonotonic(const SFileBlockLoadRecorder* pCurrent,
                                           const SFileBlockLoadRecorder* pBaseline) {
  if (pCurrent->fileLoadBlocks < pBaseline->fileLoadBlocks || pCurrent->fileLoadElapsed < pBaseline->fileLoadElapsed ||
      pCurrent->sttLoadBlocks < pBaseline->sttLoadBlocks || pCurrent->sttLoadElapsed < pBaseline->sttLoadElapsed ||
      pCurrent->memLoadBlocks < pBaseline->memLoadBlocks || pCurrent->memLoadElapsed < pBaseline->memLoadElapsed ||
      pCurrent->smaLoadBlocks < pBaseline->smaLoadBlocks || pCurrent->smaLoadElapsed < pBaseline->smaLoadElapsed ||
      pCurrent->composedBlocks < pBaseline->composedBlocks || pCurrent->composedElapsed < pBaseline->composedElapsed) {
    qError("reader cumulative cost regressed within one scan statistics epoch");
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t addReaderCostDelta(SFileBlockLoadRecorder* pTarget, const SFileBlockLoadRecorder* pCurrent,
                                  const SFileBlockLoadRecorder* pBaseline) {
  int32_t code = validateReaderCostMonotonic(pCurrent, pBaseline);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  pTarget->fileLoadBlocks += pCurrent->fileLoadBlocks - pBaseline->fileLoadBlocks;
  pTarget->fileLoadElapsed += pCurrent->fileLoadElapsed - pBaseline->fileLoadElapsed;
  pTarget->sttLoadBlocks += pCurrent->sttLoadBlocks - pBaseline->sttLoadBlocks;
  pTarget->sttLoadElapsed += pCurrent->sttLoadElapsed - pBaseline->sttLoadElapsed;
  pTarget->memLoadBlocks += pCurrent->memLoadBlocks - pBaseline->memLoadBlocks;
  pTarget->memLoadElapsed += pCurrent->memLoadElapsed - pBaseline->memLoadElapsed;
  pTarget->smaLoadBlocks += pCurrent->smaLoadBlocks - pBaseline->smaLoadBlocks;
  pTarget->smaLoadElapsed += pCurrent->smaLoadElapsed - pBaseline->smaLoadElapsed;
  pTarget->composedBlocks += pCurrent->composedBlocks - pBaseline->composedBlocks;
  pTarget->composedElapsed += pCurrent->composedElapsed - pBaseline->composedElapsed;
  return TSDB_CODE_SUCCESS;
}

static int32_t snapshotReaderStats(const STableScanBase* pBase, SFileBlockLoadRecorder* pOut) {
  *pOut = pBase->readRecorder;
  if (pBase->dataReader != pBase->readerCostBaselineReader) {
    qError("scan statistics Reader identity changed without flushing, baseline:%p, current:%p",
           pBase->readerCostBaselineReader, pBase->dataReader);
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  if (pBase->dataReader == NULL) {
    return TSDB_CODE_SUCCESS;
  }

  SFileBlockLoadRecorder current = {0};
  captureReaderCost(pBase, &current);
  return addReaderCostDelta(pOut, &current, &pBase->readerCostBaseline);
}

static int32_t beginReaderStatsEpoch(STableScanBase* pBase) {
  if (pBase->dataReader != pBase->readerCostBaselineReader) {
    qError("cannot begin scan statistics epoch after Reader identity changed, baseline:%p, current:%p",
           pBase->readerCostBaselineReader, pBase->dataReader);
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }

  SFileBlockLoadRecorder current = {0};
  captureReaderCost(pBase, &current);
  int32_t code = validateReaderCostMonotonic(&current, &pBase->readerCostBaseline);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  pBase->readerCostBaseline = current;
  pBase->readerCostBaselineReader = pBase->dataReader;
  pBase->readRecorder = (SFileBlockLoadRecorder){0};
  return TSDB_CODE_SUCCESS;
}

static int32_t flushReaderStats(STableScanBase* pBase) {
  SFileBlockLoadRecorder recorder = {0};
  int32_t                code = snapshotReaderStats(pBase, &recorder);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  pBase->readRecorder = recorder;
  invalidateReaderCostBaseline(pBase);
  return TSDB_CODE_SUCCESS;
}

static int32_t deactivateTableScanReader(STableScanBase* pBase) {
  int32_t code = flushReaderStats(pBase);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  pBase->dataReader = NULL;
  return TSDB_CODE_SUCCESS;
}

int32_t closeTableScanReader(STableScanBase* pBase) {
  STsdbReader* pReader = pBase->dataReader;
  int32_t      code = deactivateTableScanReader(pBase);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  if (pReader != NULL && pBase->readerAPI.tsdReaderClose != NULL) {
    pBase->readerAPI.tsdReaderClose(pReader);
  }
  return TSDB_CODE_SUCCESS;
}

static void forceCloseTableScanReader(STableScanBase* pBase) {
  STsdbReader* pReader = pBase->dataReader;
  pBase->dataReader = NULL;
  invalidateReaderCostBaseline(pBase);
  if (pReader != NULL && pBase->readerAPI.tsdReaderClose != NULL) {
    pBase->readerAPI.tsdReaderClose(pReader);
  }
}

static void forgetCachedTableScanReader(STableScanInfo* pInfo, void* reader) {
  if (pInfo->readerCache == NULL || reader == NULL) return;

  while (true) {
    void*    pIter = taosHashIterate(pInfo->readerCache, NULL);
    uint64_t uid = 0;
    bool     found = false;
    while (pIter != NULL) {
      void** pCached = (void**)pIter;
      if (pCached != NULL && *pCached == reader) {
        size_t keyLen = 0;
        void*  key = taosHashGetKey(pIter, &keyLen);
        if (key != NULL && keyLen == sizeof(uid)) {
          uid = *(uint64_t*)key;
          found = true;
        }
        taosHashCancelIterate(pInfo->readerCache, pIter);
        break;
      }
      pIter = taosHashIterate(pInfo->readerCache, pIter);
    }
    if (!found) return;
    int32_t code = taosHashRemove(pInfo->readerCache, &uid, sizeof(uid));
    if (code != TSDB_CODE_SUCCESS && code != TSDB_CODE_NOT_FOUND) {
      qError("failed to remove cached vtable reader, uid:%" PRIu64 " since %s", uid, tstrerror(code));
      return;
    }
  }
}

static int32_t closeActiveVtableReader(STableScanInfo* pInfo) {
  if (pInfo->base.dataReader == NULL) {
    invalidateReaderCostBaseline(&pInfo->base);
    return TSDB_CODE_SUCCESS;
  }
  forgetCachedTableScanReader(pInfo, pInfo->base.dataReader);
  int32_t code = closeTableScanReader(&pInfo->base);
  if (code != TSDB_CODE_SUCCESS) {
    qError("failed to flush active vtable scan reader before close since %s", tstrerror(code));
    forceCloseTableScanReader(&pInfo->base);
    return code;
  }
  invalidateReaderCostBaseline(&pInfo->base);
  return TSDB_CODE_SUCCESS;
}

void qFinishReaderGroupRead(qTaskInfo_t task) {
  TD_SEAM_VOID(qFinishReaderGroupRead, void (*)(qTaskInfo_t), (task));
  SExecTaskInfo* pTask = task;
  if (pTask == NULL || (pTask->pReaderTableRanges == NULL && !pTask->readerGroupOutput) || pTask->pRoot == NULL ||
      pTask->pRoot->operatorType != QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN)
    return;
  STableScanInfo* pInfo = pTask->pRoot->info;
  int32_t code = closeTableScanReader(&pInfo->base);
  if (code != TSDB_CODE_SUCCESS) {
    qError("failed to flush group Reader before terminal close since %s", tstrerror(code));
    forceCloseTableScanReader(&pInfo->base);
  }
  clearReaderGroupOutput(pInfo);
  pTask->readerGroupOutput = false;
  qClearReaderTableRanges(task);
}

#if defined(BUILD_TEST)
void scanTestBindFreshReaderStats(STableScanBase* pBase) { bindFreshReaderStats(pBase); }

int32_t scanTestBeginReaderStatsEpoch(STableScanBase* pBase) { return beginReaderStatsEpoch(pBase); }

void scanTestSnapshotReaderStats(const STableScanBase* pBase, STableScanAnalyzeInfo* pOut) {
  (void)snapshotReaderStats(pBase, pOut);
}

int32_t scanTestSnapshotReaderStatsCode(const STableScanBase* pBase, STableScanAnalyzeInfo* pOut) {
  return snapshotReaderStats(pBase, pOut);
}

void scanTestFlushReaderStats(STableScanBase* pBase) { (void)flushReaderStats(pBase); }
#endif

static int32_t getTableScannerExecInfo(struct SOperatorInfo* pOptr, void** pOptrExplain, uint32_t* len) {
  SFileBlockLoadRecorder* pRecorder = taosMemoryCalloc(1, sizeof(SFileBlockLoadRecorder));
  if (!pRecorder) {
    return terrno;
  }
  const STableScanInfo* pTableScanInfo = pOptr->info;
  int32_t               code = snapshotReaderStats(&pTableScanInfo->base, pRecorder);
  if (code != TSDB_CODE_SUCCESS) {
    taosMemoryFree(pRecorder);
    return code;
  }
  *pOptrExplain = pRecorder;
  *len = sizeof(SFileBlockLoadRecorder);
  return 0;
}

static void destroyTableScanBase(STableScanBase* pBase) {
  int32_t code = closeTableScanReader(pBase);
  if (code != TSDB_CODE_SUCCESS) {
    qError("failed to flush Table Scan Reader statistics before terminal close since %s", tstrerror(code));
    forceCloseTableScanReader(pBase);
  }

  cleanupQueryTableDataCond(&pBase->cond);
  cleanupQueryTableDataCond(&pBase->orgCond);

  if (pBase->matchInfo.pList != NULL) {
    taosArrayDestroy(pBase->matchInfo.pList);
  }

  if (NULL != pBase->pTableRuntime) {
    qDestroyScanTableRuntime(pBase->pTableRuntime);
    pBase->pTableRuntime = NULL;
    pBase->pTableListInfo = NULL;
  } else {
    tableListDestroy(pBase->pTableListInfo);
  }
  taosLRUCacheCleanup(pBase->metaCache.pTableMetaEntryCache);
  cleanupExprSupp(&pBase->pseudoSup);
}

#if defined(BUILD_TEST)
void scanTestDestroyTableScanBase(STableScanBase* pBase) { destroyTableScanBase(pBase); }
#endif

static void cleanReaderForVTable(STableScanInfo* pInfo){
  if (pInfo != NULL && pInfo->base.readerAPI.tsdReaderClose) {
    void *pIter = taosHashIterate(pInfo->readerCache, NULL);
    while (pIter != NULL) {
      void **reader = pIter;
      if (*reader) {
        if (*reader == pInfo->base.dataReader) {
          int32_t code = closeTableScanReader(&pInfo->base);
          if (code != TSDB_CODE_SUCCESS) {
            qError("failed to flush active virtual Table Scan Reader statistics before terminal close since %s",
                   tstrerror(code));
            forceCloseTableScanReader(&pInfo->base);
          }
          *reader = NULL;
        } else {
          pInfo->base.readerAPI.tsdReaderClose(*reader);
        }
      }
      pIter = taosHashIterate(pInfo->readerCache, pIter);
    }
  }
}

static void destroyTableScanOperatorInfo(void* param) {
  STableScanInfo* pTableScanInfo = (STableScanInfo*)param;
  taosHashCleanup(pTableScanInfo->pVtableSourceBindings);
  destroyStreamScanBatch(pTableScanInfo);
  clearReaderGroupOutput(pTableScanInfo);
  streamTagLookupDestroy(pTableScanInfo->pTagLookupPlan);
  clearVstbBatchDynamicTableScanInfo(pTableScanInfo);
  blockDataDestroy(pTableScanInfo->pResBlock);
  blockDataDestroy(pTableScanInfo->pResProto);
  blockDataDestroy(pTableScanInfo->pOrgBlock);
  blockDataDestroy(pTableScanInfo->pVstbOutputBlock);
  taosHashCleanup(pTableScanInfo->pIgnoreTables);
  blockDataDestroy(pTableScanInfo->pBoundaryBlock);
  taosHashCleanup(pTableScanInfo->pVtbAlignSeedStates);
  taosHashCleanup(pTableScanInfo->pIntervalLimitStates);
  taosHashCleanup(pTableScanInfo->pVtableReaderLimits);
  if (pTableScanInfo->virtualStableScan && pTableScanInfo->readerCache) {
    cleanReaderForVTable(pTableScanInfo);
    taosHashCleanup(pTableScanInfo->readerCache);
  }
  taosHashCleanup(pTableScanInfo->pVtableReaderStates);
  destroyTableScanBase(&pTableScanInfo->base);
  if (pTableScanInfo->pHistoryBlock != NULL) {
    pTableScanInfo->base.readerAPI.tsdReaderDestroyHistoryBlock(&pTableScanInfo->pHistoryBlock);
  }
  alignStageDestroy(pTableScanInfo->pAlignStage);
  pTableScanInfo->pAlignStage = NULL;
  taosArrayDestroy(pTableScanInfo->pBlockColMap);
  tSimpleHashCleanup(pTableScanInfo->pVstbSchemaSlots);
  taosMemoryFreeClear(param);
}

static void resetClolumnReserve(SSDataBlock* pBlock, int32_t dataRequireFlag) {
  if (pBlock && dataRequireFlag == FUNC_DATA_REQUIRED_NOT_LOAD) {
    int32_t numOfCols = taosArrayGetSize(pBlock->pDataBlock);
    for (int32_t i = 0; i < numOfCols; ++i) {
      SColumnInfoData* pCol = (SColumnInfoData*)taosArrayGet(pBlock->pDataBlock, i);
      if (pCol) {
        pCol->info.noData = true;
      }
    }
  }
}


/*
 * A time-sliced ASOF build scan also has to emit the newest row before its slice window: that is
 * the only build row a probe row at the window start can still match across the boundary. The
 * planner marks the scan and the slice window comes from the read handle, so the lookback range
 * is [plan range start, window start - 1].
 */
static void initTemporalCarry(STableScanInfo* pInfo, const STableScanPhysiNode* pNode,
                              const SReadHandle* pReadHandle) {
  if (NULL == pInfo) {
    return;
  }
  pInfo->carryValid = false;
  pInfo->carryDone = false;
  pInfo->carryWindow = (STimeWindow){0};
  if (NULL == pNode || NULL == pReadHandle || !pNode->temporalCarry || !pReadHandle->winRangeValid) {
    return;
  }
  STimeWindow planRange = pNode->scanRange;
  STimeWindow winRange = pReadHandle->winRange;
  if (winRange.skey <= planRange.skey || planRange.skey > planRange.ekey) {
    return;
  }
  pInfo->carryWindow.skey = planRange.skey;
  pInfo->carryWindow.ekey = TMIN(winRange.skey - 1, planRange.ekey);
  pInfo->carryValid = pInfo->carryWindow.skey <= pInfo->carryWindow.ekey;
}

static int32_t resetTableScanReader(STableScanInfo* pInfo, bool reuseReader) {
  if (pInfo->pBatchColMap != NULL) {
    clearVstbBatchDynamicTableScanInfo(pInfo);
  }
  if (reuseReader || pInfo->virtualStableScan) {
    return TSDB_CODE_SUCCESS;
  }
  return closeTableScanReader(&pInfo->base);
}

#if defined(BUILD_TEST)
void scanTestResetTableScanReader(STableScanInfo* pInfo, bool reuseReader) {
  (void)resetTableScanReader(pInfo, reuseReader);
}

int32_t scanTestCloseTableScanReader(STableScanInfo* pInfo) { return resetTableScanReader(pInfo, false); }
#endif

static int32_t resetTableScanOperatorState(SOperatorInfo* pOper) {
  int32_t         code = TSDB_CODE_SUCCESS;
  STableScanInfo* pInfo = pOper->info;
  SExecTaskInfo*  pTaskInfo = pOper->pTaskInfo;
  qFinishReaderGroupRead(pTaskInfo);
  pOper->status = OP_NOT_OPENED;
  pTaskInfo->readerGroupOutput = false;
  clearReaderGroupOutput(pInfo);
  destroyStreamScanBatch(pInfo);
  pInfo->streamScanBatchDisabled = false;

  pInfo->scanTimes = 0;
  if (pInfo->pVtableReaderStates != NULL) {
    taosHashClear(pInfo->pVtableReaderStates);
  }
  pInfo->activeVtableReaderUid = 0;
  pInfo->currentGroupId = -1;
  pInfo->tableEndIndex = -1;
  pInfo->activeAlignSource[0] = 0;
  if (!pInfo->base.readHandle.keepVtableAlignSeeds) taosHashClear(pInfo->pVtbAlignSeedStates);
  pInfo->staticSeedPhase = ALIGN_BEFORE_SEED;
  pInfo->tableStartIndex = 0;
  pInfo->currentTable = 0;
  pInfo->scanMode = 0;
  pInfo->currentPhase = SCAN_PHASE_MAIN;
  pInfo->groupDone = false;
  pInfo->countState = 0;
  pInfo->base.scanFlag = (pInfo->scanInfo.numOfAsc > 1) ? PRE_SCAN : MAIN_SCAN;
  if (pInfo->pAlignStage != NULL) {
    alignStageReset(pInfo->pAlignStage);
    pInfo->pAlignPendingIn = NULL;
    pInfo->alignPhaseValid = false;
  }

  code = resetTableScanReader(pInfo, pTaskInfo->reuseReaderOnReset);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  if (NULL != pInfo->base.pTableRuntime) {
    code = qResetScanTableRuntime(pInfo->base.pTableRuntime);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }
  STableScanPhysiNode* pTableScanNode = (STableScanPhysiNode*)pTaskInfo->pSubplan->pNode;
  SNode* pScanTagCond = pTableScanNode->scan.tagCondOnScans ? pTableScanNode->scan.pTagCond
                                                            : pTaskInfo->pSubplan->pTagCond;
  SNode* pScanTagIndexCond = pTableScanNode->scan.tagCondOnScans ? pTableScanNode->scan.pTagIndexCond
                                                                 : pTaskInfo->pSubplan->pTagIndexCond;
  bool preparedReset = pTaskInfo->dimensionScanReset && pInfo->base.cond.type == TIMEWINDOW_RANGE_CONTAINED &&
                       !pTableScanNode->scan.node.dynamicOp && !pTableScanNode->scan.virtualStableScan &&
                       pTableScanNode->pExtScanRange == NULL && pTableScanNode->pPrimaryCond == NULL &&
                       !pInfo->base.readHandle.extWinRangeValid && pTaskInfo->pStreamRuntimeInfo != NULL &&
                       !GET_STM_RTINFO(pTaskInfo)->isMultiGroupCalc;
  if (preparedReset && !pInfo->tagLookupPreparationAttempted) {
    if (tsStableTagFilterCache) {
      code = streamTagLookupPrepare(pScanTagCond, &pInfo->pTagLookupPlan);
      if (code != TSDB_CODE_SUCCESS) return code;
    }
    pInfo->tagLookupPreparationAttempted = true;
  }
  if (!pInfo->base.tableListFromParaSlice) {
    if (preparedReset && pInfo->base.pTableListInfo != NULL) {
      tableListClear(pInfo->base.pTableListInfo);
      taosHashCleanup(pInfo->base.pTableListInfo->remainGroups);
      pInfo->base.pTableListInfo->remainGroups = NULL;
      memset(&pInfo->base.pTableListInfo->idInfo, 0, sizeof(pInfo->base.pTableListInfo->idInfo));
    } else {
      tableListDestroy(pInfo->base.pTableListInfo);
      pInfo->base.pTableListInfo = tableListCreate();
      if (!pInfo->base.pTableListInfo) {
        qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(terrno));
        return terrno;
      }
    }
  }

  if (!pInfo->base.tableListFromParaSlice && !pTableScanNode->scan.node.dynamicOp) {
    code = createPreparedScanTableListInfo(&pTableScanNode->scan, pTableScanNode->pGroupTags, pTableScanNode->groupSort,
                                           &pInfo->base.readHandle, pInfo->base.pTableListInfo,
                                           pScanTagCond, pScanTagIndexCond, pTaskInfo,
                                           NULL, preparedReset ? pInfo->pTagLookupPlan : NULL);
    if (code) {
      qError("%s failed to createScanTableListInfo, code:%s", __func__, tstrerror(code));
      return code;
    }
  }

  initLimitInfo(pTableScanNode->scan.node.pLimit, pTableScanNode->scan.node.pSlimit, &pInfo->base.limitInfo);
  if (preparedReset) {
    code = resetQueryTableDataCond(&pInfo->base.cond, pTableScanNode, &pInfo->base.readHandle, true);
  } else {
    cleanupQueryTableDataCond(&pInfo->base.cond);
    code = initQueryTableDataCond(&pInfo->base.cond, pTableScanNode, &pInfo->base.readHandle, true);
  }
  if (code) {
    qError("%s failed to initQueryTableDataCond, code:%s", __func__, tstrerror(code));
    return code;
  }
  initTemporalCarry(pInfo, pTableScanNode, &pInfo->base.readHandle);
  if (pInfo->pAlignStage != NULL) {
    pInfo->base.cond.type = TIMEWINDOW_RANGE_CONTAINED;
    pInfo->base.cond.notLoadData = false;
  }
  if (pTableScanNode->scan.node.dynamicOp && pTableScanNode->scan.virtualStableScan) {
    cleanupQueryTableDataCond(&pInfo->base.orgCond);
    memcpy(&pInfo->base.orgCond, &pInfo->base.cond, sizeof(SQueryTableDataCond));
    memset(&pInfo->base.cond, 0, sizeof(SQueryTableDataCond));
  }

  pOper->resultInfo.totalRows = 0;
  blockDataEmpty(pInfo->pResBlock);
  blockDataEmpty(pInfo->pOrgBlock);
  blockDataDestroy(pInfo->pVtickCarry);
  pInfo->pVtickCarry = NULL;
  taosHashClear(pInfo->pIgnoreTables);
  taosArrayClear(pInfo->pBlockColMap);
  taosHashClear(pInfo->pIntervalLimitStates);
  return beginReaderStatsEpoch(&pInfo->base);
}

#if defined(BUILD_TEST)
int32_t scanTestResetTableScanOperatorState(SOperatorInfo* pOper) { return resetTableScanOperatorState(pOper); }
#endif

static SColumnNode* tableScanAlignTargetExpr(SNode* pNode, int16_t* pSlotId) {
  SNode* pExpr = pNode;
  *pSlotId = -1;
  if (QUERY_NODE_TARGET == nodeType(pNode)) {
    STargetNode* pTarget = (STargetNode*)pNode;
    pExpr = pTarget->pExpr;
    *pSlotId = pTarget->slotId;
  }
  if (QUERY_NODE_COLUMN != nodeType(pExpr)) return NULL;
  return (SColumnNode*)pExpr;
}

// Build the TIME_ALIGN stage for a non-virtual table input.  The stage is
// hosted by the plain table scan, or by the table merge scan on each per-table
// block before the ts merge.  The scan reads the source columns in their own
// slots and the align outputs occupy extra slots of the same output block.
static int32_t createScanAlignStage(SAlignStage** ppStage, STableScanBase* pBase, STableScanPhysiNode* pNode,
                                    SExecTaskInfo* pTaskInfo) {
  *ppStage = NULL;
  if (pNode->pAlignCols == NULL || LIST_LENGTH(pNode->pAlignCols) == 0) {
    return TSDB_CODE_SUCCESS;
  }
  int32_t numOfCols = LIST_LENGTH(pNode->pAlignCols);
  SAlignStageCol* pCols = taosMemoryCalloc(numOfCols, sizeof(SAlignStageCol));
  if (pCols == NULL) return terrno;

  int32_t tsSlotId = -1;
  SNode*  pScanNode = NULL;
  FOREACH(pScanNode, pNode->scan.pScanCols) {
    int16_t      slotId = -1;
    SColumnNode* pCol = tableScanAlignTargetExpr(pScanNode, &slotId);
    if (pCol != NULL && pCol->colId == PRIMARYKEY_TIMESTAMP_COL_ID) {
      tsSlotId = slotId;
      break;
    }
  }

  int32_t         numOfOut = 0;
  int32_t         code = TSDB_CODE_SUCCESS;
  SNode*          pNodeIt = NULL;
  FOREACH(pNodeIt, pNode->pAlignCols) {
    if (QUERY_NODE_COLUMN != nodeType(pNodeIt)) continue;
    SColumnNode* pOut = (SColumnNode*)pNodeIt;

    int32_t srcSlotId = -1;
    FOREACH(pScanNode, pNode->scan.pScanCols) {
      int16_t      slotId = -1;
      SColumnNode* pCol = tableScanAlignTargetExpr(pScanNode, &slotId);
      if (pCol != NULL && pCol->colId == pOut->colId) {
        srcSlotId = slotId;
        break;
      }
    }
    if (srcSlotId < 0 || pOut->slotId < 0) {
      qError("TIME_ALIGN: source/output slot not found for %s (colId=%d srcSlot=%d outSlot=%d)", pOut->colName,
             pOut->colId, srcSlotId, pOut->slotId);
      code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      goto _return;
    }

    SAlignStageCol* pCol = &pCols[numOfOut++];
    pCol->srcSlotId = srcSlotId;
    pCol->outSlotId = pOut->slotId;
    pCol->method = pOut->alignMethod;
    pCol->type = pOut->node.resType;
    pCol->hasSpan = pOut->alignHasSpan;
    pCol->spanValue = pOut->alignSpanValue;
    pCol->spanUnit = pOut->alignSpanUnit;
    tstrncpy(pCol->name, pOut->colName, TSDB_COL_NAME_LEN);
  }

  if (numOfOut == 0) goto _return;

  // The sort optimizer may flip scanSeq to DESC; the align stage then runs
  // direction aware over the descending rows.
  int8_t order = (pNode->scanSeq[1] > 0 && pNode->scanSeq[0] == 0) ? TSDB_ORDER_DESC : TSDB_ORDER_ASC;
  code = alignStageCreate(ppStage, pCols, numOfOut, tsSlotId, tsSlotId, pNode->timezoneName, true, order,
                          pTaskInfo);
  if (TSDB_CODE_SUCCESS != code) goto _return;

  // The align stage runs before WHERE and LIMIT; neither may be pushed into the
  // scan. Boundary readers supply the candidates outside the planner range.
  pNode->scan.node.pLimit = NULL;
  pNode->scan.node.pSlimit = NULL;
  pBase->cond.type = TIMEWINDOW_RANGE_CONTAINED;
  pBase->cond.notLoadData = false;

_return:
  taosMemoryFree(pCols);
  return code;
}

int32_t createTableScanOperatorInfo(STableScanPhysiNode* pTableScanNode, SReadHandle* readHandle,
                                    STableListInfo* pTableListInfo, SExecTaskInfo* pTaskInfo,
                                    SOperatorInfo** pOptrInfo) {
  QRY_PARAM_CHECK(pOptrInfo);

  int32_t         code = TSDB_CODE_SUCCESS;
  int32_t         lino = 0;
  STableScanInfo* pInfo = taosMemoryCalloc(1, sizeof(STableScanInfo));
  SOperatorInfo*  pOperator = taosMemoryCalloc(1, sizeof(SOperatorInfo));
  if (pInfo == NULL || pOperator == NULL) {
    code = terrno;
    goto _error;
  }
  initOperatorCostInfo(pOperator);

  pOperator->pPhyNode = pTableScanNode;
  SScanPhysiNode*     pScanNode = &pTableScanNode->scan;
  SDataBlockDescNode* pDescNode = pScanNode->node.pOutputDataBlockDesc;

  int32_t numOfCols = 0;
  code =
      extractColMatchInfo(pScanNode->pScanCols, pDescNode, &numOfCols, COL_MATCH_FROM_COL_ID, &pInfo->base.matchInfo);
  QUERY_CHECK_CODE(code, lino, _error);

  initLimitInfo(pScanNode->node.pLimit, pScanNode->node.pSlimit, &pInfo->base.limitInfo);
  code = initQueryTableDataCond(&pInfo->base.cond, pTableScanNode, readHandle, true);
  QUERY_CHECK_CODE(code, lino, _error);

  if (pTableScanNode->twoPassRescanSource) {
    pTaskInfo->noQuickFree = true;  // bootstrap: qworker keeps origin reader alive for phase-2 rescan
  }

  if (pScanNode->pScanPseudoCols != NULL) {
    SExprSupp* pSup = &pInfo->base.pseudoSup;
    pSup->pExprInfo = NULL;
    code = createExprInfo(pScanNode->pScanPseudoCols, NULL, &pSup->pExprInfo, &pSup->numOfExprs);
    QUERY_CHECK_CODE(code, lino, _error);

    pSup->pCtx = createSqlFunctionCtx(pSup->pExprInfo, pSup->numOfExprs, &pSup->rowEntryInfoOffset,
                                      &pTaskInfo->storageAPI.functionStore);
    QUERY_CHECK_NULL(pSup->pCtx, code, lino, _error, terrno);
  }

  pInfo->scanInfo = (SScanInfo){.numOfAsc = pTableScanNode->scanSeq[0], .numOfDesc = pTableScanNode->scanSeq[1]};
  pInfo->base.scanFlag = (pInfo->scanInfo.numOfAsc > 1) ? PRE_SCAN : MAIN_SCAN;

  code = createScanAlignStage(&pInfo->pAlignStage, &pInfo->base, pTableScanNode, pTaskInfo);
  QUERY_CHECK_CODE(code, lino, _error);

  pInfo->base.pdInfo.interval = extractIntervalInfo(pTableScanNode);
  pInfo->intervalLimit = pTableScanNode->intervalLimit;
  pInfo->intervalTsSlot = -1;
  for (int32_t i = 0; i < pInfo->base.cond.numOfCols; ++i) {
    if (pInfo->base.cond.colList[i].colId == PRIMARYKEY_TIMESTAMP_COL_ID) {
      pInfo->intervalTsSlot = pInfo->base.cond.pSlotList
          ? pInfo->base.cond.pSlotList[i] : i;
      break;
    }
  }
  pInfo->base.readHandle = *readHandle;
  initTemporalCarry(pInfo, pTableScanNode, readHandle);
  pInfo->base.dataBlockLoadFlag = pTableScanNode->dataRequired;
  if (pScanNode->node.pConditions && pTableScanNode->dataRequired == FUNC_DATA_REQUIRED_NOT_LOAD) {
    pInfo->base.dataBlockLoadFlag = FUNC_DATA_REQUIRED_DATA_LOAD;
  }

  pInfo->sample.sampleRatio = pTableScanNode->ratio;
  pInfo->sample.seed = taosGetTimestampSec();

  pInfo->base.readerAPI = pTaskInfo->storageAPI.tsdReader;
  initResultSizeInfo(&pOperator->resultInfo, 4096);
  pInfo->pResBlock = createDataBlockFromDescNode(pDescNode);
  resetClolumnReserve(pInfo->pResBlock, pInfo->base.dataBlockLoadFlag);
  QUERY_CHECK_NULL(pInfo->pResBlock, code, lino, _error, terrno);

  code = prepareDataBlockBuf(pInfo->pResBlock, &pInfo->base.matchInfo);
  QUERY_CHECK_CODE(code, lino, _error);

  // The refill template must exist before the first block can be handed off. Cloning pResBlock
  // after prepareDataBlockBuf() also carries over the var-len PK buffers the reader needs.
  code = refreshScanProtoBlock(&pInfo->pResProto, pInfo->pResBlock);
  QUERY_CHECK_CODE(code, lino, _error);

  pInfo->virtualStableScan = pScanNode->virtualStableScan;
  pInfo->vtablePrecision = pScanNode->virtualStableScan ? pDescNode->precision : UINT8_MAX;
  pInfo->outputTsPrecision = pScanNode->outputTsPrecision;
  pInfo->srcPrecision = UINT8_MAX;
  if (pScanNode->outputTsPrecision <= TSDB_TIME_PRECISION_NANO &&
      NULL != pTaskInfo->storageAPI.metaFn.getVnodePrecision) {
    pInfo->srcPrecision =
        (uint8_t)pTaskInfo->storageAPI.metaFn.getVnodePrecision(pInfo->base.readHandle.vnode);
  }
  if (pScanNode->node.dynamicOp && pScanNode->virtualStableScan) {
    // pOrgBlock is the stable schema/mapping template. The reader still needs its own
    // result block: GROUP BY scans open the table-group reader before the first dynamic
    // source block exists. Build a fresh reader block from the same descriptor; the
    // dynamic source path replaces it (and frees this one) once the real schema is known.
    TSWAP(pInfo->pOrgBlock, pInfo->pResBlock);
    pInfo->pResBlock = createDataBlockFromDescNode(pDescNode);
    QUERY_CHECK_NULL(pInfo->pResBlock, code, lino, _error, terrno);
    code = blockDataEnsureCapacity(pInfo->pResBlock, pOperator->resultInfo.capacity);
    QUERY_CHECK_CODE(code, lino, _error);
    code = prepareDataBlockBuf(pInfo->pResBlock, &pInfo->base.matchInfo);
    QUERY_CHECK_CODE(code, lino, _error);
    memcpy(&pInfo->base.orgCond, &pInfo->base.cond, sizeof(SQueryTableDataCond));
    memset(&pInfo->base.cond, 0, sizeof(SQueryTableDataCond));
    code = createVstbSchemaSlotMap(pInfo->pOrgBlock, &pInfo->pVstbSchemaSlots);
    QUERY_CHECK_CODE(code, lino, _error);
  }

  if (pInfo->virtualStableScan) {
    pInfo->readerCache = taosHashInit(1024, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
    QUERY_CHECK_NULL(pInfo->readerCache, code, lino, _error, terrno);
    pInfo->pVtableReaderStates =
        taosHashInit(16, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), true, HASH_NO_LOCK);
    QUERY_CHECK_NULL(pInfo->pVtableReaderStates, code, lino, _error, terrno);
  }

  code = filterInitFromNode((SNode*)pTableScanNode->scan.node.pConditions, &pOperator->exprSupp.pFilterInfo, 0,
                            pTaskInfo->pStreamRuntimeInfo);
  QUERY_CHECK_CODE(code, lino, _error);
  filterSetExecContext(pOperator->exprSupp.pFilterInfo, pTaskInfo, isTaskKilled);
  bindScanRemoteFilter(&pInfo->base, pTableScanNode, pTaskInfo, pOperator->exprSupp.pFilterInfo);

  pInfo->currentGroupId = -1;
  pInfo->currentPhase = SCAN_PHASE_MAIN;

  pInfo->tableEndIndex = -1;
  pInfo->assignBlockUid = pTableScanNode->assignBlockUid;
  pInfo->fastInterval = pTableScanNode->fastInterval;
  pInfo->hasGroupByTag = pTableScanNode->pGroupTags ? true : false;

  setOperatorInfo(pOperator, "TableScanOperator", QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN, false, OP_NOT_OPENED, pInfo,
                  pTaskInfo);
  pOperator->exprSupp.numOfExprs = numOfCols;

  pInfo->needCountEmptyTable = tsCountAlwaysReturnValue && pTableScanNode->needCountEmptyTable;
  pInfo->ignoreTag = false;

  pInfo->lastBatchIdx = -1;
  pInfo->currentBatchIdx = 0;
  pInfo->base.pTableListInfo = pTableListInfo;
  pInfo->paraTableBegin = 0;
  pInfo->paraTableEnd = INT32_MAX;
  if (NULL == pTaskInfo->pScanSlices &&
      (pTaskInfo->paraRange.type == PARA_EXEC_TABLE || pTaskInfo->paraRange.type == PARA_EXEC_GROUP)) {
    pInfo->paraTableBegin = pTaskInfo->paraRange.range.ordinal.begin;
    pInfo->paraTableEnd = pTaskInfo->paraRange.range.ordinal.end;
    if (pInfo->paraTableBegin < 0 || pInfo->paraTableEnd <= pInfo->paraTableBegin) {
      qError("invalid para scan slice [%d,%d), %s", pInfo->paraTableBegin, pInfo->paraTableEnd,
             GET_TASKID(pTaskInfo));
      code = TSDB_CODE_INVALID_PARA;
      goto _error;
    }
  }
  if (tsMetaEntryCache && readHandle->streamRtInfo == NULL) {
    pInfo->base.metaCache.pTableMetaEntryCache = taosLRUCacheInit(tsMetaEntryCacheSize, -1, .5);
    if (pInfo->base.metaCache.pTableMetaEntryCache == NULL) {
      code = terrno;
      QUERY_CHECK_CODE(code, lino, _error);
    }

    taosLRUCacheSetStrictCapacity(pInfo->base.metaCache.pTableMetaEntryCache, false);
  }

  pInfo->filesetDelimited = pTableScanNode->filesetDelimited;
  // The group-ordered reader needs a fixed result block before the first source table is
  // known. A dynamic virtual stable builds its block from the first source schema, so it
  // must use the ordinary hash-group path even if an older plan carries the flag.
  pInfo->groupSort = pInfo->virtualStableScan ? false : pTableScanNode->groupSort;

  pOperator->fpSet = createOperatorFpSet(prepareTableScan, doTableScanNextWithConstGroupKey,
                                         NULL, destroyTableScanOperatorInfo,
                                         optrDefaultBufFn,
                                         getTableScannerExecInfo,
                                         optrDefaultGetNextExtFn, NULL);

  setOperatorResetStateFn(pOperator, resetTableScanOperatorState);
  // The reader writes into pResBlock, so a handed-off block needs a replacement plus a rebind.
  // The generic field-refill hook cannot do that, hence the bespoke one.
  setOperatorRefillResultFn(pOperator, optrRefillTableScanRes);
  *pOptrInfo = pOperator;
  return TSDB_CODE_SUCCESS;

_error:
  if (pInfo != NULL) {
    pInfo->base.pTableListInfo = NULL;  // this attribute will be destroy outside of this function
    destroyTableScanOperatorInfo(pInfo);
  }

  if (pOperator != NULL) {
    pOperator->info = NULL;
    destroyOperator(pOperator);
  }
  pTaskInfo->code = code;
  return code;
}

int32_t createTableSeqScanOperatorInfo(void* pReadHandle, SExecTaskInfo* pTaskInfo, SOperatorInfo** pOptrInfo) {
  QRY_PARAM_CHECK(pOptrInfo);

  int32_t         code = 0;
  STableScanInfo* pInfo = taosMemoryCalloc(1, sizeof(STableScanInfo));
  SOperatorInfo*  pOperator = taosMemoryCalloc(1, sizeof(SOperatorInfo));
  if (pInfo == NULL || pOperator == NULL) {
    code = terrno;
    goto _end;
  }
  initOperatorCostInfo(pOperator);

  pInfo->base.dataReader = pReadHandle;
  //  pInfo->prevGroupId       = -1;

  setOperatorInfo(pOperator, "TableSeqScanOperator", QUERY_NODE_PHYSICAL_PLAN_TABLE_SEQ_SCAN, false, OP_NOT_OPENED,
                  pInfo, pTaskInfo);
  pOperator->fpSet = createOperatorFpSet(optrDummyOpenFn, doTableScanImplNext, NULL, NULL, optrDefaultBufFn, NULL,
                                         optrDefaultGetNextExtFn, NULL);
  *pOptrInfo = pOperator;
  return code;

_end:
  if (pInfo != NULL) {
    taosMemoryFree(pInfo);
  }

  if (pOperator != NULL) {
    taosMemoryFree(pOperator);
  }

  pTaskInfo->code = code;
  return code;
}

static int32_t doBlockDataPrimaryKeyFilter(SSDataBlock* pBlock, STqOffsetVal* offset) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  if (pBlock->info.window.skey != offset->ts || offset->primaryKey.type == 0) {
    return code;
  }
  bool* p = taosMemoryCalloc(pBlock->info.rows, sizeof(bool));
  QUERY_CHECK_NULL(p, code, lino, _end, terrno);
  bool hasUnqualified = false;

  SColumnInfoData* pColTs = taosArrayGet(pBlock->pDataBlock, 0);
  SColumnInfoData* pColPk = taosArrayGet(pBlock->pDataBlock, 1);

  qDebug("doBlockDataWindowFilter primary key, ts:%" PRId64 " %" PRId64, offset->ts,
         VALUE_GET_TRIVIAL_DATUM(&offset->primaryKey));
  QUERY_CHECK_CONDITION((pColPk->info.type == offset->primaryKey.type), code, lino, _end,
                        TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR);

  __compar_fn_t func = getComparFunc(pColPk->info.type, 0);
  QUERY_CHECK_NULL(func, code, lino, _end, terrno);
  for (int32_t i = 0; i < pBlock->info.rows; ++i) {
    int64_t* ts = (int64_t*)colDataGetData(pColTs, i);
    void*    data = colDataGetData(pColPk, i);
    if (IS_VAR_DATA_TYPE(pColPk->info.type)) {
      if (IS_STR_DATA_BLOB(pColPk->info.type)) {
        QUERY_CHECK_CODE(code = TSDB_CODE_BLOB_NOT_SUPPORT_PRIMARY_KEY, lino, _end);
      }
      void* tmq = taosMemoryMalloc(offset->primaryKey.nData + VARSTR_HEADER_SIZE);
      QUERY_CHECK_NULL(tmq, code, lino, _end, terrno);
      memcpy(varDataVal(tmq), offset->primaryKey.pData, offset->primaryKey.nData);
      varDataLen(tmq) = offset->primaryKey.nData;
      p[i] = (*ts > offset->ts) || (func(data, tmq) > 0);
      taosMemoryFree(tmq);
    } else {
      p[i] = (*ts > offset->ts) || (func(data, VALUE_GET_DATUM(&offset->primaryKey, pColPk->info.type)) > 0);
    }

    if (!p[i]) {
      hasUnqualified = true;
    }
  }

  if (hasUnqualified) {
    code = trimDataBlock(pBlock, pBlock->info.rows, p);
    QUERY_CHECK_CODE(code, lino, _end);
  }

_end:
  taosMemoryFree(p);
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

int32_t colIdComparFn(const void* param1, const void* param2) {
  int32_t p1 = *(int32_t*)param1;
  int32_t p2 = *(int32_t*)param2;

  if (p1 == p2) {
    return 0;
  } else {
    return (p1 < p2) ? -1 : 1;
  }
}

static int32_t processBlock(STmqQueryScanInfo* pInfo) {
  int32_t         code = TSDB_CODE_SUCCESS;
  int32_t         lino = 0;
  SOperatorInfo*  pOperator = pInfo->pTmqScanOp;

  code = doFilterWithTaskCorrelation(pInfo->pRes, pOperator->exprSupp.pFilterInfo, NULL, NULL,
                                     pOperator->pTaskInfo);
  QUERY_CHECK_CODE(code, lino, _end);

  code = blockDataUpdateTsWindow(pInfo->pRes, pInfo->primaryTsIndex);
  QUERY_CHECK_CODE(code, lino, _end);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t processPrimaryKey(SSDataBlock* pBlock, bool hasPrimaryKey, STqOffsetVal* offset) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  SValue  val = {0};
  if (hasPrimaryKey) {
    code = doBlockDataPrimaryKeyFilter(pBlock, offset);
    if (code != TSDB_CODE_SUCCESS) {
      qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
      return code;
    }
    SColumnInfoData* pColPk = taosArrayGet(pBlock->pDataBlock, 1);

    if (pBlock->info.rows < 1) {
      return code;
    }
    void* tmp = colDataGetData(pColPk, pBlock->info.rows - 1);
    val.type = pColPk->info.type;
    if (IS_VAR_DATA_TYPE(pColPk->info.type)) {
      if (IS_STR_DATA_BLOB(pColPk->info.type)) {
        return TSDB_CODE_BLOB_NOT_SUPPORT_PRIMARY_KEY;
      }
      val.pData = taosMemoryMalloc(varDataLen(tmp));
      QUERY_CHECK_NULL(val.pData, code, lino, _end, terrno);
      val.nData = varDataLen(tmp);
      memcpy(val.pData, varDataVal(tmp), varDataLen(tmp));
    } else {
      valueSetDatum(&val, pColPk->info.type, tmp, pColPk->info.bytes);
    }
  }
  tqOffsetResetToData(offset, pBlock->info.id.uid, pBlock->info.window.ekey, val);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t doQueueScanNext(SOperatorInfo* pOperator, SSDataBlock** ppRes) {
  int32_t        code = TSDB_CODE_SUCCESS;
  int32_t        lino = 0;
  SExecTaskInfo* pTaskInfo = pOperator->pTaskInfo;
  SStorageAPI*   pAPI = &pTaskInfo->storageAPI;

  STmqQueryScanInfo* pInfo = pOperator->info;
  const char*      id = GET_TASKID(pTaskInfo);

  qDebug("start to exec queue scan, %s", id);

  if (isTaskKilled(pTaskInfo)) {
    (*ppRes) = NULL;
    return pTaskInfo->code;
  }

  blockDataCleanup(pInfo->pRes);
  int64_t st = taosGetTimestampMs();
  
  if (pTaskInfo->tmqInfo.currentOffset.type == TMQ_OFFSET__SNAPSHOT_DATA) {
    while (1) {
      SSDataBlock* pResult = NULL;
      code = doTableScanNext(pInfo->pTableScanOp, &pResult);
      QUERY_CHECK_CODE(code, lino, _end);

      if (pResult && pResult->info.rows > 0) {
        bool hasPrimaryKey = pAPI->tqReaderFn.tqGetTablePrimaryKey(pInfo->tqReader);
        code = processPrimaryKey(pResult, hasPrimaryKey, &pTaskInfo->tmqInfo.currentOffset);
        QUERY_CHECK_CODE(code, lino, _end);
        qDebug("tmqsnap doQueueScanNext get data uid:%" PRId64, pResult->info.id.uid);
        if (pResult->info.rows > 0) {
          code = blockDataMerge(pInfo->pRes, pResult);
          QUERY_CHECK_CODE(code, lino, _end);
        }
      } else {
        break;
      }

      if (pInfo->pRes->info.rows >= pTaskInfo->tmqInfo.minPollRows){
        (*ppRes) = pInfo->pRes;
        return code;
      }
      int64_t elapsed = taosGetTimestampMs() - st;
      if (elapsed > pTaskInfo->tmqInfo.timeout || elapsed < 0) {
        if (pInfo->pRes->info.rows == 0) {
          terrno = TSDB_CODE_TMQ_FETCH_TIMEOUT ;
        }
        (*ppRes) = pInfo->pRes;
        return code;
      }   
    }

    STableScanInfo* pTSInfo = pInfo->pTableScanOp->info;
    code = closeTableScanReader(&pTSInfo->base);
    QUERY_CHECK_CODE(code, lino, _end);
    int64_t validVer = pTaskInfo->tmqInfo.snapshotVer + 1;
    qDebug("queue scan tsdb over, switch to wal ver %" PRId64, validVer);
    code = pAPI->tqReaderFn.tqReaderSeek(pInfo->tqReader, validVer, pTaskInfo->id.str);
    if (code == TSDB_CODE_WAL_LOG_NOT_EXIST) {
      if (pInfo->pRes->info.rows == 0) {
        (*ppRes) = NULL;
      } else {
        (*ppRes) = pInfo->pRes;
      }
      return 0;
    }
    QUERY_CHECK_CODE(code, lino, _end);

    tqOffsetResetToLog(&pTaskInfo->tmqInfo.currentOffset, validVer);
  }

  while (1) {
    code = pAPI->tqReaderFn.tqReaderNextBlockInWal(pInfo->tqReader, pInfo->pRes, 
                                                              pInfo->pCol2SlotId,
                                                              pInfo->pPseudoExpr,
                                                              pInfo->numOfPseudoExpr,
                                                              pTaskInfo->tmqInfo.sourceExcluded,
                                                              pTaskInfo->tmqInfo.minPollRows,
                                                              pTaskInfo->tmqInfo.timeout,
                                                              pTaskInfo->tmqInfo.enableReplay);
    if (code != 0 && code != TSDB_CODE_TMQ_FETCH_TIMEOUT && code != TSDB_CODE_WAL_LOG_NOT_EXIST) {
      goto _end;
    }                                                              
    struct SWalReader* pWalReader = pAPI->tqReaderFn.tqReaderGetWalReader(pInfo->tqReader);

    // curVersion move to next
    tqOffsetResetToLog(&pTaskInfo->tmqInfo.currentOffset, pWalReader->curVersion);

    // use ts to pass time when replay, because ts not used if type is log
    pTaskInfo->tmqInfo.currentOffset.ts = pAPI->tqReaderFn.tqGetResultBlockTime(pInfo->tqReader);

    qDebug("doQueueScanNext before filter get data from log %" PRId64 " rows, version:%" PRId64, pInfo->pRes->info.rows,
            pTaskInfo->tmqInfo.currentOffset.version);
    int32_t ret = processBlock(pInfo);
    if (ret != 0) {
      code = ret;
      goto _end;
    }
    qDebug("doQueueScanNext after filter get data from log %" PRId64 " rows, version:%" PRId64",msg:%s", pInfo->pRes->info.rows,
            pTaskInfo->tmqInfo.currentOffset.version, tstrerror(code));
    
    if (code != 0) {
      if (pInfo->pRes->info.rows == 0) {
        (*ppRes) = NULL;
      } else {
        (*ppRes) = pInfo->pRes;
      }
      return 0;
    }

    if (pInfo->pRes->info.rows >= pTaskInfo->tmqInfo.minPollRows || 
        (pInfo->pRes->info.rows > 0 && pTaskInfo->tmqInfo.enableReplay)) {
      (*ppRes) = pInfo->pRes;
      return 0;
    }
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    pTaskInfo->code = code;
    T_LONG_JMP(pTaskInfo->env, code);
  }
  (*ppRes) = NULL;
  return code;
}

int32_t extractTableIdList(const STableListInfo* pTableListInfo, SArray** ppArrayRes) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  SArray* tableIdList = taosArrayInit(4, sizeof(uint64_t));
  QUERY_CHECK_NULL(tableIdList, code, lino, _end, terrno);

  // Transfer the Array of STableKeyInfo into uid list.
  int32_t size = 0;
  code = tableListGetSize(pTableListInfo, &size);
  QUERY_CHECK_CODE(code, lino, _end);
  for (int32_t i = 0; i < size; ++i) {
    STableKeyInfo* pkeyInfo = tableListGetInfo(pTableListInfo, i);
    QUERY_CHECK_NULL(pkeyInfo, code, lino, _end, terrno);
    void* tmp = taosArrayPush(tableIdList, &pkeyInfo->uid);
    QUERY_CHECK_NULL(tmp, code, lino, _end, terrno);
  }

  (*ppArrayRes) = tableIdList;

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

int32_t qTmqAppendSnapshotMetaRsp(SMqBatchMetaRsp* pRsp, void* data, int32_t dataLen, int16_t type) {
  int32_t  code = TSDB_CODE_SUCCESS;
  int32_t  lino = 0;
  void*    tBuf = NULL;
  SEncoder encoder = {0};

  if (pRsp == NULL) {
    code = TSDB_CODE_INVALID_PARA;
    lino = __LINE__;
    goto _end;
  }

  SMqMetaRsp tmpMetaRsp = {0};
  tmpMetaRsp.resMsgType = type;
  tmpMetaRsp.metaRspLen = dataLen;
  tmpMetaRsp.metaRsp = data;
  if (!pRsp->batchMetaReq) {
    pRsp->batchMetaReq = taosArrayInit(4, POINTER_BYTES);
    QUERY_CHECK_NULL(pRsp->batchMetaReq, code, lino, _end, terrno);

    pRsp->batchMetaLen = taosArrayInit(4, sizeof(int32_t));
    QUERY_CHECK_NULL(pRsp->batchMetaLen, code, lino, _end, terrno);
  }

  uint32_t len = 0;
  tEncodeSize(tEncodeMqMetaRsp, &tmpMetaRsp, len, code);
  QUERY_CHECK_CODE(code, lino, _end);

  int32_t tLen = sizeof(SMqRspHead) + len;
  tBuf = taosMemoryCalloc(1, tLen);
  QUERY_CHECK_NULL(tBuf, code, lino, _end, terrno);

  void* metaBuff = POINTER_SHIFT(tBuf, sizeof(SMqRspHead));
  tEncoderInit(&encoder, metaBuff, len);
  int32_t tempLen = tEncodeMqMetaRsp(&encoder, &tmpMetaRsp);
  tEncoderClear(&encoder);
  QUERY_CHECK_CONDITION(tempLen >= 0, code, lino, _end, tempLen);

  // The batch owns the encoded buffer after the request array accepts it. Until then,
  // data and tBuf remain local and must be released on every error path.
  taosMemoryFreeClear(data);
  void* tmp = taosArrayPush(pRsp->batchMetaReq, &tBuf);
  QUERY_CHECK_NULL(tmp, code, lino, _end, terrno);
  tBuf = NULL;

  tmp = taosArrayPush(pRsp->batchMetaLen, &tLen);
  QUERY_CHECK_NULL(tmp, code, lino, _end, terrno);

_end:
  taosMemoryFreeClear(data);
  taosMemoryFreeClear(tBuf);
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

int32_t qTmqGetSnapshotMetaTableInfo(SStorageAPI* pAPI, SSnapContext* pContext, SMetaTableInfo* pTableInfo) {
  if (pAPI == NULL || pContext == NULL || pTableInfo == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  int32_t code = pAPI->snapshotFn.getMetaTableInfoFromSnapshot(pContext, pTableInfo);
  if (code != TSDB_CODE_SUCCESS) {
    // The snapshot provider transfers every successfully allocated field before returning an error.
    // Release that partial table info here so a retry cannot accumulate schemas and extension arrays.
    destroyMetaTableInfo(pTableInfo);
  }
  return code;
}

static int32_t doRawScanNext(SOperatorInfo* pOperator, SSDataBlock** ppRes) {
  int32_t        code = TSDB_CODE_SUCCESS;
  int32_t        lino = 0;
  SExecTaskInfo* pTaskInfo = pOperator->pTaskInfo;
  SStorageAPI*   pAPI = &pTaskInfo->storageAPI;

  STmqRawScanInfo* pInfo = pOperator->info;
  pTaskInfo->tmqInfo.btMetaRsp.batchMetaReq = NULL;  // use batchMetaReq != NULL to judge if data is meta
  pTaskInfo->tmqInfo.btMetaRsp.batchMetaLen = NULL;

  qDebug("tmqsnap doRawScan called");
  if (pTaskInfo->tmqInfo.currentOffset.type == TMQ_OFFSET__SNAPSHOT_DATA) {
    bool hasNext = false;
    if (pInfo->dataReader && pInfo->sContext->withMeta != ONLY_META) {
      code = pAPI->tsdReader.tsdNextDataBlock(pInfo->dataReader, &hasNext);
      if (code != TSDB_CODE_SUCCESS) {
        // tsdNextDataBlock has already released the reader lock when it fails, do not release it again.
        QUERY_CHECK_CODE(code, lino, _end);
      }
    }

    if (pInfo->dataReader && hasNext) {
      if (isTaskKilled(pTaskInfo)) {
        pAPI->tsdReader.tsdReaderReleaseDataBlock(pInfo->dataReader);
        return code;
      }

      SSDataBlock* pBlock = NULL;
      code = pAPI->tsdReader.tsdReaderRetrieveDataBlock(pInfo->dataReader, &pBlock);
      QUERY_CHECK_CODE(code, lino, _end);

      if (pBlock && pBlock->info.rows > 0) {
        bool hasPrimaryKey = pAPI->snapshotFn.taosXGetTablePrimaryKey(pInfo->sContext);
        code = processPrimaryKey(pBlock, hasPrimaryKey, &pTaskInfo->tmqInfo.currentOffset);
        QUERY_CHECK_CODE(code, lino, _end);
        qDebug("tmqsnap doRawScan get data uid:%" PRId64, pBlock->info.id.uid);
        (*ppRes) = pBlock;
        return code;
      }
    }

    SMetaTableInfo mtInfo = {0};
    code = qTmqGetSnapshotMetaTableInfo(pAPI, pInfo->sContext, &mtInfo);
    if (code != 0) {
      QUERY_CHECK_CODE(code, lino, _end);
    }
    STqOffsetVal offset = {0};
    if (mtInfo.uid == 0 || pInfo->sContext->withMeta == ONLY_META) {  // read snapshot done, change to get data from wal
      qDebug("tmqsnap read snapshot done, change to get data from wal");
      tqOffsetResetToLog(&offset, pInfo->sContext->snapVersion + 1);
    } else {
      SValue val = {0};
      tqOffsetResetToData(&offset, mtInfo.uid, INT64_MIN, val);
      qDebug("tmqsnap change get data uid:%" PRId64, mtInfo.uid);
    }
    destroyMetaTableInfo(&mtInfo);
    code = qStreamPrepareScan(pTaskInfo, &offset, pInfo->sContext->subType);
    QUERY_CHECK_CODE(code, lino, _end);
    (*ppRes) = NULL;
    return code;
  } else if (pTaskInfo->tmqInfo.currentOffset.type == TMQ_OFFSET__SNAPSHOT_META) {
    SSnapContext* sContext = pInfo->sContext;
    int64_t st = taosGetTimestampMs();
    for (int32_t i = 0; i < pTaskInfo->tmqInfo.minPollRows; i++) {
      void*   data = NULL;
      int32_t dataLen = 0;
      int16_t type = 0;
      int64_t uid = 0;
      if (pAPI->snapshotFn.getTableInfoFromSnapshot(sContext, &data, &dataLen, &type, &uid) < 0) {
        qError("tmqsnap getTableInfoFromSnapshot error");
        taosMemoryFreeClear(data);
        break;
      }

      if (!sContext->queryMeta) {  // change to get data next poll request
        STqOffsetVal offset = {0};
        SValue       val = {0};
        tqOffsetResetToData(&offset, 0, INT64_MIN, val);
        code = qStreamPrepareScan(pTaskInfo, &offset, pInfo->sContext->subType);
        taosMemoryFreeClear(data);
        QUERY_CHECK_CODE(code, lino, _end);
        break;
      } else {
        code = qTmqAppendSnapshotMetaRsp(&pTaskInfo->tmqInfo.btMetaRsp, data, dataLen, type);
        data = NULL;
        QUERY_CHECK_CODE(code, lino, _end);
        tqOffsetResetToMeta(&pTaskInfo->tmqInfo.currentOffset, uid);

        int64_t elapsed = taosGetTimestampMs() - st;
        if (elapsed > pTaskInfo->tmqInfo.timeout || elapsed < 0) {
          break;
        }
      }
    }

    goto _end;
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    // The append helper releases inputs that were not queued. At this point the task owns
    // only the successfully queued buffers, so release the whole partial batch before retry.
    tDeleteMqBatchMetaRsp(&pTaskInfo->tmqInfo.btMetaRsp);
    pTaskInfo->code = code;
    T_LONG_JMP(pTaskInfo->env, code);
  }

  (*ppRes) = NULL;
  return code;
}

static void destroyTmqRawScanOperatorInfo(void* param) {
  STmqRawScanInfo* pRawScan = (STmqRawScanInfo*)param;
  pRawScan->pAPI->tsdReader.tsdReaderClose(pRawScan->dataReader);
  pRawScan->pAPI->snapshotFn.destroySnapshot(pRawScan->sContext);
  tableListDestroy(pRawScan->pTableListInfo);
  taosMemoryFree(pRawScan);
}

// for subscribing db or stb (not including column),
// if this scan is used, meta data can be return
// and schemas are decided when scanning
int32_t createTmqRawScanOperatorInfo(SReadHandle* pHandle, SExecTaskInfo* pTaskInfo, SOperatorInfo** pOptrInfo) {
  // create operator
  // create tb reader
  // create meta reader
  // create tq reader

  QRY_PARAM_CHECK(pOptrInfo);
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  STmqRawScanInfo* pInfo = taosMemoryCalloc(1, sizeof(STmqRawScanInfo));
  SOperatorInfo*      pOperator = taosMemoryCalloc(1, sizeof(SOperatorInfo));
  if (pInfo == NULL || pOperator == NULL) {
    code = terrno;
    lino = __LINE__;
    goto _end;
  }
  initOperatorCostInfo(pOperator);

  pInfo->pTableListInfo = tableListCreate();
  QUERY_CHECK_NULL(pInfo->pTableListInfo, code, lino, _end, terrno);
  pInfo->vnode = pHandle->vnode;
  pInfo->pAPI = &pTaskInfo->storageAPI;

  pInfo->sContext = pHandle->sContext;
  pHandle->sContext = NULL;  // transfer the ownership
  setOperatorInfo(pOperator, "RawScanOperator", QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN, false, OP_NOT_OPENED, pInfo,
                  pTaskInfo);

  pOperator->fpSet = createOperatorFpSet(NULL, doRawScanNext, NULL, destroyTmqRawScanOperatorInfo, optrDefaultBufFn,
                                         NULL, optrDefaultGetNextExtFn, NULL);
  *pOptrInfo = pOperator;
  return code;

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  taosMemoryFree(pInfo);
  taosMemoryFree(pOperator);
  pTaskInfo->code = code;
  return code;
}

void destroyTmqScanOperatorInfo(void* param) {
  if (param == NULL) {
    return;
  }

  STmqQueryScanInfo* pTmqScan = (STmqQueryScanInfo*)param;
  if (pTmqScan->pTableScanOp && pTmqScan->pTableScanOp->info) {
    destroyOperator(pTmqScan->pTableScanOp);
  }

  if (pTmqScan->tqReader != NULL && pTmqScan->readerFn.tqReaderClose != NULL) {
    pTmqScan->readerFn.tqReaderClose(pTmqScan->tqReader);
  }

  if (pTmqScan->pTableListInfo) {
    tableListDestroy(pTmqScan->pTableListInfo);
    pTmqScan->pTableListInfo = NULL;
  }
  if (pTmqScan->pPseudoExpr) {
    destroyExprInfo(pTmqScan->pPseudoExpr, pTmqScan->numOfPseudoExpr);
    taosMemoryFree(pTmqScan->pPseudoExpr);
  }

  taosHashCleanup(pTmqScan->pCol2SlotId);
  pTmqScan->pCol2SlotId = NULL;

  cleanupExprSupp(&pTmqScan->tagCalSup);

  blockDataDestroy(pTmqScan->pRes);

  taosMemoryFree(pTmqScan);
}

int32_t addPrimaryKeyCol(SSDataBlock* pBlock, uint8_t type, int32_t bytes) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  pBlock->info.rowSize += bytes;
  SColumnInfoData infoData = {0};
  infoData.info.type = type;
  infoData.info.bytes = bytes;
  void* tmp = taosArrayPush(pBlock->pDataBlock, &infoData);
  QUERY_CHECK_NULL(tmp, code, lino, _end, terrno);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static void getTsSlotId(SNodeList* pNodeList, int32_t* pTsSlotId) {
  SNode* pListNode = NULL;
  FOREACH(pListNode, pNodeList) {
    STargetNode* pNode = (STargetNode*)pListNode;
    if (pNode && nodeType(pNode->pExpr) == QUERY_NODE_COLUMN && ((SColumnNode*)pNode->pExpr)->colId == PRIMARYKEY_TIMESTAMP_COL_ID) {
      *pTsSlotId = pNode->slotId;
    }
  }
}

static int32_t buildCol2SlotId(SNodeList* pNodeList, SHashObj* pCol2SlotId) {
  SNode* pListNode = NULL;
  FOREACH(pListNode, pNodeList) {
    STargetNode* pNode = (STargetNode*)pListNode;
    if (pNode == NULL) {
      return TSDB_CODE_INVALID_PARA;
    }
    if (nodeType(pNode->pExpr) == QUERY_NODE_COLUMN) {
      SColumnNode* pColNode = (SColumnNode*)pNode->pExpr;
      int32_t code = taosHashPut(pCol2SlotId, (const void*)&pColNode->colId, sizeof(pColNode->colId), (const void*)&pNode->slotId, sizeof(pNode->slotId));
      if (code != TSDB_CODE_SUCCESS) {
        return code;
      }
    }
  }
  return TSDB_CODE_SUCCESS;
}

int32_t createTmqScanOperatorInfo(SReadHandle* pHandle, STableScanPhysiNode* pTableScanNode,
                                                  SNode* pTagCond, STableListInfo* pTableListInfo,
                                                  SExecTaskInfo* pTaskInfo, SOperatorInfo** pOptrInfo) {
  QRY_PARAM_CHECK(pOptrInfo);

  int32_t          code = TSDB_CODE_SUCCESS;
  int32_t          lino = 0;
  STmqQueryScanInfo* pInfo = taosMemoryCalloc(1, sizeof(STmqQueryScanInfo));
  SOperatorInfo*   pOperator = taosMemoryCalloc(1, sizeof(SOperatorInfo));
  SStorageAPI*     pAPI = &pTaskInfo->storageAPI;
  const char*      idstr = pTaskInfo->id.str;

  if (pInfo == NULL || pOperator == NULL) {
    code = terrno;
    goto _error;
  }
  initOperatorCostInfo(pOperator);

  SScanPhysiNode*     pScanPhyNode = &pTableScanNode->scan;
  SDataBlockDescNode* pDescNode = pScanPhyNode->node.pOutputDataBlockDesc;

  pInfo->pTagCond = pTagCond;
  pInfo->pGroupTags = pTableScanNode->pGroupTags;

  pInfo->primaryTsIndex = -1;
  getTsSlotId(pScanPhyNode->pScanCols, &pInfo->primaryTsIndex);
  pInfo->pCol2SlotId = taosHashInit(LIST_LENGTH(pScanPhyNode->pScanCols), taosGetDefaultHashFunction(TSDB_DATA_TYPE_SMALLINT), false, HASH_ENTRY_LOCK);
  QUERY_CHECK_NULL(pInfo->pCol2SlotId, code, lino, _error, terrno);
  code = buildCol2SlotId(pScanPhyNode->pScanCols, pInfo->pCol2SlotId);
  QUERY_CHECK_CODE(code, lino, _error);

  SDataBlockDescNode* pNode = (SDataBlockDescNode*)pDescNode;
  if (LIST_LENGTH(pNode->pSlots) != LIST_LENGTH(pScanPhyNode->pScanCols) + LIST_LENGTH(pScanPhyNode->pScanPseudoCols)) {
    qError("%s column num mismatch between desc and scan node", __func__);
    code = TSDB_CODE_TMQ_INVALID_MSG;
    goto _error;
  }

  if (pTableScanNode->pTags != NULL) {
    int32_t    numOfTags;
    SExprInfo* pTagExpr = createExpr(pTableScanNode->pTags, &numOfTags);
    if (pTagExpr == NULL) {
      goto _error;
    }
    code = initExprSupp(&pInfo->tagCalSup, pTagExpr, numOfTags, &pTaskInfo->storageAPI.functionStore);
    if (code != 0) {
      goto _error;
    }
  }

  SOperatorInfo* pTableScanOp = NULL;
  code = createTableScanOperatorInfo(pTableScanNode, pHandle, pTableListInfo, pTaskInfo, &pTableScanOp);
  if (pTableScanOp == NULL || code != 0) {
    qError("createTableScanOperatorInfo error, code:%d", pTaskInfo->code);
    goto _error;
  }

  STableScanInfo* pTSInfo = (STableScanInfo*)pTableScanOp->info;
  if (pHandle->version > 0) {
    pTSInfo->base.cond.endVersion = pHandle->version;
  }

  STableKeyInfo* pList = NULL;
  int32_t        num = 0;
  code = tableListGetGroupList(pTableListInfo, 0, &pList, &num);
  QUERY_CHECK_CODE(code, lino, _error);

  if (pHandle->initTableReader) {
    pTSInfo->scanMode = TABLE_SCAN__TABLE_ORDER;
    pTSInfo->base.dataReader = NULL;
  }

  if (pHandle->initTqReader) {
    pInfo->tqReader = pAPI->tqReaderFn.tqReaderOpen(pHandle->vnode);
    QUERY_CHECK_NULL(pInfo->tqReader, code, lino, _error, terrno);
  } else {
    pInfo->tqReader = pHandle->tqReader;
    QUERY_CHECK_NULL(pInfo->tqReader, code, lino, _error, TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR);
  }

  pInfo->pTableScanOp = pTableScanOp;

  pInfo->readHandle = *pHandle;
  pTaskInfo->tmqInfo.snapshotVer = pHandle->version;

  SArray* tableIdList = NULL;
  code = extractTableIdList(((STableScanInfo*)(pInfo->pTableScanOp->info))->base.pTableListInfo, &tableIdList);
  QUERY_CHECK_CODE(code, lino, _error);
  code = pAPI->tqReaderFn.tqReaderSetQueryTableList(pInfo->tqReader, tableIdList, idstr);
  QUERY_CHECK_CODE(code, lino, _error);
  taosArrayDestroy(tableIdList);
  memcpy(&pTaskInfo->tmqInfo.tableCond, &pTSInfo->base.cond, sizeof(SQueryTableDataCond));

  // create the pseduo columns info
  code = createExprInfo(pScanPhyNode->pScanPseudoCols, NULL, &pInfo->pPseudoExpr, &pInfo->numOfPseudoExpr);
  QUERY_CHECK_CODE(code, lino, _error);

  code = filterInitFromNode((SNode*)pScanPhyNode->node.pConditions, &pOperator->exprSupp.pFilterInfo, 0, NULL);
  QUERY_CHECK_CODE(code, lino, _error);
  filterSetExecContext(pOperator->exprSupp.pFilterInfo, pTaskInfo, isTaskKilled);

  pInfo->pRes = createDataBlockFromDescNode(pDescNode);
  QUERY_CHECK_NULL(pInfo->pRes, code, lino, _error, terrno);

  pInfo->pTmqScanOp = pOperator;
  pInfo->readerFn = pTaskInfo->storageAPI.tqReaderFn;

  setOperatorInfo(pOperator, STREAM_SCAN_OP_NAME, QUERY_NODE_PHYSICAL_PLAN_STREAM_SCAN, false, OP_NOT_OPENED, pInfo,
                  pTaskInfo);
  pOperator->exprSupp.numOfExprs = taosArrayGetSize(pInfo->pRes->pDataBlock);

  pOperator->fpSet = createOperatorFpSet(optrDummyOpenFn, doQueueScanNext, NULL, destroyTmqScanOperatorInfo, optrDefaultBufFn,
                                         NULL, optrDefaultGetNextExtFn, NULL);

  *pOptrInfo = pOperator;
  return code;

_error:
  if (pInfo != NULL && pInfo->pTableScanOp != NULL) {
    STableScanInfo* p = (STableScanInfo*)pInfo->pTableScanOp->info;
    if (p != NULL) {
      p->base.pTableListInfo = NULL;
    }
    destroyTmqScanOperatorInfo(pInfo);
  }

  if (pOperator != NULL) {
    pOperator->info = NULL;
    destroyOperator(pOperator);
  }
  pTaskInfo->code = code;
  return code;
}

static int32_t doTagScanOneTable(SOperatorInfo* pOperator, SSDataBlock* pRes, SMetaReader* mr, SStorageAPI* pAPI) {
  int32_t        code = TSDB_CODE_SUCCESS;
  int32_t        lino = 0;
  SExecTaskInfo* pTaskInfo = pOperator->pTaskInfo;
  STagScanInfo*  pInfo = pOperator->info;
  SExprInfo*     pExprInfo = pOperator->exprSupp.pExprInfo;
  int32_t        count = pRes->info.rows;

  STableKeyInfo* item = tableListGetInfo(pInfo->pTableListInfo, pInfo->curPos);
  if (!item) {
    code = terrno != TSDB_CODE_SUCCESS ? terrno : TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    qError("failed to get table meta at position:%d, code:%s, %s", pInfo->curPos, tstrerror(code),
           GET_TASKID(pTaskInfo));
    tDecoderClear(&(*mr).coder);
    goto _end;
  }

  code = pAPI->metaReaderFn.getTableEntryByUid(mr, item->uid);
  tDecoderClear(&(*mr).coder);
  if (code != TSDB_CODE_SUCCESS) {
    qError("failed to get table meta, uid:0x%" PRIx64 ", code:%s, %s", item->uid, tstrerror(terrno),
           GET_TASKID(pTaskInfo));
    goto _end;
  }

  char str[512];
  for (int32_t j = 0; j < pOperator->exprSupp.numOfExprs; ++j) {
    SColumnInfoData* pDst = taosArrayGet(pRes->pDataBlock, pExprInfo[j].base.resSchema.slotId);

    // refactor later
    if (FUNCTION_TYPE_TBNAME == pExprInfo[j].pExpr->_function.functionType) {
      STR_TO_VARSTR(str, (*mr).me.name);
      code = colDataSetVal(pDst, (count), str, false);
      QUERY_CHECK_CODE(code, lino, _end);
    } else if (FUNCTION_TYPE_TBUID == pExprInfo[j].pExpr->_function.functionType) {
      code = colDataSetVal(pDst, (count), (char*)&(*mr).me.uid, false);
      QUERY_CHECK_CODE(code, lino, _end);
    } else if (FUNCTION_TYPE_VGID == pExprInfo[j].pExpr->_function.functionType) {
      code = colDataSetVal(pDst, (count), (char*)&pTaskInfo->id.vgId, false);
      QUERY_CHECK_CODE(code, lino, _end);
    } else {  // it is a tag value
      STagVal val = {0};
      val.cid = pExprInfo[j].base.pParam[0].pCol->colId;
      const STag* pTags = (const STag*)(*mr).me.ctbEntry.pTags;
      if (pInfo->isVirtualStable && pInfo->aUidTags != NULL) {
        STUidTagInfo* pTag = taosArrayGet(pInfo->aUidTags, pInfo->curPos - pInfo->virtualTagBatchStart);
        QUERY_CHECK_NULL(pTag, code, lino, _end, terrno);
        pTags = pTag->pTagVal;
      }
      const char* p = pAPI->metaFn.extractTagVal(pTags, pDst->info.type, &val);

      char* data = NULL;
      if (pDst->info.type != TSDB_DATA_TYPE_JSON && p != NULL) {
        data = tTagValToData((const STagVal*)p, false);
      } else {
        data = (char*)p;
      }

      code = colDataSetVal(pDst, (count), data,
                           (data == NULL) || (pDst->info.type == TSDB_DATA_TYPE_JSON && tTagIsJsonNull(data)));
      QUERY_CHECK_CODE(code, lino, _end);

      if ((pDst->info.type != TSDB_DATA_TYPE_JSON) && (p != NULL) && IS_VAR_DATA_TYPE(((const STagVal*)p)->type) &&
          (data != NULL)) {
        taosMemoryFree(data);
      }
    }
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    pTaskInfo->code = code;
  } else {
    pRes->info.rows++;
  }

  return code;
}

static void tagScanFreeUidTag(void* p) {
  STUidTagInfo* pInfo = p;
  if (pInfo->pTagVal != NULL) {
    taosMemoryFree(pInfo->pTagVal);
  }
}

static int32_t tagScanCreateResultData(SDataType* pType, int32_t numOfRows, SScalarParam* pParam) {
  SColumnInfoData* pColumnData = taosMemoryCalloc(1, sizeof(SColumnInfoData));
  if (pColumnData == NULL) {
    return terrno;
  }

  pColumnData->info.type = pType->type;
  pColumnData->info.bytes = pType->bytes;
  pColumnData->info.scale = pType->scale;
  pColumnData->info.precision = pType->precision;

  int32_t code = colInfoDataEnsureCapacity(pColumnData, numOfRows, true);
  if (code != TSDB_CODE_SUCCESS) {
    terrno = code;
    taosMemoryFree(pColumnData);
    return terrno;
  }

  pParam->columnData = pColumnData;
  pParam->colAlloced = true;
  return TSDB_CODE_SUCCESS;
}

static EDealRes tagScanRewriteTagColumn(SNode** pNode, void* pContext) {
  int32_t                code = TSDB_CODE_SUCCESS;
  int32_t                lino = 0;
  STagScanFilterContext* pCtx = (STagScanFilterContext*)pContext;
  SColumnNode*           pSColumnNode = NULL;
  if (QUERY_NODE_COLUMN == nodeType((*pNode))) {
    pSColumnNode = *(SColumnNode**)pNode;
  } else if (QUERY_NODE_FUNCTION == nodeType((*pNode))) {
    SFunctionNode* pFuncNode = *(SFunctionNode**)(pNode);
    if (pFuncNode->funcType == FUNCTION_TYPE_TBNAME) {
      pSColumnNode = NULL;
      pCtx->code = nodesMakeNode(QUERY_NODE_COLUMN, (SNode**)&pSColumnNode);
      if (NULL == pSColumnNode) {
        return DEAL_RES_ERROR;
      }
      pSColumnNode->colId = -1;
      pSColumnNode->colType = COLUMN_TYPE_TBNAME;
      pSColumnNode->node.resType.type = TSDB_DATA_TYPE_VARCHAR;
      pSColumnNode->node.resType.bytes = TSDB_TABLE_FNAME_LEN - 1 + VARSTR_HEADER_SIZE;
      nodesDestroyNode(*pNode);
      *pNode = (SNode*)pSColumnNode;
    } else {
      return DEAL_RES_CONTINUE;
    }
  } else {
    return DEAL_RES_CONTINUE;
  }

  void* data = taosHashGet(pCtx->colHash, &pSColumnNode->colId, sizeof(pSColumnNode->colId));
  if (!data) {
    code = taosHashPut(pCtx->colHash, &pSColumnNode->colId, sizeof(pSColumnNode->colId), pNode, sizeof((*pNode)));
    if (code == TSDB_CODE_DUP_KEY) {
      code = TSDB_CODE_SUCCESS;
    }
    QUERY_CHECK_CODE(code, lino, _end);
    pSColumnNode->slotId = pCtx->index++;
    SColumnInfo cInfo = {.colId = pSColumnNode->colId,
                         .type = pSColumnNode->node.resType.type,
                         .bytes = pSColumnNode->node.resType.bytes};
    void*       tmp = taosArrayPush(pCtx->cInfoList, &cInfo);
    QUERY_CHECK_NULL(tmp, code, lino, _end, terrno);
  } else {
    SColumnNode* col = *(SColumnNode**)data;
    pSColumnNode->slotId = col->slotId;
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    return DEAL_RES_ERROR;
  }
  return DEAL_RES_CONTINUE;
}

static int32_t tagScanFilterByTagCond(SArray* aUidTags, SNode* pTagCond, SArray* aFilterIdxs, void* pVnode,
                                      SStorageAPI* pAPI, STagScanInfo* pInfo, void* pStreamRuntimeInfo) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  int32_t numOfTables = taosArrayGetSize(aUidTags);
  SArray* pBlockList = NULL;

  SSDataBlock* pResBlock = createTagValBlockForFilter(pInfo->filterCtx.cInfoList, numOfTables, aUidTags, pVnode, pAPI,
                                                      pInfo->readHandle.txnId);
  QUERY_CHECK_NULL(pResBlock, code, lino, _end, terrno);

  pBlockList = taosArrayInit(1, POINTER_BYTES);
  QUERY_CHECK_NULL(pBlockList, code, lino, _end, terrno);

  void* tmp = taosArrayPush(pBlockList, &pResBlock);
  QUERY_CHECK_NULL(tmp, code, lino, _end, terrno);

  SDataType type = {.type = TSDB_DATA_TYPE_BOOL, .bytes = sizeof(bool)};

  SScalarParam output = {0};
  code = tagScanCreateResultData(&type, numOfTables, &output);
  QUERY_CHECK_CODE(code, lino, _end);

  gTaskScalarExtra.pStreamInfo = (void*)pStreamRuntimeInfo;
  gTaskScalarExtra.pStreamRange = NULL;
  code = scalarCalculate(pTagCond, pBlockList, &output, &gTaskScalarExtra);
  QUERY_CHECK_CODE(code, lino, _end);

  bool* result = (bool*)output.columnData->pData;
  for (int32_t i = 0; i < numOfTables; ++i) {
    if (result[i]) {
      void* tmp = taosArrayPush(aFilterIdxs, &i);
      QUERY_CHECK_NULL(tmp, code, lino, _end, terrno);
    }
  }
  colDataDestroy(output.columnData);
  taosMemoryFreeClear(output.columnData);

_end:
  blockDataDestroy(pResBlock);
  taosArrayDestroy(pBlockList);
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t tagScanFillOneCellWithTag(SOperatorInfo* pOperator, const STUidTagInfo* pUidTagInfo,
                                         SExprInfo* pExprInfo, SColumnInfoData* pColInfo, int rowIndex,
                                         const SStorageAPI* pAPI, void* pVnode) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  if (QUERY_NODE_FUNCTION == pExprInfo->pExpr->nodeType) {
    if (FUNCTION_TYPE_TBNAME == pExprInfo->pExpr->_function.functionType) {  // tbname
      char str[TSDB_TABLE_FNAME_LEN + VARSTR_HEADER_SIZE] = {0};
      STR_TO_VARSTR(str, "ctbidx");

      code = colDataSetVal(pColInfo, rowIndex, str, false);
      QUERY_CHECK_CODE(code, lino, _end);
    } else if (FUNCTION_TYPE_TBUID == pExprInfo->pExpr->_function.functionType) {
      code = colDataSetVal(pColInfo, rowIndex, (char*)&pUidTagInfo->uid, false);
      QUERY_CHECK_CODE(code, lino, _end);
    } else if (FUNCTION_TYPE_VGID == pExprInfo->pExpr->_function.functionType) {
      code = colDataSetVal(pColInfo, rowIndex, (char*)&pOperator->pTaskInfo->id.vgId, false);
      QUERY_CHECK_CODE(code, lino, _end);
    }
  } else {
    STagVal tagVal = {0};
    tagVal.cid = pExprInfo->base.pParam[0].pCol->colId;
    if (pUidTagInfo->pTagVal == NULL) {
      colDataSetNULL(pColInfo, rowIndex);
    } else {
      const char* p = pAPI->metaFn.extractTagVal(pUidTagInfo->pTagVal, pColInfo->info.type, &tagVal);

      if (p == NULL || (pColInfo->info.type == TSDB_DATA_TYPE_JSON && ((STag*)p)->nTag == 0)) {
        colDataSetNULL(pColInfo, rowIndex);
      } else if (pColInfo->info.type == TSDB_DATA_TYPE_JSON) {
        code = colDataSetVal(pColInfo, rowIndex, p, false);
        QUERY_CHECK_CODE(code, lino, _end);
      } else if (IS_VAR_DATA_TYPE(pColInfo->info.type)) {
        if (IS_STR_DATA_BLOB(pColInfo->info.type)) {
          QUERY_CHECK_CODE(code = TSDB_CODE_BLOB_NOT_SUPPORT_TAG, lino, _end);
        }
        char* tmp = taosMemoryMalloc(tagVal.nData + VARSTR_HEADER_SIZE + 1);
        QUERY_CHECK_NULL(tmp, code, lino, _end, terrno);

        varDataSetLen(tmp, tagVal.nData);
        memcpy(tmp + VARSTR_HEADER_SIZE, tagVal.pData, tagVal.nData);
        code = colDataSetVal(pColInfo, rowIndex, tmp, false);
        taosMemoryFree(tmp);
        QUERY_CHECK_CODE(code, lino, _end);
      } else {
        code = colDataSetVal(pColInfo, rowIndex, (const char*)&tagVal.i64, false);
        QUERY_CHECK_CODE(code, lino, _end);
      }
    }
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t tagScanFillResultBlock(SOperatorInfo* pOperator, SSDataBlock* pRes, SArray* aUidTags,
                                      SArray* aFilterIdxs, bool ignoreFilterIdx, SStorageAPI* pAPI) {
  int32_t       code = TSDB_CODE_SUCCESS;
  int32_t       lino = 0;
  STagScanInfo* pInfo = pOperator->info;
  SExprInfo*    pExprInfo = &pOperator->exprSupp.pExprInfo[0];
  if (!ignoreFilterIdx) {
    size_t szTables = taosArrayGetSize(aFilterIdxs);
    for (int i = 0; i < szTables; ++i) {
      int32_t       idx = *(int32_t*)taosArrayGet(aFilterIdxs, i);
      STUidTagInfo* pUidTagInfo = taosArrayGet(aUidTags, idx);
      QUERY_CHECK_NULL(pUidTagInfo, code, lino, _end, terrno);
      for (int32_t j = 0; j < pOperator->exprSupp.numOfExprs; ++j) {
        SColumnInfoData* pDst = taosArrayGet(pRes->pDataBlock, pExprInfo[j].base.resSchema.slotId);
        QUERY_CHECK_NULL(pDst, code, lino, _end, terrno);
        code = tagScanFillOneCellWithTag(pOperator, pUidTagInfo, &pExprInfo[j], pDst, i, pAPI, pInfo->readHandle.vnode);
        QUERY_CHECK_CODE(code, lino, _end);
      }
    }
  } else {
    size_t szTables = taosArrayGetSize(aUidTags);
    for (int i = 0; i < szTables; ++i) {
      STUidTagInfo* pUidTagInfo = taosArrayGet(aUidTags, i);
      QUERY_CHECK_NULL(pUidTagInfo, code, lino, _end, terrno);
      for (int32_t j = 0; j < pOperator->exprSupp.numOfExprs; ++j) {
        SColumnInfoData* pDst = taosArrayGet(pRes->pDataBlock, pExprInfo[j].base.resSchema.slotId);
        QUERY_CHECK_NULL(pDst, code, lino, _end, terrno);
        code = tagScanFillOneCellWithTag(pOperator, pUidTagInfo, &pExprInfo[j], pDst, i, pAPI, pInfo->readHandle.vnode);
        QUERY_CHECK_CODE(code, lino, _end);
      }
    }
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t doTagScanFromCtbIdxNext(SOperatorInfo* pOperator, SSDataBlock** ppRes) {
  int32_t        code = TSDB_CODE_SUCCESS;
  int32_t        lino = 0;
  SExecTaskInfo* pTaskInfo = pOperator->pTaskInfo;
  SStorageAPI*   pAPI = &pTaskInfo->storageAPI;

  STagScanInfo* pInfo = pOperator->info;
  SSDataBlock*  pRes = pInfo->pRes;

  QRY_PARAM_CHECK(ppRes);

  if (pOperator->status == OP_EXEC_DONE) {
    return TSDB_CODE_SUCCESS;
  }
  blockDataCleanup(pRes);

  if (pInfo->pCtbCursor == NULL) {
    pInfo->pCtbCursor = pAPI->metaFn.openCtbCursor(pInfo->readHandle.vnode, pInfo->suid, 1, pInfo->readHandle.txnId);
    QUERY_CHECK_NULL(pInfo->pCtbCursor, code, lino, _end, terrno);
  } else {
    code = pAPI->metaFn.resumeCtbCursor(pInfo->pCtbCursor, 0);
    QUERY_CHECK_CODE(code, lino, _end);
  }

  SArray* aUidTags = pInfo->aUidTags;
  SArray* aFilterIdxs = pInfo->aFilterIdxs;
  int32_t count = 0;
  bool    ctbCursorFinished = false;
  while (1) {
    taosArrayClearEx(aUidTags, tagScanFreeUidTag);
    taosArrayClear(aFilterIdxs);

    int32_t numTables = 0;
    while (numTables < pOperator->resultInfo.capacity) {
      SMCtbCursor* pCur = pInfo->pCtbCursor;
      tb_uid_t     uid = pAPI->metaFn.ctbCursorNext(pInfo->pCtbCursor);
      if (uid == 0) {
        ctbCursorFinished = true;
        break;
      }
      if (pOperator->exprSupp.numOfExprs == 0 && pInfo->pTagCond == NULL) {
        // No scan columns are requested; only the number of child tables is needed.
        ++numTables;
        continue;
      }
      STUidTagInfo info = {.uid = uid, .pTagVal = NULL};
      info.pTagVal = taosMemoryMalloc(pCur->vLen);
      QUERY_CHECK_NULL(info.pTagVal, code, lino, _end, terrno);

      memcpy(info.pTagVal, pCur->pVal, pCur->vLen);
      void* tmp = taosArrayPush(aUidTags, &info);
      QUERY_CHECK_NULL(tmp, code, lino, _end, terrno);
      ++numTables;
    }

    if (numTables == 0) {
      break;
    }
    bool ignoreFilterIdx = true;
    if (pInfo->pTagCond != NULL) {
      ignoreFilterIdx = false;
      code = tagScanFilterByTagCond(aUidTags, pInfo->pTagCond, aFilterIdxs, pInfo->readHandle.vnode, pAPI, pInfo, pTaskInfo->pStreamRuntimeInfo);
      QUERY_CHECK_CODE(code, lino, _end);
    } else {
      ignoreFilterIdx = true;
    }

    if (pOperator->exprSupp.numOfExprs > 0) {
      code = tagScanFillResultBlock(pOperator, pRes, aUidTags, aFilterIdxs, ignoreFilterIdx, pAPI);
      QUERY_CHECK_CODE(code, lino, _end);
    }

    if (!ignoreFilterIdx) {
      // Tag filtering requires aUidTags even when no output columns are requested.
      count = (int32_t)taosArrayGetSize(aFilterIdxs);
    } else if (pOperator->exprSupp.numOfExprs == 0) {
      count = numTables;
    } else {
      count = (int32_t)taosArrayGetSize(aUidTags);
    }

    if (count != 0) {
      break;
    }
  }

  if (count > 0) {
    pAPI->metaFn.pauseCtbCursor(pInfo->pCtbCursor);
  }
  if (count == 0 || ctbCursorFinished) {
    pAPI->metaFn.closeCtbCursor(pInfo->pCtbCursor);
    pInfo->pCtbCursor = NULL;
    setOperatorCompleted(pOperator);
  }

  pRes->info.rows = count;
  // A tag scan materializes one row per table, possibly across partitions.
  pRes->info.dataLoad = 1;
  bool bLimitReached = applyLimitOffset(&pInfo->limitInfo, pRes, pTaskInfo);
  if (bLimitReached) {
    setOperatorCompleted(pOperator);
  }

  (*ppRes) = (pRes->info.rows == 0) ? NULL : pInfo->pRes;

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    pTaskInfo->code = code;
    T_LONG_JMP(pTaskInfo->env, code);
  }

  return code;
}

static int32_t createTagScanTableListInfoFromParam(SOperatorInfo* pOperator) {
  STagScanInfo*          pInfo = pOperator->info;
  SExecTaskInfo*         pTaskInfo = pOperator->pTaskInfo;
  int32_t                code = 0;
  STableListInfo*        pListInfo = pInfo->pTableListInfo;
  STagScanOperatorParam* pParam = (STagScanOperatorParam*)pOperator->pOperatorGetParam->value;
  tb_uid_t               pUid = pParam->vcUid;

  // qDebug("vgId:%d add total %d dynamic tables to scan, tableSeq:%d, exist num:%" PRId64 ", operator status:%d",
  //        pTaskInfo->id.vgId, num, pParam->tableSeq, (int64_t)taosArrayGetSize(pListInfo->pTableList),
  //        pOperator->status);

  STableKeyInfo info = {.groupId = 0};

  int32_t tableIdx = 0;
  taosHashClear(pListInfo->map);
  taosArrayClear(pListInfo->pTableList);

  if (taosHashPut(pListInfo->map, &pUid, sizeof(uint64_t), &tableIdx, sizeof(int32_t))) {
    if (TSDB_CODE_DUP_KEY == terrno) {
    } else {
      return terrno;
    }
  }

  info.uid = pUid;
  void* p = taosArrayPush(pListInfo->pTableList, &info);
  if (p == NULL) {
    return terrno;
  }

  qDebug("add dynamic table scan uid:%" PRIu64 ", %s", info.uid, GET_TASKID(pTaskInfo));

  return code;
}

static int32_t tagScanResolveVirtualBatch(SOperatorInfo* pOperator, int32_t size) {
  STagScanInfo*  pInfo = pOperator->info;
  SStorageAPI*   pAPI = &pOperator->pTaskInfo->storageAPI;
  int32_t        code = TSDB_CODE_SUCCESS;
  int32_t        lino = 0;
  int32_t        end = TMIN(size, pInfo->curPos + pOperator->resultInfo.capacity);

  taosArrayClearEx(pInfo->aUidTags, tagScanFreeUidTag);
  pInfo->virtualTagBatchStart = pInfo->curPos;
  if (taosArrayGetSize(pInfo->pVirtualTagCols) == 0) return TSDB_CODE_SUCCESS;
  for (int32_t i = pInfo->curPos; i < end; ++i) {
    STableKeyInfo* pTable = tableListGetInfo(pInfo->pTableListInfo, i);
    QUERY_CHECK_NULL(pTable, code, lino, _end, terrno);
    STUidTagInfo tag = {.uid = pTable->uid};
    QUERY_CHECK_NULL(taosArrayPush(pInfo->aUidTags, &tag), code, lino, _end, terrno);
  }
  code = pAPI->metaFn.getTableTagsByUidVersion(pInfo->readHandle.vnode, pInfo->suid, pInfo->aUidTags, -1,
                                                    pInfo->readHandle.txnId);
  QUERY_CHECK_CODE(code, lino, _end);
  code = resolveQueryVirtualTags(pInfo->pVirtualTagCtx, pInfo->aUidTags, pInfo->pVirtualTagCols);
_end:
  if (code != TSDB_CODE_SUCCESS) qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  return code;
}

static int32_t doTagScanFromMetaEntryNext(SOperatorInfo* pOperator, SSDataBlock** ppRes) {
  int32_t       code = TSDB_CODE_SUCCESS;
  int32_t       lino = 0;
  STagScanInfo* pInfo = pOperator->info;
  if (pOperator->pOperatorGetParam) {
    pOperator->dynamicTask = true;
    pInfo->curPos = 0;
    code = createTagScanTableListInfoFromParam(pOperator);
    freeOperatorParam(pOperator->pOperatorGetParam, OP_GET_PARAM);
    pOperator->pOperatorGetParam = NULL;
    QUERY_CHECK_CODE(code, lino, _end);

    if (pOperator->status == OP_EXEC_DONE) {
      pOperator->status = OP_OPENED;
    }
  }

  if (pOperator->status == OP_EXEC_DONE) {
    (*ppRes) = NULL;
    return code;
  }

  SExecTaskInfo* pTaskInfo = pOperator->pTaskInfo;
  SStorageAPI*   pAPI = &pTaskInfo->storageAPI;

  SSDataBlock* pRes = pInfo->pRes;
  blockDataCleanup(pRes);

  int32_t size = 0;
  code = tableListGetSize(pInfo->pTableListInfo, &size);
  QUERY_CHECK_CODE(code, lino, _end);

  if (size == 0) {
    setTaskStatus(pTaskInfo, TASK_COMPLETED);
    (*ppRes) = NULL;
    return code;
  }

  pRes->info.rows = 0;
  do {
    // Resolve before taking the metadata reader lock: chain resolution can take
    // nested metadata locks and issue RPCs to source vnodes.
    int32_t batchEnd = size;
    if (pInfo->isVirtualStable) {
      code = tagScanResolveVirtualBatch(pOperator, size);
      QUERY_CHECK_CODE(code, lino, _end);
      batchEnd = TMIN(size, pInfo->curPos + pOperator->resultInfo.capacity);
    }

    SMetaReader mr = {0};
    pAPI->metaReaderFn.initReader(&mr, pInfo->readHandle.vnode, META_READER_LOCK, &pAPI->metaFn, pInfo->readHandle.txnId);
    while (pInfo->curPos < batchEnd && pRes->info.rows < pOperator->resultInfo.capacity) {
      code = doTagScanOneTable(pOperator, pRes, &mr, &pTaskInfo->storageAPI);
      if (code != TSDB_CODE_OUT_OF_MEMORY && code != TSDB_CODE_QRY_REACH_QMEM_THRESHOLD &&
          code != TSDB_CODE_QRY_QUERY_MEM_EXHAUSTED) {
        // ignore other error
        code = TSDB_CODE_SUCCESS;
      }
      if (code != TSDB_CODE_SUCCESS) {
        pAPI->metaReaderFn.clearReader(&mr);
        QUERY_CHECK_CODE(code, lino, _end);
      }

      if (++pInfo->curPos >= size) {
        setOperatorCompleted(pOperator);
      }
    }
    pAPI->metaReaderFn.clearReader(&mr);
    // Missing children must not advance beyond the resolved batch or make an
    // empty intermediate block look like the end of the entire scan.
  } while (pRes->info.rows == 0 && pInfo->curPos < size);

  pRes->info.dataLoad = 1;
  bool bLimitReached = applyLimitOffset(&pInfo->limitInfo, pRes, pTaskInfo);
  if (bLimitReached) {
    setOperatorCompleted(pOperator);
  }

  // qDebug("QInfo:0x%" PRIx64 ", create tag values results completed, rows:%d", GET_TASKID(pRuntimeEnv), count);
  if (pOperator->status == OP_EXEC_DONE) {
    setTaskStatus(pTaskInfo, TASK_COMPLETED);
  }

  (*ppRes) = (pRes->info.rows == 0) ? NULL : pInfo->pRes;
_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    pTaskInfo->code = code;
    T_LONG_JMP(pTaskInfo->env, code);
  }
  return code;
}

static void destroyTagScanOperatorInfo(void* param) {
  STagScanInfo* pInfo = (STagScanInfo*)param;
  if (pInfo->pCtbCursor != NULL && pInfo->pStorageAPI != NULL) {
    pInfo->pStorageAPI->metaFn.closeCtbCursor(pInfo->pCtbCursor);
  }
  taosHashCleanup(pInfo->filterCtx.colHash);
  taosArrayDestroy(pInfo->filterCtx.cInfoList);
  taosArrayDestroy(pInfo->aFilterIdxs);
  taosArrayDestroyEx(pInfo->aUidTags, tagScanFreeUidTag);
  taosArrayDestroy(pInfo->pVirtualTagCols);
  if (pInfo->pVirtualTagCtx != NULL) {
    clearQueryTagRefContext(pInfo->pVirtualTagCtx);
    taosMemoryFree(pInfo->pVirtualTagCtx);
  }

  blockDataDestroy(pInfo->pRes);
  taosArrayDestroy(pInfo->matchInfo.pList);
  if (pInfo->pTableRuntime != NULL) {
    /* The runtime owns the legacy table list built from the immutable slice. */
    pInfo->pTableListInfo = NULL;
    qDestroyScanTableRuntime(pInfo->pTableRuntime);
    pInfo->pTableRuntime = NULL;
  } else {
    tableListDestroy(pInfo->pTableListInfo);
  }

  pInfo->pRes = NULL;
  pInfo->pTableListInfo = NULL;
  taosMemoryFreeClear(param);
}

static int32_t resetTagScanOperatorState(SOperatorInfo* pOper) {
  int32_t         code = TSDB_CODE_SUCCESS;
  STagScanInfo*   pInfo = pOper->info;

  pOper->status = OP_NOT_OPENED;
  STagScanPhysiNode* pTagScanNode = (STagScanPhysiNode*)pOper->pPhyNode;
  if (pInfo->pVirtualTagCtx != NULL) {
    clearQueryTagRefContext(pInfo->pVirtualTagCtx);
    code = initQueryTagRefContext(pInfo->pVirtualTagCtx, &pInfo->readHandle, pOper->pTaskInfo,
                                  pTagScanNode->scan.tableName.acctId, &pInfo->virtualTagEpSet);
    if (code != TSDB_CODE_SUCCESS) return code;
  }
  if (pTagScanNode->onlyMetaCtbIdx) {
      SExecTaskInfo* pTaskInfo = pOper->pTaskInfo;
      SStorageAPI*   pAPI = &pTaskInfo->storageAPI;
      pAPI->metaFn.closeCtbCursor(pInfo->pCtbCursor);
      pInfo->pCtbCursor = NULL;
  } else {
      pInfo->curPos = 0;
  }

  return code;
}

int32_t createTagScanOperatorInfo(SReadHandle* pReadHandle, STagScanPhysiNode* pTagScanNode,
                                  STableListInfo* pTableListInfo, SNode* pTagCond, SNode* pTagIndexCond,
                                  SExecTaskInfo* pTaskInfo, SOperatorInfo** pOptrInfo) {
  QRY_PARAM_CHECK(pOptrInfo);

  int32_t         code = TSDB_CODE_SUCCESS;
  int32_t         lino = 0;
  SScanPhysiNode* pPhyNode = (SScanPhysiNode*)pTagScanNode;
  STagScanInfo*   pInfo = taosMemoryCalloc(1, sizeof(STagScanInfo));
  SOperatorInfo*  pOperator = taosMemoryCalloc(1, sizeof(SOperatorInfo));
  if (pInfo == NULL || pOperator == NULL) {
    code = terrno;
    goto _error;
  }
  initOperatorCostInfo(pOperator);
  pOperator->pPhyNode = pTagScanNode;
  SDataBlockDescNode* pDescNode = pPhyNode->node.pOutputDataBlockDesc;

  int32_t    numOfExprs = 0;
  SExprInfo* pExprInfo = NULL;

  code = createExprInfo(pPhyNode->pScanPseudoCols, NULL, &pExprInfo, &numOfExprs);
  QUERY_CHECK_CODE(code, lino, _error);

  code = initExprSupp(&pOperator->exprSupp, pExprInfo, numOfExprs, &pTaskInfo->storageAPI.functionStore);
  QUERY_CHECK_CODE(code, lino, _error);

  int32_t num = 0;
  code = extractColMatchInfo(pPhyNode->pScanPseudoCols, pDescNode, &num, COL_MATCH_FROM_COL_ID, &pInfo->matchInfo);
  QUERY_CHECK_CODE(code, lino, _error);

  pInfo->pTagCond = pTagCond;
  pInfo->pTagIndexCond = pTagIndexCond;
  pInfo->suid = pPhyNode->suid;
  pInfo->pStorageAPI = &pTaskInfo->storageAPI;

  pInfo->pTableListInfo = pTableListInfo;
  pInfo->pRes = createDataBlockFromDescNode(pDescNode);
  QUERY_CHECK_NULL(pInfo->pRes, code, lino, _error, terrno);

  pInfo->readHandle = *pReadHandle;
  pInfo->curPos = 0;

  initLimitInfo(pPhyNode->node.pLimit, pPhyNode->node.pSlimit, &pInfo->limitInfo);
  setOperatorInfo(pOperator, "TagScanOperator", QUERY_NODE_PHYSICAL_PLAN_TAG_SCAN, false, OP_NOT_OPENED, pInfo,
                  pTaskInfo);
  initResultSizeInfo(&pOperator->resultInfo, 4096);
  code = blockDataEnsureCapacity(pInfo->pRes, pOperator->resultInfo.capacity);
  QUERY_CHECK_CODE(code, lino, _error);

  if (pReadHandle->vnode != NULL && pTaskInfo->execModel == OPTR_EXEC_MODEL_BATCH &&
      pTaskInfo->pStreamRuntimeInfo == NULL &&
      pTaskInfo->storageAPI.metaFn.isVirtualSuperTable != NULL) {
    pInfo->isVirtualStable = pTaskInfo->storageAPI.metaFn.isVirtualSuperTable(
        pReadHandle->vnode, pInfo->suid, pReadHandle->txnId);
  }
  if (pInfo->isVirtualStable) {
    pInfo->aUidTags = taosArrayInit(pOperator->resultInfo.capacity, sizeof(STUidTagInfo));
    QUERY_CHECK_NULL(pInfo->aUidTags, code, lino, _error, terrno);
    pInfo->pVirtualTagCtx = taosMemoryCalloc(1, sizeof(SRefChainCtx));
    QUERY_CHECK_NULL(pInfo->pVirtualTagCtx, code, lino, _error, terrno);
    code = initQueryTagRefContext(pInfo->pVirtualTagCtx, pReadHandle, pTaskInfo, pPhyNode->tableName.acctId,
                                  &pInfo->virtualTagEpSet);
    QUERY_CHECK_CODE(code, lino, _error);
    pInfo->pVirtualTagCols = taosArrayInit(numOfExprs, sizeof(SColumnInfo));
    QUERY_CHECK_NULL(pInfo->pVirtualTagCols, code, lino, _error, terrno);
    for (int32_t i = 0; i < numOfExprs; ++i) {
      if (pExprInfo[i].pExpr->nodeType == QUERY_NODE_COLUMN) {
        col_id_t colId = pExprInfo[i].base.pParam[0].pCol->colId;
        if (colId >= 0) {
          SColumnInfoData* pCol = taosArrayGet(pInfo->pRes->pDataBlock, pExprInfo[i].base.resSchema.slotId);
          QUERY_CHECK_NULL(pCol, code, lino, _error, terrno);
          SColumnInfo info = pCol->info;
          info.colId = colId;
          QUERY_CHECK_NULL(taosArrayPush(pInfo->pVirtualTagCols, &info), code, lino, _error, terrno);
        }
      }
    }
  }

  if (pTagScanNode->onlyMetaCtbIdx) {
    pInfo->aUidTags = taosArrayInit(pOperator->resultInfo.capacity, sizeof(STUidTagInfo));
    QUERY_CHECK_NULL(pInfo->aUidTags, code, lino, _error, terrno);

    pInfo->aFilterIdxs = taosArrayInit(pOperator->resultInfo.capacity, sizeof(int32_t));
    QUERY_CHECK_NULL(pInfo->aFilterIdxs, code, lino, _error, terrno);

    pInfo->filterCtx.colHash =
        taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_SMALLINT), false, HASH_NO_LOCK);
    QUERY_CHECK_NULL(pInfo->filterCtx.colHash, code, lino, _error, terrno);

    pInfo->filterCtx.cInfoList = taosArrayInit(4, sizeof(SColumnInfo));
    QUERY_CHECK_NULL(pInfo->filterCtx.cInfoList, code, lino, _error, terrno);

    if (pInfo->pTagCond != NULL) {
      /* Rewrite the operator's own condition (a local copy of the pointer would leave the
       * operated-on tree unbound, and the scalar would read stale slots). */
      nodesRewriteExprPostOrder(&pInfo->pTagCond, tagScanRewriteTagColumn, (void*)&pInfo->filterCtx);
    }
  }
  __optr_fn_t tagScanNextFn = (pTagScanNode->onlyMetaCtbIdx) ? doTagScanFromCtbIdxNext : doTagScanFromMetaEntryNext;
  pOperator->fpSet = createOperatorFpSet(optrDummyOpenFn, tagScanNextFn, NULL, destroyTagScanOperatorInfo,
                                         optrDefaultBufFn, NULL, optrDefaultGetNextExtFn, NULL);
  setOperatorResetStateFn(pOperator, resetTagScanOperatorState);

  // The tag scan refills pRes in place on every round, so a handed-off block needs a replacement.
  optrRegisterResField(pOperator, &pInfo->pRes);

  *pOptrInfo = pOperator;
  return code;

_error:
  if (pInfo) {
    pInfo->pTableListInfo = NULL;
  }

  if (pInfo != NULL) destroyTagScanOperatorInfo(pInfo);
  if (pOperator != NULL) {
    pOperator->info = NULL;
    destroyOperator(pOperator);
  }
  return code;
}

// table merge scan operator

static int32_t subTblRowCompareTsFn(const void* pLeft, const void* pRight, void* param) {
  int32_t                 left = *(int32_t*)pLeft;
  int32_t                 right = *(int32_t*)pRight;
  STmsSubTablesMergeInfo* pInfo = (STmsSubTablesMergeInfo*)param;

  int32_t leftIdx = pInfo->aInputs[left].rowIdx;
  int32_t rightIdx = pInfo->aInputs[right].rowIdx;

  if (leftIdx == -1) {
    return 1;
  } else if (rightIdx == -1) {
    return -1;
  }

  int64_t leftTs = pInfo->aInputs[left].currentTs;
  int64_t rightTs = pInfo->aInputs[right].currentTs;
  int32_t ret = leftTs > rightTs ? 1 : ((leftTs < rightTs) ? -1 : 0);
  if (pInfo->pTsOrderInfo->order == TSDB_ORDER_DESC) {
    ret = -1 * ret;
  }
  return ret;
}

static int32_t subTblRowCompareTsPkFn(const void* pLeft, const void* pRight, void* param) {
  int32_t                 left = *(int32_t*)pLeft;
  int32_t                 right = *(int32_t*)pRight;
  STmsSubTablesMergeInfo* pInfo = (STmsSubTablesMergeInfo*)param;

  int32_t leftIdx = pInfo->aInputs[left].rowIdx;
  int32_t rightIdx = pInfo->aInputs[right].rowIdx;

  if (leftIdx == -1) {
    return 1;
  } else if (rightIdx == -1) {
    return -1;
  }

  int64_t leftTs = pInfo->aInputs[left].currentTs;
  int64_t rightTs = pInfo->aInputs[right].currentTs;
  int32_t ret = leftTs > rightTs ? 1 : ((leftTs < rightTs) ? -1 : 0);
  if (pInfo->pTsOrderInfo->order == TSDB_ORDER_DESC) {
    ret = -1 * ret;
  }
  if (ret == 0 && pInfo->pPkOrderInfo) {
    bool leftBoundary = pInfo->aInputs[left].atFilesetEnd;
    bool rightBoundary = pInfo->aInputs[right].atFilesetEnd;
    if (leftBoundary || rightBoundary) {
      return leftBoundary - rightBoundary;
    }
    ret = tsortComparBlockCell(pInfo->aInputs[left].pInputBlock, pInfo->aInputs[right].pInputBlock, leftIdx, rightIdx,
                               pInfo->pPkOrderInfo);
  }
  return ret;
}

int32_t dumpQueryTableCond(const SQueryTableDataCond* src, SQueryTableDataCond* dst) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  memcpy((void*)dst, (void*)src, sizeof(SQueryTableDataCond));
  dst->colList = NULL;
  dst->pSlotList = NULL;
  dst->pFilterInputColIds = NULL;
  dst->pLastInputColIds = NULL;
  dst->allowLastScanTail = false;

  if (src->numOfCols > 0) {
    dst->colList = taosMemoryCalloc(src->numOfCols, sizeof(SColumnInfo));
    QUERY_CHECK_NULL(dst->colList, code, lino, _end, terrno);
    memcpy(dst->colList, src->colList, src->numOfCols * sizeof(SColumnInfo));

    if (src->pSlotList != NULL) {
      dst->pSlotList = taosMemoryMalloc(src->numOfCols * sizeof(int32_t));
      QUERY_CHECK_NULL(dst->pSlotList, code, lino, _end, terrno);
      memcpy(dst->pSlotList, src->pSlotList, src->numOfCols * sizeof(int32_t));
    }
  }

  if (src->pFilterInputColIds != NULL) {
    dst->pFilterInputColIds = taosArrayDup(src->pFilterInputColIds, NULL);
    QUERY_CHECK_NULL(dst->pFilterInputColIds, code, lino, _end, terrno);
  }
  if (src->pLastInputColIds != NULL) {
    dst->pLastInputColIds = taosArrayDup(src->pLastInputColIds, NULL);
    QUERY_CHECK_NULL(dst->pLastInputColIds, code, lino, _end, terrno);
  }
  dst->allowLastScanTail = src->allowLastScanTail;

_end:
  if (code != TSDB_CODE_SUCCESS) {
    cleanupQueryTableDataCond(dst);
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

/*
 * Flush the reader's accumulated I/O stats into the recorder before closing it.
 * The stats are dropped together with the reader on close, so every close site
 * must go through this helper or EXPLAIN ANALYZE under-reports the scan cost.
 */
static int32_t flushAndCloseTmsReader(STableScanBase* pBase, STsdbReader** ppReader, bool sharedReader) {
  if (*ppReader == NULL) {
    return TSDB_CODE_SUCCESS;
  }
  if (sharedReader) {
    if (*ppReader != pBase->dataReader) {
      qError("shared Table Merge Reader identity differs from Table Scan base Reader");
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
    return closeTableScanReader(pBase);
  }

  if (pBase->readerAPI.tsdReaderClose != NULL) {
    pBase->readerAPI.tsdReaderSetExecInfo(*ppReader, &pBase->readRecorder);
    pBase->readerAPI.tsdReaderClose(*ppReader);
    *ppReader = NULL;
  }
  return TSDB_CODE_SUCCESS;
}

#if defined(BUILD_TEST)
int32_t scanTestFlushAndCloseTmsReader(STableScanBase* pBase, STsdbReader** ppReader, bool sharedReader) {
  return flushAndCloseTmsReader(pBase, ppReader, sharedReader);
}
#endif

static int32_t resetTableMergeReader(STableMergeScanInfo* pInfo, bool reuseReader) {
  if (!reuseReader) {
    return flushAndCloseTmsReader(&pInfo->base, &pInfo->base.dataReader, true);
  }
  return TSDB_CODE_SUCCESS;
}

#if defined(BUILD_TEST)
void scanTestResetTableMergeReader(STableMergeScanInfo* pInfo, bool reuseReader) {
  (void)resetTableMergeReader(pInfo, reuseReader);
}
#endif

// Copy the rows of the aligned block into the reader-owned block of one
// sub-table input.  The reader keeps writing into that block, so it must not be
// replaced by the stage's buffer.
static int32_t copyAlignedBlockToReaderBlock(SSDataBlock* pDst, const SSDataBlock* pSrc) {
  blockDataCleanup(pDst);
  int32_t code = blockDataMerge(pDst, pSrc);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  pDst->info.id = pSrc->info.id;
  pDst->info.window = pSrc->info.window;
  pDst->info.scanFlag = pSrc->info.scanFlag;
  pDst->info.dataLoad = pSrc->info.dataLoad;
  return TSDB_CODE_SUCCESS;
}

static bool isParaSubTableCondCutoffApplicable(const SQueryTableDataCond* pCond);
static bool applyParaCutoffToOpenWindow(const STmsSubTablesMergeInfo* pSubTblsInfo,
                                        const SQueryTableDataCond* pCond,
                                        STimeWindow* pWin);
static void observeParaSubTableFetchedBlock(const SOperatorInfo* pOperator, const STableMergeScanInfo* pInfo,
                                            STmsSubTablesMergeInfo* pSubTblsInfo, const SSDataBlock* pBlock);

static int32_t fetchNextSubTableBlockFromReader(SOperatorInfo* pOperator, STmsSubTableInput* pInput,
                                                bool* pSubTableHasBlock) {
  int32_t code = 0;
  int32_t lino = 0;

  STableMergeScanInfo*    pInfo = pOperator->info;
  SReadHandle*            pHandle = &pInfo->base.readHandle;
  STmsSubTablesMergeInfo* pSubTblsInfo = pInfo->pSubTablesMergeInfo;
  SExecTaskInfo*          pTaskInfo = pOperator->pTaskInfo;
  const SStorageAPI*      pAPI = &pTaskInfo->storageAPI;

  blockDataCleanup(pInput->pReaderBlock);
  if (!pInput->bInMemReader) {
    STimeWindow original = pInput->tblCond.twindows;
    code = prepareScanRemoteWindow(&pInfo->base, &pInput->tblCond.twindows);
    if (code != TSDB_CODE_SUCCESS) {
      pInput->tblCond.twindows = original;
      QUERY_CHECK_CODE(code, lino, _end);
    }
    if (applyParaCutoffToOpenWindow(pSubTblsInfo, &pInput->tblCond, &pInput->tblCond.twindows)) {
      pInput->tblCond.twindows = original;
      *pSubTableHasBlock = false;
      pInfo->base.dataReader = NULL;
      return TSDB_CODE_SUCCESS;
    }
    code = pAPI->tsdReader.tsdReaderOpen(pHandle->vnode, &pInput->tblCond, pInput->pKeyInfo, 1, pInput->pReaderBlock,
                                         (void**)&pInput->pReader, GET_TASKID(pTaskInfo), NULL);
    pInput->tblCond.twindows = original;
    QUERY_CHECK_CODE(code, lino, _end);
  }

  pInfo->base.dataReader = pInput->pReader;

  while (true) {
    bool hasNext = false;
    if (pSubTblsInfo != NULL && pSubTblsInfo->pruningEnabled && pSubTblsInfo->hasCutoff &&
        isParaSubTableCondCutoffApplicable(&pInput->tblCond) &&
        pAPI->tsdReader.tsdNextDataBlockWithCutoff != NULL) {
      code = pAPI->tsdReader.tsdNextDataBlockWithCutoff(pInfo->base.dataReader, pSubTblsInfo->cutoffTs, &hasNext);
    } else {
      code = pAPI->tsdReader.tsdNextDataBlock(pInfo->base.dataReader, &hasNext);
    }
    if (code != 0) {
      // tsdNextDataBlock has already released the reader lock when it fails, do not release it again.
      pInfo->base.dataReader = NULL;
      QUERY_CHECK_CODE(code, lino, _end);
    }

    if (!hasNext || isTaskKilled(pTaskInfo)) {
      if (isTaskKilled(pTaskInfo)) {
        pAPI->tsdReader.tsdReaderReleaseDataBlock(pInfo->base.dataReader);
        pInfo->base.dataReader = NULL;
        QUERY_CHECK_CODE(code, lino, _end);
      }

      if (pInfo->pAlignStage != NULL) {
        // This table's input is over; publish the rows its NEXT still held so
        // the merge tree can consume the tail.
        QUERY_CHECK_NULL(pInput->pKeyInfo, code, lino, _end, TSDB_CODE_INVALID_PARA);
        SSDataBlock* pReady = NULL;
        code = seedPhysicalSeries(pOperator, &pInfo->base, &pInput->tblCond, pInfo->pAlignStage,
                                  pInput->pReaderBlock, pInput->pKeyInfo->uid, pInfo->base.scanFlag, false);
        QUERY_CHECK_CODE(code, lino, _end);
        code = alignStageFlushSeries(pInfo->pAlignStage, pInput->pKeyInfo->uid, &pReady);
        QUERY_CHECK_CODE(code, lino, _end);
        if (pReady != NULL) {
          code = copyAlignedBlockToReaderBlock(pInput->pReaderBlock, pReady);
          QUERY_CHECK_CODE(code, lino, _end);
          *pSubTableHasBlock = true;
          break;
        }
      }

      *pSubTableHasBlock = false;
      break;
    }

    if (pInput->tblCond.order == TSDB_ORDER_ASC) {
      pInput->tblCond.twindows.skey = pInput->pReaderBlock->info.window.ekey + 1;
    } else {
      pInput->tblCond.twindows.ekey = pInput->pReaderBlock->info.window.skey - 1;
    }

    uint32_t status = 0;
    code = loadDataBlock(pOperator, &pInfo->base, pInput->pReaderBlock, &status,
                         NULL);
    if (code != 0) {
      pInfo->base.dataReader = NULL;
      QUERY_CHECK_CODE(code, lino, _end);
    }

    if (status == FUNC_DATA_REQUIRED_ALL_FILTEROUT) {
      *pSubTableHasBlock = false;
      break;
    }
    if (status == FUNC_DATA_REQUIRED_FILTEROUT || pInput->pReaderBlock->info.rows == 0) {
      continue;
    }

    code = markTagGroupSeen(pInfo->base.pTableListInfo,
                            pInput->pReaderBlock->info.id.uid);
    QUERY_CHECK_CODE(code, lino, _end);
    if (pInfo->pAlignStage != NULL) {
      // Fill this per-table block before the merge tree interleaves its rows
      // with the other tables.
      QUERY_CHECK_NULL(pInput->pKeyInfo, code, lino, _end, TSDB_CODE_INVALID_PARA);
      pInput->pReaderBlock->info.id.groupId = pInput->pKeyInfo->groupId;
      pInput->pReaderBlock->info.id.baseGId = pInput->pKeyInfo->baseGId;
      pInput->pReaderBlock->info.scanFlag = (uint8_t)pInfo->base.scanFlag;
      SSDataBlock* pReady = NULL;
      code = seedPhysicalSeries(pOperator, &pInfo->base, &pInput->tblCond, pInfo->pAlignStage,
                                pInput->pReaderBlock, pInput->pKeyInfo->uid, pInfo->base.scanFlag, true);
      QUERY_CHECK_CODE(code, lino, _end);
      code = alignStageFeed(pInfo->pAlignStage, pInput->pKeyInfo->uid, (int8_t)pInfo->base.scanFlag,
                            pInput->pReaderBlock, &pReady);
      QUERY_CHECK_CODE(code, lino, _end);
      if (pReady == NULL) {
        continue;  // successor unknown yet; keep reading this table's blocks
      }
      code = copyAlignedBlockToReaderBlock(pInput->pReaderBlock, pReady);
      QUERY_CHECK_CODE(code, lino, _end);
    }

    *pSubTableHasBlock = true;
    break;
  }

  if (*pSubTableHasBlock) {
    QUERY_CHECK_NULL(pInput->pKeyInfo, code, lino, _end, TSDB_CODE_INVALID_PARA);
    pInput->pReaderBlock->info.id.groupId = pInput->pKeyInfo->groupId;
    pInput->pReaderBlock->info.id.baseGId = pInput->pKeyInfo->baseGId;
    observeParaSubTableFetchedBlock(pOperator, pInfo, pSubTblsInfo, pInput->pReaderBlock);
    /*
     * See getBlockForTableMergeScan: resultInfo.totalRows is the OUTPUT-row
     * counter (maintained by recordOpExecEnd). Adding sort-input rows here
     * double-counts and inflates EXPLAIN ANALYZE numOfRows to ~2x.
     */
  }
  if (!pInput->bInMemReader || !*pSubTableHasBlock) {
    code = flushAndCloseTmsReader(&pInfo->base, &pInput->pReader, false);
    QUERY_CHECK_CODE(code, lino, _end);
  }

  pInfo->base.dataReader = NULL;
  return TSDB_CODE_SUCCESS;
_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t setGroupStartEndIndex(STableMergeScanInfo* pInfo) {
  pInfo->bGroupProcessed = false;

  int32_t numOfTables = 0;
  int32_t code = tableListGetSize(pInfo->base.pTableListInfo, &numOfTables);
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
    return code;
  }

  int32_t i = pInfo->tableStartIndex + 1;
  for (; i < numOfTables; ++i) {
    STableKeyInfo* tableKeyInfo = tableListGetInfo(pInfo->base.pTableListInfo, i);
    if (!tableKeyInfo) {
      qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(terrno));
      return terrno;
    }
    if (tableKeyInfo->groupId != pInfo->groupId) {
      break;
    }
  }
  pInfo->tableEndIndex = i - 1;
  pInfo->base.emptyScanCursor = pInfo->tableStartIndex;
  if (pInfo->base.pTableListInfo->pEmptyGroupBitmap) {
    pInfo->pResBlock->info.blankFill = false;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t openSubTablesMergeSort(STmsSubTablesMergeInfo* pSubTblsInfo) {
  for (int32_t i = 0; i < pSubTblsInfo->numSubTables; ++i) {
    STmsSubTableInput* pInput = pSubTblsInfo->aInputs + i;
    if (pInput->rowIdx == -1) {
      continue;
    }

    if (pInput->type == SUB_TABLE_MEM_BLOCK) {
      pInput->rowIdx = 0;
      pInput->pageIdx = -1;
    }

    pInput->pInputBlock = (pInput->type == SUB_TABLE_MEM_BLOCK) ? pInput->pReaderBlock : pInput->pPageBlock;
    SColumnInfoData* col = taosArrayGet(pInput->pInputBlock->pDataBlock, pSubTblsInfo->pTsOrderInfo->slotId);
    if (!col) {
      qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(terrno));
      return terrno;
    }
    pInput->aTs = (int64_t*)col->pData;
    pInput->currentTs = pInput->aTs[pInput->rowIdx];
  }

  __merge_compare_fn_t mergeCompareFn = (!pSubTblsInfo->pPkOrderInfo) ? subTblRowCompareTsFn : subTblRowCompareTsPkFn;
  return tMergeTreeCreate(&pSubTblsInfo->pTree, pSubTblsInfo->numSubTables, pSubTblsInfo, mergeCompareFn);
}

static bool isParaSubTablesLimitPruningEnabled(const SOperatorInfo* pOperator,
                                               const STableMergeScanInfo* pInfo) {
  if (pOperator == NULL || pInfo == NULL || pOperator->pPhyNode == NULL) {
    return false;
  }
  const STableScanPhysiNode* pScanNode = (const STableScanPhysiNode*)pOperator->pPhyNode;
  return pScanNode->paraTablesSort && !pScanNode->scan.node.dynamicOp && !pOperator->dynamicTask &&
         pInfo->pAlignStage == NULL && pInfo->limitInfo.limit.limit >= 0;
}

// Returns remaining row budget for the current group: <0 if pruning is disabled
// or the remaining sum overflows int64_t, 0 when the group is exhausted, >0 otherwise.
static int64_t calcParaSubTablesRemBudget(const SOperatorInfo* pOperator,
                                          const STableMergeScanInfo* pInfo) {
  if (!isParaSubTablesLimitPruningEnabled(pOperator, pInfo)) {
    return -1;
  }
  int64_t limit = pInfo->limitInfo.limit.limit;
  int64_t outputRows = pInfo->limitInfo.numOfOutputRows;
  if (limit <= 0 || outputRows >= limit) {
    return 0;
  }
  int64_t needOutput = limit - outputRows;
  int64_t remOffset = (pInfo->limitInfo.remainOffset > 0) ? pInfo->limitInfo.remainOffset : 0;
  if (needOutput > INT64_MAX - remOffset) {
    return -1;
  }
  return needOutput + remOffset;
}

static bool isParaSubTableCondCutoffApplicable(const SQueryTableDataCond* pCond) {
  return pCond != NULL && pCond->type == TIMEWINDOW_RANGE_CONTAINED && !pCond->notLoadData;
}

static void tightenParaSubTablesCutoff(STmsSubTablesMergeInfo* pSubTblsInfo, int64_t candidateTs) {
  if (pSubTblsInfo == NULL || !pSubTblsInfo->pruningEnabled || pSubTblsInfo->pTsOrderInfo == NULL) {
    return;
  }
  bool asc = (pSubTblsInfo->pTsOrderInfo->order == TSDB_ORDER_ASC);
  if (!pSubTblsInfo->hasCutoff) {
    pSubTblsInfo->cutoffTs = candidateTs;
    pSubTblsInfo->hasCutoff = true;
    return;
  }
  if ((asc && candidateTs < pSubTblsInfo->cutoffTs) || (!asc && candidateTs > pSubTblsInfo->cutoffTs)) {
    pSubTblsInfo->cutoffTs = candidateTs;
  }
}

static bool applyParaCutoffToOpenWindow(const STmsSubTablesMergeInfo* pSubTblsInfo,
                                        const SQueryTableDataCond* pCond,
                                        STimeWindow* pWin) {
  if (pWin == NULL || pSubTblsInfo == NULL || !pSubTblsInfo->pruningEnabled || !pSubTblsInfo->hasCutoff ||
      !isParaSubTableCondCutoffApplicable(pCond)) {
    return false;
  }
  if (pCond->order == TSDB_ORDER_ASC) {
    if (pSubTblsInfo->cutoffTs < pWin->ekey) {
      pWin->ekey = pSubTblsInfo->cutoffTs;
    }
  } else {
    if (pSubTblsInfo->cutoffTs > pWin->skey) {
      pWin->skey = pSubTblsInfo->cutoffTs;
    }
  }
  return pWin->skey > pWin->ekey;
}

static void observeParaSubTableFetchedBlock(const SOperatorInfo* pOperator, const STableMergeScanInfo* pInfo,
                                            STmsSubTablesMergeInfo* pSubTblsInfo, const SSDataBlock* pBlock) {
  if (pSubTblsInfo == NULL || !pSubTblsInfo->pruningEnabled || pBlock == NULL || pBlock->info.rows <= 0 ||
      pSubTblsInfo->pTsOrderInfo == NULL) {
    return;
  }
  SColumnInfoData* tsCol = taosArrayGet(pBlock->pDataBlock, pSubTblsInfo->pTsOrderInfo->slotId);
  if (tsCol == NULL || tsCol->pData == NULL) {
    return;
  }
  const int64_t* aTs = (const int64_t*)tsCol->pData;
  int32_t        rows = (int32_t)pBlock->info.rows;
  if (rows > pSubTblsInfo->maxBlockRows) {
    pSubTblsInfo->maxBlockRows = rows;
  }

  int64_t remBudget = calcParaSubTablesRemBudget(pOperator, pInfo);
  if (remBudget > 0) {
    int64_t inFlightRows = (pSubTblsInfo->pTree != NULL && pInfo->pResBlock != NULL) ? pInfo->pResBlock->info.rows : 0;
    int64_t kRem = remBudget - inFlightRows;
    if (kRem >= 1 && (int64_t)rows >= kRem) {
      tightenParaSubTablesCutoff(pSubTblsInfo, aTs[(int32_t)(kRem - 1)]);
    }
  }
}

static void updateCutoffFromActiveSubTablesBeforeReplenish(const SOperatorInfo* pOperator,
                                                           const STableMergeScanInfo* pInfo,
                                                           STmsSubTablesMergeInfo* pSubTblsInfo,
                                                           int32_t chosenIdx) {
  if (pSubTblsInfo == NULL || !pSubTblsInfo->pruningEnabled ||
      pSubTblsInfo->pTsOrderInfo == NULL) {
    return;
  }
  int64_t remBudget = calcParaSubTablesRemBudget(pOperator, pInfo);
  if (remBudget <= 0) {
    return;
  }
  int64_t inFlightRows = (pInfo->pResBlock != NULL) ? pInfo->pResBlock->info.rows : 0;
  int64_t kRem = remBudget - inFlightRows;
  if (kRem <= 0 || kRem > pSubTblsInfo->maxBlockRows ||
      kRem > pSubTblsInfo->nextCutoffSearchRows) {
    return;
  }
  // Bound full-group checks logarithmically. New blocks still supply an
  // immediate bound when they contain enough rows.
  pSubTblsInfo->nextCutoffSearchRows = (int32_t)(kRem / 2);
  for (int32_t j = 0; j < pSubTblsInfo->numSubTables; ++j) {
    if (j == chosenIdx) {
      continue;
    }
    const STmsSubTableInput* pOther = pSubTblsInfo->aInputs + j;
    if (pOther->rowIdx < 0 || pOther->atFilesetEnd) {
      continue;
    }
    const SSDataBlock* pBlk = pOther->pInputBlock;
    if (pBlk->info.rows <= pOther->rowIdx) {
      continue;
    }
    int64_t unconsumed = pBlk->info.rows - (int64_t)pOther->rowIdx;
    if (unconsumed < kRem) {
      continue;
    }
    const int64_t* aTs = pOther->aTs;
    if (aTs == NULL) {
      SColumnInfoData* tsCol = taosArrayGet(pBlk->pDataBlock, pSubTblsInfo->pTsOrderInfo->slotId);
      if (tsCol == NULL || tsCol->pData == NULL) {
        continue;
      }
      aTs = (const int64_t*)tsCol->pData;
    }
    int64_t boundIdx = (int64_t)pOther->rowIdx + kRem - 1;
    if (boundIdx < 0 || boundIdx >= pBlk->info.rows || boundIdx > INT32_MAX) {
      continue;
    }
    tightenParaSubTablesCutoff(pSubTblsInfo, aTs[(int32_t)boundIdx]);
  }
}

static int32_t initSubTablesMergeInfo(SOperatorInfo* pOperator, STableMergeScanInfo* pInfo) {
  int32_t                 code = TSDB_CODE_SUCCESS;
  STmsSubTablesMergeInfo* pSubTblsInfo = taosMemoryCalloc(1, sizeof(STmsSubTablesMergeInfo));
  if (pSubTblsInfo == NULL) {
    return terrno;
  }
  pSubTblsInfo->pTsOrderInfo = taosArrayGet(pInfo->pSortInfo, 0);
  if (!pSubTblsInfo->pTsOrderInfo) {
    int32_t err = terrno;
    qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(err));
    taosMemoryFree(pSubTblsInfo);
    return err;
  }
  if (taosArrayGetSize(pInfo->pSortInfo) == 2) {
    pSubTblsInfo->pPkOrderInfo = taosArrayGet(pInfo->pSortInfo, 1);
    if (!pSubTblsInfo->pPkOrderInfo) {
      int32_t err = terrno;
      qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(err));
      taosMemoryFree(pSubTblsInfo);
      return err;
    }
  } else {
    pSubTblsInfo->pPkOrderInfo = NULL;
  }
  pSubTblsInfo->numSubTables = pInfo->tableEndIndex - pInfo->tableStartIndex + 1;
  pSubTblsInfo->aInputs = taosMemoryCalloc(pSubTblsInfo->numSubTables, sizeof(STmsSubTableInput));
  if (pSubTblsInfo->aInputs == NULL) {
    taosMemoryFree(pSubTblsInfo);
    return terrno;
  }
  int32_t bufPageSize = pInfo->bufPageSize;
  int32_t inMemSize = (pSubTblsInfo->numSubTables - pSubTblsInfo->numTableBlocksInMem) * bufPageSize;
  code = createDiskbasedBuf(&pSubTblsInfo->pBlocksBuf, pInfo->bufPageSize, inMemSize, "blocksExternalBuf", tsTempDir);
  if (code != TSDB_CODE_SUCCESS) {
    taosMemoryFree(pSubTblsInfo->aInputs);
    taosMemoryFree(pSubTblsInfo);
    return code;
  }
  pSubTblsInfo->numTableBlocksInMem = pSubTblsInfo->numSubTables;
  pSubTblsInfo->numInMemReaders = pSubTblsInfo->numSubTables;
  pSubTblsInfo->pruningEnabled = isParaSubTablesLimitPruningEnabled(pOperator, pInfo);
  pSubTblsInfo->hasCutoff = false;
  pSubTblsInfo->cutoffTs = 0;
  pSubTblsInfo->maxBlockRows = 0;
  pSubTblsInfo->nextCutoffSearchRows = INT32_MAX;
  pInfo->pSubTablesMergeInfo = pSubTblsInfo;
  return TSDB_CODE_SUCCESS;
}

/*
 * Resolve suid for one subtable and write it into query condition.
 *
 * @param pInfo Table-merge scan runtime info.
 * @param pAPI Storage API set.
 * @param uid Table uid to resolve.
 * @param pCond Query condition to update.
 *
 * @return TSDB_CODE_SUCCESS on success, otherwise error code.
 */
static int32_t setSubTableCondSuidByUid(STableMergeScanInfo* pInfo, SStorageAPI* pAPI, uint64_t uid,
                                        SQueryTableDataCond* pCond) {
  int32_t     code = TSDB_CODE_SUCCESS;
  int32_t     lino = 0;
  SMetaReader tableReader = {0};

  QUERY_CHECK_NULL(pInfo, code, lino, _end, TSDB_CODE_INVALID_PARA);
  QUERY_CHECK_NULL(pAPI, code, lino, _end, TSDB_CODE_INVALID_PARA);
  QUERY_CHECK_NULL(pCond, code, lino, _end, TSDB_CODE_INVALID_PARA);

  pAPI->metaReaderFn.initReader(&tableReader, pInfo->base.readHandle.vnode, META_READER_LOCK, &pAPI->metaFn, pInfo->base.readHandle.txnId);
  code = pAPI->metaReaderFn.getTableEntryByUid(&tableReader, uid);
  pAPI->metaReaderFn.readerReleaseLock(&tableReader);
  QUERY_CHECK_CODE(code, lino, _end);

  if (tableReader.me.type == TSDB_CHILD_TABLE) {
    pCond->suid = tableReader.me.ctbEntry.suid;
  } else if (tableReader.me.type == TSDB_NORMAL_TABLE) {
    pCond->suid = 0;
  } else {
    code = TSDB_CODE_INVALID_PARA;
    QUERY_CHECK_CODE(code, lino, _end);
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s, uid:%" PRIu64, __func__, lino, tstrerror(code), uid);
  }
  pAPI->metaReaderFn.clearReader(&tableReader);
  return code;
}

static int32_t initSubTableInputs(SOperatorInfo* pOperator, STableMergeScanInfo* pInfo) {
  int32_t        code = TSDB_CODE_SUCCESS;
  int32_t        lino = 0;
  SExecTaskInfo* pTaskInfo = pOperator->pTaskInfo;
  SReadHandle*   pHandle = &pInfo->base.readHandle;
  SStorageAPI*   pAPI = &pTaskInfo->storageAPI;

  STmsSubTablesMergeInfo* pSubTblsInfo = pInfo->pSubTablesMergeInfo;

  for (int32_t i = 0; i < pSubTblsInfo->numSubTables; ++i) {
    STmsSubTableInput* pInput = pSubTblsInfo->aInputs + i;
    pInput->type = SUB_TABLE_MEM_BLOCK;

    code = dumpQueryTableCond(&pInfo->base.cond, &pInput->tblCond);
    QUERY_CHECK_CODE(code, lino, _end);

    code = createOneDataBlock(pInfo->pResBlock, false, &pInput->pReaderBlock);
    QUERY_CHECK_CODE(code, lino, _end);

    code = createOneDataBlock(pInfo->pResBlock, false, &pInput->pPageBlock);
    QUERY_CHECK_CODE(code, lino, _end);

    STableKeyInfo* keyInfo = tableListGetInfo(pInfo->base.pTableListInfo, i + pInfo->tableStartIndex);
    pInput->pKeyInfo = keyInfo;
    QUERY_CHECK_NULL(pInput->pKeyInfo, code, lino, _end, terrno);

    code = setSubTableCondSuidByUid(pInfo, pAPI, pInput->pKeyInfo->uid, &pInput->tblCond);
    QUERY_CHECK_CODE(code, lino, _end);

    if (isTaskKilled(pTaskInfo)) {
      T_LONG_JMP(pTaskInfo->env, pTaskInfo->code);
    }

    if (i + 1 < pSubTblsInfo->numInMemReaders) {
      STimeWindow original = pInput->tblCond.twindows;
      code = prepareScanRemoteWindow(&pInfo->base, &pInput->tblCond.twindows);
      if (code != TSDB_CODE_SUCCESS) {
        pInput->tblCond.twindows = original;
        QUERY_CHECK_CODE(code, lino, _end);
      }
      if (applyParaCutoffToOpenWindow(pSubTblsInfo, &pInput->tblCond, &pInput->tblCond.twindows)) {
        pInput->tblCond.twindows = original;
        pInput->pReader = NULL;
        pInput->bInMemReader = false;
        pInput->rowIdx = -1;
        ++pSubTblsInfo->numSubTablesCompleted;
        continue;
      }
      code = pAPI->tsdReader.tsdReaderOpen(pHandle->vnode, &pInput->tblCond, keyInfo, 1, pInput->pReaderBlock,
                                           (void**)&pInput->pReader, GET_TASKID(pTaskInfo), NULL);
      pInput->tblCond.twindows = original;
      QUERY_CHECK_CODE(code, lino, _end);
      pInput->bInMemReader = true;
    } else {
      pInput->pReader = NULL;
      pInput->bInMemReader = false;
    }
    bool hasNext = true;
    code = fetchNextSubTableBlockFromReader(pOperator, pInput, &hasNext);
    QUERY_CHECK_CODE(code, lino, _end);
    if (!hasNext) {
      pInput->rowIdx = -1;
      ++pSubTblsInfo->numSubTablesCompleted;
      continue;
    } else {
      pInput->rowIdx = 0;
      pInput->pageIdx = -1;
    }
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static void adjustSubTableFromMemBlock(SOperatorInfo* pOperatorInfo, STmsSubTablesMergeInfo* pSubTblsInfo) {
  int32_t              code = TSDB_CODE_SUCCESS;
  int32_t              lino = 0;
  SExecTaskInfo*       pTaskInfo = pOperatorInfo->pTaskInfo;
  STableMergeScanInfo* pInfo = pOperatorInfo->info;
  int32_t              chosenIdx = tMergeTreeGetChosenIndex(pSubTblsInfo->pTree);
  STmsSubTableInput*   pInput = pSubTblsInfo->aInputs + chosenIdx;
  bool                 hasNext = true;

  updateCutoffFromActiveSubTablesBeforeReplenish(pOperatorInfo, pInfo, pSubTblsInfo, chosenIdx);

  code = fetchNextSubTableBlockFromReader(pOperatorInfo, pInput, &hasNext);
  QUERY_CHECK_CODE(code, lino, _end);

  if (!hasNext) {
    pInput->rowIdx = -1;
    ++pSubTblsInfo->numSubTablesCompleted;
  } else {
    pInput->rowIdx = 0;
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    pTaskInfo->code = code;
    T_LONG_JMP(pTaskInfo->env, code);
  }
}

static int32_t adjustSubTableForNextRow(SOperatorInfo* pOperatorInfo, STmsSubTablesMergeInfo* pSubTblsInfo) {
  STableMergeScanInfo* pInfo = pOperatorInfo->info;
  STmsSubTableInput*   pInput = pSubTblsInfo->aInputs + tMergeTreeGetChosenIndex(pSubTblsInfo->pTree);

  SSDataBlock* pInputBlock = (pInput->type == SUB_TABLE_MEM_BLOCK) ? pInput->pReaderBlock : pInput->pPageBlock;
  if (!pInput->atFilesetEnd && pInput->rowIdx < pInputBlock->info.rows - 1) {
    ++pInput->rowIdx;
    pInput->currentTs = pInput->aTs[pInput->rowIdx];
  } else {
    const TsdReader* api = &pOperatorInfo->pTaskInfo->storageAPI.tsdReader;
    if (!pInput->atFilesetEnd && pInput->type == SUB_TABLE_MEM_BLOCK &&
        pSubTblsInfo->pruningEnabled &&
        pInput->bInMemReader && api->tsdReaderFilesetEnd &&
        isParaSubTableCondCutoffApplicable(&pInput->tblCond) &&
        api->tsdReaderFilesetEnd(pInput->pReader, &pInput->currentTs)) {
      // Keep the fileset boundary in the tree until this input wins again.
      pInput->atFilesetEnd = true;
      return tMergeTreeAdjust(pSubTblsInfo->pTree,
                              tMergeTreeGetAdjustIndex(pSubTblsInfo->pTree));
    }
    if (pInput->type == SUB_TABLE_MEM_BLOCK) {
      pInput->atFilesetEnd = false;
      adjustSubTableFromMemBlock(pOperatorInfo, pSubTblsInfo);
    }
    if (pInput->rowIdx != -1) {
      SColumnInfoData* col = taosArrayGet(pInputBlock->pDataBlock, pSubTblsInfo->pTsOrderInfo->slotId);
      if (!col) {
        qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(terrno));
        return terrno;
      }
      pInput->pInputBlock = pInputBlock;
      pInput->aTs = (int64_t*)col->pData;
      pInput->currentTs = pInput->aTs[pInput->rowIdx];
    }
  }

  return tMergeTreeAdjust(pSubTblsInfo->pTree, tMergeTreeGetAdjustIndex(pSubTblsInfo->pTree));
}

static int32_t appendChosenRowToDataBlock(STmsSubTableInput* pInput,
                                          SSDataBlock* pBlock) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  SSDataBlock* pInputBlock = pInput->pInputBlock;

  for (int32_t i = 0; i < taosArrayGetSize(pBlock->pDataBlock); ++i) {
    SColumnInfoData* pColInfo = taosArrayGet(pBlock->pDataBlock, i);
    QUERY_CHECK_NULL(pColInfo, code, lino, _end, terrno);

    SColumnInfoData* pSrcColInfo = taosArrayGet(pInputBlock->pDataBlock, i);
    QUERY_CHECK_NULL(pSrcColInfo, code, lino, _end, terrno);
    bool isNull = colDataIsNull(pSrcColInfo, pInputBlock->info.rows, pInput->rowIdx, NULL);

    if (isNull) {
      code = colDataSetVal(pColInfo, pBlock->info.rows, NULL, true);
      QUERY_CHECK_CODE(code, lino, _end);
    } else {
      if (pSrcColInfo->pData != NULL) {
        char* pData = colDataGetData(pSrcColInfo, pInput->rowIdx);
        code = colDataSetVal(pColInfo, pBlock->info.rows, pData, false);
        QUERY_CHECK_CODE(code, lino, _end);
      }
    }
  }
  pBlock->info.dataLoad = 1;
  pBlock->info.scanFlag = pInputBlock->info.scanFlag;
  pBlock->info.rows += 1;

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t getSubTablesSortedBlock(SOperatorInfo* pOperator, SSDataBlock* pBlock, int32_t capacity,
                                       SSDataBlock** pResBlock) {
  int32_t                 code = TSDB_CODE_SUCCESS;
  int32_t                 lino = 0;
  STableMergeScanInfo*    pInfo = pOperator->info;
  SExecTaskInfo*          pTaskInfo = pOperator->pTaskInfo;
  STmsSubTablesMergeInfo* pSubTblsInfo = pInfo->pSubTablesMergeInfo;
  bool                    finished = false;

  QRY_PARAM_CHECK(pResBlock);
  *pResBlock = NULL;

  if (pSubTblsInfo == NULL) {
    return TSDB_CODE_SUCCESS;
  }

  blockDataCleanup(pBlock);

  while (true) {
    int64_t remBudget = calcParaSubTablesRemBudget(pOperator, pInfo);
    if (remBudget == 0) {
      break;
    }

    int32_t batchTarget = capacity;
    if (remBudget > 0 && remBudget < (int64_t)batchTarget) {
      batchTarget = (int32_t)remBudget;
    }

    while (true) {
      if (pSubTblsInfo->numSubTablesCompleted >= pSubTblsInfo->numSubTables) {
        finished = true;
        break;
      }

      int32_t winner = tMergeTreeGetChosenIndex(pSubTblsInfo->pTree);
      STmsSubTableInput* input = &pSubTblsInfo->aInputs[winner];
      if (input->atFilesetEnd) {
        code = adjustSubTableForNextRow(pOperator, pSubTblsInfo);
        QUERY_CHECK_CODE(code, lino, _end);
        continue;
      }

      code = appendChosenRowToDataBlock(input, pBlock);
      QUERY_CHECK_CODE(code, lino, _end);

      if (remBudget > 0 && (int64_t)pBlock->info.rows >= remBudget) {
        break;
      }

      code = adjustSubTableForNextRow(pOperator, pSubTblsInfo);
      QUERY_CHECK_CODE(code, lino, _end);

      if (pBlock->info.rows >= batchTarget) {
        break;
      }
    }

    if (isTaskKilled(pTaskInfo)) {
      return pTaskInfo->code;
    }

    bool limitReached = applyLimitOffset(&pInfo->limitInfo, pBlock, pTaskInfo);
    if (finished || limitReached || pBlock->info.rows > 0) {
      break;
    }
  }

  if (pBlock->info.rows > 0) {
    *pResBlock = pBlock;
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    pTaskInfo->code = code;
  }
  return code;
}

static int32_t startSubTablesTableMergeScan(SOperatorInfo* pOperator) {
  int32_t              code = TSDB_CODE_SUCCESS;
  int32_t              lino = 0;
  STableMergeScanInfo* pInfo = pOperator->info;

  if (pInfo->pResBlock != NULL) {
    blockDataCleanup(pInfo->pResBlock);
  }

  code = setGroupStartEndIndex(pInfo);
  QUERY_CHECK_CODE(code, lino, _end);

  if (calcParaSubTablesRemBudget(pOperator, pInfo) == 0) {
    return TSDB_CODE_SUCCESS;
  }

  code = initSubTablesMergeInfo(pOperator, pInfo);
  QUERY_CHECK_CODE(code, lino, _end);

  code = initSubTableInputs(pOperator, pInfo);
  QUERY_CHECK_CODE(code, lino, _end);

  code = openSubTablesMergeSort(pInfo->pSubTablesMergeInfo);
  QUERY_CHECK_CODE(code, lino, _end);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static void stopSubTablesTableMergeScan(STableMergeScanInfo* pInfo) {
  STmsSubTablesMergeInfo* pSubTblsInfo = pInfo->pSubTablesMergeInfo;
  if (pSubTblsInfo != NULL) {
    tMergeTreeDestroy(&pSubTblsInfo->pTree);

    for (int32_t i = 0; i < pSubTblsInfo->numSubTables; ++i) {
      STmsSubTableInput* pInput = pSubTblsInfo->aInputs + i;
      cleanupQueryTableDataCond(&pInput->tblCond);
      blockDataDestroy(pInput->pReaderBlock);
      blockDataDestroy(pInput->pPageBlock);
      taosArrayDestroy(pInput->aBlockPages);
      (void)flushAndCloseTmsReader(&pInfo->base, &pInput->pReader, false);
    }

    destroyDiskbasedBuf(pSubTblsInfo->pBlocksBuf);
    taosMemoryFree(pSubTblsInfo->aInputs);

    taosMemoryFree(pSubTblsInfo);
    pInfo->pSubTablesMergeInfo = NULL;

    // taosMemoryTrim(0);
  }
}

static void cleanupTableMergeDurationState(STableMergeScanInfo* pInfo) {
  for (int32_t i = 0; i < pInfo->numNextDurationBlocks; ++i) {
    blockDataDestroy(pInfo->nextDurationBlocks[i]);
    pInfo->nextDurationBlocks[i] = NULL;
  }

  pInfo->bNewFilesetEvent = false;
  pInfo->bNextDurationBlockEvent = false;
  pInfo->numNextDurationBlocks = 0;
  pInfo->rtnNextDurationBlocks = false;
  pInfo->nextDurationBlocksIdx = 0;
}

static void consumeTableMergeScanNotify(SOperatorInfo* pOperator);

void stopDurationForGroupTableMergeScan(SOperatorInfo* pOperator) {
  STableMergeScanInfo* pInfo = pOperator->info;
  SExecTaskInfo*       pTaskInfo = pOperator->pTaskInfo;
  if (pInfo->pSortHandle == NULL) {
    return;
  }

  qDebug("%s table merge scan stop duration ", GET_TASKID(pTaskInfo));

  SSortExecInfo sortExecInfo = tsortGetSortExecInfo(pInfo->pSortHandle);
  pInfo->sortExecInfo.sortMethod = sortExecInfo.sortMethod;
  pInfo->sortExecInfo.sortBuffer = sortExecInfo.sortBuffer;
  pInfo->sortExecInfo.loops += sortExecInfo.loops;
  pInfo->sortExecInfo.readBytes += sortExecInfo.readBytes;
  pInfo->sortExecInfo.writeBytes += sortExecInfo.writeBytes;

  tsortDestroySortHandle(pInfo->pSortHandle);
  pInfo->pSortHandle = NULL;
}

/*
 * Rebuild table-merge scan runtime state from dynamic batch scan params.
 *
 * @param pOperator Table-merge scan operator.
 *
 * @return TSDB_CODE_SUCCESS on success, otherwise error code.
 */
static int32_t createVTableMergeScanInfoFromBatchParam(SOperatorInfo* pOperator) {
  int32_t                  code = TSDB_CODE_SUCCESS;
  int32_t                  lino = 0;
  SExecTaskInfo*           pTaskInfo = pOperator->pTaskInfo;
  STableMergeScanInfo*     pInfo = pOperator->info;
  SStorageAPI*             pAPI = &pTaskInfo->storageAPI;
  STableListInfo*          pListInfo = pInfo->base.pTableListInfo;
  SMetaReader              orgTable = {0};
  SOperatorParam*          pGetParam = pOperator->pOperatorGetParam;
  STableScanOperatorParam* pParam = (STableScanOperatorParam*)pGetParam->value;

  if (pParam->paramType != DYN_TYPE_SCAN_PARAM) {
    code = TSDB_CODE_INVALID_PARA;
    QUERY_CHECK_CODE(code, lino, _return);
  }
  if (pInfo->pSubTablesMergeInfo) {
    stopSubTablesTableMergeScan(pInfo);
  }
  if (pInfo->pSortHandle) {
    stopDurationForGroupTableMergeScan(pOperator);
  }
  code = flushAndCloseTmsReader(&pInfo->base, &pInfo->base.dataReader, true);
  QUERY_CHECK_CODE(code, lino, _return);

  cleanupTableMergeDurationState(pInfo);
  taosHashCleanup(pInfo->mSkipTables);
  pInfo->mSkipTables = NULL;
  pInfo->alignSourceDone = false;
  if (pInfo->pAlignStage != NULL) {
    code = alignStageReset(pInfo->pAlignStage);
    QUERY_CHECK_CODE(code, lino, _return);
  }

  if (pInfo->base.orgCond.colList && pInfo->base.orgCond.numOfCols > 0) {
    cleanupQueryTableDataCond(&pInfo->base.cond);
    code = dumpQueryTableCond(&pInfo->base.orgCond, &pInfo->base.cond);
    QUERY_CHECK_CODE(code, lino, _return);
  }

  if (pParam->window.skey == INT64_MAX && pParam->window.ekey == INT64_MIN) {
    if (pInfo->base.orgCond.colList && pInfo->base.orgCond.numOfCols > 0) {
      pInfo->base.cond.twindows.skey = pInfo->base.orgCond.twindows.skey;
      pInfo->base.cond.twindows.ekey = pInfo->base.orgCond.twindows.ekey;
    }
  } else {
    pInfo->base.cond.twindows.skey = pParam->window.skey;
    pInfo->base.cond.twindows.ekey = pParam->window.ekey;
  }

  pInfo->tableStartIndex = 0;
  pInfo->tableEndIndex = 0;
  pInfo->hasGroupId = false;
  pInfo->groupId = pParam->groupid;
  pInfo->bGroupProcessed = false;
  pOperator->status = OP_NOT_OPENED;

  pListInfo->oneTableForEachGroup = true;
  pListInfo->numOfOuputGroups = 1;
  taosHashClear(pListInfo->map);
  taosArrayClear(pListInfo->pTableList);

  int32_t tableIdx = 0;
  if (pParam->pBatchTbInfo) {
    int32_t numOfBatchTables = taosArrayGetSize(pParam->pBatchTbInfo);
    for (int32_t i = 0; i < numOfBatchTables; ++i) {
      SOrgTbInfo* pOrgTbInfo = taosArrayGet(pParam->pBatchTbInfo, i);
      QUERY_CHECK_NULL(pOrgTbInfo, code, lino, _return, terrno);

      const char* pTableName = strstr(pOrgTbInfo->tbName, ".");
      pTableName = pTableName ? (pTableName + 1) : pOrgTbInfo->tbName;
      pAPI->metaReaderFn.initReader(&orgTable, pInfo->base.readHandle.vnode, META_READER_LOCK, &pAPI->metaFn, pInfo->base.readHandle.txnId);
      code = pAPI->metaReaderFn.getTableEntryByName(&orgTable, pTableName);
      pAPI->metaReaderFn.readerReleaseLock(&orgTable);
      QUERY_CHECK_CODE(code, lino, _return);

      uint64_t uid = orgTable.me.uid;
      code = taosHashPut(pListInfo->map, &uid, sizeof(uid), &tableIdx, sizeof(tableIdx));
      if (code == TSDB_CODE_DUP_KEY) {
        pAPI->metaReaderFn.clearReader(&orgTable);
        continue;
      }
      QUERY_CHECK_CODE(code, lino, _return);

      STableKeyInfo keyInfo = {.groupId = pParam->groupid, .uid = uid};
      QUERY_CHECK_NULL(taosArrayPush(pListInfo->pTableList, &keyInfo), code, lino, _return, terrno);
      ++tableIdx;

      qDebug("%s table merge dynamic batch add table name:%s uid:%" PRIu64 " group:%" PRIu64, GET_TASKID(pTaskInfo),
             pOrgTbInfo->tbName, uid, pParam->groupid);
      pAPI->metaReaderFn.clearReader(&orgTable);
    }
  }

  qDebug("%s table merge dynamic batch param consumed, group:%" PRIu64 ", tables:%d", GET_TASKID(pTaskInfo),
         pParam->groupid, tableIdx);

_return:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  pAPI->metaReaderFn.clearReader(&orgTable);
  return code;
}

int32_t doTableMergeScanParaSubTablesNext(SOperatorInfo* pOperator, SSDataBlock** ppRes) {
  int32_t              code = TSDB_CODE_SUCCESS;
  int32_t              lino = 0;
  int32_t              tableListSize = 0;
  SSDataBlock*         pBlock = NULL;

  SExecTaskInfo*       pTaskInfo = pOperator->pTaskInfo;
  STableMergeScanInfo* pInfo = pOperator->info;
  const STableScanPhysiNode* pScanNode = pOperator->pPhyNode;

  QRY_PARAM_CHECK(ppRes);
  QUERY_CHECK_CONDITION(
      !interpModeUsesPhasedProtocol(pScanNode->interpMode) &&
          !pInfo->base.cond.mainFirst,
      code, lino, _end, TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR);
  consumeTableMergeScanNotify(pOperator);

  if (pOperator->status == OP_EXEC_DONE && !pOperator->pOperatorGetParam) {
    *ppRes = NULL;
    return TSDB_CODE_SUCCESS;
  }

  if (pOperator->pOperatorGetParam) {
    code = createVTableMergeScanInfoFromBatchParam(pOperator);
    QUERY_CHECK_CODE(code, lino, _end);

    freeOperatorParam(pOperator->pOperatorGetParam, OP_GET_PARAM);
    pOperator->pOperatorGetParam = NULL;
    pOperator->dynamicTask = true;
  }

  code = pOperator->fpSet._openFn(pOperator);
  QUERY_CHECK_CODE(code, lino, _end);

  code = tableListGetSize(pInfo->base.pTableListInfo, &tableListSize);
  QUERY_CHECK_CODE(code, lino, _end);

  if (!pInfo->hasGroupId) {
    pInfo->hasGroupId = true;

    if (tableListSize == 0) {
      setOperatorCompleted(pOperator);
      (*ppRes) = NULL;
      return code;
    }

    pInfo->tableStartIndex = TMIN(pInfo->paraTableBegin, tableListSize);
    if (pInfo->paraTableEnd < tableListSize) tableListSize = pInfo->paraTableEnd;
    if (pInfo->tableStartIndex >= tableListSize) {
      setOperatorCompleted(pOperator);
      (*ppRes) = NULL;
      return code;
    }
    STableKeyInfo* pTmpGpId = (STableKeyInfo*)tableListGetInfo(pInfo->base.pTableListInfo, pInfo->tableStartIndex);
    QUERY_CHECK_NULL(pTmpGpId, code, lino, _end, terrno);
    pInfo->groupId = pTmpGpId->groupId;
    code = startSubTablesTableMergeScan(pOperator);
    QUERY_CHECK_CODE(code, lino, _end);
  }

  while (pInfo->tableStartIndex < tableListSize) {
    if (isTaskKilled(pTaskInfo)) {
      break;
    }

    pBlock = NULL;
    if (calcParaSubTablesRemBudget(pOperator, pInfo) != 0) {
      code = getSubTablesSortedBlock(pOperator, pInfo->pResBlock, pOperator->resultInfo.capacity, &pBlock);
      QUERY_CHECK_CODE(code, lino, _end);

      if (!pBlock && pInfo->base.pTableListInfo->pEmptyGroupBitmap) {
        code = nextEmptyTagGroup(pTaskInfo, &pInfo->base, pInfo->pResBlock,
                                 pInfo->tableEndIndex, &pBlock);
        QUERY_CHECK_CODE(code, lino, _end);
      } else if (!pBlock && !pInfo->bGroupProcessed &&
                 pInfo->needCountEmptyTable) {
        STableKeyInfo* tbInfo = tableListGetInfo(pInfo->base.pTableListInfo,
                                                 pInfo->tableStartIndex);
        QUERY_CHECK_NULL(tbInfo, code, lino, _end, terrno);

        pBlock = getOneRowResultBlock(pTaskInfo, &pInfo->base, pInfo->pResBlock, tbInfo);
      }
    }

    if (pBlock != NULL) {
      if (pInfo->pAlignStage != NULL && pOperator->exprSupp.pFilterInfo != NULL) {
        // The WHERE clause runs on the aligned, merged output.
        code = doFilterWithTaskCorrelation(pBlock, pOperator->exprSupp.pFilterInfo, &pInfo->base.matchInfo, NULL,
                                           pTaskInfo);
        QUERY_CHECK_CODE(code, lino, _end);
        if (pBlock->info.rows == 0) {
          continue;
        }
      }
      pBlock->info.id.groupId = pInfo->groupId;
      pInfo->bGroupProcessed = true;
      break;
    } else {
      // Data of this group are all dumped, let's try the next group
      stopSubTablesTableMergeScan(pInfo);
      if (pInfo->tableEndIndex >= tableListSize - 1) {
        setOperatorCompleted(pOperator);
        break;
      }

      pInfo->tableStartIndex = pInfo->tableEndIndex + 1;
      STableKeyInfo* pTmpGpId = tableListGetInfo(pInfo->base.pTableListInfo, pInfo->tableStartIndex);
      QUERY_CHECK_NULL(pTmpGpId, code, lino, _end, terrno);

      pInfo->groupId = pTmpGpId->groupId;
      resetLimitInfoForNextGroup(&pInfo->limitInfo);
      code = startSubTablesTableMergeScan(pOperator);
      QUERY_CHECK_CODE(code, lino, _end);
    }
  }

  /* Sync inputRows from the final checkRows value (see doTableMergeScanNext for rationale). */
  pOperator->cost.inputRows = pInfo->base.readRecorder.checkRows;

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    pTaskInfo->code = code;
    T_LONG_JMP(pTaskInfo->env, code);
  } else {
    (*ppRes) = pBlock;
  }

  return code;
}

static void tableMergeScanDoSkipTable(uint64_t uid, void* pTableMergeOpInfo) {
  int32_t              code = TSDB_CODE_SUCCESS;
  int32_t              lino = 0;
  SOperatorInfo*       pOperator = (SOperatorInfo*)pTableMergeOpInfo;
  STableMergeScanInfo* pInfo = pOperator->info;
  SExecTaskInfo*       pTaskInfo = pOperator->pTaskInfo;

  if (pInfo->mSkipTables == NULL) {
    pInfo->mSkipTables = taosHashInit(pInfo->tableEndIndex - pInfo->tableStartIndex + 1,
                                      taosGetDefaultHashFunction(TSDB_DATA_TYPE_UBIGINT), false, HASH_NO_LOCK);
    QUERY_CHECK_NULL(pInfo->mSkipTables, code, lino, _end, terrno);
  }
  int bSkip = 1;
  if (pInfo->mSkipTables != NULL) {
    code = taosHashPut(pInfo->mSkipTables, &uid, sizeof(uid), &bSkip, sizeof(bSkip));
    if (code == TSDB_CODE_DUP_KEY) {
      code = TSDB_CODE_SUCCESS;
    }
    QUERY_CHECK_CODE(code, lino, _end);
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    pTaskInfo->code = code;
    T_LONG_JMP(pTaskInfo->env, code);
  }
}

static int32_t doGetBlockForTableMergeScan(SOperatorInfo* pOperator, bool* pFinished, bool* pSkipped) {
  STableMergeScanInfo* pInfo = pOperator->info;
  SExecTaskInfo*       pTaskInfo = pOperator->pTaskInfo;
  SStorageAPI*         pAPI = &pTaskInfo->storageAPI;
  SSDataBlock*         pBlock = pInfo->pReaderBlock;
  int32_t              code = 0;
  bool                 hasNext = false;
  STsdbReader*         reader = pInfo->base.dataReader;

  code = pAPI->tsdReader.tsdNextDataBlock(reader, &hasNext);
  if (code != 0) {
    // tsdNextDataBlock has already released the reader lock when it fails, do not release it again.
    qError("table merge scan fetch next data block error code: %d, %s", code, GET_TASKID(pTaskInfo));
    pTaskInfo->code = code;
    return code;
  }

  if (!hasNext || isTaskKilled(pTaskInfo)) {
    if (isTaskKilled(pTaskInfo)) {
      qInfo("table merge scan fetch next data block found task killed. %s", GET_TASKID(pTaskInfo));
      pAPI->tsdReader.tsdReaderReleaseDataBlock(reader);
    }
    *pFinished = true;
    return code;
  }

  bool hasFilter = pOperator->exprSupp.pFilterInfo != NULL;
  bool contained = pInfo->base.cond.type == TIMEWINDOW_RANGE_CONTAINED;
  bool skipUnloaded = pBlock->info.dataLoad == 0 && contained;
  EMergeBlockPrune prune = MERGE_BLOCK_KEEP;

  // Keep duration notifications available to the sorter even on skipped input.
  if ((hasFilter || skipUnloaded) && pInfo->pAlignStage == NULL &&
      !pInfo->base.cond.mainFirst && !pInfo->bNewFilesetEvent &&
      !pInfo->bNextDurationBlockEvent) {
    prune = tsortGetMergeBlockPrune(pInfo->pSortHandle, &pBlock->info.window,
                                   hasFilter && contained);
  }
  if (prune == MERGE_BLOCK_SKIP) {
    uint64_t uid = pBlock->info.id.uid;
    pAPI->tsdReader.tsdReaderReleaseDataBlock(reader);
    if (contained) {
      // Per-table timestamps stay ordered before and after column filtering.
      tableMergeScanDoSkipTable(uid, pOperator);
    }
    ++pInfo->base.readRecorder.totalBlocks;
    ++pInfo->base.readRecorder.skipBlocks;
    *pSkipped = true;
    return code;
  }

  uint32_t status = 0;
  const SSortHandle* pPruneSort =
      prune == MERGE_BLOCK_TRIM ? pInfo->pSortHandle : NULL;
  code = loadDataBlock(pOperator, &pInfo->base, pBlock, &status, pPruneSort);

  if (code != TSDB_CODE_SUCCESS) {
    qInfo("table merge scan load datablock code %d, %s", code, GET_TASKID(pTaskInfo));
    pTaskInfo->code = code;
    return code;
  }

  if (status == FUNC_DATA_REQUIRED_ALL_FILTEROUT) {
    *pFinished = true;
    return code;
  }

  // current block is filter out according to filter condition, continue load the next block
  if (status == FUNC_DATA_REQUIRED_FILTEROUT || pBlock->info.rows == 0) {
    *pSkipped = true;
    return code;
  }

  return markTagGroupSeen(pInfo->base.pTableListInfo, pBlock->info.id.uid);
}

static int32_t getBlockForTableMergeScan(void* param, SSDataBlock** ppBlock) {
  int32_t                         code = TSDB_CODE_SUCCESS;
  int32_t                         lino = 0;
  STableMergeScanSortSourceParam* source = param;

  SOperatorInfo*       pOperator = source->pOperator;
  STableMergeScanInfo* pInfo = pOperator->info;
  SExecTaskInfo*       pTaskInfo = pOperator->pTaskInfo;
  SSDataBlock*         pBlock = NULL;
  int64_t              st = taosGetTimestampUs();

  while (true) {
    if (pInfo->pAlignStage != NULL && pInfo->alignSourceDone) {
      // Raw input is exhausted: publish the blocks still held by series whose
      // NEXT successor never appeared.  One block per call; NULL ends the source.
      SSDataBlock* pReady = NULL;
      code = alignStageFlushNext(pInfo->pAlignStage, &pReady);
      QUERY_CHECK_CODE(code, lino, _end);
      *ppBlock = pReady;
      return code;
    }

    if (pInfo->rtnNextDurationBlocks) {
      qDebug("%s table merge scan return already fetched new duration blocks. index %d num of blocks %d",
             GET_TASKID(pTaskInfo), pInfo->nextDurationBlocksIdx, pInfo->numNextDurationBlocks);

      if (pInfo->nextDurationBlocksIdx < pInfo->numNextDurationBlocks) {
        pBlock = pInfo->nextDurationBlocks[pInfo->nextDurationBlocksIdx];
        ++pInfo->nextDurationBlocksIdx;
        if (pInfo->transferReaderBlocks) {
          SSDataBlock* pCopy = NULL;
          code = createOneDataBlock(pBlock, true, &pCopy);
          QUERY_CHECK_CODE(code, lino, _end);
          pBlock = pCopy;
        }
      } else {
        for (int32_t i = 0; i < pInfo->numNextDurationBlocks; ++i) {
          blockDataDestroy(pInfo->nextDurationBlocks[i]);
          pInfo->nextDurationBlocks[i] = NULL;
        }

        pInfo->rtnNextDurationBlocks = false;
        pInfo->nextDurationBlocksIdx = 0;
        pInfo->numNextDurationBlocks = 0;
        continue;
      }
    } else {
      bool bFinished = false;
      bool bSkipped = false;

      code = doGetBlockForTableMergeScan(pOperator, &bFinished, &bSkipped);
      QUERY_CHECK_CODE(code, lino, _end);

      pBlock = pInfo->pReaderBlock;
      qDebug("%s table merge scan fetch block. finished %d skipped %d next-duration-block %d new-fileset %d",
             GET_TASKID(pTaskInfo), bFinished, bSkipped, pInfo->bNextDurationBlockEvent, pInfo->bNewFilesetEvent);
      if (bFinished) {
        pInfo->bNewFilesetEvent = false;
        if (pInfo->pAlignStage != NULL) {
          code = finishPhysicalSeeds(pOperator, &pInfo->base, pInfo->pAlignStage, pInfo->pReaderBlock,
                                     pInfo->base.cond.order, pInfo->base.scanFlag);
          QUERY_CHECK_CODE(code, lino, _end);
          pInfo->alignSourceDone = true;
          SSDataBlock* pReady = NULL;
          code = alignStageFlushNext(pInfo->pAlignStage, &pReady);
          QUERY_CHECK_CODE(code, lino, _end);
          *ppBlock = pReady;
          return code;
        }
        break;
      }

      if (pInfo->bNextDurationBlockEvent || pInfo->bNewFilesetEvent) {
        if (!bSkipped) {
          code = createOneDataBlock(pBlock, true, &pInfo->nextDurationBlocks[pInfo->numNextDurationBlocks]);
          if (code) {
            *ppBlock = NULL;
            QUERY_CHECK_CODE(code, lino, _end);
          }

          ++pInfo->numNextDurationBlocks;
          if (pInfo->numNextDurationBlocks > 2) {
            qError("%s table merge scan prefetch %d next duration blocks. end early.", GET_TASKID(pTaskInfo),
                   pInfo->numNextDurationBlocks);
            pInfo->bNewFilesetEvent = false;
            break;
          }
        }

        if (pInfo->bNewFilesetEvent) {
          pInfo->rtnNextDurationBlocks = true;
          *ppBlock = NULL;
          return code;
        }

        if (pInfo->bNextDurationBlockEvent) {
          pInfo->bNextDurationBlockEvent = false;
          continue;
        }
      }
      if (bSkipped) continue;
    }

    pBlock->info.id.groupId = pInfo->groupId;
    pBlock->info.id.baseGId = pInfo->baseGroupId;

    if (pInfo->pAlignStage != NULL) {
      // Fill this per-table block before it enters the ts merge; the merge
      // output loses the per-block uid.
      pBlock->info.scanFlag = (uint8_t)pInfo->base.scanFlag;
      SSDataBlock* pReady = NULL;
      code = seedPhysicalSeries(pOperator, &pInfo->base, &pInfo->base.cond, pInfo->pAlignStage,
                                pBlock, pBlock->info.id.uid, pInfo->base.scanFlag, true);
      QUERY_CHECK_CODE(code, lino, _end);
      code = alignStageFeed(pInfo->pAlignStage, pBlock->info.id.uid, (int8_t)pInfo->base.scanFlag, pBlock, &pReady);
      QUERY_CHECK_CODE(code, lino, _end);
      if (pReady == NULL) {
        continue;  // successor not known yet; keep pulling this series
      }
      *ppBlock = pReady;
      return code;
    }

    /*
     * Do NOT add to resultInfo.totalRows here: this is a block fed INTO the
     * sort (scan input). resultInfo.totalRows is the operator's OUTPUT-row
     * counter, already maintained generically by recordOpExecEnd on every
     * getNextFn call that emits a sorted block. Counting the input here too
     * double-counts and makes EXPLAIN ANALYZE report numOfRows ~= 2x the rows
     * actually emitted. Scanned-row volume is tracked separately via
     * readRecorder.checkRows (cost.inputRows / check_rows).
     */
    if (pInfo->transferReaderBlocks && pBlock == pInfo->pReaderBlock) {
      // Hand ownership of this reader block to the table merge source and give
      // the reader an empty block for its next table block. The source list
      // frees the detached block; the staging copy is avoided entirely.
      SSDataBlock* pNext = NULL;
      code = createOneDataBlock(pInfo->pResBlock, false, &pNext);
      QUERY_CHECK_CODE(code, lino, _end);
      code = blockDataEnsureCapacity(pNext, (uint32_t)pInfo->readerBlockCapacity);
      if (code != TSDB_CODE_SUCCESS) {
        blockDataDestroy(pNext);
        QUERY_CHECK_CODE(code, lino, _end);
      }
      code = pTaskInfo->storageAPI.tsdReader.tsdReaderSetDatablock(pInfo->base.dataReader, pNext);
      if (code != TSDB_CODE_SUCCESS) {
        blockDataDestroy(pNext);
        QUERY_CHECK_CODE(code, lino, _end);
      }
      pInfo->pReaderBlock = pNext;
    }
    *ppBlock = pBlock;

    return code;
  }

  *ppBlock = NULL;
_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    pTaskInfo->code = code;
  }
  return code;
}

int32_t generateSortByTsPkInfo(SArray* colMatchInfo, int32_t order, SArray** ppSortArray) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  SArray* pSortInfo = taosArrayInit(1, sizeof(SBlockOrderInfo));
  QUERY_CHECK_NULL(pSortInfo, code, lino, _end, terrno);
  SBlockOrderInfo biTs = {0};
  SBlockOrderInfo biPk = {0};

  int32_t tsTargetSlotId = 0;
  int32_t pkTargetSlotId = -1;
  for (int32_t i = 0; i < taosArrayGetSize(colMatchInfo); ++i) {
    SColMatchItem* colInfo = taosArrayGet(colMatchInfo, i);
    QUERY_CHECK_NULL(colInfo, code, lino, _end, terrno);
    if (colInfo->colId == PRIMARYKEY_TIMESTAMP_COL_ID) {
      tsTargetSlotId = colInfo->dstSlotId;
      biTs.order = order;
      biTs.slotId = tsTargetSlotId;
      biTs.nullFirst = (order == TSDB_ORDER_ASC);
      biTs.compFn = getKeyComparFunc(TSDB_DATA_TYPE_TIMESTAMP, order);
    }
    // TODO: order by just ts
    if (colInfo->isPk) {
      pkTargetSlotId = colInfo->dstSlotId;
      biPk.order = order;
      biPk.slotId = pkTargetSlotId;
      biPk.nullFirst = (order == TSDB_ORDER_ASC);
      biPk.compFn = getKeyComparFunc(colInfo->dataType.type, order);
    }
  }

  void* tmp = taosArrayPush(pSortInfo, &biTs);
  QUERY_CHECK_NULL(tmp, code, lino, _end, terrno);
  if (pkTargetSlotId != -1) {
    tmp = taosArrayPush(pSortInfo, &biPk);
    QUERY_CHECK_NULL(tmp, code, lino, _end, terrno);
  }

  (*ppSortArray) = pSortInfo;

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static void initTableMergeScanPhaseState(STableMergeScanInfo* pInfo) {
  pInfo->currentPhase = SCAN_PHASE_MAIN;
  pInfo->groupDone = false;
  pInfo->phaseDone = false;
  if (!pInfo->base.cond.mainFirst) {
    return;
  }

  pInfo->phaseWins[SCAN_PHASE_MAIN] = pInfo->base.cond.twindows;
  pInfo->phaseWins[SCAN_PHASE_NEXT] = pInfo->base.cond.extTwindows[1];
  pInfo->phaseWins[SCAN_PHASE_PREV] = pInfo->base.cond.extTwindows[0];
  pInfo->base.cond.type = TIMEWINDOW_RANGE_CONTAINED;
  pInfo->base.cond.twindows = pInfo->phaseWins[SCAN_PHASE_MAIN];
  pInfo->base.cond.order = TSDB_ORDER_ASC;
}

static int32_t rebuildTableMergeSortInfo(STableMergeScanInfo* pInfo,
                                         int32_t order) {
  SArray* pSortInfo = NULL;
  int32_t code = generateSortByTsPkInfo(pInfo->base.matchInfo.pList, order,
                                        &pSortInfo);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  taosArrayDestroy(pInfo->pSortInfo);
  pInfo->pSortInfo = pSortInfo;
  pInfo->base.cond.order = order;
  return code;
}

static int32_t setTableMergeScanPhase(STableMergeScanInfo* pInfo,
                                      int8_t phase) {
  int32_t order = phase == SCAN_PHASE_PREV
                      ? TSDB_ORDER_DESC
                      : TSDB_ORDER_ASC;
  pInfo->currentPhase = phase;
  pInfo->base.cond.twindows = pInfo->phaseWins[phase];
  if (pInfo->base.cond.order != order) {
    return rebuildTableMergeSortInfo(pInfo, order);
  }
  return TSDB_CODE_SUCCESS;
}

void tableMergeScanTsdbNotifyCb(ETsdReaderNotifyType type, STsdReaderNotifyInfo* info, void* param) {
  STableMergeScanInfo* pTmsInfo = param;
  if (type == TSD_READER_CHECK_FILE_BLOCK ||
      type == TSD_READER_CHECK_FILESET) {
    info->fileRange.skip =
        pTmsInfo->filesetDelimited && pTmsInfo->pSortHandle != NULL &&
        pTmsInfo->pAlignStage == NULL && !pTmsInfo->base.cond.mainFirst &&
        tsortGetMergeBlockPrune(pTmsInfo->pSortHandle, &info->fileRange.window,
                                false) == MERGE_BLOCK_SKIP;
    return;
  }
  if (type == TSD_READER_NOTIFY_DURATION_START) {
    pTmsInfo->bNewFilesetEvent = true;
  } else if (type == TSD_READER_NOTIFY_NEXT_DURATION_BLOCK) {
    pTmsInfo->bNextDurationBlockEvent = true;
  }
  qDebug("table merge scan receive notification. type %d, fileset %d", type, info->duration.filesetId);

  return;
}

int32_t startDurationForGroupTableMergeScan(SOperatorInfo* pOperator) {
  STableMergeScanInfo* pInfo = pOperator->info;
  SExecTaskInfo*       pTaskInfo = pOperator->pTaskInfo;

  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  int32_t numOfTable = pInfo->tableEndIndex - pInfo->tableStartIndex + 1;

  qDebug("%s table merge scan start duration ", GET_TASKID(pTaskInfo));
  pInfo->bNewFilesetEvent = false;
  pInfo->bNextDurationBlockEvent = false;
  // A new duration/group starts a new raw source; the end-of-source flush of
  // the previous one must not suppress reading here.
  pInfo->alignSourceDone = false;

  pInfo->sortBufSize = 2048 * pInfo->bufPageSize;
  int32_t numOfBufPage = pInfo->sortBufSize / pInfo->bufPageSize;

  pInfo->pSortHandle = NULL;
  code = tsortCreateSortHandle(pInfo->pSortInfo, SORT_BLOCK_TS_MERGE, pInfo->bufPageSize, numOfBufPage,
                               pInfo->pSortInputBlock, pTaskInfo->id.str, 0, 0, 0, &pInfo->pSortHandle);
  if (code) {
    return code;
  }

  if (pInfo->bSortRowId && numOfTable != 1) {
    int32_t memSize = 512 * 1024 * 1024;
    code = tsortSetSortByRowId(pInfo->pSortHandle, memSize);
    QUERY_CHECK_CODE(code, lino, _end);
  }

  const SLimitInfo* limitInfo = &pInfo->limitInfo;
  int64_t mergeLimit = limitInfo->limit.limit;
  if (mergeLimit >= 0) {
    int64_t offset = limitInfo->limit.offset;
    if (pInfo->filesetDelimited && mergeLimit > 0) {
      // Earlier durations have already contributed their ordered prefix.
      mergeLimit -= limitInfo->numOfOutputRows;
      offset = limitInfo->remainOffset;
    }
    if (offset > 0) {
      mergeLimit = mergeLimit > INT64_MAX - offset ? -1 : mergeLimit + offset;
    }
  }
  tsortSetMergeLimit(pInfo->pSortHandle, mergeLimit);
  if (pInfo->filesetDelimited && pInfo->pAlignStage == NULL &&
      !pInfo->base.cond.mainFirst &&
      pInfo->base.cond.type == TIMEWINDOW_RANGE_CONTAINED && mergeLimit > 0) {
    tsortBindGroupMergeLimitTs(pInfo->pSortHandle, &pInfo->groupMergeLimitTs);
  }
  tsortSetMergeLimitReachedFp(pInfo->pSortHandle, tableMergeScanDoSkipTable, pOperator);
  tsortSetAbortCheckFn(pInfo->pSortHandle, isTaskKilled, pOperator->pTaskInfo);

  tsortSetFetchRawDataFp(pInfo->pSortHandle, getBlockForTableMergeScan, NULL, NULL);
  if (pInfo->transferReaderBlocks) {
    tsortSetFetchBlockOwned(pInfo->pSortHandle, true);
  }
  QUERY_CHECK_CODE(code, lino, _end);

  STableMergeScanSortSourceParam* param = taosMemoryCalloc(1, sizeof(STableMergeScanSortSourceParam));
  QUERY_CHECK_NULL(param, code, lino, _end, terrno);
  param->pOperator = pOperator;

  SSortSource* ps = taosMemoryCalloc(1, sizeof(SSortSource));
  if (ps == NULL) {
    taosMemoryFree(param);
    QUERY_CHECK_NULL(ps, code, lino, _end, terrno);
  }

  ps->param = param;
  ps->onlyRef = false;
  code = tsortAddSource(pInfo->pSortHandle, ps);
  QUERY_CHECK_CODE(code, lino, _end);

  if (numOfTable == 1) {
    tsortSetSingleTableMerge(pInfo->pSortHandle);
  } else {
    // Multi-table sorting may pull the current duration before its first
    // output. MAIN_FIRST early-stop skips later work after notification, but
    // does not cancel data already pulled into this sort handle.
    code = tsortOpen(pInfo->pSortHandle);
    QUERY_CHECK_CODE(code, lino, _end);
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t resolveTableMergeScanGroupRange(
    STableMergeScanInfo* pInfo, int32_t tableListSize) {
  if (pInfo->tableStartIndex < 0 ||
      pInfo->tableStartIndex >= tableListSize) {
    return TSDB_CODE_INVALID_PARA;
  }

  STableKeyInfo* pStartKey = tableListGetInfo(
      pInfo->base.pTableListInfo, pInfo->tableStartIndex);
  if (pStartKey == NULL) {
    return terrno;
  }
  pInfo->groupId = pStartKey->groupId;
  pInfo->baseGroupId = pStartKey->baseGId;

  int32_t tableIndex = pInfo->tableStartIndex + 1;
  for (; tableIndex < tableListSize; ++tableIndex) {
    STableKeyInfo* pKeyInfo = tableListGetInfo(
        pInfo->base.pTableListInfo, tableIndex);
    if (pKeyInfo == NULL) {
      return terrno;
    }
    if (pKeyInfo->groupId != pInfo->groupId ||
        pKeyInfo->baseGId != pInfo->baseGroupId) {
      break;
    }
  }
  pInfo->tableEndIndex = tableIndex - 1;
  pInfo->base.emptyScanCursor = pInfo->tableStartIndex;
  if (pInfo->base.pTableListInfo->pEmptyGroupBitmap) {
    pInfo->pResBlock->info.blankFill = false;
  }
  return TSDB_CODE_SUCCESS;
}

void startGroupTableMergeScan(SOperatorInfo* pOperator) {
  int32_t              code = TSDB_CODE_SUCCESS;
  int32_t              lino = 0;
  STableMergeScanInfo* pInfo = pOperator->info;
  SExecTaskInfo*       pTaskInfo = pOperator->pTaskInfo;
  SStorageAPI*         pAPI = &pTaskInfo->storageAPI;
  qDebug("%s table merge scan start group %" PRIu64 ":%" PRIu64, GET_TASKID(pTaskInfo), pInfo->baseGroupId,
         pInfo->groupId);

  pInfo->groupMergeLimitTs =
      pInfo->base.cond.order == TSDB_ORDER_ASC ? INT64_MAX : INT64_MIN;
  pInfo->bGroupProcessed = false;
  int32_t tableStartIdx = pInfo->tableStartIndex;
  int32_t tableEndIdx = pInfo->tableEndIndex;

  int32_t        numOfTable = tableEndIdx - tableStartIdx + 1;
  STableKeyInfo* startKeyInfo = tableListGetInfo(pInfo->base.pTableListInfo, tableStartIdx);

  bool opened = false;
  code = openOrRebindTableReader(&pInfo->base, startKeyInfo, numOfTable, pInfo->pReaderBlock, GET_TASKID(pTaskInfo),
                                 &pInfo->mSkipTables, &opened);
  QUERY_CHECK_CODE(code, lino, _end);
  if (opened) {
    if (pInfo->filesetDelimited) {
      pAPI->tsdReader.tsdSetFilesetDelimited(pInfo->base.dataReader);
    }
    pAPI->tsdReader.tsdSetSetNotifyCb(pInfo->base.dataReader, tableMergeScanTsdbNotifyCb, pInfo);
  }
  if (pInfo->transferReaderBlocks && pInfo->base.dataReader != NULL) {
    code = pAPI->tsdReader.tsdReaderSetCapacity(pInfo->base.dataReader, pInfo->readerBlockCapacity);
    QUERY_CHECK_CODE(code, lino, _end);
  }

  code = startDurationForGroupTableMergeScan(pOperator);
  QUERY_CHECK_CODE(code, lino, _end);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    pTaskInfo->code = code;
    T_LONG_JMP(pTaskInfo->env, code);
  }
}

#if defined(BUILD_TEST)
void scanTestStartGroupTableMergeScan(SOperatorInfo* pOperator) { startGroupTableMergeScan(pOperator); }
#endif

void stopGroupTableMergeScan(SOperatorInfo* pOperator) {
  STableMergeScanInfo* pInfo = pOperator->info;
  SExecTaskInfo*       pTaskInfo = pOperator->pTaskInfo;

  stopDurationForGroupTableMergeScan(pOperator);

  /*
   * Keep reader alive for reuse by the next group. It will be closed in
   * destroyTableMergeScanOperatorInfo when the operator is destroyed.
   */

  cleanupTableMergeDurationState(pInfo);
  resetLimitInfoForNextGroup(&pInfo->limitInfo);
  taosHashCleanup(pInfo->mSkipTables);
  pInfo->mSkipTables = NULL;
  qDebug("%s table merge scan stop group %" PRIu64 ":%" PRIu64, GET_TASKID(pTaskInfo), pInfo->baseGroupId,
         pInfo->groupId);
}

static int32_t advanceTableMergeScanPhase(SOperatorInfo* pOperator) {
  STableMergeScanInfo* pInfo = pOperator->info;

  pInfo->groupDone = false;
  pInfo->phaseDone = false;
  pInfo->hasGroupId = false;
  pInfo->tableStartIndex = 0;
  pInfo->tableEndIndex = 0;
  cleanupTableMergeDurationState(pInfo);
  int32_t code = flushAndCloseTmsReader(
      &pInfo->base, &pInfo->base.dataReader, true);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  if (!pInfo->base.cond.mainFirst ||
      pInfo->currentPhase == SCAN_PHASE_PREV) {
    setOperatorCompleted(pOperator);
    return TSDB_CODE_SUCCESS;
  }

  return setTableMergeScanPhase(
      pInfo, (int8_t)(pInfo->currentPhase + 1));
}

static int32_t advanceMixedTableMergeScanCursor(
    SOperatorInfo* pOperator, int32_t tableListSize) {
  STableMergeScanInfo* pInfo = pOperator->info;

  stopGroupTableMergeScan(pOperator);
  int32_t code = flushAndCloseTmsReader(
      &pInfo->base, &pInfo->base.dataReader, true);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  pInfo->groupDone = false;
  pInfo->phaseDone = false;

  int8_t nextPhase = (int8_t)(pInfo->currentPhase + 1);
  if (pInfo->currentPhase == SCAN_PHASE_PREV) {
    if (pInfo->tableEndIndex >= tableListSize - 1) {
      setOperatorCompleted(pOperator);
      return TSDB_CODE_SUCCESS;
    }

    pInfo->tableStartIndex = pInfo->tableEndIndex + 1;
    code = resolveTableMergeScanGroupRange(pInfo, tableListSize);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
    nextPhase = SCAN_PHASE_MAIN;
  }

  return setTableMergeScanPhase(pInfo, nextPhase);
}

static int32_t advanceTableMergeScanGroup(SOperatorInfo* pOperator,
                                          int32_t tableListSize) {
  STableMergeScanInfo* pInfo = pOperator->info;

  if (interpUsesOuterGroupCursor(pOperator, &pInfo->base)) {
    return advanceMixedTableMergeScanCursor(pOperator, tableListSize);
  }

  stopGroupTableMergeScan(pOperator);
  if (pInfo->tableEndIndex >= tableListSize - 1) {
    return advanceTableMergeScanPhase(pOperator);
  }

  pInfo->tableStartIndex = pInfo->tableEndIndex + 1;
  int32_t code = resolveTableMergeScanGroupRange(pInfo, tableListSize);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  startGroupTableMergeScan(pOperator);
  return TSDB_CODE_SUCCESS;
}

// MAIN_FIRST walks the (outer group, phase) cursor when the scan is grouped,
// and the global phase otherwise.
static int32_t advanceTableMergeScanCursor(SOperatorInfo* pOperator,
                                           int32_t tableListSize) {
  STableMergeScanInfo* pInfo = pOperator->info;

  if (interpUsesOuterGroupCursor(pOperator, &pInfo->base)) {
    return advanceTableMergeScanGroup(pOperator, tableListSize);
  }
  return advanceTableMergeScanPhase(pOperator);
}

// Point the cursor at the first table group. Reports an empty table list
// through pEmpty after completing the operator.
static int32_t tableMergeScanOpenFirstGroup(SOperatorInfo* pOperator,
                                            int32_t tableListSize,
                                            bool* pEmpty) {
  STableMergeScanInfo* pInfo = pOperator->info;

  pInfo->hasGroupId = true;
  *pEmpty = tableListSize == 0;
  if (*pEmpty) {
    setOperatorCompleted(pOperator);
    return TSDB_CODE_SUCCESS;
  }

  pInfo->tableStartIndex = 0;
  return resolveTableMergeScanGroupRange(pInfo, tableListSize);
}

static void consumeTableMergeScanNotify(SOperatorInfo* pOperator) {
  SOperatorParam* pGetParam = pOperator->pOperatorGetParam;
  if (pGetParam == NULL || pGetParam->value == NULL) {
    return;
  }

  STableScanOperatorParam* pNotify = pGetParam->value;
  if (pNotify->paramType == TIME_RANGE_SCAN_PARAM) {
    STableMergeScanInfo* pInfo = pOperator->info;
    if (pInfo != NULL && !pInfo->hasGroupId && pInfo->base.dataReader == NULL &&
        pNotify->window.skey != INT64_MAX && pNotify->window.ekey != INT64_MIN &&
        pNotify->window.skey <= pNotify->window.ekey) {
      STimeWindow effRange = pNotify->window;
      if (pNotify->includePredecessor) {
        effRange.skey = INT64_MIN;
      }
      applyStaticScanTimeRange(&pInfo->base, &effRange);
    }
    if (!pGetParam->reUse) {
      freeOperatorParam(pGetParam, OP_GET_PARAM);
    } else {
      pGetParam->reUse = false;
    }
    pOperator->pOperatorGetParam = NULL;
    return;
  }
  if (pNotify->paramType != NOTIFY_TYPE_SCAN_PARAM ||
      !pNotify->notifyToProcess) {
    return;
  }

  STableMergeScanInfo* pInfo = pOperator->info;
  bool multiGroup =
      tableScanInterpMode(pOperator) == INTERP_MODE_MULTI_GROUP;
  uint64_t outerEpoch =
      interpUsesOuterGroupCursor(pOperator, &pInfo->base) ? pInfo->groupId
                                                          : 0;
  uint64_t scanGroupId = multiGroup ? 0 : pInfo->groupId;
  if (pInfo->base.cond.mainFirst &&
      interpMainFirstNotifyMatchesSource(
          pInfo->currentPhase, scanGroupId,
          &pInfo->phaseWins[pInfo->currentPhase], outerEpoch,
          pNotify)) {
    if (multiGroup) {
      pInfo->phaseDone = true;
    } else {
      pInfo->groupDone = true;
    }
    qDebug("%s MAIN_FIRST early-stop consumed target=table_merge "
           "notifyTs=%" PRId64 " outerEpoch=%" PRIu64
           " phase=%d scanGroupId=%" PRIu64,
           GET_TASKID(pOperator->pTaskInfo), pNotify->notifyTs,
           pNotify->groupid,
           pNotify->notifyPhase,
           pNotify->notifyScanGroupId);
  } else if (pInfo->base.cond.mainFirst) {
    qDebug("%s discarded stale table_merge notification "
           "outerEpoch=%" PRIu64 " phase=%d scanGroupId=%" PRIu64
           " notifyTs=%" PRId64,
           GET_TASKID(pOperator->pTaskInfo), pNotify->groupid,
           pNotify->notifyPhase,
           pNotify->notifyScanGroupId, pNotify->notifyTs);
  }

  if (!pGetParam->reUse) {
    freeOperatorParam(pGetParam, OP_GET_PARAM);
  } else {
    pGetParam->reUse = false;
  }
  pOperator->pOperatorGetParam = NULL;
}

#if defined(BUILD_TEST)
int32_t scanTestConsumeExternalWindowRange(SOperatorInfo* pOperator) {
  if (pOperator->operatorType == QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN) return prepareTableScan(pOperator);
  consumeTableMergeScanNotify(pOperator);
  return TSDB_CODE_SUCCESS;
}
#endif

// all data produced by this function only belongs to one group
// slimit/soffset does not need to be concerned here, since this function only deal with data within one group.
SSDataBlock* getSortedTableMergeScanBlockData(SSortHandle* pHandle, SSDataBlock* pResBlock, int32_t capacity,
                                              SOperatorInfo* pOperator) {
  STableMergeScanInfo* pInfo = pOperator->info;
  SExecTaskInfo*       pTaskInfo = pOperator->pTaskInfo;
  STupleHandle*        pTupleHandle = NULL;

  blockDataCleanup(pResBlock);

  // Hoisted out of the per-tuple loop: resolve the BLOB column of the result block once
  // instead of walking every column for each appended tuple.
  const SBlobColInfo blobCols = blockDataGetBlobCol(pResBlock);

  /*
   * Batch path: the sorted stream appends whole strictly-ordered runs from the
   * winning source block at once (one columnar copy per run) instead of going
   * through a tuple handle and per-column colDataSetVal for every row. Keep the
   * tuple path for BLOB blocks, LIMIT/OFFSET, MAIN_FIRST, or in-memory sorts.
   */
  if (blobCols.numOfBlobCols == 0 && pInfo->limitInfo.limit.limit == -1 && !pInfo->base.cond.mainFirst &&
      pInfo->limitInfo.limit.limit == -1 && pInfo->limitInfo.slimit.limit == -1 &&
      tsortBatchAppendSupported(pHandle)) {
    int32_t added = 0;
    bool    limitReached = false;
    while (true) {
      added = 0;
      int32_t code = tsortAppendSortedRows(pHandle, pResBlock, capacity, &added);
      if (code != TSDB_CODE_SUCCESS) {
        qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
        T_LONG_JMP(pOperator->pTaskInfo->env, code);
      }
      if (tsortIsClosed(pHandle)) {
        terrno = TSDB_CODE_TSC_QUERY_CANCELLED;
        T_LONG_JMP(pOperator->pTaskInfo->env, terrno);
      }
      limitReached = applyLimitOffset(&pInfo->limitInfo, pResBlock, pTaskInfo);
      if (limitReached || pResBlock->info.rows > 0 || added == 0) {
        break;
      }
    }
    qDebug("%s get sorted row block, rows:%" PRId64 ", limit:%" PRId64, GET_TASKID(pTaskInfo), pResBlock->info.rows,
           pInfo->limitInfo.numOfOutputRows);
    return (pResBlock->info.rows > 0) ? pResBlock : NULL;
  }

  while (1) {
    while (1) {
      // Close the block before pulling the next tuple when a BLOB column is about to
      // overflow its int32_t byte offsets; the tuple stays in the sort handle and is
      // returned in the next block.
      if (blockDataBlobInfoExceedLimit(&blobCols, pResBlock)) {
        break;
      }

      pTupleHandle = NULL;
      int32_t code = tsortNextTuple(pHandle, &pTupleHandle);
      if (code != TSDB_CODE_SUCCESS) {
        qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
        T_LONG_JMP(pOperator->pTaskInfo->env, code);
      }
      if (pTupleHandle == NULL) {
        break;
      }

      code = tsortAppendTupleToBlock(pInfo->pSortHandle, pResBlock, pTupleHandle);
      if (code != TSDB_CODE_SUCCESS) {
        qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
        T_LONG_JMP(pOperator->pTaskInfo->env, code);
      }

      if (pResBlock->info.rows >= capacity) {
        break;
      }
    }

    if (tsortIsClosed(pHandle)) {
      terrno = TSDB_CODE_TSC_QUERY_CANCELLED;
      T_LONG_JMP(pOperator->pTaskInfo->env, terrno);
    }

    bool limitReached = applyLimitOffset(&pInfo->limitInfo, pResBlock, pTaskInfo);
    qDebug("%s get sorted row block, rows:%" PRId64 ", limit:%" PRId64, GET_TASKID(pTaskInfo), pResBlock->info.rows,
           pInfo->limitInfo.numOfOutputRows);
    if (pTupleHandle == NULL || limitReached || pResBlock->info.rows > 0) {
      break;
    }
  }
  return (pResBlock->info.rows > 0) ? pResBlock : NULL;
}

int32_t doTableMergeScanNext(SOperatorInfo* pOperator, SSDataBlock** ppRes) {
  int32_t              code = TSDB_CODE_SUCCESS;
  int32_t              lino = 0;
  SExecTaskInfo*       pTaskInfo = pOperator->pTaskInfo;
  STableMergeScanInfo* pInfo = pOperator->info;
  SSDataBlock*         pBlock = NULL;

  QRY_PARAM_CHECK(ppRes);
  consumeTableMergeScanNotify(pOperator);
  if (pOperator->status == OP_EXEC_DONE) {
    *ppRes = NULL;
    return code;
  }

  if (pInfo->base.cond.mainFirst) {
    const STableScanPhysiNode* pScanNode = pOperator->pPhyNode;
    QUERY_CHECK_CONDITION(pInfo->scanInfo.numOfAsc == 1 &&
                              pInfo->scanInfo.numOfDesc == 0 &&
                              !pScanNode->paraTablesSort &&
                              !pScanNode->scan.node.dynamicOp,
                          code, lino, _end,
                          TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR);
  }

  code = pOperator->fpSet._openFn(pOperator);
  QUERY_CHECK_CODE(code, lino, _end);

  int32_t tableListSize = 0;
  code = tableListGetSize(pInfo->base.pTableListInfo, &tableListSize);
  QUERY_CHECK_CODE(code, lino, _end);
  bool outerCursor = interpUsesOuterGroupCursor(pOperator, &pInfo->base);

  while (pOperator->status != OP_EXEC_DONE) {
    if (isTaskKilled(pTaskInfo)) {
      goto _end;
    }

    if (pInfo->phaseDone) {
      int8_t stoppedPhase = pInfo->currentPhase;
      if (!outerCursor && pInfo->hasGroupId) {
        stopGroupTableMergeScan(pOperator);
      }
      qDebug("%s MAIN_FIRST early-stop skipped table_merge phase:%d",
             GET_TASKID(pTaskInfo), stoppedPhase);
      code = advanceTableMergeScanCursor(pOperator, tableListSize);
      QUERY_CHECK_CODE(code, lino, _end);
      continue;
    }

    bool emptyTableList = false;
    // The outer cursor advances per group, so the group must be resolved
    // before the empty-window check can step it.
    if (outerCursor && !pInfo->hasGroupId) {
      code = tableMergeScanOpenFirstGroup(pOperator, tableListSize,
                                          &emptyTableList);
      QUERY_CHECK_CODE(code, lino, _end);
      if (emptyTableList) {
        break;
      }
    }

    if (pInfo->base.cond.mainFirst &&
        isEmptyQueryTimeWindow(&pInfo->base.cond.twindows)) {
      code = advanceTableMergeScanCursor(pOperator, tableListSize);
      QUERY_CHECK_CODE(code, lino, _end);
      continue;
    }

    if (!pInfo->hasGroupId) {
      code = tableMergeScanOpenFirstGroup(pOperator, tableListSize,
                                          &emptyTableList);
      QUERY_CHECK_CODE(code, lino, _end);
      if (emptyTableList) {
        break;
      }
      startGroupTableMergeScan(pOperator);
    } else if (outerCursor && pInfo->pSortHandle == NULL) {
      startGroupTableMergeScan(pOperator);
    }

    bool groupLimitReached =
        pInfo->filesetDelimited && pInfo->limitInfo.limit.limit > 0 &&
        pInfo->limitInfo.numOfOutputRows >= pInfo->limitInfo.limit.limit;
    if (pInfo->groupDone || groupLimitReached) {
      if (pInfo->groupDone) {
        pInfo->groupDone = false;
        qDebug("%s MAIN_FIRST early-stop skipped table_merge group "
               "phase:%d scanGroupId:%" PRIu64,
               GET_TASKID(pTaskInfo), pInfo->currentPhase, pInfo->groupId);
      }
      code = advanceTableMergeScanGroup(pOperator, tableListSize);
      QUERY_CHECK_CODE(code, lino, _end);
      continue;
    }

    pBlock = getSortedTableMergeScanBlockData(
        pInfo->pSortHandle, pInfo->pResBlock,
        pOperator->resultInfo.capacity, pOperator);
    bool countEmptyTable = !pInfo->base.cond.mainFirst ||
                           pInfo->currentPhase == SCAN_PHASE_MAIN;
    if (!pBlock && pInfo->base.pTableListInfo->pEmptyGroupBitmap) {
      if (countEmptyTable && !pInfo->bNewFilesetEvent) {
        code = nextEmptyTagGroup(pTaskInfo, &pInfo->base, pInfo->pResBlock,
                                 pInfo->tableEndIndex, &pBlock);
        QUERY_CHECK_CODE(code, lino, _end);
      }
    } else if (!pBlock && !pInfo->bGroupProcessed &&
               pInfo->needCountEmptyTable && countEmptyTable) {
      STableKeyInfo* tbInfo = tableListGetInfo(
          pInfo->base.pTableListInfo, pInfo->tableStartIndex);
      QUERY_CHECK_NULL(tbInfo, code, lino, _end, terrno);
      pBlock = getOneRowResultBlock(pTaskInfo, &pInfo->base,
                                    pInfo->pResBlock, tbInfo);
    }
    if (pBlock != NULL) {
      if (pInfo->pAlignStage != NULL && pOperator->exprSupp.pFilterInfo != NULL) {
        // The WHERE clause is evaluated on the aligned, merged output, not on
        // the raw per-table blocks fed into the sort.
        code = doFilterWithTaskCorrelation(pBlock, pOperator->exprSupp.pFilterInfo, &pInfo->base.matchInfo, NULL,
                                           pTaskInfo);
        QUERY_CHECK_CODE(code, lino, _end);
        if (pBlock->info.rows == 0) {
          continue;
        }
      }
      pBlock->info.id.groupId = pInfo->groupId;
      pBlock->info.id.baseGId = pInfo->baseGroupId;
      pBlock->info.scanPhase = pInfo->currentPhase;
      pInfo->bGroupProcessed = true;
      break;
    }

    if (pInfo->bNewFilesetEvent) {
      stopDurationForGroupTableMergeScan(pOperator);
      code = startDurationForGroupTableMergeScan(pOperator);
      QUERY_CHECK_CODE(code, lino, _end);
      continue;
    }

    code = advanceTableMergeScanGroup(pOperator, tableListSize);
    QUERY_CHECK_CODE(code, lino, _end);
  }

  /*
   * Always sync inputRows from the final checkRows value.  Without this,
   * scans that return 0 rows never execute the pBlock != NULL branch, so
   * cost.inputRows stays 0 and EXPLAIN ANALYZE reports efficiency=100%
   * instead of the true selectivity.
   */
  pOperator->cost.inputRows = pInfo->base.readRecorder.checkRows;

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    pTaskInfo->code = code;
    T_LONG_JMP(pTaskInfo->env, code);
  } else {
    (*ppRes) = pBlock;
  }

  return code;
}

static SSDataBlock* doTableMergeScan(SOperatorInfo* pOperator) {
  SSDataBlock* pRes = NULL;
  int32_t      code = doTableMergeScanNext(pOperator, &pRes);
  return pRes;
}

void destroyTableMergeScanOperatorInfo(void* param) {
  STableMergeScanInfo* pTableScanInfo = (STableMergeScanInfo*)param;

  // start one reader variable
  int32_t code = flushAndCloseTmsReader(&pTableScanInfo->base, &pTableScanInfo->base.dataReader, true);
  if (code != TSDB_CODE_SUCCESS) {
    qError("failed to flush shared Table Merge Reader statistics before terminal close since %s", tstrerror(code));
    forceCloseTableScanReader(&pTableScanInfo->base);
  }

  cleanupTableMergeDurationState(pTableScanInfo);

  tsortDestroySortHandle(pTableScanInfo->pSortHandle);
  pTableScanInfo->pSortHandle = NULL;
  taosHashCleanup(pTableScanInfo->mSkipTables);
  pTableScanInfo->mSkipTables = NULL;
  blockDataDestroy(pTableScanInfo->pSortInputBlock);
  pTableScanInfo->pSortInputBlock = NULL;
  // end one reader variable

  destroyTableScanBase(&pTableScanInfo->base);

  blockDataDestroy(pTableScanInfo->pResBlock);
  pTableScanInfo->pResBlock = NULL;

  blockDataDestroy(pTableScanInfo->pResProto);
  pTableScanInfo->pResProto = NULL;

  // remove it from the task->result list
  blockDataDestroy(pTableScanInfo->pReaderBlock);
  pTableScanInfo->pReaderBlock = NULL;
  taosArrayDestroy(pTableScanInfo->pSortInfo);

  alignStageDestroy(pTableScanInfo->pAlignStage);
  pTableScanInfo->pAlignStage = NULL;

  stopSubTablesTableMergeScan(pTableScanInfo);

  taosMemoryFreeClear(param);
}

int32_t getTableMergeScanExplainExecInfo(SOperatorInfo* pOptr, void** pOptrExplain, uint32_t* len) {
  if (pOptr == NULL) {
    qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(TSDB_CODE_INVALID_PARA));
    return TSDB_CODE_INVALID_PARA;
  }
  // TODO: merge these two info into one struct
  STableMergeScanExecInfo* execInfo = taosMemoryCalloc(1, sizeof(STableMergeScanExecInfo));
  if (!execInfo) {
    return terrno;
  }
  STableMergeScanInfo* pInfo = pOptr->info;

  /*
   * Collect I/O stats from still-alive readers before snapshotting readRecorder
   *
   * Two execution paths exist depending on paraTablesSort / dynamicOp:
   *   - Group scan  (pSubTablesMergeInfo == NULL): one shared reader for all
   *     tables in a group, kept alive in pInfo->base.dataReader.
   *   - Per-subtable merge (pSubTablesMergeInfo != NULL): one reader per child
   *     table, kept alive in pSubTablesMergeInfo->aInputs[i].pReader.
   *
   * In both cases the reader may still be open when this function is called
   * (e.g. LIMIT reached before all data was consumed), so the stats must be
   * flushed here rather than waiting for the reader to close.
   */
  STmsSubTablesMergeInfo* pSubTblsInfo = pInfo->pSubTablesMergeInfo;
  if (pSubTblsInfo != NULL) {
    for (int32_t i = 0; i < pSubTblsInfo->numSubTables; ++i) {
      STmsSubTableInput* pInput = pSubTblsInfo->aInputs + i;
      if (pInput->pReader != NULL) {
        pInfo->base.readerAPI.tsdReaderSetExecInfo(pInput->pReader, &pInfo->base.readRecorder);
      }
    }
  } else {
    int32_t code = snapshotReaderStats(&pInfo->base, &execInfo->blockRecorder);
    if (code != TSDB_CODE_SUCCESS) {
      taosMemoryFree(execInfo);
      return code;
    }
  }

  if (pSubTblsInfo != NULL) {
    execInfo->blockRecorder = pInfo->base.readRecorder;
  }
  execInfo->sortExecInfo = pInfo->sortExecInfo;

  *pOptrExplain = execInfo;
  *len = sizeof(STableMergeScanExecInfo);

  return TSDB_CODE_SUCCESS;
}

static int32_t resetTableMergeScanOperatorState(SOperatorInfo* pOper) {
  int32_t              code = TSDB_CODE_SUCCESS;
  STableMergeScanInfo* pInfo = pOper->info;
  SExecTaskInfo*       pTaskInfo = pOper->pTaskInfo;
  pOper->status = OP_NOT_OPENED;

  pInfo->tableEndIndex = 0;
  pInfo->tableStartIndex = 0;
  pInfo->hasGroupId = false;
  pInfo->groupId = 0;
  pInfo->baseGroupId = 0;
  code = resetTableMergeReader(pInfo, pTaskInfo->reuseReaderOnReset);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  if (NULL != pInfo->base.pTableRuntime) {
    code = qResetScanTableRuntime(pInfo->base.pTableRuntime);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }
  pInfo->base.scanFlag = MAIN_SCAN;
  pInfo->alignSourceDone = false;
  if (pInfo->pAlignStage != NULL) {
    code = alignStageReset(pInfo->pAlignStage);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
  }

  pInfo->base.limitInfo = (SLimitInfo){0};
  pInfo->base.limitInfo.limit.limit = -1;
  pInfo->base.limitInfo.slimit.limit = -1;

  STableScanPhysiNode* pTableScanNode = (STableScanPhysiNode*)pTaskInfo->pSubplan->pNode;
  SNode* pScanTagCond = pTableScanNode->scan.tagCondOnScans ? pTableScanNode->scan.pTagCond
                                                            : pTaskInfo->pSubplan->pTagCond;
  SNode* pScanTagIndexCond = pTableScanNode->scan.tagCondOnScans ? pTableScanNode->scan.pTagIndexCond
                                                                 : pTaskInfo->pSubplan->pTagIndexCond;
  if (!pInfo->base.tableListFromParaSlice) {
    tableListDestroy(pInfo->base.pTableListInfo);
    pInfo->base.pTableListInfo = tableListCreate();
    if (!pInfo->base.pTableListInfo) {
      qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(terrno));
      return terrno;
    }
    code = createScanTableListInfo(&pTableScanNode->scan, pTableScanNode->pGroupTags, pTableScanNode->groupSort,
                                    &pInfo->base.readHandle, pInfo->base.pTableListInfo,
                                    pScanTagCond, pScanTagIndexCond, pTaskInfo, NULL);
    if (code) {
      qError("%s failed to createScanTableListInfo, code:%s", __func__, tstrerror(code));
      return code;
    }
  }

  initLimitInfo(pTableScanNode->scan.node.pLimit, pTableScanNode->scan.node.pSlimit, &pInfo->limitInfo);
  cleanupQueryTableDataCond(&pInfo->base.cond);
  bool phased = tableScanUsesPhasedProtocol(pTableScanNode, &pInfo->base.readHandle);
  code = initQueryTableDataCond(&pInfo->base.cond, pTableScanNode,
                                &pInfo->base.readHandle, phased);
  if (code) {
    qError("%s failed to initQueryTableDataCond, code:%s", __func__, tstrerror(code));
    return code;
  }
  initTableMergeScanPhaseState(pInfo);

  tsortDestroySortHandle(pInfo->pSortHandle);
  pInfo->pSortHandle = NULL;
  if (pInfo->base.cond.mainFirst) {
    code = rebuildTableMergeSortInfo(pInfo, TSDB_ORDER_ASC);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
  }

  taosHashCleanup(pInfo->mSkipTables);
  pInfo->mSkipTables = NULL;
  pOper->resultInfo.totalRows = 0;
  
  pInfo->bGroupProcessed = false;
  cleanupTableMergeDurationState(pInfo);
  pInfo->bSortRowId = false;

  stopSubTablesTableMergeScan(pInfo);

  return beginReaderStatsEpoch(&pInfo->base);
}

#if defined(BUILD_TEST)
int32_t scanTestResetTableMergeScanOperatorState(SOperatorInfo* pOper) {
  return resetTableMergeScanOperatorState(pOper);
}
#endif

int32_t createTableMergeScanOperatorInfo(STableScanPhysiNode* pTableScanNode, SReadHandle* readHandle,
                                         STableListInfo* pTableListInfo, SExecTaskInfo* pTaskInfo,
                                         SOperatorInfo** pOptrInfo) {
  QRY_PARAM_CHECK(pOptrInfo);

  int32_t              code = TSDB_CODE_SUCCESS;
  int32_t              lino = 0;
  STableMergeScanInfo* pInfo = taosMemoryCalloc(1, sizeof(STableMergeScanInfo));
  SOperatorInfo*       pOperator = taosMemoryCalloc(1, sizeof(SOperatorInfo));
  if (pInfo == NULL || pOperator == NULL) {
    code = terrno;
    goto _error;
  }
  initOperatorCostInfo(pOperator);

  pOperator->pPhyNode = pTableScanNode;
  SDataBlockDescNode* pDescNode = pTableScanNode->scan.node.pOutputDataBlockDesc;

  int32_t numOfCols = 0;
  code = extractColMatchInfo(pTableScanNode->scan.pScanCols, pDescNode, &numOfCols, COL_MATCH_FROM_COL_ID,
                             &pInfo->base.matchInfo);
  QUERY_CHECK_CODE(code, lino, _error);

  bool phased = tableScanUsesPhasedProtocol(pTableScanNode, readHandle);
  code = initQueryTableDataCond(&pInfo->base.cond, pTableScanNode,
                                readHandle, phased);
  QUERY_CHECK_CODE(code, lino, _error);
  initTableMergeScanPhaseState(pInfo);

  // TIME_ALIGN runs on every per-table block before it enters the ts merge, so
  // state is keyed by the block uid.  It must also finish before the scan
  // limit/filter would drop rows the interpolation still needs.
  code = createScanAlignStage(&pInfo->pAlignStage, &pInfo->base, pTableScanNode, pTaskInfo);
  QUERY_CHECK_CODE(code, lino, _error);

  if (pTableScanNode->scan.pScanPseudoCols != NULL) {
    SExprSupp* pSup = &pInfo->base.pseudoSup;
    code = createExprInfo(pTableScanNode->scan.pScanPseudoCols, NULL, &pSup->pExprInfo, &pSup->numOfExprs);
    QUERY_CHECK_CODE(code, lino, _error);

    pSup->pCtx = createSqlFunctionCtx(pSup->pExprInfo, pSup->numOfExprs, &pSup->rowEntryInfoOffset,
                                      &pTaskInfo->storageAPI.functionStore);
    QUERY_CHECK_NULL(pSup->pCtx, code, lino, _error, terrno);
  }

  pInfo->scanInfo = (SScanInfo){.numOfAsc = pTableScanNode->scanSeq[0], .numOfDesc = pTableScanNode->scanSeq[1]};

  if (tsMetaEntryCache && readHandle->streamRtInfo == NULL) {
    pInfo->base.metaCache.pTableMetaEntryCache = taosLRUCacheInit(tsMetaEntryCacheSize, -1, .5);
    QUERY_CHECK_NULL(pInfo->base.metaCache.pTableMetaEntryCache, code, lino, _error, terrno);
  }

  pInfo->base.readerAPI = pTaskInfo->storageAPI.tsdReader;
  pInfo->base.dataBlockLoadFlag = FUNC_DATA_REQUIRED_DATA_LOAD;
  pInfo->base.scanFlag = MAIN_SCAN;
  pInfo->base.readHandle = *readHandle;

  pInfo->readIdx = -1;

  pInfo->base.limitInfo.limit.limit = -1;
  pInfo->base.limitInfo.slimit.limit = -1;
  pInfo->base.pTableListInfo = pTableListInfo;
  pInfo->paraTableBegin = 0;
  pInfo->paraTableEnd = INT32_MAX;
  if (NULL == pTaskInfo->pScanSlices &&
      (pTaskInfo->paraRange.type == PARA_EXEC_TABLE || pTaskInfo->paraRange.type == PARA_EXEC_GROUP)) {
    pInfo->paraTableBegin = pTaskInfo->paraRange.range.ordinal.begin;
    pInfo->paraTableEnd = pTaskInfo->paraRange.range.ordinal.end;
    if (pInfo->paraTableBegin < 0 || pInfo->paraTableEnd <= pInfo->paraTableBegin) {
      qError("invalid merge scan para slice [%d,%d), %s", pInfo->paraTableBegin, pInfo->paraTableEnd,
             GET_TASKID(pTaskInfo));
      code = TSDB_CODE_INVALID_PARA;
      goto _error;
    }
  }

  pInfo->sample.sampleRatio = pTableScanNode->ratio;
  pInfo->sample.seed = taosGetTimestampSec();

  int32_t sortOrder = pInfo->base.cond.order;
  if (pTableScanNode->scan.node.dynamicOp) {
    memcpy(&pInfo->base.orgCond, &pInfo->base.cond, sizeof(SQueryTableDataCond));
    sortOrder = pInfo->base.orgCond.order;
    memset(&pInfo->base.cond, 0, sizeof(SQueryTableDataCond));
  }

  code = filterInitFromNode((SNode*)pTableScanNode->scan.node.pConditions, &pOperator->exprSupp.pFilterInfo, 0,
                            pTaskInfo->pStreamRuntimeInfo);
  QUERY_CHECK_CODE(code, lino, _error);
  filterSetExecContext(pOperator->exprSupp.pFilterInfo, pTaskInfo, isTaskKilled);
  bindScanRemoteFilter(&pInfo->base, pTableScanNode, pTaskInfo, pOperator->exprSupp.pFilterInfo);

  initLimitInfo(pTableScanNode->scan.node.pLimit, pTableScanNode->scan.node.pSlimit, &pInfo->limitInfo);

  bool hasLimit = pInfo->limitInfo.limit.limit != -1;

  initResultSizeInfo(&pOperator->resultInfo, 1024);
  pInfo->pResBlock = createDataBlockFromDescNode(pDescNode);
  QUERY_CHECK_NULL(pInfo->pResBlock, code, lino, _error, terrno);
  code = blockDataEnsureCapacity(pInfo->pResBlock, pOperator->resultInfo.capacity);
  QUERY_CHECK_CODE(code, lino, _error);
  if (!hasLimit && blockDataGetRowSize(pInfo->pResBlock) >= 256 && !pTableScanNode->smallDataTsSort) {
    pInfo->bSortRowId = true;
  } else {
    pInfo->bSortRowId = false;
  }

  code = prepareDataBlockBuf(pInfo->pResBlock, &pInfo->base.matchInfo);
  QUERY_CHECK_CODE(code, lino, _error);

  // Refill template: the merge scan fills pResBlock from the sort handle each round, so after a
  // handoff it needs a twin to allocate the replacement from without reading the old block.
  code = refreshScanProtoBlock(&pInfo->pResProto, pInfo->pResBlock);
  QUERY_CHECK_CODE(code, lino, _error);

  code = generateSortByTsPkInfo(pInfo->base.matchInfo.pList, sortOrder, &pInfo->pSortInfo);
  QUERY_CHECK_CODE(code, lino, _error);

  code = createOneDataBlock(pInfo->pResBlock, false, &pInfo->pReaderBlock);
  QUERY_CHECK_CODE(code, lino, _error);

  pInfo->needCountEmptyTable = tsCountAlwaysReturnValue && pTableScanNode->needCountEmptyTable;

  int32_t  rowSize = pInfo->pResBlock->info.rowSize;
  uint32_t nCols = taosArrayGetSize(pInfo->pResBlock->pDataBlock);

  pInfo->bufPageSize = getProperSortPageSize(rowSize, nCols);
  if (pInfo->bufPageSize < 65536) {
    pInfo->bufPageSize = 65536;
  }

  // start one reader variable
  code = createOneDataBlock(pInfo->pResBlock, false, &pInfo->pSortInputBlock);
  QUERY_CHECK_CODE(code, lino, _error);

  if (!tsExperimental || pInfo->pAlignStage != NULL) {
    // The fileset-delimited prefetch path caches raw blocks and returns them on
    // a later pass; those blocks would bypass the align stage.
    pInfo->filesetDelimited = false;
  } else {
    pInfo->filesetDelimited = pTableScanNode->filesetDelimited;
  }
  if (!hasLimit && !pInfo->bSortRowId && pInfo->pAlignStage == NULL &&
      pInfo->base.cond.type == TIMEWINDOW_RANGE_CONTAINED && !pInfo->base.cond.notLoadData &&
      pTaskInfo->storageAPI.tsdReader.tsdReaderSetDatablock != NULL &&
      pTaskInfo->storageAPI.tsdReader.tsdReaderSetCapacity != NULL) {
    bool fixedSchema = true;
    for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pInfo->pResBlock->pDataBlock); ++i) {
      SColumnInfoData* pCol = taosArrayGet(pInfo->pResBlock->pDataBlock, i);
      if (pCol == NULL || IS_VAR_DATA_TYPE(pCol->info.type) || pCol->info.bytes <= 0) {
        fixedSchema = false;
        break;
      }
    }
    if (fixedSchema) {
      pInfo->transferReaderBlocks = true;
      // Per-table blocks are typically <=1024 rows; a compact reader capacity
      // keeps detached blocks close to their actual size instead of retaining
      // the reader's default maxRows buffer for every source block.
      pInfo->readerBlockCapacity = 1024;
    }
  }
  // end one reader variable
  setOperatorInfo(pOperator, "TableMergeScanOperator", QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN, false, OP_NOT_OPENED,
                  pInfo, pTaskInfo);
  pOperator->exprSupp.numOfExprs = numOfCols;

  pOperator->fpSet = createOperatorFpSet(
      optrDummyOpenFn, (pTableScanNode->paraTablesSort || pTableScanNode->scan.node.dynamicOp) ? doTableMergeScanParaSubTablesNext : doTableMergeScanNext, NULL,
      destroyTableMergeScanOperatorInfo, optrDefaultBufFn, getTableMergeScanExplainExecInfo, optrDefaultGetNextExtFn,
      NULL);
  setOperatorResetStateFn(pOperator, resetTableMergeScanOperatorState);
  // pResBlock is filled by the sort handle, so the replacement is cloned from the twin template.
  setOperatorRefillResultFn(pOperator, optrRefillTableMergeScanRes);

  *pOptrInfo = pOperator;
  return code;

_error:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  pTaskInfo->code = code;
  if (pInfo != NULL) {
    pInfo->base.pTableListInfo = NULL;
    destroyTableMergeScanOperatorInfo(pInfo);
  }
  if (pOperator != NULL) {
    pOperator->info = NULL;
    destroyOperator(pOperator);
  }
  return code;
}

// ====================================================================================================================
// TableCountScanOperator
static void        destoryTableCountScanOperator(void* param);
static int32_t     buildVnodeGroupedStbTableCount(STableCountScanOperatorInfo* pInfo, STableCountScanSupp* pSupp,
                                                  SSDataBlock* pRes, char* dbName, tb_uid_t stbUid, SStorageAPI* pAPI);
static int32_t     buildVnodeGroupedNtbTableCount(STableCountScanOperatorInfo* pInfo, STableCountScanSupp* pSupp,
                                                  SSDataBlock* pRes, char* dbName, SStorageAPI* pAPI);
static int32_t     buildVnodeFilteredTbCount(SOperatorInfo* pOperator, STableCountScanOperatorInfo* pInfo,
                                             STableCountScanSupp* pSupp, SSDataBlock* pRes, char* dbName);
static int32_t     buildVnodeGroupedTableCount(SOperatorInfo* pOperator, STableCountScanOperatorInfo* pInfo,
                                               STableCountScanSupp* pSupp, SSDataBlock* pRes, int32_t vgId, char* dbName);
static int32_t     buildVnodeDbTableCount(SOperatorInfo* pOperator, STableCountScanOperatorInfo* pInfo,
                                          STableCountScanSupp* pSupp, SSDataBlock* pRes);
static void        buildSysDbGroupedTableCount(SOperatorInfo* pOperator, STableCountScanOperatorInfo* pInfo,
                                               STableCountScanSupp* pSupp, SSDataBlock* pRes, size_t infodbTableNum,
                                               size_t perfdbTableNum);
static void        buildSysDbFilterTableCount(SOperatorInfo* pOperator, STableCountScanSupp* pSupp, SSDataBlock* pRes,
                                              size_t infodbTableNum, size_t perfdbTableNum);
static const char* GROUP_TAG_DB_NAME = "db_name";
static const char* GROUP_TAG_STABLE_NAME = "stable_name";

int32_t tblCountScanGetGroupTagsSlotId(const SNodeList* scanCols, STableCountScanSupp* supp) {
  if (scanCols != NULL) {
    SNode* pNode = NULL;
    FOREACH(pNode, scanCols) {
      if (nodeType(pNode) != QUERY_NODE_TARGET) {
        return TSDB_CODE_QRY_SYS_ERROR;
      }
      STargetNode* targetNode = (STargetNode*)pNode;
      if (nodeType(targetNode->pExpr) != QUERY_NODE_COLUMN) {
        return TSDB_CODE_QRY_SYS_ERROR;
      }
      SColumnNode* colNode = (SColumnNode*)(targetNode->pExpr);
      if (strcmp(colNode->colName, GROUP_TAG_DB_NAME) == 0) {
        supp->dbNameSlotId = targetNode->slotId;
      } else if (strcmp(colNode->colName, GROUP_TAG_STABLE_NAME) == 0) {
        supp->stbNameSlotId = targetNode->slotId;
      }
    }
  }
  return TSDB_CODE_SUCCESS;
}

int32_t tblCountScanGetCountSlotId(const SNodeList* pseudoCols, STableCountScanSupp* supp) {
  if (pseudoCols != NULL) {
    SNode* pNode = NULL;
    FOREACH(pNode, pseudoCols) {
      if (nodeType(pNode) != QUERY_NODE_TARGET) {
        return TSDB_CODE_QRY_SYS_ERROR;
      }
      STargetNode* targetNode = (STargetNode*)pNode;
      if (nodeType(targetNode->pExpr) != QUERY_NODE_FUNCTION) {
        return TSDB_CODE_QRY_SYS_ERROR;
      }
      SFunctionNode* funcNode = (SFunctionNode*)(targetNode->pExpr);
      if (funcNode->funcType == FUNCTION_TYPE_TABLE_COUNT) {
        supp->tbCountSlotId = targetNode->slotId;
      }
    }
  }
  return TSDB_CODE_SUCCESS;
}

int32_t tblCountScanGetInputs(SNodeList* groupTags, SName* tableName, STableCountScanSupp* supp) {
  if (groupTags != NULL) {
    SNode* pNode = NULL;
    FOREACH(pNode, groupTags) {
      if (nodeType(pNode) != QUERY_NODE_COLUMN) {
        return TSDB_CODE_QRY_SYS_ERROR;
      }
      SColumnNode* colNode = (SColumnNode*)pNode;
      if (strcmp(colNode->colName, GROUP_TAG_DB_NAME) == 0) {
        supp->groupByDbName = true;
      }
      if (strcmp(colNode->colName, GROUP_TAG_STABLE_NAME) == 0) {
        supp->groupByStbName = true;
      }
    }
  } else {
    tstrncpy(supp->dbNameFilter, tNameGetDbNameP(tableName), TSDB_DB_NAME_LEN);
    tstrncpy(supp->stbNameFilter, tNameGetTableName(tableName), TSDB_TABLE_NAME_LEN);
  }
  return TSDB_CODE_SUCCESS;
}

int32_t getTableCountScanSupp(SNodeList* groupTags, SName* tableName, SNodeList* scanCols, SNodeList* pseudoCols,
                              int8_t tbCountType, STableCountScanSupp* supp, SExecTaskInfo* taskInfo) {
  int32_t code = 0;
  code = tblCountScanGetInputs(groupTags, tableName, supp);
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s get table count scan supp. get inputs error", GET_TASKID(taskInfo));
    return code;
  }

  supp->dbNameSlotId = -1;
  supp->stbNameSlotId = -1;
  supp->tbCountSlotId = -1;
  supp->tbCountType = tbCountType;

  code = tblCountScanGetGroupTagsSlotId(scanCols, supp);
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s get table count scan supp. get group tags slot id error", GET_TASKID(taskInfo));
    return code;
  }

  code = tblCountScanGetCountSlotId(pseudoCols, supp);
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s get table count scan supp. get count error", GET_TASKID(taskInfo));
    return code;
  }
  return code;
}

int32_t createTableCountScanOperatorInfo(SReadHandle* readHandle, STableCountScanPhysiNode* pTblCountScanNode,
                                         SExecTaskInfo* pTaskInfo, SOperatorInfo** pOptrInfo) {
  QRY_PARAM_CHECK(pOptrInfo);

  int32_t                      code = TSDB_CODE_SUCCESS;
  int32_t                      lino = 0;
  SScanPhysiNode*              pScanNode = &pTblCountScanNode->scan;
  STableCountScanOperatorInfo* pInfo = taosMemoryCalloc(1, sizeof(STableCountScanOperatorInfo));
  SOperatorInfo*               pOperator = taosMemoryCalloc(1, sizeof(SOperatorInfo));
  if (!pInfo || !pOperator) {
    code = terrno;
    goto _error;
  }
  initOperatorCostInfo(pOperator);

  pInfo->readHandle = *readHandle;

  SDataBlockDescNode* pDescNode = pScanNode->node.pOutputDataBlockDesc;
  initResultSizeInfo(&pOperator->resultInfo, 1);
  pInfo->pRes = createDataBlockFromDescNode(pDescNode);
  QUERY_CHECK_NULL(pInfo->pRes, code, lino, _error, terrno);

  code = blockDataEnsureCapacity(pInfo->pRes, pOperator->resultInfo.capacity);
  QUERY_CHECK_CODE(code, lino, _error);

  code = getTableCountScanSupp(pTblCountScanNode->pGroupTags, &pTblCountScanNode->scan.tableName,
                               pTblCountScanNode->scan.pScanCols, pTblCountScanNode->scan.pScanPseudoCols,
                               pTblCountScanNode->tbCountType, &pInfo->supp, pTaskInfo);
  QUERY_CHECK_CODE(code, lino, _error);

  setOperatorInfo(pOperator, "TableCountScanOperator", QUERY_NODE_PHYSICAL_PLAN_TABLE_COUNT_SCAN, false, OP_NOT_OPENED,
                  pInfo, pTaskInfo);
  pOperator->fpSet = createOperatorFpSet(optrDummyOpenFn, doTableCountScanNext, NULL, destoryTableCountScanOperator,
                                         optrDefaultBufFn, NULL, optrDefaultGetNextExtFn, NULL);
  // pRes is refilled in place for every group, so a handed-off block needs a replacement.
  optrRegisterResField(pOperator, &pInfo->pRes);
  *pOptrInfo = pOperator;
  return code;

_error:
  if (pInfo != NULL) {
    destoryTableCountScanOperator(pInfo);
  }
  if (pOperator != NULL) {
    pOperator->info = NULL;
    destroyOperator(pOperator);
  }
  pTaskInfo->code = code;
  return code;
}

int32_t fillTableCountScanDataBlock(STableCountScanSupp* pSupp, char* dbName, char* stbName, int64_t count,
                                    SSDataBlock* pRes) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  if (pSupp->dbNameSlotId != -1) {
    QUERY_CHECK_CONDITION((strlen(dbName) > 0), code, lino, _end, TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR);
    SColumnInfoData* colInfoData = taosArrayGet(pRes->pDataBlock, pSupp->dbNameSlotId);
    QUERY_CHECK_NULL(colInfoData, code, lino, _end, terrno);

    char varDbName[TSDB_DB_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
    tstrncpy(varDataVal(varDbName), dbName, TSDB_DB_NAME_LEN);

    varDataSetLen(varDbName, strlen(dbName));
    code = colDataSetVal(colInfoData, 0, varDbName, false);
    QUERY_CHECK_CODE(code, lino, _end);
  }

  if (pSupp->stbNameSlotId != -1) {
    SColumnInfoData* colInfoData = taosArrayGet(pRes->pDataBlock, pSupp->stbNameSlotId);
    QUERY_CHECK_NULL(colInfoData, code, lino, _end, terrno);
    if (strlen(stbName) != 0) {
      char varStbName[TSDB_TABLE_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
      tstrncpy(varDataVal(varStbName), stbName, TSDB_TABLE_NAME_LEN);
      varDataSetLen(varStbName, strlen(stbName));
      code = colDataSetVal(colInfoData, 0, varStbName, false);
      QUERY_CHECK_CODE(code, lino, _end);
    } else {
      colDataSetNULL(colInfoData, 0);
    }
  }

  if (pSupp->tbCountSlotId != -1) {
    SColumnInfoData* colInfoData = taosArrayGet(pRes->pDataBlock, pSupp->tbCountSlotId);
    QUERY_CHECK_NULL(colInfoData, code, lino, _end, terrno);
    code = colDataSetVal(colInfoData, 0, (char*)&count, false);
    QUERY_CHECK_CODE(code, lino, _end);
  }
  pRes->info.rows = 1;

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static SSDataBlock* buildSysDbTableCount(SOperatorInfo* pOperator, STableCountScanOperatorInfo* pInfo) {
  STableCountScanSupp* pSupp = &pInfo->supp;
  SSDataBlock*         pRes = pInfo->pRes;

  size_t infodbTableNum;
  getInfosDbMeta(NULL, &infodbTableNum);
  infodbTableNum -= 1;
  size_t perfdbTableNum;
  getPerfDbMeta(NULL, &perfdbTableNum);

  if (pSupp->groupByDbName || pSupp->groupByStbName) {
    buildSysDbGroupedTableCount(pOperator, pInfo, pSupp, pRes, infodbTableNum, perfdbTableNum);
    return (pRes->info.rows > 0) ? pRes : NULL;
  } else {
    buildSysDbFilterTableCount(pOperator, pSupp, pRes, infodbTableNum, perfdbTableNum);
    return (pRes->info.rows > 0) ? pRes : NULL;
  }
}

static void buildSysDbFilterTableCount(SOperatorInfo* pOperator, STableCountScanSupp* pSupp, SSDataBlock* pRes,
                                       size_t infodbTableNum, size_t perfdbTableNum) {
  int32_t        code = TSDB_CODE_SUCCESS;
  int32_t        lino = 0;
  SExecTaskInfo* pTaskInfo = pOperator->pTaskInfo;
  if (strlen(pSupp->stbNameFilter) != 0) {
    // sys dbs do not contain any stable, so the count is always 0
    code = fillTableCountScanDataBlock(pSupp, "", "", 0, pRes);
    QUERY_CHECK_CODE(code, lino, _end);
  } else if (pSupp->tbCountType != 0 && pSupp->tbCountType != TSDB_SYSTEM_TABLE) {
    // sys dbs only contain SYSTEM_TABLE rows, so any other type filter yields 0
    code = fillTableCountScanDataBlock(pSupp, pSupp->dbNameFilter, "", 0, pRes);
    QUERY_CHECK_CODE(code, lino, _end);
  } else if (strcmp(pSupp->dbNameFilter, TSDB_INFORMATION_SCHEMA_DB) == 0) {
    code = fillTableCountScanDataBlock(pSupp, TSDB_INFORMATION_SCHEMA_DB, "", infodbTableNum, pRes);
    QUERY_CHECK_CODE(code, lino, _end);
  } else if (strcmp(pSupp->dbNameFilter, TSDB_PERFORMANCE_SCHEMA_DB) == 0) {
    code = fillTableCountScanDataBlock(pSupp, TSDB_PERFORMANCE_SCHEMA_DB, "", perfdbTableNum, pRes);
    QUERY_CHECK_CODE(code, lino, _end);
  } else if (strlen(pSupp->dbNameFilter) == 0) {
    code = fillTableCountScanDataBlock(pSupp, "", "", infodbTableNum + perfdbTableNum, pRes);
    QUERY_CHECK_CODE(code, lino, _end);
  } else {
    // other dbs do not exist in sys dbs, so the count is always 0
    code = fillTableCountScanDataBlock(pSupp, pSupp->dbNameFilter, pSupp->stbNameFilter, 0, pRes);
    QUERY_CHECK_CODE(code, lino, _end);
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    pTaskInfo->code = code;
    T_LONG_JMP(pTaskInfo->env, code);
  }
  setOperatorCompleted(pOperator);
}

static void buildSysDbGroupedTableCount(SOperatorInfo* pOperator, STableCountScanOperatorInfo* pInfo,
                                        STableCountScanSupp* pSupp, SSDataBlock* pRes, size_t infodbTableNum,
                                        size_t perfdbTableNum) {
  int32_t        code = TSDB_CODE_SUCCESS;
  int32_t        lino = 0;
  SExecTaskInfo* pTaskInfo = pOperator->pTaskInfo;
  if (pInfo->currGrpIdx == 0) {
    uint64_t groupId = 0;
    if (pSupp->groupByDbName) {
      groupId = calcGroupId(TSDB_INFORMATION_SCHEMA_DB, strlen(TSDB_INFORMATION_SCHEMA_DB));
    } else {
      groupId = calcGroupId("", 0);
    }

    pRes->info.id.groupId = groupId;
    code = fillTableCountScanDataBlock(pSupp, TSDB_INFORMATION_SCHEMA_DB, "", infodbTableNum, pRes);
    QUERY_CHECK_CODE(code, lino, _end);
  } else if (pInfo->currGrpIdx == 1) {
    uint64_t groupId = 0;
    if (pSupp->groupByDbName) {
      groupId = calcGroupId(TSDB_PERFORMANCE_SCHEMA_DB, strlen(TSDB_PERFORMANCE_SCHEMA_DB));
    } else {
      groupId = calcGroupId("", 0);
    }

    pRes->info.id.groupId = groupId;
    code = fillTableCountScanDataBlock(pSupp, TSDB_PERFORMANCE_SCHEMA_DB, "", perfdbTableNum, pRes);
    QUERY_CHECK_CODE(code, lino, _end);
  } else {
    setOperatorCompleted(pOperator);
  }
  pInfo->currGrpIdx++;

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    pTaskInfo->code = code;
    T_LONG_JMP(pTaskInfo->env, code);
  }
}

static int32_t doTableCountScanNext(SOperatorInfo* pOperator, SSDataBlock** ppRes) {
  int32_t                      code = TSDB_CODE_SUCCESS;
  SExecTaskInfo*               pTaskInfo = pOperator->pTaskInfo;
  STableCountScanOperatorInfo* pInfo = pOperator->info;
  STableCountScanSupp*         pSupp = &pInfo->supp;
  SSDataBlock*                 pRes = pInfo->pRes;

  blockDataCleanup(pRes);
  QRY_PARAM_CHECK(ppRes);

  if (pOperator->status == OP_EXEC_DONE) {
    return code;
  }

  if (pInfo->readHandle.mnd != NULL) {
    (*ppRes) = buildSysDbTableCount(pOperator, pInfo);
    return code;
  }

  code = buildVnodeDbTableCount(pOperator, pInfo, pSupp, pRes);
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed since %s", __func__, tstrerror(code));
    pTaskInfo->code = code;
    T_LONG_JMP(pTaskInfo->env, code);
  }
  if (pRes->info.rows > 0) {
    *ppRes = pRes;
  }

  return code;
}

static int32_t buildVnodeDbTableCount(SOperatorInfo* pOperator, STableCountScanOperatorInfo* pInfo,
                                      STableCountScanSupp* pSupp, SSDataBlock* pRes) {
  int32_t        code = TSDB_CODE_SUCCESS;
  int32_t        lino = 0;
  const char*    db = NULL;
  int32_t        vgId = 0;
  char           dbName[TSDB_DB_NAME_LEN] = {0};
  SExecTaskInfo* pTaskInfo = pOperator->pTaskInfo;
  SStorageAPI*   pAPI = &pTaskInfo->storageAPI;

  // get dbname
  pAPI->metaFn.getBasicInfo(pInfo->readHandle.vnode, &db, &vgId, NULL);
  SName sn = {0};

  code = tNameFromString(&sn, db, T_NAME_ACCT | T_NAME_DB);
  QUERY_CHECK_CODE(code, lino, _end);

  code = tNameGetDbName(&sn, dbName);
  QUERY_CHECK_CODE(code, lino, _end);

  if (pSupp->groupByDbName || pSupp->groupByStbName) {
    code = buildVnodeGroupedTableCount(pOperator, pInfo, pSupp, pRes, vgId, dbName);
  } else {
    code = buildVnodeFilteredTbCount(pOperator, pInfo, pSupp, pRes, dbName);
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    pTaskInfo->code = code;
  }

  return code;
}

static int32_t buildVnodeGroupedTableCount(SOperatorInfo* pOperator, STableCountScanOperatorInfo* pInfo,
                                           STableCountScanSupp* pSupp, SSDataBlock* pRes, int32_t vgId, char* dbName) {
  int32_t        code = TSDB_CODE_SUCCESS;
  int32_t        lino = 0;
  SExecTaskInfo* pTaskInfo = pOperator->pTaskInfo;
  SStorageAPI*   pAPI = &pTaskInfo->storageAPI;

  if (pSupp->groupByStbName) {
    if (pInfo->stbUidList == NULL) {
      pInfo->stbUidList = taosArrayInit(16, sizeof(tb_uid_t));
      QUERY_CHECK_NULL(pInfo->stbUidList, code, lino, _end, terrno);
      code = pAPI->metaFn.storeGetTableList(pInfo->readHandle.vnode, TSDB_SUPER_TABLE, pInfo->stbUidList);
      QUERY_CHECK_CODE(code, lino, _end);
    }

    if (pInfo->currGrpIdx < taosArrayGetSize(pInfo->stbUidList)) {
      tb_uid_t stbUid = *(tb_uid_t*)taosArrayGet(pInfo->stbUidList, pInfo->currGrpIdx);
      code = buildVnodeGroupedStbTableCount(pInfo, pSupp, pRes, dbName, stbUid, pAPI);
      QUERY_CHECK_CODE(code, lino, _end);

      pInfo->currGrpIdx++;
    } else if (pInfo->currGrpIdx == taosArrayGetSize(pInfo->stbUidList)) {
      code = buildVnodeGroupedNtbTableCount(pInfo, pSupp, pRes, dbName, pAPI);
      QUERY_CHECK_CODE(code, lino, _end);

      pInfo->currGrpIdx++;
    } else {
      setOperatorCompleted(pOperator);
    }
  } else {
    uint64_t groupId = calcGroupId(dbName, strlen(dbName));
    pRes->info.id.groupId = groupId;

    SVnodeTableNums tbNums = {0};
    pAPI->metaFn.getBasicInfo(pInfo->readHandle.vnode, NULL, NULL, &tbNums);
    code = fillTableCountScanDataBlock(pSupp, dbName, "", vnodeTbNumsTotal(&tbNums), pRes);
    QUERY_CHECK_CODE(code, lino, _end);
    setOperatorCompleted(pOperator);
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    pTaskInfo->code = code;
  }
  return code;
}

static int32_t buildVnodeFilteredTbCount(SOperatorInfo* pOperator, STableCountScanOperatorInfo* pInfo,
                                         STableCountScanSupp* pSupp, SSDataBlock* pRes, char* dbName) {
  int32_t        code = TSDB_CODE_SUCCESS;
  int32_t        lino = 0;
  SExecTaskInfo* pTaskInfo = pOperator->pTaskInfo;
  SStorageAPI*   pAPI = &pTaskInfo->storageAPI;

  if (strlen(pSupp->dbNameFilter) != 0 && strcmp(dbName, pSupp->dbNameFilter) != 0) {
    // db name not match, return count 0
    code = fillTableCountScanDataBlock(pSupp, dbName, pSupp->stbNameFilter, 0, pRes);
    QUERY_CHECK_CODE(code, lino, _end);
  } else if (strlen(pSupp->stbNameFilter) != 0) {
    uint64_t uid = 0;
    code = pAPI->metaFn.getTableUidByName(pInfo->readHandle.vnode, pSupp->stbNameFilter, &uid, pInfo->readHandle.txnId);
    if (code == TSDB_CODE_TDB_TABLE_NOT_EXIST) {
      // table not exist, return count 0
      code = fillTableCountScanDataBlock(pSupp, dbName, pSupp->stbNameFilter, 0, pRes);
      QUERY_CHECK_CODE(code, lino, _end);
    } else {
      QUERY_CHECK_CODE(code, lino, _end);

      int64_t numOfChildTables = 0;
      code = pAPI->metaFn.getNumOfChildTables(pInfo->readHandle.vnode, uid, &numOfChildTables, NULL, NULL);
      QUERY_CHECK_CODE(code, lino, _end);

      code = fillTableCountScanDataBlock(pSupp, dbName, pSupp->stbNameFilter, numOfChildTables, pRes);
      QUERY_CHECK_CODE(code, lino, _end);
    }
  } else {
    SVnodeTableNums tbNums = {0};
    pAPI->metaFn.getBasicInfo(pInfo->readHandle.vnode, NULL, NULL, &tbNums);
    // A SUPER_TABLE filter yields 0 since ins_tables contains no super-table rows
    int64_t tbNumVnode = (pSupp->tbCountType != 0) ? vnodeTbNumsByType(&tbNums, pSupp->tbCountType)
                                                   : vnodeTbNumsTotal(&tbNums);
    code = fillTableCountScanDataBlock(pSupp, dbName, "", tbNumVnode, pRes);
    QUERY_CHECK_CODE(code, lino, _end);
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    pTaskInfo->code = code;
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }

  setOperatorCompleted(pOperator);
  return code;
}

static int32_t buildVnodeGroupedNtbTableCount(STableCountScanOperatorInfo* pInfo, STableCountScanSupp* pSupp,
                                              SSDataBlock* pRes, char* dbName, SStorageAPI* pAPI) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  char    fullStbName[TSDB_TABLE_FNAME_LEN] = {0};
  if (pSupp->groupByDbName) {
    snprintf(fullStbName, TSDB_TABLE_FNAME_LEN, "%s.%s", dbName, "");
  }

  uint64_t groupId = calcGroupId(fullStbName, strlen(fullStbName));
  pRes->info.id.groupId = groupId;

  SVnodeTableNums tbNums = {0};
  pAPI->metaFn.getBasicInfo(pInfo->readHandle.vnode, NULL, NULL, &tbNums);

  int64_t numOfTables = vnodeTbNumsStandalone(&tbNums);
  if (numOfTables != 0) {
    code = fillTableCountScanDataBlock(pSupp, dbName, "", numOfTables, pRes);
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t buildVnodeGroupedStbTableCount(STableCountScanOperatorInfo* pInfo, STableCountScanSupp* pSupp,
                                              SSDataBlock* pRes, char* dbName, tb_uid_t stbUid, SStorageAPI* pAPI) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  char    stbName[TSDB_TABLE_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
  code = pAPI->metaFn.getTableNameByUid(pInfo->readHandle.vnode, stbUid, stbName, pInfo->readHandle.txnId);
  QUERY_CHECK_CODE(code, lino, _end);

  char fullStbName[TSDB_TABLE_FNAME_LEN] = {0};
  if (pSupp->groupByDbName) {
    (void)snprintf(fullStbName, TSDB_TABLE_FNAME_LEN, "%s.%s", dbName, varDataVal(stbName));
  } else {
    (void)snprintf(fullStbName, TSDB_TABLE_FNAME_LEN, "%s", varDataVal(stbName));
  }

  uint64_t groupId = calcGroupId(fullStbName, strlen(fullStbName));
  pRes->info.id.groupId = groupId;

  int64_t ctbNum = 0;
  code = pAPI->metaFn.getNumOfChildTables(pInfo->readHandle.vnode, stbUid, &ctbNum, NULL, NULL);
  QUERY_CHECK_CODE(code, lino, _end);
  code = fillTableCountScanDataBlock(pSupp, dbName, varDataVal(stbName), ctbNum, pRes);
  QUERY_CHECK_CODE(code, lino, _end);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static void destoryTableCountScanOperator(void* param) {
  STableCountScanOperatorInfo* pTableCountScanInfo = param;
  blockDataDestroy(pTableCountScanInfo->pRes);

  taosArrayDestroy(pTableCountScanInfo->stbUidList);
  taosMemoryFreeClear(param);
}
