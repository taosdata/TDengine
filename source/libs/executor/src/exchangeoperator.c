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
#include "filter.h"
#include "function.h"
#include "operator.h"
#if defined(BUILD_TEST)
#include "ttestgate.h"
#include "osFile.h"
#include "osSleep.h"
#include "osSystem.h"
#include "osTime.h"
#endif
#include "query.h"
#include "querytask.h"
#include "streamTimeAlignBatch.h"
#include "tdatablock.h"
#include "thash.h"
#include "tmsg.h"
#include "tref.h"
#include "trpc.h"
#include "tuuid.h"
#include "tglobal.h"
#include "tmisce.h"

typedef struct SFetchRspHandleWrapper {
  int64_t  exchangeId;
  int32_t  sourceIndex;
  int64_t  seqId;
  uint64_t cqFetchSeq;
  int64_t  connId;
  int32_t  refCount;
  uint64_t streamFetchId;
  bool     localBlockFetch;
  bool     timeAlignFetch;
  bool     traceLifecycle;
  uint64_t queryId;
  uint64_t taskId;
  int64_t  blockId;
  int64_t  fetchId;
#if defined(BUILD_TEST)
  bool     testRoot;
#endif
} SFetchRspHandleWrapper;

#if defined(BUILD_TEST)
static void waitFetchRetryTestBarrier(SFetchRspHandleWrapper* trace,
                                      const SDataBuf* response,
                                      int32_t code);

static void traceFetchTestEvent(const SFetchRspHandleWrapper* trace,
                                const char* event) {
  if (!trace->traceLifecycle) {
    return;
  }
  qDebug("QID:0x%" PRIx64 ", TID:0x%" PRIx64
         " %s, exchangeId:%" PRId64 ", blockId:%" PRId64
         ", fetchId:%" PRId64 ", sourceIndex:%d, seqId:%" PRId64,
         trace->queryId, trace->taskId, event, trace->exchangeId,
         trace->blockId, trace->fetchId, trace->sourceIndex, trace->seqId);
}

static void waitFetchTestBarrier(const SFetchRspHandleWrapper* trace) {
  if (!trace->testRoot || !trace->traceLifecycle) {
    return;
  }
  char directory[PATH_MAX];
  if (taosGetEnv("TD_JOIN_TEST_FETCH_GATE_DIR", directory,
                 sizeof(directory)) <= 0) {
    return;
  }

  int32_t savedErrno = terrno;
  char held[PATH_MAX], release[PATH_MAX];
  TdFilePtr file = NULL;
  if (!taosTestGatePath(held, sizeof(held), directory, "held")) {
    goto _done;
  }
  if (!taosTestGatePath(release, sizeof(release), directory, "release")) {
    goto _done;
  }
  if (!taosTestGateArmed(directory, trace->queryId)) {
    goto _done;
  }

  file = taosOpenPrivateFile(held,
                             TD_FILE_CREATE | TD_FILE_EXCL | TD_FILE_WRITE);
  if (file == NULL) {
    goto _done;
  }
  int32_t code = taosCloseFile(&file);
  if (code != TSDB_CODE_SUCCESS) {
    goto _done;
  }

  // Holding no Exchange reference lets DROP finish before the late callback.
  traceFetchTestEvent(trace, "fetch test barrier held");
  int64_t deadline = taosGetMonoTimestampMs() + 30000;
  while (!taosCheckExistFile(release)) {
    if (taosGetMonoTimestampMs() >= deadline) {
      traceFetchTestEvent(trace, "fetch test barrier timed out");
      goto _done;
    }
    taosMsleep(10);
  }
  traceFetchTestEvent(trace, "fetch test barrier resumed");

_done:
  if (file != NULL) {
    (void)taosCloseFile(&file);
  }
  terrno = savedErrno;
}
#endif

static void releaseFetchContextRef(SFetchRspHandleWrapper* pWrapper) {
  if (pWrapper == NULL) {
    return;
  }
  if (atomic_sub_fetch_32(&pWrapper->refCount, 1) != 0) {
    return;
  }
  if (!pWrapper->traceLifecycle) {
    taosAutoMemoryFree(pWrapper);
    return;
  }
  const SFetchRspHandleWrapper trace = *pWrapper;
  taosAutoMemoryFree(pWrapper);
  if (trace.traceLifecycle) {
    qDebug("QID:0x%" PRIx64 ", TID:0x%" PRIx64
           " fetch context released, exchangeId:%" PRId64
           ", blockId:%" PRId64 ", fetchId:%" PRId64
           ", sourceIndex:%d, seqId:%" PRId64,
           trace.queryId, trace.taskId, trace.exchangeId, trace.blockId,
           trace.fetchId, trace.sourceIndex, trace.seqId);
  }
}

static void freeFetchContext(void* param) {
  releaseFetchContextRef((SFetchRspHandleWrapper*)param);
}

// vtable two-pass: cap the empty-rsp retry rounds so a wedged phase-2 rescan (remote
// cquery stuck, sink never filled, never completed) fails with a clear error instead of
// retrying forever. At the 50ms backoff cap this bounds the wait to ~30s.
#define EX_TWO_PASS_MAX_RETRY_ROUNDS 600

typedef struct SSourceDataInfo {
  int32_t             index;
  int64_t             seqId;
  uint64_t            cqFetchSeq;
  uint64_t            cqAcceptedSeq;
  bool                cqFetchInFlight;
  bool                cqResponseAccepted;
  uint64_t            streamFetchId;
  SRWLatch            lock;
  SRetrieveTableRsp*  pRsp;
  /*
   * Handed-over blocks waiting for the operator thread, in arrival order. One fetch response can
   * carry a batch of them, exactly like the encoded path packs several blocks per response; the
   * sink already caches the blocks, so the pull takes what is cached instead of paying one round
   * trip per block. Each record carries the origin it must be returned to.
   */
  SArray*             pLocalBlocks;  // SArray<SLocalFetchBlock>
  int32_t             rspLen;
  /* Non-zero when pRsp is the transport's message buffer (SDataBuf.rpcOwned): it must go back
   * with rpcFreeCont, not with the ordinary allocator. */
  int8_t              rspRpcOwned;
  uint64_t            totalRows;
  int64_t             startTime;
  int32_t             code;
  EX_SOURCE_STATUS    status;
  const char*         taskId;
  SArray*             pSrcUidList;
  int32_t             srcOpType;
  bool                tableSeq;
  char*               decompBuf;
  int32_t             decompBufSize;
  char                extErrMsg[TSDB_EXT_ERR_MSG_LEN]; // detail text carried back from the source task's failed fetch response
  SOrgTbInfo*         orgTbInfo;
  SArray*             batchOrgTbInfo; // SArray<SOrgTbInfo>
  SArray*             tagList;
  SArray*             sysScanReqs; // SArray<SSysTableScanVtbRefReq>
  bool                streamVtableRootLookup;
  EExchangeSourceType type;
  bool                isNewParam;
  /* Dynamic-shard fetch: the scan shard this source belongs to, -1 for a whole-stream fetch. */
  int32_t             dynShardId;
  STimeWindow         window;
  uint64_t            groupid;
  uint64_t            readerFetchId;
  bool                fetchSent; // need reset
  bool                currentEogSeen;  // strict Runner fetch current-group barrier state
  uint64_t            currentEogGid;
  uint64_t            lastBlockEpoch;  // newest outer group epoch this source has delivered
  bool                runnerEogBatch;
  SArray*             pRunnerEogs;  // owned tail, consumed only after returning the leading DATA
  int32_t             runnerEogIdx;
  SArray*             pReaderGroups;  // owned uint64_t actual-source gids, unsigned sorted
  SArray*             pReaderItems;   // owns decoded DATA until transferred to result queue
  int32_t             readerItemIdx;
  int32_t             readerValidatedIdx;  // next expected EOG in the received stream
  int32_t             readerConsumedIdx;   // next expected EOG in the consumed stream
  int32_t             readerMode;
  bool                readerEof;    // may coexist with unread items
  uint64_t            fetchTimes;   // per-source fetch count
  uint64_t            timeAlignFetchCount;  // completed responses, including errors
  int64_t             fetchCostUs;  // per-source total RPC round-trip (us)
} SSourceDataInfo;

static void recordSourceBlockEpoch(SSourceDataInfo* pDataInfo, const SSDataBlock* pBlock) {
  if (NULL == pDataInfo || NULL == pBlock) {
    return;
  }
  uint64_t epoch = pBlock->info.id.baseGId != 0 ? pBlock->info.id.baseGId : pBlock->info.id.groupId;
  if (epoch > pDataInfo->lastBlockEpoch) {
    pDataInfo->lastBlockEpoch = epoch;
  }
}

typedef enum EExchangeFetchResultType {
  EXCHANGE_FETCH_RESULT_NONE = 0,
  EXCHANGE_FETCH_RESULT_DATA,
  EXCHANGE_FETCH_RESULT_EOG,
  EXCHANGE_FETCH_RESULT_EOF,
} EExchangeFetchResultType;

/* A fetch payload arrives either as an ordinary copy or, on the client side, as the transport's
 * own receive buffer handed over with SDataBuf.rpcOwned. Each must go back to the allocator
 * that produced it. */
static void releaseFetchPayload(void** ppData, int8_t rpcOwned) {
  if (ppData == NULL || *ppData == NULL) {
    return;
  }
  if (rpcOwned) {
    rpcFreeCont(*ppData);
  } else {
    taosMemoryFree(*ppData);
  }
  *ppData = NULL;
}

static void destroyExchangeOperatorInfo(void* param);
static void freeBlock(void* pParam);
static void freeSourceDataInfo(void* param);
static void setAllSourcesCompleted(SOperatorInfo* pOperator);
static void clearSourceResponse(SSourceDataInfo* pDataInfo);
static void destroyExchangeMultiGroupResult(void* pParam);

static void streamTimeAlignMetricAdd(uint64_t* pValue, uint64_t delta) {
  *pValue = UINT64_MAX - *pValue < delta ? UINT64_MAX : *pValue + delta;
}

static SStreamTimeAlignRequestStats* streamTimeAlignSourceStats(SExchangeInfo* pExchange,
                                                                const SSourceDataInfo* pDataInfo) {
  if (pExchange == NULL || pExchange->pTaskInfo == NULL || pDataInfo == NULL ||
      pDataInfo->type != EX_SRC_TYPE_VSTB_SCAN) {
    return NULL;
  }
  SStreamRuntimeInfo* pRuntime = pExchange->pTaskInfo->pStreamRuntimeInfo;
  if (pRuntime == NULL || !BIT_FLAG_TEST_MASK(pRuntime->funcInfo.addOptions, STREAM_OPTION_TIME_ALIGN)) return NULL;
  return &pRuntime->timeAlignStats;
}

static void streamTimeAlignRecordReset(SExchangeInfo* pExchange, const SSourceDataInfo* pDataInfo) {
  SStreamTimeAlignRequestStats* pStats = streamTimeAlignSourceStats(pExchange, pDataInfo);
  if (pStats != NULL) streamTimeAlignMetricAdd(&pStats->sourceResetCount, 1);
}

static void streamTimeAlignFlushFetches(SExchangeInfo* pExchange, SSourceDataInfo* pDataInfo) {
  SStreamTimeAlignRequestStats* pStats = streamTimeAlignSourceStats(pExchange, pDataInfo);
  if (pStats == NULL) return;
  uint64_t fetchCount = atomic_exchange_64(&pDataInfo->timeAlignFetchCount, 0);
  streamTimeAlignMetricAdd(&pStats->sourceFetchCount, fetchCount);
}

static void streamTimeAlignRecordRows(SExchangeInfo* pExchange, SSourceDataInfo* pDataInfo, int64_t rows,
                                      int32_t bytes) {
  SStreamTimeAlignRequestStats* pStats = streamTimeAlignSourceStats(pExchange, pDataInfo);
  if (pStats == NULL || rows < 0 || bytes < 0) return;
  streamTimeAlignMetricAdd(&pStats->sourceRows, (uint64_t)rows);
  streamTimeAlignMetricAdd(&pStats->sourceRspBytes, (uint64_t)bytes);
}

int32_t getExchangeReaderSourceOpType(const SOperatorInfo* pOperator) {
  if (pOperator == NULL || pOperator->operatorType != QUERY_NODE_PHYSICAL_PLAN_EXCHANGE || pOperator->info == NULL) {
    return QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN;
  }

  const SExchangeInfo* pExchangeInfo = pOperator->info;
  if (pExchangeInfo->readerSrcOpType == QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN ||
      pExchangeInfo->readerSrcOpType == QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN) {
    return pExchangeInfo->readerSrcOpType;
  }
  return QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN;
}

static int32_t loadRemoteDataCallback(void* param, SDataBuf* pMsg, int32_t code);

static bool exchangeCqResponseMatches(SExchangeInfo* pExchangeInfo, int32_t index,
                                      const SFetchRspHandleWrapper* pWrapper) {
  const SDownstreamSourceNode* pSource = taosArrayGet(pExchangeInfo->pSources, index);
  const SSourceDataInfo*       pDataInfo = taosArrayGet(pExchangeInfo->pSourceDataInfo, index);
  if (pSource == NULL || pDataInfo == NULL || pWrapper == NULL ||
      pSource->cqMode != CQ_QUERY_MODE_DISPATCH) {
    return true;
  }
  return pWrapper->seqId == atomic_load_64(&pExchangeInfo->seqId) &&
         pWrapper->cqFetchSeq != 0 &&
         pWrapper->cqFetchSeq == pDataInfo->cqFetchSeq &&
         pDataInfo->cqFetchInFlight &&
         !pDataInfo->cqResponseAccepted;
}

static int32_t exchangeDecodeCqFetchResponse(const void* payload, uint32_t len, int8_t expectedRole,
                                             int64_t expectedStartupId, uint64_t expectedSeq, void** ppBody,
                                             int32_t* pBodyLen) {
  if (payload == NULL || ppBody == NULL || pBodyLen == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  *ppBody = NULL;
  *pBodyLen = 0;
  if (len < sizeof(SCqFetchRspFrame)) {
    return TSDB_CODE_QRY_INVALID_MSG;
  }

  const SCqFetchRspFrame* frame = payload;
  uint32_t bodyLen = len - (uint32_t)sizeof(*frame);
  if (frame->magic != CQ_FETCH_RSP_FRAME_MAGIC || frame->version != CQ_FETCH_RSP_FRAME_VERSION ||
      frame->role != expectedRole || frame->startupId != expectedStartupId ||
      frame->fetchSeq != expectedSeq || frame->bodyLen != bodyLen ||
      bodyLen < sizeof(SRetrieveTableRsp)) {
    qError("invalid CQ fetch response frame, role:%d/%d, startupId:%" PRId64 "/%" PRId64
           ", seq:%" PRIu64 "/%" PRIu64 ", bodyLen:%u/%u",
           frame->role, expectedRole, frame->startupId, expectedStartupId, frame->fetchSeq,
           expectedSeq, frame->bodyLen, bodyLen);
    return TSDB_CODE_TMQ_CQ_STALE_STATE;
  }

  void* body = taosMemoryMalloc(bodyLen);
  if (body == NULL) {
    return terrno;
  }
  memcpy(body, (const char*)payload + sizeof(*frame), bodyLen);
  *ppBody = body;
  *pBodyLen = (int32_t)bodyLen;
  return TSDB_CODE_SUCCESS;
}

static void exchangeReleaseFetchConnection(SExchangeInfo* pExchangeInfo, int32_t index,
                                            SFetchRspHandleWrapper* pWrapper) {
  if (pExchangeInfo == NULL || pWrapper == NULL) {
    return;
  }

  int64_t connId = -1;
  taosWLockLatch(&pExchangeInfo->streamFetchLock);
  connId = pWrapper->connId;
  if (connId > 0) {
    pWrapper->connId = -1;
    if (pExchangeInfo->pFetchRpcHandles != NULL && index >= 0 &&
        index < (int32_t)taosArrayGetSize(pExchangeInfo->pFetchRpcHandles)) {
      int64_t* pRpcHandle = taosArrayGet(pExchangeInfo->pFetchRpcHandles, index);
      if (pRpcHandle != NULL && *pRpcHandle == connId) {
        *pRpcHandle = -1;
      }
    }
  }
  taosWUnLockLatch(&pExchangeInfo->streamFetchLock);

  if (connId > 0) {
    int32_t code = asyncFreeConnById(pExchangeInfo->pTransporter, connId);
    if (code != TSDB_CODE_SUCCESS) {
      qDebug("failed to free rpc handle, code:%s, exchange:%p, connId:%" PRId64, tstrerror(code),
             pExchangeInfo, connId);
    }
  }
}

static int32_t exchangeUpdateCqSourceResponse(SExchangeInfo* pExchangeInfo, int32_t index,
                                               const SFetchRspHandleWrapper* pWrapper, int32_t code) {
  SDownstreamSourceNode* pSource = taosArrayGet(pExchangeInfo->pSources, index);
  SSourceDataInfo*       pDataInfo = taosArrayGet(pExchangeInfo->pSourceDataInfo, index);
  if (pSource == NULL || pDataInfo == NULL || pWrapper == NULL ||
      pSource->cqMode != CQ_QUERY_MODE_DISPATCH) {
    return code;
  }
  pDataInfo->cqResponseAccepted = true;
  pDataInfo->cqFetchInFlight = false;
  return code;
}

// Vtable data-source fetch types. EX_SRC_TYPE_VSTB_SYS_SCAN is deliberately
// excluded: it is the ins_vc_cols / requested-column meta read issued by the
// dynamic query control operator, whose failures are resolution-level and are
// already upgraded to the dedicated codes server-side in
// sysTableScanFillRequestedVirtualTableCol.
static bool exIsVtbDataSource(EExchangeSourceType type) {
  switch (type) {
    case EX_SRC_TYPE_VSTB_SCAN:
    case EX_SRC_TYPE_VSTB_SOURCE_BATCH_SCAN:
    case EX_SRC_TYPE_VSTB_WIN_SCAN:
    case EX_SRC_TYPE_VSTB_AGG_SCAN:
    case EX_SRC_TYPE_VSTB_TAG_SCAN:
    case EX_SRC_TYPE_VTB_WIN_SCAN:
    case EX_SRC_TYPE_VSTB_TS_SCAN:
    case EX_SRC_TYPE_VSTB_INTERVAL_SCAN:
    case EX_SRC_TYPE_VSTB_PART_INTERVAL_SCAN:
      return true;
    default:
      return false;
  }
}

// A failed virtual-table source fetch is by construction a dependency failure
// (these sources exist only to serve vtable refs): upgrade the stock
// table/column-not-found codes to the dedicated vtable codes so clients can
// tell a broken vtable dependency from a plain missing table. The failing
// source is also formatted into extErrMsg (unless the source task already
// supplied a more precise detail text) so the client-visible error names the
// missing db.table; SHOW VTABLE VALIDATE gives the full picture.
static int32_t exUpgradeVtbSourceCode(SSourceDataInfo* pDataInfo, int32_t errCode) {
  int32_t code = errCode;
  if (code == TSDB_CODE_SUCCESS || !exIsVtbDataSource(pDataInfo->type)) {
    return code;
  }
  int32_t upgraded = code;
  switch (code) {
    case TSDB_CODE_TDB_TABLE_NOT_EXIST:
    case TSDB_CODE_PAR_TABLE_NOT_EXIST:
      upgraded = TSDB_CODE_VTABLE_SRC_TABLE_NOT_EXIST;
      break;
    case TSDB_CODE_PAR_INVALID_COLUMN:
    case TSDB_CODE_NOT_FOUND:
      upgraded = TSDB_CODE_VTABLE_SRC_COL_NOT_FOUND;
      break;
    default:
      return code;
  }
  const char* pTbName = NULL;
  int32_t     batchSize = 0;
  if (pDataInfo->orgTbInfo != NULL) {
    pTbName = pDataInfo->orgTbInfo->tbName;
  } else if (pDataInfo->batchOrgTbInfo != NULL && taosArrayGetSize(pDataInfo->batchOrgTbInfo) > 0) {
    SOrgTbInfo* pFirst = taosArrayGet(pDataInfo->batchOrgTbInfo, 0);
    pTbName = pFirst->tbName;
    batchSize = (int32_t)taosArrayGetSize(pDataInfo->batchOrgTbInfo);
  }
  if (pTbName != NULL && batchSize <= 1) {
    qError("virtual table source scan failed, source table %s, code:%s -> %s; run SHOW VTABLE VALIDATE for details",
           pTbName, tstrerror(code), tstrerror(upgraded));
  } else if (pTbName != NULL) {
    // one consolidated line: a batch failure hits the whole array, and per-table lines
    // would flood the log with duplicates and drown other messages
    qError("virtual table source scan failed, first failing source table %s of %d batched tables, code:%s -> %s; "
           "run SHOW VTABLE VALIDATE for details",
           pTbName, batchSize, tstrerror(code), tstrerror(upgraded));
  } else {
    qError("virtual table source scan failed, code:%s -> %s; run SHOW VTABLE VALIDATE for details", tstrerror(code),
           tstrerror(upgraded));
  }
  if (pTbName != NULL && pDataInfo->extErrMsg[0] == '\0') {
    // the column name is only known at the fill layer; here name the source table
    if (upgraded == TSDB_CODE_VTABLE_SRC_TABLE_NOT_EXIST) {
      (void)snprintf(pDataInfo->extErrMsg, sizeof(pDataInfo->extErrMsg), "%s: %s", tstrerror(upgraded), pTbName);
    } else {
      (void)snprintf(pDataInfo->extErrMsg, sizeof(pDataInfo->extErrMsg), "%s (source table %s)", tstrerror(upgraded),
                     pTbName);
    }
  }
  return upgraded;
}

// The source-task detail text (when present) is the client-facing error: copy it
// onto the task so qworker can attach it to the query/fetch response.
static void copySourceExtErrMsg(SExecTaskInfo* pTaskInfo, const SSourceDataInfo* pDataInfo) {
  if (pDataInfo->extErrMsg[0] != '\0' && pTaskInfo->extErrMsg[0] == '\0') {
    tstrncpy(pTaskInfo->extErrMsg, pDataInfo->extErrMsg, sizeof(pTaskInfo->extErrMsg));
  }
}

static void readFetchErrorDetail(SSourceDataInfo* source, const SDataBuf* response) {
  // The remote task can append NUL-terminated detail text to a failed response.
  if (response->pData != NULL && response->len > (int32_t)sizeof(SRetrieveTableRsp)) {
    const char* detail = ((const SRetrieveTableRsp*)response->pData)->data;
    size_t      length = response->len - sizeof(SRetrieveTableRsp);
    if (memchr(detail, '\0', length) != NULL) {
      tstrncpy(source->extErrMsg, detail, sizeof(source->extErrMsg));
    }
  }
}
static int32_t doSendFetchDataRequest(SExchangeInfo* pExchangeInfo, SExecTaskInfo* pTaskInfo, int32_t sourceIndex);
static int32_t restoreRecycledLocalBlocks(SExchangeInfo* pExchangeInfo);
static int32_t sendLocalBlockFetchDataRequest(SOperatorInfo* pOperator, int32_t sourceIndex);

static int32_t getCompletedSources(const SArray* pArray, int32_t* pRes);
static int32_t prepareConcurrentlyLoad(SOperatorInfo* pOperator);
int32_t        storeExchangeNotifyInfo(SOperatorInfo* pOperator);
static int32_t seqLoadRemoteData(SOperatorInfo* pOperator);
static int32_t prepareLoadRemoteData(SOperatorInfo* pOperator);
static int32_t handleLimitOffset(SOperatorInfo* pOperator, SLimitInfo* pLimitInfo, SSDataBlock* pBlock,
                                 bool holdDataInBuf);
static int32_t doExtractResultBlocks(SExchangeInfo* pExchangeInfo, SSourceDataInfo* pDataInfo,
                                     SStreamRuntimeInfo* pStreamRuntimeInfo);
static int32_t decodeStrictMultiGroupFetchResponse(SOperatorInfo* pOperator, SExchangeInfo* pExchangeInfo,
                                                   SSourceDataInfo* pDataInfo, int32_t sourceIndex,
                                                   EExchangeFetchResultType* pResultType, bool* pOutputQueued);

static int32_t exchangeWait(SOperatorInfo* pOperator, SExchangeInfo* pExchangeInfo);
static int32_t initReaderGroupSources(SOperatorInfo* pOperator);
static int32_t consumeReaderGroups(SOperatorInfo* pOperator);
static int32_t acceptReaderFetchResponse(SOperatorInfo* pOperator, SSourceDataInfo* pDataInfo);
static int32_t loadReaderGroupData(SOperatorInfo* pOperator);
static int32_t adoptReaderBlockDescriptor(SSDataBlock* pBlock, const SSDataBlock* pTemplate);

/*
 * A transferred local block is the producer's own result block, including any hidden reserve
 * slots appended after the visible output columns (for example the primary timestamp a scan
 * keeps for ordering). The exchange consumer is built from the exchange output descriptor, which
 * carries only the visible output columns. When the layouts differ, copy the visible prefix into
 * an exchange-owned block and return the producer block immediately; identical layouts keep the
 * zero-copy handoff.
 */
static bool exchangeBlockMatchesOutput(const SSDataBlock* pBlock, const SSDataBlock* pOutput) {
  if (pBlock == NULL || pOutput == NULL || pBlock->info.rowSize != pOutput->info.rowSize) {
    return false;
  }
  int32_t blockCols = (int32_t)taosArrayGetSize(pBlock->pDataBlock);
  int32_t outputCols = (int32_t)taosArrayGetSize(pOutput->pDataBlock);
  if (blockCols != outputCols) {
    return false;
  }
  for (int32_t i = 0; i < outputCols; ++i) {
    const SColumnInfoData* pSrcCol = taosArrayGet(pBlock->pDataBlock, i);
    const SColumnInfoData* pDstCol = taosArrayGet(pOutput->pDataBlock, i);
    if (pSrcCol == NULL || pDstCol == NULL || pSrcCol->info.type != pDstCol->info.type ||
        pSrcCol->info.bytes != pDstCol->info.bytes || pSrcCol->info.scale != pDstCol->info.scale ||
        pSrcCol->info.precision != pDstCol->info.precision) {
      return false;
    }
  }
  return true;
}

static int32_t projectLocalBlockToOutput(const SSDataBlock* pOutput, const SSDataBlock* pSrc, SSDataBlock** ppDst) {
  *ppDst = NULL;
  if (pOutput == NULL || pSrc == NULL || pSrc->info.rows <= 0) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  int32_t outputCols = (int32_t)taosArrayGetSize(pOutput->pDataBlock);
  int32_t srcCols = (int32_t)taosArrayGetSize(pSrc->pDataBlock);
  if (outputCols <= 0 || srcCols < outputCols) {
    qError("local block has %d columns, exchange output requires %d, code:%s", srcCols, outputCols,
           tstrerror(TSDB_CODE_QRY_INVALID_INPUT));
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  for (int32_t i = 0; i < outputCols; ++i) {
    const SColumnInfoData* pSrcCol = taosArrayGet(pSrc->pDataBlock, i);
    const SColumnInfoData* pDstCol = taosArrayGet(pOutput->pDataBlock, i);
    if (pSrcCol == NULL || pDstCol == NULL || pSrcCol->info.type != pDstCol->info.type ||
        pSrcCol->info.bytes != pDstCol->info.bytes || pSrcCol->info.scale != pDstCol->info.scale ||
        pSrcCol->info.precision != pDstCol->info.precision) {
      qError("local block column %d does not match exchange output schema, src type:%d bytes:%d, output type:%d bytes:%d, "
             "code:%s", i, pSrcCol == NULL ? -1 : pSrcCol->info.type, pSrcCol == NULL ? -1 : pSrcCol->info.bytes,
             pDstCol == NULL ? -1 : pDstCol->info.type, pDstCol == NULL ? -1 : pDstCol->info.bytes,
             tstrerror(TSDB_CODE_QRY_INVALID_INPUT));
      return TSDB_CODE_QRY_INVALID_INPUT;
    }
  }
  SSDataBlock* pDst = NULL;
  int32_t code = createOneDataBlock(pOutput, false, &pDst);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  code = blockDataEnsureCapacity(pDst, (uint32_t)pSrc->info.rows);
  if (code == TSDB_CODE_SUCCESS) {
    code = blockDataMergeNRows(pDst, pSrc, 0, (int32_t)pSrc->info.rows);
  }
  if (code != TSDB_CODE_SUCCESS) {
    blockDataDestroy(pDst);
    return code;
  }
  pDst->info.id = pSrc->info.id;
  pDst->info.window = pSrc->info.window;
  pDst->info.dataLoad = pSrc->info.dataLoad;
  pDst->info.scanFlag = pSrc->info.scanFlag;
  pDst->info.scanPhase = pSrc->info.scanPhase;
  pDst->info.blankFill = pSrc->info.blankFill;
  pDst->info.smaSourceRows = pSrc->info.smaSourceRows;
  pDst->info.version = pSrc->info.version;
  pDst->info.childId = pSrc->info.childId;
  pDst->info.calWin = pSrc->info.calWin;
  pDst->info.watermark = pSrc->info.watermark;
  TAOS_MEMCPY(pDst->info.parTbName, pSrc->info.parTbName, sizeof(pDst->info.parTbName));
  *ppDst = pDst;
  return TSDB_CODE_SUCCESS;
}

/*
 * Check that a fetch response from a transferring producer is a well-formed frame.
 *
 * A transferred block travels inside an ordinary result frame -- the header the producer wrote, then
 * the [compLen][rawLen] prefix, then the payload -- so this is the same frame the encoded path
 * parses; only what the payload means differs, and that is known from the source's plan, not from
 * the bytes.
 *
 * An empty frame is legitimate and means what it means everywhere else: the producer has nothing
 * left to send. It carries no block, so it is not an error -- rejecting it would turn the ordinary
 * end of a stream (or a query over a range with no data) into a protocol failure.
 */
static bool isLocalBlockFetchFrame(const void* pRspData, int32_t rspLen, SRetrieveTableRsp** ppHeader) {
  if (pRspData == NULL || ppHeader == NULL || rspLen < (int32_t)sizeof(SRetrieveTableRsp)) {
    return false;
  }

  SRetrieveTableRsp* pHeader = (SRetrieveTableRsp*)pRspData;
  if (pHeader->numOfBlocks < 0 || pHeader->numOfRows < 0) {
    return false;
  }
  if (pHeader->compLen != rspLen - (int32_t)sizeof(SRetrieveTableRsp)) {
    return false;
  }

  *ppHeader = pHeader;
  return true;
}

/* Pull one handed-over block unit out of the payload; advances *ppPayload. */
static bool extractLocalBlockUnit(const char** ppPayload, const char* pPayloadEnd, SLocalFetchBlock* pOut) {
  const char* pPayload = *ppPayload;
  if (pPayloadEnd - pPayload < PAYLOAD_PREFIX_LEN + (int64_t)sizeof(SLocalFetchBlock)) {
    return false;
  }

  int32_t unitLen = 0;
  int32_t unitRawLen = 0;
  memcpy(&unitLen, pPayload, sizeof(unitLen));
  memcpy(&unitRawLen, pPayload + sizeof(unitLen), sizeof(unitRawLen));
  if (unitLen != (int32_t)sizeof(SLocalFetchBlock) || unitRawLen != (int32_t)sizeof(SLocalFetchBlock)) {
    return false;
  }

  memcpy(pOut, pPayload + PAYLOAD_PREFIX_LEN, sizeof(*pOut));
  if (pOut->magic != LOCAL_FETCH_BLOCK_MAGIC || pOut->pBlock == NULL) {
    return false;
  }
  *ppPayload = pPayload + PAYLOAD_PREFIX_LEN + sizeof(SLocalFetchBlock);
  return true;
}

static void discardLocalBlockFetchResponse(SDataBuf* pMsg) {
  if (pMsg == NULL || pMsg->pData == NULL) {
    return;
  }

  SRetrieveTableRsp* pHeader = NULL;
  int32_t            returned = 0;
  if (isLocalBlockFetchFrame(pMsg->pData, pMsg->len, &pHeader)) {
    const char* pPayload = pHeader->data;
    const char* pPayloadEnd = pHeader->data + pHeader->compLen;
    for (int32_t i = 0; i < pHeader->numOfBlocks; ++i) {
      SLocalFetchBlock local = {0};
      if (!extractLocalBlockUnit(&pPayload, pPayloadEnd, &local)) {
        break;
      }
      // The block was transferred to us and never published, so this exchange is its holder and
      // gives it back to the task that produced it.
      qReturnHandoffBlockByIds(&local.origin, local.pBlock);
      ++returned;
    }
    qDebug("discarding a fetched local response, blocks:%d(returned:%d), rows:%" PRId64 ", completed:%d, len:%d",
          pHeader->numOfBlocks, returned, pHeader->numOfRows, pHeader->completed, pMsg->len);
  }

  releaseFetchPayload(&pMsg->pData, pMsg->rpcOwned);
}

static int32_t loadLocalBlockFetchResponse(SSourceDataInfo* pDataInfo, SDataBuf* pMsg) {
  if (pDataInfo == NULL || pMsg == NULL || pMsg->pData == NULL) {
    return TSDB_CODE_QRY_INVALID_MSG;
  }

  SRetrieveTableRsp* pHeader = NULL;
  if (!isLocalBlockFetchFrame(pMsg->pData, pMsg->len, &pHeader)) {
    return TSDB_CODE_QRY_INVALID_MSG;
  }

  const char* pPayload = pHeader->data;
  const char* pPayloadEnd = pHeader->data + pHeader->compLen;
  if (pHeader->compLen != pHeader->numOfBlocks * (int32_t)(PAYLOAD_PREFIX_LEN + sizeof(SLocalFetchBlock))) {
    return TSDB_CODE_QRY_INVALID_MSG;
  }
  if (pHeader->numOfBlocks > 0 && pDataInfo->pLocalBlocks == NULL) {
    pDataInfo->pLocalBlocks = taosArrayInit(pHeader->numOfBlocks, sizeof(SLocalFetchBlock));
    if (NULL == pDataInfo->pLocalBlocks) {
      return terrno;
    }
  }

  /* Checked before this response is added: an exchange that still holds a previous response has
   * lost track of what it consumed. */
  if (pDataInfo->pRsp != NULL || (pDataInfo->pLocalBlocks != NULL && taosArrayGetSize(pDataInfo->pLocalBlocks) > 0)) {
    qWarn("%s fetch response overwrites an unconsumed response, source:%d, prevRows:%" PRId64
          ", prevBlocks:%d, pendingBlocks:%d",
          pDataInfo->taskId == NULL ? "" : pDataInfo->taskId, pDataInfo->index,
          pDataInfo->pRsp == NULL ? 0 : pDataInfo->pRsp->numOfRows,
          pDataInfo->pRsp == NULL ? 0 : pDataInfo->pRsp->numOfBlocks,
          pDataInfo->pLocalBlocks == NULL ? 0 : (int32_t)taosArrayGetSize(pDataInfo->pLocalBlocks));
  }

  /* A failure below leaves every block in the frame, where the caller's discard walk releases the
   * whole payload. Entries already queued here point at those same blocks, so the queue is
   * dropped without returning them, or they would go home twice. */
  int64_t blockRows = 0;
  for (int32_t i = 0; i < pHeader->numOfBlocks; ++i) {
    SLocalFetchBlock local = {0};
    if (!extractLocalBlockUnit(&pPayload, pPayloadEnd, &local)) {
      taosArrayClear(pDataInfo->pLocalBlocks);
      return TSDB_CODE_QRY_INVALID_MSG;
    }
    blockRows += local.pBlock->info.rows;
    if (NULL == taosArrayPush(pDataInfo->pLocalBlocks, &local)) {
      taosArrayClear(pDataInfo->pLocalBlocks);
      return terrno;
    }
  }
  if (pPayload != pPayloadEnd) {
    taosArrayClear(pDataInfo->pLocalBlocks);
    return TSDB_CODE_QRY_INVALID_MSG;
  }
  if (pHeader->numOfBlocks > 0 && pHeader->numOfRows != blockRows) {
    qWarn("handed-over batch row count changed in flight, frameRows:%" PRId64 ", blockRows:%" PRId64
          ", blocks:%d, source:%d",
          pHeader->numOfRows, blockRows, pHeader->numOfBlocks, pDataInfo->index);
  }

  // The response buffer becomes the source's response, exactly as it does for an encoded fetch: the
  // header is already normalized and everything downstream reads it as it reads any other. The
  // blocks of this batch wait in pLocalBlocks in arrival order.
  pDataInfo->pRsp = pHeader;
  pDataInfo->rspLen = pMsg->len;
  pDataInfo->rspRpcOwned = pMsg->rpcOwned;
  pMsg->pData = NULL;
  return TSDB_CODE_SUCCESS;
}

static bool isVstbScan(SSourceDataInfo* pDataInfo) {
  return pDataInfo->type == EX_SRC_TYPE_VSTB_SCAN || pDataInfo->type == EX_SRC_TYPE_VSTB_SOURCE_BATCH_SCAN;
}

static bool isVstbSourceBatch(const SExchangeInfo* exchange) {
  const SSourceDataInfo* source = taosArrayGetSize(exchange->pSourceDataInfo) == 1
                                     ? taosArrayGet(exchange->pSourceDataInfo, 0)
                                     : NULL;
  return source != NULL && source->type == EX_SRC_TYPE_VSTB_SOURCE_BATCH_SCAN;
}
static bool isVstbWinScan(SSourceDataInfo* pDataInfo) { return pDataInfo->type == EX_SRC_TYPE_VSTB_WIN_SCAN; }
static bool isVstbAggScan(SSourceDataInfo* pDataInfo) { return pDataInfo->type == EX_SRC_TYPE_VSTB_AGG_SCAN; }
static bool isVstbTagScan(SSourceDataInfo* pDataInfo) { return pDataInfo->type == EX_SRC_TYPE_VSTB_TAG_SCAN; }
static bool isStbJoinScan(SSourceDataInfo* pDataInfo) { return pDataInfo->type == EX_SRC_TYPE_STB_JOIN_SCAN; }

/* A fetch that names one execution shard of its source task: the virtual-stable scans and the
 * stable join's parameter-driven data scans. The DQC above them decides the shard id. */
static bool isDynamicShardFetchSource(const SSourceDataInfo* pDataInfo) {
  return NULL != pDataInfo &&
         (EX_SRC_TYPE_VSTB_SCAN == pDataInfo->type || EX_SRC_TYPE_VSTB_SYS_SCAN == pDataInfo->type ||
          EX_SRC_TYPE_STB_JOIN_SCAN == pDataInfo->type) &&
         pDataInfo->dynShardId >= 0;
}

static bool isStrictRunnerFetchType(int8_t type) {
  return type == STREAM_RUNNER_FETCH_DATA || type == STREAM_RUNNER_FETCH_EOG || type == STREAM_RUNNER_FETCH_BATCH;
}

static bool hasRunnerFetchFrame(int8_t type) { return type != STREAM_RUNNER_FETCH_LEGACY; }

static bool isStrictMultiGroupRunnerSource(const SOperatorInfo* pOperator, int32_t sourceIndex) {
  const SStreamRuntimeFuncInfo* pStream =
      pOperator == NULL || pOperator->pTaskInfo == NULL ? NULL : GET_STM_RTINFO(pOperator->pTaskInfo);
  if (pOperator == NULL || pOperator->info == NULL || pOperator->pTaskInfo == NULL ||
      pOperator->pTaskInfo->execModel != OPTR_EXEC_MODEL_STREAM || pOperator->pTaskInfo->pStreamRuntimeInfo == NULL ||
      pStream == NULL || !pStream->isMultiGroupCalc || !isStaticMultiGroupJoinQualified(pOperator)) {
    return false;
  }

  const SExchangeInfo*         pExchangeInfo = pOperator->info;
  const SDownstreamSourceNode* pSource = taosArrayGet(pExchangeInfo->pSources, sourceIndex);
  return pSource != NULL && pSource->fetchMsgType == TDMT_STREAM_FETCH_FROM_RUNNER;
}

static int32_t normalizeFetchResponseHeader(SRetrieveTableRsp* pRsp, int32_t rspLen) {
  if (pRsp == NULL || rspLen < (int32_t)sizeof(SRetrieveTableRsp)) return TSDB_CODE_INVALID_MSG;

  pRsp->numOfRows = be64toh((uint64_t)pRsp->numOfRows);
  pRsp->compLen = ntohl((uint32_t)pRsp->compLen);
  pRsp->payloadLen = ntohl((uint32_t)pRsp->payloadLen);
  pRsp->useconds = be64toh((uint64_t)pRsp->useconds);
  pRsp->numOfBlocks = ntohl((uint32_t)pRsp->numOfBlocks);
  if (isStrictRunnerFetchType(pRsp->streamBlockType)) {
    pRsp->numOfCols = be64toh((uint64_t)pRsp->numOfCols);
  } else {
    pRsp->numOfCols = (int64_t)ntohl((uint32_t)pRsp->numOfCols);
  }

  int32_t bodyLen = rspLen - (int32_t)sizeof(SRetrieveTableRsp);
  if (pRsp->payloadLen < 0 || pRsp->compLen < 0 || pRsp->compLen > bodyLen || pRsp->numOfBlocks < 0 ||
      pRsp->numOfRows < 0 || pRsp->numOfCols < 0 ||
      ((isStrictRunnerFetchType(pRsp->streamBlockType) || pRsp->streamBlockType == STREAM_READER_FETCH_BATCH) &&
       pRsp->payloadLen > bodyLen)) {
    return TSDB_CODE_INVALID_MSG;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t getLocalFetchResponseLen(const void* pData, uint32_t* pRspLen) {
  if (pData == NULL || pRspLen == NULL) return TSDB_CODE_INVALID_PARA;

  int64_t allocationSize = taosMemorySize((void*)pData);
  if (allocationSize < (int64_t)sizeof(SRetrieveTableRsp)) return TSDB_CODE_INVALID_MSG;

  const SRetrieveTableRsp* pRsp = pData;
  uint32_t                 bodyLen = ntohl((uint32_t)pRsp->compLen);
  int64_t                  responseLen = (int64_t)sizeof(SRetrieveTableRsp) + bodyLen;
  if (responseLen > allocationSize || responseLen > INT32_MAX) return TSDB_CODE_INVALID_MSG;
  *pRspLen = (uint32_t)responseLen;
  return TSDB_CODE_SUCCESS;
}

static void clearSourceResponse(SSourceDataInfo* pDataInfo) {
  if (pDataInfo == NULL) return;
  releaseFetchPayload((void**)&pDataInfo->pRsp, pDataInfo->rspRpcOwned);
  pDataInfo->rspRpcOwned = 0;
  // Blocks in the queue are transferred blocks the exchange still holds; releasing them means
  // giving them back to the task that produced them.
  if (pDataInfo->pLocalBlocks != NULL) {
    for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pDataInfo->pLocalBlocks); ++i) {
      SLocalFetchBlock* pBlock = taosArrayGet(pDataInfo->pLocalBlocks, i);
      if (pBlock != NULL) {
        qReturnHandoffBlockByIds(&pBlock->origin, pBlock->pBlock);
      }
    }
    taosArrayClear(pDataInfo->pLocalBlocks);
  }
  pDataInfo->rspLen = 0;
}

static int32_t findRecycledBlock(const SArray* pRecycledBlocks, const SSDataBlock* pBlock) {
  int32_t numOfBlocks = taosArrayGetSize(pRecycledBlocks);
  for (int32_t i = 0; i < numOfBlocks; ++i) {
    if (taosArrayGetP(pRecycledBlocks, i) == pBlock) return i;
  }

  return -1;
}

static bool isLocalBlockExchangeSource(const SDownstreamSourceNode* pSource) {
  // The plan is the only thing that decides how a source's blocks travel. There is no "local
  // execution" heuristic left: a source whose blocks are handed over says so, and one that does
  // not is an ordinary fetch no matter where it runs.
  return NULL != pSource && pSource->blockHandoff == BLOCK_HANDOFF_TRANSFER;
}

static int32_t findTransferredBlockIndex(const SExchangeInfo* pExchangeInfo, const SSDataBlock* pBlock) {
  if (pExchangeInfo == NULL || pExchangeInfo->pInFlight == NULL || pBlock == NULL) {
    return -1;
  }

  int32_t numOfBlocks = taosArrayGetSize(pExchangeInfo->pInFlight);
  for (int32_t i = 0; i < numOfBlocks; ++i) {
    const SExchangeInFlightBlock* pEntry = taosArrayGet(pExchangeInfo->pInFlight, i);
    if (pEntry != NULL && pEntry->pBlock == pBlock) {
      return i;
    }
  }

  return -1;
}

/*
 * Release one block this exchange is holding.
 *
 * A block that arrived by transfer belongs to the task that produced it, and the in-flight entry is
 * the only record of who that is, so it goes back there. Anything else was filled here (decoded from
 * a fetch response) and is this exchange's own memory, so it is destroyed.
 */
static void releaseExchangeBlock(SExchangeInfo* pExchangeInfo, SSDataBlock* pBlock) {
  if (pBlock == NULL) {
    return;
  }

  int32_t index = findTransferredBlockIndex(pExchangeInfo, pBlock);
  if (index < 0) {
    blockDataDestroy(pBlock);
    return;
  }

  SExchangeInFlightBlock* pEntry = taosArrayGet(pExchangeInfo->pInFlight, index);
  qReturnHandoffBlockByIds(pEntry->hasOrigin ? &pEntry->origin : NULL, pBlock);
  taosArrayRemove(pExchangeInfo->pInFlight, index);
}

static void clearExchangeBlockList(SExchangeInfo* pExchangeInfo, SArray* pBlocks) {
  if (pBlocks == NULL) {
    return;
  }

  // Every block in these lists is held by the exchange, so every one of them is released here: back
  // to its producer when it came in by transfer, destroyed when the exchange built it.
  int32_t numOfBlocks = taosArrayGetSize(pBlocks);
  for (int32_t i = 0; i < numOfBlocks; ++i) {
    SSDataBlock* pBlock = taosArrayGetP(pBlocks, i);
    releaseExchangeBlock(pExchangeInfo, pBlock);
  }
  taosArrayClear(pBlocks);
}

static SSDataBlock* popExchangeOwnedRecycledBlock(SExchangeInfo* pExchangeInfo) {
  int32_t numOfBlocks = taosArrayGetSize(pExchangeInfo->pRecycledBlocks);
  for (int32_t i = numOfBlocks - 1; i >= 0; --i) {
    SSDataBlock* pBlock = taosArrayGetP(pExchangeInfo->pRecycledBlocks, i);
    // A transferred block carries the producer's layout; it can never stand in for a block this
    // exchange fills itself.
    if (findTransferredBlockIndex(pExchangeInfo, pBlock) >= 0) {
      continue;
    }

    taosArrayRemove(pExchangeInfo->pRecycledBlocks, i);
    return pBlock;
  }

  return NULL;
}

static void destroyRecycledVtableBlocks(SExchangeInfo* pExchangeInfo) {
  for (int32_t i = taosArrayGetSize(pExchangeInfo->pRecycledBlocks) - 1; i >= 0; --i) {
    SSDataBlock* pBlock = taosArrayGetP(pExchangeInfo->pRecycledBlocks, i);
    // Transferred blocks must go back through their original owner, including task result slots.
    if (findTransferredBlockIndex(pExchangeInfo, pBlock) >= 0) continue;
    taosArrayRemove(pExchangeInfo->pRecycledBlocks, i);
    blockDataDestroy(pBlock);
  }
}

/*
 * Release every in-flight transferred block that the consumer has finished reading.
 *
 * A transferred block is in flight from the moment this exchange accepts it until it has been moved
 * to pRecycledBlocks, which happens when the exchange hands out the next block. Up to that point the
 * downstream consumer still reads it, so releasing it earlier would hand back live rows.
 */
static int32_t restoreRecycledLocalBlocks(SExchangeInfo* pExchangeInfo) {
  if (NULL == pExchangeInfo->pInFlight) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t i = 0;
  while (i < taosArrayGetSize(pExchangeInfo->pInFlight)) {
    SExchangeInFlightBlock* pEntry = taosArrayGet(pExchangeInfo->pInFlight, i);
    if (NULL == pEntry || NULL == pEntry->pBlock) return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;

    int32_t recycledIndex = findRecycledBlock(pExchangeInfo->pRecycledBlocks, pEntry->pBlock);
    if (recycledIndex < 0) {
      ++i;
      continue;
    }

    taosArrayRemove(pExchangeInfo->pRecycledBlocks, recycledIndex);
    qReturnHandoffBlockByIds(pEntry->hasOrigin ? &pEntry->origin : NULL, pEntry->pBlock);
    taosArrayRemove(pExchangeInfo->pInFlight, i);
  }

  return TSDB_CODE_SUCCESS;
}

static void destroyExchangeMultiGroupResult(void* pParam) {
  SExchangeMultiGroupResult* pResult = pParam;
  if (pResult == NULL) return;
  blockDataDestroy(pResult->pBlock);
  taosArrayDestroy(pResult->pLineage);
  memset(pResult, 0, sizeof(*pResult));
}

static void clearPublishedLineage(SOperatorInfo* pOperator, SExchangeInfo* pExchangeInfo) {
  if (pExchangeInfo->pPublishedLineage == NULL) return;

  SStreamRuntimeFuncInfo* pRuntime = pExchangeInfo->pPublishedStream;
  if (pRuntime == NULL && pOperator != NULL && pOperator->pTaskInfo != NULL &&
      pOperator->pTaskInfo->pStreamRuntimeInfo != NULL) {
    pRuntime = &pOperator->pTaskInfo->pStreamRuntimeInfo->funcInfo;
  }
  if (pRuntime != NULL && pRuntime->pStreamBlkWinIdx == pExchangeInfo->pPublishedLineage) {
    pRuntime->pStreamBlkWinIdx = NULL;
  }
  taosArrayDestroy(pExchangeInfo->pPublishedLineage);
  pExchangeInfo->pPublishedLineage = NULL;
  pExchangeInfo->pPublishedStream = NULL;
}

static void clearReaderSourceState(SSourceDataInfo* pSource) {
  taosArrayDestroy(pSource->pReaderGroups);
  taosArrayDestroyEx(pSource->pReaderItems, tDestroyStreamReaderFetchItem);
  pSource->pReaderGroups = NULL;
  pSource->pReaderItems = NULL;
  pSource->readerItemIdx = 0;
  pSource->readerValidatedIdx = 0;
  pSource->readerConsumedIdx = 0;
  pSource->readerMode = 0;
  pSource->readerEof = false;
  pSource->readerFetchId = 0;
}

static void clearRunnerSourceState(SSourceDataInfo* pSource) {
  taosArrayDestroy(pSource->pRunnerEogs);
  pSource->pRunnerEogs = NULL;
  pSource->runnerEogIdx = 0;
  pSource->runnerEogBatch = false;
}

static void clearExchangeResultState(SOperatorInfo* pOperator, SExchangeInfo* pExchangeInfo) {
  for (int32_t i = 0; i < taosArrayGetSize(pExchangeInfo->pSourceDataInfo); ++i) {
    SSourceDataInfo* pSource = taosArrayGet(pExchangeInfo->pSourceDataInfo, i);
    clearReaderSourceState(pSource);
    clearRunnerSourceState(pSource);
  }
  pExchangeInfo->readerDimensionBatch = false;
  pExchangeInfo->readerGroupsInitialized = false;
  pExchangeInfo->readerGroupMode = pExchangeInfo->readerGroupRequested ? 0 : 1;
  pExchangeInfo->readerNextGroupIdx = 0;
  clearPublishedLineage(pOperator, pExchangeInfo);
  taosArrayClearEx(pExchangeInfo->pMultiGroupResultList, destroyExchangeMultiGroupResult);
  clearExchangeBlockList(pExchangeInfo, pExchangeInfo->pResultBlockList);
  clearExchangeBlockList(pExchangeInfo, pExchangeInfo->pRecycledBlocks);
  // Every in-flight block is also in one of the two lists just released, and releasing a block
  // removes its entry, so nothing should be left. Clearing is bookkeeping for the case where an
  // entry somehow outlived its block: its block is gone either way.
  if (NULL != pExchangeInfo->pInFlight) {
    taosArrayClear(pExchangeInfo->pInFlight);
  }
}

static int32_t acquireExchangeResultBlock(SExchangeInfo* pExchangeInfo, SSDataBlock** ppBlock) {
  *ppBlock = NULL;
  *ppBlock = popExchangeOwnedRecycledBlock(pExchangeInfo);
  if (*ppBlock != NULL) {
    blockDataCleanup(*ppBlock);
    return TSDB_CODE_SUCCESS;
  }
  return createOneDataBlock(pExchangeInfo->pDummyBlock, false, ppBlock);
}

static int32_t enqueueExchangeMultiGroupResult(SExchangeInfo* pExchangeInfo, SExchangeMultiGroupResult* pResult) {
  if (pExchangeInfo->pMultiGroupResultList == NULL) {
    pExchangeInfo->pMultiGroupResultList = taosArrayInit(16, sizeof(SExchangeMultiGroupResult));
    if (pExchangeInfo->pMultiGroupResultList == NULL) return terrno;
  }
  if (taosArrayPush(pExchangeInfo->pMultiGroupResultList, pResult) == NULL) return terrno;
  memset(pResult, 0, sizeof(*pResult));
  return TSDB_CODE_SUCCESS;
}

static void resetStrictMultiGroupBarrier(SExchangeInfo* pExchangeInfo) {
  pExchangeInfo->nextGroupIdx = 0;
  pExchangeInfo->eogSourceCount = 0;
  pExchangeInfo->strictSourcesValidated = false;
  for (int32_t i = 0; i < taosArrayGetSize(pExchangeInfo->pSourceDataInfo); ++i) {
    SSourceDataInfo* pDataInfo = taosArrayGet(pExchangeInfo->pSourceDataInfo, i);
    if (pDataInfo == NULL) continue;
    pDataInfo->currentEogSeen = false;
    pDataInfo->currentEogGid = 0;
  }
}

static bool canPollStrictMultiGroupSource(const SExchangeInfo* pExchangeInfo, int32_t sourceIndex) {
  const SSourceDataInfo* pDataInfo = taosArrayGet(pExchangeInfo->pSourceDataInfo, sourceIndex);
  return pDataInfo != NULL && pDataInfo->status != EX_SOURCE_DATA_EXHAUSTED && !pDataInfo->currentEogSeen &&
         pDataInfo->pRunnerEogs == NULL;
}

static int32_t getStrictCanonicalGroup(const SOperatorInfo* pOperator, const SExchangeInfo* pExchangeInfo,
                                       uint64_t* pGroupId, int32_t* pGroupCount) {
  if (pOperator == NULL || pOperator->pTaskInfo == NULL || pOperator->pTaskInfo->pStreamRuntimeInfo == NULL ||
      pGroupId == NULL || pGroupCount == NULL) {
    return TSDB_CODE_INVALID_MSG;
  }

  const SArray* pGroupOrder = pOperator->pTaskInfo->pStreamRuntimeInfo->funcInfo.pGroupCalcOrder;
  int32_t       groupCount = taosArrayGetSize(pGroupOrder);
  if (pGroupOrder == NULL || groupCount <= 0 || pExchangeInfo->nextGroupIdx < 0 ||
      pExchangeInfo->nextGroupIdx >= groupCount) {
    return TSDB_CODE_INVALID_MSG;
  }

  uint64_t* pExpectedGroup = taosArrayGet(pGroupOrder, pExchangeInfo->nextGroupIdx);
  if (pExpectedGroup == NULL || *pExpectedGroup == 0) return TSDB_CODE_INVALID_MSG;
  *pGroupId = *pExpectedGroup;
  *pGroupCount = groupCount;
  return TSDB_CODE_SUCCESS;
}

static int32_t acceptStrictMultiGroupFetchResult(SOperatorInfo* pOperator, SExchangeInfo* pExchangeInfo,
                                                 int32_t sourceIndex, EExchangeFetchResultType resultType,
                                                 SExchangeMultiGroupResult* pResult, bool* pOutputQueued) {
  *pOutputQueued = false;
  int32_t totalSources = taosArrayGetSize(pExchangeInfo->pSourceDataInfo);
  if (totalSources <= 0 || taosArrayGetSize(pExchangeInfo->pSources) != totalSources || sourceIndex < 0 ||
      sourceIndex >= totalSources) {
    return TSDB_CODE_INVALID_MSG;
  }
  if (!pExchangeInfo->strictSourcesValidated) {
    for (int32_t i = 0; i < totalSources; ++i) {
      if (!isStrictMultiGroupRunnerSource(pOperator, i)) return TSDB_CODE_INVALID_MSG;
    }
    pExchangeInfo->strictSourcesValidated = true;
  }

  SSourceDataInfo* pDataInfo = taosArrayGet(pExchangeInfo->pSourceDataInfo, sourceIndex);
  if (pDataInfo == NULL || pDataInfo->status == EX_SOURCE_DATA_EXHAUSTED) return TSDB_CODE_INVALID_MSG;

  const SArray* pGroupOrder = pOperator->pTaskInfo->pStreamRuntimeInfo->funcInfo.pGroupCalcOrder;
  int32_t       groupCount = taosArrayGetSize(pGroupOrder);
  if (pGroupOrder == NULL || groupCount <= 0 || pExchangeInfo->nextGroupIdx < 0 ||
      pExchangeInfo->nextGroupIdx > groupCount || pExchangeInfo->eogSourceCount < 0 ||
      pExchangeInfo->eogSourceCount > totalSources) {
    return TSDB_CODE_INVALID_MSG;
  }

  if (resultType == EXCHANGE_FETCH_RESULT_EOF) {
    if (pExchangeInfo->nextGroupIdx != groupCount || pExchangeInfo->eogSourceCount != 0) {
      return TSDB_CODE_INVALID_MSG;
    }
    pDataInfo->status = EX_SOURCE_DATA_EXHAUSTED;
    return TSDB_CODE_SUCCESS;
  }

  uint64_t expectedGroup = 0;
  int32_t  checkedGroupCount = 0;
  int32_t  code = getStrictCanonicalGroup(pOperator, pExchangeInfo, &expectedGroup, &checkedGroupCount);
  if (code != TSDB_CODE_SUCCESS || checkedGroupCount != groupCount || pResult == NULL || pDataInfo->currentEogSeen ||
      pResult->baseGId != expectedGroup) {
    return TSDB_CODE_INVALID_MSG;
  }

  if (resultType == EXCHANGE_FETCH_RESULT_DATA) {
    if (pResult->type != STREAM_RUNNER_FETCH_DATA || pResult->pBlock == NULL) return TSDB_CODE_INVALID_MSG;
    code = enqueueExchangeMultiGroupResult(pExchangeInfo, pResult);
    if (code == TSDB_CODE_SUCCESS) *pOutputQueued = true;
    return code;
  }
  if (resultType != EXCHANGE_FETCH_RESULT_EOG || pResult->type != STREAM_RUNNER_FETCH_EOG) {
    return TSDB_CODE_INVALID_MSG;
  }

  pDataInfo->currentEogSeen = true;
  pDataInfo->currentEogGid = expectedGroup;
  ++pExchangeInfo->eogSourceCount;
  if (pExchangeInfo->eogSourceCount < totalSources) return TSDB_CODE_SUCCESS;
  if (pExchangeInfo->eogSourceCount != totalSources) return TSDB_CODE_INVALID_MSG;

  code = acquireExchangeResultBlock(pExchangeInfo, &pResult->pBlock);
  if (code != TSDB_CODE_SUCCESS) return code;
  code = qSetMultiGroupEogBlock(pResult->pBlock, expectedGroup);
  if (code != TSDB_CODE_SUCCESS) return code;
  code = enqueueExchangeMultiGroupResult(pExchangeInfo, pResult);
  if (code != TSDB_CODE_SUCCESS) return code;

  ++pExchangeInfo->nextGroupIdx;
  pExchangeInfo->eogSourceCount = 0;
  for (int32_t i = 0; i < totalSources; ++i) {
    SSourceDataInfo* pSourceInfo = taosArrayGet(pExchangeInfo->pSourceDataInfo, i);
    if (pSourceInfo == NULL || !pSourceInfo->currentEogSeen || pSourceInfo->currentEogGid != expectedGroup) {
      return TSDB_CODE_INVALID_MSG;
    }
    pSourceInfo->currentEogSeen = false;
    pSourceInfo->currentEogGid = 0;
  }
  *pOutputQueued = true;
  return TSDB_CODE_SUCCESS;
}

static int32_t consumeStrictMultiGroupEog(SOperatorInfo* pOperator, int32_t sourceIndex, bool* pOutputQueued) {
  SExchangeInfo*   pExchangeInfo = pOperator->info;
  SSourceDataInfo* pSource = taosArrayGet(pExchangeInfo->pSourceDataInfo, sourceIndex);
  const uint64_t*  pGid = taosArrayGet(pSource->pRunnerEogs, pSource->runnerEogIdx);
  if (pGid == NULL) return TSDB_CODE_INVALID_MSG;

  SExchangeMultiGroupResult result = {.type = STREAM_RUNNER_FETCH_EOG, .baseGId = *pGid};
  int32_t code = acceptStrictMultiGroupFetchResult(pOperator, pExchangeInfo, sourceIndex, EXCHANGE_FETCH_RESULT_EOG,
                                                   &result, pOutputQueued);
  destroyExchangeMultiGroupResult(&result);
  if (code != TSDB_CODE_SUCCESS) return code;
  if (++pSource->runnerEogIdx == taosArrayGetSize(pSource->pRunnerEogs)) {
    taosArrayDestroy(pSource->pRunnerEogs);
    pSource->pRunnerEogs = NULL;
    pSource->runnerEogIdx = 0;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t popExchangeMultiGroupResult(SOperatorInfo* pOperator, SSDataBlock** ppBlock, bool* pPopped) {
  SExchangeInfo* pExchangeInfo = pOperator->info;
  *ppBlock = NULL;
  *pPopped = false;
  if (taosArrayGetSize(pExchangeInfo->pMultiGroupResultList) == 0) return TSDB_CODE_SUCCESS;

  // The previously returned block expires at the next getNext/pop. Batch DATA owns a fresh decoded block.
  // Recycled blocks may include transferred ones, so each goes back to wherever it came from.
  clearExchangeBlockList(pExchangeInfo, pExchangeInfo->pRecycledBlocks);
  SExchangeMultiGroupResult* pQueued = taosArrayGet(pExchangeInfo->pMultiGroupResultList, 0);
  if (pQueued == NULL || pQueued->pBlock == NULL) return TSDB_CODE_INVALID_MSG;
  SExchangeMultiGroupResult result = *pQueued;
  memset(pQueued, 0, sizeof(*pQueued));
  taosArrayRemove(pExchangeInfo->pMultiGroupResultList, 0);

  if (taosArrayPush(pExchangeInfo->pRecycledBlocks, &result.pBlock) == NULL) {
    int32_t code = terrno;
    destroyExchangeMultiGroupResult(&result);
    clearExchangeResultState(pOperator, pExchangeInfo);
    resetStrictMultiGroupBarrier(pExchangeInfo);
    return code;
  }
  *ppBlock = result.pBlock;
  result.pBlock = NULL;

  clearPublishedLineage(pOperator, pExchangeInfo);
  if (result.type == STREAM_RUNNER_FETCH_DATA) {
    pExchangeInfo->pPublishedLineage = result.pLineage;
    result.pLineage = NULL;
    pExchangeInfo->pPublishedStream = &pOperator->pTaskInfo->pStreamRuntimeInfo->funcInfo;
    pExchangeInfo->pPublishedStream->pStreamBlkWinIdx = pExchangeInfo->pPublishedLineage;
  } else if (result.type != STREAM_RUNNER_FETCH_EOG && result.type != STREAM_READER_FETCH_BATCH) {
    destroyExchangeMultiGroupResult(&result);
    return TSDB_CODE_INVALID_MSG;
  }

  destroyExchangeMultiGroupResult(&result);
  *pPopped = true;
  return TSDB_CODE_SUCCESS;
}

static void streamSequenciallyLoadRemoteData(SOperatorInfo* pOperator,
                                             SExchangeInfo* pExchangeInfo,
                                             SExecTaskInfo* pTaskInfo) {
  int32_t code = 0;
  int32_t lino = 0;
  int64_t startTs = taosGetTimestampUs();  
  int32_t  totalSources = (int32_t)taosArrayGetSize(pExchangeInfo->pSourceDataInfo);
  int32_t completed = 0;
  SSourceDataInfo* pDataInfo = NULL;
  code = getCompletedSources(pExchangeInfo->pSourceDataInfo, &completed);
  if (code != TSDB_CODE_SUCCESS) {
    goto _exit;
  }
  if (completed == totalSources) {
    qDebug("%s no load since all sources completed, completed:%d, totalSources:%d", pTaskInfo->id.str, completed, totalSources);
    setAllSourcesCompleted(pOperator);
    return;
  }

  SStreamRuntimeFuncInfo* pStream = &pTaskInfo->pStreamRuntimeInfo->funcInfo;

  while (1) {
    if (pExchangeInfo->current < 0) {
      qDebug("current %d and all sources completed, totalSources:%d", pExchangeInfo->current, totalSources);
      setAllSourcesCompleted(pOperator);
      return;
    }
    
    if (pExchangeInfo->current >= totalSources) {
      completed = 0;
      code = getCompletedSources(pExchangeInfo->pSourceDataInfo, &completed);
      if (code != TSDB_CODE_SUCCESS) {
        goto _exit;
      }
      if (completed == totalSources) {
        qDebug("stop to load since all sources completed, completed:%d, totalSources:%d", completed, totalSources);
        setAllSourcesCompleted(pOperator);
        return;
      }
      
      pExchangeInfo->current = 0;
    }

    qDebug("%s start stream exchange %p idx:%d fetch", GET_TASKID(pTaskInfo), pExchangeInfo, pExchangeInfo->current);

    pDataInfo = taosArrayGet(pExchangeInfo->pSourceDataInfo, pExchangeInfo->current);
    if (!pDataInfo) {
      qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(terrno));
      code = terrno;
      goto _exit;
    }

    if (pDataInfo->status == EX_SOURCE_DATA_EXHAUSTED) {
      pExchangeInfo->current++;
      continue;
    }
    pDataInfo->runnerEogBatch = isStrictMultiGroupRunnerSource(pOperator, pExchangeInfo->current);
    if (pDataInfo->runnerEogBatch) {
      if (pDataInfo->currentEogSeen) {
        pExchangeInfo->current++;
        continue;
      }
      if (pDataInfo->pRunnerEogs != NULL) {
        bool outputQueued = false;
        TAOS_CHECK_EXIT(consumeStrictMultiGroupEog(pOperator, pExchangeInfo->current, &outputQueued));
        pExchangeInfo->current++;
        if (outputQueued) return;
        continue;
      }
    }

    pDataInfo->status = EX_SOURCE_DATA_NOT_READY;

    {
      SDownstreamSourceNode* pSource = taosArrayGet(pExchangeInfo->pSources, pExchangeInfo->current);
      code = isLocalBlockExchangeSource(pSource)
                 ? sendLocalBlockFetchDataRequest(pOperator, pExchangeInfo->current)
                 : doSendFetchDataRequest(pExchangeInfo, pTaskInfo, pExchangeInfo->current);
    }
    if (code != TSDB_CODE_SUCCESS) {
      qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
      goto _exit;
    }
    if (pDataInfo->status == EX_SOURCE_DATA_EXHAUSTED) {
      pExchangeInfo->current++;
      continue;
    }

    while (true) {
      recordOpExecBeforeDownstream(pOperator);
      code = exchangeWait(pOperator, pExchangeInfo);
      recordOpExecAfterDownstream(pOperator, 0);

      if (code != TSDB_CODE_SUCCESS || isTaskKilled(pTaskInfo)) {
        if (code == TSDB_CODE_SUCCESS) code = pTaskInfo->code;
        goto _exit;
      }

      int64_t currSeqId = atomic_load_64(&pExchangeInfo->seqId);
      if (pDataInfo->seqId != currSeqId) {
        if (pDataInfo->pRsp != NULL) {
          pExchangeInfo->droppedRows += pDataInfo->pRsp->numOfRows;
        }
        ++pExchangeInfo->droppedResponses;
        if (pExchangeInfo->droppedResponses <= 10 || pExchangeInfo->droppedResponses % 1000 == 0) {
          qDebug("%s seq rsp reqId %" PRId64 " mismatch with exchange %p curr seqId %" PRId64
                ", dropped responses:%" PRId64 ", dropped rows:%" PRId64,
                GET_TASKID(pTaskInfo), pDataInfo->seqId, pExchangeInfo, currSeqId,
                pExchangeInfo->droppedResponses, pExchangeInfo->droppedRows);
        }
        clearSourceResponse(pDataInfo);
        continue;
      }

      break;
    }

    streamTimeAlignFlushFetches(pExchangeInfo, pDataInfo);
    SDownstreamSourceNode* pSource = taosArrayGet(pExchangeInfo->pSources, pExchangeInfo->current);
    if (!pSource) {
      qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
      code = terrno;
      goto _exit;
    }

    if (pDataInfo->code != TSDB_CODE_SUCCESS) {
      qError("%s vgId:%d, clientId:0x%" PRIx64 " taskID:0x%" PRIx64 " execId:%d error happens, code:%s",
             GET_TASKID(pTaskInfo), pSource->addr.nodeId, pSource->clientId, pSource->taskId, pSource->execId,
             tstrerror(pDataInfo->code));
      code = pDataInfo->code;
      copySourceExtErrMsg(pTaskInfo, pDataInfo);
      goto _exit;
    }

    SRetrieveTableRsp*   pRsp = pDataInfo->pRsp;
    SLoadRemoteDataInfo* pLoadInfo = &pExchangeInfo->loadInfo;

    if (isStrictMultiGroupRunnerSource(pOperator, pExchangeInfo->current) ||
        hasRunnerFetchFrame(pRsp->streamBlockType)) {
      EExchangeFetchResultType resultType = EXCHANGE_FETCH_RESULT_NONE;
      bool                     outputQueued = false;
      code = decodeStrictMultiGroupFetchResponse(pOperator, pExchangeInfo, pDataInfo, pExchangeInfo->current,
                                                 &resultType, &outputQueued);
      TAOS_CHECK_EXIT(code);
      if (resultType == EXCHANGE_FETCH_RESULT_EOF) {
        pExchangeInfo->current++;
        clearSourceResponse(pDataInfo);
        continue;
      }
      if (resultType != EXCHANGE_FETCH_RESULT_DATA && resultType != EXCHANGE_FETCH_RESULT_EOG) {
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
      updateLoadRemoteInfo(pLoadInfo, pRsp->numOfRows, pRsp->compLen, startTs, pOperator);
      streamTimeAlignRecordRows(pExchangeInfo, pDataInfo, pRsp->numOfRows, pRsp->compLen);
      pDataInfo->totalRows += pRsp->numOfRows;
      pExchangeInfo->current++;
      clearSourceResponse(pDataInfo);
      if (outputQueued) return;
      continue;
    }

    if (pRsp->numOfRows == 0) {
      if (!pRsp->completed) {
        qDebug("%s empty fetch response without completion, source:%d, shard:%d, blocks:%d, rowsOfSource:%" PRIu64,
              GET_TASKID(pTaskInfo), pDataInfo->index, pSource->outputShardId, pRsp->numOfBlocks, pDataInfo->totalRows);
      }
      qDebug("exhausted %p,%s vgId:%d, clientId:0x%" PRIx64 " taskID:0x%" PRIx64
             " execId:%d idx %d of total completed, rowsOfSource:%" PRIu64 ", totalRows:%" PRIu64 " try next", pDataInfo,
             GET_TASKID(pTaskInfo), pSource->addr.nodeId, pSource->clientId, pSource->taskId, pSource->execId,
             pExchangeInfo->current + 1, pDataInfo->totalRows, pLoadInfo->totalRows);

      pDataInfo->status = EX_SOURCE_DATA_EXHAUSTED;
      if (isVstbScan(pDataInfo) || isVstbTagScan(pDataInfo)) {
        pExchangeInfo->current = -1;
      } else {
        pExchangeInfo->current += 1;
      }
      clearSourceResponse(pDataInfo);
      continue;
    }

    code = doExtractResultBlocks(pExchangeInfo, pDataInfo, pTaskInfo->pStreamRuntimeInfo);
    TAOS_CHECK_EXIT(code);

    SRetrieveTableRsp* pRetrieveRsp = pDataInfo->pRsp;
    if (pRsp->completed == 1) {
      qDebug("exhausted %p,%s fetch msg rsp from vgId:%d, clientId:0x%" PRIx64 " taskId:0x%" PRIx64 " execId:%d numOfRows:%" PRId64
             ", rowsOfSource:%" PRIu64 ", totalRows:%" PRIu64 ", totalBytes:%" PRIu64 " try next %d/%d", pDataInfo,
             GET_TASKID(pTaskInfo), pSource->addr.nodeId, pSource->clientId, pSource->taskId, pSource->execId,
             pRetrieveRsp->numOfRows, pDataInfo->totalRows, pLoadInfo->totalRows, pLoadInfo->totalSize,
             pExchangeInfo->current + 1, totalSources);

      pDataInfo->status = EX_SOURCE_DATA_EXHAUSTED;
      if (isVstbScan(pDataInfo)) {
        pExchangeInfo->current = -1;
        clearSourceResponse(pDataInfo);
        continue;
      }
    } else {
      qDebug("%s fetch msg rsp from vgId:%d, clientId:0x%" PRIx64 " taskId:0x%" PRIx64 " execId:%d idx:%d numOfRows:%" PRId64
             ", totalRows:%" PRIu64 ", totalBytes:%" PRIu64,
             GET_TASKID(pTaskInfo), pSource->addr.nodeId, pSource->clientId, pSource->taskId, pSource->execId,
             pExchangeInfo->current, pRetrieveRsp->numOfRows, pLoadInfo->totalRows, pLoadInfo->totalSize);
    }

    updateLoadRemoteInfo(pLoadInfo, pRetrieveRsp->numOfRows, pRetrieveRsp->compLen, startTs, pOperator);
    streamTimeAlignRecordRows(pExchangeInfo, pDataInfo, pRetrieveRsp->numOfRows, pRetrieveRsp->compLen);
    pDataInfo->totalRows += pRetrieveRsp->numOfRows;

    pExchangeInfo->current++;

    clearSourceResponse(pDataInfo);
    return;
  }

_exit:

  if (code) {
    if (isStrictMultiGroupRunnerSource(pOperator, 0)) {
      clearSourceResponse(pDataInfo);
      clearExchangeResultState(pOperator, pExchangeInfo);
      resetStrictMultiGroupBarrier(pExchangeInfo);
    }
    pTaskInfo->code = code;
    qError("%s failed at line %d since %s", __FUNCTION__, lino, tstrerror(code));
  }
}


static int32_t waitForStreamFetchSource(SOperatorInfo* op, int32_t* source) {
  SExchangeInfo* exchange = op->info;
  SExecTaskInfo* task = op->pTaskInfo;
  const int32_t count = (int32_t)taosArrayGetSize(exchange->pSourceDataInfo);
  *source = -1;
  for (;;) {
    taosWLockLatch(&exchange->streamFetchLock);
    if (isTaskKilled(task)) {
      taosWUnLockLatch(&exchange->streamFetchLock);
      return task->code;
    }
    int32_t exhausted = 0;
    for (int32_t offset = 0; offset < count; ++offset) {
      int32_t index = (int32_t)(((int64_t)exchange->current + offset) % count);
      SSourceDataInfo* data = taosArrayGet(exchange->pSourceDataInfo, index);
      if (data->status == EX_SOURCE_DATA_READY) {
        // Claim this response before unlocking. A duplicate callback cannot replace it.
        data->streamFetchId = 0;
        exchange->current = (index + 1) % count;
        *source = index;
        taosWUnLockLatch(&exchange->streamFetchLock);
        return TSDB_CODE_SUCCESS;
      }
      exhausted += data->status == EX_SOURCE_DATA_EXHAUSTED;
    }
    if (exhausted == count || exchange->streamFetchPending == 0) {
      taosWUnLockLatch(&exchange->streamFetchLock);
      return exhausted == count ? TSDB_CODE_SUCCESS : TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
    exchange->streamFetchWaiting = true;
    taosWUnLockLatch(&exchange->streamFetchLock);

    recordOpExecBeforeDownstream(op);
    int32_t code = exchangeWait(op, exchange);
    recordOpExecAfterDownstream(op, 0);
    if (code != TSDB_CODE_SUCCESS) return code;
  }
}

static void discardStreamFetchResults(SOperatorInfo* op) {
  if (op->operatorType == QUERY_NODE_PHYSICAL_PLAN_EXCHANGE) {
    SExchangeInfo* exchange = op->info;
    if (exchange->streamFetchActive) {
      taosWLockLatch(&exchange->streamFetchLock);
      exchange->streamFetchDiscardResults = true;
      for (int32_t i = 0; i < taosArrayGetSize(exchange->pSourceDataInfo); ++i) {
        SSourceDataInfo* data = taosArrayGet(exchange->pSourceDataInfo, i);
        if (data->status == EX_SOURCE_DATA_READY) {
          clearSourceResponse(data);
          data->status = EX_SOURCE_DATA_EXHAUSTED;
        }
      }
      taosWUnLockLatch(&exchange->streamFetchLock);
    }
  }
  for (int32_t i = 0; i < op->numOfDownstream; ++i) {
    discardStreamFetchResults(op->pDownstream[i]);
  }
}

void streamDiscardSubqueryFetchResults(qTaskInfo_t task) {
  SExecTaskInfo* info = task;
  if (streamTaskIsSubquery(task) && info->pRoot) discardStreamFetchResults(info->pRoot);
}

static int32_t endStreamFetchRound(SOperatorInfo* op) {
  SExchangeInfo* exchange = op->info;
  int32_t code = TSDB_CODE_SUCCESS;
  // Drain outstanding Fetch responses before this execution slot starts a new round.
  while (exchange->streamFetchActive) {
    taosWLockLatch(&exchange->streamFetchLock);
    if (isTaskKilled(op->pTaskInfo)) code = op->pTaskInfo->code;
    int32_t stopCode = atomic_exchange_32(&exchange->streamFetchStopCode, TSDB_CODE_SUCCESS);
    if (stopCode != TSDB_CODE_SUCCESS) code = stopCode;
    if (exchange->streamFetchPending == 0 || code != TSDB_CODE_SUCCESS) {
      (void)atomic_add_fetch_64(&exchange->seqId, 1);
      exchange->streamFetchActive = false;
      exchange->streamFetchDiscardResults = false;
      exchange->streamFetchWaiting = false;
      exchange->streamFetchPending = 0;
      // Cancellation posts independently of the coalesced response wakeup.
      while (tsem_timewait(&exchange->ready, 0) == TSDB_CODE_SUCCESS) {
      }
      taosWUnLockLatch(&exchange->streamFetchLock);
      return code;
    }
    exchange->streamFetchWaiting = true;
    taosWUnLockLatch(&exchange->streamFetchLock);
    code = exchangeWait(op, exchange);
  }
  atomic_store_32(&exchange->streamFetchStopCode, TSDB_CODE_SUCCESS);
  (void)atomic_add_fetch_64(&exchange->seqId, 1);
  return code;
}

static void concurrentlyLoadRemoteDataImpl(SOperatorInfo* pOperator, SExchangeInfo* pExchangeInfo,
                                           SExecTaskInfo* pTaskInfo) {
  int32_t code = 0;
  int32_t lino = 0;
  size_t  totalSources = taosArrayGetSize(pExchangeInfo->pSourceDataInfo);
  int32_t completed = 0;
  const bool stream = pExchangeInfo->streamFetchActive;
  if (!stream) {
    code = getCompletedSources(pExchangeInfo->pSourceDataInfo, &completed);
    if (code != TSDB_CODE_SUCCESS) {
      pTaskInfo->code = code;
      T_LONG_JMP(pTaskInfo->env, code);
    }
    if (completed == totalSources) {
      setAllSourcesCompleted(pOperator);
      return;
    }
  }

  SSourceDataInfo* pDataInfo = NULL;

  while (1) {
    int32_t first = 0;
    int32_t end = (int32_t)totalSources;
    if (stream) {
      TAOS_CHECK_EXIT(waitForStreamFetchSource(pOperator, &first));
      if (first < 0) {
        setAllSourcesCompleted(pOperator);
        return;
      }
      end = first + 1;
    } else {
      qDebug("prepare wait for ready, %p, %s", pExchangeInfo, GET_TASKID(pTaskInfo));
      recordOpExecBeforeDownstream(pOperator);
      code = exchangeWait(pOperator, pExchangeInfo);
      recordOpExecAfterDownstream(pOperator, 0);
      if (code != TSDB_CODE_SUCCESS || isTaskKilled(pTaskInfo)) {
        T_LONG_JMP(pTaskInfo->env, pTaskInfo->code);
      }
    }

    for (int32_t i = first; i < end; ++i) {
      pDataInfo = taosArrayGet(pExchangeInfo->pSourceDataInfo, i);
      QUERY_CHECK_NULL(pDataInfo, code, lino, _exit, terrno);
      if (pDataInfo->status == EX_SOURCE_DATA_EXHAUSTED) {
        continue;
      }

      if (pDataInfo->status != EX_SOURCE_DATA_READY) {
        continue;
      }

      int64_t currSeqId = atomic_load_64(&pExchangeInfo->seqId);
      if (pDataInfo->seqId != currSeqId) {
        if (pDataInfo->pRsp != NULL) {
          pExchangeInfo->droppedRows += pDataInfo->pRsp->numOfRows;
        }
        ++pExchangeInfo->droppedResponses;
        if (pExchangeInfo->droppedResponses <= 10 || pExchangeInfo->droppedResponses % 1000 == 0) {
          qDebug("%s concurrent rsp reqId %" PRId64 " mismatch with exchange %p curr seqId %" PRId64
                ", dropped responses:%" PRId64 ", dropped rows:%" PRId64,
                GET_TASKID(pTaskInfo), pDataInfo->seqId, pExchangeInfo, currSeqId,
                pExchangeInfo->droppedResponses, pExchangeInfo->droppedRows);
        }
        clearSourceResponse(pDataInfo);
        break;
      }

      streamTimeAlignFlushFetches(pExchangeInfo, pDataInfo);
      if (pDataInfo->code != TSDB_CODE_SUCCESS) {
        code = pDataInfo->code;
        copySourceExtErrMsg(pTaskInfo, pDataInfo);
        TAOS_CHECK_EXIT(code);
      }

      tmemory_barrier();
      SRetrieveTableRsp*     pRsp = pDataInfo->pRsp;
      SDownstreamSourceNode* pSource = taosArrayGet(pExchangeInfo->pSources, pDataInfo->index);
      QUERY_CHECK_NULL(pSource, code, lino, _exit, terrno);

      // todo
      SLoadRemoteDataInfo* pLoadInfo = &pExchangeInfo->loadInfo;
      if (hasRunnerFetchFrame(pRsp->streamBlockType)) {
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
      if (pRsp->numOfRows == 0) {
        // Legacy Stream Runner Fetch signals EOF with an empty response even without completed.
        if (!pRsp->completed) {
          qDebug("%s empty fetch response without completion, source:%d, shard:%d, blocks:%d, rowsOfSource:%" PRIu64,
                GET_TASKID(pTaskInfo), pDataInfo->index, pSource->outputShardId, pRsp->numOfBlocks,
                pDataInfo->totalRows);
        }
        bool twoPassRetry = (pExchangeInfo->twoPassExchange && !pRsp->completed);
        if (twoPassRetry || (NULL != pDataInfo->pSrcUidList && !isVstbScan(pDataInfo))) {
          // two-pass exchange: phase-2 remote re-runs cquery async, the first fetch may return
          // empty before cquery fills the sink -- retry until data or completion. For other
          // exchanges, keep the original semantics (empty rsp exhausts the source).
          if (twoPassRetry) {
            // A killed/cancelled query must not sleep a whole backoff interval first.
            if (isTaskKilled(pTaskInfo)) {
              T_LONG_JMP(pTaskInfo->env, pTaskInfo->code);
            }
            // Cap the retry rounds: a phase-2 rescan that never yields data and never
            // completes must fail the query instead of holding it open forever.
            if (++pExchangeInfo->twoPassRetries > EX_TWO_PASS_MAX_RETRY_ROUNDS) {
              qError("two-pass exchange %p phase-2 retry exceeded %d rounds without data, give up, %s",
                     pExchangeInfo, EX_TWO_PASS_MAX_RETRY_ROUNDS, GET_TASKID(pTaskInfo));
              // Distinct errno, not a transport timeout: the remote phase-2 rescan wedged.
              code = TSDB_CODE_QRY_TWO_PASS_RESCAN_STALLED;
              TAOS_CHECK_EXIT(code);
            }
            // Back off exponentially (1ms -> 50ms cap) so a slow phase-2 rescan cannot turn the
            // retry into an RPC storm at round-trip speed; reset when data arrives. Yield the
            // pooled worker thread for the sleep (mirrors exchangeWait) so the backoff neither
            // holds a worker hostage nor delays a query kill/cancel.
            if (pExchangeInfo->twoPassRetryMs > 0) {
              if (pTaskInfo->pWorkerCb) {
                code = pTaskInfo->pWorkerCb->beforeBlocking(pTaskInfo->pWorkerCb->pPool);
                TAOS_CHECK_EXIT(code);
              }
              taosMsleep(pExchangeInfo->twoPassRetryMs);
              if (pTaskInfo->pWorkerCb) {
                code = pTaskInfo->pWorkerCb->afterRecoverFromBlocking(pTaskInfo->pWorkerCb->pPool);
                TAOS_CHECK_EXIT(code);
              }
              if (isTaskKilled(pTaskInfo)) {
                T_LONG_JMP(pTaskInfo->env, pTaskInfo->code);
              }
            }
            pExchangeInfo->twoPassRetryMs = (0 == pExchangeInfo->twoPassRetryMs)
                                                ? 1
                                                : TMIN(pExchangeInfo->twoPassRetryMs * 2, 50);
          }
          pDataInfo->status = EX_SOURCE_DATA_NOT_READY;
          // Free the consumed empty rsp before resending: loadRemoteDataCallback overwrites
          // pDataInfo->pRsp without freeing the old one, so every retry round would leak it.
          releaseFetchPayload((void**)&pDataInfo->pRsp, pDataInfo->rspRpcOwned);
          pDataInfo->rspRpcOwned = 0;
          code = isLocalBlockExchangeSource(pSource)
                     ? sendLocalBlockFetchDataRequest(pOperator, i)
                     : doSendFetchDataRequest(pExchangeInfo, pTaskInfo, i);
          if (code != TSDB_CODE_SUCCESS) {
            clearSourceResponse(pDataInfo);
            TAOS_CHECK_EXIT(code);
          }
        } else {
          pDataInfo->status = EX_SOURCE_DATA_EXHAUSTED;
          qDebug("exhausted %p,%s vgId:%d, clientId:0x%" PRIx64 " taskId:0x%" PRIx64
                 " execId:%d index:%d completed, rowsOfSource:%" PRIu64 ", totalRows:%" PRIu64 ", try next %d/%" PRIzu, pDataInfo,
                 GET_TASKID(pTaskInfo), pSource->addr.nodeId, pSource->clientId, pSource->taskId, pSource->execId, i,
                 pDataInfo->totalRows, pExchangeInfo->loadInfo.totalRows, i + 1, totalSources);
          clearSourceResponse(pDataInfo);
        }
        break;
      }

      TAOS_CHECK_EXIT(doExtractResultBlocks(pExchangeInfo, pDataInfo, pTaskInfo->pStreamRuntimeInfo));
      pExchangeInfo->twoPassRetryMs = 0;  // data arrived -- two-pass empty-rsp backoff restarts
      pExchangeInfo->twoPassRetries = 0;

      SRetrieveTableRsp* pRetrieveRsp = pDataInfo->pRsp;
      updateLoadRemoteInfo(pLoadInfo, pRetrieveRsp->numOfRows, pRetrieveRsp->compLen, pDataInfo->startTime, pOperator);
      streamTimeAlignRecordRows(pExchangeInfo, pDataInfo, pRetrieveRsp->numOfRows, pRetrieveRsp->compLen);
      pDataInfo->totalRows += pRetrieveRsp->numOfRows;

      if (pRsp->completed == 1) {
        pDataInfo->status = EX_SOURCE_DATA_EXHAUSTED;
        qDebug("exhausted %p,%s fetch msg rsp from vgId:%d, clientId:0x%" PRIx64 " taskId:0x%" PRIx64
               " execId:%d index:%d completed, blocks:%d, numOfRows:%" PRId64 ", rowsOfSource:%" PRIu64
               ", totalRows:%" PRIu64 ", total:%.2f Kb, try next %d/%" PRIzu, pDataInfo,
               GET_TASKID(pTaskInfo), pSource->addr.nodeId, pSource->clientId, pSource->taskId, pSource->execId, i,
               pRsp->numOfBlocks, pRsp->numOfRows, pDataInfo->totalRows, pLoadInfo->totalRows,
               pLoadInfo->totalSize / 1024.0, i + 1, totalSources);
      } else {
        qDebug("%s fetch msg rsp from vgId:%d, clientId:0x%" PRIx64 " taskId:0x%" PRIx64
               " execId:%d blocks:%d, numOfRows:%" PRId64 ", totalRows:%" PRIu64 ", total:%.2f Kb",
               GET_TASKID(pTaskInfo), pSource->addr.nodeId, pSource->clientId, pSource->taskId, pSource->execId,
               pRsp->numOfBlocks, pRsp->numOfRows, pLoadInfo->totalRows, pLoadInfo->totalSize / 1024.0);
      }

      clearSourceResponse(pDataInfo);

      if ((pDataInfo->status != EX_SOURCE_DATA_EXHAUSTED || NULL != pDataInfo->pSrcUidList) && !isVstbScan(pDataInfo) && !isVstbTagScan(pDataInfo)) {
        pDataInfo->status = EX_SOURCE_DATA_NOT_READY;
        code = isLocalBlockExchangeSource(pSource)
                   ? sendLocalBlockFetchDataRequest(pOperator, i)
                   : doSendFetchDataRequest(pExchangeInfo, pTaskInfo, i);
        if (code != TSDB_CODE_SUCCESS) {
          clearSourceResponse(pDataInfo);
          TAOS_CHECK_EXIT(code);
        }
      }
      
      return;
    }  // end loop

    if (stream) continue;
    int32_t complete1 = 0;
    code = getCompletedSources(pExchangeInfo->pSourceDataInfo, &complete1);
    if (code != TSDB_CODE_SUCCESS) {
      pTaskInfo->code = code;
      T_LONG_JMP(pTaskInfo->env, code);
    }
    if (complete1 == totalSources) {
      qDebug("all sources are completed, %s", GET_TASKID(pTaskInfo));
      setAllSourcesCompleted(pOperator);
      return;
    }
  }

_exit:

  if (code) {
    pTaskInfo->code = code;
    qError("%s failed at line %d since %s", __FUNCTION__, lino, tstrerror(code));
  }
}

static SSDataBlock* doLoadRemoteDataImpl(SOperatorInfo* pOperator) {
  int32_t        code = TSDB_CODE_SUCCESS;
  SExchangeInfo* pExchangeInfo = pOperator->info;
  SExecTaskInfo* pTaskInfo = pOperator->pTaskInfo;

  size_t totalSources = taosArrayGetSize(pExchangeInfo->pSources);

  SLoadRemoteDataInfo* pLoadInfo = &pExchangeInfo->loadInfo;
  if (pOperator->status == OP_EXEC_DONE) {
    qDebug("%s all %" PRIzu " source(s) are exhausted, total rows:%" PRIu64 " bytes:%" PRIu64 ", elapsed:%.2f ms",
           GET_TASKID(pTaskInfo), totalSources, pLoadInfo->totalRows, pLoadInfo->totalSize,
           pLoadInfo->totalElapsed / 1000.0);
    return NULL;
  }

  bool         strictPopped = false;
  SSDataBlock* p = NULL;
  code = popExchangeMultiGroupResult(pOperator, &p, &strictPopped);
  if (code != TSDB_CODE_SUCCESS) {
    pTaskInfo->code = code;
    T_LONG_JMP(pTaskInfo->env, code);
  }
  if (strictPopped) return p;

  // we have buffered retrieved datablock, return it directly
  if (taosArrayGetSize(pExchangeInfo->pResultBlockList) > 0) {
    p = taosArrayGetP(pExchangeInfo->pResultBlockList, 0);
    taosArrayRemove(pExchangeInfo->pResultBlockList, 0);
  }

  if (p != NULL) {
    void* tmp = taosArrayPush(pExchangeInfo->pRecycledBlocks, &p);
    if (!tmp) {
      code = terrno;
      qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
      pTaskInfo->code = code;
      T_LONG_JMP(pTaskInfo->env, code);
    }
    return p;
  } else {
    if (pExchangeInfo->readerGroupRequested) {
      code = loadReaderGroupData(pOperator);
      if (code != TSDB_CODE_SUCCESS) {
        clearExchangeResultState(pOperator, pExchangeInfo);
        pTaskInfo->code = code;
        T_LONG_JMP(pTaskInfo->env, code);
      }
    } else if (isVstbSourceBatch(pExchangeInfo) ||
               (pExchangeInfo->seqLoadData && (IS_NON_STREAM_MODE(pTaskInfo) || IS_STREAM_SINGLE_GRP(pTaskInfo)))) {
      code = seqLoadRemoteData(pOperator);
      if (code != TSDB_CODE_SUCCESS) {
        qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
        pTaskInfo->code = code;
        T_LONG_JMP(pTaskInfo->env, code);
      }
    } else if (IS_STREAM_MODE(pOperator->pTaskInfo) && !pExchangeInfo->streamFetchActive) {
      streamSequenciallyLoadRemoteData(pOperator, pExchangeInfo, pTaskInfo);
    } else {
      concurrentlyLoadRemoteDataImpl(pOperator, pExchangeInfo, pTaskInfo);
    }
    if (TSDB_CODE_SUCCESS != pOperator->pTaskInfo->code) {
      qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(pOperator->pTaskInfo->code));
      T_LONG_JMP(pTaskInfo->env, pOperator->pTaskInfo->code);
    }

    code = popExchangeMultiGroupResult(pOperator, &p, &strictPopped);
    if (code != TSDB_CODE_SUCCESS) {
      pTaskInfo->code = code;
      T_LONG_JMP(pTaskInfo->env, code);
    }
    if (strictPopped) return p;

    if (taosArrayGetSize(pExchangeInfo->pResultBlockList) == 0) {
      qDebug("empty resultBlockList");
      return NULL;
    } else {
      p = taosArrayGetP(pExchangeInfo->pResultBlockList, 0);
      taosArrayRemove(pExchangeInfo->pResultBlockList, 0);
      void* tmp = taosArrayPush(pExchangeInfo->pRecycledBlocks, &p);
      if (!tmp) {
        code = terrno;
        qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
        pTaskInfo->code = code;
        T_LONG_JMP(pTaskInfo->env, code);
      }

      qDebug("block with rows:%" PRId64 " loaded", p->info.rows);
      return p;
    }
  }
}

static int32_t processExchangeLoadedBlock(SOperatorInfo* pOperator, SSDataBlock* pBlock, SSDataBlock** ppRes,
                                          bool* pContinue) {
  int32_t        code = TSDB_CODE_SUCCESS;
  SExchangeInfo* pExchangeInfo = pOperator->info;
  *ppRes = NULL;
  *pContinue = false;

  if ((isStrictMultiGroupRunnerSource(pOperator, 0) || pExchangeInfo->readerGroupMode == 2) &&
      qIsMultiGroupEogBlock(pBlock)) {
    *ppRes = pBlock;
    return TSDB_CODE_SUCCESS;
  }

  int64_t inRows = blockDataGetNumOfRows(pBlock);
  code = doFilter(pBlock, pOperator->exprSupp.pFilterInfo, NULL, NULL);
  if (code != TSDB_CODE_SUCCESS) return code;
  int64_t afterFilter = blockDataGetNumOfRows(pBlock);
  pExchangeInfo->filteredRows += inRows - afterFilter;

  if (afterFilter == 0) {
    ++pExchangeInfo->zeroRowBlocks;
    qDebug("rows 0 block got, continue next load");
    *pContinue = true;
    return TSDB_CODE_SUCCESS;
  }

  SLimitInfo* pLimitInfo = &pExchangeInfo->limitInfo;
  if (hasLimitOffsetInfo(pLimitInfo)) {
    if (!pExchangeInfo->limitLogged) {
      pExchangeInfo->limitLogged = true;
      qDebug("%s exchange applies a limit to fetched rows, rows:%" PRId64 ", limit:%" PRId64 ", slimit:%" PRId64,
            GET_TASKID(pOperator->pTaskInfo), afterFilter, pLimitInfo->limit.limit, pLimitInfo->slimit.limit);
    }
    int32_t status = handleLimitOffset(pOperator, pLimitInfo, pBlock, false);
    if (status == PROJECT_RETRIEVE_CONTINUE) {
      qDebug("limit retrieve continue");
      pExchangeInfo->filteredRows += blockDataGetNumOfRows(pBlock);
      *pContinue = true;
    } else if (status == PROJECT_RETRIEVE_DONE) {
      if (pBlock->info.rows == 0) {
        pExchangeInfo->filteredRows += afterFilter;
        setOperatorCompleted(pOperator);
      } else {
        *ppRes = pBlock;
      }
    }
  } else {
    *ppRes = pBlock;
    qDebug("block with rows %" PRId64 " returned in exechange", pBlock->info.rows);
  }
  if (*ppRes != NULL) {
    pExchangeInfo->emittedRows += (*ppRes)->info.rows;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t loadRemoteDataNext(SOperatorInfo* pOperator, SSDataBlock** ppRes) {
  int32_t        code = TSDB_CODE_SUCCESS;
  int32_t        lino = 0;
  SExchangeInfo* pExchangeInfo = pOperator->info;
  SExecTaskInfo* pTaskInfo = pOperator->pTaskInfo;

  qDebug("%s start to load from exchange %p", pTaskInfo->id.str, pExchangeInfo);

  if (isStrictMultiGroupRunnerSource(pOperator, 0) && isTaskKilled(pTaskInfo)) {
    code = pTaskInfo->code;
    goto _end;
  }

  code = pOperator->fpSet._openFn(pOperator);
  QUERY_CHECK_CODE(code, lino, _end);

  if (pOperator->status == OP_EXEC_DONE) {
    (*ppRes) = NULL;
    return code;
  }

  while (1) {
    SSDataBlock* pBlock = doLoadRemoteDataImpl(pOperator);
    if (pBlock == NULL) {
      if (pOperator->status != OP_EXEC_DONE) {
        qDebug("%s exchange returns NULL before all sources completed, status:%d, listBlocks:%d, loadRows:%" PRIu64
              ", %s",
              GET_TASKID(pTaskInfo), (int32_t)pOperator->status,
              pExchangeInfo->pResultBlockList == NULL ? 0 : (int32_t)taosArrayGetSize(pExchangeInfo->pResultBlockList),
              pExchangeInfo->loadInfo.totalRows, pTaskInfo->id.str);
      }
      (*ppRes) = NULL;
      return code;
    }

    bool continueLoad = false;
    code = processExchangeLoadedBlock(pOperator, pBlock, ppRes, &continueLoad);
    QUERY_CHECK_CODE(code, lino, _end);
    if (continueLoad) continue;
    return code;
  }

_end:

  if (code != TSDB_CODE_SUCCESS) {
    if (isStrictMultiGroupRunnerSource(pOperator, 0)) {
      clearExchangeResultState(pOperator, pExchangeInfo);
      resetStrictMultiGroupBarrier(pExchangeInfo);
    }
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    pTaskInfo->code = code;
    T_LONG_JMP(pTaskInfo->env, code);
  } else {
    qDebug("empty block returned in exchange");
  }
  
  (*ppRes) = NULL;
  return code;
}

static int32_t initDataSource(int32_t numOfSources, SExchangeInfo* pInfo, const char* id) {
  pInfo->pSourceDataInfo = taosArrayInit(numOfSources, sizeof(SSourceDataInfo));
  if (pInfo->pSourceDataInfo == NULL) {
    return terrno;
  }

  if (pInfo->dynamicOp) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t len = strlen(id) + 1;
  pInfo->pTaskId = taosMemoryCalloc(1, len);
  if (!pInfo->pTaskId) {
    return terrno;
  }
  tstrncpy(pInfo->pTaskId, id, len);
  for (int32_t i = 0; i < numOfSources; ++i) {
    SSourceDataInfo dataInfo = {0};
    dataInfo.status = EX_SOURCE_DATA_NOT_READY;
    dataInfo.taskId = pInfo->pTaskId;
    dataInfo.index = i;
    /* No fetch parameter has named a shard yet: read the source's whole stream until one does. */
    dataInfo.dynShardId = -1;
    SSourceDataInfo* pDs = taosArrayPush(pInfo->pSourceDataInfo, &dataInfo);
    if (pDs == NULL) {
      taosArrayDestroyEx(pInfo->pSourceDataInfo, freeSourceDataInfo);
      pInfo->pSourceDataInfo = NULL;
      return terrno;
    }
    qDebug("init source data info %d, pDs:%p, status:%d", i, pDs, pDs->status);
  }

  return TSDB_CODE_SUCCESS;
}

/*
 * Whether this consumer owns the given source. A consumer of an exchange carries the ordinal
 * range of the producer's published shards it was assigned; one consumer may own several of
 * them, so the range, not a single shard id, is what decides. A degenerate range keeps the
 * legacy exact-id reading for callers that only ever stamped one shard.
 */
static bool exchangeSourceOwnedByShard(const SExecTaskInfo* pTaskInfo, const SDownstreamSourceNode* pSource) {
  int32_t begin = pTaskInfo->paraRange.range.ordinal.begin;
  int32_t end = pTaskInfo->paraRange.range.ordinal.end;
  if (end > begin) {
    return pSource->outputShardId >= begin && pSource->outputShardId < end;
  }
  return pSource->outputShardId == pTaskInfo->inputShardId;
}

static int32_t initExchangeOperator(SExchangePhysiNode* pExNode, SExchangeInfo* pInfo, const SExecTaskInfo* pTaskInfo,
                                    const char* id) {
  /*
   * Only an exchange that names a parallel producer shard may be filtered by the consumer's
   * input range: either it carries the producer contract, or the qworker armed the range filter
   * on a contractless exchange when it cloned the fragment per published shard. A consumer
   * fragment can also contain ordinary exchanges -- the stable join's table-scan feeds carry
   * per-pair uid parameters -- and those publish one unsharded stream that every consumer must
   * read in full. A broadcast exchange is the explicit form of that: it names a replay producer
   * and every consumer reads all of its sources, each through its own cursor.
   */
  bool filterByInputShard = !pExNode->node.dynamicOp && !pExNode->broadcastSources &&
                            pTaskInfo->paraRange.type == PARA_EXEC_EXCHANGE &&
                            (pExNode->paraContract.para.enabled || pExNode->filterSourcesByShard);
  size_t numOfSources = 0;
  SNode* sourceNode = NULL;
  FOREACH(sourceNode, pExNode->pSrcEndPoints) {
    SDownstreamSourceNode* source = (SDownstreamSourceNode*)sourceNode;
    if (!filterByInputShard || exchangeSourceOwnedByShard(pTaskInfo, source)) {
      ++numOfSources;
    }
  }

  if (numOfSources == 0 && !filterByInputShard) {
    qError("%s invalid number: %d of sources in exchange operator", id, (int32_t)numOfSources);
    return TSDB_CODE_INVALID_PARA;
  }
  if (numOfSources == 0) {
    qDebug("%s exchange has no source for parallel input shard:%d, range:[%d,%d)", id, pTaskInfo->inputShardId,
           pTaskInfo->paraRange.range.ordinal.begin, pTaskInfo->paraRange.range.ordinal.end);
  }
  pInfo->pFetchRpcHandles = taosArrayInit(numOfSources, sizeof(int64_t));
  if (!pInfo->pFetchRpcHandles) {
    return terrno;
  }
  void* ret = taosArrayReserve(pInfo->pFetchRpcHandles, numOfSources);
  if (!ret) {
    return terrno;
  }

  pInfo->pSources = taosArrayInit(numOfSources, sizeof(SDownstreamSourceNode));
  if (pInfo->pSources == NULL) {
    qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(terrno));
    return terrno;
  }

  if (pExNode->node.dynamicOp) {
    pInfo->pHashSources = tSimpleHashInit(numOfSources * 2, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT));
    if (NULL == pInfo->pHashSources) {
      qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(terrno));
      return terrno;
    }
  }

  int32_t    sourceIndex = 0;
  SListCell* pSrcEndPointCell =
      NULL != ((SNodeList*)pExNode->pSrcEndPoints) ? ((SNodeList*)pExNode->pSrcEndPoints)->pHead : NULL;
  for (; pSrcEndPointCell != NULL; pSrcEndPointCell = pSrcEndPointCell->pNext) {
    SDownstreamSourceNode* pNode = (SDownstreamSourceNode*)pSrcEndPointCell->pNode;
    if (!pNode) {
      qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(terrno));
      return terrno;
    }
    if (filterByInputShard && !exchangeSourceOwnedByShard(pTaskInfo, pNode)) {
      continue;
    }
    void* tmp = taosArrayPush(pInfo->pSources, pNode);
    if (!tmp) {
      qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(terrno));
      return terrno;
    }
    SExchangeSrcIndex idx = {.srcIdx = sourceIndex, .inUseIdx = -1};
    qDebug("%s initExchange %p register source[%d] nodeId:%d taskId:0x%" PRIx64
           " paraId:%d inputShard:%d inputType:%d outputShard:%d outputVersion:%" PRIu64 " dynamicOp:%d",
           id, pInfo, sourceIndex, pNode->addr.nodeId, pNode->taskId, pTaskInfo->paraId, pTaskInfo->inputShardId,
           pTaskInfo->paraRange.type, pNode->outputShardId, pNode->outputShardVersion, pExNode->node.dynamicOp);
    int32_t           code =
        tSimpleHashPut(pInfo->pHashSources, &pNode->addr.nodeId, sizeof(pNode->addr.nodeId), &idx, sizeof(idx));
    if (pInfo->pHashSources && code != TSDB_CODE_SUCCESS) {
      qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
      return code;
    }
    ++sourceIndex;
  }

  initLimitInfo(pExNode->node.pLimit, pExNode->node.pSlimit, &pInfo->limitInfo);
  int64_t refId = taosAddRef(fetchObjRefPool, pInfo);
  if (refId < 0) {
    int32_t code = terrno;
    qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
    return code;
  } else {
    pInfo->self = refId;
  }

  return initDataSource(numOfSources, pInfo, id);
}

int32_t resetExchangeOperState(SOperatorInfo* pOper) {
  SExchangeInfo* pInfo = pOper->info;
  SExchangePhysiNode* pPhynode = (SExchangePhysiNode*)pOper->pPhyNode;

  qDebug("%s reset exchange op:%p info:%p", pOper->pTaskInfo->id.str, pOper, pInfo);

  bool    streamFetchActive = pInfo->streamFetchActive;
  int32_t streamFetchCode = endStreamFetchRound(pOper);
  pOper->status = OP_NOT_OPENED;
  pInfo->current = 0;
  pInfo->notifyToSend = false;
  pInfo->notifySrcOpType = 0;
  pInfo->notifyGroupId = 0;
  pInfo->notifyPhase = SCAN_PHASE_MAIN;
  pInfo->notifyScanGroupId = 0;
  pInfo->notifyTs = 0;
  pInfo->loadInfo.totalElapsed = 0;
  pInfo->loadInfo.totalRows = 0;
  pInfo->loadInfo.totalSize = 0;
  pInfo->phase2Rescan = false;    // clear stale vtable two-pass state; the coordinator re-arms
  pInfo->twoPassExchange = false; // it after reset when a phase-2 restart is actually wanted
  pInfo->twoPassRetryMs = 0;
  pInfo->twoPassRetries = 0;
  for (int32_t i = 0; i < taosArrayGetSize(pInfo->pSourceDataInfo); ++i) {
    SSourceDataInfo* pDataInfo = taosArrayGet(pInfo->pSourceDataInfo, i);
    if (streamFetchActive) {
      int64_t* handle = taosArrayGet(pInfo->pFetchRpcHandles, i);
      if (*handle > 0) (void)asyncFreeConnById(pInfo->pTransporter, *handle);
      *handle = -1;
    }
    taosWLockLatch(&pDataInfo->lock);
    streamTimeAlignFlushFetches(pInfo, pDataInfo);
    taosMemoryFreeClear(pDataInfo->decompBuf);
    pDataInfo->decompBufSize = 0;
    clearSourceResponse(pDataInfo);

    pDataInfo->totalRows = 0;
    pDataInfo->code = 0;
    pDataInfo->extErrMsg[0] = '\0';
    pDataInfo->status = EX_SOURCE_DATA_NOT_READY;
    pDataInfo->streamFetchId = 0;
    pDataInfo->fetchSent = false;
    pDataInfo->readerFetchId = 0;
    pDataInfo->fetchTimes = 0;
    pDataInfo->fetchCostUs = 0;
    taosWUnLockLatch(&pDataInfo->lock);
  }
  if (isStrictMultiGroupRunnerSource(pOper, 0)) resetStrictMultiGroupBarrier(pInfo);

  if (pInfo->dynamicOp) {
    taosArrayClearEx(pInfo->pSourceDataInfo, freeSourceDataInfo);
  }

  // A new execution must qualify again in its parent's open, after the recursive reset.
  pInfo->readerGroupRequested = false;
  clearExchangeResultState(pOper, pInfo);

  blockDataCleanup(pInfo->pDummyBlock);

  void   *data = NULL;
  int32_t iter = 0;
  while ((data = tSimpleHashIterate(pInfo->pHashSources, data, &iter))) {
    ((SExchangeSrcIndex *)data)->inUseIdx = -1;
  }
  
  pInfo->limitInfo = (SLimitInfo){0};
  initLimitInfo(pPhynode->node.pLimit, pPhynode->node.pSlimit, &pInfo->limitInfo);

  return streamFetchCode;
}

static int32_t exchangeGetExplainExecInfo(SOperatorInfo* pOptr,
                                          void** pOptrExplain, uint32_t* len) {
  const SExchangeInfo* pExchangeInfo = pOptr->info;
  int32_t numSources = (int32_t)taosArrayGetSize(pExchangeInfo->pSourceDataInfo);

  SExchangeExplainInfo* pInfo = taosMemoryCalloc(1, sizeof(SExchangeExplainInfo));
  if (!pInfo) {
    return terrno;
  }

  pInfo->mode = pExchangeInfo->seqLoadData ? 1 : 0;
  pInfo->numSources = numSources;

  /* all sources are exhausted, thus no need to lock the sources data info */
  for (int32_t i = 0; i < numSources; ++i) {
    const SSourceDataInfo* pSrc = taosArrayGet(pExchangeInfo->pSourceDataInfo, i);
    pInfo->avgFetchTimes += (double)pSrc->fetchTimes / numSources;
    pInfo->avgFetchRows += (double)pSrc->totalRows / numSources;
    pInfo->avgFetchCost += (double)pSrc->fetchCostUs / numSources;
    pInfo->maxFetchTimes = TMAX(pInfo->maxFetchTimes, pSrc->fetchTimes);
    pInfo->maxFetchRows = TMAX(pInfo->maxFetchRows, pSrc->totalRows);
    pInfo->maxFetchCost = TMAX(pInfo->maxFetchCost, pSrc->fetchCostUs);
  }

  *pOptrExplain = pInfo;
  *len = sizeof(SExchangeExplainInfo);
  return TSDB_CODE_SUCCESS;
}

static bool streamFetchSourcesEligible(const SExchangeInfo* exchange, const SExecTaskInfo* task) {
  size_t count = taosArrayGetSize(exchange->pSources);
  // Only the result Runner learns that its caller has finished. An intermediate Runner
  // may never receive another Fetch after its parent short-circuits.
  if (!IS_STREAM_MODE(task) || !task->pSubplan || !task->pSubplan->streamSubquery || task->pSubplan->level != 0 ||
      exchange->seqLoadData || exchange->dynamicOp || exchange->fastInterval || count == 0) {
    return false;
  }
  SSHashObj* taskIds = NULL;
  if (count > 1) {
    taskIds = tSimpleHashInit(count, taosGetDefaultHashFunction(TSDB_DATA_TYPE_UBIGINT));
    if (taskIds == NULL) return false;
  }
  bool eligible = true;
  for (size_t i = 0; i < count; ++i) {
    const SDownstreamSourceNode* source = taosArrayGet(exchange->pSources, i);
    if (source->localExec ||
        (source->fetchMsgType != TDMT_STREAM_FETCH_FROM_RUNNER && source->fetchMsgType != TDMT_STREAM_FETCH)) {
      eligible = false;
      break;
    }
    // Distinct exchange sources must not share a downstream execution slot.
    if (taskIds != NULL) {
      const void* key = NULL;
      bool inserted = false;
      if (tSimpleHashGetOrPutKey(taskIds, &source->taskId, sizeof(source->taskId), &key, &inserted) != 0 || !inserted) {
        eligible = false;
        break;
      }
    }
  }
  tSimpleHashCleanup(taskIds);
  return eligible;
}

static bool streamFetchPlanUsesAlignment(const SPhysiNode* plan) {
  switch (nodeType(plan)) {
    case QUERY_NODE_PHYSICAL_PLAN_PROJECT:
      if (((const SProjectPhysiNode*)plan)->timeAlignProject) return true;
      break;
    case QUERY_NODE_PHYSICAL_PLAN_VIRTUAL_TABLE_SCAN:
      if (LIST_LENGTH(((const SVirtualScanPhysiNode*)plan)->pAlignCols) > 0) return true;
      break;
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN: {
      const STableScanPhysiNode* scan = (const STableScanPhysiNode*)plan;
      if (scan->alignSourceRange || scan->alignSeedMode) return true;
      break;
    }
    default:
      break;
  }
  SNode* child = NULL;
  FOREACH(child, plan->pChildren) {
    if (streamFetchPlanUsesAlignment((const SPhysiNode*)child)) return true;
  }
  return false;
}

int32_t createExchangeOperatorInfo(void* pTransporter, SExchangePhysiNode* pExNode, SExecTaskInfo* pTaskInfo,
                                   SOperatorInfo** pOptrInfo) {
  QRY_PARAM_CHECK(pOptrInfo);

  int32_t        code = 0;
  int32_t        lino = 0;
  SExchangeInfo* pInfo = taosMemoryCalloc(1, sizeof(SExchangeInfo));
  SOperatorInfo* pOperator = taosMemoryCalloc(1, sizeof(SOperatorInfo));
  if (pInfo == NULL || pOperator == NULL) {
    code = terrno;
    goto _error;
  }
  initOperatorCostInfo(pOperator);

  pInfo->isExchange = true;
  pOperator->pPhyNode = pExNode;
  pInfo->dynamicOp = pExNode->node.dynamicOp;
  pInfo->broadcastSources = pExNode->broadcastSources;
  code = initExchangeOperator(pExNode, pInfo, pTaskInfo, GET_TASKID(pTaskInfo));
  QUERY_CHECK_CODE(code, lino, _error);

  code = tsem_init(&pInfo->ready, 0, 0);
  QUERY_CHECK_CODE(code, lino, _error);

  pInfo->pDummyBlock = createDataBlockFromDescNode(pExNode->node.pOutputDataBlockDesc);
  QUERY_CHECK_NULL(pInfo->pDummyBlock, code, lino, _error, terrno);

  pInfo->pResultBlockList = taosArrayInit(64, POINTER_BYTES);
  QUERY_CHECK_NULL(pInfo->pResultBlockList, code, lino, _error, terrno);
  pInfo->pRecycledBlocks = taosArrayInit(64, POINTER_BYTES);
  QUERY_CHECK_NULL(pInfo->pRecycledBlocks, code, lino, _error, terrno);
  SExchangeOpStopInfo stopInfo = {QUERY_NODE_PHYSICAL_PLAN_EXCHANGE, pInfo->self};
  code = qAppendTaskStopInfo(pTaskInfo, &stopInfo);
  QUERY_CHECK_CODE(code, lino, _error);

  pInfo->pTaskInfo = pTaskInfo;
  pInfo->seqLoadData = pExNode->seqRecvData;
  pInfo->dynTbname = pExNode->dynTbname;
  pInfo->fastInterval = pExNode->fastInterval;
  if (pInfo->dynTbname) {
    pInfo->seqLoadData = true;
  }
  pInfo->pTransporter = pTransporter;
  pInfo->streamFetchEligible = streamFetchSourcesEligible(pInfo, pTaskInfo);
  const SSubplan* subplan = pTaskInfo->pSubplan;
  pInfo->projectVtableFetchWindow = IS_STREAM_MODE(pTaskInfo) && subplan != NULL && subplan->pNode != NULL &&
                                   !streamFetchPlanUsesAlignment(subplan->pNode);

  setOperatorInfo(pOperator, "ExchangeOperator", QUERY_NODE_PHYSICAL_PLAN_EXCHANGE, false, OP_NOT_OPENED, pInfo,
                  pTaskInfo);
  pOperator->exprSupp.numOfExprs = taosArrayGetSize(pInfo->pDummyBlock->pDataBlock);

  code = filterInitFromNode((SNode*)pExNode->node.pConditions, &pOperator->exprSupp.pFilterInfo, 0,
                            pTaskInfo->pStreamRuntimeInfo);
  QUERY_CHECK_CODE(code, lino, _error);
  filterSetExecContext(pOperator->exprSupp.pFilterInfo, pTaskInfo, isTaskKilled);
  qTrace("%s exchange op:%p", __func__, pOperator);
  pOperator->fpSet = createOperatorFpSet(prepareLoadRemoteData, loadRemoteDataNext, NULL,
                                         destroyExchangeOperatorInfo, optrDefaultBufFn,
                                         exchangeGetExplainExecInfo, optrDefaultGetNextExtFn, NULL);
  setOperatorResetStateFn(pOperator, resetExchangeOperState);
  if (pTaskInfo->execModel == OPTR_EXEC_MODEL_BATCH &&
      pTaskInfo->pStreamRuntimeInfo == NULL &&
      (qDebugFlag & DEBUG_DEBUG) != 0) {
    pInfo->lifecycleQueryId = pTaskInfo->id.queryId;
    pInfo->lifecycleTaskId = pTaskInfo->id.taskId;
    pInfo->lifecycleBlockId = pExNode->node.pOutputDataBlockDesc->dataBlockId;
    pInfo->traceLifecycle = true;
    qDebug("QID:0x%" PRIx64 ", TID:0x%" PRIx64
           " exchange lifecycle created, exchangeId:%" PRId64
           ", blockId:%" PRId64,
           pInfo->lifecycleQueryId, pInfo->lifecycleTaskId, pInfo->self,
           pInfo->lifecycleBlockId);
  }
  *pOptrInfo = pOperator;
  return TSDB_CODE_SUCCESS;

_error:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    pTaskInfo->code = code;
  }
  if (pInfo != NULL) {
    doDestroyExchangeOperatorInfo(pInfo);
  }

  if (pOperator != NULL) {
    pOperator->info = NULL;
    destroyOperator(pOperator);
  }
  return code;
}

void destroyExchangeOperatorInfo(void* param) {
  SExchangeInfo* pExInfo = (SExchangeInfo*)param;
  clearPublishedLineage(NULL, pExInfo);
  int32_t        code = taosRemoveRef(fetchObjRefPool, pExInfo->self);
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
  }
}

void freeBlock(void* pParam) {
  SSDataBlock* pBlock = *(SSDataBlock**)pParam;
  blockDataDestroy(pBlock);
}

void freeSourceDataInfo(void* p) {
  SSourceDataInfo* pInfo = (SSourceDataInfo*)p;
  taosMemoryFreeClear(pInfo->decompBuf);
  clearSourceResponse(pInfo);
  /* clearSourceResponse returns the blocks but keeps the queue; the queue itself belongs to this
   * source and must be released with it. */
  if (pInfo->pLocalBlocks != NULL) {
    taosArrayDestroy(pInfo->pLocalBlocks);
    pInfo->pLocalBlocks = NULL;
  }
  taosArrayDestroy(pInfo->sysScanReqs);
  pInfo->sysScanReqs = NULL;
  clearReaderSourceState(pInfo);
  clearRunnerSourceState(pInfo);
  taosArrayDestroy(pInfo->sysScanReqs);
  pInfo->sysScanReqs = NULL;

  pInfo->decompBufSize = 0;
}

void doDestroyExchangeOperatorInfo(void* param) {
  if (param == NULL) {
    return;
  }
  SExchangeInfo* pExInfo = (SExchangeInfo*)param;
  const bool     traceLifecycle = pExInfo->traceLifecycle;
  const uint64_t queryId = pExInfo->lifecycleQueryId;
  const uint64_t taskId = pExInfo->lifecycleTaskId;
  const int64_t  exchangeId = pExInfo->self;
  const int64_t  blockId = pExInfo->lifecycleBlockId;
  const int64_t  fetches = atomic_load_64(&pExInfo->lifecycleFetchId);
  int32_t        cleanupCode = TSDB_CODE_SUCCESS;

  int32_t pendingSourceBlocks = 0;
  int64_t pendingSourceRows = 0;
  if (pExInfo->pSourceDataInfo != NULL) {
    for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pExInfo->pSourceDataInfo); ++i) {
      SSourceDataInfo* pDataInfo = taosArrayGet(pExInfo->pSourceDataInfo, i);
      int64_t          pendingBlockRows = 0;
      if (pDataInfo != NULL && pDataInfo->pLocalBlocks != NULL) {
        for (int32_t j = 0; j < (int32_t)taosArrayGetSize(pDataInfo->pLocalBlocks); ++j) {
          SLocalFetchBlock* pBlock = taosArrayGet(pDataInfo->pLocalBlocks, j);
          if (pBlock != NULL && pBlock->pBlock != NULL) {
            ++pendingSourceBlocks;
            pendingBlockRows += pBlock->pBlock->info.rows;
          }
        }
        pendingSourceRows += pendingBlockRows;
      }
      if (pDataInfo != NULL) {
        SDownstreamSourceNode* pSource = pExInfo->pSources == NULL
                                             ? NULL
                                             : taosArrayGet(pExInfo->pSources, i);
        qDebug("exchange source detail, exchange:%p, source:%d, status:%d, totalRows:%" PRIu64
              ", pendingRsp:%d, pendingRspRows:%" PRId64 ", pendingBlockRows:%" PRId64 ", shard:%d",
              pExInfo, i, pDataInfo->status, pDataInfo->totalRows, pDataInfo->pRsp != NULL,
              pDataInfo->pRsp == NULL ? 0 : pDataInfo->pRsp->numOfRows, pendingBlockRows,
              pSource == NULL ? -1 : pSource->outputShardId);
      }
    }
  }
  int64_t inFlightRows = 0;
  if (pExInfo->pInFlight != NULL) {
    for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pExInfo->pInFlight); ++i) {
      SExchangeInFlightBlock* pEntry = taosArrayGet(pExInfo->pInFlight, i);
      if (pEntry != NULL && pEntry->pBlock != NULL) {
        inFlightRows += pEntry->pBlock->info.rows;
      }
    }
  }
  if (pExInfo->dbgCbCalls > 0) {
    qDebug("callback-time exchange:%p, calls:%" PRId64 ", acquire:%" PRId64 "us, mid:%" PRId64
          "us, midCpu:%" PRId64 "us, latch:%" PRId64 "us, parse:%" PRId64 "us, post:%" PRId64 "us",
          pExInfo, pExInfo->dbgCbCalls, pExInfo->dbgCbAcquireUs, pExInfo->dbgCbMidUs,
          pExInfo->dbgCbMidCpuUs, pExInfo->dbgCbLatchUs, pExInfo->dbgCbParseUs, pExInfo->dbgCbPostUs);
  }
  if (pendingSourceBlocks > 0 || inFlightRows > 0) {
    qDebug("exchange destroyed with unread data, exchange:%p, loadRows:%" PRIu64 ", pendingSourceBlocks:%d"
          ", pendingSourceRows:%" PRId64 ", inFlightRows:%" PRId64 ", emittedRows:%" PRId64
          ", filteredRows:%" PRId64 ", zeroRowBlocks:%" PRId64 ", droppedResponses:%" PRId64
          ", droppedRows:%" PRId64 ", fetchRequests:%" PRId64 ", fetchResponses:%" PRId64
          ", emptyResponses:%" PRId64 ", hasLimit:%d",
          pExInfo, pExInfo->loadInfo.totalRows, pendingSourceBlocks, pendingSourceRows, inFlightRows,
          pExInfo->emittedRows, pExInfo->filteredRows, pExInfo->zeroRowBlocks, pExInfo->droppedResponses,
          pExInfo->droppedRows, pExInfo->fetchRequests, pExInfo->fetchResponses, pExInfo->emptyResponses,
          (int32_t)hasLimitOffsetInfo(&pExInfo->limitInfo));
  } else {
    qDebug("exchange destroyed, exchange:%p, loadRows:%" PRIu64 ", pendingSourceBlocks:%d, inFlightRows:%" PRId64
          ", emittedRows:%" PRId64 ", filteredRows:%" PRId64 ", zeroRowBlocks:%" PRId64
          ", droppedResponses:%" PRId64 ", droppedRows:%" PRId64 ", fetchRequests:%" PRId64
          ", fetchResponses:%" PRId64 ", emptyResponses:%" PRId64 ", hasLimit:%d",
          pExInfo, pExInfo->loadInfo.totalRows, pendingSourceBlocks, inFlightRows, pExInfo->emittedRows,
          pExInfo->filteredRows, pExInfo->zeroRowBlocks, pExInfo->droppedResponses, pExInfo->droppedRows,
          pExInfo->fetchRequests, pExInfo->fetchResponses, pExInfo->emptyResponses,
          (int32_t)hasLimitOffsetInfo(&pExInfo->limitInfo));
  }

  if (pExInfo->pFetchRpcHandles) {
    for (int32_t i = 0; i < pExInfo->pFetchRpcHandles->size; ++i) {
      int64_t* pRpcHandle = taosArrayGet(pExInfo->pFetchRpcHandles, i);
      if (*pRpcHandle > 0) {
        int32_t code = asyncFreeConnById(pExInfo->pTransporter, *pRpcHandle);
        if (code != TSDB_CODE_SUCCESS) {
          cleanupCode = code;
        }
      }
    }
    taosArrayDestroy(pExInfo->pFetchRpcHandles);
  }

  taosArrayDestroy(pExInfo->pSources);
  taosArrayDestroyEx(pExInfo->pSourceDataInfo, freeSourceDataInfo);
  /* The debug line below still asks for the source count; keep it from touching the freed
   * array. */
  pExInfo->pSourceDataInfo = NULL;

  if (pExInfo->pResultBlockList != NULL && taosArrayGetSize(pExInfo->pResultBlockList) > 0) {
    int32_t leftoverBlocks = 0;
    int64_t leftoverRows = 0;
    for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pExInfo->pResultBlockList); ++i) {
      SSDataBlock* pBlock = taosArrayGetP(pExInfo->pResultBlockList, i);
      if (pBlock != NULL) {
        ++leftoverBlocks;
        leftoverRows += pBlock->info.rows;
      }
    }
    qDebug("exchange destroyed with unconsumed blocks, exchange:%p, blocks:%d, rows:%" PRId64 ", sources:%d",
          pExInfo, leftoverBlocks, leftoverRows,
          pExInfo->pSourceDataInfo == NULL ? 0 : (int32_t)taosArrayGetSize(pExInfo->pSourceDataInfo));
  }

  clearExchangeBlockList(pExInfo, pExInfo->pResultBlockList);
  clearExchangeBlockList(pExInfo, pExInfo->pRecycledBlocks);
  taosArrayDestroy(pExInfo->pResultBlockList);
  taosArrayDestroy(pExInfo->pRecycledBlocks);
  taosArrayDestroy(pExInfo->pInFlight);
  taosArrayDestroyEx(pExInfo->pMultiGroupResultList, destroyExchangeMultiGroupResult);
  clearPublishedLineage(NULL, pExInfo);

  blockDataDestroy(pExInfo->pDummyBlock);
  tSimpleHashCleanup(pExInfo->pHashSources);

  int32_t code = tsem_destroy(&pExInfo->ready);
  if (code != TSDB_CODE_SUCCESS) {
    cleanupCode = code;
    qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
  }
  taosMemoryFreeClear(pExInfo->pTaskId);

  taosMemoryFreeClear(param);
  if (traceLifecycle) {
    qDebug("QID:0x%" PRIx64 ", TID:0x%" PRIx64
           " exchange resources released, exchangeId:%" PRId64
           ", blockId:%" PRId64 ", fetches:%" PRId64 ", code:%d - %s",
           queryId, taskId, exchangeId, blockId, fetches, cleanupCode,
           tstrerror(cleanupCode));
  }
}

static int32_t acceptStreamFetchResponse(SExchangeInfo* exchange, const SFetchRspHandleWrapper* request,
                                         SDataBuf* msg, int32_t code) {
  if (code == TSDB_CODE_SUCCESS) {
    code = msg->pData ? normalizeFetchResponseHeader(msg->pData, msg->len) : TSDB_CODE_QRY_INVALID_MSG;
  }

  int64_t handle = 0;
  int32_t wakeCode = TSDB_CODE_SUCCESS;
  taosWLockLatch(&exchange->streamFetchLock);
  SSourceDataInfo* data = request->seqId == atomic_load_64(&exchange->seqId)
                              ? taosArrayGet(exchange->pSourceDataInfo, request->sourceIndex)
                              : NULL;
  if (data && data->streamFetchId == request->streamFetchId && data->status == EX_SOURCE_DATA_STARTED) {
    if (request->timeAlignFetch) atomic_add_fetch_64(&data->timeAlignFetchCount, 1);
    int64_t* rpcHandle = taosArrayGet(exchange->pFetchRpcHandles, request->sourceIndex);
    handle = *rpcHandle;
    *rpcHandle = -1;
    data->seqId = request->seqId;
    if (exchange->streamFetchDiscardResults) {
      // Leave the payload in msg for release below. Reset still waits for every reply.
      data->status = EX_SOURCE_DATA_EXHAUSTED;
    } else if (code == TSDB_CODE_SUCCESS) {
      data->status = EX_SOURCE_DATA_READY;
      data->code = TSDB_CODE_SUCCESS;
      data->pRsp = msg->pData;
      data->rspRpcOwned = msg->rpcOwned;
      msg->pData = NULL;
      data->rspLen = msg->len;
      data->fetchCostUs += taosGetTimestampUs() - data->startTime;
      ++data->fetchTimes;
    } else {
      data->status = EX_SOURCE_DATA_READY;
      readFetchErrorDetail(data, msg);
      data->rspLen = 0;
      data->code = exUpgradeVtbSourceCode(data, rpcCvtErrCode(code));
    }
    --exchange->streamFetchPending;
    if (exchange->streamFetchWaiting) {
      exchange->streamFetchWaiting = false;
      wakeCode = tsem_post(&exchange->ready);
    }
  }
  taosWUnLockLatch(&exchange->streamFetchLock);

  releaseFetchPayload(&msg->pData, msg->rpcOwned);
  if (handle > 0) {
    int32_t releaseCode = asyncFreeConnById(exchange->pTransporter, handle);
    if (releaseCode != TSDB_CODE_SUCCESS) {
      qDebug("failed to release stream fetch connection, code:%s", tstrerror(releaseCode));
    }
  }
  return wakeCode;
}

int32_t loadRemoteDataCallback(void* param, SDataBuf* pMsg, int32_t code) {
  SFetchRspHandleWrapper* pWrapper = (SFetchRspHandleWrapper*)param;

#if defined(BUILD_TEST)
  waitFetchRetryTestBarrier(pWrapper, pMsg, code);
  waitFetchTestBarrier(pWrapper);
#endif
  bool    dbgTrace = getenv("TSDB_TRACE_TASK_TIME") != NULL;
  int64_t dbg0 = dbgTrace ? taosGetTimestampUs() : 0;
  taosMemoryFreeClear(pMsg->pEpSet);
  SExchangeInfo* pExchangeInfo = taosAcquireRef(fetchObjRefPool, pWrapper->exchangeId);
  int64_t dbg1 = dbgTrace ? taosGetTimestampUs() : 0;
  if (pExchangeInfo == NULL) {
    qWarn("failed to acquire exchange operator, since it may have been released, %p", pExchangeInfo);
    if (pWrapper->localBlockFetch) {
      discardLocalBlockFetchResponse(pMsg);
    } else {
      releaseFetchPayload(&pMsg->pData, pMsg->rpcOwned);
    }
#if defined(BUILD_TEST)
    traceFetchTestEvent(pWrapper, "fetch callback discarded");
#endif
    return TSDB_CODE_SUCCESS;
  }

  if (pWrapper->streamFetchId != 0) {
    int32_t responseCode = acceptStreamFetchResponse(pExchangeInfo, pWrapper, pMsg, code);
    int32_t releaseCode = taosReleaseRef(fetchObjRefPool, pWrapper->exchangeId);
    return responseCode == TSDB_CODE_SUCCESS ? releaseCode : responseCode;
  }

  int64_t currSeqId = atomic_load_64(&pExchangeInfo->seqId);
  if (pWrapper->seqId != currSeqId) {
    if (pMsg->pData != NULL && pMsg->len >= (int32_t)sizeof(SRetrieveTableRsp)) {
      pExchangeInfo->droppedRows += ((SRetrieveTableRsp*)pMsg->pData)->numOfRows;
    }
    ++pExchangeInfo->droppedResponses;
    if (pExchangeInfo->droppedResponses <= 10 || pExchangeInfo->droppedResponses % 1000 == 0) {
      qDebug("rsp reqId %" PRId64 " mismatch with exchange %p curr seqId %" PRId64
            ", dropped responses:%" PRId64 ", dropped rows:%" PRId64, pWrapper->seqId, pExchangeInfo, currSeqId,
            pExchangeInfo->droppedResponses, pExchangeInfo->droppedRows);
    }
    exchangeReleaseFetchConnection(pExchangeInfo, pWrapper->sourceIndex, pWrapper);
    if (pWrapper->localBlockFetch) {
      discardLocalBlockFetchResponse(pMsg);
    } else {
      releaseFetchPayload(&pMsg->pData, pMsg->rpcOwned);
    }
    code = taosReleaseRef(fetchObjRefPool, pWrapper->exchangeId);
    if (code != TSDB_CODE_SUCCESS) {
      qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
    }
    return TSDB_CODE_SUCCESS;
  }

  int32_t          index = pWrapper->sourceIndex;

  qDebug("%s exchange %p %dth source got rsp, code:%d, rsp:%p", pExchangeInfo->pTaskId, pExchangeInfo, index, code, pMsg->pData);

  size_t fetchHandleNum = pExchangeInfo->pFetchRpcHandles ? taosArrayGetSize(pExchangeInfo->pFetchRpcHandles) : 0;
  size_t sourceInfoNum = pExchangeInfo->pSourceDataInfo ? taosArrayGetSize(pExchangeInfo->pSourceDataInfo) : 0;
  if (index < 0 || (size_t)index >= fetchHandleNum || (size_t)index >= sourceInfoNum) {
    qWarn("%s ignore stale fetch rsp, idx:%d fetchHandles:%zu sourceInfos:%zu",
          pExchangeInfo->pTaskId, index, fetchHandleNum, sourceInfoNum);
    exchangeReleaseFetchConnection(pExchangeInfo, index, pWrapper);
    if (pWrapper->localBlockFetch) {
      discardLocalBlockFetchResponse(pMsg);
    } else {
      releaseFetchPayload(&pMsg->pData, pMsg->rpcOwned);
    }
    code = taosReleaseRef(fetchObjRefPool, pWrapper->exchangeId);
    if (code != TSDB_CODE_SUCCESS) {
      qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
    }
    return TSDB_CODE_SUCCESS;
  }

  SSourceDataInfo* pSourceDataInfo = taosArrayGet(pExchangeInfo->pSourceDataInfo, index);
  if (!pSourceDataInfo) {
    exchangeReleaseFetchConnection(pExchangeInfo, index, pWrapper);
    if (pWrapper->localBlockFetch) {
      discardLocalBlockFetchResponse(pMsg);
    } else {
      releaseFetchPayload(&pMsg->pData, pMsg->rpcOwned);
    }
    code = taosReleaseRef(fetchObjRefPool, pWrapper->exchangeId);
    if (code != TSDB_CODE_SUCCESS) {
      qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
    }
    return TSDB_CODE_SUCCESS;
  }

  taosWLockLatch(&pSourceDataInfo->lock);
  if (!exchangeCqResponseMatches(pExchangeInfo, index, pWrapper)) {
    exchangeReleaseFetchConnection(pExchangeInfo, index, pWrapper);
    taosWUnLockLatch(&pSourceDataInfo->lock);
    if (pWrapper->localBlockFetch) {
      discardLocalBlockFetchResponse(pMsg);
    } else {
      releaseFetchPayload(&pMsg->pData, pMsg->rpcOwned);
    }
    code = taosReleaseRef(fetchObjRefPool, pWrapper->exchangeId);
    if (code != TSDB_CODE_SUCCESS) {
      qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
    }
    return TSDB_CODE_SUCCESS;
  }

  exchangeReleaseFetchConnection(pExchangeInfo, index, pWrapper);

  const SDownstreamSourceNode* pSource = taosArrayGet(pExchangeInfo->pSources, index);
  if (code == TSDB_CODE_SUCCESS && pSource != NULL && pSource->cqMode == CQ_QUERY_MODE_DISPATCH &&
      !pWrapper->localBlockFetch) {
    void*   body = NULL;
    int32_t bodyLen = 0;
    code = exchangeDecodeCqFetchResponse(pMsg->pData, pMsg->len, pSource->cqFetchRole, pSource->cqStartupId,
                                        pWrapper->cqFetchSeq, &body, &bodyLen);
    if (code == TSDB_CODE_SUCCESS) {
      taosMemoryFree(pMsg->pData);
      pMsg->pData = body;
      pMsg->len = (uint32_t)bodyLen;
    } else {
      taosMemoryFreeClear(pMsg->pData);
    }
  }

  if (0 == code && NULL == pMsg->pData) {
    qError("invalid rsp msg, msgType:%d, len:%d", pMsg->msgType, pMsg->len);
    code = TSDB_CODE_QRY_INVALID_MSG;
  } else if (code == TSDB_CODE_SUCCESS) {
    // Every fetch response carries the same header, a handed-over block included: the producer
    // frames it like any other result, only the payload differs.
    code = normalizeFetchResponseHeader(pMsg->pData, pMsg->len);
    if (code == TSDB_CODE_SUCCESS) {
      ++pExchangeInfo->fetchResponses;
      SRetrieveTableRsp* pHeader = (SRetrieveTableRsp*)pMsg->pData;
      if (pHeader != NULL && pHeader->numOfRows == 0) {
        ++pExchangeInfo->emptyResponses;
      }
    }
  }

  int64_t dbgCpuA = dbgTrace ? optrGetThreadCpuUs() : 0;
  int64_t dbg2 = dbgTrace ? taosGetTimestampUs() : 0;
  int64_t dbgCpuB = dbgTrace ? optrGetThreadCpuUs() : 0;
  int64_t dbg3 = dbgTrace ? taosGetTimestampUs() : 0;
  if (pWrapper->timeAlignFetch) atomic_add_fetch_64(&pSourceDataInfo->timeAlignFetchCount, 1);
  // An error also completes this request and must carry its execution identity.
  pSourceDataInfo->seqId = pWrapper->seqId;
  if (code == TSDB_CODE_SUCCESS && pWrapper->localBlockFetch) {
    code = loadLocalBlockFetchResponse(pSourceDataInfo, pMsg);
  }
  int64_t dbg4 = dbgTrace ? taosGetTimestampUs() : 0;
  if (code == TSDB_CODE_SUCCESS) {
    pSourceDataInfo->fetchCostUs += taosGetTimestampUs() - pSourceDataInfo->startTime;
    pSourceDataInfo->fetchTimes++;

    if (!pWrapper->localBlockFetch) {
      pSourceDataInfo->pRsp = pMsg->pData;
      pSourceDataInfo->rspRpcOwned = pMsg->rpcOwned;
      pSourceDataInfo->rspLen = pMsg->len;
    }
    pSourceDataInfo->code = TSDB_CODE_SUCCESS;

    SRetrieveTableRsp* pRsp = pSourceDataInfo->pRsp;
    qDebug("%s fetch rsp received, index:%d, blocks:%d, rows:%" PRId64 ", %p", pSourceDataInfo->taskId, index,
           pRsp->numOfBlocks, pRsp->numOfRows, pExchangeInfo);
  } else {
    if (pWrapper->localBlockFetch) {
      // loadLocalBlockFetchResponse consumes the wrapper only on success. On
      // failure, discard it together with the transferred block when valid.
      discardLocalBlockFetchResponse(pMsg);
    } else {
      readFetchErrorDetail(pSourceDataInfo, pMsg);
      releaseFetchPayload(&pMsg->pData, pMsg->rpcOwned);
    }
    pSourceDataInfo->rspLen = 0;
    int32_t cvted = rpcCvtErrCode(code);
    // single write: the upgrade takes the rpc-converted code and returns the final one
    pSourceDataInfo->code = exUpgradeVtbSourceCode(pSourceDataInfo, cvted);
    // the "cvted" log branch must key off rpcCvtErrCode's conversion only; the
    // vtable upgrade always changes the code and logs on its own
    if (cvted != code) {
      qError("%s fetch rsp received, index:%d, error:%s, cvted error: %s, %p", pSourceDataInfo->taskId, index,
             tstrerror(code), tstrerror(pSourceDataInfo->code), pExchangeInfo);
    } else {
      qError("%s fetch rsp received, index:%d, error:%s, %p", pSourceDataInfo->taskId, index, tstrerror(code),
             pExchangeInfo);
    }
  }

  code = exchangeUpdateCqSourceResponse(pExchangeInfo, index, pWrapper, code);
  tmemory_barrier();
  pSourceDataInfo->status = EX_SOURCE_DATA_READY;
  taosWUnLockLatch(&pSourceDataInfo->lock);
  int64_t dbg5 = dbgTrace ? taosGetTimestampUs() : 0;

  code = tsem_post(&pExchangeInfo->ready);
  if (dbgTrace) {
    int64_t dbg6 = taosGetTimestampUs();
    ++pExchangeInfo->dbgCbCalls;
    pExchangeInfo->dbgCbAcquireUs += dbg1 - dbg0;
    pExchangeInfo->dbgCbMidUs += dbg2 - dbg1;
    pExchangeInfo->dbgCbMidCpuUs += dbgCpuB - dbgCpuA;
    pExchangeInfo->dbgCbLatchUs += dbg3 - dbg2;
    pExchangeInfo->dbgCbParseUs += dbg4 - dbg3;
    pExchangeInfo->dbgCbPostUs += dbg6 - dbg5;
  }
  if (code != TSDB_CODE_SUCCESS) {
    qError("failed to invoke post when fetch rsp is ready, code:%s, %p", tstrerror(code), pExchangeInfo);
    return code;
  }
  code = taosReleaseRef(fetchObjRefPool, pWrapper->exchangeId);
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
  }
  return code;
}

#if defined(BUILD_TEST)
static void waitFetchRetryTestBarrier(SFetchRspHandleWrapper* trace,
                                      const SDataBuf* response,
                                      int32_t code) {
  if (!trace->testRoot || !trace->traceLifecycle || trace->localBlockFetch ||
      code != TSDB_CODE_SUCCESS || response->pData == NULL) {
    return;
  }
  int32_t savedErrno = terrno;
  char root[PATH_MAX], directory[PATH_MAX];
  char held[PATH_MAX], inject[PATH_MAX], release[PATH_MAX];
  char nextHeld[PATH_MAX], nextRelease[PATH_MAX];
  TdFilePtr file = NULL;
  if (taosGetEnv("TD_JOIN_TEST_RETRY_GATE_DIR", root, sizeof(root)) <= 0) {
    goto _done;
  }
  int32_t len = snprintf(directory, sizeof(directory), "%s/%" PRIu64, root,
                         trace->queryId);
  if (len < 0 || len >= (int32_t)sizeof(directory)) {
    goto _done;
  }
  if (!taosTestGatePath(held, sizeof(held), directory, "held")) {
    goto _done;
  }
  if (!taosTestGatePath(inject, sizeof(inject), directory, "inject")) {
    goto _done;
  }
  if (!taosTestGatePath(release, sizeof(release), directory, "release")) {
    goto _done;
  }
  if (!taosTestGatePath(nextHeld, sizeof(nextHeld), directory, "next-held")) {
    goto _done;
  }
  if (!taosTestGatePath(nextRelease, sizeof(nextRelease), directory,
                        "next-release")) {
    goto _done;
  }
  if (!taosTestGateArmed(directory, trace->queryId)) {
    goto _done;
  }
  char expected[32], armed[32];
  int64_t read;

  file = taosOpenPrivateFile(held,
                            TD_FILE_CREATE | TD_FILE_EXCL | TD_FILE_WRITE);
  if (file == NULL) {
    file = taosOpenPrivateFile(held, TD_FILE_READ);
    if (file == NULL) {
      goto _done;
    }
    read = taosReadFile(file, armed, sizeof(armed));
    code = taosCloseFile(&file);
    len = snprintf(expected, sizeof(expected), "%" PRId64 "\n",
                    trace->exchangeId);
    if (code != TSDB_CODE_SUCCESS || read <= 0 ||
        read >= (int64_t)sizeof(armed) || len <= 0 ||
        len >= (int32_t)sizeof(expected) ||
        (read == len && memcmp(armed, expected, len) == 0)) {
      goto _done;
    }
    file = taosOpenPrivateFile(nextHeld,
                              TD_FILE_CREATE | TD_FILE_EXCL | TD_FILE_WRITE);
    if (file == NULL) {
      goto _done;
    }
    code = taosCloseFile(&file);
    if (code != TSDB_CODE_SUCCESS) {
      goto _done;
    }
    traceFetchTestEvent(trace, "fetch retry next held");
    int64_t nextDeadline = taosGetMonoTimestampMs() + 30000;
    while (!taosCheckExistFile(nextRelease)) {
      if (taosGetMonoTimestampMs() >= nextDeadline) {
        traceFetchTestEvent(trace, "fetch retry test timed out");
        goto _done;
      }
      taosMsleep(10);
    }
    traceFetchTestEvent(trace, "fetch retry next resumed");
    goto _done;
  }
  len = snprintf(expected, sizeof(expected), "%" PRId64 "\n",
                  trace->exchangeId);
  int64_t written = taosWriteFile(file, expected, len);
  code = taosCloseFile(&file);
  if (code != TSDB_CODE_SUCCESS || written != len) {
    goto _done;
  }
  traceFetchTestEvent(trace, "fetch retry test held");
  int64_t deadline = taosGetMonoTimestampMs() + 30000;
  while (!taosCheckExistFile(inject)) {
    if (taosGetMonoTimestampMs() >= deadline) {
      traceFetchTestEvent(trace, "fetch retry test timed out");
      goto _done;
    }
    taosMsleep(10);
  }

  // The exclusive marker bounds recursive delivery to one retryable error.
  // Keep the real reply transport-owned until the new execution is running.
  SDataBuf failure = {.msgType = response->msgType};
  traceFetchTestEvent(trace, "fetch retry test injected");
  (void)loadRemoteDataCallback(trace, &failure,
                               TSDB_CODE_SYN_RESTORING);
  while (!taosCheckExistFile(release)) {
    if (taosGetMonoTimestampMs() >= deadline) {
      traceFetchTestEvent(trace, "fetch retry test timed out");
      goto _done;
    }
    taosMsleep(10);
  }
  traceFetchTestEvent(trace, "fetch retry test resumed");

_done:
  if (file != NULL) {
    (void)taosCloseFile(&file);
  }
  terrno = savedErrno;
}
#endif

int32_t buildTableScanOperatorParam(SOperatorParam** ppRes, SArray* pUidList, int32_t srcOpType, bool tableSeq) {
  *ppRes = taosMemoryCalloc(1, sizeof(SOperatorParam));
  if (NULL == *ppRes) {
    return terrno;
  }

  STableScanOperatorParam* pScan = taosMemoryMalloc(sizeof(STableScanOperatorParam));
  if (NULL == pScan) {
    taosMemoryFreeClear(*ppRes);
    return terrno;
  }

  pScan->paramType = DYN_TYPE_SCAN_PARAM;
  pScan->pUidList = taosArrayDup(pUidList, NULL);
  if (NULL == pScan->pUidList) {
    taosMemoryFree(pScan);
    taosMemoryFreeClear(*ppRes);
    return terrno;
  }
  pScan->dynType = DYN_TYPE_STB_JOIN;
  pScan->tableSeq = tableSeq;
  pScan->pOrgTbInfo = NULL;
  pScan->pBatchTbInfo = NULL;
  pScan->pTagList = NULL;
  pScan->isNewParam = false;
  pScan->window.skey = INT64_MAX;
  pScan->window.ekey = INT64_MIN;
  pScan->notifyToProcess = false;
  pScan->notifyTs = 0;

  (*ppRes)->opType = srcOpType;
  (*ppRes)->downstreamIdx = 0;
  (*ppRes)->value = pScan;
  (*ppRes)->pChildren = NULL;
  (*ppRes)->reUse = false;

  return TSDB_CODE_SUCCESS;
}

int32_t buildTableScanOperatorParamEx(SOperatorParam** ppRes, SArray* pUidList, int32_t srcOpType, SOrgTbInfo *pMap, bool tableSeq, STimeWindow *window, bool isNewParam, ETableScanDynType type) {
  int32_t                  code = TSDB_CODE_SUCCESS;
  int32_t                  lino = 0;
  STableScanOperatorParam* pScan = NULL;

  *ppRes = taosMemoryCalloc(1, sizeof(SOperatorParam));
  QUERY_CHECK_NULL(*ppRes, code, lino, _return, terrno);

  pScan = taosMemoryMalloc(sizeof(STableScanOperatorParam));
  QUERY_CHECK_NULL(pScan, code, lino, _return, terrno);

  pScan->paramType = DYN_TYPE_SCAN_PARAM;
  if (pUidList) {
    pScan->pUidList = taosArrayDup(pUidList, NULL);
    QUERY_CHECK_NULL(pScan->pUidList, code, lino, _return, terrno);
  } else {
    pScan->pUidList = NULL;
  }

  if (pMap) {
    pScan->pOrgTbInfo = taosMemoryMalloc(sizeof(SOrgTbInfo));
    QUERY_CHECK_NULL(pScan->pOrgTbInfo, code, lino, _return, terrno);

    pScan->pOrgTbInfo->vgId = pMap->vgId;
    tstrncpy(pScan->pOrgTbInfo->tbName, pMap->tbName, TSDB_TABLE_FNAME_LEN);
    pScan->pOrgTbInfo->srcPrecision = pMap->srcPrecision;
    pScan->pOrgTbInfo->dstPrecision = pMap->dstPrecision;

    pScan->pOrgTbInfo->colMap = taosArrayDup(pMap->colMap, NULL);
    QUERY_CHECK_NULL(pScan->pOrgTbInfo->colMap, code, lino, _return, terrno);
  } else {
    pScan->pOrgTbInfo = NULL;
  }
  pScan->pTagList = NULL;
  pScan->pBatchTbInfo = NULL;


  pScan->dynType = type;
  pScan->tableSeq = tableSeq;
  pScan->window.skey = window->skey;
  pScan->window.ekey = window->ekey;
  pScan->isNewParam = isNewParam;
  pScan->notifyToProcess = false;
  pScan->notifyTs = 0;
  (*ppRes)->opType = srcOpType;
  (*ppRes)->downstreamIdx = 0;
  (*ppRes)->value = pScan;
  (*ppRes)->pChildren = NULL;
  (*ppRes)->reUse = false;

  return code;
_return:
  qError("%s failed at %d, failed to build scan operator msg:%s", __FUNCTION__, lino, tstrerror(code));
  taosMemoryFreeClear(*ppRes);
  if (pScan) {
    taosArrayDestroy(pScan->pUidList);
    if (pScan->pOrgTbInfo) {
      taosArrayDestroy(pScan->pOrgTbInfo->colMap);
      taosMemoryFreeClear(pScan->pOrgTbInfo);
    }
    taosMemoryFree(pScan);
  }
  return code;
}

/**
  @brief build the table scan operator param for notify message
*/
int32_t buildTableScanOperatorParamNotify(SOperatorParam** ppRes,
                                          int32_t srcOpType,
                                          uint64_t notifyGroupId,
                                          int8_t notifyPhase,
                                          uint64_t notifyScanGroupId,
                                          TSKEY notifyTs) {
  if (srcOpType != QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN &&
      srcOpType != QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN) {
    qWarn("%s, invalid srcOpType:%d", __func__, srcOpType);
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  STableScanOperatorParam* pTsParam = NULL;
  *ppRes = taosMemoryCalloc(1, sizeof(SOperatorParam));
  QUERY_CHECK_NULL(*ppRes, code, lino, _return, terrno);

  pTsParam = taosMemoryCalloc(1, sizeof(STableScanOperatorParam));
  QUERY_CHECK_NULL(pTsParam, code, lino, _return, terrno);

  pTsParam->paramType = NOTIFY_TYPE_SCAN_PARAM;
  pTsParam->notifyToProcess = true;
  pTsParam->notifyTs = notifyTs;
  pTsParam->groupid = notifyGroupId;
  pTsParam->notifyPhase = notifyPhase;
  pTsParam->notifyScanGroupId = notifyScanGroupId;

  (*ppRes)->opType = srcOpType;
  (*ppRes)->downstreamIdx = 0;
  (*ppRes)->value = pTsParam;
  (*ppRes)->pChildren = NULL;
  // A message transfers ownership of the parameter to the receiver.
  (*ppRes)->reUse = false;

_return:
  if (TSDB_CODE_SUCCESS != code) {
    qError("%s failed at %d, failed to build scan operator msg:%s",
           __func__, lino, tstrerror(code));
    taosMemoryFreeClear(*ppRes);
    if (pTsParam) {
      taosMemoryFree(pTsParam);
    }
  }
  return code;
}

/*
 * Build one systable-scan get-param for layered virtual-table reference lookup.
 *
 * @param ppRes output operator param
 * @param pReqs layered reference requests owned by one exchange source
 *
 * @return TSDB_CODE_SUCCESS on success, otherwise an error code
 */
static int32_t buildSysTableScanOperatorParamForExchange(SOperatorParam** ppRes, SArray* pReqs) {
  int32_t                     code = TSDB_CODE_SUCCESS;
  int32_t                     lino = 0;
  SOperatorParam*             pParam = NULL;
  SSysTableScanOperatorParam* pSysScan = NULL;

  pParam = taosMemoryCalloc(1, sizeof(SOperatorParam));
  QUERY_CHECK_NULL(pParam, code, lino, _return, terrno);

  pSysScan = taosMemoryCalloc(1, sizeof(SSysTableScanOperatorParam));
  QUERY_CHECK_NULL(pSysScan, code, lino, _return, terrno);

  if (pReqs != NULL) {
    pSysScan->pVtbRefReqs = taosArrayDup(pReqs, NULL);
    QUERY_CHECK_NULL(pSysScan->pVtbRefReqs, code, lino, _return, terrno);
  }

  pParam->opType = QUERY_NODE_PHYSICAL_PLAN_SYSTABLE_SCAN;
  pParam->downstreamIdx = 0;
  pParam->value = pSysScan;
  pParam->pChildren = NULL;
  pParam->reUse = false;

  *ppRes = pParam;
  return code;

_return:
  if (pSysScan != NULL) {
    taosArrayDestroy(pSysScan->pVtbRefReqs);
    pSysScan->pVtbRefReqs = NULL;
    taosMemoryFree(pSysScan);
  }
  taosMemoryFree(pParam);
  qError("%s failed at %d, failed to build sys scan operator msg:%s", __func__, lino, tstrerror(code));
  return code;
}

int32_t buildTableScanOperatorParamBatchInfo(SOperatorParam** ppRes, uint64_t groupid, SArray* pUidList, int32_t srcOpType, SArray *pBatchMap, SArray *pTagList, bool tableSeq, STimeWindow *window, bool isNewParam) {
  int32_t                  code = TSDB_CODE_SUCCESS;
  int32_t                  lino = 0;
  STableScanOperatorParam* pScan = NULL;
  SOrgTbInfo               batchInfo = {0};
  STagVal                  dstTag = {0};

  *ppRes = taosMemoryCalloc(1, sizeof(SOperatorParam));
  QUERY_CHECK_NULL(*ppRes, code, lino, _return, terrno);

  pScan = taosMemoryCalloc(1, sizeof(STableScanOperatorParam));
  QUERY_CHECK_NULL(pScan, code, lino, _return, terrno);

  pScan->paramType = DYN_TYPE_SCAN_PARAM;
  pScan->groupid = groupid;
  if (pUidList) {
    pScan->pUidList = taosArrayDup(pUidList, NULL);
    QUERY_CHECK_NULL(pScan->pUidList, code, lino, _return, terrno);
  } else {
    pScan->pUidList = NULL;
  }
  pScan->pOrgTbInfo = NULL;

  if (pBatchMap) {
    pScan->pBatchTbInfo = taosArrayInit(1, sizeof(SOrgTbInfo));
    QUERY_CHECK_NULL(pScan->pBatchTbInfo, code, lino, _return, terrno);
    for (int32_t i = 0; i < taosArrayGetSize(pBatchMap); i++) {
      SOrgTbInfo *pSrcInfo = taosArrayGet(pBatchMap, i);
      batchInfo = (SOrgTbInfo){0};
      batchInfo.vgId = pSrcInfo->vgId;
      tstrncpy(batchInfo.tbName, pSrcInfo->tbName, TSDB_TABLE_FNAME_LEN);
      batchInfo.srcPrecision = pSrcInfo->srcPrecision;
      batchInfo.dstPrecision = pSrcInfo->dstPrecision;
      batchInfo.colMap = taosArrayDup(pSrcInfo->colMap, NULL);
      QUERY_CHECK_NULL(batchInfo.colMap, code, lino, _return, terrno);
      SOrgTbInfo *pDstInfo = taosArrayPush(pScan->pBatchTbInfo, &batchInfo);
      if (pDstInfo == NULL) {
        taosArrayDestroy(batchInfo.colMap);
        batchInfo = (SOrgTbInfo){0};
        code = terrno;
        goto _return;
      }
      batchInfo = (SOrgTbInfo){0};
    }
  } else {
    pScan->pBatchTbInfo = NULL;
  }

  if (pTagList) {
    pScan->pTagList = taosArrayInit(1, sizeof(STagVal));
    QUERY_CHECK_NULL(pScan->pTagList, code, lino, _return, terrno);

    for (int32_t i = 0; i < taosArrayGetSize(pTagList); ++i) {
      STagVal *pSrcTag = (STagVal*)taosArrayGet(pTagList, i);
      dstTag = (STagVal){0};
      dstTag.type = pSrcTag->type;
      dstTag.cid = pSrcTag->cid;
      if (IS_VAR_DATA_TYPE(pSrcTag->type)) {
        dstTag.nData = pSrcTag->nData;
        if (pSrcTag->pData != NULL && dstTag.nData > 0 && dstTag.nData != UINT32_MAX) {
          dstTag.pData = taosMemoryMalloc(dstTag.nData);
          QUERY_CHECK_NULL(dstTag.pData, code, lino, _return, terrno);
          memcpy(dstTag.pData, pSrcTag->pData, dstTag.nData);
        }
      } else {
        dstTag.i64 = pSrcTag->i64;
      }

      if (taosArrayPush(pScan->pTagList, &dstTag) == NULL) {
        taosMemoryFreeClear(dstTag.pData);
        dstTag = (STagVal){0};
        code = terrno;
        goto _return;
      }
      dstTag = (STagVal){0};
    }
  } else {
    pScan->pTagList = NULL;
  }


  pScan->dynType = DYN_TYPE_VSTB_BATCH_SCAN;
  pScan->tableSeq = tableSeq;
  pScan->window.skey = window->skey;
  pScan->window.ekey = window->ekey;
  pScan->isNewParam = isNewParam;
  pScan->notifyToProcess = false;
  pScan->notifyTs = 0;
  (*ppRes)->opType = srcOpType;
  (*ppRes)->downstreamIdx = 0;
  (*ppRes)->value = pScan;
  (*ppRes)->pChildren = NULL;
  (*ppRes)->reUse = false;

  return code;
_return:
  qError("%s failed at %d, failed to build scan operator msg:%s", __FUNCTION__, lino, tstrerror(code));
  taosMemoryFreeClear(*ppRes);
  if (pScan) {
    taosArrayDestroy(pScan->pUidList);
    if (pScan->pBatchTbInfo) {
      taosArrayDestroyEx(pScan->pBatchTbInfo, destroySOrgTbInfo);
      pScan->pBatchTbInfo = NULL;
    }
    if (pScan->pTagList) {
      taosArrayDestroyEx(pScan->pTagList, destroyTagVal);
      pScan->pTagList = NULL;
    }
    if (batchInfo.colMap != NULL) {
      taosArrayDestroy(batchInfo.colMap);
    }
    taosMemoryFreeClear(dstTag.pData);
    taosMemoryFree(pScan);
  }
  return code;
}

/*
 * Build hash-agg operator get-param for dynamic virtual-table aggregation.
 *
 * @param ppRes Output operator param.
 * @param groupid Group id bound to this batch.
 * @param pUidList Source table uid list.
 * @param pBatchMap Batch table metadata map.
 * @param pTagList Optional tag value list.
 * @param tableSeq Whether to keep table-sequential mode.
 * @param window Time window for downstream scan.
 * @param isNewParam Whether downstream should treat this as a new param batch.
 *
 * @return TSDB_CODE_SUCCESS on success, otherwise error code.
 */
int32_t buildAggOperatorParam(SOperatorParam** ppRes, uint64_t groupid, SArray* pUidList, SArray* pBatchMap,
                              SArray* pTagList, bool tableSeq, STimeWindow* window, bool isNewParam) {
  int32_t                  code = TSDB_CODE_SUCCESS;
  int32_t                  lino = 0;
  SOperatorParam*          pParam = NULL;

  pParam = taosMemoryCalloc(1, sizeof(SOperatorParam));
  QUERY_CHECK_NULL(pParam, code, lino, _return, terrno);

  pParam->opType = QUERY_NODE_PHYSICAL_PLAN_HASH_INTERVAL;
  pParam->downstreamIdx = 0;
  pParam->value = NULL;
  pParam->pChildren = NULL;
  pParam->reUse = false;

  pParam->pChildren = taosArrayInit(1, POINTER_BYTES);
  QUERY_CHECK_NULL(pParam->pChildren, code, lino, _return, terrno);

  SOperatorParam* pTableScanParam = NULL;
  code = buildTableScanOperatorParamBatchInfo(&pTableScanParam, groupid, pUidList, QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN,
                                              pBatchMap, pTagList, tableSeq, window, isNewParam);
  QUERY_CHECK_CODE(code, lino, _return);

  QUERY_CHECK_NULL(taosArrayPush(pParam->pChildren, &pTableScanParam), code, lino, _return, terrno);

  pParam->opType = QUERY_NODE_PHYSICAL_PLAN_HASH_AGG;
  pParam->downstreamIdx = 0;
  pParam->value = NULL;
  pParam->reUse = false;

  *ppRes = pParam;
  return code;

_return:
  freeOperatorParam(pParam, OP_GET_PARAM);
  qError("%s failed at %d, failed to build agg scan operator msg:%s", __FUNCTION__, lino, tstrerror(code));
  return code;
}

/*
 * Build hash-interval operator get-param for dynamic virtual-table interval query.
 *
 * @param ppRes Output operator param.
 * @param groupid Group id bound to this batch.
 * @param pUidList Source table uid list.
 * @param pBatchMap Batch table metadata map.
 * @param pTagList Optional tag value list.
 * @param tableSeq Whether to keep table-sequential mode.
 * @param window Time window for downstream scan.
 * @param isNewParam Whether downstream should treat this as a new param batch.
 *
 * @return TSDB_CODE_SUCCESS on success, otherwise error code.
 */
static int32_t buildIntervalOperatorParam(SOperatorParam** ppRes, uint64_t groupid, SArray* pUidList, SArray* pBatchMap,
                                          SArray* pTagList, bool tableSeq, STimeWindow* window, bool isNewParam) {
  int32_t         code = TSDB_CODE_SUCCESS;
  int32_t         lino = 0;
  SOperatorParam* pParam = NULL;

  pParam = taosMemoryCalloc(1, sizeof(SOperatorParam));
  QUERY_CHECK_NULL(pParam, code, lino, _return, terrno);

  pParam->opType = QUERY_NODE_PHYSICAL_PLAN_HASH_INTERVAL;
  pParam->downstreamIdx = 0;
  pParam->value = NULL;
  pParam->reUse = false;
  pParam->pChildren = taosArrayInit(1, POINTER_BYTES);
  QUERY_CHECK_NULL(pParam->pChildren, code, lino, _return, terrno);

  SOperatorParam* pTableScanParam = NULL;
  code = buildTableScanOperatorParamBatchInfo(&pTableScanParam, groupid, pUidList, QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN,
                                              pBatchMap, pTagList, tableSeq, window, isNewParam);
  QUERY_CHECK_CODE(code, lino, _return);

  QUERY_CHECK_NULL(taosArrayPush(pParam->pChildren, &pTableScanParam), code, lino, _return, terrno);

  *ppRes = pParam;
  return code;

_return:
  freeOperatorParam(pParam, OP_GET_PARAM);
  qError("%s failed at %d, failed to build interval scan operator msg:%s", __FUNCTION__, lino, tstrerror(code));
  return code;
}

int32_t buildTagScanOperatorParam(SOperatorParam** ppRes, SArray* pUidList, int32_t srcOpType) {
  int32_t                  code = TSDB_CODE_SUCCESS;
  int32_t                  lino = 0;
  STagScanOperatorParam*   pScan = NULL;

  if (pUidList == NULL || taosArrayGetSize(pUidList) <= 0) {
    return TSDB_CODE_INVALID_PARA;
  }

  *ppRes = taosMemoryCalloc(1, sizeof(SOperatorParam));
  QUERY_CHECK_NULL(*ppRes, code, lino, _return, terrno);

  pScan = taosMemoryMalloc(sizeof(STagScanOperatorParam));
  QUERY_CHECK_NULL(pScan, code, lino, _return, terrno);
  pScan->vcUid = *(tb_uid_t*)taosArrayGet(pUidList, 0);

  (*ppRes)->opType = srcOpType;
  (*ppRes)->downstreamIdx = 0;
  (*ppRes)->value = pScan;
  (*ppRes)->pChildren = NULL;
  (*ppRes)->reUse = false;

  return code;
_return:
  qError("%s failed at %d, failed to build scan operator msg:%s", __FUNCTION__, lino, tstrerror(code));
  taosMemoryFreeClear(*ppRes);
  if (pScan) {
    taosMemoryFree(pScan);
  }
  return code;
}

static int32_t getCurrentWinCalcParam(SStreamRuntimeFuncInfo* pRuntimeInfo, SSTriggerCalcParam** ppParam) {
  if (!pRuntimeInfo || !ppParam) {
    return TSDB_CODE_INTERNAL_ERROR;
  }

  SSTriggerCalcParam* pParam = taosArrayGet(pRuntimeInfo->pStreamPesudoFuncVals, pRuntimeInfo->curIdx);
  if (!pParam) {
    return TSDB_CODE_INTERNAL_ERROR;
  }

  *ppParam = pParam;
  return TSDB_CODE_SUCCESS;
}

static int32_t getCurrentWinCalcTimeRange(SStreamRuntimeFuncInfo* pRuntimeInfo, STimeWindow* pTimeRange) {
  if (!pRuntimeInfo || !pTimeRange) {
    return TSDB_CODE_INTERNAL_ERROR;
  }

  SSTriggerCalcParam* pParam = NULL;
  int32_t             code = getCurrentWinCalcParam(pRuntimeInfo, &pParam);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  switch (pRuntimeInfo->triggerType) {
    case STREAM_TRIGGER_SLIDING:
      // Unable to distinguish whether there is an interval, all use wstart/wend
      // and the results are equal to those of prevTs/currentTs, using the same address of union.
      pTimeRange->skey = pParam->wstart;  // is equal to wstart
      pTimeRange->ekey = pParam->wend;    // is equal to wend
      break;
    case STREAM_TRIGGER_PERIOD:
      pTimeRange->skey = pParam->prevLocalTime;
      pTimeRange->ekey = pParam->triggerTime;
      break;
    default:
      pTimeRange->skey = pParam->wstart;
      pTimeRange->ekey = pParam->wend;
      break;
  }

  return TSDB_CODE_SUCCESS;
}

void clearVtbScanDataInfo(void* pItem) {
  SSourceDataInfo *pInfo = (SSourceDataInfo *)pItem;
  taosMemoryFreeClear(pInfo->decompBuf);
  taosMemoryFreeClear(pInfo->pRsp);
  pInfo->decompBufSize = 0;
  if (pInfo->orgTbInfo) {
    taosArrayDestroy(pInfo->orgTbInfo->colMap);
    taosMemoryFreeClear(pInfo->orgTbInfo);
  }
  if (pInfo->batchOrgTbInfo) {
    for (int32_t i = 0; i < taosArrayGetSize(pInfo->batchOrgTbInfo); ++i) {
      SOrgTbInfo* pColMap = taosArrayGet(pInfo->batchOrgTbInfo, i);
      if (pColMap) {
        taosArrayDestroy(pColMap->colMap);
      }
    }
    taosArrayDestroy(pInfo->batchOrgTbInfo);
    pInfo->batchOrgTbInfo = NULL;
  }
  if (pInfo->tagList) {
    taosArrayDestroyEx(pInfo->tagList, destroyTagVal);
    pInfo->tagList = NULL;
  }
  if (pInfo->pSrcUidList) {
    taosArrayDestroy(pInfo->pSrcUidList);
    pInfo->pSrcUidList = NULL;
  }
  if (pInfo->sysScanReqs) {
    taosArrayDestroy(pInfo->sysScanReqs);
    pInfo->sysScanReqs = NULL;
  }
}

static int32_t projectNodeGroupReadView(SStreamRuntimeFuncInfo* pStream, int32_t actualNodeId) {
  tClearStreamCurrentGroupRead(pStream);
  pStream->curNodeId = actualNodeId;
  SArray** ppNodeReads = tSimpleHashGet(pStream->pGroupReadInfos, &actualNodeId, sizeof(actualNodeId));
  if (ppNodeReads == NULL || *ppNodeReads == NULL) return TSDB_CODE_SUCCESS;

  SArray* pView = taosArrayInit(1, sizeof(SSTriggerGroupReadInfo));
  if (pView == NULL) return terrno;
  for (int32_t i = 0; i < taosArrayGetSize(*ppNodeReads); ++i) {
    const SSTriggerGroupReadInfo* pRead = taosArrayGet(*ppNodeReads, i);
    if (pRead == NULL) {
      taosArrayDestroy(pView);
      return TSDB_CODE_INVALID_PARA;
    }
    if (taosArrayPush(pView, pRead) == NULL) {
      taosArrayDestroy(pView);
      return terrno;
    }
  }
  if (taosArrayGetSize(pView) == 0) {
    taosArrayDestroy(pView);
    return TSDB_CODE_SUCCESS;
  }

  pStream->curGrpRead = pView;
  pStream->curGrpReadOwnership = STREAM_GRP_READ_OWNED_SHALLOW_VIEW;
  return TSDB_CODE_SUCCESS;
}

static void setStreamFetchResetMode(SResFetchReq* pReq, bool* pFetchSent, const SStreamRuntimeInfo* pRuntime) {
  if (*pFetchSent) {
    return;
  }
  pReq->reset = true;
  pReq->reuseReader = qStreamFetchReuseReader(pRuntime);
  *pFetchSent = true;
}

static int32_t serializeStreamFetchReq(void* buf, int32_t bufLen, SResFetchReq* pReq, int32_t msgType,
                                       bool needStreamRtInfo, bool needStreamGrpInfo, bool projectVtableWindow) {
  const SStreamRuntimeFuncInfo* pInfo = pReq->pStRtFuncInfo;
  if (msgType == TDMT_STREAM_FETCH_FROM_RUNNER && !pReq->reset && pInfo != NULL && pInfo->isMultiGroupCalc) {
    // The runner retains the batch and nested context until EOF. Keep the grouped
    // envelope on continuations without projecting or sending that context again.
    SStreamRuntimeFuncInfo continuation = {0};
    continuation.isMultiGroupCalc = pInfo->isMultiGroupCalc;
    continuation.stbPartByTbname = pInfo->stbPartByTbname;
    continuation.curWindow = pInfo->curWindow;
    continuation.curIdx = pInfo->curIdx;
    continuation.sessionId = pInfo->sessionId;
    continuation.streamGen = pInfo->streamGen;
    continuation.withExternalWindow = pInfo->withExternalWindow;
    continuation.externalWindowNeedsPrevRow = pInfo->externalWindowNeedsPrevRow;
    continuation.triggerType = pInfo->triggerType;
    continuation.isWindowTrigger = pInfo->isWindowTrigger;
    continuation.precision = pInfo->precision;
    SResFetchReq request = *pReq;
    request.pStRtFuncInfo = &continuation;
    return tSerializeSResFetchReq(buf, bufLen, &request, false, false);
  }
  const SOperatorParam* op = pReq->pOpParam;
  const STableScanOperatorParam* scan =
      op != NULL && op->opType == QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN ? op->value : NULL;
  const bool timeAlignVtableContinuation =
      msgType == TDMT_STREAM_FETCH && pInfo != NULL && !pInfo->isMultiGroupCalc && !pInfo->withExternalWindow &&
      (pInfo->addOptions & STREAM_OPTION_TIME_ALIGN) && scan != NULL && scan->paramType == DYN_TYPE_SCAN_PARAM &&
      scan->dynType == DYN_TYPE_VSTB_SINGLE_SCAN && !scan->isNewParam;
  if (msgType == TDMT_STREAM_FETCH && needStreamRtInfo && pInfo != NULL && !pInfo->isMultiGroupCalc &&
      !pReq->reset && (op == NULL || timeAlignVtableContinuation) && !pReq->phase2Rescan && !pReq->readerGroupMode &&
      !pReq->readerDimensionBatch && pReq->readerFetchId == 0 && pReq->pContextFrames == NULL &&
      pInfo->pContextPolicy == NULL && pInfo->pAncestorContext == NULL &&
      !(pInfo->addOptions & STREAM_OPTION_NESTED_WINDOW_PLAN)) {
    if (buf != NULL) {
      qTrace("continued reader fetch, task:%" PRIu64 ", group:%" PRId64 ", window:%d", pReq->taskId,
             pInfo->groupId, pInfo->curIdx);
    }
    return tSerializeSResFetchReq(buf, bufLen, pReq, false, needStreamGrpInfo);
  }
  const bool plainReaderProjection =
      msgType == TDMT_STREAM_FETCH && needStreamRtInfo && pInfo != NULL && !pInfo->isMultiGroupCalc && op == NULL &&
      !pReq->phase2Rescan && pInfo->pContextPolicy == NULL && pInfo->pAncestorContext == NULL &&
      !(pInfo->addOptions & (STREAM_OPTION_TIME_ALIGN | STREAM_OPTION_NESTED_WINDOW_PLAN)) &&
      taosArrayGetSize(pInfo->pStreamPesudoFuncVals) > 1;
  const bool legacyVtableProjection =
      msgType == TDMT_STREAM_FETCH && needStreamRtInfo && pInfo != NULL &&
      pInfo->sessionId >= STREAM_TRIGGER_HISTORY_SESSIONID && pInfo->triggerType == STREAM_TRIGGER_SLIDING &&
      !pInfo->isMultiGroupCalc && !pInfo->withExternalWindow && !pReq->phase2Rescan &&
      pInfo->pContextPolicy == NULL && pInfo->pAncestorContext == NULL &&
      !(pInfo->addOptions & (STREAM_OPTION_TIME_ALIGN | STREAM_OPTION_NESTED_WINDOW_PLAN)) &&
      taosArrayGetSize(pInfo->pStreamPesudoFuncVals) > 1;
  if (plainReaderProjection || legacyVtableProjection) {
    if (plainReaderProjection || (op != NULL && op->opType == QUERY_NODE_PHYSICAL_PLAN_SYSTABLE_SCAN) ||
        (projectVtableWindow && ((op == NULL && !pReq->reset) ||
         (scan != NULL && scan->paramType == DYN_TYPE_SCAN_PARAM && scan->dynType == DYN_TYPE_VSTB_SINGLE_SCAN)))) {
      const int32_t windowCount = taosArrayGetSize(pInfo->pStreamPesudoFuncVals);
      const int32_t firstIdx = pInfo->withExternalWindow ? 0 : pInfo->curIdx;
      const int32_t lastIdx = pInfo->withExternalWindow ? windowCount - 1 : pInfo->curIdx;
      if (firstIdx < 0 || lastIdx < firstIdx || lastIdx >= windowCount) return TSDB_CODE_INVALID_PARA;
      const SSTriggerCalcParam* first = taosArrayGet(pInfo->pStreamPesudoFuncVals, firstIdx);
      const SSTriggerCalcParam* last = taosArrayGet(pInfo->pStreamPesudoFuncVals, lastIdx);
      if (first == NULL || last == NULL) return TSDB_CODE_INVALID_PARA;

      // External-window Readers evaluate only the batch's first and last bounds.
      // Other Readers need just the current window. These borrowed views are
      // consumed synchronously by both the sizing and encoding passes.
      SSTriggerCalcParam selected[2] = {0};
      const int32_t selectedCount = firstIdx == lastIdx ? 1 : 2;
      tCopySTriggerCalcParamValues(&selected[0], first);
      if (selectedCount == 2) tCopySTriggerCalcParamValues(&selected[1], last);
      SArray params = {
          .size = selectedCount, .capacity = selectedCount, .elemSize = sizeof(selected[0]), .pData = selected};
      SStreamRuntimeFuncInfo runtime = *pInfo;
      runtime.pStreamPesudoFuncVals = &params;
      runtime.curIdx = 0;
      SResFetchReq request = *pReq;
      request.pStRtFuncInfo = &runtime;
      if (buf != NULL) {
        qTrace("projected reader fetch, task:%" PRIu64 ", group:%" PRId64 ", window:%d, params:%d, reset:%d",
               pReq->taskId, pInfo->groupId, pInfo->curIdx, selectedCount, pReq->reset);
      }
      return tSerializeSResFetchReq(buf, bufLen, &request, true, needStreamGrpInfo);
    }
  }
  return tSerializeSResFetchReq(buf, bufLen, pReq, needStreamRtInfo, needStreamGrpInfo);
}

#if defined(BUILD_TEST)
int32_t exchangeTestSerializeStreamFetchReq(void* buf, int32_t bufLen, SResFetchReq* pReq, int32_t msgType,
                                            bool needStreamRtInfo, bool needStreamGrpInfo, const SPhysiNode* plan) {
  return serializeStreamFetchReq(buf, bufLen, pReq, msgType, needStreamRtInfo, needStreamGrpInfo,
                                 plan != NULL && !streamFetchPlanUsesAlignment(plan));
}

void exchangeTestSetStreamFetchResetMode(SResFetchReq* pReq, bool* pFetchSent, const SStreamRuntimeInfo* pRuntime) {
  setStreamFetchResetMode(pReq, pFetchSent, pRuntime);
}
#endif

/*
 * Whether a transferred block can actually stay a pointer.
 *
 * A handoff moves ownership, not bytes: the producer keeps the memory and the consumer reads it
 * through the same address. That only holds when both tasks run in this taosd process, which the
 * fetch response can prove -- the producer answers on the endpoint the plan pinned, and if that
 * endpoint is not this process the reply would have to be serialized and the pointer would be
 * meaningless. Failing here is deliberate: copying instead would silently turn a TRANSFER plan
 * into a COPY plan.
 */
static bool isLocalBlockExchangePeer(const SDownstreamSourceNode* pSource) {
  if (NULL == pSource || pSource->addr.epSet.numOfEps <= 0) {
    return false;
  }

  const SEp* pEp = GET_ACTIVE_EP(&pSource->addr.epSet);
  if (pEp->port != tsServerPort) {
    return false;
  }
  if (0 == strcmp(pEp->fqdn, tsLocalFqdn)) {
    return true;
  }
  // The scheduler may advertise this node by a different local name than the configured fqdn
  // (a loopback address next to its hostname, for instance). Two names for one address still
  // mean one process, so compare the resolved addresses before declaring the block lost.
  uint32_t localIp = 0;
  uint32_t peerIp = 0;
  if (0 != taosGetIpv4FromFqdn(tsLocalFqdn, &localIp) || 0 != taosGetIpv4FromFqdn(pEp->fqdn, &peerIp)) {
    return false;
  }
  return localIp == peerIp;
}

/* The producer delivers into the same callback a fetch response would arrive through; only the
 * buffer allocator and the transport differ. */
static void deliverLocalBlockResponse(void* param, void* pData, int32_t len, int32_t code) {
  SDataBuf buf = {0};
  buf.msgType = TDMT_SCH_MERGE_FETCH_RSP;
  buf.pData = pData;
  buf.len = (uint32_t)len;
  (void)loadRemoteDataCallback(param, &buf, code);
}

/*
 * One handed-over block, pulled in process. The producer answers inline when its sink already
 * holds a block and otherwise parks the request and answers on the next put, so this call never
 * waits for production and never runs the producer on this thread -- the two tasks keep running
 * side by side, and what separates them is the sink's queue, not a connection.
 */
static int32_t doSendLocalBlockFetchRequest(SExchangeInfo* pExchangeInfo, SExecTaskInfo* pTaskInfo,
                                            int32_t sourceIndex) {
  int32_t          code = TSDB_CODE_SUCCESS;
  int32_t          lino = 0;
  SFetchRspHandleWrapper* pWrapper = NULL;
  SSourceDataInfo* pDataInfo = taosArrayGet(pExchangeInfo->pSourceDataInfo, sourceIndex);
  QUERY_CHECK_NULL(pDataInfo, code, lino, _end, terrno);

  if (EX_SOURCE_DATA_NOT_READY != pDataInfo->status) {
    return TSDB_CODE_SUCCESS;
  }

  SDownstreamSourceNode* pSource = taosArrayGet(pExchangeInfo->pSources, pDataInfo->index);
  QUERY_CHECK_NULL(pSource, code, lino, _end, terrno);

  if (pTaskInfo->localFetch.blockFp == NULL) {
    /* No in-process entry in this execution context: the request still works over the connection,
     * it just pays for the round trip. */
    return doSendFetchDataRequest(pExchangeInfo, pTaskInfo, sourceIndex);
  }

  pDataInfo->status = EX_SOURCE_DATA_STARTED;
  ++pExchangeInfo->fetchRequests;

  pWrapper = taosMemoryCalloc(1, sizeof(SFetchRspHandleWrapper));
  QUERY_CHECK_NULL(pWrapper, code, lino, _end, terrno);
  pWrapper->exchangeId = pExchangeInfo->self;
  pWrapper->sourceIndex = sourceIndex;
  pWrapper->seqId = pExchangeInfo->seqId;
  pWrapper->connId = -1;
  pWrapper->refCount = 1;
  pWrapper->localBlockFetch = true;
  uint64_t queryId = pTaskInfo->pStreamRuntimeInfo == NULL && pSource->producerQueryId != 0
                         ? pSource->producerQueryId
                         : pTaskInfo->id.queryId;

  pDataInfo->startTime = taosGetTimestampUs();
  /*
   * Same shard addressing as the encoded fetch: a dynamic scan source is named by the shard id
   * the decision assigned to it and by this exchange's own id. The source node carries placeholder
   * values for both (0), and using them sends every bucket's fetch to one output shard under one
   * consumer identity.
   */
  int32_t  localShardId = pSource->outputShardId;
  uint64_t localExchangeId = pSource->exchangeId;
  if (isDynamicShardFetchSource(pDataInfo)) {
    localShardId = pDataInfo->dynShardId;
    localExchangeId = pExchangeInfo->self;
  }
  /*
   * The in-process fetch carries the same operator parameter the encoded fetch would: a dynamic
   * scan shard gets its child table from this parameter and cannot run without it. The callee
   * takes ownership of the parameter on every path (it consumes it or frees it).
   */
  SOperatorParam* pOpParam = NULL;
  if (pDataInfo->pSrcUidList != NULL) {
    code = buildTableScanOperatorParam(&pOpParam, pDataInfo->pSrcUidList, pDataInfo->srcOpType,
                                       pDataInfo->tableSeq);
    if (TSDB_CODE_SUCCESS != code) {
      taosMemoryFree(pWrapper);
      pDataInfo->status = EX_SOURCE_DATA_NOT_READY;
      return code;
    }
    taosArrayDestroy(pDataInfo->pSrcUidList);
    pDataInfo->pSrcUidList = NULL;
  }

  /* A SUCCESS return moves the wrapper to the producer: it is released with the delivery, or when
   * the request is dropped from the producer's queue. */
  code = (*pTaskInfo->localFetch.blockFp)(pTaskInfo->localFetch.handle, pSource->sId, queryId,
                                          pSource->clientId, pSource->taskId, 0, pSource->execId,
                                          localShardId, pSource->outputShardVersion, localExchangeId,
                                          pOpParam, deliverLocalBlockResponse, pWrapper, freeFetchContext);
  if (code != TSDB_CODE_SUCCESS) {
    taosMemoryFree(pWrapper);
    pWrapper = NULL;
    pDataInfo->status = EX_SOURCE_DATA_NOT_READY;
    qError("%s in-process block fetch failed, source:%d, shard:%d, code:%s", GET_TASKID(pTaskInfo), sourceIndex,
           pSource->outputShardId, tstrerror(code));
  }
  return code;

_end:
  qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  return code;
}

static int32_t sendLocalBlockFetchDataRequest(SOperatorInfo* pOperator, int32_t sourceIndex) {
  SExchangeInfo* pExchangeInfo = pOperator->info;
  SExecTaskInfo* pTaskInfo = pOperator->pTaskInfo;
  SDownstreamSourceNode* pSource = taosArrayGet(pExchangeInfo->pSources, sourceIndex);
  if (!isLocalBlockExchangeSource(pSource)) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }

  if (!isLocalBlockExchangePeer(pSource)) {
    /*
     * The producer runs on another node, where a block pointer means nothing. Fall back to the
     * ordinary fetch: it serializes the handed-off block on demand. Rows and order are
     * unchanged; only the local zero-copy shortcut is lost.
     */
    qDebug("%s source %d is planned for block transfer but its producer is remote, using the copying fetch",
           GET_TASKID(pTaskInfo), sourceIndex);
    return doSendFetchDataRequest(pExchangeInfo, pTaskInfo, sourceIndex);
  }

  int32_t code = restoreRecycledLocalBlocks(pExchangeInfo);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  recordOpExecBeforeDownstream(pOperator);
  code = doSendLocalBlockFetchRequest(pExchangeInfo, pTaskInfo, sourceIndex);
  SSourceDataInfo* pDataInfo = taosArrayGet(pExchangeInfo->pSourceDataInfo, sourceIndex);
  size_t inputRows = 0;
  if (pDataInfo != NULL && pDataInfo->pLocalBlocks != NULL) {
    for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pDataInfo->pLocalBlocks); ++i) {
      SLocalFetchBlock* pBlock = taosArrayGet(pDataInfo->pLocalBlocks, i);
      if (pBlock != NULL && pBlock->pBlock != NULL) {
        inputRows += (size_t)pBlock->pBlock->info.rows;
      }
    }
  }
  recordOpExecAfterDownstream(pOperator, inputRows);

  return code;
}

static int32_t sendStreamFetchRequest(SExchangeInfo* exchange, SDownstreamSourceNode* source,
                                      SSourceDataInfo* data, SMsgSendInfo* message, int32_t index) {
  SFetchRspHandleWrapper* request = message->param;
  int64_t* rpcHandle = taosArrayGet(exchange->pFetchRpcHandles, index);
  taosWLockLatch(&exchange->streamFetchLock);
  uint64_t fetchId = ++exchange->streamFetchId;
  if (fetchId == 0) fetchId = ++exchange->streamFetchId;
  request->streamFetchId = fetchId;
  data->streamFetchId = fetchId;
  *rpcHandle = -1;
  ++exchange->streamFetchPending;
  taosWUnLockLatch(&exchange->streamFetchLock);

  int64_t handle = 0;
  int32_t code = asyncSendMsgToServer(exchange->pTransporter, &source->addr.epSet, &handle, message);
  taosWLockLatch(&exchange->streamFetchLock);
  if (data->status == EX_SOURCE_DATA_STARTED && data->streamFetchId == fetchId) {
    if (code == TSDB_CODE_SUCCESS) {
      *rpcHandle = handle;
      handle = 0;
    } else {
      data->streamFetchId = 0;
      --exchange->streamFetchPending;
    }
  }
  taosWUnLockLatch(&exchange->streamFetchLock);
  // The callback can claim the response before the send call publishes its handle.
  if (handle > 0) (void)asyncFreeConnById(exchange->pTransporter, handle);
  return code;
}

int32_t doSendFetchDataRequest(SExchangeInfo* pExchangeInfo, SExecTaskInfo* pTaskInfo, int32_t sourceIndex) {
  int32_t          code = TSDB_CODE_SUCCESS;
  int32_t          lino = 0;
  SFetchRspHandleWrapper* pWrapper = NULL;
  SDownstreamSourceNode* pSource = NULL;
  SSourceDataInfo* pDataInfo = taosArrayGet(pExchangeInfo->pSourceDataInfo, sourceIndex);
  QUERY_CHECK_NULL(pDataInfo, code, lino, _end, terrno);

  if (EX_SOURCE_DATA_NOT_READY != pDataInfo->status) {
    return TSDB_CODE_SUCCESS;
  }

  pSource = taosArrayGet(pExchangeInfo->pSources, pDataInfo->index);
  QUERY_CHECK_NULL(pSource, code, lino, _end, terrno);

  if (pSource->cqMode == CQ_QUERY_MODE_DISPATCH && !pDataInfo->cqFetchInFlight) {
    if (pDataInfo->cqResponseAccepted && pDataInfo->cqFetchSeq > pDataInfo->cqAcceptedSeq) {
      pDataInfo->cqAcceptedSeq = pDataInfo->cqFetchSeq;
      pDataInfo->cqResponseAccepted = false;
    }
    pDataInfo->cqFetchSeq = pDataInfo->cqAcceptedSeq + 1;
    pDataInfo->cqFetchInFlight = true;
  }

  SStreamRuntimeFuncInfo* pStream = GET_STM_RTINFO(pTaskInfo);
  if (!pExchangeInfo->readerDimensionBatch && pStream != NULL && pStream->isMultiGroupCalc &&
      pStream->pGroupReadInfos != NULL && pSource->fetchMsgType == TDMT_STREAM_FETCH &&
      pDataInfo->readerFetchId == 0) {
    code = projectNodeGroupReadView(pStream, pSource->addr.nodeId);
    QUERY_CHECK_CODE(code, lino, _end);
    if (pStream->curGrpRead == NULL) {
      pDataInfo->status = EX_SOURCE_DATA_EXHAUSTED;
      return TSDB_CODE_SUCCESS;
    }
  }

  pDataInfo->status = EX_SOURCE_DATA_STARTED;
  ++pExchangeInfo->fetchRequests;

  size_t totalSources = taosArrayGetSize(pExchangeInfo->pSources);

  pWrapper = taosMemoryCalloc(1, sizeof(SFetchRspHandleWrapper));
  QUERY_CHECK_NULL(pWrapper, code, lino, _end, terrno);
  pWrapper->exchangeId = pExchangeInfo->self;
  pWrapper->sourceIndex = sourceIndex;
  pWrapper->seqId = pExchangeInfo->seqId;
  pWrapper->cqFetchSeq = pDataInfo->cqFetchSeq;
  pWrapper->connId = -1;
  pWrapper->refCount = 1;
  pWrapper->localBlockFetch = isLocalBlockExchangeSource(pSource);
  pWrapper->timeAlignFetch = pDataInfo->type == EX_SRC_TYPE_VSTB_SCAN && pTaskInfo->pStreamRuntimeInfo != NULL &&
                             BIT_FLAG_TEST_MASK(pTaskInfo->pStreamRuntimeInfo->funcInfo.addOptions,
                                                STREAM_OPTION_TIME_ALIGN);
  uint64_t queryId = pTaskInfo->pStreamRuntimeInfo == NULL && pSource->producerQueryId != 0
                         ? pSource->producerQueryId
                         : pTaskInfo->id.queryId;

  if (pSource->localExec && !pWrapper->localBlockFetch && pSource->cqMode != CQ_QUERY_MODE_DISPATCH) {
    // vtable two-pass phase-2 runs over the RPC fetch path only: the rescan directive
    // (DYN_TYPE_TWO_PASS_RESCAN) rides the fetch request msg, and the local-fetch entry
    // has no such channel -- it would re-read the drained sink and report the source
    // exhausted (silently wrong PERCENTILE). Structurally unreachable today (two-pass
    // origins are SCAN subplans, SCH_IS_LOCAL_EXEC_TASK excludes them), so fail loudly
    // if that invariant is ever broken instead of returning wrong results.
    if (pExchangeInfo->phase2Rescan || pExchangeInfo->twoPassExchange) {
      qError("%s vtable two-pass rescan hit a localExec source, sourceIndex:%d, taskId:0x%" PRIx64,
             GET_TASKID(pTaskInfo), sourceIndex, pSource->taskId);
      code = TSDB_CODE_PAR_NOT_SUPPORT_VTABLE_TWO_PASS;
      QUERY_CHECK_CODE(code, lino, _end);
    }
    SDataBuf pBuf = {0};
    pDataInfo->startTime = taosGetTimestampUs();
    int32_t  localShardId = pSource->outputShardId;
    uint64_t localExchangeId = pExchangeInfo->broadcastSources ? pExchangeInfo->self
                                                               : pSource->exchangeId;
    if (isDynamicShardFetchSource(pDataInfo)) {
      /* The local fetch honours the same shard addressing as the remote one. */
      localShardId = pDataInfo->dynShardId;
      localExchangeId = pExchangeInfo->self;
    }
    code = (*pTaskInfo->localFetch.fp)(pTaskInfo->localFetch.handle, pSource->sId, queryId,
                                       pSource->clientId, pSource->taskId, 0, pSource->execId,
                                       localShardId, pSource->outputShardVersion, localExchangeId, &pBuf.pData,
                                       pTaskInfo->localFetch.explainRes);
    if (code == TSDB_CODE_SUCCESS && pBuf.pData != NULL) {
      code = getLocalFetchResponseLen(pBuf.pData, &pBuf.len);
      if (code != TSDB_CODE_SUCCESS) taosMemoryFreeClear(pBuf.pData);
    }
    if (code != TSDB_CODE_SUCCESS) {
      // The local-exec path aborts before loadRemoteDataCallback, so the
      // vtable-source code upgrade must happen here as well.
      code = exUpgradeVtbSourceCode(pDataInfo, rpcCvtErrCode(code));
      pDataInfo->code = code;
      copySourceExtErrMsg(pTaskInfo, pDataInfo);
    }
    QUERY_CHECK_CODE(code, lino, _end);
    code = loadRemoteDataCallback(pWrapper, &pBuf, code);
    taosMemoryFreeClear(pWrapper);
    QUERY_CHECK_CODE(code, lino, _end);
  } else {
    bool needStreamRtInfo = true;
    bool needStreamGrpInfo = false;
    SResFetchReq req = {0};
    SStreamRuntimeFuncInfo cacheRtInfo = {0};
    SStreamRuntimeFuncInfo batchRt = {0};
    SArray*                pBatchParams = NULL;
    bool                   timeAlignBatchFetch = false;
    // The declaration is fixed for the Reader execution, including overall legacy fallback.
    req.readerGroupMode = pExchangeInfo->readerGroupRequested && pSource->fetchMsgType == TDMT_STREAM_FETCH;
    req.readerDimensionBatch = pExchangeInfo->readerDimensionBatch;
    req.runnerEogBatch = pDataInfo->runnerEogBatch;
    req.header.vgId = pSource->addr.nodeId;
    req.sId = pSource->sId;
    req.clientId = pSource->clientId;
    req.taskId = pSource->taskId;
    req.queryId = queryId;
    req.execId = pSource->execId;
    req.outputShardId = pSource->outputShardId;
    // A non-zero exchange id is the whole shard-fetch contract: it names this exchange's
    // cursor inside the producer's sink, and the shard id says which shard to read. A broadcast
    // source is read by every consumer task cloned from the same plan, so the cursor must be
    // named by this exchange instance, not by the shared plan source.
    req.exchangeId = pExchangeInfo->broadcastSources ? (uint64_t)pExchangeInfo->self
                                                     : pSource->exchangeId;
    if (isDynamicShardFetchSource(pDataInfo)) {
      /* The DQC named the scan shard of this child. The scan task materialises one execution
       * shard per consumer, so the fetch must read that shard instead of the whole stream. */
      req.outputShardId = pDataInfo->dynShardId;
      req.exchangeId = pExchangeInfo->self;
    }
    if (req.outputShardId < 0) {
      qError("%s invalid parallel fetch source:%p, sourceIndex:%d, dataIndex:%d, shard:%d, exchange:%" PRIu64
             ", sourceTaskId:0x%" PRIx64 ", sourceClientId:0x%" PRIx64,
             GET_TASKID(pTaskInfo), pSource, sourceIndex, pDataInfo->index, req.outputShardId, req.exchangeId,
             pSource->taskId, pSource->clientId);
      code = TSDB_CODE_INVALID_MSG;
      goto _end;
    }
    req.allowFollowerRead = pSource->allowFollowerRead;
    if (pSource->cqMode == CQ_QUERY_MODE_DISPATCH) {
      req.cqMode = pSource->cqMode;
      req.cqVersion = pSource->cqVersion;
      req.cqStartupId = pSource->cqStartupId;
      req.cqFetchSeq = pDataInfo->cqFetchSeq;
      req.cqFetchRole = CQ_FETCH_ROLE_EXCHANGE;
    }
    if (pTaskInfo->pStreamRuntimeInfo) {
      req.dynTbname = pExchangeInfo->dynTbname;
      req.execId = pTaskInfo->pStreamRuntimeInfo->execId;
      req.pStRtFuncInfo = pStream;
      if (pTaskInfo->timeAlignBatchActive && pStream != NULL && pSource->fetchMsgType == TDMT_STREAM_FETCH &&
          pDataInfo->type != EX_SRC_TYPE_VSTB_SCAN && pDataInfo->type != EX_SRC_TYPE_VSTB_TAG_SCAN &&
          pDataInfo->type != EX_SRC_TYPE_VSTB_SYS_SCAN) {
        code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
        qError("TIME_ALIGN batch unexpected source type:%d sourceIndex:%d fetchMsgType:%d", pDataInfo->type,
               sourceIndex, pSource->fetchMsgType);
        pTaskInfo->code = code;
        pDataInfo->status = EX_SOURCE_DATA_NOT_READY;
        taosMemoryFree(pWrapper);
        freeOperatorParam(req.pOpParam, OP_GET_PARAM);
        return code;
      }
      timeAlignBatchFetch =
          pTaskInfo->timeAlignBatchActive && pDataInfo->isNewParam && pStream != NULL &&
          !pStream->isMultiGroupCalc && pStream->pStreamPesudoFuncVals != NULL &&
          pSource->fetchMsgType == TDMT_STREAM_FETCH && pDataInfo->type == EX_SRC_TYPE_VSTB_SCAN;

      int32_t fetchMsgType = pSource->fetchMsgType;
      if (fetchMsgType == TDMT_STREAM_FETCH_FROM_RUNNER) {
        qDebug("%s stream fetch from runner, execId:%d, %p", GET_TASKID(pTaskInfo), req.execId, pTaskInfo->pStreamRuntimeInfo);
      } else if (fetchMsgType == TDMT_STREAM_FETCH_FROM_CACHE) {
        SSTriggerCalcParam* pParam = NULL;
        code = getCurrentWinCalcParam(req.pStRtFuncInfo, &pParam);
        QUERY_CHECK_CODE(code, lino, _end);
        code = getCurrentWinCalcTimeRange(req.pStRtFuncInfo, &req.pStRtFuncInfo->curWindow);
        QUERY_CHECK_CODE(code, lino, _end);
        cacheRtInfo = *req.pStRtFuncInfo;
        cacheRtInfo.curEventConditionPath = pParam->eventConditionPath;
        req.pStRtFuncInfo = &cacheRtInfo;
        needStreamRtInfo = false;
        qDebug("%s stream fetch from cache, execId:%d, curWinIdx:%d, time range:[%" PRId64 ", %" PRId64 "]",
               GET_TASKID(pTaskInfo), req.execId, req.pStRtFuncInfo->curIdx, req.pStRtFuncInfo->curWindow.skey,
               req.pStRtFuncInfo->curWindow.ekey);
      } else if (fetchMsgType == TDMT_STREAM_FETCH_EXT) {
        /* P4-E3: EXT fetch  -  runner requests data from an ETR (external-table
         * reader) task.  The window parameters travel in pStRtFuncInfo; when
         * the calc scan has a time range the ETR evaluates it itself
         * (streamReaderExtCalcFetchRange, mirroring vnode processCalaTimeRange)
         * and ignores curWindow.  curWindow below is only the fallback for ETRs
         * without a scan time range: a merged range when the runner has an
         * external window operator (%%trows), otherwise {0,0} so the ext
         * reader does a full table scan and the runner filters after fetching. */
        if (req.pStRtFuncInfo->withExternalWindow &&
            req.pStRtFuncInfo->triggerType != STREAM_TRIGGER_PERIOD) {
          SArray *pVals = req.pStRtFuncInfo->pStreamPesudoFuncVals;
          int32_t nWin = (int32_t)taosArrayGetSize(pVals);
          if (nWin > 0) {
            SSTriggerCalcParam *p0 = taosArrayGet(pVals, 0);
            SSTriggerCalcParam *pN = taosArrayGet(pVals, nWin - 1);
            req.pStRtFuncInfo->curWindow.skey = p0->wstart;
            req.pStRtFuncInfo->curWindow.ekey = pN->wend;
          }
        }
        if (req.pStRtFuncInfo->triggerType == STREAM_TRIGGER_PERIOD) {
          req.pStRtFuncInfo->curWindow = (STimeWindow){0};
          qDebug("%s stream fetch ext publishes no period fallback bounds", GET_TASKID(pTaskInfo));
        }
        needStreamRtInfo = true;
        needStreamGrpInfo = false;
        qDebug("%s stream fetch ext, execId:%d, withExtWin:%d, merged time range:[%" PRId64 ", %" PRId64 "] nWin:%d",
               GET_TASKID(pTaskInfo), req.execId, req.pStRtFuncInfo->withExternalWindow,
               req.pStRtFuncInfo->curWindow.skey,
               req.pStRtFuncInfo->curWindow.ekey,
               (int32_t)taosArrayGetSize(req.pStRtFuncInfo->pStreamPesudoFuncVals));
      } else {
        needStreamGrpInfo = true;
      }

      setStreamFetchResetMode(&req, &pDataInfo->fetchSent, pTaskInfo->pStreamRuntimeInfo);
      if (pTaskInfo->timeAlignBatchActive && pDataInfo->type == EX_SRC_TYPE_VSTB_SCAN &&
          !pDataInfo->isNewParam) {
        req.reset = false;
      }
    }

    req.phase2Rescan = pExchangeInfo->phase2Rescan;

    switch (pDataInfo->type) {
      case EX_SRC_TYPE_VSTB_SOURCE_BATCH_SCAN: {
        if (pDataInfo->batchOrgTbInfo != NULL) {
          code = buildTableScanOperatorParamBatchInfo(&req.pOpParam, 0, pDataInfo->pSrcUidList, pDataInfo->srcOpType,
                                                       pDataInfo->batchOrgTbInfo, NULL, false, &pDataInfo->window,
                                                       pDataInfo->isNewParam);
          QUERY_CHECK_CODE(code, lino, _end);
          ((STableScanOperatorParam*)req.pOpParam->value)->dynType = DYN_TYPE_VSTB_SOURCE_BATCH_SCAN;
          clearVtbScanDataInfo(pDataInfo);
        }
        break;
      }
      case EX_SRC_TYPE_VSTB_SCAN: {
        code = buildTableScanOperatorParamEx(&req.pOpParam, pDataInfo->pSrcUidList, pDataInfo->srcOpType,
                                             pDataInfo->orgTbInfo, pDataInfo->tableSeq, &pDataInfo->window,
                                             pDataInfo->isNewParam, DYN_TYPE_VSTB_SINGLE_SCAN);
        clearVtbScanDataInfo(pDataInfo);
        QUERY_CHECK_CODE(code, lino, _end);
        break;
      }
      case EX_SRC_TYPE_VTB_WIN_SCAN: {
        if (pDataInfo->pSrcUidList) {
          code = buildTableScanOperatorParamEx(&req.pOpParam, pDataInfo->pSrcUidList, pDataInfo->srcOpType, NULL, pDataInfo->tableSeq, &pDataInfo->window, false, DYN_TYPE_VSTB_WIN_SCAN);
          taosArrayDestroy(pDataInfo->pSrcUidList);
          pDataInfo->pSrcUidList = NULL;
          QUERY_CHECK_CODE(code, lino, _end);
        }
        break;
      }
      case EX_SRC_TYPE_VSTB_TAG_SCAN: {
        if (pDataInfo->pSrcUidList == NULL || taosArrayGetSize(pDataInfo->pSrcUidList) <= 0) {
          qDebug("%s skip VSTB_TAG_SCAN due to empty uid list", GET_TASKID(pTaskInfo));
          break;
        }
        code = buildTagScanOperatorParam(&req.pOpParam, pDataInfo->pSrcUidList, pDataInfo->srcOpType);
        taosArrayDestroy(pDataInfo->pSrcUidList);
        pDataInfo->pSrcUidList = NULL;
        QUERY_CHECK_CODE(code, lino, _end);
        break;
      }
      case EX_SRC_TYPE_VSTB_WIN_SCAN:
      case EX_SRC_TYPE_VSTB_INTERVAL_SCAN:
      case EX_SRC_TYPE_VSTB_TS_SCAN: {
        if (pDataInfo->batchOrgTbInfo) {
          int32_t srcOpType =
              (pDataInfo->type == EX_SRC_TYPE_VSTB_TS_SCAN)
                  ? QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN
                  : QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN;
          code = buildTableScanOperatorParamBatchInfo(
              &req.pOpParam, pDataInfo->groupid, pDataInfo->pSrcUidList, srcOpType,
              pDataInfo->batchOrgTbInfo, pDataInfo->tagList, pDataInfo->tableSeq, &pDataInfo->window,
              pDataInfo->isNewParam);
          clearVtbScanDataInfo(pDataInfo);
          QUERY_CHECK_CODE(code, lino, _end);
        }
        break;
      }
      case EX_SRC_TYPE_VSTB_PART_INTERVAL_SCAN: {
        if (pDataInfo->batchOrgTbInfo) {
          code = buildIntervalOperatorParam(&req.pOpParam, pDataInfo->groupid, pDataInfo->pSrcUidList,
                                            pDataInfo->batchOrgTbInfo, pDataInfo->tagList, pDataInfo->tableSeq,
                                            &pDataInfo->window, pDataInfo->isNewParam);
          clearVtbScanDataInfo(pDataInfo);
          QUERY_CHECK_CODE(code, lino, _end);
        }
        break;
      }
      case EX_SRC_TYPE_VSTB_AGG_SCAN: {
        if (pDataInfo->batchOrgTbInfo) {
          code = buildAggOperatorParam(&req.pOpParam, pDataInfo->groupid, pDataInfo->pSrcUidList,
                                       pDataInfo->batchOrgTbInfo, pDataInfo->tagList,
                                       pDataInfo->tableSeq, &pDataInfo->window, pDataInfo->isNewParam);
          clearVtbScanDataInfo(pDataInfo);
          QUERY_CHECK_CODE(code, lino, _end);
        }
        break;
      }
      case EX_SRC_TYPE_VSTB_SYS_SCAN: {
        req.dynTbname = pDataInfo->streamVtableRootLookup;
        if (pDataInfo->sysScanReqs) {
          code = buildSysTableScanOperatorParamForExchange(&req.pOpParam, pDataInfo->sysScanReqs);
          clearVtbScanDataInfo(pDataInfo);
          QUERY_CHECK_CODE(code, lino, _end);
        }
        break;
      }
      case EX_SRC_TYPE_STB_JOIN_SCAN:
      default: {
        if (pExchangeInfo->phase2Rescan) {
          // vtable two-pass phase-2 rescan: tell the remote origin TableScan to reuse its
          // reader (tsdReaderResetStatus, version-stable) and rescan from the beginning.
          STimeWindow zeroWin = {.skey = INT64_MAX, .ekey = INT64_MIN};
          code = buildTableScanOperatorParamEx(&req.pOpParam, NULL, QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN, NULL, false,
                                                &zeroWin, false, DYN_TYPE_TWO_PASS_RESCAN);
          QUERY_CHECK_CODE(code, lino, _end);
          pExchangeInfo->phase2Rescan = false;  // one-shot: only the first fetch after phase-2 restart carries it
          break;
        }
        if (pDataInfo->pSrcUidList) {
          code = buildTableScanOperatorParam(&req.pOpParam,
                                             pDataInfo->pSrcUidList,
                                             pDataInfo->srcOpType,
                                             pDataInfo->tableSeq);
          /* source uid list can be reused in vnode size, so only use once */
          taosArrayDestroy(pDataInfo->pSrcUidList);
          pDataInfo->pSrcUidList = NULL;
          QUERY_CHECK_CODE(code, lino, _end);
        }
        if (pExchangeInfo->notifyToSend) {
          if (NULL == req.pOpParam) {
            code = buildTableScanOperatorParamNotify(
                &req.pOpParam, pExchangeInfo->notifySrcOpType,
                pExchangeInfo->notifyGroupId,
                pExchangeInfo->notifyPhase,
                pExchangeInfo->notifyScanGroupId,
                pExchangeInfo->notifyTs);
            QUERY_CHECK_CODE(code, lino, _end);
          } else {
            /**
              Reusing the same param multiple times is not supported!
            */
            qError("%s, %s failed, reusing the same param multiple times is not supported",
                   GET_TASKID(pTaskInfo), __func__);
            pTaskInfo->code = TSDB_CODE_INVALID_PARA;
            code = TSDB_CODE_INVALID_PARA;
            /* _end releases pWrapper only, so the param built above is still unowned here */
            freeOperatorParam(req.pOpParam, OP_GET_PARAM);
            req.pOpParam = NULL;
            QUERY_CHECK_CODE(code, lino, _end);
          }
          pExchangeInfo->notifyToSend = false;
          qDebug("%s Exchange attached notify exchange:%p target:%s "
                 "outerEpoch:%" PRIu64 " phase:%d scanGroupId:%" PRIu64
                 " pending:0 source:%d remoteTask:0x%" PRIx64,
                 GET_TASKID(pTaskInfo), pExchangeInfo,
                 interpNotifyTargetOpName(pExchangeInfo->notifySrcOpType),
                 pExchangeInfo->notifyGroupId,
                 pExchangeInfo->notifyPhase,
                 pExchangeInfo->notifyScanGroupId, sourceIndex,
                 pSource->taskId);
        }
        break;
      }
    }

    bool dynamicShardFetch = isDynamicShardFetchSource(pDataInfo);
    bool broadcastFetch = pExchangeInfo->broadcastSources && !dynamicShardFetch;
    if (dynamicShardFetch ? (req.outputShardId < 0)
                          : (req.outputShardId != pSource->outputShardId || req.outputShardId < 0 ||
                             req.exchangeId != (broadcastFetch ? (uint64_t)pExchangeInfo->self
                                                               : pSource->exchangeId))) {
      qError("%s parallel fetch source changed while building request, source:%p, sourceIndex:%d, dataIndex:%d, "
             "requestShard:%d, requestExchange:%" PRIu64 ", sourceShard:%d, sourceExchange:%" PRIu64
             ", dynamic:%d",
             GET_TASKID(pTaskInfo), pSource, sourceIndex, pDataInfo->index, req.outputShardId, req.exchangeId,
             pSource->outputShardId, pSource->exchangeId, (int)dynamicShardFetch);
      code = TSDB_CODE_INVALID_MSG;
      goto _end;
    }

    int32_t msgSize = 0;
    void*   msg = NULL;
    if (pSource->fetchMsgType == TDMT_STREAM_FETCH && req.pStRtFuncInfo != NULL &&
        req.pStRtFuncInfo->isMultiGroupCalc &&
        (req.readerDimensionBatch || req.pStRtFuncInfo->pGroupReadInfos != NULL) && req.pOpParam == NULL &&
        (req.reset || pDataInfo->readerFetchId != 0)) {
      if (req.reset) pDataInfo->readerFetchId = (uint64_t)tGenIdPI64();
      req.readerFetchId = pDataInfo->readerFetchId;
      SStreamRuntimeInfo* pRuntime = pTaskInfo->pStreamRuntimeInfo;
      if (req.reset && pRuntime != NULL && pRuntime->pPreparedFetchContext != NULL &&
          (req.readerDimensionBatch || req.pStRtFuncInfo == &pRuntime->funcInfo)) {
        const SStreamFetchContextSelection* pSelection = NULL;
        if (req.readerDimensionBatch) {
          if (pRuntime->fetchInfo.active && pRuntime->fetchInfo.readerDimensionBatch &&
              pRuntime->fetchInfo.pContextSelection != NULL) {
            pSelection = pRuntime->fetchInfo.pContextSelection;
            code = tStreamFetchSelectionBelongsToPrepared(pRuntime->pPreparedFetchContext, pSelection)
                       ? TSDB_CODE_SUCCESS
                       : TSDB_CODE_INVALID_PARA;
          } else {
            code = tSelectStreamFetchContextForDimensionBatch(pRuntime->pPreparedFetchContext, &pRuntime->funcInfo,
                                                              &pSelection);
          }
        } else {
          code = tSelectStreamFetchContextForNode(pRuntime->pPreparedFetchContext, &pRuntime->funcInfo, req.header.vgId,
                                                  &pSelection);
        }
        if (code == TSDB_CODE_SUCCESS) {
          // The dimension request owns the full batch; the active Broadcast view is only a copy of it.
          if (req.readerDimensionBatch) req.pStRtFuncInfo = &pRuntime->funcInfo;
          code = tBuildStreamPreparedFetchReq(&req, &pRuntime->funcInfo, pSelection, &msg, &msgSize);
        }
      } else {
        code = tBuildStreamReaderFetchReq(&req, &msg, &msgSize);
      }
      if (code != TSDB_CODE_SUCCESS) {
        pTaskInfo->code = code;
        qError("%s failed to build stream reader fetch msg, sourceIndex:%d, msgSize:%d, code:%s", GET_TASKID(pTaskInfo),
               sourceIndex, msgSize, tstrerror(code));
        pDataInfo->status = EX_SOURCE_DATA_NOT_READY;
        taosMemoryFree(pWrapper);
        freeOperatorParam(req.pOpParam, OP_GET_PARAM);
        return code;
      }
    } else if (pSource->fetchMsgType == TDMT_STREAM_FETCH && req.reset && req.pOpParam == NULL &&
               pTaskInfo->pStreamRuntimeInfo != NULL && pTaskInfo->pStreamRuntimeInfo->fetchInfo.active &&
               pTaskInfo->pStreamRuntimeInfo->pPreparedFetchContext != NULL &&
               pTaskInfo->pStreamRuntimeInfo->fetchInfo.pContextSelection != NULL &&
               req.pStRtFuncInfo == &pTaskInfo->pStreamRuntimeInfo->fetchInfo.funcInfo &&
               !req.pStRtFuncInfo->isMultiGroupCalc) {
      SStreamRuntimeInfo*      pRuntime = pTaskInfo->pStreamRuntimeInfo;
      code =
          tStreamFetchSelectionBelongsToPrepared(pRuntime->pPreparedFetchContext, pRuntime->fetchInfo.pContextSelection)
              ? TSDB_CODE_SUCCESS
              : TSDB_CODE_INVALID_PARA;
      if (code == TSDB_CODE_SUCCESS) {
        code = tBuildStreamPreparedFetchReq(&req, &pRuntime->funcInfo, pRuntime->fetchInfo.pContextSelection, &msg,
                                            &msgSize);
      }
      if (code != TSDB_CODE_SUCCESS) {
        pTaskInfo->code = code;
        qError("%s failed to build stream prepared fetch msg, sourceIndex:%d, msgSize:%d, code:%s", GET_TASKID(pTaskInfo),
               sourceIndex, msgSize, tstrerror(code));
        pDataInfo->status = EX_SOURCE_DATA_NOT_READY;
        taosMemoryFree(pWrapper);
        freeOperatorParam(req.pOpParam, OP_GET_PARAM);
        return code;
      }
    } else if (streamCanForwardRunnerContext(pTaskInfo->pStreamRuntimeInfo, req.pStRtFuncInfo, pSource->fetchMsgType,
                                             req.reset)) {
      code = tBuildStreamRunnerFetchReq(&req, pTaskInfo->pStreamRuntimeInfo->pContextFrames, &msg, &msgSize);
      if (code != TSDB_CODE_SUCCESS) {
        pTaskInfo->code = code;
        qError("%s failed to build stream runner fetch msg, sourceIndex:%d, msgSize:%d, code:%s", GET_TASKID(pTaskInfo),
               sourceIndex, msgSize, tstrerror(code));
        pDataInfo->status = EX_SOURCE_DATA_NOT_READY;
        taosMemoryFree(pWrapper);
        freeOperatorParam(req.pOpParam, OP_GET_PARAM);
        return code;
      }
    } else {
      const bool projectVtableWindow = pExchangeInfo->projectVtableFetchWindow && isVstbScan(pDataInfo);
      if (timeAlignBatchFetch) {
        code = streamTimeAlignBatchBuildFetchView(req.pStRtFuncInfo, &pTaskInfo->timeAlignBatchEnvelope, &pBatchParams,
                                                  &batchRt);
        if (code != TSDB_CODE_SUCCESS) {
          pTaskInfo->code = code;
          pDataInfo->status = EX_SOURCE_DATA_NOT_READY;
          taosMemoryFree(pWrapper);
          freeOperatorParam(req.pOpParam, OP_GET_PARAM);
          return code;
        }
        req.pStRtFuncInfo = &batchRt;
      }
      msgSize = serializeStreamFetchReq(NULL, 0, &req, pSource->fetchMsgType, needStreamRtInfo, needStreamGrpInfo,
                                        projectVtableWindow);
      if (msgSize < 0) {
        pTaskInfo->code = msgSize;
        qError("%s failed to measure fetch msg size, sourceIndex:%d, msgSize:%d, code:%s", GET_TASKID(pTaskInfo),
               sourceIndex, msgSize, tstrerror(msgSize));
        pDataInfo->status = EX_SOURCE_DATA_NOT_READY;
        taosMemoryFree(pWrapper);
        freeOperatorParam(req.pOpParam, OP_GET_PARAM);
        streamTimeAlignBatchFreeFetchView(pBatchParams);
        return pTaskInfo->code;
      }

      msg = taosMemoryCalloc(1, msgSize);
      if (NULL == msg) {
        pTaskInfo->code = terrno;
        qError("%s failed to alloc fetch msg, sourceIndex:%d, msgSize:%d, code:%s", GET_TASKID(pTaskInfo), sourceIndex,
               msgSize, tstrerror(terrno));
        pDataInfo->status = EX_SOURCE_DATA_NOT_READY;
        taosMemoryFree(pWrapper);
        freeOperatorParam(req.pOpParam, OP_GET_PARAM);
        streamTimeAlignBatchFreeFetchView(pBatchParams);
        return pTaskInfo->code;
      }

      msgSize = serializeStreamFetchReq(msg, msgSize, &req, pSource->fetchMsgType, needStreamRtInfo, needStreamGrpInfo,
                                        projectVtableWindow);
      if (msgSize < 0) {
        pTaskInfo->code = msgSize;
        qError("%s failed to serialize fetch msg, sourceIndex:%d, msgSize:%d, code:%s", GET_TASKID(pTaskInfo),
               sourceIndex, msgSize, tstrerror(msgSize));
        pDataInfo->status = EX_SOURCE_DATA_NOT_READY;
        taosMemoryFree(pWrapper);
        taosMemoryFree(msg);
        freeOperatorParam(req.pOpParam, OP_GET_PARAM);
        streamTimeAlignBatchFreeFetchView(pBatchParams);
        return pTaskInfo->code;
      }
    }

    freeOperatorParam(req.pOpParam, OP_GET_PARAM);
    streamTimeAlignBatchFreeFetchView(pBatchParams);

    qDebug("%s build fetch msg and send to vgId:%d, ep:%s, clientId:0x%" PRIx64 " taskId:0x%" PRIx64
           ", seqId:%" PRId64 ", execId:%d, outputShard:%d exchange:%" PRIu64 ", %p, %d/%" PRIzu,
           GET_TASKID(pTaskInfo), pSource->addr.nodeId, pSource->addr.epSet.eps[0].fqdn, pSource->clientId,
           pSource->taskId, pExchangeInfo->seqId, pSource->execId, req.outputShardId, req.exchangeId,
           pExchangeInfo, sourceIndex, totalSources);

    // send the fetch remote task result reques
    SMsgSendInfo* pMsgSendInfo = taosMemoryCalloc(1, sizeof(SMsgSendInfo));
    if (NULL == pMsgSendInfo) {
      // _end releases pWrapper, puts the source back and reports the code, which is the
      // memory-pool rejection in the low-memory case this path is about.
      taosMemoryFreeClear(msg);
      code = terrno ? terrno : TSDB_CODE_OUT_OF_MEMORY;
      pTaskInfo->code = code;
      QUERY_CHECK_CODE(code, lino, _end);
    }

    pMsgSendInfo->param = pWrapper;
    pMsgSendInfo->paramFreeFp = freeFetchContext;
    pMsgSendInfo->msgInfo.pData = msg;
    pMsgSendInfo->msgInfo.len = msgSize;
    pMsgSendInfo->msgType = pSource->fetchMsgType;
    pMsgSendInfo->fp = loadRemoteDataCallback;
    pMsgSendInfo->requestId = pTaskInfo->id.queryId;

#if defined(BUILD_TEST)
    pWrapper->testRoot = pTaskInfo->pSubplan != NULL &&
                         pTaskInfo->pSubplan->level == 0;
#endif
    if (pExchangeInfo->traceLifecycle) {
      pWrapper->traceLifecycle = true;
      pWrapper->queryId = pExchangeInfo->lifecycleQueryId;
      pWrapper->taskId = pExchangeInfo->lifecycleTaskId;
      pWrapper->blockId = pExchangeInfo->lifecycleBlockId;
      pWrapper->fetchId =
          atomic_add_fetch_64(&pExchangeInfo->lifecycleFetchId, 1);
      qDebug("QID:0x%" PRIx64 ", TID:0x%" PRIx64
             " fetch context registered, exchangeId:%" PRId64
             ", blockId:%" PRId64 ", fetchId:%" PRId64
             ", sourceIndex:%d, seqId:%" PRId64,
             pWrapper->queryId, pWrapper->taskId, pWrapper->exchangeId,
             pWrapper->blockId, pWrapper->fetchId, sourceIndex,
             pWrapper->seqId);
    }

    void* poolHandle = NULL;
    pDataInfo->startTime = taosGetTimestampUs();
    // Send API owns one reference, including synchronous failure cleanup. Keep our
    // reference until the response handle is published to the exchange slot.
    atomic_add_fetch_32(&pWrapper->refCount, 1);
    if (pExchangeInfo->streamFetchActive) {
      code = sendStreamFetchRequest(pExchangeInfo, pSource, pDataInfo, pMsgSendInfo, sourceIndex);
      releaseFetchContextRef(pWrapper);
      pWrapper = NULL;
      if (code == TSDB_CODE_SUCCESS && req.reset) streamTimeAlignRecordReset(pExchangeInfo, pDataInfo);
      QUERY_CHECK_CODE(code, lino, _end);
      return TSDB_CODE_SUCCESS;
    }
    code = asyncSendMsgToServer(pExchangeInfo->pTransporter, &pSource->addr.epSet, &pWrapper->connId, pMsgSendInfo);
    if (code == TSDB_CODE_SUCCESS) {
      taosWLockLatch(&pExchangeInfo->streamFetchLock);
      int64_t connId = pWrapper->connId;
      if (connId > 0 && pExchangeInfo->pFetchRpcHandles != NULL && sourceIndex >= 0 &&
          sourceIndex < (int32_t)taosArrayGetSize(pExchangeInfo->pFetchRpcHandles)) {
        int64_t* pRpcHandle = taosArrayGet(pExchangeInfo->pFetchRpcHandles, sourceIndex);
        if (pRpcHandle != NULL) *pRpcHandle = connId;
      }
      taosWUnLockLatch(&pExchangeInfo->streamFetchLock);
      if (req.reset) streamTimeAlignRecordReset(pExchangeInfo, pDataInfo);
    }
    releaseFetchContextRef(pWrapper);
    pWrapper = NULL;
    QUERY_CHECK_CODE(code, lino, _end);
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    if (pWrapper) {
      releaseFetchContextRef(pWrapper);
    }
    // Teardown consistency only: no request is in flight once this function reports a
    // failure, so the source must not be left claiming one. Callers must not read this as
    // "safe to retry" -- the one-shot state of this fetch (uid list, vtb scan info, notify
    // and reader flags) was consumed before the send, so a retry would go out degraded.
    // The compare-and-exchange keeps a response already published by loadRemoteDataCallback
    // through the local-exec path untouched, and makes the guard atomic against it.
    if (pDataInfo != NULL) {
      (void)atomic_val_compare_exchange_32((int32_t volatile*)&pDataInfo->status, EX_SOURCE_DATA_STARTED,
                                           EX_SOURCE_DATA_NOT_READY);
      if (pSource != NULL && pSource->cqMode == CQ_QUERY_MODE_DISPATCH) {
        pDataInfo->cqFetchInFlight = false;
        pDataInfo->cqResponseAccepted = false;
      }
    }
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

/**
  @brief record the data loading metrics of the exchange operator, including
  the number of rows, the data length, and the elapsed time of current load operation.
*/
void updateLoadRemoteInfo(SLoadRemoteDataInfo* pInfo, int64_t numOfRows,
                          int32_t dataLen, int64_t startTs, SOperatorInfo* pOperator) {
  pInfo->totalRows += numOfRows;
  pInfo->totalSize += dataLen;
  pInfo->totalElapsed += (taosGetTimestampUs() - startTs);
}

int32_t extractDataBlockFromFetchRsp(SSDataBlock* pRes, char* pData, size_t dataLen, SArray* pColList,
                                     char** pNextStart, bool isVstbScan) {
  int32_t      code = TSDB_CODE_SUCCESS;
  int32_t      lino = 0;
  SSDataBlock* pBlock = NULL;
  if (isVstbScan) {
    blockDataCleanup(pRes);
    code = blockDecodeInternalBounded(pRes, pData, dataLen, (const char**)pNextStart);
    QUERY_CHECK_CODE(code, lino, _end);
    QUERY_CHECK_CONDITION(*pNextStart == pData + dataLen, code, lino, _end, TSDB_CODE_INVALID_MSG);
  } else if (pColList == NULL) {  // data from other sources
    blockDataCleanup(pRes);
    code = blockDecodeInternalBounded(pRes, pData, dataLen, (const char**)pNextStart);
    QUERY_CHECK_CODE(code, lino, _end);
    QUERY_CHECK_CONDITION(*pNextStart == pData + dataLen, code, lino, _end, TSDB_CODE_INVALID_MSG);
  } else {  // extract data according to pColList
    char* pStart = pData;
    if (dataLen < sizeof(int32_t)) return TSDB_CODE_INVALID_MSG;
    int32_t numOfCols = 0;
    memcpy(&numOfCols, pStart, sizeof(numOfCols));
    numOfCols = ntohl(numOfCols);
    pStart += sizeof(int32_t);
    if (numOfCols <= 0 || (size_t)numOfCols > (dataLen - sizeof(int32_t)) / sizeof(SSysTableSchema)) {
      return TSDB_CODE_INVALID_MSG;
    }

    // todo refactor:extract method
    SSysTableSchema* pSchema = (SSysTableSchema*)pStart;
    for (int32_t i = 0; i < numOfCols; ++i) {
      SSysTableSchema* p = (SSysTableSchema*)pStart;

      p->colId = htons(p->colId);
      p->bytes = htonl(p->bytes);
      if (IS_INVALID_TYPE(p->type) || p->bytes <= 0) {
        code = TSDB_CODE_INVALID_MSG;
        goto _end;
      }
      pStart += sizeof(SSysTableSchema);
    }

    pBlock = NULL;
    code = createDataBlock(&pBlock);
    QUERY_CHECK_CODE(code, lino, _end);

    for (int32_t i = 0; i < numOfCols; ++i) {
      SColumnInfoData idata = createColumnInfoData(pSchema[i].type, pSchema[i].bytes, pSchema[i].colId);
      code = blockDataAppendColInfo(pBlock, &idata);
      QUERY_CHECK_CODE(code, lino, _end);
    }

    size_t blockLen = dataLen - (size_t)(pStart - pData);
    const char* pDecodedEnd = NULL;
    code = blockDecodeBounded(pBlock, pStart, blockLen, &pDecodedEnd);
    QUERY_CHECK_CODE(code, lino, _end);
    QUERY_CHECK_CONDITION(pDecodedEnd == pStart + blockLen, code, lino, _end, TSDB_CODE_INVALID_MSG);
    *pNextStart = (char*)pDecodedEnd;

    code = blockDataEnsureCapacity(pRes, pBlock->info.rows);
    QUERY_CHECK_CODE(code, lino, _end);

    // data from mnode
    pRes->info.dataLoad = 1;
    pRes->info.rows = pBlock->info.rows;
    pRes->info.scanFlag = pBlock->info.scanFlag;
    pRes->info.scanPhase = pBlock->info.scanPhase;
    pRes->info.id.groupId = pBlock->info.id.groupId;
    pRes->info.id.baseGId = pBlock->info.id.baseGId;
    code = relocateColumnData(pRes, pColList, pBlock->pDataBlock, false);
    QUERY_CHECK_CODE(code, lino, _end);

    blockDataDestroy(pBlock);
    pBlock = NULL;
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    blockDataDestroy(pBlock);
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

void setAllSourcesCompleted(SOperatorInfo* pOperator) {
  SExchangeInfo* pExchangeInfo = pOperator->info;
  SExecTaskInfo* pTaskInfo = pOperator->pTaskInfo;

  SLoadRemoteDataInfo* pLoadInfo = &pExchangeInfo->loadInfo;
  size_t               totalSources = taosArrayGetSize(pExchangeInfo->pSources);
  qDebug("%s all %" PRIzu " sources are exhausted, total rows: %" PRIu64 ", %.2f Kb, elapsed:%.2f ms",
         GET_TASKID(pTaskInfo), totalSources, pLoadInfo->totalRows, pLoadInfo->totalSize / 1024.0,
         pLoadInfo->totalElapsed / 1000.0);

  setOperatorCompleted(pOperator);
}

int32_t getCompletedSources(const SArray* pArray, int32_t* pRes) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  size_t  total = taosArrayGetSize(pArray);

  int32_t completed = 0;
  for (int32_t k = 0; k < total; ++k) {
    SSourceDataInfo* p = taosArrayGet(pArray, k);
    QUERY_CHECK_NULL(p, code, lino, _end, terrno);
    if (p->status == EX_SOURCE_DATA_EXHAUSTED) {
      qDebug("source %d is completed, info:%p %p", k, pArray, p);
      completed += 1;
    }
  }

  *pRes = completed;
_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

int32_t prepareConcurrentlyLoad(SOperatorInfo* pOperator) {
  SExchangeInfo* pExchangeInfo = pOperator->info;
  SExecTaskInfo* pTaskInfo = pOperator->pTaskInfo;

  size_t  totalSources = taosArrayGetSize(pExchangeInfo->pSourceDataInfo);
  int64_t startTs = taosGetTimestampUs();

  // Asynchronously send all fetch requests to all sources.
  for (int32_t i = 0; i < totalSources; ++i) {
    SDownstreamSourceNode* pSource = taosArrayGet(pExchangeInfo->pSources, i);
    int32_t code = isLocalBlockExchangeSource(pSource)
                       ? sendLocalBlockFetchDataRequest(pOperator, i)
                       : doSendFetchDataRequest(pExchangeInfo, pTaskInfo, i);
    if (code != TSDB_CODE_SUCCESS) {
      pTaskInfo->code = code;
      return code;
    }
  }

  int64_t endTs = taosGetTimestampUs();
  qDebug("%s send all fetch requests to %" PRIzu " sources completed, elapsed:%.2fms", GET_TASKID(pTaskInfo),
         totalSources, (endTs - startTs) / 1000.0);

  pOperator->status = OP_RES_TO_RETURN;
  if (isTaskKilled(pTaskInfo)) {
    T_LONG_JMP(pTaskInfo->env, pTaskInfo->code);
  }

  return TSDB_CODE_SUCCESS;
}

/**
  @brief store STEP DONE notification info
*/
int32_t storeExchangeNotifyInfo(SOperatorInfo* pOperator) {
  SExchangeInfo*  pExchangeInfo = pOperator->info;
  SExecTaskInfo*  pTaskInfo = pOperator->pTaskInfo;
  SOperatorParam* pGetParam = pOperator->pOperatorGetParam;

  if (pGetParam == NULL ||
      pGetParam->opType != QUERY_NODE_PHYSICAL_PLAN_EXCHANGE ||
      pGetParam->value == NULL ||
      pOperator->pPhyNode == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  SExchangeOperatorParam* pParam = (SExchangeOperatorParam*)pGetParam->value;
  if (pParam->multiParams) {
    qWarn("%s, %s found multi params are not supported for notify msg",
           GET_TASKID(pTaskInfo), __func__);
    return TSDB_CODE_INVALID_PARA;
  }

  SExchangeOperatorBasicParam* pBasic = &pParam->basic;
  if (pBasic->paramType != NOTIFY_TYPE_EXCHANGE_PARAM ||
      (pBasic->srcOpType != QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN &&
       pBasic->srcOpType !=
           QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN) ||
      pBasic->notifyPhase < SCAN_PHASE_MAIN ||
      pBasic->notifyPhase > SCAN_PHASE_PREV) {
    qWarn("%s, %s found invalid exchange notify param, type:%d "
          "srcOpType:%d phase:%d",
          GET_TASKID(pTaskInfo), __func__, pBasic->paramType,
          pBasic->srcOpType, pBasic->notifyPhase);
    return TSDB_CODE_INVALID_PARA;
  }

  SExchangePhysiNode* pExchangeNode =
      (SExchangePhysiNode*)pOperator->pPhyNode;
  if (pBasic->srcOpType ==
          QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN &&
      (!pExchangeNode->singleSrc ||
       taosArrayGetSize(pExchangeInfo->pSources) != 1)) {
    qWarn("%s, %s requires one exchange source, singleSrc:%d sources:%d",
          GET_TASKID(pTaskInfo), __func__, pExchangeNode->singleSrc,
          (int32_t)taosArrayGetSize(pExchangeInfo->pSources));
    return TSDB_CODE_INVALID_PARA;
  }

  if (pBasic->srcOpType == QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN) {
    if (NULL == pExchangeInfo->pSourceDataInfo) {
      qWarn("%s, %s missing exchange source state", GET_TASKID(pTaskInfo),
            __func__);
      return TSDB_CODE_INVALID_PARA;
    }

    if (taosArrayGetSize(pExchangeInfo->pSourceDataInfo) != 1) {
      qWarn("%s, %s requires one exchange source state, states:%d",
            GET_TASKID(pTaskInfo), __func__,
            (int32_t)taosArrayGetSize(pExchangeInfo->pSourceDataInfo));
      return TSDB_CODE_INVALID_PARA;
    }

    SSourceDataInfo* pSourceData = taosArrayGet(pExchangeInfo->pSourceDataInfo, 0);
    if (NULL == pSourceData) {
      qWarn("%s, %s missing exchange source state", GET_TASKID(pTaskInfo),
            __func__);
      return TSDB_CODE_INVALID_PARA;
    }

    if (pExchangeInfo->notifyToSend) {
      if (pSourceData->status == EX_SOURCE_DATA_EXHAUSTED) {
        qDebug("%s Exchange skipped notify exchange:%p target:%s "
               "outerEpoch:%" PRIu64 " phase:%d scanGroupId:%" PRIu64
               " source:0 completed-pending",
               GET_TASKID(pTaskInfo), pExchangeInfo,
               interpNotifyTargetOpName(pExchangeInfo->notifySrcOpType),
               pExchangeInfo->notifyGroupId,
               pExchangeInfo->notifyPhase,
               pExchangeInfo->notifyScanGroupId);
        pExchangeInfo->notifyToSend = false;
      } else {
        qDebug("%s Exchange skipped notify exchange:%p target:%s "
               "outerEpoch:%" PRIu64 " phase:%d scanGroupId:%" PRIu64
               " source:0 superseded",
               GET_TASKID(pTaskInfo), pExchangeInfo,
               interpNotifyTargetOpName(pExchangeInfo->notifySrcOpType),
               pExchangeInfo->notifyGroupId,
               pExchangeInfo->notifyPhase,
               pExchangeInfo->notifyScanGroupId);
      }
    }

    if (pSourceData->status == EX_SOURCE_DATA_EXHAUSTED ||
        (pBasic->groupid != 0 && pSourceData->lastBlockEpoch > pBasic->groupid)) {
      qDebug("%s Exchange skipped notify exchange:%p target:%s "
             "outerEpoch:%" PRIu64 " phase:%d scanGroupId:%" PRIu64
             " source:0 completed",
             GET_TASKID(pTaskInfo), pExchangeInfo,
             interpNotifyTargetOpName(pBasic->srcOpType), pBasic->groupid,
             pBasic->notifyPhase, pBasic->notifyScanGroupId);
      return TSDB_CODE_SUCCESS;
    }
  }

  pExchangeInfo->notifyToSend = true;
  pExchangeInfo->notifySrcOpType = pBasic->srcOpType;
  pExchangeInfo->notifyGroupId = pBasic->groupid;
  pExchangeInfo->notifyPhase = pBasic->notifyPhase;
  pExchangeInfo->notifyScanGroupId = pBasic->notifyScanGroupId;
  pExchangeInfo->notifyTs = pBasic->notifyTs;
  qDebug("%s Exchange stored notify exchange:%p target:%s "
         "outerEpoch:%" PRIu64 " phase:%d scanGroupId:%" PRIu64
         " pending:1",
         GET_TASKID(pTaskInfo), pExchangeInfo,
         interpNotifyTargetOpName(pExchangeInfo->notifySrcOpType),
         pExchangeInfo->notifyGroupId,
         pExchangeInfo->notifyPhase,
         pExchangeInfo->notifyScanGroupId);
  return TSDB_CODE_SUCCESS;
}

static int32_t decodeStrictMultiGroupBatch(SOperatorInfo* pOperator, SSourceDataInfo* pSource, int32_t sourceIndex,
                                           EExchangeFetchResultType* pResultType, bool* pOutputQueued) {
  int32_t                   code = TSDB_CODE_SUCCESS, lino = 0;
  SExchangeInfo*            pInfo = pOperator->info;
  SRetrieveTableRsp*        pRsp = pSource->pRsp;
  SStreamRunnerFetchBatch   batch = {0};
  SExchangeMultiGroupResult result = {0};
  uint64_t                  expectedGid = 0;
  int32_t                   groupCount = 0;

  if (pSource->currentEogSeen || pSource->status == EX_SOURCE_DATA_EXHAUSTED || pRsp->completed != 0 ||
      pRsp->compressed != 0 || pRsp->payloadLen <= 0 || pRsp->compLen != pRsp->payloadLen ||
      pRsp->payloadLen != pSource->rspLen - (int32_t)sizeof(*pRsp)) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  TAOS_CHECK_EXIT(tDeserializeSStreamRunnerFetchBatch(pRsp->data, pRsp->payloadLen, &batch));
  TAOS_CHECK_EXIT(getStrictCanonicalGroup(pOperator, pInfo, &expectedGid, &groupCount));
  const SArray* pOrder = GET_STM_RTINFO(pOperator->pTaskInfo)->pGroupCalcOrder;
  int32_t       eogCount = taosArrayGetSize(batch.pEogGids);
  if (eogCount > groupCount - pInfo->nextGroupIdx) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  for (int32_t i = 0; i < eogCount; ++i) {
    if (*(uint64_t*)taosArrayGet(batch.pEogGids, i) != *(uint64_t*)taosArrayGet(pOrder, pInfo->nextGroupIdx + i)) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
  }

  if (batch.pBlock != NULL) {
    if (batch.dataFrame.baseGId != expectedGid || batch.pBlock->info.id.groupId != expectedGid ||
        pRsp->numOfRows != batch.pBlock->info.rows || pRsp->numOfBlocks != 1 ||
        pRsp->numOfCols != taosArrayGetSize(batch.pBlock->pDataBlock)) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    TAOS_CHECK_EXIT(adoptReaderBlockDescriptor(batch.pBlock, pInfo->pDummyBlock));
    result.type = STREAM_RUNNER_FETCH_DATA;
    result.baseGId = expectedGid;
    result.pBlock = batch.pBlock;
    batch.pBlock = NULL;
    result.pLineage = batch.dataFrame.pLineage;
    batch.dataFrame.pLineage = NULL;
    *pResultType = EXCHANGE_FETCH_RESULT_DATA;
    TAOS_CHECK_EXIT(
        acceptStrictMultiGroupFetchResult(pOperator, pInfo, sourceIndex, *pResultType, &result, pOutputQueued));
  } else {
    if (pRsp->numOfRows != 0 || pRsp->numOfCols != 0 || pRsp->numOfBlocks != 0) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    *pResultType = EXCHANGE_FETCH_RESULT_EOG;
  }
  // DATA is now queued. Its trailing EOGs are applied only by a later load, after DATA is returned.
  pSource->pRunnerEogs = batch.pEogGids;
  batch.pEogGids = NULL;
  pSource->runnerEogIdx = 0;

_exit:
  destroyExchangeMultiGroupResult(&result);
  tDestroySStreamRunnerFetchBatch(&batch);
  return code;
}

static int32_t decodeStrictMultiGroupFetchResponse(SOperatorInfo* pOperator, SExchangeInfo* pExchangeInfo,
                                                       SSourceDataInfo* pDataInfo, int32_t sourceIndex,
                                                       EExchangeFetchResultType* pResultType, bool* pOutputQueued) {
  int32_t                   code = TSDB_CODE_SUCCESS;
  SRetrieveTableRsp*        pRsp = pDataInfo->pRsp;
  SStreamRunnerFetchFrame   frame = {0};
  SExchangeMultiGroupResult result = {0};
  *pResultType = EXCHANGE_FETCH_RESULT_NONE;
  *pOutputQueued = false;

  bool strictGate = isStrictMultiGroupRunnerSource(pOperator, sourceIndex);
  bool strictType = pRsp != NULL && isStrictRunnerFetchType(pRsp->streamBlockType);
  if (!strictGate)
    return pRsp != NULL && hasRunnerFetchFrame(pRsp->streamBlockType) ? TSDB_CODE_INVALID_MSG : TSDB_CODE_SUCCESS;
  if (pRsp == NULL || pDataInfo->rspLen < (int32_t)sizeof(SRetrieveTableRsp) || pDataInfo->pRunnerEogs != NULL) {
    code = TSDB_CODE_INVALID_MSG;
    goto _exit;
  }

  if (pRsp->streamBlockType == STREAM_RUNNER_FETCH_BATCH) {
    code = decodeStrictMultiGroupBatch(pOperator, pDataInfo, sourceIndex, pResultType, pOutputQueued);
    goto _exit;
  }

  if (pRsp->streamBlockType == STREAM_RUNNER_FETCH_LEGACY) {
    if (pRsp->completed != 1 || pRsp->numOfRows != 0 || pRsp->numOfBlocks != 0 || pRsp->numOfCols != 0 ||
        pRsp->payloadLen != 0 || pRsp->compLen != 0 ||
        pDataInfo->rspLen != (int32_t)sizeof(SRetrieveTableRsp) + INT_BYTES * 2) {
      code = TSDB_CODE_INVALID_MSG;
      goto _exit;
    }
    int32_t compSize = 0;
    int32_t rawSize = 0;
    memcpy(&compSize, pRsp->data, INT_BYTES);
    memcpy(&rawSize, pRsp->data + INT_BYTES, INT_BYTES);
    if (compSize != 0 || rawSize != 0) {
      code = TSDB_CODE_INVALID_MSG;
      goto _exit;
    }
    *pResultType = EXCHANGE_FETCH_RESULT_EOF;
    code = acceptStrictMultiGroupFetchResult(pOperator, pExchangeInfo, sourceIndex, *pResultType, NULL, pOutputQueued);
    goto _exit;
  }
  if (!strictType || pRsp->completed != 0 || pRsp->compressed != 0 || pRsp->payloadLen < INT_BYTES * 2 ||
      pRsp->compLen != pRsp->payloadLen || pRsp->payloadLen > pDataInfo->rspLen - (int32_t)sizeof(SRetrieveTableRsp) ||
      pDataInfo->rspLen != (int32_t)sizeof(SRetrieveTableRsp) + pRsp->payloadLen) {
    code = TSDB_CODE_INVALID_MSG;
    goto _exit;
  }

  int32_t blockSize = 0;
  int32_t rawSize = 0;
  memcpy(&blockSize, pRsp->data, INT_BYTES);
  memcpy(&rawSize, pRsp->data + INT_BYTES, INT_BYTES);
  if (blockSize < 0 || rawSize < 0 || blockSize != rawSize || blockSize > pRsp->payloadLen - INT_BYTES * 2) {
    code = TSDB_CODE_INVALID_MSG;
    goto _exit;
  }

  const int32_t frameOffset = INT_BYTES * 2 + blockSize;
  const int32_t frameLen = pRsp->payloadLen - frameOffset;
  if (frameLen <= 0) {
    code = TSDB_CODE_INVALID_MSG;
    goto _exit;
  }
  code = tDeserializeSStreamRunnerFetchFrame(pRsp->data + frameOffset, frameLen, &frame);
  if (code != TSDB_CODE_SUCCESS) goto _exit;
  if ((int8_t)frame.type != pRsp->streamBlockType) {
    code = TSDB_CODE_INVALID_MSG;
    goto _exit;
  }

  result.type = frame.type;
  result.baseGId = frame.baseGId;
  if (frame.type == STREAM_RUNNER_FETCH_DATA) {
    if (pRsp->numOfRows <= 0 || pRsp->numOfBlocks != 1 || blockSize == 0 || pRsp->numOfCols <= 0 ||
        pRsp->numOfCols > INT32_MAX) {
      code = TSDB_CODE_INVALID_MSG;
      goto _exit;
    }
    code = acquireExchangeResultBlock(pExchangeInfo, &result.pBlock);
    if (code != TSDB_CODE_SUCCESS) goto _exit;

    blockDataCleanup(result.pBlock);
    const char* pDecodedEnd = NULL;
    code = blockDecodeInternalBounded(result.pBlock, pRsp->data + INT_BYTES * 2, (size_t)blockSize, &pDecodedEnd);
    if (code != TSDB_CODE_SUCCESS) goto _exit;
    if (pDecodedEnd != pRsp->data + frameOffset || result.pBlock->info.rows != pRsp->numOfRows ||
        taosArrayGetSize(result.pBlock->pDataBlock) != pRsp->numOfCols ||
        result.pBlock->info.id.baseGId != frame.baseGId || result.pBlock->info.id.groupId != frame.baseGId) {
      code = TSDB_CODE_INVALID_MSG;
      goto _exit;
    }
    code = tValidateSStreamRunnerFetchFrame(&frame, result.pBlock->info.rows);
    if (code != TSDB_CODE_SUCCESS) goto _exit;
    result.pLineage = frame.pLineage;
    frame.pLineage = NULL;
    *pResultType = EXCHANGE_FETCH_RESULT_DATA;
  } else if (frame.type == STREAM_RUNNER_FETCH_EOG) {
    if (pRsp->numOfRows != 0 || pRsp->numOfBlocks != 0 || pRsp->numOfCols != 0 || blockSize != 0) {
      code = TSDB_CODE_INVALID_MSG;
      goto _exit;
    }
    code = tValidateSStreamRunnerFetchFrame(&frame, 0);
    if (code != TSDB_CODE_SUCCESS) goto _exit;
    *pResultType = EXCHANGE_FETCH_RESULT_EOG;
  } else {
    code = TSDB_CODE_INVALID_MSG;
    goto _exit;
  }

  code = acceptStrictMultiGroupFetchResult(pOperator, pExchangeInfo, sourceIndex, *pResultType, &result, pOutputQueued);

_exit:
  if (code == TSDB_CODE_SUCCESS && *pResultType == EXCHANGE_FETCH_RESULT_DATA &&
      pOperator->pTaskInfo->pStreamRuntimeInfo->inputStatsFp != NULL) {
    pOperator->pTaskInfo->pStreamRuntimeInfo->inputStatsFp(pOperator->pTaskInfo->pStreamRuntimeInfo->pInputStatsParam,
                                                           pRsp->numOfRows, 1);
  }

  tDestroySStreamRunnerFetchFrame(&frame);
  destroyExchangeMultiGroupResult(&result);
  if (code != TSDB_CODE_SUCCESS) {
    clearExchangeResultState(pOperator, pExchangeInfo);
    resetStrictMultiGroupBarrier(pExchangeInfo);
    *pResultType = EXCHANGE_FETCH_RESULT_NONE;
    *pOutputQueued = false;
  }
  return code;
}

int32_t doExtractResultBlocks(SExchangeInfo* pExchangeInfo, SSourceDataInfo* pDataInfo,
                              SStreamRuntimeInfo* pStreamRuntimeInfo) {
  int32_t            code = TSDB_CODE_SUCCESS;
  int32_t            lino = 0;
  SRetrieveTableRsp* pRetrieveRsp = pDataInfo->pRsp;
  SSDataBlock*       pb = NULL;

  if (pDataInfo->pLocalBlocks != NULL && taosArrayGetSize(pDataInfo->pLocalBlocks) > 0) {
    // The exchange now holds every block of the batch and releases each one once the consumer
    // stops reading it. The in-flight entry records who produced the block -- needed for the
    // release -- and keeps the recycle pool from handing it out as scratch space for an encoded
    // block. Records are moved in arrival order; a failure leaves the remaining ones queued for
    // clearSourceResponse to give back.
    if (NULL == pExchangeInfo->pInFlight) {
      pExchangeInfo->pInFlight = taosArrayInit(4, sizeof(SExchangeInFlightBlock));
      if (NULL == pExchangeInfo->pInFlight) {
        return terrno;
      }
    }

    for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pDataInfo->pLocalBlocks); ++i) {
      SLocalFetchBlock* pLocal = taosArrayGet(pDataInfo->pLocalBlocks, i);
      if (NULL == pLocal || NULL == pLocal->pBlock) {
        continue;
      }
      pb = pLocal->pBlock;
      recordSourceBlockEpoch(pDataInfo, pb);
      if (!exchangeBlockMatchesOutput(pb, pExchangeInfo->pDummyBlock)) {
        SSDataBlock* projected = NULL;
        code = projectLocalBlockToOutput(pExchangeInfo->pDummyBlock, pb, &projected);
        if (code != TSDB_CODE_SUCCESS) {
          return code;
        }
        // The exchange now owns a copy; return the producer block to its pool right away.
        qReturnHandoffBlockByIds(&pLocal->origin, pb);
        pLocal->pBlock = NULL;
        if (taosArrayPush(pExchangeInfo->pResultBlockList, &projected) == NULL) {
          blockDataDestroy(projected);
          return terrno;
        }
        continue;
      }
      SExchangeInFlightBlock entry = {.pBlock = pb, .hasOrigin = true, .origin = pLocal->origin};
      if (NULL == taosArrayPush(pExchangeInfo->pInFlight, &entry)) {
        return terrno;
      }
      if (taosArrayPush(pExchangeInfo->pResultBlockList, &pb) == NULL) {
        taosArrayRemove(pExchangeInfo->pInFlight, taosArrayGetSize(pExchangeInfo->pInFlight) - 1);
        return terrno;
      }
      // Ownership moved to the exchange; the queue must not give the block back a second time.
      pLocal->pBlock = NULL;
    }
    taosArrayClear(pDataInfo->pLocalBlocks);
    return TSDB_CODE_SUCCESS;
  }

  if (pRetrieveRsp == NULL || pDataInfo->rspLen < (int32_t)sizeof(SRetrieveTableRsp)) {
    return TSDB_CODE_INVALID_MSG;
  }
  int32_t availablePayload = pDataInfo->rspLen - (int32_t)sizeof(SRetrieveTableRsp);
  int32_t declaredPayload = pRetrieveRsp->compLen > 0 ? pRetrieveRsp->compLen : availablePayload;
  if (declaredPayload < 0 || declaredPayload > availablePayload) return TSDB_CODE_INVALID_MSG;

  char* pNextStart = pRetrieveRsp->data;
  char* pStart = pNextStart;
  char* pPayloadEnd = pRetrieveRsp->data + declaredPayload;

  int32_t index = 0;

  if (isVstbScan(pDataInfo) || isVstbTagScan(pDataInfo)) {
    // These responses carry dynamic schemas, so consumed blocks cannot use the fixed-schema recycle path.
    // The next fetch ends their consumer lifetime; unread blocks remain in pResultBlockList.
    destroyRecycledVtableBlocks(pExchangeInfo);
  }

  while (index++ < pRetrieveRsp->numOfBlocks) {
    pStart = pNextStart;

    if (pPayloadEnd - pStart < INT_BYTES * 2) {
      code = TSDB_CODE_INVALID_MSG;
      goto _end;
    }

    if (isVstbScan(pDataInfo) || isVstbTagScan(pDataInfo)) {
      pb = taosMemoryCalloc(1, sizeof(SSDataBlock));
      QUERY_CHECK_NULL(pb, code, lino, _end, terrno);
    } else if ((pb = popExchangeOwnedRecycledBlock(pExchangeInfo)) != NULL) {
      blockDataCleanup(pb);
    } else {
      code = createOneDataBlock(pExchangeInfo->pDummyBlock, false, &pb);
      QUERY_CHECK_CODE(code, lino, _end);
      QUERY_CHECK_NULL(pb, code, lino, _end, TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR);
    }

    int32_t compLen = 0;
    memcpy(&compLen, pStart, INT_BYTES);
    pStart += sizeof(int32_t);

    int32_t rawLen = 0;
    memcpy(&rawLen, pStart, INT_BYTES);
    pStart += sizeof(int32_t);
    QUERY_CHECK_CONDITION((compLen > 0 && compLen <= rawLen && compLen <= pPayloadEnd - pStart), code, lino, _end,
                          TSDB_CODE_INVALID_MSG);
    QUERY_CHECK_CONDITION(rawLen <= pRetrieveRsp->payloadLen, code, lino, _end, TSDB_CODE_INVALID_MSG);
    QUERY_CHECK_CONDITION((pRetrieveRsp->compressed || compLen == rawLen), code, lino, _end, TSDB_CODE_INVALID_MSG);

    pNextStart = pStart + compLen;
    if (pRetrieveRsp->compressed && (compLen < rawLen)) {
      if (pDataInfo->decompBufSize < rawLen) {
        char* p = taosMemoryRealloc(pDataInfo->decompBuf, (size_t)rawLen);
        QUERY_CHECK_NULL(p, code, lino, _end, terrno);
        pDataInfo->decompBuf = p;
        pDataInfo->decompBufSize = rawLen;
      }
      int32_t t = tsDecompressString(pStart, compLen, 1, pDataInfo->decompBuf, rawLen, ONE_STAGE_COMP, NULL, 0);
      QUERY_CHECK_CONDITION((t == rawLen), code, lino, _end, TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR);
      pStart = pDataInfo->decompBuf;
    }

    bool isVstb = isVstbScan(pDataInfo) || isVstbTagScan(pDataInfo);
    code = extractDataBlockFromFetchRsp(pb, pStart, (size_t)rawLen, NULL, &pStart, isVstb);
    if (code != 0) {
      clearSourceResponse(pDataInfo);
      goto _end;
    }
    recordSourceBlockEpoch(pDataInfo, pb);
    if (pExchangeInfo->fastInterval) {
      if (pDataInfo->index < 0) {
        qError("FAST_INTERVAL invalid exchange source index:%d", pDataInfo->index);
        code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
        goto _end;
      }
      pb->info.id.uid = (uint64_t)pDataInfo->index;
    }

    void* tmp = taosArrayPush(pExchangeInfo->pResultBlockList, &pb);
    QUERY_CHECK_NULL(tmp, code, lino, _end, terrno);
    qDebug("%dth block added to resultBlockList, rows:%" PRId64, index, pb->info.rows);
    if (pStreamRuntimeInfo != NULL && pStreamRuntimeInfo->inputStatsFp != NULL) {
      pStreamRuntimeInfo->inputStatsFp(pStreamRuntimeInfo->pInputStatsParam, pb->info.rows, 1);
    }
    pb = NULL;
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    blockDataDestroy(pb);
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t requestReaderGroupOutput(SOperatorInfo* pOperator, bool dimension) {
  if (pOperator == NULL || pOperator->info == NULL || pOperator->pPhyNode == NULL ||
      nodeType(pOperator->pPhyNode) != QUERY_NODE_PHYSICAL_PLAN_EXCHANGE) {
    return TSDB_CODE_INVALID_PARA;
  }
  SExchangeInfo* pInfo = pOperator->info;
  if (pInfo->readerGroupRequested && pInfo->readerDimensionBatch == dimension) return TSDB_CODE_SUCCESS;
  pInfo->readerGroupMode = 1;
  SExecTaskInfo* pTask = pOperator->pTaskInfo;
  if (pTask == NULL || pTask->execModel != OPTR_EXEC_MODEL_STREAM || pTask->pStreamRuntimeInfo == NULL ||
      !GET_STM_RTINFO(pTask)->isMultiGroupCalc || (!dimension && GET_STM_RTINFO(pTask)->pGroupReadInfos == NULL) ||
      pInfo->dynamicOp || pOperator->pOperatorGetParam != NULL || hasLimitOffsetInfo(&pInfo->limitInfo)) {
    return dimension ? TSDB_CODE_INVALID_PARA : TSDB_CODE_SUCCESS;
  }
  for (int32_t i = 0; i < taosArrayGetSize(pInfo->pSources); ++i) {
    const SDownstreamSourceNode* pSource = taosArrayGet(pInfo->pSources, i);
    const SSourceDataInfo*       pData = taosArrayGet(pInfo->pSourceDataInfo, i);
    if (pSource == NULL || pData == NULL || pSource->fetchMsgType != TDMT_STREAM_FETCH || pSource->localExec ||
        pData->fetchSent) {
      return dimension ? TSDB_CODE_INVALID_PARA : TSDB_CODE_SUCCESS;
    }
  }
  pInfo->readerDimensionBatch = dimension;
  pInfo->readerGroupRequested = true;
  pInfo->readerGroupMode = 0;
  return TSDB_CODE_SUCCESS;
}

int32_t qExchangeRequestReaderGroupOutput(SOperatorInfo* pOperator) {
  return requestReaderGroupOutput(pOperator, false);
}

int32_t qExchangeRequestDimensionReaderOutput(SOperatorInfo* pOperator) {
  return requestReaderGroupOutput(pOperator, true);
}

int32_t qExchangeReaderGroupOutputMode(const SOperatorInfo* pOperator) {
  if (pOperator == NULL || pOperator->info == NULL || pOperator->pPhyNode == NULL ||
      nodeType(pOperator->pPhyNode) != QUERY_NODE_PHYSICAL_PLAN_EXCHANGE)
    return 1;
  return ((const SExchangeInfo*)pOperator->info)->readerGroupMode;
}

static int32_t compareReaderGid(const void* a, const void* b) {
  uint64_t left = *(const uint64_t*)a, right = *(const uint64_t*)b;
  return (left > right) - (left < right);
}

static int32_t initReaderGroupSources(SOperatorInfo* pOperator) {
  SExchangeInfo* pInfo = pOperator->info;
  if (pInfo->readerGroupsInitialized) return TSDB_CODE_SUCCESS;
  SStreamRuntimeFuncInfo* pStream = GET_STM_RTINFO(pOperator->pTaskInfo);
  const SArray*           pOrder = pStream->pGroupCalcOrder;
  if (taosArrayGetSize(pOrder) == 0 || (!pInfo->readerDimensionBatch && pStream->pGroupReadInfos == NULL) ||
      taosArrayGetSize(pInfo->pSources) != taosArrayGetSize(pInfo->pSourceDataInfo))
    return TSDB_CODE_INVALID_MSG;
  uint64_t previous = 0;
  for (int32_t g = 0; g < taosArrayGetSize(pOrder); ++g) {
    uint64_t gid = *(uint64_t*)taosArrayGet(pOrder, g);
    if (gid <= previous) return TSDB_CODE_INVALID_MSG;
    previous = gid;
  }
  for (int32_t i = 0; i < taosArrayGetSize(pInfo->pSources); ++i) {
    const SDownstreamSourceNode* pSource = taosArrayGet(pInfo->pSources, i);
    SSourceDataInfo*             pData = taosArrayGet(pInfo->pSourceDataInfo, i);
    if (pInfo->readerDimensionBatch) {
      pData->pReaderGroups = taosArrayDup(pOrder, NULL);
      if (pData->pReaderGroups == NULL) return terrno;
      continue;
    }
    SArray** ppReads = tSimpleHashGet(pStream->pGroupReadInfos, &pSource->addr.nodeId, sizeof(pSource->addr.nodeId));
    pData->pReaderGroups = taosArrayInit(1, sizeof(uint64_t));
    if (pData->pReaderGroups == NULL) return terrno;
    for (int32_t g = 0; ppReads != NULL && g < taosArrayGetSize(*ppReads); ++g) {
      const SSTriggerGroupReadInfo* pRead = taosArrayGet(*ppReads, g);
      uint64_t                      gid = (uint64_t)pRead->gid;
      if (gid == 0) return TSDB_CODE_INVALID_MSG;
      if (taosArrayPush(pData->pReaderGroups, &gid) == NULL) return terrno;
    }
    taosArraySort(pData->pReaderGroups, compareReaderGid);
    taosArrayRemoveDuplicate(pData->pReaderGroups, compareReaderGid, NULL);
    int32_t canonical = 0;
    for (int32_t g = 0; g < taosArrayGetSize(pData->pReaderGroups); ++g) {
      uint64_t gid = *(uint64_t*)taosArrayGet(pData->pReaderGroups, g);
      while (canonical < taosArrayGetSize(pOrder) && *(uint64_t*)taosArrayGet(pOrder, canonical) < gid) ++canonical;
      if (canonical == taosArrayGetSize(pOrder) || *(uint64_t*)taosArrayGet(pOrder, canonical) != gid) {
        return TSDB_CODE_INVALID_MSG;
      }
    }
    if (taosArrayGetSize(pData->pReaderGroups) == 0) {
      pData->readerMode = 2;
      pData->readerEof = true;
      pData->status = EX_SOURCE_DATA_EXHAUSTED;
    }
  }
  pInfo->readerGroupsInitialized = true;
  return TSDB_CODE_SUCCESS;
}

static void finishReaderBatch(SSourceDataInfo* pData) {
  if (pData->readerItemIdx < taosArrayGetSize(pData->pReaderItems)) return;
  taosArrayDestroyEx(pData->pReaderItems, tDestroyStreamReaderFetchItem);
  pData->pReaderItems = NULL;
  pData->readerItemIdx = 0;
  pData->status = pData->readerEof ? EX_SOURCE_DATA_EXHAUSTED : EX_SOURCE_DATA_NOT_READY;
}

static int32_t adoptReaderBlockDescriptor(SSDataBlock* pBlock, const SSDataBlock* pTemplate) {
  int32_t columns = taosArrayGetSize(pBlock->pDataBlock);
  int32_t expectedColumns = taosArrayGetSize(pTemplate->pDataBlock);
  if (columns > expectedColumns) return TSDB_CODE_INVALID_MSG;
  for (int32_t i = 0; i < taosArrayGetSize(pBlock->pDataBlock); ++i) {
    SColumnInfoData*       pColumn = taosArrayGet(pBlock->pDataBlock, i);
    const SColumnInfoData* pExpected = taosArrayGet(pTemplate->pDataBlock, i);
    if (pColumn->info.type != pExpected->info.type || pColumn->info.bytes != pExpected->info.bytes ||
        (IS_DECIMAL_TYPE(pColumn->info.type) &&
         (pColumn->info.precision != pExpected->info.precision || pColumn->info.scale != pExpected->info.scale))) {
      return TSDB_CODE_INVALID_MSG;
    }
    // Internal block encoding omits timestamp precision; the plan owns this metadata.
    if (pColumn->info.type == TSDB_DATA_TYPE_TIMESTAMP) pColumn->info.precision = pExpected->info.precision;
  }
  // Remote output omits trailing slots reserved for expressions evaluated locally.
  // Legacy decoding retains these slots in its template-created destination block.
  for (int32_t i = columns; i < expectedColumns; ++i) {
    const SColumnInfoData* pExpected = taosArrayGet(pTemplate->pDataBlock, i);
    if (!pExpected->info.noData) return TSDB_CODE_INVALID_MSG;
    SColumnInfoData column = {.hasNull = true, .info = pExpected->info};
    int32_t         code = blockDataAppendColInfo(pBlock, &column);
    if (code != TSDB_CODE_SUCCESS) return code;
    SColumnInfoData* pColumn = taosArrayGet(pBlock->pDataBlock, i);
    code = colInfoDataEnsureCapacity(pColumn, pBlock->info.capacity, false);
    if (code != TSDB_CODE_SUCCESS) return code;
  }
  // Internal encoding carries group identity and slot ids, but not the local output block id.
  pBlock->info.id.blockId = pTemplate->info.id.blockId;
  pBlock->info.rowSize = pTemplate->info.rowSize;
  return TSDB_CODE_SUCCESS;
}

static int32_t acceptReaderFetchResponse(SOperatorInfo* pOperator, SSourceDataInfo* pData) {
  SExchangeInfo*     pInfo = pOperator->info;
  SRetrieveTableRsp* pRsp = pData->pRsp;
  SArray*            pItems = NULL;
  int32_t            code = TSDB_CODE_SUCCESS, lino = 0;
  TAOS_CHECK_EXIT(initReaderGroupSources(pOperator));
  if (pData->readerEof || pData->pReaderItems != NULL || pRsp == NULL) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  bool    grouped = pRsp->streamBlockType == STREAM_READER_FETCH_BATCH;
  int32_t mode = grouped ? 2 : 1;
  if (pInfo->readerDimensionBatch && !grouped) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  if ((pData->readerMode != 0 && pData->readerMode != mode) ||
      (!grouped && pRsp->streamBlockType != STREAM_RUNNER_FETCH_LEGACY))
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  if (grouped) {
    int32_t bodyLen = pData->rspLen - (int32_t)sizeof(*pRsp);
    if (pRsp->compressed || pRsp->payloadLen != bodyLen || pRsp->compLen != bodyLen || pRsp->numOfCols != 0 ||
        pRsp->completed > 1)
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    TAOS_CHECK_EXIT(tDecodeStreamReaderFetchBatch(pRsp->data, bodyLen, &pItems));
    int64_t rows = 0;
    int32_t blocks = 0, next = pData->readerValidatedIdx;
    for (int32_t i = 0; i < taosArrayGetSize(pItems); ++i) {
      const SStreamReaderFetchItem* pItem = taosArrayGet(pItems, i);
      if (next >= taosArrayGetSize(pData->pReaderGroups) ||
          pItem->baseGId != *(uint64_t*)taosArrayGet(pData->pReaderGroups, next)) {
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
      if (pItem->type == STREAM_RUNNER_FETCH_EOG) {
        ++next;
      } else {
        TAOS_CHECK_EXIT(adoptReaderBlockDescriptor(pItem->pBlock, pInfo->pDummyBlock));
        if (pItem->pBlock->info.rows > INT64_MAX - rows) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
        rows += pItem->pBlock->info.rows;
        ++blocks;
      }
    }
    if (rows != pRsp->numOfRows || blocks != pRsp->numOfBlocks ||
        (pRsp->completed && next != taosArrayGetSize(pData->pReaderGroups)))
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    pData->readerValidatedIdx = next;
    SStreamRuntimeInfo* pRuntime = pOperator->pTaskInfo->pStreamRuntimeInfo;
    if (pRuntime->inputStatsFp != NULL) pRuntime->inputStatsFp(pRuntime->pInputStatsParam, rows, blocks);
  } else {
    pItems = taosArrayInit(1, sizeof(SStreamReaderFetchItem));
    if (pItems == NULL) TAOS_CHECK_EXIT(terrno);
    if (pRsp->numOfRows > 0) {
      TAOS_CHECK_EXIT(doExtractResultBlocks(pInfo, pData, pOperator->pTaskInfo->pStreamRuntimeInfo));
      while (taosArrayGetSize(pInfo->pResultBlockList) > 0) {
        SSDataBlock*           pBlock = taosArrayGetP(pInfo->pResultBlockList, 0);
        SStreamReaderFetchItem item = {
            .type = STREAM_RUNNER_FETCH_DATA, .baseGId = pBlock->info.id.baseGId, .pBlock = pBlock};
        if (pBlock->info.rows <= 0) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
        if (taosArrayPush(pItems, &item) == NULL) TAOS_CHECK_EXIT(terrno);
        taosArrayRemove(pInfo->pResultBlockList, 0);
      }
    } else if (pRsp->numOfBlocks != 0) {
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
  }
  pData->readerMode = mode;
  pData->readerEof = pRsp->completed;
  pData->pReaderItems = pItems;
  pItems = NULL;
  finishReaderBatch(pData);

_exit:
  if (code != TSDB_CODE_SUCCESS) qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  taosArrayDestroyEx(pItems, tDestroyStreamReaderFetchItem);
  clearSourceResponse(pData);
  if (code != TSDB_CODE_SUCCESS) clearExchangeResultState(pOperator, pInfo);
  return code;
}

// Produces at most one block. Later-group events remain in their source's bounded batch.
static int32_t consumeReaderGroups(SOperatorInfo* pOperator) {
  SExchangeInfo* pInfo = pOperator->info;
  if (taosArrayGetSize(pInfo->pMultiGroupResultList) > 0) return TSDB_CODE_SUCCESS;
  int32_t code = initReaderGroupSources(pOperator);
  if (code != TSDB_CODE_SUCCESS) return code;
  if (pInfo->readerGroupMode == 0) {
    int32_t mode = 2;
    for (int32_t i = 0; i < taosArrayGetSize(pInfo->pSourceDataInfo); ++i) {
      const SSourceDataInfo* pData = taosArrayGet(pInfo->pSourceDataInfo, i);
      if (pData->readerMode == 0) return TSDB_CODE_SUCCESS;
      if (pData->readerMode == 1) mode = 1;
    }
    pInfo->readerGroupMode = mode;
  }
  const SArray* pOrder = GET_STM_RTINFO(pOperator->pTaskInfo)->pGroupCalcOrder;
  bool          grouped = pInfo->readerGroupMode == 2;
  uint64_t      gid = pInfo->readerNextGroupIdx < taosArrayGetSize(pOrder)
                          ? *(uint64_t*)taosArrayGet(pOrder, pInfo->readerNextGroupIdx)
                          : 0;
  bool          allEnded = true;
  for (int32_t i = 0; i < taosArrayGetSize(pInfo->pSourceDataInfo); ++i) {
    SSourceDataInfo* pData = taosArrayGet(pInfo->pSourceDataInfo, i);
    while (pData->readerItemIdx < taosArrayGetSize(pData->pReaderItems)) {
      SStreamReaderFetchItem* pItem = taosArrayGet(pData->pReaderItems, pData->readerItemIdx);
      if (grouped && (gid == 0 || pItem->baseGId > gid)) break;
      if (grouped && pItem->baseGId != gid) return TSDB_CODE_INVALID_MSG;
      if (pItem->type == STREAM_RUNNER_FETCH_DATA) {
        SExchangeMultiGroupResult result = {
            .type = STREAM_READER_FETCH_BATCH, .baseGId = pItem->baseGId, .pBlock = pItem->pBlock};
        code = enqueueExchangeMultiGroupResult(pInfo, &result);
        if (code != TSDB_CODE_SUCCESS) return code;
        pItem->pBlock = NULL;
        ++pData->readerItemIdx;
        finishReaderBatch(pData);
        return TSDB_CODE_SUCCESS;
      }
      ++pData->readerConsumedIdx;
      ++pData->readerItemIdx;
    }
    finishReaderBatch(pData);
    if (grouped && pData->readerConsumedIdx < taosArrayGetSize(pData->pReaderGroups) &&
        *(uint64_t*)taosArrayGet(pData->pReaderGroups, pData->readerConsumedIdx) == gid)
      allEnded = false;
  }
  if (grouped && gid != 0 && allEnded) {
    SExchangeMultiGroupResult result = {.type = STREAM_RUNNER_FETCH_EOG, .baseGId = gid};
    code = createDataBlock(&result.pBlock);
    if (code == TSDB_CODE_SUCCESS) code = qSetMultiGroupEogBlock(result.pBlock, gid);
    if (code == TSDB_CODE_SUCCESS) code = enqueueExchangeMultiGroupResult(pInfo, &result);
    destroyExchangeMultiGroupResult(&result);
    if (code != TSDB_CODE_SUCCESS) return code;
    ++pInfo->readerNextGroupIdx;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t loadReaderGroupData(SOperatorInfo* pOperator) {
  SExchangeInfo* pInfo = pOperator->info;
  SExecTaskInfo* pTask = pOperator->pTaskInfo;
  int32_t        code = TSDB_CODE_SUCCESS;
  while (true) {
    if (isTaskKilled(pTask)) return pTask->code;
    code = consumeReaderGroups(pOperator);
    if (code != TSDB_CODE_SUCCESS || taosArrayGetSize(pInfo->pMultiGroupResultList) > 0) return code;
    int32_t       source = -1;
    const SArray* pOrder = GET_STM_RTINFO(pTask)->pGroupCalcOrder;
    uint64_t      gid = pInfo->readerNextGroupIdx < taosArrayGetSize(pOrder)
                            ? *(uint64_t*)taosArrayGet(pOrder, pInfo->readerNextGroupIdx)
                            : 0;
    for (int32_t i = 0; i < taosArrayGetSize(pInfo->pSourceDataInfo); ++i) {
      SSourceDataInfo* pData = taosArrayGet(pInfo->pSourceDataInfo, i);
      if (pData->readerEof || pData->pReaderItems != NULL) continue;
      if (pInfo->readerGroupMode == 0 && pData->readerMode != 0) continue;
      if (pInfo->readerGroupMode == 2 && gid != 0 &&
          (pData->readerConsumedIdx == taosArrayGetSize(pData->pReaderGroups) ||
           *(uint64_t*)taosArrayGet(pData->pReaderGroups, pData->readerConsumedIdx) != gid))
        continue;
      source = i;
      break;
    }
    if (source < 0) {
      int32_t completed = 0;
      code = getCompletedSources(pInfo->pSourceDataInfo, &completed);
      if (code != TSDB_CODE_SUCCESS) return code;
      if (completed != taosArrayGetSize(pInfo->pSourceDataInfo)) return TSDB_CODE_INVALID_MSG;
      setAllSourcesCompleted(pOperator);
      return TSDB_CODE_SUCCESS;
    }
    SSourceDataInfo* pData = taosArrayGet(pInfo->pSourceDataInfo, source);
    pData->status = EX_SOURCE_DATA_NOT_READY;
    int64_t started = taosGetTimestampUs();
    code = doSendFetchDataRequest(pInfo, pTask, source);
    if (code != TSDB_CODE_SUCCESS) return code;
    if (pData->status == EX_SOURCE_DATA_EXHAUSTED) return TSDB_CODE_INVALID_MSG;
    while (true) {
      recordOpExecBeforeDownstream(pOperator);
      code = exchangeWait(pOperator, pInfo);
      recordOpExecAfterDownstream(pOperator, 0);
      if (code != TSDB_CODE_SUCCESS) return code;
      if (isTaskKilled(pTask)) return pTask->code;
      if (pData->seqId == atomic_load_64(&pInfo->seqId)) break;
      clearSourceResponse(pData);
    }
    streamTimeAlignFlushFetches(pInfo, pData);
    if (pData->code != TSDB_CODE_SUCCESS) return pData->code;
    if (pData->pRsp == NULL) return TSDB_CODE_INVALID_MSG;
    updateLoadRemoteInfo(&pInfo->loadInfo, pData->pRsp->numOfRows, pData->pRsp->compLen, started, pOperator);
    streamTimeAlignRecordRows(pInfo, pData, pData->pRsp->numOfRows, pData->pRsp->compLen);
    pData->totalRows += pData->pRsp->numOfRows;
    code = acceptReaderFetchResponse(pOperator, pData);
    if (code != TSDB_CODE_SUCCESS) return code;
  }
}

#if defined(BUILD_TEST)
int32_t exchangeTestInitNotifySourceState(SExchangeInfo* pExchangeInfo) {
  if (NULL == pExchangeInfo) {
    return TSDB_CODE_INVALID_PARA;
  }

  pExchangeInfo->pSourceDataInfo = taosArrayInit(1, sizeof(SSourceDataInfo));
  if (NULL == pExchangeInfo->pSourceDataInfo) {
    return terrno;
  }

  SSourceDataInfo sourceData = {.index = 0, .status = EX_SOURCE_DATA_STARTED};
  if (NULL == taosArrayPush(pExchangeInfo->pSourceDataInfo, &sourceData)) {
    int32_t code = terrno;
    taosArrayDestroy(pExchangeInfo->pSourceDataInfo);
    pExchangeInfo->pSourceDataInfo = NULL;
    return code;
  }
  return TSDB_CODE_SUCCESS;
}

/* Borrow the execution and exercise the real sender without Reader teardown. */
int32_t exchangeTestSendRunnerFetch(SExecTaskInfo* pTask, SDownstreamSourceNode* pSource, bool fetchSent) {
  SExchangeInfo   exchange = {0};
  SSourceDataInfo data = {
      .index = 0, .type = EX_SRC_TYPE_STB_JOIN_SCAN, .fetchSent = fetchSent, .status = EX_SOURCE_DATA_NOT_READY};
  int64_t rpcHandle = 0;
  int32_t code = TSDB_CODE_OUT_OF_MEMORY;
  exchange.pSources = taosArrayInit(1, sizeof(*pSource));
  exchange.pSourceDataInfo = taosArrayInit(1, sizeof(data));
  exchange.pFetchRpcHandles = taosArrayInit(1, sizeof(rpcHandle));
  if (exchange.pSources != NULL && exchange.pSourceDataInfo != NULL && exchange.pFetchRpcHandles != NULL &&
      taosArrayPush(exchange.pSources, pSource) != NULL && taosArrayPush(exchange.pSourceDataInfo, &data) != NULL &&
      taosArrayPush(exchange.pFetchRpcHandles, &rpcHandle) != NULL) {
    code = doSendFetchDataRequest(&exchange, pTask, 0);
  }
  taosArrayDestroy(exchange.pSources);
  taosArrayDestroy(exchange.pSourceDataInfo);
  taosArrayDestroy(exchange.pFetchRpcHandles);
  return code;
}

typedef struct SExchangeMultiGroupTestOwner {
  SExchangeInfo       exchange;
  SOperatorInfo       operatorInfo;
  SExecTaskInfo       taskInfo;
  SStreamRuntimeInfo* pRuntimeInfo;
  SSubplan            subplan;
  SExchangePhysiNode  exchangeNode;
  bool                delayedRefHeld;
  bool                readerTestReady;
  bool                readerCallbackRegistered;
} SExchangeMultiGroupTestOwner;

int32_t exchangeTestStartCqFetch(void* owner, int32_t sourceIndex, uint64_t* fetchSeq) {
  SExchangeMultiGroupTestOwner* pOwner = owner;
  if (pOwner == NULL || fetchSeq == NULL) return TSDB_CODE_INVALID_PARA;
  SSourceDataInfo* pDataInfo = taosArrayGet(pOwner->exchange.pSourceDataInfo, sourceIndex);
  if (pDataInfo == NULL) return TSDB_CODE_INVALID_PARA;
  if (pDataInfo->cqFetchInFlight) return TSDB_CODE_TMQ_CQ_STALE_STATE;
  if (pDataInfo->cqResponseAccepted && pDataInfo->cqFetchSeq > pDataInfo->cqAcceptedSeq) {
    pDataInfo->cqAcceptedSeq = pDataInfo->cqFetchSeq;
    pDataInfo->cqResponseAccepted = false;
  }
  pDataInfo->cqFetchSeq = pDataInfo->cqAcceptedSeq + 1;
  pDataInfo->cqFetchInFlight = true;
  *fetchSeq = pDataInfo->cqFetchSeq;
  return TSDB_CODE_SUCCESS;
}

int32_t exchangeTestMarkCqResponse(void* owner, int32_t sourceIndex, uint64_t fetchSeq, int32_t code) {
  SExchangeMultiGroupTestOwner* pOwner = owner;
  if (pOwner == NULL) return TSDB_CODE_INVALID_PARA;
  SSourceDataInfo* pDataInfo = taosArrayGet(pOwner->exchange.pSourceDataInfo, sourceIndex);
  if (pDataInfo == NULL) return TSDB_CODE_INVALID_PARA;
  SFetchRspHandleWrapper wrapper = {
      .sourceIndex = sourceIndex, .seqId = pOwner->exchange.seqId, .cqFetchSeq = fetchSeq};
  if (!exchangeCqResponseMatches(&pOwner->exchange, sourceIndex, &wrapper)) {
    return TSDB_CODE_TMQ_CQ_STALE_STATE;
  }
  return exchangeUpdateCqSourceResponse(&pOwner->exchange, sourceIndex, &wrapper, code);
}

int32_t exchangeTestMarkCqResponseForEpoch(void* owner, int32_t sourceIndex, int64_t exchangeSeqId,
                                            uint64_t fetchSeq, int32_t code) {
  SExchangeMultiGroupTestOwner* pOwner = owner;
  if (pOwner == NULL) return TSDB_CODE_INVALID_PARA;
  SSourceDataInfo* pDataInfo = taosArrayGet(pOwner->exchange.pSourceDataInfo, sourceIndex);
  if (pDataInfo == NULL) return TSDB_CODE_INVALID_PARA;
  SFetchRspHandleWrapper wrapper = {
      .sourceIndex = sourceIndex, .seqId = exchangeSeqId, .cqFetchSeq = fetchSeq};
  if (!exchangeCqResponseMatches(&pOwner->exchange, sourceIndex, &wrapper)) {
    return TSDB_CODE_TMQ_CQ_STALE_STATE;
  }
  return exchangeUpdateCqSourceResponse(&pOwner->exchange, sourceIndex, &wrapper, code);
}

int32_t exchangeTestDecodeCqFetchResponse(const void* payload, uint32_t len, int8_t expectedRole,
                                          int64_t expectedStartupId, uint64_t expectedSeq, void** ppBody,
                                          int32_t* pBodyLen) {
  return exchangeDecodeCqFetchResponse(payload, len, expectedRole, expectedStartupId, expectedSeq, ppBody,
                                       pBodyLen);
}

void exchangeTestGetCqFetchState(void* owner, int32_t sourceIndex, uint64_t* fetchSeq,
                                 uint64_t* acceptedSeq, bool* inFlight, bool* responseAccepted) {
  SExchangeMultiGroupTestOwner* pOwner = owner;
  SSourceDataInfo* pDataInfo = pOwner == NULL ? NULL : taosArrayGet(pOwner->exchange.pSourceDataInfo, sourceIndex);
  if (pDataInfo == NULL) return;
  if (fetchSeq != NULL) *fetchSeq = pDataInfo->cqFetchSeq;
  if (acceptedSeq != NULL) *acceptedSeq = pDataInfo->cqAcceptedSeq;
  if (inFlight != NULL) *inFlight = pDataInfo->cqFetchInFlight;
  if (responseAccepted != NULL) *responseAccepted = pDataInfo->cqResponseAccepted;
}

void exchangeTestDestroyMultiGroupOwner(void* pParam);

static void* exchangeTestCreateMultiSourceOwnerImpl(bool staticQualified, bool runtimeMultiGroup, bool runnerSource,
                                                    int32_t sourceCount, const uint64_t* pGroupOrder,
                                                    int32_t groupCount) {
  if (sourceCount <= 0 || groupCount < 0 || (groupCount > 0 && pGroupOrder == NULL)) return NULL;

  SExchangeMultiGroupTestOwner* pOwner = taosMemoryCalloc(1, sizeof(*pOwner));
  if (pOwner == NULL) return NULL;
  pOwner->pRuntimeInfo = taosMemoryCalloc(1, sizeof(*pOwner->pRuntimeInfo));
  if (pOwner->pRuntimeInfo == NULL) {
    taosMemoryFree(pOwner);
    return NULL;
  }

  pOwner->exchange.pSources = taosArrayInit(sourceCount, sizeof(SDownstreamSourceNode));
  pOwner->exchange.pSourceDataInfo = taosArrayInit(sourceCount, sizeof(SSourceDataInfo));
  pOwner->exchange.pResultBlockList = taosArrayInit(1, POINTER_BYTES);
  pOwner->exchange.pRecycledBlocks = taosArrayInit(1, POINTER_BYTES);
  pOwner->exchange.pInFlight = taosArrayInit(1, sizeof(SExchangeInFlightBlock));
  if (pOwner->exchange.pSources == NULL || pOwner->exchange.pSourceDataInfo == NULL ||
      pOwner->exchange.pResultBlockList == NULL || pOwner->exchange.pRecycledBlocks == NULL ||
      pOwner->exchange.pInFlight == NULL ||
      createDataBlock(&pOwner->exchange.pDummyBlock) != 0) {
    exchangeTestDestroyMultiGroupOwner(pOwner);
    return NULL;
  }

  SColumnInfoData column = createColumnInfoData(TSDB_DATA_TYPE_INT, sizeof(int32_t), 1);
  if (blockDataAppendColInfo(pOwner->exchange.pDummyBlock, &column) != TSDB_CODE_SUCCESS) {
    exchangeTestDestroyMultiGroupOwner(pOwner);
    return NULL;
  }

  for (int32_t i = 0; i < sourceCount; ++i) {
    SDownstreamSourceNode source = {0};
    source.fetchMsgType = runnerSource ? TDMT_STREAM_FETCH_FROM_RUNNER : TDMT_STREAM_FETCH;
    SSourceDataInfo sourceInfo = {.index = i, .type = EX_SRC_TYPE_STB_JOIN_SCAN};
    if (taosArrayPush(pOwner->exchange.pSources, &source) == NULL ||
        taosArrayPush(pOwner->exchange.pSourceDataInfo, &sourceInfo) == NULL) {
      exchangeTestDestroyMultiGroupOwner(pOwner);
      return NULL;
    }
  }

  pOwner->exchange.limitInfo.limit = (SLimit){.limit = -1, .offset = -1};
  pOwner->exchange.limitInfo.slimit = (SLimit){.limit = -1, .offset = -1};
  pOwner->operatorInfo.info = &pOwner->exchange;
  pOwner->operatorInfo.pTaskInfo = &pOwner->taskInfo;
  pOwner->operatorInfo.pPhyNode = &pOwner->exchangeNode.node;
  pOwner->exchangeNode.node.type = QUERY_NODE_PHYSICAL_PLAN_EXCHANGE;
  pOwner->taskInfo.execModel = OPTR_EXEC_MODEL_STREAM;
  pOwner->taskInfo.pStreamRuntimeInfo = pOwner->pRuntimeInfo;
  pOwner->taskInfo.pSubplan = &pOwner->subplan;
  pOwner->pRuntimeInfo->funcInfo.isMultiGroupCalc = runtimeMultiGroup;
  if (groupCount > 0) {
    if (runtimeMultiGroup) {
      pOwner->pRuntimeInfo->funcInfo.pGroupCalcInfos =
          tSimpleHashInit(groupCount, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
    }
    pOwner->pRuntimeInfo->funcInfo.pGroupCalcOrder = taosArrayInit(groupCount, sizeof(uint64_t));
    if ((runtimeMultiGroup && pOwner->pRuntimeInfo->funcInfo.pGroupCalcInfos == NULL) ||
        pOwner->pRuntimeInfo->funcInfo.pGroupCalcOrder == NULL) {
      exchangeTestDestroyMultiGroupOwner(pOwner);
      return NULL;
    }
    if (runtimeMultiGroup) {
      tSimpleHashSetFreeFp(pOwner->pRuntimeInfo->funcInfo.pGroupCalcInfos, tDestroySSTriggerGroupCalcInfo);
    }
    for (int32_t i = 0; i < groupCount; ++i) {
      SSTriggerGroupCalcInfo calc = {0};
      if (runtimeMultiGroup && tSimpleHashGet(pOwner->pRuntimeInfo->funcInfo.pGroupCalcInfos, &pGroupOrder[i],
                                              sizeof(pGroupOrder[i])) == NULL) {
        calc.pParams = taosArrayInit_s(sizeof(SSTriggerCalcParam), 1);
        if (calc.pParams == NULL || tSimpleHashPut(pOwner->pRuntimeInfo->funcInfo.pGroupCalcInfos, &pGroupOrder[i],
                                                   sizeof(pGroupOrder[i]), &calc, sizeof(calc)) != TSDB_CODE_SUCCESS) {
          tDestroySSTriggerGroupCalcInfo(&calc);
          exchangeTestDestroyMultiGroupOwner(pOwner);
          return NULL;
        }
      }
      if (taosArrayPush(pOwner->pRuntimeInfo->funcInfo.pGroupCalcOrder, &pGroupOrder[i]) == NULL) {
        exchangeTestDestroyMultiGroupOwner(pOwner);
        return NULL;
      }
    }
  }
  pOwner->subplan.inheritedMultiGroupJoin = staticQualified;
  return pOwner;
}

void* exchangeTestCreateMultiGroupOwner(bool staticQualified, bool runtimeMultiGroup, bool runnerSource) {
  const uint64_t defaultGroup = 101;
  return exchangeTestCreateMultiSourceOwnerImpl(staticQualified, runtimeMultiGroup, runnerSource, 1, &defaultGroup, 1);
}

void* exchangeTestCreateMultiSourceOwner(bool staticQualified, bool runtimeMultiGroup, bool runnerSource,
                                         int32_t sourceCount, const uint64_t* pGroupOrder, int32_t groupCount) {
  return exchangeTestCreateMultiSourceOwnerImpl(staticQualified, runtimeMultiGroup, runnerSource, sourceCount,
                                                pGroupOrder, groupCount);
}

int32_t exchangeTestSetReaderOutputDescriptor(void* pParam, SDataBlockDescNode* pDesc) {
  SExchangeMultiGroupTestOwner* pOwner = pParam;
  SSDataBlock*                  pBlock = createDataBlockFromDescNode(pDesc);
  if (pBlock == NULL) return terrno;
  blockDataDestroy(pOwner->exchange.pDummyBlock);
  pOwner->exchange.pDummyBlock = pBlock;
  return TSDB_CODE_SUCCESS;
}

int32_t exchangeTestSetReaderSourceGroups(void* pParam, int32_t sourceIndex, const uint64_t* pGids, int32_t count) {
  SExchangeMultiGroupTestOwner* pOwner = pParam;
  SStreamRuntimeFuncInfo*       pStream = &pOwner->pRuntimeInfo->funcInfo;
  SDownstreamSourceNode*        pSource = taosArrayGet(pOwner->exchange.pSources, sourceIndex);
  if (pSource == NULL) return TSDB_CODE_INVALID_PARA;
  pSource->addr.nodeId = sourceIndex + 1;
  if (pStream->pGroupReadInfos == NULL) {
    pStream->pGroupReadInfos = tSimpleHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT));
    if (pStream->pGroupReadInfos == NULL) return terrno;
  }
  SArray* pReads = taosArrayInit(1, sizeof(SSTriggerGroupReadInfo));
  if (pReads == NULL) return terrno;
  for (int32_t i = 0; i < count; ++i) {
    SSTriggerGroupReadInfo read = {.gid = (int64_t)pGids[i]};
    if (taosArrayPush(pReads, &read) == NULL) {
      taosArrayDestroy(pReads);
      return terrno;
    }
  }
  SArray** ppOld = tSimpleHashGet(pStream->pGroupReadInfos, &pSource->addr.nodeId, sizeof(pSource->addr.nodeId));
  SArray*  pOld = ppOld == NULL ? NULL : *ppOld;
  int32_t  code = tSimpleHashPut(pStream->pGroupReadInfos, &pSource->addr.nodeId, sizeof(pSource->addr.nodeId), &pReads,
                                 POINTER_BYTES);
  taosArrayDestroy(code == TSDB_CODE_SUCCESS ? pOld : pReads);
  return code;
}

static int32_t exchangeTestInitReaderTransport(SExchangeMultiGroupTestOwner* pOwner) {
  if (pOwner->readerTestReady) return TSDB_CODE_SUCCESS;
  int32_t code = tsem_init(&pOwner->exchange.ready, 0, 0);
  if (code != TSDB_CODE_SUCCESS) return code;
  pOwner->readerTestReady = true;
  pOwner->operatorInfo.fpSet._openFn = prepareLoadRemoteData;
  pOwner->exchange.pFetchRpcHandles = taosArrayInit_s(sizeof(int64_t), taosArrayGetSize(pOwner->exchange.pSources));
  return pOwner->exchange.pFetchRpcHandles == NULL ? terrno : TSDB_CODE_SUCCESS;
}

int32_t exchangeTestSendReaderFetch(void* owner, int32_t sourceIndex) {
  SExchangeMultiGroupTestOwner* pOwner = owner;
  int32_t                       code = exchangeTestInitReaderTransport(pOwner);
  if (code != TSDB_CODE_SUCCESS) return code;
  return doSendFetchDataRequest(&pOwner->exchange, &pOwner->taskInfo, sourceIndex);
}

SStreamRuntimeInfo* exchangeTestReaderFetchRuntime(void* owner) {
  SExchangeMultiGroupTestOwner* pOwner = owner;
  return pOwner->pRuntimeInfo;
}

int32_t exchangeTestSetReaderFetchSource(void* owner, int32_t sourceIndex, const SDownstreamSourceNode* source) {
  SExchangeMultiGroupTestOwner* pOwner = owner;
  SDownstreamSourceNode*        pSource = taosArrayGet(pOwner->exchange.pSources, sourceIndex);
  if (pSource == NULL || source == NULL) return TSDB_CODE_INVALID_PARA;
  *pSource = *source;
  return TSDB_CODE_SUCCESS;
}

int32_t exchangeTestSetReaderFetchUids(void* owner, int32_t sourceIndex, const SArray* pUids) {
  SExchangeMultiGroupTestOwner* pOwner = owner;
  SSourceDataInfo*              pSource = taosArrayGet(pOwner->exchange.pSourceDataInfo, sourceIndex);
  if (pSource == NULL || pSource->pSrcUidList != NULL || pUids == NULL) return TSDB_CODE_INVALID_PARA;
  pSource->pSrcUidList = taosArrayDup(pUids, NULL);
  pSource->srcOpType = QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN;
  return pSource->pSrcUidList == NULL ? terrno : TSDB_CODE_SUCCESS;
}

int32_t exchangeTestEnableReaderCallback(void* pParam, SQueryAutoQWorkerPoolCB* pWorker) {
  SExchangeMultiGroupTestOwner* pOwner = pParam;
  int32_t                       code = qExecutorInit();
  if (code != TSDB_CODE_SUCCESS) return code;
  code = exchangeTestInitReaderTransport(pOwner);
  if (code != TSDB_CODE_SUCCESS) return code;
  pOwner->exchange.isExchange = true;
  pOwner->exchange.self = taosAddRef(fetchObjRefPool, &pOwner->exchange);
  if (pOwner->exchange.self < 0) return terrno;
  pOwner->readerCallbackRegistered = true;
  pOwner->taskInfo.pWorkerCb = pWorker;
  return TSDB_CODE_SUCCESS;
}

int32_t exchangeTestPrepareStreamSubqueryFetch(void* param, SQueryAutoQWorkerPoolCB* worker, SExecTaskInfo** task,
                                              int32_t planLevel) {
  SExchangeMultiGroupTestOwner* owner = param;
  TAOS_CHECK_RETURN(exchangeTestEnableReaderCallback(owner, worker));
  owner->taskInfo.stopInfo.pStopInfo = taosArrayInit(1, sizeof(SExchangeOpStopInfo));
  if (owner->taskInfo.stopInfo.pStopInfo == NULL) return terrno;
  SExchangeOpStopInfo stop = {QUERY_NODE_PHYSICAL_PLAN_EXCHANGE, owner->exchange.self};
  TAOS_CHECK_RETURN(qAppendTaskStopInfo(&owner->taskInfo, &stop));
  owner->taskInfo.pRoot = &owner->operatorInfo;
  owner->operatorInfo.operatorType = QUERY_NODE_PHYSICAL_PLAN_EXCHANGE;
  setOperatorResetStateFn(&owner->operatorInfo, resetExchangeOperState);
  *task = &owner->taskInfo;
  owner->exchange.pTransporter = worker->pPool;
  owner->subplan.streamSubquery = true;
  owner->subplan.level = planLevel;
  for (int32_t i = 0; i < taosArrayGetSize(owner->exchange.pSources); ++i) {
    SDownstreamSourceNode* source = taosArrayGet(owner->exchange.pSources, i);
    SSourceDataInfo* data = taosArrayGet(owner->exchange.pSourceDataInfo, i);
    source->taskId = i + 1;
    data->status = EX_SOURCE_DATA_NOT_READY;
  }
  owner->exchange.streamFetchEligible = streamFetchSourcesEligible(&owner->exchange, &owner->taskInfo);
  return TSDB_CODE_SUCCESS;
}

int32_t exchangeTestReaderGetNext(void* pParam, SSDataBlock** ppBlock, bool cancel) {
  SExchangeMultiGroupTestOwner* pOwner = pParam;
  int32_t                       code = exchangeTestInitReaderTransport(pOwner);
  if (code != TSDB_CODE_SUCCESS) return code;
  *ppBlock = NULL;
  if (cancel) pOwner->taskInfo.code = TSDB_CODE_TSC_QUERY_CANCELLED;
  code = setjmp(pOwner->taskInfo.env);
  if (code != 0) return code;
  return loadRemoteDataNext(&pOwner->operatorInfo, ppBlock);
}

int32_t exchangeTestCallReaderCallback(void* pParam, int64_t seqId, const void* pRsp, int32_t len, int32_t code) {
  SExchangeMultiGroupTestOwner* pOwner = pParam;
  SFetchRspHandleWrapper        wrapper = {.exchangeId = pOwner->exchange.self, .sourceIndex = 0, .seqId = seqId};
  SDataBuf                      message = {.len = len};
  if (pRsp != NULL) {
    message.pData = taosMemoryMalloc(len);
    if (message.pData == NULL) return terrno;
    memcpy(message.pData, pRsp, len);
  }
  return loadRemoteDataCallback(&wrapper, &message, code);
}

void exchangeTestReaderCallbackState(void* pParam, int32_t index, int64_t* pSeqId, int32_t* pCode, const void** ppRsp,
                                     int32_t* pStatus) {
  SExchangeMultiGroupTestOwner* pOwner = pParam;
  SSourceDataInfo*              pSource = taosArrayGet(pOwner->exchange.pSourceDataInfo, index);
  *pSeqId = pSource->seqId;
  *pCode = pSource->code;
  *ppRsp = pSource->pRsp;
  *pStatus = pSource->status;
}

int32_t exchangeTestDeliverReaderResponse(void* pParam, int32_t sourceIndex, const void* pRsp, int32_t len) {
  SExchangeMultiGroupTestOwner* pOwner = pParam;
  SSourceDataInfo*              pData = taosArrayGet(pOwner->exchange.pSourceDataInfo, sourceIndex);
  if (pData == NULL || pData->pRsp != NULL) return TSDB_CODE_INVALID_PARA;
  pData->pRsp = taosMemoryMalloc(len);
  if (pData->pRsp == NULL) return terrno;
  memcpy(pData->pRsp, pRsp, len);
  pData->rspLen = len;
  pData->code = normalizeFetchResponseHeader(pData->pRsp, len);
  pData->seqId = pOwner->exchange.seqId;
  pData->status = EX_SOURCE_DATA_READY;
  return tsem_post(&pOwner->exchange.ready);
}

int32_t exchangeTestRequestReaderGroups(void* pParam) {
  SExchangeMultiGroupTestOwner* pOwner = pParam;
  pOwner->exchange.pDummyBlock->info.id.blockId = 31;
  SColumnInfoData* pColumn = taosArrayGet(pOwner->exchange.pDummyBlock->pDataBlock, 0);
  pColumn->info.colId = 42;
  return qExchangeRequestReaderGroupOutput(&pOwner->operatorInfo);
}

int32_t exchangeTestRequestDimensionReader(void* pParam) {
  SExchangeMultiGroupTestOwner* pOwner = pParam;
  return qExchangeRequestDimensionReaderOutput(&pOwner->operatorInfo);
}

int32_t exchangeTestReaderMode(void* pParam) {
  SExchangeMultiGroupTestOwner* pOwner = pParam;
  return qExchangeReaderGroupOutputMode(&pOwner->operatorInfo);
}

int32_t exchangeTestAcceptSourceFetchResponse(void* pParam, int32_t sourceIndex, const void* pRspData, int32_t rspLen) {
  SExchangeMultiGroupTestOwner* pOwner = pParam;
  if (pOwner == NULL || sourceIndex < 0 || pRspData == NULL || rspLen <= 0) return TSDB_CODE_INVALID_PARA;

  SSourceDataInfo* pDataInfo = taosArrayGet(pOwner->exchange.pSourceDataInfo, sourceIndex);
  if (pDataInfo == NULL || pDataInfo->pRsp != NULL) return TSDB_CODE_INVALID_PARA;
  pDataInfo->pRsp = taosMemoryMalloc(rspLen);
  if (pDataInfo->pRsp == NULL) return terrno;
  memcpy(pDataInfo->pRsp, pRspData, rspLen);
  pDataInfo->rspLen = rspLen;

  int32_t code = normalizeFetchResponseHeader(pDataInfo->pRsp, rspLen);
  if (code != TSDB_CODE_SUCCESS) {
    clearSourceResponse(pDataInfo);
    if (pOwner->exchange.readerGroupRequested || isStrictMultiGroupRunnerSource(&pOwner->operatorInfo, sourceIndex)) {
      clearExchangeResultState(&pOwner->operatorInfo, &pOwner->exchange);
      resetStrictMultiGroupBarrier(&pOwner->exchange);
    }
    return code;
  }

  SRetrieveTableRsp* pRsp = pDataInfo->pRsp;
  if (pOwner->exchange.readerGroupRequested) {
    code = acceptReaderFetchResponse(&pOwner->operatorInfo, pDataInfo);
    if (code == TSDB_CODE_SUCCESS) code = consumeReaderGroups(&pOwner->operatorInfo);
  } else if (isStrictMultiGroupRunnerSource(&pOwner->operatorInfo, sourceIndex) ||
             hasRunnerFetchFrame(pRsp->streamBlockType)) {
    EExchangeFetchResultType resultType = EXCHANGE_FETCH_RESULT_NONE;
    bool                     outputQueued = false;
    code = decodeStrictMultiGroupFetchResponse(&pOwner->operatorInfo, &pOwner->exchange, pDataInfo, sourceIndex,
                                               &resultType, &outputQueued);
  } else if (pRsp->numOfRows > 0) {
    code = doExtractResultBlocks(&pOwner->exchange, pDataInfo, pOwner->pRuntimeInfo);
  }
  clearSourceResponse(pDataInfo);
  return code;
}

int32_t exchangeTestAcceptFetchResponse(void* pParam, const void* pRspData, int32_t rspLen) {
  return exchangeTestAcceptSourceFetchResponse(pParam, 0, pRspData, rspLen);
}

bool exchangeTestCanPollSource(void* pParam, int32_t sourceIndex) {
  SExchangeMultiGroupTestOwner* pOwner = pParam;
  return pOwner != NULL && canPollStrictMultiGroupSource(&pOwner->exchange, sourceIndex);
}

bool exchangeTestAllSourcesExhausted(void* pParam) {
  SExchangeMultiGroupTestOwner* pOwner = pParam;
  if (pOwner == NULL) return false;
  int32_t completed = 0;
  return getCompletedSources(pOwner->exchange.pSourceDataInfo, &completed) == TSDB_CODE_SUCCESS &&
         completed == taosArrayGetSize(pOwner->exchange.pSourceDataInfo);
}

int32_t exchangeTestPopMultiGroupResult(void* pParam, SSDataBlock** ppBlock, const SArray** ppPublishedLineage) {
  SExchangeMultiGroupTestOwner* pOwner = pParam;
  if (pOwner == NULL || ppBlock == NULL || ppPublishedLineage == NULL) return TSDB_CODE_INVALID_PARA;

  if (pOwner->exchange.readerGroupRequested) {
    int32_t code = consumeReaderGroups(&pOwner->operatorInfo);
    if (code != TSDB_CODE_SUCCESS) return code;
  }
  bool    popped = false;
  int32_t code = popExchangeMultiGroupResult(&pOwner->operatorInfo, ppBlock, &popped);
  if (code != TSDB_CODE_SUCCESS) return code;
  if (!popped && taosArrayGetSize(pOwner->exchange.pResultBlockList) > 0) {
    *ppBlock = taosArrayGetP(pOwner->exchange.pResultBlockList, 0);
    taosArrayRemove(pOwner->exchange.pResultBlockList, 0);
    if (taosArrayPush(pOwner->exchange.pRecycledBlocks, ppBlock) == NULL) return terrno;
  }
  *ppPublishedLineage = pOwner->exchange.pPublishedLineage;
  return TSDB_CODE_SUCCESS;
}

int32_t exchangeTestLoadNextMultiGroupResult(void* pParam, SSDataBlock** ppBlock) {
  SExchangeMultiGroupTestOwner* pOwner = pParam;
  if (pOwner == NULL || ppBlock == NULL) return TSDB_CODE_INVALID_PARA;

  const SArray* pLineage = NULL;
  int32_t       code = exchangeTestPopMultiGroupResult(pOwner, ppBlock, &pLineage);
  if (code != TSDB_CODE_SUCCESS || *ppBlock == NULL) return code;
  bool continueLoad = false;
  return processExchangeLoadedBlock(&pOwner->operatorInfo, *ppBlock, ppBlock, &continueLoad);
}

SExchangeInfo* exchangeTestConfigureVtableSource(void* pParam, int32_t sourceType) {
  SExchangeMultiGroupTestOwner* pOwner = pParam;
  if (pOwner == NULL) return NULL;
  SSourceDataInfo* pSource = taosArrayGet(pOwner->exchange.pSourceDataInfo, 0);
  if (pSource == NULL) return NULL;
  pSource->type = sourceType;
  return &pOwner->exchange;
}

int32_t exchangeTestGetResultQueueSizes(void* pParam, int32_t* pStrictItems, int32_t* pOrdinaryBlocks) {
  SExchangeMultiGroupTestOwner* pOwner = pParam;
  if (pOwner == NULL || pStrictItems == NULL || pOrdinaryBlocks == NULL) return TSDB_CODE_INVALID_PARA;
  *pStrictItems = taosArrayGetSize(pOwner->exchange.pMultiGroupResultList);
  *pOrdinaryBlocks = taosArrayGetSize(pOwner->exchange.pResultBlockList);
  return TSDB_CODE_SUCCESS;
}

int32_t exchangeTestEnableFilterLimitGuards(void* pParam) {
  SExchangeMultiGroupTestOwner* pOwner = pParam;
  if (pOwner == NULL || pOwner->operatorInfo.exprSupp.pFilterInfo != NULL) return TSDB_CODE_INVALID_PARA;

  SValueNode* pFalse = NULL;
  int32_t     code = nodesMakeNode(QUERY_NODE_VALUE, (SNode**)&pFalse);
  if (code != TSDB_CODE_SUCCESS) return code;
  pFalse->node.resType.type = TSDB_DATA_TYPE_BOOL;
  pFalse->node.resType.bytes = sizeof(bool);
  bool falseValue = false;
  code = nodesSetValueNodeValue(pFalse, &falseValue);
  if (code == TSDB_CODE_SUCCESS) {
    pFalse->translate = true;
    code = filterInitFromNode((SNode*)pFalse, &pOwner->operatorInfo.exprSupp.pFilterInfo, 0, NULL);
  }
  nodesDestroyNode((SNode*)pFalse);
  if (code != TSDB_CODE_SUCCESS) return code;

  pOwner->exchange.limitInfo.limit = (SLimit){.limit = 0, .offset = 0};
  pOwner->exchange.limitInfo.slimit = (SLimit){.limit = 0, .offset = 0};
  return TSDB_CODE_SUCCESS;
}

int32_t exchangeTestResetReaderExecution(void* pParam, bool multiGroup, bool request) {
  SExchangeMultiGroupTestOwner* pOwner = pParam;
  pOwner->taskInfo.code = TSDB_CODE_SUCCESS;
  pOwner->pRuntimeInfo->funcInfo.isMultiGroupCalc = multiGroup;
  int32_t code = resetExchangeOperState(&pOwner->operatorInfo);
  if (code == TSDB_CODE_SUCCESS && request) code = qExchangeRequestReaderGroupOutput(&pOwner->operatorInfo);
  return code;
}

int32_t exchangeTestResetMultiGroupOwner(void* pParam) {
  SExchangeMultiGroupTestOwner* pOwner = pParam;
  if (pOwner == NULL) return TSDB_CODE_INVALID_PARA;
  return exchangeTestResetReaderExecution(pOwner, pOwner->pRuntimeInfo->funcInfo.isMultiGroupCalc,
                                          pOwner->exchange.readerGroupRequested);
}

int32_t exchangeTestSetDecompBufferState(void* pParam, int32_t sourceIndex, int32_t size) {
  SExchangeMultiGroupTestOwner* pOwner = pParam;
  if (pOwner == NULL || size <= 0) return TSDB_CODE_INVALID_PARA;
  SSourceDataInfo* pSource = taosArrayGet(pOwner->exchange.pSourceDataInfo, sourceIndex);
  if (pSource == NULL || pSource->decompBuf != NULL) return TSDB_CODE_INVALID_PARA;
  pSource->decompBuf = taosMemoryMalloc(size);
  if (pSource->decompBuf == NULL) return terrno;
  pSource->decompBufSize = size;
  return TSDB_CODE_SUCCESS;
}

int32_t exchangeTestGetDecompBufferState(void* pParam, int32_t sourceIndex, bool* pAllocated, int32_t* pSize) {
  SExchangeMultiGroupTestOwner* pOwner = pParam;
  if (pOwner == NULL || pAllocated == NULL || pSize == NULL) return TSDB_CODE_INVALID_PARA;
  SSourceDataInfo* pSource = taosArrayGet(pOwner->exchange.pSourceDataInfo, sourceIndex);
  if (pSource == NULL) return TSDB_CODE_INVALID_PARA;
  *pAllocated = pSource->decompBuf != NULL;
  *pSize = pSource->decompBufSize;
  return TSDB_CODE_SUCCESS;
}

void exchangeTestDestroyMultiGroupOwner(void* pParam) {
  SExchangeMultiGroupTestOwner* pOwner = pParam;
  if (pOwner == NULL) return;
  taosArrayDestroy(pOwner->taskInfo.stopInfo.pStopInfo);
  filterFreeInfo(pOwner->operatorInfo.exprSupp.pFilterInfo);
  pOwner->operatorInfo.exprSupp.pFilterInfo = NULL;
  clearExchangeResultState(&pOwner->operatorInfo, &pOwner->exchange);
  if (pOwner->pRuntimeInfo != NULL) {
    tClearStreamCurrentGroupRead(&pOwner->pRuntimeInfo->funcInfo);
    SSHashObj* pReads = pOwner->pRuntimeInfo->funcInfo.pGroupReadInfos;
    if (pReads != NULL) tSimpleHashSetFreeFp(pReads, tDestroySSTriggerGroupReadInfoArray);
    tSimpleHashCleanup(pReads);
    pOwner->pRuntimeInfo->funcInfo.pGroupReadInfos = NULL;
    tDestroyStRtFuncInfo(&pOwner->pRuntimeInfo->funcInfo);
  }
  taosMemoryFree(pOwner->pRuntimeInfo);
  if (pOwner->readerCallbackRegistered) {
    destroyExchangeOperatorInfo(&pOwner->exchange);
    return;
  }
  if (pOwner->readerTestReady) TAOS_UNUSED(tsem_destroy(&pOwner->exchange.ready));
  taosArrayDestroy(pOwner->exchange.pFetchRpcHandles);
  taosArrayDestroy(pOwner->exchange.pMultiGroupResultList);
  taosArrayDestroy(pOwner->exchange.pResultBlockList);
  taosArrayDestroy(pOwner->exchange.pRecycledBlocks);
  taosArrayDestroy(pOwner->exchange.pInFlight);
  taosArrayDestroy(pOwner->exchange.pSources);
  taosArrayDestroyEx(pOwner->exchange.pSourceDataInfo, freeSourceDataInfo);
  pOwner->exchange.pSourceDataInfo = NULL;
  blockDataDestroy(pOwner->exchange.pDummyBlock);
  taosMemoryFree(pOwner);
}

void exchangeTestSetRuntimeLineageAlias(void* pParam, SArray* pLineage) {
  SExchangeMultiGroupTestOwner* pOwner = pParam;
  if (pOwner != NULL) pOwner->pRuntimeInfo->funcInfo.pStreamBlkWinIdx = pLineage;
}

const SArray* exchangeTestGetRuntimeLineageAlias(void* pParam) {
  SExchangeMultiGroupTestOwner* pOwner = pParam;
  return pOwner == NULL ? NULL : pOwner->pRuntimeInfo->funcInfo.pStreamBlkWinIdx;
}

bool exchangeTestIsStrictResultQueueAllocated(void* pParam) {
  SExchangeMultiGroupTestOwner* pOwner = pParam;
  return pOwner != NULL && pOwner->exchange.pMultiGroupResultList != NULL;
}

int32_t exchangeTestBeginDelayedDestroy(void* pParam) {
  SExchangeMultiGroupTestOwner* pOwner = pParam;
  if (pOwner == NULL || pOwner->delayedRefHeld) return TSDB_CODE_INVALID_PARA;

  int32_t code = qExecutorInit();
  if (code != TSDB_CODE_SUCCESS) return code;
  code = tsem_init(&pOwner->exchange.ready, 0, 0);
  if (code != TSDB_CODE_SUCCESS) return code;

  pOwner->exchange.isExchange = true;
  int64_t refId = taosAddRef(fetchObjRefPool, &pOwner->exchange);
  if (refId < 0) return terrno;
  pOwner->exchange.self = refId;
  if (taosAcquireRef(fetchObjRefPool, refId) == NULL) return terrno;
  pOwner->delayedRefHeld = true;
  destroyExchangeOperatorInfo(&pOwner->exchange);
  return TSDB_CODE_SUCCESS;
}

int32_t exchangeTestFinishDelayedDestroy(void* pParam) {
  SExchangeMultiGroupTestOwner* pOwner = pParam;
  if (pOwner == NULL || !pOwner->delayedRefHeld) return TSDB_CODE_INVALID_PARA;

  int64_t refId = pOwner->exchange.self;
  if (pOwner->pRuntimeInfo->funcInfo.pGroupReadInfos != NULL) {
    tSimpleHashSetFreeFp(pOwner->pRuntimeInfo->funcInfo.pGroupReadInfos, tDestroySSTriggerGroupReadInfoArray);
  }
  tDestroyStRtFuncInfo(&pOwner->pRuntimeInfo->funcInfo);
  taosMemoryFreeClear(pOwner->pRuntimeInfo);
  pOwner->taskInfo.pStreamRuntimeInfo = NULL;
  return taosReleaseRef(fetchObjRefPool, refId);
}

int32_t exchangeTestNormalizeFetchHeader(const void* pRspData, int32_t rspLen, int64_t* pNumOfCols) {
  if (pRspData == NULL || pNumOfCols == NULL || rspLen <= 0) return TSDB_CODE_INVALID_PARA;
  SRetrieveTableRsp* pRsp = taosMemoryMalloc(rspLen);
  if (pRsp == NULL) return terrno;
  memcpy(pRsp, pRspData, rspLen);
  int32_t code = normalizeFetchResponseHeader(pRsp, rspLen);
  if (code == TSDB_CODE_SUCCESS) *pNumOfCols = pRsp->numOfCols;
  taosMemoryFree(pRsp);
  return code;
}

int32_t exchangeTestGetLocalFetchResponseLen(const void* pRspData, int32_t rspLen, uint32_t* pLogicalLen) {
  if (pRspData == NULL || pLogicalLen == NULL || rspLen <= 0) return TSDB_CODE_INVALID_PARA;
  void* pRsp = taosMemoryMalloc(rspLen);
  if (pRsp == NULL) return terrno;
  memcpy(pRsp, pRspData, rspLen);
  int32_t code = getLocalFetchResponseLen(pRsp, pLogicalLen);
  taosMemoryFree(pRsp);
  return code;
}
#endif

int32_t seqLoadRemoteData(SOperatorInfo* pOperator) {
  SExchangeInfo* pExchangeInfo = pOperator->info;
  SExecTaskInfo* pTaskInfo = pOperator->pTaskInfo;

  int32_t code = 0;
  int32_t lino = 0;
  const bool sourceBatch = isVstbSourceBatch(pExchangeInfo);
  size_t totalSources = sourceBatch ? 1 : taosArrayGetSize(pExchangeInfo->pSources);
  int64_t startTs = taosGetTimestampUs();

  int32_t vgId = 0;
  if (pExchangeInfo->dynTbname) {
    SArray* vals = pTaskInfo->pStreamRuntimeInfo->funcInfo.pStreamPartColVals;
    for (int32_t i = 0; i < taosArrayGetSize(vals); ++i) {
      SStreamGroupValue* pValue = taosArrayGet(vals, i);
      if (pValue != NULL && pValue->isTbname) {
        vgId = pValue->vgId;
        break;
      }
    }
  }

  while (1) {
    if (pExchangeInfo->current >= totalSources) {
      setAllSourcesCompleted(pOperator);
      return TSDB_CODE_SUCCESS;
    }

    const SSourceDataInfo* batchInfo = sourceBatch ? taosArrayGet(pExchangeInfo->pSourceDataInfo, 0) : NULL;
    int32_t sourceIndex = batchInfo != NULL ? batchInfo->index : pExchangeInfo->current;
    SDownstreamSourceNode* pSource = taosArrayGet(pExchangeInfo->pSources, sourceIndex);
    if (!pSource) {
      qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
      pTaskInfo->code = terrno;
      T_LONG_JMP(pTaskInfo->env, pTaskInfo->code);
    }

    if (vgId != 0 && pSource->addr.nodeId != vgId){
      pExchangeInfo->current += 1;
      continue;
    }

    SSourceDataInfo* pDataInfo = taosArrayGet(pExchangeInfo->pSourceDataInfo, pExchangeInfo->current);
    if (!pDataInfo) {
      if (pExchangeInfo->dynamicOp && pExchangeInfo->seqLoadData &&
          (pExchangeInfo->pSourceDataInfo == NULL || taosArrayGetSize(pExchangeInfo->pSourceDataInfo) == 0)) {
        /* The dynamic parameter carried no source this exchange owns: the branch has no data
         * for this batch and must report itself exhausted instead of failing the query. */
        pExchangeInfo->current = totalSources;
        setAllSourcesCompleted(pOperator);
        return TSDB_CODE_SUCCESS;
      }
      qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(terrno));
      pTaskInfo->code = terrno;
      T_LONG_JMP(pTaskInfo->env, pTaskInfo->code);
    }
    pDataInfo->status = EX_SOURCE_DATA_NOT_READY;

    code = isLocalBlockExchangeSource(pSource)
               ? sendLocalBlockFetchDataRequest(pOperator, pExchangeInfo->current)
               : doSendFetchDataRequest(pExchangeInfo, pTaskInfo, pExchangeInfo->current);
    if (code != TSDB_CODE_SUCCESS) {
      qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
      pTaskInfo->code = code;
      T_LONG_JMP(pTaskInfo->env, pTaskInfo->code);
    }

    while (true) {
      recordOpExecBeforeDownstream(pOperator);
      code = exchangeWait(pOperator, pExchangeInfo);
      recordOpExecAfterDownstream(pOperator, 0);

      if (code != TSDB_CODE_SUCCESS || isTaskKilled(pTaskInfo)) {
        T_LONG_JMP(pTaskInfo->env, pTaskInfo->code);
      }

      int64_t currSeqId = atomic_load_64(&pExchangeInfo->seqId);
      if (pDataInfo->seqId != currSeqId) {
        if (pDataInfo->pRsp != NULL) {
          pExchangeInfo->droppedRows += pDataInfo->pRsp->numOfRows;
        }
        ++pExchangeInfo->droppedResponses;
        if (pExchangeInfo->droppedResponses <= 10 || pExchangeInfo->droppedResponses % 1000 == 0) {
          qDebug("%s seq rsp reqId %" PRId64 " mismatch with exchange %p curr seqId %" PRId64
                ", dropped responses:%" PRId64 ", dropped rows:%" PRId64,
                GET_TASKID(pTaskInfo), pDataInfo->seqId, pExchangeInfo, currSeqId,
                pExchangeInfo->droppedResponses, pExchangeInfo->droppedRows);
        }
        clearSourceResponse(pDataInfo);
        continue;
      }

      break;
    }

    streamTimeAlignFlushFetches(pExchangeInfo, pDataInfo);
    if (pDataInfo->code != TSDB_CODE_SUCCESS) {
      qError("%s vgId:%d, clientId:0x%" PRIx64 " taskID:0x%" PRIx64 " execId:%d error happens, code:%s",
             GET_TASKID(pTaskInfo), pSource->addr.nodeId, pSource->clientId, pSource->taskId, pSource->execId,
             tstrerror(pDataInfo->code));
      pOperator->pTaskInfo->code = pDataInfo->code;
      copySourceExtErrMsg(pOperator->pTaskInfo, pDataInfo);
      return pOperator->pTaskInfo->code;
    }

    SRetrieveTableRsp*   pRsp = pDataInfo->pRsp;
    SLoadRemoteDataInfo* pLoadInfo = &pExchangeInfo->loadInfo;

    if (hasRunnerFetchFrame(pRsp->streamBlockType)) {
      code = TSDB_CODE_INVALID_MSG;
      QUERY_CHECK_CODE(code, lino, _return);
    }

    if (pRsp->numOfRows == 0) {
      if (!pRsp->completed) {
        qDebug("%s empty fetch response without completion, source:%d, shard:%d, blocks:%d, rowsOfSource:%" PRIu64,
              GET_TASKID(pTaskInfo), pDataInfo->index, pSource->outputShardId, pRsp->numOfBlocks, pDataInfo->totalRows);
      }
      qDebug("exhausted %p,%s vgId:%d, clientId:0x%" PRIx64 " taskID:0x%" PRIx64
             " execId:%d %d of total completed, rowsOfSource:%" PRIu64 ", totalRows:%" PRIu64 " try next", pDataInfo,
             GET_TASKID(pTaskInfo), pSource->addr.nodeId, pSource->clientId, pSource->taskId, pSource->execId,
             pExchangeInfo->current + 1, pDataInfo->totalRows, pLoadInfo->totalRows);

      pDataInfo->status = EX_SOURCE_DATA_EXHAUSTED;
      if (isVstbScan(pDataInfo) || isVstbTagScan(pDataInfo)) {
        pExchangeInfo->current = totalSources;
      } else {
        pExchangeInfo->current += 1;
      }
      clearSourceResponse(pDataInfo);
      continue;
    }

    code = doExtractResultBlocks(pExchangeInfo, pDataInfo, pTaskInfo->pStreamRuntimeInfo);
    QUERY_CHECK_CODE(code, lino, _return);

    SRetrieveTableRsp* pRetrieveRsp = pDataInfo->pRsp;
    if (pRsp->completed == 1) {
      qDebug("exhausted %p,%s fetch msg rsp from vgId:%d, clientId:0x%" PRIx64 " taskId:0x%" PRIx64 " execId:%d numOfRows:%" PRId64
             ", rowsOfSource:%" PRIu64 ", totalRows:%" PRIu64 ", totalBytes:%" PRIu64 " try next %d/%" PRIzu, pDataInfo,
             GET_TASKID(pTaskInfo), pSource->addr.nodeId, pSource->clientId, pSource->taskId, pSource->execId,
             pRetrieveRsp->numOfRows, pDataInfo->totalRows, pLoadInfo->totalRows, pLoadInfo->totalSize,
             pExchangeInfo->current + 1, totalSources);

      pDataInfo->status = EX_SOURCE_DATA_EXHAUSTED;
      if (isVstbScan(pDataInfo)) {
        pExchangeInfo->current = totalSources;
      } else {
        pExchangeInfo->current += 1;
      }
    } else {
      qDebug("%s fetch msg rsp from vgId:%d, clientId:0x%" PRIx64 " taskId:0x%" PRIx64 " execId:%d numOfRows:%" PRId64
             ", totalRows:%" PRIu64 ", totalBytes:%" PRIu64,
             GET_TASKID(pTaskInfo), pSource->addr.nodeId, pSource->clientId, pSource->taskId, pSource->execId,
             pRetrieveRsp->numOfRows, pLoadInfo->totalRows, pLoadInfo->totalSize);
    }
    updateLoadRemoteInfo(pLoadInfo, pRetrieveRsp->numOfRows, pRetrieveRsp->compLen, startTs, pOperator);
    streamTimeAlignRecordRows(pExchangeInfo, pDataInfo, pRetrieveRsp->numOfRows, pRetrieveRsp->compLen);
    pDataInfo->totalRows += pRetrieveRsp->numOfRows;

    clearSourceResponse(pDataInfo);
    if (!sourceBatch && pExchangeInfo->dynamicOp && pExchangeInfo->seqLoadData) {
      taosArrayClearEx(pExchangeInfo->pSourceDataInfo, clearVtbScanDataInfo);

      void*   data = NULL;
      int32_t iter = 0;
      while ((data = tSimpleHashIterate(pExchangeInfo->pHashSources, data, &iter))) {
        ((SExchangeSrcIndex*)data)->inUseIdx = -1;
      }
    }
    return TSDB_CODE_SUCCESS;
  }

_return:
  pTaskInfo->code = code;
  qError("%s %s failed at line %d since %s", GET_TASKID(pTaskInfo), __func__, lino, tstrerror(code));
  return code;
}

static int32_t loadTagListFromBasicParam(SSourceDataInfo* pDataInfo, SExchangeOperatorBasicParam* pBasicParam) {
  int32_t  code = TSDB_CODE_SUCCESS;
  int32_t  lino = 0;
  STagVal  dstTag;
  bool     needFree = false;

  QUERY_CHECK_NULL(pDataInfo, code, lino, _return, TSDB_CODE_INVALID_PARA);
  QUERY_CHECK_NULL(pBasicParam, code, lino, _return, TSDB_CODE_INVALID_PARA);
  QUERY_CHECK_CONDITION(DYN_TYPE_EXCHANGE_PARAM == pBasicParam->paramType, code, lino, _return,
                        TSDB_CODE_INVALID_PARA);

  if (pDataInfo->tagList) {
    taosArrayDestroyEx(pDataInfo->tagList, destroyTagVal);
    pDataInfo->tagList = NULL;
  }

  if (pBasicParam->tagList) {
    pDataInfo->tagList = taosArrayInit(1, sizeof(STagVal));
    QUERY_CHECK_NULL(pDataInfo->tagList, code, lino, _return, terrno);

    for (int32_t i = 0; i < taosArrayGetSize(pBasicParam->tagList); ++i) {
      STagVal *pSrcTag = (STagVal*)taosArrayGet(pBasicParam->tagList, i);
      QUERY_CHECK_NULL(pSrcTag, code, lino, _return, terrno);
      dstTag = (STagVal){0};
      dstTag.type = pSrcTag->type;
      dstTag.cid = pSrcTag->cid;
      if (IS_VAR_DATA_TYPE(pSrcTag->type)) {
        dstTag.nData = pSrcTag->nData;
        if (NULL != pSrcTag->pData && pSrcTag->nData > 0 && pSrcTag->nData != UINT32_MAX) {
          dstTag.pData = taosMemoryMalloc(dstTag.nData);
          QUERY_CHECK_NULL(dstTag.pData, code, lino, _return, terrno);
          needFree = true;
          memcpy(dstTag.pData, pSrcTag->pData, dstTag.nData);
        }
      } else {
        dstTag.i64 = pSrcTag->i64;
      }

      QUERY_CHECK_NULL(taosArrayPush(pDataInfo->tagList, &dstTag), code, lino, _return, terrno);
      needFree = false;
    }
  } else {
    pDataInfo->tagList = NULL;
  }

  return code;
_return:
  if (needFree) {
    taosMemoryFreeClear(dstTag.pData);
  }
  qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  return code;
}

/*
 * Duplicate layered sysscan requests from exchange basic param.
 *
 * @param pDataInfo   exchange source runtime slot
 * @param pBasicParam exchange basic param
 *
 * @return TSDB_CODE_SUCCESS on success, otherwise an error code
 */
static int32_t loadSysScanReqsFromBasicParam(SSourceDataInfo* pDataInfo, SExchangeOperatorBasicParam* pBasicParam) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  if (pBasicParam->paramType != DYN_TYPE_EXCHANGE_PARAM) {
    qError("%s failed since invalid exchange operator param type %d", __func__, pBasicParam->paramType);
    return TSDB_CODE_INVALID_PARA;
  }

  taosArrayDestroy(pDataInfo->sysScanReqs);
  pDataInfo->sysScanReqs = NULL;
  pDataInfo->streamVtableRootLookup = pBasicParam->streamVtableRootLookup;

  if (pBasicParam->sysScanReqs != NULL) {
    pDataInfo->sysScanReqs = taosArrayDup(pBasicParam->sysScanReqs, NULL);
    QUERY_CHECK_NULL(pDataInfo->sysScanReqs, code, lino, _return, terrno);
  }

  return code;

_return:
  qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  return code;
}

int32_t loadBatchColMapFromBasicParam(SSourceDataInfo* pDataInfo, SExchangeOperatorBasicParam* pBasicParam) {
  int32_t     code = TSDB_CODE_SUCCESS;
  int32_t     lino = 0;
  SOrgTbInfo  dstOrgTbInfo = {0};

  if (pBasicParam->paramType != DYN_TYPE_EXCHANGE_PARAM) {
    qError("%s failed since invalid exchange operator param type %d",
      __func__, pBasicParam->paramType);
    return TSDB_CODE_INVALID_PARA;
  }

  if (pBasicParam->batchOrgTbInfo) {
    pDataInfo->batchOrgTbInfo = taosArrayInit(1, sizeof(SOrgTbInfo));
    QUERY_CHECK_NULL(pDataInfo->batchOrgTbInfo, code, lino, _return, terrno);

    for (int32_t i = 0; i < taosArrayGetSize(pBasicParam->batchOrgTbInfo); ++i) {
      SOrgTbInfo* pSrcOrgTbInfo = taosArrayGet(pBasicParam->batchOrgTbInfo, i);
      QUERY_CHECK_NULL(pSrcOrgTbInfo, code, lino, _return, terrno);

      dstOrgTbInfo = (SOrgTbInfo){0};
      dstOrgTbInfo.vgId = pSrcOrgTbInfo->vgId;
      tstrncpy(dstOrgTbInfo.tbName, pSrcOrgTbInfo->tbName, TSDB_TABLE_FNAME_LEN);
      dstOrgTbInfo.srcPrecision = pSrcOrgTbInfo->srcPrecision;
      dstOrgTbInfo.dstPrecision = pSrcOrgTbInfo->dstPrecision;

      dstOrgTbInfo.colMap = taosArrayDup(pSrcOrgTbInfo->colMap, NULL);
      QUERY_CHECK_NULL(dstOrgTbInfo.colMap, code, lino, _return, terrno);

      if (taosArrayPush(pDataInfo->batchOrgTbInfo, &dstOrgTbInfo) == NULL) {
        taosArrayDestroy(dstOrgTbInfo.colMap);
        dstOrgTbInfo = (SOrgTbInfo){0};
        code = terrno;
        goto _return;
      }
      dstOrgTbInfo = (SOrgTbInfo){0};
    }
  } else {
    pBasicParam->batchOrgTbInfo = NULL;
  }

  return code;
_return:
  if (dstOrgTbInfo.colMap != NULL) {
    taosArrayDestroy(dstOrgTbInfo.colMap);
    dstOrgTbInfo.colMap = NULL;
  }
  if (pDataInfo->batchOrgTbInfo != NULL) {
    taosArrayDestroyEx(pDataInfo->batchOrgTbInfo, destroySOrgTbInfo);
    pDataInfo->batchOrgTbInfo = NULL;
  }
  qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  return code;
}

int32_t addSingleExchangeSource(SOperatorInfo* pOperator,
                                SExchangeOperatorBasicParam* pBasicParam) {
  if (pBasicParam->paramType != DYN_TYPE_EXCHANGE_PARAM) {
    qWarn("%s, %s found invalid exchange operator param type %d",
      GET_TASKID(pOperator->pTaskInfo), __func__, pBasicParam->paramType);
    return TSDB_CODE_SUCCESS;
  }

  int32_t            code = TSDB_CODE_SUCCESS;
  int32_t            lino = 0;
  SExchangeInfo*     pExchangeInfo = pOperator->info;
  if (pBasicParam->srcOpType == QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN ||
      pBasicParam->srcOpType == QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN) {
    pExchangeInfo->readerSrcOpType = pBasicParam->srcOpType;
  }
  SExchangeSrcIndex* pIdx = tSimpleHashGet(pExchangeInfo->pHashSources, &pBasicParam->vgId, sizeof(pBasicParam->vgId));

  if (NULL == pIdx) {
    if (pBasicParam->isNewDeployed) {
      SDownstreamSourceNode *pNode = NULL;
      code = nodesCloneNode((SNode*)&pBasicParam->newDeployedSrc, (SNode**)&pNode);
      QUERY_CHECK_CODE(code, lino, _return);

      SExchangePhysiNode* pExchange = (SExchangePhysiNode*)pOperator->pPhyNode;
      code = nodesListMakeStrictAppend(&pExchange->pSrcEndPoints, (SNode*)pNode);
      QUERY_CHECK_CODE(code, lino, _return);

      void* tmp = taosArrayPush(pExchangeInfo->pSources, pNode);
      QUERY_CHECK_NULL(tmp, code, lino, _return, terrno);

      // keep pFetchRpcHandles parallel with pSources so the new source's index is in range
      // when doSendFetchDataRequest stores its transporter handle.
      if (pExchangeInfo->pFetchRpcHandles) {
        int64_t initRpcHandle = 0;
        QUERY_CHECK_NULL(taosArrayPush(pExchangeInfo->pFetchRpcHandles, &initRpcHandle), code, lino, _return, terrno);
      }

      SExchangeSrcIndex idx = {.srcIdx = taosArrayGetSize(pExchangeInfo->pSources) - 1, .inUseIdx = -1};
      code = tSimpleHashPut(pExchangeInfo->pHashSources, &pNode->addr.nodeId, sizeof(pNode->addr.nodeId), &idx, sizeof(idx));
      if (pExchangeInfo->pHashSources) {
        QUERY_CHECK_CODE(code, lino, _return);
      }
      pIdx = tSimpleHashGet(pExchangeInfo->pHashSources, &pBasicParam->vgId, sizeof(pBasicParam->vgId));
      QUERY_CHECK_NULL(pIdx, code, lino, _return, TSDB_CODE_INVALID_PARA);
    } else if (pBasicParam->type == EX_SRC_TYPE_VSTB_SCAN) {
      qDebug("%s vgroup:%d is missing from the query plan, "
             "request metadata refresh",
             GET_TASKID(pOperator->pTaskInfo), pBasicParam->vgId);
      return TSDB_CODE_VTABLE_DATA_SRC_EP_MISS;
    } else if (pBasicParam->type == EX_SRC_TYPE_VSTB_TS_SCAN || pBasicParam->type == EX_SRC_TYPE_VSTB_PART_INTERVAL_SCAN ||
               pBasicParam->type == EX_SRC_TYPE_VSTB_SYS_SCAN) {
      // Multi-exchange virtual table paths build each exchange param from the full vg map.
      // If this exchange does not own the current vg source, skip it and let the matching exchange consume it.
      qDebug("addSingleExchangeSource found no existing source for vgId: %d, sourceType:%d, skip it",
             pBasicParam->vgId, pBasicParam->type);
      return TSDB_CODE_SUCCESS;
    } else {
      qError("No exchange source for vgId: %d", pBasicParam->vgId);
      return TSDB_CODE_INVALID_PARA;
    }
  }

  qDebug("start to add single exchange source");

  switch (pBasicParam->type) {
    case EX_SRC_TYPE_VSTB_TS_SCAN:
    case EX_SRC_TYPE_VSTB_WIN_SCAN:
    case EX_SRC_TYPE_VSTB_INTERVAL_SCAN:
    case EX_SRC_TYPE_VSTB_PART_INTERVAL_SCAN:
    case EX_SRC_TYPE_VSTB_AGG_SCAN: {
      if (pIdx->inUseIdx >= taosArrayGetSize(pExchangeInfo->pSourceDataInfo)) {
        pIdx->inUseIdx = -1;
      }

      if (pIdx->inUseIdx < 0) {
        SSourceDataInfo dataInfo = {0};
        dataInfo.status = EX_SOURCE_DATA_NOT_READY;
        dataInfo.taskId = pExchangeInfo->pTaskId;
        dataInfo.index = pIdx->srcIdx;
        dataInfo.groupid = pBasicParam->groupid;
        dataInfo.window = pBasicParam->window;
        dataInfo.isNewParam = pBasicParam->isNewParam;
        code = loadTagListFromBasicParam(&dataInfo, pBasicParam);
        QUERY_CHECK_CODE(code, lino, _return);

        code = loadBatchColMapFromBasicParam(&dataInfo, pBasicParam);
        QUERY_CHECK_CODE(code, lino, _return);

        dataInfo.orgTbInfo = NULL;

        dataInfo.pSrcUidList = taosArrayDup(pBasicParam->uidList, NULL);
        QUERY_CHECK_NULL(dataInfo.pSrcUidList, code, lino, _return, terrno);

        dataInfo.type = pBasicParam->type;
        dataInfo.srcOpType = pBasicParam->srcOpType;
        dataInfo.tableSeq = pBasicParam->tableSeq;

        QUERY_CHECK_NULL(taosArrayPush(pExchangeInfo->pSourceDataInfo, &dataInfo), code, lino, _return, terrno);

        pIdx->inUseIdx = taosArrayGetSize(pExchangeInfo->pSourceDataInfo) - 1;
      } else {
        SSourceDataInfo* pDataInfo = taosArrayGet(pExchangeInfo->pSourceDataInfo, pIdx->inUseIdx);
        QUERY_CHECK_NULL(pDataInfo, code, lino, _return, terrno);

        if (pDataInfo->status == EX_SOURCE_DATA_EXHAUSTED) {
          pDataInfo->status = EX_SOURCE_DATA_NOT_READY;
        }

        pDataInfo->taskId = pExchangeInfo->pTaskId;
        pDataInfo->index = pIdx->srcIdx;
        pDataInfo->window = pBasicParam->window;
        pDataInfo->groupid = pBasicParam->groupid;
        pDataInfo->isNewParam = pBasicParam->isNewParam;

        code = loadTagListFromBasicParam(pDataInfo, pBasicParam);
        QUERY_CHECK_CODE(code, lino, _return);

        if (pDataInfo->batchOrgTbInfo) {
          for (int32_t i = 0; i < taosArrayGetSize(pDataInfo->batchOrgTbInfo); ++i) {
            SOrgTbInfo* pOrgTbInfo = taosArrayGet(pDataInfo->batchOrgTbInfo, i);
            if (pOrgTbInfo) {
              taosArrayDestroy(pOrgTbInfo->colMap);
            }
          }
          taosArrayDestroy(pDataInfo->batchOrgTbInfo);
          pDataInfo->batchOrgTbInfo = NULL;
        }
        code = loadBatchColMapFromBasicParam(pDataInfo, pBasicParam);
        QUERY_CHECK_CODE(code, lino, _return);

        pDataInfo->orgTbInfo = NULL;

        taosArrayDestroy(pDataInfo->pSrcUidList);
        pDataInfo->pSrcUidList = taosArrayDup(pBasicParam->uidList, NULL);
        QUERY_CHECK_NULL(pDataInfo->pSrcUidList, code, lino, _return, terrno);

        pDataInfo->type = pBasicParam->type;
        pDataInfo->srcOpType = pBasicParam->srcOpType;
        pDataInfo->tableSeq = pBasicParam->tableSeq;
      }
      break;
    }
    case EX_SRC_TYPE_VTB_WIN_SCAN:
    case EX_SRC_TYPE_VSTB_TAG_SCAN: {
      SSourceDataInfo dataInfo = {0};
      dataInfo.status = EX_SOURCE_DATA_NOT_READY;
      dataInfo.taskId = pExchangeInfo->pTaskId;
      dataInfo.index = pIdx->srcIdx;
      dataInfo.window = pBasicParam->window;
      dataInfo.groupid = 0;
      dataInfo.orgTbInfo = NULL;
      dataInfo.tagList = NULL;

      dataInfo.pSrcUidList = taosArrayDup(pBasicParam->uidList, NULL);
      QUERY_CHECK_NULL(dataInfo.pSrcUidList, code, lino, _return, terrno);

      dataInfo.isNewParam = false;
      dataInfo.type = pBasicParam->type;
      dataInfo.srcOpType = pBasicParam->srcOpType;
      dataInfo.tableSeq = pBasicParam->tableSeq;

      taosArrayClearEx(pExchangeInfo->pSourceDataInfo, clearVtbScanDataInfo);
      QUERY_CHECK_NULL(taosArrayPush(pExchangeInfo->pSourceDataInfo, &dataInfo), code, lino, _return, terrno);
      break;
    }
    case EX_SRC_TYPE_VSTB_SOURCE_BATCH_SCAN: {
      SSourceDataInfo dataInfo = {.status = EX_SOURCE_DATA_NOT_READY,
                                  .taskId = pExchangeInfo->pTaskId,
                                  .index = pIdx->srcIdx,
                                  .window = pBasicParam->window,
                                  .isNewParam = pBasicParam->isNewParam,
                                  .type = pBasicParam->type,
                                  .srcOpType = pBasicParam->srcOpType};
      code = loadBatchColMapFromBasicParam(&dataInfo, pBasicParam);
      QUERY_CHECK_CODE(code, lino, _return);
      taosArrayClearEx(pExchangeInfo->pSourceDataInfo, clearVtbScanDataInfo);
      if (taosArrayPush(pExchangeInfo->pSourceDataInfo, &dataInfo) == NULL) {
        clearVtbScanDataInfo(&dataInfo);
        QUERY_CHECK_CODE(code = terrno, lino, _return);
      }
      break;
    }
    case EX_SRC_TYPE_VSTB_SCAN: {
      SSourceDataInfo dataInfo = {0};
      dataInfo.status = EX_SOURCE_DATA_NOT_READY;
      dataInfo.taskId = pExchangeInfo->pTaskId;
      dataInfo.index = pIdx->srcIdx;
      dataInfo.window = pBasicParam->window;
      dataInfo.groupid = 0;
      dataInfo.isNewParam = pBasicParam->isNewParam;
      dataInfo.dynShardId = pBasicParam->outputShardId;
      dataInfo.tagList = NULL;
      dataInfo.orgTbInfo = taosMemoryMalloc(sizeof(SOrgTbInfo));
      QUERY_CHECK_NULL(dataInfo.orgTbInfo, code, lino, _return, terrno);
      dataInfo.orgTbInfo->vgId = pBasicParam->orgTbInfo->vgId;
      tstrncpy(dataInfo.orgTbInfo->tbName, pBasicParam->orgTbInfo->tbName, TSDB_TABLE_FNAME_LEN);
      dataInfo.orgTbInfo->srcPrecision = pBasicParam->orgTbInfo->srcPrecision;
      dataInfo.orgTbInfo->dstPrecision = pBasicParam->orgTbInfo->dstPrecision;
      dataInfo.orgTbInfo->colMap = taosArrayDup(pBasicParam->orgTbInfo->colMap, NULL);
      QUERY_CHECK_NULL(dataInfo.orgTbInfo->colMap, code, lino, _return, terrno);

      dataInfo.pSrcUidList = taosArrayDup(pBasicParam->uidList, NULL);
      QUERY_CHECK_NULL(dataInfo.pSrcUidList, code, lino, _return, terrno);

      dataInfo.type = pBasicParam->type;
      dataInfo.srcOpType = pBasicParam->srcOpType;
      dataInfo.tableSeq = pBasicParam->tableSeq;

      taosArrayClearEx(pExchangeInfo->pSourceDataInfo, clearVtbScanDataInfo);
      QUERY_CHECK_NULL( taosArrayPush(pExchangeInfo->pSourceDataInfo, &dataInfo), code, lino, _return, terrno);
      break;
    }
    case EX_SRC_TYPE_VSTB_SYS_SCAN: {
      if (pIdx->inUseIdx < 0) {
        SSourceDataInfo dataInfo = {0};
        dataInfo.status = EX_SOURCE_DATA_NOT_READY;
        dataInfo.taskId = pExchangeInfo->pTaskId;
        dataInfo.index = pIdx->srcIdx;
        dataInfo.window = pBasicParam->window;
        dataInfo.groupid = 0;
        dataInfo.isNewParam = pBasicParam->isNewParam;
        dataInfo.dynShardId = pBasicParam->outputShardId;
        dataInfo.tagList = NULL;
        dataInfo.orgTbInfo = NULL;
        dataInfo.batchOrgTbInfo = NULL;
        dataInfo.pSrcUidList = NULL;

        code = loadSysScanReqsFromBasicParam(&dataInfo, pBasicParam);
        QUERY_CHECK_CODE(code, lino, _return);

        dataInfo.type = pBasicParam->type;
        dataInfo.srcOpType = pBasicParam->srcOpType;
        dataInfo.tableSeq = pBasicParam->tableSeq;

        QUERY_CHECK_NULL(taosArrayPush(pExchangeInfo->pSourceDataInfo, &dataInfo), code, lino, _return, terrno);
        pIdx->inUseIdx = taosArrayGetSize(pExchangeInfo->pSourceDataInfo) - 1;
      } else {
        SSourceDataInfo* pDataInfo = taosArrayGet(pExchangeInfo->pSourceDataInfo, pIdx->inUseIdx);
        QUERY_CHECK_NULL(pDataInfo, code, lino, _return, terrno);

        if (pDataInfo->status == EX_SOURCE_DATA_EXHAUSTED) {
          pDataInfo->status = EX_SOURCE_DATA_NOT_READY;
        }

        pDataInfo->taskId = pExchangeInfo->pTaskId;
        pDataInfo->index = pIdx->srcIdx;
        pDataInfo->window = pBasicParam->window;
        pDataInfo->groupid = 0;
        pDataInfo->isNewParam = pBasicParam->isNewParam;
        pDataInfo->dynShardId = pBasicParam->outputShardId;
        pDataInfo->tagList = NULL;
        pDataInfo->orgTbInfo = NULL;
        pDataInfo->batchOrgTbInfo = NULL;
        pDataInfo->pSrcUidList = NULL;

        code = loadSysScanReqsFromBasicParam(pDataInfo, pBasicParam);
        QUERY_CHECK_CODE(code, lino, _return);

        pDataInfo->type = pBasicParam->type;
        pDataInfo->srcOpType = pBasicParam->srcOpType;
        pDataInfo->tableSeq = pBasicParam->tableSeq;
      }
      break;
    }
    case EX_SRC_TYPE_STB_JOIN_SCAN:
    default: {
      if (pIdx->inUseIdx < 0) {
        SSourceDataInfo dataInfo = {0};
        dataInfo.status = EX_SOURCE_DATA_NOT_READY;
        dataInfo.taskId = pExchangeInfo->pTaskId;
        dataInfo.index = pIdx->srcIdx;
        dataInfo.groupid = 0;
        dataInfo.tagList = NULL;

        dataInfo.pSrcUidList = taosArrayDup(pBasicParam->uidList, NULL);
        QUERY_CHECK_NULL(dataInfo.pSrcUidList, code, lino, _return, terrno);

        dataInfo.isNewParam = false;
        dataInfo.type = pBasicParam->type;
        dataInfo.srcOpType = pBasicParam->srcOpType;
        dataInfo.tableSeq = pBasicParam->tableSeq;
        /* The DQC named the scan shard this fetch reads; -1 keeps the whole-stream fetch. */
        dataInfo.dynShardId = pBasicParam->outputShardId;

        QUERY_CHECK_NULL(taosArrayPush(pExchangeInfo->pSourceDataInfo, &dataInfo), code, lino, _return, terrno);

        pIdx->inUseIdx = taosArrayGetSize(pExchangeInfo->pSourceDataInfo) - 1;
      } else {
        SSourceDataInfo* pDataInfo = taosArrayGet(pExchangeInfo->pSourceDataInfo, pIdx->inUseIdx);
        QUERY_CHECK_NULL(pDataInfo, code, lino, _return, terrno);
        if (pDataInfo->status == EX_SOURCE_DATA_EXHAUSTED) {
          pDataInfo->status = EX_SOURCE_DATA_NOT_READY;
        }

        pDataInfo->tagList = NULL;
        pDataInfo->pSrcUidList = taosArrayDup(pBasicParam->uidList, NULL);
        QUERY_CHECK_NULL(pDataInfo->pSrcUidList, code, lino, _return, terrno);

        pDataInfo->groupid = 0;
        pDataInfo->isNewParam = false;
        pDataInfo->type = pBasicParam->type;
        pDataInfo->srcOpType = pBasicParam->srcOpType;
        pDataInfo->tableSeq = pBasicParam->tableSeq;
        /* The DQC named the scan shard this fetch reads; -1 keeps the whole-stream fetch. */
        pDataInfo->dynShardId = pBasicParam->outputShardId;
      }
      break;
    }
  }

  return code;
_return:
  qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  return code;
}

int32_t addDynamicExchangeSource(SOperatorInfo* pOperator) {
  SExchangeInfo*               pExchangeInfo = pOperator->info;
  int32_t                      code = TSDB_CODE_SUCCESS;
  SExchangeOperatorBasicParam* pBasicParam = NULL;
  SExchangeOperatorParam*      pParam = (SExchangeOperatorParam*)pOperator->pOperatorGetParam->value;
  if (pParam->multiParams) {
    SExchangeOperatorBatchParam* pBatch = (SExchangeOperatorBatchParam*)pOperator->pOperatorGetParam->value;
    int32_t                      iter = 0;
    while (NULL != (pBasicParam = tSimpleHashIterate(pBatch->pBatchs, pBasicParam, &iter))) {
      code = addSingleExchangeSource(pOperator, pBasicParam);
      if (code) {
        return code;
      }
    }
  } else {
    pBasicParam = &pParam->basic;
    code = addSingleExchangeSource(pOperator, pBasicParam);
  }

  freeOperatorParam(pOperator->pOperatorGetParam, OP_GET_PARAM);
  pOperator->pOperatorGetParam = NULL;

  return code;
}

int32_t prepareLoadRemoteData(SOperatorInfo* pOperator) {
  SExchangeInfo* pExchangeInfo = pOperator->info;
  int32_t        code = TSDB_CODE_SUCCESS;
  int32_t        lino = 0;
  
  if ((OPTR_IS_OPENED(pOperator) && !pExchangeInfo->dynamicOp &&
       NULL == pOperator->pOperatorGetParam) ||
      (pExchangeInfo->dynamicOp && NULL == pOperator->pOperatorGetParam)) {
    qDebug("%s, skip prepare, opened:%d, dynamicOp:%d, getParam:%p",
      GET_TASKID(pOperator->pTaskInfo), OPTR_IS_OPENED(pOperator),
      pExchangeInfo->dynamicOp, pOperator->pOperatorGetParam);
    return TSDB_CODE_SUCCESS;
  }

  if (pExchangeInfo->dynamicOp) {
    code = addDynamicExchangeSource(pOperator);
    QUERY_CHECK_CODE(code, lino, _end);
  }

  if (pOperator->status == OP_NOT_OPENED &&
      (pExchangeInfo->dynamicOp && pExchangeInfo->seqLoadData) ||
      IS_STREAM_MODE(pOperator->pTaskInfo)) {
    pExchangeInfo->current = 0;
  }

  if (NULL != pOperator->pOperatorGetParam) {
    SOperatorParam* pGetParam = pOperator->pOperatorGetParam;
    QUERY_CHECK_CONDITION(
        pGetParam->opType == QUERY_NODE_PHYSICAL_PLAN_EXCHANGE &&
            pGetParam->value != NULL,
        code, lino, _end, TSDB_CODE_INVALID_PARA);

    SExchangeOperatorParam* pParam = pGetParam->value;
    // Dynamic query control owns single and batched dynamic parameters.
    // Only early-stop parameters should update Exchange notification state.
    if (!pParam->multiParams &&
        pParam->basic.paramType != DYN_TYPE_EXCHANGE_PARAM) {
      code = storeExchangeNotifyInfo(pOperator);
      QUERY_CHECK_CODE(code, lino, _end);
    }

    if (!pGetParam->reUse) {
      freeOperatorParam(pGetParam, OP_GET_PARAM);
    } else {
      /**
        The param is referenced by getParam, and it will be freed by
        the parent operator after getting next block.
      */
      pGetParam->reUse = false;
    }
    pOperator->pOperatorGetParam = NULL;
  }

  int64_t st = taosGetTimestampUs();

  if (!isVstbSourceBatch(pExchangeInfo) && pExchangeInfo->streamFetchEligible && GET_STM_RTINFO(pOperator->pTaskInfo) &&
      IS_STREAM_SINGLE_GRP(pOperator->pTaskInfo) && !pExchangeInfo->readerGroupRequested) {
    pExchangeInfo->streamFetchActive = true;
    qDebug("%s stream subquery exchange dispatch, sources:%zu", GET_TASKID(pOperator->pTaskInfo),
           taosArrayGetSize(pExchangeInfo->pSources));
  }
  if (pExchangeInfo->streamFetchActive || (!IS_STREAM_MODE(pOperator->pTaskInfo) && !pExchangeInfo->seqLoadData)) {
    code = prepareConcurrentlyLoad(pOperator);
    QUERY_CHECK_CODE(code, lino, _end);
    pExchangeInfo->openedTs = taosGetTimestampUs();
  }

  OPTR_SET_OPENED(pOperator);
  qDebug("%s prepare load complete", pOperator->pTaskInfo->id.str);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    pOperator->pTaskInfo->code = code;
    T_LONG_JMP(pOperator->pTaskInfo->env, code);
  }
  return code;
}

int32_t handleLimitOffset(SOperatorInfo* pOperator, SLimitInfo* pLimitInfo, SSDataBlock* pBlock, bool holdDataInBuf) {
  SExecTaskInfo* pTaskInfo = pOperator->pTaskInfo;

  if (pLimitInfo->remainGroupOffset > 0) {
    if (pLimitInfo->currentGroupId == 0) {  // it is the first group
      pLimitInfo->currentGroupId = pBlock->info.id.groupId;
      blockDataCleanup(pBlock);
      return PROJECT_RETRIEVE_CONTINUE;
    } else if (pLimitInfo->currentGroupId != pBlock->info.id.groupId) {
      // now it is the data from a new group
      pLimitInfo->remainGroupOffset -= 1;

      // ignore data block in current group
      if (pLimitInfo->remainGroupOffset > 0) {
        blockDataCleanup(pBlock);
        return PROJECT_RETRIEVE_CONTINUE;
      }
    }

    // set current group id of the project operator
    pLimitInfo->currentGroupId = pBlock->info.id.groupId;
  }

  // here check for a new group data, we need to handle the data of the previous group.
  if (pLimitInfo->currentGroupId != 0 && pLimitInfo->currentGroupId != pBlock->info.id.groupId) {
    pLimitInfo->numOfOutputGroups += 1;
    if ((pLimitInfo->slimit.limit > 0) && (pLimitInfo->slimit.limit <= pLimitInfo->numOfOutputGroups)) {
      pOperator->status = OP_EXEC_DONE;
      blockDataCleanup(pBlock);

      return PROJECT_RETRIEVE_DONE;
    }

    // reset the value for a new group data
    resetLimitInfoForNextGroup(pLimitInfo);
    // existing rows that belongs to previous group.
    if (pBlock->info.rows > 0) {
      return PROJECT_RETRIEVE_DONE;
    }
  }

  // here we reach the start position, according to the limit/offset requirements.

  // set current group id
  pLimitInfo->currentGroupId = pBlock->info.id.groupId;

  bool limitReached = applyLimitOffset(pLimitInfo, pBlock, pTaskInfo);
  if (pBlock->info.rows == 0) {
    return PROJECT_RETRIEVE_CONTINUE;
  } else {
    if (limitReached && (pLimitInfo->slimit.limit > 0 && pLimitInfo->slimit.limit <= pLimitInfo->numOfOutputGroups)) {
      setOperatorCompleted(pOperator);
      return PROJECT_RETRIEVE_DONE;
    }
  }

  // todo optimize performance
  // If there are slimit/soffset value exists, multi-round result can not be packed into one group, since the
  // they may not belong to the same group the limit/offset value is not valid in this case.
  if ((!holdDataInBuf) || (pBlock->info.rows >= pOperator->resultInfo.threshold) || hasSlimitOffsetInfo(pLimitInfo)) {
    return PROJECT_RETRIEVE_DONE;
  } else {  // not full enough, continue to accumulate the output data in the buffer.
    return PROJECT_RETRIEVE_CONTINUE;
  }
}

static int32_t exchangeWait(SOperatorInfo* pOperator, SExchangeInfo* pExchangeInfo) {
  SExecTaskInfo* pTask = pOperator->pTaskInfo;
  int32_t        code = TSDB_CODE_SUCCESS;
  void*                pBlockingStatsParam = NULL;
  FStreamBlockingStats blockingStatsFp = NULL;
  if (pTask->pWorkerCb) {
    code = pTask->pWorkerCb->beforeBlocking(pTask->pWorkerCb->pPool);
    if (code != TSDB_CODE_SUCCESS) {
      pTask->code = code;
      return pTask->code;
    }
  }

  if (pTask->pStreamRuntimeInfo != NULL) {
    pBlockingStatsParam = pTask->pStreamRuntimeInfo->pBlockingStatsParam;
    blockingStatsFp = pTask->pStreamRuntimeInfo->blockingStatsFp;
  }
  if (blockingStatsFp != NULL) {
    blockingStatsFp(pBlockingStatsParam, true);
  }
  code = tsem_wait(&pExchangeInfo->ready);
  if (blockingStatsFp != NULL) {
    blockingStatsFp(pBlockingStatsParam, false);
  }
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
    pTask->code = code;
    return pTask->code;
  }

  if (pTask->pWorkerCb) {
    code = pTask->pWorkerCb->afterRecoverFromBlocking(pTask->pWorkerCb->pPool);
    if (code != TSDB_CODE_SUCCESS) {
      pTask->code = code;
      return pTask->code;
    }
  }
  return TSDB_CODE_SUCCESS;
}
