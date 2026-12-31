/*
 * Copyright (c) 2021 TAOS Data, Inc. <jhtao@taosdata.com>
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

#include "qworker.h"

#include <math.h>

#include "dataSinkMgt.h"
#include "executor.h"
#include "extConnector.h"
#include "functionMgt.h"
#include "planner.h"
#include "query.h"
#include "qwInt.h"
#include "qwSubQPreproc.h"
#include "qwMsg.h"
#include "tcommon.h"
#include "tdatablock.h"
#include "tglobal.h"
#include "tmsg.h"
#include "tname.h"
#include "ttime.h"
#if defined(BUILD_TEST)
#include "ttestgate.h"
#endif

/* Local dynamic-shard fetch lifecycle traces; enabled with TSDB_TRACE_PQF. */
#define QW_TRACE_PQF(param, ...)                                                                              \
  do {                                                                                                        \
    if (getenv("TSDB_TRACE_PQF") != NULL)                                                                     \
      qDebug("QID:0x%" PRIx64 ", SID:%" PRId64 ", CID:0x%" PRIx64 ", TID:0x%" PRIx64 ", EID:%d " param, qId,   \
            sId, cId, tId, eId, __VA_ARGS__);                                                                 \
  } while (0)
#define QW_TRACE_PQF0(...) \
  do {                     \
    if (getenv("TSDB_TRACE_PQF") != NULL) qDebug(__VA_ARGS__); \
  } while (0)

static bool qwShardFetchWalkQuiet(SQWTaskCtx *ctx, int64_t seqBefore, int32_t ownWalk);
static int32_t qwProcessPendingShardFetches(QW_FPARAMS_DEF, SQWTaskCtx *ctx, uint64_t sinkFlags);

/* Portable signed overflow checks for the shard-range arithmetic. The GCC builtins used here
 * before do not exist on MSVC, where they surface as unresolved symbols at link time. */
static bool qwMulOverflowI64(int64_t a, int64_t b, int64_t *pResult) {
  if (a > 0) {
    if (b > 0) {
      if (a > INT64_MAX / b) return true;
    } else if (b < INT64_MIN / a) {
      return true;
    }
  } else if (a < 0) {
    if (b > 0) {
      if (a < INT64_MIN / b) return true;
    } else if (b != 0 && a < INT64_MAX / b) {
      return true;
    }
  }
  *pResult = a * b;
  return false;
}

/* total * i / paraCount without a 128-bit product: split total into quotient and remainder,
 * both products stay below 2^62 for an int32 paraCount. All inputs are non-negative. */
static FORCE_INLINE int64_t qwScaledWindowIndex(int64_t total, int64_t i, int32_t paraCount) {
  int64_t whole = total / paraCount;
  int64_t rest = total % paraCount;
  return whole * i + (rest * i) / paraCount;
}

/* floor(a * b / d) for unsigned 64-bit inputs and d <= INT64_MAX, using 32-bit limbs and
 * long division so it stays portable to MSVC (which has no __int128). */
static uint64_t qwMulDivFloorU64(uint64_t a, uint64_t b, uint64_t d) {
  uint64_t a0 = (uint32_t)a;
  uint64_t a1 = a >> 32;
  uint64_t b0 = (uint32_t)b;
  uint64_t b1 = b >> 32;
  uint64_t p00 = a0 * b0;
  uint64_t p01 = a0 * b1;
  uint64_t p10 = a1 * b0;
  uint64_t p11 = a1 * b1;
  uint64_t mid = (p00 >> 32) + (p01 & 0xffffffffULL) + (p10 & 0xffffffffULL);
  uint64_t lo = (p00 & 0xffffffffULL) | (mid << 32);
  uint64_t hi = p11 + (p01 >> 32) + (p10 >> 32) + (mid >> 32);

  uint64_t q = 0;
  uint64_t rem = 0;
  for (int32_t i = 127; i >= 0; --i) {
    uint64_t bit = i >= 64 ? ((hi >> (i - 64)) & 1ULL) : ((lo >> i) & 1ULL);
    uint64_t cur = (rem << 1) | bit;
    if (cur >= d) {
      cur -= d;
      if (i < 64) q |= (1ULL << i);
    }
    rem = cur;
  }
  return q;
}

static bool qwAddOverflowI64(int64_t a, int64_t b, int64_t *pResult) {
  if ((b > 0 && a > INT64_MAX - b) || (b < 0 && a < INT64_MIN - b)) {
    return true;
  }
  *pResult = a + b;
  return false;
}

#ifndef _GRANT
int32_t grantCheckQuery(uint32_t tsGrantVal, const SSubplan *pSubplan) { return TSDB_CODE_SUCCESS; }
#endif

SQWorkerMgmt gQwMgmt = {
    .lock = 0,
    .qwRef = -1,
    .qwNum = 0,
};

TdThreadOnce gQueryPoolInit = PTHREAD_ONCE_INIT;
SQueryMgmt   gQueryMgmt = {0};

static TdThreadOnce gCqStartupIdOnce = PTHREAD_ONCE_INIT;
static int64_t      gCqStartupId = 0;
static int64_t      gCqStartupSeq = 0;

static int32_t qwDecodeCorrelationTemplates(const SQWMsg* pMsg, SNodeListNode** ppTemplates);
static int32_t qwDecodeCorrelationTimeInit(const SQWMsg* pMsg, SNode** ppNode);

static void qwInitCqStartupId(void) {
  uint64_t timestamp = (uint64_t)taosGetTimestampUs();
  uint64_t pid = (uint64_t)(uint32_t)taosGetPId();
  uint64_t id = timestamp ^ (pid << 32);
  gCqStartupId = (int64_t)(id & INT64_MAX);
  if (gCqStartupId == 0) {
    gCqStartupId = 1;
  }
}

int64_t qWorkerGetCqStartupId(void) {
  (void)taosThreadOnce(&gCqStartupIdOnce, qwInitCqStartupId);
  return gCqStartupId;
}

static int64_t qwNewCqStartupId(void) {
  uint64_t timestamp = (uint64_t)taosGetTimestampUs();
  uint64_t pid = (uint64_t)(uint32_t)taosGetPId();
  uint64_t seq = (uint64_t)atomic_add_fetch_64(&gCqStartupSeq, 1);
  uint64_t id = timestamp ^ (pid << 32) ^ (seq << 17);
  int64_t result = (int64_t)(id & INT64_MAX);
  return result == 0 ? 1 : result;
}

int64_t qWorkerGetCqStartupIdFor(void *qWorkerMgmt) {
  SQWorker *mgmt = qWorkerMgmt;
  return mgmt == NULL ? 0 : mgmt->cqStartupId;
}

static int32_t qwCqNodeType(int8_t nodeType) {
  switch (nodeType) {
    case NODE_TYPE_VNODE:
      return CQ_WORKER_NODE_VNODE;
    case NODE_TYPE_QNODE:
      return CQ_WORKER_NODE_QNODE;
    case NODE_TYPE_SNODE:
      return CQ_WORKER_NODE_SNODE;
    case NODE_TYPE_MNODE:
      return CQ_WORKER_NODE_MNODE;
    case NODE_TYPE_CLIENT:
      return CQ_WORKER_NODE_CLIENT;
    default:
      return 0;
  }
}

/* Diagnostic sequence for the per-fetch response build phases (TSDB_FETCH_LAT). */
static int64_t  g_fetchSeq = 0;
static threadlocal int64_t t_fetchSeq = 0;

#define QW_MAX_ADMITTED_PARAS 64
static int32_t qwSendQueryRsp(QW_FPARAMS_DEF, int32_t msgType, SQWTaskCtx* ctx, int32_t rspCode, bool quickRsp);
static int32_t qwValidatePreprocessSnapshotForTableList(const SQWorker* mgmt, const SQWTaskCtx* ctx,
                                                        const void* pTableList);
static int32_t qwInitLocalFetchReady(SQWTaskCtx* ctx);
static int32_t qwNotifyLocalFetch(SQWTaskCtx* ctx);

static int32_t qwGetParaWorkerCount(const SQWorker* mgmt) {
  if (NULL == mgmt) return 0;
  switch (mgmt->nodeType) {
    case NODE_TYPE_VNODE:
      return tsNumOfVnodeQueryThreads;
    case NODE_TYPE_QNODE:
      return tsNumOfQnodeQueryThreads;
    case NODE_TYPE_MNODE:
      return tsNumOfMnodeQueryThreads;
    default:
      qError("%s invalid node type:%d", __func__, mgmt->nodeType);
      return 0;
  }
}

static void qwCqReplaceReplyConn(SQWTaskCtx* ctx, const SRpcHandleInfo* conn) {
  if (ctx == NULL || conn == NULL) {
    return;
  }
  if (ctx->cqReplyConnInfo.handle != NULL &&
      (ctx->cqReplyConnInfo.handle != conn->handle || ctx->cqReplyConnInfo.refId != conn->refId)) {
    tmsgReleaseHandle(&ctx->cqReplyConnInfo, TAOS_CONN_SERVER, 0);
  }
  ctx->cqReplyConnInfo = *conn;
}

int32_t qWorkerGetCqCapability(void *qWorkerMgmt, int8_t nodeType, int32_t nodeId,
                               uint64_t requiredCapabilities, SCqWorkerCapabilityRsp *response) {
  if (qWorkerMgmt == NULL || response == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  SQWorker *mgmt = qWorkerMgmt;
  bool validNodeId = (nodeType == CQ_WORKER_NODE_VNODE && nodeId > 0) ||
                     (nodeType == CQ_WORKER_NODE_MNODE && nodeId > 0) ||
                     (nodeType == CQ_WORKER_NODE_QNODE && nodeId == QNODE_HANDLE) ||
                     (nodeType == CQ_WORKER_NODE_CLIENT && nodeId == CLIENT_HANDLE);
  if (qwCqNodeType(mgmt->nodeType) != nodeType || !validNodeId) {
    return TSDB_CODE_TMQ_CQ_STALE_STATE;
  }

  const uint64_t capabilities = CQ_CAPABILITY_QUERY_EXECUTION;
  if ((requiredCapabilities & ~capabilities) != 0) {
    return TSDB_CODE_TMQ_CQ_NOT_SUPPORTED;
  }

  *response = (SCqWorkerCapabilityRsp){
      .protocolVersion = CQ_PROTOCOL_VERSION,
      .capabilities = capabilities,
      .nodeType = nodeType,
      .nodeId = nodeId,
      .startupId = mgmt->cqStartupId,
  };
  return TSDB_CODE_SUCCESS;
}

int32_t qWorkerValidateCqQuery(void *qWorkerMgmt, const SSubQueryMsg *message) {
  if (message == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (message->cqMode == CQ_QUERY_MODE_NONE) {
    return TSDB_CODE_SUCCESS;
  }
  if (qWorkerMgmt == NULL || message->cqMode != CQ_QUERY_MODE_DISPATCH ||
      message->cqVersion != CQ_PROTOCOL_VERSION || message->cqStartupId == 0 ||
      (message->cqOriginalMsgType != TDMT_SCH_QUERY &&
       message->cqOriginalMsgType != TDMT_SCH_MERGE_QUERY) ||
      message->cqStartupId != ((SQWorker *)qWorkerMgmt)->cqStartupId) {
    return TSDB_CODE_TMQ_CQ_STALE_STATE;
  }
  return TSDB_CODE_SUCCESS;
}

int32_t qWorkerValidateCqFetch(void *qWorkerMgmt, const SResFetchReq *message) {
  if (message == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (message->cqMode == CQ_QUERY_MODE_NONE) {
    return TSDB_CODE_SUCCESS;
  }
  if (qWorkerMgmt == NULL || message->cqMode != CQ_QUERY_MODE_DISPATCH ||
      message->cqVersion != CQ_PROTOCOL_VERSION || message->cqStartupId == 0 ||
      message->cqFetchSeq == 0 ||
      (message->cqFetchRole != CQ_FETCH_ROLE_ROOT &&
       message->cqFetchRole != CQ_FETCH_ROLE_EXCHANGE) ||
      message->cqStartupId != ((SQWorker *)qWorkerMgmt)->cqStartupId) {
    return TSDB_CODE_TMQ_CQ_STALE_STATE;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t qwCloneCqResponse(SQWTaskCtx *ctx, const void *rsp, int32_t dataLen, void **ppRsp) {
  if (rsp == NULL || dataLen < 0 || ppRsp == NULL) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  *ppRsp = NULL;

  if (ctx->localBlockSink) {
    if (dataLen < (int32_t)sizeof(SRetrieveTableRsp)) {
      return TSDB_CODE_QRY_INVALID_MSG;
    }
    const SRetrieveTableRsp* pSrc = (const SRetrieveTableRsp*)rsp;
    int32_t compLen = (int32_t)ntohl((uint32_t)pSrc->compLen);
    int32_t payloadLen = (int32_t)ntohl((uint32_t)pSrc->payloadLen);
    int32_t nBlocks = (int32_t)ntohl((uint32_t)pSrc->numOfBlocks);
    const int64_t unitLen = PAYLOAD_PREFIX_LEN + (int64_t)sizeof(SLocalFetchBlock);
    if (compLen != dataLen || payloadLen != compLen || compLen < 0 || nBlocks < 0 ||
        (int64_t)compLen != unitLen * nBlocks) {
      return TSDB_CODE_QRY_INVALID_MSG;
    }
    int32_t totalLen = (int32_t)sizeof(SRetrieveTableRsp) + dataLen;
    void *pClone = ctx->localExec ? taosMemoryMalloc(totalLen) : rpcMallocCont(totalLen);
    if (pClone == NULL) {
      return terrno;
    }
    memcpy(pClone, rsp, totalLen);
    const char* pSrcUnit = pSrc->data;
    char* pDstUnit = ((SRetrieveTableRsp*)pClone)->data;
    for (int32_t i = 0; i < nBlocks; ++i) {
      SLocalFetchBlock local = {0};
      memcpy(&local, pSrcUnit + PAYLOAD_PREFIX_LEN, sizeof(local));
      if (local.magic == LOCAL_FETCH_BLOCK_MAGIC && local.pBlock != NULL) {
        SSDataBlock* pCopy = NULL;
        int32_t code = createOneDataBlock(local.pBlock, true, &pCopy);
        if (code != TSDB_CODE_SUCCESS) {
          char* pPrev = ((SRetrieveTableRsp*)pClone)->data;
          for (int32_t j = 0; j < i; ++j) {
            SLocalFetchBlock prev = {0};
            memcpy(&prev, pPrev + PAYLOAD_PREFIX_LEN, sizeof(prev));
            if (prev.pBlock != NULL) {
              blockDataDestroy(prev.pBlock);
            }
            pPrev += unitLen;
          }
          if (ctx->localExec) {
            taosMemoryFree(pClone);
          } else {
            rpcFreeCont(pClone);
          }
          return code;
        }
        local.pBlock = pCopy;
        /* A clone is not part of the producer's handoff pool; mark its origin empty so release
         * destroys it instead of returning it to the producer task. */
        memset(&local.origin, 0, sizeof(local.origin));
        memcpy(pDstUnit + PAYLOAD_PREFIX_LEN, &local, sizeof(local));
      }
      pSrcUnit += unitLen;
      pDstUnit += unitLen;
    }
    *ppRsp = pClone;
    return TSDB_CODE_SUCCESS;
  }

  if (dataLen > INT32_MAX - (int32_t)sizeof(SRetrieveTableRsp)) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  int32_t totalLen = (int32_t)sizeof(SRetrieveTableRsp) + dataLen;
  void   *pClone = ctx->localExec ? taosMemoryMalloc(totalLen) : rpcMallocCont(totalLen);
  if (pClone == NULL) {
    return terrno;
  }
  memcpy(pClone, rsp, totalLen);
  *ppRsp = pClone;
  return TSDB_CODE_SUCCESS;
}

void qwCqFetchClearCache(SQWTaskCtx *ctx) {
  if (ctx == NULL) {
    return;
  }
  qwFreeFetchRsp(ctx, ctx->cqCachedRsp);
  ctx->cqCachedRsp = NULL;
  ctx->cqCachedLen = 0;
  ctx->cqCachedSeq = 0;
  ctx->cqCachedComplete = false;
}

static int32_t qwCqValidateFetchContext(const SQWTaskCtx *ctx, const SResFetchReq *req, int8_t role,
                                        bool *pRoleInitialized) {
  if (ctx == NULL || req == NULL || pRoleInitialized == NULL ||
      ctx->cqMode != CQ_QUERY_MODE_DISPATCH || ctx->cqVersion != CQ_PROTOCOL_VERSION ||
      ctx->cqStartupId == 0 || ctx->cqStartupId != req->cqStartupId) {
    return TSDB_CODE_TMQ_CQ_STALE_STATE;
  }

  *pRoleInitialized = false;
  if (ctx->cqFetchRole == CQ_FETCH_ROLE_NONE) {
    *pRoleInitialized = true;
  } else if (ctx->cqFetchRole != role) {
    return TSDB_CODE_TMQ_CQ_STALE_STATE;
  }
  return TSDB_CODE_SUCCESS;
}

/*
 * How many execution parallelism copies one task may run on this node.
 *
 * The plan carries the client's request: the hint count verbatim, or the configured
 * queryParaMaxTaskCount when there is no hint. The server decides the final count from its own
 * execution capability: half of the node's query worker threads, leaving the other half for
 * everything else. An over-limit hint is invalid and falls back to this node-computed maximum;
 * it is not an error. The server deliberately does not read queryParaMaxTaskCount -- that is a
 * client-side planning switch, not a server dependency. High-priority queries keep the
 * single-task plan.
 */
static int32_t qwGetParaTaskLimit(const SQWorker* mgmt) {
  int32_t workers = qwGetParaWorkerCount(mgmt);
  return workers > 0 ? TMAX(workers / 2, 1) : 1;
}

/*
 * A stable scan is planned as one task per vgroup, and every vgroup task asks for its own
 * parallel budget. Dividing the node cap by the vgroup fan-out keeps the executor total of one
 * stable scan around the cap of a single vnode scan instead of multiplying it by the vgroup
 * count (8 vgroups x the full cap was measured to give no extra throughput: the stable scan time
 * was flat from 8 to 44 slices per vnode).
 */
#define QW_PARA_SUPER_SCAN_VG_FANOUT 8

static bool qwPlanHasSuperTableScan(const SPhysiNode* pNode) {
  if (NULL == pNode) {
    return false;
  }
  switch (nodeType(pNode)) {
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_SEQ_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_BLOCK_DIST_SCAN:
      return ((const SScanPhysiNode*)pNode)->tableType == TSDB_SUPER_TABLE;
    case QUERY_NODE_PHYSICAL_SUBPLAN:
      return qwPlanHasSuperTableScan((const SPhysiNode*)((const SSubplan*)pNode)->pNode);
    default:
      break;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (qwPlanHasSuperTableScan((const SPhysiNode*)pChild)) {
      return true;
    }
  }
  return false;
}

/*
 * A grouped aggregate's producer keeps one partial state per distinct group. When the group key's
 * domain is wide, that state is the dominant cost: every producer holds a full copy and the final
 * aggregate merges N copies, so fewer producers win. When the domain is narrow the state is tiny
 * and more producer shards only speed up the scan. The plan cannot know the domain, so preprocess
 * samples the key column's min/max and treats a wide observed domain as a high-cardinality key.
 * The bound is heuristic: a sparse key with few values but a wide range is classified as wide,
 * which costs scan parallelism but never correctness.
 */
#define QW_GROUP_HIGH_CARDINALITY_BOUND 131072

/* Unwrap the plan wrappers a physical group-key expression may carry. */
static const SNode* qwUnwrapGroupKeyExpr(const SNode* pKey) {
  const SNode* pExpr = pKey;
  for (;;) {
    if (QUERY_NODE_TARGET == nodeType(pExpr)) {
      pExpr = ((const STargetNode*)pExpr)->pExpr;
    } else if (QUERY_NODE_ORDER_BY_EXPR == nodeType(pExpr)) {
      pExpr = ((const SOrderByExprNode*)pExpr)->pExpr;
    } else {
      return pExpr;
    }
    if (NULL == pExpr) {
      return NULL;
    }
  }
}

static bool qwFindPlainGroupKeyColumn(const SPhysiNode* pNode, const SColumnNode** ppCol) {
  if (NULL == pNode) {
    return false;
  }
  if (QUERY_NODE_PHYSICAL_PLAN_HASH_AGG == nodeType((const SNode*)pNode)) {
    const SAggPhysiNode* pAgg = (const SAggPhysiNode*)pNode;
    if (NULL != pAgg->pGroupKeys) {
      SNode* pKey = NULL;
      FOREACH(pKey, pAgg->pGroupKeys) {
        const SNode* pExpr = qwUnwrapGroupKeyExpr(pKey);
        if (NULL != pExpr && QUERY_NODE_COLUMN == nodeType(pExpr)) {
          *ppCol = (const SColumnNode*)pExpr;
          return true;
        }
      }
    }
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (qwFindPlainGroupKeyColumn((const SPhysiNode*)pChild, ppCol)) {
      return true;
    }
  }
  return false;
}

static bool qwGroupKeyDomainIsWide(SReadHandle* readHandle, const SSubplan* plan, qTaskInfo_t task) {
  const SColumnNode* pCol = NULL;
  if (NULL == readHandle || NULL == plan || NULL == plan->pNode || NULL == task ||
      !qwFindPlainGroupKeyColumn((const SPhysiNode*)plan->pNode, &pCol) || NULL == pCol || pCol->slotId < 0) {
    return false;
  }
  int8_t type = pCol->node.resType.type;
  if (IS_VAR_DATA_TYPE(type)) {
    return false;
  }
  /*
   * Fixed row budget so the occupancy compares across block shapes: in 32K sampled rows a
   * 16K-value key fills ~43% of the rows with distinct values, a 100K-value key ~86%, and a
   * million-value key ~98%. Above 80% the duplicated group table is large enough that fewer
   * producers win; below it more scan shards are worth more.
   */
  int32_t distinct = 0;
  int64_t rows = 0;
  bool    have = false;
  int32_t code = qSampleScanColumnDistinct(readHandle, (SSubplan*)plan, task, pCol->slotId, type, 64, 32768,
                                           &distinct, &rows, &have);
  bool wide = TSDB_CODE_SUCCESS == code && have && rows >= 4096 && (int64_t)distinct * 100 > rows * 80;
  qDebug("group key distinct, slot:%d type:%d code:%s distinct:%d rows:%" PRId64 " wide:%d", (int32_t)pCol->slotId,
        (int32_t)type, tstrerror(code), distinct, rows, (int)wide);
  return wide;
}

static int32_t qwClampSuperScanParaRequest(const SPhysiNode* pNode, const SQWorker* mgmt, int32_t requested,
                                           bool wideGroupDomain) {
  if (!qwPlanHasSuperTableScan(pNode)) {
    return requested;
  }
  /*
   * A vgroup task asks for its own budget; the cap keeps the total around one vnode scan's cap.
   * A wide grouped key pays for every producer's duplicated group table, so give each vgroup
   * fewer slices in that case (2 instead of 5 on this node).
   */
  int32_t fanout = wideGroupDomain ? 16 : QW_PARA_SUPER_SCAN_VG_FANOUT;
  int32_t cap = TMAX(1, qwGetParaTaskLimit(mgmt) / fanout);
  return TMIN(requested, cap);
}

/*
 * A plan whose every data scan is federated has no local vnode table list.  Its
 * group-by stages are fed by the external TIME_RANGE split.  Return true only
 * when at least one scan exists and none of them is a native/virtual scan.
 */
static bool qwPlanScanIsFederated(const SNode* pNode, bool* pAnyScan) {
  if (NULL == pNode) {
    return true;
  }
  ENodeType type = nodeType(pNode);
  if (QUERY_NODE_PHYSICAL_PLAN_FEDERATED_SCAN == type) {
    *pAnyScan = true;
    return true;
  }
  if (QUERY_NODE_PHYSICAL_PLAN_TAG_SCAN == type || QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN == type ||
      QUERY_NODE_PHYSICAL_PLAN_TABLE_SEQ_SCAN == type || QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN == type ||
      QUERY_NODE_PHYSICAL_PLAN_STREAM_SCAN == type || QUERY_NODE_PHYSICAL_PLAN_SYSTABLE_SCAN == type ||
      QUERY_NODE_PHYSICAL_PLAN_BLOCK_DIST_SCAN == type || QUERY_NODE_PHYSICAL_PLAN_LAST_ROW_SCAN == type ||
      QUERY_NODE_PHYSICAL_PLAN_TABLE_COUNT_SCAN == type || QUERY_NODE_PHYSICAL_PLAN_VIRTUAL_TABLE_SCAN == type ||
      QUERY_NODE_PHYSICAL_PLAN_TABLE_COUNT_SCAN_BY_TYPE == type) {
    return false;
  }
  if (QUERY_NODE_PHYSICAL_SUBPLAN == type) {
    const SSubplan* pSubplan = (const SSubplan*)pNode;
    if (!qwPlanScanIsFederated((const SNode*)pSubplan->pNode, pAnyScan)) {
      return false;
    }
    const SNode* child = NULL;
    FOREACH(child, pSubplan->pChildren) {
      if (!qwPlanScanIsFederated(child, pAnyScan)) {
        return false;
      }
    }
    return true;
  }
  const SPhysiNode* pPhysi = (const SPhysiNode*)pNode;
  const SNode*       child = NULL;
  FOREACH(child, pPhysi->pChildren) {
    if (!qwPlanScanIsFederated(child, pAnyScan)) {
      return false;
    }
  }
  return true;
}

static bool qwPlanScanGroupSort(const SPhysiNode* pNode) {
  if (NULL == pNode) {
    return false;
  }
  ENodeType type = nodeType((const SNode*)pNode);
  if (QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN == type || QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN == type) {
    const STableScanPhysiNode* pScan = (const STableScanPhysiNode*)pNode;
    return pScan->groupSort || pScan->scan.groupOrderScan;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (qwPlanScanGroupSort((const SPhysiNode*)pChild)) {
      return true;
    }
  }
  return false;
}

static bool qwPhysiNodeBlocksSubplanClone(const SPhysiNode* pNode);

static EOutputShardMode qwSelectParaOutputMode(const SSubplan* plan) {
  if (NULL == plan || NULL == plan->pNode) {
    return OUTPUT_SHARD_NONE;
  }
  EOutputShardMode current = plan->para.selfOutputValid ? plan->para.selfOutputMode : plan->para.outputMode;
  /*
   * A grouped aggregate over an exchange is a cloneable merge stage: every input shard carries a
   * disjoint set of group values, and a clone republishes its own group set as its own output
   * shard. The output mode gates that clone (an exchange consumer is only cloned when it
   * publishes shards), so suppressing the shards as "single result stream" would also serialize
   * the merge onto one task even when the upstream published many shards.
   */
  bool groupedExchangeMerge = QUERY_NODE_PHYSICAL_PLAN_HASH_AGG == nodeType((const SNode*)plan->pNode) &&
                              NULL != ((const SAggPhysiNode*)plan->pNode)->pGroupKeys &&
                              PARA_EXEC_EXCHANGE == plan->para.inputType &&
                              OUTPUT_SHARD_HASH_GROUP == current;
  /*
   * Any exchange-consumer fragment that can be cloned (row-wise wrappers such as Projection and
   * Partition included) also publishes its own output shards so qwCreateExchangeParaExecutors
   * can fan it out across the exchange shards. Suppressing the shards for all roots except a
   * bare grouped aggregate serialized those wrappers even though they are row-wise.
   */
  bool cloneableExchangeConsumer = PARA_EXEC_EXCHANGE == plan->para.inputType &&
                                   !qwPhysiNodeBlocksSubplanClone((const SPhysiNode*)plan->pNode);
  if (plan->para.isRoot && !groupedExchangeMerge && !cloneableExchangeConsumer) {
    return OUTPUT_SHARD_NONE;
  }
  if (NULL != plan->pDataSink &&
      QUERY_NODE_PHYSICAL_PLAN_DISPATCH == nodeType((const SNode*)plan->pDataSink) && !groupedExchangeMerge &&
      !cloneableExchangeConsumer) {
    return OUTPUT_SHARD_NONE;
  }
  /*
   * selfOutputValid is a deliberate planner decision for a stage that also repartitions its own
   * result (a partial aggregate over a co-partitioned join). Its published mode is not a cost
   * choice for preprocess to override.
   */
  if (plan->para.selfOutputValid) {
    return plan->para.selfOutputMode;
  }
  /*
   * Cost order for the cases where the output dimension is fully known. NONE is cheapest; an
   * output dimension equal to the input dimension needs no redistribution (KEEP); a different
   * hashable dimension needs HASH_GROUP. EXCHANGE/TIME/BLOCK consumers keep the operator fallback
   * because their output dimension is the upstream shard axis rather than a local key.
   */
  const SOutputDimSuggest* pOutputDim = &plan->para.outputDim;
  if (plan->para.parentParaSuggestValid &&
      plan->para.parentParaSuggest.type == OUTPUT_DIM_COLUMN) {
    pOutputDim = &plan->para.parentParaSuggest;
  }
  if (plan->para.outputDimValid && pOutputDim->type != OUTPUT_DIM_NONE) {
    if (PARA_EXEC_TABLE == plan->para.inputType) {
      if (OUTPUT_DIM_TABLE == pOutputDim->type) {
        return OUTPUT_SHARD_KEEP_INPUT;
      }
      return OUTPUT_SHARD_HASH_GROUP;
    }
    if (PARA_EXEC_GROUP == plan->para.inputType) {
      if (OUTPUT_DIM_TAG == pOutputDim->type) {
        return OUTPUT_SHARD_KEEP_INPUT;
      }
      return OUTPUT_SHARD_HASH_GROUP;
    }
  } else if (plan->para.outputDimValid && OUTPUT_DIM_NONE == pOutputDim->type) {
    return OUTPUT_SHARD_NONE;
  }
  if (NULL != plan->para.pGroupKeySlots) {
    return OUTPUT_SHARD_HASH_GROUP;
  }
  switch (nodeType((const SNode*)plan->pNode)) {
    case QUERY_NODE_PHYSICAL_PLAN_HASH_AGG:
    case QUERY_NODE_PHYSICAL_PLAN_PARTITION:
      return OUTPUT_SHARD_HASH_GROUP;
    case QUERY_NODE_PHYSICAL_PLAN_SORT:
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN:
      return OUTPUT_SHARD_KEEP_INPUT;
    default:
      return current;
  }
}

/* Decode and retain the opted-in parallel plan for query processing. */
static int32_t qwSavePreprocessedPlan(SQWTaskCtx* ctx, const SQWMsg* qwMsg) {
  if (NULL == ctx || NULL == qwMsg || NULL == qwMsg->msg || qwMsg->msgLen <= 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (NULL != ctx->pPreprocessedPlan) {
    qError("%s preprocessed plan already exists", __func__);
    return TSDB_CODE_QRY_DUPLICATED_OPERATION;
  }

  SSubplan* plan = NULL;
  int32_t   code = qMsgToSubplan(qwMsg->msg, qwMsg->msgLen, &plan);
  if (TSDB_CODE_SUCCESS != code || NULL == plan) {
    qError("%s failed to decode preprocess plan, msgLen:%d, code:%s", __func__, qwMsg->msgLen,
           tstrerror(TSDB_CODE_SUCCESS == code ? TSDB_CODE_QRY_INVALID_MSG : code));
    nodesDestroyNode((SNode*)plan);
    return TSDB_CODE_SUCCESS == code ? TSDB_CODE_QRY_INVALID_MSG : code;
  }
  if (!plan->para.enabled) {
    qError("%s parallel preprocess requested for a non-parallel plan", __func__);
    nodesDestroyNode((SNode*)plan);
    return TSDB_CODE_QRY_INVALID_MSG;
  }
  if (plan->para.serverSelectOutputMode) {
    EOutputShardMode mode = qwSelectParaOutputMode(plan);
    EOutputShardMode current = plan->para.selfOutputValid ? plan->para.selfOutputMode : plan->para.outputMode;
    if (mode != current) {
      int32_t rebuildCode = planRebuildParaSink(plan, mode);
      if (TSDB_CODE_SUCCESS != rebuildCode) {
        nodesDestroyNode((SNode*)plan);
        return rebuildCode;
      }
    }
    qDebug("server selects output mode, queryId:0x%" PRIx64 ", mode:%d, previous:%d", plan->id.queryId, mode,
          current);
  }
  ctx->paraDesc = plan->para;
  ctx->pPreprocessedPlan = plan;
  return TSDB_CODE_SUCCESS;
}

/*
 * The plan carries the client's request; the node decides how much of it to actually run. The
 * sink's output shard count is clamped by a per-stage limit derived from the node's own query
 * worker threads, so one task never publishes more shards than it may run in parallel, whatever
 * the client asked for. High-priority queries do not run in parallel at all, so they publish a
 * single shard and every consumer stays on the single-task plan.
 *
 * A value-range sort is clamped further: every shard runs a full sort, so the stage is purely
 * CPU-bound and does not benefit from the second hardware thread the general budget leaves room
 * for. Half of the stage limit is the physical-core count on an HT machine (threads / 4) and is
 * the measured optimum on the 44-core test node for both single tables and supertables;
 * beyond it the sorting itself, not the parallelism, sets the wall time.
 */
/*
 * The plan may carry one boundary set for every producer (sampled with the table metadata), so
 * the shard count is part of that contract. The node is allowed to run fewer shards than the
 * client asked for; when it does, derive an evenly spaced subset of the plan boundaries for the
 * new count instead of leaving the count and the bounds out of step.
 */
static void qwRescalePlanRangeBounds(SDataSharderNode* pSharder, int32_t newCount) {
  if (NULL == pSharder || NULL == pSharder->pRangeBounds || newCount <= 1) {
    return;
  }
  int32_t oldBounds = (int32_t)taosArrayGetSize(pSharder->pRangeBounds);
  if (oldBounds <= 0 || oldBounds == newCount - 1) {
    return;
  }
  SArray* pBounds = taosArrayInit(newCount - 1, sizeof(int64_t));
  if (NULL == pBounds) {
    qError("failed to rescale range bounds from %d to %d, code:%s", oldBounds, newCount - 1, tstrerror(terrno));
    return;
  }
  for (int32_t i = 1; i < newCount; ++i) {
    int64_t srcIdx = (int64_t)i * oldBounds / newCount;
    if (srcIdx >= oldBounds) srcIdx = oldBounds - 1;
    int64_t* pBound = taosArrayGet(pSharder->pRangeBounds, srcIdx);
    if (NULL == pBound || NULL == taosArrayPush(pBounds, pBound)) {
      taosArrayDestroy(pBounds);
      return;
    }
  }
  taosArrayDestroy(pSharder->pRangeBounds);
  pSharder->pRangeBounds = pBounds;
}

static void qwClampParaOutputShards(const SQWorker* mgmt, SQWTaskCtx* ctx) {
  SSubplan* plan = NULL == ctx ? NULL : ctx->pPreprocessedPlan;
  if (NULL == plan || !plan->para.enabled ||
      (plan->para.outputMode != OUTPUT_SHARD_HASH_GROUP && plan->para.outputMode != OUTPUT_SHARD_RANGE &&
       plan->para.outputMode != OUTPUT_SHARD_ROUND_ROBIN) ||
      NULL == plan->pDataSink ||
      QUERY_NODE_PHYSICAL_PLAN_SHARDER != nodeType((SNode*)plan->pDataSink)) {
    return;
  }
  SDataSharderNode* pSharder = (SDataSharderNode*)plan->pDataSink;
  if (pSharder->outputShardCount <= 0) {
    return;
  }
  int32_t limit = TASK_TYPE_HQUERY == ctx->taskType ? 1 : qwGetParaTaskLimit(mgmt);
  if (plan->para.outputMode == OUTPUT_SHARD_RANGE &&
      (QUERY_NODE_PHYSICAL_PLAN_HASH_INTERVAL != nodeType((const SNode*)plan->pNode) ||
       !plan->para.rangeShardsFull)) {
    /*
     * A value-range shuffle runs one producer per range and one consumer per range
     * concurrently, and both sides are CPU-bound on the same rows. Keeping each side to half
     * the task budget bounds the live tasks to the budget and avoids oversubscribing the
     * physical cores; measured on the 44-core node, 22 range shards beat 44 for both sorts and
     * grouped aggregate shuffles. An interval range merge is excluded: its producers already
     * consume the scan directly and its consumers only merge per-window partial rows, so the
     * full task budget pays off.
     */
    limit = TMAX(limit / 2, 2);
  }
  if (pSharder->outputShardCount <= limit) {
    return;
  }
  qDebug("QID:0x%" PRIx64 ", clamp output shards, requested:%d, limit:%d, mode:%d, taskType:%d", plan->id.queryId,
         pSharder->outputShardCount, limit, (int32_t)plan->para.outputMode, ctx->taskType);
  if (OUTPUT_SHARD_RANGE == plan->para.outputMode && NULL != pSharder->pRangeBounds &&
      !plan->para.rangeBoundsSampled) {
    qwRescalePlanRangeBounds(pSharder, limit);
  }
  pSharder->outputShardCount = limit;
}

/*
 * Generate the value-range boundaries on the executing side. The client passes the observed key
 * domain and its requested shard count; this node is the only side that knows how many shards
 * its query-worker budget actually allows, so the boundaries are built HERE, after the clamp:
 * outputShardCount - 1 evenly spaced keys over [lo, hi], with the same rounded spacing the
 * planner uses when it samples a key domain. Every executor of the subplan sees this one plan,
 * so all producers route by the same boundary set, and a client/server shard-count difference
 * no longer leaves the shard widths uneven (the old path picked a subset of a wider grid).
 */
/* Decode an order-preserving routing key back to its numeric value. */
static long double qwRangeDomainDecode(int8_t keyType, int64_t coded) {
  switch (keyType) {
    case TSDB_DATA_TYPE_FLOAT: {
      uint32_t mapped = (uint32_t)((uint64_t)coded >> 32);
      uint32_t bits = (mapped & 0x80000000U) ? (mapped & 0x7fffffffU) : ~mapped;
      float    f = 0;
      memcpy(&f, &bits, sizeof(f));
      return (long double)f;
    }
    case TSDB_DATA_TYPE_DOUBLE: {
      uint64_t mapped = (uint64_t)coded;
      uint64_t bits = (mapped & 0x8000000000000000ULL) ? (mapped & 0x7fffffffffffffffULL) : ~mapped;
      double   d = 0;
      memcpy(&d, &bits, sizeof(d));
      return (long double)d;
    }
    case TSDB_DATA_TYPE_UTINYINT:  return (long double)(uint8_t)coded;
    case TSDB_DATA_TYPE_USMALLINT: return (long double)(uint16_t)coded;
    case TSDB_DATA_TYPE_UINT:      return (long double)(uint32_t)coded;
    case TSDB_DATA_TYPE_UBIGINT:   return (long double)(uint64_t)coded;
    default:                       return (long double)coded;
  }
}

/* Encode one numeric value into the same order-preserving key space as the sharder. */
static int64_t qwRangeDomainEncode(int8_t keyType, long double value) {
  switch (keyType) {
    case TSDB_DATA_TYPE_FLOAT: {
      float    f = (float)value;
      uint32_t bits = 0;
      memcpy(&bits, &f, sizeof(bits));
      uint64_t mapped = (bits & 0x80000000U) ? (~(uint64_t)bits & 0xffffffffULL)
                                             : ((uint64_t)bits | 0x80000000ULL);
      return (int64_t)(mapped << 32);
    }
    case TSDB_DATA_TYPE_DOUBLE: {
      double   d = (double)value;
      uint64_t bits = 0;
      memcpy(&bits, &d, sizeof(bits));
      uint64_t mapped = (bits & 0x8000000000000000ULL) ? ~bits : (bits | 0x8000000000000000ULL);
      return (int64_t)mapped;
    }
    case TSDB_DATA_TYPE_UTINYINT:
    case TSDB_DATA_TYPE_USMALLINT:
    case TSDB_DATA_TYPE_UINT:
    case TSDB_DATA_TYPE_UBIGINT:
      return (int64_t)(uint64_t)value;
    default:
      return (int64_t)value;
  }
}

static int32_t qwFinalizeRangeDomainBounds(SSubplan* plan) {
  if (plan == NULL || plan->pDataSink == NULL ||
      QUERY_NODE_PHYSICAL_PLAN_SHARDER != nodeType((SNode*)plan->pDataSink)) {
    return TSDB_CODE_SUCCESS;
  }
  SDataSharderNode* pSharder = (SDataSharderNode*)plan->pDataSink;
  if (pSharder->outputMode != OUTPUT_SHARD_RANGE || !pSharder->rangeDomainValid ||
      pSharder->pRangeBounds != NULL) {
    return TSDB_CODE_SUCCESS;
  }
  int64_t rawLo = pSharder->rangeDomainLo;
  int64_t rawHi = pSharder->rangeDomainHi;
  int8_t  keyType = pSharder->rangeKeyType;
  long double lo = qwRangeDomainDecode(keyType, rawLo);
  long double hi = qwRangeDomainDecode(keyType, rawHi);
  if (hi < lo) {
    pSharder->rangeDomainValid = false;
    return TSDB_CODE_SUCCESS;
  }
  int32_t n = pSharder->outputShardCount;
  if (n < 1) {
    n = 1;
  }
  bool integral = keyType != TSDB_DATA_TYPE_FLOAT && keyType != TSDB_DATA_TYPE_DOUBLE;
  if (integral && hi - lo < (long double)INT32_MAX) {
    long double width = hi - lo + 1;
    if (width >= 1 && width < (long double)n) {
      n = (int32_t)width;
    }
  }
  pSharder->outputShardCount = n;
  SArray* pBounds = taosArrayInit(n > 1 ? n - 1 : 1, sizeof(int64_t));
  if (pBounds == NULL) {
    return terrno;
  }
  for (int32_t i = 1; i < n; ++i) {
    long double v;
    if (integral) {
      v = lo + floorl((hi - lo) * i / (long double)n + 0.5L);
      if (v <= lo) v = lo + 1;
      if (v > hi) v = hi;
    } else {
      v = lo + (hi - lo) * i / (long double)n;
    }
    int64_t bound = qwRangeDomainEncode(keyType, v);
    if (NULL == taosArrayPush(pBounds, &bound)) {
      taosArrayDestroy(pBounds);
      return terrno;
    }
  }
  pSharder->pRangeBounds = pBounds;
  qDebug("QID:0x%" PRIx64 ", range domain bounds generated, domain:%" PRId64 "-%" PRId64 ", shards:%d, keyType:%d",
         plan->id.queryId, rawLo, rawHi, n, (int32_t)keyType);
  return TSDB_CODE_SUCCESS;
}
static SSubplan* qwTakePreprocessedPlan(SQWTaskCtx* ctx) {
  SSubplan* plan = NULL;
  QW_LOCK(QW_WRITE, &ctx->lock);
  plan = ctx->pPreprocessedPlan;
  ctx->pPreprocessedPlan = NULL;
  QW_UNLOCK(QW_WRITE, &ctx->lock);
  return plan;
}

int32_t qwReserveParaAdmission(SQWorker* mgmt, uint64_t queryId, int32_t requested, bool force, int32_t* pGranted) {
  if (NULL == mgmt || queryId == 0 || requested <= 0 || pGranted == NULL) return TSDB_CODE_INVALID_PARA;
  *pGranted = 0;
  int32_t code = taosThreadMutexLock(&mgmt->paraAdmissionLock);
  if (code != TSDB_CODE_SUCCESS) return code;
  if (mgmt->paraQueryLeases == NULL) {
    /*
     * A query can own several parallel producer subplans (for example the two inputs of a join),
     * and each reservation adds to the query's lease total. The map must therefore update an
     * existing key instead of rejecting the second reservation with DUP_KEY.
     */
    mgmt->paraQueryLeases = taosHashInit(64, taosGetDefaultHashFunction(TSDB_DATA_TYPE_UBIGINT), true,
                                         HASH_ENTRY_LOCK);
    if (mgmt->paraQueryLeases == NULL) {
      code = terrno;
      goto _return;
    }
  }
  int32_t* existing = taosHashGet(mgmt->paraQueryLeases, &queryId, sizeof(queryId));
  int32_t  queryUsed = existing == NULL ? 0 : *existing;
  int32_t  limit = qwGetParaTaskLimit(mgmt);
  int32_t  granted = TMIN(requested, limit);
  if (granted <= 0) {
    qError("%s admission denied, node:%d/%d, queryId:0x%" PRIx64
           ", requested:%d, granted:%d, force:%d, query:%d, workers:%d, limit:%d",
           __func__, mgmt->nodeType, mgmt->nodeId, queryId, requested, granted, force, queryUsed,
           qwGetParaWorkerCount(mgmt), limit);
    code = TSDB_CODE_SUCCESS;
    goto _return;
  }
  if (granted != requested) {
    /*
     * A hint above the node's query-thread cap is invalid. The client bounded the request by
     * queryParaMaxTaskCount, so falling back to the node cap is the no-hint formula:
     * min(queryParaMaxTaskCount, node threads / 2).
     */
    qDebug("%s parallel request exceeds node cap, clamped, node:%d/%d, queryId:0x%" PRIx64
           ", requested:%d, granted:%d, force:%d, workers:%d, limit:%d",
           __func__, mgmt->nodeType, mgmt->nodeId, queryId, requested, granted, force,
           qwGetParaWorkerCount(mgmt), limit);
  }
  int32_t total = granted + queryUsed;
  code = taosHashPut(mgmt->paraQueryLeases, &queryId, sizeof(queryId), &total, sizeof(total));
  if (code == TSDB_CODE_SUCCESS) {
    mgmt->activeParaLeases += granted;
    *pGranted = granted;
  }
_return:
  {
    int32_t unlockCode = taosThreadMutexUnlock(&mgmt->paraAdmissionLock);
    if (code == TSDB_CODE_SUCCESS && unlockCode != TSDB_CODE_SUCCESS) code = unlockCode;
  }
  return code;
}

void qwReleaseParaAdmission(SQWorker* mgmt, uint64_t queryId, int32_t leaseCount) {
  if (NULL == mgmt || queryId == 0 || leaseCount <= 0) return;
  if (taosThreadMutexLock(&mgmt->paraAdmissionLock) != TSDB_CODE_SUCCESS) return;
  int32_t* existing = mgmt->paraQueryLeases == NULL ? NULL : taosHashGet(mgmt->paraQueryLeases, &queryId, sizeof(queryId));
  if (existing == NULL || *existing < leaseCount || mgmt->activeParaLeases < leaseCount) {
    qError("%s invalid release, queryId:0x%" PRIx64 ", leases:%d", __func__, queryId, leaseCount);
  } else if (*existing == leaseCount) {
    mgmt->activeParaLeases -= leaseCount;
    TAOS_UNUSED(taosHashRemove(mgmt->paraQueryLeases, &queryId, sizeof(queryId)));
  } else {
    *existing -= leaseCount;
    mgmt->activeParaLeases -= leaseCount;
  }
  (void)taosThreadMutexUnlock(&mgmt->paraAdmissionLock);
}

void qwReleaseParaLeases(SQWorker* mgmt, uint64_t queryId, int32_t leaseCount) {
  qwReleaseParaAdmission(mgmt, queryId, leaseCount);
}

int32_t qwResizeParaAdmission(SQWorker* mgmt, uint64_t queryId, int32_t oldCount, int32_t newCount, bool force,
                              int32_t* pGranted) {
  if (NULL == pGranted || oldCount < 0 || newCount <= 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  *pGranted = oldCount;
  if (newCount == oldCount) {
    return TSDB_CODE_SUCCESS;
  }
  if (newCount < oldCount) {
    qwReleaseParaAdmission(mgmt, queryId, oldCount - newCount);
    *pGranted = newCount;
    return TSDB_CODE_SUCCESS;
  }
  int32_t added = 0;
  int32_t code = qwReserveParaAdmission(mgmt, queryId, newCount - oldCount, force, &added);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  *pGranted = oldCount + added;
  if (force && *pGranted != newCount) {
    qDebug("parallel resize exceeds node cap, clamped, queryId:0x%" PRIx64
           ", requested:%d, granted:%d", queryId, newCount, *pGranted);
  }
  return TSDB_CODE_SUCCESS;
}

int32_t qwCqFetchBegin(SQWTaskCtx *ctx, const SResFetchReq *req, const SRpcHandleInfo *conn,
                       EQWCqFetchAction *action, void **ppRsp, int32_t *pDataLen) {
  if (ctx == NULL || req == NULL || conn == NULL || action == NULL || ppRsp == NULL ||
      pDataLen == NULL || req->cqFetchSeq == 0) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  *action = QW_CQ_FETCH_EXECUTE;
  *ppRsp = NULL;
  *pDataLen = 0;

  QW_LOCK(QW_WRITE, &ctx->lock);
  bool roleInitialized = false;
  int32_t code = qwCqValidateFetchContext(ctx, req, req->cqFetchRole, &roleInitialized);
  if (code != TSDB_CODE_SUCCESS) {
    QW_UNLOCK(QW_WRITE, &ctx->lock);
    return code;
  }
  if (QW_EVENT_PROCESSED(ctx, QW_EVENT_DROP) || QW_EVENT_RECEIVED(ctx, QW_EVENT_DROP) ||
      ctx->rspCode != TSDB_CODE_SUCCESS) {
    code = ctx->rspCode != TSDB_CODE_SUCCESS ? ctx->rspCode : TSDB_CODE_QRY_TASK_STATUS_ERROR;
    QW_UNLOCK(QW_WRITE, &ctx->lock);
    return code;
  }
  if (roleInitialized) {
    ctx->cqFetchRole = req->cqFetchRole;
  }

  uint64_t seq = req->cqFetchSeq;
  if (ctx->cqCachedRsp != NULL) {
    if (seq == ctx->cqCachedSeq) {
      code = qwCloneCqResponse(ctx, ctx->cqCachedRsp, ctx->cqCachedLen, ppRsp);
      if (code == TSDB_CODE_SUCCESS) {
        *pDataLen = ctx->cqCachedLen;
        *action = QW_CQ_FETCH_REPLAY;
      }
      QW_UNLOCK(QW_WRITE, &ctx->lock);
      return code;
    }

    if (ctx->cqCachedComplete) {
      QW_UNLOCK(QW_WRITE, &ctx->lock);
      return TSDB_CODE_TMQ_CQ_CONTEXT_LOST;
    }

    if (seq == ctx->cqCachedSeq + 1) {
      ctx->cqLastAcceptedSeq = ctx->cqCachedSeq;
      qwCqFetchClearCache(ctx);
      ctx->cqExpectedSeq = seq;
    } else if (seq < ctx->cqCachedSeq) {
      QW_UNLOCK(QW_WRITE, &ctx->lock);
      return TSDB_CODE_TMQ_CQ_CONTEXT_LOST;
    } else {
      QW_UNLOCK(QW_WRITE, &ctx->lock);
      return TSDB_CODE_TMQ_CQ_STALE_STATE;
    }
  }

  if (ctx->cqInFlight) {
    if (ctx->cqInFlightSeq == seq) {
      qwCqReplaceReplyConn(ctx, conn);
      *action = QW_CQ_FETCH_PENDING;
      QW_UNLOCK(QW_WRITE, &ctx->lock);
      return TSDB_CODE_SUCCESS;
    }
    QW_UNLOCK(QW_WRITE, &ctx->lock);
    return TSDB_CODE_TMQ_CQ_STALE_STATE;
  }

  if (!ctx->cqHasSequence) {
    if (seq != 1) {
      QW_UNLOCK(QW_WRITE, &ctx->lock);
      return seq < 1 ? TSDB_CODE_TMQ_CQ_CONTEXT_LOST : TSDB_CODE_TMQ_CQ_STALE_STATE;
    }
    ctx->cqHasSequence = true;
    ctx->cqExpectedSeq = 1;
  }
  if (seq != ctx->cqExpectedSeq) {
    code = seq < ctx->cqExpectedSeq ? TSDB_CODE_TMQ_CQ_CONTEXT_LOST : TSDB_CODE_TMQ_CQ_STALE_STATE;
    QW_UNLOCK(QW_WRITE, &ctx->lock);
    return code;
  }

  ctx->cqInFlight = true;
  ctx->cqInFlightSeq = seq;
  qwCqReplaceReplyConn(ctx, conn);
  QW_UNLOCK(QW_WRITE, &ctx->lock);
  return TSDB_CODE_SUCCESS;
}

int32_t qwCqFetchComplete(SQWTaskCtx *ctx, uint64_t seq, void *rsp, int32_t dataLen, bool complete,
                          void **ppRsp, int32_t *pDataLen, SRpcHandleInfo *pReplyConn) {
  if (ctx == NULL || rsp == NULL || dataLen < 0 || ppRsp == NULL || pDataLen == NULL ||
      pReplyConn == NULL) {
    qwFreeFetchRsp(ctx, rsp);
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  *ppRsp = NULL;
  *pDataLen = 0;

  QW_LOCK(QW_WRITE, &ctx->lock);
  if (!ctx->cqInFlight || ctx->cqInFlightSeq != seq) {
    QW_UNLOCK(QW_WRITE, &ctx->lock);
    qwFreeFetchRsp(ctx, rsp);
    return TSDB_CODE_TMQ_CQ_STALE_STATE;
  }

  int32_t code = qwCloneCqResponse(ctx, rsp, dataLen, ppRsp);
  if (code != TSDB_CODE_SUCCESS) {
    // The data sink has already advanced past this block, so dropping it here would leave this sequence with
    // nothing to replay. Keep the result as the cache of the sequence and report only this send as failed.
    ctx->cqInFlight = false;
    ctx->cqInFlightSeq = 0;
    ctx->cqInQuickFetch = false;
    memset(&ctx->cqReplyConnInfo, 0, sizeof(ctx->cqReplyConnInfo));
    qwCqFetchClearCache(ctx);
    ctx->cqCachedRsp = rsp;
    ctx->cqCachedLen = dataLen;
    ctx->cqCachedSeq = seq;
    ctx->cqCachedComplete = complete;
    QW_UNLOCK(QW_WRITE, &ctx->lock);
    return code;
  }

  *pReplyConn = ctx->cqReplyConnInfo;
  ctx->cqInFlight = false;
  ctx->cqInFlightSeq = 0;
  ctx->cqInQuickFetch = false;
  memset(&ctx->cqReplyConnInfo, 0, sizeof(ctx->cqReplyConnInfo));

  qwCqFetchClearCache(ctx);
  ctx->cqCachedRsp = rsp;
  ctx->cqCachedLen = dataLen;
  ctx->cqCachedSeq = seq;
  ctx->cqCachedComplete = complete;
  *pDataLen = dataLen;
  QW_UNLOCK(QW_WRITE, &ctx->lock);
  return TSDB_CODE_SUCCESS;
}

int32_t qwCqFetchAbort(SQWTaskCtx *ctx, uint64_t seq, SRpcHandleInfo *pReplyConn) {
  if (ctx == NULL || pReplyConn == NULL) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  QW_LOCK(QW_WRITE, &ctx->lock);
  if (!ctx->cqInFlight || ctx->cqInFlightSeq != seq) {
    QW_UNLOCK(QW_WRITE, &ctx->lock);
    return TSDB_CODE_TMQ_CQ_STALE_STATE;
  }
  *pReplyConn = ctx->cqReplyConnInfo;
  ctx->cqInFlight = false;
  ctx->cqInFlightSeq = 0;
  ctx->cqInQuickFetch = false;
  memset(&ctx->cqReplyConnInfo, 0, sizeof(ctx->cqReplyConnInfo));
  QW_UNLOCK(QW_WRITE, &ctx->lock);
  return TSDB_CODE_SUCCESS;
}

int32_t qwHandleCqFetchError(SQWTaskCtx *ctx, SQWMsg *qwMsg, int32_t code, uint64_t seq) {
  if (ctx == NULL || qwMsg == NULL || ctx->cqMode != CQ_QUERY_MODE_DISPATCH) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }

  if (seq == 0) {
    seq = ctx->cqInFlightSeq;
  }
  SRpcHandleInfo replyConn = {0};
  int32_t        abortCode = qwCqFetchAbort(ctx, seq, &replyConn);
  if (abortCode != TSDB_CODE_SUCCESS) {
    qError("failed to abort CQ fetch, seq:%" PRIu64 ", code:%s",
           seq, tstrerror(abortCode));
    return abortCode;
  }

  qwMsg->connInfo = replyConn;
  int32_t sendCode =
      qwBuildAndSendFetchRsp(ctx, ctx->fetchMsgType + 1, &qwMsg->connInfo, NULL, 0, code);
  if (sendCode != TSDB_CODE_SUCCESS) {
    qError("CQ fetch error rsp send failed, handle:%p, code:%s",
           qwMsg->connInfo.handle, tstrerror(sendCode));
  } else {
    qDebug("CQ fetch error rsp sent, handle:%p, code:%s",
           qwMsg->connInfo.handle, tstrerror(code));
  }
  return sendCode;
}

static void qwFreeParaCtx(void* param) {
  if (NULL != param) {
    taosMemoryFree(*(SQWParaCtx**)param);
  }
}

static SQWExplainParaIdentity* qwFindExplainParaIdentity(SArray* pSet, int32_t paraId, uint64_t generation) {
  if (NULL == pSet) {
    return NULL;
  }
  for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pSet); ++i) {
    SQWExplainParaIdentity* pIdentity = taosArrayGet(pSet, i);
    if (NULL != pIdentity && pIdentity->paraId == paraId && pIdentity->generation == generation) {
      return pIdentity;
    }
  }
  return NULL;
}

static int32_t qwFreezeExplainCompletionLocked(SQWTaskCtx* ctx) {
  if (NULL == ctx || !ctx->explain || NULL == ctx->pExplainParaSet || 0 == ctx->paraSetVersion) {
    return TSDB_CODE_SUCCESS;
  }
  for (int32_t i = 0; i < (int32_t)taosArrayGetSize(ctx->pExplainParaSet); ++i) {
    SQWExplainParaIdentity* pIdentity = taosArrayGet(ctx->pExplainParaSet, i);
    if (NULL == pIdentity) {
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
    if (!pIdentity->terminal && !pIdentity->retired) {
      return TSDB_CODE_SUCCESS;
    }
  }
  if (ctx->explainCompletionVersion == ctx->paraSetVersion && NULL != ctx->pExplainCompletionSet) {
    return TSDB_CODE_SUCCESS;
  }

  SArray* pSnapshot = taosArrayDup(ctx->pExplainParaSet, NULL);
  if (NULL == pSnapshot) {
    return terrno;
  }
  taosArrayDestroy(ctx->pExplainCompletionSet);
  ctx->pExplainCompletionSet = pSnapshot;
  ctx->explainCompletionVersion = ctx->paraSetVersion;
  return TSDB_CODE_SUCCESS;
}

static int32_t qwMarkExplainParaStateLocked(SQWTaskCtx* ctx, int32_t paraId, uint64_t generation, bool retired) {
  if (NULL == ctx || !ctx->explain || NULL == ctx->pExplainParaSet) {
    return TSDB_CODE_SUCCESS;
  }
  SQWExplainParaIdentity* pIdentity = qwFindExplainParaIdentity(ctx->pExplainParaSet, paraId, generation);
  if (NULL == pIdentity) {
    qDebug("%s ignore terminal state for stale explain para, paraId:%d, generation:%" PRIu64,
           __func__, paraId, generation);
    return TSDB_CODE_SUCCESS;
  }
  if (retired) {
    pIdentity->retired = true;
  } else {
    pIdentity->terminal = true;
  }
  return qwFreezeExplainCompletionLocked(ctx);
}

int32_t qwApplyExplainParaSetUpdate(SQWTaskCtx* ctx, const SQWExplainParaSetUpdate* pUpdate) {
  if (NULL == ctx || NULL == pUpdate || NULL == pUpdate->pIdentities || !ctx->explain || 0 == pUpdate->version) {
    return TSDB_CODE_INVALID_PARA;
  }

  QW_LOCK(QW_WRITE, &ctx->lock);
  if (pUpdate->version <= ctx->paraSetVersion) {
    qDebug("%s ignore old explain para-set update, current:%" PRIu64 ", received:%" PRIu64,
           __func__, ctx->paraSetVersion, pUpdate->version);
    QW_UNLOCK(QW_WRITE, &ctx->lock);
    return TSDB_CODE_SUCCESS;
  }
  if (pUpdate->version != ctx->paraSetVersion + 1) {
    qError("%s explain para-set update skipped version, current:%" PRIu64 ", received:%" PRIu64,
           __func__, ctx->paraSetVersion, pUpdate->version);
    QW_UNLOCK(QW_WRITE, &ctx->lock);
    return TSDB_CODE_QRY_TASK_STATUS_ERROR;
  }

  int32_t count = (int32_t)taosArrayGetSize(pUpdate->pIdentities);
  if (count <= 0 || count > 65536) {
    QW_UNLOCK(QW_WRITE, &ctx->lock);
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  SArray* pReplacement = taosArrayInit(count, sizeof(SQWExplainParaIdentity));
  if (NULL == pReplacement) {
    QW_UNLOCK(QW_WRITE, &ctx->lock);
    return terrno;
  }

  int32_t code = TSDB_CODE_SUCCESS;
  for (int32_t i = 0; i < count; ++i) {
    const SQWExplainParaIdentity* pInput = taosArrayGet(pUpdate->pIdentities, i);
    if (NULL == pInput || pInput->paraId < 0 || 0 == pInput->generation ||
        NULL != qwFindExplainParaIdentity(pReplacement, pInput->paraId, pInput->generation)) {
      code = TSDB_CODE_QRY_INVALID_INPUT;
      break;
    }
    SQWExplainParaIdentity identity = {.paraId = pInput->paraId, .generation = pInput->generation};
    SQWExplainParaIdentity* pPrevious =
        qwFindExplainParaIdentity(ctx->pExplainParaSet, identity.paraId, identity.generation);
    if (NULL != pPrevious) {
      identity.retired = pPrevious->retired;
      identity.terminal = pPrevious->terminal;
    }
    if (NULL == taosArrayPush(pReplacement, &identity)) {
      code = terrno;
      break;
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    taosArrayDestroy(ctx->pExplainParaSet);
    ctx->pExplainParaSet = pReplacement;
    pReplacement = NULL;
    ctx->paraSetVersion = pUpdate->version;
    taosArrayDestroy(ctx->pExplainCompletionSet);
    ctx->pExplainCompletionSet = NULL;
    ctx->explainCompletionVersion = 0;
    code = qwFreezeExplainCompletionLocked(ctx);
  }
  taosArrayDestroy(pReplacement);
  QW_UNLOCK(QW_WRITE, &ctx->lock);
  return code;
}

int32_t qwRetireExplainPara(SQWTaskCtx* ctx, int32_t paraId, uint64_t generation) {
  if (NULL == ctx || paraId < 0 || 0 == generation) {
    return TSDB_CODE_INVALID_PARA;
  }
  QW_LOCK(QW_WRITE, &ctx->lock);
  int32_t code = qwMarkExplainParaStateLocked(ctx, paraId, generation, true);
  QW_UNLOCK(QW_WRITE, &ctx->lock);
  return code;
}

static int32_t qwFreezeExplainParaSet(SQWTaskCtx* ctx) {
  if (NULL == ctx || NULL == ctx->pParas || NULL == ctx->pParaOrder) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (!ctx->explain) {
    return TSDB_CODE_SUCCESS;
  }
  if (NULL != ctx->pExplainParaSet || ctx->paraSetVersion != 0) {
    qError("%s explain para set already initialized, version:%" PRIu64 ", set:%p", __func__, ctx->paraSetVersion,
           ctx->pExplainParaSet);
    return TSDB_CODE_QRY_TASK_STATUS_ERROR;
  }

  int32_t count = (int32_t)taosArrayGetSize(ctx->pParaOrder);
  if (count <= 0) {
    return TSDB_CODE_QRY_TASK_CTX_NOT_EXIST;
  }
  SArray* pSet = taosArrayInit(count, sizeof(SQWExplainParaIdentity));
  if (NULL == pSet) {
    return terrno;
  }
  for (int32_t i = 0; i < count; ++i) {
    int32_t* pParaId = taosArrayGet(ctx->pParaOrder, i);
    SQWParaCtx** ppPara = NULL == pParaId ? NULL : taosHashGet(ctx->pParas, pParaId, sizeof(*pParaId));
    if (NULL == ppPara || NULL == *ppPara) {
      taosArrayDestroy(pSet);
      qError("%s missing para while freezing explain para set, index:%d", __func__, i);
      return TSDB_CODE_QRY_TASK_CTX_NOT_EXIST;
    }
    SQWExplainParaIdentity identity = {.paraId = (*ppPara)->paraId, .generation = (*ppPara)->generation};
    if (NULL == taosArrayPush(pSet, &identity)) {
      int32_t code = terrno;
      taosArrayDestroy(pSet);
      return code;
    }
  }

  SQWExplainParaSetUpdate update = {.version = 1, .pIdentities = pSet};
  int32_t code = qwApplyExplainParaSetUpdate(ctx, &update);
  taosArrayDestroy(pSet);
  return code;
}

static int32_t qwInitParaResponseState(SQWTaskCtx* ctx, int32_t paraCount) {
  if (NULL == ctx || paraCount <= 0) {
    return TSDB_CODE_INVALID_PARA;
  }

  int32_t code = qwFreezeExplainParaSet(ctx);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }

  ctx->pReadyParas = taosHashInit(paraCount, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), false, HASH_ENTRY_LOCK);
  if (NULL == ctx->pReadyParas) {
    return terrno;
  }

  ctx->expectedParas = paraCount;
  ctx->outputReadyParas = 0;
  ctx->finishedParas = 0;
  ctx->rspState = QW_RSP_WAIT_OUTPUT;
  ctx->firstErrCode = TSDB_CODE_SUCCESS;
  ctx->firstErrParaId = -1;
  return TSDB_CODE_SUCCESS;
}

/* Caller holds ctx->lock. Only the thread that changes WAIT_OUTPUT to SENDING sends. */
static bool qwClaimParaResponseLocked(SQWTaskCtx* ctx) {
  if (NULL == ctx || ctx->activation != QW_TASK_ACTIVE || ctx->rspState != QW_RSP_WAIT_OUTPUT ||
      NULL == ctx->pReadyParas || ctx->outputReadyParas != ctx->expectedParas) {
    return false;
  }
  ctx->rspState = QW_RSP_SENDING;
  return true;
}

static int32_t qwSendClaimedParaResponse(QW_FPARAMS_DEF, SQWTaskCtx* ctx) {
  int32_t code = qwSendQueryRsp(QW_FPARAMS(), ctx->queryMsgType + 1, ctx, TSDB_CODE_SUCCESS, false);
  if (TSDB_CODE_SUCCESS != code) {
    // The only thread allowed to send this response has just failed to do so; record it with the
    // para bookkeeping that led here, otherwise the caller only sees a bare code.
    QW_TASK_ELOG("failed to send the parallel query response, msgType:%d, ready:%d/%d, code:%x - %s",
                 ctx->queryMsgType + 1, ctx->outputReadyParas, ctx->expectedParas, code, tstrerror(code));
  }
  QW_LOCK(QW_WRITE, &ctx->lock);
  ctx->rspState = TSDB_CODE_SUCCESS == code ? QW_RSP_SENT : QW_RSP_ERROR_SENT;
  QW_UNLOCK(QW_WRITE, &ctx->lock);
  return code;
}

static int32_t qwReportParaReady(QW_FPARAMS_DEF, SQWTaskCtx* ctx, SQWParaCtx* para) {
  if (NULL == ctx || NULL == para) {
    return TSDB_CODE_INVALID_PARA;
  }

  bool sendResponse = false;
  bool becameReady = false;
  int32_t code = TSDB_CODE_SUCCESS;
  QW_LOCK(QW_WRITE, &ctx->lock);
  if (ctx->activation != QW_TASK_ACTIVE || ctx->rspState != QW_RSP_WAIT_OUTPUT || NULL == ctx->pReadyParas) {
    QW_UNLOCK(QW_WRITE, &ctx->lock);
    return TSDB_CODE_SUCCESS;
  }

  if (!para->outputReady) {
    uint8_t ready = 1;
    code = taosHashPut(ctx->pReadyParas, &para->paraId, sizeof(para->paraId), &ready, sizeof(ready));
    if (TSDB_CODE_SUCCESS == code) {
      para->outputReady = true;
      ++ctx->outputReadyParas;
      becameReady = true;
    } else {
      QW_TASK_ELOG("failed to record ready para, paraId:%d, ready:%d/%d, code:%x - %s", para->paraId,
                   ctx->outputReadyParas, ctx->expectedParas, code, tstrerror(code));
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    sendResponse = qwClaimParaResponseLocked(ctx);
  }
  if (getenv("TSDB_FETCH_LAT") != NULL && becameReady) {
    fprintf(stderr, "PARA_READY ts=%" PRId64 " para=%d ready=%d/%d\n", (int64_t)taosGetTimestampUs(), para->paraId,
            ctx->outputReadyParas, ctx->expectedParas);
  }
  if (getenv("TSDB_FETCH_LAT") != NULL && sendResponse) {
    fprintf(stderr, "QRESP_SEND ts=%" PRId64 " ready=%d/%d\n", (int64_t)taosGetTimestampUs(), ctx->outputReadyParas,
            ctx->expectedParas);
  }
  QW_UNLOCK(QW_WRITE, &ctx->lock);

  if (becameReady) {
    QW_STAT_INC(mgmt->stat.msgStat.paraFirstOutputReady, 1);
  }

  if (TSDB_CODE_SUCCESS != code || !sendResponse) {
    return code;
  }

  return qwSendClaimedParaResponse(QW_FPARAMS(), ctx);
}

/*
 * Promote one para's failure to a task-level error.
 *
 * Where the error is delivered depends on how far the response got:
 *  - WAIT_OUTPUT: the client is still waiting for its query response, so that response carries the
 *    error;
 *  - SENDING/SENT: the successful response is out (or on its way), so the error belongs to the
 *    fetch stream -- record it in rspCode and, if a fetch is already waiting, answer that fetch.
 *
 * This applies to every para-count, including the single-para compatibility case of an enabled
 * contract. Gating the whole thing on expectedParas > 1 is what turned a failed parallel query
 * into an apparent hang: nothing was sent, and POST_CQUERY has no "response not yet sent" fallback.
 */
/* The fetch-serving critical section: read this stream's sink, build the response, send it. Only
 * one handler may be inside it at a time, so the responses leave in block order. */
static void qwFetchSvcLock(SQWTaskCtx* ctx) {
  if (ctx != NULL && ctx->fetchSvcLock != NULL) {
    (void)taosThreadMutexLock(ctx->fetchSvcLock);
  }
}

static void qwFetchSvcUnlock(SQWTaskCtx* ctx) {
  if (ctx != NULL && ctx->fetchSvcLock != NULL) {
    (void)taosThreadMutexUnlock(ctx->fetchSvcLock);
  }
}

static int32_t qwFailTaskFromPara(QW_FPARAMS_DEF, SQWTaskCtx* ctx, SQWParaCtx* failedPara, int32_t errCode) {
  if (NULL == ctx || TSDB_CODE_SUCCESS == errCode) {
    return TSDB_CODE_INVALID_PARA;
  }

  bool           sendQueryError = false;
  bool           replyFetch = false;
  SRpcHandleInfo fetchConn = {0};
  int32_t        fetchMsgType = 0;

  QW_LOCK(QW_WRITE, &ctx->lock);

  if (ctx->rspState == QW_RSP_WAIT_OUTPUT) {
    ctx->firstErrCode = errCode;
    ctx->firstErrParaId = NULL == failedPara ? -1 : failedPara->paraId;
    ctx->rspState = QW_RSP_SENDING;
    sendQueryError = true;
  } else {
    // The response is out (or being sent): the fetch stream carries this error from now on.
    QW_UPDATE_RSP_CODE(ctx, errCode);
    if (QW_EVENT_RECEIVED(ctx, QW_EVENT_FETCH) && !ctx->inFetch) {
      // Claim the waiting fetch under the same lock that the fetch path uses to register it, so
      // exactly one thread answers it.
      QW_SET_EVENT_PROCESSED(ctx, QW_EVENT_FETCH);
      fetchConn = ctx->dataConnInfo;
      fetchMsgType = ctx->fetchMsgType;
      replyFetch = true;
    }
  }

  if (sendQueryError || replyFetch) {
    if (NULL != failedPara) {
      int32_t stateCode =
          qwMarkExplainParaStateLocked(ctx, failedPara->paraId, failedPara->generation, false);
      if (TSDB_CODE_SUCCESS != stateCode) {
        QW_TASK_ELOG("failed to mark explain para terminal, paraId:%d, code:%s", failedPara->paraId,
                     tstrerror(stateCode));
      }
    }
    // No para can change the outcome any more: stop the rest instead of letting them run.
    if (NULL != ctx->pParas) {
      void* iter = taosHashIterate(ctx->pParas, NULL);
      while (NULL != iter) {
        SQWParaCtx* para = *(SQWParaCtx**)iter;
        if (NULL != para && para != failedPara) {
          QW_LOCK(QW_WRITE, &para->lock);
          if (para->phase < QW_PARA_FINISHED) {
            para->phase = QW_PARA_DROPPED;
          }
          QW_UNLOCK(QW_WRITE, &para->lock);
          int32_t stateCode = qwMarkExplainParaStateLocked(ctx, para->paraId, para->generation, true);
          if (TSDB_CODE_SUCCESS != stateCode) {
            QW_TASK_ELOG("failed to retire explain para, paraId:%d, code:%s", para->paraId,
                         tstrerror(stateCode));
          }
        }
        iter = taosHashIterate(ctx->pParas, iter);
      }
    }
  }

  QW_UNLOCK(QW_WRITE, &ctx->lock);

  int32_t code = TSDB_CODE_SUCCESS;
  if (sendQueryError) {
    code = qwSendQueryRsp(QW_FPARAMS(), ctx->queryMsgType + 1, ctx, errCode, false);
    QW_LOCK(QW_WRITE, &ctx->lock);
    ctx->rspState = QW_RSP_ERROR_SENT;
    QW_UNLOCK(QW_WRITE, &ctx->lock);
  }
  if (replyFetch) {
    int32_t fetchCode = qwBuildAndSendFetchRsp(ctx, fetchMsgType + 1, &fetchConn, NULL, 0, errCode);
    if (TSDB_CODE_SUCCESS != fetchCode) {
      QW_TASK_ELOG("failed to answer the waiting fetch with the para error, code:%x - %s", fetchCode,
                   tstrerror(fetchCode));
    }
    /* Every fetch the client already pipelined behind that one fails with the same code. */
    (void)qwFailPendingClientFetches(QW_FPARAMS(), ctx, errCode, false);
  }
  return code;
}

static int32_t qwMarkParaFinished(SQWTaskCtx* ctx, SQWParaCtx* para, bool* pTaskDone) {
  if (NULL == ctx || NULL == para || NULL == pTaskDone) {
    return TSDB_CODE_INVALID_PARA;
  }

  *pTaskDone = false;
  int32_t code = TSDB_CODE_SUCCESS;
  QW_LOCK(QW_WRITE, &ctx->lock);
  QW_LOCK(QW_WRITE, &para->lock);
  if (!para->queryEnd && para->phase != QW_PARA_DROPPED && para->phase != QW_PARA_FAILED) {
    para->queryEnd = true;
    para->phase = QW_PARA_FINISHED;
    ++ctx->finishedParas;
    qDebug("para finished, paraId:%d, generation:%" PRIu64 ", finishedParas:%d/%d", para->paraId, para->generation,
          ctx->finishedParas, ctx->expectedParas);
    code = qwMarkExplainParaStateLocked(ctx, para->paraId, para->generation, false);
    if (ctx->finishedParas == ctx->expectedParas) {
      ctx->queryExecDone = true;
      *pTaskDone = true;
    }
  }
  QW_UNLOCK(QW_WRITE, &para->lock);
  QW_UNLOCK(QW_WRITE, &ctx->lock);
  QW_TRACE_PQF0("PQF para fin id:%d finished:%d/%d taskDone:%d execDone:%d", para->paraId, ctx->finishedParas,
                ctx->expectedParas, (int32_t)*pTaskDone, (int32_t)ctx->queryExecDone);
  return code;
}

static const SPhysiNode* qwFindNodeLocalMerge(const SPhysiNode* pNode, const SPhysiNode** ppFound) {
  if (NULL == pNode || NULL == ppFound) {
    return NULL;
  }
  if (pNode->paraPlan.para.localMergeScope == LOCAL_MERGE_DNODE_VNODE_TASKS) {
    if (NULL != *ppFound) {
      return NULL;
    }
    *ppFound = pNode;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (NULL == qwFindNodeLocalMerge((const SPhysiNode*)pChild, ppFound)) {
      return NULL;
    }
  }
  return pNode;
}

static int32_t qwSetupNodeLocalMerge(QW_FPARAMS_DEF, SQWTaskCtx* ctx, const SSubplan* pPlan,
                                      const SPhysiNode* pPhysi) {
  if (NULL == ctx || NULL == pPlan || NULL == pPhysi || pPhysi->paraPlan.para.localMergeScope != LOCAL_MERGE_DNODE_VNODE_TASKS) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (NULL == pPlan->pLocalMergeContract || pPhysi->paraPlan.para.localMergeFunctionId <= 0 || pPhysi->paraPlan.para.localMergeReducerId < 0 ||
      (pPhysi->paraPlan.para.localMergeRole != LOCAL_MERGE_ROLE_PRODUCER && pPhysi->paraPlan.para.localMergeRole != LOCAL_MERGE_ROLE_CONSUMER)) {
    QW_TASK_ELOG("invalid node-scope local-merge plan, scope:%d, role:%d, functionId:%d, reducerId:%d, contract:%p",
                 pPhysi->paraPlan.para.localMergeScope, pPhysi->paraPlan.para.localMergeRole, pPhysi->paraPlan.para.localMergeFunctionId,
                 pPhysi->paraPlan.para.localMergeReducerId, pPlan->pLocalMergeContract);
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  if (pPlan->pLocalMergeContract->registryKey.queryId != qId || pPlan->pLocalMergeContract->registryKey.clientId != cId ||
      pPlan->pLocalMergeContract->registryKey.functionId != pPhysi->paraPlan.para.localMergeFunctionId) {
    QW_TASK_ELOG("node-scope local-merge contract key does not match task, functionId:%d", pPhysi->paraPlan.para.localMergeFunctionId);
    return TSDB_CODE_QRY_INVALID_INPUT;
  }

  QW_ERR_RET(qAcquireNodeLocalMergeState(pPlan->pLocalMergeContract, pPhysi->paraPlan.para.localMergeReducerId,
                                         &ctx->nodeLocalMergeHeader));
  if (pPhysi->paraPlan.para.localMergeRole == LOCAL_MERGE_ROLE_CONSUMER) {
    return TSDB_CODE_SUCCESS;
  }

  SLocalMergeProducerIdentity* pMatched = NULL;
  for (int32_t i = 0; i < taosArrayGetSize(pPlan->pLocalMergeContract->pProducerIds); ++i) {
    SLocalMergeProducerIdentity* pIdentity = taosArrayGet(pPlan->pLocalMergeContract->pProducerIds, i);
    if (NULL != pIdentity && pIdentity->sId == sId && pIdentity->queryId == qId && pIdentity->clientId == cId &&
        pIdentity->taskId == tId && pIdentity->refId == rId && pIdentity->execId == eId) {
      if (NULL != pMatched) {
        QW_TASK_ELOG("ambiguous node-scope local-merge producer identity, taskId:%" PRIu64, tId);
        (void)qCancelNodeLocalMergeState(ctx->nodeLocalMergeHeader);
        qReleaseNodeLocalMergeState(ctx->nodeLocalMergeHeader, false);
        ctx->nodeLocalMergeHeader = NULL;
        return TSDB_CODE_QRY_INVALID_INPUT;
      }
      pMatched = pIdentity;
    }
  }
  if (NULL == pMatched) {
    QW_TASK_ELOG("node-scope local-merge producer absent from contract, taskId:%" PRIu64 ", execId:%d", tId, eId);
    (void)qCancelNodeLocalMergeState(ctx->nodeLocalMergeHeader);
    qReleaseNodeLocalMergeState(ctx->nodeLocalMergeHeader, false);
    ctx->nodeLocalMergeHeader = NULL;
    return TSDB_CODE_QRY_INVALID_INPUT;
  }

  ctx->nodeLocalMergeMember = (SLocalMergeMemberIdentity){.isTaskPara = false, .producer = *pMatched};
  int32_t code = qRegisterNodeLocalMergeProducer(ctx->nodeLocalMergeHeader, &ctx->nodeLocalMergeMember);
  if (TSDB_CODE_SUCCESS != code) {
    (void)qCancelNodeLocalMergeState(ctx->nodeLocalMergeHeader);
    qReleaseNodeLocalMergeState(ctx->nodeLocalMergeHeader, false);
    ctx->nodeLocalMergeHeader = NULL;
    return code;
  }
  ctx->nodeLocalMergeProducer = true;
  ctx->nodeLocalMergeRegistered = true;
  return TSDB_CODE_SUCCESS;
}

/*
 * Copy subquery endpoints for one newly created task.
 *
 * Task teardown frees each element (taosArrayDestroyP with a NULL destructor still frees the
 * element pointers), so a new task may not share the nodes with any other: every entry is a
 * value copy. The node is a plain struct -- address, ids and range -- with no owned memory.
 */
static SArray* qwCloneSubEndPoints(const SArray* pSrc) {
  if (NULL == pSrc || taosArrayGetSize(pSrc) == 0) {
    return NULL;
  }
  SArray* pDst = taosArrayInit(taosArrayGetSize(pSrc), POINTER_BYTES);
  if (NULL == pDst) {
    return NULL;
  }
  for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pSrc); ++i) {
    const SDownstreamSourceNode* pSrcNode = taosArrayGetP(pSrc, i);
    SDownstreamSourceNode*       pNode = taosMemoryCalloc(1, sizeof(*pNode));
    if (NULL == pNode) {
      taosArrayDestroyP(pDst, NULL);
      return NULL;
    }
    if (NULL != pSrcNode) {
      *pNode = *pSrcNode;
    }
    if (NULL == taosArrayPush(pDst, &pNode)) {
      taosMemoryFree(pNode);
      taosArrayDestroyP(pDst, NULL);
      return NULL;
    }
  }
  return pDst;
}

static int32_t qwQueueParaQuery(QW_FPARAMS_DEF, SQWTaskCtx* ctx, SQWParaCtx* para, SRpcHandleInfo* pConn) {
  if (NULL == ctx || NULL == para || NULL == pConn) {
    return TSDB_CODE_INVALID_PARA;
  }

  int32_t checksumCode = tValidateQueryParaReqChecksum(&para->inputShard);
  if (TSDB_CODE_SUCCESS != checksumCode) {
    QW_TASK_ELOG("refuse to queue para with invalid input range checksum, paraId:%d, code:%s", para->paraId,
                 tstrerror(checksumCode));
    return checksumCode;
  }

  QW_LOCK(QW_WRITE, &para->lock);
  /*
   * A running para owns its executor and must not be queued again: the wake path reads the phase
   * and queues as two separate steps, so the para it saw idle can be claimed by another handler
   * before the queue call lands. Clobbering RUNNING with QUEUED there would hand the same
   * executor to a second owner thread, and the loser of qExecTaskOpt aborts the whole query with
   * "Multiple retrieval of this query".
   */
  if (para->retired || para->queryInQueue || para->phase == QW_PARA_RUNNING ||
      para->phase == QW_PARA_FINISHED || para->phase == QW_PARA_FAILED || para->phase == QW_PARA_DROPPED) {
    QW_UNLOCK(QW_WRITE, &para->lock);
    return TSDB_CODE_SUCCESS;
  }

  EQWParaPhase prevPhase = para->phase;
  para->phase = QW_PARA_QUEUED;
  para->queryInQueue = true;
  ++para->messageRefs;
  int32_t code = qwBuildAndSendParaCQueryMsg(QW_FPARAMS(), pConn, ctx->taskType, para->paraId, para->generation);
  if (TSDB_CODE_SUCCESS != code) {
    --para->messageRefs;
    para->phase = prevPhase;
    para->queryInQueue = false;
  }
  QW_UNLOCK(QW_WRITE, &para->lock);
  if (TSDB_CODE_SUCCESS == code) {
    QW_STAT_INC(mgmt->stat.msgStat.paraCqueryWakeups, 1);
    if (getenv("TSDB_FETCH_LAT") != NULL) {
      qDebug("QENQ ts=%" PRId64 " tid=%" PRId64 " para=%d prev=%d", (int64_t)taosGetTimestampUs(),
            (int64_t)taosGetSelfPthreadId(), para->paraId, (int32_t)prevPhase);
    }
  }
  return code;
}

/*
 * Tell the query's producers that a client fetch is waiting on a sink with nothing to hand out.
 * A blocked para gets a CQuery message queued so a handler runs it again; a para whose execution
 * is still running only gets a wakeup wish (its phase is RUNNING and queueing it again would let
 * two threads drive the same executor), which qwSettleParaExec turns into that message the moment
 * the execution unwinds. A single-producer task without output shards is continued through the
 * task-level CQuery instead.
 */
static int32_t qwWakeProducers(QW_FPARAMS_DEF, SQWTaskCtx *ctx, SRpcHandleInfo *pConn, int32_t outputShardId) {
  int32_t code = TSDB_CODE_SUCCESS;
  QW_LOCK(QW_WRITE, &ctx->lock);

  if (ctx->expectedParas > 1 || ctx->paraDesc.dynamicShards) {
    SArray* wakeups = taosArrayInit(ctx->expectedParas, sizeof(int32_t));
    if (NULL == wakeups) {
      code = terrno;
      goto _return;
    }
    int32_t wakeupCode = outputShardId >= 0
                             ? dsSelectWakeupParasByOutputShard(ctx->sinkHandle, outputShardId, wakeups)
                             : dsSelectWakeupParas(ctx->sinkHandle, wakeups);
    if (TSDB_CODE_SUCCESS != wakeupCode) {
      taosArrayDestroy(wakeups);
      code = wakeupCode;
      goto _return;
    }
    if (getenv("TSDB_FETCH_LAT") != NULL) {
      qDebug("WAKE ts=%" PRId64 " tid=%" PRId64 " shard=%d sel=%d", (int64_t)taosGetTimestampUs(),
            (int64_t)taosGetSelfPthreadId(), outputShardId, (int32_t)taosArrayGetSize(wakeups));
    }
    for (int32_t i = 0; i < (int32_t)taosArrayGetSize(wakeups); ++i) {
      int32_t* paraId = taosArrayGet(wakeups, i);
      SQWParaCtx** para = paraId == NULL || ctx->pParas == NULL ? NULL :
                          taosHashGet(ctx->pParas, paraId, sizeof(*paraId));
      if (NULL == para || NULL == *para) {
        taosArrayDestroy(wakeups);
        code = TSDB_CODE_QRY_TASK_CTX_NOT_EXIST;
        goto _return;
      }
      QW_LOCK(QW_WRITE, &(*para)->lock);
      bool blocked = (*para)->phase == QW_PARA_BLOCKED;
      (*para)->queryContinue = true;
      QW_UNLOCK(QW_WRITE, &(*para)->lock);
      if (blocked) {
        code = qwQueueParaQuery(QW_FPARAMS(), ctx, *para, pConn);
        if (TSDB_CODE_SUCCESS != code) {
          taosArrayDestroy(wakeups);
          goto _return;
        }
      }
    }
    taosArrayDestroy(wakeups);
  } else if (-1 == ctx->phase || false == ctx->queryGotData) {
    QW_TASK_DLOG_E("task query unfinished");
  } else if (QW_QUERY_RUNNING(ctx)) {
    atomic_store_8((int8_t *)&ctx->queryContinue, 1);
  } else if (0 == atomic_load_8((int8_t *)&ctx->queryInQueue)) {
    code = qwUpdateTaskStatus(QW_FPARAMS(), JOB_TASK_STATUS_EXEC, ctx->dynamicTask);
    if (TSDB_CODE_SUCCESS != code) {
      goto _return;
    }
    atomic_store_8((int8_t *)&ctx->queryInQueue, 1);
    code = qwBuildAndSendCQueryMsg(QW_FPARAMS(), pConn, ctx->taskType);
  }

_return:
  QW_UNLOCK(QW_WRITE, &ctx->lock);
  return code;
}

void qwDiscardRetiredParaCQueryLocked(SQWParaCtx* pPara) {
  if (NULL == pPara) {
    return;
  }
  if (pPara->messageRefs > 0) {
    --pPara->messageRefs;
  }
  pPara->queryInQueue = false;
  pPara->queryContinue = false;
  pPara->phase = QW_PARA_DROPPED;
}

static void qwDiscardStagedParaQueries(SQWTaskCtx* ctx) {
  if (ctx == NULL || ctx->pStagedParaMsgs == NULL) {
    return;
  }

  for (int32_t i = 0; i < (int32_t)taosArrayGetSize(ctx->pStagedParaMsgs); ++i) {
    SRpcMsg* pMsg = taosArrayGet(ctx->pStagedParaMsgs, i);
    SQueryContinueReq* pReq = pMsg == NULL ? NULL : pMsg->pCont;
    if (pReq != NULL && ctx->pParas != NULL) {
      SQWParaCtx** ppPara = taosHashGet(ctx->pParas, &pReq->paraId, sizeof(pReq->paraId));
      if (ppPara != NULL && *ppPara != NULL) {
        QW_LOCK(QW_WRITE, &(*ppPara)->lock);
        if ((*ppPara)->messageRefs > 0) {
          --(*ppPara)->messageRefs;
        }
        if ((*ppPara)->phase == QW_PARA_QUEUED && (*ppPara)->queryInQueue) {
          (*ppPara)->phase = QW_PARA_NEW;
          (*ppPara)->queryInQueue = false;
        }
        QW_UNLOCK(QW_WRITE, &(*ppPara)->lock);
      }
    }
    if (pMsg != NULL) {
      rpcFreeCont(pMsg->pCont);
      pMsg->pCont = NULL;
    }
  }
  taosArrayDestroy(ctx->pStagedParaMsgs);
  ctx->pStagedParaMsgs = NULL;
}

int32_t qwPrepareInitialParaQueries(QW_FPARAMS_DEF, SQWTaskCtx* ctx, SRpcHandleInfo* pConn) {
  if (NULL == ctx || NULL == ctx->pParas || NULL == ctx->pParaOrder || NULL == pConn) {
    return TSDB_CODE_INVALID_PARA;
  }

  QW_LOCK(QW_WRITE, &ctx->lock);
  if (ctx->activation != QW_TASK_ACTIVATING) {
    QW_UNLOCK(QW_WRITE, &ctx->lock);
    return TSDB_CODE_QRY_TASK_STATUS_ERROR;
  }
  if (ctx->pStagedParaMsgs != NULL) {
    QW_UNLOCK(QW_WRITE, &ctx->lock);
    return TSDB_CODE_QRY_TASK_STATUS_ERROR;
  }
  ctx->pStagedParaMsgs = taosArrayInit(taosArrayGetSize(ctx->pParaOrder), sizeof(SRpcMsg));
  if (ctx->pStagedParaMsgs == NULL) {
    int32_t code = terrno;
    QW_UNLOCK(QW_WRITE, &ctx->lock);
    return code;
  }
  QW_UNLOCK(QW_WRITE, &ctx->lock);

  for (int32_t i = 0; i < (int32_t)taosArrayGetSize(ctx->pParaOrder); ++i) {
    int32_t* paraId = taosArrayGet(ctx->pParaOrder, i);
    SQWParaCtx** ppPara = paraId == NULL ? NULL : taosHashGet(ctx->pParas, paraId, sizeof(*paraId));
    if (NULL == ppPara || NULL == *ppPara) {
      qwDiscardStagedParaQueries(ctx);
      return TSDB_CODE_QRY_TASK_CTX_NOT_EXIST;
    }

    SQueryContinueReq* pReq = rpcMallocCont(sizeof(*pReq));
    if (pReq == NULL) {
      int32_t code = terrno;
      qwDiscardStagedParaQueries(ctx);
      return code;
    }
    *pReq = (SQueryContinueReq){
        .header.vgId = mgmt->nodeId,
        .sId = sId,
        .queryId = qId,
        .clientId = cId,
        .taskId = tId,
        .execId = eId,
        .taskType = ctx->taskType,
        .paraId = (*ppPara)->paraId,
        .paraGeneration = (*ppPara)->generation,
    };

    QW_LOCK(QW_WRITE, &(*ppPara)->lock);
    if ((*ppPara)->phase != QW_PARA_NEW || (*ppPara)->queryInQueue) {
      QW_UNLOCK(QW_WRITE, &(*ppPara)->lock);
      rpcFreeCont(pReq);
      qwDiscardStagedParaQueries(ctx);
      return TSDB_CODE_QRY_TASK_STATUS_ERROR;
    }
    (*ppPara)->phase = QW_PARA_QUEUED;
    (*ppPara)->queryInQueue = true;
    ++(*ppPara)->messageRefs;
    QW_UNLOCK(QW_WRITE, &(*ppPara)->lock);

    SRpcMsg msg = {.msgType = TDMT_SCH_QUERY_CONTINUE, .pCont = pReq, .contLen = sizeof(*pReq), .info = *pConn};
    msg.info.qId = (int64_t)qId;
    if (taosArrayPush(ctx->pStagedParaMsgs, &msg) == NULL) {
      QW_LOCK(QW_WRITE, &(*ppPara)->lock);
      --(*ppPara)->messageRefs;
      (*ppPara)->phase = QW_PARA_NEW;
      (*ppPara)->queryInQueue = false;
      QW_UNLOCK(QW_WRITE, &(*ppPara)->lock);
      rpcFreeCont(pReq);
      qwDiscardStagedParaQueries(ctx);
      return terrno;
    }
  }

  return TSDB_CODE_SUCCESS;
}

int32_t qwPublishInitialParaQueries(QW_FPARAMS_DEF, SQWTaskCtx* ctx) {
  if (ctx == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  QW_LOCK(QW_WRITE, &ctx->lock);
  if (ctx->activation != QW_TASK_ACTIVATING || ctx->pStagedParaMsgs == NULL) {
    QW_UNLOCK(QW_WRITE, &ctx->lock);
    return TSDB_CODE_QRY_TASK_STATUS_ERROR;
  }
  SArray* pMsgs = ctx->pStagedParaMsgs;
  ctx->pStagedParaMsgs = NULL;
  ctx->activation = QW_TASK_ACTIVE;
  QW_UNLOCK(QW_WRITE, &ctx->lock);

  int32_t code = TSDB_CODE_SUCCESS;
  for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pMsgs); ++i) {
    SRpcMsg* pMsg = taosArrayGet(pMsgs, i);
    if (pMsg == NULL) {
      code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      break;
    }
    SQueryContinueReq* pReq = pMsg->pCont;
    int32_t paraId = pReq == NULL ? -1 : pReq->paraId;
    code = tmsgPutToQueue(&mgmt->msgCb, QUERY_QUEUE, pMsg);
    if (code != TSDB_CODE_SUCCESS) {
      // tmsgPutToQueue owns and frees pCont after a callback failure, so the
      // staged cleanup below cannot recover this para from the message.
      SQWParaCtx** ppPara = paraId < 0 || ctx->pParas == NULL ? NULL :
                            taosHashGet(ctx->pParas, &paraId, sizeof(paraId));
      if (ppPara != NULL && *ppPara != NULL) {
        QW_LOCK(QW_WRITE, &(*ppPara)->lock);
        if ((*ppPara)->messageRefs > 0) {
          --(*ppPara)->messageRefs;
        }
        QW_UNLOCK(QW_WRITE, &(*ppPara)->lock);
      }
      break;
    }
    pMsg->pCont = NULL;
  }

  if (code != TSDB_CODE_SUCCESS) {
    QW_LOCK(QW_WRITE, &ctx->lock);
    ctx->activation = QW_TASK_RETIRING;
    QW_UNLOCK(QW_WRITE, &ctx->lock);

    void* iter = taosHashIterate(ctx->pParas, NULL);
    while (iter != NULL) {
      SQWParaCtx* para = *(SQWParaCtx**)iter;
      if (para != NULL) {
        QW_LOCK(QW_WRITE, &para->lock);
        if (para->phase == QW_PARA_QUEUED || para->phase == QW_PARA_NEW) {
          para->phase = QW_PARA_DROPPED;
          para->queryInQueue = false;
        }
        QW_UNLOCK(QW_WRITE, &para->lock);
      }
      iter = taosHashIterate(ctx->pParas, iter);
    }

    QW_TASK_ELOG("failed to publish initial parallel queries, retire task, code:%s", tstrerror(code));
    ctx->pStagedParaMsgs = pMsgs;
    qwDiscardStagedParaQueries(ctx);
    return code;
  }
  taosArrayDestroy(pMsgs);
  return TSDB_CODE_SUCCESS;
}

static int32_t qwInitCompatParaCtx(QW_FPARAMS_DEF, SQWTaskCtx* ctx, qTaskInfo_t taskHandle, bool initResponseState) {
  if (NULL == ctx || NULL == taskHandle) {
    QW_TASK_ELOG("invalid compatibility para parameter, ctx:%p, taskHandle:%p", ctx, taskHandle);
    return TSDB_CODE_INVALID_PARA;
  }
  ctx->pParas = taosHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), false, HASH_ENTRY_LOCK);
  if (NULL == ctx->pParas) {
    QW_TASK_ELOG("failed to create para map, ctx:%p, code:%s", ctx, tstrerror(terrno));
    return terrno;
  }
  taosHashSetFreeFp(ctx->pParas, qwFreeParaCtx);
  ctx->pParaOrder = taosArrayInit(1, sizeof(int32_t));
  if (NULL == ctx->pParaOrder) {
    int32_t code = terrno;
    QW_TASK_ELOG("failed to create para order, ctx:%p, code:%s", ctx, tstrerror(code));
    taosHashCleanup(ctx->pParas);
    ctx->pParas = NULL;
    return code;
  }

  SQWParaCtx* pPara = taosMemoryCalloc(1, sizeof(*pPara));
  if (NULL == pPara) {
    int32_t code = terrno;
    QW_TASK_ELOG("failed to allocate compatibility para, ctx:%p, code:%s", ctx, tstrerror(code));
    taosArrayDestroy(ctx->pParaOrder);
    ctx->pParaOrder = NULL;
    taosHashCleanup(ctx->pParas);
    ctx->pParas = NULL;
    return code;
  }
  *pPara = (SQWParaCtx){
      .paraId = 0,
      .generation = 1,
      .phase = QW_PARA_RUNNING,
      .taskHandle = taskHandle,
      .executionRefs = 1,
  };
  int32_t paraId = pPara->paraId;
  int32_t putCode = taosHashPut(ctx->pParas, &paraId, sizeof(paraId), &pPara, sizeof(pPara));
  bool    inserted = (TSDB_CODE_SUCCESS == putCode);
  int32_t code = putCode;
  if (inserted && NULL == taosArrayPush(ctx->pParaOrder, &paraId)) {
    code = terrno;
  }
  if (TSDB_CODE_SUCCESS != code) {
    QW_TASK_ELOG("failed to register compatibility para, ctx:%p, paraId:%d, taskHandle:%p, code:%s", ctx, paraId,
                 taskHandle, tstrerror(code));
    if (inserted) {
      TAOS_UNUSED(taosHashRemove(ctx->pParas, &paraId, sizeof(paraId)));
    } else {
      taosMemoryFree(pPara);
    }
    taosArrayDestroy(ctx->pParaOrder);
    ctx->pParaOrder = NULL;
    taosHashCleanup(ctx->pParas);
    ctx->pParas = NULL;
    return code;
  }
  ctx->activation = QW_TASK_ACTIVE;
  ctx->generation = 1;
  ctx->nextParaGeneration = ctx->generation;
  return initResponseState ? qwInitParaResponseState(ctx, 1) : TSDB_CODE_SUCCESS;
}

static int32_t qwRegisterCompatProducer(QW_FPARAMS_DEF, SQWTaskCtx* ctx) {
  if (NULL == ctx || NULL == ctx->sinkHandle || NULL == ctx->pParas) {
    QW_TASK_ELOG("invalid compatibility producer parameter, ctx:%p, sink:%p, paras:%p", ctx,
                 NULL == ctx ? NULL : ctx->sinkHandle, NULL == ctx ? NULL : ctx->pParas);
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t paraId = 0;
  SQWParaCtx** ppPara = taosHashGet(ctx->pParas, &paraId, sizeof(paraId));
  if (NULL == ppPara || NULL == *ppPara) {
    QW_TASK_ELOG("compatibility para not found, ctx:%p, paraId:%d", ctx, paraId);
    return TSDB_CODE_QRY_TASK_CTX_NOT_EXIST;
  }
  /*
   * A dynamic per-shard sink publishes one output per execution shard, and the catalogue cannot
   * grow once a producer is active. The plan's requested count is the upper bound those outputs
   * are published for; the execution shards themselves are still created only when a fetch names
   * them, so the request is a capacity, not a decision.
   */
  int32_t expected = 1;
  if (ctx->paraDesc.dynamicShards && ctx->paraDesc.outputMode == OUTPUT_SHARD_KEEP_INPUT &&
      ctx->paraDesc.maxParaCount > 1) {
    expected = ctx->paraDesc.maxParaCount;
  }
  /*
   * The producer set of a dynamic subplan grows on demand, but a sink that indexes per-producer
   * state (the sharder's per-output streams) must know the largest id that can ever register:
   * for the hash-group merge sink the initial set is one producer, so without this bound the
   * streams array would only cover para 0 and every later shard would fail to put or end.
   */
  if (ctx->paraDesc.dynamicShards && ctx->paraDesc.maxParaCount > 1) {
    dsSetProducerCapacity(ctx->sinkHandle, ctx->paraDesc.maxParaCount);
  }
  int32_t code = dsPrepareProducers(ctx->sinkHandle, expected);
  if (TSDB_CODE_SUCCESS != code) {
    QW_TASK_ELOG("failed to prepare sink producer, sink:%p, paraId:%d, expected:%d, code:%s", ctx->sinkHandle, paraId,
                 expected, tstrerror(code));
    return code;
  }
  code = dsRegisterProducer(ctx->sinkHandle, paraId, (DataSinkProducerHandle*)&(*ppPara)->producer);
  if (TSDB_CODE_SUCCESS != code) {
    QW_TASK_ELOG("failed to register sink producer, sink:%p, paraId:%d, code:%s", ctx->sinkHandle, paraId,
                 tstrerror(code));
  }
  return code;
}

/*
 * Build the input-shard descriptor for a query that ends up with a single producer.
 *
 * This is the para contract, not the sink: the sink was already built from the plan node by
 * qCreateExecTaskWithParam, and whatever type the plan asked for is what the task has. All that is
 * missing here is the range this one producer covers and the scan snapshot it reads from.
 */
static int32_t qwCreateSingleParaInputShard(QW_FPARAMS_DEF, SQWTaskCtx* ctx, qTaskInfo_t taskHandle,
                                            SQueryParaReq* pInputShard) {
  if (ctx == NULL || taskHandle == NULL || pInputShard == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (ctx->paraDesc.dynamicShards) {
    /*
     * The dynamic subplan's first shard covers the placeholder range [0,1); the real shard set
     * is created on demand and each new shard records its own id when it is born. The range is
     * bookkeeping for the sink only -- it is not handed to the executor as a scan slice.
     */
    SQueryParaReq input = {.paraId = 0, .inputShardId = 0};
    input.range.type = PARA_EXEC_TABLE;
    input.range.tableListVersion = 1;
    input.range.range.ordinal.begin = 0;
    input.range.range.ordinal.end = 1;
    int32_t code = tBuildQueryParaReqChecksum(&input);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
    *pInputShard = input;
    QW_TASK_DLOG("%s", "dynamic-shard subplan recorded the first execution shard");
    return TSDB_CODE_SUCCESS;
  }
  if (!ctx->paraOutputShardsCapable || !ctx->paraDesc.enabled || ctx->paraDesc.outputMode == OUTPUT_SHARD_NONE ||
      (ctx->paraDesc.inputType != PARA_EXEC_TABLE && ctx->paraDesc.inputType != PARA_EXEC_GROUP &&
       ctx->paraDesc.inputType != PARA_EXEC_EXCHANGE && ctx->paraDesc.inputType != PARA_EXEC_BLOCK_RANGE &&
       ctx->paraDesc.inputType != PARA_EXEC_TIME_RANGE)) {
    return TSDB_CODE_SUCCESS;
  }

  if (ctx->paraDesc.inputType == PARA_EXEC_EXCHANGE) {
    /*
     * A single consumer for an upstream that published one shard still owns the sink and may
     * re-shard (fixed HASH_GROUP/STATIC_ROUTE output count). Record its one input shard so the output
     * shard response has a real source range instead of PARA_EXEC_NONE.
     */
    SQueryParaReq input = {.paraId = 0, .inputShardId = 0};
    input.range.type = PARA_EXEC_EXCHANGE;
    input.range.range.ordinal.begin = 0;
    input.range.range.ordinal.end = 1;
    int32_t code = tBuildQueryParaReqChecksum(&input);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
    *pInputShard = input;
    QW_TASK_DLOG("built single exchange consumer input shard, outputShards:%d", ctx->paraDesc.maxParaCount);
    return TSDB_CODE_SUCCESS;
  }

  if (ctx->paraDesc.inputType == PARA_EXEC_TIME_RANGE) {
    /*
     * A time-range producer that degenerated to one task still owns the sink that publishes its
     * output shards. Record the whole scan range it covers: without this input shard the task is
     * not marked as split-active and the published shards never reach the consumer, which shows
     * up as silently missing groups. An unbounded upper side stays INT64_MAX.
     */
    SParaTimeRange range = {0};
    bool           bounded = false;
    int32_t        code = qGetParaTaskTimeRange(taskHandle, &range, &bounded);
    if (code != TSDB_CODE_SUCCESS) {
      if (ctx->paraDesc.force) {
        QW_TASK_ELOG("single time-range producer cannot read its scan range, code:%s", tstrerror(code));
      } else {
        QW_TASK_DLOG("single time-range producer cannot read its scan range, code:%s", tstrerror(code));
      }
      return ctx->paraDesc.force ? TSDB_CODE_QRY_TASK_STATUS_ERROR : TSDB_CODE_SUCCESS;
    }
    SQueryParaReq input = {.paraId = 0, .inputShardId = 0};
    input.range.type = PARA_EXEC_TIME_RANGE;
    input.range.range.timeRange.begin = range.begin;
    input.range.range.timeRange.endExclusive = range.endExclusive;
    code = tBuildQueryParaReqChecksum(&input);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
    *pInputShard = input;
    QW_TASK_DLOG("built single time-range input shard, bounded:%d, range:[%" PRId64 ",%" PRId64 ")", (int)bounded,
                 range.begin, range.endExclusive);
    return TSDB_CODE_SUCCESS;
  }

  if (ctx->paraDesc.outputMode == OUTPUT_SHARD_HASH_GROUP) {
    /*
     * One producer still owns a hashed sink: record the whole input it covers so the published
     * shards carry a real source range. A group-range plan covers the group axis, a table plan the
     * table axis; both are the single [0,1) candidate here because no slicing happened.
     */
    SQueryParaReq input = {.paraId = 0, .inputShardId = 0};
    if (ctx->paraDesc.inputType == PARA_EXEC_BLOCK_RANGE) {
      input.range.type = PARA_EXEC_BLOCK_RANGE;
      input.range.tableListVersion = 1;
      input.range.range.blockRange.begin = 0;
      input.range.range.blockRange.end = UINT64_MAX;
    } else {
      input.range.type = ctx->paraDesc.inputType == PARA_EXEC_GROUP ? PARA_EXEC_GROUP : PARA_EXEC_TABLE;
      input.range.tableListVersion = 1;
      input.range.range.ordinal.end = 1;
    }
    int32_t code = tBuildQueryParaReqChecksum(&input);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
    *pInputShard = input;
    QW_TASK_DLOG("built single-producer group-hash input shard, outputShards:%d", ctx->paraDesc.maxParaCount);
    return TSDB_CODE_SUCCESS;
  }

  void*   tableList = NULL;
  int64_t scanNodeId = 0;
  int32_t code = qCreateParaTableListSnapshot(taskHandle, &scanNodeId, &tableList);
  if (code != TSDB_CODE_SUCCESS) {
    if (ctx->paraDesc.force) {
      QW_TASK_ELOG("failed to create single-para table-list snapshot, code:%s", tstrerror(code));
      return code;
    }
    /*
     * A task can hold more than one table scan: a hash join of two scans of the same stable is
     * executed in one vnode task, and no single table list describes its input. It is still one
     * producer that covers its whole input, so record that whole range -- the same bookkeeping
     * the group-hash single-producer case above uses -- instead of failing the query.
     */
    QW_TASK_DLOG("single-para snapshot unavailable, recording the whole input, code:%s", tstrerror(code));
    SQueryParaReq input = {.paraId = 0, .inputShardId = 0};
    if (ctx->paraDesc.inputType == PARA_EXEC_BLOCK_RANGE) {
      input.range.type = PARA_EXEC_BLOCK_RANGE;
      input.range.tableListVersion = 1;
      input.range.range.blockRange.begin = 0;
      input.range.range.blockRange.end = UINT64_MAX;
    } else {
      input.range.type = ctx->paraDesc.inputType == PARA_EXEC_GROUP ? PARA_EXEC_GROUP : PARA_EXEC_TABLE;
      input.range.tableListVersion = 1;
      input.range.range.ordinal.end = 1;
    }
    code = tBuildQueryParaReqChecksum(&input);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
    *pInputShard = input;
    return TSDB_CODE_SUCCESS;
  }
  int32_t tableCount = 0;
  code = qGetParaTableListCount(tableList, &tableCount);
  if (code != TSDB_CODE_SUCCESS || tableCount <= 0) {
    qReleaseParaTableListSnapshot(tableList);
    return code;
  }
  code = qwAcquirePreprocessSnapshot(mgmt, ctx, tableList);
  if (code != TSDB_CODE_SUCCESS) {
    qReleaseParaTableListSnapshot(tableList);
    return code;
  }
  code = qwValidatePreprocessSnapshotForTableList(mgmt, ctx, tableList);
  if (code != TSDB_CODE_SUCCESS) {
    qReleaseParaTableListSnapshot(tableList);
    return code;
  }

  if (ctx->paraDesc.inputType == PARA_EXEC_BLOCK_RANGE) {
    SQueryParaReq input = {.paraId = 0, .inputShardId = 0};
    input.range.type = PARA_EXEC_BLOCK_RANGE;
    input.range.tableListVersion = ctx->snapshot.tableListVersion;
    input.range.range.blockRange.begin = 0;
    input.range.range.blockRange.end = UINT64_MAX;
    code = tBuildQueryParaReqChecksum(&input);
    if (TSDB_CODE_SUCCESS != code) {
      qReleaseParaTableListSnapshot(tableList);
      return code;
    }
    *pInputShard = input;
    qReleaseParaTableListSnapshot(tableList);
    QW_TASK_DLOG("built single block-range input shard, blockHash:[0,%" PRIu64 "]", UINT64_MAX);
    return TSDB_CODE_SUCCESS;
  }

  SQueryParaReq input = {.paraId = 0, .inputShardId = 0};
  input.range.type = PARA_EXEC_TABLE;
  input.range.tableListVersion = ctx->snapshot.tableListVersion;
  input.range.range.ordinal.begin = 0;
  input.range.range.ordinal.end = tableCount;
  if (ctx->paraDesc.inputType == PARA_EXEC_GROUP) {
    int32_t groupCount = 0;
    code = qGetParaTableListGroupCount(tableList, &groupCount);
    if (code == TSDB_CODE_SUCCESS && groupCount > 0) {
      input.range.type = PARA_EXEC_GROUP;
      input.range.range.ordinal.end = groupCount;
    }
  }
  code = tBuildQueryParaReqChecksum(&input);
  if (code != TSDB_CODE_SUCCESS) {
    qReleaseParaTableListSnapshot(tableList);
    return code;
  }
  *pInputShard = input;
  ctx->pParaTableList = tableList;
  ctx->paraScanNodeId = scanNodeId;
  QW_TASK_DLOG("built single para input shard, tableRange:[%d,%d)", input.range.range.ordinal.begin,
               input.range.range.ordinal.end);
  return TSDB_CODE_SUCCESS;
}

/* Keep the plan template independent from the scheduler RPC buffer. */
static int32_t qwSaveParaTemplate(SQWTaskCtx* ctx, const SQWMsg* qwMsg) {
  if (NULL == ctx || NULL == qwMsg || NULL == qwMsg->msg || qwMsg->msgLen <= 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (ctx->pParaPlanMsg != NULL) {
    return TSDB_CODE_SUCCESS;
  }

  char* pPlanMsg = taosMemoryMalloc(qwMsg->msgLen);
  if (NULL == pPlanMsg) {
    return terrno;
  }
  TAOS_MEMCPY(pPlanMsg, qwMsg->msg, qwMsg->msgLen);
  ctx->pParaPlanMsg = pPlanMsg;
  ctx->paraPlanMsgLen = qwMsg->msgLen;
  return TSDB_CODE_SUCCESS;
}

/* A read handle is meaningful only on a real parallel-executor creation path. */
static void qwRefreshParaReadHandle(SQWTaskCtx* ctx, const SQWMsg* qwMsg) {
  ctx->paraReadHandle = *(SReadHandle*)qwMsg->node;
  ctx->paraCompressMsg = qwMsg->msgInfo.compressMsg;
}

static int32_t qwAddParaCtx(QW_FPARAMS_DEF, SQWTaskCtx* ctx, const SQueryParaReq* pInput, qTaskInfo_t taskHandle) {
  if (ctx == NULL || pInput == NULL || taskHandle == NULL || ctx->pParas == NULL || ctx->pParaOrder == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t checksumCode = tValidateQueryParaReqChecksum(pInput);
  if (TSDB_CODE_SUCCESS != checksumCode) {
    QW_TASK_ELOG("refuse to create para with invalid input range checksum, paraId:%d, code:%s", pInput->paraId,
                 tstrerror(checksumCode));
    return checksumCode;
  }
  SQWParaCtx* para = taosMemoryCalloc(1, sizeof(*para));
  if (para == NULL) return terrno;
  para->paraId = pInput->paraId;
  para->generation = 1;
  para->inputShard = *pInput;
  para->phase = QW_PARA_NEW;
  para->taskHandle = taskHandle;
  para->executionRefs = 1;
  int32_t putCode = taosHashPut(ctx->pParas, &para->paraId, sizeof(para->paraId), &para, sizeof(para));
  bool    inserted = (TSDB_CODE_SUCCESS == putCode);
  int32_t code = putCode;
  if (inserted && taosArrayPush(ctx->pParaOrder, &para->paraId) == NULL) code = terrno;
  if (code != TSDB_CODE_SUCCESS) {
    if (inserted) {
      /* Removing from pParas runs qwFreeParaCtx, which releases the para itself. */
      TAOS_UNUSED(taosHashRemove(ctx->pParas, &para->paraId, sizeof(para->paraId)));
    } else {
      taosMemoryFree(para);
    }
  }
  return code;
}

static int32_t qwGetNextParaId(const SQWTaskCtx* ctx, int32_t* pParaId) {
  if (NULL == ctx || NULL == ctx->pParaOrder || NULL == pParaId) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t nextId = 0;
  for (int32_t i = 0; i < (int32_t)taosArrayGetSize(ctx->pParaOrder); ++i) {
    const int32_t* pId = taosArrayGet(ctx->pParaOrder, i);
    if (NULL != pId && *pId >= nextId) {
      if (*pId == INT32_MAX) {
        return TSDB_CODE_QRY_INVALID_INPUT;
      }
      nextId = *pId + 1;
    }
  }
  *pParaId = nextId;
  return TSDB_CODE_SUCCESS;
}

static bool qwRangesOverlap(const SParaRange* pLeft, const SParaRange* pRight) {
  if (NULL == pLeft || NULL == pRight || pLeft->type != pRight->type) {
    return false;
  }
  if (pLeft->type == PARA_EXEC_TIME_RANGE) {
    return pLeft->range.timeRange.begin < pRight->range.timeRange.endExclusive &&
           pRight->range.timeRange.begin < pLeft->range.timeRange.endExclusive;
  }
  return pLeft->range.ordinal.begin < pRight->range.ordinal.end &&
         pRight->range.ordinal.begin < pLeft->range.ordinal.end;
}

int32_t qwAcquirePreprocessSnapshot(SQWorker* mgmt, SQWTaskCtx* ctx, const void* pTableList) {
  if (mgmt == NULL || ctx == NULL || pTableList == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t code = qGetParaTableListSnapshotInfo(pTableList, &ctx->snapshot.catalogEpoch,
                                                &ctx->snapshot.tableListVersion);
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed to read table-list snapshot, node:%d, code:%s", __func__, mgmt->nodeId, tstrerror(code));
    return code;
  }
  if (ctx->generation == 0) {
    ctx->generation = 1;
  }
  if (ctx->nextParaGeneration < ctx->generation) {
    ctx->nextParaGeneration = ctx->generation;
  }
  ctx->snapshot.taskGeneration = ctx->generation;
  ctx->snapshot.nodeId = mgmt->nodeId;
  return TSDB_CODE_SUCCESS;
}

static int32_t qwValidatePreprocessSnapshotForTableList(const SQWorker* mgmt, const SQWTaskCtx* ctx,
                                                        const void* pTableList) {
  if (mgmt == NULL || ctx == NULL || pTableList == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  uint64_t catalogEpoch = 0;
  uint64_t tableListVersion = 0;
  int32_t code = qGetParaTableListSnapshotInfo(pTableList, &catalogEpoch, &tableListVersion);
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed to read saved table-list snapshot, code:%s", __func__, tstrerror(code));
    return code;
  }
  if (ctx->snapshot.catalogEpoch == 0 || ctx->snapshot.tableListVersion == 0 ||
      ctx->snapshot.taskGeneration == 0 || ctx->snapshot.catalogEpoch != catalogEpoch ||
      ctx->snapshot.tableListVersion != tableListVersion || ctx->snapshot.taskGeneration != ctx->generation ||
      ctx->snapshot.nodeId != mgmt->nodeId) {
    qError("%s stale preprocess snapshot, node:%d/%d, generation:%" PRIu64 "/%" PRIu64
           ", catalogEpoch:%" PRIu64 "/%" PRIu64 ", tableListVersion:%" PRIu64 "/%" PRIu64,
           __func__, ctx->snapshot.nodeId, mgmt->nodeId, ctx->snapshot.taskGeneration, ctx->generation,
           ctx->snapshot.catalogEpoch, catalogEpoch, ctx->snapshot.tableListVersion, tableListVersion);
    return TSDB_CODE_CTG_VG_META_MISMATCH;
  }
  return TSDB_CODE_SUCCESS;
}

int32_t qwValidatePreprocessSnapshot(const SQWorker* mgmt, const SQWTaskCtx* ctx) {
  return qwValidatePreprocessSnapshotForTableList(mgmt, ctx, ctx == NULL ? NULL : ctx->pParaTableList);
}

static int32_t qwValidateDynamicParaRange(const SQWTaskCtx* ctx, const SParaRange* pRange) {
  if (NULL == ctx || NULL == pRange || pRange->type != ctx->paraDesc.inputType || NULL == ctx->pParaTableList) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (pRange->type == PARA_EXEC_TIME_RANGE) {
    if (pRange->tableListVersion != 0 || pRange->range.timeRange.begin >= pRange->range.timeRange.endExclusive ||
        pRange->range.timeRange.begin < ctx->paraTimeRange.begin ||
        pRange->range.timeRange.endExclusive > ctx->paraTimeRange.endExclusive) {
      return TSDB_CODE_QRY_INVALID_INPUT;
    }
    return TSDB_CODE_SUCCESS;
  }
  if (pRange->type == PARA_EXEC_BLOCK_RANGE) {
    if (pRange->tableListVersion != ctx->snapshot.tableListVersion ||
        pRange->range.blockRange.begin > pRange->range.blockRange.end) {
      return TSDB_CODE_QRY_INVALID_INPUT;
    }
    return TSDB_CODE_SUCCESS;
  }

  int32_t inputCount = 0;
  int32_t code = pRange->type == PARA_EXEC_GROUP ? qGetParaTableListGroupCount(ctx->pParaTableList, &inputCount)
                                                   : qGetParaTableListCount(ctx->pParaTableList, &inputCount);
  if (TSDB_CODE_SUCCESS != code || pRange->tableListVersion != ctx->snapshot.tableListVersion ||
      pRange->range.ordinal.begin < 0 ||
      pRange->range.ordinal.end < pRange->range.ordinal.begin || pRange->range.ordinal.end > inputCount) {
    return TSDB_CODE_SUCCESS == code ? TSDB_CODE_QRY_INVALID_INPUT : code;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t qwCreateDynamicParaTask(QW_FPARAMS_DEF, SQWTaskCtx* ctx, const SQueryParaReq* pInput,
                                       uint64_t paraGeneration, SQWParaCtx** ppPara) {
  if (NULL == ctx || NULL == pInput || NULL == ppPara || NULL == ctx->pParaPlanMsg || ctx->paraPlanMsgLen <= 0 ||
      NULL == ctx->pParaTableList || paraGeneration == 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  *ppPara = NULL;

  int32_t checksumCode = tValidateQueryParaReqChecksum(pInput);
  if (TSDB_CODE_SUCCESS != checksumCode) {
    QW_TASK_ELOG("refuse to create dynamic para with invalid input range checksum, paraId:%d, code:%s",
                 pInput->paraId, tstrerror(checksumCode));
    return checksumCode;
  }

  int32_t code = qwValidatePreprocessSnapshot(mgmt, ctx);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  SSubplan* pPlan = NULL;
  code = qMsgToSubplan(ctx->pParaPlanMsg, ctx->paraPlanMsgLen, &pPlan);
  if (TSDB_CODE_SUCCESS != code || NULL == pPlan) {
    return TSDB_CODE_SUCCESS == code ? TSDB_CODE_QRY_INVALID_MSG : code;
  }

  SReadHandle readHandle = ctx->paraReadHandle;
  SParaRange   sliceRange = pInput->range;
  if (pInput->range.type == PARA_EXEC_TIME_RANGE) {
    int32_t tableCount = 0;
    code = qGetParaTableListCount(ctx->pParaTableList, &tableCount);
    if (TSDB_CODE_SUCCESS != code || tableCount <= 0) {
      nodesDestroyNode((SNode*)pPlan);
      return TSDB_CODE_SUCCESS == code ? TSDB_CODE_QRY_INVALID_INPUT : code;
    }
    sliceRange = (SParaRange){.type = PARA_EXEC_TABLE, .tableListVersion = ctx->snapshot.tableListVersion};
    sliceRange.range.ordinal.end = tableCount;
    code = qApplyParaTimeRangeToReadHandle(&readHandle, &pInput->range.range.timeRange);
    if (TSDB_CODE_SUCCESS != code) {
      nodesDestroyNode((SNode*)pPlan);
      return code;
    }
  }

  SExecTaskPara execPara = {
      .paraId = pInput->paraId,
      .inputShardId = pInput->inputShardId,
      .paraGeneration = paraGeneration,
      .inputRange = pInput->range,
      .createDataSink = false,
  };
  code = qCreateParaScanTableListSlice(ctx->pParaTableList, ctx->paraScanNodeId, &sliceRange,
                                       (void**)&execPara.pScanSlices);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pPlan);
    return code;
  }

  qTaskInfo_t task = NULL;
  SArray*     subEnds = qwCloneSubEndPoints(ctx->paraSubEndPoints);
  taosEnableMemPoolUsage(ctx->memPoolSession);
  code = qCreateExecTaskWithParam(&readHandle, mgmt->nodeId, tId, pPlan, &execPara, &task, NULL,
                                  ctx->paraCompressMsg, NULL, OPTR_EXEC_MODEL_BATCH,
                                  subEnds != NULL ? &subEnds : NULL, ctx->explain);
  taosDisableMemPoolUsage();
  if (TSDB_CODE_SUCCESS != code || NULL == task) {
    if (NULL != task) {
      qDestroyTask(task);
    } else {
      qDestroyParaScanTableListSlices(execPara.pScanSlices);
    }
    taosArrayDestroy(subEnds);
    return TSDB_CODE_SUCCESS == code ? TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR : code;
  }

  SQWParaCtx* pPara = taosMemoryCalloc(1, sizeof(*pPara));
  if (NULL == pPara) {
    qDestroyTask(task);
    return terrno;
  }
  *pPara = (SQWParaCtx){
      .paraId = pInput->paraId,
      .generation = paraGeneration,
      .inputShard = *pInput,
      .phase = QW_PARA_NEW,
      .taskHandle = task,
      .executionRefs = 1,
  };
  *ppPara = pPara;
  return TSDB_CODE_SUCCESS;
}

/*
 * Materialise one execution shard of a dynamic scan subplan. It is the same subplan, cloned from
 * the same immutable template as every other shard, with its own input shard id; the shared sink
 * already has its output shard from the plan's capacity, so only the producer and the task are
 * created here. The task scans the whole local table list and the per-fetch uid parameter picks
 * the child, exactly as the single-shard dynamic scan does.
 */
static int32_t qwEnsureDynamicShardPara(QW_FPARAMS_DEF, SQWTaskCtx* ctx, int32_t shardId, SQWParaCtx** ppPara) {
  if (NULL == ctx || NULL == ppPara || shardId < 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  *ppPara = NULL;
  SQWParaCtx** ppExisting = ctx->pParas == NULL ? NULL : taosHashGet(ctx->pParas, &shardId, sizeof(shardId));
  if (NULL != ppExisting && NULL != *ppExisting) {
    *ppPara = *ppExisting;
    return TSDB_CODE_SUCCESS;
  }
  if (!ctx->paraDesc.dynamicShards || !ctx->paraDesc.dynamicScanSource ||
      shardId >= ctx->paraDesc.maxParaCount || NULL == ctx->pDynamicPlan) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  SQueryParaReq input = {.paraId = shardId, .inputShardId = shardId};
  input.range.type = PARA_EXEC_TABLE;
  /* A zero version is not a valid ordinal-range descriptor; the placeholder version only has to
   * be stable across the shards of one decision. */
  input.range.tableListVersion = ctx->snapshot.tableListVersion != 0 ? ctx->snapshot.tableListVersion : 1;
  int32_t code = TSDB_CODE_SUCCESS;
  SQWParaCtx* pPara = NULL;
  int32_t tableCount = 0;
  if (NULL != ctx->pParaTableList) {
    code = qGetParaTableListCount(ctx->pParaTableList, &tableCount);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }
  if (tableCount > 0) {
    input.range.range.ordinal.begin = 0;
    input.range.range.ordinal.end = tableCount;
    code = tBuildQueryParaReqChecksum(&input);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
    code = qwCreateDynamicParaTask(QW_FPARAMS(), ctx, &input, 1, &pPara);
  } else {
    /*
     * A system/tag scan subplan has no table list to slice, and a virtual-table scan has an empty
     * one on purpose: its child tables only exist at run time and each fetch parameter names the
     * one child to scan. Both are driven entirely by the fetch parameter, so clone the same
     * template the static task runs and give the shard its own executor instance.
     */
    input.range.range.ordinal.begin = shardId;
    input.range.range.ordinal.end = shardId + 1;
    code = tBuildQueryParaReqChecksum(&input);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
    SSubplan* clone = NULL;
    code = nodesCloneNode((SNode*)ctx->pDynamicPlan, (SNode**)&clone);
    if (TSDB_CODE_SUCCESS != code || NULL == clone) {
      return TSDB_CODE_SUCCESS == code ? TSDB_CODE_OUT_OF_MEMORY : code;
    }
    clone->para.enabled = true;
    clone->para.dynamicShards = true;
    clone->para.maxParaCount = ctx->paraDesc.maxParaCount;
    SExecTaskPara execPara = {.paraId = shardId};
    execPara.inputShardId = shardId;
    execPara.paraGeneration = 1;
    execPara.inputRange = input.range;
    execPara.createDataSink = false;
    qTaskInfo_t task = NULL;
    SArray*     subEnds = qwCloneSubEndPoints(ctx->paraSubEndPoints);
    taosEnableMemPoolUsage(ctx->memPoolSession);
    code = qCreateExecTaskWithParam(&ctx->paraReadHandle, ctx->pGrowMgmt->nodeId, ctx->growTId, clone, &execPara,
                                    &task, NULL, ctx->paraCompressMsg, NULL, OPTR_EXEC_MODEL_BATCH,
                                    subEnds != NULL ? &subEnds : NULL, ctx->explain);
    taosDisableMemPoolUsage();
    if (TSDB_CODE_SUCCESS != code || NULL == task) {
      if (NULL != task) {
        qDestroyTask(task);
      }
      taosArrayDestroy(subEnds);
      return TSDB_CODE_SUCCESS == code ? TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR : code;
    }
    pPara = taosMemoryCalloc(1, sizeof(*pPara));
    if (NULL == pPara) {
      qDestroyTask(task);
      return terrno;
    }
    *pPara = (SQWParaCtx){.paraId = shardId,
                          .generation = 1,
                          .inputShard = input,
                          .phase = QW_PARA_NEW,
                          .taskHandle = task,
                          .executionRefs = 1};
  }
  if (TSDB_CODE_SUCCESS != code || NULL == pPara) {
    return TSDB_CODE_SUCCESS == code ? TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR : code;
  }
  code = dsRegisterProducer(ctx->sinkHandle, shardId, (DataSinkProducerHandle*)&pPara->producer);
  if (TSDB_CODE_SUCCESS != code) {
    qDestroyTask(pPara->taskHandle);
    taosMemoryFree(pPara);
    return code;
  }
  int32_t paraId = pPara->paraId;
  int32_t putCode = taosHashPut(ctx->pParas, &paraId, sizeof(paraId), &pPara, sizeof(pPara));
  bool    inserted = (TSDB_CODE_SUCCESS == putCode);
  code = putCode;
  if (inserted && NULL == taosArrayPush(ctx->pParaOrder, &paraId)) {
    code = terrno;
  }
  if (TSDB_CODE_SUCCESS != code) {
    if (NULL != pPara->producer) {
      dsReleaseProducer(pPara->producer);
      pPara->producer = NULL;
    }
    if (NULL != pPara->taskHandle) {
      qDestroyTask(pPara->taskHandle);
      pPara->taskHandle = NULL;
    }
    if (inserted) {
      TAOS_UNUSED(taosHashRemove(ctx->pParas, &paraId, sizeof(paraId)));
    } else {
      taosMemoryFree(pPara);
    }
    return code;
  }
  QW_TASK_DLOG("dynamic scan shard materialised, shard:%d", shardId);
  *ppPara = pPara;
  return TSDB_CODE_SUCCESS;
}

/*
 * Route one fetch to the scan shard it names. A new child (isNewParam) starts from a clean
 * output stream and re-applies the operator parameter; a continuation keeps the stream and the
 * producer alive. The actual pull happens through the normal para execution path.
 *
 * pDeferred reports a new-child fetch that arrived while the shard was still running the
 * previous child: the parameter is already on the task and the shard restarts on its way out,
 * but the caller must not read the sink for this fetch -- the sink still reports the previous
 * child's end, and an answer built from it would tell the consumer the new child is empty.
 */
static int32_t qwStartDynamicShardExec(QW_FPARAMS_DEF, SQWTaskCtx* ctx, SQWMsg* qwMsg, int32_t shardId,
                                       bool* pDeferred, bool* pSkipWake) {
  if (NULL == ctx || NULL == qwMsg || NULL == qwMsg->msg) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (NULL != pDeferred) {
    *pDeferred = false;
  }
  if (NULL != pSkipWake) {
    *pSkipWake = false;
  }
  SQWParaCtx* pPara = NULL;
  int32_t code = qwEnsureDynamicShardPara(QW_FPARAMS(), ctx, shardId, &pPara);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  SOperatorParam*           pOpParam = (SOperatorParam*)qwMsg->msg;
  STableScanOperatorParam*  pScanParam = NULL;
  bool                      isNewParam = true;
  if (QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN == pOpParam->opType && NULL != pOpParam->value) {
    pScanParam = (STableScanOperatorParam*)pOpParam->value;
    isNewParam = pScanParam->isNewParam;
  }
  if (!isNewParam) {
    bool ended = false;
    QW_LOCK(QW_READ, &pPara->lock);
    ended = pPara->streamEnded && !pPara->restartAfterExec && pPara->restartPending <= 0;
    QW_UNLOCK(QW_READ, &pPara->lock);
    if (ended) {
      /* The child already published its end. A continuation fetch only drains the queued blocks
       * and the end marker; restarting the executor here would scan the same child again. The
       * fetch also must not wake an idle producer: it would run once without a parameter. */
      qDestroyOperatorParam((SOperatorParam*)qwMsg->msg);
      qwMsg->msg = NULL;
      if (NULL != pSkipWake) {
        *pSkipWake = true;
      }
      return TSDB_CODE_SUCCESS;
    }
  }

  /*
   * One shard owns one executor. The next fetch of a shard routinely arrives while its previous
   * execution is still alive: a continuation fetch races the production of the block it asks for,
   * and the first fetch of the next child races the exiting execution's tail (the stream end is
   * published before the execution records its phase). Queueing a second execution in either case
   * gives the same task two owner threads; qExecTaskOpt rejects the loser with
   * TSDB_CODE_QRY_IN_EXEC and aborts the whole query.
   *
   * A claimed shard (phase RUNNING) is never queued again. Its handler consumes the replaced
   * parameter either on its next execution step (the continuation case) or when it restarts the
   * shard on its way out (the new-child case; see qwSettleParaExec). A shard that is already
   * queued needs no second message for the same reason -- the queued execution starts from the
   * parameter left on the task.
   */
  bool busy = false;
  bool restartDeferred = false;
  QW_LOCK(QW_WRITE, &pPara->lock);
  /*
   * Publish the parameter before deciding whether an execution is still alive, under the same
   * lock that guards the restart flags. A settle that runs after this lock must see it pending
   * together with the flags; publishing outside the lock lets a running execution consume the
   * parameter before the reset/restart state below is recorded. qUpdateOperatorParam owns the
   * parameter from here on: clearing the message field tells the caller the hand-off happened,
   * without it the caller frees a parameter the task still holds.
   */
  qUpdateOperatorParam(pPara->taskHandle, qwMsg->msg);
  qwMsg->msg = NULL;
  /*
   * RUNNING alone does not mean an execution is alive: the compatibility para of a dynamic task
   * that defers its first execution is registered RUNNING and waits for exactly this fetch. Only
   * a claimed para (the handler's execution reference) or one that owns the task right now is
   * busy; anything else starts the shard here.
   */
  busy = pPara->queryInQueue ||
         (pPara->phase == QW_PARA_RUNNING &&
          (pPara->executionRefs > 1 || qTaskIsExecuting(pPara->taskHandle)));
  if (isNewParam && busy) {
    /*
     * The fetch must not read the sink while the shard is busy, whatever the reason: the stream
     * still reports the previous child's end until the coming execution resets and produces from
     * the new parameter. Leave the restart to the settle of the current or queued execution: it
     * restarts only when the parameter is still pending, so a queued execution that already
     * consumes it is not run twice. One settle consumes one restart wish; a second new-parameter
     * fetch that arrives before that settle just replaces the parameter of the same restart.
     */
    if (!pPara->restartAfterExec) {
      pPara->restartAfterExec = true;
      ++pPara->restartPending;
    }
    /* The next execution of this shard consumes this parameter. It must start from a clean
     * stream: reset there, not only in the settle restart, because a CQUERY already in the
     * queue can claim the shard and consume the parameter before the settle runs. */
    pPara->streamResetPending = true;
    restartDeferred = true;
  }
  QW_UNLOCK(QW_WRITE, &pPara->lock);

  ctx->queryExecDone = false;
  ctx->queryEnd = false;

  if (busy) {
    QW_TASK_DLOG("deferred dynamic shard fetch, shard:%d, newParam:%d", shardId, (int32_t)isNewParam);
    if (NULL != pDeferred) {
      *pDeferred = restartDeferred;
    }
    return TSDB_CODE_SUCCESS;
  }

  if (isNewParam) {
    /* The previous child's stream must already have been consumed; start this one clean. The
     * producer itself stays registered so the shard keeps one producer for the whole query. */
    code = dsResetOutputShard(ctx->sinkHandle, shardId);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }
  QW_LOCK(QW_WRITE, &pPara->lock);
  pPara->phase = QW_PARA_NEW;
  pPara->queryInQueue = false;
  pPara->outputReady = false;
  /* The stream was just reset here; the execution must not reset it again. */
  pPara->streamResetPending = false;
  pPara->streamEnded = false;
  QW_UNLOCK(QW_WRITE, &pPara->lock);
  return qwQueueParaQuery(QW_FPARAMS(), ctx, pPara, &ctx->ctrlConnInfo);
}

static int32_t qwFindDynamicRouteSource(const SQWTaskCtx* ctx, int32_t* pParaId) {
  if (NULL == ctx || NULL == ctx->pParas || NULL == ctx->pParaOrder || NULL == pParaId) {
    return TSDB_CODE_INVALID_PARA;
  }
  for (int32_t i = 0; i < (int32_t)taosArrayGetSize(ctx->pParaOrder); ++i) {
    const int32_t* pId = taosArrayGet(ctx->pParaOrder, i);
    SQWParaCtx** ppPara = NULL == pId ? NULL : taosHashGet(ctx->pParas, pId, sizeof(*pId));
    if (NULL != ppPara && NULL != *ppPara && !(*ppPara)->retired && NULL != (*ppPara)->producer) {
      *pParaId = *pId;
      return TSDB_CODE_SUCCESS;
    }
  }
  return TSDB_CODE_QRY_TASK_CTX_NOT_EXIST;
}

static uint64_t qwAllocateParaGenerationLocked(SQWTaskCtx* ctx) {
  if (ctx->nextParaGeneration < ctx->generation) {
    ctx->nextParaGeneration = ctx->generation;
  }
  return ctx->nextParaGeneration == UINT64_MAX ? 0 : ++ctx->nextParaGeneration;
}

uint64_t qwAllocateParaGeneration(SQWTaskCtx* ctx) {
  if (ctx == NULL) {
    return 0;
  }
  QW_LOCK(QW_WRITE, &ctx->lock);
  uint64_t generation = qwAllocateParaGenerationLocked(ctx);
  QW_UNLOCK(QW_WRITE, &ctx->lock);
  return generation;
}

/*
 * A retired para remains addressable until every queued CQUERY has consumed
 * its reference.  Detach resources only after that point so a worker can
 * never observe a freed executor through a FIFO message.
 */
static int32_t qwFinalizeRetiredPara(SQWParaCtx* pPara) {
  if (NULL == pPara) {
    return TSDB_CODE_INVALID_PARA;
  }

  qTaskInfo_t             taskHandle = NULL;
  DataSinkProducerHandle  producer = NULL;
  QW_LOCK(QW_WRITE, &pPara->lock);
  if (!pPara->retired || pPara->messageRefs != 0 || pPara->executionRefs != 0) {
    QW_UNLOCK(QW_WRITE, &pPara->lock);
    return TSDB_CODE_SUCCESS;
  }
  taskHandle = pPara->taskHandle;
  producer = pPara->producer;
  pPara->taskHandle = NULL;
  pPara->producer = NULL;
  pPara->phase = QW_PARA_DROPPED;
  QW_UNLOCK(QW_WRITE, &pPara->lock);

  int32_t code = TSDB_CODE_SUCCESS;
  if (NULL != producer) {
    code = dsEndPutByProducer(producer, 0);
    if (TSDB_CODE_SUCCESS != code) {
      qError("%s failed to end retired producer, paraId:%d, code:%s", __func__, pPara->paraId, tstrerror(code));
    }
    dsReleaseProducer(producer);
  }
  if (NULL != taskHandle) {
    qDestroyTask(taskHandle);
  }
  return code;
}

/*
 * Drop the execution reference a CQUERY handler holds on the para it claimed.
 *
 * A retire detaches the para's executor as soon as no message and no execution reference is left
 * (qwFinalizeRetiredPara). Keeping that reference real for as long as the handler may touch the
 * executor is what stops a concurrent retire from destroying it under a running query.
 */
static void qwReleaseParaExecutionRef(SQWParaCtx* pPara) {
  if (NULL == pPara) {
    return;
  }

  bool finalize = false;
  QW_LOCK(QW_WRITE, &pPara->lock);
  if (pPara->executionRefs > 0) {
    --pPara->executionRefs;
  }
  finalize = pPara->retired && pPara->messageRefs == 0 && pPara->executionRefs == 0;
  QW_UNLOCK(QW_WRITE, &pPara->lock);

  if (finalize) {
    int32_t code = qwFinalizeRetiredPara(pPara);
    if (TSDB_CODE_SUCCESS != code) {
      qError("failed to finalize retired para, paraId:%d, code:%x - %s", pPara->paraId, code, tstrerror(code));
    }
  }
}

static int32_t qwRetireUnstartedParaLocked(SQWTaskCtx* ctx, SQWParaCtx* pPara) {
  if (NULL == ctx || NULL == pPara) {
    return TSDB_CODE_INVALID_PARA;
  }
  QW_LOCK(QW_WRITE, &pPara->lock);
  if (pPara->retired || (pPara->phase != QW_PARA_NEW && pPara->phase != QW_PARA_QUEUED)) {
    QW_UNLOCK(QW_WRITE, &pPara->lock);
    return TSDB_CODE_ACTION_IN_PROGRESS;
  }
  pPara->retired = true;
  pPara->executionRefs = 0;
  if (pPara->phase == QW_PARA_NEW) {
    pPara->phase = QW_PARA_DROPPED;
  }
  QW_UNLOCK(QW_WRITE, &pPara->lock);

  if (ctx->expectedParas <= 1) {
    return TSDB_CODE_QRY_TASK_STATUS_ERROR;
  }
  --ctx->expectedParas;
  if (ctx->finishedParas == ctx->expectedParas) {
    ctx->queryExecDone = true;
  }
  return TSDB_CODE_SUCCESS;
}

static bool qwParaIsRetiredByUpdate(const SQWParaSetUpdate* pUpdate, int32_t paraId) {
  if (NULL == pUpdate || NULL == pUpdate->pRetireParaIds) {
    return false;
  }
  for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pUpdate->pRetireParaIds); ++i) {
    const int32_t* pId = taosArrayGet(pUpdate->pRetireParaIds, i);
    if (NULL != pId && *pId == paraId) {
      return true;
    }
  }
  return false;
}

static int32_t qwValidateRetireParaSet(const SQWTaskCtx* ctx, const SQWParaSetUpdate* pUpdate, int32_t addCount) {
  if (NULL == ctx || NULL == pUpdate || NULL == ctx->pParas) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t retireCount = pUpdate->pRetireParaIds == NULL ? 0 : (int32_t)taosArrayGetSize(pUpdate->pRetireParaIds);
  int32_t activeCount = 0;
  void*   iter = taosHashIterate(ctx->pParas, NULL);
  while (NULL != iter) {
    SQWParaCtx* pPara = *(SQWParaCtx**)iter;
    if (NULL != pPara && !pPara->retired) {
      ++activeCount;
    }
    iter = taosHashIterate(ctx->pParas, iter);
  }
  if (addCount < 0 || retireCount >= activeCount + addCount) {
    return TSDB_CODE_QRY_TASK_STATUS_ERROR;
  }
  for (int32_t i = 0; i < retireCount; ++i) {
    const int32_t* pParaId = taosArrayGet(pUpdate->pRetireParaIds, i);
    SQWParaCtx**  ppPara = NULL == pParaId ? NULL : taosHashGet(ctx->pParas, pParaId, sizeof(*pParaId));
    if (NULL == pParaId || NULL == ppPara || NULL == *ppPara || (*ppPara)->retired ||
        ((*ppPara)->phase != QW_PARA_NEW && (*ppPara)->phase != QW_PARA_QUEUED)) {
      return TSDB_CODE_ACTION_IN_PROGRESS;
    }
    for (int32_t j = 0; j < i; ++j) {
      const int32_t* pPrevious = taosArrayGet(pUpdate->pRetireParaIds, j);
      if (NULL != pPrevious && *pPrevious == *pParaId) {
        return TSDB_CODE_QRY_INVALID_INPUT;
      }
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t qwBuildUpdatedExplainParaSet(const SQWTaskCtx* ctx, const SQWParaSetUpdate* pUpdate,
                                            const SArray* pNewParas, SArray** ppSet) {
  if (NULL == ctx || NULL == pUpdate || NULL == pNewParas || NULL == ppSet) {
    return TSDB_CODE_INVALID_PARA;
  }
  *ppSet = NULL;
  if (!ctx->explain) {
    return TSDB_CODE_SUCCESS;
  }
  if (NULL == ctx->pExplainParaSet || ctx->paraSetVersion == UINT64_MAX) {
    return TSDB_CODE_QRY_TASK_STATUS_ERROR;
  }

  int32_t count = (int32_t)taosArrayGetSize(ctx->pParaOrder) + (int32_t)taosArrayGetSize(pNewParas);
  SArray* pSet = taosArrayInit(count, sizeof(SQWExplainParaIdentity));
  if (NULL == pSet) {
    return terrno;
  }
  for (int32_t i = 0; i < (int32_t)taosArrayGetSize(ctx->pParaOrder); ++i) {
    const int32_t* pParaId = taosArrayGet(ctx->pParaOrder, i);
    SQWParaCtx**  ppPara = NULL == pParaId ? NULL : taosHashGet(ctx->pParas, pParaId, sizeof(*pParaId));
    if (NULL == ppPara || NULL == *ppPara) {
      taosArrayDestroy(pSet);
      return TSDB_CODE_QRY_TASK_CTX_NOT_EXIST;
    }
    SQWExplainParaIdentity identity = {.paraId = (*ppPara)->paraId, .generation = (*ppPara)->generation};
    SQWExplainParaIdentity* pPrevious = qwFindExplainParaIdentity(ctx->pExplainParaSet, identity.paraId,
                                                                    identity.generation);
    if (NULL != pPrevious) {
      identity.retired = pPrevious->retired;
      identity.terminal = pPrevious->terminal;
    }
    if ((*ppPara)->retired || qwParaIsRetiredByUpdate(pUpdate, identity.paraId)) {
      identity.retired = true;
    }
    if (NULL == taosArrayPush(pSet, &identity)) {
      int32_t code = terrno;
      taosArrayDestroy(pSet);
      return code;
    }
  }
  for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pNewParas); ++i) {
    SQWParaCtx* pPara = *(SQWParaCtx**)taosArrayGet(pNewParas, i);
    if (NULL == pPara) {
      taosArrayDestroy(pSet);
      return TSDB_CODE_QRY_TASK_CTX_NOT_EXIST;
    }
    SQWExplainParaIdentity identity = {.paraId = pPara->paraId, .generation = pPara->generation};
    if (NULL == taosArrayPush(pSet, &identity)) {
      int32_t code = terrno;
      taosArrayDestroy(pSet);
      return code;
    }
  }
  *ppSet = pSet;
  return TSDB_CODE_SUCCESS;
}

static int32_t qwCommitUpdatedExplainParaSetLocked(SQWTaskCtx* ctx, SArray* pSet) {
  if (NULL == ctx || !ctx->explain || NULL == pSet) {
    return TSDB_CODE_INVALID_PARA;
  }
  taosArrayDestroy(ctx->pExplainParaSet);
  ctx->pExplainParaSet = pSet;
  taosArrayDestroy(ctx->pExplainCompletionSet);
  ctx->pExplainCompletionSet = NULL;
  ctx->explainCompletionVersion = 0;
  ++ctx->paraSetVersion;
  int32_t code = qwFreezeExplainCompletionLocked(ctx);
  if (TSDB_CODE_SUCCESS != code) {
    qError("%s failed to freeze updated explain para-set, version:%" PRIu64 ", code:%s", __func__,
           ctx->paraSetVersion, tstrerror(code));
  }
  return TSDB_CODE_SUCCESS;
}

static void qwRollbackPreparedDynamicPara(SQWTaskCtx* ctx, SQWParaCtx* pPara) {
  if (NULL == ctx || NULL == pPara) {
    return;
  }
  int32_t rollbackCode = dsRemoveProducerRoutes(ctx->sinkHandle, pPara->paraId);
  if (TSDB_CODE_SUCCESS == rollbackCode) {
    pPara->producer = NULL;
  } else if (NULL != pPara->producer) {
    (void)dsEndPutByProducer(pPara->producer, 0);
    dsReleaseProducer(pPara->producer);
    pPara->producer = NULL;
  } else if (TSDB_CODE_QRY_INVALID_INPUT != rollbackCode) {
    qError("%s failed to roll back dynamic route, paraId:%d, code:%s", __func__, pPara->paraId,
           tstrerror(rollbackCode));
  }
  if (NULL != pPara->taskHandle) {
    qDestroyTask(pPara->taskHandle);
    pPara->taskHandle = NULL;
  }
}

static void qwRollbackPreparedDynamicParas(SQWTaskCtx* ctx, SArray* pNewParas) {
  if (NULL == ctx || NULL == pNewParas) {
    return;
  }
  for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pNewParas); ++i) {
    SQWParaCtx* pPara = *(SQWParaCtx**)taosArrayGet(pNewParas, i);
    if (NULL != pPara) {
      qwRollbackPreparedDynamicPara(ctx, pPara);
      taosMemoryFree(pPara);
      *(SQWParaCtx**)taosArrayGet(pNewParas, i) = NULL;
    }
  }
}

int32_t qwApplyParaSetUpdate(QW_FPARAMS_DEF, SQWTaskCtx* ctx, const SQWParaSetUpdate* pUpdate) {
  if (NULL == ctx || NULL == pUpdate || (!ctx->paraDesc.allowAdjust) || NULL == ctx->pParas ||
      NULL == ctx->pParaOrder || NULL == ctx->sinkHandle) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t addCount = pUpdate->pNewInputShards == NULL ? 0 : (int32_t)taosArrayGetSize(pUpdate->pNewInputShards);
  int32_t retireCount = pUpdate->pRetireParaIds == NULL ? 0 : (int32_t)taosArrayGetSize(pUpdate->pRetireParaIds);
  if (addCount < 0 || retireCount < 0 || addCount + retireCount == 0) {
    return TSDB_CODE_INVALID_PARA;
  }

  QW_LOCK(QW_WRITE, &ctx->lock);
  if (ctx->activation != QW_TASK_ACTIVE || ctx->rspState == QW_RSP_SENDING || ctx->rspState == QW_RSP_ERROR_SENT ||
      NULL != ctx->localMergeHeader || NULL != ctx->nodeLocalMergeHeader) {
    QW_UNLOCK(QW_WRITE, &ctx->lock);
    return TSDB_CODE_ACTION_IN_PROGRESS;
  }
  int32_t snapshotCode = qwValidatePreprocessSnapshot(mgmt, ctx);
  if (snapshotCode != TSDB_CODE_SUCCESS) {
    ctx->activation = QW_TASK_RETIRING;
    QW_UNLOCK(QW_WRITE, &ctx->lock);
    (void)qwStopTask(QW_FPARAMS(), ctx, false, snapshotCode);
    return snapshotCode;
  }
  if (0 != pUpdate->version && pUpdate->version != ctx->runtimeParaSetVersion + 1) {
    QW_UNLOCK(QW_WRITE, &ctx->lock);
    return TSDB_CODE_QRY_TASK_STATUS_ERROR;
  }

  int32_t code = qwValidateRetireParaSet(ctx, pUpdate, addCount);
  if (TSDB_CODE_SUCCESS != code) {
    QW_UNLOCK(QW_WRITE, &ctx->lock);
    return code;
  }
  bool    sendResponse = false;
  if (ctx->rspState == QW_RSP_SENT && ctx->paraDesc.outputMode == OUTPUT_SHARD_NONE) {
    QW_UNLOCK(QW_WRITE, &ctx->lock);
    return TSDB_CODE_ACTION_IN_PROGRESS;
  }

  int32_t granted = ctx->admissionLeases;
  if (addCount > 0) {
    code = qwResizeParaAdmission(mgmt, ctx->admissionQueryId, ctx->admissionLeases,
                                 ctx->admissionLeases + addCount, true, &granted);
    if (TSDB_CODE_SUCCESS != code || granted != ctx->admissionLeases + addCount) {
      QW_UNLOCK(QW_WRITE, &ctx->lock);
      return TSDB_CODE_SUCCESS == code ? TSDB_CODE_ACTION_IN_PROGRESS : code;
    }
  }

  int32_t sourceParaId = -1;
  if (addCount > 0) {
    code = qwFindDynamicRouteSource(ctx, &sourceParaId);
    if (TSDB_CODE_SUCCESS != code) {
      qwReleaseParaLeases(mgmt, ctx->admissionQueryId, addCount);
      QW_UNLOCK(QW_WRITE, &ctx->lock);
      return code;
    }
  }

  SArray* pNewParas = taosArrayInit(addCount > 0 ? addCount : 1, POINTER_BYTES);
  if (NULL == pNewParas) {
    qwReleaseParaLeases(mgmt, ctx->admissionQueryId, addCount);
    QW_UNLOCK(QW_WRITE, &ctx->lock);
    return terrno;
  }
  SArray* pRetiredParas = taosArrayInit(retireCount > 0 ? retireCount : 1, POINTER_BYTES);
  if (NULL == pRetiredParas) {
    taosArrayDestroy(pNewParas);
    if (addCount > 0) {
      qwReleaseParaLeases(mgmt, ctx->admissionQueryId, addCount);
    }
    QW_UNLOCK(QW_WRITE, &ctx->lock);
    return terrno;
  }
  int32_t nextParaId = 0;
  code = qwGetNextParaId(ctx, &nextParaId);
  if (TSDB_CODE_SUCCESS == code) {
    if (ctx->nextParaGeneration == UINT64_MAX && addCount > 0) {
      code = TSDB_CODE_QRY_TASK_STATUS_ERROR;
    }
  }
  for (int32_t i = 0; TSDB_CODE_SUCCESS == code && i < addCount; ++i) {
    const SQueryParaReq* pRequested = taosArrayGet(pUpdate->pNewInputShards, i);
    if (NULL == pRequested || nextParaId == INT32_MAX) {
      code = TSDB_CODE_QRY_INVALID_INPUT;
      break;
    }
    code = tValidateQueryParaReqChecksum(pRequested);
    if (TSDB_CODE_SUCCESS != code) {
      QW_TASK_ELOG("reject dynamic para update with invalid input range checksum, paraId:%d, code:%s",
                   pRequested->paraId, tstrerror(code));
      break;
    }
    SQueryParaReq input = *pRequested;
    input.paraId = nextParaId++;
    input.inputShardId = input.paraId;
    code = qwValidateDynamicParaRange(ctx, &input.range);
    if (TSDB_CODE_SUCCESS == code) {
      code = tBuildQueryParaReqChecksum(&input);
    }
    for (int32_t j = 0; TSDB_CODE_SUCCESS == code && j < (int32_t)taosArrayGetSize(ctx->pParaOrder); ++j) {
      const int32_t* pExistingId = taosArrayGet(ctx->pParaOrder, j);
      SQWParaCtx** ppExisting = NULL == pExistingId ? NULL : taosHashGet(ctx->pParas, pExistingId, sizeof(*pExistingId));
      if (NULL != ppExisting && NULL != *ppExisting && !(*ppExisting)->retired &&
          !qwParaIsRetiredByUpdate(pUpdate, (*ppExisting)->paraId) &&
          qwRangesOverlap(&input.range, &(*ppExisting)->inputShard.range)) {
        code = TSDB_CODE_QRY_INVALID_INPUT;
      }
    }
    for (int32_t j = 0; TSDB_CODE_SUCCESS == code && j < (int32_t)taosArrayGetSize(pNewParas); ++j) {
      SQWParaCtx* pExisting = *(SQWParaCtx**)taosArrayGet(pNewParas, j);
      if (NULL != pExisting && qwRangesOverlap(&input.range, &pExisting->inputShard.range)) {
        code = TSDB_CODE_QRY_INVALID_INPUT;
      }
    }
    SQWParaCtx* pPara = NULL;
    if (TSDB_CODE_SUCCESS == code) {
      uint64_t paraGeneration = qwAllocateParaGenerationLocked(ctx);
      if (paraGeneration == 0) {
        code = TSDB_CODE_QRY_TASK_STATUS_ERROR;
      } else {
        code = qwCreateDynamicParaTask(QW_FPARAMS(), ctx, &input, paraGeneration, &pPara);
      }
    }
    if (TSDB_CODE_SUCCESS == code && NULL == taosArrayPush(pNewParas, &pPara)) {
      qDestroyTask(pPara->taskHandle);
      taosMemoryFree(pPara);
      code = terrno;
    }
  }

  SArray* pExplainSet = NULL;
  if (TSDB_CODE_SUCCESS == code) {
    code = qwBuildUpdatedExplainParaSet(ctx, pUpdate, pNewParas, &pExplainSet);
  }
  if (TSDB_CODE_SUCCESS == code) {
    for (int32_t i = 0; TSDB_CODE_SUCCESS == code && i < (int32_t)taosArrayGetSize(pNewParas); ++i) {
      SQWParaCtx* pPara = *(SQWParaCtx**)taosArrayGet(pNewParas, i);
      code = dsAddProducerRoutes(ctx->sinkHandle, pPara->paraId, sourceParaId);
      if (TSDB_CODE_SUCCESS == code) {
        code = dsRegisterProducer(ctx->sinkHandle, pPara->paraId, (DataSinkProducerHandle*)&pPara->producer);
      }
    }
  }

  if (TSDB_CODE_SUCCESS != code) {
    qwRollbackPreparedDynamicParas(ctx, pNewParas);
    taosArrayDestroy(pNewParas);
    taosArrayDestroy(pRetiredParas);
    taosArrayDestroy(pExplainSet);
    if (addCount > 0) {
      qwReleaseParaLeases(mgmt, ctx->admissionQueryId, addCount);
    }
    QW_TASK_ELOG("failed to apply dynamic para update, code:%s", tstrerror(code));
    QW_UNLOCK(QW_WRITE, &ctx->lock);
    return code;
  }
  int32_t oldOrderSize = (int32_t)taosArrayGetSize(ctx->pParaOrder);
  if (addCount > 0) {
    code = taosArrayEnsureCap(ctx->pParaOrder, oldOrderSize + addCount);
  }
  for (int32_t i = 0; TSDB_CODE_SUCCESS == code && i < addCount; ++i) {
    SQWParaCtx* pPara = *(SQWParaCtx**)taosArrayGet(pNewParas, i);
    code = taosHashPut(ctx->pParas, &pPara->paraId, sizeof(pPara->paraId), &pPara, sizeof(pPara));
    if (TSDB_CODE_SUCCESS == code && NULL == taosArrayPush(ctx->pParaOrder, &pPara->paraId)) {
      code = terrno;
    }
  }
  if (TSDB_CODE_SUCCESS != code) {
    for (int32_t i = 0; i < addCount; ++i) {
      SQWParaCtx* pPara = *(SQWParaCtx**)taosArrayGet(pNewParas, i);
      if (NULL != pPara) {
        int32_t paraId = pPara->paraId;
        qwRollbackPreparedDynamicPara(ctx, pPara);
        SQWParaCtx** ppRegistered = taosHashGet(ctx->pParas, &paraId, sizeof(paraId));
        if (NULL != ppRegistered && *ppRegistered == pPara) {
          TAOS_UNUSED(taosHashRemove(ctx->pParas, &paraId, sizeof(paraId)));
        } else {
          taosMemoryFree(pPara);
        }
        *(SQWParaCtx**)taosArrayGet(pNewParas, i) = NULL;
      }
    }
    while ((int32_t)taosArrayGetSize(ctx->pParaOrder) > oldOrderSize) {
      TAOS_UNUSED(taosArrayPop(ctx->pParaOrder));
    }
    taosArrayDestroy(pNewParas);
    taosArrayDestroy(pRetiredParas);
    taosArrayDestroy(pExplainSet);
    if (addCount > 0) {
      qwReleaseParaLeases(mgmt, ctx->admissionQueryId, addCount);
    }
    QW_UNLOCK(QW_WRITE, &ctx->lock);
    return code;
  }
  ctx->expectedParas += addCount;
  ctx->admissionLeases += addCount;

  for (int32_t i = 0; TSDB_CODE_SUCCESS == code && i < retireCount; ++i) {
    const int32_t* pParaId = taosArrayGet(pUpdate->pRetireParaIds, i);
    SQWParaCtx** ppPara = taosHashGet(ctx->pParas, pParaId, sizeof(*pParaId));
    code = NULL == ppPara || NULL == *ppPara ? TSDB_CODE_QRY_TASK_CTX_NOT_EXIST :
                                                qwRetireUnstartedParaLocked(ctx, *ppPara);
    if (TSDB_CODE_SUCCESS == code && NULL == taosArrayPush(pRetiredParas, ppPara)) {
      code = terrno;
    }
  }
  if (TSDB_CODE_SUCCESS == code && retireCount > 0) {
    qwReleaseParaLeases(mgmt, ctx->admissionQueryId, retireCount);
    ctx->admissionLeases -= retireCount;
  }
  if (TSDB_CODE_SUCCESS == code && NULL != pExplainSet) {
    code = qwCommitUpdatedExplainParaSetLocked(ctx, pExplainSet);
    pExplainSet = NULL;
  }
  if (TSDB_CODE_SUCCESS == code && 0 != pUpdate->version) {
    ctx->runtimeParaSetVersion = pUpdate->version;
  }
  if (TSDB_CODE_SUCCESS == code) {
    /* Every membership, response and EXPLAIN update is visible before the
     * first local CQUERY can reach a worker. */
    for (int32_t i = 0; TSDB_CODE_SUCCESS == code && i < addCount; ++i) {
      SQWParaCtx* pPara = *(SQWParaCtx**)taosArrayGet(pNewParas, i);
      code = qwQueueParaQuery(QW_FPARAMS(), ctx, pPara, &ctx->ctrlConnInfo);
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    sendResponse = qwClaimParaResponseLocked(ctx);
  }
  if (TSDB_CODE_SUCCESS != code) {
    /* A queue callback may own an earlier CQUERY. Retire the task rather
     * than expose a partially published update as a usable task. */
    QW_TASK_ELOG("failed to publish dynamic para update, code:%s", tstrerror(code));
    ctx->activation = QW_TASK_RETIRING;
  }
  QW_UNLOCK(QW_WRITE, &ctx->lock);

  for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pRetiredParas); ++i) {
    SQWParaCtx* pPara = *(SQWParaCtx**)taosArrayGet(pRetiredParas, i);
    int32_t finalizeCode = qwFinalizeRetiredPara(pPara);
    if (TSDB_CODE_SUCCESS == code && TSDB_CODE_SUCCESS != finalizeCode) {
      code = finalizeCode;
    }
  }
  taosArrayDestroy(pRetiredParas);
  taosArrayDestroy(pNewParas);
  taosArrayDestroy(pExplainSet);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  return sendResponse ? qwSendClaimedParaResponse(QW_FPARAMS(), ctx) : TSDB_CODE_SUCCESS;
}

int32_t qwAdjustUnstartedParas(QW_FPARAMS_DEF, SQWTaskCtx* ctx, const SArray* pNewInputShards) {
  SQWParaSetUpdate update = {.pNewInputShards = pNewInputShards};
  return qwApplyParaSetUpdate(QW_FPARAMS(), ctx, &update);
}

static void qwDestroyPreparedParas(SQWTaskCtx* ctx) {
  if (ctx == NULL || ctx->pParas == NULL) return;
  void* iter = taosHashIterate(ctx->pParas, NULL);
  while (iter != NULL) {
    SQWParaCtx* para = *(SQWParaCtx**)iter;
    if (para != NULL && para->taskHandle != NULL) {
      qDestroyTask(para->taskHandle);
      para->taskHandle = NULL;
    }
    if (para != NULL && para->producer != NULL) {
      dsReleaseProducer(para->producer);
      para->producer = NULL;
    }
    iter = taosHashIterate(ctx->pParas, iter);
  }
  taosHashCleanup(ctx->pParas);
  taosArrayDestroy(ctx->pParaOrder);
  taosArrayDestroy(ctx->pExplainParaSet);
  taosArrayDestroy(ctx->pExplainCompletionSet);
  ctx->pParas = NULL;
  ctx->pParaOrder = NULL;
  ctx->pExplainParaSet = NULL;
  ctx->pExplainCompletionSet = NULL;
}

static int32_t qwGetTimeRangeBoundary(TSKEY begin, uint64_t span, int32_t count, int32_t index, TSKEY* pBoundary) {
  if (pBoundary == NULL || count <= 0 || index < 0 || index > count) return TSDB_CODE_INVALID_PARA;

  uint64_t quotient = span / (uint64_t)count;
  uint64_t remainder = span % (uint64_t)count;
  uint64_t offset = quotient * (uint64_t)index + (remainder * (uint64_t)index) / (uint64_t)count;
  if (offset > span) return TSDB_CODE_INVALID_PARA;

  if (begin >= 0) {
    if (offset > (uint64_t)(INT64_MAX - begin)) return TSDB_CODE_INVALID_PARA;
    *pBoundary = begin + (TSKEY)offset;
    return TSDB_CODE_SUCCESS;
  }

  uint64_t toZero = 0 - (uint64_t)begin;
  if (offset == toZero) {
    *pBoundary = 0;
  } else if (offset < toZero) {
    *pBoundary = begin + (TSKEY)offset;
  } else {
    offset -= toZero;
    if (offset > INT64_MAX) return TSDB_CODE_INVALID_PARA;
    *pBoundary = (TSKEY)offset;
  }
  return TSDB_CODE_SUCCESS;
}

int32_t qwBuildTimeRangeShards(const SParaTimeRange* pRange, int32_t paraCount, SArray** ppShards) {
  if (pRange == NULL || ppShards == NULL || paraCount <= 0 || pRange->begin >= pRange->endExclusive) {
    return TSDB_CODE_INVALID_PARA;
  }
  *ppShards = NULL;
  uint64_t span = (uint64_t)pRange->endExclusive - (uint64_t)pRange->begin;
  if (span < (uint64_t)paraCount) {
    return TSDB_CODE_INVALID_PARA;
  }

  SArray* shards = taosArrayInit(paraCount, sizeof(SQueryParaReq));
  if (shards == NULL) return terrno;
  int32_t code = TSDB_CODE_SUCCESS;
  for (int32_t i = 0; i < paraCount; ++i) {
    SQueryParaReq shard = {.paraId = i, .inputShardId = i, .range.type = PARA_EXEC_TIME_RANGE};
    code = qwGetTimeRangeBoundary(pRange->begin, span, paraCount, i, &shard.range.range.timeRange.begin);
    if (code == TSDB_CODE_SUCCESS) {
      code = qwGetTimeRangeBoundary(pRange->begin, span, paraCount, i + 1,
                                    &shard.range.range.timeRange.endExclusive);
    }
    if (TSDB_CODE_SUCCESS == code) {
      code = tBuildQueryParaReqChecksum(&shard);
    }
    if (TSDB_CODE_SUCCESS != code || shard.range.range.timeRange.begin >= shard.range.range.timeRange.endExclusive ||
        taosArrayPush(shards, &shard) == NULL) {
      if (TSDB_CODE_SUCCESS == code) {
        code = terrno;
      }
      break;
    }
  }
  if (code != TSDB_CODE_SUCCESS) {
    taosArrayDestroy(shards);
    return code;
  }
  *ppShards = shards;
  return TSDB_CODE_SUCCESS;
}

/*
 * Block-range shards partition the 64-bit block hash space into contiguous closed intervals.
 * The boundaries are computed here once and travel in the input range; the executor only
 * compares each block's hash against them, so both sides never recompute a boundary differently.
 */
static uint64_t qwBlockHashBoundary(int32_t index, int32_t count) {
  if (index <= 0) {
    return 0;
  }
  long double scaled = (long double)index * 18446744073709551616.0L / (long double)count;
  if (scaled >= 18446744073709551616.0L) {
    return UINT64_MAX;
  }
  return (uint64_t)scaled;
}

static void qwBlockHashRange(int32_t shard, int32_t count, SParaBlockRange* pRange) {
  pRange->begin = qwBlockHashBoundary(shard, count);
  pRange->end = shard + 1 >= count ? UINT64_MAX : qwBlockHashBoundary(shard + 1, count) - 1;
}

int32_t qwBuildBlockHashShards(int32_t paraCount, uint64_t tableListVersion, SArray** ppShards) {
  if (ppShards == NULL || paraCount <= 0 || tableListVersion == 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  *ppShards = NULL;
  SArray* shards = taosArrayInit(paraCount, sizeof(SQueryParaReq));
  if (shards == NULL) return terrno;
  int32_t code = TSDB_CODE_SUCCESS;
  for (int32_t i = 0; i < paraCount; ++i) {
    SQueryParaReq shard = {.paraId = i, .inputShardId = i, .range.type = PARA_EXEC_BLOCK_RANGE};
    shard.range.tableListVersion = tableListVersion;
    qwBlockHashRange(i, paraCount, &shard.range.range.blockRange);
    code = tBuildQueryParaReqChecksum(&shard);
    if (TSDB_CODE_SUCCESS != code || shard.range.range.blockRange.begin > shard.range.range.blockRange.end ||
        taosArrayPush(shards, &shard) == NULL) {
      if (TSDB_CODE_SUCCESS == code) {
        code = terrno;
      }
      break;
    }
  }
  if (code != TSDB_CODE_SUCCESS) {
    taosArrayDestroy(shards);
    return code;
  }
  *ppShards = shards;
  return TSDB_CODE_SUCCESS;
}

typedef struct SQWFileSetExtent {
  int32_t firstFid;  // lowest file-set id that holds data on this vnode
  int32_t lastFid;   // highest file-set id that holds data on this vnode
  int64_t fileCount; // number of non-empty file sets in the walk (diagnostics only)
} SQWFileSetExtent;

static int8_t qwParaTimePrecision(const SQWTaskCtx* ctx) {
  if (ctx == NULL || ctx->paraReadHandle.vnode == NULL ||
      ctx->paraReadHandle.api.metaFn.getVnodePrecision == NULL) {
    return TSDB_TIME_PRECISION_MILLI;
  }
  return ctx->paraReadHandle.api.metaFn.getVnodePrecision(ctx->paraReadHandle.vnode);
}

/* Find the interval window node in a parallel producer subplan. The producer may be the
 * partial window itself or a merge-aligned final stage; both carry the interval/sliding
 * description needed for boundary alignment and the 100-window floor. */
static const SIntervalPhysiNode* qwFindIntervalPhysiNode(const SPhysiNode* pNode) {
  if (NULL == pNode) {
    return NULL;
  }
  switch (nodeType(pNode)) {
    case QUERY_NODE_PHYSICAL_PLAN_HASH_INTERVAL:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_INTERVAL:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_INTERVAL:
      return (const SIntervalPhysiNode*)pNode;
    default:
      break;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    const SIntervalPhysiNode* pFound = qwFindIntervalPhysiNode((const SPhysiNode*)pChild);
    if (NULL != pFound) {
      return pFound;
    }
  }
  return NULL;
}

typedef struct {
  int64_t interval;
  int64_t sliding;
  int64_t offset;
} SQWIntervalSpec;

/*
 * Interval, sliding and offset in SIntervalPhysiNode are already expressed in ticks of the
 * query precision. The unit chars only describe how the literal was written (and drive the
 * calendar-aware paths); they must not be used to scale the value again.
 *
 * Month/quarter/year keep a raw period count instead of ticks, and day/week are DST-sensitive,
 * so none of them can be split at a fixed timestamp. Reject those specs: the caller then keeps
 * the stage on another dimension or on the single-task path.
 */
static bool qwGetIntervalSpec(const SPhysiNode* pNode, SQWIntervalSpec* pSpec) {
  const SIntervalPhysiNode* pInterval = qwFindIntervalPhysiNode(pNode);
  if (NULL == pInterval || pInterval->interval <= 0) {
    return false;
  }
  if (IS_CALENDAR_TIME_DURATION(pInterval->intervalUnit) || IS_CALENDAR_DAY_DURATION(pInterval->intervalUnit) ||
      (pInterval->sliding > 0 && (IS_CALENDAR_TIME_DURATION(pInterval->slidingUnit) ||
                                  IS_CALENDAR_DAY_DURATION(pInterval->slidingUnit)))) {
    return false;
  }
  pSpec->interval = pInterval->interval;
  pSpec->sliding = pInterval->sliding > 0 ? pInterval->sliding : pInterval->interval;
  pSpec->offset = pInterval->offset != 0 ? pInterval->offset : 0;
  return pSpec->interval > 0 && pSpec->sliding > 0;
}

static int64_t qwFloorDiv(int64_t value, int64_t divisor) {
  int64_t q = value / divisor;
  if (value % divisor != 0 && ((value < 0) != (divisor < 0))) {
    --q;
  }
  return q;
}

/* Number of tumbling windows that intersect [begin, end). Returns 0 for sliding windows:
 * overlapping windows cannot be cut at a fixed point without splitting one of them. */
static int64_t qwTumblingWindowCount(const SParaTimeRange* pRange, const SQWIntervalSpec* pSpec) {
  if (NULL == pRange || NULL == pSpec || pSpec->sliding != pSpec->interval || pRange->begin >= pRange->endExclusive) {
    return 0;
  }
  int64_t firstStart = qwFloorDiv(pRange->begin - pSpec->offset, pSpec->interval) * pSpec->interval + pSpec->offset;
  if (firstStart >= pRange->endExclusive) {
    return 0;
  }
  return (pRange->endExclusive - 1 - firstStart) / pSpec->interval + 1;
}

static bool qwFileSetAlignedWithWindow(int64_t fileUnits, const SQWIntervalSpec* pSpec) {
  if (NULL == pSpec || fileUnits <= 0 || pSpec->sliding != pSpec->interval) {
    return false;
  }
  int64_t rem = pSpec->offset % pSpec->interval;
  if (rem < 0) {
    rem += pSpec->interval;
  }
  return rem == 0 && fileUnits % pSpec->interval == 0;
}

/* Split [begin, end) at tumbling-window starts. Every internal boundary is a window start,
 * so no window is cut by a shard edge. `firstBegin`/`lastEndExclusive` are the authoritative
 * scan bounds (the predicate when bounded); the first and last shards reach them so rows that
 * are still in the memtable, below the first data window or above the last one, are covered. */
static int32_t qwBuildWindowAlignedShards(const SParaTimeRange* pRange, int64_t firstBegin,
                                          int64_t lastEndExclusive, const SQWIntervalSpec* pSpec,
                                          int32_t paraCount, SArray** ppShards) {
  if (NULL == pRange || NULL == pSpec || NULL == ppShards || paraCount <= 0 ||
      pRange->begin >= pRange->endExclusive || pSpec->sliding != pSpec->interval) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (lastEndExclusive < pRange->endExclusive) {
    lastEndExclusive = pRange->endExclusive;
  }
  int64_t total = qwTumblingWindowCount(pRange, pSpec);
  if (total <= 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (paraCount > total) {
    paraCount = (int32_t)total;
  }
  SArray* shards = taosArrayInit(paraCount, sizeof(SQueryParaReq));
  if (NULL == shards) {
    return terrno;
  }
  int64_t firstStart =
      qwFloorDiv(pRange->begin - pSpec->offset, pSpec->interval) * pSpec->interval + pSpec->offset;
  int32_t code = TSDB_CODE_SUCCESS;
  for (int32_t i = 0; i < paraCount; ++i) {
    int64_t windowIndex = qwScaledWindowIndex(total, i, paraCount);
    int64_t nextWindowIndex = qwScaledWindowIndex(total, (int64_t)i + 1, paraCount);
    int64_t begin = i == 0 ? firstBegin : firstStart + windowIndex * pSpec->interval;
    int64_t end = i == paraCount - 1 ? lastEndExclusive
                                     : firstStart + nextWindowIndex * pSpec->interval;
    if (i > 0 && begin < pRange->begin) begin = pRange->begin;
    if (i < paraCount - 1 && end > lastEndExclusive) end = lastEndExclusive;
    if (begin >= end) {
      code = TSDB_CODE_INVALID_PARA;
      break;
    }
    SQueryParaReq shard = {.paraId = i,
                           .inputShardId = i,
                           .range.type = PARA_EXEC_TIME_RANGE,
                           .range.range.timeRange = {.begin = begin, .endExclusive = end}};
    code = tBuildQueryParaReqChecksum(&shard);
    if (code != TSDB_CODE_SUCCESS || taosArrayPush(shards, &shard) == NULL) {
      if (code == TSDB_CODE_SUCCESS) code = terrno;
      break;
    }
  }
  if (code != TSDB_CODE_SUCCESS) {
    taosArrayDestroy(shards);
    return code;
  }
  *ppShards = shards;
  return TSDB_CODE_SUCCESS;
}

/*
 * Width of one file window in timestamp units. The file window of fid is
 * [fid * units, (fid + 1) * units), which is exactly tsdbFidKeyRange(fid, durationMinutes, precision).
 */
static bool qwFileSetWindowUnits(int64_t durationMs, int8_t precision, int64_t* pUnits) {
  if (durationMs <= 0 || pUnits == NULL) return false;
  int64_t factor = 1;
  for (int8_t i = 0; i < precision; ++i) {
    if (factor > INT64_MAX / 1000) return false;
    factor *= 1000;
  }
  return !qwMulOverflowI64(durationMs, factor, pUnits);
}

/*
 * Absolute time windows for a super-table merge join. The planner merges shard i across every
 * vgroup, so all vgroups and both scan sides must cut identical boundaries from the statement's
 * unified scan range. The vnode's local file extent must not narrow that range: it differs
 * between vgroups (mixing data from different shards), and it excludes rows that exist only in
 * memory. The whole span is divided evenly, so the first and last shards cover the complete
 * statement range.
 */
static int32_t qwBuildAlignedTimeWindowShards(const SParaTimeRange* pScanRange, int64_t durationMs,
                                              int8_t precision, int32_t paraCount, bool domainValid,
                                              int64_t domainLo, int64_t domainHi, SArray** ppShards) {
  if (pScanRange == NULL || ppShards == NULL || paraCount <= 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  *ppShards = NULL;
  if (pScanRange->endExclusive <= pScanRange->begin || pScanRange->endExclusive == INT64_MAX) {
    return TSDB_CODE_INVALID_PARA;
  }
  int64_t begin = pScanRange->begin;
  int64_t end = pScanRange->endExclusive;
  uint64_t span = (uint64_t)end - (uint64_t)begin;
  if (span < (uint64_t)paraCount) {
    return TSDB_CODE_INVALID_PARA;
  }
  /*
   * With an observed timestamp domain, cut the interior boundaries inside the clipped domain
   * and let the first and last shard extend to the scan-range edges. This preserves every row
   * even if the sample misses an extreme, while putting the data across all shards when the
   * scan range itself is open-ended (for example ts < X).
   */
  if (domainValid && domainLo <= domainHi && paraCount > 0) {
    int64_t dlo = domainLo < begin ? begin : domainLo;
    int64_t dhi = domainHi >= end ? end - 1 : domainHi;
    if (dlo <= dhi) {
      uint64_t dspan = (uint64_t)dhi - (uint64_t)dlo + 1;
      if (dspan >= (uint64_t)paraCount) {
        SArray* shards = taosArrayInit(paraCount, sizeof(SQueryParaReq));
        if (shards == NULL) {
          return terrno;
        }
        int32_t code = TSDB_CODE_SUCCESS;
        for (int32_t i = 0; code == TSDB_CODE_SUCCESS && i < paraCount; ++i) {
          int64_t shardBegin = i == 0 ? begin
                                      : (int64_t)((uint64_t)dlo +
                                                  qwMulDivFloorU64(dspan, (uint64_t)i, (uint64_t)paraCount));
          int64_t shardEnd = i == paraCount - 1
                                 ? end
                                 : (int64_t)((uint64_t)dlo +
                                             qwMulDivFloorU64(dspan, (uint64_t)(i + 1), (uint64_t)paraCount));
          if (shardBegin >= shardEnd) {
            continue;
          }
          int32_t       id = (int32_t)taosArrayGetSize(shards);
          SQueryParaReq shard = {.paraId = id,
                                 .inputShardId = id,
                                 .range.type = PARA_EXEC_TIME_RANGE,
                                 .range.range.timeRange = {.begin = shardBegin, .endExclusive = shardEnd}};
          code = tBuildQueryParaReqChecksum(&shard);
          if (TSDB_CODE_SUCCESS != code || taosArrayPush(shards, &shard) == NULL) {
            if (TSDB_CODE_SUCCESS == code) {
              code = terrno;
            }
          }
        }
        if (TSDB_CODE_SUCCESS == code && taosArrayGetSize(shards) == paraCount) {
          *ppShards = shards;
          return code;
        }
        taosArrayDestroy(shards);
      }
    }
  }
  /*
   * Keep the recent tail on the database file grid and give anything older one prefix shard.
   * The unified scan range may start at the datatype minimum for an open predicate such as
   * ts < X; dividing that whole span evenly puts every real timestamp in the final shard.
   * Both the prefix boundary and the tail cuts are derived only from durationMs and the
   * statement's upper bound, so every vgroup and both join sides get the same shard grid.
   */
  int64_t tailBegin = begin;
  bool    tailSplit = false;
  int64_t units = 0;
  if (paraCount > 1 && durationMs > 0 && qwFileSetWindowUnits(durationMs, precision, &units) &&
      units > 0) {
    int64_t tailSpan = 0;
    if (!qwMulOverflowI64((int64_t)(paraCount - 1), units, &tailSpan) && tailSpan > 0 &&
        tailSpan < span) {
      int64_t candidate = 0;
      if (!qwAddOverflowI64(end, -tailSpan, &candidate) && candidate > begin) {
        tailBegin = candidate;
        tailSplit = true;
      }
    }
  }
  SArray* shards = taosArrayInit(paraCount, sizeof(SQueryParaReq));
  if (shards == NULL) {
    return terrno;
  }
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t firstId = 0;
  if (tailSplit) {
    SQueryParaReq prefix = {.paraId = 0,
                            .inputShardId = 0,
                            .range.type = PARA_EXEC_TIME_RANGE,
                            .range.range.timeRange = {.begin = begin, .endExclusive = tailBegin}};
    code = tBuildQueryParaReqChecksum(&prefix);
    if (TSDB_CODE_SUCCESS == code && taosArrayPush(shards, &prefix) == NULL) {
      code = terrno;
    }
    firstId = 1;
  }
  int32_t tailCount = paraCount - firstId;
  int64_t rangeBegin = tailSplit ? tailBegin : begin;
  uint64_t rangeSpan = (uint64_t)end - (uint64_t)rangeBegin;
  for (int32_t i = 0; code == TSDB_CODE_SUCCESS && i < tailCount; ++i) {
    uint64_t offBegin = qwMulDivFloorU64(rangeSpan, (uint64_t)i, (uint64_t)tailCount);
    uint64_t offEnd = qwMulDivFloorU64(rangeSpan, (uint64_t)(i + 1), (uint64_t)tailCount);
    int64_t  shardBegin = (int64_t)((uint64_t)rangeBegin + offBegin);
    int64_t  shardEnd = (int64_t)((uint64_t)rangeBegin + offEnd);
    if (shardBegin < rangeBegin) shardBegin = rangeBegin;
    if (shardEnd > end) shardEnd = end;
    if (shardBegin >= shardEnd) {
      continue;
    }
    int32_t       id = (int32_t)taosArrayGetSize(shards);
    SQueryParaReq shard = {.paraId = id,
                           .inputShardId = id,
                           .range.type = PARA_EXEC_TIME_RANGE,
                           .range.range.timeRange = {.begin = shardBegin, .endExclusive = shardEnd}};
    code = tBuildQueryParaReqChecksum(&shard);
    if (TSDB_CODE_SUCCESS != code || taosArrayPush(shards, &shard) == NULL) {
      if (TSDB_CODE_SUCCESS == code) {
        code = terrno;
      }
    }
  }
  if (TSDB_CODE_SUCCESS == code && taosArrayGetSize(shards) == 0) {
    code = TSDB_CODE_INVALID_PARA;
  }
  if (TSDB_CODE_SUCCESS != code) {
    taosArrayDestroy(shards);
    return code;
  }
  *ppShards = shards;
  return code;
}

/*
 * Walks the vnode file-set reader once and returns the lowest and highest fid that hold data.
 * The extent is collected for every file-set parallel query instead of being cached: the lower
 * bound is what keeps shards on the data window, and a cached lower bound could exclude data
 * committed later into an older window, losing rows. The walk reads file-set metadata only.
 */
static int32_t qwCollectFileSetExtent(SQWorker* mgmt, SQWTaskCtx* ctx, SQWFileSetExtent* pExtent) {
  if (ctx == NULL || pExtent == NULL || ctx->paraReadHandle.vnode == NULL ||
      ctx->paraReadHandle.api.tsdReader.fileSetReaderOpen == NULL ||
      ctx->paraReadHandle.api.tsdReader.fileSetReadNext == NULL ||
      ctx->paraReadHandle.api.tsdReader.fileSetGetEntryField == NULL ||
      ctx->paraReadHandle.api.tsdReader.fileSetReaderClose == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  *pExtent = (SQWFileSetExtent){.firstFid = INT32_MAX, .lastFid = -1};

  const char* dbName = NULL;
  int32_t     vgId = 0;
  if (ctx->paraReadHandle.api.metaFn.getBasicInfo != NULL) {
    ctx->paraReadHandle.api.metaFn.getBasicInfo(ctx->paraReadHandle.vnode, &dbName, &vgId, NULL);
  }
  /* The extent is the vnode's data time range; a fresh sample is reused across queries. */
  int64_t now = taosGetTimestampMs();
  if (mgmt != NULL && vgId > 0 && mgmt->fileSetExtentCache != NULL) {
    taosThreadMutexLock(&mgmt->fileSetExtentLock);
    SQWFileSetExtentCache* pCached = taosHashGet(mgmt->fileSetExtentCache, &vgId, sizeof(vgId));
    if (pCached != NULL && pCached->expireMs > now) {
      pExtent->firstFid = pCached->firstFid;
      pExtent->lastFid = pCached->lastFid;
      taosThreadMutexUnlock(&mgmt->fileSetExtentLock);
      qDebug("file-set extent cache hit, vgId:%d, fids:[%d,%d]", vgId, pCached->firstFid, pCached->lastFid);
      return pExtent->lastFid >= pExtent->firstFid ? TSDB_CODE_SUCCESS : TSDB_CODE_NOT_FOUND;
    }
    taosThreadMutexUnlock(&mgmt->fileSetExtentLock);
  }

  struct SFileSetReader* reader = NULL;
  int32_t code = ctx->paraReadHandle.api.tsdReader.fileSetReaderOpen(ctx->paraReadHandle.vnode, &reader);
  if (code != TSDB_CODE_SUCCESS || reader == NULL) {
    qDebug("file-set metadata unavailable, vgId:%d, code:%s", vgId, tstrerror(code));
    return code == TSDB_CODE_SUCCESS ? TSDB_CODE_INVALID_PARA : code;
  }

  while ((code = ctx->paraReadHandle.api.tsdReader.fileSetReadNext(reader)) == TSDB_CODE_SUCCESS) {
    int32_t fid = 0;
    int64_t totalSize = 0;
    if (ctx->paraReadHandle.api.tsdReader.fileSetGetEntryField(reader, "fileset_id", &fid) != TSDB_CODE_SUCCESS ||
        ctx->paraReadHandle.api.tsdReader.fileSetGetEntryField(reader, "total_size", &totalSize) !=
            TSDB_CODE_SUCCESS) {
      code = TSDB_CODE_QRY_INVALID_INPUT;
      break;
    }
    if (totalSize <= 0) {
      continue;  // file set exists but holds no data files
    }
    if (fid > pExtent->lastFid) pExtent->lastFid = fid;
    if (fid < pExtent->firstFid) pExtent->firstFid = fid;
    ++pExtent->fileCount;
  }

  if (reader != NULL) {
    ctx->paraReadHandle.api.tsdReader.fileSetReaderClose(&reader);
  }
  qDebug("file-set extent walk, vgId:%d, db:%s, files:%" PRId64 ", fids:[%d,%d], code:%s", vgId,
         dbName == NULL ? "" : dbName, pExtent->fileCount, pExtent->firstFid, pExtent->lastFid,
         tstrerror(code));
  if (code == TSDB_CODE_NOT_FOUND) {
    code = TSDB_CODE_SUCCESS;
  }
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  if (pExtent->fileCount <= 0) {
    return TSDB_CODE_NOT_FOUND;
  }
  if (mgmt != NULL && vgId > 0 && mgmt->fileSetExtentCache != NULL) {
    SQWFileSetExtentCache entry = {.firstFid = pExtent->firstFid,
                                   .lastFid = pExtent->lastFid,
                                   .expireMs = taosGetTimestampMs() + QW_FILE_SET_EXTENT_TTL_MS};
    taosThreadMutexLock(&mgmt->fileSetExtentLock);
    taosHashPut(mgmt->fileSetExtentCache, &vgId, sizeof(vgId), &entry, sizeof(entry));
    taosThreadMutexUnlock(&mgmt->fileSetExtentLock);
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t qwFileSetFidCmpr(const void* p1, const void* p2) {
  int32_t a = *(const int32_t*)p1;
  int32_t b = *(const int32_t*)p2;
  return a < b ? -1 : (a > b ? 1 : 0);
}

/*
 * Collects the data-bearing duration windows (file sets) that intersect the query range, in
 * fid order.  The extent walk alone cannot tell this because file-set ids are not contiguous
 * when some duration windows hold no data, and the supertable DURATION split needs the windows
 * themselves to give every shard at least one of them.
 */
static int32_t qwCollectFileSetFidsInRange(SQWTaskCtx* ctx, const SParaTimeRange* pRange, SArray** ppFids) {
  if (ctx == NULL || pRange == NULL || ppFids == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  *ppFids = NULL;
  if (ctx->paraReadHandle.vnode == NULL ||
      ctx->paraReadHandle.api.tsdReader.fileSetReaderOpen == NULL ||
      ctx->paraReadHandle.api.tsdReader.fileSetReadNext == NULL ||
      ctx->paraReadHandle.api.tsdReader.fileSetGetEntryField == NULL ||
      ctx->paraReadHandle.api.tsdReader.fileSetReaderClose == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  SArray* fids = taosArrayInit(8, sizeof(int32_t));
  if (fids == NULL) {
    return terrno;
  }

  struct SFileSetReader* reader = NULL;
  int32_t code = ctx->paraReadHandle.api.tsdReader.fileSetReaderOpen(ctx->paraReadHandle.vnode, &reader);
  if (code != TSDB_CODE_SUCCESS || reader == NULL) {
    taosArrayDestroy(fids);
    return code == TSDB_CODE_SUCCESS ? TSDB_CODE_INVALID_PARA : code;
  }

  while ((code = ctx->paraReadHandle.api.tsdReader.fileSetReadNext(reader)) == TSDB_CODE_SUCCESS) {
    int32_t fid = 0;
    int64_t totalSize = 0;
    int64_t startTime = 0;
    int64_t endTime = 0;
    if (ctx->paraReadHandle.api.tsdReader.fileSetGetEntryField(reader, "fileset_id", &fid) != TSDB_CODE_SUCCESS ||
        ctx->paraReadHandle.api.tsdReader.fileSetGetEntryField(reader, "total_size", &totalSize) !=
            TSDB_CODE_SUCCESS ||
        ctx->paraReadHandle.api.tsdReader.fileSetGetEntryField(reader, "start_time", &startTime) !=
            TSDB_CODE_SUCCESS ||
        ctx->paraReadHandle.api.tsdReader.fileSetGetEntryField(reader, "end_time", &endTime) != TSDB_CODE_SUCCESS) {
      code = TSDB_CODE_QRY_INVALID_INPUT;
      break;
    }
    if (totalSize <= 0) {
      continue;  // file set exists but holds no data files
    }
    if (endTime < pRange->begin || startTime >= pRange->endExclusive) {
      continue;
    }
    if (taosArrayPush(fids, &fid) == NULL) {
      code = terrno;
      break;
    }
  }

  ctx->paraReadHandle.api.tsdReader.fileSetReaderClose(&reader);
  if (code == TSDB_CODE_NOT_FOUND) {
    code = TSDB_CODE_SUCCESS;
  }
  if (code != TSDB_CODE_SUCCESS) {
    taosArrayDestroy(fids);
    return code;
  }
  if (taosArrayGetSize(fids) == 0) {
    taosArrayDestroy(fids);
    return TSDB_CODE_NOT_FOUND;
  }
  taosArraySort(fids, qwFileSetFidCmpr);
  *ppFids = fids;
  return TSDB_CODE_SUCCESS;
}

/*
 * Intersects the scan's half-open time range with the file windows [0, lastFid]. Returns the
 * inclusive fid range that still holds rows for this scan.
 */
static int32_t qwFileSetOverlapRange(const SParaTimeRange* pScanRange, int64_t durationMs, int8_t precision,
                                     int32_t firstFid, int32_t lastFid, int64_t* pFirstFid, int64_t* pLastFid) {
  if (pFirstFid == NULL || pLastFid == NULL || firstFid < 0 || lastFid < firstFid) {
    return TSDB_CODE_INVALID_PARA;
  }
  int64_t units = 0;
  if (!qwFileSetWindowUnits(durationMs, precision, &units)) {
    return TSDB_CODE_INVALID_PARA;
  }
  int64_t first = firstFid;
  int64_t last = lastFid;
  if (pScanRange != NULL) {
    if (pScanRange->endExclusive <= 0) {
      return TSDB_CODE_NOT_FOUND;  // no timestamp key below the epoch can match
    }
    int64_t beginWindow = pScanRange->begin > 0 ? pScanRange->begin / units : 0;
    if (beginWindow > first) {
      first = beginWindow;
    }
    if (pScanRange->endExclusive < INT64_MAX) {
      int64_t endWindow = (pScanRange->endExclusive - 1) / units;
      if (endWindow < last) last = endWindow;
    }
  }
  if (first < 0) first = 0;
  if (last > lastFid) last = lastFid;
  if (first > last) {
    return TSDB_CODE_NOT_FOUND;
  }
  *pFirstFid = first;
  *pLastFid = last;
  return TSDB_CODE_SUCCESS;
}

static int32_t qwBuildFileSetShards(const SParaTimeRange* pScanRange, int64_t durationMs, int8_t precision,
                                    int64_t firstFid, int64_t lastFid, int32_t paraCount, SArray** ppShards,
                                    SParaTimeRange* pCovered) {
  if (ppShards == NULL || pCovered == NULL || durationMs <= 0 || paraCount <= 0 || firstFid < 0 ||
      firstFid > lastFid) {
    return TSDB_CODE_INVALID_PARA;
  }
  int64_t units = 0;
  if (!qwFileSetWindowUnits(durationMs, precision, &units)) {
    return TSDB_CODE_INVALID_PARA;
  }
  *ppShards = NULL;
  int64_t fileCount = lastFid - firstFid + 1;
  if (fileCount < paraCount) {
    return TSDB_CODE_INVALID_PARA;
  }

  SArray* shards = taosArrayInit(paraCount, sizeof(SQueryParaReq));
  if (shards == NULL) return terrno;
  int32_t code = TSDB_CODE_SUCCESS;
  TSKEY   coveredBegin = INT64_MAX;
  TSKEY   coveredEnd = INT64_MIN;
  for (int32_t i = 0; i < paraCount; ++i) {
    int64_t fileBegin = firstFid + (fileCount * i) / paraCount;
    int64_t fileEnd = firstFid + (fileCount * (i + 1)) / paraCount;
    TSKEY   shardBegin = 0;
    TSKEY   shardEnd = 0;
    if (qwMulOverflowI64(fileBegin, units, &shardBegin) ||
        qwMulOverflowI64(fileEnd, units, &shardEnd)) {
      code = TSDB_CODE_QRY_INVALID_INPUT;
      break;
    }
    if (pScanRange != NULL) {
      /*
       * The first shard owns everything below the first data window, including rows that are
       * still in the memtable but older than the oldest committed file set.  The scan predicate
       * (or INT64_MIN when unbounded) is the authoritative lower bound.  The last shard is
       * symmetric: it reaches the scan upper bound (INT64_MAX when unbounded), covering the
       * newest uncommitted rows.
       */
      TSKEY clippedBegin = (i == 0) ? pScanRange->begin
                                    : (shardBegin < pScanRange->begin ? pScanRange->begin : shardBegin);
      TSKEY clippedEnd = shardEnd > pScanRange->endExclusive ? pScanRange->endExclusive : shardEnd;
      if (i == paraCount - 1 && clippedEnd < pScanRange->endExclusive) {
        clippedEnd = pScanRange->endExclusive;
      }
      if (clippedBegin >= clippedEnd) {
        /*
         * Every slice's file window intersects the scan predicate by construction (the fid range
         * was derived from it), so an empty intersection means the caller passed an inconsistent
         * range. Refuse rather than widen the read window: winRange replaces the scan predicate.
         */
        code = TSDB_CODE_QRY_INVALID_INPUT;
        break;
      }
      shardBegin = clippedBegin;
      shardEnd = clippedEnd;
    } else if (i == paraCount - 1) {
      shardEnd = INT64_MAX;
    }
    if (shardBegin >= shardEnd) {
      code = TSDB_CODE_QRY_INVALID_INPUT;
      break;
    }
    if (shardBegin < coveredBegin) coveredBegin = shardBegin;
    if (shardEnd > coveredEnd) coveredEnd = shardEnd;
    SQueryParaReq shard = {.paraId = i,
                           .inputShardId = i,
                           .range.type = PARA_EXEC_TIME_RANGE,
                           .range.range.timeRange = {.begin = shardBegin, .endExclusive = shardEnd}};
    code = tBuildQueryParaReqChecksum(&shard);
    if (TSDB_CODE_SUCCESS != code || taosArrayPush(shards, &shard) == NULL) {
      if (TSDB_CODE_SUCCESS == code) code = terrno;
      break;
    }
  }
  if (code != TSDB_CODE_SUCCESS) {
    taosArrayDestroy(shards);
    return code;
  }
  *ppShards = shards;
  *pCovered = (SParaTimeRange){.begin = coveredBegin, .endExclusive = coveredEnd};
  qDebug("file-set shards built, fids:[%" PRId64 ",%" PRId64 "], paras:%d, covered:[%" PRId64 ",%" PRId64 ")",
         firstFid, lastFid, paraCount, coveredBegin, coveredEnd);
  return TSDB_CODE_SUCCESS;
}

/*
 * DURATION on a supertable: split the data-bearing duration windows evenly, at least one
 * window per shard.  Boundaries are the first window of the next shard; the first and last
 * shards still reach the scan bounds so rows outside every file (the memtable) stay covered.
 */
static int32_t qwBuildFileSetFidShards(const SParaTimeRange* pScanRange, int64_t durationMs, int8_t precision,
                                       const SArray* pFids, int32_t paraCount, SArray** ppShards,
                                       SParaTimeRange* pCovered) {
  if (pScanRange == NULL || pFids == NULL || ppShards == NULL || pCovered == NULL || paraCount <= 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t fidCount = (int32_t)taosArrayGetSize(pFids);
  if (fidCount < paraCount) {
    return TSDB_CODE_INVALID_PARA;
  }
  int64_t units = 0;
  if (!qwFileSetWindowUnits(durationMs, precision, &units)) {
    return TSDB_CODE_INVALID_PARA;
  }

  SArray* shards = taosArrayInit(paraCount, sizeof(SQueryParaReq));
  if (shards == NULL) {
    return terrno;
  }

  TSKEY   coveredBegin = INT64_MAX;
  TSKEY   coveredEnd = INT64_MIN;
  int32_t code = TSDB_CODE_SUCCESS;
  for (int32_t i = 0; i < paraCount; ++i) {
    int32_t firstIdx = (int32_t)((int64_t)fidCount * i / paraCount);
    int32_t nextIdx = (int32_t)((int64_t)fidCount * (i + 1) / paraCount);
    const int32_t* pFirst = taosArrayGet(pFids, firstIdx);
    TSKEY          begin = pScanRange->begin;
    TSKEY          end = pScanRange->endExclusive;
    if (pFirst == NULL || (i > 0 && qwMulOverflowI64((int64_t)*pFirst, units, &begin))) {
      code = TSDB_CODE_QRY_INVALID_INPUT;
      break;
    }
    if (i < paraCount - 1) {
      const int32_t* pNext = taosArrayGet(pFids, nextIdx);
      if (pNext == NULL || qwMulOverflowI64((int64_t)*pNext, units, &end)) {
        code = TSDB_CODE_QRY_INVALID_INPUT;
        break;
      }
    }
    if (begin < pScanRange->begin) begin = pScanRange->begin;
    if (end > pScanRange->endExclusive) end = pScanRange->endExclusive;
    if (begin >= end) {
      code = TSDB_CODE_QRY_INVALID_INPUT;
      break;
    }
    if (begin < coveredBegin) coveredBegin = begin;
    if (end > coveredEnd) coveredEnd = end;

    SQueryParaReq shard = {.paraId = i,
                           .inputShardId = i,
                           .range.type = PARA_EXEC_TIME_RANGE,
                           .range.range.timeRange = {.begin = begin, .endExclusive = end}};
    code = tBuildQueryParaReqChecksum(&shard);
    if (TSDB_CODE_SUCCESS != code || taosArrayPush(shards, &shard) == NULL) {
      if (TSDB_CODE_SUCCESS == code) code = terrno;
      break;
    }
  }

  if (code != TSDB_CODE_SUCCESS) {
    taosArrayDestroy(shards);
    return code;
  }
  *ppShards = shards;
  *pCovered = (SParaTimeRange){.begin = coveredBegin, .endExclusive = coveredEnd};
  qDebug("file-set fid shards built, durations:%d, paras:%d, covered:[%" PRId64 ",%" PRId64 ")", fidCount,
         paraCount, coveredBegin, coveredEnd);
  return TSDB_CODE_SUCCESS;
}

/*
 * DURATION on one ordinary table is sized by the blocks of that table, not by the mere
 * number of duration windows: a duration holding a handful of blocks is not worth a task.
 * Blocks of every duration in the scan range are gathered in the preprocess pass, before
 * the dimension decision; each duration window is one unit below.
 */
#define QW_DURATION_BLOCK_TARGET 100
/* Time-partitioned window joins cut each heavy duration window into ~25-block shards. */
#define QW_DURATION_TIME_SPLIT_TARGET 25
/* Automatic DURATION shards need enough blocks to amortize task startup; below this the
 * shard count is capped by the available block work instead of filling to maxParas. */
#define QW_DURATION_AUTO_BLOCKS_PER_TASK 4096

typedef struct SQWDurationBlock {
  int32_t fid;
  int32_t reserved;
  int64_t blocks;
  int64_t firstKey;
  int64_t lastKey;
} SQWDurationBlock;

typedef struct SQWDurationPlan {
  SArray* blocks;        // SArray<SQWDurationBlock>, ordered by fid
  SArray* fids;          // SArray<int32_t>: data-bearing duration windows for a supertable split
  int64_t totalBlocks;
  int32_t initialGroups; // groups after merging durations up to the block target
} SQWDurationPlan;

static void qwFreeDurationPlan(SQWDurationPlan* pPlan) {
  if (pPlan == NULL) return;
  if (pPlan->blocks != NULL) {
    taosArrayDestroy(pPlan->blocks);
  }
  if (pPlan->fids != NULL) {
    taosArrayDestroy(pPlan->fids);
  }
  memset(pPlan, 0, sizeof(*pPlan));
}

/*
 * Aggregates the per-file block counts of one table into one entry per duration window.
 * The file-range units are ordered by first key, and file windows are disjoint, so their
 * fids are non-decreasing; a fid split across a data file and STT files is summed here.
 */
static int32_t qwCollectDurationBlocks(const SArray* pUnits, SQWDurationPlan* pPlan) {
  if (pUnits == NULL || pPlan == NULL) return TSDB_CODE_INVALID_PARA;
  int32_t unitCount = (int32_t)taosArrayGetSize(pUnits);
  if (unitCount <= 0) return TSDB_CODE_NOT_FOUND;

  SArray* blocks = taosArrayInit(8, sizeof(SQWDurationBlock));
  if (blocks == NULL) return terrno;

  int32_t code = TSDB_CODE_SUCCESS;
  for (int32_t i = 0; i < unitCount; ++i) {
    const SFileRangeUnit* pUnit = taosArrayGet(pUnits, i);
    if (pUnit == NULL || pUnit->blockCount < 0) {
      code = TSDB_CODE_QRY_INVALID_INPUT;
      break;
    }
    int32_t size = (int32_t)taosArrayGetSize(blocks);
    if (size > 0) {
      SQWDurationBlock* pTail = taosArrayGet(blocks, size - 1);
      if (pTail->fid == pUnit->fid) {
        pTail->blocks += pUnit->blockCount;
        if (pUnit->blockCount > 0) {
          if (pTail->firstKey > pUnit->firstKey) pTail->firstKey = pUnit->firstKey;
          if (pTail->lastKey < pUnit->lastKey) pTail->lastKey = pUnit->lastKey;
        }
        continue;
      }
      if (pUnit->fid < pTail->fid) {
        // The file-range walk is sorted by first key; a decreasing fid means the file
        // windows are not the disjoint duration windows this dimension assumes.
        code = TSDB_CODE_QRY_INVALID_INPUT;
        break;
      }
    }
    SQWDurationBlock entry = {.fid = pUnit->fid,
                              .blocks = pUnit->blockCount,
                              .firstKey = pUnit->firstKey,
                              .lastKey = pUnit->lastKey};
    if (taosArrayPush(blocks, &entry) == NULL) {
      code = terrno;
      break;
    }
  }

  if (code != TSDB_CODE_SUCCESS) {
    taosArrayDestroy(blocks);
    return code;
  }
  pPlan->blocks = blocks;
  return TSDB_CODE_SUCCESS;
}

/*
 * Sums the blocks of every duration and counts the shards the block rule produces: a
 * duration with at least the target is a shard on its own, shorter durations are merged
 * (in time order) until the target is reached. A trailing remainder still counts as one
 * shard; the caller drops the plan when its total is below the target.
 */
static int32_t qwDurationWorkSummary(const SArray* pBlocks, int64_t* pTotal, int32_t* pGroups) {
  if (pBlocks == NULL || pTotal == NULL || pGroups == NULL) return TSDB_CODE_INVALID_PARA;
  int64_t total = 0;
  int64_t pending = 0;
  int32_t groups = 0;
  for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pBlocks); ++i) {
    const SQWDurationBlock* pBlock = taosArrayGet(pBlocks, i);
    if (pBlock == NULL || pBlock->blocks < 0) return TSDB_CODE_QRY_INVALID_INPUT;
    if (qwAddOverflowI64(total, pBlock->blocks, &total) ||
        qwAddOverflowI64(pending, pBlock->blocks, &pending)) {
      return TSDB_CODE_QRY_INVALID_INPUT;
    }
    if (pending >= QW_DURATION_BLOCK_TARGET) {
      ++groups;
      pending = 0;
    }
  }
  if (pending > 0) {
    ++groups;
  }
  *pTotal = total;
  *pGroups = groups;
  return TSDB_CODE_SUCCESS;
}


/*
 * True when the per-duration block counts carry usable, ordered time ranges for every entry.
 * A zero-block entry or an inverted/duplicate range would make the proportional time split
 * ambiguous, so those plans keep the file-window shards.
 */
static bool qwDurationPlanCanTimeSplit(const SQWDurationPlan* pPlan) {
  if (pPlan == NULL || pPlan->blocks == NULL || pPlan->totalBlocks <= 0) {
    return false;
  }
  int64_t prevEnd = INT64_MIN;
  int32_t count = (int32_t)taosArrayGetSize(pPlan->blocks);
  if (count <= 0) return false;
  for (int32_t i = 0; i < count; ++i) {
    const SQWDurationBlock* pBlock = taosArrayGet(pPlan->blocks, i);
    if (pBlock == NULL || pBlock->blocks <= 0 || pBlock->firstKey > pBlock->lastKey ||
        pBlock->lastKey == INT64_MAX) {
      return false;
    }
    if (i > 0 && pBlock->firstKey < prevEnd) {
      return false;
    }
    prevEnd = pBlock->lastKey + 1;
  }
  return true;
}

/*
 * Splits the scan range into paraCount contiguous time shards over the data extent reported by
 * the per-duration block counts. Each entry owns a time range and a block count; the internal
 * boundaries are placed at equal cumulative block positions interpolated inside the entry that
 * covers each position. The first and last shards reach the scan bounds so rows outside the
 * file ranges (the memory table) stay covered.
 */
static int32_t qwBuildDurationTimeShards(const SParaTimeRange* pScanRange, const SQWDurationPlan* pPlan,
                                         int32_t paraCount, SArray** ppShards, SParaTimeRange* pCovered) {
  if (pScanRange == NULL || pPlan == NULL || ppShards == NULL || pCovered == NULL || paraCount <= 1 ||
      pScanRange->begin >= pScanRange->endExclusive || !qwDurationPlanCanTimeSplit(pPlan)) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t count = (int32_t)taosArrayGetSize(pPlan->blocks);
  int64_t total = pPlan->totalBlocks;

  TSKEY* bounds = taosMemoryMalloc(sizeof(TSKEY) * (size_t)(paraCount + 1));
  if (bounds == NULL) {
    return terrno;
  }
  int32_t boundCount = 0;
  bounds[boundCount++] = pScanRange->begin;
  TSKEY lastBound = pScanRange->begin;

  int32_t entryIdx = 0;
  int64_t cum = 0;
  const SQWDurationBlock* pEntry = taosArrayGet(pPlan->blocks, 0);
  for (int32_t s = 1; s < paraCount; ++s) {
    int64_t target = (int64_t)qwMulDivFloorU64((uint64_t)total, (uint64_t)s, (uint64_t)paraCount);
    while (entryIdx < count && cum + pEntry->blocks <= target) {
      cum += pEntry->blocks;
      ++entryIdx;
      if (entryIdx < count) pEntry = taosArrayGet(pPlan->blocks, entryIdx);
    }
    if (entryIdx >= count || pEntry == NULL) {
      break;
    }
    int64_t  delta = target - cum;
    uint64_t span = (uint64_t)pEntry->lastKey - (uint64_t)pEntry->firstKey + 1;
    uint64_t off = qwMulDivFloorU64(span, (uint64_t)delta, (uint64_t)pEntry->blocks);
    TSKEY    t = (TSKEY)((uint64_t)pEntry->firstKey + off);
    if (t <= pScanRange->begin) t = pScanRange->begin + 1;
    if (t >= pScanRange->endExclusive) break;
    if (t <= lastBound) continue;
    bounds[boundCount++] = t;
    lastBound = t;
  }
  if (lastBound < pScanRange->endExclusive) {
    bounds[boundCount++] = pScanRange->endExclusive;
  }
  if (boundCount < 2) {
    taosMemoryFree(bounds);
    return TSDB_CODE_INVALID_PARA;
  }

  SArray* shards = taosArrayInit(boundCount - 1, sizeof(SQueryParaReq));
  if (shards == NULL) {
    taosMemoryFree(bounds);
    return terrno;
  }
  int32_t code = TSDB_CODE_SUCCESS;
  for (int32_t i = 0; i + 1 < boundCount; ++i) {
    SQueryParaReq shard = {.paraId = i, .inputShardId = i, .range.type = PARA_EXEC_TIME_RANGE};
    shard.range.range.timeRange.begin = bounds[i];
    shard.range.range.timeRange.endExclusive = bounds[i + 1];
    code = tBuildQueryParaReqChecksum(&shard);
    if (TSDB_CODE_SUCCESS != code || shard.range.range.timeRange.begin >= shard.range.range.timeRange.endExclusive ||
        taosArrayPush(shards, &shard) == NULL) {
      if (TSDB_CODE_SUCCESS == code) code = terrno;
      break;
    }
  }
  taosMemoryFree(bounds);
  if (TSDB_CODE_SUCCESS != code) {
    taosArrayDestroy(shards);
    return code;
  }
  *ppShards = shards;
  *pCovered = *pScanRange;
  qDebug("duration time shards built, durations:%d, blocks:%" PRId64 ", paras:%d, range:[%" PRId64 ",%" PRId64 ")",
         count, total, (int32_t)taosArrayGetSize(shards), pScanRange->begin, pScanRange->endExclusive);
  return TSDB_CODE_SUCCESS;
}

/*
 * Builds the DURATION shards from the per-duration block counts. With at most the requested
 * number of shards the block rule's own groups are used; above it, adjacent durations are
 * merged into exactly the requested number of contiguous groups with near-equal block sums.
 * Group boundaries are duration-window starts; the first and last shards reach the scan
 * bounds so rows outside every file (the memtable) stay covered.
 */
static int32_t qwBuildDurationBlockShards(const SParaTimeRange* pScanRange, int64_t durationMs, int8_t precision,
                                          const SQWDurationPlan* pPlan, int32_t paraCount, SArray** ppShards,
                                          SParaTimeRange* pCovered) {
  if (pScanRange == NULL || pPlan == NULL || pPlan->blocks == NULL || ppShards == NULL || pCovered == NULL ||
      paraCount <= 1 || pPlan->initialGroups < paraCount) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t durationCount = (int32_t)taosArrayGetSize(pPlan->blocks);
  if (durationCount < paraCount) {
    return TSDB_CODE_INVALID_PARA;
  }
  int64_t units = 0;
  if (!qwFileSetWindowUnits(durationMs, precision, &units)) {
    return TSDB_CODE_INVALID_PARA;
  }

  int64_t* prefix = taosMemoryMalloc(sizeof(int64_t) * (size_t)(durationCount + 1));
  if (prefix == NULL) {
    return terrno;
  }
  prefix[0] = 0;
  for (int32_t i = 0; i < durationCount; ++i) {
    const SQWDurationBlock* pBlock = taosArrayGet(pPlan->blocks, i);
    prefix[i + 1] = prefix[i] + pBlock->blocks;
  }
  int64_t total = prefix[durationCount];

  SArray* shards = taosArrayInit(paraCount, sizeof(SQueryParaReq));
  if (shards == NULL) {
    taosMemoryFree(prefix);
    return terrno;
  }

  bool    useBlockGroups = paraCount == pPlan->initialGroups;
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t start = 0;
  TSKEY   coveredBegin = INT64_MAX;
  TSKEY   coveredEnd = INT64_MIN;
  for (int32_t g = 0; g < paraCount; ++g) {
    int32_t end = durationCount;
    if (g < paraCount - 1) {
      int32_t reserve = paraCount - g - 1;  // keep one duration for every remaining group
      if (useBlockGroups) {
        int64_t pending = 0;
        end = start;
        while (end < durationCount && pending < QW_DURATION_BLOCK_TARGET) {
          pending += ((SQWDurationBlock*)taosArrayGet(pPlan->blocks, end))->blocks;
          ++end;
        }
        // A group always holds at least one duration, and merging never starves the rest.
        if (end <= start) end = start + 1;
        if (end > durationCount - reserve) end = durationCount - reserve;
      } else {
        int64_t target = 0;
        if (qwMulOverflowI64(total, (int64_t)(g + 1), &target)) {
          code = TSDB_CODE_QRY_INVALID_INPUT;
          break;
        }
        target /= paraCount;
        int32_t low = start + 1;
        int32_t high = durationCount - reserve;
        int32_t best = low;
        for (int32_t i = low; i <= high; ++i) {
          int64_t lhs = prefix[i] - target;
          int64_t rhs = prefix[best] - target;
          if (lhs < 0) lhs = -lhs;
          if (rhs < 0) rhs = -rhs;
          if (lhs < rhs) best = i;
        }
        end = best;
      }
    }
    if (end <= start) {
      code = TSDB_CODE_QRY_INVALID_INPUT;
      break;
    }

    const SQWDurationBlock* pFirst = taosArrayGet(pPlan->blocks, start);
    TSKEY                   shardBegin = pScanRange->begin;
    TSKEY                   shardEnd = pScanRange->endExclusive;
    if (g > 0 && qwMulOverflowI64((int64_t)pFirst->fid, units, &shardBegin)) {
      code = TSDB_CODE_QRY_INVALID_INPUT;
      break;
    }
    if (g < paraCount - 1) {
      const SQWDurationBlock* pNext = taosArrayGet(pPlan->blocks, end);
      if (qwMulOverflowI64((int64_t)pNext->fid, units, &shardEnd)) {
        code = TSDB_CODE_QRY_INVALID_INPUT;
        break;
      }
    }
    if (shardBegin < pScanRange->begin) shardBegin = pScanRange->begin;
    if (shardEnd > pScanRange->endExclusive) shardEnd = pScanRange->endExclusive;
    if (shardBegin >= shardEnd) {
      code = TSDB_CODE_QRY_INVALID_INPUT;
      break;
    }
    if (shardBegin < coveredBegin) coveredBegin = shardBegin;
    if (shardEnd > coveredEnd) coveredEnd = shardEnd;

    SQueryParaReq shard = {.paraId = g,
                           .inputShardId = g,
                           .range.type = PARA_EXEC_TIME_RANGE,
                           .range.range.timeRange = {.begin = shardBegin, .endExclusive = shardEnd}};
    code = tBuildQueryParaReqChecksum(&shard);
    if (TSDB_CODE_SUCCESS != code || taosArrayPush(shards, &shard) == NULL) {
      if (TSDB_CODE_SUCCESS == code) code = terrno;
      break;
    }
    start = end;
  }

  taosMemoryFree(prefix);
  if (code != TSDB_CODE_SUCCESS) {
    taosArrayDestroy(shards);
    return code;
  }
  *ppShards = shards;
  *pCovered = (SParaTimeRange){.begin = coveredBegin, .endExclusive = coveredEnd};
  qDebug("duration block shards built, durations:%d, blocks:%" PRId64 ", groups:%d, paras:%d, covered:[%" PRId64
         ",%" PRId64 ")",
         durationCount, total, pPlan->initialGroups, paraCount, coveredBegin, coveredEnd);
  return TSDB_CODE_SUCCESS;
}

/*
 * FILE dimension: one shard owns a contiguous run of physical files.  The caller has verified
 * that the file ranges do not overlap (the user guarantee for strictly ordered writes), so a
 * shard boundary can be placed at the first key of the next shard's first file.  The first and
 * last shards still reach the scan bounds so rows that are not in any file (the memtable) fall
 * into the shard that owns their timestamp.
 */
static int32_t qwBuildFileUnitShards(const SParaTimeRange* pScanRange, const SArray* pUnits,
                                     int32_t paraCount, SArray** ppShards, SParaTimeRange* pCovered) {
  if (pScanRange == NULL || pUnits == NULL || ppShards == NULL || pCovered == NULL || paraCount <= 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  int64_t unitCount = taosArrayGetSize(pUnits);
  if (unitCount < paraCount) {
    return TSDB_CODE_INVALID_PARA;
  }

  SArray* shards = taosArrayInit(paraCount, sizeof(SQueryParaReq));
  if (shards == NULL) {
    return terrno;
  }

  TSKEY   coveredBegin = INT64_MAX;
  TSKEY   coveredEnd = INT64_MIN;
  int32_t code = TSDB_CODE_SUCCESS;
  for (int32_t i = 0; i < paraCount; ++i) {
    int64_t                firstIdx = unitCount * i / paraCount;
    int64_t                nextIdx = unitCount * (i + 1) / paraCount;
    const SFileRangeUnit*  pFirst = taosArrayGet(pUnits, firstIdx);
    TSKEY                  begin = (i == 0) ? pScanRange->begin : pFirst->firstKey;
    TSKEY                  end = 0;
    if (i == paraCount - 1) {
      end = pScanRange->endExclusive;
    } else {
      const SFileRangeUnit* pNext = taosArrayGet(pUnits, nextIdx);
      end = pNext->firstKey;
    }
    if (begin >= end) {
      code = TSDB_CODE_QRY_INVALID_INPUT;
      break;
    }
    if (begin < coveredBegin) coveredBegin = begin;
    if (end > coveredEnd) coveredEnd = end;

    SQueryParaReq shard = {.paraId = i,
                           .inputShardId = i,
                           .range.type = PARA_EXEC_TIME_RANGE,
                           .range.range.timeRange = {.begin = begin, .endExclusive = end}};
    code = tBuildQueryParaReqChecksum(&shard);
    if (TSDB_CODE_SUCCESS != code || taosArrayPush(shards, &shard) == NULL) {
      if (TSDB_CODE_SUCCESS == code) code = terrno;
      break;
    }
  }

  if (code != TSDB_CODE_SUCCESS) {
    taosArrayDestroy(shards);
    return code;
  }
  *ppShards = shards;
  *pCovered = (SParaTimeRange){.begin = coveredBegin, .endExclusive = coveredEnd};
  qDebug("file-unit shards built, units:%" PRId64 ", paras:%d, covered:[%" PRId64 ",%" PRId64 ")", unitCount,
         paraCount, coveredBegin, coveredEnd);
  return TSDB_CODE_SUCCESS;
}

static bool qwPlanHasFederatedScan(const SPhysiNode* pNode) {
  if (NULL == pNode) return false;
  if (QUERY_NODE_PHYSICAL_PLAN_FEDERATED_SCAN == nodeType((const SNode*)pNode)) {
    return true;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (qwPlanHasFederatedScan((const SPhysiNode*)pChild)) return true;
  }
  return false;
}

static void qwSetFederatedScanRange(SPhysiNode* pNode, const SParaTimeRange* pRange) {
  if (NULL == pNode || NULL == pRange) return;
  if (QUERY_NODE_PHYSICAL_PLAN_FEDERATED_SCAN == nodeType((const SNode*)pNode)) {
    SFederatedScanPhysiNode* pFed = (SFederatedScanPhysiNode*)pNode;
    if (pRange->begin > pFed->scanRange.skey) pFed->scanRange.skey = pRange->begin;
    TSKEY end = pRange->endExclusive - 1;
    if (pRange->endExclusive == INT64_MAX) end = INT64_MAX;
    if (end < pFed->scanRange.ekey) pFed->scanRange.ekey = end;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    qwSetFederatedScanRange((SPhysiNode*)pChild, pRange);
  }
}

static int32_t qwCreateExternalTagParaExecutors(QW_FPARAMS_DEF, SQWMsg* qwMsg, SQWTaskCtx* ctx, SSubplan* plan,
                                                qTaskInfo_t* ppTask, DataSinkHandle* pSink, char* sql,
                                                bool* pCreated);
static SFederatedScanPhysiNode* qwFindFederatedScanMutable(SPhysiNode* pNode, int32_t* pCount);
static int32_t qwCreateBlockRangeParaExecutors(QW_FPARAMS_DEF, SQWMsg* qwMsg, SQWTaskCtx* ctx, SSubplan* plan,
                                               qTaskInfo_t* ppTask, DataSinkHandle* pSink, char* sql,
                                               bool* pCreated);
static int32_t qwTryAutoBlockRangeExecutors(QW_FPARAMS_DEF, SQWMsg* qwMsg, SQWTaskCtx* ctx, SSubplan* plan,
                                            qTaskInfo_t* ppTask, DataSinkHandle* pSink, char* sql,
                                            const SParaTimeRange* pCountRange, int32_t maxParas,
                                            bool* pCreated);

/*
 * Batch EXTERNAL_WINDOW: the scan below the window is sharded by the window rows the subquery
 * returns. The window list is fetched once here, while the task that carries the subquery
 * context is still alive, and cut into one contiguous run per execution shard; each shard scans
 * the time span covered by its own windows and applies only those windows. A plan whose window
 * rows are unavailable (pre-init failed, grouped/partitioned windows) keeps the serial plan.
 */
typedef struct SQWExtWinRun {
  int64_t rowStart;
  int64_t rowCount;
} SQWExtWinRun;

static SExternalWindowPhysiNode* qwFindExtWinNode(SPhysiNode* pNode) {
  if (NULL == pNode) {
    return NULL;
  }
  ENodeType type = nodeType((const SNode*)pNode);
  /* The batch window, its split producer, and the merge-aligned coordinator share the struct. */
  if (QUERY_NODE_PHYSICAL_PLAN_HASH_EXTERNAL == type ||
      QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_EXTERNAL == type) {
    SExternalWindowPhysiNode* pExtWin = (SExternalWindowPhysiNode*)pNode;
    if (NULL != pExtWin->pSubquery) {
      return pExtWin;
    }
  }
  /*
   * A child datasource is a subplan, not a physical operator: its own tree and its child
   * subplans must be walked through the SSubplan layout instead of SPhysiNode's.
   */
  if (QUERY_NODE_PHYSICAL_SUBPLAN == type) {
    const SSubplan* pSubplan = (const SSubplan*)pNode;
    SExternalWindowPhysiNode* pFound = qwFindExtWinNode(pSubplan->pNode);
    if (NULL != pFound) {
      return pFound;
    }
    SNode* pChild = NULL;
    FOREACH(pChild, pSubplan->pChildren) {
      if (NULL != pChild && QUERY_NODE_PHYSICAL_SUBPLAN == nodeType(pChild)) {
        pFound = qwFindExtWinNode((SPhysiNode*)pChild);
        if (NULL != pFound) {
          return pFound;
        }
      }
    }
    return NULL;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    SExternalWindowPhysiNode* pFound = qwFindExtWinNode((SPhysiNode*)pChild);
    if (NULL != pFound) {
      return pFound;
    }
  }
  return NULL;
}

static int32_t qwBuildExtWinShards(const STimeWindow* pWindows, int32_t windowCount, int32_t paraCount,
                                   SArray** ppInputs, SArray** ppRuns) {
  if (NULL == pWindows || windowCount <= 1 || paraCount <= 1 || paraCount > windowCount ||
      NULL == ppInputs || NULL == ppRuns) {
    return TSDB_CODE_INVALID_PARA;
  }
  SArray* pInputs = taosArrayInit(paraCount, sizeof(SQueryParaReq));
  if (NULL == pInputs) {
    return terrno;
  }
  SArray* pRuns = taosArrayInit(paraCount, sizeof(SQWExtWinRun));
  if (NULL == pRuns) {
    taosArrayDestroy(pInputs);
    return terrno;
  }
  int32_t code = TSDB_CODE_SUCCESS;
  for (int32_t i = 0; i < paraCount; ++i) {
    int64_t rowStart = (int64_t)i * windowCount / paraCount;
    int64_t rowEnd = (int64_t)(i + 1) * windowCount / paraCount;
    if (rowEnd <= rowStart) {
      code = TSDB_CODE_QRY_INVALID_INPUT;
      break;
    }
    int64_t begin = pWindows[rowStart].skey;
    int64_t endInclusive = pWindows[rowEnd - 1].ekey;
    int64_t endExclusive = endInclusive == INT64_MAX ? INT64_MAX : endInclusive + 1;
    if (endExclusive <= begin) {
      /* A zero-width window still names one instant; keep a non-empty read range. */
      endExclusive = begin == INT64_MAX ? INT64_MAX : begin + 1;
    }
    SQueryParaReq shard = {.paraId = i,
                           .inputShardId = i,
                           .range.type = PARA_EXEC_TIME_RANGE,
                           .range.range.timeRange = {.begin = begin, .endExclusive = endExclusive}};
    code = tBuildQueryParaReqChecksum(&shard);
    if (TSDB_CODE_SUCCESS != code) {
      break;
    }
    SQWExtWinRun run = {.rowStart = rowStart, .rowCount = rowEnd - rowStart};
    if (NULL == taosArrayPush(pInputs, &shard) || NULL == taosArrayPush(pRuns, &run)) {
      code = terrno;
      break;
    }
  }
  if (TSDB_CODE_SUCCESS != code) {
    taosArrayDestroy(pInputs);
    taosArrayDestroy(pRuns);
    return code;
  }
  *ppInputs = pInputs;
  *ppRuns = pRuns;
  return TSDB_CODE_SUCCESS;
}

static void qwStampExtWinRun(SSubplan* plan, const SQWExtWinRun* pRun, const SQWTaskCtx* ctx) {
  if (NULL == plan || NULL == plan->pNode || NULL == pRun) {
    return;
  }
  SExternalWindowPhysiNode* pExtWin = qwFindExtWinNode(plan->pNode);
  if (NULL != pExtWin) {
    pExtWin->extWinRowStart = pRun->rowStart;
    pExtWin->extWinRowCount = pRun->rowCount;
    /*
     * Hand the window rows over instead of refetching them: the subquery list is already in
     * the task context, and every shard task creation would otherwise block on its own RPC.
     */
    if (NULL != ctx) {
      pExtWin->extWinInjected = ctx->pExtWinWindows;
      pExtWin->extWinInjectedNum = ctx->extWinWindowNum;
    }
  }
}

static int32_t qwCountLogicPlanScans(const SNode* pNode) {
  if (NULL == pNode) {
    return 0;
  }
  if (QUERY_NODE_LOGIC_PLAN_SCAN == nodeType(pNode)) {
    return 1;
  }
  int32_t count = 0;
  SNode*  pChild = NULL;
  FOREACH(pChild, ((const SLogicNode*)pNode)->pChildren) {
    count += qwCountLogicPlanScans(pChild);
  }
  return count;
}

static bool qwRemotePlanSupportsTagSplit(const SNode* pNode) {
  if (NULL == pNode) {
    return true;
  }
  if (QUERY_NODE_LOGIC_PLAN_PROJECT == nodeType(pNode) &&
      ((const SProjectLogicNode*)pNode)->isSetOpProj) {
    return false;
  }
  return qwCountLogicPlanScans(pNode) <= 1;
}

static int32_t qwCreateTimeRangeParaExecutors(QW_FPARAMS_DEF, SQWMsg* qwMsg, SQWTaskCtx* ctx, SSubplan* plan,
                                               qTaskInfo_t* ppTask, DataSinkHandle* pSink, char* sql, bool* pCreated) {
  if (ctx == NULL || plan == NULL || ppTask == NULL || *ppTask == NULL || pSink == NULL || *pSink == NULL ||
      pCreated == NULL || qwMsg == NULL || qwMsg->node == NULL) return TSDB_CODE_INVALID_PARA;
  *pCreated = false;
  bool external = qwPlanHasFederatedScan(plan->pNode);
  /*
   * A merge-shard join producer carries one fixed time-shard grid for the whole stage: every
   * vgroup and both join sides must produce the same shard count and boundaries. Its planner
   * descriptor is non-adjustable (allowAdjust=false); local task limits may bound concurrent
   * execution, but must never change the shard meaning. Any capability that cannot honour the
   * contract rejects the query instead of silently running a different grid on this node.
   */
  bool alignedContract = !external && ctx->paraDesc.alignedTimeWindows && !ctx->paraDesc.allowAdjust;
  if (TASK_TYPE_HQUERY == ctx->taskType) {
    if (alignedContract) {
      QW_TASK_ELOG("%s", "high-priority query cannot honour the aligned time window contract");
      return TSDB_CODE_QRY_TASK_STATUS_ERROR;
    }
    QW_TASK_DLOG("%s", "high-priority query keeps the single-task plan");
    return TSDB_CODE_SUCCESS;
  }
  if ((!ctx->paraOutputShardsCapable && ctx->paraDesc.outputMode != OUTPUT_SHARD_NONE) || !ctx->paraDesc.enabled ||
      ctx->paraDesc.inputType != PARA_EXEC_TIME_RANGE) {
    if (alignedContract) {
      QW_TASK_ELOG("aligned time window contract is unsupported, outputShardsCapable:%d, enabled:%d, inputType:%d",
                   (int)ctx->paraOutputShardsCapable, (int)ctx->paraDesc.enabled,
                   (int)ctx->paraDesc.inputType);
      return TSDB_CODE_QRY_TASK_STATUS_ERROR;
    }
    return TSDB_CODE_SUCCESS;
  }
  if (alignedContract && (ctx->paraDesc.serverSelectDimension || ctx->paraDesc.fileSetDimension ||
                          ctx->paraDesc.durationDimension)) {
    QW_TASK_ELOG("aligned time window contract conflicts with another split dimension, serverSelect:%d, fileSet:%d, "
                 "duration:%d",
                 (int)ctx->paraDesc.serverSelectDimension, (int)ctx->paraDesc.fileSetDimension,
                 (int)ctx->paraDesc.durationDimension);
    return TSDB_CODE_QRY_TASK_STATUS_ERROR;
  }
  int32_t taskCap = qwGetParaTaskLimit(mgmt);
  int32_t requestedParas = ctx->paraDesc.maxParaCount;
  if (requestedParas <= 0) {
    if (alignedContract) {
      QW_TASK_ELOG("%s", "aligned time window contract is missing its fixed shard count");
      return TSDB_CODE_QRY_TASK_STATUS_ERROR;
    }
    // 0 means "this node decides": use this node's execution capability as the request.
    requestedParas = taskCap;
  }

  qwRefreshParaReadHandle(ctx, qwMsg);
  /*
   * Batch EXTERNAL_WINDOW: fetch the subquery's window rows once, from the task that still owns
   * the subquery context, and cap the request by them. The scan is cut into one contiguous run
   * of windows per shard below. The window list belongs to the task context because later
   * attempts to build the execution shards reuse it.
   */
  bool extWinShards = false;
  SExternalWindowPhysiNode* pExtWinNode = qwFindExtWinNode(plan->pNode);
  if (!alignedContract && NULL != pExtWinNode && requestedParas > 1) {
    if (NULL == ctx->pExtWinWindows) {
      STimeWindow* pWins = NULL;
      int32_t      winNum = 0;
      if (TSDB_CODE_SUCCESS == qGetExtWinWindows(*ppTask, &pWins, &winNum) && winNum > 1) {
        ctx->pExtWinWindows = pWins;
        ctx->extWinWindowNum = winNum;
      } else {
        taosMemoryFree(pWins);
      }
    }
    extWinShards = ctx->pExtWinWindows != NULL && ctx->extWinWindowNum > 1;
    if (!extWinShards) {
      /*
       * A window-run split needs at least two window rows. With zero or one window the
       * ordinary time-range split would clone the plan without any window run stamped, and the
       * external window operator in each clone has no injected window list. Keep the single
       * task, which still owns the fetched windows and the subquery endpoints.
       */
      QW_TASK_DLOG("%s", "external window has fewer than two windows; keeping the single task");
      return TSDB_CODE_SUCCESS;
    }
    if (requestedParas > ctx->extWinWindowNum) {
      requestedParas = ctx->extWinWindowNum;
    }
  }
  /*
   * A grouped key with a wide sampled domain makes every producer carry a full copy of the
   * group table, so halving the shard count keeps those states resident and halves the final
   * merge; a narrow domain keeps the full scan parallelism. The sample needs the refreshed read
   * handle, hence the decision sits after it. Window-run shards already bound the shard count
   * by the window rows and must not be scaled again.
   */
  bool wideGroupDomain = false;
  if (!extWinShards && !alignedContract) {
    wideGroupDomain = qwGroupKeyDomainIsWide((SReadHandle*)qwMsg->node, plan, *ppTask);
  }
  /*
   * A super-table plan runs one task per vgroup and every task asks for its own slice budget.
   * The vgroup fanout shares one node's capability across them; per-task creation cost also
   * grows with the producer count, so the window-run slices follow the same fanout.
   */
  if (!alignedContract) {
    requestedParas = qwClampSuperScanParaRequest(plan->pNode, mgmt, requestedParas, wideGroupDomain);
    if (wideGroupDomain && !qwPlanHasSuperTableScan(plan->pNode)) {
      requestedParas = TMIN(requestedParas, TMAX(2, taskCap / 2));
    }
    if (ctx->paraDesc.outputMode == OUTPUT_SHARD_RANGE && ctx->paraDesc.rangeShardsFull &&
        QUERY_NODE_PHYSICAL_PLAN_HASH_INTERVAL != nodeType((const SNode*)plan->pNode)) {
      /* Match the value-range output shard clamp: one scan producer per range shard already
       * fills half the task budget with the concurrent range consumers. */
      requestedParas = TMIN(requestedParas, TMAX(2, taskCap / 2));
    }
  }
  qDebug("time-range split, wide:%d requested:%d, extWin:%d, aligned:%d", (int)wideGroupDomain, requestedParas,
         (int)extWinShards, (int)alignedContract);

  bool           fileSet = !external && ctx->paraDesc.fileSetDimension;
  bool           duration =
      !external && !fileSet && ctx->paraDesc.durationDimension && ctx->paraDesc.fileDurationMs > 0;
  SParaTimeRange scanRange = {0};
  bool           scanBounded = false;
  int32_t code = qGetParaTaskTimeRange(*ppTask, &scanRange, &scanBounded);
  if (code != TSDB_CODE_SUCCESS) {
    if (alignedContract) {
      QW_TASK_ELOG("aligned time window contract cannot construct its scan input, code:%s, rangeEnd:%" PRId64,
                   tstrerror(code), scanRange.endExclusive);
      return TSDB_CODE_QRY_TASK_STATUS_ERROR;
    }
    if (ctx->paraDesc.force) {
      QW_TASK_ELOG("cannot construct time-range parallel input, code:%s, rangeEnd:%" PRId64, tstrerror(code),
                   scanRange.endExclusive);
    } else {
      QW_TASK_DLOG("cannot construct time-range parallel input, code:%s, rangeEnd:%" PRId64, tstrerror(code),
                   scanRange.endExclusive);
    }
    return ctx->paraDesc.force ? TSDB_CODE_QRY_TASK_STATUS_ERROR : TSDB_CODE_SUCCESS;
  }

  int8_t           precision = qwParaTimePrecision(ctx);
  /*
   * A merge-join scan producer asks for absolute time windows derived from the statement's
   * unified scan range, not for the server's per-side duration choice: every vgroup and both
   * sides of the join must cut the same boundaries.
   */
  bool             alignedTime = alignedContract;
  if (alignedTime && !scanBounded) {
    QW_TASK_ELOG("%s", "aligned time window contract requires a bounded scan range");
    return TSDB_CODE_QRY_TASK_STATUS_ERROR;
  }
  SQWIntervalSpec  intervalSpec = {0};
  bool             hasInterval = qwGetIntervalSpec(plan->pNode, &intervalSpec);
  if (alignedTime && hasInterval) {
    QW_TASK_ELOG("%s", "aligned time window contract cannot cut through an interval operator");
    return TSDB_CODE_QRY_TASK_STATUS_ERROR;
  }
  if (fileSet && hasInterval) {
    /*
     * Physical file boundaries are not aligned with tumbling windows; cutting a distributed
     * interval at a file start would split a window across two shards.  FILE is a scan-axis
     * split only, so an interval query keeps the single-task path.
     */
    QW_TASK_DLOG("%s", "FILE_SET dimension is not window-aligned, interval keeps the single-task path");
    return ctx->paraDesc.force ? TSDB_CODE_QRY_TASK_STATUS_ERROR : TSDB_CODE_SUCCESS;
  }
  SQWFileSetExtent fileExtent = {.firstFid = -1, .lastFid = -1};
  int64_t          fileFirstFid = 0;
  int64_t          fileLastFid = -1;
  int64_t          fileUnits = 0;
  bool             fileUnitsValid = qwFileSetWindowUnits(ctx->paraDesc.fileDurationMs, precision, &fileUnits);
  SArray*          fileRangeUnits = NULL;
  int64_t          fileRangeUnitCount = 0;
  /*
   * An automatic candidate may still choose file windows: a single-input TABLE
   * candidate is switched to TIME_RANGE after the planner ran, and a single
   * ordinary table auto-selects DURATION by its block counts.  The extent and
   * the overlapping fid range are therefore needed whenever the server selects
   * the dimension, not only for a planner-supplied file-set candidate.
   */
  if (!external && !fileSet && (duration || hasInterval || ctx->paraDesc.serverSelectDimension)) {
    int32_t fileCode = qwCollectFileSetExtent(mgmt, ctx, &fileExtent);
    if (fileCode != TSDB_CODE_SUCCESS || fileExtent.firstFid < 0 || fileExtent.lastFid < fileExtent.firstFid) {
      QW_TASK_DLOG("duration metadata unusable, code:%s, files:%" PRId64 ", fall back to %s",
                   tstrerror(fileCode), fileExtent.fileCount, scanBounded ? "time-range sharding" : "serial scan");
      if (duration) {
        duration = false;
        ctx->paraDesc.durationDimension = false;
        plan->para.durationDimension = false;
      }
      fileExtent.firstFid = -1;
      fileExtent.lastFid = -1;
    }
  }
  if ((duration || ctx->paraDesc.serverSelectDimension) && fileExtent.firstFid >= 0 &&
      fileExtent.lastFid >= fileExtent.firstFid) {
    int32_t overlapCode = qwFileSetOverlapRange(&scanRange, ctx->paraDesc.fileDurationMs, precision,
                                                fileExtent.firstFid, fileExtent.lastFid, &fileFirstFid,
                                                &fileLastFid);
    if (overlapCode != TSDB_CODE_SUCCESS) {
      QW_TASK_DLOG("duration range hits no data window, fids:[%d,%d], fall back to %s", fileExtent.firstFid,
                   fileExtent.lastFid, scanBounded ? "time-range sharding" : "serial scan");
      if (duration) {
        duration = false;
        ctx->paraDesc.durationDimension = false;
        plan->para.durationDimension = false;
      }
      fileFirstFid = 0;
      fileLastFid = -1;
    }
  }
  /*
   * DURATION is a fixed file-window split. For an INTERVAL stage it is only usable
   * when the file window is an exact multiple of the tumbling window and the query offset is
   * window-aligned; otherwise a window would be cut across two DURATION tasks. The server
   * decides this from the vnode metadata, not the client.
   */
  if (duration && hasInterval && fileUnitsValid &&
      !qwFileSetAlignedWithWindow(fileUnits, &intervalSpec)) {
    QW_TASK_DLOG("DURATION is not window-aligned, interval:%" PRId64 ", sliding:%" PRId64
                 ", offset:%" PRId64 ", fileUnits:%" PRId64 ", switching to aligned TIME shards",
                 intervalSpec.interval, intervalSpec.sliding, intervalSpec.offset, fileUnits);
    duration = false;
    ctx->paraDesc.durationDimension = false;
    plan->para.durationDimension = false;
  }
  if (hasInterval && intervalSpec.sliding != intervalSpec.interval) {
    // Overlapping windows cannot be cut at any fixed time point without splitting a window.
    // Another dimension (or the single-task path) must serve the stage.
    QW_TASK_DLOG("sliding interval has no boundary-safe time split, interval:%" PRId64
                 ", sliding:%" PRId64 ", fall back to the single-task path",
                 intervalSpec.interval, intervalSpec.sliding);
    return ctx->paraDesc.force ? TSDB_CODE_QRY_TASK_STATUS_ERROR : TSDB_CODE_SUCCESS;
  }

  SParaTimeRange shardRange = scanRange;
  SParaTimeRange countRange = scanRange;
  bool           shardBounded = scanBounded;
  if (!scanBounded && fileExtent.firstFid >= 0 && fileUnitsValid) {
    int64_t fileBegin = (duration ? fileFirstFid : fileExtent.firstFid) * fileUnits;
    int64_t fileEnd = ((duration ? fileLastFid : fileExtent.lastFid) + 1) * fileUnits;
    countRange.begin = fileBegin;
    countRange.endExclusive = fileEnd;
  }
  if (!duration && hasInterval) {
    shardRange.begin = countRange.begin;
    shardRange.endExclusive = scanRange.endExclusive;
    shardBounded = countRange.begin < countRange.endExclusive;
  }
  bool autoDurationCandidate =
      !external && ctx->paraDesc.serverSelectDimension && !fileSet && !hasInterval &&
      ctx->paraDesc.fileDurationMs > 0 && fileExtent.firstFid >= 0 &&
      fileExtent.lastFid >= fileExtent.firstFid;
  if (!fileSet && !duration && !shardBounded && !autoDurationCandidate) {
    /*
     * Auto mode with an unbounded external scan: TIME cannot be cut, but an
     * InfluxDB tag hash can.  Switch the auto candidate to the tag path and
     * let the server prefer another dimension over going serial.
     */
    if (external && ctx->paraDesc.serverSelectDimension && qwPlanHasFederatedScan(plan->pNode)) {
      int32_t                 fedCount = 0;
      SFederatedScanPhysiNode* pFed = qwFindFederatedScanMutable(plan->pNode, &fedCount);
      EExtSQLDialect          dialect = EXT_SQL_DIALECT_INFLUXQL;
      if (NULL != pFed && NULL != pFed->pExtTable) {
        const SExtTableNode* pExt = (const SExtTableNode*)pFed->pExtTable;
        if (TSDB_CODE_SUCCESS !=
            extConnectorValidateInfluxOptions(pExt->srcOptions, pExt->srcSchema, &dialect)) {
          dialect = EXT_SQL_DIALECT_INFLUXQL;
        }
      }
      if (EXT_SQL_DIALECT_INFLUXDB_1_8 == dialect) {
        QW_TASK_DLOG("%s", "influxdb 1.8 tag hash split is not renderable; keeping the single task");
        return ctx->paraDesc.force ? TSDB_CODE_QRY_TASK_STATUS_ERROR : TSDB_CODE_SUCCESS;
      }
      if (NULL != pFed && !qwRemotePlanSupportsTagSplit((const SNode*)pFed->pRemotePlan)) {
        QW_TASK_DLOG("%s", "remote plan is a multi-branch set operation; keeping the single task");
        return ctx->paraDesc.force ? TSDB_CODE_QRY_TASK_STATUS_ERROR : TSDB_CODE_SUCCESS;
      }
      QW_TASK_DLOG("%s", "time-range candidate is unbounded; trying the external tag hash dimension");
      ctx->paraDesc.inputType = PARA_EXEC_GROUP;
      ctx->paraDesc.inputMethod = PARA_METHOD_HASH;
      ctx->paraDesc.durationDimension = false;
      plan->para.inputType = PARA_EXEC_GROUP;
      plan->para.inputMethod = PARA_METHOD_HASH;
      plan->para.durationDimension = false;
      bool    created = false;
      int32_t tagCode = qwCreateExternalTagParaExecutors(QW_FPARAMS(), qwMsg, ctx, plan, ppTask, pSink, sql,
                                                         &created);
      *pCreated = created;
      if (TSDB_CODE_SUCCESS != tagCode) {
        QW_TASK_ELOG("external tag hash fallback failed, code:%s", tstrerror(tagCode));
        return tagCode;
      }
      if (created) {
        return TSDB_CODE_SUCCESS;
      }
    }
    /*
     * Native scans have one more row-wise dimension that needs no time window:
     * hash-partitioned data blocks.  Try it before giving up on parallelism.
     */
    if (!external && ctx->paraDesc.serverSelectDimension && !fileSet && !hasInterval) {
      QW_TASK_DLOG("%s", "time-range candidate is unbounded; trying the block-range dimension");
      int32_t maxParas = ctx->paraDesc.maxParaCount;
      if (maxParas <= 0) maxParas = qwGetParaTaskLimit(mgmt);
      maxParas = TMIN(maxParas, qwGetParaTaskLimit(mgmt));
      bool    blockCreated = false;
      int32_t blockCode = qwTryAutoBlockRangeExecutors(QW_FPARAMS(), qwMsg, ctx, plan, ppTask, pSink, sql,
                                                       &countRange, maxParas, &blockCreated);
      *pCreated = blockCreated;
      if (TSDB_CODE_SUCCESS != blockCode) {
        QW_TASK_ELOG("block-range fallback failed, code:%s", tstrerror(blockCode));
        return blockCode;
      }
      if (blockCreated) {
        return TSDB_CODE_SUCCESS;
      }
    }
    if (ctx->paraDesc.force) {
      QW_TASK_ELOG("cannot construct time-range parallel input without an upper bound, range:[%" PRId64 ",%" PRId64
                   "), duration:%d",
                   scanRange.begin, scanRange.endExclusive, ctx->paraDesc.durationDimension ? 1 : 0);
    } else {
      QW_TASK_DLOG("cannot construct time-range parallel input without an upper bound, range:[%" PRId64 ",%" PRId64
                   "), duration:%d",
                   scanRange.begin, scanRange.endExclusive, ctx->paraDesc.durationDimension ? 1 : 0);
    }
    return ctx->paraDesc.force ? TSDB_CODE_QRY_TASK_STATUS_ERROR : TSDB_CODE_SUCCESS;
  }

  void*   tableList = NULL;
  int64_t scanNodeId = 0;
  int32_t tableCount = 1;
  SParaRange fullTableRange = {.type = PARA_EXEC_TABLE};
  if (!external) {
    code = qCreateParaTableListSnapshot(*ppTask, &scanNodeId, &tableList);
    if (code != TSDB_CODE_SUCCESS) {
      if (ctx->paraDesc.force) {
        QW_TASK_ELOG("time-range parallel execution has no immutable scan snapshot, code:%s", tstrerror(code));
      } else {
        QW_TASK_DLOG("time-range parallel execution has no immutable scan snapshot, code:%s", tstrerror(code));
      }
      return ctx->paraDesc.force ? TSDB_CODE_QRY_TASK_STATUS_ERROR : TSDB_CODE_SUCCESS;
    }
    code = qwAcquirePreprocessSnapshot(mgmt, ctx, tableList);
    if (code != TSDB_CODE_SUCCESS) {
      qReleaseParaTableListSnapshot(tableList);
      return code;
    }
    code = qwValidatePreprocessSnapshotForTableList(mgmt, ctx, tableList);
    if (code != TSDB_CODE_SUCCESS) {
      qReleaseParaTableListSnapshot(tableList);
      return code;
    }
    /*
     * qwAcquirePreprocessSnapshot refreshed ctx->snapshot from this task's
     * table list; the slice range must carry that same version or
     * qCreateScanTableListSliceMap rejects it as a stale catalog snapshot.
     */
    fullTableRange.tableListVersion = ctx->snapshot.tableListVersion;
    code = qGetParaTableListCount(tableList, &tableCount);
    if (code != TSDB_CODE_SUCCESS || tableCount <= 0) {
      qReleaseParaTableListSnapshot(tableList);
      if (code != TSDB_CODE_SUCCESS) return code;
      return ctx->paraDesc.force ? TSDB_CODE_QRY_TASK_STATUS_ERROR : TSDB_CODE_SUCCESS;
    }
    fullTableRange.range.ordinal.end = tableCount;
  }
  if (fileSet) {
    uint64_t uid = 0;
    if (tableCount != 1 || qGetParaTableListTableUid(tableList, 0, &uid) != TSDB_CODE_SUCCESS) {
      QW_TASK_DLOG("FILE_SET dimension requires a single-table scan, tables:%d", tableCount);
      qReleaseParaTableListSnapshot(tableList);
      return ctx->paraDesc.force ? TSDB_CODE_QRY_TASK_STATUS_ERROR : TSDB_CODE_SUCCESS;
    }

    int32_t unitCode = TSDB_CODE_INVALID_PARA;
    if (ctx->paraReadHandle.vnode != NULL &&
        ctx->paraReadHandle.api.tsdReader.collectTableFileRanges != NULL) {
      unitCode = ctx->paraReadHandle.api.tsdReader.collectTableFileRanges(
          ctx->paraReadHandle.vnode, uid, scanRange.begin, scanRange.endExclusive, &fileRangeUnits);
    }
    if (unitCode != TSDB_CODE_SUCCESS || fileRangeUnits == NULL) {
      QW_TASK_DLOG("FILE_SET dimension has no physical file units, code:%s", tstrerror(unitCode));
      qReleaseParaTableListSnapshot(tableList);
      return ctx->paraDesc.force ? TSDB_CODE_QRY_TASK_STATUS_ERROR : TSDB_CODE_SUCCESS;
    }

    bool disjoint = true;
    for (int32_t i = 1; i < (int32_t)taosArrayGetSize(fileRangeUnits); ++i) {
      const SFileRangeUnit* prev = taosArrayGet(fileRangeUnits, i - 1);
      const SFileRangeUnit* cur = taosArrayGet(fileRangeUnits, i);
      if (cur->firstKey <= prev->lastKey) {
        disjoint = false;
        break;
      }
    }
    if (!disjoint) {
      /*
       * FILE shard boundaries are file starts; the user guarantees strictly ordered writes so
       * the file key ranges do not overlap.  A violated guarantee would let one shard's window
       * cut through another file, so keep the single-task path instead of guessing.
       */
      QW_TASK_DLOG("%s", "FILE_SET dimension requires non-overlapping file ranges, fall back to the single-task path");
      taosArrayDestroy(fileRangeUnits);
      qReleaseParaTableListSnapshot(tableList);
      return ctx->paraDesc.force ? TSDB_CODE_QRY_TASK_STATUS_ERROR : TSDB_CODE_SUCCESS;
    }

    fileRangeUnitCount = taosArrayGetSize(fileRangeUnits);
    if (fileRangeUnitCount < 2) {
      taosArrayDestroy(fileRangeUnits);
      qReleaseParaTableListSnapshot(tableList);
      return TSDB_CODE_SUCCESS;
    }
  }
  /*
   * Automatic dimension selection. The planner only produced a structural candidate
   * (serverSelectDimension); choose the producer dimension from the work available in the
   * query range and keep a minimum amount per shard instead of filling up to maxExecutors:
   *   DURATION -> BLOCK -> TIME (interval only).
   * FILE_SET is hint-only: physical file ranges are valid shards only under the user's
   * non-overlapping-file guarantee.  DATA_SOURCE is a hint-only spelling and is never chosen
   * here.
   *
   * DURATION on one ordinary table is sized by that table's blocks: the preprocess pass
   * gathers the per-duration block counts before deciding.  A super table prefers the
   * table dimension; when DURATION is considered for its single input, it splits the
   * duration windows evenly and does not read block counts.
   */
  bool isSuper = false;
  if (!external) {
    qGetParaTableListIsSuper(tableList, &isSuper);
  }

  SQWDurationPlan durationPlan = {0};
  bool            durationBlockPlan = false;
  bool            durationSplitByTime = false;
  int64_t         durationGroupCount = 0;
  bool durationBlockCandidate =
      !external && !isSuper && tableCount == 1 &&
      (duration || (ctx->paraDesc.serverSelectDimension && !fileSet && !hasInterval &&
                   ctx->paraDesc.fileDurationMs > 0));
  if (durationBlockCandidate) {
    uint64_t uid = 0;
    SArray*  units = NULL;
    int32_t  blockCode = TSDB_CODE_INVALID_PARA;
    if (qGetParaTableListTableUid(tableList, 0, &uid) == TSDB_CODE_SUCCESS &&
        countRange.begin < countRange.endExclusive && ctx->paraReadHandle.vnode != NULL &&
        ctx->paraReadHandle.api.tsdReader.collectTableFileRanges != NULL) {
      blockCode = ctx->paraReadHandle.api.tsdReader.collectTableFileRanges(
          ctx->paraReadHandle.vnode, uid, countRange.begin, countRange.endExclusive, &units);
    }
    if (blockCode == TSDB_CODE_SUCCESS && units != NULL) {
      blockCode = qwCollectDurationBlocks(units, &durationPlan);
    }
    taosArrayDestroy(units);
    units = NULL;
    if (blockCode == TSDB_CODE_SUCCESS) {
      blockCode = qwDurationWorkSummary(durationPlan.blocks, &durationPlan.totalBlocks,
                                        &durationPlan.initialGroups);
    }
    if (blockCode == TSDB_CODE_SUCCESS && durationPlan.totalBlocks >= QW_DURATION_BLOCK_TARGET &&
        durationPlan.initialGroups >= 2) {
      durationBlockPlan = true;
      durationGroupCount = durationPlan.initialGroups;
      QW_TASK_DLOG("DURATION block plan, durations:%d, blocks:%" PRId64 ", groups:%d",
                   (int32_t)taosArrayGetSize(durationPlan.blocks), durationPlan.totalBlocks,
                   durationPlan.initialGroups);
    } else {
      QW_TASK_DLOG("DURATION block plan unusable, code:%s, blocks:%" PRId64 ", groups:%d", tstrerror(blockCode),
                   durationPlan.totalBlocks, durationPlan.initialGroups);
      qwFreeDurationPlan(&durationPlan);
    }
  }

  int32_t autoParaCount = 0;
  if (!external && ctx->paraDesc.serverSelectDimension) {
    int32_t maxParas = ctx->paraDesc.maxParaCount;
    if (maxParas <= 0) {
      maxParas = qwGetParaTaskLimit(mgmt);
    }
    maxParas = TMIN(maxParas, qwGetParaTaskLimit(mgmt));

    int64_t durationWindows = 0;  // data-bearing duration windows (file sets) in range
    SParaTimeRange fidRange = {.begin = TMAX(countRange.begin, scanRange.begin),
                               .endExclusive = TMIN(countRange.endExclusive, scanRange.endExclusive)};
    if (durationPlan.fids == NULL && fidRange.begin < fidRange.endExclusive) {
      SArray* fids = NULL;
      int32_t countCode = qwCollectFileSetFidsInRange(ctx, &fidRange, &fids);
      if (countCode == TSDB_CODE_SUCCESS && fids != NULL) {
        durationPlan.fids = fids;
        durationWindows = taosArrayGetSize(fids);
      }
    }

    bool fileMetaUsable = fileExtent.firstFid >= 0 && fileExtent.lastFid >= fileExtent.firstFid;
    bool windowDimUsable = fileMetaUsable && (!hasInterval || duration);  // interval needs alignment
    if (!isSuper) {
      if (durationBlockPlan) {
        autoParaCount = (int32_t)durationGroupCount;
        if (maxParas < autoParaCount) autoParaCount = maxParas;
        ENodeType rootType = nodeType((const SNode*)plan->pNode);
        bool scanRoot = rootType == QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN ||
                        rootType == QUERY_NODE_PHYSICAL_PLAN_TABLE_SEQ_SCAN ||
                        rootType == QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN ||
                        rootType == QUERY_NODE_PHYSICAL_PLAN_BLOCK_DIST_SCAN ||
                        rootType == QUERY_NODE_PHYSICAL_PLAN_TAG_SCAN;
        /* A time-partitioned join side carries fixed shard-per-task setup work for every
         * producer, so cap its automatic shard count by the available block work instead
         * of filling to the node's task budget. A plain automatic scan keeps the full
         * budget: its shard cost is paid once and extra tasks still pay off for wide
         * projections. */
        bool joinTimeSide = !ctx->paraDesc.serverSelectOutputMode;
        if (scanRoot && joinTimeSide) {
          int64_t workCap = (durationPlan.totalBlocks + QW_DURATION_AUTO_BLOCKS_PER_TASK - 1) /
                            QW_DURATION_AUTO_BLOCKS_PER_TASK;
          if (workCap < 2) workCap = 2;
          if (workCap < autoParaCount) autoParaCount = (int32_t)workCap;
        }
        if (autoParaCount < 2) {
          qwFreeDurationPlan(&durationPlan);
          qReleaseParaTableListSnapshot(tableList);
          return ctx->paraDesc.force ? TSDB_CODE_QRY_TASK_STATUS_ERROR : TSDB_CODE_SUCCESS;
        }
        /*
         * A time-partitioned window join splits both inputs over the same range. The file-window
         * grid leaves whole heavy duration windows in one shard (two hourly windows of 500
         * blocks each still produce two shards); the join has enough independent window groups
         * per block to profit from cutting each window into block-balanced time shards.
         */
        int64_t splitTarget = QW_DURATION_TIME_SPLIT_TARGET;
        int64_t wantParas = (durationPlan.totalBlocks + splitTarget - 1) / splitTarget;
        if (ctx->paraDesc.durationTimeSplit && !hasInterval && !duration && durationPlan.initialGroups < maxParas &&
            wantParas > durationPlan.initialGroups && qwDurationPlanCanTimeSplit(&durationPlan)) {
          if (wantParas > maxParas) wantParas = maxParas;
          autoParaCount = (int32_t)wantParas;
          durationSplitByTime = true;
          duration = false;
          ctx->paraDesc.durationDimension = false;
          plan->para.durationDimension = false;
          QW_TASK_DLOG("auto dimension DURATION time split, blocks:%" PRId64 ", groups:%d, max:%d, paras:%d",
                       durationPlan.totalBlocks, durationPlan.initialGroups, maxParas, autoParaCount);
        } else {
          duration = true;
          ctx->paraDesc.durationDimension = true;
          plan->para.durationDimension = true;
          QW_TASK_DLOG("auto dimension DURATION by blocks, blocks:%" PRId64 ", groups:%d, max:%d, paras:%d",
                       durationPlan.totalBlocks, durationPlan.initialGroups, maxParas, autoParaCount);
        }
      } else if (!external && ctx->paraDesc.serverSelectDimension &&
                 !ctx->paraDesc.serverSelectOutputMode && ctx->paraDesc.durationDimension) {
        /*
         * The planner fell back to the table's file-window axis for a single-table TABLE
         * spelling (the stage itself is not distributable, e.g. COUNT(DISTINCT)). This is
         * not an explicit DURATION request, so the block-count threshold does not apply:
         * keep the planner's DURATION candidate and build its duration-window shards below.
         */
        duration = true;
        ctx->paraDesc.durationDimension = true;
        plan->para.durationDimension = true;
        QW_TASK_DLOG("structural DURATION fallback keeps duration windows, windows:%" PRId64,
                     durationWindows);
      } else if (!hasInterval) {
        QW_TASK_DLOG("auto dimension DURATION unusable, blocks:%" PRId64 ", windows:%" PRId64
                     ", trying BLOCK", durationPlan.totalBlocks, durationWindows);
        qwFreeDurationPlan(&durationPlan);
        qReleaseParaTableListSnapshot(tableList);
        tableList = NULL;
        bool    blockCreated = false;
        int32_t blockCode = qwTryAutoBlockRangeExecutors(QW_FPARAMS(), qwMsg, ctx, plan, ppTask, pSink, sql,
                                                         &countRange, maxParas, &blockCreated);
        *pCreated = blockCreated;
        if (TSDB_CODE_SUCCESS != blockCode) {
          return blockCode;
        }
        if (blockCreated) {
          return TSDB_CODE_SUCCESS;
        }
        QW_TASK_DLOG("auto dimension keeps serial, windows:%" PRId64, durationWindows);
        return ctx->paraDesc.force ? TSDB_CODE_QRY_TASK_STATUS_ERROR : TSDB_CODE_SUCCESS;
      } else {
        /*
         * Interval: DURATION did not have enough work (or was not window-aligned), so TIME
         * is the remaining automatic candidate.  Drop the planner's file-window candidate so
         * the TIME branch below builds the shards.
         */
        qwFreeDurationPlan(&durationPlan);
        duration = false;
        ctx->paraDesc.durationDimension = false;
        plan->para.durationDimension = false;
      }
    } else if (windowDimUsable && durationWindows >= 2) {
      autoParaCount = (int32_t)TMIN((int64_t)maxParas, durationWindows);
      duration = true;
      ctx->paraDesc.durationDimension = true;
      plan->para.durationDimension = true;
      QW_TASK_DLOG("auto dimension DURATION, windows:%" PRId64 ", max:%d, paras:%d", durationWindows,
                   maxParas, autoParaCount);
    } else if (!hasInterval) {
      QW_TASK_DLOG("auto dimension DURATION unusable, windows:%" PRId64 ", trying BLOCK", durationWindows);
      qwFreeDurationPlan(&durationPlan);
      qReleaseParaTableListSnapshot(tableList);
      tableList = NULL;
      bool    blockCreated = false;
      int32_t blockCode = qwTryAutoBlockRangeExecutors(QW_FPARAMS(), qwMsg, ctx, plan, ppTask, pSink, sql,
                                                       &countRange, maxParas, &blockCreated);
      *pCreated = blockCreated;
      if (TSDB_CODE_SUCCESS != blockCode) {
        return blockCode;
      }
      if (blockCreated) {
        return TSDB_CODE_SUCCESS;
      }
      QW_TASK_DLOG("auto dimension keeps serial, windows:%" PRId64, durationWindows);
      return ctx->paraDesc.force ? TSDB_CODE_QRY_TASK_STATUS_ERROR : TSDB_CODE_SUCCESS;
    } else {
      duration = false;
      ctx->paraDesc.durationDimension = false;
      plan->para.durationDimension = false;
    }
  } else if (!external && ctx->paraDesc.durationTimeSplit && durationBlockPlan && !isSuper && !hasInterval) {
    /*
     * A manual DURATION rule on a window join asks for the same block-balanced time shards
     * as the automatic path: the file-window grid may hold only a couple of windows even
     * when the range has enough blocks for many shards.
     */
    int32_t maxParas = requestedParas > 0 ? requestedParas : qwGetParaTaskLimit(mgmt);
    maxParas = TMIN(maxParas, qwGetParaTaskLimit(mgmt));
    int64_t wantParas =
        (durationPlan.totalBlocks + QW_DURATION_TIME_SPLIT_TARGET - 1) / QW_DURATION_TIME_SPLIT_TARGET;
    if (durationPlan.initialGroups < maxParas && wantParas > durationPlan.initialGroups &&
        qwDurationPlanCanTimeSplit(&durationPlan)) {
      if (wantParas > maxParas) wantParas = maxParas;
      autoParaCount = (int32_t)wantParas;
      durationSplitByTime = true;
      duration = false;
      ctx->paraDesc.durationDimension = false;
      plan->para.durationDimension = false;
      QW_TASK_DLOG("manual DURATION time split, blocks:%" PRId64 ", groups:%d, max:%d, paras:%d",
                   durationPlan.totalBlocks, durationPlan.initialGroups, maxParas, autoParaCount);
    }
  } else if (!external && duration && !isSuper && tableCount == 1 && !durationBlockPlan) {
    /*
     * A hinted DURATION on one ordinary table obeys the same block decision: without
     * enough work it stays on the single-task path.
     */
    QW_TASK_DLOG("DURATION hint has no parallel block plan, blocks:%" PRId64 ", groups:%d",
                 durationPlan.totalBlocks, durationPlan.initialGroups);
    qwFreeDurationPlan(&durationPlan);
    qReleaseParaTableListSnapshot(tableList);
    return ctx->paraDesc.force ? TSDB_CODE_QRY_TASK_STATUS_ERROR : TSDB_CODE_SUCCESS;
  }
  /*
   * A supertable hints its duration windows directly; the even split needs the windows
   * themselves (not the fid span) so every shard owns at least one of them.
   */
  SParaTimeRange fidRange = {.begin = TMAX(countRange.begin, scanRange.begin),
                             .endExclusive = TMIN(countRange.endExclusive, scanRange.endExclusive)};
  if (!external && duration && isSuper && durationPlan.fids == NULL &&
      fidRange.begin < fidRange.endExclusive) {
    SArray* fids = NULL;
    if (qwCollectFileSetFidsInRange(ctx, &fidRange, &fids) == TSDB_CODE_SUCCESS) {
      durationPlan.fids = fids;
    }
  }
  if (hasInterval && !scanBounded &&
      (fileExtent.firstFid < 0 || fileExtent.lastFid < fileExtent.firstFid)) {
    /*
     * An unbounded interval scan with no committed data extent has no finite range to align
     * the window cuts to.  Cutting the whole INT64 axis would overflow the window arithmetic;
     * keep the single-task path instead.
     */
    QW_TASK_DLOG("%s", "interval scan has no finite data extent, fall back to the single-task path");
    qwFreeDurationPlan(&durationPlan);
    taosArrayDestroy(fileRangeUnits);
    if (tableList != NULL) qReleaseParaTableListSnapshot(tableList);
    return ctx->paraDesc.force ? TSDB_CODE_QRY_TASK_STATUS_ERROR : TSDB_CODE_SUCCESS;
  }
  int64_t windowCount = hasInterval ? qwTumblingWindowCount(&countRange, &intervalSpec) : 0;
  if (hasInterval && windowCount <= 0) {
    QW_TASK_DLOG("interval range has no complete window, range:[%" PRId64 ",%" PRId64 "), fall back to single task",
                 countRange.begin, countRange.endExclusive);
    qwFreeDurationPlan(&durationPlan);
    taosArrayDestroy(fileRangeUnits);
    if (tableList != NULL) qReleaseParaTableListSnapshot(tableList);
    return ctx->paraDesc.force ? TSDB_CODE_QRY_TASK_STATUS_ERROR : TSDB_CODE_SUCCESS;
  }
  uint64_t span = shardBounded ? (uint64_t)shardRange.endExclusive - (uint64_t)shardRange.begin : 0;
  int64_t  fileSpan = duration ? fileLastFid - fileFirstFid + 1 : 0;
  uint64_t capacity = fileSet ? (uint64_t)fileRangeUnitCount : (duration ? (uint64_t)fileSpan : span);
  if (durationSplitByTime) {
    capacity = UINT64_MAX;
  } else if (durationBlockPlan) {
    // The block rule decides how many shards the table's work is worth; the requested
    // maximum only caps it.
    capacity = (uint64_t)durationGroupCount;
  } else if (duration && durationPlan.fids != NULL) {
    // A supertable splits its occupied duration windows evenly: one window per shard at
    // minimum, so the window count (not the fid span, which may contain empty windows) is
    // the capacity.
    capacity = (uint64_t)taosArrayGetSize(durationPlan.fids);
  }
  int64_t  maxParaByWindows = INT64_MAX;
  if (hasInterval && autoParaCount <= 0) {
    // TIME shards need a minimum number of complete windows: auto mode requires 500 per shard,
    // an explicit hint keeps the historical 100. A DURATION candidate chosen by the automatic
    // selector is sized by its duration units instead and skips this floor.
    int64_t windowFloor = ctx->paraDesc.serverSelectDimension ? 500 : 100;
    maxParaByWindows = windowCount / windowFloor;
    if (maxParaByWindows < 1) {
      QW_TASK_DLOG("interval has only %" PRId64 " windows, keep the single-task path", windowCount);
      qwFreeDurationPlan(&durationPlan);
      taosArrayDestroy(fileRangeUnits);
      if (tableList != NULL) qReleaseParaTableListSnapshot(tableList);
      return TSDB_CODE_SUCCESS;
    }
    if ((uint64_t)maxParaByWindows < capacity) capacity = (uint64_t)maxParaByWindows;
  }
  if (!alignedTime && requestedParas > taskCap) {
    QW_TASK_DLOG("time-range parallel request exceeds node cap, requested:%d, cap:%d", requestedParas, taskCap);
    requestedParas = taskCap;
  }
  if (!alignedTime && ctx->paraDesc.force && capacity < (uint64_t)requestedParas) {
    QW_TASK_ELOG("time-range parallel plan cannot satisfy input/capacity, range:[%" PRId64 ",%" PRId64
                 "), duration:%d, files:%" PRId64 ", requested:%d",
                 scanRange.begin, scanRange.endExclusive, duration ? 1 : 0, fileSpan, requestedParas);
    qwFreeDurationPlan(&durationPlan);
    taosArrayDestroy(fileRangeUnits);
    if (tableList != NULL) qReleaseParaTableListSnapshot(tableList);
    return TSDB_CODE_QRY_TASK_STATUS_ERROR;
  }
  int32_t paraCount;
  if (alignedTime) {
    /*
     * Keep the planner's fixed shard count. The node's worker pool bounds how many of these
     * shard tasks execute concurrently, but reducing the count here would change the window
     * boundaries this producer must share with every other vgroup and the other join side.
     */
    paraCount = requestedParas;
  } else {
    paraCount = TMIN(requestedParas, taskCap);
    if (autoParaCount > 0) {
      // Automatic selection already sized the shards from the available work units; a request
      // lowered for a wide grouped key still caps it, because every shard repeats that table.
      paraCount = TMIN(autoParaCount, taskCap);
      paraCount = TMIN(paraCount, requestedParas);
    }
    if (capacity < (uint64_t)paraCount) paraCount = (int32_t)capacity;
  }
  if (paraCount <= 1) {
    qwFreeDurationPlan(&durationPlan);
    taosArrayDestroy(fileRangeUnits);
    if (tableList != NULL) qReleaseParaTableListSnapshot(tableList);
    return TSDB_CODE_SUCCESS;
  }

  int32_t granted = 0;
  code = qwReserveParaAdmission(mgmt, plan->id.queryId, paraCount, ctx->paraDesc.force, &granted);
  if (code != TSDB_CODE_SUCCESS) {
    qwFreeDurationPlan(&durationPlan);
    taosArrayDestroy(fileRangeUnits);
    if (tableList != NULL) qReleaseParaTableListSnapshot(tableList);
    return code;
  }
  if (!alignedTime && granted <= 1) {
    qwReleaseParaLeases(mgmt, plan->id.queryId, granted);
    qwFreeDurationPlan(&durationPlan);
    taosArrayDestroy(fileRangeUnits);
    if (tableList != NULL) qReleaseParaTableListSnapshot(tableList);
    return TSDB_CODE_SUCCESS;
  }
  if (!alignedTime) {
    paraCount = granted;
  } else if (granted < paraCount) {
    QW_TASK_DLOG("aligned time stage keeps fixed shard count:%d, local admission budget:%d", paraCount, granted);
  }
  ctx->admissionQueryId = plan->id.queryId;
  ctx->admissionLeases = granted;

  SArray* inputs = NULL;
  SArray* clones = NULL;
  SArray* extWinRuns = NULL;
  SParaTimeRange coveredRange = shardRange;
  clones = taosArrayInit(paraCount, POINTER_BYTES);
  if (clones == NULL) {
    code = terrno;
    goto _return;
  }
  if (ctx->paraDesc.localMergeScope == LOCAL_MERGE_TASK_PARAS && ctx->paraDesc.localMergeFunctionId > 0) {
    code = qCreateTaskParaLocalMerge(plan->id.queryId, cId, ctx->paraDesc.localMergeFunctionId, paraCount,
                                     &ctx->localMergeHeader);
    if (code != TSDB_CODE_SUCCESS) goto _return;
  }
  if (extWinShards) {
    /* One execution shard per contiguous run of window rows; its read range spans the run. */
    code = qwBuildExtWinShards(ctx->pExtWinWindows, ctx->extWinWindowNum, paraCount, &inputs, &extWinRuns);
  } else if (fileSet) {
    code = qwBuildFileUnitShards(&scanRange, fileRangeUnits, paraCount, &inputs, &coveredRange);
  } else if (durationSplitByTime) {
    code = qwBuildDurationTimeShards(&scanRange, &durationPlan, paraCount, &inputs, &coveredRange);
  } else if (durationBlockPlan) {
    code = qwBuildDurationBlockShards(&scanRange, ctx->paraDesc.fileDurationMs, precision, &durationPlan,
                                      paraCount, &inputs, &coveredRange);
  } else if (duration && durationPlan.fids != NULL) {
    code = qwBuildFileSetFidShards(&scanRange, ctx->paraDesc.fileDurationMs, precision, durationPlan.fids,
                                   paraCount, &inputs, &coveredRange);
  } else if (duration) {
    code = qwBuildFileSetShards(&scanRange, ctx->paraDesc.fileDurationMs, precision, fileFirstFid, fileLastFid,
                                paraCount, &inputs, &coveredRange);
  } else if (hasInterval) {
    int64_t lastEnd = scanBounded ? countRange.endExclusive : scanRange.endExclusive;
    code = qwBuildWindowAlignedShards(&countRange, scanRange.begin, lastEnd, &intervalSpec, paraCount, &inputs);
    coveredRange = countRange;
    if (code == TSDB_CODE_SUCCESS) {
      if (scanRange.begin < coveredRange.begin) coveredRange.begin = scanRange.begin;
      if (!scanBounded && scanRange.endExclusive > coveredRange.endExclusive) {
        coveredRange.endExclusive = scanRange.endExclusive;
      }
    }
  } else if (alignedTime) {
    code = qwBuildAlignedTimeWindowShards(&scanRange, ctx->paraDesc.fileDurationMs, precision, paraCount,
                                          ctx->paraDesc.alignedTimeDomainValid, ctx->paraDesc.alignedTimeLo,
                                          ctx->paraDesc.alignedTimeHi, &inputs);
  } else {
    code = qwBuildTimeRangeShards(&shardRange, paraCount, &inputs);
  }
  if (code != TSDB_CODE_SUCCESS) goto _return;
  /*
   * An aligned/file-window split can build fewer shards than requested: windows that fall
   * outside the clamped scan range are empty and dropped, so a narrow predicate inside one
   * file window leaves exactly one. The rest of this function indexes the shard list, so it
   * must run over the shards that exist, not the count that was requested.
   */
  int32_t builtShards = inputs == NULL ? 0 : (int32_t)taosArrayGetSize(inputs);
  if (builtShards <= 0) {
    QW_TASK_ELOG("time-range split built no execution shard, requested:%d, range:[%" PRId64 ",%" PRId64 ")",
                 paraCount, scanRange.begin, scanRange.endExclusive);
    code = TSDB_CODE_QRY_INVALID_INPUT;
    goto _return;
  }
  if (alignedTime && builtShards != paraCount) {
    QW_TASK_ELOG("aligned time split cannot build the fixed shard count, requested:%d, built:%d, range:[%" PRId64
                 ",%" PRId64 ")",
                 paraCount, builtShards, scanRange.begin, scanRange.endExclusive);
    code = TSDB_CODE_QRY_INVALID_INPUT;
    goto _return;
  }
  if (builtShards < paraCount) {
    QW_TASK_DLOG("time-range split built %d of %d requested shards", builtShards, paraCount);
    if (ctx->localMergeHeader != NULL) {
      /* The local merge was registered for the requested consumer count; fewer producers would
       * leave consumers waiting for rows nobody produces. Keep the single-task path instead. */
      qwReleaseParaLeases(mgmt, ctx->admissionQueryId, ctx->admissionLeases);
      ctx->admissionQueryId = 0;
      ctx->admissionLeases = 0;
      code = TSDB_CODE_SUCCESS;
      goto _return;
    }
    /* Give the surplus admission leases back; the shards that were built keep their own. */
    qwReleaseParaLeases(mgmt, ctx->admissionQueryId, paraCount - builtShards);
    ctx->admissionLeases = builtShards;
    paraCount = builtShards;
  }
  for (int32_t i = 0; i < paraCount; ++i) {
    SSubplan* clone = NULL;
    code = nodesCloneNode((SNode*)plan, (SNode**)&clone);
    if (code != TSDB_CODE_SUCCESS || clone == NULL || taosArrayPush(clones, &clone) == NULL) {
      if (code == TSDB_CODE_SUCCESS) code = terrno;
      nodesDestroyNode((SNode*)clone);
      goto _return;
    }
    /*
     * Preprocess may have switched the planner's structural candidate (a single
     * input turns a TABLE candidate into DURATION; an auto stage may turn a
     * TIME candidate into DURATION).  The executor's plan must carry the final
     * dimension so EXPLAIN reports the shards that actually run.
     */
    clone->para.inputType = ctx->paraDesc.inputType;
    clone->para.durationDimension = ctx->paraDesc.durationDimension;
    clone->para.fileSetDimension = ctx->paraDesc.fileSetDimension;
    clone->para.fileDurationMs = ctx->paraDesc.fileDurationMs;
    if (extWinRuns != NULL) {
      SQWExtWinRun* pRun = taosArrayGet(extWinRuns, i);
      if (NULL == pRun) {
        code = TSDB_CODE_QRY_TASK_CTX_NOT_EXIST;
        goto _return;
      }
      /* The shard applies only its own window rows, not the whole subquery result. */
      qwStampExtWinRun(clone, pRun, ctx);
    }
  }

  /* The single-producer task created before admission has done its job: it supplied the scan range
   * and the table-list snapshot. The sink is separate from it and was built from the plan node, so
   * it outlives this task and the paras replace it as producers. */
  qDestroyTask(*ppTask);
  *ppTask = NULL;
  for (int32_t i = 0; i < paraCount; ++i) {
    SQueryParaReq* input = taosArrayGet(inputs, i);
    SSubplan* clone = *(SSubplan**)taosArrayGet(clones, i);
    SReadHandle readHandle = *(SReadHandle*)qwMsg->node;
    if (external) {
      qwSetFederatedScanRange(clone->pNode, &input->range.range.timeRange);
    } else {
      code = qApplyParaTimeRangeToReadHandle(&readHandle, &input->range.range.timeRange);
      if (TSDB_CODE_SUCCESS != code) {
        *(SSubplan**)taosArrayGet(clones, i) = NULL;
        nodesDestroyNode((SNode*)clone);
        goto _return;
      }
    }
    SLocalMergeMemberIdentity member = ctx->nodeLocalMergeProducer
                                           ? ctx->nodeLocalMergeMember
                                           : (SLocalMergeMemberIdentity){.isTaskPara = true, .paraId = input->paraId};
    SExecTaskPara para = {.paraId = input->paraId, .inputShardId = input->inputShardId, .paraGeneration = 1,
                          .inputRange = input->range, .createDataSink = false,
                          .localMergeHeader = ctx->nodeLocalMergeHeader != NULL ? ctx->nodeLocalMergeHeader : ctx->localMergeHeader,
                          .localMergeProducer = ctx->nodeLocalMergeProducer || ctx->localMergeHeader != NULL,
                          .localMergeMember = member};
    if (!external) {
      code = qCreateParaScanTableListSlice(tableList, scanNodeId, &fullTableRange, (void**)&para.pScanSlices);
      if (code != TSDB_CODE_SUCCESS) {
        *(SSubplan**)taosArrayGet(clones, i) = NULL;
        nodesDestroyNode((SNode*)clone);
        goto _return;
      }
    }
    qTaskInfo_t task = NULL;
    /*
     * Window-run shards fetch the subquery's window list themselves (each applies only its own
     * rows), so every shard's task needs its own copy of the subquery endpoints: task creation
     * takes ownership of the array.
     */
    SArray* subEnds = extWinShards ? qwCloneSubEndPoints(ctx->paraSubEndPoints) : NULL;
    if (!ctx->blockTransfer) {
      taosEnableMemPoolUsage(ctx->memPoolSession);
    }
    /* The sink already exists and outlives the pre-admission task, so no para builds another. */
    code = qCreateExecTaskWithParam(&readHandle, mgmt->nodeId, tId, clone, &para, &task, NULL,
                                    qwMsg->msgInfo.compressMsg, sql, OPTR_EXEC_MODEL_BATCH,
                                    subEnds != NULL ? &subEnds : qwMsg->subEndPoints, ctx->explain);
    if (!ctx->blockTransfer) {
      taosDisableMemPoolUsage();
    }
    if (code != TSDB_CODE_SUCCESS || task == NULL) {
      if (task != NULL) qDestroyTask(task);
      if (task == NULL) qDestroyParaScanTableListSlices(para.pScanSlices);
      taosArrayDestroy(subEnds);
      *(SSubplan**)taosArrayGet(clones, i) = NULL;
      goto _return;
    }
    *(SSubplan**)taosArrayGet(clones, i) = NULL;
    if (i == 0) {
      *ppTask = task;
      code = qwInitCompatParaCtx(QW_FPARAMS(), ctx, task, false);
      if (code == TSDB_CODE_SUCCESS) {
        SQWParaCtx** first = taosHashGet(ctx->pParas, &input->paraId, sizeof(input->paraId));
        if (first == NULL || *first == NULL) code = TSDB_CODE_QRY_TASK_CTX_NOT_EXIST;
        else {
          (*first)->inputShard = *input;
          (*first)->phase = QW_PARA_NEW;
          (*first)->queryInQueue = false;
        }
      }
    } else {
      code = qwAddParaCtx(QW_FPARAMS(), ctx, input, task);
    }
    if (code != TSDB_CODE_SUCCESS) {
      if (i > 0) qDestroyTask(task);
      goto _return;
    }
  }
  code = dsPrepareProducers(*pSink, paraCount);
  if (code != TSDB_CODE_SUCCESS) goto _return;
  for (int32_t i = 0; i < paraCount; ++i) {
    SQueryParaReq* input = taosArrayGet(inputs, i);
    SQWParaCtx** para = taosHashGet(ctx->pParas, &input->paraId, sizeof(input->paraId));
    if (para == NULL || *para == NULL ||
        (code = dsRegisterProducer(*pSink, input->paraId, (DataSinkProducerHandle*)&(*para)->producer)) != TSDB_CODE_SUCCESS) {
      if (code == TSDB_CODE_SUCCESS) code = TSDB_CODE_QRY_TASK_CTX_NOT_EXIST;
      goto _return;
    }
  }
  ctx->activeParaId = 0;
  ctx->activation = QW_TASK_ACTIVATING;
  code = qwInitParaResponseState(ctx, paraCount);
  if (code == TSDB_CODE_SUCCESS) *pCreated = true;

_return:
  if (clones != NULL) {
    for (int32_t i = 0; i < (int32_t)taosArrayGetSize(clones); ++i) {
      SSubplan* clone = *(SSubplan**)taosArrayGet(clones, i);
      nodesDestroyNode((SNode*)clone);
    }
  }
  taosArrayDestroy(clones);
  taosArrayDestroy(inputs);
  taosArrayDestroy(extWinRuns);
  qwFreeDurationPlan(&durationPlan);
  taosArrayDestroy(fileRangeUnits);
  if (TSDB_CODE_SUCCESS == code && *pCreated) {
    ctx->pParaTableList = tableList;
    ctx->paraScanNodeId = scanNodeId;
    ctx->paraTimeRange = coveredRange;
    tableList = NULL;
  }
  if (NULL != tableList) {
    qReleaseParaTableListSnapshot(tableList);
  }
  if (code != TSDB_CODE_SUCCESS) {
    bool primaryRegistered = ctx->pParas != NULL;
    qwDestroyPreparedParas(ctx);
    if (!primaryRegistered && *ppTask != NULL) qDestroyTask(*ppTask);
    *ppTask = NULL;
    if (*pSink != NULL) {
      dsDestroyDataSinker(*pSink);
      *pSink = NULL;
    }
    qwReleaseParaLeases(mgmt, ctx->admissionQueryId, ctx->admissionLeases);
    ctx->admissionQueryId = 0;
    ctx->admissionLeases = 0;
  }
  return code;
}

/*
 * Server-side BLOCK fallback for the automatic selector: count the vnode's blocks in the scan
 * range and, when there are enough of them, switch the candidate descriptor to a block-hash
 * split sized at one shard per 16 blocks.  The original candidate is restored when no split is
 * created so the caller can keep the serial plan.
 */
static int32_t qwTryAutoBlockRangeExecutors(QW_FPARAMS_DEF, SQWMsg* qwMsg, SQWTaskCtx* ctx, SSubplan* plan,
                                            qTaskInfo_t* ppTask, DataSinkHandle* pSink, char* sql,
                                            const SParaTimeRange* pCountRange, int32_t maxParas,
                                            bool* pCreated) {
  if (pCreated == NULL) return TSDB_CODE_INVALID_PARA;
  *pCreated = false;
  if (ctx == NULL || plan == NULL || ppTask == NULL || pSink == NULL || pCountRange == NULL || maxParas <= 1) {
    return TSDB_CODE_SUCCESS;
  }
  int64_t blocks = 0;
  int32_t blockCode = TSDB_CODE_INVALID_PARA;
  if (ctx->paraReadHandle.vnode != NULL &&
      ctx->paraReadHandle.api.tsdReader.countBlocksInRange != NULL &&
      pCountRange->begin < pCountRange->endExclusive) {
    blockCode = ctx->paraReadHandle.api.tsdReader.countBlocksInRange(
        ctx->paraReadHandle.vnode, pCountRange->begin, pCountRange->endExclusive, &blocks);
  }
  if (blockCode != TSDB_CODE_SUCCESS || blocks <= 16) {
    return TSDB_CODE_SUCCESS;
  }
  int32_t blockParas = (int32_t)(blocks / 16);
  if (blockParas < 2) {
    return TSDB_CODE_SUCCESS;
  }
  blockParas = TMIN(blockParas, maxParas);
  if (blockParas < 2) {
    return TSDB_CODE_SUCCESS;
  }
  EParaExecInput savedType = ctx->paraDesc.inputType;
  EParaExecMethod savedMethod = ctx->paraDesc.inputMethod;
  bool           savedDuration = ctx->paraDesc.durationDimension;
  bool           savedFileSet = ctx->paraDesc.fileSetDimension;
  int32_t        savedMax = ctx->paraDesc.maxParaCount;
  EParaExecInput savedPlanType = plan->para.inputType;
  EParaExecMethod savedPlanMethod = plan->para.inputMethod;
  bool           savedPlanDuration = plan->para.durationDimension;
  bool           savedPlanFileSet = plan->para.fileSetDimension;
  int32_t        savedPlanMax = plan->para.maxParaCount;

  ctx->paraDesc.inputType = PARA_EXEC_BLOCK_RANGE;
  ctx->paraDesc.inputMethod = PARA_METHOD_RANGE;
  ctx->paraDesc.durationDimension = false;
  ctx->paraDesc.fileSetDimension = false;
  ctx->paraDesc.maxParaCount = blockParas;
  plan->para.inputType = PARA_EXEC_BLOCK_RANGE;
  plan->para.inputMethod = PARA_METHOD_RANGE;
  plan->para.durationDimension = false;
  plan->para.fileSetDimension = false;
  plan->para.maxParaCount = blockParas;

  bool    blockCreated = false;
  int32_t createCode = qwCreateBlockRangeParaExecutors(QW_FPARAMS(), qwMsg, ctx, plan, ppTask, pSink, sql,
                                                       &blockCreated);
  *pCreated = blockCreated;
  if (createCode == TSDB_CODE_SUCCESS && blockCreated) {
    QW_TASK_DLOG("auto dimension BLOCK, blocks:%" PRId64 ", max:%d, paras:%d", blocks, maxParas, blockParas);
    return TSDB_CODE_SUCCESS;
  }
  ctx->paraDesc.inputType = savedType;
  ctx->paraDesc.inputMethod = savedMethod;
  ctx->paraDesc.durationDimension = savedDuration;
  ctx->paraDesc.fileSetDimension = savedFileSet;
  ctx->paraDesc.maxParaCount = savedMax;
  plan->para.inputType = savedPlanType;
  plan->para.inputMethod = savedPlanMethod;
  plan->para.durationDimension = savedPlanDuration;
  plan->para.fileSetDimension = savedPlanFileSet;
  plan->para.maxParaCount = savedPlanMax;
  return createCode;
}

/*
 * BLOCK_RANGE partitions whole data blocks by a hash of the block identifier (table uid plus the
 * block's first timestamp).  Each shard owns one closed hash interval and the scan operator drops
 * blocks outside it, so the shards' block sets are disjoint and, for a fixed read snapshot, cover
 * every block exactly once.  The producer still carries the full table-list snapshot: only the
 * block hash interval differs per shard.
 */
static int32_t qwCreateBlockRangeParaExecutors(QW_FPARAMS_DEF, SQWMsg* qwMsg, SQWTaskCtx* ctx, SSubplan* plan,
                                               qTaskInfo_t* ppTask, DataSinkHandle* pSink, char* sql,
                                               bool* pCreated) {
  if (ctx == NULL || plan == NULL || ppTask == NULL || *ppTask == NULL || pSink == NULL || *pSink == NULL ||
      pCreated == NULL || qwMsg == NULL || qwMsg->node == NULL) return TSDB_CODE_INVALID_PARA;
  *pCreated = false;
  if (TASK_TYPE_HQUERY == ctx->taskType) {
    QW_TASK_DLOG("%s", "high-priority query keeps the single-task plan");
    return TSDB_CODE_SUCCESS;
  }
  if ((!ctx->paraOutputShardsCapable && ctx->paraDesc.outputMode != OUTPUT_SHARD_NONE) || !ctx->paraDesc.enabled ||
      ctx->paraDesc.inputType != PARA_EXEC_BLOCK_RANGE) {
    return TSDB_CODE_SUCCESS;
  }
  int32_t requestedParas = ctx->paraDesc.maxParaCount;
  if (requestedParas <= 0) {
    requestedParas = qwGetParaTaskLimit(mgmt);
  }
  if (requestedParas <= 1) {
    return TSDB_CODE_SUCCESS;
  }

  qwRefreshParaReadHandle(ctx, qwMsg);
  void*   tableList = NULL;
  int64_t scanNodeId = 0;
  int32_t code = qCreateParaTableListSnapshot(*ppTask, &scanNodeId, (void**)&tableList);
  if (code != TSDB_CODE_SUCCESS) {
    if (ctx->paraDesc.force) {
      QW_TASK_ELOG("forced block-range execution has no immutable scan snapshot, code:%s", tstrerror(code));
      return code;
    }
    QW_TASK_DLOG("block-range execution has no immutable scan snapshot, code:%s", tstrerror(code));
    return TSDB_CODE_SUCCESS;
  }
  code = qwAcquirePreprocessSnapshot(mgmt, ctx, tableList);
  if (code != TSDB_CODE_SUCCESS) {
    qReleaseParaTableListSnapshot(tableList);
    return code;
  }
  code = qwValidatePreprocessSnapshotForTableList(mgmt, ctx, tableList);
  if (code != TSDB_CODE_SUCCESS) {
    qReleaseParaTableListSnapshot(tableList);
    return code;
  }
  int32_t tableCount = 0;
  code = qGetParaTableListCount(tableList, &tableCount);
  if (code != TSDB_CODE_SUCCESS || tableCount <= 0) {
    qReleaseParaTableListSnapshot(tableList);
    if (code != TSDB_CODE_SUCCESS) return code;
    return ctx->paraDesc.force ? TSDB_CODE_QRY_TASK_STATUS_ERROR : TSDB_CODE_SUCCESS;
  }

  int32_t paraCount = TMIN(requestedParas, qwGetParaTaskLimit(mgmt));
  if (paraCount <= 1) {
    qReleaseParaTableListSnapshot(tableList);
    return TSDB_CODE_SUCCESS;
  }
  int32_t granted = 0;
  int64_t queryId = plan->id.queryId;
  code = qwReserveParaAdmission(mgmt, queryId, paraCount, ctx->paraDesc.force, &granted);
  if (code != TSDB_CODE_SUCCESS) {
    qReleaseParaTableListSnapshot(tableList);
    return code;
  }
  if (granted <= 1) {
    qwReleaseParaLeases(mgmt, queryId, granted);
    qReleaseParaTableListSnapshot(tableList);
    return TSDB_CODE_SUCCESS;
  }
  paraCount = granted;
  ctx->admissionQueryId = queryId;
  ctx->admissionLeases = granted;

  SArray* inputs = NULL;
  code = qwBuildBlockHashShards(paraCount, ctx->snapshot.tableListVersion, &inputs);
  if (code != TSDB_CODE_SUCCESS) {
    qReleaseParaTableListSnapshot(tableList);
    return code;
  }
  SArray* clones = taosArrayInit(paraCount, POINTER_BYTES);
  if (clones == NULL) {
    code = terrno;
    taosArrayDestroy(inputs);
    qReleaseParaTableListSnapshot(tableList);
    return code;
  }
  if (ctx->paraDesc.localMergeScope == LOCAL_MERGE_TASK_PARAS && ctx->paraDesc.localMergeFunctionId > 0) {
    code = qCreateTaskParaLocalMerge(queryId, cId, ctx->paraDesc.localMergeFunctionId, paraCount,
                                     &ctx->localMergeHeader);
    if (code != TSDB_CODE_SUCCESS) {
      taosArrayDestroy(clones);
      taosArrayDestroy(inputs);
      qReleaseParaTableListSnapshot(tableList);
      return code;
    }
  }
  for (int32_t i = 0; i < paraCount; ++i) {
    SSubplan* clone = NULL;
    code = nodesCloneNode((SNode*)plan, (SNode**)&clone);
    if (code != TSDB_CODE_SUCCESS || clone == NULL || taosArrayPush(clones, &clone) == NULL) {
      if (code == TSDB_CODE_SUCCESS) code = terrno;
      nodesDestroyNode((SNode*)clone);
      goto _return;
    }
  }

  qDestroyTask(*ppTask);
  *ppTask = NULL;
  SParaRange fullTableRange = {.type = PARA_EXEC_TABLE};
  fullTableRange.tableListVersion = ctx->snapshot.tableListVersion;
  fullTableRange.range.ordinal.end = tableCount;
  for (int32_t i = 0; i < paraCount; ++i) {
    SQueryParaReq* input = taosArrayGet(inputs, i);
    SSubplan*      clone = *(SSubplan**)taosArrayGet(clones, i);
    SReadHandle    readHandle = *(SReadHandle*)qwMsg->node;
    SLocalMergeMemberIdentity member = ctx->nodeLocalMergeProducer
                                           ? ctx->nodeLocalMergeMember
                                           : (SLocalMergeMemberIdentity){.isTaskPara = true, .paraId = input->paraId};
    SExecTaskPara para = {.paraId = input->paraId,
                          .inputShardId = input->inputShardId,
                          .paraGeneration = 1,
                          .inputRange = input->range,
                          .createDataSink = false,
                          .localMergeHeader = ctx->nodeLocalMergeHeader != NULL ? ctx->nodeLocalMergeHeader
                                                                                : ctx->localMergeHeader,
                          .localMergeProducer = ctx->nodeLocalMergeProducer || ctx->localMergeHeader != NULL,
                          .localMergeMember = member};
    code = qCreateParaScanTableListSlice(tableList, scanNodeId, &fullTableRange, (void**)&para.pScanSlices);
    if (code != TSDB_CODE_SUCCESS) {
      *(SSubplan**)taosArrayGet(clones, i) = NULL;
      nodesDestroyNode((SNode*)clone);
      goto _return;
    }
    qTaskInfo_t task = NULL;
    if (!ctx->blockTransfer) {
      taosEnableMemPoolUsage(ctx->memPoolSession);
    }
    code = qCreateExecTaskWithParam(&readHandle, mgmt->nodeId, tId, clone, &para, &task, NULL,
                                    qwMsg->msgInfo.compressMsg, sql, OPTR_EXEC_MODEL_BATCH,
                                    qwMsg->subEndPoints, ctx->explain);
    if (!ctx->blockTransfer) {
      taosDisableMemPoolUsage();
    }
    if (code != TSDB_CODE_SUCCESS || task == NULL) {
      if (task != NULL) qDestroyTask(task);
      if (task == NULL) qDestroyParaScanTableListSlices(para.pScanSlices);
      *(SSubplan**)taosArrayGet(clones, i) = NULL;
      goto _return;
    }
    *(SSubplan**)taosArrayGet(clones, i) = NULL;  // executor owns the clone
    if (i == 0) {
      *ppTask = task;
      code = qwInitCompatParaCtx(QW_FPARAMS(), ctx, task, false);
      if (TSDB_CODE_SUCCESS == code) {
        SQWParaCtx** first = taosHashGet(ctx->pParas, &input->paraId, sizeof(input->paraId));
        if (NULL == first || NULL == *first) {
          code = TSDB_CODE_QRY_TASK_CTX_NOT_EXIST;
        } else {
          (*first)->inputShard = *input;
          (*first)->phase = QW_PARA_NEW;
          (*first)->queryInQueue = false;
        }
      }
    } else {
      code = qwAddParaCtx(QW_FPARAMS(), ctx, input, task);
    }
    if (code != TSDB_CODE_SUCCESS) {
      if (i > 0) qDestroyTask(task);
      goto _return;
    }
  }
  code = dsPrepareProducers(*pSink, paraCount);
  if (code != TSDB_CODE_SUCCESS) goto _return;
  for (int32_t i = 0; i < paraCount; ++i) {
    SQueryParaReq* input = taosArrayGet(inputs, i);
    SQWParaCtx** para = taosHashGet(ctx->pParas, &input->paraId, sizeof(input->paraId));
    if (NULL == para || NULL == *para ||
        TSDB_CODE_SUCCESS != (code = dsRegisterProducer(*pSink, input->paraId,
                                                        (DataSinkProducerHandle*)&(*para)->producer))) {
      if (TSDB_CODE_SUCCESS == code) code = TSDB_CODE_QRY_TASK_CTX_NOT_EXIST;
      goto _return;
    }
  }
  ctx->activeParaId = 0;
  ctx->activation = QW_TASK_ACTIVATING;
  code = qwInitParaResponseState(ctx, paraCount);
  if (TSDB_CODE_SUCCESS == code) {
    *pCreated = true;
    QW_TASK_DLOG("block-range split blocks:%d tables:%d paras:%d", requestedParas, tableCount, paraCount);
  }

_return:
  if (NULL != clones) {
    for (int32_t i = 0; i < (int32_t)taosArrayGetSize(clones); ++i) {
      SSubplan* clone = *(SSubplan**)taosArrayGet(clones, i);
      nodesDestroyNode((SNode*)clone);
    }
  }
  taosArrayDestroy(clones);
  taosArrayDestroy(inputs);
  qReleaseParaTableListSnapshot(tableList);
  if (TSDB_CODE_SUCCESS != code) {
    bool primaryRegistered = NULL != ctx->pParas;
    qwDestroyPreparedParas(ctx);
    if (!primaryRegistered && NULL != *ppTask) {
      qDestroyTask(*ppTask);
    }
    *ppTask = NULL;
    if (NULL != *pSink) {
      dsDestroyDataSinker(*pSink);
      *pSink = NULL;
    }
    qwReleaseParaLeases(mgmt, ctx->admissionQueryId, ctx->admissionLeases);
    ctx->admissionQueryId = 0;
    ctx->admissionLeases = 0;
  }
  return code;
}

static int32_t qwCollectExchangeOutputShards(const SPhysiNode* pNode, SArray* pShards) {
  if (NULL == pNode || NULL == pShards) {
    return TSDB_CODE_INVALID_PARA;
  }

  if (QUERY_NODE_PHYSICAL_PLAN_EXCHANGE == nodeType(pNode)) {
    const SExchangePhysiNode* pExchange = (const SExchangePhysiNode*)pNode;
    SNode*                    pSourceNode = NULL;
    FOREACH(pSourceNode, pExchange->pSrcEndPoints) {
      const SDownstreamSourceNode* pSource = (const SDownstreamSourceNode*)pSourceNode;
      if (NULL == pSource || pSource->outputShardId < 0) {
        return TSDB_CODE_QRY_INVALID_INPUT;
      }

      bool exists = false;
      for (int32_t i = 0; i < taosArrayGetSize(pShards); ++i) {
        const int32_t* pShardId = taosArrayGet(pShards, i);
        if (NULL != pShardId && *pShardId == pSource->outputShardId) {
          exists = true;
          break;
        }
      }
      if (!exists && NULL == taosArrayPush(pShards, &pSource->outputShardId)) {
        return terrno;
      }
    }
  }

  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    int32_t code = qwCollectExchangeOutputShards((const SPhysiNode*)pChild, pShards);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static bool qwPhysiSubtreeHasExchange(const SPhysiNode* pNode) {
  if (NULL == pNode) {
    return false;
  }
  if (QUERY_NODE_PHYSICAL_PLAN_EXCHANGE == nodeType((const SNode*)pNode)) {
    return true;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (qwPhysiSubtreeHasExchange((const SPhysiNode*)pChild)) {
      return true;
    }
  }
  return false;
}

static bool qwPhysiNodeBlocksSubplanClone(const SPhysiNode* pNode) {
  if (NULL == pNode) {
    return false;
  }
  /*
   * A value-range sharded sort is not the final merge: every clone consumes exactly one complete
   * input shard (one value range), sorts it, and publishes it as the output shard with the same
   * id; the stage's ordered sink concatenates the ranges, so cloning sorts the ranges in
   * parallel without concatenating partial results.
   */
  if (QUERY_NODE_PHYSICAL_PLAN_SORT == nodeType((const SNode*)pNode) &&
      pNode->paraPlan.para.shardOrderedOutput && pNode->paraPlan.para.selfOutputValid &&
      pNode->paraPlan.para.selfOutputMode == OUTPUT_SHARD_KEEP_INPUT) {
    return false;
  }
  /*
   * A value-range interval merge consumes one complete time range per clone: the partial window
   * producers route every partial row to the shard owning its window start, so each clone sorts
   * and merges only its own range and publishes it as one KEEP shard. The ordered sink
   * concatenates the ranges, restoring the globally ordered window output.
   */
  if (QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_INTERVAL == nodeType((const SNode*)pNode) &&
      pNode->paraPlan.para.enabled && PARA_EXEC_EXCHANGE == pNode->paraPlan.para.inputType &&
      pNode->paraPlan.para.outputMode == OUTPUT_SHARD_KEEP_INPUT &&
      pNode->paraPlan.para.selfOutputValid &&
      pNode->paraPlan.para.selfOutputMode == OUTPUT_SHARD_KEEP_INPUT) {
    return false;
  }
  /*
   * A partial sort over exchange shards sorts each input shard on its own and publishes its
   * result as an independent shard; the final merging sort above consumes all of them. A clone
   * therefore owns one complete input shard and does not concatenate partial results.
   */
  if (QUERY_NODE_PHYSICAL_PLAN_SORT == nodeType((const SNode*)pNode) &&
      pNode->paraPlan.para.enabled && pNode->paraPlan.para.selfOutputValid &&
      pNode->paraPlan.para.selfOutputMode == OUTPUT_SHARD_KEEP_INPUT &&
      PARA_EXEC_EXCHANGE == pNode->paraPlan.para.inputType) {
    return false;
  }
  switch (nodeType((const SNode*)pNode)) {
    case QUERY_NODE_PHYSICAL_PLAN_SORT:
    case QUERY_NODE_PHYSICAL_PLAN_GROUP_SORT:
    case QUERY_NODE_PHYSICAL_PLAN_HASH_INTERVAL:
      /*
       * A partial interval window configured as an exchange consumer is row-shard local: every
       * clone computes the partial windows of its own input shard and publishes them as its own
       * output shard, then the merge-aligned consumer combines boundary windows.
       */
      if (pNode->paraPlan.para.enabled && pNode->paraPlan.para.selfOutputValid &&
          OUTPUT_SHARD_KEEP_INPUT == pNode->paraPlan.para.selfOutputMode &&
          PARA_EXEC_EXCHANGE == pNode->paraPlan.para.inputType) {
        break;
      }
      return qwPhysiSubtreeHasExchange(pNode);
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_INTERVAL:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_INTERVAL:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_SESSION:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_STATE:
      // Cloning the whole subplan would run this operator once per input shard and concatenate
      // the partial results. The final merge/order operator must stay single.
      return qwPhysiSubtreeHasExchange(pNode);
    case QUERY_NODE_PHYSICAL_PLAN_PARTITION:
      // Partitioning is row-wise: value-stable group ids make a clone per input shard produce
      // complete groups for its own shards, so it must not block subplan cloning.
      break;
    default:
      break;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (qwPhysiNodeBlocksSubplanClone((const SPhysiNode*)pChild)) {
      return true;
    }
  }
  return false;
}

static int32_t qwGetExchangeParaCount(const SSubplan* pPlan, int32_t* pParaCount) {
  if (NULL == pPlan || NULL == pPlan->pNode || NULL == pParaCount) {
    return TSDB_CODE_INVALID_PARA;
  }

  int32_t code = TSDB_CODE_SUCCESS;
  SArray* pShards = taosArrayInit(8, sizeof(int32_t));
  if (NULL == pShards) {
    return terrno;
  }

  code = qwCollectExchangeOutputShards(pPlan->pNode, pShards);
  if (TSDB_CODE_SUCCESS == code) {
    int32_t shardCount = taosArrayGetSize(pShards);
    int32_t maxShardId = -1;
    for (int32_t i = 0; i < shardCount; ++i) {
      const int32_t* pShardId = taosArrayGet(pShards, i);
      if (NULL == pShardId) {
        code = TSDB_CODE_QRY_INVALID_INPUT;
        break;
      }
      maxShardId = TMAX(maxShardId, *pShardId);
    }
    if (TSDB_CODE_SUCCESS == code && shardCount != maxShardId + 1) {
      qError("exchange output shards are not contiguous, count:%d, maxShardId:%d", shardCount, maxShardId);
      code = TSDB_CODE_QRY_INVALID_INPUT;
    }
    if (TSDB_CODE_SUCCESS == code) {
      *pParaCount = shardCount;
    }
  }

  taosArrayDestroy(pShards);
  return code;
}

/*
 * Arm the consumer-range filter on the exchanges of one consumer clone.
 *
 * A fragment cloned once per published input shard can contain exchanges that were synthesized
 * from a merge channel: they carry no producer contract, yet their producer is still a scan that
 * publishes one KEEP shard per execution window. Without the contract they applied no shard
 * filter, so every clone read every shard and the clones shared one block stream per shard --
 * with block handoff each block reached only one of them, and each join paired whatever partial
 * streams it happened to get. The clone's input range is already its published-shard slice; this
 * arms the same filter a contract exchange applies.
 */
static void qwArmShardFilterForClone(SPhysiNode* pNode) {
  if (NULL == pNode) {
    return;
  }
  if (QUERY_NODE_PHYSICAL_PLAN_EXCHANGE == nodeType((SNode*)pNode)) {
    SExchangePhysiNode* pExchange = (SExchangePhysiNode*)pNode;
    if (!pExchange->node.dynamicOp && !pExchange->broadcastSources &&
        !pExchange->paraContract.para.enabled) {
      pExchange->filterSourcesByShard = true;
    }
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    qwArmShardFilterForClone((SPhysiNode*)pChild);
  }
}

static int32_t qwCreateExchangeParaExecutors(QW_FPARAMS_DEF, SQWMsg* qwMsg, SQWTaskCtx* ctx, SSubplan* plan,
                                              qTaskInfo_t* ppTask, DataSinkHandle* pSink, char* sql, bool* pCreated) {
  if (NULL == ctx || NULL == plan || NULL == ppTask || NULL == pSink || NULL == pCreated || NULL == qwMsg ||
      NULL == qwMsg->node || NULL != *ppTask || NULL != *pSink) {
    return TSDB_CODE_INVALID_PARA;
  }
  *pCreated = false;
  if (TASK_TYPE_HQUERY == ctx->taskType) {
    QW_TASK_DLOG("%s", "high-priority query keeps the single-task plan");
    return TSDB_CODE_SUCCESS;
  }
  /*
   * The publication decision belongs to the operator, not to the subplan summary. The summary
   * can reach execution with its output mode cleared (the root finalise keeps the operator's own
   * descriptor, and the execution message is rebuilt from the plan independently of the
   * preprocess message), while the enabled operator itself still carries the mode the stage
   * decided. Reading the operator first keeps a grouped aggregate's exchange consumer
   * cloneable instead of silently collapsing it to the single-task path.
   */
  const SParaExecDesc* pStagePara = &ctx->paraDesc;
  if (NULL != plan->pNode && plan->pNode->paraPlan.para.enabled) {
    pStagePara = &plan->pNode->paraPlan.para;
  }
  QW_TASK_DLOG(
      "exchange parallel eligibility, outputShardsCapable:%d, enabled:%d, inputType:%d, inputMethod:%d, "
      "outputMode:%d, maxParaCount:%d",
      ctx->paraOutputShardsCapable, ctx->paraDesc.enabled, ctx->paraDesc.inputType, ctx->paraDesc.inputMethod,
      pStagePara->outputMode, ctx->paraDesc.maxParaCount);
  bool publishOwnShards = pStagePara->selfOutputValid ? pStagePara->selfOutputMode != OUTPUT_SHARD_NONE
                                                      : pStagePara->outputMode != OUTPUT_SHARD_NONE;
  if (!ctx->paraOutputShardsCapable || !ctx->paraDesc.enabled || !publishOwnShards ||
      pStagePara->inputType != PARA_EXEC_EXCHANGE || pStagePara->inputMethod != PARA_METHOD_HASH) {
    return TSDB_CODE_SUCCESS;
  }
  /*
   * A stage whose root only shards its input (a partition-keyed row-wise operator publishing its
   * own hash shards) is cloneable: every clone partitions one input shard and the value-stable
   * group ids route each key to the same output shard. Other blocking operators above an exchange
   * must stay single so their partial results are not concatenated.
   */
  bool rootShardingStage = NULL != plan->pNode &&
                           QUERY_NODE_PHYSICAL_PLAN_PARTITION == nodeType((SNode*)plan->pNode) &&
                           pStagePara->selfOutputValid &&
                           pStagePara->selfOutputMode == OUTPUT_SHARD_HASH_GROUP;
  if (qwPhysiNodeBlocksSubplanClone(plan->pNode) && !rootShardingStage) {
    QW_TASK_DLOG("%s", "exchange consumer stays single: a blocking operator is above the exchange");
    return TSDB_CODE_SUCCESS;
  }
  int32_t exchangeParaCount = 0;
  int32_t code = qwGetExchangeParaCount(plan, &exchangeParaCount);
  if (TSDB_CODE_SUCCESS != code) {
    QW_TASK_ELOG("failed to collect exchange output shards, code:%s", tstrerror(code));
    return code;
  }
  QW_TASK_DLOG("exchange output shard count:%d", exchangeParaCount);
  if (exchangeParaCount <= 0) {
    if (ctx->paraDesc.force) {
      QW_TASK_ELOG("%s", "cannot create forced exchange parallel executors without exchange output shards");
      return TSDB_CODE_QRY_TASK_STATUS_ERROR;
    }
    QW_TASK_DLOG("%s", "skip optional exchange parallel execution without exchange output shards");
    return TSDB_CODE_SUCCESS;
  }

  /*
   * The contract's count decides how many consumers share the published shards.
   *
   * Every published shard must be consumed exactly once (skipping one loses its groups), but one
   * consumer does not have to be tied to one shard: a consumer's execution shard carries an
   * ordinal range, and the exchange operator keeps the sources whose output shard id falls in
   * that range. A request below the published count therefore concentrates several shards on
   * fewer consumers, a request covering the set keeps the one-to-one pairing, and a request of
   * one leaves the single-task path in charge (it consumes every source without filtering).
   */
  int32_t requestedParas = ctx->paraDesc.maxParaCount;
  int32_t paraCount = exchangeParaCount;
  int32_t grantedParas = 0;
  SArray* inputs = NULL;
  SArray* clones = NULL;
  if (requestedParas > 0 && requestedParas < paraCount) {
    paraCount = requestedParas;
  }
  if (paraCount <= 1) {
    return TSDB_CODE_SUCCESS;
  }
  if (requestedParas > 0 && requestedParas != paraCount) {
    QW_TASK_DLOG("exchange published %d output shards, contract requested %d; running %d consumers",
                 exchangeParaCount, requestedParas, paraCount);
  }
  /* Exchange consumers are cooperative fetch tasks.  Their source producers
   * already hold the worker admission leases for this query. */
  grantedParas = paraCount;
  QW_TASK_DLOG("exchange parallel admission, published:%d, assigned:%d, granted:%d, sourceLeaseReuse:1",
               exchangeParaCount, paraCount, grantedParas);

  inputs = taosArrayInit(paraCount, sizeof(SQueryParaReq));
  clones = taosArrayInit(paraCount, POINTER_BYTES);
  if (NULL == inputs || NULL == clones) {
    code = terrno;
    goto _return;
  }
  if (ctx->paraDesc.localMergeScope == LOCAL_MERGE_TASK_PARAS && ctx->paraDesc.localMergeFunctionId > 0) {
    code = qCreateTaskParaLocalMerge(plan->id.queryId, cId, ctx->paraDesc.localMergeFunctionId, paraCount,
                                     &ctx->localMergeHeader);
    if (TSDB_CODE_SUCCESS != code) {
      goto _return;
    }
  }
  for (int32_t i = 0; i < paraCount; ++i) {
    /* The published shards are sliced evenly and contiguously across the consumers: consumer i
     * owns [i*S/N, (i+1)*S/N), so with N == S this degenerates to the historical one-to-one
     * pairing. inputShardId stays the consumer index, which is also its KEEP_INPUT output shard
     * id; the ordinal range, not the id, names the sources it reads. */
    int32_t begin = (int32_t)((int64_t)i * exchangeParaCount / paraCount);
    int32_t end = (int32_t)((int64_t)(i + 1) * exchangeParaCount / paraCount);
    SQueryParaReq input = {.paraId = i, .inputShardId = i, .range.type = PARA_EXEC_EXCHANGE};
    input.range.range.ordinal.begin = begin;
    input.range.range.ordinal.end = end;
    code = tBuildQueryParaReqChecksum(&input);
    if (TSDB_CODE_SUCCESS != code || NULL == taosArrayPush(inputs, &input)) {
      if (TSDB_CODE_SUCCESS == code) {
        code = terrno;
      }
      goto _return;
    }
    SSubplan* clone = NULL;
    code = nodesCloneNode((SNode*)plan, (SNode**)&clone);
    if (TSDB_CODE_SUCCESS != code || NULL == clone || NULL == taosArrayPush(clones, &clone)) {
      if (TSDB_CODE_SUCCESS == code) {
        code = terrno;
      }
      nodesDestroyNode((SNode*)clone);
      goto _return;
    }
    /* Contractless input exchanges in the fragment must honour this clone's ordinal slice too;
     * see qwArmShardFilterForClone. */
    qwArmShardFilterForClone(clone->pNode);
  }

  const SArray* baseSubEnds = ctx->paraSubEndPoints != NULL ? ctx->paraSubEndPoints
                                                            : (qwMsg->subEndPoints != NULL ? *qwMsg->subEndPoints : NULL);
  for (int32_t i = 0; i < paraCount; ++i) {
    SQueryParaReq* input = taosArrayGet(inputs, i);
    SSubplan* clone = *(SSubplan**)taosArrayGet(clones, i);
    SLocalMergeMemberIdentity member = ctx->nodeLocalMergeProducer
                                           ? ctx->nodeLocalMergeMember
                                           : (SLocalMergeMemberIdentity){.isTaskPara = true, .paraId = input->paraId};
    SExecTaskPara para = {.paraId = input->paraId,
                          .inputShardId = input->inputShardId,
                          .paraGeneration = 1,
                          .inputRange = input->range,
                          .createDataSink = 0 == i,
                          .localMergeHeader = ctx->nodeLocalMergeHeader != NULL ? ctx->nodeLocalMergeHeader
                                                                                  : ctx->localMergeHeader,
                          .localMergeProducer = ctx->nodeLocalMergeProducer || ctx->localMergeHeader != NULL,
                          .localMergeMember = member};
    qTaskInfo_t task = NULL;
    if (!ctx->blockTransfer) {
      taosEnableMemPoolUsage(ctx->memPoolSession);
    }
    /*
     * Every task takes ownership of the endpoint array it is given. Subquery-bearing clones
     * (a batch EXTERNAL_WINDOW consumer, or an aggregate whose HAVING filter fetches a scalar
     * subquery) therefore each receive their own copy; sharing one array would leave every clone
     * after the first without a subquery context.
     */
    bool cloneSubEnds = NULL != qwFindExtWinNode(clone->pNode) ||
                        (baseSubEnds != NULL && taosArrayGetSize(baseSubEnds) > 0);
    SArray* subEnds = cloneSubEnds ? qwCloneSubEndPoints(baseSubEnds) : NULL;
    if (cloneSubEnds && NULL == subEnds) {
      taosArrayDestroy(subEnds);
      *(SSubplan**)taosArrayGet(clones, i) = NULL;
      nodesDestroyNode((SNode*)clone);
      code = terrno;
      goto _return;
    }
    if (i > 0 && NULL != ctx->pExtWinWindows) {
      SExternalWindowPhysiNode* pExtWin = qwFindExtWinNode(clone->pNode);
      if (NULL != pExtWin) {
        pExtWin->extWinInjected = ctx->pExtWinWindows;
        pExtWin->extWinInjectedNum = ctx->extWinWindowNum;
      }
    }
    /* The sink outlives every para task: qworker owns it from creation to drop, so the first para
     * builds it from the plan node and the rest publish into it. */
    code = qCreateExecTaskWithParam(qwMsg->node, mgmt->nodeId, tId, clone, &para, &task, 0 == i ? pSink : NULL,
                                    qwMsg->msgInfo.compressMsg, sql, OPTR_EXEC_MODEL_BATCH,
                                    subEnds != NULL ? &subEnds : qwMsg->subEndPoints, ctx->explain);
    if (!ctx->blockTransfer) {
      taosDisableMemPoolUsage();
    }
    if (TSDB_CODE_SUCCESS != code) {
      taosArrayDestroy(subEnds);
    }
    if (TSDB_CODE_SUCCESS != code || NULL == task) {
      if (TSDB_CODE_SUCCESS == code) {
        code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      }
      if (NULL != task) {
        qDestroyTask(task);
      }
      *(SSubplan**)taosArrayGet(clones, i) = NULL;
      goto _return;
    }
    *(SSubplan**)taosArrayGet(clones, i) = NULL;
    if (0 == i) {
      *ppTask = task;
      /*
       * The first consumer clone already fetched the subquery's window rows while building
       * its window states. Publish them so the remaining clones build theirs from the same
       * borrowed array instead of fetching the subquery once per clone.
       */
      if (NULL != qwFindExtWinNode(plan->pNode) && NULL == ctx->pExtWinWindows) {
        STimeWindow* pWins = NULL;
        int32_t      winNum = 0;
        if (TSDB_CODE_SUCCESS == qGetExtWinWindows(task, &pWins, &winNum) && winNum > 0) {
          ctx->pExtWinWindows = pWins;
          ctx->extWinWindowNum = winNum;
        } else {
          taosMemoryFree(pWins);
        }
      }
      code = qwInitCompatParaCtx(QW_FPARAMS(), ctx, task, false);
      if (TSDB_CODE_SUCCESS == code) {
        SQWParaCtx** first = taosHashGet(ctx->pParas, &input->paraId, sizeof(input->paraId));
        if (NULL == first || NULL == *first) {
          code = TSDB_CODE_QRY_TASK_CTX_NOT_EXIST;
        } else {
          (*first)->inputShard = *input;
          (*first)->phase = QW_PARA_NEW;
          (*first)->queryInQueue = false;
        }
      }
    } else {
      code = qwAddParaCtx(QW_FPARAMS(), ctx, input, task);
    }
    if (TSDB_CODE_SUCCESS != code) {
      if (i > 0) {
        qDestroyTask(task);
      }
      goto _return;
    }
  }
  code = dsPrepareProducers(*pSink, paraCount);
  if (TSDB_CODE_SUCCESS != code) {
    goto _return;
  }
  for (int32_t i = 0; i < paraCount; ++i) {
    SQueryParaReq* input = taosArrayGet(inputs, i);
    SQWParaCtx** para = taosHashGet(ctx->pParas, &input->paraId, sizeof(input->paraId));
    if (NULL == para || NULL == *para ||
        TSDB_CODE_SUCCESS != (code = dsRegisterProducer(*pSink, input->paraId,
                                                         (DataSinkProducerHandle*)&(*para)->producer))) {
      if (TSDB_CODE_SUCCESS == code) {
        code = TSDB_CODE_QRY_TASK_CTX_NOT_EXIST;
      }
      goto _return;
    }
  }
  ctx->activeParaId = 0;
  ctx->activation = QW_TASK_ACTIVATING;
  code = qwInitParaResponseState(ctx, paraCount);
  if (TSDB_CODE_SUCCESS == code) {
    *pCreated = true;
  }

_return:
  if (NULL != clones) {
    for (int32_t i = 0; i < (int32_t)taosArrayGetSize(clones); ++i) {
      SSubplan* clone = *(SSubplan**)taosArrayGet(clones, i);
      nodesDestroyNode((SNode*)clone);
    }
  }
  taosArrayDestroy(clones);
  taosArrayDestroy(inputs);
  if (TSDB_CODE_SUCCESS != code) {
    bool primaryRegistered = NULL != ctx->pParas;
    qwDestroyPreparedParas(ctx);
    if (!primaryRegistered && NULL != *ppTask) {
      qDestroyTask(*ppTask);
    }
    *ppTask = NULL;
    if (NULL != *pSink) {
      dsDestroyDataSinker(*pSink);
      *pSink = NULL;
    }
    qwReleaseParaLeases(mgmt, ctx->admissionQueryId, ctx->admissionLeases);
    ctx->admissionQueryId = 0;
    ctx->admissionLeases = 0;
  }
  return code;
}

/* ------------------------------------------------------------------------- */
/* InfluxDB external tag-value input split                                    */
/*                                                                            */
/* An external InfluxDB table exposes tag columns in its metadata.  A TAG     */
/* hint keeps the local aggregate/scan stage (the FQ optimizer skips the      */
/* remote collapse) and asks this node to cut the scan by tag values.  The    */
/* value list is enumerated from the remote source, sliced across executors,  */
/* and rendered into each clone's remote WHERE as an IN predicate.  The shard */
/* sets are disjoint and cover every enumerated value, so a partial aggregate */
/* that merges by group key or a scan that concatenates rows stays correct.   */
/* ------------------------------------------------------------------------- */

#define QW_EXT_TAG_MAX_VALUES    4096
#define QW_EXT_TAG_MAX_VALUE_LEN 1024

static SScanLogicNode* qwFindLogicScanMutable(SNode* pNode) {
  if (NULL == pNode) return NULL;
  if (QUERY_NODE_LOGIC_PLAN_SCAN == nodeType(pNode)) {
    return (SScanLogicNode*)pNode;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, ((SLogicNode*)pNode)->pChildren) {
    SScanLogicNode* pScan = qwFindLogicScanMutable(pChild);
    if (NULL != pScan) return pScan;
  }
  return NULL;
}

static SFederatedScanPhysiNode* qwFindFederatedScanMutable(SPhysiNode* pNode, int32_t* pCount) {
  if (NULL == pNode) return NULL;
  if (QUERY_NODE_PHYSICAL_PLAN_FEDERATED_SCAN == nodeType((SNode*)pNode)) {
    ++(*pCount);
    return (SFederatedScanPhysiNode*)pNode;
  }
  SFederatedScanPhysiNode* pFound = NULL;
  SNode*                   pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    SFederatedScanPhysiNode* pChildScan = qwFindFederatedScanMutable((SPhysiNode*)pChild, pCount);
    if (NULL != pChildScan) pFound = pChildScan;
  }
  return pFound;
}

static SNode* qwFindScanColumnByName(SNodeList* pCols, const char* name) {
  if (NULL == pCols) return NULL;
  SNode* pNode = NULL;
  FOREACH(pNode, pCols) {
    SNode* pExpr = pNode;
    if (QUERY_NODE_TARGET == nodeType(pExpr)) {
      pExpr = ((STargetNode*)pExpr)->pExpr;
    }
    if (QUERY_NODE_COLUMN == nodeType(pExpr) &&
        0 == strcasecmp(((SColumnNode*)pExpr)->colName, name)) {
      return pExpr;
    }
  }
  return NULL;
}

/*
 * Build "<tag> IN (v1, v2, ...)" for one shard.  The column node is cloned from
 * the scan's own column list when the tag is projected; otherwise a bare NCHAR
 * column is enough because the remote renderer emits the quoted column name.
 */
static int32_t qwBuildTagInCondition(SScanLogicNode* pScan, const char* tag, char** pValues,
                                     int32_t valueBegin, int32_t valueEnd, SNode** ppCond) {
  int32_t code = TSDB_CODE_SUCCESS;
  SNode*  pColNode = NULL;
  SNodeListNode* pList = NULL;
  SNode*  pColSrc = qwFindScanColumnByName(pScan->pScanCols, tag);
  if (NULL != pColSrc) {
    code = nodesCloneNode(pColSrc, &pColNode);
    if (TSDB_CODE_SUCCESS != code) goto _return;
  } else {
    SColumnNode* pCol = NULL;
    code = nodesMakeNode(QUERY_NODE_COLUMN, (SNode**)&pCol);
    if (TSDB_CODE_SUCCESS != code) goto _return;
    tstrncpy(pCol->colName, tag, sizeof(pCol->colName));
    pCol->colType = COLUMN_TYPE_COLUMN;
    pCol->node.resType.type = TSDB_DATA_TYPE_NCHAR;
    pCol->node.resType.bytes = 255 * TSDB_NCHAR_SIZE + VARSTR_HEADER_SIZE;
    pColNode = (SNode*)pCol;
  }

  code = nodesMakeNode(QUERY_NODE_NODE_LIST, (SNode**)&pList);
  if (TSDB_CODE_SUCCESS != code) goto _return;
  code = nodesMakeList(&pList->pNodeList);
  if (TSDB_CODE_SUCCESS != code) goto _return;
  for (int32_t i = valueBegin; i < valueEnd; ++i) {
    SValueNode* pVal = NULL;
    code = nodesMakeValueNodeFromString(pValues[i], &pVal);
    if (TSDB_CODE_SUCCESS != code) goto _return;
    code = nodesListMakeStrictAppend(&pList->pNodeList, (SNode*)pVal);
    if (TSDB_CODE_SUCCESS != code) {
      /* nodesListMakeStrictAppend takes ownership even on failure. */
      goto _return;
    }
  }

  SOperatorNode* pOp = NULL;
  code = nodesMakeNode(QUERY_NODE_OPERATOR, (SNode**)&pOp);
  if (TSDB_CODE_SUCCESS != code) goto _return;
  pOp->opType = OP_TYPE_IN;
  pOp->pLeft = pColNode;
  pOp->pRight = (SNode*)pList;
  pOp->node.resType.type = TSDB_DATA_TYPE_BOOL;
  pOp->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_BOOL].bytes;
  *ppCond = (SNode*)pOp;
  return TSDB_CODE_SUCCESS;

_return:
  nodesDestroyNode((SNode*)pColNode);
  nodesDestroyNode((SNode*)pList);
  qError("%s failed, code:%s", __func__, tstrerror(code));
  return code;
}

static int32_t qwApplyTagConditionToRemotePlan(SFederatedScanPhysiNode* pFed, const char* tag, char** pValues,
                                               int32_t valueBegin, int32_t valueEnd) {
  if (NULL == pFed->pRemotePlan) {
    qError("%s federated scan has no remote plan for tag sharding", __func__);
    return TSDB_CODE_INVALID_PARA;
  }
  SScanLogicNode* pRemoteScan = qwFindLogicScanMutable(pFed->pRemotePlan);
  if (NULL == pRemoteScan) {
    qError("%s federated scan remote plan has no scan node", __func__);
    return TSDB_CODE_INVALID_PARA;
  }
  SNode*  pCond = NULL;
  int32_t code = qwBuildTagInCondition(pRemoteScan, tag, pValues, valueBegin, valueEnd, &pCond);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  code = nodesMergeNode(&pRemoteScan->node.pConditions, &pCond);
  nodesDestroyNode(pCond);
  return code;
}

/*
 * Build a function node for a remote-only predicate.  The node never
 * executes locally: it lives in the federated scan's remote plan and is
 * rendered by nodesRemotePlanToSQL, so the TDengine function semantics only
 * need to be close enough for the pushdown capability checks.
 */
static SNode* qwMakeRemoteFuncNode(const char* name, EFunctionType funcType, SDataType resType,
                                   SNodeList* pParams, int32_t* pCode) {
  SFunctionNode* pFunc = NULL;
  *pCode = nodesMakeNode(QUERY_NODE_FUNCTION, (SNode**)&pFunc);
  if (TSDB_CODE_SUCCESS != *pCode || NULL == pFunc) {
    nodesDestroyList(pParams);
    if (TSDB_CODE_SUCCESS == *pCode) *pCode = terrno;
    return NULL;
  }
  pFunc->funcId = fmGetFuncId(name);
  pFunc->funcType = funcType;
  tstrncpy(pFunc->functionName, name, sizeof(pFunc->functionName));
  pFunc->node.resType = resType;
  pFunc->pParameterList = pParams;
  if (pFunc->funcId < 0) {
    *pCode = TSDB_CODE_FUNC_NOT_BUILTIN_FUNTION;
    nodesDestroyNode((SNode*)pFunc);
    return NULL;
  }
  return (SNode*)pFunc;
}

static SNode* qwMakeScanColumnNode(SScanLogicNode* pScan, const char* tag, int32_t* pCode) {
  SNode* pColSrc = qwFindScanColumnByName(pScan->pScanCols, tag);
  SNode* pColNode = NULL;
  if (NULL != pColSrc) {
    *pCode = nodesCloneNode(pColSrc, &pColNode);
    return TSDB_CODE_SUCCESS == *pCode ? pColNode : NULL;
  }
  SColumnNode* pCol = NULL;
  *pCode = nodesMakeNode(QUERY_NODE_COLUMN, (SNode**)&pCol);
  if (TSDB_CODE_SUCCESS != *pCode || NULL == pCol) {
    if (TSDB_CODE_SUCCESS == *pCode) *pCode = terrno;
    return NULL;
  }
  tstrncpy(pCol->colName, tag, sizeof(pCol->colName));
  pCol->colType = COLUMN_TYPE_COLUMN;
  pCol->node.resType.type = TSDB_DATA_TYPE_NCHAR;
  pCol->node.resType.bytes = 255 * TSDB_NCHAR_SIZE + VARSTR_HEADER_SIZE;
  return (SNode*)pCol;
}

/* SUBSTR(MD5(CAST(<tag> AS CHAR)), 1, 2) - a remote hash prefix for one shard. */
static SNode* qwMakeTagHashExpr(SScanLogicNode* pScan, const char* tag, int32_t* pCode) {
  SNode* pCol = qwMakeScanColumnNode(pScan, tag, pCode);
  if (NULL == pCol) return NULL;

  SNodeList* pCastParams = NULL;
  *pCode = nodesListMakeStrictAppend(&pCastParams, pCol);
  if (TSDB_CODE_SUCCESS != *pCode) {
    nodesDestroyList(pCastParams);
    return NULL;
  }
  SDataType varcharType = {.type = TSDB_DATA_TYPE_VARCHAR,
                           .bytes = 255 + VARSTR_HEADER_SIZE,
                           .precision = 0,
                           .scale = 0};
  SNode* pCast = qwMakeRemoteFuncNode("cast", FUNCTION_TYPE_CAST, varcharType, pCastParams, pCode);
  if (NULL == pCast) return NULL;

  SNodeList* pMd5Params = NULL;
  *pCode = nodesListMakeStrictAppend(&pMd5Params, pCast);
  if (TSDB_CODE_SUCCESS != *pCode) {
    nodesDestroyList(pMd5Params);
    return NULL;
  }
  SDataType md5Type = {.type = TSDB_DATA_TYPE_VARCHAR,
                       .bytes = 32 + VARSTR_HEADER_SIZE,
                       .precision = 0,
                       .scale = 0};
  SNode* pMd5 = qwMakeRemoteFuncNode("md5", FUNCTION_TYPE_MD5, md5Type, pMd5Params, pCode);
  if (NULL == pMd5) return NULL;

  SNode* pStart = NULL;
  SNode* pLen = NULL;
  *pCode = nodesMakeValueNodeFromInt32(1, &pStart);
  if (TSDB_CODE_SUCCESS == *pCode) {
    *pCode = nodesMakeValueNodeFromInt32(2, &pLen);
  }
  SNodeList* pSubstrParams = NULL;
  if (TSDB_CODE_SUCCESS == *pCode) {
    *pCode = nodesListMakeStrictAppend(&pSubstrParams, pMd5);
    pMd5 = NULL;  // consumed or destroyed by StrictAppend
  }
  if (TSDB_CODE_SUCCESS == *pCode) {
    *pCode = nodesListMakeStrictAppend(&pSubstrParams, pStart);
    pStart = NULL;
  }
  if (TSDB_CODE_SUCCESS == *pCode) {
    *pCode = nodesListMakeStrictAppend(&pSubstrParams, pLen);
    pLen = NULL;
  }
  if (TSDB_CODE_SUCCESS != *pCode) {
    nodesDestroyList(pSubstrParams);
    nodesDestroyNode(pMd5);
    nodesDestroyNode(pStart);
    nodesDestroyNode(pLen);
    return NULL;
  }
  SDataType prefixType = {.type = TSDB_DATA_TYPE_VARCHAR,
                          .bytes = 2 + VARSTR_HEADER_SIZE,
                          .precision = 0,
                          .scale = 0};
  return qwMakeRemoteFuncNode("substr", FUNCTION_TYPE_SUBSTR, prefixType, pSubstrParams, pCode);
}

static SNode* qwMakeBoolCompare(EOperatorType opType, SNode* pLeft, SNode* pRight, int32_t* pCode) {
  SOperatorNode* pOp = NULL;
  *pCode = nodesMakeNode(QUERY_NODE_OPERATOR, (SNode**)&pOp);
  if (TSDB_CODE_SUCCESS != *pCode || NULL == pOp) {
    if (TSDB_CODE_SUCCESS == *pCode) *pCode = terrno;
    nodesDestroyNode(pLeft);
    nodesDestroyNode(pRight);
    return NULL;
  }
  pOp->opType = opType;
  pOp->pLeft = pLeft;
  pOp->pRight = pRight;
  pOp->node.resType.type = TSDB_DATA_TYPE_BOOL;
  pOp->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_BOOL].bytes;
  return (SNode*)pOp;
}

static SNode* qwMakeLogicNode(ELogicConditionType condType, SNode* pLeft, SNode* pRight, int32_t* pCode) {
  SLogicConditionNode* pLogic = NULL;
  *pCode = nodesMakeNode(QUERY_NODE_LOGIC_CONDITION, (SNode**)&pLogic);
  if (TSDB_CODE_SUCCESS != *pCode || NULL == pLogic) {
    if (TSDB_CODE_SUCCESS == *pCode) *pCode = terrno;
    nodesDestroyNode(pLeft);
    nodesDestroyNode(pRight);
    return NULL;
  }
  pLogic->condType = condType;
  pLogic->node.resType.type = TSDB_DATA_TYPE_BOOL;
  pLogic->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_BOOL].bytes;
  *pCode = nodesListMakeStrictAppend(&pLogic->pParameterList, pLeft);
  pLeft = NULL;  // consumed or destroyed by StrictAppend
  if (TSDB_CODE_SUCCESS == *pCode) {
    *pCode = nodesListMakeStrictAppend(&pLogic->pParameterList, pRight);
    pRight = NULL;
  }
  if (TSDB_CODE_SUCCESS != *pCode) {
    nodesDestroyNode(pLeft);
    nodesDestroyNode(pRight);
    nodesDestroyNode((SNode*)pLogic);
    return NULL;
  }
  return (SNode*)pLogic;
}

/* Split the 256 first-byte hash buckets evenly across the requested shards. */
static void qwTagHashBoundary(int32_t index, int32_t count, uint32_t* pBucket, char hex[3]) {
  uint32_t bucket = (uint32_t)((int64_t)index * 256 / count);
  if (bucket > 255) bucket = 256;
  *pBucket = bucket;
  if (256 == bucket) {
    /* Upper sentinel: keep it above every real 2-hex prefix. */
    snprintf(hex, 3, "gg");
  } else {
    snprintf(hex, 3, "%02x", (unsigned)bucket);
  }
}

static int32_t qwBuildTagHashCondition(SScanLogicNode* pScan, const char* tag, int32_t shard, int32_t count,
                                       SNode** ppCond) {
  int32_t code = TSDB_CODE_SUCCESS;
  SNode*  pCond = NULL;

  uint32_t loBucket = 0;
  uint32_t hiBucket = 0;
  char     loHex[3] = {0};
  char     hiHex[3] = {0};
  qwTagHashBoundary(shard, count, &loBucket, loHex);
  qwTagHashBoundary(shard + 1, count, &hiBucket, hiHex);

  if (loBucket < 256 && hiBucket > loBucket) {
    if (loBucket > 0) {
      SNode*      pHash = qwMakeTagHashExpr(pScan, tag, &code);
      SValueNode* pVal = NULL;
      if (NULL != pHash) code = nodesMakeValueNodeFromString(loHex, &pVal);
      if (NULL != pHash && TSDB_CODE_SUCCESS == code) {
        pCond = qwMakeBoolCompare(OP_TYPE_GREATER_EQUAL, pHash, (SNode*)pVal, &code);
      } else {
        nodesDestroyNode(pHash);
      }
    }
    if (hiBucket < 256) {
      int32_t     ltCode = TSDB_CODE_SUCCESS;
      SNode*      pHash = qwMakeTagHashExpr(pScan, tag, &ltCode);
      SValueNode* pVal = NULL;
      if (NULL != pHash) ltCode = nodesMakeValueNodeFromString(hiHex, &pVal);
      SNode* pLt = NULL;
      if (NULL != pHash && TSDB_CODE_SUCCESS == ltCode) {
        pLt = qwMakeBoolCompare(OP_TYPE_LOWER_THAN, pHash, (SNode*)pVal, &ltCode);
      } else {
        nodesDestroyNode(pHash);
        nodesDestroyNode((SNode*)pVal);
      }
      if (TSDB_CODE_SUCCESS != ltCode) {
        nodesDestroyNode(pCond);
        return ltCode;
      }
      if (NULL == pCond) {
        pCond = pLt;
      } else {
        pCond = qwMakeLogicNode(LOGIC_COND_TYPE_AND, pCond, pLt, &code);
        if (NULL == pCond) return code;
      }
    }
  } else {
    /* Shard covers no bucket (count > 256 was not clamped): emit a false predicate. */
    SNode* pZero1 = NULL;
    SNode* pZero2 = NULL;
    code = nodesMakeValueNodeFromInt32(0, &pZero1);
    if (TSDB_CODE_SUCCESS == code) code = nodesMakeValueNodeFromInt32(1, &pZero2);
    if (TSDB_CODE_SUCCESS == code) {
      pCond = qwMakeBoolCompare(OP_TYPE_EQUAL, pZero1, pZero2, &code);
    } else {
      nodesDestroyNode(pZero1);
      nodesDestroyNode(pZero2);
      return code;
    }
  }

  if (0 == shard) {
    /* NULL tags hash to NULL and match no range; anchor them in shard 0. */
    int32_t nullCode = TSDB_CODE_SUCCESS;
    SNode*  pCol = qwMakeScanColumnNode(pScan, tag, &nullCode);
    SOperatorNode* pIsNull = NULL;
    if (NULL != pCol) nullCode = nodesMakeNode(QUERY_NODE_OPERATOR, (SNode**)&pIsNull);
    if (NULL != pCol && TSDB_CODE_SUCCESS == nullCode && NULL != pIsNull) {
      pIsNull->opType = OP_TYPE_IS_NULL;
      pIsNull->pLeft = pCol;
      pIsNull->node.resType.type = TSDB_DATA_TYPE_BOOL;
      pIsNull->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_BOOL].bytes;
      int32_t orCode = TSDB_CODE_SUCCESS;
      SNode*  pOr = qwMakeLogicNode(LOGIC_COND_TYPE_OR, pCond, (SNode*)pIsNull, &orCode);
      if (NULL == pOr) {
        return orCode;
      }
      pCond = pOr;
    } else {
      nodesDestroyNode(pCol);
      nodesDestroyNode((SNode*)pIsNull);
      nodesDestroyNode(pCond);
      return TSDB_CODE_SUCCESS == nullCode ? terrno : nullCode;
    }
  }

  *ppCond = pCond;
  return TSDB_CODE_SUCCESS;
}

static int32_t qwApplyTagHashToRemotePlan(SFederatedScanPhysiNode* pFed, const char* tag, int32_t shard,
                                          int32_t count) {
  if (NULL == pFed->pRemotePlan) {
    return TSDB_CODE_INVALID_PARA;
  }
  SScanLogicNode* pRemoteScan = qwFindLogicScanMutable(pFed->pRemotePlan);
  if (NULL == pRemoteScan) {
    return TSDB_CODE_INVALID_PARA;
  }
  SNode*  pCond = NULL;
  int32_t code = qwBuildTagHashCondition(pRemoteScan, tag, shard, count, &pCond);
  if (TSDB_CODE_SUCCESS != code) return code;
  code = nodesMergeNode(&pRemoteScan->node.pConditions, &pCond);
  nodesDestroyNode(pCond);
  return code;
}

static int32_t qwAppendQuotedIdent(char* buf, int32_t bufLen, int32_t off, const char* ident) {
  if (off < 0 || off >= bufLen) return -1;
  buf[off++] = '"';
  for (const char* p = ident; *p != '\0'; ++p) {
    if (*p == '"') {
      if (off + 2 >= bufLen) return -1;
      buf[off++] = '"';
      buf[off++] = '"';
    } else {
      if (off + 1 >= bufLen) return -1;
      buf[off++] = *p;
    }
  }
  if (off + 1 >= bufLen) return -1;
  buf[off++] = '"';
  return off;
}

static void qwDestroyTagValueList(SArray* pValues) {
  if (NULL == pValues) return;
  for (int32_t i = 0; i < taosArrayGetSize(pValues); ++i) {
    char* v = *(char**)taosArrayGet(pValues, i);
    taosMemoryFree(v);
  }
  taosArrayDestroy(pValues);
}

/*
 * Enumerate the complete value domain of one InfluxDB tag.  Values are only
 * used for the value-set method; when the domain is incomplete (NULL, an
 * embedded NUL, a length overflow or more than QW_EXT_TAG_MAX_VALUES entries)
 * the caller switches to the hash method instead of dropping parallelism.
 * A connector failure also reports fallback: the shards will surface the same
 * remote error, and hash partitioning needs no domain.  *ppValues is empty
 * only when the domain really is empty (no data to split).
 */
static int32_t qwCollectInfluxTagValues(const SFederatedScanPhysiNode* pFed, const SExtTableNode* pExt,
                                        const SExtColumnDef* pTag, SArray** ppValues, bool* pFallbackHash) {
  int32_t code = TSDB_CODE_SUCCESS;
  *ppValues = NULL;
  *pFallbackHash = false;

  SExtSourceCfg cfg = {0};
  tstrncpy(cfg.source_name, pExt->sourceName, sizeof(cfg.source_name));
  cfg.source_type = (EExtSourceType)pExt->sourceType;
  tstrncpy(cfg.host, pExt->srcHost, sizeof(cfg.host));
  cfg.port = pExt->srcPort;
  tstrncpy(cfg.user, pExt->srcUser, sizeof(cfg.user));
  tstrncpy(cfg.password, pExt->srcPassword, sizeof(cfg.password));
  tstrncpy(cfg.default_database, pExt->srcDatabase, sizeof(cfg.default_database));
  tstrncpy(cfg.default_schema, pExt->srcSchema, sizeof(cfg.default_schema));
  tstrncpy(cfg.options, pExt->srcOptions, sizeof(cfg.options));
  cfg.meta_version = pExt->metaVersion;

  SExtConnectorHandle* pConn = NULL;
  code = extConnectorOpen(&cfg, &pConn);
  if (TSDB_CODE_SUCCESS != code || NULL == pConn) {
    qWarn("%s cannot open the external source for tag enumeration, code:%s; using hash shards", __func__,
          tstrerror(code));
    *pFallbackHash = true;
    return TSDB_CODE_SUCCESS;
  }

  const char* remoteTable = pExt->remoteTableName[0] != '\0' ? pExt->remoteTableName : pExt->table.tableName;
  char        sql[1024] = {0};
  int32_t     off = snprintf(sql, sizeof(sql), "SELECT DISTINCT ");
  if (off <= 0 || off >= (int32_t)sizeof(sql)) {
    extConnectorClose(pConn);
    return TSDB_CODE_INVALID_PARA;
  }
  off = qwAppendQuotedIdent(sql, sizeof(sql), off, pTag->colName);
  if (off < 0 || off + 6 >= (int32_t)sizeof(sql)) {
    extConnectorClose(pConn);
    return TSDB_CODE_INVALID_PARA;
  }
  memcpy(sql + off, " FROM ", 6);
  off += 6;
  off = qwAppendQuotedIdent(sql, sizeof(sql), off, remoteTable);
  if (off < 0) {
    extConnectorClose(pConn);
    return TSDB_CODE_INVALID_PARA;
  }
  sql[off] = '\0';

  SExtQueryHandle*   pQuery = NULL;
  SExtConnectorError connErr = {0};
  // The tag query carries its own SQL and has no physi node; the connector falls back to the
  // server's global timezone when neither is given.
  code = extConnectorExecQuery(pConn, NULL, NULL, sql, &pQuery, &connErr);
  if (TSDB_CODE_SUCCESS != code || NULL == pQuery) {
    qWarn("%s tag enumeration failed, source:%s sql:\"%s\" code:%s msg:%s; using hash shards", __func__,
          pExt->sourceName, sql, tstrerror(code), connErr.remoteMessage);
    extConnectorClose(pConn);
    *pFallbackHash = true;
    return TSDB_CODE_SUCCESS;
  }

  SExtColTypeMapping mapping = {0};
  tstrncpy(mapping.extTypeName, pTag->extTypeName[0] != '\0' ? pTag->extTypeName : "VARCHAR",
           sizeof(mapping.extTypeName));
  tstrncpy(mapping.colName, pTag->colName, sizeof(mapping.colName));
  mapping.tdType.type = TSDB_DATA_TYPE_NCHAR;
  mapping.tdType.bytes = 255 * TSDB_NCHAR_SIZE + VARSTR_HEADER_SIZE;

  SArray* values = taosArrayInit(16, POINTER_BYTES);
  if (NULL == values) {
    code = terrno;
    goto _close;
  }
  SSDataBlock* pBlock = NULL;
  while (true) {
    pBlock = NULL;
    code = extConnectorFetchBlock(pQuery, &mapping, 1, &pBlock, &connErr);
    if (TSDB_CODE_SUCCESS != code) {
      qWarn("%s tag enumeration fetch failed, code:%s msg:%s; using hash shards", __func__, tstrerror(code),
            connErr.remoteMessage);
      *pFallbackHash = true;
      code = TSDB_CODE_SUCCESS;
      goto _cleanup_values;
    }
    if (NULL == pBlock) break;
    if (pBlock->info.rows > 0 && taosArrayGetSize(pBlock->pDataBlock) > 0) {
      SColumnInfoData* pCol = (SColumnInfoData*)taosArrayGet(pBlock->pDataBlock, 0);
      for (int32_t r = 0; r < pBlock->info.rows; ++r) {
        if (colDataIsNull(pCol, pBlock->info.rows, r, NULL)) {
          qDebug("%s tag '%s' has a NULL value; switch to hash shards", __func__, pTag->colName);
          *pFallbackHash = true;
          goto _cleanup_values;
        }
        char*   raw = colDataGetVarData(pCol, r);
        int32_t len = varDataLen(raw);
        char    valueBuf[QW_EXT_TAG_MAX_VALUE_LEN + 1] = {0};
        int32_t valueLen = 0;
        if (pCol->info.type == TSDB_DATA_TYPE_NCHAR) {
          /* NCHAR payloads are UCS-4; the remote SQL needs UTF-8 text. */
          if (len < 0 || len / TSDB_NCHAR_SIZE > QW_EXT_TAG_MAX_VALUE_LEN) {
            qDebug("%s tag '%s' value length %d is unusable; switch to hash shards", __func__, pTag->colName, len);
            *pFallbackHash = true;
            goto _cleanup_values;
          }
          valueLen = taosUcs4ToMbs((TdUcs4*)varDataVal(raw), len, valueBuf, NULL);
          if (valueLen < 0 || valueLen > QW_EXT_TAG_MAX_VALUE_LEN) {
            qDebug("%s tag '%s' UCS-4 conversion failed, len:%d; switch to hash shards", __func__, pTag->colName, len);
            *pFallbackHash = true;
            goto _cleanup_values;
          }
          valueBuf[valueLen] = '\0';
        } else {
          valueLen = TMIN(len, QW_EXT_TAG_MAX_VALUE_LEN);
          memcpy(valueBuf, varDataVal(raw), valueLen);
          valueBuf[valueLen] = '\0';
        }
        char* v = taosStrndupi(valueBuf, valueLen);
        if (NULL == v) {
          code = terrno;
          goto _cleanup_values;
        }
        if (taosArrayGetSize(values) >= QW_EXT_TAG_MAX_VALUES) {
          taosMemoryFree(v);
          qDebug("%s tag '%s' exceeds %d values; switch to hash shards", __func__, pTag->colName,
                 QW_EXT_TAG_MAX_VALUES);
          *pFallbackHash = true;
          goto _cleanup_values;
        }
        if (NULL == taosArrayPush(values, &v)) {
          taosMemoryFree(v);
          code = terrno;
          goto _cleanup_values;
        }
      }
    }
    blockDataDestroy(pBlock);
    pBlock = NULL;
  }
  if (TSDB_CODE_SUCCESS == code && taosArrayGetSize(values) > 0) {
    *ppValues = values;
    values = NULL;
  }

_cleanup_values:
  blockDataDestroy(pBlock);
  pBlock = NULL;
  qwDestroyTagValueList(values);
_close:
  extConnectorCloseQuery(pQuery);
  extConnectorClose(pConn);
  return code;
}

static int32_t qwFetchExternalTableMeta(const SExtTableNode* pExt, SExtTableMeta** ppMeta) {
  *ppMeta = NULL;
  SExtSourceCfg cfg = {0};
  tstrncpy(cfg.source_name, pExt->sourceName, sizeof(cfg.source_name));
  cfg.source_type = (EExtSourceType)pExt->sourceType;
  tstrncpy(cfg.host, pExt->srcHost, sizeof(cfg.host));
  cfg.port = pExt->srcPort;
  tstrncpy(cfg.user, pExt->srcUser, sizeof(cfg.user));
  tstrncpy(cfg.password, pExt->srcPassword, sizeof(cfg.password));
  tstrncpy(cfg.default_database, pExt->srcDatabase, sizeof(cfg.default_database));
  tstrncpy(cfg.default_schema, pExt->srcSchema, sizeof(cfg.default_schema));
  tstrncpy(cfg.options, pExt->srcOptions, sizeof(cfg.options));
  cfg.meta_version = pExt->metaVersion;

  SExtConnectorHandle* pConn = NULL;
  int32_t code = extConnectorOpen(&cfg, &pConn);
  if (TSDB_CODE_SUCCESS != code || NULL == pConn) {
    return code == TSDB_CODE_SUCCESS ? TSDB_CODE_EXT_CONNECT_FAILED : code;
  }
  code = extConnectorGetTableSchema(pConn, pExt, ppMeta);
  extConnectorClose(pConn);
  return code;
}

static const SExtColumnDef* qwFirstInfluxTag(const SExtTableMeta* pMeta) {
  if (NULL == pMeta) return NULL;
  for (int32_t i = 0; i < pMeta->numOfCols; ++i) {
    if (pMeta->pCols[i].isTag) {
      return &pMeta->pCols[i];
    }
  }
  return NULL;
}

/*
 * Create one executor per tag-value slice.  The preprocess snapshot machinery
 * cannot help here: an external table has no local table list, so the plan is
 * cloned directly and each clone's remote WHERE is narrowed to its value set.
 * Input ranges are reported as GROUP ordinals, the same type the native TAG
 * dimension maps to, so EXPLAIN shows the requested dimension took effect.
 */
static int32_t qwCreateExternalTagParaExecutors(QW_FPARAMS_DEF, SQWMsg* qwMsg, SQWTaskCtx* ctx, SSubplan* plan,
                                                qTaskInfo_t* ppTask, DataSinkHandle* pSink, char* sql,
                                                bool* pCreated) {
  *pCreated = false;
  if (TASK_TYPE_HQUERY == ctx->taskType) {
    QW_TASK_DLOG("%s", "high-priority query keeps the single-task plan");
    return TSDB_CODE_SUCCESS;
  }
  if (ctx->paraDesc.inputType != PARA_EXEC_GROUP) {
    return TSDB_CODE_SUCCESS;
  }
  if ((!ctx->paraOutputShardsCapable && ctx->paraDesc.outputMode != OUTPUT_SHARD_NONE) || !ctx->paraDesc.enabled) {
    return TSDB_CODE_SUCCESS;
  }
  int32_t fedCount = 0;
  SFederatedScanPhysiNode* pFed = qwFindFederatedScanMutable(plan->pNode, &fedCount);
  bool    anyScan = false;
  if (NULL == pFed || fedCount != 1 || NULL == pFed->pExtTable ||
      !qwPlanScanIsFederated((const SNode*)plan->pNode, &anyScan) || !anyScan) {
    /*
     * Tag sharding narrows only the one remote scan.  Any second scan (native,
     * virtual or another external table) would be read in full by every
     * executor and duplicate rows, so the split stays serial.
     */
    QW_TASK_DLOG("external tag split skipped: federated scans:%d, single-scan plan:%d", fedCount, (int)anyScan);
    return TSDB_CODE_SUCCESS;
  }
  if (!qwRemotePlanSupportsTagSplit((const SNode*)pFed->pRemotePlan)) {
    QW_TASK_DLOG("%s", "external tag split skipped: remote plan is a multi-branch set operation");
    return TSDB_CODE_SUCCESS;
  }
  const SExtTableNode* pExt = (const SExtTableNode*)pFed->pExtTable;
  if (EXT_SOURCE_INFLUXDB != pExt->sourceType) {
    QW_TASK_DLOG("external tag split skipped: source type %d has no tag columns", (int)pExt->sourceType);
    return TSDB_CODE_SUCCESS;
  }
  /*
   * The plan message carries the external table definition but not its
   * schema (`pExtMeta` is runtime-only), so the server has no isTag flags.
   * Fetch the schema through the connector once here; the same connection
   * pool serves the value enumeration below.
   */
  SExtTableMeta* pFreshMeta = NULL;
  const SExtTableMeta* pMeta = pExt->pExtMeta;
  const SExtColumnDef* pTag = qwFirstInfluxTag(pMeta);
  if (NULL == pTag) {
    int32_t metaCode = qwFetchExternalTableMeta(pExt, &pFreshMeta);
    if (TSDB_CODE_SUCCESS != metaCode || NULL == pFreshMeta) {
      if (ctx->paraDesc.force) {
        QW_TASK_ELOG("external tag split cannot fetch the remote schema, code:%s", tstrerror(metaCode));
      } else {
        QW_TASK_WLOG("external tag split cannot fetch the remote schema, code:%s", tstrerror(metaCode));
      }
      return ctx->paraDesc.force ? TSDB_CODE_QRY_TASK_STATUS_ERROR : TSDB_CODE_SUCCESS;
    }
    pMeta = pFreshMeta;
    pTag = qwFirstInfluxTag(pMeta);
    if (NULL == pTag) {
      extConnectorFreeTableSchema(pFreshMeta);
      QW_TASK_DLOG("%s", "external tag split skipped: no tag column in external metadata");
      return TSDB_CODE_SUCCESS;
    }
  }
  /* Keep only the tag definition; the rest of the schema is not needed below. */
  SExtColumnDef tagCopy = *pTag;
  pTag = &tagCopy;
  if (NULL != pFreshMeta) {
    extConnectorFreeTableSchema(pFreshMeta);
    pFreshMeta = NULL;
  }

  int32_t requestedParas = ctx->paraDesc.maxParaCount;
  if (requestedParas <= 0) {
    requestedParas = qwGetParaTaskLimit(mgmt);
  }
  int32_t taskCap = qwGetParaTaskLimit(mgmt);

  /*
   * Method selection is a fallback chain, not a serial switch: try the
   * requested method first, and when value-set partitioning cannot represent
   * the domain completely, use hash partitioning.  Only a genuinely empty
   * domain (capacity < 2) leaves the stage serial.
   */
  bool    useHash = (PARA_METHOD_HASH == ctx->paraDesc.inputMethod);
  SArray* values = NULL;
  int32_t valueCount = 0;
  if (!useHash) {
    bool fallbackHash = false;
    int32_t code = qwCollectInfluxTagValues(pFed, pExt, pTag, &values, &fallbackHash);
    if (TSDB_CODE_SUCCESS != code) {
      return ctx->paraDesc.force ? TSDB_CODE_QRY_TASK_STATUS_ERROR : code;
    }
    valueCount = NULL == values ? 0 : (int32_t)taosArrayGetSize(values);
    if (fallbackHash) {
      qDebug("external tag '%s' value domain is not usable for value-set shards; using hash shards",
            pTag->colName);
      useHash = true;
      qwDestroyTagValueList(values);
      values = NULL;
      valueCount = 0;
    }
  }

  int32_t maxHashParas = 256;  /* two hex digits of MD5 prefix */
  int32_t paraCount = 0;
  if (useHash) {
    paraCount = TMIN(requestedParas, taskCap);
    if (paraCount > maxHashParas) paraCount = maxHashParas;
  } else {
    paraCount = TMIN(valueCount, TMIN(requestedParas, taskCap));
  }
  if (paraCount <= 1) {
    qwDestroyTagValueList(values);
    QW_TASK_DLOG("external tag '%s' has no shard capacity (values:%d, hash:%d), keep the serial path",
                 pTag->colName, valueCount, (int)useHash);
    return TSDB_CODE_SUCCESS;
  }

  int32_t granted = 0;
  int64_t queryId = plan->id.queryId;
  int32_t code = qwReserveParaAdmission(mgmt, queryId, paraCount, ctx->paraDesc.force, &granted);
  if (TSDB_CODE_SUCCESS != code) {
    qwDestroyTagValueList(values);
    return code;
  }
  if (granted <= 1) {
    qwReleaseParaLeases(mgmt, queryId, granted);
    qwDestroyTagValueList(values);
    QW_TASK_DLOG("external tag split keeps one para, granted:%d", granted);
    return TSDB_CODE_SUCCESS;
  }
  paraCount = granted;
  if (useHash) {
    if (paraCount > maxHashParas) paraCount = maxHashParas;
  } else if (paraCount > valueCount) {
    /* Every shard must own at least one value; extra leases are released with the rest. */
    paraCount = valueCount;
  }
  ctx->admissionQueryId = queryId;
  ctx->admissionLeases = granted;

  SArray* inputs = taosArrayInit(paraCount, sizeof(SQueryParaReq));
  SArray* clones = taosArrayInit(paraCount, POINTER_BYTES);
  if (NULL == inputs || NULL == clones) {
    code = terrno;
    goto _return;
  }
  if (ctx->paraDesc.localMergeScope == LOCAL_MERGE_TASK_PARAS && ctx->paraDesc.localMergeFunctionId > 0) {
    code = qCreateTaskParaLocalMerge(queryId, cId, ctx->paraDesc.localMergeFunctionId, paraCount,
                                     &ctx->localMergeHeader);
    if (TSDB_CODE_SUCCESS != code) goto _return;
  }

  char** pValueArray = NULL;
  if (!useHash) {
    pValueArray = taosMemoryCalloc(valueCount, POINTER_BYTES);
    if (NULL == pValueArray) {
      code = terrno;
      goto _return;
    }
    for (int32_t i = 0; i < valueCount; ++i) {
      pValueArray[i] = *(char**)taosArrayGet(values, i);
    }
  }

  for (int32_t i = 0; i < paraCount; ++i) {
    SQueryParaReq input = {.paraId = i, .inputShardId = i, .range.type = PARA_EXEC_GROUP};
    input.range.range.ordinal.begin = i;
    input.range.range.ordinal.end = i + 1;
    /*
     * GROUP ranges carry the catalog snapshot version, and the message
     * validator rejects version 0.  An external table has no local catalog
     * snapshot to pin; the tag value list or the hash split is the frozen
     * domain, so a constant non-zero version is sufficient here.
     */
    input.range.tableListVersion = 1;
    code = tBuildQueryParaReqChecksum(&input);
    if (TSDB_CODE_SUCCESS != code || NULL == taosArrayPush(inputs, &input)) {
      if (TSDB_CODE_SUCCESS == code) code = terrno;
      taosMemoryFree(pValueArray);
      goto _return;
    }
    SSubplan* clone = NULL;
    code = nodesCloneNode((SNode*)plan, (SNode**)&clone);
    if (TSDB_CODE_SUCCESS != code || NULL == clone || NULL == taosArrayPush(clones, &clone)) {
      if (TSDB_CODE_SUCCESS == code) code = terrno;
      nodesDestroyNode((SNode*)clone);
      taosMemoryFree(pValueArray);
      goto _return;
    }
    int32_t cloneFedCount = 0;
    SFederatedScanPhysiNode* pCloneFed = qwFindFederatedScanMutable(clone->pNode, &cloneFedCount);
    if (NULL == pCloneFed || cloneFedCount != 1) {
      taosMemoryFree(pValueArray);
      code = TSDB_CODE_INVALID_PARA;
      goto _return;
    }
    if (useHash) {
      code = qwApplyTagHashToRemotePlan(pCloneFed, pTag->colName, i, paraCount);
    } else {
      int32_t valueBegin = (int32_t)((int64_t)i * valueCount / paraCount);
      int32_t valueEnd = (int32_t)((int64_t)(i + 1) * valueCount / paraCount);
      code = qwApplyTagConditionToRemotePlan(pCloneFed, pTag->colName, pValueArray, valueBegin, valueEnd);
    }
    if (TSDB_CODE_SUCCESS != code) {
      taosMemoryFree(pValueArray);
      goto _return;
    }
  }
  taosMemoryFree(pValueArray);

  /* The pre-admission task supplied the plan shape; the per-para tasks replace it. */
  qDestroyTask(*ppTask);
  *ppTask = NULL;
  for (int32_t i = 0; i < paraCount; ++i) {
    SQueryParaReq* input = taosArrayGet(inputs, i);
    SSubplan*      clone = *(SSubplan**)taosArrayGet(clones, i);
    SExecTaskPara para = {.paraId = input->paraId,
                          .inputShardId = input->inputShardId,
                          .paraGeneration = 1,
                          .inputRange = input->range,
                          .createDataSink = false,
                          .localMergeHeader = ctx->nodeLocalMergeHeader != NULL ? ctx->nodeLocalMergeHeader
                                                                                : ctx->localMergeHeader,
                          .localMergeProducer = ctx->nodeLocalMergeProducer || ctx->localMergeHeader != NULL,
                          .localMergeMember = {.isTaskPara = true, .paraId = input->paraId}};
    qTaskInfo_t task = NULL;
    if (!ctx->blockTransfer) {
      taosEnableMemPoolUsage(ctx->memPoolSession);
    }
    code = qCreateExecTaskWithParam(qwMsg->node, mgmt->nodeId, tId, clone, &para, &task, NULL,
                                    qwMsg->msgInfo.compressMsg, sql, OPTR_EXEC_MODEL_BATCH, qwMsg->subEndPoints,
                                    ctx->explain);
    if (!ctx->blockTransfer) {
      taosDisableMemPoolUsage();
    }
    if (TSDB_CODE_SUCCESS != code || NULL == task) {
      if (NULL != task) qDestroyTask(task);
      *(SSubplan**)taosArrayGet(clones, i) = NULL;
      goto _return;
    }
    *(SSubplan**)taosArrayGet(clones, i) = NULL;  // executor owns the clone
    if (i == 0) {
      *ppTask = task;
      code = qwInitCompatParaCtx(QW_FPARAMS(), ctx, task, false);
      if (TSDB_CODE_SUCCESS == code) {
        SQWParaCtx** first = taosHashGet(ctx->pParas, &input->paraId, sizeof(input->paraId));
        if (NULL == first || NULL == *first) {
          code = TSDB_CODE_QRY_TASK_CTX_NOT_EXIST;
        } else {
          (*first)->inputShard = *input;
          (*first)->phase = QW_PARA_NEW;
          (*first)->queryInQueue = false;
        }
      }
    } else {
      code = qwAddParaCtx(QW_FPARAMS(), ctx, input, task);
    }
    if (TSDB_CODE_SUCCESS != code) {
      if (i > 0) qDestroyTask(task);
      goto _return;
    }
  }
  code = dsPrepareProducers(*pSink, paraCount);
  if (TSDB_CODE_SUCCESS != code) goto _return;
  for (int32_t i = 0; i < paraCount; ++i) {
    SQueryParaReq* input = taosArrayGet(inputs, i);
    SQWParaCtx** para = taosHashGet(ctx->pParas, &input->paraId, sizeof(input->paraId));
    if (NULL == para || NULL == *para ||
        TSDB_CODE_SUCCESS != (code = dsRegisterProducer(*pSink, input->paraId,
                                                        (DataSinkProducerHandle*)&(*para)->producer))) {
      if (TSDB_CODE_SUCCESS == code) code = TSDB_CODE_QRY_TASK_CTX_NOT_EXIST;
      goto _return;
    }
  }
  ctx->activeParaId = 0;
  ctx->activation = QW_TASK_ACTIVATING;
  code = qwInitParaResponseState(ctx, paraCount);
  if (TSDB_CODE_SUCCESS == code) {
    *pCreated = true;
    QW_TASK_DLOG("external tag split tag:'%s' method:%s values:%d paras:%d", pTag->colName,
                 useHash ? "hash" : "value_set", valueCount, paraCount);
  }

_return:
  qwDestroyTagValueList(values);
  if (NULL != clones) {
    for (int32_t i = 0; i < (int32_t)taosArrayGetSize(clones); ++i) {
      SSubplan* clone = *(SSubplan**)taosArrayGet(clones, i);
      nodesDestroyNode((SNode*)clone);
    }
  }
  taosArrayDestroy(clones);
  taosArrayDestroy(inputs);
  if (TSDB_CODE_SUCCESS != code) {
    bool primaryRegistered = NULL != ctx->pParas;
    qwDestroyPreparedParas(ctx);
    if (!primaryRegistered && NULL != *ppTask) {
      qDestroyTask(*ppTask);
    }
    *ppTask = NULL;
    if (NULL != *pSink) {
      dsDestroyDataSinker(*pSink);
      *pSink = NULL;
    }
    qwReleaseParaLeases(mgmt, ctx->admissionQueryId, ctx->admissionLeases);
    ctx->admissionQueryId = 0;
    ctx->admissionLeases = 0;
  }
  return code;
}

/*
 * The planner hands auto stages a structural candidate: TABLE when the scan has a table list,
 * DURATION when one physical table is its only input. The TABLE candidate cannot produce more
 * than one shard when the snapshot turns out to hold a single table; preprocess owns the final
 * dimension, so switch that stage to the time-range candidate and let the time-range executor
 * derive duration windows or use window-aligned TIME shards. Hinted plans have
 * serverSelectDimension=false and are never rerouted.
 */
static bool qwServerSelectSingleInputTimeRange(SQWTaskCtx* ctx, SSubplan* plan, qTaskInfo_t task) {
  if (NULL == ctx || NULL == plan || task == NULL || !ctx->paraDesc.serverSelectDimension ||
      ctx->paraDesc.inputType != PARA_EXEC_TABLE) {
    return false;
  }

  void*   tableList = NULL;
  int64_t scanNodeId = 0;
  if (TSDB_CODE_SUCCESS != qCreateParaTableListSnapshot(task, &scanNodeId, &tableList) || NULL == tableList) {
    return false;
  }
  int32_t tableCount = 0;
  int32_t code = qGetParaTableListCount(tableList, &tableCount);
  qReleaseParaTableListSnapshot(tableList);
  if (TSDB_CODE_SUCCESS != code || tableCount > 1) {
    return false;
  }

  SParaTimeRange range = {0};
  bool           bounded = false;
  if (TSDB_CODE_SUCCESS != qGetParaTaskTimeRange(task, &range, &bounded)) {
    return false;
  }

  ctx->paraDesc.inputType = PARA_EXEC_TIME_RANGE;
  ctx->paraDesc.inputMethod = PARA_METHOD_RANGE;
  ctx->paraDesc.durationDimension = false;
  plan->para.inputType = PARA_EXEC_TIME_RANGE;
  plan->para.inputMethod = PARA_METHOD_RANGE;
  plan->para.durationDimension = false;
  qDebug("server selects TIME_RANGE over a single-input TABLE candidate, tables:%d, bounded:%d, "
         "range:[%" PRId64 ",%" PRId64 ")",
         tableCount, (int)bounded, range.begin, range.endExclusive);
  return true;
}

/*
 * A group-ordered scan publishes whole immutable output groups: the snapshot carries group
 * offsets, so a partial table range would cut a group and is rejected by the slice builder.
 * When the snapshot has only one group there is no GROUP shard to switch to, so the TABLE
 * candidate is replaced by a bounded TIME_RANGE split. A bounded time range slices rows, never
 * tables, and the partial aggregate merges each group by key, so group integrity is preserved.
 * The GROUP switch in qwCreateTableParaExecutors runs first; this only serves the residual
 * single-group case.
 */
/*
 * Returns 1 when the candidate was switched to TIME_RANGE, -1 when the scan is
 * group-ordered and has no usable time window (the caller must keep the single
 * task, because a table slice would cut an immutable group), and 0 when this
 * fallback does not apply.
 */
static int32_t qwServerSelectGroupBoundedTimeRange(SQWTaskCtx* ctx, SSubplan* plan, qTaskInfo_t task) {
  if (NULL == ctx || NULL == plan || task == NULL || !ctx->paraDesc.serverSelectDimension ||
      ctx->paraDesc.inputType != PARA_EXEC_TABLE || !qwPlanScanGroupSort(plan->pNode)) {
    return 0;
  }

  SParaTimeRange range = {0};
  bool           bounded = false;
  if (TSDB_CODE_SUCCESS != qGetParaTaskTimeRange(task, &range, &bounded) || !bounded) {
    return -1;
  }

  ctx->paraDesc.inputType = PARA_EXEC_TIME_RANGE;
  ctx->paraDesc.inputMethod = PARA_METHOD_RANGE;
  ctx->paraDesc.durationDimension = false;
  plan->para.inputType = PARA_EXEC_TIME_RANGE;
  plan->para.inputMethod = PARA_METHOD_RANGE;
  plan->para.durationDimension = false;
  qDebug("server selects TIME_RANGE over a group-ordered TABLE candidate, range:[%" PRId64 ",%" PRId64 ")",
         range.begin, range.endExclusive);
  return 1;
}


/*
 * A virtual stable is sliced by its virtual child list.  Preprocess selects the
 * concurrency but does not freeze the list: every task runs the same DQC plan
 * with its own input shard id, and the DQC resolves the runtime child list and
 * keeps only the children whose name hashes to that shard.  The TABLE range
 * carried by a task is a contract placeholder (ordinal [i, i+1), version 1);
 * the real partition is the hash of the child name over maxParaCount shards.
 */
static bool qwPlanHasVirtualStableScan(const SNode* pNode) {
  if (NULL == pNode) {
    return false;
  }
  ENodeType type = nodeType(pNode);
  if (QUERY_NODE_PHYSICAL_PLAN_VIRTUAL_TABLE_SCAN == type) {
    return TSDB_SUPER_TABLE == ((const SVirtualScanPhysiNode*)pNode)->scan.tableType;
  }
  if (QUERY_NODE_PHYSICAL_PLAN_DYN_QUERY_CTRL == type) {
    const SDynQueryCtrlPhysiNode* pDyn = (const SDynQueryCtrlPhysiNode*)pNode;
    if (pDyn->vtbScan.isSuperTable) {
      return true;
    }
  }
  const SPhysiNode* pPhysi = (const SPhysiNode*)pNode;
  SNode*            pChild = NULL;
  FOREACH(pChild, pPhysi->pChildren) {
    if (qwPlanHasVirtualStableScan(pChild)) {
      return true;
    }
  }
  return false;
}

static int32_t qwCreateVirtualStableParaExecutors(QW_FPARAMS_DEF, SQWMsg* qwMsg, SQWTaskCtx* ctx, SSubplan* plan,
                                                  qTaskInfo_t* ppTask, DataSinkHandle* pSink, char* sql,
                                                  bool* pCreated) {
  if (ctx == NULL || plan == NULL || ppTask == NULL || *ppTask == NULL || pSink == NULL || *pSink == NULL ||
      pCreated == NULL || qwMsg == NULL || qwMsg->node == NULL) return TSDB_CODE_INVALID_PARA;
  *pCreated = false;
  if (TASK_TYPE_HQUERY == ctx->taskType) {
    QW_TASK_DLOG("%s", "high-priority query keeps the single-task plan");
    return TSDB_CODE_SUCCESS;
  }
  if (!ctx->paraDesc.enabled || ctx->paraDesc.inputType != PARA_EXEC_TABLE ||
      (ctx->paraDesc.inputMethod != PARA_METHOD_METADATA && ctx->paraDesc.inputMethod != PARA_METHOD_HASH)) {
    return TSDB_CODE_SUCCESS;
  }
  int32_t taskCap = qwGetParaTaskLimit(mgmt);
  int32_t requestedParas = ctx->paraDesc.maxParaCount;
  if (requestedParas <= 0) {
    requestedParas = taskCap;
  }
  if (requestedParas > taskCap) {
    requestedParas = taskCap;
  }
  if (requestedParas < 2) {
    return TSDB_CODE_SUCCESS;
  }
  int32_t granted = 0;
  int32_t code = qwReserveParaAdmission(mgmt, plan->id.queryId, requestedParas, ctx->paraDesc.force, &granted);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  if (granted <= 1) {
    qwReleaseParaLeases(mgmt, plan->id.queryId, granted);
    return TSDB_CODE_SUCCESS;
  }
  int32_t paraCount = granted;
  ctx->admissionQueryId = plan->id.queryId;
  ctx->admissionLeases = granted;
  qwRefreshParaReadHandle(ctx, qwMsg);

  SArray* inputs = taosArrayInit(paraCount, sizeof(SQueryParaReq));
  SArray* clones = taosArrayInit(paraCount, POINTER_BYTES);
  if (NULL == inputs || NULL == clones) {
    code = terrno;
    goto _return;
  }
  for (int32_t i = 0; i < paraCount; ++i) {
    SQueryParaReq input = {.paraId = i, .inputShardId = i, .range.type = PARA_EXEC_TABLE};
    input.range.tableListVersion = 1;
    input.range.range.ordinal.begin = i;
    input.range.range.ordinal.end = i + 1;
    code = tBuildQueryParaReqChecksum(&input);
    if (TSDB_CODE_SUCCESS != code || taosArrayPush(inputs, &input) == NULL) {
      if (TSDB_CODE_SUCCESS == code) code = terrno;
      goto _return;
    }
  }
  for (int32_t i = 0; i < paraCount; ++i) {
    SSubplan* clone = NULL;
    code = nodesCloneNode((SNode*)plan, (SNode**)&clone);
    if (TSDB_CODE_SUCCESS != code || clone == NULL || taosArrayPush(clones, &clone) == NULL) {
      if (TSDB_CODE_SUCCESS == code) code = terrno;
      nodesDestroyNode((SNode*)clone);
      goto _return;
    }
    /* The DQC hashes children over the granted shard count, not the request. */
    clone->para.enabled = true;
    clone->para.inputType = PARA_EXEC_TABLE;
    clone->para.inputMethod = PARA_METHOD_METADATA;
    clone->para.maxParaCount = paraCount;
  }

  qDestroyTask(*ppTask);
  *ppTask = NULL;
  for (int32_t i = 0; i < paraCount; ++i) {
    SQueryParaReq* input = taosArrayGet(inputs, i);
    SSubplan*      clone = *(SSubplan**)taosArrayGet(clones, i);
    SReadHandle    readHandle = *(SReadHandle*)qwMsg->node;
    SLocalMergeMemberIdentity member = {.isTaskPara = true, .paraId = input->paraId};
    SExecTaskPara para = {.paraId = input->paraId,
                          .inputShardId = input->inputShardId,
                          .paraGeneration = 1,
                          .inputRange = input->range,
                          .createDataSink = false,
                          .localMergeHeader = ctx->nodeLocalMergeHeader != NULL ? ctx->nodeLocalMergeHeader
                                                                                : ctx->localMergeHeader,
                          .localMergeProducer = ctx->nodeLocalMergeProducer || ctx->localMergeHeader != NULL,
                          .localMergeMember = member};
    qTaskInfo_t task = NULL;
    if (!ctx->blockTransfer) {
      taosEnableMemPoolUsage(ctx->memPoolSession);
    }
    code = qCreateExecTaskWithParam(&readHandle, mgmt->nodeId, tId, clone, &para, &task, NULL,
                                    qwMsg->msgInfo.compressMsg, sql, OPTR_EXEC_MODEL_BATCH, qwMsg->subEndPoints,
                                    ctx->explain);
    if (!ctx->blockTransfer) {
      taosDisableMemPoolUsage();
    }
    if (TSDB_CODE_SUCCESS != code || task == NULL) {
      if (TSDB_CODE_SUCCESS == code) code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      *(SSubplan**)taosArrayGet(clones, i) = NULL;
      goto _return;
    }
    *(SSubplan**)taosArrayGet(clones, i) = NULL;
    if (i == 0) {
      *ppTask = task;
      code = qwInitCompatParaCtx(QW_FPARAMS(), ctx, task, false);
      if (TSDB_CODE_SUCCESS == code) {
        SQWParaCtx** first = taosHashGet(ctx->pParas, &input->paraId, sizeof(input->paraId));
        if (first == NULL || *first == NULL) {
          code = TSDB_CODE_QRY_TASK_CTX_NOT_EXIST;
        } else {
          (*first)->inputShard = *input;
          (*first)->phase = QW_PARA_NEW;
          (*first)->queryInQueue = false;
        }
      }
    } else {
      code = qwAddParaCtx(QW_FPARAMS(), ctx, input, task);
      if (TSDB_CODE_SUCCESS != code) {
        qDestroyTask(task);
      }
    }
    if (TSDB_CODE_SUCCESS != code) {
      goto _return;
    }
  }
  code = dsPrepareProducers(*pSink, paraCount);
  if (TSDB_CODE_SUCCESS != code) goto _return;
  for (int32_t i = 0; i < paraCount; ++i) {
    SQueryParaReq* input = taosArrayGet(inputs, i);
    SQWParaCtx**   para = taosHashGet(ctx->pParas, &input->paraId, sizeof(input->paraId));
    if (para == NULL || *para == NULL ||
        (code = dsRegisterProducer(*pSink, input->paraId, (DataSinkProducerHandle*)&(*para)->producer)) !=
            TSDB_CODE_SUCCESS) {
      if (TSDB_CODE_SUCCESS == code) code = TSDB_CODE_QRY_TASK_CTX_NOT_EXIST;
      goto _return;
    }
  }
  ctx->activeParaId = 0;
  ctx->activation = QW_TASK_ACTIVATING;
  code = qwInitParaResponseState(ctx, paraCount);
  if (TSDB_CODE_SUCCESS == code) {
    *pCreated = true;
  }

_return:
  if (clones != NULL) {
    for (int32_t i = 0; i < (int32_t)taosArrayGetSize(clones); ++i) {
      SSubplan* clone = *(SSubplan**)taosArrayGet(clones, i);
      nodesDestroyNode((SNode*)clone);
    }
  }
  taosArrayDestroy(clones);
  taosArrayDestroy(inputs);
  if (TSDB_CODE_SUCCESS != code) {
    bool primaryRegistered = ctx->pParas != NULL;
    qwDestroyPreparedParas(ctx);
    if (!primaryRegistered && *ppTask != NULL) qDestroyTask(*ppTask);
    *ppTask = NULL;
    if (*pSink != NULL) {
      dsDestroyDataSinker(*pSink);
      *pSink = NULL;
    }
    qwReleaseParaLeases(mgmt, ctx->admissionQueryId, ctx->admissionLeases);
    ctx->admissionQueryId = 0;
    ctx->admissionLeases = 0;
  }
  return code;
}

/*
 * Local tag-value shards for the stable join's tag producers.
 *
 * The tag scan is the producer: every shard owns the tags whose tag-equality value hashes into
 * its bucket. Each executor is a clone of the producer subplan carrying one extra tag condition
 * (bucket = ((tag % K) + K) % K), which the tag scan already knows how to evaluate; the input
 * range is the GROUP contract placeholder [i, i+1). A table's tag value is fixed, so a pair's
 * two tables land in the same bucket and each table is read by exactly one executor.
 */
static const SColumnNode* qwFindTagProducerGroupCol(const SSubplan* plan) {
  if (NULL == plan || NULL == plan->pNode ||
      QUERY_NODE_PHYSICAL_PLAN_TAG_SCAN != nodeType((const SNode*)plan->pNode)) {
    return NULL;
  }
  const STagScanPhysiNode* pScan = (const STagScanPhysiNode*)plan->pNode;
  if (NULL == pScan->pGroupTags || 0 == LIST_LENGTH(pScan->pGroupTags)) {
    return NULL;
  }
  SNode* pCol = nodesListGetNode(pScan->pGroupTags, 0);
  if (NULL == pCol || QUERY_NODE_COLUMN != nodeType(pCol)) {
    return NULL;
  }
  return (const SColumnNode*)pCol;
}

/* The plan carries ((tag % K) + K) % K = B with the bucket placeholder B = -1. A task that
 * splits replaces B with its bucket id; a task that does not split neutralises the marker
 * (see qwNeutralizeStbBucketCond) so an unpatched marker never filters. */
static bool qwStbBucketEqMatch(const SNode* pNode) {
  return NULL != pNode && QUERY_NODE_OPERATOR == nodeType(pNode) &&
         OP_TYPE_EQUAL == ((const SOperatorNode*)pNode)->opType &&
         NULL != ((const SOperatorNode*)pNode)->pLeft &&
         NULL != ((const SOperatorNode*)pNode)->pRight &&
         QUERY_NODE_OPERATOR == nodeType(((const SOperatorNode*)pNode)->pLeft) &&
         QUERY_NODE_VALUE == nodeType(((const SOperatorNode*)pNode)->pRight) &&
         -1 == ((const SValueNode*)((const SOperatorNode*)pNode)->pRight)->datum.i;
}

/* The marker is either the whole condition or one conjunct of the top-level AND. */
static SListCell* qwFindStbBucketCell(SSubplan* plan, SNode** ppRoot) {
  *ppRoot = NULL;
  if (NULL == plan) {
    return NULL;
  }
  if (qwStbBucketEqMatch(plan->pTagCond)) {
    *ppRoot = plan->pTagCond;
    return NULL;
  }
  if (NULL != plan->pTagCond && QUERY_NODE_LOGIC_CONDITION == nodeType(plan->pTagCond) &&
      LOGIC_COND_TYPE_AND == ((SLogicConditionNode*)plan->pTagCond)->condType &&
      NULL != ((SLogicConditionNode*)plan->pTagCond)->pParameterList) {
    SListCell* pCell = ((SLogicConditionNode*)plan->pTagCond)->pParameterList->pHead;
    for (; NULL != pCell; pCell = pCell->pNext) {
      if (qwStbBucketEqMatch(pCell->pNode)) {
        return pCell;
      }
    }
  }
  return NULL;
}

/* A freshly built comparison over the marker's left side. Rebuilding instead of editing the
 * value in place sidesteps whatever binding state the descheduled plan node carries. */
static SNode* qwBuildStbBucketCmp(const SNode* pLeft, EOperatorType op, int64_t value) {
  SOperatorNode* pOp = NULL;
  SValueNode*    pVal = NULL;
  SNode*         pLeftCopy = NULL;
  if (TSDB_CODE_SUCCESS != nodesMakeNode(QUERY_NODE_OPERATOR, (SNode**)&pOp) || NULL == pOp) {
    return NULL;
  }
  if (TSDB_CODE_SUCCESS != nodesMakeNode(QUERY_NODE_VALUE, (SNode**)&pVal) || NULL == pVal) {
    nodesDestroyNode((SNode*)pOp);
    return NULL;
  }
  if (TSDB_CODE_SUCCESS != nodesCloneNode((SNode*)pLeft, &pLeftCopy) || NULL == pLeftCopy) {
    nodesDestroyNode((SNode*)pOp);
    nodesDestroyNode((SNode*)pVal);
    return NULL;
  }
  pVal->node.resType.type = TSDB_DATA_TYPE_BIGINT;
  pVal->node.resType.bytes = sizeof(int64_t);
  pVal->translate = true;
  /*
   * The scalar reads the constant from typeData, which the node layer only derives while
   * deserialising a plan. A node built here at run time never takes that path, so fill both
   * fields; setting datum alone leaves typeData at zero and every bucket evaluates as 0.
   */
  if (TSDB_CODE_SUCCESS != nodesSetValueNodeValue(pVal, &value)) {
    nodesDestroyNode((SNode*)pOp);
    nodesDestroyNode((SNode*)pVal);
    return NULL;
  }
  pOp->opType = op;
  pOp->pLeft = pLeftCopy;
  pOp->pRight = (SNode*)pVal;
  pOp->node.resType.type = TSDB_DATA_TYPE_BOOL;
  pOp->node.resType.bytes = 1;
  return (SNode*)pOp;
}

/* A producer that keeps the serial plan must not run the unpatched marker. The bucket value
 * ((col % K) + K) % K is always non-negative, so turning the equality into ">= 0" keeps every
 * row while staying an ordinary comparison the tag filter evaluates. */
static void qwNeutralizeStbBucketCond(SSubplan* plan) {
  if (NULL == plan) {
    return;
  }
  SNode*     pRoot = NULL;
  SListCell* pCell = qwFindStbBucketCell(plan, &pRoot);
  SNode*     pEq = (NULL != pRoot) ? pRoot : (NULL != pCell ? pCell->pNode : NULL);
  if (NULL == pEq) {
    return;
  }
  SNode* pNew = qwBuildStbBucketCmp(((SOperatorNode*)pEq)->pLeft, OP_TYPE_GREATER_EQUAL, 0);
  if (NULL == pNew) {
    return;
  }
  if (NULL != pRoot) {
    plan->pTagCond = pNew;
  } else {
    pCell->pNode = pNew;
  }
  nodesDestroyNode(pEq);
}

static int32_t qwPatchStbBucketCond(SNode** ppTagCond, int32_t bucket) {
  if (NULL == ppTagCond || NULL == *ppTagCond) {
    return TSDB_CODE_INVALID_PARA;
  }
  SNode*     pEq = NULL;
  SNode*     pRoot = NULL;
  SListCell* pCell = NULL;
  if (qwStbBucketEqMatch(*ppTagCond)) {
    pEq = *ppTagCond;
    pRoot = *ppTagCond;
  } else if (QUERY_NODE_LOGIC_CONDITION == nodeType(*ppTagCond) &&
             LOGIC_COND_TYPE_AND == ((SLogicConditionNode*)*ppTagCond)->condType) {
    SNode*     pParam = NULL;
    SListCell* pCur = ((SLogicConditionNode*)*ppTagCond)->pParameterList->pHead;
    FOREACH(pParam, ((SLogicConditionNode*)*ppTagCond)->pParameterList) {
      if (qwStbBucketEqMatch(pParam)) {
        pEq = pParam;
        pCell = pCur;
        break;
      }
      if (NULL != pCur) {
        pCur = pCur->pNext;
      }
    }
  }
  if (NULL == pEq) {
    qError("local tag split: plan-attached bucket condition missing, cond:%p", (void*)*ppTagCond);
    return TSDB_CODE_INVALID_PARA;
  }
  SNode* pNew = qwBuildStbBucketCmp(((SOperatorNode*)pEq)->pLeft, OP_TYPE_EQUAL, bucket);
  if (NULL == pNew) {
    return TSDB_CODE_OUT_OF_MEMORY;
  }
  if (NULL != pRoot) {
    *ppTagCond = pNew;
  } else {
    pCell->pNode = pNew;
  }
  nodesDestroyNode(pEq);
  return TSDB_CODE_SUCCESS;
}

/*
 * The split decision belongs to preprocess, not to the executor creation: a producer that
 * cannot get its executor set must run the plain scan without the bucket marker, and the plan
 * has to say so before the task is built from it.
 */
static int32_t qwPreDecideStbTagSplit(QW_FPARAMS_DEF, SQWTaskCtx* ctx, SSubplan* plan, bool hasSubjobEndpoints) {
  if (NULL == ctx || NULL == plan) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (TASK_TYPE_HQUERY == ctx->taskType || ctx->paraDesc.inputType != PARA_EXEC_GROUP || !ctx->paraDesc.enabled) {
    return TSDB_CODE_SUCCESS;
  }
  if (NULL == qwFindTagProducerGroupCol(plan)) {
    return TSDB_CODE_SUCCESS;
  }
  /* The executor creator is skipped for these shapes; the plain scan must then not carry the
   * unpatched marker. */
  if (hasSubjobEndpoints || ctx->paraDesc.dynamicShards) {
    qwNeutralizeStbBucketCond(plan);
    return TSDB_CODE_SUCCESS;
  }
  int32_t paraCount = ctx->paraDesc.maxParaCount;
  int32_t taskCap = qwGetParaTaskLimit(mgmt);
  if (paraCount < 2 || paraCount > taskCap) {
    QW_TASK_DLOG("local tag split keeps the serial plan, planned:%d taskCap:%d", paraCount, taskCap);
    qwNeutralizeStbBucketCond(plan);
    return TSDB_CODE_SUCCESS;
  }
  int32_t granted = 0;
  int32_t code = qwReserveParaAdmission(mgmt, plan->id.queryId, paraCount, ctx->paraDesc.force, &granted);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  if (granted < paraCount) {
    qwReleaseParaLeases(mgmt, plan->id.queryId, granted);
    QW_TASK_DLOG("local tag split falls back to serial, planned:%d granted:%d", paraCount, granted);
    qwNeutralizeStbBucketCond(plan);
    return TSDB_CODE_SUCCESS;
  }
  ctx->admissionQueryId = plan->id.queryId;
  ctx->admissionLeases = granted;
  ctx->stbTagSplitApproved = true;
  return TSDB_CODE_SUCCESS;
}

static int32_t qwCreateLocalTagParaExecutors(QW_FPARAMS_DEF, SQWMsg* qwMsg, SQWTaskCtx* ctx, SSubplan* plan,
                                             qTaskInfo_t* ppTask, DataSinkHandle* pSink, char* sql, bool* pCreated) {
  if (ctx == NULL || plan == NULL || ppTask == NULL || *ppTask == NULL || pSink == NULL || *pSink == NULL ||
      pCreated == NULL || qwMsg == NULL || qwMsg->node == NULL) return TSDB_CODE_INVALID_PARA;
  *pCreated = false;
  if (TASK_TYPE_HQUERY == ctx->taskType || ctx->paraDesc.inputType != PARA_EXEC_GROUP || !ctx->paraDesc.enabled) {
    return TSDB_CODE_SUCCESS;
  }
  const SColumnNode* pTagCol = qwFindTagProducerGroupCol(plan);
  if (NULL == pTagCol) {
    return TSDB_CODE_SUCCESS;
  }
  /* The pre-admission task (and the plan tree owning pTagCol) is destroyed below, so keep the
   * tag name for the completion log instead of dereferencing the freed node. */
  char tagColName[TSDB_COL_NAME_LEN] = {0};
  tstrncpy(tagColName, pTagCol->colName, sizeof(tagColName));
  /* The executor set was granted before the task was built; without it the plan carries a
   * neutralised marker and runs as the plain serial scan. */
  if (!ctx->stbTagSplitApproved) {
    return TSDB_CODE_SUCCESS;
  }
  int32_t paraCount = ctx->paraDesc.maxParaCount;
  int32_t code = TSDB_CODE_SUCCESS;

  SArray* inputs = taosArrayInit(paraCount, sizeof(SQueryParaReq));
  SArray* clones = taosArrayInit(paraCount, POINTER_BYTES);
  if (NULL == inputs || NULL == clones) {
    code = terrno;
    goto _return;
  }
  for (int32_t i = 0; i < paraCount; ++i) {
    SQueryParaReq input = {.paraId = i, .inputShardId = i, .range.type = PARA_EXEC_GROUP};
    input.range.range.ordinal.begin = i;
    input.range.range.ordinal.end = i + 1;
    /* A contract placeholder: the real partition is the tag-value bucket in the condition. */
    input.range.tableListVersion = 1;
    code = tBuildQueryParaReqChecksum(&input);
    if (TSDB_CODE_SUCCESS != code || taosArrayPush(inputs, &input) == NULL) {
      if (TSDB_CODE_SUCCESS == code) code = terrno;
      goto _return;
    }
    SSubplan* clone = NULL;
    code = nodesCloneNode((SNode*)plan, (SNode**)&clone);
    if (TSDB_CODE_SUCCESS != code || NULL == clone || taosArrayPush(clones, &clone) == NULL) {
      if (TSDB_CODE_SUCCESS == code) code = terrno;
      nodesDestroyNode((SNode*)clone);
      goto _return;
    }
    code = qwPatchStbBucketCond(&clone->pTagCond, i);
    if (TSDB_CODE_SUCCESS != code) {
      goto _return;
    }
  }

  /* The pre-admission task supplied the plan shape; the per-para tasks replace it. */
  qDestroyTask(*ppTask);
  *ppTask = NULL;
  for (int32_t i = 0; i < paraCount; ++i) {
    SQueryParaReq* input = taosArrayGet(inputs, i);
    SSubplan*      clone = *(SSubplan**)taosArrayGet(clones, i);
    SExecTaskPara para = {.paraId = input->paraId,
                          .inputShardId = input->inputShardId,
                          .paraGeneration = 1,
                          .inputRange = input->range,
                          .createDataSink = false,
                          .localMergeHeader = ctx->nodeLocalMergeHeader != NULL ? ctx->nodeLocalMergeHeader
                                                                                : ctx->localMergeHeader,
                          .localMergeProducer = ctx->nodeLocalMergeProducer || ctx->localMergeHeader != NULL,
                          .localMergeMember = {.isTaskPara = true, .paraId = input->paraId}};
    qTaskInfo_t task = NULL;
    taosEnableMemPoolUsage(ctx->memPoolSession);
    code = qCreateExecTaskWithParam(qwMsg->node, mgmt->nodeId, tId, clone, &para, &task, NULL,
                                    qwMsg->msgInfo.compressMsg, sql, OPTR_EXEC_MODEL_BATCH, qwMsg->subEndPoints,
                                    ctx->explain);
    taosDisableMemPoolUsage();
    if (TSDB_CODE_SUCCESS != code || NULL == task) {
      if (NULL != task) qDestroyTask(task);
      *(SSubplan**)taosArrayGet(clones, i) = NULL;
      goto _return;
    }
    *(SSubplan**)taosArrayGet(clones, i) = NULL;  // executor owns the clone
    if (i == 0) {
      *ppTask = task;
      code = qwInitCompatParaCtx(QW_FPARAMS(), ctx, task, false);
      if (TSDB_CODE_SUCCESS == code) {
        SQWParaCtx** first = taosHashGet(ctx->pParas, &input->paraId, sizeof(input->paraId));
        if (first == NULL || *first == NULL) code = TSDB_CODE_QRY_TASK_CTX_NOT_EXIST;
        else {
          (*first)->inputShard = *input;
          (*first)->phase = QW_PARA_NEW;
          (*first)->queryInQueue = false;
        }
      }
    } else {
      code = qwAddParaCtx(QW_FPARAMS(), ctx, input, task);
    }
    if (TSDB_CODE_SUCCESS != code) {
      if (i > 0) qDestroyTask(task);
      goto _return;
    }
  }
  code = dsPrepareProducers(*pSink, paraCount);
  if (TSDB_CODE_SUCCESS != code) goto _return;
  for (int32_t i = 0; i < paraCount; ++i) {
    SQueryParaReq* input = taosArrayGet(inputs, i);
    SQWParaCtx** para = taosHashGet(ctx->pParas, &input->paraId, sizeof(input->paraId));
    if (NULL == para || NULL == *para ||
        TSDB_CODE_SUCCESS != (code = dsRegisterProducer(*pSink, input->paraId,
                                                        (DataSinkProducerHandle*)&(*para)->producer))) {
      if (TSDB_CODE_SUCCESS == code) code = TSDB_CODE_QRY_TASK_CTX_NOT_EXIST;
      goto _return;
    }
  }
  ctx->activeParaId = 0;
  ctx->activation = QW_TASK_ACTIVATING;
  code = qwInitParaResponseState(ctx, paraCount);
  if (TSDB_CODE_SUCCESS == code) {
    *pCreated = true;
    QW_TASK_DLOG("local tag split tag:'%s' hash buckets:%d", tagColName, paraCount);
  }

_return:
  taosArrayDestroy(inputs);
  if (clones != NULL) {
    for (int32_t i = 0; i < taosArrayGetSize(clones); ++i) {
      SSubplan* pClone = *(SSubplan**)taosArrayGet(clones, i);
      if (NULL != pClone) nodesDestroyNode((SNode*)pClone);
    }
    taosArrayDestroy(clones);
  }
  return code;
}

static int32_t qwCreateTableParaExecutors(QW_FPARAMS_DEF, SQWMsg* qwMsg, SQWTaskCtx* ctx, SSubplan* plan,
                                           qTaskInfo_t* ppTask, DataSinkHandle* pSink, char* sql, bool* pCreated) {
  if (ctx == NULL || plan == NULL || ppTask == NULL || *ppTask == NULL || pSink == NULL || *pSink == NULL ||
      pCreated == NULL) return TSDB_CODE_INVALID_PARA;
  *pCreated = false;
  if (TASK_TYPE_HQUERY == ctx->taskType) {
    QW_TASK_DLOG("%s", "high-priority query keeps the single-task plan");
    return TSDB_CODE_SUCCESS;
  }
  /*
   * A federated GROUP input is the external tag-value split: the plan has no
   * local table list to slice, so it takes the dedicated enumeration path
   * instead of the native table/group path below.
   */
  if (ctx->paraDesc.inputType == PARA_EXEC_GROUP && qwPlanHasFederatedScan(plan->pNode)) {
    return qwCreateExternalTagParaExecutors(QW_FPARAMS(), qwMsg, ctx, plan, ppTask, pSink, sql, pCreated);
  }
  if (ctx->paraDesc.inputType == PARA_EXEC_GROUP &&
      (NULL != qwFindTagProducerGroupCol(plan) ||
       (NULL != plan->pNode && QUERY_NODE_PHYSICAL_PLAN_TAG_SCAN == nodeType((const SNode*)plan->pNode)))) {
    return qwCreateLocalTagParaExecutors(QW_FPARAMS(), qwMsg, ctx, plan, ppTask, pSink, sql, pCreated);
  }
  if (qwPlanHasVirtualStableScan((const SNode*)plan->pNode)) {
    (void)qwServerSelectSingleInputTimeRange(ctx, plan, *ppTask);
  }
  if (qwPlanHasVirtualStableScan((const SNode*)plan->pNode) && ctx->paraDesc.inputType == PARA_EXEC_TABLE &&
      (ctx->paraDesc.inputMethod == PARA_METHOD_METADATA || ctx->paraDesc.inputMethod == PARA_METHOD_HASH)) {
    return qwCreateVirtualStableParaExecutors(QW_FPARAMS(), qwMsg, ctx, plan, ppTask, pSink, sql, pCreated);
  }
  if (ctx->paraDesc.inputType == PARA_EXEC_EXCHANGE) {
    return qwCreateExchangeParaExecutors(QW_FPARAMS(), qwMsg, ctx, plan, ppTask, pSink, sql, pCreated);
  }
  if (ctx->paraDesc.inputType == PARA_EXEC_TIME_RANGE) {
    return qwCreateTimeRangeParaExecutors(QW_FPARAMS(), qwMsg, ctx, plan, ppTask, pSink, sql, pCreated);
  }
  if (ctx->paraDesc.inputType == PARA_EXEC_BLOCK_RANGE) {
    return qwCreateBlockRangeParaExecutors(QW_FPARAMS(), qwMsg, ctx, plan, ppTask, pSink, sql, pCreated);
  }
  if ((!ctx->paraOutputShardsCapable && ctx->paraDesc.outputMode != OUTPUT_SHARD_NONE) || !ctx->paraDesc.enabled ||
      (ctx->paraDesc.inputType != PARA_EXEC_TABLE && ctx->paraDesc.inputType != PARA_EXEC_GROUP)) {
    return TSDB_CODE_SUCCESS;
  }
  if (qwMsg->subEndPoints != NULL && *qwMsg->subEndPoints != NULL && taosArrayGetSize(*qwMsg->subEndPoints) > 0) {
    QW_TASK_DLOG("skip table/group parallel executors with subjob endpoints:%d",
                 (int32_t)taosArrayGetSize(*qwMsg->subEndPoints));
    return TSDB_CODE_SUCCESS;
  }
  qwRefreshParaReadHandle(ctx, qwMsg);
  void*   tableList = NULL;
  int64_t scanNodeId = 0;
  int32_t code = qCreateParaTableListSnapshot(*ppTask, &scanNodeId, (void**)&tableList);
  if (code != TSDB_CODE_SUCCESS) {
    if (ctx->paraDesc.force) {
      QW_TASK_ELOG("forced table/group parallel execution has no immutable scan snapshot, code:%s", tstrerror(code));
      return code;
    }
    QW_TASK_DLOG("skip table/group parallel execution without immutable scan snapshot, code:%s", tstrerror(code));
    return TSDB_CODE_SUCCESS;
  }
  /*
   * A single-input TABLE candidate (one table, or one child table of a super table) cannot
   * produce more than one shard; reroute it to the time-range candidate using the snapshot
   * already taken here instead of taking a second snapshot before dispatch. Hinted plans have
   * serverSelectDimension=false and are never rerouted.
   */
  if (ctx->paraDesc.serverSelectDimension && ctx->paraDesc.inputType == PARA_EXEC_TABLE) {
    int32_t tableCount = 0;
    code = qGetParaTableListCount(tableList, &tableCount);
    if (code == TSDB_CODE_SUCCESS && tableCount <= 1) {
      qReleaseParaTableListSnapshot(tableList);
      ctx->paraDesc.inputType = PARA_EXEC_TIME_RANGE;
      ctx->paraDesc.inputMethod = PARA_METHOD_RANGE;
      ctx->paraDesc.durationDimension = false;
      plan->para.inputType = PARA_EXEC_TIME_RANGE;
      plan->para.inputMethod = PARA_METHOD_RANGE;
      plan->para.durationDimension = false;
      return qwCreateTimeRangeParaExecutors(QW_FPARAMS(), qwMsg, ctx, plan, ppTask, pSink, sql, pCreated);
    }
  }
  code = qwAcquirePreprocessSnapshot(mgmt, ctx, tableList);
  if (code != TSDB_CODE_SUCCESS) {
    qReleaseParaTableListSnapshot(tableList);
    return code;
  }
  code = qwValidatePreprocessSnapshotForTableList(mgmt, ctx, tableList);
  if (code != TSDB_CODE_SUCCESS) {
    qReleaseParaTableListSnapshot(tableList);
    return code;
  }
  int32_t groupCount = 0;
  code = qGetParaTableListGroupCount(tableList, &groupCount);
  if (code != TSDB_CODE_SUCCESS) {
    qReleaseParaTableListSnapshot(tableList);
    return code;
  }
  /*
   * Server-side dimension choice for auto plans. A TABLE candidate with more than one immutable
   * tag group and a group-ordered scan is strictly better as GROUP shards: every shard owns whole
   * groups and the hash sink still routes by group key. A user-specified dimension never enters
   * this path because serverSelectDimension is false for hinted plans.
   */
  if (ctx->paraDesc.serverSelectDimension && ctx->paraDesc.inputType == PARA_EXEC_TABLE && groupCount > 1 &&
      qwPlanScanGroupSort(plan->pNode)) {
    QW_TASK_DLOG("server selects GROUP dimension over TABLE, groups:%d", groupCount);
    ctx->paraDesc.inputType = PARA_EXEC_GROUP;
    plan->para.inputType = PARA_EXEC_GROUP;
  }
  int32_t groupRangeChoice = qwServerSelectGroupBoundedTimeRange(ctx, plan, *ppTask);
  if (groupRangeChoice < 0) {
    /*
     * A group-ordered table list cannot be cut and TIME has no window.  Block
     * ranges are row-wise (hash-partitioned blocks), so try them before
     * keeping the single task.
     */
    QW_TASK_DLOG("%s", "group-ordered TABLE candidate has no bounded time range; trying block ranges");
    qReleaseParaTableListSnapshot(tableList);
    ctx->paraDesc.inputType = PARA_EXEC_BLOCK_RANGE;
    ctx->paraDesc.inputMethod = PARA_METHOD_RANGE;
    ctx->paraDesc.durationDimension = false;
    ctx->paraDesc.fileSetDimension = false;
    plan->para.inputType = PARA_EXEC_BLOCK_RANGE;
    plan->para.inputMethod = PARA_METHOD_RANGE;
    plan->para.durationDimension = false;
    plan->para.fileSetDimension = false;
    bool    blockCreated = false;
    int32_t blockCode = qwCreateBlockRangeParaExecutors(QW_FPARAMS(), qwMsg, ctx, plan, ppTask, pSink, sql,
                                                        &blockCreated);
    *pCreated = blockCreated;
    if (TSDB_CODE_SUCCESS != blockCode) {
      QW_TASK_ELOG("block-range fallback failed, code:%s", tstrerror(blockCode));
      return blockCode;
    }
    if (blockCreated) {
      return TSDB_CODE_SUCCESS;
    }
    return ctx->paraDesc.force ? TSDB_CODE_QRY_TASK_STATUS_ERROR : TSDB_CODE_SUCCESS;
  }
  if (groupRangeChoice > 0) {
    qReleaseParaTableListSnapshot(tableList);
    return qwCreateTimeRangeParaExecutors(QW_FPARAMS(), qwMsg, ctx, plan, ppTask, pSink, sql, pCreated);
  }
  int32_t inputCount = 0;
  code = ctx->paraDesc.inputType == PARA_EXEC_GROUP ? qGetParaTableListGroupCount(tableList, &inputCount)
                                                      : qGetParaTableListCount(tableList, &inputCount);
  if (code != TSDB_CODE_SUCCESS) {
    qReleaseParaTableListSnapshot(tableList);
    return code;
  }
  uint64_t queryId = plan->id.queryId;
  ELocalMergeScope localMergeScope = ctx->paraDesc.localMergeScope;
  int32_t localMergeFunctionId = ctx->paraDesc.localMergeFunctionId;
  /*
   * The plan carries the requested upper bound, not the answer. How many execution parallelism
   * copies this node actually runs depends on what it can serve: clamp by the candidate inputs
   * first (asking for more paras than there are tables/groups would only create empty shards),
   * then let the per-task cap shrink it further. The candidates are then partitioned into exactly
   * the granted count below.
   */
  int32_t requestedParas = ctx->paraDesc.maxParaCount;
  if (requestedParas <= 0) {
    // 0 means "this node decides": use this node's execution capability as the request.
    requestedParas = qwGetParaTaskLimit(mgmt);
  }
  /* A wide grouped-key domain duplicates its group table per producer; see the time-range path. */
  bool wideGroupDomain = qwGroupKeyDomainIsWide((SReadHandle*)qwMsg->node, plan, *ppTask);
  requestedParas = qwClampSuperScanParaRequest(plan->pNode, mgmt, requestedParas, wideGroupDomain);
  int32_t paraCount = TMIN(inputCount, requestedParas);
  QW_TASK_DLOG("table/group parallel count, inputType:%d, inputs:%d, requested:%d, assigned:%d",
               ctx->paraDesc.inputType, inputCount, requestedParas, paraCount);
  if (inputCount <= 0) {
    if (ctx->paraDesc.force) {
      QW_TASK_ELOG("table/group parallel plan has no candidate input, inputType:%d", ctx->paraDesc.inputType);
    } else {
      QW_TASK_DLOG("table/group parallel plan has no candidate input, inputType:%d", ctx->paraDesc.inputType);
    }
    qReleaseParaTableListSnapshot(tableList);
    return ctx->paraDesc.force ? TSDB_CODE_QRY_TASK_STATUS_ERROR : TSDB_CODE_SUCCESS;
  }
  if (paraCount <= 1) {
    if (tableList != NULL) qReleaseParaTableListSnapshot(tableList);
    return TSDB_CODE_SUCCESS;
  }

  int32_t grantedParas = 0;
  code = qwReserveParaAdmission(mgmt, queryId, paraCount, ctx->paraDesc.force, &grantedParas);
  if (code != TSDB_CODE_SUCCESS) {
    qReleaseParaTableListSnapshot(tableList);
    return code;
  }
  if (grantedParas <= 0) {
    // Not a single lease: keep the existing single-task plan instead of failing the query.
    QW_TASK_DLOG("no admission lease for table/group parallel execution, requested:%d, fall back to a single para",
                 paraCount);
    qwReleaseParaLeases(mgmt, queryId, grantedParas);
    qReleaseParaTableListSnapshot(tableList);
    return TSDB_CODE_SUCCESS;
  }
  if (grantedParas != paraCount) {
    // Fewer leases than asked for: use them all by re-partitioning the candidates into that count.
    // This is the over-limit-hint fallback: the hint is invalid and the node cap wins.
    QW_TASK_DLOG("table/group parallel count reduced by admission, requested:%d, granted:%d", paraCount,
                 grantedParas);
    paraCount = grantedParas;
  }
  if (paraCount <= 1) {
    // One execution parallelism is the compatibility case, served by the single-para path.
    qwReleaseParaLeases(mgmt, queryId, grantedParas);
    qReleaseParaTableListSnapshot(tableList);
    return TSDB_CODE_SUCCESS;
  }
  ctx->admissionQueryId = queryId;
  ctx->admissionLeases = grantedParas;

  SArray* inputs = taosArrayInit(paraCount, sizeof(SQueryParaReq));
  SArray* clones = taosArrayInit(paraCount, POINTER_BYTES);
  if (inputs == NULL || clones == NULL) {
    taosArrayDestroy(inputs);
    taosArrayDestroy(clones);
    qwReleaseParaLeases(mgmt, ctx->admissionQueryId, ctx->admissionLeases);
    ctx->admissionQueryId = 0;
    ctx->admissionLeases = 0;
    qReleaseParaTableListSnapshot(tableList);
    return terrno;
  }
  if (localMergeScope == LOCAL_MERGE_TASK_PARAS && localMergeFunctionId > 0) {
    code = qCreateTaskParaLocalMerge(queryId, cId, localMergeFunctionId, paraCount, &ctx->localMergeHeader);
    if (code != TSDB_CODE_SUCCESS) {
      taosArrayDestroy(clones);
      taosArrayDestroy(inputs);
      qwReleaseParaLeases(mgmt, ctx->admissionQueryId, ctx->admissionLeases);
      ctx->admissionQueryId = 0;
      ctx->admissionLeases = 0;
      qReleaseParaTableListSnapshot(tableList);
      return code;
    }
  }
  code = TSDB_CODE_SUCCESS;
  for (int32_t i = 0; i < paraCount; ++i) {
    SQueryParaReq input = {.paraId = i, .inputShardId = i};
    input.range.type = ctx->paraDesc.inputType;
    input.range.tableListVersion = ctx->snapshot.tableListVersion;
    input.range.range.ordinal.begin = i * inputCount / paraCount;
    input.range.range.ordinal.end = (i + 1) * inputCount / paraCount;
    if (input.range.range.ordinal.end < input.range.range.ordinal.begin) {
      code = TSDB_CODE_QRY_INVALID_INPUT;
      goto _return;
    }
    code = tBuildQueryParaReqChecksum(&input);
    if (code != TSDB_CODE_SUCCESS || taosArrayPush(inputs, &input) == NULL) {
      if (TSDB_CODE_SUCCESS == code) {
        code = terrno;
      }
      goto _return;
    }
    SSubplan* clone = NULL;
    code = nodesCloneNode((SNode*)plan, (SNode**)&clone);
    if (code != TSDB_CODE_SUCCESS || clone == NULL || taosArrayPush(clones, &clone) == NULL) {
      if (code == TSDB_CODE_SUCCESS) code = terrno;
      nodesDestroyNode((SNode*)clone);
      goto _return;
    }
  }

  /* The pre-admission task supplied the scan range and the table-list snapshot; it is replaced by
   * one task per granted para. The sink outlives it -- it was built from the plan node by
   * createExecTask() and is destroyed explicitly -- so every para keeps publishing into it, with
   * no dispatcher to swap out. */
  qDestroyTask(*ppTask);
  *ppTask = NULL;

  for (int32_t i = 0; i < paraCount; ++i) {
    SQueryParaReq* input = taosArrayGet(inputs, i);
    SSubplan* clone = *(SSubplan**)taosArrayGet(clones, i);
    SLocalMergeMemberIdentity localMergeMember = ctx->nodeLocalMergeProducer
                                                     ? ctx->nodeLocalMergeMember
                                                     : (SLocalMergeMemberIdentity){.isTaskPara = true,
                                                                                   .paraId = input->paraId};
    SExecTaskPara para = {.paraId = input->paraId,
                          .inputShardId = input->inputShardId,
                          .paraGeneration = 1,
                          .inputRange = input->range,
                          .createDataSink = false,
                          .localMergeHeader = ctx->nodeLocalMergeHeader != NULL ? ctx->nodeLocalMergeHeader
                                                                                  : ctx->localMergeHeader,
                          .localMergeProducer = ctx->nodeLocalMergeProducer || ctx->localMergeHeader != NULL,
                          .localMergeMember = localMergeMember};
    code = qCreateParaScanTableListSlice(tableList, scanNodeId, &input->range, (void**)&para.pScanSlices);
    if (code != TSDB_CODE_SUCCESS) {
      *(SSubplan**)taosArrayGet(clones, i) = NULL;
      nodesDestroyNode((SNode*)clone);
      goto _return;
    }
    qTaskInfo_t task = NULL;
    if (!ctx->blockTransfer) {
      taosEnableMemPoolUsage(ctx->memPoolSession);
    }
    /* The sink already exists and outlives the pre-admission task, so no para builds another. */
    code = qCreateExecTaskWithParam(qwMsg->node, mgmt->nodeId, tId, clone, &para, &task, NULL,
                                    qwMsg->msgInfo.compressMsg, sql, OPTR_EXEC_MODEL_BATCH, qwMsg->subEndPoints,
                                    ctx->explain);
    if (!ctx->blockTransfer) {
      taosDisableMemPoolUsage();
    }
    if (code != TSDB_CODE_SUCCESS || task == NULL) {
      if (task != NULL) qDestroyTask(task);
      if (task == NULL) qDestroyParaScanTableListSlices(para.pScanSlices);
      *(SSubplan**)taosArrayGet(clones, i) = NULL;
      goto _return;
    }
    *(SSubplan**)taosArrayGet(clones, i) = NULL;  // executor owns the clone
    if (i == 0) {
      *ppTask = task;
      code = qwInitCompatParaCtx(QW_FPARAMS(), ctx, task, false);
      if (code == TSDB_CODE_SUCCESS) {
        SQWParaCtx** first = taosHashGet(ctx->pParas, &input->paraId, sizeof(input->paraId));
        if (first == NULL || *first == NULL) code = TSDB_CODE_QRY_TASK_CTX_NOT_EXIST;
        else {
          (*first)->inputShard = *input;
          (*first)->phase = QW_PARA_NEW;
          (*first)->queryInQueue = false;
        }
      }
    } else {
      code = qwAddParaCtx(QW_FPARAMS(), ctx, input, task);
    }
    if (code != TSDB_CODE_SUCCESS) {
      if (i > 0) qDestroyTask(task);
      goto _return;
    }
  }
  code = dsPrepareProducers(*pSink, paraCount);
  if (code != TSDB_CODE_SUCCESS) goto _return;
  for (int32_t i = 0; i < paraCount; ++i) {
    SQueryParaReq* input = taosArrayGet(inputs, i);
    SQWParaCtx** para = taosHashGet(ctx->pParas, &input->paraId, sizeof(input->paraId));
    if (para == NULL || *para == NULL ||
        (code = dsRegisterProducer(*pSink, input->paraId, (DataSinkProducerHandle*)&(*para)->producer)) !=
            TSDB_CODE_SUCCESS) {
      if (code == TSDB_CODE_SUCCESS) code = TSDB_CODE_QRY_TASK_CTX_NOT_EXIST;
      goto _return;
    }
  }
  ctx->activeParaId = 0;
  ctx->activation = QW_TASK_ACTIVATING;
  code = qwInitParaResponseState(ctx, paraCount);
  if (code != TSDB_CODE_SUCCESS) goto _return;
  *pCreated = true;

_return:
  for (int32_t i = 0; i < (int32_t)taosArrayGetSize(clones); ++i) {
    SSubplan* clone = *(SSubplan**)taosArrayGet(clones, i);
    nodesDestroyNode((SNode*)clone);
  }
  taosArrayDestroy(clones);
  taosArrayDestroy(inputs);
  if (TSDB_CODE_SUCCESS == code && *pCreated) {
    ctx->pParaTableList = tableList;
    ctx->paraScanNodeId = scanNodeId;
    tableList = NULL;
  }
  qReleaseParaTableListSnapshot(tableList);
  if (code != TSDB_CODE_SUCCESS) {
    bool primaryRegistered = ctx->pParas != NULL;
    qwDestroyPreparedParas(ctx);
    if (!primaryRegistered && *ppTask != NULL) qDestroyTask(*ppTask);
    *ppTask = NULL;
    if (*pSink != NULL) {
      dsDestroyDataSinker(*pSink);
      *pSink = NULL;
    }
    qwReleaseParaLeases(mgmt, ctx->admissionQueryId, ctx->admissionLeases);
    ctx->admissionQueryId = 0;
    ctx->admissionLeases = 0;
  }
  return code;
}

// Caller holds ctx->lock. EOF only ends data production; the query/fetch owners
// must leave their phases before the sink can be destroyed. The last owner to
// leave performs deferred cleanup under the same lock used for phase admission.
static void qwFreeCompletedSink(QW_FPARAMS_DEF, SQWTaskCtx *ctx) {
  if (!atomic_load_8((int8_t *)&ctx->queryEnd) || qwKeepTaskAlive(ctx) || !ctx->sinkHandle) {
    return;
  }

  /*
   * Several CQUERY handlers can be finishing in parallel and one of them may set queryEnd while
   * the others still hold the sink through their producers. refCount tracks those handlers, so
   * the last one to leave releases the sink from its post-phase path.
   */
  if (atomic_load_32(&ctx->refCount) > 0) {
    QW_TASK_DLOG("defer completed sink release while handlers are running, refCount:%d",
                 atomic_load_32(&ctx->refCount));
    return;
  }

  if (QW_QUERY_RUNNING(ctx) || QW_FETCH_RUNNING(ctx) || QW_QUICK_FETCH_RUNNING(ctx)) {
    QW_TASK_DLOG("defer completed sink release, phase:%s, fetch:%d, quickFetch:%d, sinkHandle:%p",
                 qwPhaseStr(QW_GET_PHASE(ctx)), QW_FETCH_RUNNING(ctx),
                 QW_QUICK_FETCH_RUNNING(ctx), ctx->sinkHandle);
    return;
  }

  QW_TASK_DLOG("release completed sink, phase:%s, sinkHandle:%p",
               qwPhaseStr(QW_GET_PHASE(ctx)), ctx->sinkHandle);
  /* Leftover handed-over blocks are returned to their producer pools through blockReturnLock. */
  QW_LOCK(QW_WRITE, &ctx->blockReturnLock);
  qwFreeSinkHandle(ctx);
  QW_UNLOCK(QW_WRITE, &ctx->blockReturnLock);
}


int32_t qwProcessHbLinkBroken(SQWorker *mgmt, SQWMsg *qwMsg, SSchedulerHbReq *req) {
  int32_t         code = 0;
  SSchedulerHbRsp rsp = {0};
  SQWSchStatus   *sch = NULL;

  QW_ERR_RET(qwAcquireScheduler(mgmt, req->clientId, QW_READ, &sch));

  QW_LOCK(QW_WRITE, &sch->hbConnLock);

  sch->hbBrokenTs = taosGetTimestampMs();

  if (qwMsg->connInfo.handle == sch->hbConnInfo.handle) {
    tmsgReleaseHandle(&sch->hbConnInfo, TAOS_CONN_SERVER, 0);
    sch->hbConnInfo.handle = NULL;
    sch->hbConnInfo.ahandle = NULL;

    QW_DLOG("release hb handle due to connection broken, handle:%p", qwMsg->connInfo.handle);
  } else {
    QW_DLOG("ignore hb connection broken, handle:%p, currentHandle:%p", qwMsg->connInfo.handle, sch->hbConnInfo.handle);
  }

  QW_UNLOCK(QW_WRITE, &sch->hbConnLock);

  qwReleaseScheduler(QW_READ, mgmt);

  QW_RET(code);
}

int32_t qwHandleTaskComplete(QW_FPARAMS_DEF, SQWTaskCtx *ctx) {
  qTaskInfo_t taskHandle = ctx->taskHandle;
  int32_t     code = TSDB_CODE_SUCCESS;

  QW_ERR_JRET(qwCompleteNodeLocalMergeMember(ctx));

  if ((TASK_TYPE_QUERY == ctx->taskType || TASK_TYPE_HQUERY == ctx->taskType) && taskHandle) {
    // Para executors publish their terminal snapshot in qwMarkParaFinished,
    // which runs after this single-executor completion path returns.
    if (ctx->explain && !ctx->explainRsped && NULL == ctx->pExplainParaSet) {
      QW_ERR_JRET(qwSendExplainResponse(QW_FPARAMS(), ctx));
    }

    if (!ctx->needFetch) {
      QW_SINK_ENABLE_MEMPOOL(ctx);
      dsGetDataLength(ctx->sinkHandle, &ctx->affectedRows, NULL, NULL);
      QW_SINK_DISABLE_MEMPOOL(ctx);
    }
  }

_return:

  // Keep-alive predicate (two-pass noQuickFree / dynamicTask) + 3.0's plan-level
  // delayFreeTask both delay the completion free.
  if ((!qwKeepTaskAlive(ctx)) && !ctx->delayFreeTask && (!ctx->explain || ctx->explainRsped)) {
    qwFreeTaskHandle(ctx);
  }

  return code;
}

static int32_t qwSendQueryRsp(QW_FPARAMS_DEF, int32_t msgType, SQWTaskCtx *ctx, int32_t rspCode, bool quickRsp) {
  if ((!quickRsp) || (QUERY_RSP_POLICY_QUICK == tsQueryRspPolicy && !QW_IS_SCALAR_SUBQ(ctx))) {
    if (!ctx->localExec) {
      QW_ERR_RET(qwBuildAndSendQueryRsp(msgType, &ctx->ctrlConnInfo, rspCode, ctx));
      QW_TASK_DLOG("query msg rsped, handle:%p, code:%x - %s", ctx->ctrlConnInfo.handle, rspCode, tstrerror(rspCode));
    }

    ctx->lastAckTs = taosGetTimestampSec();
    ctx->queryRsped = true;
  }

  return TSDB_CODE_SUCCESS;
}

/* The merge handoff changes the execution shape of the root operator. Joins and external windows
 * depend on their original shape (co-partition exchange, subquery context); marking them for
 * transfer made join queries many times slower and broke the external window task context. They
 * keep the ordinary path; the result merge targets projections and aggregates. */
static bool qwPlanHasMergeUnsafeNode(const SPhysiNode *pNode) {
  if (pNode == NULL) {
    return false;
  }
  switch (nodeType(pNode)) {
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_SEQ_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_STREAM_SCAN: {
      const STableScanPhysiNode *pScan = (const STableScanPhysiNode *)pNode;
      if (pScan->pAlignCols != NULL || pScan->alignSeedMode != 0 || pScan->alignSourceRange) {
        return true;
      }
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_VIRTUAL_TABLE_SCAN: {
      const SVirtualScanPhysiNode *pScan = (const SVirtualScanPhysiNode *)pNode;
      if (pScan->pAlignCols != NULL) {
        return true;
      }
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_PROJECT: {
      const SProjectPhysiNode *pProject = (const SProjectPhysiNode *)pNode;
      if (pProject->timeAlignProject || pProject->timeAlignOutputOrder) {
        return true;
      }
      break;
    }
    // A grouped aggregate publishes one block per group. Its block identity is part of
    // the downstream merge contract, so the handed-off column-slot builder (which does
    // not re-check that identity) must not coalesce it. The ordinary result builder
    // still merges blocks of the same group and seals on a group change.
    case QUERY_NODE_PHYSICAL_PLAN_HASH_AGG: {
      const SAggPhysiNode *pAgg = (const SAggPhysiNode *)pNode;
      if (NULL != pAgg->pGroupKeys && LIST_LENGTH(pAgg->pGroupKeys) > 0) {
        return true;
      }
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_PARTITION:
    case QUERY_NODE_PHYSICAL_PLAN_HASH_JOIN:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_JOIN:
    case QUERY_NODE_PHYSICAL_PLAN_HASH_EXTERNAL:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_EXTERNAL:
    // Ordered windows rely on a global sort/boundary that the transfer shape disturbs; the
    // interval cases (W1/W2) are excluded with the rest for one rule, their gain is scan
    // parallelism rather than the result merge.
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_SESSION:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_STATE:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_EVENT:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_COUNT:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_INTERVAL:
      return true;
    default:
      break;
  }
  for (int32_t i = 0;; ++i) {
    const SPhysiNode *pChild = (const SPhysiNode *)nodesListGetNode(pNode->pChildren, i);
    if (pChild == NULL) {
      break;
    }
    if (qwPlanHasMergeUnsafeNode(pChild)) {
      return true;
    }
  }
  return false;
}

static bool qwApplyMergeHandoff(SSubplan *plan) {
  if (plan == NULL || plan->pNode == NULL || plan->localBlockExchange || plan->processOneBlock) {
    return false;
  }
  if (tsQueryResultMergeBytes <= 0) {
    return false;
  }
  bool             selfOutput = plan->para.enabled && plan->para.selfOutputValid;
  EOutputShardMode sinkMode = selfOutput ? plan->para.selfOutputMode
                                         : (PARA_EXEC_EXCHANGE == plan->para.inputType ? OUTPUT_SHARD_NONE
                                                                                        : plan->para.outputMode);
  bool ok = OUTPUT_SHARD_NONE == sinkMode && qNodeSupportsBlockHandoff(nodeType(plan->pNode)) &&
            !qwPlanHasMergeUnsafeNode((const SPhysiNode *)plan->pNode);
  if (!ok) {
    return false;
  }
  plan->pNode->blockHandoff = BLOCK_HANDOFF_TRANSFER;
  return true;
}

// Transfers one direct executor block to a local dispatcher. The dispatcher owns the
// block after a successful call and uses its own block and row watermarks for backpressure.
//
// The block goes in with the identity of the task that owns the pool it came from. That is the only
// way home it will ever have: the sink hands the block on to a consumer in another task, and the
// consumer can name its producer only through those ids.
static int32_t qwServeLocalShardFetches(SQWorker *mgmt, uint64_t sId, uint64_t qId, uint64_t cId, uint64_t tId,
                                        int64_t rId, int32_t eId, SQWTaskCtx *ctx);

typedef struct SQWBlockPutParam {
  SQWTaskCtx*       ctx;
  // The executor that owns the block's pool: the active para's task when a parallel plan hands
  // blocks over, the task itself otherwise. The sink returns the block straight here, without a
  // scheduler lookup, so a producer thread never has to take another task's lock to recycle it.
  qTaskInfo_t            taskHandle;
  // The sink's per-producer entry when it has one. A routed sink (the sharder) refuses a put that
  // does not name its producer, so handing a block over has to go through the same entry the
  // copying path already uses.
  DataSinkProducerHandle producer;
  SLocalBlockOrigin      origin;
  bool                   putOnce;
  /* Set once this execution's first output has been reported: later puts of the same execution
   * do not need the para-state hash lookup to know the report already went out. */
  bool                   paraReadyReported;
  /* Needed to report a para's first output from inside the handoff callback: that report is what
   * releases the query response, and waiting for the exec call to return delays every client's
   * first fetch by the length of the first exec call. */
  SQWorker* mgmt;
  uint64_t  sId;
  uint64_t  qId;
  uint64_t  cId;
  uint64_t  tId;
  int64_t   rId;
  int32_t   eId;
} SQWBlockPutParam;

// Gives a block back to the execution that produced it, before a put takes ownership: a handed-over
// block goes home to its producer's pool, a detached result goes back into its result-list slot.
// Only a block that never belonged to an execution -- one the pre-reducer materialized -- is
// destroyed. Querying the pool is also what a parallel producer expects: the block is reused
// instead of being allocated again by the next round.
static void qwReleaseUnqueuedLocalBlock(SQWTaskCtx* ctx, qTaskInfo_t owner, SSDataBlock* block, bool borrowed,
                                        int32_t slot) {
  if (borrowed) {
    qReturnHandoffBlock(owner, block);
  } else if (slot < 0 || qRestoreExecTaskResultBlock(owner, slot, block) != TSDB_CODE_SUCCESS) {
    blockDataDestroy(block);
  }
}

// Put one block into this task's sink. `origin` names the execution whose pool owns the block; NULL
// means the pre-reducer materialized it, so the sink is its only holder and releases it itself.
// Ownership moves only when the put succeeds: on failure the caller still owns `block` and releases
// it through qwReleaseUnqueuedLocalBlock().
static int32_t qwPutLocalBlock(SQWBlockPutParam* pPut, SSDataBlock* block, const SLocalBlockOrigin* origin,
                               bool* more) {
  SQWTaskCtx* ctx = pPut->ctx;
  int64_t     rows = block->info.rows;
  int32_t     code = TSDB_CODE_SUCCESS;
  SInputData  inputData = {.pData = block,
                           .pStreamDataInserterInfo = NULL,
                           // A materialized block came from no execution pool, so naming one would let
                           // the sink recycle it into the wrong pool. A handed-over block names the
                           // task that owns it, falling back to this task's own handle.
                           .pTask = origin != NULL ? (pPut->taskHandle != NULL ? pPut->taskHandle : ctx->taskHandle)
                                                   : NULL,
                           .pOrigin = origin,
                           .handedOff = true};
  QW_SINK_ENABLE_MEMPOOL(ctx);
  code = NULL != pPut->producer ? dsPutDataBlockByProducer(pPut->producer, &inputData, more)
                                : dsPutDataBlock(ctx->sinkHandle, &inputData, more);
  QW_SINK_DISABLE_MEMPOOL(ctx);
  static int8_t latState = -1;
  if (latState < 0) {
    latState = getenv("TSDB_FETCH_LAT") != NULL ? 1 : 0;
  }
  if (latState == 1) {
    qDebug("PUT ts=%" PRId64 " tid=%" PRId64 " para=%d rows=%" PRId64 " cont=%d", (int64_t)taosGetTimestampUs(),
          (int64_t)taosGetSelfPthreadId(), pPut->origin.paraId, rows, (int32_t)(more != NULL && *more));
  }
  if (code != TSDB_CODE_SUCCESS) {
    qError("put local result block into sink failed, task:%p, rows:%" PRId64 ", code:%x - %s", ctx->taskHandle,
           rows, code, tstrerror(code));
  }
  return code;
}

/*
 * Feed one produced block through the subquery pre-reducer, then into the sink.
 * The reducer decides what the consumer gets: the input untouched, a reduced output only (the input
 * is consumed), a reduced output followed by the input, or nothing at all. `direct` says the
 * executor lent the block to this call; false means it is still in the executor's result list and is
 * detached before the put.
 */
static int32_t qwProcessLocalBlockParam(SQWBlockPutParam* pPut, SSDataBlock* input, bool direct, bool* more) {
  SQWTaskCtx*           ctx = pPut->ctx;
  EQWSubQPreprocAction action = QW_SUBQ_PREPROC_PASS;
  SSDataBlock*          output = NULL;
  bool                  owned = false;
  bool                  passInput = true;
  bool                  outputMore = true;
  bool                  inputMore = true;
  int32_t               code = TSDB_CODE_SUCCESS;

  if (ctx->pSubQPreproc) {
    code = qwSubQPreprocProcess(ctx->pSubQPreproc, input, &action, &output, &owned);
    passInput = action == QW_SUBQ_PREPROC_PASS || action == QW_SUBQ_PREPROC_EMIT_AND_PASS;
  }
  if (TSDB_CODE_SUCCESS == code && output != NULL) {
    // A materialized output has no execution to go back to, so the sink is its only holder.
    code = qwPutLocalBlock(pPut, output, NULL, &outputMore);
    if (TSDB_CODE_SUCCESS != code) {
      blockDataDestroy(output);
    }
  }
  if (TSDB_CODE_SUCCESS == code && passInput) {
    int32_t slot = -1;
    if (!direct) {
      code = qDetachExecTaskResultBlock(pPut->taskHandle, input, &slot);
    }
    if (TSDB_CODE_SUCCESS == code) {
      code = qwPutLocalBlock(pPut, input, &pPut->origin, &inputMore);
    }
    if (TSDB_CODE_SUCCESS == code && ctx->sinkCopiesInput) {
      /*
       * The sink copied this block's rows into its own batches and does not own the block. Give
       * it back to the producer's pool right here: the executor's next round refills from the
       * same pool, and a wrong ownership assumption here leaks one block per put.
       */
      int64_t dbgT0 = taosGetTimestampUs();
      qReturnHandoffBlock(pPut->taskHandle, input);
      ctx->dbgReturnUs += taosGetTimestampUs() - dbgT0;
    }
    if (TSDB_CODE_SUCCESS != code && (direct || slot >= 0)) {
      qwReleaseUnqueuedLocalBlock(ctx, pPut->taskHandle, input, direct, slot);
    }
  } else if (direct) {
    // The reducer consumed the input (it emitted from it, or dropped it); the executor lent us the
    // block, so it goes home instead of being freed here. This also covers a failed output put: the
    // input's rows were already merged into the reducer's own block.
    qReturnHandoffBlock(pPut->taskHandle, input);
  }
  if (TSDB_CODE_SUCCESS == code && action == QW_SUBQ_PREPROC_EARLY_STOP) {
    ctx->subQEarlyStop = true;
  }
  *more = TSDB_CODE_SUCCESS == code && !ctx->subQEarlyStop && outputMore && inputMore;
  return code;
}

int32_t qwProcessLocalBlock(SQWTaskCtx* ctx, SSDataBlock* input, bool direct, bool* more) {
  if (NULL == ctx || NULL == input || NULL == more || NULL == ctx->sinkHandle) {
    QW_ERR_RET(TSDB_CODE_QRY_INVALID_INPUT);
  }
  SQWBlockPutParam put = {.ctx = ctx, .taskHandle = ctx->taskHandle, .origin = {.paraId = ctx->activeParaId}};
  return qwProcessLocalBlockParam(&put, input, direct, more);
}

static int32_t qwPutLocalResultBlock(void* param, SSDataBlock* pRes, bool* pContinue) {
  SQWBlockPutParam* pPut = param;
  SQWTaskCtx*       ctx = pPut == NULL ? NULL : pPut->ctx;

  if (NULL == ctx || NULL == pRes || NULL == pContinue || NULL == ctx->sinkHandle) {
    QW_ERR_RET(TSDB_CODE_QRY_INVALID_INPUT);
  }

  static int8_t traceState = -1; /* 1 = enabled, 0 = disabled, -1 = not probed yet */
  if (traceState < 0) {
    traceState = getenv("TSDB_TRACE_TASK_TIME") != NULL ? 1 : 0;
  }
  bool    traceTime = traceState == 1;
  int64_t putT0 = traceTime ? taosGetTimestampUs() : 0;
  int32_t code = qwProcessLocalBlockParam(pPut, pRes, true, pContinue);
  if (TSDB_CODE_SUCCESS != code) {
    QW_ERR_RET(code);
  }
  if (traceTime) {
    ctx->dbgSinkPutUs += taosGetTimestampUs() - putT0;
  }

  pPut->putOnce = true;
  /* The query response is gated on every para's first output. Report it here, on the output
   * itself: the later report after qExecTaskOpt returns is a whole first exec call late, and the
   * client cannot fetch anything before that response. */
  if (!pPut->paraReadyReported && (ctx->expectedParas > 1 || ctx->paraDesc.dynamicShards) &&
      ctx->pParas != NULL) {
    int32_t     paraId = pPut->origin.paraId;
    SQWParaCtx** pp = taosHashGet(ctx->pParas, &paraId, sizeof(paraId));
    if (pp != NULL && *pp != NULL) {
      pPut->paraReadyReported = true;
      if (!(*pp)->outputReady) {
        (void)qwReportParaReady(pPut->mgmt, pPut->sId, pPut->qId, pPut->cId, pPut->tId, pPut->rId, pPut->eId, ctx, *pp);
      }
    }
  }
  // The copying path notifies after every put; the handoff path must do the same, or a fetch that
  // registered while the sink was empty waits for an event that never comes.
  (void)qwNotifyLocalFetch(ctx);
  // A consumer in this process hears about the block right here, on the producing thread: waiting
  // for the end of the execution round would hold every block back for the length of the round.
  if (ctx->pendingShardFetchCount > 0) {
    int64_t serveT0 = traceTime ? taosGetTimestampUs() : 0;
    (void)qwServeLocalShardFetches(pPut->mgmt, pPut->sId, pPut->qId, pPut->cId, pPut->tId, pPut->rId, pPut->eId, ctx);
    if (traceTime) {
      ctx->dbgServeUs += taosGetTimestampUs() - serveT0;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t qwInitLocalFetchReady(SQWTaskCtx* ctx) {
  if (NULL == ctx) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (NULL != ctx->pLocalFetchReady) {
    return TSDB_CODE_SUCCESS;
  }

  ctx->pLocalFetchReady = taosMemoryCalloc(1, sizeof(*ctx->pLocalFetchReady));
  if (NULL == ctx->pLocalFetchReady) {
    return terrno;
  }

  int32_t code = tsem_init(ctx->pLocalFetchReady, 0, 0);
  if (TSDB_CODE_SUCCESS != code) {
    qError("%s init local fetch semaphore failed, code:%s", __func__, tstrerror(code));
    taosMemoryFreeClear(ctx->pLocalFetchReady);
  }
  return code;
}

/*
 * The waiting flag is a plain atomic: the waiter stores it before its next sink read, so a block
 * queued before that store is found by that read, and a block queued after it is paired with a
 * notification that sees the flag set. Neither side needs the task lock, and the producer put path
 * -- which notifies on every block -- must not take it: the lock is the one every fetch handler on
 * the task also takes.
 */
static void qwSetLocalFetchWaiting(SQWTaskCtx* ctx, bool waiting) {
  if (NULL == ctx || NULL == ctx->pLocalFetchReady) {
    return;
  }
  atomic_store_8(&ctx->localFetchWaiting, waiting ? 1 : 0);
}

static int32_t qwNotifyLocalFetch(SQWTaskCtx* ctx) {
  if (NULL == ctx || NULL == ctx->pLocalFetchReady) {
    return TSDB_CODE_SUCCESS;
  }
  if (0 == atomic_load_8(&ctx->localFetchWaiting)) {
    return TSDB_CODE_SUCCESS;
  }
  int32_t code = tsem_post(ctx->pLocalFetchReady);
  if (TSDB_CODE_SUCCESS != code) {
    qError("%s notify local fetch failed, code:%s", __func__, tstrerror(code));
  }
  return code;
}

/*
 * Record that an execution has unwound: the para is idle from here on, and a fetch that asked for
 * it while it was still running is handed to the queue now. The fetch wakeup path cannot queue a
 * RUNNING para -- a second claim would run the same executor twice -- so it only leaves its wish
 * in queryContinue. Consuming that wish here is what keeps such a fetch from waiting forever with
 * no producer left to run: every waking of the sink settles through this function.
 *
 * A dynamic scan shard goes through the same spot: a fetch that named a new child while the
 * execution was running left its parameter on the task, the stream of the child that just ended is
 * reset here (no executor is writing to it any more), and the shard is queued again.
 */
/* One deferred restart was handled: queued again, or found already consumed by the executor. */
static void qwClearRestartPending(SQWParaCtx *pPara) {
  if (NULL == pPara) {
    return;
  }
  QW_LOCK(QW_WRITE, &pPara->lock);
  if (pPara->restartPending > 0) {
    --pPara->restartPending;
  }
  QW_UNLOCK(QW_WRITE, &pPara->lock);
}

static int32_t qwSettleParaExec(QW_FPARAMS_DEF, SQWTaskCtx *ctx, SQWParaCtx *pPara) {
  bool    restart = false;
  bool    wakeup = false;
  int32_t code = TSDB_CODE_SUCCESS;

  QW_LOCK(QW_WRITE, &pPara->lock);
  restart = pPara->restartAfterExec;
  pPara->restartAfterExec = false;
  pPara->phase = QW_PARA_BLOCKED;
  wakeup = pPara->queryContinue;
  pPara->queryContinue = false;
  QW_UNLOCK(QW_WRITE, &pPara->lock);

  if (wakeup) {
    code = qwQueueParaQuery(QW_FPARAMS(), ctx, pPara, &ctx->dataConnInfo);
    if (TSDB_CODE_SUCCESS != code) {
      QW_TASK_ELOG("failed to queue the para a fetch asked for while it ran, paraId:%d, code:%s",
                   pPara->paraId, tstrerror(code));
      return code;
    }
  }

  if (!restart) {
    return TSDB_CODE_SUCCESS;
  }

  /*
   * The execution may have picked the parameter up on one of its own steps (a fetch that raced
   * the executor loop rather than its tail). It then already produced from the new parameter and
   * must not be run again -- nor may its stream be reset under the consumer still reading it.
   */
  if (!qIsOperatorParamPending(pPara->taskHandle)) {
    qwClearRestartPending(pPara);
    return TSDB_CODE_SUCCESS;
  }

  /*
   * Reset the stream unconditionally: a finished child publishes its end before its execution
   * records the phase, so a settle that saw the execution yield or block can still hold a stream
   * that already carries that end. Starting the new child without clearing it would append the
   * new rows behind the previous end, and the consumer would close the shard on the old end and
   * skip the child. The direct start path resets on every new parameter for the same reason.
   */
  code = dsResetOutputShard(ctx->sinkHandle, pPara->paraId);
  if (TSDB_CODE_SUCCESS != code) {
    QW_TASK_ELOG("failed to reset the dynamic shard stream, shard:%d, code:%s", pPara->paraId, tstrerror(code));
    qwClearRestartPending(pPara);
    return code;
  }
  /* The stream is clean now; the queued execution must not reset it a second time. */
  QW_LOCK(QW_WRITE, &pPara->lock);
  pPara->streamResetPending = false;
  pPara->streamEnded = false;
  QW_UNLOCK(QW_WRITE, &pPara->lock);

  QW_TASK_DLOG("restart dynamic shard %d for the deferred parameter", pPara->paraId);
  code = qwQueueParaQuery(QW_FPARAMS(), ctx, pPara, &ctx->ctrlConnInfo);
  /* The restart is now either queued (the phase gates the end) or failed; either way this
   * deferral no longer has to hold the stream's end back. */
  qwClearRestartPending(pPara);
  return code;
}

int32_t qwExecParaTask(QW_FPARAMS_DEF, SQWTaskCtx *ctx, int32_t paraId, bool *queryStop, bool processOneBlock) {
  int32_t        code = 0;
  bool           qcontinue = true;
  uint64_t       useconds = 0;
  int32_t        i = 0;
  int32_t        execNum = 0;
  bool           paraExecDone = false;
  bool           singleExecDone = false;
  bool           paraBlocked = false;
  bool           paraYielded = false;
  int32_t        activeParaId = paraId;
  SQWParaCtx**   ppActivePara = ctx->pParas == NULL ? NULL :
                            taosHashGet(ctx->pParas, &activeParaId, sizeof(activeParaId));
  qTaskInfo_t    taskHandle = ppActivePara != NULL && *ppActivePara != NULL ? (*ppActivePara)->taskHandle : ctx->taskHandle;
  /* A dynamic scan shard keeps one producer for the whole query and closes only the output
   * stream at the end of each child, so the next child can reuse the same shard. */
  bool dynamicShardPara = ctx->paraDesc.dynamicShards && ctx->paraDesc.outputMode == OUTPUT_SHARD_KEEP_INPUT &&
                          ppActivePara != NULL && *ppActivePara != NULL;
  DataSinkHandle sinkHandle = ctx->sinkHandle;
  // The client declared how many fetches it keeps in flight; size the result path to it. In the
  // parallel mode the sink lets every producer encode and seal its own blocks, one per fetch.
  if (sinkHandle != NULL && ctx->fetchWindow > 1) {
    (void)dsSetFetchWindow(sinkHandle, ctx->fetchWindow);
  }
  DataSinkProducerHandle producer = NULL;
  // The producer identity of every block this call hands over. It names the exec task whose pool
  // owns the block -- the parallel executor's task when this is one, the task itself otherwise --
  // which is what lets whoever ends up holding the block give it back without ever seeing this
  // stack.
  SQWBlockPutParam putParam = {.ctx = ctx,
                               .taskHandle = taskHandle,
                               .origin = {.qId = qId,
                                          .cId = cId,
                                          .tId = tId,
                                          .eId = eId,
                                          .paraId = activeParaId},
                               .mgmt = mgmt,
                               .sId = sId,
                               .qId = qId,
                               .cId = cId,
                               .tId = tId,
                               .rId = rId,
                               .eId = eId};
  SLocalFetch    localFetch = {.handle = mgmt,
                                .localExec = ctx->localExec,
                                .fp = qWorkerProcessLocalFetch,
                                .blockFp = qWorkerProcessLocalBlockFetch,
                                .explainRes = ctx->explainRes};
  // Offered unconditionally. Whether a block is actually handed over is the plan's decision, and the
  // executor only calls this when the plan says so.
  localFetch.putBlockFp = qwPutLocalResultBlock;
  localFetch.putBlockParam = &putParam;
  localFetch.continueExec = true;
  const bool blockTransfer = ctx->blockTransfer;

  if (NULL != ctx->pParas) {
    int32_t paraId = activeParaId;
    SQWParaCtx** ppPara = taosHashGet(ctx->pParas, &paraId, sizeof(paraId));
    if (NULL == ppPara || NULL == *ppPara || NULL == (*ppPara)->producer) {
      QW_TASK_ELOG("missing compatibility producer, paras:%p, paraId:%d", ctx->pParas, paraId);
      return TSDB_CODE_QRY_TASK_CTX_NOT_EXIST;
    }
    producer = (*ppPara)->producer;
    putParam.producer = producer;
  }

  if (ctx->queryExecDone || (ppActivePara != NULL && *ppActivePara != NULL && (*ppActivePara)->phase == QW_PARA_FINISHED)) {
    if (queryStop) {
      *queryStop = true;
    }

    return TSDB_CODE_SUCCESS;
  }

  /*
   * A deferred new-child parameter is installed on the task, and this execution is the one that
   * will consume it (a queued CQUERY may be claimed before the settle that took the deferral).
   * The output stream still belongs to the previous child, whose end the consumer may already
   * have seen: reset it here, before the executor writes the next child behind that end.
   */
  if (ppActivePara != NULL && *ppActivePara != NULL) {
    bool resetStream = false;
    QW_LOCK(QW_WRITE, &(*ppActivePara)->lock);
    if ((*ppActivePara)->streamResetPending) {
      (*ppActivePara)->streamResetPending = false;
      resetStream = true;
    }
    QW_UNLOCK(QW_WRITE, &(*ppActivePara)->lock);
    if (resetStream) {
      int32_t resetCode = dsResetOutputShard(ctx->sinkHandle, activeParaId);
      if (TSDB_CODE_SUCCESS != resetCode) {
        QW_TASK_ELOG("failed to reset the dynamic shard stream before its next child, shard:%d, code:%s",
                     activeParaId, tstrerror(resetCode));
        QW_ERR_RET(resetCode);
      }
      QW_LOCK(QW_WRITE, &(*ppActivePara)->lock);
      (*ppActivePara)->streamEnded = false;
      QW_UNLOCK(QW_WRITE, &(*ppActivePara)->lock);
      QW_TASK_DLOG("reset dynamic shard %d before executing the deferred parameter", activeParaId);
    }
  }

  SArray *pResList = taosArrayInit(4, POINTER_BYTES);
  if (NULL == pResList) {
    QW_ERR_RET(terrno);
  }

  if (getenv("TSDB_FETCH_LAT") != NULL) {
    qDebug("EXENTRY ts=%" PRId64 " tid=%" PRId64 " para=%d win=%d", (int64_t)taosGetTimestampUs(),
          (int64_t)taosGetSelfPthreadId(), activeParaId, ctx->fetchWindow);
  }

  bool earlyStop = false;
  // The reducer is one state machine over one stream: a parallel split would run it from several
  // producer threads at once. Such a task keeps the unreduced rows instead (still correct, just
  // less to gain), so the reducer is only attached when this execution is the whole stream.
  if ((QW_IS_SUBQ(ctx) || ctx->localBlockSink || ctx->preprocExchangeChild) && !ctx->dynamicTask &&
      !ctx->paraDesc.dynamicShards && ctx->expectedParas <= 1 && !ctx->pSubQPreproc &&
      qwSubQPreprocSupported(ctx->subQType)) {
    QW_ERR_JRET(qwSubQPreprocCreate(ctx->subQType, &ctx->pSubQPreproc));
  }

  while (true) {
    QW_TASK_DLOG("start to execTask, loopIdx:%d", i++);

    // if *taskHandle is NULL, it's killed right now
    bool hasMore = false;

    if (taskHandle) {
      qwDbgSimulateSleep();

      setTaskScalarExtraInfo(taskHandle);
      // A handed-over block is read by another task and freed on that task's thread, so it must not
      // come from this task's mempool session -- that memory is only valid for this one.
      if (!blockTransfer) {
        taosEnableMemPoolUsage(ctx->memPoolSession);
      }
      if (getenv("TSDB_FETCH_LAT") != NULL) {
        qDebug("EXIN ts=%" PRId64 " tid=%" PRId64 " para=%d", (int64_t)taosGetTimestampUs(),
              (int64_t)taosGetSelfPthreadId(), activeParaId);
      }
      code = qExecTaskOpt(taskHandle, pResList, &useconds, &hasMore, &localFetch, processOneBlock);
      if (getenv("TSDB_FETCH_LAT") != NULL) {
        qDebug("EXOUT ts=%" PRId64 " tid=%" PRId64 " para=%d usec=%" PRIu64 " more=%d nres=%d", (int64_t)taosGetTimestampUs(),
              (int64_t)taosGetSelfPthreadId(), activeParaId, useconds, (int32_t)hasMore,
              (int32_t)(pResList != NULL ? taosArrayGetSize(pResList) : 0));
      }
      if (!blockTransfer) {
        taosDisableMemPoolUsage();
      }

      if (!localFetch.continueExec) {
        qcontinue = false;
      }

      if (code) {
        if (code != TSDB_CODE_OPS_NOT_SUPPORT) {
          QW_TASK_ELOG("qExecTask failed, code:%x - %s", code, tstrerror(code));
        } else {
          QW_TASK_DLOG("qExecTask failed, code:%x - %s", code, tstrerror(code));
        }
        QW_ERR_JRET(code);
      }
    }

    ++execNum;

    size_t numOfResBlock = taosArrayGetSize(pResList);
    for (int32_t j = 0; j < numOfResBlock; ++j) {
      SSDataBlock *pRes = taosArrayGetP(pResList, j);
      if (NULL == pRes) {
        QW_ERR_JRET(TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR);
      }

      EQWSubQPreprocAction action = QW_SUBQ_PREPROC_PASS;
      SSDataBlock*          output = NULL;
      bool                  owned = false;
      bool                  delivered = false;
      if (ctx->pSubQPreproc) {
        QW_ERR_JRET(qwSubQPreprocProcess(ctx->pSubQPreproc, pRes, &action, &output, &owned));
        if (action == QW_SUBQ_PREPROC_SKIP) {
          continue;
        }
      }
      if (output != NULL) {
        int64_t     outputRows = output->info.rows;
        SInputData  outputData = {.pData = output, .pStreamDataInserterInfo = NULL};
        QW_SINK_ENABLE_MEMPOOL(ctx);
        code = NULL != producer ? dsPutDataBlockByProducer(producer, &outputData, &qcontinue)
                                : dsPutDataBlock(sinkHandle, &outputData, &qcontinue);
        QW_SINK_DISABLE_MEMPOOL(ctx);
        if (owned) {
          blockDataDestroy(output);
        }
        if (code) {
          QW_TASK_ELOG("dsPutDataBlock failed, code:%x - %s", code, tstrerror(code));
          QW_ERR_JRET(code);
        }
        QW_TASK_DLOG("data put into sink, rows:%" PRId64 ", continueExecTask:%d", outputRows, qcontinue);
        delivered = true;
      }
      if (action == QW_SUBQ_PREPROC_PASS || action == QW_SUBQ_PREPROC_EMIT_AND_PASS) {
        // A transferring task never gets here: the executor hands each root block straight to
        // qwPutLocalResultBlock() and pushes nothing into pResList. So this list only ever holds
        // result sets this task still owns, which the sink copies.
        SInputData inputData = {.pData = pRes, .pStreamDataInserterInfo = NULL, .pOrigin = &putParam.origin};
        QW_SINK_ENABLE_MEMPOOL(ctx);
        code = NULL != producer ? dsPutDataBlockByProducer(producer, &inputData, &qcontinue)
                                : dsPutDataBlock(sinkHandle, &inputData, &qcontinue);
        QW_SINK_DISABLE_MEMPOOL(ctx);
        if (code) {
          QW_TASK_ELOG("dsPutDataBlock failed, code:%x - %s", code, tstrerror(code));
          QW_ERR_JRET(code);
        }
        QW_TASK_DLOG("data put into sink, rows:%" PRId64 ", continueExecTask:%d", pRes->info.rows, qcontinue);
        delivered = true;
      }
      if (delivered) {
        QW_ERR_JRET(qwNotifyLocalFetch(ctx));

        // The task response is gated by the first output (or the terminal
        // empty result) from every para, not by an arbitrary first para.  Only a task whose shard
        // set can change at run time (dynamicShards) needs that gate: allowAdjust on a static plan
        // has nothing to adjust and must keep the normal single-para response path, otherwise the
        // client can be answered with an empty result while the plan is still producing rows.
        if ((ctx->expectedParas > 1 || ctx->paraDesc.dynamicShards) && ppActivePara != NULL && *ppActivePara != NULL) {
          int32_t readyCode = qwReportParaReady(QW_FPARAMS(), ctx, *ppActivePara);
          if (TSDB_CODE_SUCCESS != readyCode) {
            // Reported here because the caller only carries the code; without this line a failure of
            // the very first output would surface as a bare error with no para context.
            QW_TASK_ELOG("failed to report para ready, paraId:%d, rspState:%d, ready:%d/%d, code:%x - %s",
                         activeParaId, ctx->rspState, ctx->outputReadyParas, ctx->expectedParas, readyCode,
                         tstrerror(readyCode));
            code = readyCode;
            goto _return;
          }
        }
      }
      if (action == QW_SUBQ_PREPROC_EARLY_STOP) {
        ctx->subQEarlyStop = true;
        earlyStop = true;
        break;
      }
    }

    if (blockTransfer && putParam.putOnce &&
        (ctx->expectedParas > 1 || ctx->paraDesc.dynamicShards) && ppActivePara != NULL && *ppActivePara != NULL) {
      int32_t readyCode = qwReportParaReady(QW_FPARAMS(), ctx, *ppActivePara);
      if (TSDB_CODE_SUCCESS != readyCode) {
        QW_TASK_ELOG("failed to report handed-off para ready, paraId:%d, rspState:%d, ready:%d/%d, code:%x - %s",
                     activeParaId, ctx->rspState, ctx->outputReadyParas, ctx->expectedParas, readyCode,
                     tstrerror(readyCode));
        code = readyCode;
        goto _return;
      }
    }

    earlyStop = earlyStop || ctx->subQEarlyStop;
    // An empty pResList only means "the task produced nothing" when blocks are not being handed
    // over; a transferring task's blocks never reach the list.
    if (earlyStop || (!blockTransfer && numOfResBlock == 0) || (hasMore == false)) {
      if (!earlyStop && ctx->pSubQPreproc) {
        // The reducer may still hold rows no block has carried yet (a membership fallback's pending
        // rows); the end of the stream is where they become visible.
        SSDataBlock* pending = NULL;
        QW_ERR_JRET(qwSubQPreprocFlush(ctx->pSubQPreproc, &pending));
        if (pending != NULL) {
          int32_t flushCode = TSDB_CODE_SUCCESS;
          if (blockTransfer) {
            // The sink that queued the handed-over blocks owns this one from a successful put on.
            flushCode = qwPutLocalBlock(&putParam, pending, NULL, &qcontinue);
            if (TSDB_CODE_SUCCESS != flushCode) {
              blockDataDestroy(pending);
            }
          } else {
            SInputData inputData = {.pData = pending, .pStreamDataInserterInfo = NULL};
            QW_SINK_ENABLE_MEMPOOL(ctx);
            flushCode = NULL != producer ? dsPutDataBlockByProducer(producer, &inputData, &qcontinue)
                                         : dsPutDataBlock(sinkHandle, &inputData, &qcontinue);
            QW_SINK_DISABLE_MEMPOOL(ctx);
            blockDataDestroy(pending);
          }
          QW_ERR_JRET(flushCode);
        }
      }
      qwSubQPreprocDestroy(&ctx->pSubQPreproc);
      if (!ctx->dynamicTask && !dynamicShardPara && taosArrayGetSize(ctx->pParaOrder) <= 1) {
        if (numOfResBlock == 0) {
          QW_TASK_DLOG("qExecTask end with empty res, useconds:%" PRIu64, useconds);
        } else {
          QW_TASK_DLOG("qExecTask done, useconds:%" PRIu64, useconds);
        }

        // qwHandleTaskComplete may emit an explain response, which snapshots
        // the task context under a read lock. Do not hold the same latch here.
        code = qwHandleTaskComplete(QW_FPARAMS(), ctx);
        if (TSDB_CODE_SUCCESS != code) {
          atomic_store_8((int8_t *)&ctx->queryExecDone, 1);
          QW_ERR_JRET(code);
        }
        singleExecDone = true;
      } else if (!dynamicShardPara && (ctx->pParaOrder == NULL || taosArrayGetSize(ctx->pParaOrder) <= 1)) {
        if (numOfResBlock == 0) {
          QW_TASK_DLOG("dyn task qExecTask end with empty res, useconds:%" PRIu64, useconds);
        } else {
          QW_TASK_DLOG("dyn task qExecTask done, useconds:%" PRIu64, useconds);
        }

        singleExecDone = true;
      }

      // A parallel executor finishing does not finish the task. The caller
      // advances task completion only after every para reaches this state.
      paraExecDone = true;
      if (getenv("TSDB_FETCH_LAT") != NULL) {
        qDebug("EXBRK ts=%" PRId64 " tid=%" PRId64 " para=%d reason=done exec=%d", (int64_t)taosGetTimestampUs(),
              (int64_t)taosGetSelfPthreadId(), activeParaId, execNum);
      }

      QW_SINK_ENABLE_MEMPOOL(ctx);
      if (dynamicShardPara) {
        code = dsEndOutputShard(ctx->sinkHandle, activeParaId);
        if (TSDB_CODE_SUCCESS == code && ppActivePara != NULL && *ppActivePara != NULL) {
          QW_LOCK(QW_WRITE, &(*ppActivePara)->lock);
          (*ppActivePara)->streamEnded = true;
          QW_UNLOCK(QW_WRITE, &(*ppActivePara)->lock);
        }
      } else if (NULL != producer) {
        code = dsEndPutByProducer(producer, useconds);
      } else {
        qDebug("parallel executor has no producer, ending the whole sink, paraId:%d, expectedParas:%d, activePara:%d",
              activeParaId, ctx->expectedParas, ctx->activeParaId);
        dsEndPut(sinkHandle, useconds);
      }
      QW_TRACE_PQF("exec done para:%d dyn:%d endCode:%d", activeParaId, (int32_t)dynamicShardPara, code);
      QW_SINK_DISABLE_MEMPOOL(ctx);
      /*
       * Publish task completion only after the sink has ended. A consumer fetching an output
       * shard uses queryExecDone as proof that the shard end is visible; setting it earlier
       * lets a concurrent walk read "no end" and fail the fetch before dsEndPut/dsEndPutByProducer
       * has run.
       */
      if (singleExecDone) {
        atomic_store_8((int8_t *)&ctx->queryExecDone, 1);
      }
      if (TSDB_CODE_SUCCESS != code) {
        QW_TASK_ELOG("failed to end sink producer, paraId:%d, code:%x - %s", activeParaId, code, tstrerror(code));
        QW_ERR_JRET(code);
      }
      QW_ERR_JRET(qwNotifyLocalFetch(ctx));
      if (ctx->localMergeHeader != NULL && !ctx->nodeLocalMergeProducer && ppActivePara != NULL &&
          *ppActivePara != NULL) {
        int32_t mergeCode = qCompleteTaskParaLocalMerge(ctx->localMergeHeader, activeParaId);
        if (mergeCode != TSDB_CODE_SUCCESS) {
          QW_TASK_ELOG("failed to complete local merge member, paraId:%d, code:%s", activeParaId,
                       tstrerror(mergeCode));
          QW_ERR_JRET(mergeCode);
        }
      }

      if (queryStop) {
        *queryStop = true;
      }

      break;
    }

    if (!qcontinue) {
      QW_STAT_INC(mgmt->stat.msgStat.paraSinkBackpressure, 1);
      paraBlocked = true;
      if (queryStop) {
        *queryStop = true;
      }
      if (getenv("TSDB_FETCH_LAT") != NULL) {
        qDebug("EXBRK ts=%" PRId64 " tid=%" PRId64 " para=%d reason=bp exec=%d", (int64_t)taosGetTimestampUs(),
              (int64_t)taosGetSelfPthreadId(), activeParaId, execNum);
      }

      break;
    }

    if (ctx->needFetch && (!ctx->queryRsped) && execNum >= QW_DEFAULT_SHORT_RUN_TIMES &&
        (ctx->paraDesc.enabled ? !ctx->paraDesc.shardOrderedOutput : !ctx->blockTransfer)) {
      // A parallel producer has yielded until a fetch drains one of its
      // output shards. Treat the yield as a blocked state so the fetch path
      // can enqueue this para again. Leaving it running makes the current
      // CQUERY stale without any future wakeup.
      // A classic serial task keeps the pre-parallel behavior here: returning
      // after the short run lets the query response go out before the whole
      // result is computed, so the remaining rounds overlap with the client's
      // fetch. A block-handoff task keeps running to its own handoff protocol.
      if (ctx->paraDesc.enabled) {
        paraBlocked = true;
        if (queryStop) {
          *queryStop = true;
        }
      }
      if (getenv("TSDB_FETCH_LAT") != NULL) {
        qDebug("EXBRK ts=%" PRId64 " tid=%" PRId64 " para=%d reason=short exec=%d", (int64_t)taosGetTimestampUs(),
              (int64_t)taosGetSelfPthreadId(), activeParaId, execNum);
      }
      break;
    }

    /* In the windowed mode the client keeps several fetches in flight and every one of them is
     * answered by its own message handler, so a pending fetch must not cut a producer's exec
     * short: doing that reschedules the producer after each result block and it reads at a
     * fraction of its rate. Backpressure on the sink (qcontinue) stays the yield condition. */
    if ((!ctx->subQuery) && ctx->fetchWindow <= 1 && QW_EVENT_RECEIVED(ctx, QW_EVENT_FETCH)) {
      paraYielded = true;
      if (getenv("TSDB_FETCH_LAT") != NULL) {
        qDebug("EXBRK ts=%" PRId64 " tid=%" PRId64 " para=%d reason=fetch exec=%d", (int64_t)taosGetTimestampUs(),
              (int64_t)taosGetSelfPthreadId(), activeParaId, execNum);
      }
      break;
    }

    if (atomic_load_32(&ctx->rspCode)) {
      paraYielded = true;
      if (getenv("TSDB_FETCH_LAT") != NULL) {
        qDebug("EXBRK ts=%" PRId64 " tid=%" PRId64 " para=%d reason=rsp exec=%d", (int64_t)taosGetTimestampUs(),
              (int64_t)taosGetSelfPthreadId(), activeParaId, execNum);
      }
      break;
    }
  }

_return:

  taosArrayDestroy(pResList);

  if (TSDB_CODE_SUCCESS != code) {
    // extErrMsg is read cross-thread by the response builders under extErrLock.
    // A dedicated latch is used on purpose: this path can run while ctx->lock is
    // already held by the caller, and SRWLatch is not recursive.
    QW_LOCK(QW_WRITE, &ctx->extErrLock);
    const char* extErrMsg = qGetExtErrMsg(taskHandle);
    if (extErrMsg != NULL) {
      tstrncpy(ctx->extErrMsg, extErrMsg, sizeof(ctx->extErrMsg));
    }
    QW_UNLOCK(QW_WRITE, &ctx->extErrLock);
    int32_t notifyCode = qwNotifyLocalFetch(ctx);
    if (TSDB_CODE_SUCCESS != notifyCode) {
      QW_TASK_ELOG("notify local fetch after parallel execution failure failed, code:%s", tstrerror(notifyCode));
    }
    if (ctx->localMergeHeader != NULL && !ctx->nodeLocalMergeProducer) {
      qFailTaskParaLocalMerge(ctx->localMergeHeader, activeParaId, code);
    }
    qwFailNodeLocalMergeMember(ctx, code);
    if (ppActivePara != NULL && *ppActivePara != NULL) {
      QW_LOCK(QW_WRITE, &(*ppActivePara)->lock);
      (*ppActivePara)->phase = QW_PARA_FAILED;
      QW_UNLOCK(QW_WRITE, &(*ppActivePara)->lock);
    }
    if (NULL != producer) {
      int32_t failCode = dsFailProducer(producer, code);
      if (failCode != code) {
        QW_TASK_ELOG("failed to mark sink producer failed, code:%s, producerCode:%s", tstrerror(code),
                     tstrerror(failCode));
      }
    }
    if (taskHandle == ctx->taskHandle) qwFreeTaskHandle(ctx);
    if (ctx->expectedParas > 1 || ctx->paraDesc.dynamicShards) {
      int32_t reportCode = qwFailTaskFromPara(QW_FPARAMS(), ctx, ppActivePara == NULL ? NULL : *ppActivePara, code);
      if (TSDB_CODE_SUCCESS == reportCode) {
        QW_TASK_ELOG("parallel para failed, paraId:%d, code:%s", activeParaId, tstrerror(code));
      }
    }
  } else if (paraExecDone && dynamicShardPara) {
    /*
     * A dynamic shard that produced no rows must still count as ready. The response gate waits
     * for a first output from every expected para; a shard whose slice owns no virtual child
     * (the DQC hashes children over the granted shard count) finishes immediately and would
     * otherwise never report, so the client would never receive the query response that starts
     * fetching. A shard that did produce output already reported through the put path.
     */
    if (!(*ppActivePara)->outputReady && ctx->expectedParas > 1) {
      int32_t readyCode = qwReportParaReady(QW_FPARAMS(), ctx, *ppActivePara);
      if (TSDB_CODE_SUCCESS != readyCode) {
        QW_TASK_ELOG("failed to report empty dynamic shard ready, paraId:%d, rspState:%d, ready:%d/%d, code:%x - %s",
                     activeParaId, ctx->rspState, ctx->outputReadyParas, ctx->expectedParas, readyCode,
                     tstrerror(readyCode));
      }
    }
    /* The shard finished this child; it stays executable for the next parameter. */
    code = qwSettleParaExec(QW_FPARAMS(), ctx, *ppActivePara);
    if (TSDB_CODE_SUCCESS != code) {
      QW_TASK_ELOG("failed to restart the dynamic shard after its child ended, paraId:%d, code:%s", activeParaId,
                   tstrerror(code));
    }
    if (queryStop) {
      *queryStop = true;
    }
  } else if (paraExecDone && ppActivePara != NULL && *ppActivePara != NULL) {
    bool taskDone = false;
    code = qwMarkParaFinished(ctx, *ppActivePara, &taskDone);
    if (TSDB_CODE_SUCCESS == code && taskDone) {
      code = qwCompleteNodeLocalMergeMember(ctx);
    }
    if (TSDB_CODE_SUCCESS == code && taskDone && ctx->explain && !ctx->explainRsped) {
      /* Keep every para executor alive until fetch/drop, unlike the legacy
       * single-task completion path which may release its primary executor. */
      code = qwSendExplainResponse(QW_FPARAMS(), ctx);
      if (TSDB_CODE_SUCCESS != code) {
        QW_TASK_ELOG("failed to send parallel explain response, code:%s", tstrerror(code));
      }
    }
    if (TSDB_CODE_SUCCESS == code && (ctx->expectedParas > 1 || ctx->paraDesc.dynamicShards)) {
      code = qwReportParaReady(QW_FPARAMS(), ctx, *ppActivePara);
      if (TSDB_CODE_SUCCESS != code) {
        QW_TASK_ELOG("failed to report finished para ready, paraId:%d, rspState:%d, ready:%d/%d, code:%x - %s",
                     activeParaId, ctx->rspState, ctx->outputReadyParas, ctx->expectedParas, code,
                     tstrerror(code));
      }
    }
  } else if (paraBlocked && ppActivePara != NULL && *ppActivePara != NULL) {
    code = qwSettleParaExec(QW_FPARAMS(), ctx, *ppActivePara);
    if (TSDB_CODE_SUCCESS != code) {
      QW_TASK_ELOG("failed to restart the dynamic shard after a blocked execution, paraId:%d, code:%s",
                   activeParaId, tstrerror(code));
    }
  } else if (paraYielded && ppActivePara != NULL && *ppActivePara != NULL) {
    /* The execution stopped so the handler can answer a fetch. The para is idle from here on;
     * recording that lets the fetch wakeup path queue it again instead of leaving a stale RUNNING
     * claim behind. The settle also hands over a wakeup that arrived while the execution was still
     * running, which the fetch path could not deliver by itself. */
    code = qwSettleParaExec(QW_FPARAMS(), ctx, *ppActivePara);
    if (TSDB_CODE_SUCCESS != code) {
      QW_TASK_ELOG("failed to settle the execution after a fetch yield, paraId:%d, code:%s", activeParaId,
                   tstrerror(code));
    }
  }

  QW_RET(code);
}

int32_t qwExecTask(QW_FPARAMS_DEF, SQWTaskCtx *ctx, bool *queryStop, bool processOneBlock) {
  if (NULL == ctx) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t code = qwExecParaTask(QW_FPARAMS(), ctx, ctx->activeParaId, queryStop, processOneBlock);
  /*
   * The query, local-query and local-fetch entry points have no fetch service behind them, yet
   * their execution can publish the final end of a dynamic shard while a consumer's fetch is
   * parked against it. The fetch parked while the end was not yet final, and its re-park left
   * the running round alone for the walk that was supposed to follow; without this call that
   * walk never runs and the consumer waits forever on a stream that has already ended. The
   * CQUERY path runs the same walk after its own fetch service.
   */
  if (TSDB_CODE_SUCCESS == code) {
    code = qwProcessPendingShardFetches(QW_FPARAMS(), ctx, 0);
  }
  return code;
}

/*
 * A queued CQUERY can be claimed after the task has already declared itself complete: the
 * dynamic shard set shrinks below the finished count, queryExecDone is set while a shard that
 * never ran still has a message in flight, and the execution returns without settling the
 * claim. Its sink producer is then never ended, and a sharder that waits for every producer
 * before ending its output shards keeps every consumer of those shards parked forever. Close
 * the producer here, exactly as the normal completion path would have.
 */
static void qwFinishParaOfCompletedTask(QW_FPARAMS_DEF, SQWTaskCtx* ctx, SQWParaCtx* para) {
  if (NULL == ctx || NULL == para) {
    return;
  }

  bool running = false;
  QW_LOCK(QW_WRITE, &para->lock);
  running = !para->retired && para->phase == QW_PARA_RUNNING;
  QW_UNLOCK(QW_WRITE, &para->lock);
  if (!running) {
    return;
  }

  QW_TASK_DLOG("claimed para outlived task completion, paraId:%d, closing its producer", para->paraId);
  int32_t code;
  if (ctx->paraDesc.dynamicShards && ctx->paraDesc.outputMode == OUTPUT_SHARD_KEEP_INPUT) {
    code = dsEndOutputShard(ctx->sinkHandle, para->paraId);
  } else if (NULL != para->producer) {
    code = dsEndPutByProducer(para->producer, 0);
  } else {
    code = TSDB_CODE_QRY_TASK_CTX_NOT_EXIST;
  }
  if (TSDB_CODE_SUCCESS != code) {
    QW_TASK_ELOG("failed to close the producer of a completed-task para, paraId:%d, code:%s", para->paraId,
                 tstrerror(code));
    return;
  }

  bool taskDone = false;
  (void)qwMarkParaFinished(ctx, para, &taskDone);
  (void)qwNotifyLocalFetch(ctx);
}

bool qwTaskNotInExec(SQWTaskCtx *ctx) {
  qTaskInfo_t taskHandle = ctx->taskHandle;
  if (NULL == taskHandle || !qTaskIsExecuting(taskHandle)) {
    return true;
  }

  return false;
}

int32_t qwGenerateSchHbRsp(SQWorker *mgmt, SQWSchStatus *sch, SQWHbInfo *hbInfo) {
  int32_t taskNum = 0;
  int32_t code = TSDB_CODE_SUCCESS;

  hbInfo->connInfo = sch->hbConnInfo;
  hbInfo->rsp.epId = sch->hbEpId;

  QW_LOCK(QW_READ, &sch->tasksLock);

  taskNum = taosHashGetSize(sch->tasksHash);

  hbInfo->rsp.taskStatus = taosArrayInit(taskNum, sizeof(STaskStatus));
  if (NULL == hbInfo->rsp.taskStatus) {
    QW_UNLOCK(QW_READ, &sch->tasksLock);
    QW_ELOG("taosArrayInit taskStatus failed, num:%d", taskNum);
    return terrno;
  }

  void       *key = NULL;
  size_t      keyLen = 0;
  int32_t     i = 0;
  STaskStatus status = {0};

  void *pIter = taosHashIterate(sch->tasksHash, NULL);
  while (pIter) {
    SQWTaskStatus *taskStatus = (SQWTaskStatus *)pIter;
    key = taosHashGetKey(pIter, &keyLen);

    // TODO GET EXECUTOR API TO GET MORE INFO

    QW_GET_QTID(key, status.queryId, status.clientId, status.taskId, status.execId);
    status.status = taskStatus->status;
    status.refId = taskStatus->refId;
    status.subJobId = -1;

    if (NULL == taosArrayPush(hbInfo->rsp.taskStatus, &status)) {
      taosHashCancelIterate(sch->tasksHash, pIter);
      code = terrno;
      break;
    }

    ++i;
    pIter = taosHashIterate(sch->tasksHash, pIter);
  }

  QW_UNLOCK(QW_READ, &sch->tasksLock);

  return code;
}

static int32_t qwValidateOutputShardFetch(QW_FPARAMS_DEF, SQWTaskCtx* ctx, int32_t* pOutputShardId,
                                          uint64_t* pExchangeId, uint64_t* pOutputShardVersion,
                                          bool* pShardFetch) {
  if (NULL == ctx || NULL == pOutputShardId || NULL == pExchangeId || NULL == pOutputShardVersion ||
      NULL == pShardFetch || *pOutputShardId < 0) {
    return TSDB_CODE_INVALID_PARA;
  }

  *pShardFetch = *pOutputShardId != 0 || *pOutputShardVersion != 0 || *pExchangeId != 0;
  if (!*pShardFetch) {
    return TSDB_CODE_SUCCESS;
  }
  if (!qwTaskSupportsShardFetch(ctx)) {
    QW_TASK_ELOG("output shard fetch is not supported by this task, shard:%d, version:%" PRIu64
                 ", exchange:%" PRIu64,
                 *pOutputShardId, *pOutputShardVersion, *pExchangeId);
    return TSDB_CODE_QRY_INVALID_INPUT;
  }

  SArray* outputShards = NULL;
  uint64_t outputShardVersion = 0;
  int32_t code = dsGetOutputShardList(ctx->sinkHandle, &outputShards, &outputShardVersion);
  if (TSDB_CODE_SUCCESS == code && NULL == outputShards && 0 == outputShardVersion) {
    // No published shard at all: the whole sink is one stream, so the consumer path must not be
    // taken for it. Clearing the exchange id routes the read to the ordinary whole-task fetch.
    *pOutputShardId = 0;
    *pExchangeId = 0;
    *pOutputShardVersion = 0;
    *pShardFetch = false;
    return TSDB_CODE_SUCCESS;
  }
  if (*pExchangeId != 0) {
    bool exists = false;
    if (NULL != outputShards) {
      for (int32_t i = 0; i < (int32_t)taosArrayGetSize(outputShards); ++i) {
        const SOutputShardInfo* shard = taosArrayGet(outputShards, i);
        if (shard != NULL && shard->outputShardId == *pOutputShardId) {
          exists = true;
          break;
        }
      }
    }
    taosArrayDestroy(outputShards);
    if (TSDB_CODE_SUCCESS != code || !exists) {
      QW_TASK_ELOG("invalid consumer shard fetch, shard:%d, exchange:%" PRIu64 ", code:%s", *pOutputShardId,
                   *pExchangeId, tstrerror(code));
      return TSDB_CODE_SUCCESS == code ? TSDB_CODE_QRY_INVALID_INPUT : code;
    }
    *pOutputShardVersion = 0;
    return TSDB_CODE_SUCCESS;
  }
  if (TSDB_CODE_SUCCESS != code || NULL == outputShards || outputShardVersion != *pOutputShardVersion) {
    taosArrayDestroy(outputShards);
    QW_TASK_ELOG("invalid output shard fetch, shard:%d, version:%" PRIu64 ", currentVersion:%" PRIu64
                 ", code:%s", *pOutputShardId, *pOutputShardVersion, outputShardVersion, tstrerror(code));
    return TSDB_CODE_SUCCESS == code ? TSDB_CODE_QRY_INVALID_INPUT : code;
  }

  bool found = false;
  for (int32_t i = 0; i < (int32_t)taosArrayGetSize(outputShards); ++i) {
    const SDataSinkOutputShardDesc* shard = taosArrayGet(outputShards, i);
    if (NULL != shard && shard->outputShardId == *pOutputShardId) {
      found = true;
      break;
    }
  }
  taosArrayDestroy(outputShards);
  if (!found) {
    QW_TASK_ELOG("unknown output shard fetch, shard:%d, version:%" PRIu64, *pOutputShardId,
                 *pOutputShardVersion);
    return TSDB_CODE_QRY_INVALID_INPUT;
  }

  return TSDB_CODE_SUCCESS;
}

/*
 * maxBlocks bounds how many blocks one response carries; 0 leaves the bound to the sink (the
 * encoded path) or to the transfer batch below. localRsp builds the response with the plain
 * allocator for an in-process consumer instead of the RPC allocator.
 */
int32_t qwGetQueryResFromSink(QW_FPARAMS_DEF, SQWTaskCtx *ctx, int32_t outputShardId, uint64_t exchangeId,
                              bool completeTask, int32_t maxBlocks, bool localRsp,
                              int32_t *dataLen,
                              int32_t *pRawDataLen, void **rspMsg, SOutputData *pOutput) {
  int64_t            len = 0;
  int64_t            rawLen = 0;
  SRetrieveTableRsp *pRsp = NULL;
  bool               queryEnd = false;
  int32_t            code = 0;
  SOutputData        output = {0};

  if (NULL == ctx->sinkHandle) {
    /*
     * A missing sink is not a finished stream. The sink is created when the task starts
     * executing, and a consumer may fetch before that: the fetch races the execution start of
     * a producer whose task was just created. Only a task that already reached its end -- the
     * sink was released after its stream was fully drained, and the task-level flag is set
     * before the release -- may report the end here. Reporting the end for the not-started
     * case shuts the consumer's source down before the scan produced anything, and every fetch
     * answered that way makes the consumer skip a whole shard. Report "no data yet" instead so
     * the fetch is parked for the execution, exactly as a sink that is merely empty.
     */
    pOutput->queryEnd = atomic_load_8((int8_t *)&ctx->queryEnd) != 0;
    pOutput->bufStatus = DS_BUF_EMPTY;
    return TSDB_CODE_SUCCESS;
  }

  if (getenv("TSDB_TRACE_SINK_FETCH") != NULL) {
    qDebug("sink fetch caller, ctx:%p, taskHandle:%p, level:%d, shard:%d, localExec:%d, sink:%p", ctx,
          ctx->taskHandle, ctx->level, outputShardId, (int32_t)ctx->localExec, ctx->sinkHandle);
  }

  *dataLen = 0;
  *pRawDataLen = 0;
  /* Payload capacity already allocated in pRsp; the response only grows when a block no longer
   * fits, amortising the reallocation copies over a whole batch instead of one per block. */
  int32_t rspCap = 0;
  // Only the client-facing level hands the block out in pieces; exchange consumers keep the
  // contiguous copy path (their frames can carry many blocks). A subquery task can sit at level 0
  // too, but its response is fetched by another task over RPC, not by the client, and that
  // consumer cannot assemble segments: it would see the zero-filled gaps instead of the payload.
  output.wantSegments = (ctx->level == 0) && !ctx->subQuery && ctx->cqMode != CQ_QUERY_MODE_DISPATCH;
  /* When the sink holds every queued result as a sealed block, the payload travels as zero-copy
   * pieces and the response buffer only needs room for the header and the payload prefix. A
   * full-size buffer per response costs milliseconds in the allocator and is never read. */
  uint64_t sinkFlags = 0;
  (void)dsGetSinkFlags(ctx->sinkHandle, &sinkFlags);
  bool sealedOnly = output.wantSegments && (sinkFlags & DS_FLAG_SEALED_OUTPUT) != 0;
  output.segsOnly = sealedOnly;

  while (true) {
    QW_SINK_ENABLE_MEMPOOL(ctx);
    code = exchangeId != 0
               ? dsGetOutputShardLengthForConsumer(ctx->sinkHandle, outputShardId, exchangeId, &len,
                                                                     &rawLen, &queryEnd)
               : dsGetOutputShardLength(ctx->sinkHandle, outputShardId, &len, &rawLen, &queryEnd);
    QW_SINK_DISABLE_MEMPOOL(ctx);

    if (len < 0) {
      QW_TASK_ELOG("invalid length from dsGetDataLength, length:%" PRId64, len);
      QW_ERR_JRET(TSDB_CODE_QRY_INVALID_INPUT);
    }

    if (len == 0) {
      if (queryEnd) {
        QW_SINK_ENABLE_MEMPOOL(ctx);
        code = exchangeId != 0
                   ? dsGetOutputShardForConsumer(ctx->sinkHandle, outputShardId, exchangeId, &output)
                   : dsGetOutputShard(ctx->sinkHandle, outputShardId, &output);
        QW_SINK_DISABLE_MEMPOOL(ctx);

        if (code) {
          QW_TASK_ELOG("dsGetDataBlock failed, code:%x - %s", code, tstrerror(code));
          QW_ERR_JRET(code);
        }

        QW_TASK_DLOG("no more data in sink and query end, fetched blocks %d rows %" PRId64, pOutput->numOfBlocks,
                     pOutput->numOfRows);

        if (completeTask && !qwKeepTaskAlive(ctx)) {
          QW_ERR_JRET(qwUpdateTaskStatus(QW_FPARAMS(), JOB_TASK_STATUS_SUCC, ctx->dynamicTask));
        }
        if (NULL == pRsp) {
          QW_ERR_JRET(qwMallocFetchRsp(!localRsp, len, &pRsp));
          *pOutput = output;
        } else {
          pOutput->queryEnd = output.queryEnd;
          pOutput->bufStatus = output.bufStatus;
          pOutput->useconds = output.useconds;
        }
        break;
      }

      pOutput->bufStatus = DS_BUF_EMPTY;
      break;
    }

    // get data from sink
    QW_TASK_DLOG("there are data in sink, dataLength:%" PRId64, len);

    *dataLen += len + PAYLOAD_PREFIX_LEN;
    *pRawDataLen += rawLen + PAYLOAD_PREFIX_LEN;

    bool qsTrace = (getenv("TSDB_FETCH_LAT") != NULL);
    int32_t allocLen = sealedOnly ? PAYLOAD_PREFIX_LEN : *dataLen;
    if (qsTrace) {
      t_fetchSeq = atomic_add_fetch_64(&g_fetchSeq, 1);
      qDebug("QS0 ts=%" PRId64 " tid=%" PRId64 " seq=%" PRId64 " dlen=%d so=%d",
            (int64_t)taosGetTimestampUs(), (int64_t)taosGetSelfPthreadId(), t_fetchSeq, (int32_t)*dataLen,
            (int32_t)sealedOnly);
    }
    int64_t qsT0 = qsTrace ? taosGetTimestampUs() : 0;  /* after the log: bracket the allocation only */
    if (sealedOnly) {
      QW_ERR_JRET(qwMallocFetchRsp(!localRsp, allocLen, &pRsp));
      rspCap = allocLen;
    } else if (rspCap < allocLen) {
      int32_t newCap = allocLen + (allocLen >> 1) + 65536;
      QW_ERR_JRET(qwMallocFetchRsp(!localRsp, newCap, &pRsp));
      rspCap = newCap;
    }
    if (qsTrace) {
      int64_t qsT1 = taosGetTimestampUs();
      qDebug("QS1 ts=%" PRId64 " tid=%" PRId64 " seq=%" PRId64 " allocUs=%" PRId64, qsT1,
            (int64_t)taosGetSelfPthreadId(), t_fetchSeq, qsT1 - qsT0);
    }

    // set the serialize start position
    output.pData = pRsp->data + (sealedOnly ? 0 : *dataLen - (len + PAYLOAD_PREFIX_LEN));

    ((int32_t *)output.pData)[0] = len;
    ((int32_t *)output.pData)[1] = rawLen;
    output.pData += sizeof(int32_t) * 2;

    QW_SINK_ENABLE_MEMPOOL(ctx);
    code = exchangeId != 0
               ? dsGetOutputShardForConsumer(ctx->sinkHandle, outputShardId, exchangeId, &output)
               : dsGetOutputShard(ctx->sinkHandle, outputShardId, &output);
    QW_SINK_DISABLE_MEMPOOL(ctx);

    if (code) {
      QW_TASK_ELOG("dsGetDataBlock failed, code:%x - %s", code, tstrerror(code));
      QW_ERR_JRET(code);
    }
    if (getenv("TSDB_FETCH_LAT") != NULL) {
      qDebug("QS2 ts=%" PRId64 " tid=%" PRId64 " seq=%" PRId64 " segs=%d rows=%d",
            (int64_t)taosGetTimestampUs(), (int64_t)taosGetSelfPthreadId(), t_fetchSeq,
            (int32_t)output.numSegs, (int32_t)pOutput->numOfRows);
    }

    if (output.pSegs != NULL) {
      pOutput->pSegs = output.pSegs;
      pOutput->numSegs = output.numSegs;
      pOutput->pSegOwner = output.pSegOwner;
      pOutput->releaseSegOwner = output.releaseSegOwner;
      if (output.compressed) {
        // The segments carry the compressed payload, so the block prefix describes the wire bytes:
        // [compressed length][uncompressed length]. The response-level compLen/payloadLen are
        // derived from the same numbers, which is how the client knows to decompress.
        int32_t segTotal = 0;
        for (int32_t s = 0; s < pOutput->numSegs; ++s) {
          segTotal += pOutput->pSegs[s].len;
        }
        int32_t* pfx = (int32_t*)(output.pData - PAYLOAD_PREFIX_LEN);
        pfx[0] = segTotal;
        pfx[1] = (int32_t)len;
        *dataLen = PAYLOAD_PREFIX_LEN + segTotal;
        *pRawDataLen = PAYLOAD_PREFIX_LEN + (int32_t)len;
      }
      output.pSegs = NULL;
      output.numSegs = 0;
      output.pSegOwner = NULL;
      output.releaseSegOwner = NULL;
    }

    pOutput->queryEnd = output.queryEnd;
    pOutput->precision = output.precision;
    pOutput->bufStatus = output.bufStatus;
    pOutput->useconds = output.useconds;

    if (output.compressed) {
      pOutput->compressed = output.compressed;
    }

    pOutput->numOfCols = output.numOfCols;
    pOutput->numOfRows += output.numOfRows;
    pOutput->numOfBlocks++;

    if (DS_BUF_EMPTY == pOutput->bufStatus && pOutput->queryEnd) {
      QW_TASK_DLOG("task all data fetched and done, fetched blocks %d rows %" PRId64, pOutput->numOfBlocks,
                   pOutput->numOfRows);
      if (completeTask && !qwKeepTaskAlive(ctx)) {
        QW_ERR_JRET(qwUpdateTaskStatus(QW_FPARAMS(), JOB_TASK_STATUS_SUCC, ctx->dynamicTask));
      }
      break;
    }

    /*
     * The client-facing answer normally carries one block. An ordered-output sink is the
     * exception: its blocks are the next rows of one sorted stream, so contiguous blocks may be
     * batched into a single answer (the client splits them back into one block per callback).
     * The batch stays small so one answer never holds a large part of the stream.
     */
    if (0 == ctx->level && !ctx->paraDesc.shardOrderedOutput) {
      QW_TASK_DLOG("task fetched blocks %d rows %" PRId64 ", level %d", pOutput->numOfBlocks, pOutput->numOfRows,
                   ctx->level);
      break;
    }
    if (ctx->subQuery) {
      // A subquery fetch response must carry exactly one block: the consumer decodes each response
      // as a single block and advances its block index once per response.
      QW_TASK_DLOG("task fetched one subquery block, rows:%" PRId64, pOutput->numOfRows);
      break;
    }

    /*
     * How many blocks one response may carry. An in-process fetch names its own bound (one block
     * per handoff, so every block leaves the moment it is asked for); a fetch that has to travel
     * over a connection amortizes the round trip over a transfer batch, bounded by the row budget
     * below as well.
     */
    if (maxBlocks > 0 && pOutput->numOfBlocks >= maxBlocks) {
      QW_TASK_DLOG("task fetched its block bound, blocks:%d rows:%" PRId64, pOutput->numOfBlocks,
                   pOutput->numOfRows);
      break;
    }
    if (ctx->blockTransfer && maxBlocks <= 0 && pOutput->numOfBlocks >= QW_HANDOFF_BATCH_BLOCKS) {
      QW_TASK_DLOG("task fetched a batch of handed-over blocks, blocks:%d rows:%" PRId64,
                   pOutput->numOfBlocks, pOutput->numOfRows);
      break;
    }

    {
      /* An ordered result stream is batched by rows, not by round trip: the client splits the
       * answer back into one block per callback. The budget stays small enough that the first
       * block of a batch is delivered promptly after the message arrives.
       * A classic serial task (no parallel contract, no block handoff) keeps the larger
       * pre-parallel row budget: its fetches travel between nodes and the larger batch keeps
       * their round-trip count low. Parallel and handed-over fetches keep the small batch. */
      bool    serialFetch = !ctx->paraDesc.enabled && !ctx->blockTransfer;
      int64_t minResRows = ctx->paraDesc.shardOrderedOutput ? 262144
                                                            : (serialFetch ? QW_SERIAL_MIN_RES_ROWS : QW_MIN_RES_ROWS);
      if (pOutput->numOfRows >= minResRows || pOutput->numOfBlocks >= 64) {
        QW_TASK_DLOG("task fetched blocks %d rows %" PRId64 " reaches the min rows", pOutput->numOfBlocks,
                     pOutput->numOfRows);
        break;
      }
    }
  }

_return:

  *rspMsg = pRsp;

  return code;
}

int32_t qwGetDeleteResFromSink(QW_FPARAMS_DEF, SQWTaskCtx *ctx, SDeleteRes *pRes) {
  int64_t     len = 0;
  int64_t     rawLen = 0;
  bool        queryEnd = false;
  int32_t     code = 0;
  SOutputData output = {0};

  QW_SINK_ENABLE_MEMPOOL(ctx);
  dsGetDataLength(ctx->sinkHandle, &len, &rawLen, &queryEnd);
  QW_SINK_DISABLE_MEMPOOL(ctx);

  if (len <= 0 || len != sizeof(SDeleterRes)) {
    QW_TASK_ELOG("invalid length from dsGetDataLength, length:%" PRId64, len);
    QW_ERR_RET(TSDB_CODE_QRY_INVALID_INPUT);
  }

  output.pData = taosMemoryCalloc(1, len);
  if (NULL == output.pData) {
    QW_ERR_RET(terrno);
  }

  QW_SINK_ENABLE_MEMPOOL(ctx);
  code = dsGetDataBlock(ctx->sinkHandle, &output);
  QW_SINK_DISABLE_MEMPOOL(ctx);

  if (code) {
    QW_TASK_ELOG("dsGetDataBlock failed, code:%x - %s", code, tstrerror(code));
    taosMemoryFree(output.pData);
    QW_ERR_RET(code);
  }

  SDeleterRes *pDelRes = (SDeleterRes *)output.pData;

  pRes->suid = pDelRes->suid;
  pRes->uidList = pDelRes->uidList;
  pRes->ctimeMs = taosGetTimestampMs();
  pRes->skey = pDelRes->skey;
  pRes->ekey = pDelRes->ekey;
  // pSplitPoints never reaches the wire (tEncodeDeleteRes/tDecodeDeleteRes don't touch it), so
  // there is no old-peer compatibility concern here: pass the real row count straight through.
  // vnodePreProcessDeleteMsg is the only reader, and it fans pSplitPoints out into N independent
  // old-shape delete proposals before anything gets proposed to Raft.
  pRes->pSplitPoints = pDelRes->pIntervals;
  pRes->affectedRows = pDelRes->affectedRows;
  TAOS_STRCPY(pRes->tableFName, pDelRes->tableName);
  TAOS_STRCPY(pRes->tsColName, pDelRes->tsColName);
  pRes->secureDelete |= pDelRes->secureDelete;
  taosMemoryFree(output.pData);

  return TSDB_CODE_SUCCESS;
}

int32_t qwQuickRspFetchReq(QW_FPARAMS_DEF, SQWMsg *qwMsg, int32_t queryCode) {
  if (QUERY_RSP_POLICY_QUICK != tsQueryRspPolicy) {
    return TSDB_CODE_SUCCESS;
  }

  SQWTaskCtx *ctx = NULL;
  bool        quickFetch = false;
  bool        cqQuickFetch = false;
  uint64_t    cqQuickSeq = 0;
  // Keep the execution error when no fetch is waiting for the quick response. QW_ERR_RET
  // (rather than QW_ERR_JRET) does not overwrite code on acquire success.
  int32_t     code = queryCode;
  QW_ERR_RET(qwAcquireTaskCtx(QW_FPARAMS(), &ctx));

  if (TASK_NOTIFY_PARA_SET_UPDATE == qwMsg->msgType) {
    SQWParaSetUpdate update = {.version = qwMsg->paraSetVersion,
                                .pNewInputShards = qwMsg->pNewInputShards,
                                .pRetireParaIds = qwMsg->pRetireParaIds};
    QW_ERR_JRET(qwApplyParaSetUpdate(QW_FPARAMS(), ctx, &update));    goto _return;
  }

  QW_LOCK(QW_WRITE, &ctx->lock);
  if (ctx->cqMode == CQ_QUERY_MODE_DISPATCH) {
    if (!ctx->cqInFlight) {
      QW_UNLOCK(QW_WRITE, &ctx->lock);
      goto _return;
    }
    cqQuickFetch = true;
    cqQuickSeq = ctx->cqInFlightSeq;
  }
  if (!QW_EVENT_RECEIVED(ctx, QW_EVENT_FETCH)) {
    QW_UNLOCK(QW_WRITE, &ctx->lock);
    goto _return;
  }
  atomic_store_8(&ctx->inQuickFetch, 1);
  QW_UNLOCK(QW_WRITE, &ctx->lock);
  quickFetch = true;

  void       *rsp = NULL;
  int32_t     dataLen = 0;
  int32_t     rawLen = 0;
  SOutputData sOutput = {0};
  if (TSDB_CODE_SUCCESS == code) {
    code = qwGetQueryResFromSink(QW_FPARAMS(), ctx, 0, 0, true, 0, ctx->localExec, &dataLen, &rawLen, &rsp,
                                  &sOutput);
  }

  if (code) {
    qwFreeFetchRsp(ctx, rsp);
    rsp = NULL;
    dataLen = 0;
  }

  if (cqQuickFetch && code != TSDB_CODE_SUCCESS) {
    SRpcHandleInfo replyConn = {0};
    (void)qwCqFetchAbort(ctx, cqQuickSeq, &replyConn);
    qwMsg->connInfo = replyConn;
    ctx->dataConnInfo = replyConn;
    QW_SET_EVENT_PROCESSED(ctx, QW_EVENT_FETCH);
    QW_ERR_JRET(qwBuildAndSendFetchRsp(ctx, ctx->fetchMsgType + 1, &qwMsg->connInfo, NULL, 0, code));
    goto _return;
  }

  if (NULL == rsp && TSDB_CODE_SUCCESS == code) {
    /* The sink may hold rows in a not-yet-sealed builder. The producer yielded on the waiting
     * fetch, so nobody will add more rows or seal the stream until it is resumed. */
    if (!sOutput.queryEnd && (DS_BUF_LOW == sOutput.bufStatus || DS_BUF_EMPTY == sOutput.bufStatus)) {
      code = qwWakeProducers(QW_FPARAMS(), ctx, &ctx->dataConnInfo, -1);
    }
    goto _return;
  }

  bool qComplete = false;
  if (NULL != rsp) {
    qComplete = (DS_BUF_EMPTY == sOutput.bufStatus && sOutput.queryEnd);

    qwBuildFetchRsp(rsp, &sOutput, dataLen, rawLen, qComplete);
    if (qComplete) {
      atomic_store_8((int8_t *)&ctx->queryEnd, true);
    }

    if (cqQuickFetch) {
      void         *sendRsp = NULL;
      int32_t       sendLen = 0;
      SRpcHandleInfo replyConn = {0};
      int32_t       cqCode =
          qwCqFetchComplete(ctx, cqQuickSeq, rsp, dataLen, qComplete, &sendRsp, &sendLen, &replyConn);
      rsp = NULL;
      dataLen = 0;
      qwMsg->connInfo = replyConn;
      ctx->dataConnInfo = replyConn;
      if (cqCode != TSDB_CODE_SUCCESS) {
        int32_t sendCode = qwHandleCqFetchError(ctx, qwMsg, cqCode, cqQuickSeq);
        code = sendCode == TSDB_CODE_SUCCESS ? cqCode : sendCode;
        goto _return;
      }
      rsp = sendRsp;
      dataLen = sendLen;
    }
  }

  qwMsg->connInfo = ctx->dataConnInfo;
  QW_SET_EVENT_PROCESSED(ctx, QW_EVENT_FETCH);

  if (QW_IS_SUBQ(ctx)) {
    int32_t tcode = qwChkSaveSubQFetchRsp(QW_FPARAMS(), ctx, rsp, dataLen, code, ctx->queryEnd);
    if (TSDB_CODE_SUCCESS == code && tcode) {
      code = tcode;
    }
  }

  QW_ERR_JRET(qwBuildAndSendFetchRspEx(ctx, ctx->fetchMsgType + 1, &qwMsg->connInfo, rsp, dataLen, code, &sOutput));
  rsp = NULL;

  QW_TASK_DLOG("fetch rsp send, handle:%p, code:%x - %s, dataLen:%d", qwMsg->connInfo.handle, code, tstrerror(code),
               dataLen);

  if (qComplete) {
    (void)qwFailPendingClientFetches(QW_FPARAMS(), ctx, TSDB_CODE_SUCCESS, true);
  } else {
    SQWPendingClientFetch nextFetch = {0};
    if (qwPopPendingClientFetch(ctx, &nextFetch) == TSDB_CODE_SUCCESS) {
      ctx->fetchMsgType = nextFetch.fetchMsgType;
      ctx->dataConnInfo = nextFetch.connInfo;
      QW_SET_EVENT_RECEIVED(ctx, QW_EVENT_FETCH);
    }
  }

_return:

  if (ctx) {
    if (quickFetch) {
      bool dropReceived = false;
      QW_LOCK(QW_WRITE, &ctx->lock);
      dropReceived = QW_EVENT_RECEIVED(ctx, QW_EVENT_DROP);
      atomic_store_8(&ctx->inQuickFetch, 0);
      qwFreeCompletedSink(QW_FPARAMS(), ctx);
      QW_UNLOCK(QW_WRITE, &ctx->lock);

      if (dropReceived) {
        // Drop only records the event while quick fetch is using the sink.
        // Run the deferred drop after leaving quick fetch so the sink is not destroyed mid-fetch.
        int32_t dropCode = qwDropTask(QW_FPARAMS());
        if (TSDB_CODE_SUCCESS == code && dropCode) {
          code = dropCode;
        }
      }
    }
    qwReleaseTaskCtx(mgmt, ctx);
  }

  return code;
}

int32_t qwStartDynamicTaskNewExec(QW_FPARAMS_DEF, SQWTaskCtx *ctx, SQWMsg *qwMsg) {
#if 0
  if (!atomic_val_compare_exchange_8((int8_t*)&ctx->queryExecDone, true, false)) {
    QW_TASK_ELOG("dynamic task prev exec not finished, execDone:%d", ctx->queryExecDone);
    return TSDB_CODE_ACTION_IN_PROGRESS;
  }
  if (!atomic_val_compare_exchange_8((int8_t*)&ctx->queryEnd, true, false)) {
    QW_TASK_ELOG("dynamic task prev exec not finished, queryEnd:%d", ctx->queryEnd);
    return TSDB_CODE_ACTION_IN_PROGRESS;
  }
#else
  ctx->queryExecDone = false;
  ctx->queryEnd = false;
#endif

  // a fresh dynamic execution must not carry the previous execution's error text
  QW_LOCK(QW_WRITE, &ctx->extErrLock);
  ctx->extErrMsg[0] = '\0';
  QW_UNLOCK(QW_WRITE, &ctx->extErrLock);

  QW_SINK_ENABLE_MEMPOOL(ctx);
  dsReset(ctx->sinkHandle);
  QW_SINK_DISABLE_MEMPOOL(ctx);

  qUpdateOperatorParam(ctx->taskHandle, (void*)qwMsg->msg);

  // The CQUERY message runs asynchronously, so keep the original fetch
  // connection for qwProcessCQuery to return its result to the scheduler.
  ctx->fetchMsgType = qwMsg->msgType;
  ctx->dataConnInfo = qwMsg->connInfo;
  QW_SET_EVENT_RECEIVED(ctx, QW_EVENT_FETCH);

  // The running/in-queue decision must be made under ctx->lock together with
  // the queryContinue arm: qwProcessCQuery's exit check reads queryContinue and
  // switches the phase to POST_CQUERY under the same lock. Without this lock the
  // fetch thread may observe PRE_CQUERY and arm queryContinue after the loop has
  // already decided to exit with queryContinue==0 -- the new execution never
  // starts, the pending fetch event is never answered and the fetching task
  // (e.g. a vtable merge parent) waits forever. Mirrors qwProcessFetch's
  // continue path, which already serializes on ctx->lock.
  bool        reQueue = false;
  SQWParaCtx* pPara0 = NULL;
  QW_LOCK(QW_WRITE, &ctx->lock);
  if (QW_QUERY_RUNNING(ctx)) {
    atomic_store_8((int8_t *)&ctx->queryContinue, 1);
    QW_TASK_DLOG("the %dth dynamic task exec started, continue running", ctx->dynExecId++);
  } else {
    /*
     * A dynamic subplan answers its CQUERYs per para: the handler runs a para only when that
     * para is queued. A whole-stream fetch names para 0, whose phase the initial execution left
     * at RUNNING, so queue it through the same path a shard fetch uses instead of sending a bare
     * CQUERY that the handler would reject as stale. The ctx-level flag belongs to plans without
     * per-para execution and is left untouched here.
     */
    if (ctx->paraDesc.dynamicShards && NULL != ctx->pParas) {
      int32_t      paraId = 0;
      SQWParaCtx** ppPara = taosHashGet(ctx->pParas, &paraId, sizeof(paraId));
      if (NULL != ppPara) {
        pPara0 = *ppPara;
      }
    }
    if (NULL != pPara0) {
      QW_TASK_DLOG("the %dth dynamic task exec started", ctx->dynExecId++);
    } else if (0 == atomic_load_8((int8_t *)&ctx->queryInQueue)) {
      atomic_store_8((int8_t *)&ctx->queryInQueue, 1);
      QW_TASK_DLOG("the %dth dynamic task exec started", ctx->dynExecId++);
      reQueue = true;
    }
  }
  QW_UNLOCK(QW_WRITE, &ctx->lock);

  // Queueing takes the para's lock and sends; both must happen outside ctx->lock, or a fetch
  // thread holding that lock can deadlock against this handler (the lock covers the
  // running/continue arm deliberately).
  if (NULL != pPara0) {
    QW_ERR_RET(qwQueueParaQuery(QW_FPARAMS(), ctx, pPara0, &qwMsg->connInfo));
  }
  if (reQueue) {
    QW_ERR_RET(qwBuildAndSendCQueryMsg(QW_FPARAMS(), &qwMsg->connInfo, ctx->taskType));
  }

  return TSDB_CODE_SUCCESS;
}

// Two-pass rescan (vtable PERCENTILE phase-2): task/sink/reader were kept alive past
// phase-1 EOF (see noQuickFree gate in qwHandleTaskComplete). Reset for phase-2: reuse
// the same reader (qUpdateOperatorParam carries DYN_TYPE_TWO_PASS_RESCAN so the origin
// TableScan calls tsdReaderResetStatus -- version-stable), reset sink, re-run cquery.
int32_t qwStartTwoPassRescanExec(QW_FPARAMS_DEF, SQWTaskCtx *ctx, SQWMsg *qwMsg, bool *pRspSent) {
  int32_t code = 0;
  *pRspSent = false;
  QW_TASK_DLOG("two-pass rescan start, expectedParas:%d, finishedParas:%d, execDone:%d", ctx->expectedParas,
               ctx->finishedParas, ctx->queryExecDone);

  // The idempotency guard, the pOpParam swap (mirrors qwUpdateTaskOperatorParamFromMsg),
  // the cquery re-queue and the keep-alive disarm all run in one write-lock critical
  // section, and noQuickFree/phase2RescanPending are only disarmed after the phase-2
  // cquery is actually queued -- a concurrent reader (qwKeepTaskAlive/qwExecTask/
  // qwHandleTaskComplete) never observes a disarmed task whose rescan never launched.
  QW_LOCK(QW_WRITE, &ctx->lock);

  // Idempotency guard: phase-2 must only start from phase-1 EOF (queryEnd==1). A
  // retransmitted/duplicated phase-2 fetch would re-run dsReset + reader reset while
  // the first phase-2 cquery is filling the sink.
  if (!atomic_val_compare_exchange_8((int8_t*)&ctx->queryEnd, 1, 0)) {
    // The duplicate's fetch pre-processing (qwMsg.c) re-armed phase2RescanPending --
    // disarm it again so a later param-carrying fetch is not misrouted here.
    atomic_store_8(&ctx->phase2RescanPending, false);
    // The CAS also fails when the phase-2 cquery already started (queryEnd==0) and then
    // FAILED. Answering those fetches with an empty non-completed rsp would spin the
    // client retry loop forever -- one fresh pOpParam burned per round, no explicit
    // failure until the exchange-side retry cap. Surface the sticky job error instead
    // (same failure check as qwGetQueryResFromSink).
    if (ctx->pJobInfo &&
        (atomic_load_8(&ctx->pJobInfo->retired) || atomic_load_32(&ctx->pJobInfo->errCode))) {
      int32_t jobErr = atomic_load_32(&ctx->pJobInfo->errCode);
      if (TSDB_CODE_SUCCESS == jobErr) {
        jobErr = TSDB_CODE_QRY_TASK_NOT_EXIST;
      }
      QW_UNLOCK(QW_WRITE, &ctx->lock);
      QW_TASK_ELOG("two-pass rescan on failed job, queryEnd:%d execDone:%d, error:%s",
                   atomic_load_8((int8_t*)&ctx->queryEnd), ctx->queryExecDone, tstrerror(jobErr));
      qDestroyOperatorParam(qwMsg->msg);  // not consumed on this path -- avoid the leak
      qwMsg->msg = NULL;                     // ownership gone: never leave a dangling pointer on qwMsg
      QW_ERR_RET(jobErr);
    }
    QW_UNLOCK(QW_WRITE, &ctx->lock);
    QW_TASK_WLOG("two-pass rescan skipped, queryEnd:%d execDone:%d (duplicate phase-2 fetch?)",
                 atomic_load_8((int8_t*)&ctx->queryEnd), ctx->queryExecDone);
    // the rescan operator param is not consumed on this path -- destroy it (the caller
    // unconditionally clears qwMsg->msg after we return, so it would otherwise leak)
    qDestroyOperatorParam(qwMsg->msg);
    qwMsg->msg = NULL;  // ownership gone; the send-failure return below must not see a dangling pointer
    // Answer the duplicate explicitly: an empty, non-completed fetch rsp drives the
    // client's two-pass retry loop (back off + re-fetch) instead of hanging on an
    // unanswered RPC (qwProcessFetch sends nothing for a success + NULL-rsp return).
    code = qwBuildAndSendFetchRsp(ctx, qwMsg->msgType + 1, &qwMsg->connInfo, NULL, 0, TSDB_CODE_SUCCESS);
    if (TSDB_CODE_SUCCESS != code) {
      // Propagate the send failure: the caller's common response path retries with an
      // error rsp so the client is never left hanging on an unanswered RPC.
      QW_TASK_ELOG("two-pass rescan duplicate fetch rsp send fail, code:%x - %s", code, tstrerror(code));
      return code;
    }
    // The duplicate fetch is fully answered here -- tell the caller so its common
    // response path (post-phase error rsp) does not send a SECOND rsp to the client.
    *pRspSent = true;
    // Same event contract as the normal rescan path below: the client is waiting for
    // phase-2 data, later data-ready notification may push the result proactively.
    QW_SET_EVENT_RECEIVED(ctx, QW_EVENT_FETCH);
    return TSDB_CODE_SUCCESS;
  }
  if (NULL == ctx->taskHandle || NULL == ctx->sinkHandle) {
    // task/sink were freed by an error/DROP racing the phase-2 fetch -- refuse instead
    // of dereferencing NULL in qUpdateOperatorParam/dsReset.
    // Roll the CAS back and disarm the pending flag (same critical section): leaving
    // queryEnd==0 with the flag armed would misroute a retried phase-2 fetch into the
    // duplicate branch above (empty non-completed rsp -> client retry spin) instead of
    // reaching this same explicit refusal -- each retry must fail fast with NOT_EXIST.
    // noQuickFree must be cleared too: the PRE_FETCH not-exist gate is
    // `queryEnd && !qwKeepTaskAlive(ctx)` -- an armed noQuickFree keeps the task
    // "kept alive" and the gate never fires, so the refusal above would not be
    // reproducible on retry (there is no handle left to protect anyway).
    atomic_store_8(&ctx->phase2RescanPending, false);
    atomic_store_8(&ctx->noQuickFree, false);
    atomic_store_8((int8_t*)&ctx->queryEnd, 1);
    QW_UNLOCK(QW_WRITE, &ctx->lock);
    QW_TASK_ELOG("two-pass rescan on task without handle, taskHandle:%p sinkHandle:%p", ctx->taskHandle,
                 ctx->sinkHandle);
    qDestroyOperatorParam(qwMsg->msg);  // not consumed on this path either -- avoid the leak
    qwMsg->msg = NULL;                   // ownership gone: never leave a dangling pointer on qwMsg
    QW_ERR_RET(TSDB_CODE_QRY_TASK_NOT_EXIST);
  }

  // dsReset vs. a concurrently running cquery executor is safe by construction:
  // 1) The CAS above requires queryEnd==1, which is only stored after a fetch observed
  //    qComplete = (sink drained && sink query-side end) -- and that end flag is set by
  //    dsEndPut, the executor's LAST sink operation of phase-1. So while queryEnd==1 no
  //    executor thread can still be writing this sink. (The one queryEnd==true-with-live-
  //    exec shape, dynamicTask, is routed to qwStartDynamicTaskNewExec before we can be
  //    reached -- see the dispatch order in qwProcessFetch.)
  // 2) A cquery thread between loop iterations re-checks queryEnd under this same ctx
  //    write lock (qwProcessCQuery loop tail): it either exited before our CAS, or
  //    observes queryEnd==0 + queryContinue armed once we release and re-execs into the
  //    reset sink with the phase-2 param already swapped below.
  // 3) The cquery msg queued further down is sent after the param swap in program order,
  //    so its executor cannot start before the phase-2 param is in place.
  QW_SINK_ENABLE_MEMPOOL(ctx);
  dsReset(ctx->sinkHandle);
  QW_SINK_DISABLE_MEMPOOL(ctx);

  ctx->queryExecDone = false;
  qUpdateOperatorParam(ctx->taskHandle, (void*)qwMsg->msg);

  ctx->fetchMsgType = qwMsg->msgType;
  ctx->dataConnInfo = qwMsg->connInfo;
  QW_SET_EVENT_RECEIVED(ctx, QW_EVENT_FETCH);

  // Keep noQuickFree/phase2RescanPending armed until the phase-2 cquery is actually
  // queued: the keep-alive guarantee must not be lifted for a rescan that never launched.
  // Sending under the write lock has precedent in qwProcessFetch.
  if (QW_QUERY_RUNNING(ctx)) {
    atomic_store_8((int8_t *)&ctx->queryContinue, 1);
  } else if (0 == atomic_load_8((int8_t *)&ctx->queryInQueue)) {
    atomic_store_8((int8_t *)&ctx->queryInQueue, 1);
    code = qwBuildAndSendCQueryMsg(QW_FPARAMS(), &qwMsg->connInfo, ctx->taskType);
    if (TSDB_CODE_SUCCESS != code) {
      // The rescan cquery was never queued: roll the whole re-arm back inside the same
      // critical section. The caller answers this fetch with an error rsp, so the query
      // is being torn down -- the keep-alive has nothing left to protect. Disarm it too
      // (the no-handle branch above does the same for phase2RescanPending): an armed
      // noQuickFree with no rescan ever launching would only delay the completion-path
      // free until the DROP cascade, and any late fetch now fails fast at the PRE_FETCH
      // "query already end" gate instead of re-entering this function.
      qRemoveOperatorParam(ctx->taskHandle, qwMsg->msg);
      qwMsg->msg = NULL;  // freed above, or owned by the operator chain -- gone either way
      ctx->queryExecDone = true;
      atomic_store_8((int8_t *)&ctx->queryInQueue, 0);
      atomic_store_8((int8_t *)&ctx->queryEnd, 1);
      atomic_store_8(&ctx->noQuickFree, false);
      atomic_store_8(&ctx->phase2RescanPending, false);
      QW_UNLOCK(QW_WRITE, &ctx->lock);
      QW_ERR_RET(code);
    }
  }

  // Phase-2 is armed (cquery queued, or the task loop still running): now lift
  // keep-alive (phase-2 EOF does normal cleanup) and disarm the dispatch flag.
  atomic_store_8(&ctx->noQuickFree, false);
  atomic_store_8(&ctx->phase2RescanPending, false);
  QW_UNLOCK(QW_WRITE, &ctx->lock);

  return TSDB_CODE_SUCCESS;
}

/**
  @brief Update the operator param from the notify msg.
  @note  To avoid use-after-free error, we need to lock the ctx
         before updating the operator param.
*/
int32_t qwUpdateTaskOperatorParamFromMsg(QW_FPARAMS_DEF, SQWTaskCtx* ctx,
                                         SQWMsg* qwMsg) {
  QW_LOCK(QW_WRITE, &ctx->lock);

  if (!ctx->queryEnd && ctx->taskHandle != NULL) {
    qUpdateOperatorParam(ctx->taskHandle, (void*)qwMsg->msg);
  } else {
    qDestroyOperatorParam(qwMsg->msg);
  }

  QW_UNLOCK(QW_WRITE, &ctx->lock);

  return TSDB_CODE_SUCCESS;
}

int32_t qwAppendToSubQWaitList(SQWTaskCtx *ctx, SQWMsg *qwMsg) {
  if (NULL == ctx->subQRes.waitList) {
    ctx->subQRes.waitList = taosArrayInit(16, sizeof(SQWWaitItem));
    if (NULL == ctx->subQRes.waitList) {
      return terrno;
    }
  }

  SResFetchReq* pReq = (SResFetchReq*)qwMsg->req;
  SQWWaitItem item = {.srcTaskId = pReq->srcTaskId, .blockIdx = pReq->blockIdx, .reqMsgType = qwMsg->msgType, .connInfo = qwMsg->connInfo};
  if (NULL == taosArrayPush(ctx->subQRes.waitList, &item)) {
    return terrno;
  }

  return TSDB_CODE_SUCCESS;
}

int32_t qwHandleScalarSubQFetch(QW_FPARAMS_DEF, SQWTaskCtx *ctx, bool* toFetch, void** ppRes, int32_t* dataLen) {
  int32_t code = 0;
  if (TSDB_CODE_SUCCESS != ctx->subQRes.code) {
    qError("scalar subQ already failed with error:%s", tstrerror(ctx->subQRes.code));
    return ctx->subQRes.code;
  }

  if (atomic_load_8(&ctx->subQRes.fetchDone)) {
    return qwCloneSubQRsp(QW_FPARAMS(), ctx, ppRes, dataLen, toFetch, &ctx->subQRes.scalarRsp);
  }

  *toFetch = true;

  return code;
}

int32_t qwHandleNonScalarSubQFetch(QW_FPARAMS_DEF, SQWTaskCtx* ctx, bool* toFetch, void** ppRes, int32_t* dataLen,
                                   SQWMsg* qwMsg) {
  SResFetchReq* pReq = qwMsg->req;
  SQWSubQRes* pSub = &ctx->subQRes;
  *toFetch = false;

  taosWWaitLockLatch(&pSub->lock);
  size_t count = taosArrayGetSize(pSub->rspList);
  int32_t code = pSub->code;
  if (code == TSDB_CODE_SUCCESS) {
    if (pReq->blockIdx < count) {
      SQWRspItem* item = taosArrayGet(pSub->rspList, pReq->blockIdx);
      code = qwCloneSubQRsp(QW_FPARAMS(), ctx, ppRes, dataLen, toFetch, item);
    } else if (pReq->blockIdx != count || pSub->fetchDone) {
      QW_TASK_ELOG("invalid subQ block index:%" PRIu64 ", cached:%zu, done:%d", pReq->blockIdx, count, pSub->fetchDone);
      code = TSDB_CODE_QRY_INVALID_INPUT;
    } else if (pSub->fetchPending) {
      code = qwAppendToSubQWaitList(ctx, qwMsg);
    } else {
      pSub->fetchPending = true;
      *toFetch = true;
    }
  }
  taosWUnLockLatch(&pSub->lock);

  return code;
}

int32_t qwHandleSubQueryFetch(QW_FPARAMS_DEF, SQWTaskCtx *ctx, bool* toFetch, void** ppRes, int32_t* dataLen, SQWMsg *qwMsg) {
  return QW_IS_SCALAR_SUBQ(ctx) ? qwHandleScalarSubQFetch(QW_FPARAMS(), ctx, toFetch, ppRes, dataLen) : qwHandleNonScalarSubQFetch(QW_FPARAMS(), ctx, toFetch, ppRes, dataLen, qwMsg);
}

int32_t qwHandlePrePhaseEvents(QW_FPARAMS_DEF, int8_t phase, SQWPhaseInput *input, SQWPhaseOutput *output) {
  int32_t     code = 0;
  SQWTaskCtx *ctx = NULL;

  if (output) {
    output->queryStopped = false;
  }

  QW_TASK_DLOG("start to handle event at phase %s", qwPhaseStr(phase));

  QW_ERR_JRET(qwAcquireTaskCtx(QW_FPARAMS(), &ctx));

  QW_LOCK(QW_WRITE, &ctx->lock);

  if (ctx->pJobInfo && (atomic_load_8(&ctx->pJobInfo->retired) || atomic_load_32(&ctx->pJobInfo->errCode))) {
    QW_TASK_ELOG("job already failed, error:%s", tstrerror(ctx->pJobInfo->errCode));
    QW_ERR_JRET(ctx->pJobInfo->errCode);
  }

  switch (phase) {
    case QW_PHASE_PRE_QUERY: {
      if (atomic_load_8((int8_t *)&ctx->queryEnd) && !ctx->dynamicTask) {
        QW_TASK_ELOG("query already end, phase:%d", phase);
        QW_ERR_JRET(TSDB_CODE_QW_MSG_ERROR);
      }
      
      if (QW_EVENT_PROCESSED(ctx, QW_EVENT_DROP)) {
        QW_TASK_ELOG("task already dropped at phase %s", qwPhaseStr(phase));
        QW_ERR_JRET(TSDB_CODE_QRY_TASK_STATUS_ERROR);
      }

      if (QW_EVENT_RECEIVED(ctx, QW_EVENT_DROP)) {
        QW_ERR_JRET(qwDropTask(QW_FPARAMS()));

        // qwBuildAndSendDropRsp(&ctx->ctrlConnInfo, code);
        // QW_TASK_DLOG("drop rsp send, handle:%p, code:%x - %s", ctx->ctrlConnInfo.handle, code, tstrerror(code));

        QW_ERR_JRET(ctx->rspCode);
      }

      if (TSDB_CODE_SUCCESS != input->code) {
        QW_TASK_ELOG("task already failed at phase %s, code:0x%x", qwPhaseStr(phase), input->code);
        ctx->ctrlConnInfo.handle = NULL;
        (void)qwDropTask(QW_FPARAMS());

        QW_ERR_JRET(input->code);
      }

      QW_ERR_JRET(qwUpdateTaskStatus(QW_FPARAMS(), JOB_TASK_STATUS_EXEC, ctx->dynamicTask));
      break;
    }
    case QW_PHASE_PRE_FETCH: {
      if (atomic_load_8((int8_t *)&ctx->queryEnd) && !qwKeepTaskAlive(ctx) && !ctx->subQuery) {
        QW_TASK_ELOG("query already end, phase:%d", phase);
        QW_ERR_JRET(TSDB_CODE_QW_MSG_ERROR);
      }
      
      if (QW_EVENT_PROCESSED(ctx, QW_EVENT_DROP) || QW_EVENT_RECEIVED(ctx, QW_EVENT_DROP)) {
        QW_TASK_WLOG("task dropping or already dropped, phase:%s", qwPhaseStr(phase));
        QW_ERR_JRET(ctx->rspCode);
      }

      if (ctx->rspCode) {
        QW_TASK_ELOG("task already failed cause of %s, phase:%s", tstrerror(ctx->rspCode), qwPhaseStr(phase));
        QW_ERR_JRET(ctx->rspCode);
      }

      if (!ctx->queryRsped) {
        QW_TASK_ELOG("ready msg has not been processed, phase:%s", qwPhaseStr(phase));
        QW_ERR_JRET(TSDB_CODE_QRY_TASK_MSG_ERROR);
      }
      break;
    }
    case QW_PHASE_PRE_CQUERY: {
      if (atomic_load_8((int8_t *)&ctx->queryEnd) && !ctx->dynamicTask) {
        QW_TASK_DLOG("skip continuation for ended query, phase:%s", qwPhaseStr(QW_GET_PHASE(ctx)));
        atomic_store_8((int8_t *)&ctx->queryInQueue, 0);
        if (output) {
          output->queryStopped = true;
        }
        code = ctx->rspCode;
        goto _return;
      }
      
      if (QW_EVENT_PROCESSED(ctx, QW_EVENT_DROP)) {
        QW_TASK_WLOG("task already dropped, phase:%s", qwPhaseStr(phase));
        QW_ERR_JRET(ctx->rspCode);
      }

      if (ctx->rspCode) {
        QW_TASK_ELOG("task already failed cause of %s, phase:%s", tstrerror(ctx->rspCode), qwPhaseStr(phase));
        QW_ERR_JRET(ctx->rspCode);
      }

      if (QW_EVENT_RECEIVED(ctx, QW_EVENT_DROP)) {
        QW_ERR_JRET(qwDropTask(QW_FPARAMS()));

        // qwBuildAndSendDropRsp(&ctx->ctrlConnInfo, code);
        // QW_TASK_DLOG("drop rsp send, handle:%p, code:%x - %s", ctx->ctrlConnInfo.handle, code, tstrerror(code));

        QW_ERR_JRET(ctx->rspCode);
      }

      break;
    }
    default:
      QW_TASK_ELOG("invalid phase %s", qwPhaseStr(phase));
      QW_ERR_JRET(TSDB_CODE_APP_ERROR);
  }

  if (ctx->rspCode) {
    QW_TASK_ELOG("task already failed at phase %s, code:%s", qwPhaseStr(phase), tstrerror(ctx->rspCode));
    QW_ERR_JRET(ctx->rspCode);
  }

  QW_SET_PHASE(ctx, phase);
  if (QW_PHASE_PRE_CQUERY == phase && ctx->paraDesc.enabled) {
    (void)atomic_add_fetch_32(&ctx->refCount, 1);
  }

_return:

  if (ctx) {
    QW_UPDATE_RSP_CODE(ctx, code);

    if (QW_PHASE_PRE_CQUERY == phase && code) {
      QW_SET_PHASE(ctx, QW_PHASE_POST_CQUERY);
    }

    QW_UNLOCK(QW_WRITE, &ctx->lock);
    qwReleaseTaskCtx(mgmt, ctx);
  }

  if (code != TSDB_CODE_SUCCESS && code != TSDB_CODE_QRY_TASK_CTX_NOT_EXIST) {
    QW_TASK_ELOG("end to handle event at phase %s, code:%s", qwPhaseStr(phase), tstrerror(code));
  } else {
    QW_TASK_DLOG("end to handle event at phase %s, code:%s", qwPhaseStr(phase), tstrerror(code));
  }

  QW_RET(code);
}

int32_t qwHandlePostPhaseEvents(QW_FPARAMS_DEF, int8_t phase, SQWPhaseInput *input, SQWPhaseOutput *output) {
  int32_t        code = 0;
  SQWTaskCtx    *ctx = NULL;
  SRpcHandleInfo connInfo = {0};
  bool           notifyLocalFetch = false;

  QW_TASK_DLOG("start to handle event at phase %s", qwPhaseStr(phase));

  QW_ERR_JRET(qwAcquireTaskCtx(QW_FPARAMS(), &ctx));

  QW_LOCK(QW_WRITE, &ctx->lock);

  if (QW_EVENT_PROCESSED(ctx, QW_EVENT_DROP)) {
    QW_TASK_WLOG("task already dropped, phase:%s", qwPhaseStr(phase));
    QW_ERR_JRET(ctx->rspCode);
  }

  if (QW_EVENT_RECEIVED(ctx, QW_EVENT_DROP)) {
    if (QW_PHASE_POST_FETCH != phase || ((!QW_QUERY_RUNNING(ctx)) && qwTaskNotInExec(ctx))) {
      QW_TASK_WLOG("drop task in post phase:%s, sinkHandle:%p, thread:%" PRId64, qwPhaseStr(phase), ctx->sinkHandle,
                   taosGetSelfPthreadId());
      QW_ERR_JRET(qwDropTask(QW_FPARAMS()));
      QW_ERR_JRET(ctx->rspCode);
    }
  }

  if (ctx->rspCode) {
    QW_TASK_ELOG("task already failed, phase %s, error:%x - %s", qwPhaseStr(phase), ctx->rspCode,
                 tstrerror(ctx->rspCode));
    QW_ERR_JRET(ctx->rspCode);
  }

  QW_ERR_JRET(input->code);

_return:

  if (TSDB_CODE_SUCCESS == code && QW_PHASE_POST_QUERY == phase) {
    code = qwUpdateTaskStatus(QW_FPARAMS(), JOB_TASK_STATUS_PART_SUCC, ctx->dynamicTask);
    if (code == TSDB_CODE_QRY_TASK_SUCC_TO_PARTSUSS && ctx->queryRsped) {
      QW_TASK_DLOG("skip error: %s. ", tstrerror(code));
      code = TSDB_CODE_SUCCESS;
    }
    ctx->queryGotData = true;
  }

  /* Deferring to the first-output gate is only meaningful when that gate exists. A dynamic-shard
   * subplan starts without a ready-para map (its shards are grown on demand), so rspState keeps
   * its zero value QW_RSP_WAIT_OUTPUT while nothing can ever claim the response; without the
   * pReadyParas check such a task (a merge-query, which has no preprocess quick response) would
   * never answer the client and the query would hang. */
  if (QW_PHASE_POST_QUERY == phase && ctx && !ctx->queryRsped &&
      !(TSDB_CODE_SUCCESS == input->code && ctx->activation == QW_TASK_ACTIVE &&
        (ctx->expectedParas > 1 || ctx->paraDesc.dynamicShards) &&
        /* Only a task with a live para-response state can defer the answer to the para-ready
         * path. A dynamic scan source that ran no para (its first fetch names one) has no such
         * state; it must acknowledge the query now like an ordinary scan producer, or its
         * consumer level never becomes ready. */
        ctx->pReadyParas != NULL &&
        ctx->rspState == QW_RSP_WAIT_OUTPUT)) {
    bool   rsped = false;
    SQWMsg qwMsg = {.msgType = ctx->queryMsgType, .connInfo = ctx->ctrlConnInfo};
    qwDbgSimulateRedirect(&qwMsg, ctx, &rsped);
    qwDbgSimulateDead(QW_FPARAMS(), ctx, &rsped);
    if (!rsped) {
      int32_t newCode = qwSendQueryRsp(QW_FPARAMS(), input->msgType + 1, ctx, code, false);
      if (TSDB_CODE_SUCCESS != newCode && TSDB_CODE_SUCCESS == code) {
        code = newCode;
      }
    }
  }

  if (ctx) {
    QW_UPDATE_RSP_CODE(ctx, code);
    notifyLocalFetch = TSDB_CODE_SUCCESS != code && ctx->paraDesc.enabled;

    if (QW_PHASE_POST_CQUERY != phase) {
      QW_SET_PHASE(ctx, phase);
    }

    qwFreeCompletedSink(QW_FPARAMS(), ctx);

    if (code) {
      (void)qwUpdateTaskStatus(QW_FPARAMS(), JOB_TASK_STATUS_FAIL,
                               ctx->dynamicTask);  // already in error, ignore new error
    }

    QW_UNLOCK(QW_WRITE, &ctx->lock);
    if (notifyLocalFetch) {
      int32_t notifyCode = qwNotifyLocalFetch(ctx);
      if (TSDB_CODE_SUCCESS != notifyCode) {
        QW_TASK_ELOG("notify local fetch after phase failure failed, code:%s", tstrerror(notifyCode));
      }
    }
    qwReleaseTaskCtx(mgmt, ctx);
  }

  QW_TASK_DLOG("end to handle event at phase %s, code:%x - %s", qwPhaseStr(phase), code, tstrerror(code));

  QW_RET(code);
}

int32_t qwAbortPrerocessQuery(QW_FPARAMS_DEF) {
  int32_t     code = TSDB_CODE_SUCCESS;
  SQWTaskCtx *ctx = NULL;

  QW_ERR_RET(qwAcquireTaskCtx(QW_FPARAMS(), &ctx));

  QW_LOCK(QW_WRITE, &ctx->lock);
  QW_ERR_JRET(qwDropTask(QW_FPARAMS()));

_return:

  QW_UNLOCK(QW_WRITE, &ctx->lock);    

  return code;
}

int32_t qwPreprocessQuery(QW_FPARAMS_DEF, SQWMsg *qwMsg) {
  int32_t     code = TSDB_CODE_SUCCESS;
  SQWTaskCtx *ctx = NULL;
  SNodeListNode* pTemplates = NULL;
  SNode* pTimeInit = NULL;

  QW_ERR_JRET(tValidateCorrelationParams(qwMsg->pCorrelationParamDefs, qwMsg->pCorrelationParamValues));
  QW_ERR_JRET(qwDecodeCorrelationTemplates(qwMsg, &pTemplates));
  QW_ERR_JRET(qwDecodeCorrelationTimeInit(qwMsg, &pTimeInit));
  if ((NULL != pTemplates || NULL != pTimeInit || NULL != qwMsg->pCorrelationParamDefs ||
       NULL != qwMsg->pCorrelationParamValues) &&
      (NULL == qwMsg->pCorrelation || 0 == qwMsg->pCorrelation->rootExecutionId)) {
    QW_ERR_JRET(TSDB_CODE_QRY_INVALID_MSG);
  }

  QW_ERR_JRET(qwRegisterQueryBrokenLinkArg(QW_FPARAMS(), &qwMsg->connInfo));

  QW_ERR_JRET(qwAddTaskCtx(QW_FPARAMS()));

  QW_ERR_JRET(qwAcquireTaskCtx(QW_FPARAMS(), &ctx));

  QW_LOCK(QW_WRITE, &ctx->lock);

  if (QW_EVENT_PROCESSED(ctx, QW_EVENT_DROP) || QW_EVENT_RECEIVED(ctx, QW_EVENT_DROP)) {
    QW_TASK_WLOG("task dropping or already dropped, drop event:%d", QW_GET_EVENT(ctx, QW_EVENT_DROP));
    QW_ERR_JRET(ctx->rspCode);
  }

  ctx->subQuery = TEST_SUBQUERY_MASK(qwMsg->msgMask);
  ctx->subQType = qwMsg->subQType;
  ctx->cqMode = qwMsg->cqMode;
  ctx->cqVersion = qwMsg->cqVersion;
  ctx->cqStartupId = qwMsg->cqStartupId;
  if (NULL != qwMsg->pCorrelation) {
    ctx->correlation = *qwMsg->pCorrelation;
  }
  ctx->paraOutputShardsCapable = qwMsg->msgInfo.paraOutputShardsCapable;
  ctx->fetchWindow = qwMsg->msgInfo.fetchWindow > 1
                          ? TMIN(qwMsg->msgInfo.fetchWindow, TSDB_FETCH_WINDOW_MAX)
                          : 1;
  ctx->ctrlConnInfo = qwMsg->connInfo;
  ctx->sId = sId;
  ctx->phase = -1;

  if (qwMsg->msgInfo.paraPreprocessEnabled) {
    QW_ERR_JRET(qwSavePreprocessedPlan(ctx, qwMsg));
    qwClampParaOutputShards(mgmt, ctx);
    QW_ERR_JRET(qwFinalizeRangeDomainBounds(ctx->pPreprocessedPlan));
    QW_ERR_JRET(qwSaveParaTemplate(ctx, qwMsg));
    QW_TASK_DLOG("preprocess parallel contract assigned, inputType:%d inputMethod:%d maxParaCount:%d outputMode:%d "
                 "fetchMode:%d", ctx->paraDesc.inputType, ctx->paraDesc.inputMethod, ctx->paraDesc.maxParaCount,
                 ctx->paraDesc.outputMode, ctx->paraDesc.fetchMode);
  }

  if (NULL != gMemPoolHandle) {
    QW_ERR_JRET(qwInitSession(QW_FPARAMS(), ctx, &ctx->memPoolSession));
  }

  if (qwMsg->hasSubEndpoints && NULL != mgmt->msgCb.pSubQCache) {
    uint64_t rootQueryId = ctx->correlation.rootExecutionId ? ctx->correlation.rootQueryId : qId;
    uint64_t rootClientId = ctx->correlation.rootExecutionId ? ctx->correlation.rootClientId : cId;
    QW_ERR_JRET(qSubQCacheAttachQueryScope(mgmt->msgCb.pSubQCache, rootQueryId, rootClientId, &ctx->pSubQScope));
  }
  QW_ERR_JRET(qwAddTaskStatus(QW_FPARAMS(), JOB_TASK_STATUS_INIT));

  if (!qwMsg->msgInfo.paraPreprocessEnabled) {
    QW_ERR_JRET(qwSendQueryRsp(QW_FPARAMS(), qwMsg->msgType + 1, ctx, code, true));
  }

_return:

  nodesDestroyNode((SNode*)pTemplates);
  nodesDestroyNode(pTimeInit);

  QW_TASK_DLOG("task preprocess %s, code:%s, subQuery:%d", code ? "failed": "succeed", tstrerror(code), ctx ? ctx->subQuery : 0);

  if (ctx) {
    QW_UPDATE_RSP_CODE(ctx, code);
    if (code) {
      (void)qwDropTask(QW_FPARAMS());
    }

    QW_UNLOCK(QW_WRITE, &ctx->lock);    
    qwReleaseTaskCtx(mgmt, ctx);
  }

  return code;
}

static int32_t qwDecodeCorrelationTemplates(const SQWMsg* pMsg, SNodeListNode** ppTemplates) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  char*   pCopy = NULL;
  SNode*  pNode = NULL;
  QUERY_CHECK_NULL(pMsg, code, lino, _return, TSDB_CODE_QRY_INVALID_MSG);
  QUERY_CHECK_NULL(ppTemplates, code, lino, _return, TSDB_CODE_QRY_INVALID_MSG);
  *ppTemplates = NULL;
  if (0 == pMsg->correlationTemplatesLen) {
    QUERY_CHECK_CONDITION(NULL == pMsg->pCorrelationTemplates, code, lino, _return, TSDB_CODE_QRY_INVALID_MSG);
    goto _return;
  }
  QUERY_CHECK_NULL(pMsg->pCorrelationTemplates, code, lino, _return, TSDB_CODE_QRY_INVALID_MSG);
  pCopy = taosMemoryMalloc(pMsg->correlationTemplatesLen);
  QUERY_CHECK_NULL(pCopy, code, lino, _return, terrno);
  memcpy(pCopy, pMsg->pCorrelationTemplates, pMsg->correlationTemplatesLen);
  QW_ERR_JRET(nodesMsgToNode(pCopy, pMsg->correlationTemplatesLen, &pNode));
  QUERY_CHECK_NULL(pNode, code, lino, _return, TSDB_CODE_QRY_INVALID_MSG);
  QUERY_CHECK_CONDITION(QUERY_NODE_NODE_LIST == nodeType(pNode), code, lino, _return, TSDB_CODE_QRY_INVALID_MSG);

  SNode* pTemplate = NULL;
  FOREACH(pTemplate, ((SNodeListNode*)pNode)->pNodeList) {
    QUERY_CHECK_CONDITION(QUERY_NODE_CORRELATION_TEMPLATE == nodeType(pTemplate), code, lino, _return,
                          TSDB_CODE_QRY_INVALID_MSG);
  }
  *ppTemplates = (SNodeListNode*)pNode;
  pNode = NULL;

_return:
  nodesDestroyNode(pNode);
  taosMemoryFree(pCopy);
  if (TSDB_CODE_SUCCESS != code) {
    if (lino > 0) {
      qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    } else {
      qError("%s failed since %s", __func__, tstrerror(code));
    }
  }
  return code;
}

static int32_t qwDecodeCorrelationTimeInit(const SQWMsg* pMsg, SNode** ppNode) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  char*   pCopy = NULL;
  QUERY_CHECK_NULL(pMsg, code, lino, _return, TSDB_CODE_QRY_INVALID_MSG);
  QUERY_CHECK_NULL(ppNode, code, lino, _return, TSDB_CODE_QRY_INVALID_MSG);
  *ppNode = NULL;
  if (0 == pMsg->correlationTimeInitLen) {
    QUERY_CHECK_CONDITION(NULL == pMsg->pCorrelationTimeInit, code, lino, _return, TSDB_CODE_QRY_INVALID_MSG);
    goto _return;
  }
  QUERY_CHECK_NULL(pMsg->pCorrelationTimeInit, code, lino, _return, TSDB_CODE_QRY_INVALID_MSG);
  pCopy = taosMemoryMalloc(pMsg->correlationTimeInitLen);
  QUERY_CHECK_NULL(pCopy, code, lino, _return, terrno);
  memcpy(pCopy, pMsg->pCorrelationTimeInit, pMsg->correlationTimeInitLen);
  QW_ERR_JRET(nodesMsgToNode(pCopy, pMsg->correlationTimeInitLen, ppNode));
  QUERY_CHECK_NULL(*ppNode, code, lino, _return, TSDB_CODE_QRY_INVALID_MSG);
  QUERY_CHECK_CONDITION(QUERY_NODE_NODE_LIST == nodeType(*ppNode), code, lino, _return, TSDB_CODE_QRY_INVALID_MSG);

  SNode* pDescriptor = NULL;
  FOREACH(pDescriptor, ((SNodeListNode*)*ppNode)->pNodeList) {
    QUERY_CHECK_CONDITION(QUERY_NODE_CORRELATION_TIME_RANGE_INIT == nodeType(pDescriptor), code, lino, _return,
                          TSDB_CODE_QRY_INVALID_MSG);
  }

_return:
  taosMemoryFree(pCopy);
  if (TSDB_CODE_SUCCESS != code) {
    if (NULL != ppNode) {
      nodesDestroyNode(*ppNode);
      *ppNode = NULL;
    }
    if (lino > 0) {
      qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    } else {
      qError("%s failed since %s", __func__, tstrerror(code));
    }
  }
  return code;
}

static void qwFreeCorrelationParamValue(void* pValue) {
  SCorrelationParamValue* pParam = pValue;
  taosMemoryFreeClear(pParam->pData);
}

static int32_t qwCopyCorrelationParamValues(const SArray* pSource, SArray** ppValues) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  SArray* pValues = NULL;
  QUERY_CHECK_NULL(ppValues, code, lino, _return, TSDB_CODE_QRY_INVALID_INPUT);
  *ppValues = NULL;
  if (NULL == pSource) {
    goto _return;
  }

  pValues = taosArrayInit(taosArrayGetSize(pSource), sizeof(SCorrelationParamValue));
  QUERY_CHECK_NULL(pValues, code, lino, _return, terrno);
  for (int32_t i = 0; i < taosArrayGetSize(pSource); ++i) {
    const SCorrelationWireValue* pWire = taosArrayGet(pSource, i);
    QUERY_CHECK_NULL(pWire, code, lino, _return, TSDB_CODE_QRY_INVALID_MSG);
    SCorrelationParamValue value = {
        .paramId = pWire->paramId,
        .dataType = pWire->dataType,
        .isNull = pWire->isNull,
        .length = pWire->dataLen,
    };
    if (pWire->dataLen > 0) {
      value.pData = taosMemoryMalloc(pWire->dataLen);
      QUERY_CHECK_NULL(value.pData, code, lino, _return, terrno);
      memcpy(value.pData, pWire->pData, pWire->dataLen);
    }
    if (NULL == taosArrayPush(pValues, &value)) {
      taosMemoryFree(value.pData);
      code = terrno;
      lino = __LINE__;
      goto _return;
    }
  }

  *ppValues = pValues;
  pValues = NULL;

_return:
  taosArrayDestroyEx(pValues, qwFreeCorrelationParamValue);
  if (TSDB_CODE_SUCCESS != code) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t qwCreateCorrelationTaskSession(QW_FPARAMS_DEF, SQWMsg* pMsg, SQWTaskCtx* pCtx) {
  int32_t        code = TSDB_CODE_SUCCESS;
  int32_t        lino = 0;
  SNodeListNode* pTemplates = NULL;
  SArray*        pInheritedParams = NULL;
  QUERY_CHECK_NULL(pMsg, code, lino, _return, TSDB_CODE_QRY_INVALID_INPUT);
  QUERY_CHECK_NULL(pCtx, code, lino, _return, TSDB_CODE_QRY_INVALID_INPUT);
  if (0 == pMsg->correlationTemplatesLen || NULL != pCtx->pCorrelationSession) {
    goto _return;
  }

  QUERY_CHECK_NULL(mgmt->msgCb.pCorrelationRuntime, code, lino, _return,
                   TSDB_CODE_QRY_INVALID_CORRELATION_NODE);
  QUERY_CHECK_NULL(mgmt->msgCb.pCorrelationOps, code, lino, _return,
                   TSDB_CODE_QRY_INVALID_CORRELATION_NODE);
  QUERY_CHECK_NULL(mgmt->msgCb.pCorrelationOps->createTaskSession, code, lino, _return,
                   TSDB_CODE_QRY_INVALID_CORRELATION_NODE);
  code = qwDecodeCorrelationTemplates(pMsg, &pTemplates);
  QUERY_CHECK_CODE(code, lino, _return);
  code = qwCopyCorrelationParamValues(pMsg->pCorrelationParamValues, &pInheritedParams);
  QUERY_CHECK_CODE(code, lino, _return);

  const SCorrelationExecution* pCorrelation = pMsg->pCorrelation;
  QUERY_CHECK_NULL(pCorrelation, code, lino, _return, TSDB_CODE_QRY_INVALID_MSG);
  SReadHandle* pReadHandle = pMsg->node;
  QUERY_CHECK_NULL(pReadHandle, code, lino, _return, TSDB_CODE_QRY_INVALID_INPUT);
  SCorrelationTaskContext context = {
      .root = {.executionId = pCorrelation->rootExecutionId,
               .queryId = pCorrelation->rootQueryId,
               .clientId = pCorrelation->rootClientId,
               .generation = pCorrelation->executionGeneration},
      .task = {.queryId = qId, .clientId = cId, .taskId = tId, .execId = eId, .seriesId = sId},
      .queryPolicy = tsQueryPolicy,
      .txnId = pMsg->txnId,
      .firstDayOfWeek = pMsg->firstDayOfWeek,
      .pTimezoneName = pCorrelation->timezoneName,
      .pCharsetName = pCorrelation->charsetName,
      .pTemplates = pTemplates->pNodeList,
      .pInheritedParams = pInheritedParams,
      .pNodeList = pMsg->pCorrelationNodeList,
      .pWorkerCb = pReadHandle->pWorkerCb,
      .pMemPoolJob = NULL != pCtx->pJobInfo ? pCtx->pJobInfo->memInfo : NULL,
      .cqMode = pCorrelation->cqMode,
      .cqVersion = pCorrelation->cqVersion,
  };
  tstrncpy(context.user, pCorrelation->user, sizeof(context.user));
  tstrncpy(context.db, pCorrelation->dbFName, sizeof(context.db));
  code = mgmt->msgCb.pCorrelationOps->createTaskSession(
      mgmt->msgCb.pCorrelationRuntime, &context, &pCtx->pCorrelationSession);
  QUERY_CHECK_CODE(code, lino, _return);

_return:
  nodesDestroyNode((SNode*)pTemplates);
  taosArrayDestroyEx(pInheritedParams, qwFreeCorrelationParamValue);
  if (TSDB_CODE_SUCCESS != code) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

/*
 * Runtime shard growth for a dynamicShards subplan. The plan only prepared the subplan; the
 * decision (how many shards this query actually needs) arrives here, from the operator that
 * owns it. Every added shard is a full execution of the same subplan with its own input shard
 * id, publishing into the shared sink exactly like a preprocess-time parallel producer; the
 * difference is only that the producer set is created now instead of at task creation.
 *
 * Only a subplan carrying the flag has a grow handle, so this path is unreachable for ordinary
 * plans; their shard set still comes from the preprocess-time contract.
 */
static int32_t qwGrowDynamicParas(void* handle, int32_t requested) {
  SQWTaskCtx* ctx = (SQWTaskCtx*)handle;
  if (NULL == ctx || !ctx->paraDesc.dynamicShards || requested < 1) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  if (NULL == ctx->pParas || NULL == ctx->pParaOrder || NULL == ctx->pParaPlanMsg || ctx->paraPlanMsgLen <= 0 ||
      ctx->sinkHandle == NULL) {
    return TSDB_CODE_QRY_TASK_CTX_NOT_EXIST;
  }
  int32_t current = (int32_t)taosArrayGetSize(ctx->pParaOrder);
  int32_t target = requested > ctx->paraDesc.maxParaCount ? ctx->paraDesc.maxParaCount : requested;
  if (target <= current) {
    return current;
  }
  int32_t added = 0;
  int32_t code = qwReserveParaAdmission(ctx->pGrowMgmt, ctx->growQId, target - current, true, &added);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  int32_t granted = current + added;
  if (granted <= current) {
    qwReleaseParaLeases(ctx->pGrowMgmt, ctx->growQId, added);
    return current;
  }

  SArray* pNewParas = taosArrayInit(granted - current, POINTER_BYTES);
  if (NULL == pNewParas) {
    qwReleaseParaLeases(ctx->pGrowMgmt, ctx->growQId, added);
    return terrno;
  }
  for (int32_t i = current; i < granted && TSDB_CODE_SUCCESS == code; ++i) {
    SSubplan* clone = NULL;
    code = nodesCloneNode((SNode*)ctx->pDynamicPlan, (SNode**)&clone);
    if (TSDB_CODE_SUCCESS != code || NULL == clone) {
      break;
    }
    /* Every shard of this decision uses the same modulus; the granted count, not the request,
     * is what all of them carry so their child subsets stay disjoint. */
    clone->para.enabled = true;
    clone->para.dynamicShards = true;
    clone->para.maxParaCount = granted;

    SQueryParaReq input = {.paraId = i, .inputShardId = i};
    input.range.type = PARA_EXEC_TABLE;
    input.range.tableListVersion = 1;
    input.range.range.ordinal.begin = i;
    input.range.range.ordinal.end = i + 1;
    code = tBuildQueryParaReqChecksum(&input);
    if (TSDB_CODE_SUCCESS != code) {
      nodesDestroyNode((SNode*)clone);
      break;
    }
    SExecTaskPara execPara = {.paraId = i,
                              .inputShardId = i,
                              .paraGeneration = 1,
                              .inputRange = input.range,
                              .createDataSink = false,
                              .growHandle = NULL};
    qTaskInfo_t task = NULL;
    SArray*     subEnds = qwCloneSubEndPoints(ctx->paraSubEndPoints);
    if (!ctx->blockTransfer) {
      taosEnableMemPoolUsage(ctx->memPoolSession);
    }
    code = qCreateExecTaskWithParam(&ctx->paraReadHandle, ctx->pGrowMgmt->nodeId, ctx->growTId, clone, &execPara, &task,
                                    NULL, ctx->paraCompressMsg, NULL, OPTR_EXEC_MODEL_BATCH,
                                    subEnds != NULL ? &subEnds : NULL, ctx->explain);
    if (!ctx->blockTransfer) {
      taosDisableMemPoolUsage();
    }
    if (TSDB_CODE_SUCCESS != code || NULL == task) {
      if (NULL != task) {
        qDestroyTask(task);
      }
      taosArrayDestroy(subEnds);
      if (TSDB_CODE_SUCCESS == code) code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      break;
    }
    /* A hash-group sink gives every producer the same route set; a per-shard sink needs the
     * route that names this shard. The sink was prepared before any producer registered, so
     * the outputs already exist in both shapes. */
    code = ctx->paraDesc.outputMode == OUTPUT_SHARD_KEEP_INPUT
               ? dsAddProducerRoutesToShard(ctx->sinkHandle, i, i)
               : dsAddProducerRoutes(ctx->sinkHandle, i, 0);
    SQWParaCtx* pPara = NULL;
    if (TSDB_CODE_SUCCESS == code) {
      pPara = taosMemoryCalloc(1, sizeof(*pPara));
      code = NULL == pPara ? terrno : TSDB_CODE_SUCCESS;
    }
    if (TSDB_CODE_SUCCESS == code) {
      *pPara = (SQWParaCtx){.paraId = i,
                            .generation = 1,
                            .phase = QW_PARA_NEW,
                            .taskHandle = task,
                            .inputShard = input};
      task = NULL;  // task ownership moved to pPara
      code = dsRegisterProducer(ctx->sinkHandle, i, (DataSinkProducerHandle*)&pPara->producer);
      if (TSDB_CODE_SUCCESS != code) {
        qDestroyTask(pPara->taskHandle);
        pPara->taskHandle = NULL;
        taosMemoryFree(pPara);
        pPara = NULL;
      }
    }
    if (TSDB_CODE_SUCCESS != code && task != NULL) {
      /* The task was never transferred to a para or to the task list; release it here. */
      qDestroyTask(task);
      task = NULL;
    }
    if (TSDB_CODE_SUCCESS == code) {
      int32_t paraId = pPara->paraId;
      int32_t putCode = taosHashPut(ctx->pParas, &paraId, sizeof(paraId), &pPara, sizeof(pPara));
      bool    inserted = (TSDB_CODE_SUCCESS == putCode);
      code = putCode;
      bool orderPushed = false;
      if (inserted) {
        if (NULL == taosArrayPush(ctx->pParaOrder, &paraId)) {
          code = terrno;
        } else {
          orderPushed = true;
        }
      }
      if (TSDB_CODE_SUCCESS == code && NULL == taosArrayPush(pNewParas, &pPara)) {
        code = terrno;
      }
      if (TSDB_CODE_SUCCESS != code) {
        /* Drop this partial para here: it is not in pNewParas on push failure, and the hash
         * destructor frees the struct after its owned resources have been released. */
        if (NULL != pPara->producer) {
          dsReleaseProducer(pPara->producer);
          pPara->producer = NULL;
        }
        if (NULL != pPara->taskHandle) {
          qDestroyTask(pPara->taskHandle);
          pPara->taskHandle = NULL;
        }
        if (inserted) {
          TAOS_UNUSED(taosHashRemove(ctx->pParas, &paraId, sizeof(paraId)));
        } else {
          taosMemoryFree(pPara);
        }
        if (orderPushed) {
          while ((int32_t)taosArrayGetSize(ctx->pParaOrder) > current) {
            TAOS_UNUSED(taosArrayPop(ctx->pParaOrder));
          }
        }
      }
    }
  }

  if (TSDB_CODE_SUCCESS == code) {
    /* The decision's granted count becomes this subplan's contract for every later fetch and
     * for any further growth on the same context. The primary task reads the granted count
     * from the growth call itself; each added task carries it in its clone descriptor. */
    ctx->paraDesc.maxParaCount = granted;
    ctx->admissionQueryId = ctx->growQId;
    ctx->admissionLeases += added;
    for (int32_t i = 0; TSDB_CODE_SUCCESS == code && i < (int32_t)taosArrayGetSize(pNewParas); ++i) {
      SQWParaCtx* pPara = *(SQWParaCtx**)taosArrayGet(pNewParas, i);
      code = qwQueueParaQuery(ctx->pGrowMgmt, ctx->growSId, ctx->growQId, ctx->growCId, ctx->growTId, ctx->growRId,
                              ctx->growEId, ctx, pPara, &ctx->ctrlConnInfo);
    }
  }
  if (TSDB_CODE_SUCCESS != code) {
    for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pNewParas); ++i) {
      SQWParaCtx* pPara = *(SQWParaCtx**)taosArrayGet(pNewParas, i);
      if (NULL != pPara) {
        int32_t       paraId = pPara->paraId;
        SQWParaCtx**  ppRegistered =
            ctx->pParas == NULL ? NULL : taosHashGet(ctx->pParas, &paraId, sizeof(paraId));
        bool registered = (ppRegistered != NULL && *ppRegistered == pPara);
        /* Release resources before a hash removal runs qwFreeParaCtx and frees the struct. */
        if (NULL != pPara->producer) {
          dsReleaseProducer(pPara->producer);
          pPara->producer = NULL;
        }
        if (NULL != pPara->taskHandle) {
          qDestroyTask(pPara->taskHandle);
          pPara->taskHandle = NULL;
        }
        if (registered) {
          TAOS_UNUSED(taosHashRemove(ctx->pParas, &paraId, sizeof(paraId)));
        } else {
          taosMemoryFree(pPara);
        }
      }
    }
    while ((int32_t)taosArrayGetSize(ctx->pParaOrder) > current) {
      TAOS_UNUSED(taosArrayPop(ctx->pParaOrder));
    }
    qwReleaseParaLeases(ctx->pGrowMgmt, ctx->growQId, added);
    taosArrayDestroy(pNewParas);
    qError("failed to grow dynamic shards, requested:%d, granted:%d, code:%s", requested, granted,
           tstrerror(code));
    return code;
  }
  taosArrayDestroy(pNewParas);
  qDebug("dynamic shard set grown, requested:%d, granted:%d", requested, granted);
  return granted;
}

static bool qwCorrelationRootMatches(const SCorrelationExecution* pCorrelation, const SQWTaskCtx* pCtx) {
  if (NULL == pCorrelation) {
    return 0 == pCtx->correlation.rootExecutionId;
  }
  return pCtx->correlation.rootExecutionId == pCorrelation->rootExecutionId &&
         pCtx->correlation.rootQueryId == pCorrelation->rootQueryId &&
         pCtx->correlation.rootClientId == pCorrelation->rootClientId &&
         pCtx->correlation.executionGeneration == pCorrelation->executionGeneration;
}

int32_t qwProcessQuery(QW_FPARAMS_DEF, SQWMsg *qwMsg, char *sql) {
  int32_t        code = 0;
  SSubplan      *plan = NULL;
  SQWPhaseInput  input = {.code = qwMsg->code};
  qTaskInfo_t    pTaskInfo = NULL;
  DataSinkHandle sinkHandle = NULL;
  SQueryParaReq  singleInputShard = {0};
  bool           multiParaCreated = false;
  bool           hasSubjobEndpoints = false;
  bool           planOwnedByExecutor = false;
  bool           queryRefHeld = false;
  SQWTaskCtx    *ctx = NULL;

  QW_ERR_JRET(qwHandlePrePhaseEvents(QW_FPARAMS(), QW_PHASE_PRE_QUERY, &input, NULL));

  QW_ERR_JRET(qwAcquireTaskCtx(QW_FPARAMS(), &ctx));

  if (!qwCorrelationRootMatches(qwMsg->pCorrelation, ctx)) {
    QW_ERR_JRET(TSDB_CODE_QRY_INVALID_MSG);
  }
  QW_ERR_JRET(tValidateCorrelationParams(qwMsg->pCorrelationParamDefs, qwMsg->pCorrelationParamValues));

  ctx->taskType = qwMsg->msgInfo.taskType;
  ctx->explain = qwMsg->msgInfo.explain;
  ctx->needFetch = qwMsg->msgInfo.needFetch;
  ctx->paraOutputShardsCapable = qwMsg->msgInfo.paraOutputShardsCapable;
  ctx->fetchWindow = qwMsg->msgInfo.fetchWindow > 1
                          ? TMIN(qwMsg->msgInfo.fetchWindow, TSDB_FETCH_WINDOW_MAX)
                          : 1;
  ctx->pGrowMgmt = mgmt;
  ctx->growSId = sId;
  ctx->growQId = qId;
  ctx->growCId = cId;
  ctx->growTId = tId;
  ctx->growRId = rId;
  ctx->growEId = eId;
  ctx->queryMsgType = qwMsg->msgType;
  ctx->cqMode = qwMsg->cqMode;
  ctx->cqVersion = qwMsg->cqVersion;
  ctx->cqStartupId = qwMsg->cqStartupId;
  ctx->localExec = false;
  hasSubjobEndpoints = qwMsg->subEndPoints != NULL && *qwMsg->subEndPoints != NULL &&
                       taosArrayGetSize(*qwMsg->subEndPoints) > 0;
  QW_ERR_JRET(qwCreateCorrelationTaskSession(QW_FPARAMS(), qwMsg, ctx));
  if (NULL != ctx->pCorrelationSession) {
    ((SReadHandle*)qwMsg->node)->pCorrelationSession = ctx->pCorrelationSession;
  }
  QW_ERR_JRET(qwSaveParaTemplate(ctx, qwMsg));
  if (NULL != ctx->pSubQScope) {
    ((SReadHandle*)qwMsg->node)->pSubQScope = ctx->pSubQScope;
  }
  if (qwMsg->msgInfo.paraPreprocessEnabled) {
    plan = qwTakePreprocessedPlan(ctx);
    if (NULL == plan) {
      QW_TASK_ELOG("%s", "parallel preprocess plan is missing");
      QW_ERR_JRET(TSDB_CODE_QRY_INVALID_MSG);
    }
  } else {
    taosEnableMemPoolUsage(ctx->memPoolSession);
    code = qMsgToSubplan(qwMsg->msg, qwMsg->msgLen, &plan);
    taosDisableMemPoolUsage();
  }

  if (TSDB_CODE_SUCCESS != code) {
    QW_TASK_ELOG("task physical plan to subplan failed, code:%x - %s", code, tstrerror(code));
    QW_ERR_JRET(code);
  }

  if (NULL == plan) {
    QW_TASK_ELOG("empty task physical plan to subplan, msg:%p, len:%d", ctx->pParaPlanMsg,
                 ctx->paraPlanMsgLen);
    QW_ERR_JRET(TSDB_CODE_QRY_INVALID_MSG);
  }

  // RPC uses a serialized sink even for a plan with a local-exchange dispatcher. Only a
  // planner-marked child may reduce these rows. Its fetch response stays single-consumer.
  ctx->preprocExchangeChild = !QW_IS_SUBQ(ctx) && qwSubQPreprocSupported(ctx->subQType) &&
                              plan->localBlockExchange && plan->pNode && !plan->pNode->dynamicOp;

  if (plan->requiresAncestorContext &&
      (NULL == qwMsg->pCorrelation || 0 == qwMsg->pCorrelation->rootExecutionId)) {
    QW_ERR_JRET(TSDB_CODE_QRY_INVALID_CORRELATION_NODE);
  }

  if (plan->pNode != NULL) {
    const SPhysiNode* pPhysi = plan->pNode;
    ctx->paraDesc = plan->para;
    QW_TASK_DLOG("received subplan parallel contract, enabled:%d inputType:%d inputMethod:%d maxParaCount:%d outputMode:%d fetchMode:%d",
                 ctx->paraDesc.enabled, ctx->paraDesc.inputType, ctx->paraDesc.inputMethod, ctx->paraDesc.maxParaCount,
                 ctx->paraDesc.outputMode, ctx->paraDesc.fetchMode);
    const SPhysiNode* pLocalMergeNode = NULL;
    if (NULL == qwFindNodeLocalMerge(pPhysi, &pLocalMergeNode)) {
      QW_ERR_JRET(TSDB_CODE_QRY_INVALID_INPUT);
    }
    if (NULL != pLocalMergeNode) {
      QW_ERR_JRET(qwSetupNodeLocalMerge(QW_FPARAMS(), ctx, plan, pLocalMergeNode));
    }
  }

  if (ctx->paraDesc.enabled) {
    /*
     * Keep the task alive while this initial query handler executes. Dynamic shard growth can
     * queue CQUERY handlers on other worker threads before qwExecTask returns; a concurrent drop
     * must not tear the task down under this handler. The reference is released after the post
     * phase handler, which performs the deferred drop when the last execution handler exits.
     */
    QW_LOCK(QW_WRITE, &ctx->lock);
    (void)atomic_add_fetch_32(&ctx->refCount, 1);
    queryRefHeld = true;
    QW_UNLOCK(QW_WRITE, &ctx->lock);
    QW_ERR_JRET(qwInitLocalFetchReady(ctx));
    if (!qwMsg->msgInfo.paraPreprocessEnabled) {
      QW_ERR_JRET(qwSaveParaTemplate(ctx, qwMsg));
    }
  }
  if (ctx->paraDesc.dynamicShards && NULL != qwMsg->node) {
    /* Runtime shard growth creates further executor tasks after this message is gone, so the
     * read handle must outlive it. It is a value copy of the vnode/mnode storage facade. */
    ctx->paraReadHandle = *(SReadHandle*)qwMsg->node;
    ctx->paraCompressMsg = qwMsg->msgInfo.compressMsg;
    /*
     * Task creation takes ownership of the endpoint array, and every execution shard needs its
     * own copy to resolve the remote subqueries the plan references. The array elements are
     * borrowed (non-stream tasks free the array only), so a shallow duplicate is all a new task
     * needs. Taken before the first task creation consumes qwMsg->subEndPoints.
     */
    if (NULL == ctx->paraSubEndPoints && NULL != qwMsg->subEndPoints && NULL != *qwMsg->subEndPoints &&
        taosArrayGetSize(*qwMsg->subEndPoints) > 0) {
      ctx->paraSubEndPoints = qwCloneSubEndPoints(*qwMsg->subEndPoints);
      if (NULL == ctx->paraSubEndPoints) {
        nodesDestroyNode((SNode*)plan);
        plan = NULL;
        QW_ERR_JRET(terrno);
      }
    }
  }
  if (ctx->paraDesc.dynamicShards && NULL == ctx->pDynamicPlan) {
    /* Growth clones the decoded plan, not the wire message: the message may already have been
     * rewritten by the scheduler and the clone is what every execution shard runs. */
    code = nodesCloneNode((SNode*)plan, (SNode**)&ctx->pDynamicPlan);
    if (TSDB_CODE_SUCCESS != code || NULL == ctx->pDynamicPlan) {
      nodesDestroyNode((SNode*)plan);
      plan = NULL;
      QW_ERR_JRET(TSDB_CODE_SUCCESS == code ? TSDB_CODE_OUT_OF_MEMORY : code);
    }
  }

  /*
   * A batch EXTERNAL_WINDOW plan shards its scan by the window rows the subquery returns. The
   * execution shards are created after the first task has consumed the endpoint array, so keep a
   * copy now: every shard's task gets its own clone and fetches the window list through it.
   */
  if (NULL == ctx->paraSubEndPoints && plan->pNode != NULL && NULL != qwFindExtWinNode(plan->pNode) &&
      NULL != qwMsg->subEndPoints && NULL != *qwMsg->subEndPoints &&
      taosArrayGetSize(*qwMsg->subEndPoints) > 0) {
    ctx->paraSubEndPoints = qwCloneSubEndPoints(*qwMsg->subEndPoints);
    if (NULL == ctx->paraSubEndPoints) {
      nodesDestroyNode((SNode*)plan);
      plan = NULL;
      QW_ERR_JRET(terrno);
    }
  }

  code = grantCheckQuery(atomic_load_32(&tsGrant), plan);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)plan);
    plan = NULL;
    QW_ERR_JRET(code);
  }

  if (!ctx->stbTagSplitApproved) {
    code = qwPreDecideStbTagSplit(QW_FPARAMS(), ctx, plan, hasSubjobEndpoints);
    QW_ERR_JRET(code);
  }

  SNode* pTimeInitNode = NULL;
  code = qwDecodeCorrelationTimeInit(qwMsg, &pTimeInitNode);
  if (TSDB_CODE_SUCCESS == code &&
      (plan->requiresAncestorContext || NULL != qwMsg->pCorrelationParamDefs || NULL != pTimeInitNode)) {
    code = qBindCorrelationSubplan(plan, qwMsg->pCorrelationParamDefs, qwMsg->pCorrelationParamValues,
                                   NULL == pTimeInitNode ? NULL : ((SNodeListNode*)pTimeInitNode)->pNodeList);
  }
  nodesDestroyNode(pTimeInitNode);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)plan);
    plan = NULL;
    QW_ERR_JRET(code);
  }

  int32_t planLevel = plan->level;
  bool planDelayFreeTask = plan->delayFreeTask;
  // Cached here because the plan does not outlive this point: the task takes ownership of it, and
  // creating the parallel executors destroys that task to replace it with one per para.
  bool planLocalBlockExchange = plan->localBlockExchange;
  bool planRootTransfer = plan->pNode != NULL && plan->pNode->blockHandoff == BLOCK_HANDOFF_TRANSFER;
  if (!QW_IS_SUBQ(ctx) && qwApplyMergeHandoff(plan)) {
    planRootTransfer = true;
  }
  /*
   * A handed-over block is read and freed on another task's thread, so its memory must not come
   * from this task's mempool session. The execution loop already skips the pool for such a task;
   * the operators built here allocate the blocks that will be handed off, so task creation must
   * skip it too. Decided before creation because the exchange executors below build operators of
   * their own.
   */
  ctx->blockTransfer = planLocalBlockExchange || planRootTransfer;
  /*
   * A dynamic subplan never decides its shard set here. It starts as exactly one shard and
   * grows more at run time: a scan adds a shard when a fetch names one it does not have yet,
   * and the subplan that owns the decision grows its own execution shards. Only plans carrying
   * the flag take this path; every other subplan keeps the preprocess-time parallel contract.
   */
  if (ctx->paraDesc.dynamicShards) {
    QW_TASK_DLOG("%s", "dynamic-shard subplan starts with a single execution shard");
  } else if (ctx->paraDesc.inputType == PARA_EXEC_EXCHANGE) {
    code = qwCreateExchangeParaExecutors(QW_FPARAMS(), qwMsg, ctx, plan, &pTaskInfo, &sinkHandle, sql,
                                         &multiParaCreated);
    if (TSDB_CODE_SUCCESS != code) {
      nodesDestroyNode((SNode*)plan);
      plan = NULL;
      QW_TASK_ELOG("failed to create exchange parallel executors, inputType:%d, inputMethod:%d, outputMode:%d, "
                   "force:%d, code:%s",
                   ctx->paraDesc.inputType, ctx->paraDesc.inputMethod, ctx->paraDesc.outputMode, ctx->paraDesc.force,
                   tstrerror(code));
      QW_ERR_JRET(code);
    }
    if (multiParaCreated) {
      nodesDestroyNode((SNode*)plan);
      plan = NULL;
    }
  }

  if (!multiParaCreated) {
    if (!ctx->blockTransfer) {
      taosEnableMemPoolUsage(ctx->memPoolSession);
    }
    SExecTaskPara execPara = {.paraId = 0,
                              .inputShardId = 0,
                              .paraGeneration = 1,
                              .createDataSink = true,
                              .growHandle = ctx->paraDesc.dynamicShards ? ctx : NULL,
                              .localMergeHeader = ctx->nodeLocalMergeHeader,
                              .localMergeMember = ctx->nodeLocalMergeMember,
                              .localMergeProducer = ctx->nodeLocalMergeProducer};
    // qCreateExecTaskWithParam consumes the plan on every valid call, including
    // failures while building the executor operator tree.
    planOwnedByExecutor = true;
    code = qCreateExecTaskWithParam(qwMsg->node, mgmt->nodeId, tId, plan, &execPara, &pTaskInfo, &sinkHandle,
                                    qwMsg->msgInfo.compressMsg, sql, OPTR_EXEC_MODEL_BATCH, qwMsg->subEndPoints,
                                    ctx->explain);
    if (!ctx->blockTransfer) {
      taosDisableMemPoolUsage();
    }
    if (code) {
      QW_TASK_ELOG("qCreateExecTask failed, code:%x - %s", code, tstrerror(code));
      qDestroyTask(pTaskInfo);
      QW_ERR_JRET(code);
    }

    planOwnedByExecutor = true;

    if (NULL == sinkHandle || NULL == pTaskInfo) {
      QW_TASK_ELOG("create task result error, taskHandle:%p, sinkHandle:%p", pTaskInfo, sinkHandle);
      qDestroyTask(pTaskInfo);
      QW_ERR_JRET(TSDB_CODE_APP_ERROR);
    }

    /*
     * A batch EXTERNAL_WINDOW plan is the one subquery-bearing plan that still shards its scan:
     * the window rows are fetched during preprocess and every execution shard gets its own copy
     * of the endpoints, so the subquery dependency does not force the single-task path.
     */
    bool extWinBatch = NULL != plan && NULL != plan->pNode &&
                       ctx->paraDesc.inputType == PARA_EXEC_TIME_RANGE &&
                       NULL != qwFindExtWinNode(plan->pNode);
    if ((!hasSubjobEndpoints || extWinBatch) && ctx->paraDesc.inputType != PARA_EXEC_EXCHANGE &&
        !ctx->paraDesc.dynamicShards) {
      code = qwCreateTableParaExecutors(QW_FPARAMS(), qwMsg, ctx, plan, &pTaskInfo, &sinkHandle, sql,
                                        &multiParaCreated);
      if (TSDB_CODE_SUCCESS != code) {
        QW_TASK_ELOG("failed to create parallel executors, inputType:%d, inputMethod:%d, outputMode:%d, force:%d, "
                     "code:%s",
                     ctx->paraDesc.inputType, ctx->paraDesc.inputMethod, ctx->paraDesc.outputMode,
                     ctx->paraDesc.force, tstrerror(code));
        if (NULL != pTaskInfo) {
          qDestroyTask(pTaskInfo);
          pTaskInfo = NULL;
        }
        if (NULL != sinkHandle) {
          dsDestroyDataSinker(sinkHandle);
          sinkHandle = NULL;
        }
        QW_ERR_JRET(code);
      }
    }
  }

  if (!multiParaCreated) {
    code = qwCreateSingleParaInputShard(QW_FPARAMS(), ctx, pTaskInfo, &singleInputShard);
    if (TSDB_CODE_SUCCESS != code) {
      if (NULL != pTaskInfo) {
        qDestroyTask(pTaskInfo);
        pTaskInfo = NULL;
      }
      if (NULL != sinkHandle) {
        dsDestroyDataSinker(sinkHandle);
        sinkHandle = NULL;
      }
      QW_ERR_JRET(code);
    }
  }
  /*
   * A dynamic scan shard does not advertise its output-shard catalogue in the subquery
   * response: its shards are addressed by the fetches that name them, one level below the
   * scheduler's view. Advertising them would make the scheduler build shard sources for a
   * consumer that resolves its own scan shards from the DQC's decision.
   */
  bool dynamicScanShards = ctx->paraDesc.dynamicShards && ctx->paraDesc.dynamicScanSource &&
                           ctx->paraDesc.outputMode == OUTPUT_SHARD_KEEP_INPUT;
  ctx->paraSplitActive = !dynamicScanShards && (multiParaCreated || singleInputShard.range.type != PARA_EXEC_NONE);

  (void)atomic_add_fetch_64(&gQueryMgmt.stat.taskRunNum, 1);

  uint64_t flags = 0;
  (void)dsGetSinkFlags(sinkHandle, &flags);

  ctx->level = planLevel;
  ctx->delayFreeTask = planDelayFreeTask;
  ctx->dynamicTask = qIsDynamicExecTask(pTaskInfo);
  /*
   * A dynamic *producer* fragment (the DQC subplan that grows its own shards during preprocess
   * order) is an ordinary parallel producer as far as this task is concerned: it starts at task
   * creation, its consumer's fetches must not restart it, and its shards are created by the
   * growth call rather than by fetches. Only the dynamic consumer side (a scan subplan whose
   * shards are addressed by fetches) keeps the dynamic fetch handling.
   */
  if (ctx->paraDesc.dynamicShards && !ctx->paraDesc.dynamicScanSource) {
    ctx->dynamicTask = false;
  }
  atomic_store_8(&ctx->noQuickFree, qIsNoQuickFreeTask(pTaskInfo));
  // A (re-)created task instance starts with no pending two-pass rescan -- the flag
  // belongs to the previous instance's phase-2 fetch only (ctx is keyed by
  // sId/qId/cId/tId/eId and new tasks get a fresh zeroed ctx; this clears any
  // stale flag a same-key re-dispatch could theoretically observe).
  atomic_store_8(&ctx->phase2RescanPending, false);
  ctx->sinkWithMemPool = flags & DS_FLAG_USE_MEMPOOL;
  ctx->sinkCopiesInput = (flags & DS_FLAG_COPY_INPUT) != 0;
  // The plan's decision, so qworker knows to keep handed-over blocks out of the mempool
  // session and to expect a bare block payload in the fetch response. Read from the cached copy:
  // by now the plan belongs to the task, and that task may already have been replaced.
  ctx->blockTransfer = planLocalBlockExchange || planRootTransfer;
  // What makes this task a subquery-result reducer: the plan routes its rows through a local
  // dispatcher, so a supported subquery type can be reduced here before the rows are fetched.
  ctx->localBlockSink = planLocalBlockExchange;
  atomic_store_ptr(&ctx->taskHandle, pTaskInfo);
  atomic_store_ptr(&ctx->sinkHandle, sinkHandle);

  if (!multiParaCreated && ctx->paraDesc.dynamicShards &&
      ctx->paraDesc.outputMode == OUTPUT_SHARD_KEEP_INPUT && NULL == ctx->pParaTableList) {
    /* A dynamic scan shard is created from this subplan's local table list; capture it once so
     * every shard task can be built from the same immutable view. */
    void*   tableList = NULL;
    int64_t scanNodeId = 0;
    int32_t snapshotCode = qCreateParaTableListSnapshot(pTaskInfo, &scanNodeId, &tableList);
    if (TSDB_CODE_SUCCESS == snapshotCode && NULL != tableList) {
      int32_t acquireCode = qwAcquirePreprocessSnapshot(mgmt, ctx, tableList);
      if (TSDB_CODE_SUCCESS == acquireCode) {
        ctx->pParaTableList = tableList;
        ctx->paraScanNodeId = scanNodeId;
        tableList = NULL;
      } else {
        qReleaseParaTableListSnapshot(tableList);
      }
    }
  }
  if (!multiParaCreated && ctx->paraDesc.enabled) {
    /* A dynamic subplan must acknowledge the subquery without waiting for data: its first fetch
     * only arrives after the parent runs, so gating the response on the first output would
     * deadlock the scheduler. Ordinary producers keep the first-output gate. */
    QW_ERR_JRET(qwInitCompatParaCtx(QW_FPARAMS(), ctx, pTaskInfo, !ctx->paraDesc.dynamicShards));
  }
  if (!multiParaCreated && ctx->paraDesc.enabled && singleInputShard.range.type != PARA_EXEC_NONE) {
    SQWParaCtx** ppPara = taosHashGet(ctx->pParas, &singleInputShard.paraId, sizeof(singleInputShard.paraId));
    if (ppPara == NULL || *ppPara == NULL) {
      QW_TASK_ELOG("failed to acquire single para context, paraId:%d", singleInputShard.paraId);
      QW_ERR_JRET(TSDB_CODE_QRY_TASK_CTX_NOT_EXIST);
    }
    (*ppPara)->inputShard = singleInputShard;
  }
  if (!multiParaCreated && ctx->paraDesc.enabled) {
    QW_ERR_JRET(qwRegisterCompatProducer(QW_FPARAMS(), ctx));
  }

  QW_ERR_JRET(qwSaveTbVersionInfo(pTaskInfo, ctx));

  if (!ctx->dynamicTask || 0 != ctx->correlation.rootExecutionId) {
    if (multiParaCreated) {
      QW_ERR_JRET(qwPrepareInitialParaQueries(QW_FPARAMS(), ctx, &ctx->ctrlConnInfo));
      QW_ERR_JRET(qwPublishInitialParaQueries(QW_FPARAMS(), ctx));
    } else {
      QW_ERR_JRET(qwExecTask(QW_FPARAMS(), ctx, NULL, false));
    }
  } else {
    ctx->queryExecDone = true;
    ctx->queryEnd = true;
    /*
     * A dynamic consumer's execution is driven by the fetches that address its shards, so
     * nothing can produce the output that the parallel response gate waits for until the
     * client has been acknowledged. Preprocess suppressed its quick response when it saved
     * the para template; send the query response here so the client can start fetching.
     */
    if (ctx->paraDesc.dynamicShards && !ctx->queryRsped) {
      code = qwSendQueryRsp(QW_FPARAMS(), qwMsg->msgType + 1, ctx, TSDB_CODE_SUCCESS, false);
      if (TSDB_CODE_SUCCESS != code) {
        QW_TASK_ELOG("failed to acknowledge deferred dynamic query, ctx:%p, type:%d, code:%x - %s", ctx,
                     (int)ctx->taskType, code, tstrerror(code));
      }
    }
  }

_return:

  /*
   * The tag-producer split reserved its executor leases before the task was built. If the task
   * never reached the executor creator (no para context exists), hand them back here so a
   * failed dispatch cannot starve later queries of the admission budget.
   */
  if (TSDB_CODE_SUCCESS != code && NULL != ctx && ctx->stbTagSplitApproved && NULL == ctx->pParas &&
      ctx->admissionLeases > 0) {
    qwReleaseParaLeases(mgmt, ctx->admissionQueryId, ctx->admissionLeases);
    ctx->admissionQueryId = 0;
    ctx->admissionLeases = 0;
    ctx->stbTagSplitApproved = false;
  }

  if (!planOwnedByExecutor) {
    nodesDestroyNode((SNode*)plan);
  }
  taosMemoryFree(sql);

  input.code = code;
  input.msgType = qwMsg->msgType;
  code = qwHandlePostPhaseEvents(QW_FPARAMS(), QW_PHASE_POST_QUERY, &input, NULL);

  if (queryRefHeld && NULL != ctx) {
    QW_LOCK(QW_WRITE, &ctx->lock);
    int32_t refCount = atomic_sub_fetch_32(&ctx->refCount, 1);
    if (refCount < 0) {
      atomic_store_32(&ctx->refCount, 0);
      QW_TASK_ELOG("invalid query handler refCount:%d", refCount);
      refCount = 0;
    }
    if (ctx->paraDesc.enabled && refCount == 0) {
      if (QW_EVENT_RECEIVED(ctx, QW_EVENT_DROP)) {
        int32_t dropCode = qwDropTask(QW_FPARAMS());
        if (TSDB_CODE_SUCCESS == code && TSDB_CODE_SUCCESS != dropCode) {
          code = dropCode;
        }
      } else {
        qwFinishDeferredParaTeardown(QW_FPARAMS(), ctx);
        qwFreeCompletedSink(QW_FPARAMS(), ctx);
      }
    }
    QW_UNLOCK(QW_WRITE, &ctx->lock);
  }

  if (NULL != ctx) {
    qwReleaseTaskCtx(mgmt, ctx);
  }

  QW_ERR_RET(qwQuickRspFetchReq(QW_FPARAMS(), qwMsg, code));

  QW_RET(TSDB_CODE_SUCCESS);
}

/*
 * Whether an end reported by output shard `shardId` is the final state of that stream for a
 * parked fetch.
 *
 * A dynamic scan shard reuses one output stream across children. While the previous child's
 * execution unwinds, its end is still published; the stream is reset only when the restarted
 * execution starts. Any fetch read in that window must not be answered with the old end, or the
 * consumer closes the shard and skips the child whose data has not been produced yet. The same
 * holds while a restart is queued or running: the end belongs to the previous child.
 *
 * This is consulted only on a fetch that read no block, so it stays off the handed-over-block
 * path: one hash lookup and one latch read per empty read, never per block.
 */
static bool qwDynamicShardEndIsFinal(SQWTaskCtx* ctx, int32_t shardId) {
  if (NULL == ctx || !ctx->paraDesc.dynamicShards || NULL == ctx->pParas) {
    return true;
  }
  SQWParaCtx** ppPara = taosHashGet(ctx->pParas, &shardId, sizeof(shardId));
  if (NULL == ppPara || NULL == *ppPara) {
    return true;
  }
  bool final = true;
  QW_LOCK(QW_READ, &(*ppPara)->lock);
  int8_t  fpPhase = (*ppPara)->phase;
  bool    fpQueued = (*ppPara)->queryInQueue;
  bool    fpRestA = (*ppPara)->restartAfterExec;
  int32_t fpRestP = (*ppPara)->restartPending;
  if ((*ppPara)->restartAfterExec || (*ppPara)->restartPending > 0 || (*ppPara)->queryInQueue ||
      QW_PARA_NEW == (*ppPara)->phase || QW_PARA_QUEUED == (*ppPara)->phase ||
      QW_PARA_RUNNING == (*ppPara)->phase) {
    final = false;
  }
  QW_UNLOCK(QW_READ, &(*ppPara)->lock);
  QW_TRACE_PQF0("PQF final shard:%d phase:%d queued:%d restA:%d restP:%d -> %d", shardId, (int32_t)fpPhase,
                (int32_t)fpQueued, (int32_t)fpRestA, fpRestP, (int32_t)final);
  return final;
}

/*
 * A parked fetch never retries by itself; the execution that yielded with this shard still empty
 * is the only vehicle left to produce the data. A fetch handler that wakes the producer while a
 * CQUERY for it is already queued leaves only a wish (queryContinue), and the claim of that
 * CQUERY consumes the wish before the execution starts, so a short run that yields without
 * publishing anything leaves the shard idle with the fetch parked forever. Re-arm the shard from
 * the walk that re-parks the fetch: this wish is placed after the claim, so the settle of the
 * execution that owns the shard now is guaranteed to see it and queue the next round.
 *
 * When the shard already reports its end and its para is queued or running, it must NOT be armed
 * again: the settle of that round would queue another one, and every walk racing the next round
 * would arm it again. The shard then never reaches a final state, so its end is never answered
 * even though the sink reports it: the fetch (and the consumer behind it) waits forever. Leave
 * the scheduled round to settle; the walk that follows it then sees the end as final and answers.
 */
static void qwNudgeParkedShardPara(QW_FPARAMS_DEF, SQWTaskCtx* ctx, int32_t shardId, bool shardEnded) {
  if (NULL == ctx || NULL == ctx->pParas || !ctx->paraDesc.dynamicShards ||
      ctx->paraDesc.outputMode != OUTPUT_SHARD_KEEP_INPUT) {
    return;
  }
  SQWParaCtx** ppPara = taosHashGet(ctx->pParas, &shardId, sizeof(shardId));
  if (NULL == ppPara || NULL == *ppPara) {
    return;
  }
  SQWParaCtx* pPara = *ppPara;
  bool        blocked = false;
  QW_LOCK(QW_WRITE, &pPara->lock);
  bool alreadyScheduled = pPara->queryInQueue || pPara->phase == QW_PARA_RUNNING;
  if (shardEnded && alreadyScheduled) {
    /* The end is already published and its producer is on its way: do not add a round. */
  } else if (!pPara->retired && !pPara->queryEnd && pPara->phase != QW_PARA_FINISHED &&
             pPara->phase != QW_PARA_FAILED && pPara->phase != QW_PARA_DROPPED) {
    blocked = pPara->phase == QW_PARA_BLOCKED;
    pPara->queryContinue = true;
  }
  int8_t nudgePhase = pPara->phase;
  bool   nudgeRetired = pPara->retired;
  bool   nudgeQueueEnd = pPara->queryEnd;
  bool   nudgeQueued = pPara->queryInQueue;
  QW_UNLOCK(QW_WRITE, &pPara->lock);
  QW_TRACE_PQF("nudge shard:%d phase:%d retired:%d qEnd:%d queued:%d blocked:%d", shardId, (int32_t)nudgePhase,
               (int32_t)nudgeRetired, (int32_t)nudgeQueueEnd, (int32_t)nudgeQueued, (int32_t)blocked);
  if (blocked) {
    int32_t code = qwQueueParaQuery(QW_FPARAMS(), ctx, pPara, &ctx->ctrlConnInfo);
    if (TSDB_CODE_SUCCESS != code) {
      QW_TASK_ELOG("failed to re-arm shard %d for its parked fetch, code:%s", shardId, tstrerror(code));
    }
  }
}

/*
 * Answer a fetch this handler has just registered as parked, or park it again.
 *
 * The shard can end between the read that found nothing and the registration: the producer-side
 * walk (qwProcessPendingShardFetches) runs once after the para whose execution published the
 * end, and may already have passed the list. Without a second look the request would stay
 * parked against a stream that will never produce again. Claiming the entry back and reading the
 * sink once more closes that window: a block that appeared meanwhile is delivered, a final end
 * is answered, and anything else goes back to the list for the walk that follows the restarted
 * execution. An end that is not final (see qwDynamicShardEndIsFinal) is never answered.
 *
 * Cold path only: it runs for a fetch that read no block, never for one that carried one.
 */
static int32_t qwFinishParkedShardFetch(QW_FPARAMS_DEF, SQWTaskCtx* ctx, SQWMsg* qwMsg, SResFetchReq* fetchReq,
                                        bool* pAnswered) {
  if (NULL == ctx || NULL == qwMsg || NULL == fetchReq || NULL == pAnswered) {
    return TSDB_CODE_INVALID_PARA;
  }
  *pAnswered = false;
  QW_TRACE_PQF("fp enter shard:%d ex:%" PRIu64 " ver:%" PRIu64, fetchReq->outputShardId, fetchReq->exchangeId,
               fetchReq->outputShardVersion);
  /*
   * The walk counter closes the last window: a walk that copied the list between this fetch's
   * read and its registration cannot see the entry. Comparing the counter across the
   * registration tells whether one started or finished in between; if so, claim and look again
   * (the end may be visible now) instead of parking against a stream nobody will revisit. Each
   * pass only repeats when a walk actually overlapped, and walks are finite.
   */
  for (int32_t attempt = 0; attempt < 8; ++attempt) {
    int64_t seqBefore = atomic_load_64(&ctx->shardFetchWalkSeq);

    SQWPendingShardFetch claimed = {0};
    int32_t claimCode = qwRemovePendingShardFetch(ctx, fetchReq->outputShardId, fetchReq->exchangeId,
                                                  fetchReq->outputShardVersion, &claimed);
    if (TSDB_CODE_QRY_TASK_CTX_NOT_EXIST == claimCode) {
      /* Another handler claimed the request first; it answers the waiting consumer. */
      *pAnswered = true;
      return TSDB_CODE_SUCCESS;
    }
    if (TSDB_CODE_SUCCESS != claimCode) {
      return claimCode;
    }

    void*       rsp = NULL;
    int32_t     dataLen = 0;
    int32_t     rawLen = 0;
    SOutputData output = {0};
    int32_t     readCode = qwGetQueryResFromSink(QW_FPARAMS(), ctx, fetchReq->outputShardId,
                                                 fetchReq->exchangeId, false, 0, ctx->localExec,
                                                 &dataLen, &rawLen, &rsp, &output);
    /*
     * An ended shard with nothing to hand out comes back as a response object with no rows. That
     * is the stream's end marker, not data: a fetch that parked itself for a new-child parameter
     * must pass the same finality test as an empty read, or the previous child's end would close
     * the consumer's stream before the new child produced anything.
     */
    if (TSDB_CODE_SUCCESS == readCode && rsp != NULL && output.queryEnd && output.numOfRows == 0) {
      qwFreeFetchRsp(ctx, rsp);
      rsp = NULL;
    }
    QW_TRACE_PQF("fp read shard:%d rc:%d rsp:%d qEnd:%d rows:%d buf:%d final:%d execDone:%d",
                 fetchReq->outputShardId, readCode, rsp != NULL, (int32_t)output.queryEnd,
                 (int32_t)output.numOfRows, (int32_t)output.bufStatus,
                 (int32_t)qwDynamicShardEndIsFinal(ctx, fetchReq->outputShardId), (int32_t)ctx->queryExecDone);
    if (TSDB_CODE_SUCCESS == readCode && rsp != NULL) {
      bool complete = (DS_BUF_EMPTY == output.bufStatus && output.queryEnd);
      qwBuildFetchRsp(rsp, &output, dataLen, rawLen, complete);
      (void)qwBuildAndSendFetchRspEx(ctx, qwMsg->msgType + 1, &qwMsg->connInfo, rsp, dataLen,
                                     TSDB_CODE_SUCCESS, &output);
      *pAnswered = true;
      return TSDB_CODE_SUCCESS;
    }
    if (TSDB_CODE_SUCCESS == readCode && output.queryEnd &&
        qwDynamicShardEndIsFinal(ctx, fetchReq->outputShardId)) {
      SRetrieveTableRsp* pEndRsp = (SRetrieveTableRsp*)rpcMallocCont(sizeof(SRetrieveTableRsp));
      if (pEndRsp != NULL) {
        memset(pEndRsp, 0, sizeof(*pEndRsp));
        pEndRsp->completed = 1;
        (void)qwBuildAndSendFetchRspEx(ctx, qwMsg->msgType + 1, &qwMsg->connInfo, pEndRsp, 0,
                                       TSDB_CODE_SUCCESS, &output);
      }
      *pAnswered = true;
      return TSDB_CODE_SUCCESS;
    }

    QW_TRACE_PQF("fp park shard:%d rc:%d qEnd:%d final:%d execDone:%d", fetchReq->outputShardId, readCode,
                 (int32_t)output.queryEnd, (int32_t)qwDynamicShardEndIsFinal(ctx, fetchReq->outputShardId),
                 (int32_t)ctx->queryExecDone);
    bool duplicate = false;
    int32_t regCode = qwRegisterPendingShardFetch(ctx, &claimed, &duplicate);
    if (TSDB_CODE_SUCCESS != regCode) {
      return regCode;
    }
    qwNudgeParkedShardPara(QW_FPARAMS(), ctx, claimed.outputShardId, output.queryEnd);
    if (qwShardFetchWalkQuiet(ctx, seqBefore, 0)) {
      *pAnswered = false;
      return TSDB_CODE_SUCCESS;
    }
  }
  *pAnswered = false;
  return TSDB_CODE_SUCCESS;
}

static int32_t qwProcessPendingShardFetchesPass(QW_FPARAMS_DEF, SQWTaskCtx *ctx, uint64_t sinkFlags) {
  if (NULL == ctx) {
    return TSDB_CODE_INVALID_PARA;
  }
  /*
   * Announce the walk before it takes the list. A fetch that parks itself compares this counter
   * across its registration: if a walk started or finished in that window, the walk may have
   * copied the list without the new entry, so the fetch claims itself back and looks again
   * instead of trusting that a later end will be seen.
   */
  (void)atomic_add_fetch_64(&ctx->shardFetchWalkSeq, 1);
  SArray *pendingFetches = NULL;
  int32_t code = qwGetPendingShardFetches(ctx, &pendingFetches);
  if (TSDB_CODE_SUCCESS != code || NULL == pendingFetches) {
    (void)atomic_add_fetch_64(&ctx->shardFetchWalkSeq, 1);
    return code;
  }

  for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pendingFetches); ++i) {
    SQWPendingShardFetch *pending = taosArrayGet(pendingFetches, i);
    void                  *rsp = NULL;
    int32_t                dataLen = 0;
    int32_t                rawLen = 0;
    SOutputData            output = {0};
    if (NULL == pending) {
      code = TSDB_CODE_QRY_INVALID_INPUT;
      break;
    }

    /*
     * The shard can end between this read and the re-registration below. The walk of the handler
     * whose execution published that end then already passed the list -- it cannot see an entry
     * that is claimed here -- and nothing else would ever revisit the fetch. Comparing the walk
     * sequence across the re-registration detects that window (the same guard
     * qwFinishParkedShardFetch uses for a fetch that parks itself): when another walk started or
     * finished meanwhile, claim the entry back and read again instead of parking against a stream
     * whose end nobody will revisit.
     */
    bool entryDone = false;
    for (int32_t attempt = 0; !entryDone && attempt < 128; ++attempt) {
      /* Read the sequence anew per attempt: once another walk has started, comparing against a
       * value from before the previous attempt would stay stale, every retry would fail the
       * quiet check, and the fetch would be parked with no walk guaranteed to see it. */
      int64_t seqBefore = atomic_load_64(&ctx->shardFetchWalkSeq);
      rsp = NULL;
      dataLen = 0;
      rawLen = 0;
      memset(&output, 0, sizeof(output));

      /*
       * Claim the fetch before touching the sink. Several query handlers can run this walk for
       * the same task at once. Fetching first and answering later lets both threads pull a block
       * from the same output shard; only one can then remove the pending entry, so the loser
       * silently frees the block it pulled -- a row set the sink has already handed out and will
       * never hand out again. Removing first is the queue's atomic dequeue: exactly one caller
       * owns the fetch.
       */
      SQWPendingShardFetch registered = {0};
      int32_t removeCode = qwRemovePendingShardFetch(ctx, pending->outputShardId, pending->exchangeId,
                                                     pending->outputShardVersion, &registered);
      if (TSDB_CODE_SUCCESS != removeCode) {
        if (removeCode != TSDB_CODE_QRY_TASK_CTX_NOT_EXIST) {
          code = removeCode;
        }
        entryDone = true;
        break;
      }

      /*
       * The snapshot entry is only a loop cursor: with several in-process fetches of one shard
       * queued, the claim may return a different request than the one the snapshot holds. Every
       * delivery attribute must therefore come from the claimed entry.
       */
      bool    localDelivery = registered.localDeliver != NULL;
      code = qwGetQueryResFromSink(QW_FPARAMS(), ctx, registered.outputShardId, registered.exchangeId, false,
                                   0, localDelivery ? true : ctx->localExec, &dataLen,
                                   &rawLen, &rsp, &output);
      /*
       * An ended shard with nothing to hand out is a response object carrying the end marker, not
       * data. Route it through the finality test below like an empty read: a walk must never
       * answer the previous child's end to a fetch that is waiting for the next child.
       */
      if (TSDB_CODE_SUCCESS == code && rsp != NULL && output.queryEnd && output.numOfRows == 0) {
        if (localDelivery) {
          qwReleaseFetchRspPayload(ctx, rsp);
          taosMemoryFree(rsp);
        } else {
          qwFreeFetchRsp(ctx, rsp);
        }
        rsp = NULL;
      }
      QW_TRACE_PQF("walk read shard:%d ex:%" PRIu64 " rc:%d rsp:%d qEnd:%d rows:%d final:%d execDone:%d",
                   registered.outputShardId, registered.exchangeId, code, rsp != NULL, (int32_t)output.queryEnd,
                   (int32_t)output.numOfRows, (int32_t)qwDynamicShardEndIsFinal(ctx, registered.outputShardId),
                   (int32_t)ctx->queryExecDone);
      if (TSDB_CODE_SUCCESS != code) {
        // Put the claim back so the failure path can still answer the waiting fetch with the error.
        bool duplicate = false;
        (void)qwRegisterPendingShardFetch(ctx, &registered, &duplicate);
        if (localDelivery && rsp != NULL) {
          /* The local response was built with the plain allocator, so it is released with it. */
          qwReleaseFetchRspPayload(ctx, rsp);
          taosMemoryFree(rsp);
        } else {
          qwFreeFetchRsp(ctx, rsp);
        }
        entryDone = true;
        break;
      }

      if (NULL == rsp) {
        if (output.queryEnd && !qwDynamicShardEndIsFinal(ctx, registered.outputShardId)) {
          /*
           * The end belongs to the child this dynamic shard ran before the fetch's parameter
           * arrived; the restarted execution has not reset the stream yet. Put the fetch back so
           * that execution's own end answers it -- answering now would close the consumer's
           * stream before the child it named produced anything.
           */
          bool duplicate = false;
          int32_t regCode = qwRegisterPendingShardFetch(ctx, &registered, &duplicate);
          if (TSDB_CODE_SUCCESS != regCode) {
            code = regCode;
            entryDone = true;
            break;
          }
          qwNudgeParkedShardPara(QW_FPARAMS(), ctx, registered.outputShardId, true);
          entryDone = qwShardFetchWalkQuiet(ctx, seqBefore, 1);
          continue;
        }
        if (output.queryEnd) {
          /*
           * The shard ended with nothing left to read: the waiting consumer must hear the end
           * HERE. Re-queueing it would park the fetch against a shard whose producer has already
           * finished, and no later put or wakeup will ever revisit this entry -- the consumer
           * then waits for a stream that ended long ago. The end is delivered in the same shape
           * the direct local block fetch produces, or as an empty completed fetch response for a
           * remote consumer.
           */
          if (localDelivery) {
            SOutputData empty = {.queryEnd = true, .bufStatus = DS_BUF_EMPTY};
            SRetrieveTableRsp* rspEnd = taosMemoryCalloc(1, sizeof(SRetrieveTableRsp));
            if (rspEnd == NULL) {
              code = terrno;
              entryDone = true;
              break;
            }
            qwBuildFetchRsp(rspEnd, &empty, 0, 0, true);
            registered.localDeliver(registered.localDeliverParam, rspEnd, (int32_t)sizeof(SRetrieveTableRsp),
                                    TSDB_CODE_SUCCESS);
            if (registered.localFreeParam != NULL) {
              registered.localFreeParam(registered.localDeliverParam);
            }
            entryDone = true;
            continue;
          }
          SRetrieveTableRsp* pEndRsp = (SRetrieveTableRsp*)rpcMallocCont(sizeof(SRetrieveTableRsp));
          if (pEndRsp != NULL) {
            memset(pEndRsp, 0, sizeof(*pEndRsp));
            pEndRsp->completed = 1;
            (void)qwBuildAndSendFetchRspEx(ctx, registered.fetchMsgType + 1, &registered.connInfo, pEndRsp, 0,
                                           TSDB_CODE_SUCCESS, &output);
          }
          entryDone = true;
          continue;
        }
        if (!output.queryEnd && atomic_load_8((int8_t *)&ctx->queryExecDone)) {
          /*
           * A read taken before the producer ended the sink can miss its end even though the
           * completion flag is already visible. Completion guarantees the sink end has been
           * published; a sharded sink can also serialize concurrent consumers between their
           * length and data questions, reporting "no data and no end" for that window. Retry
           * the read briefly before treating the state as inconsistent.
           */
          if (attempt + 1 < 128) {
            bool    duplicate = false;
            int32_t regCode = qwRegisterPendingShardFetch(ctx, &registered, &duplicate);
            if (TSDB_CODE_SUCCESS != regCode) {
              code = regCode;
              entryDone = true;
              break;
            }
            taosUsleep(100);
            entryDone = qwShardFetchWalkQuiet(ctx, seqBefore, 1);
            continue;
          }
          /*
           * Every para of this task is finished, yet the shard neither has data nor reports its
           * end: the shard completion state is inconsistent. Re-queueing would spin forever
           * against finished producers (the stale-message storm), so fail the waiting fetch
           * instead.
           */
          int32_t failCode;
          if (localDelivery) {
            registered.localDeliver(registered.localDeliverParam, NULL, 0, TSDB_CODE_QRY_TASK_STATUS_ERROR);
            if (registered.localFreeParam != NULL) {
              registered.localFreeParam(registered.localDeliverParam);
            }
            failCode = TSDB_CODE_SUCCESS;
          } else {
            failCode = qwBuildAndSendFetchRsp(ctx, registered.fetchMsgType + 1, &registered.connInfo, NULL, 0,
                                              TSDB_CODE_QRY_TASK_STATUS_ERROR);
          }
          QW_TASK_ELOG("output shard fetch cannot complete after all paras finished, shard:%d, version:%" PRIu64
                       ", sendCode:%s", registered.outputShardId, registered.outputShardVersion,
                       tstrerror(failCode));
          code = failCode == TSDB_CODE_SUCCESS ? TSDB_CODE_QRY_TASK_STATUS_ERROR : failCode;
          entryDone = true;
          break;
        }
        bool    duplicate = false;
        int32_t regCode = qwRegisterPendingShardFetch(ctx, &registered, &duplicate);
        if (TSDB_CODE_SUCCESS != regCode) {
          code = regCode;
          entryDone = true;
          break;
        }
        qwNudgeParkedShardPara(QW_FPARAMS(), ctx, registered.outputShardId, output.queryEnd);
        if (!output.queryEnd && (output.bufStatus == DS_BUF_LOW || output.bufStatus == DS_BUF_EMPTY) &&
            !(sinkFlags & DS_FLAG_PROCESS_ONE_BLOCK)) {
          atomic_store_8((int8_t *)&ctx->queryContinue, 1);
        }
        entryDone = qwShardFetchWalkQuiet(ctx, seqBefore, 1);
        continue;
      }

      bool complete = output.bufStatus == DS_BUF_EMPTY && output.queryEnd;
      qwBuildFetchRsp(rsp, &output, dataLen, rawLen, complete);

      if (localDelivery) {
        /* The response is owned by the consumer from here on; the request's callback context is
         * released with it. */
        registered.localDeliver(registered.localDeliverParam, rsp, (int32_t)sizeof(SRetrieveTableRsp) + dataLen,
                                TSDB_CODE_SUCCESS);
        if (registered.localFreeParam != NULL) {
          registered.localFreeParam(registered.localDeliverParam);
        }
        rsp = NULL;
        QW_TASK_DLOG("output shard fetch delivered in process, shard:%d, blocks:%d, dataLen:%d",
                     registered.outputShardId, (int32_t)output.numOfBlocks, dataLen);
        entryDone = true;
        continue;
      }

      code = qwBuildAndSendFetchRspEx(ctx, registered.fetchMsgType + 1, &registered.connInfo, rsp, dataLen,
                                      TSDB_CODE_SUCCESS, &output);
      rsp = NULL;
      entryDone = true;
      if (TSDB_CODE_SUCCESS != code) {
        break;
      }

      QW_TASK_DLOG("output shard fetch rsp send, shard:%d, handle:%p, dataLen:%d", registered.outputShardId,
                   registered.connInfo.handle, dataLen);
    }

    if (TSDB_CODE_SUCCESS != code) {
      break;
    }
  }

  taosArrayDestroy(pendingFetches);
  (void)atomic_add_fetch_64(&ctx->shardFetchWalkSeq, 1);
  return code;
}

/* A read that must not park the fetch while another walk may already have copied the pending
 * list without it. `ownWalk` excludes this thread's own walk from the in-progress count. */
static bool qwShardFetchWalkQuiet(SQWTaskCtx *ctx, int64_t seqBefore, int32_t ownWalk) {
  return atomic_load_64(&ctx->shardFetchWalkSeq) == seqBefore &&
         atomic_load_32(&ctx->shardFetchWalking) <= ownWalk;
}

static int32_t qwProcessPendingShardFetches(QW_FPARAMS_DEF, SQWTaskCtx *ctx, uint64_t sinkFlags) {
  if (NULL == ctx) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t code = TSDB_CODE_SUCCESS;
  for (int32_t pass = 0; pass < 8; ++pass) {
    int64_t seqBefore = atomic_load_64(&ctx->shardFetchWalkSeq);
    (void)atomic_add_fetch_32(&ctx->shardFetchWalking, 1);
    code = qwProcessPendingShardFetchesPass(QW_FPARAMS(), ctx, sinkFlags);
    (void)atomic_sub_fetch_32(&ctx->shardFetchWalking, 1);
    if (code != TSDB_CODE_SUCCESS) {
      break;
    }
    /*
     * Another walk overlapped this pass: it may have claimed an entry our snapshot still held,
     * or registered one after the snapshot was taken. The claim/re-register protocol makes the
     * *registering* side retry when it sees an overlap, but the walk it overlapped cannot know
     * the entry it raced with after finishing -- and if that was the last walk a producer end
     * would have triggered, the entry stays parked forever. A pass's own footprint is exactly
     * two sequence bumps; any other value means another walk started or finished in the window,
     * so walk again with a fresh list.
     */
    if (atomic_load_64(&ctx->shardFetchWalkSeq) == seqBefore + 2 ||
        atomic_load_32(&ctx->pendingShardFetchCount) <= 0) {
      break;
    }
  }
  return code;
}

int32_t qwProcessCQuery(QW_FPARAMS_DEF, SQWMsg *qwMsg) {
  SQWTaskCtx   *ctx = NULL;
  int32_t       code = 0;
  SQWPhaseInput input = {0};
  void         *rsp = NULL;
  int32_t       dataLen = 0;
  int32_t       rawLen = 0;
  bool          queryStop = false;
  bool          qComplete = false;
  uint64_t      cqErrorSeq = 0;
  // The para this handler claimed, and whether it holds one execution reference on it. Held for
  // exactly as long as this handler may touch the para's executor, so a concurrent retire (which
  // detaches the executor as soon as no reference is held) cannot free it under a running query.
  SQWParaCtx*   claimedPara = NULL;
  bool          executionRefHeld = false;
  bool          fetchSvcHeld = false;  bool          queryStarted = false;

  do {
    ctx = NULL;

    SQWPhaseOutput output = {0};
    code = qwHandlePrePhaseEvents(QW_FPARAMS(), QW_PHASE_PRE_CQUERY, &input, &output);
    if (output.queryStopped) {
      if (!queryStarted) {
        return code;
      }
      // EOF can arrive between iterations. Finish the phase owned by this
      // handler even though the next iteration did not enter PRE_CQUERY.
      QW_ERR_JRET(qwGetTaskCtx(QW_FPARAMS(), &ctx));
      goto _return;
    }
    QW_ERR_JRET(code);
    queryStarted = true;

    QW_ERR_JRET(qwAcquireTaskCtx(QW_FPARAMS(), &ctx));

    int32_t paraId = qwMsg->paraId;
    SQWParaCtx** ppPara = NULL;
    bool paraScoped = ctx->expectedParas > 1 || ctx->paraDesc.dynamicShards;
    if (paraScoped) {
      ppPara = ctx->pParas == NULL ? NULL : taosHashGet(ctx->pParas, &paraId, sizeof(paraId));
      if (NULL == ppPara || NULL == *ppPara) {
        ++ctx->staleMsgCount;
        if (!ctx->staleDumpDone || ctx->staleMsgCount % 1000000 == 0) {
          ctx->staleDumpDone = true;
          QW_TASK_DLOG("stale parallel query message, dumping sink state, paraId:%d, generation:%" PRIu64
                       ", staleCount:%" PRId64, paraId, qwMsg->paraGeneration, ctx->staleMsgCount);
          dsDumpSinkState(ctx->sinkHandle);
        }
        if (ctx->staleMsgCount <= 10 || ctx->staleMsgCount % 100000 == 0) {
          QW_TASK_DLOG("ignore stale parallel query message, paraId:%d, generation:%" PRIu64 ", staleCount:%" PRId64,
                       paraId, qwMsg->paraGeneration, ctx->staleMsgCount);
        }
        /* A stale message leaves this handler nothing to run: drop the task-level continue wish with
         * it, or the loop below keeps re-entering PRE_CQUERY for a para that will never be claimed. */
        atomic_store_8((int8_t*)&ctx->queryContinue, 0);
        queryStop = true;
        goto _return;
      }
      QW_LOCK(QW_WRITE, &(*ppPara)->lock);
      if ((*ppPara)->generation != qwMsg->paraGeneration) {
        QW_UNLOCK(QW_WRITE, &(*ppPara)->lock);
        ++ctx->staleMsgCount;
        if (!ctx->staleDumpDone || ctx->staleMsgCount % 1000000 == 0) {
          ctx->staleDumpDone = true;
          QW_TASK_DLOG("stale parallel query message, dumping sink state, paraId:%d, generation:%" PRIu64
                       ", staleCount:%" PRId64, paraId, qwMsg->paraGeneration, ctx->staleMsgCount);
          dsDumpSinkState(ctx->sinkHandle);
        }
        if (ctx->staleMsgCount <= 10 || ctx->staleMsgCount % 100000 == 0) {
          QW_TASK_DLOG("ignore stale parallel query message, paraId:%d, generation:%" PRIu64 ", staleCount:%" PRId64,
                       paraId, qwMsg->paraGeneration, ctx->staleMsgCount);
        }
        /* A stale message leaves this handler nothing to run: drop the task-level continue wish with
         * it, or the loop below keeps re-entering PRE_CQUERY for a para that will never be claimed. */
        atomic_store_8((int8_t*)&ctx->queryContinue, 0);
        queryStop = true;
        goto _return;
      }
      if ((*ppPara)->retired) {
        qwDiscardRetiredParaCQueryLocked(*ppPara);
        QW_UNLOCK(QW_WRITE, &(*ppPara)->lock);
        int32_t finalizeCode = qwFinalizeRetiredPara(*ppPara);
        if (TSDB_CODE_SUCCESS != finalizeCode) {
          QW_TASK_ELOG("failed to finalize retired parallel query, paraId:%d, code:%s", paraId,
                       tstrerror(finalizeCode));
          QW_ERR_JRET(finalizeCode);
        }
        QW_TASK_DLOG("discard retired parallel query message, paraId:%d, generation:%" PRIu64, paraId,
                     qwMsg->paraGeneration);
        atomic_store_8((int8_t*)&ctx->queryContinue, 0);
        queryStop = true;
        goto _return;
      }
      if (ctx->activation != QW_TASK_ACTIVE || !(*ppPara)->queryInQueue || (*ppPara)->phase != QW_PARA_QUEUED) {
        bool         queued = (*ppPara)->queryInQueue;
        EQWParaPhase phase = (*ppPara)->phase;
        if ((*ppPara)->messageRefs > 0) {
          --(*ppPara)->messageRefs;
        }
        QW_UNLOCK(QW_WRITE, &(*ppPara)->lock);
        ++ctx->staleMsgCount;
        if (!ctx->staleDumpDone || ctx->staleMsgCount % 1000000 == 0) {
          ctx->staleDumpDone = true;
          QW_TASK_DLOG("stale parallel query message, dumping sink state, paraId:%d, generation:%" PRIu64
                       ", staleCount:%" PRId64, paraId, qwMsg->paraGeneration, ctx->staleMsgCount);
          dsDumpSinkState(ctx->sinkHandle);
        }
        if (ctx->staleMsgCount <= 10 || ctx->staleMsgCount % 100000 == 0) {
          QW_TASK_DLOG("ignore stale parallel query message, paraId:%d, generation:%" PRIu64
                       ", activation:%d, queued:%d, phase:%d, staleCount:%" PRId64, paraId, qwMsg->paraGeneration,
                       ctx->activation, queued, phase, ctx->staleMsgCount);
        }
        /* See the not-found branch: a stale claim must end the handler, including the task-level
         * continue wish a whole-stream fetch may have set. */
        atomic_store_8((int8_t*)&ctx->queryContinue, 0);
        queryStop = true;
        goto _return;
      }
      int32_t checksumCode = tValidateQueryParaReqChecksum(&(*ppPara)->inputShard);
      if (TSDB_CODE_SUCCESS != checksumCode) {
        if ((*ppPara)->messageRefs > 0) {
          --(*ppPara)->messageRefs;
        }
        (*ppPara)->queryInQueue = false;
        (*ppPara)->phase = QW_PARA_FAILED;
        QW_UNLOCK(QW_WRITE, &(*ppPara)->lock);
        QW_TASK_ELOG("reject queued para with invalid input range checksum, paraId:%d, code:%s", paraId,
                     tstrerror(checksumCode));
        QW_ERR_JRET(checksumCode);
      }
      (*ppPara)->queryInQueue = false;
      if ((*ppPara)->messageRefs > 0) {
        --(*ppPara)->messageRefs;
      }
      (*ppPara)->queryContinue = false;
      (*ppPara)->phase = QW_PARA_RUNNING;
      ++(*ppPara)->executionRefs;
      claimedPara = *ppPara;
      executionRefHeld = true;
      QW_UNLOCK(QW_WRITE, &(*ppPara)->lock);
    } else {
      atomic_store_8((int8_t *)&ctx->queryInQueue, 0);
      atomic_store_8((int8_t *)&ctx->queryContinue, 0);
      paraId = ctx->activeParaId;
    }

    // A para can run on any query worker. Update its executor with the
    // callback of the current queue worker before an operator can block.
    if (qwMsg->node) {
      SQWParaCtx** activePara = ctx->pParas == NULL ? NULL : taosHashGet(ctx->pParas, &paraId, sizeof(paraId));
      SReadHandle* pHandle = (SReadHandle*)qwMsg->node;
      if (NULL != activePara && NULL != *activePara && NULL != (*activePara)->taskHandle && NULL != pHandle->pWorkerCb) {
        qUpdateWorkerCb((*activePara)->taskHandle, pHandle->pWorkerCb);
      }
    }

    uint64_t flag = 0;
    if (ctx->sinkHandle) {
      (void)dsGetSinkFlags(ctx->sinkHandle, &flag);
      ctx->sinkCopiesInput = (flag & DS_FLAG_COPY_INPUT) != 0;
    }
    if (!queryStop) {
      if (paraScoped) {
        QW_ERR_JRET(qwExecParaTask(QW_FPARAMS(), ctx, paraId, &queryStop, flag & DS_FLAG_PROCESS_ONE_BLOCK));
      } else {
        QW_ERR_JRET(qwExecTask(QW_FPARAMS(), ctx, &queryStop, flag & DS_FLAG_PROCESS_ONE_BLOCK));
      }
      if (executionRefHeld && NULL != claimedPara && ctx->queryExecDone) {
        qwFinishParaOfCompletedTask(QW_FPARAMS(), ctx, claimedPara);
      }
    }

    /*
     * A client may keep several fetches in flight. They are answered in arrival order from the
     * same stream: the next parked fetch is only promoted into the head slot after the previous
     * response has been sent, so the blocks the client receives stay in stream order. When the
     * stream ends, every fetch still parked gets the completed marker instead of waiting forever.
     * The fetch-service lock keeps concurrent FETCH handlers out of this window, so no other
     * thread can answer the same stream while a block is being copied and sent here.
     */
    qwFetchSvcLock(ctx);
    fetchSvcHeld = true;
    while (QW_EVENT_RECEIVED(ctx, QW_EVENT_FETCH)) {
      SOutputData sOutput = {0};
      QW_ERR_JRET(
          qwGetQueryResFromSink(QW_FPARAMS(), ctx, 0, 0, true, 0, ctx->localExec, &dataLen, &rawLen, &rsp, &sOutput));

      if (getenv("TSDB_FETCH_LAT") != NULL) {
        qDebug("FSRV2 ts=%" PRId64 " tid=%" PRId64 " para=%d has=%d rows=%" PRId64 " buf=%d end=%d len=%d",
              (int64_t)taosGetTimestampUs(), (int64_t)taosGetSelfPthreadId(), paraId, (int32_t)(rsp != NULL),
              sOutput.numOfRows, (int32_t)sOutput.bufStatus, (int32_t)sOutput.queryEnd, dataLen);
      }

      if ((!sOutput.queryEnd) && (DS_BUF_LOW == sOutput.bufStatus || DS_BUF_EMPTY == sOutput.bufStatus) && !(flag & DS_FLAG_PROCESS_ONE_BLOCK)) {
        QW_TASK_DLOG("task not end and buf is %s, need to continue query", qwBufStatusStr(sOutput.bufStatus));

        atomic_store_8((int8_t *)&ctx->queryContinue, 1);
      }

      if (NULL == rsp) {
        if (sOutput.queryEnd) {
          SRetrieveTableRsp* pEndRsp = (SRetrieveTableRsp*)rpcMallocCont(sizeof(SRetrieveTableRsp));
          if (pEndRsp != NULL) {
            memset(pEndRsp, 0, sizeof(*pEndRsp));
            pEndRsp->completed = 1;
            qwMsg->connInfo = ctx->dataConnInfo;
            QW_SET_EVENT_PROCESSED(ctx, QW_EVENT_FETCH);
            (void)qwBuildAndSendFetchRspEx(ctx, ctx->fetchMsgType + 1, &qwMsg->connInfo, pEndRsp, 0,
                                           TSDB_CODE_SUCCESS, &sOutput);
          }
          (void)qwFailPendingClientFetches(QW_FPARAMS(), ctx, TSDB_CODE_SUCCESS, true);
          atomic_store_8((int8_t*)&ctx->queryEnd, true);
          break;
        }
        /* The head fetch was answered (or promoted from the parked list) and the sink has
         * nothing for the next one: wake the producers exactly like a starved fetch handler does,
         * or the fetch waits with no producer left to run. */
        code = qwWakeProducers(QW_FPARAMS(), ctx, &ctx->dataConnInfo, -1);
        if (TSDB_CODE_SUCCESS != code) {
          break;
        }
        atomic_store_8((int8_t *)&ctx->queryContinue, 1);
        break;
      }

      qComplete = (DS_BUF_EMPTY == sOutput.bufStatus && sOutput.queryEnd);

      qwBuildFetchRsp(rsp, &sOutput, dataLen, rawLen, qComplete);
      if (qComplete) {
        atomic_store_8((int8_t *)&ctx->queryEnd, true);
        atomic_store_8((int8_t *)&ctx->queryContinue, 0);
      }

      qwMsg->connInfo = ctx->dataConnInfo;
      if (ctx->cqMode == CQ_QUERY_MODE_DISPATCH) {
        uint64_t       seq = ctx->cqInFlightSeq;
        cqErrorSeq = seq;
        void          *sendRsp = NULL;
        int32_t        sendLen = 0;
        SRpcHandleInfo replyConn = {0};
        int32_t        cqCode =
            qwCqFetchComplete(ctx, seq, rsp, dataLen, qComplete, &sendRsp, &sendLen, &replyConn);
        rsp = NULL;
        dataLen = 0;
        qwMsg->connInfo = replyConn;
        ctx->dataConnInfo = replyConn;
        if (cqCode != TSDB_CODE_SUCCESS) {
          code = cqCode;
          goto _return;
        }
        rsp = sendRsp;
        dataLen = sendLen;
      }
      QW_SET_EVENT_PROCESSED(ctx, QW_EVENT_FETCH);

      if (ctx->cqMode != CQ_QUERY_MODE_DISPATCH && QW_IS_SUBQ(ctx)) {
        int32_t tcode = qwChkSaveSubQFetchRsp(QW_FPARAMS(), ctx, rsp, dataLen, code, ctx->queryEnd);
        if (TSDB_CODE_SUCCESS == code && tcode) {
          code = tcode;
        }
      }

      QW_ERR_JRET(qwBuildAndSendFetchRspEx(ctx, ctx->fetchMsgType + 1, &qwMsg->connInfo, rsp, dataLen, code,
                                           ctx->cqMode == CQ_QUERY_MODE_DISPATCH ? NULL : &sOutput));
      rsp = NULL;

      QW_TASK_DLOG("fetch rsp send, handle:%p, code:%x - %s, dataLen:%d", qwMsg->connInfo.handle, code,
                   tstrerror(code), dataLen);

      if (qComplete) {
        /* The stream is over. Fetches the client sent before it saw the marker can never be
         * answered with data; closing them here is what keeps a pipelined client from waiting. */
        (void)qwFailPendingClientFetches(QW_FPARAMS(), ctx, TSDB_CODE_SUCCESS, true);
        break;
      }

      SQWPendingClientFetch nextFetch = {0};
      if (qwPopPendingClientFetch(ctx, &nextFetch) != TSDB_CODE_SUCCESS) {
        break;
      }
      ctx->fetchMsgType = nextFetch.fetchMsgType;
      ctx->dataConnInfo = nextFetch.connInfo;
      QW_SET_EVENT_RECEIVED(ctx, QW_EVENT_FETCH);
      dataLen = 0;
      rawLen = 0;
    }

    qwFetchSvcUnlock(ctx);
    fetchSvcHeld = false;

    QW_ERR_JRET(qwProcessPendingShardFetches(QW_FPARAMS(), ctx, flag));

  _return:

    if (NULL == ctx) {
      break;
    }

    qwFreeFetchRsp(ctx, rsp);
    rsp = NULL;

    if (code && QW_EVENT_RECEIVED(ctx, QW_EVENT_FETCH)) {
      if (ctx->cqMode == CQ_QUERY_MODE_DISPATCH) {
        (void)qwHandleCqFetchError(ctx, qwMsg, code, cqErrorSeq);
      } else {
        QW_SET_EVENT_PROCESSED(ctx, QW_EVENT_FETCH);

        if (QW_IS_SUBQ(ctx)) {
          int32_t tcode = qwChkSaveSubQFetchRsp(QW_FPARAMS(), ctx, NULL, 0, code, true);
        }

        qwMsg->connInfo = ctx->dataConnInfo;
        int32_t fetchCode = qwBuildAndSendFetchRsp(ctx, ctx->fetchMsgType + 1, &qwMsg->connInfo, NULL, 0, code);
        if (TSDB_CODE_SUCCESS != fetchCode) {
          QW_TASK_ELOG("fetch rsp send fail, handle:%p, code:%x - %s, dataLen:%d", qwMsg->connInfo.handle, fetchCode,
                       tstrerror(fetchCode), 0);
        } else {
          QW_TASK_DLOG("fetch rsp send, handle:%p, code:%x - %s, dataLen:%d", qwMsg->connInfo.handle, fetchCode,
                       tstrerror(fetchCode), 0);
        }
      }
      /* Pipelined fetches queued behind the failed one fail with it. */
      (void)qwFailPendingClientFetches(QW_FPARAMS(), ctx, code, false);
    }

    if (code) {
      int32_t pendingCode = qwFailPendingShardFetches(QW_FPARAMS(), ctx, code);
      if (TSDB_CODE_SUCCESS == code && TSDB_CODE_SUCCESS != pendingCode) {
        code = pendingCode;
      }
    }

    if (fetchSvcHeld) {
      qwFetchSvcUnlock(ctx);
      fetchSvcHeld = false;
    }

    QW_LOCK(QW_WRITE, &ctx->lock);
    if (atomic_load_8((int8_t *)&ctx->queryEnd) || (queryStop && (0 == atomic_load_8((int8_t *)&ctx->queryContinue))) ||
        code) {
      // Note: query is not running anymore
      QW_SET_PHASE(ctx, QW_PHASE_POST_CQUERY);
      QW_UNLOCK(QW_WRITE, &ctx->lock);
      break;
    }

    // Release the para execution reference before this handler's ctx reference, so a concurrent
    // drop cannot tear the para down while the pointer is still in use here.
    if (executionRefHeld) {
      qwReleaseParaExecutionRef(claimedPara);
      executionRefHeld = false;
      claimedPara = NULL;
    }
    if (ctx->paraDesc.enabled) {
      int32_t refCount = atomic_sub_fetch_32(&ctx->refCount, 1);
      if (refCount < 0) {
        atomic_store_32(&ctx->refCount, 0);
        QW_TASK_ELOG("invalid CQUERY handler refCount:%d", refCount);
        code = TSDB_CODE_QRY_TASK_STATUS_ERROR;
      } else if (refCount == 0) {
        qwFinishDeferredParaTeardown(QW_FPARAMS(), ctx);
      }
    }
    QW_UNLOCK(QW_WRITE, &ctx->lock);
    qwReleaseTaskCtx(mgmt, ctx);
    ctx = NULL;
    if (TSDB_CODE_SUCCESS != code) {
      break;
    }
    queryStop = false;
  } while (true);

  input.code = code;
  code = qwHandlePostPhaseEvents(QW_FPARAMS(), QW_PHASE_POST_CQUERY, &input, NULL);

  if (ctx != NULL) {
    QW_LOCK(QW_WRITE, &ctx->lock);
    int32_t refCount = 0;
    if (executionRefHeld) {
      qwReleaseParaExecutionRef(claimedPara);
      executionRefHeld = false;
      claimedPara = NULL;
    }
    if (ctx->paraDesc.enabled) {
      refCount = atomic_sub_fetch_32(&ctx->refCount, 1);
      if (refCount < 0) {
        atomic_store_32(&ctx->refCount, 0);
        QW_TASK_ELOG("invalid CQUERY handler refCount:%d", refCount);
        if (TSDB_CODE_SUCCESS == code) {
          code = TSDB_CODE_QRY_TASK_STATUS_ERROR;
        }
      }
    }

    if (ctx->paraDesc.enabled && refCount == 0) {
      if (QW_EVENT_RECEIVED(ctx, QW_EVENT_DROP)) {
        int32_t dropCode = qwDropTask(QW_FPARAMS());
        if (TSDB_CODE_SUCCESS == code && TSDB_CODE_SUCCESS != dropCode) {
          code = dropCode;
        }
      } else {
        qwFinishDeferredParaTeardown(QW_FPARAMS(), ctx);
        qwFreeCompletedSink(QW_FPARAMS(), ctx);
      }
    }
    QW_UNLOCK(QW_WRITE, &ctx->lock);
    qwReleaseTaskCtx(mgmt, ctx);
  }

  QW_RET(code);
}

static void qwReleaseLocalFetchRef(QW_FPARAMS_DEF, SQWTaskCtx *ctx);

int32_t qwProcessFetch(QW_FPARAMS_DEF, SQWMsg *qwMsg) {
  int32_t code = 0;
  int32_t dataLen = 0;
  int32_t rawDataLen = 0;
  if (getenv("TSDB_FETCH_LAT") != NULL) {
    SResFetchReq* r = (SResFetchReq*)qwMsg->req;
    qDebug("FREQ ts=%" PRId64 " tid=%" PRId64 " shard=%d ver=%" PRIu64 " ex=%" PRIu64 " msgId=%" PRId64,
          (int64_t)taosGetTimestampUs(), (int64_t)taosGetSelfPthreadId(), r == NULL ? -1 : r->outputShardId,
          r == NULL ? (uint64_t)0 : r->outputShardVersion, r == NULL ? (uint64_t)0 : r->exchangeId,
          (int64_t)qwMsg->connInfo.traceId.msgId);
  }

  SQWTaskCtx   *ctx = NULL;
  void         *rsp = NULL;
  SOutputData   sOutput = {0};
  SQWPhaseInput input = {0};
  bool toFetch = false;
  bool qComplete = false;
  const SResFetchReq *cqReq = qwMsg->req;
  bool                cqFetch = cqReq != NULL && cqReq->cqMode != CQ_QUERY_MODE_NONE;
  bool                cqFetchStarted = false;
  uint64_t            cqFetchSeq = cqFetch ? cqReq->cqFetchSeq : 0;
  // Set when a dispatched sub-handler already answered this fetch inside (e.g. the
  // two-pass duplicate-fetch path) -- the common response path below must stay silent.
  bool fetchRspSent = false;
  bool pendingShardFetch = false;
  bool skipWake = false;
  bool fetchSvcHeld = false;
  bool handlerRefHeld = false;

  if (cqFetch) {
    QW_ERR_JRET(qwAcquireTaskCtx(QW_FPARAMS(), &ctx));
    EQWCqFetchAction action = QW_CQ_FETCH_EXECUTE;
    code = qwCqFetchBegin(ctx, cqReq, &qwMsg->connInfo, &action, &rsp, &dataLen);
    if (code != TSDB_CODE_SUCCESS) {
      int32_t result = code;
      ctx->fetchMsgType = qwMsg->msgType;
      ctx->dataConnInfo = qwMsg->connInfo;
      if (ctx->cqFetchRole == CQ_FETCH_ROLE_NONE) ctx->cqFetchRole = cqReq->cqFetchRole;
      if (ctx->cqCachedSeq == 0 && ctx->cqInFlightSeq == 0 && ctx->cqExpectedSeq == 0) {
        ctx->cqExpectedSeq = cqReq->cqFetchSeq;
      }
      int32_t sendCode =
          qwBuildAndSendFetchRsp(ctx, qwMsg->msgType + 1, &qwMsg->connInfo, NULL, 0, code);
      if (sendCode != TSDB_CODE_SUCCESS) {
        result = sendCode;
      }
      qwReleaseTaskCtx(mgmt, ctx);
      ctx = NULL;
      return result;
    }
    if (action == QW_CQ_FETCH_PENDING) {
      qwReleaseTaskCtx(mgmt, ctx);
      ctx = NULL;
      return TSDB_CODE_SUCCESS;
    }
    if (action == QW_CQ_FETCH_REPLAY) {
      ctx->fetchMsgType = qwMsg->msgType;
      ctx->dataConnInfo = qwMsg->connInfo;
      code = qwBuildAndSendFetchRsp(ctx, qwMsg->msgType + 1, &qwMsg->connInfo, rsp, dataLen, TSDB_CODE_SUCCESS);
      rsp = NULL;
      qwReleaseTaskCtx(mgmt, ctx);
      ctx = NULL;
      QW_RET(code);
    }
    cqFetchStarted = true;
    qwReleaseTaskCtx(mgmt, ctx);
    ctx = NULL;
  }


  {
    int32_t phaseCode = qwHandlePrePhaseEvents(QW_FPARAMS(), QW_PHASE_PRE_FETCH, &input, NULL);
    if (phaseCode == TSDB_CODE_QW_MSG_ERROR) {
      SResFetchReq* pEndReq2 = (SResFetchReq*)qwMsg->req;
      if (!cqFetch && pEndReq2 != NULL && pEndReq2->outputShardId == 0 && pEndReq2->exchangeId == 0) {
        SRetrieveTableRsp* pEndRsp = (SRetrieveTableRsp*)rpcMallocCont(sizeof(SRetrieveTableRsp));
        if (pEndRsp != NULL) {
          memset(pEndRsp, 0, sizeof(*pEndRsp));
          pEndRsp->completed = 1;
          (void)qwBuildAndSendFetchRspEx(NULL, qwMsg->msgType + 1, &qwMsg->connInfo, pEndRsp, 0,
                                         TSDB_CODE_SUCCESS, NULL);
        }
        QW_RET(TSDB_CODE_SUCCESS);
      }
    }
    QW_ERR_JRET(phaseCode);
  }

  QW_ERR_JRET(qwAcquireTaskCtx(QW_FPARAMS(), &ctx));

  /*
   * Keep the task context, its sink and its fetch-service lock alive for the whole handler.
   * A concurrent DROP then defers teardown until this reference is released.
   */
  QW_LOCK(QW_WRITE, &ctx->lock);
  if (QW_EVENT_PROCESSED(ctx, QW_EVENT_DROP)) {
    int32_t droppedCode = ctx->rspCode;
    QW_UNLOCK(QW_WRITE, &ctx->lock);
    code = TSDB_CODE_SUCCESS == droppedCode ? TSDB_CODE_QRY_TASK_STATUS_ERROR : droppedCode;
    goto _return;
  }
  (void)atomic_add_fetch_32(&ctx->refCount, 1);
  handlerRefHeld = true;
  QW_UNLOCK(QW_WRITE, &ctx->lock);

  /* Claim the stream before deciding whether this fetch is the head or has to be parked; the
   * decision, the sink read and the response send must all happen under it. */
  qwFetchSvcLock(ctx);
  fetchSvcHeld = true;
  if (getenv("TSDB_FETCH_LAT") != NULL) {
    qDebug("FLOCK ts=%" PRId64 " tid=%" PRId64 " msgId=%" PRId64, (int64_t)taosGetTimestampUs(),
          (int64_t)taosGetSelfPthreadId(), (int64_t)qwMsg->connInfo.traceId.msgId);
  }

  SResFetchReq* fetchReq = (SResFetchReq*)qwMsg->req;
  int32_t outputShardId = fetchReq == NULL ? 0 : fetchReq->outputShardId;
  uint64_t outputShardVersion = fetchReq == NULL ? 0 : fetchReq->outputShardVersion;
  uint64_t exchangeId = fetchReq == NULL ? 0 : fetchReq->exchangeId;
  bool shardFetch = false;
  QW_ERR_JRET(qwValidateOutputShardFetch(QW_FPARAMS(), ctx, &outputShardId, &exchangeId,
                                         &outputShardVersion, &shardFetch));
  if (NULL != fetchReq) {
    fetchReq->outputShardId = outputShardId;
    fetchReq->outputShardVersion = outputShardVersion;
    fetchReq->exchangeId = exchangeId;
  }
  if (!shardFetch && QW_EVENT_RECEIVED(ctx, QW_EVENT_FETCH) && !ctx->subQuery) {
    /*
     * The previous fetch is still waiting for data. A pipelined client may have several more
     * already on the wire; park them in arrival order until the head is answered. The depth is
     * bounded by the window negotiated for this task, and a fetch that would exceed it is told
     * so instead of growing the queue without limit.
     */
    if (atomic_load_8((int8_t*)&ctx->queryEnd)) {
      /* The stream ended while this fetch was on the wire. The parked list has already been
       * answered, so parking here would leave the request unanswered forever -- the client keeps
       * one in-flight slot for it at the end of the stream. Answer the end directly. */
      SRetrieveTableRsp* pEndRsp = (SRetrieveTableRsp*)rpcMallocCont(sizeof(SRetrieveTableRsp));
      if (pEndRsp != NULL) {
        memset(pEndRsp, 0, sizeof(*pEndRsp));
        pEndRsp->completed = 1;
        (void)qwBuildAndSendFetchRspEx(ctx, qwMsg->msgType + 1, &qwMsg->connInfo, pEndRsp, 0,
                                       TSDB_CODE_SUCCESS, NULL);
      }
      goto _return;
    }
    if (ctx->fetchWindow > 1 && NULL == qwMsg->msg) {
      SQWPendingClientFetch pending = {.outputShardId = outputShardId,
                                       .outputShardVersion = outputShardVersion,
                                       .exchangeId = exchangeId,
                                       .fetchMsgType = qwMsg->msgType,
                                       .connInfo = qwMsg->connInfo};
      QW_ERR_JRET(qwRegisterPendingClientFetch(ctx, &pending));
      QW_TASK_DLOG("client fetch parked behind the pending one, shard:%d, window:%d", outputShardId,
                   ctx->fetchWindow);
      goto _return;
    }
    QW_TASK_WLOG("last fetch still not processed, phase:%s", qwPhaseStr(QW_PHASE_PRE_FETCH));
    QW_ERR_JRET(TSDB_CODE_QRY_DUPLICATED_OPERATION);
  }

  if (QW_IS_SUBQ(ctx)) {
    code = qwHandleSubQueryFetch(QW_FPARAMS(), ctx, &toFetch, &rsp, &dataLen, qwMsg);
    if (code || !toFetch) {
      goto _return;
    }
  }

  if (qwMsg->msg) {
    if (ctx->dynamicTask && ctx->paraDesc.dynamicShards && ctx->paraDesc.dynamicScanSource &&
        ctx->paraDesc.outputMode == OUTPUT_SHARD_KEEP_INPUT && shardFetch) {
      /* The fetch names one scan shard. Its own execution instance consumes the parameter; the
       * response is read from that shard's output, so the ordinary single-instance restart does
       * not apply. */
      bool deferred = false;
      code = qwStartDynamicShardExec(QW_FPARAMS(), ctx, qwMsg, outputShardId, &deferred, &skipWake);
      if (NULL != fetchReq) {
        fetchReq->pOpParam = NULL;
      }
      qwMsg->msg = NULL;
      QW_ERR_JRET(code);
      if (deferred && NULL != fetchReq) {
        /*
         * The shard is still unwinding the previous child, so the sink still reports that
         * child's end. Parking the fetch makes the restarted execution answer it once the new
         * child's stream is published; reading the sink now would answer an empty stream for
         * rows that have not been produced yet, and the consumer would skip the child.
         */
        SQWPendingShardFetch pending = {.outputShardId = fetchReq->outputShardId,
                                        .exchangeId = fetchReq->exchangeId,
                                        .outputShardVersion = fetchReq->outputShardVersion,
                                        .fetchMsgType = qwMsg->msgType,
                                        .connInfo = qwMsg->connInfo};
        bool duplicate = false;
        QW_ERR_JRET(qwRegisterPendingShardFetch(ctx, &pending, &duplicate));
        if (duplicate) {
          QW_TASK_WLOG("output shard fetch already waiting, shard:%d, version:%" PRIu64,
                       fetchReq->outputShardId, fetchReq->outputShardVersion);
          QW_ERR_JRET(TSDB_CODE_QRY_DUPLICATED_OPERATION);
        }
        pendingShardFetch = true;
        /*
         * The restart can run to its end between the decision to defer and the registration
         * above; its end walk then already passed the (not yet registered) request. Claim the
         * entry back once: this delivers the new child's first block or final end if the
         * restart already finished, or parks it for the walk that follows the restart still in
         * flight. The previous child's end is never answered here.
         */
        bool answered = false;
        code = qwFinishParkedShardFetch(QW_FPARAMS(), ctx, qwMsg, fetchReq, &answered);
        QW_ERR_JRET(code);
        pendingShardFetch = !answered;
        fetchRspSent = answered;
        code = TSDB_CODE_SUCCESS;
        goto _return;
      }
    } else if (ctx->dynamicTask) {
      code = qwStartDynamicTaskNewExec(QW_FPARAMS(), ctx, qwMsg);
      // qUpdateOperatorParam() consumes the decoded parameter on both its
      // transfer and rejection paths. The fetch request must not free it again.
      if (NULL != fetchReq) {
        fetchReq->pOpParam = NULL;
      }
      qwMsg->msg = NULL;
      goto _return;
    } else if (atomic_load_8(&ctx->phase2RescanPending)) {
      code = qwStartTwoPassRescanExec(QW_FPARAMS(), ctx, qwMsg, &fetchRspSent);
      qwMsg->msg = NULL;
      goto _return;
    } else {
      /*
        It should be a fetch request with STEP_DONE notify msg,
        update the operator param to notify the table scan operator.
      */
      code = qwUpdateTaskOperatorParamFromMsg(QW_FPARAMS(), ctx, qwMsg);
      // qwUpdateTaskOperatorParamFromMsg() either transfers ownership to the
      // executor task or destroys the parameter when the task has ended.
      if (NULL != fetchReq) {
        fetchReq->pOpParam = NULL;
      }
      qwMsg->msg = NULL;
    }
  }

  QW_ERR_JRET(qwGetQueryResFromSink(QW_FPARAMS(), ctx, outputShardId,
                                    fetchReq == NULL ? 0 : fetchReq->exchangeId, !shardFetch, 0,
                                    ctx->localExec, &dataLen, &rawDataLen, &rsp, &sOutput));

  /*
   * An ended shard with nothing to hand out returns the end marker in a response object with no
   * rows. Treat it exactly like an empty read: the end of a dynamic shard may still belong to the
   * child this fetch's new parameter replaces, and answering it here would close the consumer's
   * stream before the child it named produced anything.
   */
  if (shardFetch && rsp != NULL && sOutput.queryEnd && sOutput.numOfRows == 0) {
    qwFreeFetchRsp(ctx, rsp);
    rsp = NULL;
  }

  if (getenv("TSDB_FETCH_LAT") != NULL) {
    qDebug("FSRV ts=%" PRId64 " tid=%" PRId64 " shard=%d sf=%d has=%d rows=%" PRId64 " buf=%d end=%d len=%d",
          (int64_t)taosGetTimestampUs(), (int64_t)taosGetSelfPthreadId(), outputShardId, (int32_t)shardFetch,
          (int32_t)(rsp != NULL), sOutput.numOfRows, (int32_t)sOutput.bufStatus, (int32_t)sOutput.queryEnd,
          dataLen);
  }

  if (NULL == rsp) {
    if (sOutput.queryEnd && !(shardFetch && !qwDynamicShardEndIsFinal(ctx, outputShardId))) {
      /*
       * The stream ended with this fetch in hand: the sink has no data left and none can
       * arrive. Answer it here instead of parking it for the CQUERY loop. A whole-task fetch
       * parked now is stranded when that loop ends concurrently on the same end-of-stream
       * (it answers the parked queue, not a fetch stored after its final check), and a shard
       * fetch parked against an ended shard waits for a put that never comes. The client
       * keeps such a request in flight, never drains its window, and the held end marker is
       * never delivered.
       */
      SRetrieveTableRsp* pEndRsp = (SRetrieveTableRsp*)rpcMallocCont(sizeof(SRetrieveTableRsp));
      if (pEndRsp != NULL) {
        memset(pEndRsp, 0, sizeof(*pEndRsp));
        pEndRsp->completed = 1;
        (void)qwBuildAndSendFetchRspEx(ctx, qwMsg->msgType + 1, &qwMsg->connInfo, pEndRsp, 0,
                                       TSDB_CODE_SUCCESS, &sOutput);
      }
      if (!shardFetch) {
        atomic_store_8((int8_t*)&ctx->queryEnd, true);
        (void)qwFailPendingClientFetches(QW_FPARAMS(), ctx, TSDB_CODE_SUCCESS, true);
      }
      fetchRspSent = true;
      goto _return;
    }
    if (shardFetch) {
      SQWPendingShardFetch pending = {.outputShardId = fetchReq->outputShardId,
                                      .exchangeId = fetchReq->exchangeId,
                                      .outputShardVersion = fetchReq->outputShardVersion,
                                      .fetchMsgType = qwMsg->msgType,
                                      .connInfo = qwMsg->connInfo};
      bool duplicate = false;
      QW_ERR_JRET(qwRegisterPendingShardFetch(ctx, &pending, &duplicate));
      if (duplicate) {
        QW_TASK_WLOG("output shard fetch already waiting, shard:%d, version:%" PRIu64,
                     fetchReq->outputShardId, fetchReq->outputShardVersion);
        QW_ERR_JRET(TSDB_CODE_QRY_DUPLICATED_OPERATION);
      }
      pendingShardFetch = true;
    } else {
      if (QW_EVENT_RECEIVED(ctx, QW_EVENT_FETCH) && !ctx->subQuery) {
        QW_TASK_WLOG("a fetch is already waiting for CQUERY, shard:%d",
                     fetchReq == NULL ? 0 : fetchReq->outputShardId);
        QW_ERR_JRET(TSDB_CODE_QRY_DUPLICATED_OPERATION);
      }
      ctx->fetchMsgType = qwMsg->msgType;
      ctx->dataConnInfo = qwMsg->connInfo;
      QW_SET_EVENT_RECEIVED(ctx, QW_EVENT_FETCH);
    }
  } else {
    qComplete = (DS_BUF_EMPTY == sOutput.bufStatus && sOutput.queryEnd);

    qwBuildFetchRsp(rsp, &sOutput, dataLen, rawDataLen, qComplete);
    if (qComplete) {
      if (!shardFetch) {
        atomic_store_8((int8_t *)&ctx->queryEnd, true);
      }
    }
  }

  if (cqFetch && rsp != NULL) {
    void         *sendRsp = NULL;
    int32_t       sendLen = 0;
    SRpcHandleInfo replyConn = {0};
    int32_t       cqCode = qwCqFetchComplete(ctx, cqFetchSeq, rsp, dataLen, qComplete, &sendRsp, &sendLen,
                                             &replyConn);
    rsp = NULL;
    dataLen = 0;
    qwMsg->connInfo = replyConn;
    ctx->dataConnInfo = replyConn;
    if (cqCode == TSDB_CODE_SUCCESS) {
      rsp = sendRsp;
      dataLen = sendLen;
    } else {
      code = cqCode;
    }
  }

  if ((!sOutput.queryEnd) &&
      (DS_BUF_LOW == sOutput.bufStatus || DS_BUF_EMPTY == sOutput.bufStatus) &&
      !(shardFetch && skipWake)) {
    QW_TASK_DLOG("task not end and buf is %s, need to continue query",
                 qwBufStatusStr(sOutput.bufStatus));
    QW_ERR_JRET(qwWakeProducers(QW_FPARAMS(), ctx, &qwMsg->connInfo,
                                shardFetch ? fetchReq->outputShardId : -1));
  }

  if (pendingShardFetch) {
    /*
     * The shard can end between the read above and the registration: the producer-side walk
     * (qwProcessPendingShardFetches) runs once after the para that ended the stream and may
     * already have passed this entry, and no later put will revisit it. Claim the request and
     * read once more: carry a block that appeared meanwhile, deliver the end when the shard is
     * really gone, or register again while it still has data coming. A dynamic shard's previous
     * child end is never answered here -- the helper parks the fetch again for the restarted
     * execution.
     */
    bool answered = false;
    QW_ERR_JRET(qwFinishParkedShardFetch(QW_FPARAMS(), ctx, qwMsg, fetchReq, &answered));
    if (!answered) {
      /*
       * Revisit the queue once right here. A walk that was already copying its list when this
       * fetch registered cannot see it, and once every para is finished no later execution
       * starts another walk: the request would sit parked against a shard whose end is already
       * visible to a fresh read forever.
       */
      QW_ERR_JRET(qwProcessPendingShardFetches(QW_FPARAMS(), ctx, 0));
    }
    pendingShardFetch = !answered;
    fetchRspSent = answered;
    goto _return;
  }

_return:

  if (code && pendingShardFetch && ctx != NULL && fetchReq != NULL) {
    SQWPendingShardFetch pending = {0};
    int32_t removeCode = qwRemovePendingShardFetch(ctx, fetchReq->outputShardId, fetchReq->exchangeId, fetchReq->outputShardVersion,
                                                    &pending);
    if (TSDB_CODE_SUCCESS != removeCode && removeCode != TSDB_CODE_QRY_TASK_CTX_NOT_EXIST) {
      QW_TASK_ELOG("remove failed output shard fetch, shard:%d, version:%" PRIu64 ", code:%s",
                   fetchReq->outputShardId, fetchReq->outputShardVersion, tstrerror(removeCode));
    }
  }

  if (qwMsg->msg) {
    qDestroyOperatorParam(qwMsg->msg);
    if (NULL != qwMsg->req) {
      ((SResFetchReq*)qwMsg->req)->pOpParam = NULL;
    }
    qwMsg->msg = NULL;
  }

  if (cqFetchStarted && code != TSDB_CODE_SUCCESS) {
    SQWTaskCtx *abortCtx = NULL;
    if (qwAcquireTaskCtx(QW_FPARAMS(), &abortCtx) == TSDB_CODE_SUCCESS) {
      SRpcHandleInfo replyConn = {0};
      if (qwCqFetchAbort(abortCtx, cqFetchSeq, &replyConn) == TSDB_CODE_SUCCESS) {
        qwMsg->connInfo = replyConn;
        abortCtx->dataConnInfo = replyConn;
      }
      qwReleaseTaskCtx(mgmt, abortCtx);
    }
  }

  int32_t fetchCode = code;  input.code = code;
  code = qwHandlePostPhaseEvents(QW_FPARAMS(), QW_PHASE_POST_FETCH, &input, NULL);

  if (code) {
    qwFreeFetchRsp(ctx, rsp);
    rsp = NULL;
    dataLen = 0;
  } else if (TSDB_CODE_SUCCESS != fetchCode) {
    /* The post-phase handler answered its own bookkeeping successfully, but the fetch itself
     * still failed (a duplicate or late fetch is rejected here). Keep that failure: without it
     * the send below is skipped and this request is never answered at all. */
    code = fetchCode;
  }

  // A duplicate two-pass fetch may already have been answered inside qwStartTwoPassRescanExec
  // (empty non-completed rsp): never send a second rsp on top of it. A send failure inside
  // that path returns non-zero code with fetchRspSent==false, so the retry below still gives
  // the client an error rsp instead of leaving the RPC unanswered.
  if (!fetchRspSent && (code || fetchCode || rsp)) {
    bool rsped = false;

    if (NULL != ctx) {
      qwDbgSimulateRedirect(qwMsg, ctx, &rsped);
      qwDbgSimulateDead(QW_FPARAMS(), ctx, &rsped);
    }

    if (!rsped) {
      if (NULL != ctx && QW_IS_SUBQ(ctx) && toFetch) {
        int32_t tcode = qwChkSaveSubQFetchRsp(QW_FPARAMS(), ctx, rsp, dataLen, code, ctx->queryEnd);
        if (TSDB_CODE_SUCCESS == code && tcode) {
          code = tcode;
        }
      }
      
      if (getenv("TSDB_FETCH_LAT") != NULL && t_fetchSeq != 0) {
        qDebug("QS3 ts=%" PRId64 " tid=%" PRId64 " seq=%" PRId64, (int64_t)taosGetTimestampUs(),
              (int64_t)taosGetSelfPthreadId(), t_fetchSeq);
      }
      code = qwBuildAndSendFetchRspEx(ctx, qwMsg->msgType + 1, &qwMsg->connInfo, rsp, dataLen, code, &sOutput);
      if (getenv("TSDB_FETCH_LAT") != NULL && t_fetchSeq != 0) {
        qDebug("QS4 ts=%" PRId64 " tid=%" PRId64 " seq=%" PRId64, (int64_t)taosGetTimestampUs(),
              (int64_t)taosGetSelfPthreadId(), t_fetchSeq);
        t_fetchSeq = 0;
      }
      if (TSDB_CODE_SUCCESS != code) {
        QW_TASK_ELOG("fetch rsp send fail, msgType:%s, handle:%p, code:%x - %s, dataLen:%d",
                     TMSG_INFO(qwMsg->msgType + 1), qwMsg->connInfo.handle, code, tstrerror(code), dataLen);
      } else {
        QW_TASK_DLOG("fetch rsp send, msgType:%s, handle:%p, code:%x - %s, dataLen:%d", TMSG_INFO(qwMsg->msgType + 1),
                     qwMsg->connInfo.handle, code, tstrerror(code), dataLen);
      }
    } else {
      qwFreeFetchRsp(ctx, rsp);
      rsp = NULL;
    }
  } else {
    // qwQuickRspFetchReq(QW_FPARAMS(), ctx, qwMsg, code);
  }

  if (fetchSvcHeld) {
    qwFetchSvcUnlock(ctx);
    fetchSvcHeld = false;
  }
  if (NULL != ctx) {
    if (handlerRefHeld) {
      qwReleaseLocalFetchRef(QW_FPARAMS(), ctx);
      handlerRefHeld = false;
    }
    qwReleaseTaskCtx(mgmt, ctx);
  }
  QW_RET(TSDB_CODE_SUCCESS);
}

int32_t qwProcessDrop(QW_FPARAMS_DEF, SQWMsg *qwMsg) {
  int32_t     code = 0;
  bool        dropped = false;
  SQWTaskCtx *ctx = NULL;
  bool        locked = false;
  bool        failPendingShardFetches = false;

  QW_ERR_JRET(qwAcquireTaskCtx(QW_FPARAMS(), &ctx));

  QW_LOCK(QW_WRITE, &ctx->lock);

  locked = true;

  if (QW_EVENT_RECEIVED(ctx, QW_EVENT_DROP)) {
    QW_TASK_WLOG_E("task already dropping");
    QW_ERR_JRET(TSDB_CODE_QRY_DUPLICATED_OPERATION);
  }

  qwCloseTaskCorrelation(mgmt, ctx, TSDB_CODE_TSC_QUERY_CANCELLED);

  if (QW_QUERY_RUNNING(ctx)) {
    QW_ERR_JRET(qwKillTaskHandle(mgmt, ctx, TSDB_CODE_TSC_QUERY_CANCELLED));
    QW_ERR_JRET(qwUpdateTaskStatus(QW_FPARAMS(), JOB_TASK_STATUS_DROP, ctx->dynamicTask));
  } else if (QW_QUICK_FETCH_RUNNING(ctx)) {
    QW_TASK_WLOG("defer direct drop while quick fetch is running, sinkHandle:%p, thread:%" PRId64, ctx->sinkHandle,
                 taosGetSelfPthreadId());
  } else {
    QW_UPDATE_RSP_CODE(ctx, TSDB_CODE_TSC_QUERY_CANCELLED);
    QW_SET_EVENT_RECEIVED(ctx, QW_EVENT_DROP);
    QW_UNLOCK(QW_WRITE, &ctx->lock);
    locked = false;
    int32_t pendingCode = qwFailPendingShardFetches(QW_FPARAMS(), ctx, ctx->rspCode);
    if (TSDB_CODE_SUCCESS != pendingCode) {
      QW_TASK_ELOG("failed to reply pending output shard fetches before drop, code:%s", tstrerror(pendingCode));
    }
    /* Pipelined client fetches still parked on this stream are answered with the same reason
     * before the task disappears; otherwise their client-side RPC handles wait for a reply that
     * will never come. */
    int32_t pendingClientCode = qwFailPendingClientFetches(QW_FPARAMS(), ctx, ctx->rspCode, false);
    if (TSDB_CODE_SUCCESS != pendingClientCode) {
      QW_TASK_ELOG("failed to reply pending client fetches before drop, code:%s", tstrerror(pendingClientCode));
    }
    QW_LOCK(QW_WRITE, &ctx->lock);
    locked = true;
    QW_ERR_JRET(qwDropTask(QW_FPARAMS()));
    dropped = true;
  }

  if (!dropped) {
    QW_UPDATE_RSP_CODE(ctx, TSDB_CODE_TSC_QUERY_CANCELLED);
    QW_SET_EVENT_RECEIVED(ctx, QW_EVENT_DROP);
    failPendingShardFetches = true;
  }

_return:

  if (code) {
    if (ctx) {
      QW_UPDATE_RSP_CODE(ctx, code);
      (void)qwUpdateTaskStatus(QW_FPARAMS(), JOB_TASK_STATUS_FAIL,
                               ctx->dynamicTask);  // task already failed, no more error handling
    } else {
      tmsgReleaseHandle(&qwMsg->connInfo, TAOS_CONN_SERVER, code);
    }
  }

  if (locked) {
    QW_UNLOCK(QW_WRITE, &ctx->lock);
  }

  if (ctx && failPendingShardFetches) {
    int32_t pendingCode = qwFailPendingShardFetches(QW_FPARAMS(), ctx, ctx->rspCode);
    if (TSDB_CODE_SUCCESS != pendingCode) {
      QW_TASK_ELOG("failed to reply pending output shard fetches while dropping, code:%s", tstrerror(pendingCode));
    }
  }

  if (ctx) {
    if (qwMsg->connInfo.handle != ctx->ctrlConnInfo.handle) {
      tmsgReleaseHandle(&qwMsg->connInfo, TAOS_CONN_SERVER, 0);
    }

    qwReleaseTaskCtx(mgmt, ctx);
  }

  QW_RET(TSDB_CODE_SUCCESS);
}

enum { QW_LOCAL_MERGE_FENCE_TIMEOUT_MS = 5000 };

static int32_t qwStopFenceExecutor(qTaskInfo_t taskHandle, int64_t deadlineMs) {
  if (NULL == taskHandle) {
    return TSDB_CODE_SUCCESS;
  }
  int32_t code = qAsyncKillTask(taskHandle, TSDB_CODE_TSC_QUERY_CANCELLED);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  int64_t remaining = deadlineMs - taosGetTimestampMs();
  if (remaining < 0) {
    remaining = 0;
  }
  return qWaitTaskIdle(taskHandle, remaining);
}

static int32_t qwFenceLocalMergeAttemptLocked(SQWTaskCtx* ctx) {
  if (NULL == ctx) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (NULL != ctx->nodeLocalMergeHeader) {
    int32_t code = qCancelNodeLocalMergeState(ctx->nodeLocalMergeHeader);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }
  if (NULL != ctx->localMergeHeader) {
    int32_t code = qCancelTaskParaLocalMerge(ctx->localMergeHeader);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }

  int64_t deadlineMs = taosGetTimestampMs() + QW_LOCAL_MERGE_FENCE_TIMEOUT_MS;
  int32_t code = qwStopFenceExecutor(ctx->taskHandle, deadlineMs);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  if (NULL != ctx->pParas) {
    void* pIter = taosHashIterate(ctx->pParas, NULL);
    while (NULL != pIter) {
      SQWParaCtx* pPara = *(SQWParaCtx**)pIter;
      if (NULL != pPara && pPara->taskHandle != ctx->taskHandle) {
        code = qwStopFenceExecutor(pPara->taskHandle, deadlineMs);
        if (TSDB_CODE_SUCCESS != code) {
          return code;
        }
      }
      pIter = taosHashIterate(ctx->pParas, pIter);
    }
  }

  if (NULL != ctx->nodeLocalMergeHeader) {
    qReleaseNodeLocalMergeState(ctx->nodeLocalMergeHeader, false);
    ctx->nodeLocalMergeHeader = NULL;
    ctx->nodeLocalMergeTerminal = true;
  }
  if (NULL != ctx->localMergeHeader) {
    qReleaseTaskParaLocalMerge(ctx->localMergeHeader, true);
    ctx->localMergeHeader = NULL;
  }
  return TSDB_CODE_SUCCESS;
}

int32_t qwProcessNotify(QW_FPARAMS_DEF, SQWMsg *qwMsg) {
  int32_t     code = 0;
  SQWTaskCtx *ctx = NULL;
  bool        locked = false;
  bool        sendExplain = false;

  QW_ERR_JRET(qwAcquireTaskCtx(QW_FPARAMS(), &ctx));

  if (TASK_NOTIFY_PARA_SET_UPDATE == qwMsg->msgType) {
    SQWParaSetUpdate update = {.version = qwMsg->paraSetVersion,
                                .pNewInputShards = qwMsg->pNewInputShards,
                                .pRetireParaIds = qwMsg->pRetireParaIds};
    QW_ERR_JRET(qwApplyParaSetUpdate(QW_FPARAMS(), ctx, &update));
    goto _return;
  }

  QW_LOCK(QW_WRITE, &ctx->lock);

  locked = true;

  qwCloseTaskCorrelation(mgmt, ctx, TSDB_CODE_TSC_QUERY_CANCELLED);

  if (QW_QUERY_RUNNING(ctx)) {
    QW_ERR_JRET(qwKillTaskHandle(mgmt, ctx, TSDB_CODE_TSC_QUERY_CANCELLED));
    QW_ERR_JRET(qwUpdateTaskStatus(QW_FPARAMS(), JOB_TASK_STATUS_SUCC, ctx->dynamicTask));
  }

  switch (qwMsg->msgType) {
    case TASK_NOTIFY_FINISHED:
      if (ctx->explain && !ctx->explainRsped) {
        sendExplain = true;
      }
      break;
    case TASK_NOTIFY_LOCAL_MERGE_FENCE:
      /* A successful notify response confirms that every executor using the
       * old attempt is idle and this task's registry reference is released. */
      QW_ERR_JRET(qwFenceLocalMergeAttemptLocked(ctx));
      QW_UPDATE_RSP_CODE(ctx, TSDB_CODE_TSC_QUERY_CANCELLED);
      break;
    default:
      QW_ELOG("Invalid task notify type %d", qwMsg->msgType);
      QW_ERR_JRET(TSDB_CODE_INVALID_MSG);
      break;
  }

  if (sendExplain) {
    QW_UNLOCK(QW_WRITE, &ctx->lock);
    locked = false;
    /*
     * TASK_NOTIFY_FINISHED says the consumer will not fetch again. Any para that is still
     * running, queued, or never started can no longer contribute to the result, so it must not
     * keep the explain snapshot from freezing: a sparse semi-join stage leaves exactly such
     * paras behind, and waiting for a fetch that will never come hangs EXPLAIN ANALYZE forever.
     * The explain response reports the stats the paras have reached so far.
     */
    if (ctx->explain && NULL != ctx->pExplainParaSet) {
      QW_LOCK(QW_WRITE, &ctx->lock);
      for (int32_t i = 0; i < (int32_t)taosArrayGetSize(ctx->pExplainParaSet); ++i) {
        SQWExplainParaIdentity* pIdentity = taosArrayGet(ctx->pExplainParaSet, i);
        if (NULL != pIdentity && !pIdentity->terminal && !pIdentity->retired) {
          (void)qwMarkExplainParaStateLocked(ctx, pIdentity->paraId, pIdentity->generation, true);
        }
      }
      QW_UNLOCK(QW_WRITE, &ctx->lock);
    }
    int32_t explainCode = qwSendExplainResponse(QW_FPARAMS(), ctx);
    if (TSDB_CODE_ACTION_IN_PROGRESS == explainCode) {
      /*
       * A para set can still be replaced or grown while it is being frozen. The last para's
       * completion path sends the response; failing the task here would only hang the client.
       */
      QW_TASK_DLOG("%s", "explain response deferred until the para set completes");
      explainCode = TSDB_CODE_SUCCESS;
    }
    QW_ERR_JRET(explainCode);
  }

_return:

  if (code) {
    if (ctx) {
      QW_UPDATE_RSP_CODE(ctx, code);
      (void)qwUpdateTaskStatus(QW_FPARAMS(), JOB_TASK_STATUS_FAIL,
                               ctx->dynamicTask);  // task already failed, no more error handling
    }
  }

  if (locked) {
    QW_UNLOCK(QW_WRITE, &ctx->lock);
  }

  if (ctx) {
    qwReleaseTaskCtx(mgmt, ctx);
  }

  QW_RET(code);
}

int32_t qwProcessHb(SQWorker *mgmt, SQWMsg *qwMsg, SSchedulerHbReq *req) {
  int32_t         code = 0;
  SSchedulerHbRsp rsp = {0};
  SQWSchStatus   *sch = NULL;

  if (qwMsg->code) {
    QW_RET(qwProcessHbLinkBroken(mgmt, qwMsg, req));
  }

  QW_ERR_JRET(qwAcquireAddScheduler(mgmt, req->clientId, QW_READ, &sch));
  QW_ERR_JRET(qwRegisterHbBrokenLinkArg(mgmt, req->clientId, &qwMsg->connInfo));

  sch->hbBrokenTs = 0;

  QW_LOCK(QW_WRITE, &sch->hbConnLock);

  if (sch->hbConnInfo.handle) {
    tmsgReleaseHandle(&sch->hbConnInfo, TAOS_CONN_SERVER, 0);
    sch->hbConnInfo.handle = NULL;
  }

  (void)memcpy(&sch->hbConnInfo, &qwMsg->connInfo, sizeof(qwMsg->connInfo));
  (void)memcpy(&sch->hbEpId, &req->epId, sizeof(req->epId));

  QW_UNLOCK(QW_WRITE, &sch->hbConnLock);

  QW_DLOG("hb connection updated, clientId:%" PRIx64 ", nodeId:%d, fqdn:%s, port:%d, handle:%p, ahandle:%p",
          req->clientId, req->epId.nodeId, req->epId.ep.fqdn, req->epId.ep.port, qwMsg->connInfo.handle,
          qwMsg->connInfo.ahandle);

  qwReleaseScheduler(QW_READ, mgmt);

_return:

  (void)memcpy(&rsp.epId, &req->epId, sizeof(req->epId));
  code = qwBuildAndSendHbRsp(&qwMsg->connInfo, &rsp, code);

  if (code) {
    tmsgReleaseHandle(&qwMsg->connInfo, TAOS_CONN_SERVER, 0);
    qwMsg->connInfo.handle = NULL;
  }

  /*QW_DLOG("hb rsp send, handle:%p, code:%x - %s", qwMsg->connInfo.handle, code, tstrerror(code));*/

  QW_RET(TSDB_CODE_SUCCESS);
}

#if defined(BUILD_TEST)
int32_t qwIdleTestCheckInterval(SQWorker *mgmt) {
  int32_t interval = QW_DEFAULT_TIMEOUT_INTERVAL_SECS;
  int32_t savedErrno = terrno;
  char root[PATH_MAX];
  if (taosGetEnv("TD_JOIN_TEST_IDLE_GATE_DIR", root, sizeof(root)) <= 0) {
    terrno = savedErrno;
    return interval;
  }
  void *iter = taosHashIterate(mgmt->ctxHash, NULL);
  while (iter != NULL) {
    uint64_t queryId = 0;
    memcpy(&queryId, taosHashGetKey(iter, NULL), sizeof(queryId));
    char directory[PATH_MAX];
    int32_t len = snprintf(directory, sizeof(directory), "%s/%" PRIu64,
                           root, queryId);
    if (len > 0 && len < (int32_t)sizeof(directory) &&
        taosTestGateArmed(directory, queryId)) {
      interval = 1;
      taosHashCancelIterate(mgmt->ctxHash, iter);
      break;
    }
    iter = taosHashIterate(mgmt->ctxHash, iter);
  }
  terrno = savedErrno;
  return interval;
}
#endif

void qwProcessHbTimerEvent(void *param, void *tmrId) {
  SQWHbParam *hbParam = (SQWHbParam *)param;
  if (hbParam->qwrId != atomic_load_32(&gQwMgmt.qwRef)) {
    return;
  }

  int64_t   refId = hbParam->refId;
  SQWorker *mgmt = qwAcquire(refId);
  if (NULL == mgmt) {
    QW_DLOG("qwAcquire %" PRIx64 "failed, code:0x%x", refId, terrno);
    return;
  }

  SQWSchStatus *sch = NULL;
  SQWHbInfo    *rspList = NULL;
  SArray       *pExpiredSch = NULL;
  int32_t       code = 0;
  int32_t       currTs = taosGetTimestampSec();

  qwDbgDumpMgmtInfo(mgmt);
  qwDbgDumpJobsInfo();

  if (gQWDebug.forceStop) {
    qwStopAllTasks(mgmt);
  }

  int32_t checkInterval = QW_DEFAULT_TIMEOUT_INTERVAL_SECS;
#if defined(BUILD_TEST)
  // Exercise the real age check without waiting for a ten-minute sweep.
  checkInterval = qwIdleTestCheckInterval(mgmt);
#endif
  if (mgmt->lastChkTs > 0 &&
      (currTs - mgmt->lastChkTs) >= checkInterval) {
    qwChkDropTimeoutQuery(mgmt, currTs);
    mgmt->lastChkTs = currTs;
  }

  QW_LOCK(QW_READ, &mgmt->schLock);

  int32_t schNum = taosHashGetSize(mgmt->schHash);
  if (schNum <= 0) {
    QW_UNLOCK(QW_READ, &mgmt->schLock);
    if (taosTmrReset(qwProcessHbTimerEvent, QW_DEFAULT_HEARTBEAT_MSEC, param, mgmt->timer, &mgmt->hbTimer)) {
      qError("reset qworker hb timer error, timer stopped");
    }
    (void)qwRelease(refId);  // ignore error
    return;
  }

  rspList = taosMemoryCalloc(schNum, sizeof(SQWHbInfo));
  pExpiredSch = taosArrayInit(schNum, sizeof(uint64_t));
  if (NULL == rspList || NULL == pExpiredSch) {
    QW_UNLOCK(QW_READ, &mgmt->schLock);
    taosMemoryFree(rspList);
    taosArrayDestroy(pExpiredSch);
    QW_ELOG("calloc %d SQWHbInfo failed, code:%x", schNum, terrno);
    if (taosTmrReset(qwProcessHbTimerEvent, QW_DEFAULT_HEARTBEAT_MSEC, param, mgmt->timer, &mgmt->hbTimer)) {
      qError("reset qworker hb timer error, timer stopped");
    }
    (void)qwRelease(refId);  // ignore error
    return;
  }

  int32_t i = 0;
  int64_t currentMs = taosGetTimestampMs();

  void *pIter = taosHashIterate(mgmt->schHash, NULL);
  while (pIter) {
    SQWSchStatus *sch1 = (SQWSchStatus *)pIter;
    if (NULL == sch1->hbConnInfo.handle) {
      uint64_t *clientId = taosHashGetKey(pIter, NULL);
      QW_TLOG("cancel send hb to client %" PRIx64 " cause of no connection handle", *clientId);

      if (sch1->hbBrokenTs > 0 && ((currentMs - sch1->hbBrokenTs) > QW_SCH_TIMEOUT_MSEC) &&
          taosHashGetSize(sch1->tasksHash) <= 0) {
        if (NULL == taosArrayPush(pExpiredSch, clientId)) {
          QW_ELOG("add clientId 0x%" PRIx64 " to expiredSch failed, code:%x", *clientId, terrno);
          taosHashCancelIterate(mgmt->schHash, pIter);
          break;
        }
      }

      pIter = taosHashIterate(mgmt->schHash, pIter);
      continue;
    }

    code = qwGenerateSchHbRsp(mgmt, (SQWSchStatus *)pIter, &rspList[i]);
    if (code) {
      taosHashCancelIterate(mgmt->schHash, pIter);
      QW_ERR_JRET(code);
    }

    ++i;
    pIter = taosHashIterate(mgmt->schHash, pIter);
  }

_return:

  QW_UNLOCK(QW_READ, &mgmt->schLock);

  for (int32_t j = 0; j < i; ++j) {
    (void)qwBuildAndSendHbRsp(&rspList[j].connInfo, &rspList[j].rsp, code);  // ignore error
    /*QW_DLOG("hb rsp send, handle:%p, code:%x - %s, taskNum:%d", rspList[j].connInfo.handle, code, tstrerror(code),*/
    /*(rspList[j].rsp.taskStatus ? (int32_t)taosArrayGetSize(rspList[j].rsp.taskStatus) : 0));*/
    tFreeSSchedulerHbRsp(&rspList[j].rsp);
  }

  if (taosArrayGetSize(pExpiredSch) > 0) {
    qwClearExpiredSch(mgmt, pExpiredSch);
  }

  taosMemoryFreeClear(rspList);
  taosArrayDestroy(pExpiredSch);

  if (taosTmrReset(qwProcessHbTimerEvent, QW_DEFAULT_HEARTBEAT_MSEC, param, mgmt->timer, &mgmt->hbTimer)) {
    qError("reset qworker hb timer error, timer stopped");
  }

  (void)qwRelease(refId);  // ignore error
}

int32_t qwProcessDelete(QW_FPARAMS_DEF, SQWMsg *qwMsg, SDeleteRes *pRes) {
  int32_t        code = 0;
  SSubplan      *plan = NULL;
  qTaskInfo_t    pTaskInfo = NULL;
  DataSinkHandle sinkHandle = NULL;
  SQWTaskCtx     ctx = {0};

  code = qMsgToSubplan(qwMsg->msg, qwMsg->msgLen, &plan);

  if (TSDB_CODE_SUCCESS != code) {
    if (code != TSDB_CODE_CHARSET_CONVERT_ERROR) {
      code = TSDB_CODE_INVALID_MSG;
    }
    QW_TASK_ELOG("task physical plan to subplan failed, code:%x - %s", code, tstrerror(code));
    QW_ERR_JRET(code);
  }

  code = qCreateExecTask(qwMsg->node, mgmt->nodeId, tId, plan, &pTaskInfo, &sinkHandle, 0, NULL, OPTR_EXEC_MODEL_BATCH, qwMsg->subEndPoints, false);
  
  if (code) {
    QW_TASK_ELOG("qCreateExecTask failed, code:%x - %s", code, tstrerror(code));
    qDestroyTask(pTaskInfo);
    QW_ERR_JRET(code);
  }

  if (NULL == sinkHandle || NULL == pTaskInfo) {
    QW_TASK_ELOG("create task result error, taskHandle:%p, sinkHandle:%p", pTaskInfo, sinkHandle);
    qDestroyTask(pTaskInfo);
    QW_ERR_JRET(TSDB_CODE_APP_ERROR);
  }

  ctx.taskHandle = pTaskInfo;
  ctx.sinkHandle = sinkHandle;

  uint64_t flags = 0;
  (void)dsGetSinkFlags(sinkHandle, &flags);

  ctx.sinkWithMemPool = flags & DS_FLAG_USE_MEMPOOL;

  QW_ERR_JRET(qwExecTask(QW_FPARAMS(), &ctx, NULL, false));

  QW_ERR_JRET(qwGetDeleteResFromSink(QW_FPARAMS(), &ctx, pRes));

_return:

  // A private context for one delete statement: nothing can look it up, so its latch only ever
  // serialises this thread with itself. Taking it anyway keeps the teardown rule uniform.
  QW_LOCK(QW_WRITE, &ctx.blockReturnLock);
  qwFreeTaskCtx(QW_FPARAMS(), &ctx);
  QW_UNLOCK(QW_WRITE, &ctx.blockReturnLock);

  // Propagate the failure: returning success here leaves pRes zeroed, so the caller encodes an empty
  // delete and the statement reports "0 row(s) affected" even though execution actually failed.
  QW_RET(code);
}

/*
 * The exec task that owns the pool a block must go back to.
 *
 * A parallel producer runs one exec task per para, each with its own pool, so the para id in the
 * block's identity picks which one. A task without paras answers with its single handle.
 */
static qTaskInfo_t qwResolveBlockOwnerTask(SQWTaskCtx* ctx, int32_t paraId) {
  if (NULL != ctx->pParas) {
    int32_t      pid = paraId;
    SQWParaCtx** ppPara = taosHashGet(ctx->pParas, &pid, sizeof(pid));
    if (NULL != ppPara && NULL != *ppPara) {
      // Read under blockReturnLock, which the caller holds: that is the latch under which every path
      // clears a task handle, so no extra para lock is needed (and taking one here would only add a
      // second lock order to reason about).
      return (*ppPara)->taskHandle;
    }
  }

  // No para context, or the para is already retired: fall back to the task's own handle, which is
  // the pool a non-parallel producer publishes from.
  return atomic_load_ptr(&ctx->taskHandle);
}

/*
 * Give a block back to the task that produced it, using the identity the payload carried.
 *
 * The identity is resolved against the live task contexts rather than trusted as a pointer, because
 * the producer may be long gone from this thread's point of view -- that is the whole reason the
 * block travels with ids.
 *
 * The context is looked up with an acquire (so the context itself cannot be freed while we read it)
 * and held for read on blockReturnLock across the lookup of the task handle and the pool put. That
 * latch is what makes this sound against the producer being torn down at the same moment: teardown
 * clears the task handles under the write side of the same latch, so a return either completes its
 * put before the teardown can start, or finds no handle at all -- and then the pool is gone and the
 * block is ours to release, which is what "not found" tells the caller.
 */
/*
 * Borrow one recycled block from the producer named by pOrigin. Mirrors the return path: same
 * resolution, same latch, same "not found means allocate fresh" contract.
 */
/*
 * Resolve the worker that owns a task context, held by a reference the caller releases with
 * qwRelease(). The global index answers this in one lookup; walking the worker ref set costs two
 * spin-lock operations per candidate and was a leading contributor to query CPU.
 */
static SQWorker* qwAcquireCtxOwner(const char* id, int32_t len) {
  int64_t registeredRefId = 0;
  if (TSDB_CODE_SUCCESS == qwCtxRegGet(id, len, &registeredRefId)) {
    SQWorker* worker = qwAcquire(registeredRefId);
    if (worker != NULL) {
      if (NULL != taosHashGet(worker->ctxHash, id, len)) {
        return worker;
      }
      (void)qwRelease(registeredRefId);
    }
  }

  int32_t refSetId = atomic_load_32(&gQwMgmt.qwRef);
  if (refSetId < 0) {
    return NULL;
  }
  int64_t   refId = 0;
  SQWorker* worker = taosIterateRef(refSetId, refId);
  while (NULL != worker) {
    if (NULL != taosHashGet(worker->ctxHash, id, len)) {
      return worker;
    }
    refId = worker->refId;
    worker = taosIterateRef(refSetId, refId);
  }
  return NULL;
}

static SSDataBlock* qwGetHandoffBlockByIds(const SLocalBlockOrigin* pOrigin) {
  if (NULL == pOrigin) {
    return NULL;
  }

  char id[sizeof(uint64_t) * 3 + sizeof(int32_t)] = {0};
  QW_SET_QTID(id, pOrigin->qId, pOrigin->cId, pOrigin->tId, pOrigin->eId);

  SQWorker* worker = qwAcquireCtxOwner(id, sizeof(id));
  if (NULL == worker) {
    return NULL;
  }

  SQWTaskCtx* ctx = taosHashAcquire(worker->ctxHash, id, sizeof(id));
  if (NULL == ctx) {
    (void)qwRelease(worker->refId);
    return NULL;
  }
  if (taosRTryLockLatch(&ctx->blockReturnLock) != 0) {
    taosHashRelease(worker->ctxHash, ctx);
    (void)qwRelease(worker->refId);
    return NULL;
  }
  qTaskInfo_t  taskHandle = qwResolveBlockOwnerTask(ctx, pOrigin->paraId);
  SSDataBlock* pBlock = taskHandle != NULL ? qGetHandoffBlock(taskHandle) : NULL;
  taosRUnLockLatch(&ctx->blockReturnLock);
  taosHashRelease(worker->ctxHash, ctx);
  (void)qwRelease(worker->refId);
  return pBlock;
}

static int32_t qwReturnHandoffBlockByIds(const SLocalBlockOrigin* pOrigin, SSDataBlock* pBlock) {
  if (NULL == pOrigin || NULL == pBlock) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }

  char id[sizeof(uint64_t) * 3 + sizeof(int32_t)] = {0};
  QW_SET_QTID(id, pOrigin->qId, pOrigin->cId, pOrigin->tId, pOrigin->eId);

  SQWorker* worker = qwAcquireCtxOwner(id, sizeof(id));
  if (NULL == worker) {
    qDebug("no qworker holds the block's producer, qId:0x%" PRIx64 ", paraId:%d", pOrigin->qId, pOrigin->paraId);
    return TSDB_CODE_QRY_TASK_NOT_EXIST;
  }

  SQWTaskCtx* ctx = taosHashAcquire(worker->ctxHash, id, sizeof(id));
  if (NULL == ctx) {
    (void)qwRelease(worker->refId);
    qDebug("block producer is not in this process, qId:0x%" PRIx64 ", paraId:%d", pOrigin->qId, pOrigin->paraId);
    return TSDB_CODE_QRY_TASK_NOT_EXIST;
  }
  // Try, never wait. A write holder is either another thread tearing this task down, or this very
  // thread doing it -- the sink a task owns gives its still-queued blocks back while the task
  // itself is being destroyed, and that return must not deadlock on the latch its own teardown
  // holds. In both cases the pool is going away, so "not found" (the caller releases the block)
  // is the right answer rather than a wait.
  if (taosRTryLockLatch(&ctx->blockReturnLock) != 0) {
    taosHashRelease(worker->ctxHash, ctx);
    (void)qwRelease(worker->refId);
    qDebug("block producer is being torn down, qId:0x%" PRIx64 ", paraId:%d", pOrigin->qId, pOrigin->paraId);
    return TSDB_CODE_QRY_TASK_NOT_EXIST;
  }

  qTaskInfo_t taskHandle = qwResolveBlockOwnerTask(ctx, pOrigin->paraId);
  if (taskHandle != NULL) {
    qReturnHandoffBlock(taskHandle, pBlock);
  }
  taosRUnLockLatch(&ctx->blockReturnLock);
  taosHashRelease(worker->ctxHash, ctx);
  (void)qwRelease(worker->refId);
  if (taskHandle == NULL) {
    qDebug("block producer is already finished, qId:0x%" PRIx64 ", paraId:%d", pOrigin->qId, pOrigin->paraId);
    return TSDB_CODE_QRY_TASK_NOT_EXIST;
  }
  return TSDB_CODE_SUCCESS;
}

int32_t qWorkerInit(int8_t nodeType, int32_t nodeId, void **qWorkerMgmt, const SMsgCb *pMsgCb) {
  int32_t code = TSDB_CODE_SUCCESS;
  if (NULL == qWorkerMgmt || (pMsgCb && pMsgCb->mgmt == NULL)) {
    qError("invalid param to init qworker");
    QW_RET(TSDB_CODE_QRY_INVALID_INPUT);
  }

  int32_t qwNum = atomic_add_fetch_32(&gQwMgmt.qwNum, 1);
  if (1 == qwNum) {
    TAOS_MEMSET(gQwMgmt.param, 0, sizeof(gQwMgmt.param));
  }

  code = qwOpenRef();
  if (code) {
    (void)atomic_sub_fetch_32(&gQwMgmt.qwNum, 1);
    QW_RET(code);
  }

  // A block that has left its producer task names that task by ids only, so the executor cannot give
  // it back on its own: the table that maps those ids to a live task lives here. Installing the
  // lookup once is what turns "who owns this block" into an answer instead of a guess.
  qSetBlockOriginReturnFn(qwReturnHandoffBlockByIds);
  qSetBlockOriginGetFn(qwGetHandoffBlockByIds);
  qSetGrowParaShardsFn(qwGrowDynamicParas);

  SQWorker *mgmt = taosMemoryCalloc(1, sizeof(SQWorker));
  if (NULL == mgmt) {
    qError("calloc %d failed", (int32_t)sizeof(SQWorker));
    (void)atomic_sub_fetch_32(&gQwMgmt.qwNum, 1);
    QW_RET(terrno);
  }

  code = taosThreadMutexInit(&mgmt->paraAdmissionLock, NULL);
  if (TSDB_CODE_SUCCESS != code) {
    taosMemoryFree(mgmt);
    (void)atomic_sub_fetch_32(&gQwMgmt.qwNum, 1);
    QW_RET(code);
  }

  code = taosThreadMutexInit(&mgmt->fileSetExtentLock, NULL);
  if (TSDB_CODE_SUCCESS != code) {
    (void)taosThreadMutexDestroy(&mgmt->paraAdmissionLock);
    taosMemoryFree(mgmt);
    (void)atomic_sub_fetch_32(&gQwMgmt.qwNum, 1);
    QW_RET(code);
  }
  mgmt->fileSetExtentCache = taosHashInit(64, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), false,
                                          HASH_ENTRY_LOCK);
  if (NULL == mgmt->fileSetExtentCache) {
    qError("init file-set extent cache failed");
    (void)taosThreadMutexDestroy(&mgmt->fileSetExtentLock);
    (void)taosThreadMutexDestroy(&mgmt->paraAdmissionLock);
    taosMemoryFree(mgmt);
    (void)atomic_sub_fetch_32(&gQwMgmt.qwNum, 1);
    QW_RET(terrno);
  }

  mgmt->cfg.maxSchedulerNum = QW_DEFAULT_SCHEDULER_NUMBER;
  mgmt->cfg.maxTaskNum = QW_DEFAULT_TASK_NUMBER;
  mgmt->cfg.maxSchTaskNum = QW_DEFAULT_SCH_TASK_NUMBER;
  mgmt->cqStartupId = qwNewCqStartupId();

  mgmt->schHash = taosHashInit(mgmt->cfg.maxSchedulerNum, taosGetDefaultHashFunction(TSDB_DATA_TYPE_UBIGINT), false,
                               HASH_ENTRY_LOCK);
  if (NULL == mgmt->schHash) {
    qError("init %d scheduler hash failed", mgmt->cfg.maxSchedulerNum);
    QW_ERR_JRET(terrno);
  }

  mgmt->ctxHash =
      taosHashInit(mgmt->cfg.maxTaskNum, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_ENTRY_LOCK);
  if (NULL == mgmt->ctxHash) {
    qError("init %d task ctx hash failed", mgmt->cfg.maxTaskNum);
    QW_ERR_JRET(terrno);
  }

  mgmt->timer = taosTmrInit(0, 0, 0, "qworker");
  if (NULL == mgmt->timer) {
    qError("init timer failed, error:%s", tstrerror(terrno));
    QW_ERR_JRET(terrno);
  }

  mgmt->nodeType = nodeType;
  mgmt->nodeId = nodeId;
  if (pMsgCb) {
    mgmt->msgCb = *pMsgCb;
  } else {
    TAOS_MEMSET(&mgmt->msgCb, 0, sizeof(mgmt->msgCb));
  }

  mgmt->refId = taosAddRef(gQwMgmt.qwRef, mgmt);
  if (mgmt->refId < 0) {
    qError("taosAddRef qw failed, error:%s", tstrerror(terrno));
    QW_ERR_JRET(terrno);
  }

  SQWHbParam *param = NULL;
  qwSetHbParam(mgmt->refId, &param);

  mgmt->hbTimer = taosTmrStart(qwProcessHbTimerEvent, QW_DEFAULT_HEARTBEAT_MSEC, (void *)param, mgmt->timer);
  if (NULL == mgmt->hbTimer) {
    qError("start hb timer failed");
    QW_ERR_JRET(terrno);
  }

  QW_ERR_JRET(qExecutorInit());

  mgmt->lastChkTs = taosGetTimestampSec();
  
  *qWorkerMgmt = mgmt;

  qDebug("qworker initialized, type:%d, id:%d, handle:%p", mgmt->nodeType, mgmt->nodeId, mgmt);

  return TSDB_CODE_SUCCESS;

_return:

  if (mgmt->refId > 0) {
    (void)qwRelease(mgmt->refId);  // ignore error
  } else {
    taosHashCleanup(mgmt->schHash);
    taosHashCleanup(mgmt->ctxHash);
    taosHashCleanup(mgmt->paraQueryLeases);
    taosHashCleanup(mgmt->fileSetExtentCache);
    (void)taosThreadMutexDestroy(&mgmt->fileSetExtentLock);
    (void)taosThreadMutexDestroy(&mgmt->paraAdmissionLock);
    taosTmrCleanUp(mgmt->timer);
    taosMemoryFreeClear(mgmt);

    (void)atomic_sub_fetch_32(&gQwMgmt.qwNum, 1);
  }

  QW_RET(code);
}

void qWorkerStopAllTasks(void *qWorkerMgmt) {
  SQWorker *mgmt = (SQWorker *)qWorkerMgmt;

  QW_DLOG("start to stop all tasks, taskNum:%d", taosHashGetSize(mgmt->ctxHash));

  atomic_store_8(&mgmt->nodeStopped, 1);

  qwStopAllTasks(mgmt);
}

void qWorkerDestroy(void **qWorkerMgmt) {
  if (NULL == qWorkerMgmt || NULL == *qWorkerMgmt) {
    return;
  }

  int32_t   destroyed = 0;
  SQWorker *mgmt = *qWorkerMgmt;
  mgmt->destroyed = &destroyed;

  if (taosRemoveRef(gQwMgmt.qwRef, mgmt->refId)) {
    qError("remove qw from ref list failed, refId:%" PRIx64, mgmt->refId);
    return;
  }

  qInfo("wait for destroyed");
  while (0 == destroyed) {
    taosMsleep(2);
  }

  *qWorkerMgmt = NULL;
}

int32_t qWorkerGetStat(SReadHandle *handle, void *qWorkerMgmt, SQWorkerStat *pStat) {
  if (NULL == handle || NULL == qWorkerMgmt || NULL == pStat) {
    QW_RET(TSDB_CODE_QRY_INVALID_INPUT);
  }

  SQWorker     *mgmt = (SQWorker *)qWorkerMgmt;
  SDataSinkStat sinkStat = {0};

  QW_ERR_RET(dsDataSinkGetCacheSize(&sinkStat));
  pStat->cacheDataSize = sinkStat.cachedSize;

  pStat->queryProcessed = QW_STAT_GET(mgmt->stat.msgStat.queryProcessed);
  pStat->cqueryProcessed = QW_STAT_GET(mgmt->stat.msgStat.cqueryProcessed);
  pStat->fetchProcessed = QW_STAT_GET(mgmt->stat.msgStat.fetchProcessed);
  pStat->dropProcessed = QW_STAT_GET(mgmt->stat.msgStat.dropProcessed);
  pStat->notifyProcessed = QW_STAT_GET(mgmt->stat.msgStat.notifyProcessed);
  pStat->hbProcessed = QW_STAT_GET(mgmt->stat.msgStat.hbProcessed);
  pStat->deleteProcessed = QW_STAT_GET(mgmt->stat.msgStat.deleteProcessed);
  pStat->paraFirstOutputReady = QW_STAT_GET(mgmt->stat.msgStat.paraFirstOutputReady);
  pStat->paraCqueryWakeups = QW_STAT_GET(mgmt->stat.msgStat.paraCqueryWakeups);
  pStat->paraSinkBackpressure = QW_STAT_GET(mgmt->stat.msgStat.paraSinkBackpressure);

  pStat->numOfQueryInQueue = handle->pMsgCb->qsizeFp(handle->pMsgCb->mgmt, mgmt->nodeId, QUERY_QUEUE);
  pStat->numOfFetchInQueue = handle->pMsgCb->qsizeFp(handle->pMsgCb->mgmt, mgmt->nodeId, FETCH_QUEUE);
  pStat->timeInQueryQueue = qwGetTimeInQueue((SQWorker *)qWorkerMgmt, QUERY_QUEUE);
  pStat->timeInFetchQueue = qwGetTimeInQueue((SQWorker *)qWorkerMgmt, FETCH_QUEUE);

  return TSDB_CODE_SUCCESS;
}

int32_t qWorkerProcessLocalQuery(void *pMgmt, uint64_t sId, uint64_t qId, uint64_t cId, uint64_t tId, int64_t rId,
                                 int32_t eId, SQWMsg *qwMsg, SArray *explainRes) {
  SQWorker      *mgmt = (SQWorker *)pMgmt;
  int32_t        code = 0;
  SQWTaskCtx    *ctx = NULL;
  SSubplan      *plan = (SSubplan *)qwMsg->msg;
  SQWPhaseInput  input = {0};
  qTaskInfo_t    pTaskInfo = NULL;
  DataSinkHandle sinkHandle = NULL;
  SReadHandle    rHandle = {0};

  if (qwMsg->cqMode != CQ_QUERY_MODE_NONE) {
    SSubQueryMsg cqQuery = {
        .cqMode = qwMsg->cqMode,
        .cqVersion = qwMsg->cqVersion,
        .cqStartupId = qwMsg->cqStartupId,
        .cqOriginalMsgType = qwMsg->cqOriginalMsgType,
    };
    QW_ERR_JRET(qWorkerValidateCqQuery(mgmt, &cqQuery));
  }

  QW_ERR_JRET(qwAddTaskCtx(QW_FPARAMS()));
  QW_ERR_JRET(qwAddTaskStatus(QW_FPARAMS(), JOB_TASK_STATUS_INIT));

  QW_ERR_JRET(qwHandlePrePhaseEvents(QW_FPARAMS(), QW_PHASE_PRE_QUERY, &input, NULL));
  QW_ERR_JRET(qwAcquireTaskCtx(QW_FPARAMS(), &ctx));

  ctx->taskType = qwMsg->msgInfo.taskType;
  ctx->explain = qwMsg->msgInfo.explain;
  ctx->needFetch = qwMsg->msgInfo.needFetch;
  ctx->queryMsgType = qwMsg->msgType;
  ctx->cqMode = qwMsg->cqMode;
  ctx->cqVersion = qwMsg->cqVersion;
  ctx->cqStartupId = qwMsg->cqStartupId;
  ctx->localExec = true;
  ctx->subQType = qwMsg->subQType;
  ctx->explainRes = explainRes;
  if (NULL != plan) {
    ctx->paraDesc = plan->para;
  }
  if (ctx->paraDesc.enabled) {
    QW_ERR_JRET(qwInitLocalFetchReady(ctx));
  }

  const SPhysiNode* pLocalMergeNode = NULL;
  if (NULL != plan && NULL != plan->pNode && NULL == qwFindNodeLocalMerge(plan->pNode, &pLocalMergeNode)) {
    QW_ERR_JRET(TSDB_CODE_QRY_INVALID_INPUT);
  }
  if (NULL != pLocalMergeNode) {
    QW_ERR_JRET(qwSetupNodeLocalMerge(QW_FPARAMS(), ctx, plan, pLocalMergeNode));
  }

  rHandle.pMsgCb = taosMemoryCalloc(1, sizeof(SMsgCb));
  rHandle.pWorkerCb = qwMsg->pWorkerCb;
  if (NULL == rHandle.pMsgCb) {
    QW_ERR_JRET(terrno);
  }

  rHandle.pMsgCb->clientRpc = qwMsg->connInfo.handle;
  rHandle.localExec = true;

  code = qCreateExecTask(&rHandle, mgmt->nodeId, tId, plan, &pTaskInfo, &sinkHandle, 0, NULL, OPTR_EXEC_MODEL_BATCH, qwMsg->subEndPoints, ctx->explain);
  if (code) {
    QW_TASK_ELOG("qCreateExecTask failed, code:%x - %s", code, tstrerror(code));
    QW_ERR_JRET(code);
  }

  if (NULL == sinkHandle || NULL == pTaskInfo) {
    QW_TASK_ELOG("create task result error, taskHandle:%p, sinkHandle:%p", pTaskInfo, sinkHandle);
    QW_ERR_JRET(TSDB_CODE_APP_ERROR);
  }

  uint64_t flags = 0;
  (void)dsGetSinkFlags(sinkHandle, &flags);

  ctx->level = plan->level;
  ctx->delayFreeTask = plan->delayFreeTask;
  ctx->sinkWithMemPool = flags & DS_FLAG_USE_MEMPOOL;
  ctx->sinkCopiesInput = (flags & DS_FLAG_COPY_INPUT) != 0;
  // The plan's decision, so qworker knows to keep handed-over blocks out of the mempool
  // session and to expect a bare block payload in the fetch response.
  // A subquery's response may be retained by the parent, and a handed-over block cannot be copied
  // into that cache, so subquery plans keep the ordinary copy path.
  bool planMergeHandoff = !QW_IS_SUBQ(ctx) && qwApplyMergeHandoff(plan);
  ctx->blockTransfer = plan->localBlockExchange || planMergeHandoff ||
                       (plan->pNode != NULL && plan->pNode->blockHandoff == BLOCK_HANDOFF_TRANSFER);
  // The plan routes its rows through a local dispatcher: a supported subquery type can be reduced
  // here before the rows are fetched. blockTransfer also covers the merge handoff, which is a
  // different decision and must not turn the reducer on.
  ctx->localBlockSink = plan->localBlockExchange;
  atomic_store_ptr(&ctx->taskHandle, pTaskInfo);
  atomic_store_ptr(&ctx->sinkHandle, sinkHandle);

  if (ctx->paraDesc.enabled) {
    QW_ERR_JRET(qwInitCompatParaCtx(QW_FPARAMS(), ctx, pTaskInfo, true));
    QW_ERR_JRET(qwRegisterCompatProducer(QW_FPARAMS(), ctx));
  }

  QW_ERR_JRET(qwExecTask(QW_FPARAMS(), ctx, NULL, false));

_return:

  taosMemoryFree(rHandle.pMsgCb);

  input.code = code;
  input.msgType = qwMsg->msgType;
  code = qwHandlePostPhaseEvents(QW_FPARAMS(), QW_PHASE_POST_QUERY, &input, NULL);

  if (ctx) {
    QW_UPDATE_RSP_CODE(ctx, code);
    qwReleaseTaskCtx(mgmt, ctx);
  }

  QW_RET(code);
}

// A merge task may execute on a different qworker than its local vnode source.
// Locate the source context in this process before reusing the normal local fetch path.
static int32_t qwFindLocalFetchWorker(QW_FPARAMS_DEF, SQWorker **pWorker, bool *pRefHeld) {
  char id[sizeof(qId) + sizeof(cId) + sizeof(tId) + sizeof(eId)] = {0};
  QW_SET_QTID(id, qId, cId, tId, eId);

  if (NULL == pWorker || NULL == pRefHeld) {
    QW_ERR_RET(TSDB_CODE_QRY_INVALID_INPUT);
  }

  *pWorker = mgmt;
  *pRefHeld = false;
  if (NULL != taosHashGet(mgmt->ctxHash, id, sizeof(id))) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t refSetId = atomic_load_32(&gQwMgmt.qwRef);
  if (refSetId < 0) {
    return QW_CTX_NOT_EXISTS_ERR_CODE(mgmt);
  }

  int64_t registeredRefId = 0;
  if (TSDB_CODE_SUCCESS == qwCtxRegGet(id, sizeof(id), &registeredRefId)) {
    SQWorker* owner = qwAcquire(registeredRefId);
    if (owner != NULL) {
      if (owner != mgmt && NULL != taosHashGet(owner->ctxHash, id, sizeof(id))) {
        *pWorker = owner;
        *pRefHeld = true;
        QW_TASK_DLOG("local block fetch routed to qworker:%p, nodeType:%d, nodeId:%d", owner, owner->nodeType,
                     owner->nodeId);
        return TSDB_CODE_SUCCESS;
      }
      (void)qwRelease(registeredRefId);
    }
  }

  int64_t   refId = 0;
  SQWorker *candidate = taosIterateRef(refSetId, refId);
  while (NULL != candidate) {
    refId = candidate->refId;
    if (candidate != mgmt && NULL != taosHashGet(candidate->ctxHash, id, sizeof(id))) {
      *pWorker = candidate;
      *pRefHeld = true;
      QW_TASK_DLOG("local block fetch routed to qworker:%p, nodeType:%d, nodeId:%d", candidate,
                   candidate->nodeType, candidate->nodeId);
      return TSDB_CODE_SUCCESS;
    }

    candidate = taosIterateRef(refSetId, refId);
  }

  QW_TASK_ELOG("%s", "local block fetch source was not found in this taosd process");
  return QW_CTX_NOT_EXISTS_ERR_CODE(mgmt);
}

static int32_t qwProcessLocalFetch(void *pMgmt, uint64_t sId, uint64_t qId, uint64_t cId, uint64_t tId,
                                   int64_t rId, int32_t eId, const SResFetchReq *cqReq, int32_t outputShardId,
                                   uint64_t outputShardVersion, uint64_t exchangeId, void **pRsp,
                                   SArray *explainRes) {  SQWorker   *mgmt = (SQWorker *)pMgmt;
  int32_t     code = 0;
  int32_t     dataLen = 0;
  int32_t     rawLen = 0;
  SQWTaskCtx *ctx = NULL;
  void       *rsp = NULL;
  bool        queryStop = false;
  bool        waitForPara = false;
  bool        workerRefHeld = false;
  bool        prePhaseCalled = false;
  bool        cqFetchStarted = false;
  uint64_t    cqFetchSeq = 0;

  SQWPhaseInput input = {0};

  QW_ERR_JRET(qwFindLocalFetchWorker(QW_FPARAMS(), &mgmt, &workerRefHeld));
  if (cqReq != NULL) {
    QW_ERR_JRET(qwAcquireTaskCtx(QW_FPARAMS(), &ctx));
    cqFetchSeq = cqReq->cqFetchSeq;
    QW_ERR_JRET(qWorkerValidateCqFetch(mgmt, cqReq));
    EQWCqFetchAction action = QW_CQ_FETCH_EXECUTE;
    int32_t          replayLen = 0;
    SRpcHandleInfo   localConn = {0};
    QW_ERR_JRET(qwCqFetchBegin(ctx, cqReq, &localConn, &action, &rsp, &replayLen));
    if (action == QW_CQ_FETCH_REPLAY) {
      dataLen = replayLen;
      goto _return;
    }
    if (action == QW_CQ_FETCH_PENDING) {
      code = TSDB_CODE_TMQ_CQ_STALE_STATE;
      goto _return;
    }
    cqFetchStarted = true;
  }

  {
    prePhaseCalled = true;
    int32_t phaseCode = qwHandlePrePhaseEvents(QW_FPARAMS(), QW_PHASE_PRE_FETCH, &input, NULL);
    if (TSDB_CODE_QW_MSG_ERROR == phaseCode) {
      if (cqReq != NULL) {
        QW_ERR_JRET(phaseCode);
      }
      /* The query has already ended; a pipelined/prefetch fetch can still arrive. Answer it with
       * an end marker like the RPC fetch path does instead of failing the local job. */
      SRetrieveTableRsp* pEnd = (SRetrieveTableRsp*)taosMemoryCalloc(1, sizeof(SRetrieveTableRsp));
      if (NULL != pEnd) {
        pEnd->completed = 1;
      } else {
        code = terrno;
      }
      *pRsp = pEnd;
      if (workerRefHeld) {
        (void)qwRelease(mgmt->refId);
      }
      QW_RET(code);
    }
    QW_ERR_JRET(phaseCode);
  }

  if (cqReq == NULL) {
    QW_ERR_JRET(qwAcquireTaskCtx(QW_FPARAMS(), &ctx));
  }
  if (cqReq == NULL && ctx->cqMode == CQ_QUERY_MODE_DISPATCH) {
    QW_TASK_ELOG("%s", "CQ local fetch is unsupported; use the dedicated CQ_FETCH path");
    QW_ERR_JRET(TSDB_CODE_TMQ_CQ_NOT_SUPPORTED);
  }
  bool shardFetch = false;
  QW_ERR_JRET(qwValidateOutputShardFetch(QW_FPARAMS(), ctx, &outputShardId, &exchangeId, &outputShardVersion,
                                         &shardFetch));
  ctx->fetchMsgType = TDMT_SCH_MERGE_FETCH;
  ctx->explainRes = explainRes;

  if (ctx->blockTransfer) {
    // A transferring producer answers with a block pointer inside the response, and only a consumer
    // whose plan says TRANSFER knows to read it that way. This entry point serves consumers that do
    // not, so it refuses instead of handing out bytes nobody can interpret.
    QW_TASK_ELOG("block-transfer producer must be fetched through the normal remote fetch, task:%p",
                 ctx->taskHandle);
    QW_ERR_JRET(TSDB_CODE_QRY_INVALID_INPUT);
  }

  SOutputData sOutput = {0};

  while (true) {
    QW_LOCK(QW_READ, &ctx->lock);
    int32_t rspCode = ctx->rspCode;
    QW_UNLOCK(QW_READ, &ctx->lock);
    QW_ERR_JRET(rspCode);

    QW_ERR_JRET(qwGetQueryResFromSink(QW_FPARAMS(), ctx, outputShardId, exchangeId, !shardFetch, 0,
                                      ctx->localExec, &dataLen, &rawLen, &rsp, &sOutput));

    if (NULL == rsp) {
      if (waitForPara) {
        if (NULL == ctx->pLocalFetchReady || NULL == ctx->taskHandle) {
          QW_TASK_ELOG("local parallel fetch wait state is invalid, semaphore:%p, taskHandle:%p",
                       ctx->pLocalFetchReady, ctx->taskHandle);
          QW_ERR_JRET(TSDB_CODE_QRY_TASK_STATUS_ERROR);
        }
        QW_ERR_JRET(qSemWait(ctx->taskHandle, ctx->pLocalFetchReady));
        qwSetLocalFetchWaiting(ctx, false);
        waitForPara = false;
        continue;
      }

      queryStop = false;
      QW_ERR_JRET(qwExecTask(QW_FPARAMS(), ctx, &queryStop, false));
      waitForPara = queryStop;
      if (waitForPara) {
        qwSetLocalFetchWaiting(ctx, true);
      }
      continue;
    } else {
      qwSetLocalFetchWaiting(ctx, false);
      bool qComplete = (DS_BUF_EMPTY == sOutput.bufStatus && sOutput.queryEnd);

      qwBuildFetchRsp(rsp, &sOutput, dataLen, rawLen, qComplete);
      if (qComplete) {
        if (!shardFetch) {
          atomic_store_8((int8_t *)&ctx->queryEnd, true);
        }
      }

      if (cqFetchStarted) {
        void         *sendRsp = NULL;
        int32_t       sendLen = 0;
        SRpcHandleInfo localConn = {0};
        code = qwCqFetchComplete(ctx, cqFetchSeq, rsp, dataLen, qComplete, &sendRsp, &sendLen, &localConn);
        rsp = NULL;
        dataLen = 0;
        if (code == TSDB_CODE_SUCCESS) {
          rsp = sendRsp;
          dataLen = sendLen;
        }
      }

      break;
    }
  }

_return:

  if (code != TSDB_CODE_SUCCESS && cqFetchStarted) {
    SRpcHandleInfo localConn = {0};
    (void)qwCqFetchAbort(ctx, cqFetchSeq, &localConn);
  }
  qwSetLocalFetchWaiting(ctx, false);  *pRsp = rsp;

  if (prePhaseCalled) {
    input.code = code;
    code = qwHandlePostPhaseEvents(QW_FPARAMS(), QW_PHASE_POST_FETCH, &input, NULL);
  }

  if (workerRefHeld) {
    (void)qwRelease(mgmt->refId);
  }
  if (ctx) {
    qwReleaseTaskCtx(mgmt, ctx);
  }

  QW_RET(code);
}

/*
 * Answer every parked in-process fetch that has a block waiting, one block per request.
 *
 * Runs on whichever thread produced the block, right after the put, so a waiting consumer hears
 * about the block immediately instead of at the end of the producer's execution round. A request
 * whose shard holds nothing goes back to the queue; the round-end walk in qwProcessCQuery answers
 * it later if the shard ends without another put.
 */
static int32_t qwServeLocalShardFetches(QW_FPARAMS_DEF, SQWTaskCtx *ctx) {
  if (ctx == NULL || ctx->sinkHandle == NULL) {
    return TSDB_CODE_SUCCESS;
  }

  /*
   * Answer at most the shards that actually hold a block. A producer put calls this path once per
   * input block, and claiming the requests of empty shards -- then putting them back -- took the
   * task lock twice per parked consumer per block, which on a many-shard exchange turns the
   * wake-up path into the query's bottleneck. dsShardHasQueuedData() is a lock-free probe (the
   * sink's queued-bytes counter), so the common "nothing new for this shard" costs one read.
   *
   * The list is walked live rather than copied: entries are only added and removed under the
   * write lock, which the read lock here excludes, and a producer put should not allocate.
   */
  int32_t code = TSDB_CODE_SUCCESS;
  while (atomic_load_32(&ctx->pendingShardFetchCount) > 0) {
    if (ctx->sinkHandle != NULL && !dsSinkHasQueuedData(ctx->sinkHandle)) {
      /* Nothing queued anywhere: every parked request would be claimed and put back for
       * nothing. A later put that queues a block re-enters this path. */
      break;
    }
    SQWPendingShardFetch candidate = {0};
    bool                  found = false;
    QW_LOCK(QW_READ, &ctx->lock);
    if (ctx->pPendingShardFetches != NULL) {
      int32_t count = taosArrayGetSize(ctx->pPendingShardFetches);
      for (int32_t i = 0; i < count; ++i) {
        SQWPendingShardFetch *entry = taosArrayGet(ctx->pPendingShardFetches, i);
        if (entry != NULL && entry->localDeliver != NULL &&
            dsShardHasQueuedData(ctx->sinkHandle, entry->outputShardId)) {
          candidate = *entry;
          found = true;
          break;
        }
      }
    }
    QW_UNLOCK(QW_READ, &ctx->lock);
    if (!found) {
      break;
    }

    /* Claim first: several producer threads put at once, and only one may answer a request. */
    SQWPendingShardFetch claimed = {0};
    int32_t removeCode = qwRemovePendingShardFetch(ctx, candidate.outputShardId, candidate.exchangeId,
                                                   candidate.outputShardVersion, &claimed);
    if (TSDB_CODE_SUCCESS != removeCode) {
      /* Another handler answered this request first; look for the next shard that has data. */
      continue;
    }

    void        *rsp = NULL;
    int32_t      dataLen = 0;
    int32_t      rawLen = 0;
    SOutputData  output = {0};
    int32_t      fetchCode = qwGetQueryResFromSink(QW_FPARAMS(), ctx, claimed.outputShardId, claimed.exchangeId,
                                                   false, 0, true, &dataLen, &rawLen, &rsp, &output);
    if (TSDB_CODE_SUCCESS != fetchCode) {
      if (rsp != NULL) {
        qwReleaseFetchRspPayload(ctx, rsp);
        taosMemoryFree(rsp);
      }
      claimed.localDeliver(claimed.localDeliverParam, NULL, 0, fetchCode);
      if (claimed.localFreeParam != NULL) {
        claimed.localFreeParam(claimed.localDeliverParam);
      }
      code = fetchCode;
      break;
    }

    if (rsp == NULL) {
      /* The probe saw a block the read did not: the request goes back and a later put tries
       * again. Stop here -- re-probing the same shard would only repeat that race. */
      bool duplicate = false;
      (void)qwRegisterPendingShardFetch(ctx, &claimed, &duplicate);
      break;
    }

    bool complete = output.bufStatus == DS_BUF_EMPTY && output.queryEnd;
    qwBuildFetchRsp(rsp, &output, dataLen, rawLen, complete);
    claimed.localDeliver(claimed.localDeliverParam, rsp, (int32_t)sizeof(SRetrieveTableRsp) + dataLen,
                         TSDB_CODE_SUCCESS);
    if (claimed.localFreeParam != NULL) {
      claimed.localFreeParam(claimed.localDeliverParam);
    }
  }

  return code;
}

/*
 * One batch read from a local-block sink.
 *
 * The sink hands out pointer records of one fixed shape, so each record is sized by one length
 * query before its read, exactly like the generic fetch path. The length probe also moves the
 * queued block into its handoff slot (and records the owning fetch) in that call, so a direct
 * read would see an empty slot and report the shard ended while the block is still queued.
 * Several queued records leave in one response instead of one response per tiny block; the row
 * budget matches the generic fetch path, so large blocks still leave one at a time.
 */
static void qwReturnLocalBlockResponse(void* rspBuf, int32_t nBlocks) {
  if (rspBuf == NULL || nBlocks <= 0) return;
  SRetrieveTableRsp* pRsp = (SRetrieveTableRsp*)rspBuf;
  const char* p = pRsp->data;
  for (int32_t i = 0; i < nBlocks; ++i) {
    SLocalFetchBlock local = {0};
    memcpy(&local, p + PAYLOAD_PREFIX_LEN, sizeof(local));
    qwReturnHandoffBlockByIds(&local.origin, local.pBlock);
    p += PAYLOAD_PREFIX_LEN + sizeof(SLocalFetchBlock);
  }
}

static int32_t qwReadLocalBlock(SQWTaskCtx *ctx, int32_t outputShardId, uint64_t exchangeId, void **ppRsp,
                                SOutputData *pOutput, bool *pHasBlock) {
  const int32_t unitLen = PAYLOAD_PREFIX_LEN + (int32_t)sizeof(SLocalFetchBlock);
  const int32_t maxBlocks = 64;
  *ppRsp = NULL;
  *pHasBlock = false;
  memset(pOutput, 0, sizeof(*pOutput));

  if (NULL == ctx->sinkHandle) {
    /*
     * Same distinction as qwGetQueryResFromSink(): no sink yet means the producer has not
     * started executing, not that its shard ended. Only the task-level end flag, set before
     * the sink is released, makes this a real end; otherwise the consumer must park and wait
     * for the coming execution instead of closing the shard.
     */
    pOutput->queryEnd = atomic_load_8((int8_t *)&ctx->queryEnd) != 0;
    pOutput->bufStatus = DS_BUF_EMPTY;
    return TSDB_CODE_SUCCESS;
  }

  SRetrieveTableRsp *rsp = taosMemoryCalloc(1, sizeof(SRetrieveTableRsp) + (size_t)maxBlocks * unitLen);
  if (NULL == rsp) {
    return terrno;
  }

  int32_t       nBlocks = 0;
  int64_t       totalRows = 0;
  int32_t       precision = 0;
  int32_t       numOfCols = 0;
  int64_t       useconds = 0;
  bool          queryEnd = false;
  bool          complete = false;
  uint8_t       bufStatus = DS_BUF_EMPTY;
  char*         pUnit = rsp->data;
  while (nBlocks < maxBlocks && totalRows < QW_MIN_RES_ROWS) {
    int64_t len = 0;
    int64_t rawLen = 0;
    bool    rangeEnd = false;
    QW_SINK_ENABLE_MEMPOOL(ctx);
    int32_t code = exchangeId != 0
                       ? dsGetOutputShardLengthForConsumer(ctx->sinkHandle, outputShardId, exchangeId, &len, &rawLen,
                                                           &rangeEnd)
                       : dsGetOutputShardLength(ctx->sinkHandle, outputShardId, &len, &rawLen, &rangeEnd);
    QW_SINK_DISABLE_MEMPOOL(ctx);
    if (TSDB_CODE_SUCCESS != code) {
      qwReturnLocalBlockResponse(rsp, nBlocks);
      taosMemoryFree(rsp);
      return code;
    }
    if (len < 0) {
      qError("invalid length from dsGetDataLength, length:%" PRId64, len);
      qwReturnLocalBlockResponse(rsp, nBlocks);
      taosMemoryFree(rsp);
      return TSDB_CODE_QRY_INVALID_INPUT;
    }
    if (len == 0) {
      if (rangeEnd) {
        SOutputData output = {0};
        QW_SINK_ENABLE_MEMPOOL(ctx);
        code = exchangeId != 0
                   ? dsGetOutputShardForConsumer(ctx->sinkHandle, outputShardId, exchangeId, &output)
                   : dsGetOutputShard(ctx->sinkHandle, outputShardId, &output);
        QW_SINK_DISABLE_MEMPOOL(ctx);
        if (TSDB_CODE_SUCCESS != code) {
          qwReturnLocalBlockResponse(rsp, nBlocks);
          taosMemoryFree(rsp);
          return code;
        }
        if (0 == nBlocks) {
          taosMemoryFree(rsp);
          *pOutput = output;
          return TSDB_CODE_SUCCESS;
        }
        queryEnd = output.queryEnd;
        bufStatus = output.bufStatus;
        if (queryEnd) {
          complete = true;
        }
      } else {
        queryEnd = false;
        bufStatus = DS_BUF_EMPTY;
      }
      break;
    }
    if (len != (int64_t)sizeof(SLocalFetchBlock) ||
        (rawLen != 0 && rawLen != (int64_t)sizeof(SLocalFetchBlock))) {
      qError("unexpected local block payload length:%" PRId64 ", expected:%" PRId64 ", raw:%" PRId64, len,
             (int64_t)sizeof(SLocalFetchBlock), rawLen);
      qwReturnLocalBlockResponse(rsp, nBlocks);
      taosMemoryFree(rsp);
      return TSDB_CODE_QRY_INVALID_MSG;
    }

    int32_t *pPrefix = (int32_t *)pUnit;
    pPrefix[0] = (int32_t)sizeof(SLocalFetchBlock);
    pPrefix[1] = (int32_t)sizeof(SLocalFetchBlock);

    SOutputData output = {0};
    output.pData = pUnit + PAYLOAD_PREFIX_LEN;

    QW_SINK_ENABLE_MEMPOOL(ctx);
    code = exchangeId != 0
               ? dsGetOutputShardForConsumer(ctx->sinkHandle, outputShardId, exchangeId, &output)
               : dsGetOutputShard(ctx->sinkHandle, outputShardId, &output);
    QW_SINK_DISABLE_MEMPOOL(ctx);
    if (TSDB_CODE_SUCCESS != code) {
      qwReturnLocalBlockResponse(rsp, nBlocks);
      taosMemoryFree(rsp);
      return code;
    }

    if (output.numOfBlocks <= 0) {
      queryEnd = output.queryEnd;
      bufStatus = output.bufStatus;
      if (nBlocks > 0 && queryEnd) {
        complete = true;
      }
      break;
    }
    if (output.numOfBlocks != 1) {
      qwReturnLocalBlockResponse(rsp, nBlocks);
      taosMemoryFree(rsp);
      return TSDB_CODE_QRY_INVALID_MSG;
    }
    nBlocks++;
    totalRows += output.numOfRows;
    precision = output.precision;
    numOfCols = output.numOfCols;
    useconds = output.useconds;
    queryEnd = output.queryEnd;
    bufStatus = output.bufStatus;
    pUnit += unitLen;
    if (DS_BUF_EMPTY == output.bufStatus && output.queryEnd) {
      complete = true;
      break;
    }
  }

  if (nBlocks <= 0) {
    pOutput->queryEnd = queryEnd;
    pOutput->bufStatus = bufStatus;
    taosMemoryFree(rsp);
    return TSDB_CODE_SUCCESS;
  }

  SOutputData combined = {.numOfRows = totalRows,
                          .numOfCols = numOfCols,
                          .numOfBlocks = nBlocks,
                          .precision = precision,
                          .useconds = useconds,
                          .queryEnd = queryEnd,
                          .bufStatus = bufStatus};
  int32_t dataLen = nBlocks * unitLen;
  qwBuildFetchRsp(rsp, &combined, dataLen, dataLen, complete);
  *pOutput = combined;
  *ppRsp = rsp;
  *pHasBlock = true;
  return TSDB_CODE_SUCCESS;
}

/*
 * Fetch one handed-over block for a consumer in this process.
 *
 * The block never leaves the process: the response frame is built with the plain allocator and
 * dropped into the consumer's callback, either inline when the sink already holds a block or when
 * the next block is put. Unlike the copying local fetch, this one never runs the producer on the
 * caller's thread -- the producer keeps its own thread, and an empty sink parks the request
 * instead of turning the consumer into a second producer.
 */
/*
 * Drop one temporary reference held by an in-process block fetch handler and perform whatever the
 * last reference to this task owes under ctx->lock (deferred drop or deferred retire teardown).
 */
static void qwReleaseLocalFetchRef(QW_FPARAMS_DEF, SQWTaskCtx *ctx) {
  if (NULL == ctx) {
    return;
  }

  bool doDrop = false;
  bool doFinish = false;
  QW_LOCK(QW_WRITE, &ctx->lock);
  int32_t refCount = atomic_sub_fetch_32(&ctx->refCount, 1);
  if (refCount < 0) {
    atomic_store_32(&ctx->refCount, 0);
    QW_TASK_ELOG("invalid local fetch handler refCount:%d", refCount);
  } else if (refCount == 0 && !QW_EVENT_PROCESSED(ctx, QW_EVENT_DROP)) {
    if (QW_EVENT_RECEIVED(ctx, QW_EVENT_DROP)) {
      doDrop = true;
    } else {
      doFinish = true;
    }
  }
  if (doDrop) {
    (void)qwDropTask(QW_FPARAMS());
  } else if (doFinish) {
    qwFinishDeferredParaTeardown(QW_FPARAMS(), ctx);
    qwFreeCompletedSink(QW_FPARAMS(), ctx);
  }
  QW_UNLOCK(QW_WRITE, &ctx->lock);
}

int32_t qWorkerProcessLocalBlockFetch(void *pMgmt, uint64_t sId, uint64_t qId, uint64_t cId, uint64_t tId,
                                      int64_t rId, int32_t eId, int32_t outputShardId,
                                      uint64_t outputShardVersion, uint64_t exchangeId,
                                      struct SOperatorParam *pParam, localFetchDeliveryFp deliverFp,
                                      void *deliverParam, void (*freeParam)(void *)) {
  SQWorker   *mgmt = (SQWorker *)pMgmt;
  int32_t     code = 0;
  SQWTaskCtx *ctx = NULL;
  void       *rsp = NULL;
  bool        hasBlock = false;
  bool        workerRefHeld = false;
  bool        localRefHeld = false;
  bool        svcLocked = false;
  SOutputData sOutput = {0};
  /* The in-process fetch may carry the scan's child parameter (a dynamic scan shard needs it).
   * It is owned here on every path: applied to the shard, or freed at _return. */
  struct SOperatorParam *pendingParam = pParam;

  if (deliverFp == NULL) {
    QW_ERR_RET(TSDB_CODE_QRY_INVALID_INPUT);
  }

  bool    traceTime = getenv("TSDB_TRACE_TASK_TIME") != NULL;
  int64_t phT0 = traceTime ? taosGetTimestampUs() : 0;
  QW_ERR_JRET(qwFindLocalFetchWorker(QW_FPARAMS(), &mgmt, &workerRefHeld));
  int64_t phT1 = traceTime ? taosGetTimestampUs() : 0;
  QW_ERR_JRET(qwAcquireTaskCtx(QW_FPARAMS(), &ctx));
  int64_t phT2 = traceTime ? taosGetTimestampUs() : 0;

  QW_LOCK(QW_WRITE, &ctx->lock);
  if (QW_EVENT_PROCESSED(ctx, QW_EVENT_DROP)) {
    int32_t droppedCode = ctx->rspCode;
    QW_UNLOCK(QW_WRITE, &ctx->lock);
    code = TSDB_CODE_SUCCESS == droppedCode ? TSDB_CODE_QRY_TASK_STATUS_ERROR : droppedCode;
    goto _return;
  }
  int32_t rspCode = ctx->rspCode;
  if (TSDB_CODE_SUCCESS == rspCode) {
    /* Keep the context, its sink and its fetch service lock alive until this handler returns. */
    (void)atomic_add_fetch_32(&ctx->refCount, 1);
    localRefHeld = true;
  }
  QW_UNLOCK(QW_WRITE, &ctx->lock);
  int64_t phT3 = traceTime ? taosGetTimestampUs() : 0;
  QW_ERR_JRET(rspCode);

  /*
   * Fetches of one task are handled under the same per-task service lock the encoded fetch
   * takes: several consumers fetch different shards of one dynamic scan task at the same time,
   * and shard materialisation, the sink read and the pending-entry hand-off all mutate the
   * task's shared structures. The lock covers only this short bookkeeping -- a parked request
   * returns immediately and any number of them stay in flight together.
   */
  svcLocked = ctx->fetchSvcLock != NULL;
  if (svcLocked) {
    qwFetchSvcLock(ctx);
  }

  if (pendingParam != NULL) {
    if (ctx->dynamicTask && ctx->paraDesc.dynamicShards && ctx->paraDesc.dynamicScanSource &&
        ctx->paraDesc.outputMode == OUTPUT_SHARD_KEEP_INPUT) {
      /*
       * Same preprocess decision as the encoded fetch: the shard's execution consumes the
       * parameter and is queued here; the sink read below either yields the block or parks the
       * request until the execution publishes one.
       */
      SQWMsg localMsg = {0};
      localMsg.msg = pendingParam;
      bool deferred = false;
      code = qwStartDynamicShardExec(QW_FPARAMS(), ctx, &localMsg, outputShardId, &deferred, NULL);
      /* qwStartDynamicShardExec nulls the field once it hands the parameter to the task; a
       * non-NULL field means it refused before that point. */
      if (localMsg.msg != NULL) {
        freeOperatorParam((SOperatorParam *)localMsg.msg, OP_GET_PARAM);
        localMsg.msg = NULL;
      }
      pendingParam = NULL;
      if (TSDB_CODE_SUCCESS != code) {
        QW_ERR_JRET(code);
      }
      if (deferred) {
        /*
         * The shard is still unwinding the previous child, so the sink still reports that
         * child's end. Park the fetch and let the restarted execution answer it once the new
         * child's stream is published -- the same rule the encoded fetch follows. Reading the
         * sink here would answer the new child with the old child's end and the consumer would
         * skip it.
         */
        SQWPendingShardFetch pending = {.outputShardId = outputShardId,
                                        .exchangeId = exchangeId,
                                        .outputShardVersion = outputShardVersion,
                                        .localDeliver = deliverFp,
                                        .localDeliverParam = deliverParam,
                                        .localFreeParam = freeParam};
        bool duplicate = false;
        QW_ERR_JRET(qwRegisterPendingShardFetch(ctx, &pending, &duplicate));
        QW_TASK_DLOG("in-process fetch parked for the restarted dynamic shard, shard:%d", outputShardId);
        goto _return;
      }
    } else {
      freeOperatorParam((SOperatorParam *)pendingParam, OP_GET_PARAM);
      pendingParam = NULL;
    }
  }

  QW_ERR_JRET(qwReadLocalBlock(ctx, outputShardId, exchangeId, &rsp, &sOutput, &hasBlock));
  int64_t phT4 = traceTime ? taosGetTimestampUs() : 0;
  if (traceTime && ctx != NULL) {
    ++ctx->dbgFetchCalls;
    ctx->dbgFetchFindUs += phT1 - phT0;
    ctx->dbgFetchAcquireUs += phT2 - phT1;
    ctx->dbgFetchCodeUs += phT3 - phT2;
    ctx->dbgFetchReadUs += phT4 - phT3;
  }

  if (hasBlock) {
    if (traceTime && ctx != NULL) {
      ++ctx->dbgFetchSync;
    }
    int64_t phT5 = traceTime ? taosGetTimestampUs() : 0;
    deliverFp(deliverParam, rsp,
              (int32_t)(sizeof(SRetrieveTableRsp) +
                        (size_t)sOutput.numOfBlocks * (PAYLOAD_PREFIX_LEN + sizeof(SLocalFetchBlock))),
              TSDB_CODE_SUCCESS);
    if (traceTime) {
      ctx->dbgFetchDeliverUs += taosGetTimestampUs() - phT5;
    }
    if (freeParam != NULL) {
      freeParam(deliverParam);
    }
    rsp = NULL;
  } else if (sOutput.queryEnd) {
    /* End of the shard with nothing left: the consumer must hear it or it waits forever. */
    SOutputData empty = {.queryEnd = true, .bufStatus = DS_BUF_EMPTY};
    SRetrieveTableRsp *rspEnd = taosMemoryCalloc(1, sizeof(SRetrieveTableRsp));
    QW_ERR_JRET(rspEnd != NULL ? TSDB_CODE_SUCCESS : terrno);
    qwBuildFetchRsp(rspEnd, &empty, 0, 0, true);
    deliverFp(deliverParam, rspEnd, (int32_t)sizeof(SRetrieveTableRsp), TSDB_CODE_SUCCESS);
    if (freeParam != NULL) {
      freeParam(deliverParam);
    }
  } else {
    if (traceTime && ctx != NULL) {
      ++ctx->dbgFetchDeferred;
    }
    SQWPendingShardFetch pending = {.outputShardId = outputShardId,
                                    .exchangeId = exchangeId,
                                    .outputShardVersion = outputShardVersion,
                                    .localDeliver = deliverFp,
                                    .localDeliverParam = deliverParam,
                                    .localFreeParam = freeParam};
    bool duplicate = false;
    QW_ERR_JRET(qwRegisterPendingShardFetch(ctx, &pending, &duplicate));
    if (duplicate) {
      /* One request per consumer source is outstanding at a time. A second is a protocol error,
       * not something to queue behind the first. */
      QW_TASK_ELOG("in-process fetch already waiting, shard:%d, version:%" PRIu64,
                   outputShardId, outputShardVersion);
      QW_ERR_JRET(TSDB_CODE_QRY_DUPLICATED_OPERATION);
    }
    code = qwWakeProducers(QW_FPARAMS(), ctx, &ctx->dataConnInfo, outputShardId);
    if (TSDB_CODE_SUCCESS != code) {
      /* The request never reached a producer, so it stays the caller's to release. */
      SQWPendingShardFetch removed = {0};
      (void)qwRemovePendingShardFetch(ctx, outputShardId, exchangeId, outputShardVersion, &removed);
      QW_ERR_JRET(code);
    }

    /*
     * The shard can end between the read above and this registration: its end is set when the
     * last producer finishes and the last block is drained, and the completion walk in
     * qwProcessCQuery runs once after the para that set it -- a walk that may already have
     * passed this entry. No later put will revisit it, so the waiting consumer would hold its
     * exchange request forever. Claim the request back and read once more: answer the end
     * here if the shard is gone, serve the block that appeared in between, or register again
     * while the shard still has data coming.
     */
    SQWPendingShardFetch claimed = {0};
    if (TSDB_CODE_SUCCESS ==
        qwRemovePendingShardFetch(ctx, outputShardId, exchangeId, outputShardVersion, &claimed)) {
      bool        hasBlock = false;
      void       *rsp2 = NULL;
      SOutputData out2 = {0};
      int32_t     readCode = qwReadLocalBlock(ctx, outputShardId, exchangeId, &rsp2, &out2, &hasBlock);
      if (TSDB_CODE_SUCCESS == readCode && hasBlock) {
        deliverFp(deliverParam, rsp2,
                  (int32_t)(sizeof(SRetrieveTableRsp) +
                            (size_t)out2.numOfBlocks * (PAYLOAD_PREFIX_LEN + sizeof(SLocalFetchBlock))),
                  TSDB_CODE_SUCCESS);
        if (freeParam != NULL) {
          freeParam(deliverParam);
        }
        deliverParam = NULL;
      } else if (TSDB_CODE_SUCCESS == readCode && out2.queryEnd) {
        /* End of the shard with nothing left: the consumer must hear it or it waits forever. */
        SOutputData empty = {.queryEnd = true, .bufStatus = DS_BUF_EMPTY};
        SRetrieveTableRsp *rspEnd = taosMemoryCalloc(1, sizeof(SRetrieveTableRsp));
        QW_ERR_JRET(rspEnd != NULL ? TSDB_CODE_SUCCESS : terrno);
        qwBuildFetchRsp(rspEnd, &empty, 0, 0, true);
        deliverFp(deliverParam, rspEnd, (int32_t)sizeof(SRetrieveTableRsp), TSDB_CODE_SUCCESS);
        if (freeParam != NULL) {
          freeParam(deliverParam);
        }
        deliverParam = NULL;
      } else {
        bool duplicate = false;
        QW_ERR_JRET(qwRegisterPendingShardFetch(ctx, &claimed, &duplicate));
      }
    }
  }

_return:

  if (svcLocked) {
    qwFetchSvcUnlock(ctx);
  }
  if (pendingParam != NULL) {
    freeOperatorParam((SOperatorParam *)pendingParam, OP_GET_PARAM);
    pendingParam = NULL;
  }
  if (workerRefHeld) {
    (void)qwRelease(mgmt->refId);
  }
  if (ctx) {
    if (localRefHeld) {
      qwReleaseLocalFetchRef(QW_FPARAMS(), ctx);
    }
    qwReleaseTaskCtx(mgmt, ctx);
  }

  QW_RET(code);
}

int32_t qWorkerProcessLocalFetch(void *pMgmt, uint64_t sId, uint64_t qId, uint64_t cId, uint64_t tId, int64_t rId,
                                 int32_t eId, int32_t outputShardId, uint64_t outputShardVersion,
                                 uint64_t exchangeId, void **pRsp, SArray *explainRes) {
  return qwProcessLocalFetch(pMgmt, sId, qId, cId, tId, rId, eId, NULL, outputShardId, outputShardVersion,
                             exchangeId, pRsp, explainRes);
}

int32_t qWorkerProcessLocalCqFetch(void *pMgmt, uint64_t sId, uint64_t qId, uint64_t cId, uint64_t tId,
                                   int64_t rId, int32_t eId, const SResFetchReq *cqReq, void **pRsp,
                                   SArray *explainRes) {
  if (cqReq == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  return qwProcessLocalFetch(pMgmt, sId, qId, cId, tId, rId, eId, cqReq, cqReq->outputShardId,
                             cqReq->outputShardVersion, cqReq->exchangeId, pRsp, explainRes);
}

void qWorkerRetireJob(uint64_t jobId, uint64_t clientId, int32_t errCode) {
  char id[sizeof(jobId) + sizeof(clientId) + 1] = {0};
  QW_SET_QCID(id, jobId, clientId);

  SQWJobInfo *pJob = (SQWJobInfo *)taosHashGet(gQueryMgmt.pJobInfo, id, sizeof(id));
  if (NULL == pJob) {
    qError("QID:0x%" PRIx64 ", CID:0x%" PRIx64 " fail to get job from job hash", jobId, clientId);
    return;
  }

  if (0 == atomic_val_compare_exchange_32(&pJob->errCode, 0, errCode) &&
      0 == atomic_val_compare_exchange_8(&pJob->retired, 0, 1)) {
    qDebug("QID:0x%" PRIx64 ", CID:0x%" PRIx64 " mark retired, errCode: 0x%x, allocSize:%" PRId64, jobId, clientId,
           errCode, atomic_load_64(&pJob->memInfo->allocMemSize));

    (void)qwRetireJob(pJob);
  } else {
    qDebug("QID:0x%" PRIx64 ", already retired, retired: %d, errCode: 0x%x, allocSize:%" PRId64, jobId,
           atomic_load_8(&pJob->retired), atomic_load_32(&pJob->errCode), atomic_load_64(&pJob->memInfo->allocMemSize));
  }
}

void qWorkerRetireJobs(int64_t retireSize, int32_t errCode) {
  qDebug("need to retire jobs in batch, targetRetireSize:%" PRId64 ", remainJobNum:%d, task initNum:%" PRId64 " - %" PRId64 
      ", task destroyNum:%" PRId64 " - %" PRId64 " - %" PRId64, 
      retireSize, taosHashGetSize(gQueryMgmt.pJobInfo), atomic_load_64(&gQueryMgmt.stat.taskInitNum), atomic_load_64(&gQueryMgmt.stat.taskRunNum), 
      atomic_load_64(&gQueryMgmt.stat.taskExecDestroyNum), atomic_load_64(&gQueryMgmt.stat.taskSinkDestroyNum),
      atomic_load_64(&gQueryMgmt.stat.taskDestroyNum));

  SQWJobInfo* pJob = (SQWJobInfo*)taosHashIterate(gQueryMgmt.pJobInfo, NULL);
  int32_t jobNum = 0;
  int32_t alreadyJobNum = 0;
  int64_t retiredSize = 0;
  while (retiredSize < retireSize && NULL != pJob && jobNum < QW_RETIRE_JOB_BATCH_NUM) {
    if (atomic_load_8(&pJob->retired)) {
      pJob = (SQWJobInfo*)taosHashIterate(gQueryMgmt.pJobInfo, pJob);
      alreadyJobNum++;
      continue;
    }

    if (0 == atomic_val_compare_exchange_32(&pJob->errCode, 0, errCode) && 0 == atomic_val_compare_exchange_8(&pJob->retired, 0, 1)) {
      int64_t aSize = atomic_load_64(&pJob->memInfo->allocMemSize);
      bool retired = qwRetireJob(pJob);

      retiredSize += aSize;   
      
      jobNum++;

      qDebug("QID:0x%" PRIx64 ", CID:0x%" PRIx64 " job mark retired in batch, retired:%d, usedSize:%" PRId64 ", retireSize:%" PRId64, 
      pJob->memInfo->jobId, pJob->memInfo->clientId, retired, aSize, retireSize);
    } else {
      qDebug("QID:0x%" PRIx64 ", CID:0x%" PRIx64 " job may already failed, errCode:%s", pJob->memInfo->jobId, pJob->memInfo->clientId, tstrerror(pJob->errCode));
    }

    pJob = (SQWJobInfo *)taosHashIterate(gQueryMgmt.pJobInfo, pJob);
  }

  taosHashCancelIterate(gQueryMgmt.pJobInfo, pJob);

  qDebug("job retire in batch done, [prev:%d, curr:%d, total:%d] jobs, direct retiredSize:%" PRId64 " targetRetireSize:%" PRId64 
      ", task initNum:%" PRId64 " - %" PRId64 ", task destroyNum:%" PRId64 " - %" PRId64 " - %" PRId64, 
      alreadyJobNum, jobNum, taosHashGetSize(gQueryMgmt.pJobInfo), retiredSize, retireSize, 
      atomic_load_64(&gQueryMgmt.stat.taskInitNum), atomic_load_64(&gQueryMgmt.stat.taskRunNum), 
      atomic_load_64(&gQueryMgmt.stat.taskExecDestroyNum), atomic_load_64(&gQueryMgmt.stat.taskSinkDestroyNum),
      atomic_load_64(&gQueryMgmt.stat.taskDestroyNum));
}
