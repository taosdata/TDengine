/*
 * Copyright (c) 2022 TAOS Data, Inc. <jhtao@taosdata.com>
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

#include "qwMsg.h"
#include "dataSinkMgt.h"
#include "executor.h"
#include "planner.h"
#include "query.h"
#include "qwInt.h"
#include "qworker.h"
#include "tcommon.h"
#include "tdatablock.h"
#include "tmsg.h"
#include "tname.h"
#include "tgrant.h"

int32_t qwMallocFetchRsp(int8_t rpcMalloc, int32_t length, SRetrieveTableRsp **rsp) {
  int32_t msgSize = sizeof(SRetrieveTableRsp) + length;

  SRetrieveTableRsp *pRsp =
      (SRetrieveTableRsp *)(rpcMalloc ? rpcReallocCont(*rsp, msgSize) : taosMemoryRealloc(*rsp, msgSize));
  if (NULL == pRsp) {
    qError("rpcMallocCont %d failed", msgSize);
    QW_RET(terrno);
  }

  if (NULL == *rsp) {
    TAOS_MEMSET(pRsp, 0, sizeof(SRetrieveTableRsp));
  }

  *rsp = pRsp;

  return TSDB_CODE_SUCCESS;
}

void qwBuildFetchRsp(void *msg, SOutputData *input, int32_t len, int32_t rawDataLen, bool qComplete) {
  SRetrieveTableRsp *rsp = (SRetrieveTableRsp *)msg;

  rsp->useconds = htobe64(input->useconds);
  rsp->completed = qComplete;
  rsp->precision = input->precision;
  rsp->compressed = input->compressed;
  rsp->payloadLen = htonl(rawDataLen);
  rsp->compLen = htonl(len);
  rsp->numOfRows = htobe64(input->numOfRows);
  rsp->numOfCols = htonl(input->numOfCols);
  rsp->numOfBlocks = htonl(input->numOfBlocks);
}

void qwReleaseFetchRspPayload(SQWTaskCtx *ctx, void *msg) {
  if (NULL == ctx || NULL == ctx->sinkHandle || NULL == msg || !ctx->localBlockSink) {
    return;
  }

  const SRetrieveTableRsp *pRsp = (const SRetrieveTableRsp *)msg;
  int32_t                  numOfBlocks = (int32_t)ntohl((uint32_t)pRsp->numOfBlocks);
  if (numOfBlocks <= 0 || pRsp->compressed != 0) {
    return;
  }

  /*
   * Only a local-block sink owns pointers inside a response. Its payload is a sequence of fixed
   * [compLen, rawLen][SLocalFetchBlock] units. Anything else (an encoded response, an error, or a
   * malformed frame) is plain bytes owned by the caller and must not be interpreted as pointers.
   */
  const int64_t unitLen = PAYLOAD_PREFIX_LEN + (int64_t)sizeof(SLocalFetchBlock);
  int64_t       total = (int64_t)ntohl((uint32_t)pRsp->payloadLen);
  if (total != (int64_t)ntohl((uint32_t)pRsp->compLen) || total != unitLen * numOfBlocks) {
    return;
  }

  const char *pPayload = pRsp->data;
  const char *pEnd = pPayload + total;
  /* Validate every frame before releasing anything so a malformed response cannot partially
   * release pointers it does not actually own. */
  const char* pFrame = pPayload;
  for (int32_t i = 0; i < numOfBlocks; ++i) {
    if (pEnd - pFrame < unitLen) {
      qError("%s truncated local block frame, blocks:%d, index:%d", __func__, numOfBlocks, i);
      return;
    }
    int32_t frameLen = 0;
    int32_t frameRawLen = 0;
    memcpy(&frameLen, pFrame, sizeof(frameLen));
    memcpy(&frameRawLen, pFrame + sizeof(frameLen), sizeof(frameRawLen));
    if (frameLen != (int32_t)sizeof(SLocalFetchBlock) ||
        frameRawLen != (int32_t)sizeof(SLocalFetchBlock)) {
      qError("%s unexpected local block frame length, blocks:%d, index:%d, len:%d, raw:%d", __func__,
             numOfBlocks, i, frameLen, frameRawLen);
      return;
    }
    SLocalFetchBlock local = {0};
    memcpy(&local, pFrame + PAYLOAD_PREFIX_LEN, sizeof(local));
    if (local.magic != LOCAL_FETCH_BLOCK_MAGIC || local.pBlock == NULL) {
      qError("%s local block frame magic mismatch or missing block, blocks:%d, index:%d", __func__,
             numOfBlocks, i);
      return;
    }
    pFrame += unitLen;
  }
  for (int32_t i = 0; i < numOfBlocks; ++i) {
    SLocalFetchBlock local = {0};
    memcpy(&local, pPayload + PAYLOAD_PREFIX_LEN, sizeof(local));
    if (local.origin.qId == 0 && local.origin.cId == 0 && local.origin.tId == 0 &&
        local.origin.eId == 0) {
      if (local.pBlock != NULL) {
        blockDataDestroy(local.pBlock);
      }
    } else {
      dsReleaseOutputData(ctx->sinkHandle, &local);
    }
    pPayload += unitLen;
  }
}

void qwFreeFetchRsp(SQWTaskCtx *ctx, void *msg) {
  if (NULL == msg) {
    return;
  }

  // The response is being dropped instead of delivered, so whatever its payload owns has to be let
  // go of as well. Whether that is anything at all is the sink's business: a payload of encoded bytes
  // owns nothing, one that carries a handed-over block owns the block. Asking keeps qworker from
  // having to know which is which.
  qwReleaseFetchRspPayload(ctx, msg);

  if (NULL == ctx || !ctx->localExec) {
    rpcFreeCont(msg);
  }
}


int32_t qwCloneSubQRsp(QW_FPARAMS_DEF, SQWTaskCtx *ctx, void** ppRes, int32_t* dataLen, bool* toFetch, SQWRspItem* pItem) {
  SRetrieveTableRsp* pRsp = NULL;
  int32_t tcode = qwMallocFetchRsp(!ctx->localExec, pItem->dataLen, &pRsp);
  if (tcode) {
    QW_TASK_ELOG("qwMallocFetchRsp size %d, localExec:%d failed, error:%s", pItem->dataLen, ctx->localExec, tstrerror(tcode));
    return tcode;
  }

  memcpy(pRsp, pItem->rsp, sizeof(*pRsp) + pItem->dataLen);

  *ppRes = pRsp;
  *dataLen = pItem->dataLen;
  QW_TASK_DLOG("subQ task got res from rspList, rsp:%p, dataLen:%d", *ppRes, *dataLen);

  if (toFetch) {
    *toFetch = false;
  }

  return TSDB_CODE_SUCCESS;
}

int32_t qwSaveSubQueryFetchRsp(QW_FPARAMS_DEF, SQWTaskCtx *ctx, SQWRspItem* pItem, void* rsp, int32_t dataLen, int32_t code) {
  SQWSubQRes* pRes = &ctx->subQRes;
  if (code) {
    pRes->code = code;
  }
  
  pItem->dataLen = dataLen;

  SRetrieveTableRsp* pRsp = NULL;
  if (rsp && dataLen >= 0) {
    int32_t tcode = qwMallocFetchRsp(!ctx->localExec || !QW_IS_SCALAR_SUBQ(ctx), dataLen, &pRsp);
    if (tcode) {
      QW_TASK_ELOG("qwMallocFetchRsp size %d, localExec:%d failed, error:%s", dataLen, ctx->localExec, tstrerror(tcode));
      return tcode;
    }

    memcpy(pRsp, rsp, sizeof(*pRsp) + dataLen);
  }
  
  pItem->rsp = pRsp;

  return code;
}

int32_t qwChkSaveScalarSubQRsp(QW_FPARAMS_DEF, SQWTaskCtx *ctx, void* rsp, int32_t dataLen, int32_t code, bool queryEnd) {
  SRetrieveTableRsp* pRsp = (SRetrieveTableRsp*)rsp;
  if (!queryEnd || NULL == rsp || be64toh(pRsp->numOfRows) > 1) {
    QW_TASK_ELOG("invalid subQ rsp, queryEnd:%d, numOfRows:%" PRId64, queryEnd, pRsp ? be64toh(pRsp->numOfRows) : 0);
    code = TSDB_CODE_PAR_INVALID_SCALAR_SUBQ_RES_ROWS;
  }

  code = qwSaveSubQueryFetchRsp(QW_FPARAMS(), ctx, &ctx->subQRes.scalarRsp, rsp, dataLen, code);

  ctx->subQRes.fetchDone = queryEnd;

  return code;
}

static int32_t qwCacheSubQBlock(QW_FPARAMS_DEF, SQWTaskCtx* ctx, void* rsp, int32_t dataLen) {
  SQWRspItem item = {0};
  SQWSubQRes* pSub = &ctx->subQRes;
  if (NULL == pSub->rspList) {
    pSub->rspList = taosArrayInit(32, sizeof(SQWRspItem));
    if (NULL == pSub->rspList) return terrno;
  }
  QW_ERR_RET(qwSaveSubQueryFetchRsp(QW_FPARAMS(), ctx, &item, rsp, dataLen, TSDB_CODE_SUCCESS));
  if (NULL == taosArrayPush(pSub->rspList, &item)) {
    int32_t code = terrno;
    rpcFreeCont(item.rsp);
    return code;
  }
  return TSDB_CODE_SUCCESS;
}

int32_t qwChkSaveNonScalarSubQRsp(QW_FPARAMS_DEF, SQWTaskCtx* ctx, void* rsp, int32_t dataLen, int32_t code,
                                  bool queryEnd) {
  if (NULL == rsp && TSDB_CODE_SUCCESS == code) return TSDB_CODE_SUCCESS;

  SQWSubQRes* pSub = &ctx->subQRes;
  taosWWaitLockLatch(&pSub->lock);
  if (pSub->code) {
    code = pSub->code;
  } else if (TSDB_CODE_SUCCESS == code) {
    code = qwCacheSubQBlock(QW_FPARAMS(), ctx, rsp, dataLen);
  }
  pSub->code = code;
  pSub->fetchPending = false;
  pSub->fetchDone = queryEnd;
  SArray* waiters = pSub->waitList;
  pSub->waitList = NULL;
  taosWUnLockLatch(&pSub->lock);

  // Waiters requested this block. The publisher owns rsp until it sends its own reply.
  SQWRspItem source = {.rsp = rsp, .dataLen = dataLen};
  for (int32_t i = 0; i < taosArrayGetSize(waiters); ++i) {
    SQWWaitItem* waiter = taosArrayGet(waiters, i);
    void* copy = NULL;
    int32_t len = 0;
    int32_t rspCode = code;
    if (TSDB_CODE_SUCCESS == rspCode) {
      rspCode = qwCloneSubQRsp(QW_FPARAMS(), ctx, &copy, &len, NULL, &source);
    }
    int32_t sendCode = qwBuildAndSendFetchRsp(ctx, waiter->reqMsgType + 1, &waiter->connInfo, copy, len, rspCode);
    if (sendCode) {
      QW_TASK_ELOG("send subQ block:%" PRIu64 " to srcTask:0x%" PRIx64 " failed, error:%s",
                   waiter->blockIdx, waiter->srcTaskId, tstrerror(sendCode));
    }
  }
  taosArrayDestroy(waiters);
  return code;
}

int32_t qwChkSaveSubQFetchRsp(QW_FPARAMS_DEF, SQWTaskCtx *ctx, void* rsp, int32_t dataLen, int32_t code, bool queryEnd) {
  if (QW_IS_SUBQ(ctx) && ctx->blockTransfer) {
    // Retaining a response means copying its bytes. A block-transferring producer's response carries
    // a block pointer, and a copy would make two responses own the same block. Refusing here is what
    // keeps a response that cannot be duplicated out of the cache.
    QW_TASK_ELOG("block-transferring task cannot cache its response as a subquery, task:%p", ctx->taskHandle);
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  return QW_IS_SCALAR_SUBQ(ctx) ? qwChkSaveScalarSubQRsp(QW_FPARAMS(), ctx, rsp, dataLen, code, queryEnd) : qwChkSaveNonScalarSubQRsp(QW_FPARAMS(), ctx, rsp, dataLen, code, queryEnd);
}


int32_t qwBuildAndSendErrorRsp(int32_t rspType, SRpcHandleInfo *pConn, int32_t code) {
  SRpcMsg rpcRsp = {
      .msgType = rspType,
      .pCont = NULL,
      .contLen = 0,
      .code = code,
      .info = *pConn,
  };

  tmsgSendRsp(&rpcRsp);

  return TSDB_CODE_SUCCESS;
}

static int32_t qwBuildOutputShardSourceRangeImpl(const SQWTaskCtx *ctx, int32_t outputShardId, SParaRange *pRange) {
  if (ctx == NULL || pRange == NULL || outputShardId < 0 || ctx->pParas == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  bool hashSingleProducer = ctx->paraDesc.outputMode == OUTPUT_SHARD_HASH_GROUP && taosHashGetSize(ctx->pParas) == 1;
  if (hashSingleProducer) {
    void* lookup = taosHashIterate(ctx->pParas, NULL);
    if (NULL == lookup || NULL == *(SQWParaCtx**)lookup) {
      qError("missing hash-group output shard producer, shard:%d", outputShardId);
      return TSDB_CODE_QRY_TASK_CTX_NOT_EXIST;
    }

    *pRange = (*(SQWParaCtx**)lookup)->inputShard.range;
    return TSDB_CODE_SUCCESS;
  }

  /*
   * A value-range output shard is filled by every producer whose rows fall into its value
   * interval, so -- like a keyed re-shard -- no single producer's input range describes it. Take
   * the union of the producers' ranges (or a valid placeholder when an input is itself sharded).
   */
  bool hashOrStaticRoute = ctx->paraDesc.outputMode == OUTPUT_SHARD_STATIC_ROUTE ||
                       ctx->paraDesc.outputMode == OUTPUT_SHARD_HASH_GROUP ||
                       ctx->paraDesc.outputMode == OUTPUT_SHARD_RANGE ||
                       ctx->paraDesc.outputMode == OUTPUT_SHARD_ROUND_ROBIN;
  if (hashOrStaticRoute) {
    void* probe = taosHashIterate(ctx->pParas, NULL);
    if (NULL != probe && NULL != *(SQWParaCtx**)probe &&
        ((*(SQWParaCtx**)probe)->inputShard.range.type == PARA_EXEC_EXCHANGE ||
         (*(SQWParaCtx**)probe)->inputShard.range.type == PARA_EXEC_BLOCK_RANGE)) {
      taosHashCancelIterate(ctx->pParas, probe);
      // A keyed re-shard can draw from every input shard, and block-hash shards are not ordered
      // along any axis an output range could describe; no single input shard range describes one
      // output shard. The output shard id is the routing key; keep a valid single-shard exchange
      // range for the response contract.
      memset(pRange, 0, sizeof(*pRange));
      pRange->type = PARA_EXEC_EXCHANGE;
      pRange->range.ordinal.begin = 0;
      pRange->range.ordinal.end = 1;
      return TSDB_CODE_SUCCESS;
    }
    if (NULL != probe) {
      taosHashCancelIterate(ctx->pParas, probe);
    }
  }
  if (!hashOrStaticRoute) {
    SQWParaCtx* matched = NULL;
    void* lookup = taosHashIterate(ctx->pParas, NULL);
    while (lookup != NULL) {
      SQWParaCtx* para = *(SQWParaCtx**)lookup;
      if (para != NULL && para->inputShard.inputShardId == outputShardId) {
        matched = para;
        break;
      }
      lookup = taosHashIterate(ctx->pParas, lookup);
    }
    if (matched == NULL) {
      qError("missing output shard producer, shard:%d", outputShardId);
      return TSDB_CODE_QRY_TASK_CTX_NOT_EXIST;
    }
    *pRange = matched->inputShard.range;
    return TSDB_CODE_SUCCESS;
  }

  bool initialized = false;
  // The union may span the whole INT64 axis (INT64_MIN..INT64_MAX is 2^64-1
  // wide), so accumulate in unsigned 64-bit and compare against the unsigned
  // span.  The producer ranges are disjoint; this only rejects gaps/overlaps.
  uint64_t covered = 0;
  void* iter = taosHashIterate(ctx->pParas, NULL);
  while (iter != NULL) {
    SQWParaCtx* para = *(SQWParaCtx**)iter;
    if (para == NULL) {
      return TSDB_CODE_QRY_TASK_CTX_NOT_EXIST;
    }
    const SParaRange* range = &para->inputShard.range;
    if (!initialized) {
      *pRange = *range;
      initialized = true;
    } else if (pRange->type != range->type || pRange->tableListVersion != range->tableListVersion) {
      qError("incompatible static route source range, shard:%d, type:%d/%d, tableListVersion:%" PRIu64 "/%" PRIu64,
             outputShardId, pRange->type, range->type, pRange->tableListVersion, range->tableListVersion);
      return TSDB_CODE_QRY_INVALID_INPUT;
    }
    if (pRange->type == PARA_EXEC_TIME_RANGE) {
      if (range->range.timeRange.begin >= range->range.timeRange.endExclusive) {
        return TSDB_CODE_QRY_INVALID_INPUT;
      }
      uint64_t width = (uint64_t)range->range.timeRange.endExclusive - (uint64_t)range->range.timeRange.begin;
      if (width == 0 || covered > UINT64_MAX - width) {
        return TSDB_CODE_QRY_INVALID_INPUT;
      }
      covered += width;
      pRange->range.timeRange.begin = TMIN(pRange->range.timeRange.begin, range->range.timeRange.begin);
      pRange->range.timeRange.endExclusive = TMAX(pRange->range.timeRange.endExclusive, range->range.timeRange.endExclusive);
    } else {
      if (range->range.ordinal.begin < 0 || range->range.ordinal.end < range->range.ordinal.begin) {
        return TSDB_CODE_QRY_INVALID_INPUT;
      }
      uint64_t width = (uint64_t)(range->range.ordinal.end - range->range.ordinal.begin);
      if (covered > UINT64_MAX - width) {
        return TSDB_CODE_QRY_INVALID_INPUT;
      }
      covered += width;
      pRange->range.ordinal.begin = TMIN(pRange->range.ordinal.begin, range->range.ordinal.begin);
      pRange->range.ordinal.end = TMAX(pRange->range.ordinal.end, range->range.ordinal.end);
    }
    iter = taosHashIterate(ctx->pParas, iter);
  }

  if (!initialized) {
    qError("missing static route source producers, shard:%d", outputShardId);
    return TSDB_CODE_QRY_TASK_CTX_NOT_EXIST;
  }
  uint64_t spanUnsigned = 0;
  if (pRange->type == PARA_EXEC_TIME_RANGE) {
    if (pRange->range.timeRange.begin >= pRange->range.timeRange.endExclusive) {
      return TSDB_CODE_QRY_INVALID_INPUT;
    }
    spanUnsigned = (uint64_t)pRange->range.timeRange.endExclusive - (uint64_t)pRange->range.timeRange.begin;
  } else if (pRange->type == PARA_EXEC_TABLE || pRange->type == PARA_EXEC_GROUP ||
             pRange->type == PARA_EXEC_EXCHANGE) {
    if (pRange->range.ordinal.begin < 0 || pRange->range.ordinal.end < pRange->range.ordinal.begin) {
      return TSDB_CODE_QRY_INVALID_INPUT;
    }
    spanUnsigned = (uint64_t)pRange->range.ordinal.end - (uint64_t)pRange->range.ordinal.begin;
  } else {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  if (covered != spanUnsigned) {
    qError("non-contiguous static route source ranges, shard:%d, covered:%" PRIu64 ", span:%" PRIu64, outputShardId,
           covered, spanUnsigned);
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  return TSDB_CODE_SUCCESS;
}

int32_t qwBuildOutputShardSourceRange(const SQWTaskCtx *ctx, int32_t outputShardId, SParaRange *pRange) {
  return qwBuildOutputShardSourceRangeImpl(ctx, outputShardId, pRange);
}

/*
 * A dynamic KEEP_INPUT producer publishes its sink catalogue for the plan's capacity, while its
 * execution shards exist only once the DQC decided them and admission granted them. A shard the
 * decision never created has no producer and must not be offered to a consumer: nothing will ever
 * fill it, and the fetch would wait for data that cannot come.
 */
static bool qwOutputShardHasProducer(const SQWTaskCtx *ctx, int32_t outputShardId) {
  if (NULL == ctx || NULL == ctx->pParas) {
    return false;
  }
  bool found = false;
  void *iter = taosHashIterate(ctx->pParas, NULL);
  while (iter != NULL) {
    const SQWParaCtx *para = *(SQWParaCtx **)iter;
    if (para != NULL && !para->retired && para->inputShard.inputShardId == outputShardId) {
      found = true;
      break;
    }
    iter = taosHashIterate(ctx->pParas, iter);
  }
  if (iter != NULL) {
    taosHashCancelIterate(ctx->pParas, iter);
  }
  return found;
}

int32_t qwBuildAndSendQueryRsp(int32_t rspType, SRpcHandleInfo *pConn, int32_t code, SQWTaskCtx *ctx) {
  int64_t         affectedRows = ctx ? ctx->affectedRows : 0;
  SQueryTableRsp  rsp = {0};
  rsp.code = code;
  rsp.affectedRows = affectedRows;
  rsp.tbVerInfo = ctx->tbInfo;
  rsp.paraOutputShardsCapable = ctx != NULL && ctx->paraOutputShardsCapable;
  SArray* outputShards = NULL;
  uint64_t outputShardVersion = 0;
  if (rsp.paraOutputShardsCapable && ctx != NULL && ctx->paraSplitActive &&
      ctx->paraDesc.outputMode != OUTPUT_SHARD_NONE && ctx->sinkHandle != NULL &&
      dsGetOutputShardList(ctx->sinkHandle, &outputShards, &outputShardVersion) == TSDB_CODE_SUCCESS &&
      outputShards != NULL && taosArrayGetSize(outputShards) > 0) {
    rsp.hasOutputShards = true;
    rsp.outputShardVersion = outputShardVersion;
    rsp.pOutputShards = taosArrayInit(taosArrayGetSize(outputShards), sizeof(SOutputShardInfo));
    if (rsp.pOutputShards == NULL) {
      taosArrayDestroy(outputShards);
      QW_RET(terrno);
    }
    for (int32_t i = 0; i < (int32_t)taosArrayGetSize(outputShards); ++i) {
      const SDataSinkOutputShardDesc* src = taosArrayGet(outputShards, i);
      if (ctx->paraDesc.dynamicShards && ctx->paraDesc.outputMode == OUTPUT_SHARD_KEEP_INPUT &&
          !qwOutputShardHasProducer(ctx, src->outputShardId)) {
        qDebug("skip output shard %d in the query response, the dynamic producer never created it",
               src->outputShardId);
        continue;
      }
      SOutputShardInfo dst = {.outputShardId = src->outputShardId, .routeId = src->outputShardId,
                              .routeVersion = src->outputShardVersion};
      int32_t rangeCode = qwBuildOutputShardSourceRangeImpl(ctx, src->outputShardId, &dst.sourceRange);
      if (rangeCode != TSDB_CODE_SUCCESS) {
        qError("build output shard source range failed, outputShard:%d, code:%x - %s", src->outputShardId, rangeCode,
               tstrerror(rangeCode));
        taosArrayDestroy(outputShards);
        taosArrayDestroy(rsp.pOutputShards);
        QW_RET(rangeCode);
      }
      if (taosArrayPush(rsp.pOutputShards, &dst) == NULL) {
        taosArrayDestroy(outputShards);
        taosArrayDestroy(rsp.pOutputShards);
        QW_RET(terrno);
      }
    }
  }
  taosArrayDestroy(outputShards);

  // Propagate the executor's detailed error message when available.
  // Snapshot under extErrLock (dedicated latch, never nested in ctx->lock);
  // the serializer runs after unlock on the local copy.
  char extBuf[TSDB_EXT_ERR_MSG_LEN] = {0};
  if (ctx) {
    QW_LOCK(QW_READ, &ctx->extErrLock);
    const char* extMsg = ctx->taskHandle ? qGetExtErrMsg(ctx->taskHandle) : ctx->extErrMsg;
    if (extMsg && extMsg[0] != '\0') {
      tstrncpy(extBuf, extMsg, sizeof(extBuf));
    }
    QW_UNLOCK(QW_READ, &ctx->extErrLock);
    if (extBuf[0] != '\0') {
      rsp.extErrMsg = extBuf;  // serializer only reads
    }
    const SExtPushdownDiagnostic* extDiag = qGetExtPushdownDiagnostic(ctx->taskHandle);
    if (extDiag != NULL) {
      rsp.extPushdownDiag = (SExtPushdownDiagnostic*)extDiag;  // serializer only reads
    }
  }

  int32_t msgSize = tSerializeSQueryTableRsp(NULL, 0, &rsp);
  if (msgSize < 0) {
    qError("tSerializeSQueryTableRsp failed");
    taosArrayDestroy(rsp.pOutputShards);
    QW_RET(msgSize);
  }
  
  void *pRsp = rpcMallocCont(msgSize);
  if (NULL == pRsp) {
    qError("rpcMallocCont %d failed", msgSize);
    taosArrayDestroy(rsp.pOutputShards);
    QW_RET(terrno);
  }

  msgSize = tSerializeSQueryTableRsp(pRsp, msgSize, &rsp);
  if (msgSize < 0) {
    qError("tSerializeSQueryTableRsp %d failed", msgSize);
    rpcFreeCont(pRsp);
    taosArrayDestroy(rsp.pOutputShards);
    QW_RET(msgSize);
  }

  taosArrayDestroy(rsp.pOutputShards);

  SRpcMsg rpcRsp = {
      .msgType = rspType,
      .pCont = pRsp,
      .contLen = msgSize,
      .code = code,
      .info = *pConn,
  };

  /* The transport may deliver the response before tmsgSendRsp() returns on this thread. Record
   * the response as sent first, or a fetch issued right after the client receives it is rejected
   * by PRE_FETCH as a message that arrived before the query response. */
  if (ctx != NULL) {
    ctx->queryRsped = true;
  }
  tmsgSendRsp(&rpcRsp);

  return TSDB_CODE_SUCCESS;
}

int32_t qwBuildAndSendExplainRsp(SRpcHandleInfo *pConn, SArray *pExecList, SArray* pParaExecList) {
  SExplainExecInfo *pInfo = taosArrayGet(pExecList, 0);
  SExplainRsp       rsp = {.numOfPlans = taosArrayGetSize(pExecList), .subplanInfo = pInfo,
                     .numOfParaExecInfo = (int32_t)taosArrayGetSize(pParaExecList),
                     .paraExecInfo = taosArrayGet(pParaExecList, 0)};

  int32_t contLen = tSerializeSExplainRsp(NULL, 0, &rsp);
  if (contLen < 0) {
    qError("tSerializeSExplainRsp failed, error: %x", terrno);
    QW_RET(terrno);
  }
  void   *pRsp = rpcMallocCont(contLen);
  if (NULL == pRsp) {
    QW_RET(terrno);
  }
  contLen = tSerializeSExplainRsp(pRsp, contLen, &rsp);
  if (contLen < 0) {
    qError("tSerializeSExplainRsp second failed, error: %x", terrno);
    rpcFreeCont(pRsp);
    QW_RET(terrno);
  }

  SRpcMsg rpcRsp = {
      .msgType = TDMT_SCH_EXPLAIN_RSP,
      .pCont = pRsp,
      .contLen = contLen,
      .code = 0,
      .info = *pConn,
  };

  rpcRsp.info.ahandle = NULL;
  tmsgSendRsp(&rpcRsp);
  return TSDB_CODE_SUCCESS;
}

int32_t qwBuildAndSendHbRsp(SRpcHandleInfo *pConn, SSchedulerHbRsp *pStatus, int32_t code) {
  int32_t contLen = tSerializeSSchedulerHbRsp(NULL, 0, pStatus);
  if (contLen < 0) {
    qError("tSerializeSSchedulerHbRsp failed, error: %x", terrno);
    QW_RET(terrno);
  }

  void   *pRsp = rpcMallocCont(contLen);
  if (NULL == pRsp) {
    QW_RET(terrno);
  }
  contLen = tSerializeSSchedulerHbRsp(pRsp, contLen, pStatus);
  if (contLen < 0) {
    qError("tSerializeSSchedulerHbRsp second failed, error: %x", terrno);
    QW_RET(terrno);
  }

  SRpcMsg rpcRsp = {
      .msgType = TDMT_SCH_QUERY_HEARTBEAT_RSP,
      .contLen = contLen,
      .pCont = pRsp,
      .code = code,
      .info = *pConn,
  };

  tmsgSendRsp(&rpcRsp);

  return TSDB_CODE_SUCCESS;
}

typedef struct {
  SRpcSeg* pSegs;
  void*    pOwner;
  void   (*releaseOwner)(void*);
} SQWSegOwner;

static void qwReleaseRpcSegs(void* ctx) {
  SQWSegOwner* o = (SQWSegOwner*)ctx;
  if (o == NULL) {
    return;
  }
  if (o->releaseOwner != NULL) {
    o->releaseOwner(o->pOwner);
  }
  taosMemoryFree(o->pSegs);
  taosMemoryFree(o);
}

int32_t qwBuildAndSendFetchRspEx(SQWTaskCtx *ctx, int32_t rspType, SRpcHandleInfo *pConn, void *pRsp,
                                 int32_t dataLength, int32_t code, SOutputData *pSegOut) {
  // Snapshot under extErrLock (dedicated latch, never nested in ctx->lock)
  char extErrBuf[TSDB_EXT_ERR_MSG_LEN] = {0};
  if (ctx != NULL && code != TSDB_CODE_SUCCESS) {
    QW_LOCK(QW_READ, &ctx->extErrLock);
    if (ctx->extErrMsg[0] != '\0') {
      tstrncpy(extErrBuf, ctx->extErrMsg, sizeof(extErrBuf));
    }
    QW_UNLOCK(QW_READ, &ctx->extErrLock);
  }
  const char* extErrMsg = (extErrBuf[0] != '\0') ? extErrBuf : NULL;
  int32_t     extErrLen = extErrMsg ? (int32_t)strlen(extErrMsg) + 1 : 0;

  if (code != TSDB_CODE_SUCCESS && pRsp != NULL) {
    // A failed response carries no result, whatever the sink had already produced for it. Dropping
    // it here also releases what its payload owns, instead of leaving that to a buffer free.
    qwFreeFetchRsp(ctx, pRsp);
    pRsp = NULL;
    dataLength = 0;
  }
  if (code != TSDB_CODE_SUCCESS && pSegOut != NULL && pSegOut->pSegs != NULL) {
    // The fetched block is in pieces and will not be sent; give the sealed block back now.
    if (pSegOut->releaseSegOwner != NULL) {
      pSegOut->releaseSegOwner(pSegOut->pSegOwner);
    }
    pSegOut->pSegs = NULL;
    pSegOut->numSegs = 0;
    pSegOut->pSegOwner = NULL;
    pSegOut->releaseSegOwner = NULL;
  }
  if (NULL == pRsp) {
    // Error fetch responses carry optional NUL-terminated detail text after the fixed header.
    pRsp = (SRetrieveTableRsp *)rpcMallocCont(sizeof(SRetrieveTableRsp) + extErrLen);
    if (NULL == pRsp) {
      QW_RET(terrno);
    }
    TAOS_MEMSET(pRsp, 0, sizeof(SRetrieveTableRsp));
    if (extErrLen > 0) {
      memcpy(((SRetrieveTableRsp *)pRsp)->data, extErrMsg, extErrLen);
    }
    dataLength = extErrLen;
  }

  int32_t bodyLen = sizeof(SRetrieveTableRsp) + dataLength;
  int32_t segTotal = 0;
  bool    hasSegs = pSegOut != NULL && pSegOut->pSegs != NULL && pSegOut->numSegs > 0;
  if (hasSegs) {
    for (int32_t i = 0; i < pSegOut->numSegs; ++i) {
      segTotal += pSegOut->pSegs[i].len;
    }
  }
  int32_t prefixLen = bodyLen - segTotal;
  int8_t  compressed = ((SRetrieveTableRsp *)pRsp)->compressed;
  bool    cqFramed = ctx != NULL && ctx->cqMode == CQ_QUERY_MODE_DISPATCH &&
                     rspType == TDMT_SCH_CQ_FETCH_RSP;
  if (cqFramed) {
    int32_t frameLen = (int32_t)sizeof(SCqFetchRspFrame) + prefixLen;
    SCqFetchRspFrame *frame = (SCqFetchRspFrame *)rpcMallocCont(frameLen);
    if (frame == NULL) {
      // The response still belongs to the caller, which releases it on error.
      QW_RET(terrno);
    }
    memset(frame, 0, sizeof(*frame));
    frame->magic = CQ_FETCH_RSP_FRAME_MAGIC;
    frame->version = CQ_FETCH_RSP_FRAME_VERSION;
    frame->role = ctx->cqFetchRole;
    frame->startupId = ctx->cqStartupId;
    frame->fetchSeq = ctx->cqCachedSeq != 0
                          ? ctx->cqCachedSeq
                          : ctx->cqInFlightSeq != 0 ? ctx->cqInFlightSeq : ctx->cqExpectedSeq;
    frame->bodyLen = (uint32_t)bodyLen;
    memcpy((char *)frame + sizeof(*frame), pRsp, prefixLen);
    rpcFreeCont(pRsp);
    pRsp = frame;
  }

  SRpcMsg rpcRsp = {
      .msgType = rspType,
      .pCont = pRsp,
      .contLen = cqFramed ? (int32_t)sizeof(SCqFetchRspFrame) + prefixLen : bodyLen,
      .code = code,
      .info = *pConn,
  };

  if (hasSegs) {
    // The payload lives in several pieces. Only the frame prefix stays in the contiguous message;
    // the transport appends the pieces on the wire and releases the owner once the write is done.
    rpcRsp.contLen = cqFramed ? (int32_t)sizeof(SCqFetchRspFrame) + prefixLen : prefixLen;

    SRpcSeg*     pSegs = taosMemoryMalloc(sizeof(SRpcSeg) * pSegOut->numSegs);
    SQWSegOwner* owner = taosMemoryCalloc(1, sizeof(SQWSegOwner));
    if (pSegs != NULL && owner != NULL) {
      for (int32_t i = 0; i < pSegOut->numSegs; ++i) {
        pSegs[i].pData = pSegOut->pSegs[i].pData;
        pSegs[i].len = pSegOut->pSegs[i].len;
      }
      owner->pSegs = pSegs;
      owner->pOwner = pSegOut->pSegOwner;
      owner->releaseOwner = pSegOut->releaseSegOwner;
      rpcRsp.pSegs = pSegs;
      rpcRsp.numSegs = pSegOut->numSegs;
      rpcRsp.releaseSegs = qwReleaseRpcSegs;
      rpcRsp.segsCtx = owner;
      pSegOut->pSegs = NULL;
      pSegOut->numSegs = 0;
      pSegOut->pSegOwner = NULL;
      pSegOut->releaseSegOwner = NULL;
    } else {
      taosMemoryFree(pSegs);
      taosMemoryFree(owner);
      if (pSegOut->releaseSegOwner != NULL) {
        pSegOut->releaseSegOwner(pSegOut->pSegOwner);
      }
      pSegOut->pSegs = NULL;
      pSegOut->numSegs = 0;
      pSegOut->pSegOwner = NULL;
      pSegOut->releaseSegOwner = NULL;
      code = terrno;
      rpcRsp.code = code;
    }
  }

  if (cqFramed) {
    rpcRsp.info.compressed = compressed;
  } else {
    rpcRsp.info.compressed = ((SRetrieveTableRsp*)pRsp)->compressed;
    if (getenv("TSDB_FETCH_LAT") != NULL) {
      qDebug("PSR ts=%" PRId64 " rows=%" PRId64 " msgId=%" PRId64, (int64_t)taosGetTimestampUs(),
            (int64_t)be64toh(((SRetrieveTableRsp*)pRsp)->numOfRows),
            (int64_t)rpcRsp.info.traceId.msgId);
    }
  }
  tmsgSendRsp(&rpcRsp);

  if (NULL != ctx) {
    ctx->lastAckTs = taosGetTimestampSec();
  }

  return TSDB_CODE_SUCCESS;
}

int32_t qwBuildAndSendFetchRsp(SQWTaskCtx *ctx, int32_t rspType, SRpcHandleInfo *pConn, void *pRsp, int32_t dataLength,
                               int32_t code) {
  return qwBuildAndSendFetchRspEx(ctx, rspType, pConn, pRsp, dataLength, code, NULL);
}

#if 0
int32_t qwBuildAndSendCancelRsp(SRpcHandleInfo *pConn, int32_t code) {
  STaskCancelRsp *pRsp = (STaskCancelRsp *)rpcMallocCont(sizeof(STaskCancelRsp));
  if (NULL == pRsp) {
    QW_RET(terrno);
  }
  pRsp->code = code;

  SRpcMsg rpcRsp = {
      .msgType = TDMT_SCH_CANCEL_TASK_RSP,
      .pCont = pRsp,
      .contLen = sizeof(*pRsp),
      .code = code,
      .info = *pConn,
  };

  tmsgSendRsp(&rpcRsp);
  return TSDB_CODE_SUCCESS;
}

int32_t qwBuildAndSendDropRsp(SRpcHandleInfo *pConn, int32_t code) {
  STaskDropRsp *pRsp = (STaskDropRsp *)rpcMallocCont(sizeof(STaskDropRsp));
  if (NULL == pRsp) {
    QW_RET(terrno);
  }
  pRsp->code = code;

  SRpcMsg rpcRsp = {
      .msgType = TDMT_SCH_DROP_TASK_RSP,
      .pCont = pRsp,
      .contLen = sizeof(*pRsp),
      .code = code,
      .info = *pConn,
  };

  tmsgSendRsp(&rpcRsp);
  return TSDB_CODE_SUCCESS;
}
#endif

int32_t qwBuildAndSendDropMsg(QW_FPARAMS_DEF, SRpcHandleInfo *pConn) {
  STaskDropReq qMsg;
  qMsg.header.vgId = mgmt->nodeId;
  qMsg.header.contLen = 0;
  qMsg.sId = sId;
  qMsg.queryId = qId;
  qMsg.clientId = cId;
  qMsg.taskId = tId;
  qMsg.refId = rId;
  qMsg.execId = eId;
  
  int32_t msgSize = tSerializeSTaskDropReq(NULL, 0, &qMsg);
  if (msgSize < 0) {
    QW_SCH_TASK_ELOG("tSerializeSTaskDropReq get size, msgSize:%d", msgSize);
    QW_ERR_RET(msgSize);
  }
  
  void *msg = rpcMallocCont(msgSize);
  if (NULL == msg) {
    QW_SCH_TASK_ELOG("rpcMallocCont %d failed", msgSize);
    QW_ERR_RET(terrno);
  }

  msgSize = tSerializeSTaskDropReq(msg, msgSize, &qMsg);
  if (msgSize < 0) {
    QW_SCH_TASK_ELOG("tSerializeSTaskDropReq failed, msgSize:%d", msgSize);
    rpcFreeCont(msg);
    QW_ERR_RET(msgSize);
  }

  SRpcMsg pNewMsg = {
      .msgType = TDMT_SCH_DROP_TASK,
      .pCont = msg,
      .contLen = msgSize,
      .code = 0,
      .info = *pConn,
  };

  int32_t code = tmsgPutToQueue(&mgmt->msgCb, FETCH_QUEUE, &pNewMsg);
  if (TSDB_CODE_SUCCESS != code) {
    QW_SCH_TASK_ELOG("put drop task msg to queue failed, vgId:%d, code:%s", mgmt->nodeId, tstrerror(code));
    QW_ERR_RET(code);
  }

  QW_SCH_TASK_DLOG("drop task msg put to queue, vgId:%d", mgmt->nodeId);

  return TSDB_CODE_SUCCESS;
}

int32_t qwBuildAndSendCQueryMsg(QW_FPARAMS_DEF, SRpcHandleInfo *pConn, int32_t taskType) {
  return qwBuildAndSendParaCQueryMsg(QW_FPARAMS(), pConn, taskType, 0, 1);
}

int32_t qwBuildAndSendParaCQueryMsg(QW_FPARAMS_DEF, SRpcHandleInfo *pConn, int32_t taskType, int32_t paraId,
                                     uint64_t paraGeneration) {
  SQueryContinueReq *req = (SQueryContinueReq *)rpcMallocCont(sizeof(SQueryContinueReq));
  if (NULL == req) {
    QW_SCH_TASK_ELOG("rpcMallocCont %d failed", (int32_t)sizeof(SQueryContinueReq));
    QW_ERR_RET(terrno);
  }

  req->header.vgId = mgmt->nodeId;
  req->sId = sId;
  req->queryId = qId;
  req->clientId = cId;
  req->taskId = tId;
  req->execId = eId;
  req->taskType = taskType;
  req->paraId = paraId;
  req->paraGeneration = paraGeneration;

  SRpcMsg pNewMsg = {
      .msgType = TDMT_SCH_QUERY_CONTINUE,
      .pCont = req,
      .contLen = sizeof(SQueryContinueReq),
      .code = 0,
      .info = *pConn,
  };
  pNewMsg.info.qId = (int64_t)qId;

  int32_t code = tmsgPutToQueue(&mgmt->msgCb, QUERY_QUEUE, &pNewMsg);
  if (TSDB_CODE_SUCCESS != code) {
    QW_SCH_TASK_ELOG("put query continue msg to queue failed, vgId:%d, code:%s", mgmt->nodeId, tstrerror(code));
    QW_ERR_RET(code);
  }

  QW_SCH_TASK_DLOG("query continue msg put to queue, vgId:%d", mgmt->nodeId);

  return TSDB_CODE_SUCCESS;
}

int32_t qwRegisterQueryBrokenLinkArg(QW_FPARAMS_DEF, SRpcHandleInfo *pConn) {
  STaskDropReq qMsg;
  qMsg.header.vgId = mgmt->nodeId;
  qMsg.header.contLen = 0;
  qMsg.sId = sId;
  qMsg.queryId = qId;
  qMsg.clientId = cId;
  qMsg.taskId = tId;
  qMsg.refId = rId;
  qMsg.execId = eId;
  
  int32_t msgSize = tSerializeSTaskDropReq(NULL, 0, &qMsg);
  if (msgSize < 0) {
    QW_SCH_TASK_ELOG("tSerializeSTaskDropReq get size, msgSize:%d", msgSize);
    QW_ERR_RET(msgSize);
  }
  
  void *msg = rpcMallocCont(msgSize);
  if (NULL == msg) {
    QW_SCH_TASK_ELOG("rpcMallocCont %d failed", msgSize);
    QW_ERR_RET(terrno);
  }

  msgSize = tSerializeSTaskDropReq(msg, msgSize, &qMsg);
  if (msgSize < 0) {
    QW_SCH_TASK_ELOG("tSerializeSTaskDropReq failed, msgSize:%d", msgSize);
    rpcFreeCont(msg);
    QW_ERR_RET(msgSize);
  }

  SRpcMsg brokenMsg = {
      .msgType = TDMT_SCH_DROP_TASK,
      .pCont = msg,
      .contLen = msgSize,
      .code = TSDB_CODE_RPC_BROKEN_LINK,
      .info = *pConn,
  };

  tmsgRegisterBrokenLinkArg(&brokenMsg);

  return TSDB_CODE_SUCCESS;
}

int32_t qwRegisterHbBrokenLinkArg(SQWorker *mgmt, uint64_t clientId, SRpcHandleInfo *pConn) {
  SSchedulerHbReq req = {0};
  req.header.vgId = mgmt->nodeId;
  req.clientId = clientId;

  int32_t msgSize = tSerializeSSchedulerHbReq(NULL, 0, &req);
  if (msgSize < 0) {
    QW_SCH_ELOG("tSerializeSSchedulerHbReq hbReq failed, size:%d", msgSize);
    QW_ERR_RET(msgSize);
  }
  void *msg = rpcMallocCont(msgSize);
  if (NULL == msg) {
    QW_SCH_ELOG("calloc %d failed", msgSize);
    QW_ERR_RET(terrno);
  }

  msgSize = tSerializeSSchedulerHbReq(msg, msgSize, &req);
  if (msgSize < 0) {
    QW_SCH_ELOG("tSerializeSSchedulerHbReq hbReq failed, size:%d", msgSize);
    rpcFreeCont(msg);
    QW_ERR_RET(msgSize);
  }

  SRpcMsg brokenMsg = {
      .msgType = TDMT_SCH_QUERY_HEARTBEAT,
      .pCont = msg,
      .contLen = msgSize,
      .code = TSDB_CODE_RPC_BROKEN_LINK,
      .info = *pConn,
  };

  tmsgRegisterBrokenLinkArg(&brokenMsg);

  return TSDB_CODE_SUCCESS;
}

int32_t qWorkerPreprocessQueryMsg(void *qWorkerMgmt, SRpcMsg *pMsg, bool chkGrant, int32_t* qType) {
  if (NULL == qWorkerMgmt || NULL == pMsg) {
    QW_ERR_RET(TSDB_CODE_QRY_INVALID_INPUT);
  }

  int32_t       code = 0;
  SQWorker     *mgmt = (SQWorker *)qWorkerMgmt;
  SSubQueryMsg  msg = {0};
  // The parallel preprocess path (paraPreprocessEnabled) retains the plan for
  // qwSavePreprocessedPlan; skipping the message here would leave it without a plan.
  uint32_t skip = TSDB_SUBQ_DEC_SKIP_ENDPOINTS;
  if (!(qDebugFlag & DEBUG_DEBUG)) skip |= TSDB_SUBQ_DEC_SKIP_SQL;
  if (tDeserializeSSubQueryMsgExt(pMsg->pCont, pMsg->contLen, &msg, skip) < 0) {
    QW_ELOG("tDeserializeSSubQueryMsg failed, contLen:%d", pMsg->contLen);
    QW_ERR_RET(TSDB_CODE_QRY_INVALID_INPUT);
  }
  if ((pMsg->msgType == TDMT_SCH_CQ_QUERY) != (msg.cqMode == CQ_QUERY_MODE_DISPATCH)) {
    tFreeSSubQueryMsg(&msg);
    QW_ERR_RET(TSDB_CODE_TMQ_CQ_STALE_STATE);
  }
  if ((code = qWorkerValidateCqQuery(mgmt, &msg)) != TSDB_CODE_SUCCESS) {
    tFreeSSubQueryMsg(&msg);
    QW_ERR_RET(code);
  }

  if (chkGrant) {
    if ((!TEST_SHOW_REWRITE_MASK(msg.msgMask))) {
      if ((code = taosGranted(TSDB_GRANT_ALL)) < 0) {
        QW_ELOG("query failed cause of grant expired, msgMask:%d", msg.msgMask);
        tFreeSSubQueryMsg(&msg);
        QW_ERR_RET(code);
      }
      if ((TEST_VIEW_MASK(msg.msgMask)) && ((code = taosGranted(TSDB_GRANT_VIEW)) < 0)) {
        QW_ELOG("query failed cause of view grant expired, msgMask:%d", msg.msgMask);
        tFreeSSubQueryMsg(&msg);
        QW_ERR_RET(code);
      }
      if ((TEST_AUDIT_MASK(msg.msgMask)) && ((code = taosGranted(TSDB_GRANT_AUDIT)) < 0)) {
        QW_ELOG("query failed cause of audit grant expired, msgMask:%d", msg.msgMask);
        tFreeSSubQueryMsg(&msg);
        QW_ERR_RET(code);
      }
    }
  }

  uint64_t sId = msg.sId;
  uint64_t qId = msg.queryId;
  uint64_t cId = msg.clientId;
  uint64_t tId = msg.taskId;
  int64_t  rId = msg.refId;
  int32_t  eId = msg.execId;

  *qType = msg.taskType;  // task type: TASK_TYPE_HQUERY or TASK_TYPE_QUERY

  SQWMsg qwMsg = {
      .msgType = pMsg->msgType, .msg = msg.msg, .msgLen = msg.msgLen, .connInfo = pMsg->info, .msgMask = msg.msgMask, .subQType = msg.subQType};
  qwMsg.pCorrelation = &msg.correlation;
  qwMsg.pCorrelationParamDefs = msg.pCorrelationParamDefs;
  qwMsg.pCorrelationParamValues = msg.pCorrelationParamValues;
  qwMsg.pCorrelationTemplates = msg.pCorrelationTemplates;
  qwMsg.correlationTemplatesLen = msg.correlationTemplatesLen;
  qwMsg.pCorrelationTimeInit = msg.pCorrelationTimeInit;
  qwMsg.correlationTimeInitLen = msg.correlationTimeInitLen;
  qwMsg.pCorrelationNodeList = msg.pCorrelationNodeList;
  qwMsg.txnId = msg.txnId;
  qwMsg.firstDayOfWeek = msg.firstDayOfWeek;
  qwMsg.cqMode = msg.cqMode;
  qwMsg.cqVersion = msg.cqVersion;
  qwMsg.cqStartupId = msg.cqStartupId;
  qwMsg.cqOriginalMsgType = msg.cqOriginalMsgType;
  qwMsg.msgInfo.paraOutputShardsCapable = msg.paraOutputShardsCapable;
  qwMsg.msgInfo.paraPreprocessEnabled = msg.paraPreprocessEnabled;
  qwMsg.msgInfo.fetchWindow = msg.fetchWindow;
  pMsg->info.qId = (int64_t)qId;

  qwMsg.hasSubEndpoints = msg.hasSubEndpoints;

  QW_SCH_TASK_DLOG("prerocessQuery start, handle:%p, SQL:%s", pMsg->info.handle, msg.sql ? msg.sql : "");
  code = qwPreprocessQuery(QW_FPARAMS(), &qwMsg);
  QW_SCH_TASK_DLOG("prerocessQuery end, handle:%p, code:%x", pMsg->info.handle, code);

  tFreeSSubQueryMsg(&msg);

  return code;
}

int32_t qWorkerAbortPreprocessQueryMsg(void *qWorkerMgmt, SRpcMsg *pMsg) {
  if (NULL == qWorkerMgmt || NULL == pMsg) {
    QW_ERR_RET(TSDB_CODE_QRY_INVALID_INPUT);
  }

  int32_t       code = 0;
  SQWorker     *mgmt = (SQWorker *)qWorkerMgmt;
  SSubQueryMsg msg = {0};
  if (tDeserializeSSubQueryMsgExt(pMsg->pCont, pMsg->contLen, &msg, TSDB_SUBQ_DEC_SKIP_ALL) < 0) {
    QW_ELOG("tDeserializeSSubQueryMsg failed, contLen:%d", pMsg->contLen);
    QW_ERR_RET(TSDB_CODE_QRY_INVALID_INPUT);
  }
  if ((pMsg->msgType == TDMT_SCH_CQ_QUERY) != (msg.cqMode == CQ_QUERY_MODE_DISPATCH)) {
    tFreeSSubQueryMsg(&msg);
    QW_ERR_RET(TSDB_CODE_TMQ_CQ_STALE_STATE);
  }
  code = qWorkerValidateCqQuery(mgmt, &msg);
  if (code != TSDB_CODE_SUCCESS) {
    tFreeSSubQueryMsg(&msg);
    QW_ERR_RET(code);
  }

  uint64_t sId = msg.sId;
  uint64_t qId = msg.queryId;
  uint64_t cId = msg.clientId;
  uint64_t tId = msg.taskId;
  int64_t  rId = msg.refId;
  int32_t  eId = msg.execId;

  QW_SCH_TASK_DLOG("Abort prerocessQuery start, handle:%p", pMsg->info.handle);
  code = qwAbortPrerocessQuery(QW_FPARAMS());
  QW_SCH_TASK_DLOG("Abort prerocessQuery end, handle:%p, code:%x", pMsg->info.handle, code);

  tFreeSSubQueryMsg(&msg);

  return TSDB_CODE_SUCCESS;
}

int32_t qWorkerProcessQueryMsg(void *node, void *qWorkerMgmt, SRpcMsg *pMsg, int64_t ts) {
  if (NULL == node || NULL == qWorkerMgmt || NULL == pMsg) {
    QW_ERR_RET(TSDB_CODE_QRY_INVALID_INPUT);
  }

  int32_t       code = 0;
  SQWorker     *mgmt = (SQWorker *)qWorkerMgmt;

  QW_ERR_RET(qwUpdateTimeInQueue(mgmt, ts, QUERY_QUEUE));
  QW_STAT_INC(mgmt->stat.msgStat.queryProcessed, 1);

  SSubQueryMsg  msg = {0};
  if (tDeserializeSSubQueryMsg(pMsg->pCont, pMsg->contLen, &msg) < 0) {
    QW_ELOG("tDeserializeSSubQueryMsg failed, contLen:%d", pMsg->contLen);
    QW_ERR_RET(TSDB_CODE_QRY_INVALID_INPUT);
  }
  if ((pMsg->msgType == TDMT_SCH_CQ_QUERY) != (msg.cqMode == CQ_QUERY_MODE_DISPATCH)) {
    tFreeSSubQueryMsg(&msg);
    QW_ERR_RET(TSDB_CODE_TMQ_CQ_STALE_STATE);
  }
  code = qWorkerValidateCqQuery(mgmt, &msg);
  if (code != TSDB_CODE_SUCCESS) {
    tFreeSSubQueryMsg(&msg);
    QW_ERR_RET(code);
  }

  uint64_t sId = msg.sId;
  uint64_t qId = msg.queryId;
  uint64_t cId = msg.clientId;
  uint64_t tId = msg.taskId;
  int64_t  rId = msg.refId;
  int32_t  eId = msg.execId;

  SQWMsg qwMsg = {.node = node, .msg = msg.msg, .msgLen = msg.msgLen, .connInfo = pMsg->info, .msgType = pMsg->msgType, .code = pMsg->code, .subEndPoints = &msg.subEndPoints};
  qwMsg.pCorrelation = &msg.correlation;
  qwMsg.pCorrelationParamDefs = msg.pCorrelationParamDefs;
  qwMsg.pCorrelationParamValues = msg.pCorrelationParamValues;
  qwMsg.pCorrelationTemplates = msg.pCorrelationTemplates;
  qwMsg.correlationTemplatesLen = msg.correlationTemplatesLen;
  qwMsg.pCorrelationTimeInit = msg.pCorrelationTimeInit;
  qwMsg.correlationTimeInitLen = msg.correlationTimeInitLen;
  qwMsg.pCorrelationNodeList = msg.pCorrelationNodeList;
  qwMsg.txnId = msg.txnId;
  qwMsg.firstDayOfWeek = msg.firstDayOfWeek;
  qwMsg.cqMode = msg.cqMode;
  qwMsg.cqVersion = msg.cqVersion;
  qwMsg.cqStartupId = msg.cqStartupId;
  qwMsg.cqOriginalMsgType = msg.cqOriginalMsgType;
  qwMsg.msgInfo.explain = msg.explain;
  qwMsg.msgInfo.taskType = msg.taskType;
  qwMsg.msgInfo.needFetch = msg.needFetch;
  qwMsg.msgInfo.compressMsg = msg.compress;
  qwMsg.msgInfo.paraOutputShardsCapable = msg.paraOutputShardsCapable;
  qwMsg.msgInfo.paraPreprocessEnabled = msg.paraPreprocessEnabled;
  qwMsg.msgInfo.fetchWindow = msg.fetchWindow;

  // batch meta txn: propagate txnId to SReadHandle for same-txn visibility
  if (node && msg.txnId > 0) {
    ((SReadHandle *)node)->txnId = msg.txnId;
  }

  QW_SCH_TASK_DLOG("processQuery start, node:%p, type:%s, compress:%d, handle:%p, SQL:%s, code:0x%x, subEndPointsNum:%d", 
    node, TMSG_INFO(pMsg->msgType), msg.compress, pMsg->info.handle, msg.sql, qwMsg.code, (int32_t)taosArrayGetSize(*qwMsg.subEndPoints));

  code = qwProcessQuery(QW_FPARAMS(), &qwMsg, msg.sql);
  msg.sql = NULL;

  QW_SCH_TASK_DLOG("processQuery end, node:%p, code:%x", node, code);
  tFreeSSubQueryMsg(&msg);

  return TSDB_CODE_SUCCESS;
}

int32_t qWorkerProcessCQueryMsg(void *node, void *qWorkerMgmt, SRpcMsg *pMsg, int64_t ts) {
  if (NULL == node || NULL == qWorkerMgmt || NULL == pMsg) {
    QW_ERR_RET(TSDB_CODE_QRY_INVALID_INPUT);
  }

  int32_t            code = 0;
  int8_t             status = 0;
  bool               queryDone = false;
  SQueryContinueReq *msg = (SQueryContinueReq *)pMsg->pCont;
  bool               needStop = false;
  SQWTaskCtx        *handles = NULL;
  SQWorker          *mgmt = (SQWorker *)qWorkerMgmt;

  QW_ERR_RET(qwUpdateTimeInQueue(mgmt, ts, QUERY_QUEUE));
  QW_STAT_INC(mgmt->stat.msgStat.cqueryProcessed, 1);

  if (NULL == msg || pMsg->contLen < sizeof(*msg)) {
    QW_ELOG("invalid cquery msg, msg:%p, msgLen:%d", msg, pMsg->contLen);
    QW_ERR_RET(TSDB_CODE_QRY_INVALID_INPUT);
  }

  uint64_t sId = msg->sId;
  uint64_t qId = msg->queryId;
  uint64_t cId = msg->clientId;
  uint64_t tId = msg->taskId;
  int64_t  rId = 0;
  int32_t  eId = msg->execId;

  SQWMsg qwMsg = {.node = node,
                  .msg = NULL,
                  .msgLen = 0,
                  .connInfo = pMsg->info,
                  .paraId = msg->paraId,
                  .paraGeneration = msg->paraGeneration};

  QW_SCH_TASK_DLOG("processCQuery start, node:%p, handle:%p", node, pMsg->info.handle);

  code = qwProcessCQuery(QW_FPARAMS(), &qwMsg);

  QW_SCH_TASK_DLOG("processCQuery end, node:%p, code:0x%x", node, code);

  return TSDB_CODE_SUCCESS;
}

int32_t qWorkerProcessFetchMsg(void *node, void *qWorkerMgmt, SRpcMsg *pMsg, int64_t ts) {
  if (NULL == node || NULL == qWorkerMgmt || NULL == pMsg || NULL == pMsg->pCont ||
      pMsg->contLen < (int32_t)sizeof(SMsgHead)) {
    qError("%s invalid fetch message, node:%p mgmt:%p msg:%p content:%p len:%d", __func__, node, qWorkerMgmt,
           pMsg, NULL == pMsg ? NULL : pMsg->pCont, NULL == pMsg ? 0 : pMsg->contLen);
    return TSDB_CODE_QRY_INVALID_INPUT;
  }

  SResFetchReq req = {0};
  SQWorker     *mgmt = (SQWorker *)qWorkerMgmt;

  QW_ERR_RET(qwUpdateTimeInQueue(mgmt, ts, FETCH_QUEUE));
  QW_STAT_INC(mgmt->stat.msgStat.fetchProcessed, 1);

  if (tDeserializeSResFetchReq(pMsg->pCont, pMsg->contLen, &req) < 0) {
    QW_ELOG("tDeserializeSResFetchReq %d failed", pMsg->contLen);
    QW_ERR_RET(TSDB_CODE_QRY_INVALID_INPUT);
  }
  if ((pMsg->msgType == TDMT_SCH_CQ_FETCH) != (req.cqMode == CQ_QUERY_MODE_DISPATCH)) {
    tDestroySResFetchReq(&req);
    QW_ERR_RET(TSDB_CODE_TMQ_CQ_STALE_STATE);
  }
  int32_t validateCode = qWorkerValidateCqFetch(mgmt, &req);
  if (validateCode != TSDB_CODE_SUCCESS) {
    tDestroySResFetchReq(&req);
    QW_ERR_RET(validateCode);
  }

  uint64_t sId = req.sId;
  uint64_t qId = req.queryId;
  uint64_t cId = req.clientId;
  uint64_t tId = req.taskId;
  int64_t  rId = 0;
  int32_t  eId = req.execId;

  SQWMsg qwMsg = {.req = &req, .node = node, .msg = req.pOpParam, .msgLen = 0, .connInfo = pMsg->info, .msgType = pMsg->msgType};
  req.pOpParam = NULL;

  if (req.phase2Rescan) {
    SQWTaskCtx *ctx = NULL;
    int32_t rcode = qwAcquireTaskCtx(QW_FPARAMS(), &ctx);
    if (rcode != TSDB_CODE_SUCCESS || NULL == ctx) {
      // Not silently ignored: without this log a lost rescan is undiagnosable.
      QW_TASK_WLOG("phase2Rescan fetch failed to acquire task ctx since %s, drop the op param",
                   TSDB_CODE_SUCCESS == rcode ? "ctx is null" : tstrerror(rcode));
      // qwMsg owns the decoded param; qwProcessFetch skips cleanup once msg is NULL.
      qDestroyOperatorParam(qwMsg.msg);
      qwMsg.msg = NULL;
    } else {
      // Only two-pass origin tasks (kept alive past phase-1 EOF via noQuickFree) may be
      // re-armed. Anything else: drop the op param explicitly -- passing it through would
      // let qwProcessFetch's generic STEP_DONE branch (qwUpdateTaskOperatorParamFromMsg)
      // apply the two-pass rescan TableScan params to a non-two-pass task.
      if (NULL == qwMsg.msg) {
        // The coordinator always builds the flag and the rescan param together; a
        // param-less phase2Rescan fetch is an invalid combination. Arming the pending
        // flag here would misroute a later param-carrying fetch on this task into
        // qwStartTwoPassRescanExec -- leave it disarmed; the fetch falls through to the
        // normal path.
        QW_TASK_WLOG_E("phase2Rescan fetch without operator param, not arming the rescan");
      } else if (atomic_load_8(&ctx->noQuickFree)) {
        atomic_store_8(&ctx->phase2RescanPending,
                       true);  // picked up by qwProcessFetch's qwStartTwoPassRescanExec
      } else {
        QW_TASK_WLOG_E("phase2Rescan fetch on a task without noQuickFree, drop the op param");
        qDestroyOperatorParam(qwMsg.msg);
        qwMsg.msg = NULL;
      }
      qwReleaseTaskCtx(mgmt, ctx);
    }
  }

  QW_SCH_TASK_DLOG("processFetch start, node:%p, handle:%p", node, pMsg->info.handle);

  int32_t code = qwProcessFetch(QW_FPARAMS(), &qwMsg);

  QW_SCH_TASK_DLOG("processFetch end, node:%p, code:%x", node, code);

  tDestroySResFetchReq(&req);

  return TSDB_CODE_SUCCESS;
}

int32_t qWorkerProcessRspMsg(void *node, void *qWorkerMgmt, SRpcMsg *pMsg, SEpSet *pEpSet, int64_t ts) {
  SQWorker *mgmt = (SQWorker *)qWorkerMgmt;
  if (mgmt) {
    QW_ERR_RET(qwUpdateTimeInQueue(mgmt, ts, FETCH_QUEUE));
    QW_STAT_INC(mgmt->stat.msgStat.rspProcessed, 1);
  }

  qProcessRspMsg(NULL, pMsg, pEpSet);
  pMsg->pCont = NULL;
  return TSDB_CODE_SUCCESS;
}

int32_t qWorkerProcessCqCapabilityMsg(void *node, void *qWorkerMgmt, SRpcMsg *pMsg,
                                      int8_t nodeType, int32_t nodeId) {
  (void)node;
  if (qWorkerMgmt == NULL || pMsg == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  SQWorker *mgmt = qWorkerMgmt;

  SCqWorkerCapabilityReq request = {0};
  int32_t code = tDeserializeSCqWorkerCapabilityReq(pMsg->pCont, pMsg->contLen, &request);
  if (code != TSDB_CODE_SUCCESS) {
    QW_ELOG("failed to decode CQ capability request, len:%d, code:%s", pMsg->contLen, tstrerror(code));
  }
  if (code == TSDB_CODE_SUCCESS &&
      (request.nodeType != nodeType ||
       (request.nodeId != 0 && request.nodeId != nodeId))) {
    QW_ELOG("CQ capability target mismatch, request type:%d id:%d, local type:%d id:%d", request.nodeType,
            request.nodeId, nodeType, nodeId);
    code = TSDB_CODE_TMQ_CQ_STALE_STATE;
  }

  SCqWorkerCapabilityRsp response = {0};
  if (code == TSDB_CODE_SUCCESS) {
    code = qWorkerGetCqCapability(qWorkerMgmt, nodeType, nodeId, request.requiredCapabilities, &response);
    if (code != TSDB_CODE_SUCCESS) {
      QW_ELOG("failed to build CQ capability, code:%s", tstrerror(code));
    }
  }
  if (code != TSDB_CODE_SUCCESS) {
    response.protocolVersion = CQ_PROTOCOL_VERSION;
    response.nodeType = nodeType;
    response.nodeId = nodeId;
    response.startupId = qWorkerGetCqStartupIdFor(qWorkerMgmt);
    response.capabilities = 0;
  }

  int32_t rspLen = tSerializeSCqWorkerCapabilityRsp(NULL, 0, &response);
  void   *rspBody = NULL;
  if (rspLen > 0) {
    rspBody = rpcMallocCont(rspLen);
    if (rspBody == NULL) {
      rspLen = terrno;
    } else {
      rspLen = tSerializeSCqWorkerCapabilityRsp(rspBody, rspLen, &response);
      if (rspLen < 0) {
        rpcFreeCont(rspBody);
        rspBody = NULL;
      }
    }
  }

  SRpcMsg rsp = {
      .msgType = pMsg->msgType + 1,
      .pCont = rspBody,
      .contLen = rspLen > 0 ? rspLen : 0,
      .code = code,
      .info = pMsg->info,
  };
  tmsgSendRsp(&rsp);
  QW_DLOG("CQ capability probed, nodeType:%d, nodeId:%d, startupId:%" PRId64 ", code:%s",
          nodeType, nodeId, response.startupId, tstrerror(code));
  return TSDB_CODE_ACTION_IN_PROGRESS;
}

#if 0
int32_t qWorkerProcessCancelMsg(void *node, void *qWorkerMgmt, SRpcMsg *pMsg, int64_t ts) {
  if (NULL == node || NULL == qWorkerMgmt || NULL == pMsg) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }

  SQWorker       *mgmt = (SQWorker *)qWorkerMgmt;
  int32_t         code = 0;
  STaskCancelReq *msg = pMsg->pCont;

  QW_ERR_RET(qwUpdateTimeInQueue(mgmt, ts, FETCH_QUEUE));
  QW_STAT_INC(mgmt->stat.msgStat.cancelProcessed, 1);

  if (NULL == msg || pMsg->contLen < sizeof(*msg)) {
    qError("invalid task cancel msg");
    QW_ERR_RET(TSDB_CODE_QRY_INVALID_INPUT);
  }

  msg->sId = be64toh(msg->sId);
  msg->queryId = be64toh(msg->queryId);
  msg->clientId = be64toh(msg->clientId);
  msg->taskId = be64toh(msg->taskId);
  msg->refId = be64toh(msg->refId);
  msg->execId = ntohl(msg->execId);

  uint64_t sId = msg->sId;
  uint64_t qId = msg->queryId;
  uint64_t cId = msg->clientId;
  uint64_t tId = msg->taskId;
  int64_t  rId = msg->refId;
  int32_t  eId = msg->execId;

  SQWMsg qwMsg = {.node = node, .msg = NULL, .msgLen = 0, .connInfo = pMsg->info};

  // QW_ERR_JRET(qwCancelTask(qWorkerMgmt, msg->sId, msg->queryId, msg->taskId));

_return:

  QW_ERR_RET(qwBuildAndSendCancelRsp(&qwMsg.connInfo, code));
  QW_SCH_TASK_DLOG("cancel rsp send, handle:%p, code:%x - %s", qwMsg.connInfo.handle, code, tstrerror(code));

  return TSDB_CODE_SUCCESS;
}
#endif

int32_t qWorkerProcessDropMsg(void *node, void *qWorkerMgmt, SRpcMsg *pMsg, int64_t ts) {
  if (NULL == node || NULL == qWorkerMgmt || NULL == pMsg) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }

  int32_t       code = 0;
  SQWorker     *mgmt = (SQWorker *)qWorkerMgmt;

  QW_ERR_RET(qwUpdateTimeInQueue(mgmt, ts, FETCH_QUEUE));
  QW_STAT_INC(mgmt->stat.msgStat.dropProcessed, 1);

  STaskDropReq  msg = {0};
  if (tDeserializeSTaskDropReq(pMsg->pCont, pMsg->contLen, &msg) < 0) {
    QW_ELOG("tDeserializeSTaskDropReq failed, contLen:%d", pMsg->contLen);
    QW_ERR_RET(TSDB_CODE_QRY_INVALID_INPUT);
  }

  uint64_t sId = msg.sId;
  uint64_t qId = msg.queryId;
  uint64_t cId = msg.clientId;
  uint64_t tId = msg.taskId;
  int64_t  rId = msg.refId;
  int32_t  eId = msg.execId;

  SQWMsg qwMsg = {.node = node, .msg = NULL, .msgLen = 0, .code = pMsg->code, .connInfo = pMsg->info};

  if (TSDB_CODE_RPC_BROKEN_LINK == pMsg->code) {
    QW_SCH_TASK_DLOG("receive drop task due to network broken, error:%s", tstrerror(pMsg->code));
  }

  QW_SCH_TASK_DLOG("processDrop start, node:%p, handle:%p", node, pMsg->info.handle);

  code = qwProcessDrop(QW_FPARAMS(), &qwMsg);

  QW_SCH_TASK_DLOG("processDrop end, node:%p, code:%x", node, code);

  return TSDB_CODE_SUCCESS;
}

int32_t qWorkerProcessNotifyMsg(void *node, void *qWorkerMgmt, SRpcMsg *pMsg, int64_t ts) {
  if (NULL == node || NULL == qWorkerMgmt || NULL == pMsg) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }

  int32_t       code = 0;
  SQWorker     *mgmt = (SQWorker *)qWorkerMgmt;

  QW_ERR_RET(qwUpdateTimeInQueue(mgmt, ts, FETCH_QUEUE));
  QW_STAT_INC(mgmt->stat.msgStat.notifyProcessed, 1);

  STaskNotifyReq  msg = {0};
  if (tDeserializeSTaskNotifyReq(pMsg->pCont, pMsg->contLen, &msg) < 0) {
    QW_ELOG("tDeserializeSTaskNotifyReq failed, contLen:%d", pMsg->contLen);
    QW_ERR_RET(TSDB_CODE_QRY_INVALID_INPUT);
  }

  uint64_t sId = msg.sId;
  uint64_t qId = msg.queryId;
  uint64_t cId = msg.clientId;
  uint64_t tId = msg.taskId;
  int64_t  rId = msg.refId;
  int32_t  eId = msg.execId;

  SQWMsg qwMsg = {.node = node,
                  .msg = NULL,
                  .msgLen = 0,
                  .code = pMsg->code,
                  .connInfo = pMsg->info,
                  .msgType = msg.type,
                  .paraSetVersion = msg.paraSetVersion,
                  .pNewInputShards = msg.pNewInputShards,
                  .pRetireParaIds = msg.pRetireParaIds};

  QW_SCH_TASK_DLOG("processNotify start, node:%p, handle:%p", node, pMsg->info.handle);

  code = qwProcessNotify(QW_FPARAMS(), &qwMsg);
  tFreeSTaskNotifyReq(&msg);

  QW_SCH_TASK_DLOG("processNotify end, node:%p, code:%x", node, code);

  /* A scheduler fence is not best-effort once it reaches the worker.  Return
   * the actual processing result so the notify RPC is an acknowledgement of
   * the cancellation request rather than an unconditional success response. */
  return code;
}


int32_t qWorkerProcessHbMsg(void *node, void *qWorkerMgmt, SRpcMsg *pMsg, int64_t ts) {
  if (NULL == node || NULL == qWorkerMgmt || NULL == pMsg) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }

  int32_t         code = 0;
  SSchedulerHbReq req = {0};
  SQWorker       *mgmt = (SQWorker *)qWorkerMgmt;
  uint64_t        clientId = 0;

  QW_ERR_RET(qwUpdateTimeInQueue(mgmt, ts, FETCH_QUEUE));
  QW_STAT_INC(mgmt->stat.msgStat.hbProcessed, 1);

  if (NULL == pMsg->pCont) {
    QW_ELOG("invalid hb msg, msg:%p, msgLen:%d", pMsg->pCont, pMsg->contLen);
    QW_ERR_RET(TSDB_CODE_QRY_INVALID_INPUT);
  }

  if (tDeserializeSSchedulerHbReq(pMsg->pCont, pMsg->contLen, &req)) {
    QW_ELOG("invalid hb msg, msg:%p, msgLen:%d", pMsg->pCont, pMsg->contLen);
    tFreeSSchedulerHbReq(&req);
    QW_ERR_RET(TSDB_CODE_QRY_INVALID_INPUT);
  }

  clientId = req.clientId;

  SQWMsg   qwMsg = {.node = node, .msg = NULL, .msgLen = 0, .code = pMsg->code, .connInfo = pMsg->info};
  if (TSDB_CODE_RPC_BROKEN_LINK == pMsg->code) {
    QW_SCH_DLOG("receive Hb msg due to network broken, error:%s", tstrerror(pMsg->code));
  }

  QW_SCH_DLOG("processHb start, node:%p, handle:%p", node, pMsg->info.handle);

  code = qwProcessHb(mgmt, &qwMsg, &req);

  QW_SCH_DLOG("processHb end, node:%p, code:%x", node, code);

  return TSDB_CODE_SUCCESS;
}

int32_t qWorkerProcessDeleteMsg(void *node, void *qWorkerMgmt, SRpcMsg *pMsg, SDeleteRes *pRes) {
  if (NULL == node || NULL == qWorkerMgmt || NULL == pMsg) {
    QW_ERR_RET(TSDB_CODE_QRY_INVALID_INPUT);
  }

  int32_t     code = 0;
  SVDeleteReq req = {0};
  SQWorker   *mgmt = (SQWorker *)qWorkerMgmt;

  QW_STAT_INC(mgmt->stat.msgStat.deleteProcessed, 1);

  QW_ERR_RET(tDeserializeSVDeleteReq(pMsg->pCont, pMsg->contLen, &req));

  uint64_t sId = req.sId;
  uint64_t qId = req.queryId;
  uint64_t cId = req.clientId;
  uint64_t tId = req.taskId;
  int64_t  rId = 0;
  int32_t  eId = -1;
  pRes->source = req.source;
  pRes->secureDelete = req.secureDelete;

  SQWMsg qwMsg = {.node = node, .msg = req.msg, .msgLen = req.phyLen, .connInfo = pMsg->info};
  QW_SCH_TASK_DLOG("processDelete start, node:%p, handle:%p, sql:%s", node, pMsg->info.handle, req.sql);
  taosMemoryFreeClear(req.sql);

  QW_ERR_JRET(qwProcessDelete(QW_FPARAMS(), &qwMsg, pRes));

  taosMemoryFreeClear(req.msg);
  QW_SCH_TASK_DLOG("processDelete end, node:%p", node);

_return:

  QW_RET(code);
}
