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

#include "dataSinkMgt.h"
#include "executor.h"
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
#if defined(BUILD_TEST)
#include "ttestgate.h"
#endif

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

static int32_t qwDecodeCorrelationTemplates(const SQWMsg* pMsg, SNodeListNode** ppTemplates);
static int32_t qwDecodeCorrelationTimeInit(const SQWMsg* pMsg, SNode** ppNode);

// Caller holds ctx->lock. EOF only ends data production; the query/fetch owners
// must leave their phases before the sink can be destroyed. The last owner to
// leave performs deferred cleanup under the same lock used for phase admission.
static void qwFreeCompletedSink(QW_FPARAMS_DEF, SQWTaskCtx *ctx) {
  if (!atomic_load_8((int8_t *)&ctx->queryEnd) || qwKeepTaskAlive(ctx) || !ctx->sinkHandle) {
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
  qwFreeSinkHandle(ctx);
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

  QW_RET(TSDB_CODE_SUCCESS);
}

int32_t qwHandleTaskComplete(QW_FPARAMS_DEF, SQWTaskCtx *ctx) {
  qTaskInfo_t taskHandle = ctx->taskHandle;
  int32_t     code = TSDB_CODE_SUCCESS;

  ctx->queryExecDone = true;

  if ((TASK_TYPE_QUERY == ctx->taskType || TASK_TYPE_HQUERY == ctx->taskType) && taskHandle) {
    if (ctx->explain && !ctx->explainRsped) {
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

int32_t qwSendQueryRsp(QW_FPARAMS_DEF, int32_t msgType, SQWTaskCtx *ctx, int32_t rspCode, bool quickRsp) {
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

typedef struct SLocalBlockLease {
  qTaskInfo_t taskHandle;
  int32_t     resultBlockIndex;
  bool        blockIsBorrowed;
} SLocalBlockLease;

static void qwReleaseUnqueuedLocalBlock(SQWTaskCtx* ctx, SSDataBlock* block, bool borrowed, int32_t slot) {
  if (borrowed) {
    blockDataRecycle(block);
  } else if (slot < 0 || qRestoreExecTaskResultBlock(ctx->taskHandle, slot, block) != TSDB_CODE_SUCCESS) {
    blockDataDestroy(block);
  }
}

// Consumes the block on success and failure. A detached executor result returns to its slot on failure.
static int32_t qwPutLocalBlockToSink(SQWTaskCtx* ctx, SSDataBlock* block, bool borrowed, int32_t slot, bool* more) {
  SLocalBlockLease* lease = taosMemoryCalloc(1, sizeof(*lease));
  int32_t code = lease ? TSDB_CODE_SUCCESS : terrno;
  int64_t rows = block->info.rows;
  if (lease) {
    lease->taskHandle = ctx->taskHandle;
    lease->resultBlockIndex = slot;
    lease->blockIsBorrowed = borrowed;
    SInputData input = {.pData = block, .pTask = lease, .blockIsBorrowed = borrowed};
    code = dsPutDataBlock(ctx->sinkHandle, &input, more);
  }
  if (code) {
    taosMemoryFree(lease);
    qwReleaseUnqueuedLocalBlock(ctx, block, borrowed, slot);
  } else {
    qDebug("local data put into sink, task:%p subQType:%d rows:%" PRId64 ", continue:%d",
           ctx->taskHandle, ctx->subQType, rows, *more);
  }
  return code;
}

int32_t qwProcessLocalBlock(SQWTaskCtx* ctx, SSDataBlock* input, bool direct, bool* more) {
  EQWSubQPreprocAction action = QW_SUBQ_PREPROC_PASS;
  SSDataBlock* output = NULL;
  bool owned = false;
  int32_t code = TSDB_CODE_SUCCESS;
  bool outputMore = true;
  bool inputMore = true;
  if (ctx->pSubQPreproc) {
    code = qwSubQPreprocProcess(ctx->pSubQPreproc, input, &action, &output, &owned);
  }
  if (!code && output) {
    code = qwPutLocalBlockToSink(ctx, output, false, -1, &outputMore);
  }
  if (!code && (action == QW_SUBQ_PREPROC_PASS || action == QW_SUBQ_PREPROC_EMIT_AND_PASS)) {
    int32_t slot = -1;
    if (!direct) code = qDetachExecTaskResultBlock(ctx->taskHandle, input, &slot);
    if (!code) code = qwPutLocalBlockToSink(ctx, input, direct, slot, &inputMore);
  } else if (direct) {
    blockDataRecycle(input);
  }
  if (!code && action == QW_SUBQ_PREPROC_EARLY_STOP) ctx->subQEarlyStop = true;
  *more = !code && !ctx->subQEarlyStop && outputMore && inputMore;
  return code;
}

static int32_t qwPutLocalResultBlock(void* param, SSDataBlock* input, bool* more) {
  SQWTaskCtx* ctx = param;
  if (!ctx || !input || !more || !ctx->sinkHandle) QW_ERR_RET(TSDB_CODE_QRY_INVALID_INPUT);
  return qwProcessLocalBlock(ctx, input, true, more);
}

static int32_t qwPutResultBlock(QW_FPARAMS_DEF, SQWTaskCtx* ctx, DataSinkHandle sink, SSDataBlock* block, bool* qcontinue) {
  SInputData input = {.pData = block};
  QW_SINK_ENABLE_MEMPOOL(ctx);
  int32_t code = dsPutDataBlock(sink, &input, qcontinue);
  QW_SINK_DISABLE_MEMPOOL(ctx);
  if (!code) {
    QW_TASK_DLOG("data put into sink, subQType:%d rows:%" PRId64 ", continueExecTask:%d", ctx->subQType,
                 block->info.rows, *qcontinue);
  }
  return code;
}

int32_t qwExecTask(QW_FPARAMS_DEF, SQWTaskCtx *ctx, bool *queryStop, bool processOneBlock) {
  int32_t        code = 0;
  bool           qcontinue = true;
  uint64_t       useconds = 0;
  int32_t        i = 0;
  int32_t        execNum = 0;
  qTaskInfo_t    taskHandle = ctx->taskHandle;
  DataSinkHandle sinkHandle = ctx->sinkHandle;
  SLocalFetch    localFetch = {.handle = mgmt,
                                .localExec = ctx->localExec,
                                .fp = qWorkerProcessLocalFetch,
                                .explainRes = ctx->explainRes};
  bool           localBlockExchange = ctx->localBlockSink;
  localFetch.directBlock = localBlockExchange;
  localFetch.putBlockFp = localBlockExchange ? qwPutLocalResultBlock : NULL;
  localFetch.putBlockParam = localBlockExchange ? ctx : NULL;
  localFetch.continueExec = true;

  if (ctx->queryExecDone) {
    if (queryStop) {
      *queryStop = true;
    }

    return TSDB_CODE_SUCCESS;
  }

  SArray *pResList = taosArrayInit(4, POINTER_BYTES);
  if (NULL == pResList) {
    QW_ERR_RET(terrno);
  }

  bool earlyStop = false;
  if ((QW_IS_SUBQ(ctx) || localBlockExchange || ctx->preprocExchangeChild) && !ctx->dynamicTask && !ctx->pSubQPreproc &&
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
      if (!localBlockExchange) {
        taosEnableMemPoolUsage(ctx->memPoolSession);
      }
      code = qExecTaskOpt(taskHandle, pResList, &useconds, &hasMore, &localFetch, processOneBlock);
      if (!localBlockExchange) {
        taosDisableMemPoolUsage();
      }

      if (localBlockExchange && !localFetch.continueExec) {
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

      if (localBlockExchange) {
        bool more = true;
        QW_ERR_JRET(qwProcessLocalBlock(ctx, pRes, localFetch.directBlock, &more));
        qcontinue = qcontinue && more;
        if (ctx->subQEarlyStop) break;
      } else {
        EQWSubQPreprocAction action = QW_SUBQ_PREPROC_PASS;
        SSDataBlock* output = NULL;
        bool owned = false;
        if (ctx->pSubQPreproc) {
          QW_ERR_JRET(qwSubQPreprocProcess(ctx->pSubQPreproc, pRes, &action, &output, &owned));
          if (action == QW_SUBQ_PREPROC_SKIP) continue;
        }
        if (output) {
          code = qwPutResultBlock(QW_FPARAMS(), ctx, sinkHandle, output, &qcontinue);
          if (owned) blockDataDestroy(output);
        }
        if (!code && (action == QW_SUBQ_PREPROC_PASS || action == QW_SUBQ_PREPROC_EMIT_AND_PASS)) {
          code = qwPutResultBlock(QW_FPARAMS(), ctx, sinkHandle, pRes, &qcontinue);
        }
        earlyStop = action == QW_SUBQ_PREPROC_EARLY_STOP;

        if (code) {
          QW_TASK_ELOG("dsPutDataBlock failed, code:%x - %s", code, tstrerror(code));
          QW_ERR_JRET(code);
        }

        if (earlyStop) break;
      }
    }

    earlyStop = earlyStop || ctx->subQEarlyStop;
    if (earlyStop || (!localBlockExchange && numOfResBlock == 0) || !hasMore) {
      if (!earlyStop && ctx->pSubQPreproc) {
        SSDataBlock* pending = NULL;
        QW_ERR_JRET(qwSubQPreprocFlush(ctx->pSubQPreproc, &pending));
        if (pending) {
          if (localBlockExchange) {
            code = qwPutLocalBlockToSink(ctx, pending, false, -1, &qcontinue);
          } else {
            code = qwPutResultBlock(QW_FPARAMS(), ctx, sinkHandle, pending, &qcontinue);
            blockDataDestroy(pending);
          }
          QW_ERR_JRET(code);
        }
      }
      qwSubQPreprocDestroy(&ctx->pSubQPreproc);
      if (!ctx->dynamicTask) {
        if (numOfResBlock == 0) {
          QW_TASK_DLOG("qExecTask end with empty res, useconds:%" PRIu64, useconds);
        } else {
          QW_TASK_DLOG("qExecTask done, useconds:%" PRIu64, useconds);
        }

        QW_LOCK(QW_WRITE, &ctx->lock);
        code = qwHandleTaskComplete(QW_FPARAMS(), ctx);
        QW_UNLOCK(QW_WRITE, &ctx->lock);
        QW_ERR_JRET(code);
      } else {
        if (numOfResBlock == 0) {
          QW_TASK_DLOG("dyn task qExecTask end with empty res, useconds:%" PRIu64, useconds);
        } else {
          QW_TASK_DLOG("dyn task qExecTask done, useconds:%" PRIu64, useconds);
        }

        ctx->queryExecDone = true;
      }

      QW_SINK_ENABLE_MEMPOOL(ctx);
      dsEndPut(sinkHandle, useconds);
      QW_SINK_DISABLE_MEMPOOL(ctx);

      if (queryStop) {
        *queryStop = true;
      }

      break;
    }

    if (!qcontinue) {
      if (queryStop) {
        *queryStop = true;
      }

      break;
    }

    if (ctx->needFetch && (!ctx->queryRsped) && execNum >= QW_DEFAULT_SHORT_RUN_TIMES) {
      break;
    }

    if ((!ctx->subQuery) && QW_EVENT_RECEIVED(ctx, QW_EVENT_FETCH)) {
      break;
    }

    if (atomic_load_32(&ctx->rspCode)) {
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
    qwFreeTaskHandle(ctx);
  }

  QW_RET(code);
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

static bool qwSinkReturnsLocalBlock(SQWTaskCtx* ctx) {
  return ctx != NULL && ctx->localBlockSink;
}

static int32_t qwGetLocalBlockResFromSink(QW_FPARAMS_DEF, SQWTaskCtx *ctx, int32_t *dataLen, int32_t *pRawDataLen,
                                          void **rspMsg, SOutputData *pOutput) {
  int64_t            len = 0;
  bool               queryEnd = false;
  int32_t            code = TSDB_CODE_SUCCESS;
  SOutputData        output = {0};
  SLocalFetchBlock*  pLocal = NULL;

  *dataLen = 0;
  *pRawDataLen = 0;

  QW_SINK_ENABLE_MEMPOOL(ctx);
  dsGetDataLength(ctx->sinkHandle, &len, NULL, &queryEnd);
  QW_SINK_DISABLE_MEMPOOL(ctx);
  if (len < 0) {
    QW_TASK_ELOG("invalid local block length from data sink, length:%" PRId64, len);
    QW_ERR_JRET(TSDB_CODE_QRY_INVALID_INPUT);
  }
  if (len == 0 && !queryEnd) {
    pOutput->bufStatus = DS_BUF_EMPTY;
    goto _return;
  }

  QW_SINK_ENABLE_MEMPOOL(ctx);
  code = dsGetDataBlock(ctx->sinkHandle, &output);
  QW_SINK_DISABLE_MEMPOOL(ctx);
  if (code != TSDB_CODE_SUCCESS) {
    QW_TASK_ELOG("get local block from data sink failed, code:%x - %s", code, tstrerror(code));
    QW_ERR_JRET(code);
  }

  pLocal = ctx->localExec ? taosMemoryCalloc(1, sizeof(SLocalFetchBlock))
                            : rpcMallocCont(sizeof(SLocalFetchBlock));
  if (pLocal == NULL) {
    bool blockIsBorrowed = output.blockIsBorrowed;
    if (output.pTask != NULL) {
      blockIsBorrowed = ((SLocalBlockLease *)output.pTask)->blockIsBorrowed;
    }
    if (blockIsBorrowed) {
      blockDataRecycle(output.pBlock);
    } else {
      blockDataDestroy(output.pBlock);
    }
    taosMemoryFree(output.pTask);
    QW_ERR_JRET(terrno);
  }
  TAOS_MEMSET(pLocal, 0, sizeof(SLocalFetchBlock));
  pLocal->magic = LOCAL_FETCH_BLOCK_MAGIC;
  pLocal->pBlock = output.pBlock;
  pLocal->queryEnd = output.queryEnd;
  pLocal->useconds = output.useconds;
  pLocal->precision = output.precision;
  pLocal->blockIsBorrowed = output.blockIsBorrowed;
  if (output.pTask != NULL) {
    SLocalBlockLease* pLease = output.pTask;
    pLocal->taskHandle = pLease->taskHandle;
    pLocal->resultBlockIndex = pLease->resultBlockIndex;
    pLocal->blockIsBorrowed = pLease->blockIsBorrowed;
    taosMemoryFree(pLease);
    output.pTask = NULL;
  }

  *pOutput = output;
  pOutput->numOfRows = pLocal->pBlock ? pLocal->pBlock->info.rows : 0;
  pOutput->numOfCols = pLocal->pBlock ? taosArrayGetSize(pLocal->pBlock->pDataBlock) : 0;
  pOutput->numOfBlocks = pLocal->pBlock ? 1 : 0;
  *rspMsg = pLocal;
  pLocal = NULL;

  if (pOutput->queryEnd && pOutput->bufStatus == DS_BUF_EMPTY && !ctx->dynamicTask) {
    QW_ERR_JRET(qwUpdateTaskStatus(QW_FPARAMS(), JOB_TASK_STATUS_SUCC, ctx->dynamicTask));
  }

_return:
  if (pLocal != NULL) {
    if (pLocal->blockIsBorrowed) {
      blockDataRecycle(pLocal->pBlock);
    } else {
      blockDataDestroy(pLocal->pBlock);
    }
    if (ctx->localExec) {
      taosMemoryFree(pLocal);
    } else {
      rpcFreeCont(pLocal);
    }
  }
  return code;
}

int32_t qwGetQueryResFromSink(QW_FPARAMS_DEF, SQWTaskCtx *ctx, int32_t *dataLen, int32_t *pRawDataLen, void **rspMsg,
                              SOutputData *pOutput) {
  int64_t            len = 0;
  int64_t            rawLen = 0;
  SRetrieveTableRsp *pRsp = NULL;
  bool               queryEnd = false;
  int32_t            code = 0;
  SOutputData        output = {0};

  if (NULL == ctx->sinkHandle) {
    pOutput->queryEnd = true;
    return TSDB_CODE_SUCCESS;
  }

  if (qwSinkReturnsLocalBlock(ctx)) {
    return qwGetLocalBlockResFromSink(QW_FPARAMS(), ctx, dataLen, pRawDataLen, rspMsg, pOutput);
  }

  *dataLen = 0;
  *pRawDataLen = 0;

  while (true) {
    QW_SINK_ENABLE_MEMPOOL(ctx);
    dsGetDataLength(ctx->sinkHandle, &len, &rawLen, &queryEnd);
    QW_SINK_DISABLE_MEMPOOL(ctx);

    if (len < 0) {
      QW_TASK_ELOG("invalid length from dsGetDataLength, length:%" PRId64, len);
      QW_ERR_JRET(TSDB_CODE_QRY_INVALID_INPUT);
    }

    if (len == 0) {
      if (queryEnd) {
        QW_SINK_ENABLE_MEMPOOL(ctx);
        code = dsGetDataBlock(ctx->sinkHandle, &output);
        QW_SINK_DISABLE_MEMPOOL(ctx);

        if (code) {
          QW_TASK_ELOG("dsGetDataBlock failed, code:%x - %s", code, tstrerror(code));
          QW_ERR_JRET(code);
        }

        QW_TASK_DLOG("no more data in sink and query end, fetched blocks %d rows %" PRId64, pOutput->numOfBlocks,
                     pOutput->numOfRows);

        if (!qwKeepTaskAlive(ctx)) {
          QW_ERR_JRET(qwUpdateTaskStatus(QW_FPARAMS(), JOB_TASK_STATUS_SUCC, ctx->dynamicTask));
        }

        if (NULL == pRsp) {
          QW_ERR_JRET(qwMallocFetchRsp(!ctx->localExec, len, &pRsp));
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

    QW_ERR_JRET(qwMallocFetchRsp(!ctx->localExec, *dataLen, &pRsp));

    // set the serialize start position
    output.pData = pRsp->data + *dataLen - (len + PAYLOAD_PREFIX_LEN);

    ((int32_t *)output.pData)[0] = len;
    ((int32_t *)output.pData)[1] = rawLen;
    output.pData += sizeof(int32_t) * 2;

    QW_SINK_ENABLE_MEMPOOL(ctx);
    code = dsGetDataBlock(ctx->sinkHandle, &output);
    QW_SINK_DISABLE_MEMPOOL(ctx);

    if (code) {
      QW_TASK_ELOG("dsGetDataBlock failed, code:%x - %s", code, tstrerror(code));
      QW_ERR_JRET(code);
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
      if (!qwKeepTaskAlive(ctx)) {
        QW_ERR_JRET(qwUpdateTaskStatus(QW_FPARAMS(), JOB_TASK_STATUS_SUCC, ctx->dynamicTask));
      }
      break;
    }

    if (0 == ctx->level) {
      QW_TASK_DLOG("task fetched blocks %d rows %" PRId64 ", level %d", pOutput->numOfBlocks, pOutput->numOfRows,
                   ctx->level);
      break;
    }

    if (pOutput->numOfRows >= QW_MIN_RES_ROWS) {
      QW_TASK_DLOG("task fetched blocks %d rows %" PRId64 " reaches the min rows", pOutput->numOfBlocks,
                   pOutput->numOfRows);
      break;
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
  int32_t     code = TSDB_CODE_SUCCESS;
  QW_ERR_JRET(qwAcquireTaskCtx(QW_FPARAMS(), &ctx));

  QW_LOCK(QW_WRITE, &ctx->lock);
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
  code = queryCode;
  if (TSDB_CODE_SUCCESS == code) {
    code = qwGetQueryResFromSink(QW_FPARAMS(), ctx, &dataLen, &rawLen, &rsp, &sOutput);
  }

  if (code) {
    qwFreeFetchRsp(ctx, rsp);
    rsp = NULL;
    dataLen = 0;
  }

  if (NULL == rsp && TSDB_CODE_SUCCESS == code) {
    goto _return;
  }

  if (NULL != rsp) {
    bool qComplete = (DS_BUF_EMPTY == sOutput.bufStatus && sOutput.queryEnd);

    if (!qwSinkReturnsLocalBlock(ctx)) {
      qwBuildFetchRsp(rsp, &sOutput, dataLen, rawLen, qComplete);
    }
    if (qComplete) {
      atomic_store_8((int8_t *)&ctx->queryEnd, true);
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

  QW_ERR_JRET(qwBuildAndSendFetchRsp(ctx, ctx->fetchMsgType + 1, &qwMsg->connInfo, rsp, dataLen, code));
  rsp = NULL;

  QW_TASK_DLOG("fetch rsp send, handle:%p, code:%x - %s, dataLen:%d", qwMsg->connInfo.handle, code, tstrerror(code),
               dataLen);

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

  QW_SET_EVENT_RECEIVED(ctx, QW_EVENT_FETCH);

  // The running/in-queue decision must be made under ctx->lock together with
  // the queryContinue arm: qwProcessCQuery's exit check reads queryContinue and
  // switches the phase to POST_CQUERY under the same lock. Without this lock the
  // fetch thread may observe PRE_CQUERY and arm queryContinue after the loop has
  // already decided to exit with queryContinue==0 -- the new execution never
  // starts, the pending fetch event is never answered and the fetching task
  // (e.g. a vtable merge parent) waits forever. Mirrors qwProcessFetch's
  // continue path, which already serializes on ctx->lock.
  bool reQueue = false;
  QW_LOCK(QW_WRITE, &ctx->lock);
  if (QW_QUERY_RUNNING(ctx)) {
    atomic_store_8((int8_t *)&ctx->queryContinue, 1);
    QW_TASK_DLOG("the %dth dynamic task exec started, continue running", ctx->dynExecId++);
  } else if (0 == atomic_load_8((int8_t *)&ctx->queryInQueue)) {
    atomic_store_8((int8_t *)&ctx->queryInQueue, 1);
    QW_TASK_DLOG("the %dth dynamic task exec started", ctx->dynExecId++);
    reQueue = true;
  }
  QW_UNLOCK(QW_WRITE, &ctx->lock);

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

  QW_SET_EVENT_RECEIVED(ctx, QW_EVENT_FETCH);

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

      if (QW_EVENT_RECEIVED(ctx, QW_EVENT_FETCH) && !ctx->subQuery) {
        QW_TASK_WLOG("last fetch still not processed, phase:%s", qwPhaseStr(phase));
        QW_ERR_JRET(TSDB_CODE_QRY_DUPLICATED_OPERATION);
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

  if (QW_PHASE_POST_QUERY == phase && ctx && !ctx->queryRsped) {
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

    if (QW_PHASE_POST_CQUERY != phase) {
      QW_SET_PHASE(ctx, phase);
    }

    qwFreeCompletedSink(QW_FPARAMS(), ctx);

    if (code) {
      (void)qwUpdateTaskStatus(QW_FPARAMS(), JOB_TASK_STATUS_FAIL,
                               ctx->dynamicTask);  // already in error, ignore new error
    }

    QW_UNLOCK(QW_WRITE, &ctx->lock);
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
  if (NULL != qwMsg->pCorrelation) {
    ctx->correlation = *qwMsg->pCorrelation;
  }
  ctx->ctrlConnInfo = qwMsg->connInfo;
  ctx->sId = sId;
  ctx->phase = -1;

  if (NULL != gMemPoolHandle) {
    QW_ERR_JRET(qwInitSession(QW_FPARAMS(), ctx, &ctx->memPoolSession));
  }

  if (qwMsg->hasSubEndpoints && NULL != mgmt->msgCb.pSubQCache) {
    uint64_t rootQueryId = ctx->correlation.rootExecutionId ? ctx->correlation.rootQueryId : qId;
    uint64_t rootClientId = ctx->correlation.rootExecutionId ? ctx->correlation.rootClientId : cId;
    QW_ERR_JRET(qSubQCacheAttachQueryScope(mgmt->msgCb.pSubQCache, rootQueryId, rootClientId, &ctx->pSubQScope));
  }
  QW_ERR_JRET(qwAddTaskStatus(QW_FPARAMS(), JOB_TASK_STATUS_INIT));

  QW_ERR_JRET(qwSendQueryRsp(QW_FPARAMS(), qwMsg->msgType + 1, ctx, code, true));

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
  SQWTaskCtx    *ctx = NULL;

  QW_ERR_JRET(qwHandlePrePhaseEvents(QW_FPARAMS(), QW_PHASE_PRE_QUERY, &input, NULL));

  QW_ERR_JRET(qwGetTaskCtx(QW_FPARAMS(), &ctx));

  if (!qwCorrelationRootMatches(qwMsg->pCorrelation, ctx)) {
    QW_ERR_JRET(TSDB_CODE_QRY_INVALID_MSG);
  }
  QW_ERR_JRET(tValidateCorrelationParams(qwMsg->pCorrelationParamDefs, qwMsg->pCorrelationParamValues));

  ctx->taskType = qwMsg->msgInfo.taskType;
  ctx->explain = qwMsg->msgInfo.explain;
  ctx->needFetch = qwMsg->msgInfo.needFetch;
  ctx->queryMsgType = qwMsg->msgType;
  ctx->localExec = false;

  QW_ERR_JRET(qwCreateCorrelationTaskSession(QW_FPARAMS(), qwMsg, ctx));
  if (NULL != ctx->pCorrelationSession) {
    ((SReadHandle*)qwMsg->node)->pCorrelationSession = ctx->pCorrelationSession;
  }
  if (NULL != ctx->pSubQScope) {
    ((SReadHandle*)qwMsg->node)->pSubQScope = ctx->pSubQScope;
  }

  taosEnableMemPoolUsage(ctx->memPoolSession);
  code = qMsgToSubplan(qwMsg->msg, qwMsg->msgLen, &plan);
  taosDisableMemPoolUsage();

  if (TSDB_CODE_SUCCESS != code) {
    QW_TASK_ELOG("task physical plan to subplan failed, code:%x - %s", code, tstrerror(code));
    QW_ERR_JRET(code);
  }

  if (NULL == plan) {
    QW_TASK_ELOG("empty task physical plan to subplan, msg:%p, len:%d", qwMsg->msg, qwMsg->msgLen);
    QW_ERR_JRET(TSDB_CODE_QRY_INVALID_MSG);
  }

  // RPC uses a serialized sink even for a plan with a local-exchange dispatcher. Only a
  // planner-marked child may reduce these rows. Its fetch response stays single-consumer.
  ctx->preprocExchangeChild = !QW_IS_SUBQ(ctx) && qwSubQPreprocSupported(ctx->subQType) &&
                              plan->localBlockExchange && plan->pNode && !plan->pNode->dynamicOp;

  if (plan->requiresAncestorContext &&
      (NULL == qwMsg->pCorrelation || 0 == qwMsg->pCorrelation->rootExecutionId)) {
    nodesDestroyNode((SNode*)plan);
    QW_ERR_JRET(TSDB_CODE_QRY_INVALID_CORRELATION_NODE);
  }

  code = grantCheckQuery(atomic_load_32(&tsGrant), plan);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)plan);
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
    QW_ERR_JRET(code);
  }

  taosEnableMemPoolUsage(ctx->memPoolSession);
  code = qCreateExecTask(qwMsg->node, mgmt->nodeId, tId, plan, &pTaskInfo, &sinkHandle, qwMsg->msgInfo.compressMsg, sql,
                         OPTR_EXEC_MODEL_BATCH, qwMsg->subEndPoints, ctx->explain);
  taosDisableMemPoolUsage();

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

  (void)atomic_add_fetch_64(&gQueryMgmt.stat.taskRunNum, 1);

  uint64_t flags = 0;
  (void)dsGetSinkFlags(sinkHandle, &flags);

  ctx->level = plan->level;
  ctx->delayFreeTask = plan->delayFreeTask;
  ctx->dynamicTask = qIsDynamicExecTask(pTaskInfo);
  atomic_store_8(&ctx->noQuickFree, qIsNoQuickFreeTask(pTaskInfo));
  // A (re-)created task instance starts with no pending two-pass rescan -- the flag
  // belongs to the previous instance's phase-2 fetch only (ctx is keyed by
  // sId/qId/cId/tId/eId and new tasks get a fresh zeroed ctx; this clears any
  // stale flag a same-key re-dispatch could theoretically observe).
  atomic_store_8(&ctx->phase2RescanPending, false);
  ctx->sinkWithMemPool = flags & DS_FLAG_USE_MEMPOOL;
  ctx->localBlockSink = flags & DS_FLAG_LOCAL_BLOCK_EXCHANGE;
  atomic_store_ptr(&ctx->taskHandle, pTaskInfo);
  atomic_store_ptr(&ctx->sinkHandle, sinkHandle);

  QW_ERR_JRET(qwSaveTbVersionInfo(pTaskInfo, ctx));

  if (!ctx->dynamicTask || 0 != ctx->correlation.rootExecutionId) {
    QW_ERR_JRET(qwExecTask(QW_FPARAMS(), ctx, NULL, false));
  } else {
    ctx->queryExecDone = true;
    ctx->queryEnd = true;
  }

_return:

  taosMemoryFree(sql);

  input.code = code;
  input.msgType = qwMsg->msgType;
  code = qwHandlePostPhaseEvents(QW_FPARAMS(), QW_PHASE_POST_QUERY, &input, NULL);

  QW_ERR_RET(qwQuickRspFetchReq(QW_FPARAMS(), qwMsg, code));

  QW_RET(TSDB_CODE_SUCCESS);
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
  bool          queryStarted = false;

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

    QW_ERR_JRET(qwGetTaskCtx(QW_FPARAMS(), &ctx));

    // Defense-in-depth: sync pWorkerCb to the current executing thread's pool.
    // The primary fix is routing CQuery to the correct pool (via taskType in
    // SQueryContinueReq), but this guards against any future cross-pool dispatch.
    {
      qTaskInfo_t taskHandle = atomic_load_ptr(&ctx->taskHandle);
      if (taskHandle && qwMsg->node) {
        SReadHandle* pHandle = (SReadHandle*)qwMsg->node;
        if (pHandle->pWorkerCb) {
          qUpdateWorkerCb(taskHandle, pHandle->pWorkerCb);
        }
      }
    }

    atomic_store_8((int8_t *)&ctx->queryInQueue, 0);
    atomic_store_8((int8_t *)&ctx->queryContinue, 0);

    uint64_t flag = 0;
    if (ctx->sinkHandle) {
      (void)dsGetSinkFlags(ctx->sinkHandle, &flag);
    }
    if (!queryStop) {
      QW_ERR_JRET(qwExecTask(QW_FPARAMS(), ctx, &queryStop, flag & DS_FLAG_PROCESS_ONE_BLOCK));
    }

    if (QW_EVENT_RECEIVED(ctx, QW_EVENT_FETCH)) {
      SOutputData sOutput = {0};
      QW_ERR_JRET(qwGetQueryResFromSink(QW_FPARAMS(), ctx, &dataLen, &rawLen, &rsp, &sOutput));

      if ((!sOutput.queryEnd) && (DS_BUF_LOW == sOutput.bufStatus || DS_BUF_EMPTY == sOutput.bufStatus) && !(flag & DS_FLAG_PROCESS_ONE_BLOCK)) {
        QW_TASK_DLOG("task not end and buf is %s, need to continue query", qwBufStatusStr(sOutput.bufStatus));

        atomic_store_8((int8_t *)&ctx->queryContinue, 1);
      }

      if (rsp) {
        qComplete = (DS_BUF_EMPTY == sOutput.bufStatus && sOutput.queryEnd);

        if (!qwSinkReturnsLocalBlock(ctx)) {
          qwBuildFetchRsp(rsp, &sOutput, dataLen, rawLen, qComplete);
        }
        if (qComplete) {
          atomic_store_8((int8_t *)&ctx->queryEnd, true);
          atomic_store_8((int8_t *)&ctx->queryContinue, 0);
        }

        qwMsg->connInfo = ctx->dataConnInfo;
        QW_SET_EVENT_PROCESSED(ctx, QW_EVENT_FETCH);

        if (QW_IS_SUBQ(ctx)) {
          int32_t tcode = qwChkSaveSubQFetchRsp(QW_FPARAMS(), ctx, rsp, dataLen, code, ctx->queryEnd);
          if (TSDB_CODE_SUCCESS == code && tcode) {
            code = tcode;
          }
        }
      
        QW_ERR_JRET(qwBuildAndSendFetchRsp(ctx, ctx->fetchMsgType + 1, &qwMsg->connInfo, rsp, dataLen, code));
        rsp = NULL;

        QW_TASK_DLOG("fetch rsp send, handle:%p, code:%x - %s, dataLen:%d", qwMsg->connInfo.handle, code,
                     tstrerror(code), dataLen);
      } else {
        atomic_store_8((int8_t *)&ctx->queryContinue, 1);
      }
    }

  _return:

    if (NULL == ctx) {
      break;
    }

    qwFreeFetchRsp(ctx, rsp);
    rsp = NULL;

    if (code && QW_EVENT_RECEIVED(ctx, QW_EVENT_FETCH)) {
      QW_SET_EVENT_PROCESSED(ctx, QW_EVENT_FETCH);

      if (QW_IS_SUBQ(ctx)) {
        int32_t tcode = qwChkSaveSubQFetchRsp(QW_FPARAMS(), ctx, NULL, 0, code, true);
      }
        
      qwMsg->connInfo = ctx->dataConnInfo;
      code = qwBuildAndSendFetchRsp(ctx, ctx->fetchMsgType + 1, &qwMsg->connInfo, NULL, 0, code);
      if (TSDB_CODE_SUCCESS != code) {
        QW_TASK_ELOG("fetch rsp send fail, handle:%p, code:%x - %s, dataLen:%d", qwMsg->connInfo.handle, code,
                     tstrerror(code), 0);
      } else {
        QW_TASK_DLOG("fetch rsp send, handle:%p, code:%x - %s, dataLen:%d", qwMsg->connInfo.handle, code,
                     tstrerror(code), 0);
      }
    }

    QW_LOCK(QW_WRITE, &ctx->lock);
    if (atomic_load_8((int8_t *)&ctx->queryEnd) || (queryStop && (0 == atomic_load_8((int8_t *)&ctx->queryContinue))) ||
        code) {
      // Note: query is not running anymore
      QW_SET_PHASE(ctx, QW_PHASE_POST_CQUERY);
      QW_UNLOCK(QW_WRITE, &ctx->lock);
      break;
    }
    QW_UNLOCK(QW_WRITE, &ctx->lock);
    queryStop = false;
  } while (true);

  input.code = code;
  QW_ERR_RET(qwHandlePostPhaseEvents(QW_FPARAMS(), QW_PHASE_POST_CQUERY, &input, NULL));

  QW_RET(TSDB_CODE_SUCCESS);
}

int32_t qwProcessFetch(QW_FPARAMS_DEF, SQWMsg *qwMsg) {
  int32_t code = 0;
  int32_t dataLen = 0;
  int32_t rawDataLen = 0;

  bool          locked = false;
  SQWTaskCtx   *ctx = NULL;
  void         *rsp = NULL;
  SQWPhaseInput input = {0};
  bool toFetch = false;
  // Set when a dispatched sub-handler already answered this fetch inside (e.g. the
  // two-pass duplicate-fetch path) -- the common response path below must stay silent.
  bool fetchRspSent = false;

  QW_ERR_JRET(qwHandlePrePhaseEvents(QW_FPARAMS(), QW_PHASE_PRE_FETCH, &input, NULL));

  QW_ERR_JRET(qwGetTaskCtx(QW_FPARAMS(), &ctx));

  if (QW_IS_SUBQ(ctx)) {
    code = qwHandleSubQueryFetch(QW_FPARAMS(), ctx, &toFetch, &rsp, &dataLen, qwMsg);
    if (code || !toFetch) {
      goto _return;
    }
  }

  ctx->fetchMsgType = qwMsg->msgType;
  ctx->dataConnInfo = qwMsg->connInfo;

  if (qwMsg->msg) {
    if (ctx->dynamicTask) {
      code = qwStartDynamicTaskNewExec(QW_FPARAMS(), ctx, qwMsg);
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
      qwMsg->msg = NULL;
    }
  }

  SOutputData sOutput = {0};
  QW_ERR_JRET(qwGetQueryResFromSink(QW_FPARAMS(), ctx, &dataLen, &rawDataLen,
                                    &rsp, &sOutput));

  if (NULL == rsp) {
    QW_SET_EVENT_RECEIVED(ctx, QW_EVENT_FETCH);
  } else {
    bool qComplete = (DS_BUF_EMPTY == sOutput.bufStatus && sOutput.queryEnd);

    if (!qwSinkReturnsLocalBlock(ctx)) {
      qwBuildFetchRsp(rsp, &sOutput, dataLen, rawDataLen, qComplete);
    }
    if (qComplete) {
      atomic_store_8((int8_t *)&ctx->queryEnd, true);
    }
  }

  if ((!sOutput.queryEnd) &&
      (DS_BUF_LOW == sOutput.bufStatus || DS_BUF_EMPTY == sOutput.bufStatus)) {
    QW_TASK_DLOG("task not end and buf is %s, need to continue query",
                 qwBufStatusStr(sOutput.bufStatus));

    QW_LOCK(QW_WRITE, &ctx->lock);
    locked = true;

    // RC WARNING
    if (-1 == ctx->phase || false == ctx->queryGotData) {
      QW_TASK_DLOG_E("task query unfinished");
    } else if (QW_QUERY_RUNNING(ctx)) {
      atomic_store_8((int8_t *)&ctx->queryContinue, 1);
    } else if (0 == atomic_load_8((int8_t *)&ctx->queryInQueue)) {
      QW_ERR_JRET(qwUpdateTaskStatus(QW_FPARAMS(), JOB_TASK_STATUS_EXEC,
                                     ctx->dynamicTask));
      atomic_store_8((int8_t *)&ctx->queryInQueue, 1);

      QW_ERR_JRET(qwBuildAndSendCQueryMsg(QW_FPARAMS(), &qwMsg->connInfo, ctx->taskType));
    }
  }

_return:

  if (locked) {
    QW_UNLOCK(QW_WRITE, &ctx->lock);
  }

  if (qwMsg->msg) {
    qDestroyOperatorParam(qwMsg->msg);
    qwMsg->msg = NULL;
  }

  input.code = code;
  code = qwHandlePostPhaseEvents(QW_FPARAMS(), QW_PHASE_POST_FETCH, &input, NULL);

  if (code) {
    qwFreeFetchRsp(ctx, rsp);
    rsp = NULL;
    dataLen = 0;
  }

  // A duplicate two-pass fetch may already have been answered inside qwStartTwoPassRescanExec
  // (empty non-completed rsp): never send a second rsp on top of it. A send failure inside
  // that path returns non-zero code with fetchRspSent==false, so the retry below still gives
  // the client an error rsp instead of leaving the RPC unanswered.
  if (!fetchRspSent && (code || rsp)) {
    bool rsped = false;

    ctx = NULL;
    (void)qwAcquireTaskCtx(QW_FPARAMS(), &ctx);

    if (ctx) {
      qwDbgSimulateRedirect(qwMsg, ctx, &rsped);
      qwDbgSimulateDead(QW_FPARAMS(), ctx, &rsped);
    }

    if (!rsped) {
      if (QW_IS_SUBQ(ctx) && toFetch) {
        int32_t tcode = qwChkSaveSubQFetchRsp(QW_FPARAMS(), ctx, rsp, dataLen, code, ctx->queryEnd);
        if (TSDB_CODE_SUCCESS == code && tcode) {
          code = tcode;
        }
      }
      
      code = qwBuildAndSendFetchRsp(ctx, qwMsg->msgType + 1, &qwMsg->connInfo, rsp, dataLen, code);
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

    qwReleaseTaskCtx(mgmt, ctx);    
  } else {
    // qwQuickRspFetchReq(QW_FPARAMS(), ctx, qwMsg, code);
  }

  QW_RET(TSDB_CODE_SUCCESS);
}

int32_t qwProcessDrop(QW_FPARAMS_DEF, SQWMsg *qwMsg) {
  int32_t     code = 0;
  bool        dropped = false;
  SQWTaskCtx *ctx = NULL;
  bool        locked = false;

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
    QW_ERR_JRET(qwDropTask(QW_FPARAMS()));
    dropped = true;
  }

  if (!dropped) {
    QW_UPDATE_RSP_CODE(ctx, TSDB_CODE_TSC_QUERY_CANCELLED);
    QW_SET_EVENT_RECEIVED(ctx, QW_EVENT_DROP);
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

  if (ctx) {
    if (qwMsg->connInfo.handle != ctx->ctrlConnInfo.handle) {
      tmsgReleaseHandle(&qwMsg->connInfo, TAOS_CONN_SERVER, 0);
    }

    qwReleaseTaskCtx(mgmt, ctx);
  }

  QW_RET(TSDB_CODE_SUCCESS);
}

int32_t qwProcessNotify(QW_FPARAMS_DEF, SQWMsg *qwMsg) {
  int32_t     code = 0;
  SQWTaskCtx *ctx = NULL;
  bool        locked = false;

  QW_ERR_JRET(qwAcquireTaskCtx(QW_FPARAMS(), &ctx));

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
        QW_ERR_RET(qwSendExplainResponse(QW_FPARAMS(), ctx));
      }
      break;
    default:
      QW_ELOG("Invalid task notify type %d", qwMsg->msgType);
      QW_ERR_JRET(TSDB_CODE_INVALID_MSG);
      break;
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

  QW_RET(TSDB_CODE_SUCCESS);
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

  qwFreeTaskCtx(QW_FPARAMS(), &ctx);

  // Propagate the failure: returning success here leaves pRes zeroed, so the caller encodes an empty
  // delete and the statement reports "0 row(s) affected" even though execution actually failed.
  QW_RET(code);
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

  SQWorker *mgmt = taosMemoryCalloc(1, sizeof(SQWorker));
  if (NULL == mgmt) {
    qError("calloc %d failed", (int32_t)sizeof(SQWorker));
    (void)atomic_sub_fetch_32(&gQwMgmt.qwNum, 1);
    QW_RET(terrno);
  }

  mgmt->cfg.maxSchedulerNum = QW_DEFAULT_SCHEDULER_NUMBER;
  mgmt->cfg.maxTaskNum = QW_DEFAULT_TASK_NUMBER;
  mgmt->cfg.maxSchTaskNum = QW_DEFAULT_SCH_TASK_NUMBER;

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

  QW_ERR_JRET(qwAddTaskCtx(QW_FPARAMS()));
  QW_ERR_JRET(qwAddTaskStatus(QW_FPARAMS(), JOB_TASK_STATUS_INIT));

  QW_ERR_JRET(qwHandlePrePhaseEvents(QW_FPARAMS(), QW_PHASE_PRE_QUERY, &input, NULL));
  QW_ERR_JRET(qwAcquireTaskCtx(QW_FPARAMS(), &ctx));

  ctx->taskType = qwMsg->msgInfo.taskType;
  ctx->explain = qwMsg->msgInfo.explain;
  ctx->needFetch = qwMsg->msgInfo.needFetch;
  ctx->queryMsgType = qwMsg->msgType;
  ctx->localExec = true;
  ctx->subQType = qwMsg->subQType;
  ctx->explainRes = explainRes;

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

  ctx->level = plan->level;
  ctx->delayFreeTask = plan->delayFreeTask;
  uint64_t flags = 0;
  (void)dsGetSinkFlags(sinkHandle, &flags);
  ctx->sinkWithMemPool = flags & DS_FLAG_USE_MEMPOOL;
  ctx->localBlockSink = flags & DS_FLAG_LOCAL_BLOCK_EXCHANGE;
  atomic_store_ptr(&ctx->taskHandle, pTaskInfo);
  atomic_store_ptr(&ctx->sinkHandle, sinkHandle);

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

int32_t qWorkerProcessLocalFetch(void *pMgmt, uint64_t sId, uint64_t qId, uint64_t cId, uint64_t tId, int64_t rId,
                                 int32_t eId, void **pRsp, SArray *explainRes) {
  SQWorker   *mgmt = (SQWorker *)pMgmt;
  int32_t     code = 0;
  int32_t     dataLen = 0;
  int32_t     rawLen = 0;
  SQWTaskCtx *ctx = NULL;
  void       *rsp = NULL;
  bool        queryStop = false;
  bool        workerRefHeld = false;

  SQWPhaseInput input = {0};

  QW_ERR_JRET(qwFindLocalFetchWorker(QW_FPARAMS(), &mgmt, &workerRefHeld));
  QW_ERR_JRET(qwHandlePrePhaseEvents(QW_FPARAMS(), QW_PHASE_PRE_FETCH, &input, NULL));
  QW_ERR_JRET(qwGetTaskCtx(QW_FPARAMS(), &ctx));


  ctx->fetchMsgType = TDMT_SCH_MERGE_FETCH;
  ctx->explainRes = explainRes;

  if (ctx->localBlockSink) {
    QW_TASK_ELOG("local block sink must use normal remote fetch, task:%p", ctx->taskHandle);
    QW_ERR_JRET(TSDB_CODE_QRY_INVALID_INPUT);
  }

  SOutputData sOutput = {0};

  while (true) {
    QW_ERR_JRET(qwGetQueryResFromSink(QW_FPARAMS(), ctx, &dataLen, &rawLen, &rsp, &sOutput));

    if (NULL == rsp) {
      QW_ERR_JRET(qwExecTask(QW_FPARAMS(), ctx, &queryStop, false));

      continue;
    } else {
      bool qComplete = (DS_BUF_EMPTY == sOutput.bufStatus && sOutput.queryEnd);

      qwBuildFetchRsp(rsp, &sOutput, dataLen, rawLen, qComplete);
      if (qComplete) {
        atomic_store_8((int8_t *)&ctx->queryEnd, true);
      }

      break;
    }
  }

_return:

  *pRsp = rsp;

  input.code = code;
  code = qwHandlePostPhaseEvents(QW_FPARAMS(), QW_PHASE_POST_FETCH, &input, NULL);

  if (workerRefHeld) {
    (void)qwRelease(mgmt->refId);
  }

  QW_RET(code);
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
