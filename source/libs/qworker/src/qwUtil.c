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

#include "dataSinkMgt.h"
#include "executor.h"
#include "planner.h"
#include "query.h"
#include "qwInt.h"
#include "qwSubQPreproc.h"
#include "qwMsg.h"
#include "qworker.h"
#include "tcommon.h"
#include "tmsg.h"
#include "tname.h"

char *qwPhaseStr(int32_t phase) {
  switch (phase) {
    case QW_PHASE_PRE_QUERY:
      return "PRE_QUERY";
    case QW_PHASE_POST_QUERY:
      return "POST_QUERY";
    case QW_PHASE_PRE_FETCH:
      return "PRE_FETCH";
    case QW_PHASE_POST_FETCH:
      return "POST_FETCH";
    case QW_PHASE_PRE_CQUERY:
      return "PRE_CQUERY";
    case QW_PHASE_POST_CQUERY:
      return "POST_CQUERY";
    default:
      break;
  }

  return "UNKNOWN";
}

char *qwBufStatusStr(int32_t bufStatus) {
  switch (bufStatus) {
    case DS_BUF_LOW:
      return "LOW";
    case DS_BUF_FULL:
      return "FULL";
    case DS_BUF_EMPTY:
      return "EMPTY";
    default:
      break;
  }

  return "UNKNOWN";
}

int32_t qwSetTaskStatus(QW_FPARAMS_DEF, SQWTaskStatus *task, int8_t status, bool dynamicTask) {
  int32_t code = 0;
  int8_t  origStatus = 0;
  bool    ignore = false;

  while (true) {
    origStatus = atomic_load_8(&task->status);

    QW_ERR_RET(qwDbgValidateStatus(QW_FPARAMS(), origStatus, status, &ignore, dynamicTask));
    if (ignore) {
      break;
    }

    if (origStatus != atomic_val_compare_exchange_8(&task->status, origStatus, status)) {
      continue;
    }

    QW_TASK_DLOG("task status updated from %s to %s", jobTaskStatusStr(origStatus), jobTaskStatusStr(status));

    break;
  }

  return TSDB_CODE_SUCCESS;
}

int32_t qwAddSchedulerImpl(SQWorker *mgmt, uint64_t clientId, int32_t rwType) {
  SQWSchStatus newSch = {0};
  newSch.tasksHash =
      taosHashInit(mgmt->cfg.maxSchTaskNum, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_NO_LOCK);
  newSch.hbBrokenTs = taosGetTimestampMs();

  if (NULL == newSch.tasksHash) {
    QW_SCH_ELOG("taosHashInit %d failed", mgmt->cfg.maxSchTaskNum);
    QW_ERR_RET(terrno);
  }

  QW_LOCK(QW_WRITE, &mgmt->schLock);
  int32_t code = taosHashPut(mgmt->schHash, &clientId, sizeof(clientId), &newSch, sizeof(newSch));
  if (0 != code) {
    if (!HASH_NODE_EXIST(code)) {
      QW_UNLOCK(QW_WRITE, &mgmt->schLock);

      QW_SCH_ELOG("taosHashPut new sch to scheduleHash failed, errno:%d", ERRNO);
      taosHashCleanup(newSch.tasksHash);
      QW_ERR_RET(code);
    }

    taosHashCleanup(newSch.tasksHash);
  }
  QW_UNLOCK(QW_WRITE, &mgmt->schLock);

  return TSDB_CODE_SUCCESS;
}

int32_t qwAcquireSchedulerImpl(SQWorker *mgmt, uint64_t clientId, int32_t rwType, SQWSchStatus **sch, int32_t nOpt) {
  while (true) {
    QW_LOCK(rwType, &mgmt->schLock);
    *sch = taosHashGet(mgmt->schHash, &clientId, sizeof(clientId));
    if (NULL == (*sch)) {
      QW_UNLOCK(rwType, &mgmt->schLock);

      if (QW_NOT_EXIST_ADD == nOpt) {
        QW_ERR_RET(qwAddSchedulerImpl(mgmt, clientId, rwType));

        nOpt = QW_NOT_EXIST_RET_ERR;

        continue;
      } else if (QW_NOT_EXIST_RET_ERR == nOpt) {
        QW_RET(TSDB_CODE_QRY_SCH_NOT_EXIST);
      } else {
        QW_SCH_ELOG("unknown notExistOpt:%d", nOpt);
        QW_ERR_RET(TSDB_CODE_APP_ERROR);
      }
    }

    break;
  }

  return TSDB_CODE_SUCCESS;
}

int32_t qwAcquireAddScheduler(SQWorker *mgmt, uint64_t clientId, int32_t rwType, SQWSchStatus **sch) {
  return qwAcquireSchedulerImpl(mgmt, clientId, rwType, sch, QW_NOT_EXIST_ADD);
}

int32_t qwAcquireScheduler(SQWorker *mgmt, uint64_t clientId, int32_t rwType, SQWSchStatus **sch) {
  return qwAcquireSchedulerImpl(mgmt, clientId, rwType, sch, QW_NOT_EXIST_RET_ERR);
}

void qwReleaseScheduler(int32_t rwType, SQWorker *mgmt) { QW_UNLOCK(rwType, &mgmt->schLock); }

int32_t qwAcquireTaskStatus(QW_FPARAMS_DEF, int32_t rwType, SQWSchStatus *sch, SQWTaskStatus **task) {
  char id[sizeof(qId) + sizeof(cId) + sizeof(tId) + sizeof(eId)] = {0};
  QW_SET_QTID(id, qId, cId, tId, eId);

  QW_LOCK(rwType, &sch->tasksLock);
  *task = taosHashGet(sch->tasksHash, id, sizeof(id));
  if (NULL == (*task)) {
    QW_UNLOCK(rwType, &sch->tasksLock);
    QW_TASK_ELOG_E("task status does not exist");
    QW_ERR_RET(TSDB_CODE_QRY_TASK_NOT_EXIST);
  }

  return TSDB_CODE_SUCCESS;
}

int32_t qwAddTaskStatusImpl(QW_FPARAMS_DEF, SQWSchStatus *sch, int32_t rwType, int32_t status, SQWTaskStatus **task) {
  int32_t code = 0;

  char id[sizeof(qId) + sizeof(cId) + sizeof(tId) + sizeof(eId)] = {0};
  QW_SET_QTID(id, qId, cId, tId, eId);

  SQWTaskStatus ntask = {0};
  ntask.status = status;
  ntask.refId = rId;

  QW_LOCK(QW_WRITE, &sch->tasksLock);
  code = taosHashPut(sch->tasksHash, id, sizeof(id), &ntask, sizeof(ntask));
  if (0 != code) {
    QW_UNLOCK(QW_WRITE, &sch->tasksLock);
    if (HASH_NODE_EXIST(code)) {
      if (rwType && task) {
        QW_RET(qwAcquireTaskStatus(QW_FPARAMS(), rwType, sch, task));
      } else {
        QW_TASK_ELOG("task status already exist, newStatus:%s", jobTaskStatusStr(status));
        QW_ERR_RET(TSDB_CODE_QRY_TASK_ALREADY_EXIST);
      }
    } else {
      QW_TASK_ELOG("taosHashPut to tasksHash failed, error:%x - %s", code, tstrerror(code));
      QW_ERR_RET(code);
    }
  }
  QW_UNLOCK(QW_WRITE, &sch->tasksLock);

  QW_TASK_DLOG("task status added, newStatus:%s", jobTaskStatusStr(status));

  if (rwType && task) {
    QW_ERR_RET(qwAcquireTaskStatus(QW_FPARAMS(), rwType, sch, task));
  }

  return TSDB_CODE_SUCCESS;
}

int32_t qwAddTaskStatus(QW_FPARAMS_DEF, int32_t status) {
  SQWSchStatus *tsch = NULL;
  int32_t       code = 0;
  QW_ERR_RET(qwAcquireAddScheduler(mgmt, cId, QW_READ, &tsch));

  QW_ERR_JRET(qwAddTaskStatusImpl(QW_FPARAMS(), tsch, 0, status, NULL));

_return:

  qwReleaseScheduler(QW_READ, mgmt);

  QW_RET(code);
}

int32_t qwAddAcquireTaskStatus(QW_FPARAMS_DEF, int32_t rwType, SQWSchStatus *sch, int32_t status,
                               SQWTaskStatus **task) {
  return qwAddTaskStatusImpl(QW_FPARAMS(), sch, rwType, status, task);
}

void qwReleaseTaskStatus(int32_t rwType, SQWSchStatus *sch) { QW_UNLOCK(rwType, &sch->tasksLock); }

int32_t qwAcquireTaskCtx(QW_FPARAMS_DEF, SQWTaskCtx **ctx) {
  char id[sizeof(qId) + sizeof(cId) + sizeof(tId) + sizeof(eId)] = {0};
  QW_SET_QTID(id, qId, cId, tId, eId);

  *ctx = taosHashAcquire(mgmt->ctxHash, id, sizeof(id));
  if (NULL == (*ctx)) {
    QW_TASK_DLOG_E("acquired task ctx does not exist, may be dropped");
    QW_ERR_RET(QW_CTX_NOT_EXISTS_ERR_CODE(mgmt));
  }

  return TSDB_CODE_SUCCESS;
}

int32_t qwGetTaskCtx(QW_FPARAMS_DEF, SQWTaskCtx **ctx) {
  char id[sizeof(qId) + sizeof(cId) + sizeof(tId) + sizeof(eId)] = {0};
  QW_SET_QTID(id, qId, cId, tId, eId);

  *ctx = taosHashGet(mgmt->ctxHash, id, sizeof(id));
  if (NULL == (*ctx)) {
    QW_TASK_DLOG_E("get task ctx does not exist, may be dropped");
    QW_ERR_RET(QW_CTX_NOT_EXISTS_ERR_CODE(mgmt));
  }

  return TSDB_CODE_SUCCESS;
}

int32_t qwAddTaskCtxImpl(QW_FPARAMS_DEF, bool acquire, SQWTaskCtx **ctx) {
  char id[sizeof(qId) + sizeof(cId) + sizeof(tId) + sizeof(eId)] = {0};
  QW_SET_QTID(id, qId, cId, tId, eId);

  SQWTaskCtx nctx = {0};

  /* The ctx lives in a hash and may be byte-copied when the hash grows, so the mutex is owned by
   * the heap and only its pointer travels with the struct. */
  nctx.fetchSvcLock = taosMemoryMalloc(sizeof(TdThreadMutex));
  if (NULL == nctx.fetchSvcLock) {
    QW_ERR_RET(terrno);
  }
  if (taosThreadMutexInit(nctx.fetchSvcLock, NULL) != 0) {
    taosMemoryFree(nctx.fetchSvcLock);
    QW_ERR_RET(terrno);
  }

  int32_t code = taosHashPut(mgmt->ctxHash, id, sizeof(id), &nctx, sizeof(SQWTaskCtx));
  if (0 == code) {
    (void)qwCtxRegPut(id, sizeof(id), mgmt->refId);
  }
  if (0 != code) {
    (void)taosThreadMutexDestroy(nctx.fetchSvcLock);
    taosMemoryFree(nctx.fetchSvcLock);
    if (HASH_NODE_EXIST(code)) {
      if (acquire && ctx) {
        QW_RET(qwAcquireTaskCtx(QW_FPARAMS(), ctx));
      } else if (ctx) {
        QW_RET(qwGetTaskCtx(QW_FPARAMS(), ctx));
      } else {
        QW_TASK_ELOG_E("task ctx already exist");
        QW_ERR_RET(TSDB_CODE_QRY_TASK_ALREADY_EXIST);
      }
    } else {
      QW_TASK_ELOG("taosHashPut to ctxHash failed, error:%x", code);
      QW_ERR_RET(code);
    }
  }

  (void)atomic_add_fetch_64(&gQueryMgmt.stat.taskInitNum, 1);

  if (acquire && ctx) {
    QW_RET(qwAcquireTaskCtx(QW_FPARAMS(), ctx));
  } else if (ctx) {
    QW_RET(qwGetTaskCtx(QW_FPARAMS(), ctx));
  }

  return TSDB_CODE_SUCCESS;
}

int32_t qwAddTaskCtx(QW_FPARAMS_DEF) { QW_RET(qwAddTaskCtxImpl(QW_FPARAMS(), false, NULL)); }

int32_t qwAddAcquireTaskCtx(QW_FPARAMS_DEF, SQWTaskCtx **ctx) { return qwAddTaskCtxImpl(QW_FPARAMS(), true, ctx); }

void qwReleaseTaskCtx(SQWorker *mgmt, void *ctx) { taosHashRelease(mgmt->ctxHash, ctx); }

static void qwClearParaTaskHandle(SQWTaskCtx* ctx, qTaskInfo_t taskHandle) {
  if (NULL == ctx || NULL == taskHandle || NULL == ctx->pParas) {
    return;
  }

  void* pIter = taosHashIterate(ctx->pParas, NULL);
  while (NULL != pIter) {
    SQWParaCtx* pPara = *(SQWParaCtx**)pIter;
    if (NULL != pPara) {
      QW_LOCK(QW_WRITE, &pPara->lock);
      if (pPara->taskHandle == taskHandle) {
        pPara->taskHandle = NULL;
      }
      QW_UNLOCK(QW_WRITE, &pPara->lock);
    }
    pIter = taosHashIterate(ctx->pParas, pIter);
  }
}

static void qwDetachSubQScope(SQWTaskCtx *ctx) {
  SSubQQueryScope *pScope = atomic_load_ptr(&ctx->pSubQScope);
  if (pScope && pScope == atomic_val_compare_exchange_ptr(&ctx->pSubQScope, pScope, NULL)) {
    qSubQCacheDetachQueryScope(pScope);
  }
}

/*
 * Clear and destroy the task handle. The caller must hold ctx->blockReturnLock for write.
 *
 * The clear and the destroy belong together: once the handle is cleared under that latch, no block
 * return can find this task any more, so nothing can put a block into a pool that is about to be
 * freed. A return that got in before the clear finished its pool put before this section started,
 * which is exactly what the latch is for.
 */
void qwFreeTaskHandleLocked(SQWTaskCtx *ctx) {
  // Note: free/kill may in RC
  qTaskInfo_t otaskHandle = atomic_load_ptr(&ctx->taskHandle);
  if (otaskHandle && otaskHandle == atomic_val_compare_exchange_ptr(&ctx->taskHandle, otaskHandle, NULL)) {
    // The compatibility para keeps a non-owning alias of the primary task.
    // Clear it before releasing the task so context cleanup cannot destroy it twice.
    qwClearParaTaskHandle(ctx, otaskHandle);
    taosEnableMemPoolUsage(ctx->memPoolSession);
    qDestroyTask(otaskHandle);
    taosDisableMemPoolUsage();

    qwDetachSubQScope(ctx);

    (void)atomic_add_fetch_64(&gQueryMgmt.stat.taskExecDestroyNum, 1);

    qDebug("task handle destroyed");
  }
}

void qwFreeTaskHandle(SQWTaskCtx *ctx) {
  if (NULL == ctx) {
    return;
  }

  QW_LOCK(QW_WRITE, &ctx->blockReturnLock);
  qwFreeTaskHandleLocked(ctx);
  QW_UNLOCK(QW_WRITE, &ctx->blockReturnLock);
}

void qwFreeSinkHandle(SQWTaskCtx *ctx) {
  // Note: free/kill may in RC
  void *osinkHandle = atomic_load_ptr(&ctx->sinkHandle);
  if (osinkHandle && osinkHandle == atomic_val_compare_exchange_ptr(&ctx->sinkHandle, osinkHandle, NULL)) {
    QW_SINK_ENABLE_MEMPOOL(ctx);
    dsDestroyDataSinker(osinkHandle);
    QW_SINK_DISABLE_MEMPOOL(ctx);

    (void)atomic_add_fetch_64(&gQueryMgmt.stat.taskSinkDestroyNum, 1);
    
    qDebug("sink handle destroyed");
  }
}

void qwCloseTaskCorrelation(SQWorker* mgmt, SQWTaskCtx* ctx, int32_t code) {
  if (NULL != ctx->pCorrelationSession && NULL != mgmt->msgCb.pCorrelationOps) {
    mgmt->msgCb.pCorrelationOps->closeTaskSession(ctx->pCorrelationSession, code);
  }
}

int32_t qwKillTaskHandle(SQWorker *mgmt, SQWTaskCtx *ctx, int32_t rspCode) {
  int32_t code = 0;

  qwCloseTaskCorrelation(mgmt, ctx, rspCode);

  // Note: free/kill may in RC
  qTaskInfo_t taskHandle = atomic_load_ptr(&ctx->taskHandle);
  if (taskHandle && atomic_val_compare_exchange_ptr(&ctx->taskHandle, taskHandle, NULL)) {
    qDebug("start to kill task");
    code = qAsyncKillTask(taskHandle, rspCode);
    atomic_store_ptr(&ctx->taskHandle, taskHandle);
  }

  /*
   * A parallel task owns one executor per para. Cancel them as well: otherwise a para blocked
   * inside a single operator call keeps running until that call returns, and drop/retire -- the
   * very paths that want the machine back -- stall behind it. The compatibility para aliases the
   * primary handle, so compare pointers instead of para ids.
   *
   * While the query handler is still building the para set (phase PRE_QUERY, primary handle not
   * published yet), another thread may be inserting into ctx->pParas without the context lock, so
   * walking the map here would race with taosHashPut. None of those executors can be running yet,
   * so there is nothing to cancel in that window.
   */
  bool creatingParas = (QW_GET_PHASE(ctx) == QW_PHASE_PRE_QUERY && NULL == taskHandle && ctx->pParas != NULL);
  if (ctx->pParas != NULL && !creatingParas) {
    void* pIter = taosHashIterate(ctx->pParas, NULL);
    while (NULL != pIter) {
      SQWParaCtx* pPara = *(SQWParaCtx**)pIter;
      if (NULL != pPara) {
        bool         killed = false;
        int32_t      killCode = TSDB_CODE_SUCCESS;
        int32_t      paraId = 0;
        EQWParaPhase phase = QW_PARA_NEW;
        // The kill happens under the para lock: a concurrent retire (qwFinalizeRetiredPara) clears
        // and destroys the executor under the same lock, so reading the handle here and using it
        // after unlocking could race with that destroy.
        QW_LOCK(QW_WRITE, &pPara->lock);
        qTaskInfo_t paraTask = pPara->taskHandle;
        phase = pPara->phase;
        paraId = pPara->paraId;
        if (NULL != paraTask && paraTask != taskHandle && phase != QW_PARA_FINISHED && phase != QW_PARA_FAILED &&
            phase != QW_PARA_DROPPED) {
          killCode = qAsyncKillTask(paraTask, rspCode);
          killed = true;
        }
        QW_UNLOCK(QW_WRITE, &pPara->lock);

        if (killed) {
          qDebug("kill parallel executor, paraId:%d, phase:%d, code:%x - %s", paraId, phase, killCode,
                 tstrerror(killCode));
          if (TSDB_CODE_SUCCESS == code) {
            code = killCode;
          }
        }
      }
      pIter = taosHashIterate(ctx->pParas, pIter);
    }
  }

  QW_RET(code);
}

void qwFreeFetchRspItem(void* param) {
  if (NULL == param) {
    return;
  }

  SQWRspItem* pItem = (SQWRspItem*)param;
  qwFreeFetchRsp(NULL, pItem->rsp);
}

int32_t qwCompleteNodeLocalMergeMember(SQWTaskCtx* ctx) {
  if (NULL == ctx) {
    return TSDB_CODE_INVALID_PARA;
  }

  if (!ctx->nodeLocalMergeProducer || !ctx->nodeLocalMergeRegistered ||
      atomic_val_compare_exchange_8((int8_t*)&ctx->nodeLocalMergeTerminal, false, true)) {
    return TSDB_CODE_SUCCESS;
  }
  int32_t code = qCompleteNodeLocalMergeProducer(ctx->nodeLocalMergeHeader, &ctx->nodeLocalMergeMember);
  if (TSDB_CODE_SUCCESS != code) {
    atomic_store_8((int8_t*)&ctx->nodeLocalMergeTerminal, false);
  }
  return code;
}

void qwFailNodeLocalMergeMember(SQWTaskCtx* ctx, int32_t code) {
  if (NULL == ctx || TSDB_CODE_SUCCESS == code) {
    return;
  }

  if (ctx->nodeLocalMergeProducer && ctx->nodeLocalMergeRegistered &&
      !atomic_val_compare_exchange_8((int8_t*)&ctx->nodeLocalMergeTerminal, false, true)) {
    qFailNodeLocalMergeProducer(ctx->nodeLocalMergeHeader, &ctx->nodeLocalMergeMember, code);
  }
}

/*
 * Tear down everything the context owns. The caller must hold ctx->blockReturnLock for write: that
 * is what keeps a block return from putting into a pool this function is about to destroy.
 */
void qwFreeTaskCtx(QW_FPARAMS_DEF, SQWTaskCtx *ctx) {
  if (getenv("TSDB_TRACE_TASK_TIME") != NULL && (ctx->dbgFetchCalls > 0 || ctx->dbgSinkPutUs > 0)) {
    qDebug("handoff-time task:%p, fetchCalls:%" PRId64 ", sync:%" PRId64 ", deferred:%" PRId64
          ", find:%" PRId64 "us, acquire:%" PRId64 "us, code:%" PRId64 "us, read:%" PRId64
          "us, deliver:%" PRId64 "us, sinkPut:%" PRId64 "us, serve:%" PRId64 "us, ret:%" PRId64 "us",
          ctx, ctx->dbgFetchCalls, ctx->dbgFetchSync, ctx->dbgFetchDeferred, ctx->dbgFetchFindUs,
          ctx->dbgFetchAcquireUs, ctx->dbgFetchCodeUs, ctx->dbgFetchReadUs, ctx->dbgFetchDeliverUs,
          ctx->dbgSinkPutUs, ctx->dbgServeUs, ctx->dbgReturnUs);
  }

  if (ctx->fetchSvcLock != NULL) {
    (void)taosThreadMutexDestroy(ctx->fetchSvcLock);
    taosMemoryFree(ctx->fetchSvcLock);
    ctx->fetchSvcLock = NULL;
  }

  if (ctx->ctrlConnInfo.handle) {
    tmsgReleaseHandle(&ctx->ctrlConnInfo, TAOS_CONN_SERVER, ctx->rspCode);
  }

  ctx->ctrlConnInfo.handle = NULL;
  ctx->ctrlConnInfo.refId = -1;

  // NO need to release dataConnInfo

  if (ctx->cqReplyConnInfo.handle != NULL) {
    QW_TASK_DLOG("release pending CQ fetch reply, seq:%" PRIu64 ", refId:%" PRId64,
                 ctx->cqInFlightSeq, ctx->cqReplyConnInfo.refId);
    tmsgReleaseHandle(&ctx->cqReplyConnInfo, TAOS_CONN_SERVER, ctx->rspCode);
    memset(&ctx->cqReplyConnInfo, 0, sizeof(ctx->cqReplyConnInfo));
  }

  if (ctx->pPendingShardFetches != NULL) {
    taosArrayDestroy(ctx->pPendingShardFetches);
    ctx->pPendingShardFetches = NULL;
  }

  if (ctx->pPendingClientFetches != NULL) {
    taosArrayDestroy(ctx->pPendingClientFetches);
    ctx->pPendingClientFetches = NULL;
  }

  if (ctx->pLocalFetchReady != NULL) {
    int32_t code = tsem_destroy(ctx->pLocalFetchReady);
    if (TSDB_CODE_SUCCESS != code) {
      QW_TASK_ELOG("destroy local fetch semaphore failed, code:%s", tstrerror(code));
    }
    taosMemoryFreeClear(ctx->pLocalFetchReady);
  }

  qTaskInfo_t primaryTask = atomic_load_ptr(&ctx->taskHandle);
  qwFreeTaskHandleLocked(ctx);

  void* pIter = taosHashIterate(ctx->pParas, NULL);
  while (NULL != pIter) {
    SQWParaCtx* pPara = *(SQWParaCtx**)pIter;
    if (NULL != pPara && NULL != pPara->taskHandle && pPara->taskHandle != primaryTask) {
      qDestroyTask(pPara->taskHandle);
      pPara->taskHandle = NULL;
    }
    if (NULL != pPara && NULL != pPara->producer) {
      dsReleaseProducer(pPara->producer);
      pPara->producer = NULL;
    }
    pIter = taosHashIterate(ctx->pParas, pIter);
  }

  qwFreeSinkHandle(ctx);
  qwSubQPreprocDestroy(&ctx->pSubQPreproc);

  taosHashCleanup(ctx->pParas);
  ctx->pParas = NULL;
  taosArrayDestroy(ctx->pParaOrder);
  ctx->pParaOrder = NULL;
  taosArrayDestroy(ctx->pExplainParaSet);
  ctx->pExplainParaSet = NULL;
  taosArrayDestroy(ctx->pExplainCompletionSet);
  ctx->pExplainCompletionSet = NULL;
  if (ctx->pStagedParaMsgs != NULL) {
    for (int32_t i = 0; i < (int32_t)taosArrayGetSize(ctx->pStagedParaMsgs); ++i) {
      SRpcMsg* pMsg = taosArrayGet(ctx->pStagedParaMsgs, i);
      if (pMsg != NULL) {
        rpcFreeCont(pMsg->pCont);
        pMsg->pCont = NULL;
      }
    }
    taosArrayDestroy(ctx->pStagedParaMsgs);
    ctx->pStagedParaMsgs = NULL;
  }

  taosMemoryFree(ctx->pExtWinWindows);
  ctx->pExtWinWindows = NULL;
  ctx->extWinWindowNum = 0;

  taosHashCleanup(ctx->pReadyParas);
  ctx->pReadyParas = NULL;
  taosArrayDestroy(ctx->pOutputShards);
  ctx->pOutputShards = NULL;

  nodesDestroyNode((SNode*)ctx->pPreprocessedPlan);
  ctx->pPreprocessedPlan = NULL;
  taosMemoryFreeClear(ctx->pParaPlanMsg);
  if (NULL != ctx->pDynamicPlan) {
    nodesDestroyNode((SNode*)ctx->pDynamicPlan);
    ctx->pDynamicPlan = NULL;
  }
  ctx->paraPlanMsgLen = 0;
  /* Owned copies: task teardown frees the array it was given, so each kept entry is a value copy. */
  taosArrayDestroyP(ctx->paraSubEndPoints, NULL);
  ctx->paraSubEndPoints = NULL;
  qReleaseParaTableListSnapshot(ctx->pParaTableList);
  ctx->pParaTableList = NULL;

  qwCqFetchClearCache(ctx);

  taosArrayDestroy(ctx->tbInfo);

  qwReleaseParaLeases(mgmt, ctx->admissionQueryId, ctx->admissionLeases);
  ctx->admissionQueryId = 0;
  ctx->admissionLeases = 0;
  if (ctx->localMergeHeader != NULL) {
    qReleaseTaskParaLocalMerge(ctx->localMergeHeader, true);
    ctx->localMergeHeader = NULL;
  }
  if (ctx->nodeLocalMergeHeader != NULL) {
    qwFailNodeLocalMergeMember(ctx, TSDB_CODE_TSC_QUERY_CANCELLED);
    /* The scheduler fence is the only operation allowed to cancel a shared
     * node-scope header.  Releasing this task's borrowed reference must not
     * invalidate producers or consumers that are still running. */
    qReleaseNodeLocalMergeState(ctx->nodeLocalMergeHeader, false);
    ctx->nodeLocalMergeHeader = NULL;
  }

  if (QW_IS_SUBQ(ctx)) {
    if (QW_IS_SCALAR_SUBQ(ctx)) {
      qwFreeFetchRsp(ctx, ctx->subQRes.scalarRsp.rsp);
    } else {
      taosArrayDestroy(ctx->subQRes.waitList);
      taosArrayDestroyEx(ctx->subQRes.rspList, qwFreeFetchRspItem);
    }
  }

  if (NULL != ctx->pCorrelationSession && NULL != mgmt->msgCb.pCorrelationOps) {
    qwCloseTaskCorrelation(mgmt, ctx, ctx->rspCode);
    mgmt->msgCb.pCorrelationOps->releaseTaskSession(ctx->pCorrelationSession);
    ctx->pCorrelationSession = NULL;
  }
  qwDetachSubQScope(ctx);
  
  if (gMemPoolHandle && ctx->memPoolSession) {
    qwDestroySession(QW_FPARAMS(), ctx->pJobInfo, ctx->memPoolSession, true);
    ctx->memPoolSession = NULL;
  }
}

int32_t qwRegisterPendingShardFetch(SQWTaskCtx *ctx, const SQWPendingShardFetch *fetch, bool *duplicate) {
  if (NULL == ctx || NULL == fetch || NULL == duplicate) {
    return TSDB_CODE_INVALID_PARA;
  }

  *duplicate = false;
  QW_LOCK(QW_WRITE, &ctx->lock);
  if (ctx->pPendingShardFetches == NULL) {
    ctx->pPendingShardFetches = taosArrayInit(2, sizeof(SQWPendingShardFetch));
    if (ctx->pPendingShardFetches == NULL) {
      int32_t code = terrno;
      QW_UNLOCK(QW_WRITE, &ctx->lock);
      return code;
    }
  }

  for (int32_t i = 0; i < (int32_t)taosArrayGetSize(ctx->pPendingShardFetches); ++i) {
    SQWPendingShardFetch *pending = taosArrayGet(ctx->pPendingShardFetches, i);
    if (pending != NULL && pending->outputShardId == fetch->outputShardId &&
        pending->exchangeId == fetch->exchangeId &&
        pending->outputShardVersion == fetch->outputShardVersion && fetch->localDeliver == NULL) {
      /* One outstanding encoded fetch per shard. An in-process fetch is the exception: the
       * consumer may keep several fetch requests in flight for one source, and each carries its
       * own delivery context, so the queue holds them until the producer publishes blocks. */
      *duplicate = true;
      break;
    }
  }

  if (!*duplicate && taosArrayPush(ctx->pPendingShardFetches, fetch) == NULL) {
    int32_t code = terrno;
    QW_UNLOCK(QW_WRITE, &ctx->lock);
    return code;
  }
  if (!*duplicate) {
    (void)atomic_add_fetch_32(&ctx->pendingShardFetchCount, 1);
  }
  QW_UNLOCK(QW_WRITE, &ctx->lock);
  return TSDB_CODE_SUCCESS;
}

int32_t qwGetPendingShardFetches(SQWTaskCtx *ctx, SArray **fetches) {
  if (NULL == ctx || NULL == fetches) {
    return TSDB_CODE_INVALID_PARA;
  }

  *fetches = NULL;
  /*
   * Fast path: a producer put calls this after every handed-over block, and the common case is
   * that no consumer is parked. Reading the counter without the task lock keeps a producing
   * thread off the same latch every exec and fetch takes.
   */
  if (atomic_load_32(&ctx->pendingShardFetchCount) <= 0) {
    return TSDB_CODE_SUCCESS;
  }
  QW_LOCK(QW_READ, &ctx->lock);
  int32_t count = ctx->pPendingShardFetches == NULL ? 0 : taosArrayGetSize(ctx->pPendingShardFetches);
  if (count > 0) {
    *fetches = taosArrayInit(count, sizeof(SQWPendingShardFetch));
    if (*fetches == NULL) {
      int32_t code = terrno;
      QW_UNLOCK(QW_READ, &ctx->lock);
      return code;
    }
    for (int32_t i = 0; i < count; ++i) {
      SQWPendingShardFetch *pending = taosArrayGet(ctx->pPendingShardFetches, i);
      if (pending == NULL || taosArrayPush(*fetches, pending) == NULL) {
        taosArrayDestroy(*fetches);
        *fetches = NULL;
        QW_UNLOCK(QW_READ, &ctx->lock);
        return pending == NULL ? TSDB_CODE_QRY_INVALID_INPUT : terrno;
      }
    }
  }
  QW_UNLOCK(QW_READ, &ctx->lock);
  return TSDB_CODE_SUCCESS;
}

int32_t qwRemovePendingShardFetch(SQWTaskCtx *ctx, int32_t outputShardId, uint64_t exchangeId,
                                  uint64_t outputShardVersion, SQWPendingShardFetch *fetch) {
  if (NULL == ctx) {
    return TSDB_CODE_INVALID_PARA;
  }

  QW_LOCK(QW_WRITE, &ctx->lock);
  if (ctx->pPendingShardFetches != NULL) {
    for (int32_t i = 0; i < (int32_t)taosArrayGetSize(ctx->pPendingShardFetches); ++i) {
      SQWPendingShardFetch *pending = taosArrayGet(ctx->pPendingShardFetches, i);
      if (pending != NULL && pending->outputShardId == outputShardId &&
          pending->exchangeId == exchangeId && pending->outputShardVersion == outputShardVersion) {
        if (fetch != NULL) {
          *fetch = *pending;
        }
        taosArrayRemove(ctx->pPendingShardFetches, i);
        (void)atomic_sub_fetch_32(&ctx->pendingShardFetchCount, 1);
        QW_UNLOCK(QW_WRITE, &ctx->lock);
        return TSDB_CODE_SUCCESS;
      }
    }
  }
  QW_UNLOCK(QW_WRITE, &ctx->lock);
  return TSDB_CODE_QRY_TASK_CTX_NOT_EXIST;
}

int32_t qwFailPendingShardFetches(QW_FPARAMS_DEF, SQWTaskCtx *ctx, int32_t code) {
  if (NULL == ctx) {
    return TSDB_CODE_INVALID_PARA;
  }

  SArray *pendingFetches = NULL;
  QW_LOCK(QW_WRITE, &ctx->lock);
  pendingFetches = ctx->pPendingShardFetches;
  ctx->pPendingShardFetches = NULL;
  atomic_store_32(&ctx->pendingShardFetchCount, 0);
  QW_UNLOCK(QW_WRITE, &ctx->lock);
  if (pendingFetches == NULL) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t result = TSDB_CODE_SUCCESS;
  for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pendingFetches); ++i) {
    SQWPendingShardFetch *pending = taosArrayGet(pendingFetches, i);
    if (pending == NULL) {
      result = TSDB_CODE_QRY_INVALID_INPUT;
      continue;
    }
    if (pending->localDeliver != NULL) {
      /* An in-process consumer hears about the failure through its own callback and has no
       * connection to answer. */
      pending->localDeliver(pending->localDeliverParam, NULL, 0, code);
      if (pending->localFreeParam != NULL) {
        pending->localFreeParam(pending->localDeliverParam);
      }
      continue;
    }
    int32_t sendCode = qwBuildAndSendFetchRsp(ctx, pending->fetchMsgType + 1, &pending->connInfo, NULL, 0, code);
    if (TSDB_CODE_SUCCESS == result && TSDB_CODE_SUCCESS != sendCode) {
      result = sendCode;
    }
  }
  taosArrayDestroy(pendingFetches);
  return result;
}

/*
 * The queued client fetches. The window belongs to the stream: a fetch queued here is answered
 * only after every earlier one, so the responses still describe the same result in order.
 * Registration is refused when the queue is full so the caller can tell the client to retry
 * instead of growing server memory without bound.
 */
int32_t qwRegisterPendingClientFetch(SQWTaskCtx *ctx, const SQWPendingClientFetch *fetch) {
  if (NULL == ctx || NULL == fetch) {
    return TSDB_CODE_INVALID_PARA;
  }

  QW_LOCK(QW_WRITE, &ctx->lock);
  if (ctx->pPendingClientFetches == NULL) {
    ctx->pPendingClientFetches = taosArrayInit(2, sizeof(SQWPendingClientFetch));
    if (ctx->pPendingClientFetches == NULL) {
      int32_t code = terrno;
      QW_UNLOCK(QW_WRITE, &ctx->lock);
      return code;
    }
  }

  int32_t window = ctx->fetchWindow > 1 ? ctx->fetchWindow : 1;
  int32_t queued = (int32_t)taosArrayGetSize(ctx->pPendingClientFetches);
  /* One fetch is already owned by the context (dataConnInfo); the queue holds the rest. */
  if (queued + 1 >= window) {
    QW_UNLOCK(QW_WRITE, &ctx->lock);
    return TSDB_CODE_QRY_DUPLICATED_OPERATION;
  }

  if (taosArrayPush(ctx->pPendingClientFetches, fetch) == NULL) {
    int32_t code = terrno;
    QW_UNLOCK(QW_WRITE, &ctx->lock);
    return code;
  }
  QW_UNLOCK(QW_WRITE, &ctx->lock);
  return TSDB_CODE_SUCCESS;
}

int32_t qwPopPendingClientFetch(SQWTaskCtx *ctx, SQWPendingClientFetch *fetch) {
  if (NULL == ctx || NULL == fetch) {
    return TSDB_CODE_INVALID_PARA;
  }

  QW_LOCK(QW_WRITE, &ctx->lock);
  if (ctx->pPendingClientFetches == NULL || taosArrayGetSize(ctx->pPendingClientFetches) == 0) {
    QW_UNLOCK(QW_WRITE, &ctx->lock);
    return TSDB_CODE_QRY_TASK_CTX_NOT_EXIST;
  }
  SQWPendingClientFetch *head = taosArrayGet(ctx->pPendingClientFetches, 0);
  if (head == NULL) {
    QW_UNLOCK(QW_WRITE, &ctx->lock);
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  *fetch = *head;
  taosArrayRemove(ctx->pPendingClientFetches, 0);
  QW_UNLOCK(QW_WRITE, &ctx->lock);
  return TSDB_CODE_SUCCESS;
}

int32_t qwPendingClientFetchCount(SQWTaskCtx *ctx) {
  if (NULL == ctx) {
    return 0;
  }
  QW_LOCK(QW_READ, &ctx->lock);
  int32_t count = ctx->pPendingClientFetches == NULL ? 0 : (int32_t)taosArrayGetSize(ctx->pPendingClientFetches);
  QW_UNLOCK(QW_READ, &ctx->lock);
  return count;
}

int32_t qwFailPendingClientFetches(QW_FPARAMS_DEF, SQWTaskCtx *ctx, int32_t code, bool queryEnd) {
  if (NULL == ctx) {
    return TSDB_CODE_INVALID_PARA;
  }

  SArray *pendingFetches = NULL;
  QW_LOCK(QW_WRITE, &ctx->lock);
  pendingFetches = ctx->pPendingClientFetches;
  ctx->pPendingClientFetches = NULL;
  QW_UNLOCK(QW_WRITE, &ctx->lock);
  if (pendingFetches == NULL) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t result = TSDB_CODE_SUCCESS;
  for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pendingFetches); ++i) {
    SQWPendingClientFetch *pending = taosArrayGet(pendingFetches, i);
    if (pending == NULL) {
      result = TSDB_CODE_QRY_INVALID_INPUT;
      continue;
    }
    int32_t sendCode = TSDB_CODE_SUCCESS;
    if (queryEnd) {
      /* The client is still waiting for these fetches, and a completed empty response is how the
       * stream tells it there is nothing more to ask for. An error response here would turn a
       * normal end into a query failure. */
      SRetrieveTableRsp *pRsp = (SRetrieveTableRsp *)rpcMallocCont(sizeof(SRetrieveTableRsp));
      if (pRsp == NULL) {
        sendCode = terrno;
      } else {
        memset(pRsp, 0, sizeof(*pRsp));
        pRsp->completed = 1;
        sendCode = qwBuildAndSendFetchRsp(ctx, pending->fetchMsgType + 1, &pending->connInfo, pRsp, 0,
                                          TSDB_CODE_SUCCESS);
      }
    } else {
      sendCode = qwBuildAndSendFetchRsp(ctx, pending->fetchMsgType + 1, &pending->connInfo, NULL, 0, code);
    }
    if (TSDB_CODE_SUCCESS == result && TSDB_CODE_SUCCESS != sendCode) {
      result = sendCode;
    }
  }
  taosArrayDestroy(pendingFetches);
  return result;
}

static void freeExplainExecItem(void *param) {
  SExplainExecInfo *pInfo = param;
  taosMemoryFree(pInfo->verboseInfo);
  taosMemoryFree(pInfo->pCorrelationStats);
}

static void freeParaExplainExecItem(void* param) {
  SExplainParaExecInfo* pInfo = param;
  taosMemoryFree(pInfo->execInfo.verboseInfo);
  taosMemoryFree(pInfo->execInfo.pCorrelationStats);
}

static int32_t qwCloneExplainExecInfo(const SExplainExecInfo* pSource, SExplainExecInfo* pTarget) {
  if (NULL == pSource || NULL == pTarget) {
    return TSDB_CODE_INVALID_PARA;
  }

  *pTarget = *pSource;
  pTarget->verboseInfo = NULL;
  pTarget->pCorrelationStats = NULL;
  if (pSource->correlationStatNum > 0) {
    if (NULL == pSource->pCorrelationStats) {
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
    pTarget->pCorrelationStats = taosMemoryMalloc((size_t)pSource->correlationStatNum * sizeof(SExplainCorrelationStat));
    if (NULL == pTarget->pCorrelationStats) {
      return terrno;
    }
    TAOS_MEMCPY(pTarget->pCorrelationStats, pSource->pCorrelationStats,
                (size_t)pSource->correlationStatNum * sizeof(SExplainCorrelationStat));
  }
  if (0 == pSource->verboseLen) {
    return TSDB_CODE_SUCCESS;
  }
  if (NULL == pSource->verboseInfo) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }

  pTarget->verboseInfo = taosMemoryMalloc(pSource->verboseLen);
  if (NULL == pTarget->verboseInfo) {
    return terrno;
  }
  TAOS_MEMCPY(pTarget->verboseInfo, pSource->verboseInfo, pSource->verboseLen);
  return TSDB_CODE_SUCCESS;
}

static int32_t qwCloneParaExplainExecInfo(const SExplainParaExecInfo* pSource, SExplainParaExecInfo* pTarget) {
  if (NULL == pSource || NULL == pTarget) {
    return TSDB_CODE_INVALID_PARA;
  }

  *pTarget = *pSource;
  return qwCloneExplainExecInfo(&pSource->execInfo, &pTarget->execInfo);
}

static int32_t qwCompareParaExplainExecInfo(const void* pLeft, const void* pRight) {
  const SExplainParaExecInfo* pL = pLeft;
  const SExplainParaExecInfo* pR = pRight;
  if (pL->taskId != pR->taskId) return pL->taskId < pR->taskId ? -1 : 1;
  if (pL->paraId != pR->paraId) return pL->paraId < pR->paraId ? -1 : 1;
  if (pL->paraGeneration != pR->paraGeneration) return pL->paraGeneration < pR->paraGeneration ? -1 : 1;
  if (pL->operatorOrdinal != pR->operatorOrdinal) return pL->operatorOrdinal < pR->operatorOrdinal ? -1 : 1;
  return 0;
}

int32_t qwSendExplainResponse(QW_FPARAMS_DEF, SQWTaskCtx *ctx) {
  int32_t     code = TSDB_CODE_SUCCESS;
  qTaskInfo_t taskHandle = ctx->taskHandle;
  SArray*     pExplainSetSnapshot = NULL;
  bool        claimed = false;

  /* The last para, task completion, and TASK_NOTIFY_FINISHED can all try to report the explain
   * stats. Only one of them may send the response for this group. */
  QW_LOCK(QW_WRITE, &ctx->lock);
  if (ctx->explainRsped || ctx->explainSending) {
    QW_UNLOCK(QW_WRITE, &ctx->lock);
    return TSDB_CODE_SUCCESS;
  }
  if (ctx->paraSetVersion > 0) {
    if (ctx->explainCompletionVersion != ctx->paraSetVersion || NULL == ctx->pExplainCompletionSet) {
      QW_TASK_ELOG("explain para-set is incomplete, current:%" PRIu64 ", completion:%" PRIu64,
                   ctx->paraSetVersion, ctx->explainCompletionVersion);
      QW_UNLOCK(QW_WRITE, &ctx->lock);
      return TSDB_CODE_ACTION_IN_PROGRESS;
    }
    pExplainSetSnapshot = taosArrayDup(ctx->pExplainCompletionSet, NULL);
    if (NULL == pExplainSetSnapshot) {
      code = terrno;
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    ctx->explainSending = true;
    claimed = true;
  }
  QW_UNLOCK(QW_WRITE, &ctx->lock);
  QW_ERR_JRET(code);

  SArray *execInfoList = taosArrayInit(4, sizeof(SExplainExecInfo));
  if (NULL == execInfoList) {
    QW_ERR_JRET(terrno);
  }

  QW_ERR_JRET(qGetExplainExecInfo(taskHandle, execInfoList));
  SArray* paraExecInfoList = taosArrayInit(4, sizeof(SExplainParaExecInfo));
  if (paraExecInfoList == NULL) {
    QW_ERR_JRET(terrno);
  }
  SArray* pExplainParaSet = NULL != pExplainSetSnapshot ? pExplainSetSnapshot : ctx->pParaOrder;
  if (ctx->pParas == NULL || pExplainParaSet == NULL || taosArrayGetSize(pExplainParaSet) <= 1) {
    QW_ERR_JRET(qGetParaExplainExecInfo(taskHandle, paraExecInfoList));
  } else {
    for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pExplainParaSet); ++i) {
      SQWExplainParaIdentity* expected = NULL != pExplainSetSnapshot ? taosArrayGet(pExplainParaSet, i) : NULL;
      int32_t* paraId = NULL == pExplainSetSnapshot ? taosArrayGet(pExplainParaSet, i) : &expected->paraId;
      SQWParaCtx** para = paraId == NULL ? NULL : taosHashGet(ctx->pParas, paraId, sizeof(*paraId));
      if (para == NULL || *para == NULL) {
        QW_TASK_ELOG("missing explain para executor, index:%d", i);
        QW_ERR_JRET(TSDB_CODE_QRY_TASK_CTX_NOT_EXIST);
      }
      if ((*para)->taskHandle == NULL) {
        /* The para never started, or was retired before it ran; it contributes no stats. */
        continue;
      }
      if (expected != NULL && (*para)->generation != expected->generation) {
        QW_TASK_ELOG("explain para generation changed after para-set freeze, paraId:%d, expected:%" PRIu64
                     ", actual:%" PRIu64, expected->paraId, expected->generation, (*para)->generation);
        QW_ERR_JRET(TSDB_CODE_QRY_TASK_STATUS_ERROR);
      }
      QW_ERR_JRET(qGetParaExplainExecInfo((*para)->taskHandle, paraExecInfoList));
    }
  }
  taosArraySort(paraExecInfoList, qwCompareParaExplainExecInfo);

  if (ctx->localExec) {
    SExplainLocalRsp localRsp = {0};
    localRsp.rsp.numOfPlans = taosArrayGetSize(execInfoList);
    if (localRsp.rsp.numOfPlans > 0) {
      localRsp.rsp.subplanInfo = taosMemoryCalloc(localRsp.rsp.numOfPlans, sizeof(SExplainExecInfo));
      if (NULL == localRsp.rsp.subplanInfo) {
        QW_ERR_JRET(terrno);
      }
      for (int32_t i = 0; i < localRsp.rsp.numOfPlans; ++i) {
        SExplainExecInfo* pExec = taosArrayGet(execInfoList, i);
        code = qwCloneExplainExecInfo(pExec, &localRsp.rsp.subplanInfo[i]);
        if (TSDB_CODE_SUCCESS != code) {
          tFreeSExplainRsp(&localRsp.rsp);
          QW_ERR_JRET(code);
        }
      }
    }
    localRsp.rsp.numOfParaExecInfo = taosArrayGetSize(paraExecInfoList);
    if (localRsp.rsp.numOfParaExecInfo > 0) {
      localRsp.rsp.paraExecInfo = taosMemoryCalloc(localRsp.rsp.numOfParaExecInfo, sizeof(SExplainParaExecInfo));
      if (localRsp.rsp.paraExecInfo == NULL) {
        tFreeSExplainRsp(&localRsp.rsp);
        QW_ERR_JRET(terrno);
      }
      for (int32_t i = 0; i < localRsp.rsp.numOfParaExecInfo; ++i) {
        SExplainParaExecInfo* pExec = taosArrayGet(paraExecInfoList, i);
        code = qwCloneParaExplainExecInfo(pExec, &localRsp.rsp.paraExecInfo[i]);
        if (TSDB_CODE_SUCCESS != code) {
          tFreeSExplainRsp(&localRsp.rsp);
          QW_ERR_JRET(code);
        }
      }
    }
    localRsp.qId = qId;
    localRsp.cId = cId;
    localRsp.tId = tId;
    localRsp.rId = rId;
    localRsp.eId = eId;
    if (NULL == taosArrayPush(ctx->explainRes, &localRsp)) {
      tFreeSExplainRsp(&localRsp.rsp);
      QW_ERR_JRET(terrno);
    }

    /* The response owns deep copies of both lists; the collected items own their verbose
     * payloads and correlation stats, so release them through their free hooks. */
    taosArrayDestroyEx(execInfoList, freeExplainExecItem);
    execInfoList = NULL;
    taosArrayDestroyEx(paraExecInfoList, freeParaExplainExecItem);
    paraExecInfoList = NULL;
  } else {
    SRpcHandleInfo connInfo = ctx->ctrlConnInfo;
    connInfo.ahandle = NULL;
    QW_TASK_DLOG("send explain response, plans:%d, paraPlans:%d", (int32_t)taosArrayGetSize(execInfoList),
                 (int32_t)taosArrayGetSize(paraExecInfoList));
    int32_t code = qwBuildAndSendExplainRsp(&connInfo, execInfoList, paraExecInfoList);
    taosArrayDestroyEx(execInfoList, freeExplainExecItem);
    execInfoList = NULL;
    taosArrayDestroyEx(paraExecInfoList, freeParaExplainExecItem);
    paraExecInfoList = NULL;

    QW_ERR_JRET(code);
  }

_return:

  taosArrayDestroyEx(execInfoList, freeExplainExecItem);
  taosArrayDestroyEx(paraExecInfoList, freeParaExplainExecItem);
  taosArrayDestroy(pExplainSetSnapshot);
  if (TSDB_CODE_SUCCESS == code) {
    QW_LOCK(QW_WRITE, &ctx->lock);
    ctx->explainRsped = true;
    ctx->explainSending = false;
    QW_UNLOCK(QW_WRITE, &ctx->lock);
  } else if (claimed) {
    QW_LOCK(QW_WRITE, &ctx->lock);
    ctx->explainSending = false;
    QW_UNLOCK(QW_WRITE, &ctx->lock);
  }

  return code;
}

int32_t qwDropTaskCtx(QW_FPARAMS_DEF) {
  char id[sizeof(qId) + sizeof(cId) + sizeof(tId) + sizeof(eId)] = {0};
  QW_SET_QTID(id, qId, cId, tId, eId);
  SQWTaskCtx octx;
  int32_t code = TSDB_CODE_SUCCESS;

  // Acquired rather than looked up: the teardown below holds blockReturnLock, which lives in the
  // context, and the context must stay allocated across taosHashRemove for that to be meaningful.
  SQWTaskCtx *ctx = taosHashAcquire(mgmt->ctxHash, id, sizeof(id));
  if (NULL == ctx) {
    QW_TASK_DLOG_E("drop task ctx does not exist, may be dropped");
    QW_ERR_RET(QW_CTX_NOT_EXISTS_ERR_CODE(mgmt));
  }

  if (atomic_load_32(&ctx->refCount) > 0) {
    QW_TASK_DLOG("defer task ctx drop while handlers are still running, refCount:%d",
                 atomic_load_32(&ctx->refCount));
    /* The last handler to leave sees the event and finishes the drop. */
    QW_SET_EVENT_RECEIVED(ctx, QW_EVENT_DROP);
    qwReleaseTaskCtx(mgmt, ctx);
    return TSDB_CODE_SUCCESS;
  }

  SArray* pendingShardFetches = ctx->pPendingShardFetches;
  ctx->pPendingShardFetches = NULL;
  SArray* pendingClientFetches = ctx->pPendingClientFetches;
  ctx->pPendingClientFetches = NULL;

  if (ctx->pJobInfo && TSDB_CODE_SUCCESS != ctx->pJobInfo->errCode) {
    QW_UPDATE_RSP_CODE(ctx, ctx->pJobInfo->errCode);
  } else {
    QW_UPDATE_RSP_CODE(ctx, TSDB_CODE_TSC_QUERY_CANCELLED);
  }
  int32_t pendingRspCode = ctx->rspCode;
  if (TSDB_CODE_SUCCESS == pendingRspCode) {
    pendingRspCode = TSDB_CODE_TSC_QUERY_CANCELLED;
    QW_SET_RSP_CODE(ctx, pendingRspCode);
  }
  // From here to the end of the teardown the context keeps blockReturnLock for write. Clearing the
  // task handles is what tells a late block return that its producer is gone: it will find nothing
  // and release the block itself instead of putting it into a pool this teardown is destroying.
  QW_LOCK(QW_WRITE, &ctx->blockReturnLock);

  octx = *ctx;

  atomic_store_ptr(&ctx->taskHandle, NULL);
  atomic_store_ptr(&ctx->sinkHandle, NULL);
  atomic_store_ptr(&ctx->pJobInfo, NULL);
  atomic_store_ptr(&ctx->memPoolSession, NULL);
  atomic_store_ptr(&ctx->tbInfo, NULL);
  SSubQQueryScope *pScope = atomic_load_ptr(&ctx->pSubQScope);
  if (pScope && pScope == atomic_val_compare_exchange_ptr(&ctx->pSubQScope, pScope, NULL)) {
    octx.pSubQScope = pScope;
  } else {
    octx.pSubQScope = NULL;
  }

  QW_SET_EVENT_PROCESSED(ctx, QW_EVENT_DROP);

  if (taosHashRemove(mgmt->ctxHash, id, sizeof(id))) {
    QW_UNLOCK(QW_WRITE, &ctx->blockReturnLock);
    QW_TASK_ELOG("taosHashRemove from ctx hash failed, ctx:%p, memPoolSession:%p, job:%p, taskHandle:%p, "
                 "sinkHandle:%p, ctxHash:%p, ctxHashSize:%d, thread:%" PRId64,
                 ctx, octx.memPoolSession, octx.pJobInfo, octx.taskHandle, octx.sinkHandle, mgmt->ctxHash,
                 taosHashGetSize(mgmt->ctxHash), taosGetSelfPthreadId());
    qwReleaseTaskCtx(mgmt, ctx);
    return QW_CTX_NOT_EXISTS_ERR_CODE(mgmt);
  }

  qwCtxRegRemove(id, sizeof(id));
  qwFreeTaskCtx(QW_FPARAMS(), &octx);

  QW_UNLOCK(QW_WRITE, &ctx->blockReturnLock);
  qwReleaseTaskCtx(mgmt, ctx);

  if (pendingShardFetches != NULL) {
    for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pendingShardFetches); ++i) {
      SQWPendingShardFetch* pending = taosArrayGet(pendingShardFetches, i);
      if (pending != NULL) {
        if (pending->localDeliver != NULL) {
          /* In-process consumer: no connection to reply on; release its wait through the callback. */
          pending->localDeliver(pending->localDeliverParam, NULL, 0, pendingRspCode);
          if (pending->localFreeParam != NULL) {
            pending->localFreeParam(pending->localDeliverParam);
          }
          continue;
        }
        int32_t sendCode = qwBuildAndSendFetchRsp(NULL, pending->fetchMsgType + 1, &pending->connInfo, NULL, 0,
                                                  pendingRspCode);
        if (TSDB_CODE_SUCCESS != sendCode) {
          QW_TASK_ELOG("failed to reply pending output shard fetch while dropping, shard:%d, code:%s",
                       pending->outputShardId, tstrerror(sendCode));
        }
      }
    }
    taosArrayDestroy(pendingShardFetches);
  }

  if (pendingClientFetches != NULL) {
    for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pendingClientFetches); ++i) {
      SQWPendingClientFetch* pending = taosArrayGet(pendingClientFetches, i);
      if (pending != NULL) {
        int32_t sendCode = qwBuildAndSendFetchRsp(NULL, pending->fetchMsgType + 1, &pending->connInfo, NULL, 0,
                                                  pendingRspCode);
        if (TSDB_CODE_SUCCESS != sendCode) {
          QW_TASK_ELOG("failed to reply pending client fetch while dropping, code:%s", tstrerror(sendCode));
        }
      }
    }
    taosArrayDestroy(pendingClientFetches);
  }

  QW_TASK_DLOG_E("task ctx dropped");
  
  (void)atomic_add_fetch_64(&gQueryMgmt.stat.taskDestroyNum, 1);

  return code;
}

int32_t qwDropTaskStatus(QW_FPARAMS_DEF) {
  SQWSchStatus  *sch = NULL;
  SQWTaskStatus *task = NULL;
  int32_t        code = 0;

  char id[sizeof(qId) + sizeof(cId) + sizeof(tId) + sizeof(eId)] = {0};
  QW_SET_QTID(id, qId, cId, tId, eId);

  if (qwAcquireScheduler(mgmt, cId, QW_WRITE, &sch)) {
    QW_TASK_WLOG_E("scheduler does not exist");
    return TSDB_CODE_SUCCESS;
  }

  if (qwAcquireTaskStatus(QW_FPARAMS(), QW_WRITE, sch, &task)) {
    qwReleaseScheduler(QW_WRITE, mgmt);

    QW_TASK_WLOG_E("task does not exist");
    return TSDB_CODE_SUCCESS;
  }

  if (taosHashRemove(sch->tasksHash, id, sizeof(id))) {
    QW_TASK_ELOG_E("taosHashRemove task from hash failed");
    QW_ERR_JRET(TSDB_CODE_APP_ERROR);
  }

  QW_TASK_DLOG_E("task status dropped");

_return:

  if (task) {
    qwReleaseTaskStatus(QW_WRITE, sch);
  }
  qwReleaseScheduler(QW_WRITE, mgmt);

  QW_RET(code);
}

int32_t qwUpdateTaskStatus(QW_FPARAMS_DEF, int8_t status, bool dynamicTask) {
  SQWSchStatus  *sch = NULL;
  SQWTaskStatus *task = NULL;
  int32_t        code = 0;

  QW_ERR_RET(qwAcquireScheduler(mgmt, cId, QW_READ, &sch));
  QW_ERR_JRET(qwAcquireTaskStatus(QW_FPARAMS(), QW_READ, sch, &task));

  QW_ERR_JRET(qwSetTaskStatus(QW_FPARAMS(), task, status, dynamicTask));

_return:

  if (task) {
    qwReleaseTaskStatus(QW_READ, sch);
  }
  qwReleaseScheduler(QW_READ, mgmt);

  QW_RET(code);
}

int32_t qwHandleDynamicTaskEnd(QW_FPARAMS_DEF) {
  char id[sizeof(qId) + sizeof(cId) + sizeof(tId) + sizeof(eId)] = {0};
  QW_SET_QTID(id, qId, cId, tId, eId);
  SQWTaskCtx octx;

  SQWTaskCtx *ctx = taosHashGet(mgmt->ctxHash, id, sizeof(id));
  if (NULL == ctx) {
    QW_TASK_DLOG_E("task ctx does not exist, may be dropped");
    QW_ERR_RET(QW_CTX_NOT_EXISTS_ERR_CODE(mgmt));
  }

  if (!ctx->dynamicTask) {
    return TSDB_CODE_SUCCESS;
  }

  QW_ERR_RET(qwUpdateTaskStatus(QW_FPARAMS(), JOB_TASK_STATUS_SUCC, ctx->dynamicTask));

  QW_ERR_RET(qwHandleTaskComplete(QW_FPARAMS(), ctx));

  return TSDB_CODE_SUCCESS;
}

int32_t qwDropTask(QW_FPARAMS_DEF) {
  QW_ERR_RET(qwHandleDynamicTaskEnd(QW_FPARAMS()));
  QW_ERR_RET(qwDropTaskStatus(QW_FPARAMS()));
  QW_ERR_RET(qwDropTaskCtx(QW_FPARAMS()));

  QW_TASK_DLOG_E("task is dropped");

  return TSDB_CODE_SUCCESS;
}

void qwSetHbParam(int64_t refId, SQWHbParam **pParam) {
  int32_t paramIdx = 0;
  int32_t newParamIdx = 0;

  while (true) {
    paramIdx = atomic_load_32(&gQwMgmt.paramIdx);
    if (paramIdx == tListLen(gQwMgmt.param)) {
      newParamIdx = 1;
    } else {
      newParamIdx = paramIdx + 1;
    }

    if (paramIdx == atomic_val_compare_exchange_32(&gQwMgmt.paramIdx, paramIdx, newParamIdx)) {
      break;
    }
  }

  if (paramIdx == tListLen(gQwMgmt.param)) {
    paramIdx = 0;
  }

  gQwMgmt.param[paramIdx].qwrId = gQwMgmt.qwRef;
  gQwMgmt.param[paramIdx].refId = refId;

  *pParam = &gQwMgmt.param[paramIdx];
}

int32_t qwSaveTbVersionInfo(qTaskInfo_t pTaskInfo, SQWTaskCtx *ctx) {
  char       dbFName[TSDB_DB_FNAME_LEN];
  char       tbName[TSDB_TABLE_NAME_LEN];
  STbVerInfo tbInfo;
  int32_t    i = 0;
  int32_t    code = TSDB_CODE_SUCCESS;
  bool       tbGet = false;

  while (true) {
    tbGet = false;
    code = qGetQueryTableSchemaVersion(pTaskInfo, dbFName, TSDB_DB_FNAME_LEN, tbName, TSDB_TABLE_NAME_LEN,
                                       &tbInfo.sversion, &tbInfo.tversion, &tbInfo.rversion, i, &tbGet);
    if (TSDB_CODE_SUCCESS != code || !tbGet) {
      break;
    }

    if (dbFName[0] && tbName[0]) {
      (void)snprintf(tbInfo.tbFName, sizeof(tbInfo.tbFName), "%s.%s", dbFName, tbName);
    } else {
      tbInfo.tbFName[0] = 0;
    }

    if (NULL == ctx->tbInfo) {
      ctx->tbInfo = taosArrayInit(1, sizeof(tbInfo));
      if (NULL == ctx->tbInfo) {
        QW_ERR_RET(terrno);
      }
    }

    if (NULL == taosArrayPush(ctx->tbInfo, &tbInfo)) {
      QW_ERR_RET(terrno);
    }

    i++;
  }

  QW_RET(code);
}

void qwCloseRef(void) {
  taosWLockLatch(&gQwMgmt.lock);
  if (atomic_load_32(&gQwMgmt.qwNum) <= 0 && gQwMgmt.qwRef >= 0) {
    taosCloseRef(gQwMgmt.qwRef);  // ignore error
    gQwMgmt.qwRef = -1;

    taosHashCleanup(gQueryMgmt.pJobInfo);
    gQueryMgmt.pJobInfo = NULL;
  }
  taosWUnLockLatch(&gQwMgmt.lock);
}

void qwDestroySchStatus(SQWSchStatus *pStatus) { taosHashCleanup(pStatus->tasksHash); }

void qwDestroyImpl(void *pMgmt) {
  SQWorker *mgmt = (SQWorker *)pMgmt;
  int8_t    nodeType = mgmt->nodeType;
  int32_t   nodeId = mgmt->nodeId;

  int32_t taskCount = 0;
  int32_t schStatusCount = 0;
  qDebug("start to destroy qworker, type:%d, id:%d, handle:%p", nodeType, nodeId, mgmt);

  if (taosTmrStop(mgmt->hbTimer)) {
    qTrace("stop qworker hb timer may have failed");
  }

  mgmt->hbTimer = NULL;
  taosTmrCleanUp(mgmt->timer);

  uint64_t qId, cId, tId, sId;
  int32_t  eId;
  int64_t  rId = 0;
  void    *pIter = taosHashIterate(mgmt->ctxHash, NULL);

  while (pIter) {
    SQWTaskCtx *ctx = (SQWTaskCtx *)pIter;
    void       *key = taosHashGetKey(pIter, NULL);
    QW_GET_QTID(key, qId, cId, tId, eId);
    sId = ctx->sId;

    // The iterator holds a reference on this context, so it stays allocated while the teardown
    // holds its block-return latch.
    QW_LOCK(QW_WRITE, &ctx->blockReturnLock);
    qwFreeTaskCtx(QW_FPARAMS(), ctx);
    QW_UNLOCK(QW_WRITE, &ctx->blockReturnLock);
    QW_TASK_DLOG_E("task ctx freed");
    pIter = taosHashIterate(mgmt->ctxHash, pIter);
    taskCount++;
  }
  taosHashCleanup(mgmt->ctxHash);

  pIter = taosHashIterate(mgmt->schHash, NULL);
  while (pIter) {
    SQWSchStatus *sch = (SQWSchStatus *)pIter;
    qwDestroySchStatus(sch);

    pIter = taosHashIterate(mgmt->schHash, pIter);
    schStatusCount++;
  }
  taosHashCleanup(mgmt->schHash);
  taosHashCleanup(mgmt->paraQueryLeases);
  mgmt->paraQueryLeases = NULL;
  taosHashCleanup(mgmt->fileSetExtentCache);
  mgmt->fileSetExtentCache = NULL;
  (void)taosThreadMutexDestroy(&mgmt->fileSetExtentLock);
  (void)taosThreadMutexDestroy(&mgmt->paraAdmissionLock);

  *mgmt->destroyed = 1;

  taosMemoryFree(mgmt);

  (void)atomic_sub_fetch_32(&gQwMgmt.qwNum, 1);

  qwCloseRef();

  qDebug("qworker destroyed, type:%d, id:%d, handle:%p, taskCount:%d, schStatusCount: %d", nodeType, nodeId, mgmt,
         taskCount, schStatusCount);
}

int32_t qwOpenRef(void) {
  taosWLockLatch(&gQwMgmt.lock);
  if (gQwMgmt.qwRef < 0) {
    gQwMgmt.qwRef = taosOpenRef(100, qwDestroyImpl);
    if (gQwMgmt.qwRef < 0) {
      taosWUnLockLatch(&gQwMgmt.lock);
      qError("init qworker ref failed");
      QW_RET(gQwMgmt.qwRef);
    }
  }
  if (gQwMgmt.ctxReg == NULL) {
    gQwMgmt.ctxReg =
        taosHashInit(1024, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_ENTRY_LOCK);
    if (gQwMgmt.ctxReg == NULL) {
      taosWUnLockLatch(&gQwMgmt.lock);
      qError("init qworker task ctx index failed");
      QW_RET(terrno);
    }
  }
  taosWUnLockLatch(&gQwMgmt.lock);

  return TSDB_CODE_SUCCESS;
}

int32_t qwCtxRegPut(const void *id, int32_t len, int64_t refId) {
  if (NULL == id || len <= 0 || NULL == gQwMgmt.ctxReg) {
    return TSDB_CODE_QRY_TASK_CTX_NOT_EXIST;
  }
  if (taosHashPut(gQwMgmt.ctxReg, id, len, &refId, sizeof(refId))) {
    return HASH_NODE_EXIST(terrno) ? TSDB_CODE_SUCCESS : terrno;
  }
  return TSDB_CODE_SUCCESS;
}

void qwCtxRegRemove(const void *id, int32_t len) {
  if (NULL != id && len > 0 && NULL != gQwMgmt.ctxReg) {
    TAOS_UNUSED(taosHashRemove(gQwMgmt.ctxReg, id, len));
  }
}

int32_t qwCtxRegGet(const void *id, int32_t len, int64_t *pRefId) {
  if (NULL == id || len <= 0 || NULL == pRefId || NULL == gQwMgmt.ctxReg) {
    return TSDB_CODE_QRY_TASK_CTX_NOT_EXIST;
  }
  const int64_t *p = taosHashGet(gQwMgmt.ctxReg, id, len);
  if (NULL == p) {
    return TSDB_CODE_QRY_TASK_CTX_NOT_EXIST;
  }
  *pRefId = *p;
  return TSDB_CODE_SUCCESS;
}

int32_t qwUpdateTimeInQueue(SQWorker *mgmt, int64_t ts, EQueueType type) {
  if (ts <= 0) {
    return TSDB_CODE_SUCCESS;
  }

  int64_t duration = taosGetTimestampUs() - ts;
  switch (type) {
    case QUERY_QUEUE:
      ++mgmt->stat.msgStat.waitTime[0].num;
      mgmt->stat.msgStat.waitTime[0].total += duration;
      break;
    case FETCH_QUEUE:
      ++mgmt->stat.msgStat.waitTime[1].num;
      mgmt->stat.msgStat.waitTime[1].total += duration;
      break;
    default:
      qError("unsupported queue type %d", type);
      return TSDB_CODE_APP_ERROR;
  }

  return TSDB_CODE_SUCCESS;
}

int64_t qwGetTimeInQueue(SQWorker *mgmt, EQueueType type) {
  SQWTimeInQ *pStat = NULL;
  switch (type) {
    case QUERY_QUEUE:
      pStat = &mgmt->stat.msgStat.waitTime[0];
      return pStat->num ? (pStat->total / pStat->num) : 0;
    case FETCH_QUEUE:
      pStat = &mgmt->stat.msgStat.waitTime[1];
      return pStat->num ? (pStat->total / pStat->num) : 0;
    default:
      qError("unsupported queue type %d", type);
      break;
  }

  return -1;
}

void qwClearExpiredSch(SQWorker *mgmt, SArray *pExpiredSch) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t num = taosArrayGetSize(pExpiredSch);
  for (int32_t i = 0; i < num; ++i) {
    uint64_t     *clientId = taosArrayGet(pExpiredSch, i);
    SQWSchStatus *pSch = NULL;
    if (NULL == clientId) {
      qError("get the %dth client failed, code:%x", i, terrno);
      break;
    }

    code = qwAcquireScheduler(mgmt, *clientId, QW_WRITE, &pSch);
    if (TSDB_CODE_SUCCESS != code) {
      qError("acquire client %" PRIx64 " failed, code:%x", *clientId, code);
      continue;
    }

    if (taosHashGetSize(pSch->tasksHash) <= 0) {
      qwDestroySchStatus(pSch);
      code = taosHashRemove(mgmt->schHash, clientId, sizeof(*clientId));
      qDebug("client %" PRIx64 " destroy result code:%x", *clientId, code);
    }

    qwReleaseScheduler(QW_WRITE, mgmt);
  }
}

void qwDestroyJobInfo(void *job) {
  if (NULL == job) {
    return;
  }

  SQWJobInfo *pJob = (SQWJobInfo *)job;

  taosMemPoolReleaseJob(pJob->memInfo);
  taosHashCleanup(pJob->pSessions);
  pJob->pSessions = NULL;
}

/*
 * Release what the paras of a parallel task own, without destroying the task context itself.
 *
 * The context stays registered (retire keeps it so later messages are answered with the job
 * error), so this is the point where such a task actually gives its memory back: one executor per
 * para, their producer handles, and -- because a sink is destroyed by its last producer release --
 * the sink's cached blocks. Producers go first, the sink last; qwFreeTaskCtx() later sees NULL
 * handles and does nothing, so the two paths cannot free twice.
 *
 * The caller holds ctx->lock and has established that no CQUERY handler is still using the paras.
 */
static void qwFreeParaResourcesLocked(SQWTaskCtx* ctx, int32_t code) {
  if (NULL == ctx || NULL == ctx->pParas) {
    return;
  }

  qTaskInfo_t primaryTask = atomic_load_ptr(&ctx->taskHandle);
  void*       pIter = taosHashIterate(ctx->pParas, NULL);
  while (NULL != pIter) {
    SQWParaCtx* pPara = *(SQWParaCtx**)pIter;
    if (NULL != pPara) {
      QW_LOCK(QW_WRITE, &pPara->lock);
      qTaskInfo_t            task = pPara->taskHandle;
      DataSinkProducerHandle producer = pPara->producer;
      int32_t                paraId = pPara->paraId;
      pPara->taskHandle = NULL;
      pPara->producer = NULL;
      if (pPara->phase < QW_PARA_FINISHED) {
        pPara->phase = QW_PARA_DROPPED;
        pPara->queryInQueue = false;
      }
      QW_UNLOCK(QW_WRITE, &pPara->lock);

      if (NULL != producer) {
        (void)dsFailProducer(producer, code);
        dsReleaseProducer(producer);
      }
      if (NULL != task && task != primaryTask) {
        qDestroyTask(task);
      }
      qDebug("released parallel executor, paraId:%d, task:%p", paraId, task);
    }
    pIter = taosHashIterate(ctx->pParas, pIter);
  }
}

/*
 * Finish the resource release a retire deferred because query handlers were still running.
 * The caller holds ctx->lock and refCount has dropped to zero. The order matches qwStopTask():
 * executors and producers first, the shared sink last.
 */
void qwFinishDeferredParaTeardown(QW_FPARAMS_DEF, SQWTaskCtx *ctx) {
  if (NULL == ctx || !ctx->paraTeardownPending) {
    return;
  }

  int32_t teardownCode = ctx->paraTeardownCode;
  ctx->paraTeardownPending = false;
  ctx->paraTeardownCode = TSDB_CODE_SUCCESS;
  /*
   * Hold blockReturnLock for write across the whole teardown: a consumer may still be returning a
   * handed-over block into one of the para pools, and it resolves that pool under the read side of
   * this latch. Clearing a task handle and destroying its pool must be atomic against that lookup.
   */
  QW_LOCK(QW_WRITE, &ctx->blockReturnLock);
  qwFreeTaskHandleLocked(ctx);
  qwFreeParaResourcesLocked(ctx, teardownCode);
  qwFreeSinkHandle(ctx);
  QW_UNLOCK(QW_WRITE, &ctx->blockReturnLock);
  QW_TASK_DLOG_E("deferred parallel task resources freed");
}

bool qwStopTask(QW_FPARAMS_DEF, SQWTaskCtx    *ctx, bool forceStop, int32_t errCode) {
  int32_t code = TSDB_CODE_SUCCESS;
  bool resFreed = false;
  
  QW_LOCK(QW_WRITE, &ctx->lock);

  qwCloseTaskCorrelation(mgmt, ctx, errCode);
  
  QW_TASK_DLOG("start to stop task, forceStop:%d, error:%s", forceStop, tstrerror(errCode));
  
  if ((!forceStop) && (QW_EVENT_RECEIVED(ctx, QW_EVENT_DROP) || QW_EVENT_PROCESSED(ctx, QW_EVENT_DROP))) {
    QW_TASK_WLOG_E("task already dropping");
    QW_UNLOCK(QW_WRITE, &ctx->lock);
  
    return resFreed;
  }

  if (QW_QUERY_RUNNING(ctx)) {
    code = qwKillTaskHandle(mgmt, ctx, errCode);
    if (TSDB_CODE_SUCCESS != code) {
      QW_TASK_ELOG("task running, async kill failed, error: %x", code);
    } else {
      QW_TASK_DLOG_E("task running, async killed");
    }
    /*
     * Publish the error as well. qwKillTaskHandle cancels every executor (the primary and each
     * para), but a para keeps producing until it observes the task-level status at the end of its
     * execution loop -- and that status is exactly what this sets. Without it, retire would cancel
     * one executor and let the other paras run to completion.
     */
    QW_UPDATE_RSP_CODE(ctx, errCode);
  } else if (QW_FETCH_RUNNING(ctx) || QW_QUICK_FETCH_RUNNING(ctx)) {
    QW_TASK_DLOG_E("task fetching");
    QW_UPDATE_RSP_CODE(ctx, errCode);
    if (forceStop) {
      QW_SET_EVENT_RECEIVED(ctx, QW_EVENT_DROP);
      QW_TASK_DLOG_E("update drop received");
    }
  } else if (forceStop) {
    QW_UPDATE_RSP_CODE(ctx, errCode);
    QW_SET_EVENT_RECEIVED(ctx, QW_EVENT_DROP);
    code = qwDropTask(QW_FPARAMS());
    if (TSDB_CODE_SUCCESS != code) {
      QW_TASK_ELOG("task drop failed, error: %x", code);
    } else {
      QW_TASK_DLOG_E("task dropped");
      resFreed = true;
    }
  } else {
    QW_UPDATE_RSP_CODE(ctx, errCode);

    /*
     * A parallel task also owns one executor and one producer handle per para. Releasing them here
     * is what makes retire actually reclaim memory: the sink is destroyed by the last producer
     * release, so the order has to be producers (and their executors) first, sink last.
     *
     * A query/CQUERY handler that is still running has direct access to the primary handle, the
     * para executors and the shared sink, so the whole teardown has to wait until the last handler
     * has released its reference. qwFinishDeferredParaTeardown() runs it when refCount reaches
     * zero; freeing the sink in this window would hand a live producer a destroyed sink.
     */
    if (atomic_load_32(&ctx->refCount) > 0) {
      QW_TASK_DLOG("defer parallel teardown while handlers are still running, refCount:%d",
                   atomic_load_32(&ctx->refCount));
      ctx->paraTeardownPending = true;
      ctx->paraTeardownCode = errCode;
    } else {
      /* See qwFinishDeferredParaTeardown(): pool teardown and block returns serialize here. */
      QW_LOCK(QW_WRITE, &ctx->blockReturnLock);
      qwFreeTaskHandleLocked(ctx);
      qwFreeParaResourcesLocked(ctx, errCode);
      qwFreeSinkHandle(ctx);
      QW_UNLOCK(QW_WRITE, &ctx->blockReturnLock);
      QW_TASK_DLOG_E("task resources freed");
    }

    resFreed = true;
  }

  QW_UNLOCK(QW_WRITE, &ctx->lock);

  return resFreed;
}

bool qwRetireTask(QW_FPARAMS_DEF, int32_t errCode) {
  SQWTaskCtx    *ctx = NULL;

  int32_t code = qwAcquireTaskCtx(QW_FPARAMS(), &ctx);
  if (TSDB_CODE_SUCCESS != code) {
    return false;
  }

  bool retired = qwStopTask(QW_FPARAMS(), ctx, false, errCode);

  qwReleaseTaskCtx(mgmt, ctx);

  return retired;
}

bool qwRetireJob(SQWJobInfo *pJob) {
  if (NULL == pJob) {
    return false;
  }

  bool  retired = true;
  void *pIter = taosHashIterate(pJob->pSessions, NULL);
  while (pIter) {
    SQWSessionInfo *pSession = (SQWSessionInfo *)pIter;

    if (!qwRetireTask((SQWorker *)pSession->mgmt, pSession->sId, pSession->qId, pSession->cId, pSession->tId, pSession->rId, pSession->eId, pJob->errCode)) {
      retired = false;
    }

    pIter = taosHashIterate(pJob->pSessions, pIter);
  }

  return retired;
}


void qwStopAllTasks(SQWorker *mgmt) {
  uint64_t qId, cId, tId, sId;
  int32_t  eId;
  int64_t  rId = 0;

  void *pIter = taosHashIterate(mgmt->ctxHash, NULL);
  while (pIter) {
    SQWTaskCtx *ctx = (SQWTaskCtx *)pIter;
    void       *key = taosHashGetKey(pIter, NULL);
    QW_GET_QTID(key, qId, cId, tId, eId);

    sId = ctx->sId;

    (void)qwStopTask(QW_FPARAMS(), ctx, true, TSDB_CODE_VND_STOPPED);

    pIter = taosHashIterate(mgmt->ctxHash, pIter);
  }
}


void qwChkDropTimeoutQuery(SQWorker *mgmt, int32_t currTs) {
  uint64_t qId, cId, tId, sId;
  int32_t  eId;
  int64_t  rId = 0;

  void *pIter = taosHashIterate(mgmt->ctxHash, NULL);
  while (pIter) {
    SQWTaskCtx *ctx = (SQWTaskCtx *)pIter;
    if (((ctx->lastAckTs <= 0) || (currTs - ctx->lastAckTs) < tsQueryNoFetchTimeoutSec) && (!QW_EVENT_RECEIVED(ctx, QW_EVENT_DROP))) {
      pIter = taosHashIterate(mgmt->ctxHash, pIter);
      continue;
    }
    
    void       *key = taosHashGetKey(pIter, NULL);
    QW_GET_QTID(key, qId, cId, tId, eId);

    sId = ctx->sId;

#if defined(BUILD_TEST)
    if (!QW_EVENT_RECEIVED(ctx, QW_EVENT_DROP)) {
      QW_TASK_DLOG("idle timeout test expired, lastAckTs:%" PRId64
                   ", nowTs:%d, timeout:%d, code:%x - %s",
                   ctx->lastAckTs, currTs, tsQueryNoFetchTimeoutSec,
                   TSDB_CODE_QRY_NO_FETCH_TIMEOUT,
                   tstrerror(TSDB_CODE_QRY_NO_FETCH_TIMEOUT));
    }
#endif
    (void)qwStopTask(QW_FPARAMS(), ctx, true, (QW_EVENT_RECEIVED(ctx, QW_EVENT_DROP)) ? ctx->rspCode : TSDB_CODE_QRY_NO_FETCH_TIMEOUT);

    pIter = taosHashIterate(mgmt->ctxHash, pIter);
  }
}
