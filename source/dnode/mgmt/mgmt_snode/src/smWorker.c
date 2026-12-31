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

#define _DEFAULT_SOURCE
#include "smInt.h"
#include "stream.h"

void smFreeRpcQitem(void *pItem) {
  SRpcMsg *pMsg = (SRpcMsg *)pItem;
  if (pMsg == NULL) {
    return;
  }

  /*
   * Trigger responses carry the send handle (SMsgSendInfo + SSTriggerAHandle)
   * of the trigger task that issued the request.  When the queue is torn down
   * with such a response still pending, the worker never sees it and nobody
   * else releases the handle, so drop it here together with the message body.
   *
   * A non-NULL info.ahandle means the item still owns its handle, therefore the
   * handle is cleared right after the release: whoever releases a handle must
   * leave the message without ownership so that a second free path cannot
   * release it again.
   */
  if (pMsg->info.ahandle != NULL && tmsgIsStreamTriggerRsp(pMsg->msgType)) {
    dDebug("msg:%p, type:%s ahandle %p freed with queue, trace:0x%" PRIx64 ":0x%" PRIx64, pMsg,
           TMSG_INFO(pMsg->msgType), pMsg->info.ahandle, TRACE_GET_ROOTID(&pMsg->info.traceId),
           TRACE_GET_MSGID(&pMsg->info.traceId));
    destroyAhandle(pMsg->info.ahandle);
    pMsg->info.ahandle = NULL;
  }

  rpcFreeCont(pMsg->pCont);
  pMsg->pCont = NULL;
}

static void smProcessSnodeQueue(SQueueInfo *pInfo, SRpcMsg *pMsg) {
  SSnodeMgmt     *pMgmt = pInfo->ahandle;
  const STraceId *trace = &pMsg->info.traceId;

  dDebug("msg:%p %d, get from snode worker queue", pMsg, pMsg->msgType);

  int32_t code = sndProcessStreamMsg(pMgmt->pSnode, pInfo->workerCb, pMsg, pInfo->timestamp);
  if (code < 0) {
    dGError("snd, msg:%p failed to process stream msg %s since %s", pMsg, TMSG_INFO(pMsg->msgType), tstrerror(code));
  }

  dTrace("msg:%p, is freed", pMsg);
  rpcFreeCont(pMsg->pCont);
  taosFreeQitem(pMsg);
}

static void smSendErrorRrsp(SRpcMsg *pMsg, int32_t errCode) {
  SRpcMsg             rspMsg = {0};

  rspMsg.info = pMsg->info;
  rspMsg.pCont = NULL;
  rspMsg.contLen = 0;
  rspMsg.code = errCode;
  rspMsg.msgType = pMsg->msgType;

  tmsgSendRsp(&rspMsg);
}


static int32_t smGetSingleStreamProgress(SBatchMsg *pMsg, SBatchRspMsg *pRsp) {
  int32_t            code = TSDB_CODE_SUCCESS;
  int32_t            lino = 0;
  SStreamProgressReq req = {0};
  SStreamProgressRsp rsp = {0};
  SStreamTask       *pTask = NULL;
  void              *taskAddr = NULL;

  QUERY_CHECK_CONDITION(pMsg->msgType == TDMT_MND_GET_STREAM_PROGRESS, code, lino, _end, TSDB_CODE_INVALID_MSG);

  // decode req
  code = tDeserializeStreamProgressReq(pMsg->msg, pMsg->msgLen, &req);
  QUERY_CHECK_CODE(code, lino, _end);

  rsp.streamId = req.streamId;
  rsp.fetchIdx = req.fetchIdx;
  rsp.fillHisFinished = true;
  rsp.progressDelay = 0;

  code = streamAcquireTask(req.streamId, req.taskId, &pTask, &taskAddr);
  QUERY_CHECK_CODE(code, lino, _end);
  code = stTriggerTaskGetDelay(pTask, &rsp.progressDelay, &rsp.fillHisFinished);
  QUERY_CHECK_CODE(code, lino, _end);

  // encode response
  pRsp->msgLen = tSerializeStreamProgressRsp(NULL, 0, &rsp);
  QUERY_CHECK_CONDITION(pRsp->msgLen >= 0, code, lino, _end, terrno);
  pRsp->msg = taosMemoryCalloc(1, pRsp->msgLen);
  QUERY_CHECK_NULL(pRsp, code, lino, _end, terrno);
  pRsp->msgLen = tSerializeStreamProgressRsp(pRsp->msg, pRsp->msgLen, &rsp);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    stError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  if (taskAddr != NULL) {
    streamReleaseTask(taskAddr);
  }
  pRsp->reqType = pMsg->msgType;
  pRsp->msgIdx = pMsg->msgIdx;
  pRsp->rspCode = code;
  return code;
}

static int32_t smProcessStreamProgressRequest(SRpcMsg *pMsg) {
  int32_t   code = TSDB_CODE_SUCCESS;
  int32_t   lino = 0;
  SBatchReq batchReq = {0};
  SBatchRsp batchRsp = {0};
  SRpcMsg   rsp = {0};

  code = tDeserializeSBatchReq(pMsg->pCont, pMsg->contLen, &batchReq);
  QUERY_CHECK_CODE(code, lino, _end);

  int32_t msgNum = taosArrayGetSize(batchReq.pMsgs);
  QUERY_CHECK_CONDITION(msgNum > 0 && msgNum < MAX_META_MSG_IN_BATCH, code, lino, _end, TSDB_CODE_INVALID_PARA);
  batchRsp.pRsps = taosArrayInit(msgNum, sizeof(SBatchRspMsg));
  QUERY_CHECK_NULL(batchRsp.pRsps, code, lino, _end, terrno);

  for (int32_t i = 0; i < msgNum; i++) {
    SBatchRspMsg rsp = {0};
    SBatchMsg   *req = TARRAY_GET_ELEM(batchReq.pMsgs, i);
    code = smGetSingleStreamProgress(req, &rsp);
    QUERY_CHECK_CODE(code, lino, _end);
    void *px = taosArrayPush(batchRsp.pRsps, &rsp);
    QUERY_CHECK_NULL(px, code, lino, _end, terrno);
  }

  rsp.contLen = tSerializeSBatchRsp(NULL, 0, &batchRsp);
  QUERY_CHECK_CONDITION(rsp.contLen >= 0, code, lino, _end, terrno);
  rsp.pCont = rpcMallocCont(rsp.contLen);
  QUERY_CHECK_NULL(rsp.pCont, code, lino, _end, terrno);
  rsp.contLen = tSerializeSBatchRsp(rsp.pCont, rsp.contLen, &batchRsp);
  QUERY_CHECK_CONDITION(rsp.contLen >= 0, code, lino, _end, terrno);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    stError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  rsp.msgType = pMsg->msgType;
  rsp.info = pMsg->info;
  rsp.code = code;
  taosArrayDestroyEx(batchReq.pMsgs, tFreeSBatchReqMsg);
  taosArrayDestroyEx(batchRsp.pRsps, tFreeSBatchRspMsg);
  tmsgSendRsp(&rsp);
  return code;
}

static int32_t smReadResultAdmission(const SRpcMsg *msg, SStreamResultAdmission *claim) {
  if (!msg->pCont || msg->contLen <= (int32_t)sizeof(SMsgHead)) return TSDB_CODE_INVALID_MSG;
  return tDeserializeStreamResultAdmission((char *)msg->pCont + sizeof(SMsgHead), msg->contLen - sizeof(SMsgHead),
                                           claim);
}

static void smProcessStreamTriggerQueue(SQueueInfo *pInfo, SRpcMsg *pMsg) {
  int32_t       code = TSDB_CODE_SUCCESS;
  int32_t       lino = 0;
  int64_t       streamId = 0, taskId = 0;
  SStreamTask  *pTask = NULL;
  void         *taskAddr = NULL;
  SMsgSendInfo *ahandle = NULL;

  SSnodeMgmt *pMgmt = pInfo->ahandle;
  STraceId   *trace = &pMsg->info.traceId;
  dGDebug("msg:%p, get from snode-stream-trigger queue, type:%s %" PRIx64 ":%" PRIx64, pMsg, TMSG_INFO(pMsg->msgType), TRACE_GET_ROOTID(trace), TRACE_GET_MSGID(trace));

  if (pMsg->msgType == TDMT_STREAM_VALIDATE_RESULT) {
    SStreamResultAdmission claim = {0};
    code = smReadResultAdmission(pMsg, &claim);
    if (!code) {
      code = streamAcquireTask(claim.streamId, claim.triggerTaskId, &pTask, &taskAddr);
      if (code == TSDB_CODE_STREAM_TASK_NOT_EXIST) code = TSDB_CODE_STREAM_EXEC_CANCELLED;
      if (!code) code = stTriggerTaskValidateResult(pTask, &claim, &pMsg->info);
    }
    if (code) {
      SRpcMsg rsp = {.msgType = TDMT_STREAM_VALIDATE_RESULT_RSP, .info = pMsg->info, .code = code};
      tmsgSendRsp(&rsp);
    }
    goto _exit;
  } else if (pMsg->msgType == TDMT_SND_BATCH_META) {
    code = smProcessStreamProgressRequest(pMsg);
    if (code != TSDB_CODE_SUCCESS) {
      dError("msg:%p, failed to process stream progress request in snode-stream-trigger queue", pMsg);
      TAOS_CHECK_EXIT(code);
    }
    goto _exit;
  } else if (pMsg->msgType == TDMT_STREAM_TRIGGER_CTRL) {
    SSTriggerCtrlRequest ctrlReq = {0};
    code = tDeserializeSTriggerCtrlRequest(pMsg->pCont, pMsg->contLen, &ctrlReq);
    if (code != TSDB_CODE_SUCCESS) {
      dError("msg:%p, invalid trigger control request in snode-stream-trigger queue", pMsg);
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    streamId = ctrlReq.streamId;
    taskId = ctrlReq.taskId;
  } else {
    ahandle = pMsg->info.ahandle;
    if (ahandle == NULL) {
      dError("empty ahandle for msg %s", TMSG_INFO(pMsg->msgType));
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    SSTriggerAHandle* pAhandle = ahandle->param;
    if (pAhandle == NULL) {
      dError("empty trigger ahandle for msg %s", TMSG_INFO(pMsg->msgType));
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    streamId = pAhandle->streamId;
    taskId = pAhandle->taskId;
  }

  TAOS_CHECK_EXIT(streamAcquireTask(streamId, taskId, &pTask, &taskAddr));
  if (pTask->type != STREAM_TRIGGER_TASK) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }

  int64_t errTaskId = 0;
  code = stTriggerTaskProcessRsp(pTask, pMsg, &errTaskId);
  if (code != TSDB_CODE_SUCCESS) {
    streamHandleTaskError(pTask->streamId, errTaskId, code);
    TAOS_CHECK_EXIT(code);
  }

_exit:
  if (taskAddr != NULL) {
    streamReleaseTask(taskAddr);
  }
  /*
   * Release on the ownership marker itself instead of the branch-local copy, so a message
   * that took another path through this function cannot keep its handle.  A non-NULL
   * info.ahandle means the item still owns it, which is the contract the queue free hook
   * (smFreeRpcQitem) relies on to release a dropped response exactly once.
   */
  if (pMsg->info.ahandle != NULL && tmsgIsStreamTriggerRsp(pMsg->msgType)) {
    destroyAhandle(pMsg->info.ahandle);
    pMsg->info.ahandle = NULL;
  }
  dTrace("msg:%p, is freed, code:%d", pMsg, code);
  rpcFreeCont(pMsg->pCont);
  taosFreeQitem(pMsg);
  if (code) {
    stError("%s failed at line %d, error:%s", __FUNCTION__, lino, tstrerror(code));
  }
}
static int32_t smDispatchStreamTriggerRsp(struct SDispatchWorkerPool *pPool, void *pParam, int32_t *pWorkerIdx) {
  int32_t       code = TSDB_CODE_SUCCESS;
  int32_t       lino = 0;
  SBatchReq     batchReq = {0};
  SRpcMsg      *pMsg = (SRpcMsg *)pParam;
  int64_t       streamId = 0, taskId = 0, sessionId = 0;
  void         *taskAddr = NULL;
  SMsgSendInfo *ahandle = NULL;

  dDebug("dispatch snode %s msg", TMSG_INFO(pMsg->msgType));

  if (pMsg->msgType == TDMT_STREAM_VALIDATE_RESULT) {
    SStreamResultAdmission claim = {0};
    TAOS_CHECK_EXIT(smReadResultAdmission(pMsg, &claim));
    streamId = claim.streamId;
    taskId = claim.triggerTaskId;
    sessionId = claim.sessionId;
  } else if (pMsg->msgType == TDMT_SND_BATCH_META) {
    code = tDeserializeSBatchReq(pMsg->pCont, pMsg->contLen, &batchReq);
    if (code != TSDB_CODE_SUCCESS) {
      dError("msg:%p, failed to deserialize batch meta request", pMsg);
      TAOS_CHECK_EXIT(TSDB_CODE_MSG_NOT_PROCESSED);
    }
    // tDeserializeSBatchReq returns success with pMsgs == NULL when the wire-declared message
    // count is <= 0, so indexing the array unconditionally would dereference NULL here - on
    // the dispatch path, which tAddTaskIntoDispatchWorkerPool runs synchronously under
    // poolLock for every TDMT_SND_BATCH_META frame.
    if (taosArrayGetSize(batchReq.pMsgs) <= 0) {
      dError("msg:%p, batch meta request carries no message", pMsg);
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
    }
    SBatchMsg         *pReq = taosArrayGet(batchReq.pMsgs, 0);
    SStreamProgressReq req = {0};
    code = tDeserializeStreamProgressReq(pReq->msg, pReq->msgLen, &req);
    if (code != TSDB_CODE_SUCCESS) {
      dError("msg:%p, failed to deserialize stream progress request", pMsg);
      TAOS_CHECK_EXIT(TSDB_CODE_MSG_NOT_PROCESSED);
    }
    streamId = req.streamId;
    taskId = req.taskId;
    sessionId = 1;
  } else if (pMsg->msgType == TDMT_STREAM_TRIGGER_CTRL) {
    SSTriggerCtrlRequest ctrlReq = {0};
    code = tDeserializeSTriggerCtrlRequest(pMsg->pCont, pMsg->contLen, &ctrlReq);
    if (code != TSDB_CODE_SUCCESS) {
      dError("msg:%p, failed to deserialize trigger control request", pMsg);
      TAOS_CHECK_EXIT(TSDB_CODE_MSG_NOT_PROCESSED);
    }
    streamId = ctrlReq.streamId;
    taskId = ctrlReq.taskId;
    sessionId = ctrlReq.sessionId;
  } else {
    ahandle = pMsg->info.ahandle;
    if (ahandle == NULL) {
      dError("empty ahandle for msg %s", TMSG_INFO(pMsg->msgType));
      TAOS_CHECK_EXIT(TSDB_CODE_MSG_NOT_PROCESSED);
    }
    SSTriggerAHandle* pAhandle = ahandle->param;
    if (pAhandle == NULL) {
      dError("empty trigger ahandle for msg %s", TMSG_INFO(pMsg->msgType));
      TAOS_CHECK_EXIT(TSDB_CODE_MSG_NOT_PROCESSED);
    }
    streamId = pAhandle->streamId;
    taskId = pAhandle->taskId;
    sessionId = pAhandle->sessionId;
  }

  if (sessionId >= STREAM_TRIGGER_FIRST_RECALC_SESSIONID &&
      sessionId < STREAM_TRIGGER_FIRST_RECALC_SESSIONID + STREAM_TRIGGER_RECALC_SESSIONS) {
    sessionId = STREAM_TRIGGER_HISTORY_SESSIONID;
  }
  int64_t  buf[] = {streamId, taskId, sessionId};
  uint32_t hashVal = MurmurHash3_32((const char *)buf, sizeof(buf));
  *pWorkerIdx = hashVal % tsNumOfStreamTriggerThreads;

_exit:
  taosArrayDestroyEx(batchReq.pMsgs, tFreeSBatchReqMsg);
  if (taskAddr != NULL) {
    streamReleaseTask(taskAddr);
  }
  if (code) {
    /*
     * Ownership of ahandle stays with the caller: dmProcessNodeMsg() releases
     * it when the message cannot be handed over to a worker, so releasing it
     * here would double free the same handle.
     */
    stError("%s failed at line %d, error:%s", __FUNCTION__, lino, tstrerror(code));
  }

  return code;
}

int32_t smStartWorker(SSnodeMgmt *pMgmt) {
  int32_t code = 0;

  SSingleWorkerCfg cfg = {
      .min = tsNumOfStreamRunnerThreads,
      .max = tsNumOfStreamRunnerThreads,
      .name = "snode-stream-runner",
      .fp = (FItem)smProcessSnodeQueue,
      .param = pMgmt,
      .poolType = QUERY_AUTO_QWORKER_POOL,
      .stopNoWaitQueue = true,
  };

  if ((code = tSingleWorkerInit(&pMgmt->runnerWorker, &cfg)) != 0) {
    dError("failed to start snode runner worker since %s", tstrerror(code));
    return code;
  }
  taosQueueSetFreeFp(pMgmt->runnerWorker.queue, smFreeRpcQitem);
  for (int32_t index = 0; index < SNODE_HISTORY_RUNNER_QUEUES; ++index) {
    STaosQueue *queue = tQueryAutoQWorkerAllocQueue(pMgmt->runnerWorker.pool, pMgmt, (FItem)smProcessSnodeQueue);
    if (queue == NULL) {
      dError("failed to allocate snode history runner queue:%d since %s", index, tstrerror(terrno));
      return terrno;
    }
    taosQueueSetFreeFp(queue, smFreeRpcQitem);
    pMgmt->historyRunnerQueues[index] = queue;
  }

  // A reload probe can synchronously validate or replicate a checkpoint through mnode.
  // The receiving peer must be able to serve that I/O while a probe is in flight.
  cfg.min = 1;
  cfg.max = 1;
  cfg.name = "snode-stream-checkpoint";
  TAOS_CHECK_RETURN(tSingleWorkerInit(&pMgmt->checkpointWorker, &cfg));
  taosQueueSetFreeFp(pMgmt->checkpointWorker.queue, smFreeRpcQitem);
  cfg.name = "snode-stream-reload";
  TAOS_CHECK_RETURN(tSingleWorkerInit(&pMgmt->reloadWorker, &cfg));
  taosQueueSetFreeFp(pMgmt->reloadWorker.queue, smFreeRpcQitem);
  cfg.name = "snode-stream-reload-status";
  TAOS_CHECK_RETURN(tSingleWorkerInit(&pMgmt->reloadStatusWorker, &cfg));
  taosQueueSetFreeFp(pMgmt->reloadStatusWorker.queue, smFreeRpcQitem);

  SDispatchWorkerPool* pTriggerPool = &pMgmt->triggerWorkerPool;
  pTriggerPool->max = tsNumOfStreamTriggerThreads;
  pTriggerPool->name = "snode-stream-trigger";
  code = tDispatchWorkerInit(pTriggerPool);
  if (code != 0) {
    dError("failed to start snode stream-trigger worker since %s", tstrerror(code));
    return code;
  }
  code = tDispatchWorkerAllocQueue(pTriggerPool, pMgmt, (FItem)smProcessStreamTriggerQueue, smDispatchStreamTriggerRsp);
  if (code != 0) {
    dError("failed to start snode stream-trigger worker since %s", tstrerror(code));
    return code;
  }
  for (int32_t i = 0; i < pTriggerPool->num; ++i) {
    taosQueueSetFreeFp(pTriggerPool->pWorkers[i].queue, smFreeRpcQitem);
  }

  dDebug("snode workers are initialized");
  return code;
}

void smStopWorker(SSnodeMgmt *pMgmt) {
  tSingleWorkerCleanup(&pMgmt->reloadStatusWorker);
  tSingleWorkerCleanup(&pMgmt->reloadWorker);
  tSingleWorkerCleanup(&pMgmt->checkpointWorker);
  tSingleWorkerCleanup(&pMgmt->runnerWorker);
  for (int32_t index = 0; index < SNODE_HISTORY_RUNNER_QUEUES; ++index) {
    taosCloseQueue(pMgmt->historyRunnerQueues[index]);
    pMgmt->historyRunnerQueues[index] = NULL;
  }
  tDispatchWorkerCleanup(&pMgmt->triggerWorkerPool);
  dDebug("snode workers are closed");
}

int32_t smPutMsgToQueue(SSnodeMgmt *pMgmt, EQueueType qtype, SRpcMsg *pRpc) {
  int32_t  code;
  SRpcMsg *pMsg;

  code = taosAllocateQitem(sizeof(SRpcMsg), RPC_QITEM, pRpc->contLen, (void **)&pMsg);
  if (code) {
    rpcFreeCont(pRpc->pCont);
    pRpc->pCont = NULL;
    return code = terrno;
  }

  SSnode *pSnode = pMgmt->pSnode;
  if (pSnode == NULL) {
    code = terrno;
    dError("msg:%p failed to put into snode queue since %s, type:%s qtype:%d len:%d", pMsg, tstrerror(code),
           TMSG_INFO(pMsg->msgType), qtype, pRpc->contLen);
    taosFreeQitem(pMsg);
    rpcFreeCont(pRpc->pCont);
    pRpc->pCont = NULL;
    return code;
  }

  memcpy(pMsg, pRpc, sizeof(SRpcMsg));
  pRpc->pCont = NULL;

  switch (qtype) {
    case STREAM_RUNNER_QUEUE:
      code = smPutMsgToRunnerQueue(pMgmt, pMsg);
      break;
    case STREAM_TRIGGER_QUEUE:
      code = smPutMsgToTriggerQueue(pMgmt, pMsg);
      break;
    default:
      code = TSDB_CODE_INVALID_PARA;
      rpcFreeCont(pMsg->pCont);
      taosFreeQitem(pMsg);
      return code;
  }
  if (code != TSDB_CODE_SUCCESS) {
    rpcFreeCont(pMsg->pCont);
    taosFreeQitem(pMsg);
  }
  return code;
}

int32_t smPutMsgToRunnerQueue(SSnodeMgmt *pMgmt, SRpcMsg *pMsg) {
  SSingleWorker *pWorker = &pMgmt->runnerWorker;
  if (pMsg->msgType == TDMT_STREAM_TRIGGER_CALC && pMsg->pCont != NULL &&
      pMsg->contLen >= (int32_t)(sizeof(SMsgHead) + sizeof(int32_t) + 3 * sizeof(int64_t))) {
    const char *body = (const char *)pMsg->pCont + sizeof(SMsgHead);
    int32_t frameLength = 0;
    memcpy(&frameLength, body, sizeof(frameLength));
    if (frameLength >= (int32_t)(3 * sizeof(int64_t)) &&
        frameLength <= pMsg->contLen - (int32_t)(sizeof(SMsgHead) + sizeof(frameLength))) {
      int64_t streamId = 0;
      int64_t sessionId = 0;
      const char *identity = body + sizeof(frameLength);
      memcpy(&streamId, identity, sizeof(streamId));
      memcpy(&sessionId, identity + 2 * sizeof(int64_t), sizeof(sessionId));
      if (sessionId == STREAM_TRIGGER_HISTORY_SESSIONID ||
          (sessionId >= STREAM_TRIGGER_FIRST_RECALC_SESSIONID &&
           sessionId < STREAM_TRIGGER_FIRST_RECALC_SESSIONID + STREAM_TRIGGER_RECALC_SESSIONS)) {
        uint32_t index = MurmurHash3_32((const char *)&streamId, sizeof(streamId)) % SNODE_HISTORY_RUNNER_QUEUES;
        dTrace("msg:%p, stream:0x%" PRIx64 ", history runner queue:%u", pMsg, streamId, index);
        return taosWriteQitem(pMgmt->historyRunnerQueues[index], pMsg);
      }
    }
  }

  dTrace("msg:%p, put into worker %s", pMsg, pWorker->name);
  return taosWriteQitem(pWorker->queue, pMsg);
}

int32_t smPutMsgToReloadQueue(SSnodeMgmt *pMgmt, SRpcMsg *pMsg) {
  // CLOSED and THAW must stay ordered with ARM. Only read-only, nonblocking checks bypass it.
  SStreamReloadProbe probe = {0};
  if (pMsg->pCont && pMsg->contLen > (int32_t)sizeof(SMsgHead) &&
      !tDeserializeStreamReloadProbe((const SMsgHead *)pMsg->pCont + 1, pMsg->contLen - sizeof(SMsgHead), &probe) &&
      (probe.mode == STREAM_RELOAD_RESTORED || probe.mode == STREAM_RELOAD_VERIFY_STOP))
    return taosWriteQitem(pMgmt->reloadStatusWorker.queue, pMsg);
  return taosWriteQitem(pMgmt->reloadWorker.queue, pMsg);
}

int32_t smPutMsgToCheckpointQueue(SSnodeMgmt *pMgmt, SRpcMsg *pMsg) {
  return taosWriteQitem(pMgmt->checkpointWorker.queue, pMsg);
}

int32_t smPutMsgToTriggerQueue(SSnodeMgmt *pMgmt, SRpcMsg *pMsg) {
  int32_t code = tAddTaskIntoDispatchWorkerPool(&pMgmt->triggerWorkerPool, pMsg);
  stDebug("msg:%p, put into pool %s, code %d", pMsg, pMgmt->triggerWorkerPool.name, code);
  return code;
}
