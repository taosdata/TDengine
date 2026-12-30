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
#include "mmInt.h"
#include "query.h"
#include "executor.h"
#include "streamMsg.h"
#include "stream.h"
#include "streamReader.h"

static void mmFreeRpcQitem(void *pItem) {
  SRpcMsg *pMsg = (SRpcMsg *)pItem;
  rpcFreeCont(pMsg->pCont);
}

#define PROCESS_THRESHOLD (2000 * 1000)

static inline int32_t mmAcquire(SMnodeMgmt *pMgmt) {
  int32_t code = 0;
  (void)taosThreadRwlockRdlock(&pMgmt->lock);
  if (pMgmt->stopped) {
    code = TSDB_CODE_MNODE_STOPPED;
  } else {
    (void)atomic_add_fetch_32(&pMgmt->refCount, 1);
  }
  (void)taosThreadRwlockUnlock(&pMgmt->lock);
  return code;
}

static inline void mmRelease(SMnodeMgmt *pMgmt) {
  (void)taosThreadRwlockRdlock(&pMgmt->lock);
  (void)atomic_sub_fetch_32(&pMgmt->refCount, 1);
  (void)taosThreadRwlockUnlock(&pMgmt->lock);
}

static inline void mmSendRsp(SRpcMsg *pMsg, int32_t code) {
  SRpcMsg rsp = {
      .code = code,
      .pCont = pMsg->info.rsp,
      .contLen = pMsg->info.rspLen,
      .info = pMsg->info,
  };
  tmsgSendRsp(&rsp);
}

static void mmProcessRpcMsg(SQueueInfo *pInfo, SRpcMsg *pMsg) {
  SMnodeMgmt *pMgmt = pInfo->ahandle;
  pMsg->info.node = pMgmt->pMnode;

  const STraceId *trace = &pMsg->info.traceId;
  dGTrace("msg:%p, get from mnode queue, type:%s", pMsg, TMSG_INFO(pMsg->msgType));

  int32_t code = mndProcessRpcMsg(pMsg, pInfo);
  if (pMsg->msgType == TDMT_MND_STREAM_HANDOFF_UNDO) {
    int32_t saved = terrno;
    int32_t ret = mndTrackReloadUndo(pMgmt->pMnode, trace->msgId, false);
    if (ret) dGWarn("failed to release queued reload undo: %s", tstrerror(ret));
    terrno = saved;
  }

  if (pInfo->timestamp != 0) {
    int64_t cost = taosGetTimestampUs() - pInfo->timestamp;
    if (cost > PROCESS_THRESHOLD) {
      dGWarn("worker:%d,message has been processed for too long, type:%s, cost: %" PRId64 "s", pInfo->threadNum,
             TMSG_INFO(pMsg->msgType), cost / (1000 * 1000));
    }
  }

  if (IsReq(pMsg) && pMsg->info.handle != NULL && code != TSDB_CODE_ACTION_IN_PROGRESS) {
    if (code != 0 && terrno != 0) code = terrno;
    mmSendRsp(pMsg, code);
  } else {
    rpcFreeCont(pMsg->info.rsp);
    pMsg->info.rsp = NULL;
  }

  if (code == TSDB_CODE_SYN_NOT_LEADER || code == TSDB_CODE_SYN_RESTORING) {
    mndPostProcessQueryMsg(pMsg);
  }

  dGTrace("msg:%p is freed, code:%s", pMsg, tstrerror(code));
  rpcFreeCont(pMsg->pCont);
  taosFreeQitem(pMsg);
}

static void mmProcessWriteRpcMsg(SQueueInfo *pInfo, SRpcMsg *pMsg) {
  bool previous = mndWriteContextEnter();
  mmProcessRpcMsg(pInfo, pMsg);
  mndWriteContextLeave(previous);
}

typedef struct {
  FMndXnodeWrite writeFp;
  void          *arg;
  TdThreadMutex  mutex;
  TdThreadCond   ready;
  bool           done;
  int32_t        code;
} SMmXnodeWrite;

static void mmFinishXnodeWrite(SMmXnodeWrite *write, int32_t code) {
  (void)taosThreadMutexLock(&write->mutex);
  write->code = code;
  write->done = true;
  (void)taosThreadCondSignal(&write->ready);
  (void)taosThreadMutexUnlock(&write->mutex);
}

static void mmCancelXnodeWrite(void *item) {
  mmFinishXnodeWrite(*(SMmXnodeWrite **)item, TSDB_CODE_MNODE_STOPPED);
}

static void mmProcessXnodeWrite(SQueueInfo *pInfo, void *item) {
  SMnodeMgmt    *pMgmt = pInfo->ahandle;
  SMmXnodeWrite *write = *(SMmXnodeWrite **)item;
  taosFreeQitem(item);
  terrno = 0;
  bool previous = mndWriteContextEnter();
  int32_t code = write->writeFp(pMgmt->pMnode, write->arg);
  mndWriteContextLeave(previous);
  mmFinishXnodeWrite(write, code);
}

static int32_t mmWaitXnodeWrite(SMmXnodeWrite *write) {
  int32_t code = 0;
  while (!write->done) {
    if (code == 0) {
      code = taosThreadCondWait(&write->ready, &write->mutex);
      if (code != 0) dError("failed to wait for xnode write notification since %s", tstrerror(code));
    } else {
      (void)taosThreadMutexUnlock(&write->mutex);
      taosMsleep(1);
      (void)taosThreadMutexLock(&write->mutex);
    }
  }
  return write->code;
}

int32_t mmRunXnodeWrite(void *mgmt, FMndXnodeWrite writeFp, void *arg) {
  SMnodeMgmt *pMgmt = mgmt;
  if (pMgmt == NULL || writeFp == NULL) return TSDB_CODE_INVALID_PARA;
  int32_t code = mmAcquire(pMgmt);
  if (code != 0) return code;

  SQWorkerPool   *pool = pMgmt->writeWorker.pool;
  SMmXnodeWrite   write = {.writeFp = writeFp, .arg = arg};
  SMmXnodeWrite **item = NULL;
  if (pMgmt->xnodeWriteQueue == NULL || pool == NULL || pool->num != 1 || pool->max != 1) {
    dError("cannot delegate xnode write without a single mnode-write worker");
    code = TSDB_CODE_INTERNAL_ERROR;
    goto _OVER;
  }
  if (taosThreadEqual(taosThreadSelf(), pool->workers[0].thread)) {
    dError("refusing recursive xnode write on mnode-write worker");
    code = TSDB_CODE_INTERNAL_ERROR;
    goto _OVER;
  }
  code = taosAllocateQitem(sizeof(*item), DEF_QITEM, 0, (void **)&item);
  if (code != 0) goto _OVER;
  code = taosThreadMutexInit(&write.mutex, NULL);
  if (code != 0) goto _OVER;
  code = taosThreadCondInit(&write.ready, NULL);
  if (code != 0) goto _DESTROY_MUTEX;
  code = taosThreadMutexLock(&write.mutex);
  if (code != 0) goto _DESTROY_COND;
  *item = &write;
  code = taosWriteQitem(pMgmt->xnodeWriteQueue, item);
  if (code == 0) {
    item = NULL;
    code = mmWaitXnodeWrite(&write);
  }
  (void)taosThreadMutexUnlock(&write.mutex);
_DESTROY_COND:
  (void)taosThreadCondDestroy(&write.ready);
_DESTROY_MUTEX:
  (void)taosThreadMutexDestroy(&write.mutex);
_OVER:
  taosFreeQitem(item);
  mmRelease(pMgmt);
  TAOS_RETURN(code);
}

static void mmProcessSyncMsg(SQueueInfo *pInfo, SRpcMsg *pMsg) {
  SMnodeMgmt *pMgmt = pInfo->ahandle;
  pMsg->info.node = pMgmt->pMnode;

  const STraceId *trace = &pMsg->info.traceId;
  dGTrace("msg:%p, get from mnode-sync queue", pMsg);

  SMsgHead *pHead = pMsg->pCont;
  pHead->contLen = ntohl(pHead->contLen);
  pHead->vgId = ntohl(pHead->vgId);

  int32_t code = mndProcessSyncMsg(pMsg);

  dGTrace("msg:%p, is freed, code:0x%x", pMsg, code);
  rpcFreeCont(pMsg->pCont);
  taosFreeQitem(pMsg);
}

static void mmProcessStreamHbMsg(SQueueInfo *pInfo, SRpcMsg *pMsg) {
  SMnodeMgmt *pMgmt = pInfo->ahandle;
  pMsg->info.node = pMgmt->pMnode;

  const STraceId *trace = &pMsg->info.traceId;
  dGTrace("msg:%p, get from mnode-stream-mgmt queue", pMsg);

  (void)mndProcessStreamHb(pMsg);

  dTrace("msg:%p, is freed", pMsg);
  rpcFreeCont(pMsg->pCont);
  taosFreeQitem(pMsg);
}


static inline int32_t mmPutMsgToWorker(SMnodeMgmt *pMgmt, SSingleWorker *pWorker, SRpcMsg *pMsg) {
  const STraceId *trace = &pMsg->info.traceId;
  int32_t         code = 0;
  if ((code = mmAcquire(pMgmt)) == 0) {
    if(tsSyncLogHeartbeat){
      dGInfo("msg:%p, put into %s queue, type:%s", pMsg, pWorker->name, TMSG_INFO(pMsg->msgType));
    }
    else{
      dGTrace("msg:%p, put into %s queue, type:%s", pMsg, pWorker->name, TMSG_INFO(pMsg->msgType));
    }
    // Mark before publishing the queue item. The worker may finish and free pMsg immediately.
    bool    undo = pMsg->msgType == TDMT_MND_STREAM_HANDOFF_UNDO;
    int64_t msgId = trace->msgId;
    if (undo) code = mndTrackReloadUndo(pMgmt->pMnode, msgId, true);
    if (!code) {
      code = taosWriteQitem(pWorker->queue, pMsg);
      if (code && undo) TAOS_UNUSED(mndTrackReloadUndo(pMgmt->pMnode, msgId, false));
    }
    mmRelease(pMgmt);
    return code;
  } else {
    dGTrace("msg:%p, failed to put into %s queue since %s, type:%s", pMsg, pWorker->name, tstrerror(code),
            TMSG_INFO(pMsg->msgType));
    return code;
  }
}

// Only requests may wait for remote Trigger work. Replies and Raft proposals stay on mnode-write.
static SSingleWorker *mmSelectWriteWorker(SMnodeMgmt *pMgmt, const SRpcMsg *pMsg) {
  if (pMsg->msgType == TDMT_MND_STREAM_HANDOFF || pMsg->msgType == TDMT_MND_STREAM_HANDOFF_UNDO)
    return &pMgmt->handoffWorker;
  return &pMgmt->writeWorker;
}

int32_t mmPutMsgToWriteQueue(SMnodeMgmt *pMgmt, SRpcMsg *pMsg) {
  pMsg->xnodeTaskCheckVersion = 0;
  pMsg->xnodeTaskCheckDeadline = 0;
  pMsg->xnodeTaskCheckId = 0;
  pMsg->xnodeTaskCheckAttempts = 0;
  return mmPutMsgToWorker(pMgmt, mmSelectWriteWorker(pMgmt, pMsg), pMsg);
}

int32_t mmPutMsgToXnodeCallQueue(SMnodeMgmt *pMgmt, SRpcMsg *pMsg) {
  // Xnode control calls are the only messages whose handler blocks on another
  // process (an HTTP call into xnoded). They must never run on the single
  // mnode-write worker: xnoded writes job/task state back to mnode from inside
  // those requests, so sharing the worker deadlocks both sides until the HTTP
  // request times out. Reset the RDB target-check fields here as the write
  // queue does, because the create/update task handlers may re-queue to the
  // task-check worker from this one.
  pMsg->xnodeTaskCheckVersion = 0;
  pMsg->xnodeTaskCheckDeadline = 0;
  pMsg->xnodeTaskCheckId = 0;
  pMsg->xnodeTaskCheckAttempts = 0;
  return mmPutMsgToWorker(pMgmt, &pMgmt->xnodeCallWorker, pMsg);
}

int32_t mmPutMsgToArbQueue(SMnodeMgmt *pMgmt, SRpcMsg *pMsg) {
  return mmPutMsgToWorker(pMgmt, &pMgmt->arbWorker, pMsg);
}

int32_t mmPutMsgToAuditQueue(SMnodeMgmt *pMgmt, SRpcMsg *pMsg) {
  return mmPutMsgToWorker(pMgmt, &pMgmt->auditWorker, pMsg);
}

int32_t mmPutMsgToSyncQueue(SMnodeMgmt *pMgmt, SRpcMsg *pMsg) {
  return mmPutMsgToWorker(pMgmt, &pMgmt->syncWorker, pMsg);
}

int32_t mmPutMsgToSyncRdQueue(SMnodeMgmt *pMgmt, SRpcMsg *pMsg) {
  return mmPutMsgToWorker(pMgmt, &pMgmt->syncRdWorker, pMsg);
}

int32_t mmPutMsgToReadQueue(SMnodeMgmt *pMgmt, SRpcMsg *pMsg) {
  return mmPutMsgToWorker(pMgmt, &pMgmt->readWorker, pMsg);
}

int32_t mmPutMsgToStatusQueue(SMnodeMgmt *pMgmt, SRpcMsg *pMsg) {
  return mmPutMsgToWorker(pMgmt, &pMgmt->statusWorker, pMsg);
}

int32_t mmPutMsgToQueryQueue(SMnodeMgmt *pMgmt, SRpcMsg *pMsg) {
  int32_t         code = 0;
  int32_t         qType = 0;
  const STraceId *trace = &pMsg->info.traceId;

  if (NULL == pMgmt->pMnode) {
    code = TSDB_CODE_MNODE_NOT_FOUND;
    dGError("msg:%p, stop to pre-process in mnode since %s, type:%s", pMsg, tstrerror(code), TMSG_INFO(pMsg->msgType));
    return code;
  }

  pMsg->info.node = pMgmt->pMnode;
  if ((code = mndPreProcessQueryMsg(pMsg, &qType)) != 0) {
    dGError("msg:%p, failed to pre-process in mnode since %s, type:%s", pMsg, tstrerror(code),
            TMSG_INFO(pMsg->msgType));
    return code;
  }

  if (qType == TASK_TYPE_QUERY) {
    return mmPutMsgToWorker(pMgmt, &pMgmt->queryWorker, pMsg);
  } else if (qType == TASK_TYPE_HQUERY) {
    return mmPutMsgToWorker(pMgmt, &pMgmt->mqueryWorker, pMsg);
  } else {
    code = TSDB_CODE_INVALID_PARA;
    dGError("msg:%p, invalid task qType:%d, not put into (m)query queue, type:%s", pMsg, qType,
            TMSG_INFO(pMsg->msgType));
    return code;
  }
}

int32_t mmPutMsgToFetchQueue(SMnodeMgmt *pMgmt, SRpcMsg *pMsg) {
  return mmPutMsgToWorker(pMgmt, &pMgmt->fetchWorker, pMsg);
}

int32_t mmPutMsgToStreamMgmtQueue(SMnodeMgmt *pMgmt, SRpcMsg *pMsg) {
  return tAddTaskIntoDispatchWorkerPool(&pMgmt->streamMgmtWorkerPool, pMsg);
}

int32_t mmPutMsgToStreamReaderQueue(SMnodeMgmt *pMgmt, SRpcMsg *pMsg) {
  const STraceId *trace = &pMsg->info.traceId;
  int32_t         code = 0;
  if ((code = mmAcquire(pMgmt)) == 0) {
    dGDebug("msg:%p, put into %s queue, type:%s", pMsg, pMgmt->streamReaderPool.name, TMSG_INFO(pMsg->msgType));
    code = taosWriteQitem(pMgmt->pStreamReaderQ, pMsg);
    mmRelease(pMgmt);
    return code;
  } else {
    dGDebug("msg:%p, failed to put into %s queue since %s, type:%s", pMsg, pMgmt->streamReaderPool.name, tstrerror(code),
            TMSG_INFO(pMsg->msgType));
    return code;
  }
}


int32_t mmPutMsgToQueue(SMnodeMgmt *pMgmt, EQueueType qtype, SRpcMsg *pRpc) {
  int32_t code;

  SSingleWorker *pWorker = NULL;
  switch (qtype) {
    case WRITE_QUEUE:
      pWorker = mmSelectWriteWorker(pMgmt, pRpc);
      break;
    case XNODE_TASK_CHECK_QUEUE:
      pWorker = &pMgmt->xnodeTaskCheckWorker;
      break;
    case QUERY_QUEUE:
      if (pRpc->msgType == TDMT_SCH_QUERY_CONTINUE) {
        SQueryContinueReq *pReq = (SQueryContinueReq *)pRpc->pCont;
        if (pReq != NULL && pReq->taskType == TASK_TYPE_HQUERY) {
          pWorker = &pMgmt->mqueryWorker;
        } else {
          pWorker = &pMgmt->queryWorker;
        }
      } else {
        pWorker = &pMgmt->queryWorker;
      }
      break;
    case FETCH_QUEUE:
      pWorker = &pMgmt->fetchWorker;
      break;
    case READ_QUEUE:
      pWorker = &pMgmt->readWorker;
      break;
    case STATUS_QUEUE:
      pWorker = &pMgmt->statusWorker;
      break;
    case ARB_QUEUE:
      pWorker = &pMgmt->arbWorker;
      break;
    case SYNC_QUEUE:
      pWorker = &pMgmt->syncWorker;
      break;
    case SYNC_RD_QUEUE:
      pWorker = &pMgmt->syncRdWorker;
      break;
    case AUDIT_QUEUE:
      pWorker = &pMgmt->auditWorker;
      break;
    default:
      code = TSDB_CODE_INVALID_PARA;
  }

  if (pWorker == NULL) return code;

  SRpcMsg *pMsg;
  code = taosAllocateQitem(sizeof(SRpcMsg), RPC_QITEM, pRpc->contLen, (void **)&pMsg);
  if (code) return code;

  memcpy(pMsg, pRpc, sizeof(SRpcMsg));
  pRpc->pCont = NULL;

  dTrace("msg:%p, is created and will put into %s queue, type:%s len:%d", pMsg, pWorker->name, TMSG_INFO(pRpc->msgType),
         pRpc->contLen);
  code = mmPutMsgToWorker(pMgmt, pWorker, pMsg);
  if (code != 0) {
    dTrace("msg:%p, is freed", pMsg);
    rpcFreeCont(pMsg->pCont);
    taosFreeQitem(pMsg);
  }
  return code;
}

int32_t mmDispatchStreamHbMsg(struct SDispatchWorkerPool *pPool, void *pParam, int32_t *pWorkerIdx) {
  SRpcMsg *pMsg = (SRpcMsg *)pParam;
  if (pMsg->pCont == NULL || pMsg->contLen < (int32_t)sizeof(SStreamMsgGrpHeader)) {
    return TSDB_CODE_INVALID_MSG;
  }
  SStreamMsgGrpHeader *pHeader = (SStreamMsgGrpHeader *)pMsg->pCont;
  if (pHeader->streamGid < 0 || pHeader->streamGid >= STREAM_MAX_GROUP_NUM) {
    return TSDB_CODE_INVALID_MSG;
  }
  int32_t workerNum = pPool->num > 0 ? pPool->num : 1;
  *pWorkerIdx = pHeader->streamGid % workerNum;
  return TSDB_CODE_SUCCESS;
}

static void mmAddReaderResponseBlocks(SStreamReaderResponseStats *pRspStats, const SArray *pBlocks) {
  if (pRspStats == NULL || pBlocks == NULL) return;

  for (int32_t i = 0; i < taosArrayGetSize(pBlocks); ++i) {
    const SSDataBlock *pBlock = taosArrayGetP(pBlocks, i);
    if (pBlock == NULL || pBlock->info.rows <= 0) continue;
    pRspStats->dataRows += (uint64_t)pBlock->info.rows;
    ++pRspStats->dataBlocks;
  }
}

static int32_t mmProcessStreamFetchMsg(SMnodeMgmt *pMgmt, SRpcMsg* pMsg) {
  int32_t            code = 0;
  int32_t            lino = 0;
  void*              buf = NULL;
  size_t             size = 0;
  SSDataBlock*       pBlock = NULL;
  void*              taskAddr = NULL;
  SArray*            pResList = NULL;
  SArray                    *calcInfoList = NULL;
  SStreamReaderTask         *pReaderTask = NULL;
  SStreamReaderResponseStats rspStats = {.requestStartMonoUs = streamTaskGetMonotonicUs()};

  SResFetchReq req = {0};
  STREAM_CHECK_CONDITION_GOTO(tDeserializeSResFetchReq(pMsg->pCont, pMsg->contLen, &req) < 0,
                              TSDB_CODE_QRY_INVALID_INPUT);
  calcInfoList = (SArray *)qStreamGetReaderInfo(req.queryId, req.taskId, &taskAddr);
  STREAM_CHECK_NULL_GOTO(calcInfoList, terrno);

  STREAM_CHECK_CONDITION_GOTO(req.execId < 0, TSDB_CODE_INVALID_PARA);
  SStreamTriggerReaderCalcInfo* sStreamReaderCalcInfo = taosArrayGetP(calcInfoList, req.execId);
  STREAM_CHECK_NULL_GOTO(sStreamReaderCalcInfo, terrno);
  pReaderTask = (SStreamReaderTask *)sStreamReaderCalcInfo->pTask;
  STREAM_CHECK_RET_GOTO(tAdmitStreamContext(req.pStRtFuncInfo == NULL ? NULL : req.pStRtFuncInfo->pContextPolicy,
                                            req.pStRtFuncInfo == NULL ? NULL : req.pStRtFuncInfo->pAncestorContext,
                                            sStreamReaderCalcInfo->requiresContextPolicy));
  void *pTask = pReaderTask;
  ST_TASK_DLOG("mnode %s start", __func__);

  // Security hardening against item 182:
  // The reset / first-run branch below rebuilds the reader task from
  // req.pStRtFuncInfo (it dereferences req.pStRtFuncInfo->pStreamPartColVals when
  // req.dynTbname is set, and unconditionally TSWAPs *req.pStRtFuncInfo into the
  // stored runtime info). However, tDeserializeSResFetchReq() only allocates
  // req.pStRtFuncInfo when the wire carries hasStRtFuncInfo > 0; reset and dynTbname
  // are decoded independently and afterwards, so a crafted TDMT_STREAM_FETCH frame
  // with reset=1 (or a first-run fetch where pTaskInfo == NULL) and the runtime-info
  // section omitted is a valid frame that leaves req.pStRtFuncInfo == NULL.
  // Dereferencing it would crash the whole taosd process hosting the mnode and every
  // vnode it carries. Reject such malformed requests *before* any dereference.
  // The runtime funcInfo is mandatory exactly when the rebuild path is taken.
  STREAM_CHECK_CONDITION_GOTO(req.pStRtFuncInfo == NULL && (req.reset || sStreamReaderCalcInfo->pTaskInfo == NULL),
                              TSDB_CODE_QRY_INVALID_INPUT);

  if (req.reset || sStreamReaderCalcInfo->pTaskInfo == NULL) {
    qDestroyTask(sStreamReaderCalcInfo->pTaskInfo);
    int64_t uid = 0;
    if (req.dynTbname) {
      SArray* vals = req.pStRtFuncInfo->pStreamPartColVals;
      for (int32_t i = 0; i < taosArrayGetSize(vals); ++i) {
        SStreamGroupValue* pValue = taosArrayGet(vals, i);
        if (pValue != NULL && pValue->isTbname) {
          uid = pValue->uid;
          break;
        }
      }
    }
    
    SReadHandle handle = {0};
    handle.mnd = pMgmt->pMnode;
    handle.uid = uid;
    handle.pMsgCb = &pMgmt->msgCb;

    //initStorageAPI(&handle.api);

    TSWAP(sStreamReaderCalcInfo->rtInfo.funcInfo, *req.pStRtFuncInfo);
    handle.streamRtInfo = &sStreamReaderCalcInfo->rtInfo;

    STREAM_CHECK_RET_GOTO(qCreateStreamExecTaskInfo(&sStreamReaderCalcInfo->pTaskInfo,
                                                    sStreamReaderCalcInfo->calcScanPlan, &handle, NULL, MNODE_HANDLE,
                                                    req.taskId));


    STREAM_CHECK_RET_GOTO(qSetTaskId(sStreamReaderCalcInfo->pTaskInfo, req.taskId, req.queryId));
  }

  if (req.pOpParam != NULL) {
    qUpdateOperatorParam(sStreamReaderCalcInfo->pTaskInfo, (void*)req.pOpParam);
    // qUpdateOperatorParam() takes ownership or destroys the parameter.
    req.pOpParam = NULL;
  }
  
  pResList = taosArrayInit(4, POINTER_BYTES);
  STREAM_CHECK_NULL_GOTO(pResList, terrno);
  uint64_t ts = 0;
  bool     hasNext = false;
  // Init thread_local scalar ctx; mnode workers may not have set it for
  // this task, breaking scalar-subquery re-fetch on later events.
  qSetStreamGen(sStreamReaderCalcInfo->pTaskInfo, sStreamReaderCalcInfo->rtInfo.funcInfo.streamGen);
  setTaskScalarExtraInfo(sStreamReaderCalcInfo->pTaskInfo);
  STREAM_CHECK_RET_GOTO(qExecTaskOpt(sStreamReaderCalcInfo->pTaskInfo, pResList, &ts, &hasNext, NULL, true));

  for(size_t i = 0; i < taosArrayGetSize(pResList); i++){
    SSDataBlock* pBlock = taosArrayGetP(pResList, i);
    if (pBlock == NULL) continue;
    printDataBlock(pBlock, __func__, "streemFetch", ((SStreamTask*)pTask)->streamId, ((SStreamTask*)pTask)->charsetCxt);
    if (sStreamReaderCalcInfo->rtInfo.funcInfo.withExternalWindow && pBlock != NULL) {
      STREAM_CHECK_RET_GOTO(qStreamFilter(pBlock, sStreamReaderCalcInfo->pFilterInfo, NULL));
      printDataBlock(pBlock, __func__, "fetch filter", ((SStreamTask*)pTask)->streamId, ((SStreamTask*)pTask)->charsetCxt);
    }
  }

  STREAM_CHECK_RET_GOTO(streamBuildFetchRsp(pResList, hasNext, &buf, &size, TSDB_TIME_PRECISION_MILLI));
  mmAddReaderResponseBlocks(&rspStats, pResList);
  ST_TASK_DLOG("%s end:", __func__);

end:
  if (pReaderTask != NULL) {
    rspStats.activeScanContexts = taosArrayGetSize(calcInfoList);
    rspStats.activeScanContextsValid = true;
    int64_t nowMonoUs = streamTaskGetMonotonicUs();
    stReaderTaskRecordPullResult(pReaderTask, &rspStats, code, nowMonoUs, taosGetTimestampMs());
  }
  taosArrayDestroy(pResList);
  streamReleaseTask(taskAddr);

  STREAM_PRINT_LOG_END(code, lino);
  SRpcMsg rsp = {.msgType = TDMT_STREAM_FETCH_RSP, .info = pMsg->info, .pCont = buf, .contLen = size, .code = code};
  tmsgSendRsp(&rsp);
  tDestroySResFetchReq(&req);
  return code;
}

int32_t mmProcessStreamReaderMsg(SMnodeMgmt *pMgmt, SRpcMsg* pMsg) {
  int32_t code = 0;
  int32_t lino = 0;
  pMsg->info.node = pMgmt->pMnode;

  const STraceId *trace = &pMsg->info.traceId;
  dDebug("msg:%p, get from mnode-stream-reader queue", pMsg);

  if (pMsg->msgType == TDMT_STREAM_FETCH) {
    TAOS_CHECK_EXIT(mmProcessStreamFetchMsg(pMgmt, pMsg));
  } else {
    dError("unknown msg type:%d in stream reader queue", pMsg->msgType);
    TAOS_CHECK_EXIT(TSDB_CODE_APP_ERROR);
  }

_exit:

  if (code != 0) {                                                         
    dError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  
  return code;
}


static void mmProcessStreamReaderQueue(SQueueInfo *pInfo, STaosQall *qall, int32_t numOfMsgs) {
  SMnodeMgmt *pMnode = pInfo->ahandle;
  SRpcMsg   *pMsg = NULL;

  for (int32_t i = 0; i < numOfMsgs; ++i) {
    if (taosGetQitem(qall, (void **)&pMsg) == 0) continue;
    const STraceId *trace = &pMsg->info.traceId;
    dGDebug("msg:%p, get from mnode-stream-reader queue", pMsg);

    terrno = 0;
    int32_t code = mmProcessStreamReaderMsg(pMnode, pMsg);

    dGDebug("msg:%p, is freed, code:0x%x [mmProcessStreamReaderQueue]", pMsg, code);
    rpcFreeCont(pMsg->pCont);
    taosFreeQitem(pMsg);
  }
}


int32_t mmStartWorker(SMnodeMgmt *pMgmt) {
  int32_t          code = 0;
  SSingleWorkerCfg qCfg = {
      .min = tsNumOfMnodeQueryThreads,
      .max = tsNumOfMnodeQueryThreads,
      .name = "mnode-query",
      .fp = (FItem)mmProcessRpcMsg,
      .param = pMgmt,
      .poolType = QUERY_AUTO_QWORKER_POOL,
      .preferContinuousQuery = true,
  };
  if ((code = tSingleWorkerInit(&pMgmt->queryWorker, &qCfg)) != 0) {
    dError("failed to start mnode-query worker since %s", tstrerror(code));
    return code;
  }
  taosQueueSetFreeFp(pMgmt->queryWorker.queue, mmFreeRpcQitem);

  tsNumOfQueryThreads += tsNumOfMnodeQueryThreads;

  SSingleWorkerCfg mqCfg = {
      .min = 4,
      .max = 4,
      .name = "mnode-mquery",
      .fp = (FItem)mmProcessRpcMsg,
      .param = pMgmt,
      .poolType = QUERY_AUTO_QWORKER_POOL,
      .preferContinuousQuery = true,
  };
  if ((code = tSingleWorkerInit(&pMgmt->mqueryWorker, &mqCfg)) != 0) {
    dError("failed to start mnode-mquery worker since %s", tstrerror(code));
    return code;
  }

  tsNumOfQueryThreads += 4;

  SSingleWorkerCfg fCfg = {
      .min = tsNumOfMnodeFetchThreads,
      .max = tsNumOfMnodeFetchThreads,
      .name = "mnode-fetch",
      .fp = (FItem)mmProcessRpcMsg,
      .param = pMgmt,
  };
  if ((code = tSingleWorkerInit(&pMgmt->fetchWorker, &fCfg)) != 0) {
    dError("failed to start mnode-fetch worker since %s", tstrerror(code));
    return code;
  }
  taosQueueSetFreeFp(pMgmt->fetchWorker.queue, mmFreeRpcQitem);

  SSingleWorkerCfg rCfg = {
      .min = tsNumOfMnodeReadThreads,
      .max = tsNumOfMnodeReadThreads,
      .name = "mnode-read",
      .fp = (FItem)mmProcessRpcMsg,
      .param = pMgmt,
  };
  if ((code = tSingleWorkerInit(&pMgmt->readWorker, &rCfg)) != 0) {
    dError("failed to start mnode-read worker since %s", tstrerror(code));
    return code;
  }
  taosQueueSetFreeFp(pMgmt->readWorker.queue, mmFreeRpcQitem);

  SSingleWorkerCfg stautsCfg = {
      .min = 1,
      .max = 1,
      .name = "mnode-status",
      .fp = (FItem)mmProcessRpcMsg,
      .param = pMgmt,
  };
  if ((code = tSingleWorkerInit(&pMgmt->statusWorker, &stautsCfg)) != 0) {
    dError("failed to start mnode-status worker since %s", tstrerror(code));
    return code;
  }
  taosQueueSetFreeFp(pMgmt->statusWorker.queue, mmFreeRpcQitem);

  SSingleWorkerCfg wCfg = {
      .min = 1,
      .max = 1,
      .name = "mnode-write",
      .fp = (FItem)mmProcessWriteRpcMsg,
      .param = pMgmt,
  };
  if (wCfg.min != 1 || wCfg.max != 1) {
    dError("mnode-write requires exactly one worker, min:%d max:%d", wCfg.min, wCfg.max);
    return TSDB_CODE_INTERNAL_ERROR;
  }
  if ((code = tSingleWorkerInit(&pMgmt->writeWorker, &wCfg)) != 0) {
    dError("failed to start mnode-write worker since %s", tstrerror(code));
    return code;
  }
  taosQueueSetFreeFp(pMgmt->writeWorker.queue, mmFreeRpcQitem);
  pMgmt->xnodeWriteQueue = tQWorkerAllocQueue(pMgmt->writeWorker.pool, pMgmt, mmProcessXnodeWrite);
  if (pMgmt->xnodeWriteQueue == NULL) return terrno;
  taosQueueSetFreeFp(pMgmt->xnodeWriteQueue, mmCancelXnodeWrite);

  SSingleWorkerCfg handoffCfg = {
      .min = 1,
      .max = 1,
      .name = "mnode-handoff",
      .fp = (FItem)mmProcessRpcMsg,
      .param = pMgmt,
  };
  if ((code = tSingleWorkerInit(&pMgmt->handoffWorker, &handoffCfg)) != 0) {
    dError("failed to start mnode-handoff worker since %s", tstrerror(code));
    return code;
  }
  taosQueueSetFreeFp(pMgmt->handoffWorker.queue, mmFreeRpcQitem);

  SSingleWorkerCfg xnodeCallCfg = {
      .min = 1,
      .max = 1,
      .name = "mnode-xnode-call",
      .fp = (FItem)mmProcessRpcMsg,
      .param = pMgmt,
  };
  if ((code = tSingleWorkerInit(&pMgmt->xnodeCallWorker, &xnodeCallCfg)) != 0) {
    dError("failed to start mnode-xnode-call worker since %s", tstrerror(code));
    return code;
  }
  taosQueueSetFreeFp(pMgmt->xnodeCallWorker.queue, mmFreeRpcQitem);

  SSingleWorkerCfg xnodeTaskCheckCfg = {
      .min = 1,
      .max = 1,
      .name = "mnode-task-check",
      .fp = (FItem)mmProcessRpcMsg,
      .param = pMgmt,
  };
  if ((code = tSingleWorkerInit(&pMgmt->xnodeTaskCheckWorker, &xnodeTaskCheckCfg)) != 0) {
    dError("failed to start mnode-task-check worker since %s", tstrerror(code));
    return code;
  }
  taosQueueSetFreeFp(pMgmt->xnodeTaskCheckWorker.queue, mmFreeRpcQitem);

  SSingleWorkerCfg sCfg = {
      .min = 1,
      .max = 1,
      .name = "mnode-sync",
      .fp = (FItem)mmProcessSyncMsg,
      .param = pMgmt,
  };
  if ((code = tSingleWorkerInit(&pMgmt->syncWorker, &sCfg)) != 0) {
    dError("failed to start mnode-sync worker since %s", tstrerror(code));
    return code;
  }
  taosQueueSetFreeFp(pMgmt->syncWorker.queue, mmFreeRpcQitem);

  SSingleWorkerCfg scCfg = {
      .min = 1,
      .max = 1,
      .name = "mnode-sync-rd",
      .fp = (FItem)mmProcessSyncMsg,
      .param = pMgmt,
  };
  if ((code = tSingleWorkerInit(&pMgmt->syncRdWorker, &scCfg)) != 0) {
    dError("failed to start mnode-sync-rd worker since %s", tstrerror(code));
    return code;
  }
  taosQueueSetFreeFp(pMgmt->syncRdWorker.queue, mmFreeRpcQitem);

  SSingleWorkerCfg arbCfg = {
      .min = 1,
      .max = 1,
      .name = "mnode-arb",
      .fp = (FItem)mmProcessRpcMsg,
      .param = pMgmt,
  };
  if ((code = tSingleWorkerInit(&pMgmt->arbWorker, &arbCfg)) != 0) {
    dError("failed to start mnode-arb worker since %s", tstrerror(code));
    return code;
  }
  taosQueueSetFreeFp(pMgmt->arbWorker.queue, mmFreeRpcQitem);

  SSingleWorkerCfg auditCfg = {
      .min = 1,
      .max = 1,
      .name = "mnode-audit",
      .fp = (FItem)mmProcessRpcMsg,
      .param = pMgmt,
  };
  if ((code = tSingleWorkerInit(&pMgmt->auditWorker, &auditCfg)) != 0) {
    dError("failed to start mnode-audit worker since %s", tstrerror(code));
    return code;
  }

  SDispatchWorkerPool* pPool = &pMgmt->streamMgmtWorkerPool;
  pPool->max = tsNumOfMnodeStreamMgmtThreads;
  pPool->name = "mnode-stream-mgmt";
  code = tDispatchWorkerInit(pPool);
  if (code != 0) {
    dError("failed to start mnode stream-mgmt worker since %s", tstrerror(code));
    return code;
  }
  code = tDispatchWorkerAllocQueue(pPool, pMgmt, (FItem)mmProcessStreamHbMsg, mmDispatchStreamHbMsg);
  if (code != 0) {
    dError("failed to start mnode stream-mgmt worker since %s", tstrerror(code));
    return code;
  }

  SWWorkerPool *pStreamReaderPool = &pMgmt->streamReaderPool;
  pStreamReaderPool->name = "mnode-st-reader";
  pStreamReaderPool->max = 2;
  if ((code = tWWorkerInit(pStreamReaderPool)) != 0) return code;

  pMgmt->pStreamReaderQ = tWWorkerAllocQueue(&pMgmt->streamReaderPool, pMgmt, mmProcessStreamReaderQueue);

  dDebug("mnode workers are initialized");
  return code;
}

void mmStopWorker(SMnodeMgmt *pMgmt) {
  while (atomic_load_32(&pMgmt->refCount) > 0) taosMsleep(10);

  tSingleWorkerCleanup(&pMgmt->queryWorker);
  tSingleWorkerCleanup(&pMgmt->mqueryWorker);
  tSingleWorkerCleanup(&pMgmt->fetchWorker);
  tSingleWorkerCleanup(&pMgmt->handoffWorker);
  tSingleWorkerCleanup(&pMgmt->readWorker);
  tSingleWorkerCleanup(&pMgmt->statusWorker);
  tSingleWorkerCleanup(&pMgmt->xnodeCallWorker);
  tSingleWorkerCleanup(&pMgmt->xnodeTaskCheckWorker);
  if (pMgmt->xnodeWriteQueue != NULL) {
    SQWorkerPool *pool = pMgmt->writeWorker.pool;
    while (!taosQueueEmpty(pMgmt->xnodeWriteQueue)) taosMsleep(10);
    taosRemoveFromQset(pool->qset, pMgmt->xnodeWriteQueue);
    tQWorkerFreeQueue(pool, pMgmt->xnodeWriteQueue);
    pMgmt->xnodeWriteQueue = NULL;
  }
  tSingleWorkerCleanup(&pMgmt->writeWorker);
  tSingleWorkerCleanup(&pMgmt->arbWorker);
  tSingleWorkerCleanup(&pMgmt->syncWorker);
  tSingleWorkerCleanup(&pMgmt->syncRdWorker);
  tDispatchWorkerCleanup(&pMgmt->streamMgmtWorkerPool);
  tWWorkerFreeQueue(&pMgmt->streamReaderPool, pMgmt->pStreamReaderQ);
  tWWorkerCleanup(&pMgmt->streamReaderPool);
  tSingleWorkerCleanup(&pMgmt->auditWorker);

  dDebug("mnode workers are closed");
}
