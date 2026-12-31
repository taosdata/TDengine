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
#include "sndInt.h"
#include "stream.h"
#include "streamReaderExt.h"
#include "streamRunner.h"
#include "tdatablock.h"
#include "tencrypt.h"
#include "tglobal.h"
#include "ttimer.h"
#include "tuuid.h"

// clang-format off
#define sndError(...) do {  if (sndDebugFlag & DEBUG_ERROR) { taosPrintLog("SND ERROR ", DEBUG_ERROR, sndDebugFlag, __VA_ARGS__);}} while (0)
#define sndInfo(...)  do {  if (sndDebugFlag & DEBUG_INFO)  { taosPrintLog("SND INFO  ", DEBUG_INFO,  sndDebugFlag, __VA_ARGS__);}} while (0)
#define sndDebug(...) do {  if (sndDebugFlag & DEBUG_DEBUG) { taosPrintLog("SND DEBUG ", DEBUG_DEBUG, sndDebugFlag, __VA_ARGS__);}} while (0)

// clang-format on

typedef struct SSnodeResultCalc {
  SSnode*                  node;
  SStreamRunnerTask*       task;
  void*                    taskAddr;
  SSTriggerCalcRequest     req;
  SRpcHandleInfo           reply;
  int64_t                  startUs;
  SStreamResultWait        wait;
  int64_t                  ticket;
  struct SSnodeResultCalc* next;
} SSnodeResultCalc;

SSnode* sndOpen(const char* path, const SSnodeOpt* pOption) {
  SSnode* node = taosMemoryCalloc(1, sizeof(*node));
  if (!node) return NULL;
  node->msgCb = pOption->msgCb;
  int32_t code = taosThreadMutexInit(&node->resultLock, NULL);
  if (code) goto fail;
  code = taosThreadCondInit(&node->resultDrained, NULL);
  if (code) goto destroyLock;
  if (node->msgCb.putToQueueFp) {
    node->resultTimer = taosTmrInit(0, 0, 0, "snd-result");
    if (!node->resultTimer) {
      code = terrno ? terrno : TSDB_CODE_OUT_OF_MEMORY;
      (void)taosThreadCondDestroy(&node->resultDrained);
      goto destroyLock;
    }
  }
  return node;

destroyLock:
  (void)taosThreadMutexDestroy(&node->resultLock);
fail:
  taosMemoryFree(node);
  terrno = code;
  return NULL;
}

int32_t sndInit(SSnode *pSnode) {
  streamSetSnodeEnabled(&pSnode->msgCb);
  return 0;
}

void sndStop(SSnode* node) {
  (void)taosThreadMutexLock(&node->resultLock);
  bool disable = !node->stopping;
  node->stopping = true;
  (void)taosThreadMutexUnlock(&node->resultLock);
  if (disable) streamSetSnodeDisabled(false);
  (void)taosThreadMutexLock(&node->resultLock);
  while (node->activeResultWriters || node->activeResultPosts)
    (void)taosThreadCondWait(&node->resultDrained, &node->resultLock);
  (void)taosThreadMutexUnlock(&node->resultLock);
}

void sndClose(SSnode* node) {
  sndStop(node);
  taosTmrCleanUp(node->resultTimer);
  (void)taosThreadCondDestroy(&node->resultDrained);
  (void)taosThreadMutexDestroy(&node->resultLock);
  taosMemoryFree(node);
}

static int32_t finishTriggerCalc(SSTriggerCalcRequest* req, void* taskAddr, const SRpcHandleInfo* info, int32_t code) {
  void*   pCont = NULL;
  int32_t contLen = 0;
  // A new Runner has already decoded and may have executed a request carrying
  // the optional definition. Do not let the Trigger mistake an execution-time
  // INVALID_MSG for an old peer's pre-task unknown-frame rejection.
  if (req != NULL && req->countWindowSize > 0 && code == TSDB_CODE_INVALID_MSG) {
    code = TSDB_CODE_INTERNAL_ERROR;
  }
  if (req != NULL) {
    if (code == TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY && req->pVtableRetryRsp != NULL &&
        req->vtableRetryRspLen > 0) {
      pCont = req->pVtableRetryRsp;
      contLen = req->vtableRetryRspLen;
      req->pVtableRetryRsp = NULL;
      req->vtableRetryRspLen = 0;
    } else if (req->pVtableRetryRsp != NULL) {
      rpcFreeCont(req->pVtableRetryRsp);
      req->pVtableRetryRsp = NULL;
      req->vtableRetryRspLen = 0;
    }
  }
  if (!code && req && req->createGroups) {
    int32_t len = tSerializeStreamCreateGroups(NULL, 0, req->createGroups, -1);
    if (len <= 0) {
      code = len < 0 ? len : TSDB_CODE_INVALID_MSG;
    } else if (!(pCont = rpcMallocCont(len))) {
      code = terrno;
    } else if (tSerializeStreamCreateGroups(pCont, len, req->createGroups, -1) != len) {
      rpcFreeCont(pCont);
      pCont = NULL;
      code = TSDB_CODE_INVALID_MSG;
    } else {
      contLen = len;
    }
  }
  tDestroySTriggerCalcRequest(req);
  SRpcMsg rsp = {
      .code = code, .msgType = TDMT_STREAM_TRIGGER_CALC_RSP, .contLen = contLen, .pCont = pCont, .info = *info};
  if (rpcSendResponse(&rsp) != 0) sndError("failed to send calculation response");
  streamReleaseTask(taskAddr);
  return code == TSDB_CODE_MND_STREAM_TABLE_NOT_CREATE || code == TSDB_CODE_STREAM_INPUTQ_FULL ? 0 : code;
}

static int32_t finishResultCalc(SSnodeResultCalc* calc, int32_t code) {
  SSnode* node = calc->node;
  if (calc->req.createGroups && code &&
      (calc->wait.cancelled || (calc->ticket && code == TSDB_CODE_STREAM_EXEC_CANCELLED))) {
    // Cancellation can also arrive after the resume ticket was queued. Keep receipts collected by the sink.
    for (size_t i = 0; i < taosArrayGetSize(calc->req.createGroups); ++i) {
      SStreamCreateGroup* group = taosArrayGet(calc->req.createGroups, i);
      if (!group->code && !group->uid) group->code = code;
    }
    code = TSDB_CODE_SUCCESS;
  }
  code = finishTriggerCalc(&calc->req, calc->taskAddr, &calc->reply, code);
  taosMemoryFree(calc);
  (void)taosThreadMutexLock(&node->resultLock);
  if (--node->activeResultWriters == 0) (void)taosThreadCondBroadcast(&node->resultDrained);
  (void)taosThreadMutexUnlock(&node->resultLock);
  return code;
}

static int32_t cancelResultCalc(SSnodeResultCalc* calc, int32_t reason) {
  calc->wait.cancelled = true;
  (void)stRunnerTaskExecuteResumable(calc->task, &calc->req, calc->startUs, &calc->wait);
  return finishResultCalc(calc, reason);
}

// A local queue item carries a single-use ticket. The request, task lease and response handle stay at the snode.
static SSnodeResultCalc* takeResultCalc(SSnode* node, int64_t ticket) {
  (void)taosThreadMutexLock(&node->resultLock);
  SSnodeResultCalc** link = &node->readyResults;
  while (*link && (*link)->ticket != ticket) link = &(*link)->next;
  SSnodeResultCalc* calc = *link;
  if (calc) *link = calc->next;
  (void)taosThreadMutexUnlock(&node->resultLock);
  return calc;
}

static void wakeResultCalc(void* param, void* timer) {
  SSnodeResultCalc* calc = param;
  SSnode*           node = calc->node;
  (void)taosThreadMutexLock(&node->resultLock);
  if (node->stopping) {
    (void)taosThreadMutexUnlock(&node->resultLock);
    (void)cancelResultCalc(calc, TSDB_CODE_STREAM_EXEC_CANCELLED);
    return;
  }
  // The runner may finish before the timer returns from publishing its queue item.
  ++node->activeResultPosts;
  calc->ticket = ++node->nextResultTicket;
  calc->next = node->readyResults;
  node->readyResults = calc;
  SRpcMsg wake = {.msgType = TDMT_STREAM_TASK_RESUME, .info = {.qId = calc->ticket}};
  (void)taosThreadMutexUnlock(&node->resultLock);
  int32_t code = tmsgPutToQueue(&node->msgCb, STREAM_RUNNER_QUEUE, &wake);
  if (code) {
    calc = takeResultCalc(node, wake.info.qId);
    if (calc && calc->req.createGroups &&
        (code == TSDB_CODE_OUT_OF_RPC_MEMORY_QUEUE || code == TSDB_CODE_UTIL_QUEUE_OUT_OF_MEMORY)) {
      // Keep the same writer and receipts. Leave the same response margin as the submit wait.
      int64_t elapsed = streamTaskGetMonotonicUs() - calc->req.resultStartMonoUs;
      calc->wait.delayMs = TMIN(1000, TMAX(50, 2 * calc->wait.delayMs));
      if (elapsed + calc->wait.delayMs * 1000LL < (tsReadTimeout - 2) * MICROSECOND_PER_SECOND &&
          taosTmrStart(wakeResultCalc, calc->wait.delayMs, calc, node->resultTimer)) {
        calc = NULL;  // The timer owns the calculation again.
      }
    }
    if (calc) (void)cancelResultCalc(calc, code);
  }
  (void)taosThreadMutexLock(&node->resultLock);
  if (--node->activeResultPosts == 0 && node->stopping) (void)taosThreadCondBroadcast(&node->resultDrained);
  (void)taosThreadMutexUnlock(&node->resultLock);
}

static int32_t runResultCalc(SSnodeResultCalc* calc, void* worker) {
  SSnode* node = calc->node;
  (void)taosThreadMutexLock(&node->resultLock);
  calc->wait.cancelled = node->stopping;
  (void)taosThreadMutexUnlock(&node->resultLock);
  calc->task->pWorkerCb = worker;
  int32_t code = stRunnerTaskExecuteResumable(calc->task, &calc->req, calc->startUs, &calc->wait);
  if (code != TSDB_CODE_ACTION_IN_PROGRESS) return finishResultCalc(calc, code);
  if (!node->resultTimer) return cancelResultCalc(calc, TSDB_CODE_APP_ERROR);
  if (!taosTmrStart(wakeResultCalc, calc->wait.delayMs, calc, node->resultTimer))
    return cancelResultCalc(calc, TSDB_CODE_OUT_OF_MEMORY);
  return 0;
}

static int32_t handleTriggerCalcReq(SSnode* node, void* worker, SRpcMsg* msg, int64_t queuedAtUs) {
  SSTriggerCalcRequest req = {0};
  SStreamRunnerTask*   task = NULL;
  void*                taskAddr = NULL;
  int32_t              code = 0, lino = 0;
  int64_t              startUs = streamTaskGetMonotonicUs();
  if (msg->pCont == NULL || msg->contLen <= (int32_t)sizeof(SMsgHead)) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  TAOS_CHECK_EXIT(tDeserializeSTriggerCalcRequestWithContextFrames(POINTER_SHIFT(msg->pCont, sizeof(SMsgHead)),
                                                                   msg->contLen - sizeof(SMsgHead), &req));
  TAOS_CHECK_EXIT(streamAcquireTask(req.streamId, req.runnerTaskId, (SStreamTask**)&task, &taskAddr));
  if (task->task.type != STREAM_RUNNER_TASK) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  req.brandNew = true;
  req.execId = -1;
  req.curWinIdx = 0;
  req.vtableRetryRspRetain = true;

  if (req.createGroups) {
    // Include local queue time in both precreation paths. Use only the monotonic clock while waiting for replies.
    req.resultStartMonoUs = startUs;
    if (queuedAtUs > 0) {
      int64_t ageUs = taosGetTimestampUs() - queuedAtUs;
      int64_t queuedMonoUs = streamTaskGetMonotonicUs() - ageUs;
      req.resultStartMonoUs = TMAX(1, TMIN(startUs, queuedMonoUs));
    }
  }

  if (task->topTask && !task->notification.calcNotifyOnly && req.resultAdmission.roundId &&
      BIT_FLAG_TEST_MASK(task->addOptions, STREAM_OPTION_TIME_ALIGN)) {
    (void)taosThreadMutexLock(&node->resultLock);
    if (node->stopping)
      code = TSDB_CODE_STREAM_EXEC_CANCELLED;
    else if (node->activeResultWriters >= TMAX(1, tsNumOfStreamRunnerThreads - 1))
      code = TSDB_CODE_STREAM_INPUTQ_FULL;
    SSnodeResultCalc* calc = NULL;
    if (!code) {
      calc = taosMemoryCalloc(1, sizeof(*calc));
      if (!calc)
        code = terrno;
      else {
        ++node->activeResultWriters;
        if (!req.createGroups) req.resultStartMonoUs = streamTaskGetMonotonicUs();
      }
    }
    (void)taosThreadMutexUnlock(&node->resultLock);
    TAOS_CHECK_EXIT(code);
    calc->node = node;
    calc->task = task;
    calc->taskAddr = taskAddr;
    calc->req = req;
    calc->reply = msg->info;
    calc->startUs = startUs;
    task->msgCb = node->msgCb;
    return runResultCalc(calc, worker);
  }

  task->msgCb = node->msgCb;
  task->pWorkerCb = worker;
  code = stRunnerTaskExecute(task, &req, startUs);
_exit:
  return finishTriggerCalc(&req, taskAddr, &msg->info, code);
}

// clang-format off
static int32_t handleSyncDeleteCheckPointReq(SSnode* pSnode, SRpcMsg* pRpcMsg) {
  if (pRpcMsg->pCont == NULL || pRpcMsg->contLen < (int32_t)sizeof(SMsgHead) + LONG_BYTES) {
    return TSDB_CODE_INVALID_MSG;
  }
  int64_t streamId = *(int64_t*)POINTER_SHIFT(pRpcMsg->pCont, sizeof(SMsgHead));
  streamDeleteCheckPoint(streamId);
  return 0;
}

static int32_t sndProbeReload(SRpcMsg* msg) {
  SStreamReloadProbe probe = {0};
  SRpcMsg rsp = {.msgType = TDMT_STREAM_RELOAD_PROBE_RSP, .info = msg->info};
  if (!msg->pCont || msg->contLen <= (int32_t)sizeof(SMsgHead)) {
    rsp.code = TSDB_CODE_INVALID_MSG;
  } else {
    rsp.code = tDeserializeStreamReloadProbe((const SMsgHead*)msg->pCont + 1, msg->contLen - sizeof(SMsgHead), &probe);
  }
  int32_t version = 0;
  int32_t wait = STREAM_RELOAD_WAIT_UNKNOWN;
  int32_t taskError = 0;
  if (!rsp.code) {
    const char *body = (const char *)msg->pCont + sizeof(SMsgHead);
    int32_t length = msg->contLen - sizeof(SMsgHead);
    int32_t offset = tSerializeStreamReloadProbe(NULL, 0, &probe);
    if (offset <= 0 || offset > length) {
      rsp.code = TSDB_CODE_INVALID_MSG;
    } else if (probe.mode == STREAM_RELOAD_PREPARE_TRIGGER || probe.mode == STREAM_RELOAD_VALIDATE_CHECKPOINT) {
      SDecoder decoder = {0};
      SStmTaskDeploy deployment = {0};
      tDecoderInit(&decoder, (void *)(body + offset), length - offset);
      rsp.code = tDecodeSStmTaskDeploy(&decoder, &deployment);
      if (!rsp.code && (!tDecodeIsEnd(&decoder) || deployment.task.type != STREAM_TRIGGER_TASK ||
                        deployment.task.streamId != probe.streamId || deployment.task.taskId != probe.taskId ||
                        deployment.task.seriousId != probe.seriousId))
        rsp.code = TSDB_CODE_INVALID_MSG;
      if (!rsp.code && probe.mode == STREAM_RELOAD_VALIDATE_CHECKPOINT && probe.version <= 0)
        rsp.code = TSDB_CODE_INVALID_MSG;
      if (!rsp.code) {
        version = probe.mode == STREAM_RELOAD_VALIDATE_CHECKPOINT ? probe.version : 0;
        rsp.code = streamPrepareReloadTrigger(&deployment, &probe);
      }
      tFreeSStmTaskDeploy(&deployment);
      tDecoderClear(&decoder);
    } else if (offset != length) {
      rsp.code = TSDB_CODE_INVALID_MSG;
    } else {
      rsp.code = streamProbeReloadTriggerWithStatus(&probe, &version, &wait, &taskError);
    }
  }
  if (rsp.code && wait != STREAM_RELOAD_WAIT_UNKNOWN) {
    int32_t detail[] = {htonl(wait), htonl(version), htonl(taskError)};
    int32_t len = taskError ? sizeof(detail) : 2 * sizeof(int32_t);
    rsp.pCont = rpcMallocCont(len);
    if (rsp.pCont) {
      memcpy(rsp.pCont, detail, len);
      rsp.contLen = len;
    }
  } else if (!rsp.code) {
    rsp.pCont = rpcMallocCont(sizeof(version));
    if (!rsp.pCont) {
      rsp.code = terrno;
    } else {
      rsp.contLen = sizeof(version);
      *(int32_t*)rsp.pCont = htonl(version);
    }
  }
  return rpcSendResponse(&rsp);
}

static int32_t sndReloadCheckpoint(SRpcMsg* msg) {
  SRpcMsg rsp = {.msgType = TDMT_STREAM_RELOAD_CHECKPOINT_RSP, .info = msg->info};
  if (!msg->pCont || msg->contLen <= (int32_t)sizeof(SMsgHead)) {
    rsp.code = TSDB_CODE_INVALID_MSG;
  } else {
    rsp.code = streamProcessReloadCheckpoint((const SMsgHead*)msg->pCont + 1, msg->contLen - sizeof(SMsgHead));
  }
  return rpcSendResponse(&rsp);
}

static int32_t handleSyncWriteCheckPointReq(SSnode* pSnode, SRpcMsg* pRpcMsg) {
  int32_t ver = 0;
  int64_t streamId = 0;
  int32_t code = 0;
  void*   data = NULL;
  int64_t dataLen = 0;
  bool    validRequest = false;
  SRpcMsg rsp = {.code = 0, .msgType = TDMT_STREAM_SYNC_CHECKPOINT_RSP, .info = pRpcMsg->info};

  if (pRpcMsg->pCont == NULL || pRpcMsg->contLen < (int32_t)sizeof(SMsgHead) + 2 * INT_BYTES + LONG_BYTES) {
    code = TSDB_CODE_INVALID_MSG;
    goto end;
  }
  ver = *(int32_t*)POINTER_SHIFT(pRpcMsg->pCont, sizeof(SMsgHead) + INT_BYTES);
  streamId = *(int64_t*)POINTER_SHIFT(pRpcMsg->pCont, sizeof(SMsgHead) + 2 * INT_BYTES);
  validRequest = true;

  stDebug("[checkpoint] handleSyncWriteCheckPointReq streamId:%" PRIx64 ",ver:%d", streamId, ver);
  void* body = POINTER_SHIFT(pRpcMsg->pCont, sizeof(SMsgHead));
  int32_t size = pRpcMsg->contLen - sizeof(SMsgHead);
  if (ver == -1) {
    code = streamReadCheckPoint(streamId, &data, &dataLen);
    if (!code && data && *(int32_t*)POINTER_SHIFT(data, INT_BYTES) < 0) code = TSDB_CODE_FILE_CORRUPTED;
  } else if (ver < 0) {
    code = TSDB_CODE_INVALID_MSG;
  } else {
    code = streamMergePeerCheckpoint(streamId, body, size, &data, &dataLen);
  }

end:
  rsp.code = code;
  if (code != 0) {
    taosMemoryFreeClear(data);
  }
  if (data == NULL && validRequest) {
    // Keep the stream ID on peer I/O errors so the requester can retry this sync.
    rsp.contLen = 2 * INT_BYTES + LONG_BYTES;
    rsp.pCont = rpcMallocCont(rsp.contLen);
    if (rsp.pCont == NULL) {
      rsp.contLen = 0;
      if (rsp.code == TSDB_CODE_SUCCESS) rsp.code = TSDB_CODE_OUT_OF_MEMORY;
    } else {
      *(int32_t*)rsp.pCont = 0;
      *(int32_t*)(POINTER_SHIFT(rsp.pCont, INT_BYTES)) = -1;  // no checkpoint
      *(int64_t*)(POINTER_SHIFT(rsp.pCont, 2 * INT_BYTES)) = streamId;
    }
  } else if (data != NULL) {
    rsp.pCont = rpcMallocCont(dataLen);
    if (rsp.pCont == NULL) {
      rsp.code = TSDB_CODE_OUT_OF_MEMORY;
    } else {
      memcpy(rsp.pCont, data, dataLen);
      rsp.contLen = dataLen;
    } 
  }
  taosMemoryFreeClear(data);
  
  if (rpcSendResponse(&rsp) != 0) {
    sndError("failed to send write checkpoint response, msg:%p", &rsp);
  }

  return rsp.code;
}

static int32_t handleSyncWriteCheckPointRsp(SSnode* pSnode, SRpcMsg* pRpcMsg) {
  int64_t streamId = TRACE_GET_ROOTID(&pRpcMsg->info.traceId);
  int64_t requestId = streamId != 0 ? TRACE_GET_MSGID(&pRpcMsg->info.traceId) : 0;
  if (streamId != 0 && requestId == 0) return TSDB_CODE_INVALID_MSG;
  if (pRpcMsg->code != 0) {
    stError("[checkpoint] handleSyncWriteCheckPointRsp, code:%d, msgType:%d", pRpcMsg->code, pRpcMsg->msgType);
    if (requestId != 0) return streamApplyCheckpointSyncResponse(streamId, requestId, pRpcMsg->code, NULL, 0);
    // Only the complete sentinel identifies a peer error's stream; generic RPC errors may have no body.
    if (pRpcMsg->pCont != NULL && pRpcMsg->contLen == 2 * INT_BYTES + LONG_BYTES &&
        *(int32_t*)pRpcMsg->pCont == 0 && *(int32_t*)POINTER_SHIFT(pRpcMsg->pCont, INT_BYTES) == -1) {
      streamId = *(int64_t*)POINTER_SHIFT(pRpcMsg->pCont, 2 * INT_BYTES);
      return streamApplyCheckpointSyncResponse(streamId, 0, pRpcMsg->code, NULL, 0);
    }
    return pRpcMsg->code;
  } 
  if (pRpcMsg->pCont == NULL || pRpcMsg->contLen < 2 * INT_BYTES + LONG_BYTES) {
    if (requestId != 0) return streamApplyCheckpointSyncResponse(streamId, requestId, TSDB_CODE_FILE_CORRUPTED, NULL, 0);
    return TSDB_CODE_INVALID_MSG;
  }
  void* data = pRpcMsg->pCont;
  int32_t dataLen = pRpcMsg->contLen;
  
  int32_t ver = *(int32_t*)(POINTER_SHIFT(data, INT_BYTES));
  int64_t bodyStreamId = *(int64_t*)(POINTER_SHIFT(data, 2 * INT_BYTES));
  if (requestId != 0 && bodyStreamId != streamId) {
    return streamApplyCheckpointSyncResponse(streamId, requestId, TSDB_CODE_FILE_CORRUPTED, NULL, 0);
  }
  stDebug("[checkpoint] handleSyncWriteCheckPointRsp, ver:%d, streamId:%" PRIx64 ",dataLen:%d",
          ver, bodyStreamId, dataLen);
  return streamApplyCheckpointSyncResponse(bodyStreamId, requestId, TSDB_CODE_SUCCESS, ver == -1 ? NULL : data, dataLen);
}

static int32_t handleBackupSnodeReq(SSnode *pSnode, SRpcMsg *pRpcMsg) {
  SBackupSnodeReq req = {0};
  SBackupSnodeRsp rsp = {0};
  SRpcMsg         rpcRsp = {.info = pRpcMsg->info, .msgType = TDMT_DND_BACKUP_SNODE};
  int32_t         code = 0;
  int32_t         lino = 0;
  TAOS_UNUSED(pSnode);

  TAOS_CHECK_GOTO(tDeserializeSBackupSnodeReq(pRpcMsg->pCont, pRpcMsg->contLen, &req), &lino, _exit);
  int32_t numOfStreams = req.streamIds == NULL ? 0 : taosArrayGetSize(req.streamIds);
  rsp.files = taosArrayInit(numOfStreams + 1, sizeof(SBackupFile));
  if (rsp.files == NULL) {
    TAOS_CHECK_GOTO(terrno, &lino, _exit);
  }

  char        configPath[PATH_MAX] = {0};
  char       *config = NULL;
  int32_t     configLen = 0;
  SBackupFile configFile = {0};

  snprintf(configPath, sizeof(configPath), "%s%ssnode%ssnode%d%ssnode.json", tsDataDir, TD_DIRSEP, TD_DIRSEP, req.dnodeId, TD_DIRSEP);
  code = taosReadCfgFile(configPath, &config, &configLen);
  if (code != 0) {
    sndError("failed to read snode config for backup:%s since %s", configPath, tstrerror(code));
    TAOS_CHECK_GOTO(code, &lino, _exit);
  }
  if (configLen <= 0) {
    taosMemoryFree(config);
    TAOS_CHECK_GOTO(TSDB_CODE_INVALID_DATA_FMT, &lino, _exit);
  }
  tstrncpy(configFile.relPath, "snode.json", sizeof(configFile.relPath));
  configFile.dataLen = configLen;
  configFile.data = config;
  if (taosArrayPush(rsp.files, &configFile) == NULL) {
    taosMemoryFree(config);
    TAOS_CHECK_GOTO(terrno, &lino, _exit);
  }

  for (int32_t i = 0; i < numOfStreams; ++i) {
    int64_t      streamId = *(int64_t *)taosArrayGet(req.streamIds, i);
    void        *data = NULL;
    int64_t      dataLen = 0;
    SBackupFile  file = {0};

    code = streamReadCheckPoint(streamId, &data, &dataLen);
    if (code != 0) {
      sndError("failed to read checkpoint for backup, streamId:%" PRId64 " since %s", streamId, tstrerror(code));
      taosMemoryFree(data);
      TAOS_CHECK_GOTO(code, &lino, _exit);
    }
    if (errorIsFileNotExist(terrno)) {
      sndDebug("backup skips streamId:%" PRId64 " without a checkpoint", streamId);
      taosMemoryFree(data);
      code = 0;
      continue;
    }
    if (data == NULL || dataLen == 0) {
      sndDebug("backup skips streamId:%" PRId64 " without a checkpoint", streamId);
      taosMemoryFree(data);
      continue;
    }
    if (dataLen > INT32_MAX) {
      taosMemoryFree(data);
      TAOS_CHECK_GOTO(TSDB_CODE_INVALID_MSG, &lino, _exit);
    }

    (void)snprintf(file.relPath, sizeof(file.relPath), "checkpoint/%" PRIx64 ".ck", streamId);
    file.dataLen = (int32_t)dataLen;
    file.data = data;
    if (taosArrayPush(rsp.files, &file) == NULL) {
      taosMemoryFree(data);
      TAOS_CHECK_GOTO(terrno, &lino, _exit);
    }
    data = NULL;
  }

  int32_t tlen = tSerializeSBackupSnodeRsp(NULL, 0, &rsp);
  if (tlen < 0) {
    TAOS_CHECK_GOTO(tlen, &lino, _exit);
  }
  rpcRsp.contLen = tlen;
  rpcRsp.pCont = rpcMallocCont(rpcRsp.contLen);
  if (rpcRsp.pCont == NULL) {
    rpcRsp.contLen = 0;
    TAOS_CHECK_GOTO(terrno, &lino, _exit);
  }
  if (tSerializeSBackupSnodeRsp(rpcRsp.pCont, rpcRsp.contLen, &rsp) < 0) {
    rpcFreeCont(rpcRsp.pCont);
    rpcRsp.pCont = NULL;
    rpcRsp.contLen = 0;
    TAOS_CHECK_GOTO(TSDB_CODE_INVALID_MSG, &lino, _exit);
  }

_exit:
  rpcRsp.code = code;
  tFreeSBackupSnodeReq(&req);
  tFreeSBackupSnodeRsp(&rsp);
  tmsgSendRsp(&rpcRsp);
  if (code != 0) {
    sndError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t buildStreamFetchRsp(SSDataBlock* pBlock, const SStreamRunnerFetchFrame* pFrame, void** data,
                                   size_t* size, int8_t precision, bool finished) {
  if (data == NULL || size == NULL) return TSDB_CODE_INVALID_PARA;
  *data = NULL;
  *size = 0;
  if (pFrame != NULL && pFrame->type != STREAM_RUNNER_FETCH_LEGACY) {
    int64_t rows = pBlock == NULL ? 0 : pBlock->info.rows;
    int32_t code = tValidateSStreamRunnerFetchFrame(pFrame, rows);
    if (code != TSDB_CODE_SUCCESS || finished ||
        (pFrame->type == STREAM_RUNNER_FETCH_DATA &&
         (pBlock == NULL || pBlock->info.id.baseGId != pFrame->baseGId ||
          pBlock->info.id.groupId != pFrame->baseGId)) ||
        (pFrame->type == STREAM_RUNNER_FETCH_EOG && pBlock != NULL)) {
      return code == TSDB_CODE_SUCCESS ? TSDB_CODE_INVALID_MSG : code;
    }

    int32_t blockSize = pFrame->type == STREAM_RUNNER_FETCH_DATA ? blockGetInternalEncodeSize(pBlock) : 0;
    int32_t frameSize = tSerializeSStreamRunnerFetchFrame(NULL, 0, pFrame);
    if (blockSize < 0 || frameSize == 0) return TSDB_CODE_INVALID_MSG;
    if (frameSize < 0) return frameSize;

    int64_t payloadSize = (int64_t)INT_BYTES * 2 + blockSize + frameSize;
    if (payloadSize > INT32_MAX || payloadSize > INT32_MAX - (int64_t)sizeof(SRetrieveTableRsp) ||
        payloadSize > SIZE_MAX - sizeof(SRetrieveTableRsp)) {
      return TSDB_CODE_INVALID_MSG;
    }
    size_t responseSize = sizeof(SRetrieveTableRsp) + (size_t)payloadSize;
    void*  strictBuf = rpcMallocCont(responseSize);
    if (strictBuf == NULL) return terrno;

    SRetrieveTableRsp* pRetrieve = strictBuf;
    pRetrieve->version = 0;
    pRetrieve->precision = precision;
    pRetrieve->compressed = 0;
    pRetrieve->completed = 0;
    pRetrieve->streamBlockType = (int8_t)pFrame->type;
    pRetrieve->payloadLen = htonl((int32_t)payloadSize);
    pRetrieve->compLen = htonl((int32_t)payloadSize);
    pRetrieve->numOfRows = htobe64(rows);
    pRetrieve->numOfBlocks = htonl(pFrame->type == STREAM_RUNNER_FETCH_DATA ? 1 : 0);
    pRetrieve->numOfCols = htobe64(pBlock == NULL ? 0 : (int64_t)taosArrayGetSize(pBlock->pDataBlock));
    *((int32_t*)(pRetrieve->data)) = blockSize;
    *((int32_t*)(pRetrieve->data + INT_BYTES)) = blockSize;

    if (pFrame->type == STREAM_RUNNER_FETCH_DATA) {
      uint32_t numOfCols = (uint32_t)taosArrayGetSize(pBlock->pDataBlock);
      int32_t  actualLen = blockEncodeInternal(pBlock, pRetrieve->data + INT_BYTES * 2, blockSize, numOfCols);
      if (actualLen != blockSize) {
        code = actualLen < 0 ? terrno : TSDB_CODE_INVALID_MSG;
        rpcFreeCont(strictBuf);
        return code;
      }
    }

    int32_t encodedFrame = tSerializeSStreamRunnerFetchFrame(
        pRetrieve->data + INT_BYTES * 2 + blockSize, frameSize, pFrame);
    if (encodedFrame != frameSize) {
      code = encodedFrame < 0 ? encodedFrame : TSDB_CODE_INVALID_MSG;
      rpcFreeCont(strictBuf);
      return code;
    }

    *data = strictBuf;
    *size = responseSize;
    return TSDB_CODE_SUCCESS;
  }

  int32_t code = 0;
  int32_t lino = 0;
  void*   buf =  NULL;

  int32_t blockSize = pBlock == NULL ? 0 : blockGetInternalEncodeSize(pBlock);
  int64_t payloadSize = (int64_t)INT_BYTES * 2 + blockSize;
  if (blockSize < 0 || payloadSize > INT32_MAX - (int64_t)sizeof(SRetrieveTableRsp)) {
    return TSDB_CODE_INVALID_MSG;
  }
  size_t dataEncodeBufSize = sizeof(SRetrieveTableRsp) + (size_t)payloadSize;
  buf = rpcMallocCont(dataEncodeBufSize);
  if (!buf) {
    code = terrno;
    goto end;
  }

  SRetrieveTableRsp* pRetrieve = (SRetrieveTableRsp*)buf;
  memset(pRetrieve, 0, sizeof(*pRetrieve));
  pRetrieve->version = 0;
  pRetrieve->precision = precision;
  pRetrieve->compressed = 0;
  pRetrieve->completed = finished ? 1 : 0;
  pRetrieve->payloadLen = htonl((int32_t)payloadSize);
  pRetrieve->compLen = pRetrieve->payloadLen;
  *((int32_t*)(pRetrieve->data)) = blockSize;
  *((int32_t*)(pRetrieve->data + INT_BYTES)) = blockSize;
  if (pBlock == NULL || pBlock->info.rows == 0) {
    pRetrieve->numOfRows = 0;
    pRetrieve->numOfBlocks = 0;
    pRetrieve->completed = 1;
  } else {
    pRetrieve->numOfRows = htobe64((int64_t)pBlock->info.rows);
    pRetrieve->numOfBlocks = htonl(1);

    uint32_t numOfCols = (uint32_t)taosArrayGetSize(pBlock->pDataBlock);
    pRetrieve->numOfCols = htonl(numOfCols);

    int32_t actualLen = blockEncodeInternal(pBlock, pRetrieve->data + INT_BYTES * 2, blockSize, numOfCols);
    if (actualLen != blockSize) {
      code = actualLen < 0 ? terrno : TSDB_CODE_INVALID_MSG;
      goto end;
    }
  }

  *data = buf;
  *size = dataEncodeBufSize;
  buf = NULL;

end:
  rpcFreeCont(buf);
  return code;
}

int32_t sndTestBuildStreamFetchRsp(SSDataBlock* pBlock, const SStreamRunnerFetchFrame* pFrame, void** data,
                                   size_t* size, int8_t precision, bool finished) {
  return buildStreamFetchRsp(pBlock, pFrame, data, size, precision, finished);
}

static int32_t buildStreamFetchBatchRsp(const SStreamRunnerFetchBatch* pBatch, void** data, size_t* size,
                                       int8_t precision) {
  *data = NULL;
  *size = 0;
  int32_t payloadSize = tSerializeSStreamRunnerFetchBatch(NULL, 0, pBatch);
  if (payloadSize < 0) return payloadSize;
  if (payloadSize == 0 || payloadSize > INT32_MAX - (int32_t)sizeof(SRetrieveTableRsp)) {
    return TSDB_CODE_INVALID_MSG;
  }
  size_t responseSize = sizeof(SRetrieveTableRsp) + (size_t)payloadSize;
  SRetrieveTableRsp* pRsp = rpcMallocCont(responseSize);
  if (pRsp == NULL) return terrno;
  memset(pRsp, 0, sizeof(*pRsp));
  pRsp->precision = precision;
  pRsp->streamBlockType = STREAM_RUNNER_FETCH_BATCH;
  pRsp->payloadLen = htonl(payloadSize);
  pRsp->compLen = htonl(payloadSize);
  if (pBatch->pBlock != NULL) {
    pRsp->numOfRows = htobe64(pBatch->pBlock->info.rows);
    pRsp->numOfCols = htobe64(taosArrayGetSize(pBatch->pBlock->pDataBlock));
    pRsp->numOfBlocks = htonl(1);
  }
  int32_t encoded = tSerializeSStreamRunnerFetchBatch(pRsp->data, payloadSize, pBatch);
  if (encoded != payloadSize) {
    rpcFreeCont(pRsp);
    return encoded < 0 ? encoded : TSDB_CODE_INVALID_MSG;
  }
  *data = pRsp;
  *size = responseSize;
  return TSDB_CODE_SUCCESS;
}

static int32_t transferFetchRuntimeToCalcRequest(SResFetchReq* pFetchReq, SSTriggerCalcRequest* pCalcReq) {
  if (pFetchReq == NULL || pFetchReq->pStRtFuncInfo == NULL || pCalcReq == NULL) return TSDB_CODE_INVALID_PARA;
  SStreamRuntimeFuncInfo* pRuntime = pFetchReq->pStRtFuncInfo;
  TSWAP(pCalcReq->pContextFrames, pFetchReq->pContextFrames);
  TSWAP(pCalcReq->pContextPolicy, pRuntime->pContextPolicy);
  TSWAP(pCalcReq->pAncestorContext, pRuntime->pAncestorContext);
  if (pCalcReq->isMultiGroupCalc) {
    tClearStreamCurrentGroupRead(pRuntime);
    TSWAP(pCalcReq->pGroupCalcInfos, pRuntime->pGroupCalcInfos);
    TSWAP(pCalcReq->pGroupReadInfos, pRuntime->pGroupReadInfos);
  } else {
    TSWAP(pCalcReq->groupColVals, pRuntime->pStreamPartColVals);
    TSWAP(pCalcReq->params, pRuntime->pStreamPesudoFuncVals);
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t handleStreamFetchData(SSnode* pSnode, void *pWorkerCb, SRpcMsg* pRpcMsg) {
  int32_t code = 0, lino = 0;
  void* taskAddr = NULL;
  SResFetchReq req = {0};
  SSTriggerCalcRequest calcReq = {0};
  SStreamRunnerTask* pTask = NULL;
  void* buf = NULL;
  size_t size = 0;
  int64_t requestStartMonoUs = streamTaskGetMonotonicUs();

  stDebug("handleStreamFetchData, msgType:%s, contLen:%d 0x%" PRIx64 ":0x%" PRIx64, 
      TMSG_INFO(pRpcMsg->msgType), pRpcMsg->contLen, TRACE_GET_ROOTID(&pRpcMsg->info.traceId), TRACE_GET_MSGID(&pRpcMsg->info.traceId));
  
  TAOS_CHECK_EXIT(tDeserializeSResFetchReqWithContextFrames(pRpcMsg->pCont,pRpcMsg->contLen, &req));
  if (req.pStRtFuncInfo == NULL) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }

  calcReq.streamId = req.queryId;
  calcReq.runnerTaskId = req.taskId;
  calcReq.brandNew = req.reset;
  calcReq.execId = req.execId;
  calcReq.runnerEogBatch = req.runnerEogBatch;
  calcReq.forceFetchCompleted = req.forceFetchCompleted;
  if (req.pStRtFuncInfo) {
    calcReq.sessionId = req.pStRtFuncInfo->sessionId;
    calcReq.derivativeLogEpoch = req.pStRtFuncInfo->derivativeLogEpoch;
    calcReq.triggerType = req.pStRtFuncInfo->triggerType;
    calcReq.isWindowTrigger = req.pStRtFuncInfo->isWindowTrigger;
    calcReq.precision = req.pStRtFuncInfo->precision;
    calcReq.isMultiGroupCalc = req.pStRtFuncInfo->isMultiGroupCalc;
    calcReq.stbPartByTbname = req.pStRtFuncInfo->stbPartByTbname;
    TAOS_CHECK_EXIT(transferFetchRuntimeToCalcRequest(&req, &calcReq));
    if (!calcReq.isMultiGroupCalc) {
      calcReq.gid = req.pStRtFuncInfo->groupId;
      calcReq.rollupTbCount = req.pStRtFuncInfo->rollupTbCount;
    }
    calcReq.curWinIdx = req.pStRtFuncInfo->curIdx;
  }
  calcReq.pOutBlock = NULL;

  TAOS_CHECK_EXIT(streamAcquireTask(calcReq.streamId, calcReq.runnerTaskId, (SStreamTask**)&pTask, &taskAddr));
  if (pTask->task.type != STREAM_RUNNER_TASK) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }

  pTask->msgCb = pSnode->msgCb;
  //pTask->pMsgCb = &pSnode->msgCb;
  pTask->pWorkerCb = pWorkerCb;
  
  TAOS_CHECK_EXIT(stRunnerTaskExecute(pTask, &calcReq, requestStartMonoUs));

  const bool responseFinished = calcReq.isMultiGroupCalc ? calcReq.outFinished : req.forceFetchCompleted;
  if (calcReq.outBatch.pBlock != NULL || taosArrayGetSize(calcReq.outBatch.pEogGids) > 0) {
    code = buildStreamFetchBatchRsp(&calcReq.outBatch, &buf, &size, 0);
    if (code != TSDB_CODE_SUCCESS) {
      int32_t cleanupCode = stRunnerTaskAbortFetch(pTask, calcReq.execId);
      if (cleanupCode != TSDB_CODE_SUCCESS) {
        sndError("failed to release runner fetch continuation since %s", tstrerror(cleanupCode));
      }
      TAOS_CHECK_EXIT(code);
    }
  } else {
    TAOS_CHECK_EXIT(buildStreamFetchRsp(calcReq.pOutBlock, &calcReq.outFrame, &buf, &size, 0, responseFinished));
  }

_exit:

  tDestroySTriggerCalcRequest(&calcReq);
  freeOperatorParam(req.pOpParam, OP_GET_PARAM);
  req.pOpParam = NULL;
  tDestroySResFetchReq(&req);
  SRpcMsg rsp = {.code = code, .msgType = TDMT_STREAM_FETCH_FROM_RUNNER_RSP, .contLen = size, .pCont = buf, .info = pRpcMsg->info};
  tmsgSendRsp(&rsp);
  
  streamReleaseTask(taskAddr);

  if (code) {
    sndError("%s failed at line %d, error:%s", __FUNCTION__, lino, tstrerror(code));
  }
  
  return code;
}

static int32_t handleStreamFetchFromCache(SSnode* pSnode, SRpcMsg* pRpcMsg) {
  int32_t code = 0, lino = 0;
  SResFetchReq req = {0};
  SStreamCacheReadInfo readInfo = {0};
  void* buf = NULL;
  int64_t streamId = 0;
  size_t size = 0;
  TAOS_CHECK_EXIT(tDeserializeSResFetchReq(pRpcMsg->pCont, pRpcMsg->contLen, &req));
  if (req.pStRtFuncInfo == NULL) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }

  streamId = req.queryId;
  readInfo.taskInfo.streamId = req.queryId;
  readInfo.taskInfo.taskId = req.taskId;
  readInfo.taskInfo.sessionId = req.pStRtFuncInfo->sessionId;
  readInfo.gid = req.pStRtFuncInfo->groupId;
  readInfo.eventConditionPath = req.pStRtFuncInfo->curEventConditionPath;
  readInfo.start = req.pStRtFuncInfo->curWindow.skey;
  readInfo.end = req.pStRtFuncInfo->curWindow.ekey;
  readInfo.pRuntime = req.pStRtFuncInfo;
  readInfo.reset = req.reset;
  bool finished;
  TAOS_CHECK_EXIT(stRunnerFetchDataFromCache(&readInfo,&finished));

  code = buildStreamFetchRsp(readInfo.pBlock, NULL, &buf, &size, 0, finished);
  if (code != TSDB_CODE_SUCCESS) {
    lino = __LINE__;
    int32_t cleanupCode = stRemoveStreamCacheReadScope(&readInfo);
    if (cleanupCode != TSDB_CODE_SUCCESS) {
      sndError("failed to remove cache read scope since %s", tstrerror(cleanupCode));
    }
    goto _exit;
  }

_exit:


  stsDebug("task %" PRIx64 " TDMT_STREAM_FETCH_FROM_CACHE_RSP with code:%d rows:%" PRId64 ", size:%d, time range:[%" PRId64 ", %" PRId64 "]", 
      req.taskId, code, readInfo.pBlock ? readInfo.pBlock->info.rows : 0, (int32_t)size, readInfo.start, readInfo.end);  
      
  SRpcMsg rsp = {.code = code, .msgType = TDMT_STREAM_FETCH_FROM_CACHE_RSP, .contLen = size, .pCont = buf, .info = pRpcMsg->info};
  tmsgSendRsp(&rsp);

  if (code) {
    sndError("%s failed at line %d, error:%s", __FUNCTION__, lino, tstrerror(code));
  }

  blockDataDestroy(readInfo.pBlock);
  stClearStreamCacheReadScope(&readInfo);
  freeOperatorParam(req.pOpParam, OP_GET_PARAM);
  req.pOpParam = NULL;
  tDestroySResFetchReq(&req);
  
  return code;
}

static void sndSendErrorRrsp(SRpcMsg *pMsg, int32_t errCode) {
  SRpcMsg             rspMsg = {0};

  rspMsg.info = pMsg->info;
  rspMsg.pCont = NULL;
  rspMsg.contLen = 0;
  rspMsg.code = errCode;
  rspMsg.msgType = pMsg->msgType;

  tmsgSendRsp(&rspMsg);
}

static int32_t handleStreamDropTableReq(SSnode* pSnode, SRpcMsg* pRpcMsg) {
  SSTriggerDropRequest req = {0};
  SStreamRunnerTask* pTask = NULL;
  void* taskAddr = NULL;
  int32_t code = 0, lino = 0;
  if (pRpcMsg->pCont == NULL || pRpcMsg->contLen <= (int32_t)sizeof(SMsgHead)) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  TAOS_CHECK_EXIT(tDeserializeSTriggerDropTableRequest(POINTER_SHIFT(pRpcMsg->pCont, sizeof(SMsgHead)), pRpcMsg->contLen - sizeof(SMsgHead), &req));
  TAOS_CHECK_EXIT(streamAcquireTask(req.streamId, req.runnerTaskId, (SStreamTask**)&pTask, &taskAddr));
  if (pTask->task.type != STREAM_RUNNER_TASK) {
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }
  
  pTask->msgCb = pSnode->msgCb;
  TAOS_CHECK_EXIT(stRunnerTaskDropTable(pTask, &req));

_exit:
  tDestroySSTriggerDropRequest(&req);
  if (code) {
    sndError("%s failed at line %d, error:%s", __FUNCTION__, lino, tstrerror(code));
    sndSendErrorRrsp(pRpcMsg, code);
  } else {
    SRpcMsg rsp = {.code = 0, .msgType = TDMT_STREAM_TRIGGER_DROP_RSP, .contLen = 0, .pCont = NULL, .info = pRpcMsg->info};
    tmsgSendRsp(&rsp);
  }
  streamReleaseTask(taskAddr);

  return code;
}

/*
 * handleExtReaderPullReq  -  dispatches TDMT_STREAM_TRIGGER_PULL_EXT to the
 * ETR reader task identified by (streamId, readerTaskId) in the request body.
 *
 * Request body (after SMsgHead) is binary-encoded via tSerializeSTriggerPullRequest.
 * Response is binary-encoded via tSerializeSSTriggerExtPullRsp and sent via tmsgSendRsp.
 */
static int32_t handleExtReaderPullReq(SSnode *pSnode, SRpcMsg *pRpcMsg) {
  int32_t                    code     = TSDB_CODE_SUCCESS;
  int32_t                    lino     = 0;
  SStreamReaderTask         *pTask    = NULL;
  void                      *taskAddr = NULL;
  SSTriggerPullRequestUnion  reqUnion = {0};
  bool                       reqDecoded = false;
  int64_t                    streamId     = 0;
  int64_t                    readerTaskId = 0;
  int32_t                    pullType     = 0;

  /* Minimum sanity check: must have at least SMsgHead bytes. */
  if (pRpcMsg->pCont == NULL || pRpcMsg->contLen <= (int32_t)sizeof(SMsgHead)) {
    sndError("ext: PULL_EXT msg too short contLen=%d", pRpcMsg->contLen);
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }

  /* Deserialize the request from the binary body that follows SMsgHead. */
  code = tDeserializeSTriggerPullRequest(
      POINTER_SHIFT(pRpcMsg->pCont, sizeof(SMsgHead)),
      pRpcMsg->contLen - (int32_t)sizeof(SMsgHead),
      &reqUnion);
  if (code != TSDB_CODE_SUCCESS) {
    sndError("ext: PULL_EXT deserialize req failed code:%d", code);
    TAOS_CHECK_EXIT(code);
  }
  reqDecoded = true;

  const SSTriggerExtPullReq *pReq = &reqUnion.extPullReq;
  streamId     = pReq->base.streamId;
  readerTaskId = pReq->base.readerTaskId;
  pullType     = (int32_t)pReq->base.type;

  sndDebug("ext: handleExtReaderPullReq streamId=%" PRId64 " taskId=%" PRId64
           " pullType=%d", streamId, readerTaskId, pullType);

  TAOS_CHECK_EXIT(streamAcquireTask(streamId, readerTaskId,
                                    (SStreamTask **)&pTask, &taskAddr));

  /* Only an EXT (federated) reader task stores an SStreamExtReaderInfo in info;
   * reject a mis-routed PULL_EXT for a normal reader rather than type-confusing
   * pTask->info. */
  if (pTask->task.type != STREAM_READER_TASK || !STREAM_IS_REF_EXT_SOURCE(pTask->task.flags)) {
    sndError("ext: handleExtReaderPullReq got PULL_EXT for a non-ext reader task "
             "streamId=%" PRId64 " taskId=%" PRId64 " flags=%" PRId64 " - routing error",
             streamId, readerTaskId, (int64_t)pTask->task.flags);
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }

  /* The reader task's private state is SStreamExtReaderInfo* stored in
   * SStreamReaderTask.info (see stream.h:SStreamReaderTask). */
  SStreamExtReaderInfo *pInfo =
    (SStreamExtReaderInfo *)pTask->info;

  if (pInfo == NULL) {
    sndError("ext: reader task streamId=%" PRId64 " taskId=%" PRId64
             " has NULL info - not yet initialised",
             streamId, readerTaskId);
    TAOS_CHECK_EXIT(TSDB_CODE_STREAM_EXT_READER_NO_LOCAL_INFO);
  }

  void                *pRspVoid = NULL;
  SSTriggerExtPullRsp *pRsp     = NULL;
  code = streamReaderExtHandlePull(pInfo, pullType, pReq, &pRspVoid);
  pRsp = (SSTriggerExtPullRsp *)pRspVoid;

  /* reqUnion is no longer needed after streamReaderExtHandlePull returns. */
  tDestroySTriggerPullRequest(&reqUnion);
  reqDecoded = false;

  SRpcMsg rspMsg = {0};
  rspMsg.info    = pRpcMsg->info;
  rspMsg.code    = code;
  rspMsg.msgType = TDMT_STREAM_TRIGGER_PULL_EXT;

  /* When NO_DATA or a real error the trigger side only reads rspMsg.code
   * (no payload access on these paths). */
  if (code != TSDB_CODE_SUCCESS) {
    streamExtPullRspFree(pRsp);
    pRsp           = NULL;
    rspMsg.pCont   = NULL;
    rspMsg.contLen = 0;
    tmsgSendRsp(&rspMsg);
    if (code == TSDB_CODE_STREAM_NO_DATA) {
      sndDebug("ext: handleExtReaderPullReq NO_DATA streamId=%" PRId64 " taskId=%" PRId64,
               streamId, readerTaskId);
    } else {
      sndDebug("ext: handleExtReaderPullReq error code:%d streamId=%" PRId64 " taskId=%" PRId64,
               code, streamId, readerTaskId);
    }
    code = TSDB_CODE_SUCCESS;
    goto _exit;
  }

  /* Serialize the response body into an rpcMallocCont buffer. */
  int32_t serializedLen = tSerializeSSTriggerExtPullRsp(NULL, 0, pRsp);
  if (serializedLen < 0) {
    sndError("ext: serialize ExtPullRsp failed code:%d", serializedLen);
    streamExtPullRspFree(pRsp);
    pRsp           = NULL;
    rspMsg.code    = serializedLen;
    rspMsg.pCont   = NULL;
    rspMsg.contLen = 0;
    tmsgSendRsp(&rspMsg);
    code = TSDB_CODE_SUCCESS;
    goto _exit;
  }
  void *pRspCont = rpcMallocCont(serializedLen);
  if (pRspCont == NULL) {
    sndError("ext: handleExtReaderPullReq OOM allocating rpcMallocCont for response");
    streamExtPullRspFree(pRsp);
    pRsp           = NULL;
    rspMsg.code    = terrno ? terrno : TSDB_CODE_OUT_OF_MEMORY;
    rspMsg.pCont   = NULL;
    rspMsg.contLen = 0;
    tmsgSendRsp(&rspMsg);
    code = TSDB_CODE_SUCCESS;
    goto _exit;
  }
  int32_t written = tSerializeSSTriggerExtPullRsp(pRspCont, serializedLen, pRsp);
  streamExtPullRspFree(pRsp);
  pRsp = NULL;
  if (written < 0) {
    sndError("ext: serialize ExtPullRsp (2nd pass) failed code:%d", written);
    rpcFreeCont(pRspCont);
    rspMsg.code    = written;
    rspMsg.pCont   = NULL;
    rspMsg.contLen = 0;
  } else {
    rspMsg.pCont   = pRspCont;
    rspMsg.contLen = serializedLen;
  }
  tmsgSendRsp(&rspMsg);

  sndDebug("ext: handleExtReaderPullReq done streamId=%" PRId64 " taskId=%" PRId64
           " serializedLen:%d", streamId, readerTaskId, serializedLen);
  /* code already sent in rspMsg.code; return SUCCESS to avoid double error. */
  code = TSDB_CODE_SUCCESS;

_exit:
  if (reqDecoded) {
    tDestroySTriggerPullRequest(&reqUnion);
  }
  if (taskAddr) streamReleaseTask(taskAddr);
  if (code) {
    sndError("ext: %s failed lino:%d error:%s", __FUNCTION__, lino,
             tstrerror(code));
    SRpcMsg errRsp = {.info = pRpcMsg->info, .code = code,
                      .msgType = TDMT_STREAM_TRIGGER_PULL_EXT,
                      .pCont = NULL, .contLen = 0};
    tmsgSendRsp(&errRsp);
  }
  return code;
}



/*
 * handleExtFetchReq  -  dispatches TDMT_STREAM_FETCH_EXT to the ETR reader
 * task identified by (streamId=req.queryId, readerTaskId=req.taskId).
 *
 * Flow: deserialize SResFetchReq  ->  acquire ETR reader task  ->  call
 * streamReaderExtFetchData (reuses extConnector SQL from P2) ->
 * build SRetrieveTableRsp  ->  send TDMT_STREAM_FETCH_EXT_RSP.
 *
 * Time window: derived like the vnode reader's processCalaTimeRange.  When the
 * calc scan carries a time range with time-returning expressions it is
 * evaluated against the request's window parameters; otherwise the runner's
 * merged curWindow is used, or the full table is scanned when unbounded.
 */
static int32_t handleExtFetchReq(SSnode *pSnode, SRpcMsg *pRpcMsg) {
  int32_t            code     = TSDB_CODE_SUCCESS;
  int32_t            lino     = 0;
  void              *taskAddr = NULL;
  SStreamReaderTask *pTask    = NULL;
  SResFetchReq       req      = {0};
  SSDataBlock       *pBlock   = NULL;
  void              *buf      = NULL;
  size_t             size     = 0;
  int64_t            streamId     = 0;
  int64_t            readerTaskId = 0;
  int32_t            outRows      = 0;

  sndDebug("ext: handleExtFetchReq msgType:%s contLen:%d",
           TMSG_INFO(pRpcMsg->msgType), pRpcMsg->contLen);

  TAOS_CHECK_EXIT(tDeserializeSResFetchReq(pRpcMsg->pCont, pRpcMsg->contLen, &req));

  streamId     = (int64_t)req.queryId;
  readerTaskId = (int64_t)req.taskId;

  sndDebug("ext: handleExtFetchReq streamId=%" PRId64 " readerTaskId=%" PRId64
           " execId:%d", streamId, readerTaskId, req.execId);

  TAOS_CHECK_EXIT(streamAcquireTask(streamId, readerTaskId,
                                    (SStreamTask **)&pTask, &taskAddr));

  /* Guard against routing errors: only an EXT calc reader task has its
   * info set to an array of SStreamExtReaderInfo pointers. If a normal task is reached
   * here (e.g. a FETCH_EXT mis-sent because a source address left isExt
   * uninitialized), pTask->info is a different type  -  fail loudly instead of
   * type-confusing it into an SStreamExtReaderInfo and crashing. */
  if (pTask->task.type != STREAM_READER_TASK || !STREAM_IS_REF_EXT_SOURCE(pTask->task.flags)) {
    sndError("ext: handleExtFetchReq got FETCH_EXT for a non-ext reader task "
             "streamId=%" PRId64 " taskId=%" PRId64 " flags=%" PRId64
             " - routing error, refusing to treat info as ext reader",
             streamId, readerTaskId, (int64_t)pTask->task.flags);
    TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }

  SStreamExtReaderInfo *pInfo = NULL;
  TAOS_CHECK_EXIT(streamReaderExtGetCalcInfo(pTask, req.execId, &pInfo));

  /* Derive the fetch time range the same way the vnode reader does for table
   * scans (vnodeStream.c processCalaTimeRange).  When the calc statement
   * carries time-returning expressions (STimeRangeNode.needCalc, e.g.
   * _twstart/_twend or casted localtime placeholders) the bounds must be
   * evaluated with the current window parameters instead of trusting the raw
   * merged [wstart, wend] range.  Readers deployed without a scan time range
   * keep the legacy curWindow behavior (or a full scan). */
  int64_t skey = INT64_MIN;
  int64_t ekey = INT64_MAX;
  if (req.pStRtFuncInfo != NULL) {
    TAOS_CHECK_EXIT(streamReaderExtCalcFetchRange(pInfo, req.pStRtFuncInfo, &skey, &ekey));
    if (pInfo->pCalcTimeRange == NULL) {
      /* No scan time range to evaluate: a zero/zero window means the runner
       * did not set a time bound (e.g. full-table aggregate over ext source);
       * treat it as unbounded, otherwise keep the merged window the runner
       * published.  With a scan time range the evaluated bounds above are
       * authoritative (including unbounded and empty ranges). */
      if (req.pStRtFuncInfo->curWindow.skey != 0 || req.pStRtFuncInfo->curWindow.ekey != 0) {
        skey = req.pStRtFuncInfo->curWindow.skey;
        ekey = req.pStRtFuncInfo->curWindow.ekey;
      }
    }
    sndDebug("ext: handleExtFetchReq using time window [%" PRId64 ", %" PRId64 "]", skey, ekey);
  } else {
    sndDebug("ext: handleExtFetchReq no time window bound (full scan)");
  }

  TAOS_CHECK_EXIT(streamReaderExtFetchData(pInfo, skey, ekey, &pBlock));
  printDataBlock(pBlock, __func__, "fetch calc ext data", pRpcMsg->info.traceId.msgId, pTask->task.charsetCxt);
  
  outRows = (pBlock != NULL) ? pBlock->info.rows : 0;

  TAOS_CHECK_EXIT(buildStreamFetchRsp(pBlock, NULL, &buf, &size, 0, true));

_exit:
  blockDataDestroy(pBlock);
  freeOperatorParam(req.pOpParam, OP_GET_PARAM);
  req.pOpParam = NULL;
  tDestroySResFetchReq(&req);

  SRpcMsg rsp = {
    .code     = code,
    .msgType  = TDMT_STREAM_FETCH_EXT_RSP,
    .contLen  = (int32_t)size,
    .pCont    = buf,
    .info     = pRpcMsg->info,
  };
  tmsgSendRsp(&rsp);

  if (taskAddr) streamReleaseTask(taskAddr);

  sndDebug("ext: handleExtFetchReq done streamId=%" PRId64 " taskId=%" PRId64
           " code:%d rows:%d", streamId, readerTaskId, code, outRows);

  if (code) {
    sndError("ext: %s failed lino:%d error:%s", __FUNCTION__, lino,
             tstrerror(code));
  }
  return code;
}


int32_t sndProcessStreamMsg(SSnode *pSnode, void *pWorkerCb, SRpcMsg *pMsg, int64_t queuedAtUs) {
  int32_t code = 0, lino = 0;
  switch (pMsg->msgType) {
    // Only the local result timer places this message on the runner queue.
    case TDMT_STREAM_TASK_RESUME: {
      SSnodeResultCalc* calc = takeResultCalc(pSnode, pMsg->info.qId);
      if (calc) code = runResultCalc(calc, pWorkerCb);
      break;
    }
    case TDMT_STREAM_TRIGGER_CALC:
      TAOS_CHECK_EXIT(handleTriggerCalcReq(pSnode, pWorkerCb, pMsg, queuedAtUs));
      break;
    case TDMT_STREAM_DELETE_CHECKPOINT:
      TAOS_CHECK_EXIT(handleSyncDeleteCheckPointReq(pSnode, pMsg));
      break;
    case TDMT_STREAM_RELOAD_CHECKPOINT:
      TAOS_CHECK_EXIT(sndReloadCheckpoint(pMsg));
      break;
    case TDMT_STREAM_RELOAD_PROBE:
      TAOS_CHECK_EXIT(sndProbeReload(pMsg));
      break;
    case TDMT_STREAM_SYNC_CHECKPOINT:
      TAOS_CHECK_EXIT(handleSyncWriteCheckPointReq(pSnode, pMsg));
      break;
    case TDMT_STREAM_SYNC_CHECKPOINT_RSP:
      TAOS_CHECK_EXIT(handleSyncWriteCheckPointRsp(pSnode, pMsg));
      break;
    case TDMT_DND_BACKUP_SNODE:
      TAOS_CHECK_EXIT(handleBackupSnodeReq(pSnode, pMsg));
      break;
    case TDMT_STREAM_FETCH_FROM_RUNNER:
      TAOS_CHECK_EXIT(handleStreamFetchData(pSnode, pWorkerCb, pMsg));
      break;
    case TDMT_STREAM_FETCH_FROM_CACHE:
      TAOS_CHECK_EXIT(handleStreamFetchFromCache(pSnode, pMsg));
      break;
      case TDMT_STREAM_TRIGGER_DROP:
     TAOS_CHECK_EXIT(handleStreamDropTableReq(pSnode, pMsg));
      break;
    case TDMT_STREAM_TRIGGER_PULL_EXT:
      TAOS_CHECK_EXIT(handleExtReaderPullReq(pSnode, pMsg));
      break;
    /* P4-E1: EXT fetch from runner (calc task) to ETR reader task. */
    case TDMT_STREAM_FETCH_EXT:
      TAOS_CHECK_EXIT(handleExtFetchReq(pSnode, pMsg));
      break;
    default:
      sndError("invalid snode msg:%d", pMsg->msgType);
      TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
  }

_exit:

  if (code) {
    sndError("%s failed at line %d, error:%s", __FUNCTION__, lino, tstrerror(code));
  }
  
  return code;
}
