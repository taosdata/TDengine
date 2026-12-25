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
#include "streamInt.h"
#include "streamNotifySubmit.h"
#include "tconv.h"
#include "tmisce.h"
#include "tref.h"
#include "stream.h"
#include "ttimer.h"
#include "wal.h"
#include "streamReader.h"

void smRemoveReaderFromVgMap(SStreamTask* pTask) {
  SStreamVgReaderTasks* pVg = taosHashAcquire(gStreamMgmt.vgroupMap, &pTask->nodeId, sizeof(pTask->nodeId));
  if (NULL == pVg) {
    ST_TASK_WLOG("vgroup does not exist, tidx:%d", pTask->taskIdx);
    return;
  }

  taosWLockLatch(&pVg->lock);
  int32_t taskNum = taosArrayGetSize(pVg->taskList);
  for (int32_t i = 0; i < taskNum; ++i) {
    SStreamTask** ppTask = taosArrayGet(pVg->taskList, i);
    ST_TASK_DLOG("%s %d task %p in vg %d", __func__, i, *ppTask, pTask->nodeId);
    if ((*ppTask)->taskId == pTask->taskId && (*ppTask)->seriousId == pTask->seriousId) {
      ST_TASK_ILOG("task %p removed from vgroupMap, tidx:%d", *ppTask, pTask->taskIdx);
      taosArrayRemove(pVg->taskList, i);
      break;
    }
  }

  taosWUnLockLatch(&pVg->lock);
  taosHashRelease(gStreamMgmt.vgroupMap, pVg);  
}


static int32_t smAddTaskToVgroupMap(SStreamReaderTask* pTask) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  int64_t streamId = pTask->task.streamId;
  SStreamVgReaderTasks vg = {0};

  while (true) {
    SStreamVgReaderTasks* pVg = taosHashAcquire(gStreamMgmt.vgroupMap, &pTask->task.nodeId, sizeof(pTask->task.nodeId));
    if (NULL == pVg) {
      vg.taskList = taosArrayInit(20, POINTER_BYTES);
      TSDB_CHECK_NULL(vg.taskList, code, lino, _exit, terrno);
      TSDB_CHECK_NULL(taosArrayPush(vg.taskList, &pTask), code, lino, _exit, terrno);
      code = taosHashPut(gStreamMgmt.vgroupMap, &pTask->task.nodeId, sizeof(pTask->task.nodeId), &vg, sizeof(vg));
      if (TSDB_CODE_SUCCESS == code) {
        return code;
      }

      if (TSDB_CODE_DUP_KEY != code) {
        TAOS_CHECK_EXIT(code);
      }    

      taosArrayDestroy(vg.taskList);
      continue;
    }

    taosWLockLatch(&pVg->lock);
    if (pVg->inactive) {
      ST_TASK_WLOG("vnode not leader or closed, ignore deploy, taskIdx:%d", pTask->task.taskIdx);
      taosWUnLockLatch(&pVg->lock);
      taosHashRelease(gStreamMgmt.vgroupMap, pVg);
      TAOS_CHECK_EXIT(TSDB_CODE_STREAM_NOT_LEADER);
    }
    
    if (NULL == pVg->taskList) {
      pVg->taskList = taosArrayInit(20, POINTER_BYTES);
      TSDB_CHECK_NULL(pVg->taskList, code, lino, _exit, terrno);
    }
    
    if (NULL == taosArrayPush(pVg->taskList, &pTask)) {
      taosWUnLockLatch(&pVg->lock);
      taosHashRelease(gStreamMgmt.vgroupMap, pVg);
      TSDB_CHECK_NULL(NULL, code, lino, _exit, terrno);
    }
    taosWUnLockLatch(&pVg->lock);
    
    taosHashRelease(gStreamMgmt.vgroupMap, pVg);
    break;
  }
  
_exit:

  if (code) {
    stsError("%s failed at line %d, error:%s", __FUNCTION__, lino, tstrerror(code));
  } else {
    stsDebug("reader task %p added to vgroupMap", pTask);
  }
  
  return code;
}

/*
static int32_t smAddTaskToSnodeList(SStreamTask* pTask) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  int64_t streamId = pTask->streamId;

  taosWLockLatch(&gStreamMgmt.snodeLock);
  TSDB_CHECK_NULL(taosArrayPush(gStreamMgmt.snodeTasks, &pTask), code, lino, _return, terrno);
  taosWUnLockLatch(&gStreamMgmt.snodeLock);

  return code;
  
_return:

  taosWUnLockLatch(&gStreamMgmt.snodeLock);

  stsError("%s failed at line %d, error:%s", __FUNCTION__, lino, tstrerror(code));

  return code;
}
*/

// The caller holds readerDeployLock through the task-map claim or retirement.
static bool smReaderPollAllowsTask(const SStreamTask* task, int64_t epoch) {
  if (!gStreamMgmt.hb.readerRuntime.id) return false;
  const SReaderPollWindow* windows = gStreamMgmt.hb.readerPollWindows;
  const int64_t            key[] = {task->streamId, task->taskId, task->seriousId};
  const int64_t*           poll = tSimpleHashGet(windows[0].polls, &epoch, sizeof(epoch));
  if (!poll) poll = tSimpleHashGet(windows[1].polls, &epoch, sizeof(epoch));
  if (!poll) return false;
  for (size_t i = 0; i < 2; ++i) {
    const int64_t* retired = tSimpleHashGet(windows[i].retired, key, sizeof(key));
    if (retired && *poll <= *retired) return false;
  }
  return true;
}

static void smRetireReaderInstance(const SStreamTask* task) {
  SStreamHbInfo* hb = &gStreamMgmt.hb;
  if (!hb->readerPollSerial) return;
  SReaderPollWindow* window = hb->readerPollWindows;
  if (window[1].period > window[0].period) ++window;
  if (!window->retired) window->retired = tSimpleHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY));
  const int64_t key[] = {task->streamId, task->taskId, task->seriousId};
  if (!window->retired ||
      tSimpleHashPut(window->retired, key, sizeof(key), &hb->readerPollSerial, sizeof(hb->readerPollSerial))) {
    // Even under allocation failure teardown must finish and no earlier packet may resurrect this Reader.
    tSimpleHashClear(hb->readerPollWindows[0].polls);
    tSimpleHashClear(hb->readerPollWindows[1].polls);
    stError("failed to record Reader retirement, discarded outstanding Reader poll tokens");
  }
}

// The stream owner keeps this list entry private throughout initialization. Publish only
// a fully opened Reader, so map users and the removal callback always see a counted task.
static int32_t smInstallSnodeReader(SStreamReaderTask* reader, const SStmTaskDeploy* deploy, SStreamInfo* stream,
                                    int64_t epoch, int32_t* stale) {
  SStreamHbInfo* hb = &gStreamMgmt.hb;
  const int64_t  key[] = {reader->task.streamId, reader->task.taskId};
  taosRLockLatch(&hb->readerDeployLock);
  const int64_t localRole = deploy->colocatedReaderRuntime;
  bool          allowed = localRole ? localRole == hb->readerRuntime.id : smReaderPollAllowsTask(&reader->task, epoch);
  taosRUnLockLatch(&hb->readerDeployLock);
  if (!allowed) {
    ++*stale;
    return TSDB_CODE_STREAM_TASK_NOT_EXIST;
  }
  if (taosHashGet(gStreamMgmt.taskMap, key, sizeof(key))) return TSDB_CODE_DUP_KEY;

  reader->snodeOwned = true;
  reader->task.flags &= ~STREAM_FLAG_REMOTE_READER_DEPLOY;
  TAOS_CHECK_RETURN(stReaderTaskDeploy(reader, &deploy->msg.reader));

  taosRLockLatch(&hb->readerDeployLock);
  int32_t code = TSDB_CODE_STREAM_TASK_NOT_EXIST;
  if (localRole ? localRole == hb->readerRuntime.id : smReaderPollAllowsTask(&reader->task, epoch)) {
    code = taosHashPut(gStreamMgmt.taskMap, key, sizeof(key), &reader, sizeof(reader));
    if (!code) (void)atomic_add_fetch_32(&stream->taskNum, 1);
  } else {
    ++*stale;
  }
  taosRUnLockLatch(&hb->readerDeployLock);
  if (code) stReaderTaskDiscardInstall(reader);
  return code;
}

// The deploy record carries the identity mnode assigned once at create time; the sink needs it in the
// shape the inserter and the submit encoder share. Everything is copied, so the task never points
// back into a decoded message that is freed with the heartbeat.
static void smNotifyTargetFromDeploy(const SStreamNotifyPersistTarget* pSrc, SStreamNotifyTarget* pTarget) {
  memset(pTarget, 0, sizeof(*pTarget));
  if (pSrc->config.dbFName != NULL) {
    tstrncpy(pTarget->notifyDbFName, pSrc->config.dbFName, sizeof(pTarget->notifyDbFName));
  }
  pTarget->notifyDbUid = pSrc->dbUid;
  pTarget->stbUid = pSrc->stbUid;
  pTarget->ctbUid = pSrc->ctbUid;
  tstrncpy(pTarget->ctbName, pSrc->ctbName, sizeof(pTarget->ctbName));
  pTarget->schemaVer = pSrc->schemaVersion;
  pTarget->vgId = pSrc->vgId;
}

int32_t smOpenTaskNotifyPersist(SStreamTask* pTask, const SStreamNotifyPersistTarget* pTarget,
                                const char* streamName) {
  if (pTask == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (pTarget == NULL || pTarget->config.enabled == 0) {
    return TSDB_CODE_SUCCESS;
  }

  SStreamNotifyTarget target = {0};
  smNotifyTargetFromDeploy(pTarget, &target);

  void*   pSubmit = NULL;
  int32_t code = streamNotifySubmitOpen(&target, pTarget->pSchema, &pSubmit);
  if (code != TSDB_CODE_SUCCESS) {
    stError("stream:%s task:%" PRId64 " failed to open the notify sink, error:%s", streamName, pTask->taskId,
            tstrerror(code));
    return code;
  }

  SStreamNotifyPersistOpenParam param = {0};
  param.target = target;
  param.streamId = pTask->streamId;
  param.taskId = pTask->taskId;
  if (streamName != NULL) {
    tstrncpy(param.streamName, streamNotifyNameWithoutAccount(streamName), sizeof(param.streamName));
  }
  param.submitFp = streamNotifySubmitUnit;
  param.submitParam = pSubmit;
  if (pTask->type == STREAM_RUNNER_TASK) {
    param.confirmRowsFp = streamRecordNotifyRunnerOutput;
    param.confirmRowsParam = pTask;
  }

  code = streamNotifyPersistOpen(&param, &pTask->persistNotify);
  if (code != TSDB_CODE_SUCCESS) {
    stError("stream:%s task:%" PRId64 " failed to open the notify persistence, error:%s", streamName,
            pTask->taskId, tstrerror(code));
    streamNotifySubmitClose(&pSubmit);
    return code;
  }

  pTask->notifySubmit = pSubmit;
  stDebug("stream:%s task:%" PRId64 " opened the notify sink to ctb:%" PRIu64 " in vg:%d", streamName,
           pTask->taskId, target.ctbUid, target.vgId);
  return TSDB_CODE_SUCCESS;
}

int32_t smCloseTaskNotifyPersist(SStreamTask* pTask, bool dropCommitted) {
  if (pTask == NULL) {
    return TSDB_CODE_SUCCESS;
  }
  if (pTask->persistNotify != NULL) {
    int32_t code = streamNotifyPersistClose(&pTask->persistNotify, dropCommitted);
    if (code != TSDB_CODE_SUCCESS) {
      // The submit handle is shared by every in-flight round, so it must outlive the context.
      ST_TASK_WLOG("failed to close notify persistence for task:%" PRIx64 ", error:%s", pTask->taskId,
                   tstrerror(code));
      return code;
    }
  }
  streamNotifySubmitClose(&pTask->notifySubmit);
  return TSDB_CODE_SUCCESS;
}

static void smNoopTaskUndeployCb(void* param) { (void)param; }

static void smDestroyUnpublishedTask(SStreamTask* pTask) {
  if (pTask == NULL) return;

  pTask->undeployMsg = (SStreamUndeployTaskMsg){.doCheckpoint = false, .doCleanup = false};
  pTask->undeployCb = smNoopTaskUndeployCb;
  switch (pTask->type) {
    case STREAM_TRIGGER_TASK:
      (void)stTriggerTaskUndeploy((SStreamTriggerTask**)&pTask, true);
      break;
    case STREAM_RUNNER_TASK:
      (void)stRunnerTaskUndeploy((SStreamRunnerTask**)&pTask, true);
      break;
    default:
      break;
  }
}

static void smRetireTriggerTasks(SStreamInfo* stream, int64_t streamId, bool keepFrozen);

static int32_t smAddTasksToStreamMap(SStmStreamDeploy* pDeploy, SStreamInfo* pStream, const bool* claims,
                                     int32_t* staleReaders) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  int64_t streamId = pDeploy->streamId;
  int32_t readerNum = 0, triggerNum = 0, runnerNum = 0;
  void*   taskAddr = NULL;

  if (pDeploy->readerTasks) {
    readerNum = taosArrayGetSize(pDeploy->readerTasks);
    if (NULL == pStream->readerList) {
      pStream->readerList = tdListNew(sizeof(SStreamReaderTask));
      TSDB_CHECK_NULL(pStream->readerList, code, lino, _exit, terrno);
    }
    
    for (int32_t i = 0; i < readerNum; ++i) {
      SStmTaskDeploy* pReader = taosArrayGet(pDeploy->readerTasks, i);
      bool            guarded = (pReader->task.flags & STREAM_FLAG_REMOTE_READER_DEPLOY) != 0;
      if (guarded && !claims[i]) continue;
      SStreamReaderTask* pTask = tdListReserve(pStream->readerList);
      TSDB_CHECK_NULL(pTask, code, lino, _exit, terrno);
      pTask->task = pReader->task;
      pTask->task.charsetCxt = taosConvInit(pTask->task.charset[0] ? pTask->task.charset : taosConvCharset(NULL));
      if (guarded || pReader->colocatedReaderRuntime) {
        code = smInstallSnodeReader(pTask, pReader, pStream, pDeploy->readerDeployEpoch, staleReaders);
        if (code) taosMemoryFree(tdListPopTail(pStream->readerList));
        continue;
      }
      code = taosHashPut(gStreamMgmt.taskMap, &pTask->task.streamId,
                         sizeof(pTask->task.streamId) + sizeof(pTask->task.taskId), &pTask, POINTER_BYTES);
      if (code) {
        ST_TASK_ELOG("reader task fail to add to taskMap, error:%s", tstrerror(code));
        taosMemoryFree(tdListPopTail(pStream->readerList));
        continue;
      }

      code = streamAcquireTask(pReader->task.streamId, pReader->task.taskId, (SStreamTask**)&pTask, &taskAddr);
      if (code) {
        ST_TASK_ELOG("reader task no longer exists, error:%s", tstrerror(code));
        continue;
      }

      code = smAddTaskToVgroupMap(pTask);
      if (code) {
        ST_TASK_ELOG("reader task fail to add to vgroup map, error:%s", tstrerror(code));
        TAOS_UNUSED(taosHashRemove(gStreamMgmt.taskMap, &pTask->task.streamId, sizeof(pTask->task.streamId) + sizeof(pTask->task.taskId)));
        streamReleaseTask(taskAddr);
        taosMemoryFree(tdListPopTail(pStream->readerList));
        continue;
      }

      code = stReaderTaskDeploy(pTask, &pReader->msg.reader);
      if (code) {
        ST_TASK_ELOG("reader task deploy failed, error:%s", tstrerror(code));
        smRemoveReaderFromVgMap((SStreamTask*)pTask);
        TAOS_UNUSED(taosHashRemove(gStreamMgmt.taskMap, &pTask->task.streamId, sizeof(pTask->task.streamId) + sizeof(pTask->task.taskId)));
        streamReleaseTask(taskAddr);
        taosMemoryFree(tdListPopTail(pStream->readerList));
        continue;
      }

      ST_TASK_DLOG("%sReader task deploy succeed, tidx:%d", STREAM_IS_TRIGGER_READER(pTask->task.flags) ? "trig" : "calc", pTask->task.taskIdx);      

      (void)atomic_add_fetch_32(&pStream->taskNum, 1);
      streamReleaseTask(taskAddr);
    }
  }

  if (pDeploy->triggerTask) {
    if (NULL == pStream->triggerList) {
      pStream->triggerList = tdListNew(sizeof(SStreamTriggerTask));
      TSDB_CHECK_NULL(pStream->triggerList, code, lino, _exit, terrno);
    } else if (TD_DLIST_NELES(pStream->triggerList) > 0) {
      smRetireTriggerTasks(pStream, streamId, pDeploy->triggerTask->msg.trigger.reloadCheckpointVersion > 0);
    }
    
    SStreamTask* pSrc = &pDeploy->triggerTask->task;
    SStreamTriggerTask* pTask = tdListPreReserve(pStream->triggerList);
    TSDB_CHECK_NULL(pTask, code, lino, _exit, terrno);
    

    pTask->task = *pSrc;
    pTask->task.charsetCxt = taosConvInit(pTask->task.charset[0] ? pTask->task.charset : taosConvCharset(NULL));

    code = stTriggerTaskDeploy(pTask, &pDeploy->triggerTask->msg.trigger);
    if (!code) atomic_store_64(&pStream->triggerTaskId, pSrc->taskId);
    if (code) {
      ST_TASK_ELOG("trigger task fail to deploy, error:%s", tstrerror(code));
      if (code == TSDB_CODE_STREAM_TIMEZONE_LOAD_FAILED) {
        code = TSDB_CODE_SUCCESS;
      } else {
        smDestroyUnpublishedTask((SStreamTask*)pTask);
        taosMemoryFree(tdListPopHead(pStream->triggerList));
        TAOS_CHECK_EXIT(code);
      }
    } else {
      ST_TASK_DLOG("trigger task deploy succeed, tidx:%d flags:%" PRId64, pSrc->taskIdx, pTask->task.flags);
    }

    code = smOpenTaskNotifyPersist(&pTask->task, pDeploy->triggerTask->pNotifyTarget,
                                   pDeploy->triggerTask->msg.trigger.streamName);
    if (code != TSDB_CODE_SUCCESS) {
      ST_TASK_ELOG("trigger task fail to open the notify sink, error:%s", tstrerror(code));
      smDestroyUnpublishedTask((SStreamTask*)pTask);
      taosMemoryFree(tdListPopHead(pStream->triggerList));
      TAOS_CHECK_EXIT(code);
    }

    code = taosHashPut(gStreamMgmt.taskMap, &pSrc->streamId, sizeof(pSrc->streamId) + sizeof(pSrc->taskId), &pTask,
                       POINTER_BYTES);
    if (code) {
      ST_TASK_ELOG("trigger task fail to add to taskMap, error:%s", tstrerror(code));
      smDestroyUnpublishedTask((SStreamTask*)pTask);
      taosMemoryFree(tdListPopHead(pStream->triggerList));
      TAOS_CHECK_EXIT(code);
    }

    (void)atomic_add_fetch_32(&pStream->taskNum, 1);
  }

  if (pDeploy->runnerTasks) {
    runnerNum = taosArrayGetSize(pDeploy->runnerTasks);
    if (NULL == pStream->runnerList) {
      pStream->runnerList = tdListNew(sizeof(SStreamRunnerTask));
      TSDB_CHECK_NULL(pStream->runnerList, code, lino, _exit, terrno);
    }
    
    for (int32_t i = 0; i < runnerNum; ++i) {
      SStreamRunnerTask* pTask = tdListReserve(pStream->runnerList);
      TSDB_CHECK_NULL(pTask, code, lino, _exit, terrno);

      SStmTaskDeploy* pRunner = taosArrayGet(pDeploy->runnerTasks, i);
      pTask->task = pRunner->task;
      pTask->task.charsetCxt = taosConvInit(pTask->task.charset[0] ? pTask->task.charset : taosConvCharset(NULL));

      code = stRunnerTaskDeploy(pTask, &pRunner->msg.runner);
      if (code) {
        ST_TASK_ELOG("runner task fail to deploy, error:%s", tstrerror(code));
        smDestroyUnpublishedTask((SStreamTask*)pTask);
        taosMemoryFree(tdListPopTail(pStream->runnerList));
        continue;
      }
      
      ST_TASK_DLOG("runner task deploy succeed, tidx:%d", pTask->task.taskIdx);

      code = smOpenTaskNotifyPersist(&pTask->task, pRunner->pNotifyTarget, pRunner->msg.runner.streamName);
      if (code != TSDB_CODE_SUCCESS) {
        ST_TASK_ELOG("runner task fail to open the notify sink, error:%s", tstrerror(code));
        smDestroyUnpublishedTask((SStreamTask*)pTask);
        taosMemoryFree(tdListPopTail(pStream->runnerList));
        continue;
      }

      code = taosHashPut(gStreamMgmt.taskMap, &pTask->task.streamId,
                         sizeof(pTask->task.streamId) + sizeof(pTask->task.taskId), &pTask, POINTER_BYTES);
      if (code) {
        ST_TASK_ELOG("runner task fail to add to taskMap, error:%s", tstrerror(code));
        smDestroyUnpublishedTask((SStreamTask*)pTask);
        taosMemoryFree(tdListPopTail(pStream->runnerList));
        continue;
      }

      (void)atomic_add_fetch_32(&pStream->taskNum, 1);
    }
  }  

_exit:

  if (code) {
    stsError("%s failed at line %d, error:%s", __FUNCTION__, lino, tstrerror(code));
  } else {
    stsDebug("all %d deploy tasks added to streamMap&taskMap", readerNum + triggerNum + runnerNum);
  }
  
  return TSDB_CODE_SUCCESS; // ALWAYS SUCCESS
}

int32_t smStartStreamTasks(SStreamTaskStart* pStart) {
  int64_t streamId = pStart->task.streamId;
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  SStreamTask* pTask= NULL;
  void*   taskAddr = NULL;
  
  TAOS_CHECK_EXIT(streamAcquireTask(streamId, pStart->task.taskId, (SStreamTask**)&pTask, &taskAddr));

  if (pTask->type != STREAM_TRIGGER_TASK || !atomic_load_8(&gStreamMgmt.snodeEnabled) ||
      gStreamMgmt.getSynEpset == NULL || gStreamMgmt.msgCb.putToQueueFp == NULL) {
    code = TSDB_CODE_INVALID_MSG;
    goto _exit;
  }

  SStreamTriggerTask* trigger = (SStreamTriggerTask*)pTask;
  if (trigger->reloadCheckpointVersion > 0 && !atomic_load_8(&trigger->realtimeStarted)) {
    // Keep the entry pinned through START. A drain that races a granted request must see this task;
    // a START received after a negative drain must instead observe mnode's persisted undo decision.
    int32_t decision = pTask->seriousId == pStart->task.seriousId ? stVerifyReloadStart(trigger)
                                                                  : TSDB_CODE_STREAM_TASK_NOT_EXIST;
    if (decision == TSDB_CODE_MND_TRANS_CONFLICT) decision = stVerifyReloadRecovery(trigger);
    if (decision) {
      ST_TASK_DLOG("defer checkpointed trigger START: %s", tstrerror(decision));
      streamReleaseTask(taskAddr);
      return TSDB_CODE_SUCCESS;  // INIT is reported again, so later heartbeats can retry this task.
    }
  }

  pStart->startMsg.header.msgType = STREAM_MSG_START;
  STM_CHK_SET_ERROR_EXIT(stTriggerTaskExecute((SStreamTriggerTask *)pTask, (SStreamMsg *)&pStart->startMsg));

_exit:

  if (code) {
    stsError("%s failed at line %d, error:%s", __FUNCTION__, lino, tstrerror(code));
  } else {
    ST_TASK_ILOG("stream start succeed, tidx:%d", pTask->taskIdx);
  }

  streamReleaseTask(taskAddr);

  return code;
}


/*
void smRemoveTriggerTask(SStreamTask* pTask) {
  taosWLockLatch(&gStreamMgmt.snodeLock);
  int32_t taskNum = taosArrayGetSize(gStreamMgmt.snodeTasks);
  for (int32_t i = 0; i < taskNum; ++i) {
    SStreamTask** ppTask = taosArrayGet(gStreamMgmt.snodeTasks, i);
    if ((*ppTask)->taskId == pTask->taskId) {
      ST_TASK_ILOG("task removed from snodeTasks, tidx:%d", pTask->taskIdx);
      taosArrayRemove(gStreamMgmt.snodeTasks, i);
      break;
    }
  }
  taosWUnLockLatch(&gStreamMgmt.snodeLock);
}
*/

void smRemoveTaskPostCheck(int64_t streamId, SStreamInfo* pStream, bool* isLastTask) {
  bool taskRemains = false;
  int32_t remainTasks = atomic_sub_fetch_32(&pStream->taskNum, 1);
  if (0 >= remainTasks) {
    int32_t readerNum = pStream->readerList ? TD_DLIST_NELES(pStream->readerList) : 0;
    int32_t triggerNum = pStream->triggerList ? TD_DLIST_NELES(pStream->triggerList) : 0;
    int32_t runnerNum = pStream->runnerList ? TD_DLIST_NELES(pStream->runnerList) : 0;
    if (readerNum > 0) {
      stsError("remain readerNum %d while taskNum %d", readerNum, remainTasks);
      taskRemains = true;
    }
    if (triggerNum > 0) {
      stsError("remain triggerNum %d while taskNum %d", triggerNum, remainTasks);
      taskRemains = true;
    }
    if (runnerNum > 0) {
      stsError("remain runnerNum %d while taskNum %d", runnerNum, remainTasks);
      taskRemains = true;
    }

    if (!taskRemains) {
      *isLastTask = true;
      return;
    }
  }

  *isLastTask = false;
}


void smRemoveTaskCb(void* param) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  SStreamTask* pTask = *(SStreamTask**)param;
  int32_t gid = STREAM_GID(pTask->streamId);
  SHashObj*    pGrp = atomic_load_ptr(&gStreamMgmt.stmGrp[gid]);
  int64_t streamId = pTask->streamId;
  SStreamInfo* pStream = NULL;

  if (NULL == pGrp) {
    ST_TASK_ELOG("stream grp is null, gid:%d", gid);
    goto _exit;
  }
  
  pStream = taosHashAcquire(pGrp, &streamId, sizeof(streamId));
  if (NULL == pStream) {
    ST_TASK_ELOG("stream not in streamGrp, gid:%d", gid);
    goto _exit;
  }

  if (pTask->type != STREAM_TRIGGER_TASK) {
    ST_TASK_DLOG("queue task for removal from stream task list, tidx:%d", pTask->taskIdx);
  }
  switch (pTask->type) {
    case STREAM_READER_TASK: {
      if (NULL == pStream->undeployReaders) {
        int32_t num = pStream->readerList ? TD_DLIST_NELES(pStream->readerList) : 0;
        SArray* pReaders = taosArrayInit(num, sizeof(pTask));
        TSDB_CHECK_NULL(pReaders, code, lino, _exit, terrno);
        if (NULL != atomic_val_compare_exchange_ptr(&pStream->undeployReaders, NULL, pReaders)) {
          taosArrayDestroy(pReaders);
        }
      }
      taosWLockLatch(&pStream->undeployLock);
      void* pTmp = taosArrayPush(pStream->undeployReaders, &pTask);
      taosWUnLockLatch(&pStream->undeployLock);
      TSDB_CHECK_NULL(pTmp, code, lino, _exit, terrno);
      break;
    }
    case STREAM_TRIGGER_TASK: {
      if (NULL == pStream->undeployTriggers) {
        int32_t num = pStream->triggerList ? TD_DLIST_NELES(pStream->triggerList) : 0;
        SArray* pTriggers = taosArrayInit(num, sizeof(int64_t) * 2);
        TSDB_CHECK_NULL(pTriggers, code, lino, _exit, terrno);
        if (NULL != atomic_val_compare_exchange_ptr(&pStream->undeployTriggers, NULL, pTriggers)) {
          taosArrayDestroy(pTriggers);
        }
      }
      taosWLockLatch(&pStream->undeployLock);
      void* pTmp = taosArrayPush(pStream->undeployTriggers, &pTask->taskId);
      taosWUnLockLatch(&pStream->undeployLock);
      TSDB_CHECK_NULL(pTmp, code, lino, _exit, terrno);
      break;
    }
    case STREAM_RUNNER_TASK: {
      if (NULL == pStream->undeployRunners) {
        int32_t num = pStream->runnerList ? TD_DLIST_NELES(pStream->runnerList) : 0;
        SArray* pRunners = taosArrayInit(num, sizeof(int64_t) * 2);
        TSDB_CHECK_NULL(pRunners, code, lino, _exit, terrno);
        if (NULL != atomic_val_compare_exchange_ptr(&pStream->undeployRunners, NULL, pRunners)) {
          taosArrayDestroy(pRunners);
        }
      }
      taosWLockLatch(&pStream->undeployLock);
      void* pTmp = taosArrayPush(pStream->undeployRunners, &pTask->taskId);
      taosWUnLockLatch(&pStream->undeployLock);
      TSDB_CHECK_NULL(pTmp, code, lino, _exit, terrno);
      break;
    }
    default:
      ST_TASK_ELOG("Invalid task type:%d", pTask->type);
      TAOS_CHECK_EXIT(TSDB_CODE_STREAM_INTERNAL_ERROR);
      break;
  }

_exit:

  if (code) {
    ST_TASK_ELOG("%s failed at line %d, error:%s", __FUNCTION__, lino, tstrerror(code));
  }

  taosHashRelease(gStreamMgmt.taskMap, param);

  taosHashRelease(pGrp, pStream);
}

/*
 * A task can survive in a stream's per-type task list after its taskMap entry
 * is gone (for example when a redeploy reuses the key while the previous
 * incarnation is still draining). stmHbAddStreamStatus() reports every entry
 * left in these lists, so the mnode keeps seeing a task of a stopped stream and
 * keeps issuing undeploy; every request fails the taskMap lookup above and the
 * task is never removed from the list - an endless undeploy/heartbeat loop that
 * saturates stream task management and stalls unrelated streams.
 *
 * When an undeploy cannot find the task in taskMap, purge the matching entry
 * from the stream list (by taskId + seriousId) through the regular removal
 * path, so the next heartbeat stops advertising it.
 */
static void smPurgeStaleTaskListEntry(int64_t streamId, const SStreamTask* pTask) {
  int32_t   gid = (int32_t)STREAM_GID(streamId);
  SHashObj* pGrp = atomic_load_ptr(&gStreamMgmt.stmGrp[gid]);
  if (pGrp == NULL) return;

  SStreamInfo* pStream = taosHashAcquire(pGrp, &streamId, sizeof(streamId));
  if (pStream == NULL) return;

  SList*  pTaskList = NULL;
  SArray* pRemoved = NULL;

  /* Opportunistic cleanup: the deployment path can call undeploy while already
   * holding this lock. Never block there - the mnode re-sends the undeploy on
   * the next heartbeat, so a later attempt will purge the entry. */
  if (taosWTryLockLatch(&pStream->lock) != 0) {
    taosHashRelease(pGrp, pStream);
    return;
  }
  switch (pTask->type) {
    case STREAM_READER_TASK:
    case STREAM_TRIGGER_TASK:
    case STREAM_RUNNER_TASK: {
      pTaskList = pTask->type == STREAM_READER_TASK
                      ? pStream->readerList
                      : (pTask->type == STREAM_TRIGGER_TASK ? pStream->triggerList : pStream->runnerList);
      if (pTaskList != NULL) {
        SListIter  iter = {0};
        SListNode* listNode = NULL;
        tdListInitIter(pTaskList, &iter, TD_LIST_FORWARD);
        while ((listNode = tdListNext(&iter)) != NULL) {
          SStreamTask* pListed = (SStreamTask*)listNode->data;
          if (pListed->taskId != pTask->taskId || pListed->seriousId != pTask->seriousId) continue;

          /* Only an entry that never entered the undeploy protocol is safe to
           * remove here. A non-zero latch means readers hold the task or it is
           * already in the deferred-undeploy path. entryLock alone is not
           * enough: between removing the taskMap entry and the deferred
           * undeploy completing, the latch can be 0 while undeployCb is already
           * set. Freeing the list node in either window would pull the task,
           * its stats and its info out from under an in-flight pull/undeploy
           * handler - the crash seen under a mass stop. */
          if (atomic_load_32(&pListed->entryLock) != 0 || pListed->undeployCb != NULL) {
            ST_TASK_DLOG("stale task still locked or in undeploy path, defer purge, tidx:%d", pListed->taskIdx);
            break;
          }

          if (pTask->type == STREAM_READER_TASK) {
            pRemoved = taosArrayInit(1, POINTER_BYTES);
            if (pRemoved != NULL && taosArrayPush(pRemoved, &pListed) == NULL) {
              taosArrayDestroy(pRemoved);
              pRemoved = NULL;
            }
          } else {
            int64_t identity[2] = {pListed->taskId, pListed->seriousId};
            pRemoved = taosArrayInit(1, sizeof(identity));
            if (pRemoved != NULL && taosArrayPush(pRemoved, identity) == NULL) {
              taosArrayDestroy(pRemoved);
              pRemoved = NULL;
            }
          }
          break;
        }
      }
      break;
    }
    default:
      break;
  }

  if (pRemoved != NULL && taosArrayGetSize(pRemoved) > 0) {
    ST_TASK_WLOG("stale task already absent from taskMap, removing it from the stream task list, tidx:%d",
                 pTask->taskIdx);
    smHandleRemovedTask(pStream, streamId, gid, pTask->type, pRemoved, pTaskList);
  }
  taosArrayDestroy(pRemoved);
  taosWUnLockLatch(&pStream->lock);
  /* smHandleRemovedTask may remove the last-task stream from the group hash.
   * taosHashRemove only drops the hash's own reference; our acquire reference
   * keeps pStream alive until this release. */
  taosHashRelease(pGrp, pStream);
}

static int32_t smUndeployTaskImpl(SStreamTaskUndeploy* pUndeploy, bool rmFromVg, int64_t replyEpoch) {
  int64_t streamId = pUndeploy->task.streamId;
  int64_t key[2] = {streamId, pUndeploy->task.taskId};
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  SStreamTask* pTask= &pUndeploy->task;

  ST_TASK_ILOG("start to undeploy task, tidx:%d", pTask->taskIdx);

  bool namedReader = pTask->type == STREAM_READER_TASK && STREAM_IS_REF_EXT_SOURCE(pTask->flags);
  bool paired = (pTask->flags & STREAM_FLAG_REMOTE_READER_DEPLOY) != 0;
  if (namedReader) taosWLockLatch(&gStreamMgmt.hb.readerDeployLock);
  SStreamTask** ppTask = taosHashAcquire(gStreamMgmt.taskMap, key, sizeof(key));
  if (!ppTask || (namedReader && (*ppTask)->seriousId != pTask->seriousId)) {
    // The final cleanup can beat the first task-map claim, including when a different incarnation occupies the key.
    if (namedReader) {
      if (pUndeploy->undeployMsg.doCleanup && STREAM_IS_TRIGGER_READER(pTask->flags) &&
          ((!paired && !replyEpoch) || smReaderPollAllowsTask(pTask, replyEpoch))) {
        smRetireReaderInstance(pTask);
      }
      taosWUnLockLatch(&gStreamMgmt.hb.readerDeployLock);
    }
    if (!ppTask) {
      ST_TASK_WLOG("task no longer exists in taskMap while trying to undeploy it, tidx:%d", pTask->taskIdx);
      smPurgeStaleTaskListEntry(streamId, pTask);
    }
    taosHashRelease(gStreamMgmt.taskMap, ppTask);
    return code;
  }

  bool reader = (*ppTask)->type == STREAM_READER_TASK && STREAM_IS_TRIGGER_READER((*ppTask)->flags) &&
                STREAM_IS_REF_EXT_SOURCE((*ppTask)->flags);
  if (namedReader && !reader) taosWUnLockLatch(&gStreamMgmt.hb.readerDeployLock);
  if (reader) {
    if (!namedReader) taosWLockLatch(&gStreamMgmt.hb.readerDeployLock);
    bool guarded = paired || (replyEpoch && namedReader && ((SStreamReaderTask*)*ppTask)->snodeOwned);
    if (guarded && !smReaderPollAllowsTask(pTask, replyEpoch)) {
      taosWUnLockLatch(&gStreamMgmt.hb.readerDeployLock);
      taosHashRelease(gStreamMgmt.taskMap, ppTask);
      return TSDB_CODE_SUCCESS;
    }
  }
  if (1 == atomic_val_compare_exchange_8(&(*ppTask)->deployed, 0, 1)) {
    if (reader) taosWUnLockLatch(&gStreamMgmt.hb.readerDeployLock);
    ST_TASK_ILOG("task already be undeploying, tidx:%d", pTask->taskIdx);
    taosHashRelease(gStreamMgmt.taskMap, ppTask);
    return code;
  }

  if (reader) {
    smRetireReaderInstance(*ppTask);
    taosWUnLockLatch(&gStreamMgmt.hb.readerDeployLock);
  }
  SStreamTask task = **ppTask;
  pTask= &task;

  (*ppTask)->undeployMsg = pUndeploy->undeployMsg;
  (*ppTask)->undeployCb = smRemoveTaskCb;

  bool entryLockHeld = false;
  if (pTask->type == STREAM_RUNNER_TASK) {
    if (taosRTryLockLatch(&(*ppTask)->entryLock) != TSDB_CODE_SUCCESS) {
      taosHashRelease(gStreamMgmt.taskMap, ppTask);
      return TSDB_CODE_STREAM_TASK_NOT_EXIST;
    }
    (void)taosWTryForceLockLatch(&(*ppTask)->entryLock);
    code = taosHashRemove(gStreamMgmt.taskMap, key, sizeof(key));
    stRunnerKillAllExecs((SStreamRunnerTask*)*ppTask);
    ST_TASK_DLOG("runner undeploy requested, tidx:%d, remove code:%s", pTask->taskIdx, tstrerror(code));
    SRWLatch remaining = taosRUnLockLatch_r(&(*ppTask)->entryLock);
    if (taosIsOnlyWLocked(&remaining)) {
      int32_t undeployCode = stRunnerTaskUndeploy((SStreamRunnerTask**)ppTask, true);
      if (code == TSDB_CODE_SUCCESS) code = undeployCode;
    }
    return code;
  } else if (pTask->type == STREAM_TRIGGER_TASK) {
    if (taosWTryForceLockLatch(&(*ppTask)->entryLock)) {
      code = taosHashRemove(gStreamMgmt.taskMap, key, sizeof(key));
      if (code) {
        ST_TASK_WLOG("task remove from taskMap failed while work is active, error:%s, tidx:%d", tstrerror(code),
                     pTask->taskIdx);
      }
      ST_TASK_DLOG("defer undeploy until task work exits, tidx:%d", pTask->taskIdx);
      return code;
    }
    entryLockHeld = true;
  }

  if (pTask->type == STREAM_TRIGGER_TASK) {
    code = stTriggerTaskCloseNotifyPersist((SStreamTriggerTask*)*ppTask, pUndeploy->undeployMsg.doCleanup);
  } else {
    code = smCloseTaskNotifyPersist(*ppTask, pUndeploy->undeployMsg.doCleanup);
  }
  if (code != TSDB_CODE_SUCCESS) {
    // Keep the task reachable so a later heartbeat can retry after its producers exit.
    atomic_store_8(&(*ppTask)->deployed, 0);
    if (entryLockHeld) {
      taosWUnLockLatch(&(*ppTask)->entryLock);
    }
    taosHashRelease(gStreamMgmt.taskMap, ppTask);
    ST_TASK_ELOG("task remains deployed because notify persistence did not close, error:%s, tidx:%d",
                 tstrerror(code), pTask->taskIdx);
    return code;
  }

  code = taosHashRemove(gStreamMgmt.taskMap, key, sizeof(key));
  if (code) {
    ST_TASK_WLOG("task remove from taskMap failed, error:%s, tidx:%d", tstrerror(code), pTask->taskIdx);
  }

  switch (pTask->type) {
    case STREAM_READER_TASK:
      if (rmFromVg && !((SStreamReaderTask*)*ppTask)->snodeOwned) {
        smRemoveReaderFromVgMap(pTask);
      }
      code = stReaderTaskUndeploy((SStreamReaderTask**)ppTask, false);
      break;
    case STREAM_TRIGGER_TASK:
      code = stTriggerTaskUndeploy((SStreamTriggerTask**)ppTask, entryLockHeld);
      break;
    case STREAM_RUNNER_TASK:
      code = stRunnerTaskUndeploy((SStreamRunnerTask**)ppTask, entryLockHeld);
      break;
    default:
      code = TSDB_CODE_STREAM_INTERNAL_ERROR;
      break;
  }
  
_exit:

  if (code) {
    stsError("%s failed at line %d, error:%s", __FUNCTION__, lino, tstrerror(code));
  } else {
    ST_TASK_ILOG("task undeploy succeed, tidx:%d", pTask->taskIdx);
  }
  
  return code;
}

int32_t smUndeployTask(SStreamTaskUndeploy* pUndeploy, bool rmFromVg) {
  return smUndeployTaskImpl(pUndeploy, rmFromVg, 0);
}

void smUndeployVgTasks(int32_t vgId, bool cleanup) {
  stInfo("start to undeploy vgroup tasks, vgId:%d", vgId);

  SStreamVgReaderTasks* pVg = taosHashAcquire(gStreamMgmt.vgroupMap, &vgId, sizeof(vgId));
  if (NULL == pVg) {
    stDebug("no tasks in vgourp %d, ignore undeploy vg tasks", vgId);
    return;
  }

  SStreamTaskUndeploy undeploy = {0};
  undeploy.undeployMsg.doCheckpoint = true;
  undeploy.undeployMsg.doCleanup = false;

  if (cleanup) {
    TAOS_UNUSED(taosHashRemove(gStreamMgmt.vgroupMap, &vgId, sizeof(vgId)));
  } else {
    atomic_store_8(&pVg->inactive, 1);
  }
  
  taosWLockLatch(&pVg->lock);
  int32_t taskNum = taosArrayGetSize(pVg->taskList);
  for (int32_t i = 0; i < taskNum; ++i) {
    SStreamTask* pTask = taosArrayGetP(pVg->taskList, i);
    undeploy.task = *pTask;
    ST_TASK_DLOG("task %p removed from vgroupMap for vgroup reason, totalNum:%d", pTask, taskNum);
    (void)smUndeployTask(&undeploy, false);
  }
  taosArrayDestroy(pVg->taskList);
  pVg->taskList = NULL;
  taosWUnLockLatch(&pVg->lock);

  taosHashRelease(gStreamMgmt.vgroupMap, pVg);
}

void smUndeployStreamTriggerTasks(SStreamInfo* pStream, int64_t streamId) {
  smRetireTriggerTasks(pStream, streamId, false);
}

static void smRetireTriggerTasks(SStreamInfo* pStream, int64_t streamId, bool keepFrozen) {
  stsDebug("start to undeploy stream all trigger tasks, num:%d", TD_DLIST_NELES(pStream->triggerList));

  SStreamTaskUndeploy undeploy = {0};
  undeploy.undeployMsg.doCheckpoint = true;
  undeploy.undeployMsg.doCleanup = false;

  SListIter iter = {0};
  SListNode* listNode = NULL;  
  tdListInitIter(pStream->triggerList, &iter, TD_LIST_FORWARD);
  while ((listNode = tdListNext(&iter)) != NULL) {
    SStreamTask* pTask = (SStreamTask*)listNode->data;
    if (keepFrozen) {
      SStreamTriggerTask* trigger = (SStreamTriggerTask*)pTask;
      if (taosRTryLockLatch(&trigger->reloadAdmission)) continue;
      bool frozen = trigger->reloadHandoffOperation != 0;
      taosRUnLockLatch(&trigger->reloadAdmission);
      if (frozen) continue;
    }
    undeploy.task = *pTask;
    (void)smUndeployTask(&undeploy, false);
  }
}

void smHandleRemovedTask(SStreamInfo* pStream, int64_t streamId, int32_t gid, EStreamTaskType type, SArray* pUndeployList, SList* pTaskList) {
  bool isLastTask = false;
  SListNode* listNode = NULL;

  stsDebug("start to handle removed %s tasks", gStreamTaskTypeStr[type]);
  
  taosWLockLatch(&pStream->undeployLock);
  
  int32_t unNum = taosArrayGetSize(pUndeployList);
  for (int32_t i = 0; i < unNum; ++i) {
    void*     removed = taosArrayGet(pUndeployList, i);
    SListIter iter = {0};
    tdListInitIter(pTaskList, &iter, TD_LIST_FORWARD);
    while ((listNode = tdListNext(&iter)) != NULL) {
      SStreamTask* pTask = (SStreamTask*)listNode->data;
      // A pinned Reader from a previous snode role can have the same wire identity as its replacement.
      bool matches = type == STREAM_READER_TASK
                         ? pTask == *(SStreamTask**)removed
                         : pTask->taskId == ((int64_t*)removed)[0] && pTask->seriousId == ((int64_t*)removed)[1];
      if (matches) {
        SListNode* tmp = tdListPopNode(pTaskList, listNode);
        if (type == STREAM_TRIGGER_TASK && atomic_load_64(&pStream->triggerTaskId) == pTask->taskId) {
          SListNode* head = TD_DLIST_HEAD(pTaskList);
          atomic_store_64(&pStream->triggerTaskId, head ? ((SStreamTask*)head->data)->taskId : 0);
        }
        // The caller holds pStream->lock, excluding heartbeat snapshots while the owner is removed.
        streamTaskStatsHandleLifecycle(streamTaskGetStatsSlot(pTask), STREAM_TASK_STATS_REMOVED);
        ST_TASK_DLOG("task %p removed from stream taskList, remain:%d", pTask, TD_DLIST_NELES(pTaskList));
        taosMemoryFreeClear(pTask->extraErrMsg);
        taosMemoryFreeClear(tmp);
        smRemoveTaskPostCheck(streamId, pStream, &isLastTask);
        break;
      }
    }
  }
  taosArrayClear(pUndeployList);
  taosWUnLockLatch(&pStream->undeployLock);

  if (!isLastTask) {
    return;
  }

  streamNotifyQueueUnregister(streamId);

  atomic_store_8(&pStream->destroyed, 1);
  
  int32_t code = taosHashRemove(gStreamMgmt.stmGrp[gid], &streamId, sizeof(streamId));
  if (TSDB_CODE_SUCCESS == code) {
    stsInfo("stream removed from streamGrpHash %d, remainStream:%d", gid, taosHashGetSize(gStreamMgmt.stmGrp[gid]));
  } else {
    stsWarn("stream remove from streamGrpHash %d failed, remainStream:%d, error:%s", 
        gid, taosHashGetSize(gStreamMgmt.stmGrp[gid]), tstrerror(code));
  }
}



int32_t smStartTasks(SStreamStartActions* actions) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  int64_t streamId = 0;
  int32_t listNum = taosArrayGetSize(actions->taskList);
  
  for (int32_t i = 0; i < listNum; ++i) {
    SStreamTaskStart* pStart = taosArrayGet(actions->taskList, i);
    streamId = pStart->task.streamId;

    TAOS_CHECK_EXIT(smStartStreamTasks(pStart));
  }

  return code;

_exit:

  stsError("%s failed at line %d, error:%s", __FUNCTION__, lino, tstrerror(code));

  return code;
}

void smUndeployGrpSnodeTasks(SHashObj* pGrp, bool cleanup) {
  void* pIter = NULL;
  SStreamInfo* pStream = NULL;
  SStreamTaskUndeploy undeploy = {0};
  undeploy.undeployMsg.doCheckpoint = !cleanup;
  undeploy.undeployMsg.doCleanup = cleanup;

  while (true) {
    pIter = taosHashIterate(pGrp, pIter);
    if (NULL == pIter) {
      break;
    }

    pStream = (SStreamInfo*)pIter;
    
    taosWLockLatch(&pStream->lock);
    SListIter iter = {0};
    SListNode* listNode = NULL;
    tdListInitIter(pStream->triggerList, &iter, TD_LIST_FORWARD);
    while ((listNode = tdListNext(&iter)) != NULL) {
      SStreamTriggerTask* pTrigger = (SStreamTriggerTask*)listNode->data;
      undeploy.task = pTrigger->task;
      (void)smUndeployTask(&undeploy, false);
    }

    memset(&iter, 0, sizeof(iter));
    tdListInitIter(pStream->runnerList, &iter, TD_LIST_FORWARD);
    while ((listNode = tdListNext(&iter)) != NULL) {
      SStreamRunnerTask* pRunner = (SStreamRunnerTask*)listNode->data;
      undeploy.task = pRunner->task;
      (void)smUndeployTask(&undeploy, false);
    }
    tdListInitIter(pStream->readerList, &iter, TD_LIST_FORWARD);
    while ((listNode = tdListNext(&iter)) != NULL) {
      SStreamReaderTask* reader = (SStreamReaderTask*)listNode->data;
      if (!reader->snodeOwned) continue;
      undeploy.task = reader->task;
      (void)smUndeployTask(&undeploy, false);
    }
    taosWUnLockLatch(&pStream->lock);
  }
}

void smUndeploySnodeTasks(bool cleanup) {
  SHashObj* pHash = NULL;

  stInfo("start to undeploy snode tasks, cleanup:%d", cleanup);
  
  for (int32_t i = 0; i < STREAM_MAX_GROUP_NUM; ++i) {
    pHash = atomic_load_ptr(&gStreamMgmt.stmGrp[i]);
    smUndeployGrpSnodeTasks(pHash, cleanup);
  } 
}

void smUndeployAllVgTasks() {
  void* pIter = NULL;

  stInfo("start to undeploy ALL vg tasks, remainVgNum:%d", taosHashGetSize(gStreamMgmt.vgroupMap));
  
  while (true) {
    pIter = taosHashIterate(gStreamMgmt.vgroupMap, pIter);
    if (NULL == pIter) {
      break;
    }

    smUndeployVgTasks(*(int32_t*)taosHashGetKey(pIter, NULL), true);
  }
}

void smUndeployAllTasks(void) {
  SStreamTaskUndeploy undeploy = {0};
  undeploy.undeployMsg.doCheckpoint = true;
  undeploy.undeployMsg.doCleanup = false;
  SStreamTask* pTask = NULL;
  void* pIter = NULL;

  stInfo("start to undeploy ALL tasks, remains:%d", taosHashGetSize(gStreamMgmt.taskMap));

  // Invalidate outstanding deployments before walking tasks, including Readers still opening a connector.
  streamHbRenewReaderRuntime(&gStreamMgmt.hb);
  smUndeployAllVgTasks();

  while (true) {
    pIter = taosHashIterate(gStreamMgmt.taskMap, pIter);
    if (NULL == pIter) {
      break;
    }

    pTask = *(SStreamTask**)pIter;
    undeploy.task = *pTask;
    (void)smUndeployTask(&undeploy, false);
  }
}

int32_t smUndeployTasks(SStreamUndeployActions* actions) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  int64_t streamId = 0;
  int32_t listNum = taosArrayGetSize(actions->taskList);
  
  for (int32_t i = 0; i < listNum; ++i) {
    SStreamTaskUndeploy* pUndeploy = taosArrayGet(actions->taskList, i);
    streamId = pUndeploy->task.streamId;

    (void)smUndeployTaskImpl(pUndeploy, true, actions->readerDeployEpoch);
  }

  return code;

_exit:

  stsError("%s failed at line %d, error:%s", __FUNCTION__, lino, tstrerror(code));

  return code;
}


int32_t smHandleTaskMgmtRsp(SStreamMgmtRsp* pRsp) {
  int64_t streamId = pRsp->task.streamId;
  int64_t key[2] = {streamId, pRsp->task.taskId};
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  SStreamTask* pTask= NULL;
  void*   taskAddr = NULL;
  
  TAOS_CHECK_EXIT(streamAcquireTask(streamId, pRsp->task.taskId, (SStreamTask**)&pTask, &taskAddr));
      
  switch (pRsp->header.msgType) {
    case STREAM_MSG_ORIGTBL_READER_INFO:
    case STREAM_MSG_MIXED_ORIGTBL_READER_INFO:
    case STREAM_MSG_EXT_SOURCE_IDENTITY_INFO: {
      if (pTask->type != STREAM_TRIGGER_TASK) {
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
      if (pRsp->header.msgType == STREAM_MSG_MIXED_ORIGTBL_READER_INFO && pTask->seriousId != pRsp->task.seriousId)
        break;
      if (pRsp->header.msgType == STREAM_MSG_EXT_SOURCE_IDENTITY_INFO) {
        SStreamMgmtReq* pReq = atomic_load_ptr(&pTask->pMgmtReq);
        if (pReq && pReq->reqId == pRsp->reqId &&
            pReq == atomic_val_compare_exchange_ptr(&pTask->pMgmtReq, pReq, NULL)) {
          taosWLockLatch(&pTask->mgmtReqLock);
          tFreeSStreamMgmtReq(pReq);
          taosWUnLockLatch(&pTask->mgmtReqLock);
          taosMemoryFree(pReq);
        }
      }
      if (pRsp->header.msgType == STREAM_MSG_EXT_SOURCE_IDENTITY_INFO) {
        STM_CHK_SET_ERROR_EXIT(stTriggerTaskExecute((SStreamTriggerTask*)pTask, &pRsp->header));
      } else {
        STM_CHK_SET_ERROR_EXIT(stTriggerTaskQueueReaderInfo((SStreamTriggerTask*)pTask, pRsp));
      }
      break;
    }
    case STREAM_MSG_UPDATE_RUNNER:
    case STREAM_MSG_USER_RECALC: {
      if (pTask->type != STREAM_TRIGGER_TASK) {
        TAOS_CHECK_EXIT(TSDB_CODE_INVALID_MSG);
      }
      STM_CHK_SET_ERROR_EXIT(stTriggerTaskExecute((SStreamTriggerTask*)pTask, &pRsp->header));
      break;
    }
    case STREAM_MSG_RUNNER_ORIGTBL_READER: {
      if (pRsp->code != TSDB_CODE_SUCCESS) {
        stsError("runner orig reader deploy failed, code:%s, stream task %" PRIx64,
                 tstrerror(pRsp->code), pTask->taskId);
      }
      SStreamMgmtReq* pReq = atomic_load_ptr(&pTask->pMgmtReq);
      if (pReq && pReq->reqId == pRsp->reqId && pReq == atomic_val_compare_exchange_ptr(&pTask->pMgmtReq, pReq, NULL)) {
        taosWLockLatch(&pTask->mgmtReqLock);
        tFreeSStreamMgmtReq(pReq);
        taosWUnLockLatch(&pTask->mgmtReqLock);
        taosMemoryFree(pReq);
      }

      STM_CHK_SET_ERROR_EXIT(stRunnerSetMgmtRsp((SStreamRunnerTask*)pTask, pRsp->cont.execRspList, pRsp->code));
      break;
    }
    default:
      ST_TASK_ELOG("Invalid mgmtRsp msgType %d", pRsp->header.msgType);
      code = TSDB_CODE_STREAM_INTERNAL_ERROR;
      break;
  }
  
_exit:

  if (code) {
    stsError("%s failed at line %d, error:%s", __FUNCTION__, lino, tstrerror(code));
  } else {
    ST_TASK_ILOG("handle task mgmt rsp succeed, tidx:%d", pTask->taskIdx);
  }

  streamReleaseTask(taskAddr);
  
  return code;
}

int32_t smHandleMgmtRsp(SStreamMgmtRsps* rsps) {
  int32_t rspNum = taosArrayGetSize(rsps->rspList);
  for (int32_t i = 0; i < rspNum; ++i) {
    SStreamMgmtRsp* pRsp = taosArrayGet(rsps->rspList, i);
    (void)smHandleTaskMgmtRsp(pRsp);
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t smClaimReaderInstalls(const SStmStreamDeploy* deploy, bool** claims, int32_t* skipped) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t count = taosArrayGetSize(deploy->readerTasks);
  SStreamHbInfo* hb = &gStreamMgmt.hb;
  for (int32_t i = 0; i < count; ++i) {
    SStmTaskDeploy* reader = taosArrayGet(deploy->readerTasks, i);
    if (!(reader->task.flags & STREAM_FLAG_REMOTE_READER_DEPLOY)) continue;
    if (!*claims) {
      *claims = taosMemoryCalloc(count, sizeof(**claims));
      if (!*claims) return terrno;
      taosWLockLatch(&hb->readerDeployLock);
    }
    const int64_t key[] = {reader->task.streamId, reader->task.taskId, reader->task.seriousId};
    if (!smReaderPollAllowsTask(&reader->task, deploy->readerDeployEpoch) ||
        tSimpleHashGet(hb->readerInstalls, key, sizeof(key))) {
      ++*skipped;
      continue;
    }
    if (!hb->readerInstalls) {
      hb->readerInstalls = tSimpleHashInit(count, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY));
      if (!hb->readerInstalls) {
        code = terrno;
        break;
      }
    }
    code = tSimpleHashPut(hb->readerInstalls, key, sizeof(key), &deploy->readerDeployEpoch,
                          sizeof(deploy->readerDeployEpoch));
    if (code) break;
    (*claims)[i] = true;
  }
  if (*claims) taosWUnLockLatch(&hb->readerDeployLock);
  return code;
}

static void smReleaseReaderInstalls(const SStmStreamDeploy* deploy, bool* claims) {
  if (!claims) return;
  SStreamHbInfo* hb = &gStreamMgmt.hb;
  taosWLockLatch(&hb->readerDeployLock);
  for (int32_t i = 0; i < taosArrayGetSize(deploy->readerTasks); ++i) {
    if (!claims[i]) continue;
    SStmTaskDeploy* reader = taosArrayGet(deploy->readerTasks, i);
    const int64_t   key[] = {reader->task.streamId, reader->task.taskId, reader->task.seriousId};
    const int64_t*  owner = tSimpleHashGet(hb->readerInstalls, key, sizeof(key));
    if (owner && *owner == deploy->readerDeployEpoch) {
      TAOS_UNUSED(tSimpleHashRemove(hb->readerInstalls, key, sizeof(key)));
    }
  }
  if (!tSimpleHashGetSize(hb->readerInstalls)) {
    tSimpleHashCleanup(hb->readerInstalls);
    hb->readerInstalls = NULL;
  }
  taosWUnLockLatch(&hb->readerDeployLock);
  taosMemoryFree(claims);
}

int32_t smDeployTasks(SStmStreamDeploy* pDeploy) {
  if (!atomic_load_8(&gStreamMgmt.snodeEnabled) &&
      (pDeploy->triggerTask != NULL || taosArrayGetSize(pDeploy->runnerTasks) != 0)) {
    return TSDB_CODE_INVALID_MSG;
  }

  int64_t      streamId = pDeploy->streamId;
  int32_t      gid = STREAM_GID(streamId);
  int32_t      code = TSDB_CODE_SUCCESS;
  int32_t      lino = 0;
  int32_t      taskNum = 0;
  SHashObj*    pGrp = atomic_load_ptr(&gStreamMgmt.stmGrp[gid]);
  SStreamInfo* pStream = NULL;
  SStreamInfo  stream = {0};
  bool         created = false;
  int32_t      skippedReaders = 0;
  bool*        claims = NULL;

  TAOS_CHECK_EXIT(smClaimReaderInstalls(pDeploy, &claims, &skippedReaders));
  if (skippedReaders && skippedReaders == taosArrayGetSize(pDeploy->readerTasks) && !pDeploy->triggerTask &&
      !taosArrayGetSize(pDeploy->runnerTasks)) {
    goto _exit;
  }

  stsInfo("start to deploy stream, readerNum:%zu, triggerNum:%d, runnerNum:%zu", taosArrayGetSize(pDeploy->readerTasks),
          pDeploy->triggerTask ? 1 : 0, taosArrayGetSize(pDeploy->runnerTasks));

  if (NULL == pGrp) {
    pGrp =
        taosHashInit(STREAM_GRP_STREAM_NUM, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_ENTRY_LOCK);
    TSDB_CHECK_NULL(pGrp, code, lino, _exit, terrno);
    taosHashSetFreeFp(pGrp, stmDestroySStreamInfo);
    SHashObj* existing = atomic_val_compare_exchange_ptr(&gStreamMgmt.stmGrp[gid], NULL, pGrp);
    if (existing) {
      taosHashCleanup(pGrp);
      pGrp = existing;
    }
  }

  for (;;) {
    pStream = taosHashAcquire(pGrp, &streamId, sizeof(streamId));
    if (pStream) {
      // Workers draining the snode deployment queue can write the same owner's task lists.
      // Status heartbeats try-lock this owner and continue to other streams while a Reader opens.
      taosWWaitLockLatch(&pStream->lock);
      if (!atomic_load_8(&pStream->destroyed)) break;
      taosWUnLockLatch(&pStream->lock);
      taosHashRelease(pGrp, pStream);
      pStream = NULL;
    }
    // Register the owner before publishing tasks whose undeploy callbacks need it.
    code = taosHashPut(pGrp, &streamId, sizeof(streamId), &stream, sizeof(stream));
    if (code != TSDB_CODE_DUP_KEY) {
      TAOS_CHECK_EXIT(code);
      created = true;
    }
  }

  code = smAddTasksToStreamMap(pDeploy, pStream, claims, &skippedReaders);
  taskNum = atomic_load_32(&pStream->taskNum);
  if (created && !taskNum && skippedReaders && skippedReaders == taosArrayGetSize(pDeploy->readerTasks) &&
      !pDeploy->triggerTask && !taosArrayGetSize(pDeploy->runnerTasks) &&
      (!pStream->readerList || !TD_DLIST_NELES(pStream->readerList)) &&
      (!pStream->triggerList || !TD_DLIST_NELES(pStream->triggerList)) &&
      (!pStream->runnerList || !TD_DLIST_NELES(pStream->runnerList))) {
    // A retirement can win after this stream owner was created but before the guarded map claim.
    atomic_store_8(&pStream->destroyed, 1);
    TAOS_UNUSED(taosHashRemove(pGrp, &streamId, sizeof(streamId)));
  }
  taosWUnLockLatch(&pStream->lock);
  TAOS_CHECK_EXIT(code);

  stsInfo("stream deploy succeed, current taskNum:%d", taskNum);

_exit:

  smReleaseReaderInstalls(pDeploy, claims);
  taosHashRelease(pGrp, pStream);

  if (code) {
    stsError("%s failed at line %d, error:%s", __FUNCTION__, lino, tstrerror(code));
  }

  return code;
}

int32_t smDeployStreams(SStreamDeployActions* actions, int64_t readerDeployEpoch) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  int64_t streamId = 0;
  int32_t listNum = taosArrayGetSize(actions->streamList);
  
  for (int32_t i = 0; i < listNum; ++i) {
    SStmStreamDeploy* pDeploy = taosArrayGet(actions->streamList, i);
    streamId = pDeploy->streamId;

    pDeploy->readerDeployEpoch = readerDeployEpoch;
    if (pDeploy->triggerTask || taosArrayGetSize(pDeploy->readerTasks) || taosArrayGetSize(pDeploy->runnerTasks)) {
      (void)smDeployTasks(pDeploy);
    }
  }

  return code;

_exit:

  stsError("%s failed at line %d, error:%s", __FUNCTION__, lino, tstrerror(code));

  return code;
}

void smEnableVgDeploy(int32_t vgId) {
  stInfo("start to enable vgroup deploy, vgId:%d", vgId);

  SStreamVgReaderTasks* pVg = taosHashAcquire(gStreamMgmt.vgroupMap, &vgId, sizeof(vgId));
  if (NULL == pVg) {
    stDebug("vg %d still not in vgroupMap, ignore enable", vgId);
    return;
  }

  atomic_store_8(&pVg->inactive, 0);

  taosHashRelease(gStreamMgmt.vgroupMap, pVg);
}
