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
#include "tmisce.h"
#include "tref.h"
#include "stream.h"
#include "ttimer.h"
#include "dataSink.h"

SStreamMgmtInfo gStreamMgmt = {0};

void streamGetMnodeEpset(SEpSet *pEpSet) {
  if (pEpSet == NULL) return;
  if (gStreamMgmt.getMnode != NULL) {
    (*gStreamMgmt.getMnode)(gStreamMgmt.dnode, pEpSet);
  } else {
    memset(pEpSet, 0, sizeof(*pEpSet));
  }
}

bool streamMgmtInited(void) {
  bool inited = gStreamMgmt.vgLeaders != NULL && gStreamMgmt.taskMap != NULL && gStreamMgmt.vgroupMap != NULL;
  stTrace("stream mgmt inited:%d", inited);
  return inited;
}

void streamSetSnodeEnabled(SMsgCb* msgCb) {
  gStreamMgmt.msgCb = *msgCb;
  streamHbResetReaderRole(&gStreamMgmt.hb, true);
  stInfo("snode %d enabled", (*gStreamMgmt.getDnode)(gStreamMgmt.dnode));
}

void streamSetSnodeDisabled(bool cleanup) {
  stInfo("snode disabled");
  streamHbResetReaderRole(&gStreamMgmt.hb, false);
  smUndeploySnodeTasks(cleanup);
}

void streamMgmtCleanup() {
  streamHbResetReaderRole(&gStreamMgmt.hb, false);
  taosArrayDestroy(gStreamMgmt.vgLeaders);
  gStreamMgmt.vgLeaders = NULL;
  taosHashCleanup(gStreamMgmt.reloadReceipts);
  gStreamMgmt.reloadReceipts = NULL;
  taosHashCleanup(gStreamMgmt.taskMap);
  gStreamMgmt.taskMap = NULL;
  taosHashCleanup(gStreamMgmt.vgroupMap);
  gStreamMgmt.vgroupMap = NULL;
  for (int32_t i = 0; i < STREAM_MAX_GROUP_NUM; ++i) {
    taosHashCleanup(gStreamMgmt.stmGrp[i]);
    gStreamMgmt.stmGrp[i] = NULL;
  }
}

void streamCleanup(void) {
  stInfo("stream cleanup start");

  // Phase 1: stop the hb timer up-front and wait until every callback that was
  // already in flight has finished, so no stream callback can dereference
  // module state after this point.  This MUST happen before any per-module
  // free runs, otherwise we race into a heap-use-after-free (see
  // streamUtil.c:stmHbAddStreamStatus).
  atomic_store_8(&gStreamMgmt.tmrStopped, 1);
  streamTmrStop(gStreamMgmt.hb.hbTmr);
  streamTmrWaitAllCallbacks();

  // Phase 2: now that no in-flight stream timer callback can be running
  // (Phase 1 set tmrStopped=1 and streamTmrWaitAllCallbacks drained every
  // callback, including the trigger one), per-module cleanups only need
  // to do passive teardown.  Note that stTriggerTaskEnvCleanup() itself
  // does NOT synchronously wait for the trigger callback -- it just calls
  // streamTmrStop, which only cancels callbacks still in the timer wheel.
  // Safety here relies entirely on Phase 1; do not skip Phase 1 thinking
  // any per-module cleanup will rescue you.
  stTriggerTaskEnvCleanup();
  streamTimerCleanUp();
  smUndeployAllTasks();
  streamNoticeQueueCleanup();
  destroyDataSinkMgr();
  streamNotifyWorkerPoolDestroy(&gStreamMgmt.notifyWorkerPool);
  streamMgmtCleanup();
  destroyInserterGrpInfo();
  stInfo("stream cleanup end");
}

int32_t streamInit(void* pDnode, getDnodeId_f getDnode, getMnodeEpset_f getMnode, getSynEpset_f getSynEpset) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  // Always initialize the runtime, even when disableStream is set: STOP/DROP STREAM must keep
  // working for streams created before the config was turned on, which needs the mgmt state, data
  // sink and notify workers. Only streamHbInit() is skipped under disableStream, so no new
  // deployment is triggered. Trade-off: disableStream blocks (re)deployment only and no longer
  // reduces the stream subsystem's resident resources (notify worker threads / param pool).
  stInfo("stream init start, disableStream:%d", tsDisableStream);

  gStreamMgmt.dnode = pDnode;
  gStreamMgmt.getMnode = getMnode;
  gStreamMgmt.getDnode = getDnode;
  gStreamMgmt.getSynEpset = getSynEpset;

  // Reset cleanup gating in case dnode is being re-initialized after a
  // previous streamCleanup() within the same process.
  atomic_store_8(&gStreamMgmt.tmrStopped, 0);
  atomic_store_32(&gStreamMgmt.tmrInflight, 0);

  gStreamMgmt.vgLeaders = taosArrayInit(20, sizeof(int32_t));
  TSDB_CHECK_NULL(gStreamMgmt.vgLeaders, code, lino, _exit, terrno);

  gStreamMgmt.reloadReceipts =
      taosHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), true, HASH_ENTRY_LOCK);
  TSDB_CHECK_NULL(gStreamMgmt.reloadReceipts, code, lino, _exit, terrno);
  gStreamMgmt.taskMap = taosHashInit(100, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_ENTRY_LOCK);
  TSDB_CHECK_NULL(gStreamMgmt.taskMap, code, lino, _exit, terrno);

  gStreamMgmt.vgroupMap = taosHashInit(20, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), false, HASH_ENTRY_LOCK);
  TSDB_CHECK_NULL(gStreamMgmt.vgroupMap, code, lino, _exit, terrno);

//  gStreamMgmt.snodeTasks = taosArrayInit(20, POINTER_BYTES);
//  TSDB_CHECK_NULL(gStreamMgmt.snodeTasks, code, lino, _exit, terrno);
  
  TAOS_CHECK_EXIT(streamTimerInit(&gStreamMgmt.timer));

  TAOS_CHECK_EXIT(streamHbInit(&gStreamMgmt.hb));

  TAOS_CHECK_EXIT(stTriggerTaskEnvInit());

  TAOS_CHECK_EXIT(initInserterGrpInfo());

  TAOS_CHECK_EXIT(initStreamDataSink());

  TAOS_CHECK_EXIT(streamNotifyWorkerPoolInit(&gStreamMgmt.notifyWorkerPool, tsStreamNotifyWorkerNum));
  TAOS_CHECK_EXIT(streamNoticeQueueInit());

_exit:

  if (code) {
    terrno = code;
    stError("%s failed at line %d, error:%s", __func__, lino, tstrerror(code));
  }

  return code;
}

int32_t streamVgIdSort(void const *lp, void const *rp) {
  int32_t* pVg1 = (int32_t*)lp;
  int32_t* pVg2 = (int32_t*)rp;

  if (*pVg1 < *pVg2) {
    return -1;
  } else if (*pVg1 > *pVg2) {
    return 1;
  }

  return 0;
}


void streamRemoveVnodeLeader(int32_t vgId) {
  taosWLockLatch(&gStreamMgmt.vgLeadersLock);
  int32_t idx = taosArraySearchIdx(gStreamMgmt.vgLeaders, &vgId, streamVgIdSort, TD_EQ);
  if (idx >= 0) {
    taosArrayRemove(gStreamMgmt.vgLeaders, idx);
  }
  taosWUnLockLatch(&gStreamMgmt.vgLeadersLock);
  
  if (idx >= 0) {
    stInfo("remove vgroup %d from vgroupLeaders succeed", vgId);
  } else {
    stWarn("remove vgroup %d from vgroupLeaders failed since it does not exist", vgId);
  }

  smUndeployVgTasks(vgId, false);
}

void streamAddVnodeLeader(int32_t vgId) {
  int32_t code = TSDB_CODE_SUCCESS;
  taosWLockLatch(&gStreamMgmt.vgLeadersLock);
  void* p = taosArrayPush(gStreamMgmt.vgLeaders, &vgId);
  if (p) {
    taosArraySort(gStreamMgmt.vgLeaders, streamVgIdSort);
  } else {
    code = terrno;
  }
  taosWUnLockLatch(&gStreamMgmt.vgLeadersLock);

  smEnableVgDeploy(vgId);
  
  if (p) {
    stInfo("add vgroup %d to vgroupLeaders succeed", vgId);
  } else {
    stError("add vgroup %d to vgroupLeaders failed, error:%s", vgId, tstrerror(code));
  }
}

int32_t streamAcquireTaskForReload(int64_t streamId, int64_t taskId, SStreamTask** ppTask, void** ppAddr) {
  int64_t key[2] = {streamId, taskId};

  SStreamTask** task = taosHashAcquire(gStreamMgmt.taskMap, key, sizeof(key));
  if (NULL == task) {
    stsWarn("task %" PRIx64 " does not exist in taskMap", taskId);
    return TSDB_CODE_STREAM_TASK_NOT_EXIST;
  }

  SStreamTask* pTask = *task;
  if (taosRTryLockLatch(&pTask->entryLock)) {
    ST_TASK_DLOG("task entry lock failed since task dropping, entryLock:%x", pTask->entryLock);
    taosHashRelease(gStreamMgmt.taskMap, task);
    return TSDB_CODE_STREAM_TASK_NOT_EXIST;
  }

  *ppTask = pTask;
  *ppAddr = (void*)task;

  return TSDB_CODE_SUCCESS;
}

int32_t streamAcquireTask(int64_t streamId, int64_t taskId, SStreamTask** ppTask, void** ppAddr) {
  SStreamTask* task = NULL;
  void*        addr = NULL;
  TAOS_CHECK_RETURN(streamAcquireTaskForReload(streamId, taskId, &task, &addr));
  if (task->type == STREAM_TRIGGER_TASK) {
    SStreamTriggerTask* trigger = (SStreamTriggerTask*)task;
    taosRLockLatch(&trigger->reloadAdmission);
    bool frozen = trigger->reloadHandoffOperation != 0;
    taosRUnLockLatch(&trigger->reloadAdmission);
    if (frozen) {
      streamReleaseTask(addr);
      return TSDB_CODE_STREAM_TASK_NOT_EXIST;
    }
  }
  *ppTask = task;
  *ppAddr = addr;
  return 0;
}

bool streamTaskExists(int64_t streamId, int64_t taskId) {
  if (gStreamMgmt.taskMap == NULL) return false;

  int64_t      key[2] = {streamId, taskId};
  SStreamTask** task = taosHashAcquire(gStreamMgmt.taskMap, key, sizeof(key));
  if (task == NULL) return false;

  taosHashRelease(gStreamMgmt.taskMap, task);
  return true;
}

void streamReleaseTask(void* taskAddr) {
  if (NULL == taskAddr) {
    return;
  }
  
  SStreamTask* pTask = *(SStreamTask**)taskAddr;
  SRWLatch lock = taosRUnLockLatch_r(&pTask->entryLock);
  if (taosIsOnlyWLocked(&lock)) {
    switch (pTask->type) {
      case STREAM_READER_TASK:
        stReaderTaskUndeploy((SStreamReaderTask**)taskAddr, true);
        break;
      case STREAM_TRIGGER_TASK:
        stTriggerTaskUndeploy((SStreamTriggerTask**)taskAddr, true);
        break;
      case STREAM_RUNNER_TASK:
        stRunnerTaskUndeploy((SStreamRunnerTask**)taskAddr, true);
        break;
      default:
        break;
    }
  }
  
  taosHashRelease(gStreamMgmt.taskMap, taskAddr);
}

int32_t streamAcquireTriggerTask(int64_t streamId, SStreamTask** ppTask, void** ppAddr) {
  int32_t gid = STREAM_GID(streamId);
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  SHashObj* pGrp = atomic_load_ptr(&gStreamMgmt.stmGrp[gid]);

  SStreamInfo* pStream = taosHashAcquire(pGrp, &streamId, sizeof(streamId));
  if (NULL == pStream) {
    stsWarn("stream %" PRIx64 " does not exist when acquiring trigger task", streamId);
    return TSDB_CODE_MND_STREAM_NOT_EXIST;
  }

  TAOS_CHECK_EXIT(streamAcquireTask(streamId, atomic_load_64(&pStream->triggerTaskId), ppTask, ppAddr));

_exit:

  taosHashRelease(pGrp, pStream);

  if (code) {
    stsWarn("%s failed at line %d, error:%s", __FUNCTION__, lino, tstrerror(code));
  }

  return code;
}


void streamHandleTaskError(int64_t streamId, int64_t taskId, int32_t errCode) {
  int64_t key[2] = {streamId, taskId};

  SStreamTask** task = taosHashGet(gStreamMgmt.taskMap, key, sizeof(key));
  if (NULL == task) {
    stError("stream %" PRIx64 " task %" PRIx64 " does not exist in taskMap", streamId, taskId);
    return;
  }

  atomic_store_32(&(*task)->errorCode, errCode);
  atomic_store_32((int32_t*)&(*task)->status, STREAM_STATUS_FAILED);
}
