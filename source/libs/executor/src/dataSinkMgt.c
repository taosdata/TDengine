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

#include "dataSinkMgt.h"
#include "dataSinkInt.h"
#include "planner.h"
#include "tarray.h"
#include "tdatablock.h"

SDataSinkStat gDataSinkStat = {0};

typedef struct SDataSinkProducerState {
  /* Readers are the producers handing blocks to the sink; they may run concurrently, so one
   * slow encode does not hold up the others. Writers (register/end/fail/destroy) take the lock
   * for write and are preferred, so a finishing stream is not starved by a stream of puts. */
  TdThreadRwlock                 lock;
  DataSinkHandle                 sink;
  int32_t                        expectedCount;
  int32_t                        registeredCount;
  int32_t                        endedCount;
  int32_t                        activeCount;
  bool                           ended;
  bool                           failed;
  bool                           destroying;
  int32_t                        errCode;
  struct SDataSinkProducerHandle* pProducers;
  struct SDataSinkProducerState*  pNext;
} SDataSinkProducerState;

typedef struct SDataSinkRuntimeInfo {
  DataSinkHandle sink;
  EOutputShardMode mode;
  uint64_t version;
  SArray* pShards;
  struct SDataSinkRuntimeInfo* pNext;
} SDataSinkRuntimeInfo;

struct SDataSinkProducerHandle {
  SDataSinkProducerState*          pState;
  int32_t                          paraId;
  int32_t                          endCode;
  bool                             ended;
  bool                             failed;
  struct SDataSinkProducerHandle* pNext;
};

#ifdef __USE_WIN_THREAD
static TdThreadMutex gProducerLock;
static TdThreadOnce  gProducerLockOnce = PTHREAD_ONCE_INIT;

static void dsInitProducerLockOnce(void) { (void)taosThreadMutexInit(&gProducerLock, NULL); }
#else
static TdThreadMutex gProducerLock = PTHREAD_MUTEX_INITIALIZER;
#endif
static SDataSinkProducerState* gProducerStates = NULL;
static SDataSinkRuntimeInfo*   gSinkRuntime = NULL;

static bool    dsProducerExistsLocked(const SDataSinkProducerState* pState, int32_t paraId);
static void    dsDestroySinkHandle(SDataSinkHandle* pHandle);

static int32_t dsLockProducerRegistry(void) {
#ifdef __USE_WIN_THREAD
  int32_t code = taosThreadOnce(&gProducerLockOnce, dsInitProducerLockOnce);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
#endif
  return taosThreadMutexLock(&gProducerLock);
}

static SDataSinkRuntimeInfo* dsFindRuntime(DataSinkHandle sink) {
  SDataSinkRuntimeInfo* p = gSinkRuntime;
  while (p != NULL && p->sink != sink) p = p->pNext;
  return p;
}

static void dsRemoveRuntime(DataSinkHandle sink) {
  SDataSinkRuntimeInfo** pp = &gSinkRuntime;
  while (*pp != NULL && (*pp)->sink != sink) pp = &(*pp)->pNext;
  if (*pp != NULL) {
    SDataSinkRuntimeInfo* p = *pp;
    *pp = p->pNext;
    taosArrayDestroy(p->pShards);
    taosMemoryFree(p);
  }
}

static SDataSinkProducerState* dsFindProducerState(DataSinkHandle sink) {
  SDataSinkProducerState* pState = gProducerStates;
  while (NULL != pState && pState->sink != sink) {
    pState = pState->pNext;
  }
  return pState;
}

static bool dsProducerExistsLocked(const SDataSinkProducerState* pState, int32_t paraId) {
  for (const SDataSinkProducerHandle* pProducer = pState->pProducers; NULL != pProducer;
       pProducer = pProducer->pNext) {
    if (pProducer->paraId == paraId) {
      return true;
    }
  }
  return false;
}

static void dsDestroyProducerState(SDataSinkProducerState* pState) {
  if (NULL == pState) {
    return;
  }
  (void)taosThreadRwlockDestroy(&pState->lock);
  taosMemoryFree(pState);
}

static int32_t dsCreateProducerState(DataSinkHandle sink, int32_t expectedCount, SDataSinkProducerState** ppState) {
  SDataSinkProducerState* pState = taosMemoryCalloc(1, sizeof(*pState));
  if (NULL == pState) {
    qError("%s failed to allocate producer state, sink:%p, expected:%d, code:%s", __func__, sink, expectedCount,
           tstrerror(terrno));
    return terrno;
  }
  TdThreadRwlockAttr attr;
  (void)taosThreadRwlockAttrInit(&attr);
  (void)taosThreadRwlockAttrSetKindNP(&attr, PTHREAD_RWLOCK_PREFER_WRITER_NONRECURSIVE_NP);
  int32_t code = taosThreadRwlockInit(&pState->lock, &attr);
  (void)taosThreadRwlockAttrDestroy(&attr);
  if (TSDB_CODE_SUCCESS != code) {
    qError("%s failed to initialize producer state lock, sink:%p, expected:%d, code:%s", __func__, sink, expectedCount,
           tstrerror(code));
    taosMemoryFree(pState);
    return code;
  }
  pState->sink = sink;
  pState->expectedCount = expectedCount;
  pState->pNext = gProducerStates;
  gProducerStates = pState;
  *ppState = pState;
  return TSDB_CODE_SUCCESS;
}

static void dsRemoveProducerState(SDataSinkProducerState* pState) {
  SDataSinkProducerState** ppState = &gProducerStates;
  while (NULL != *ppState && *ppState != pState) {
    ppState = &(*ppState)->pNext;
  }
  if (NULL != *ppState) {
    *ppState = pState->pNext;
    dsDestroyProducerState(pState);
  }
}

static void dsDestroySinkHandle(SDataSinkHandle* pHandle) {
  if (NULL == pHandle) {
    return;
  }
  if (NULL != pHandle->fDestroy) {
    int32_t code = pHandle->fDestroy(pHandle);
    if (TSDB_CODE_SUCCESS != code) {
      qError("%s failed to destroy sink:%p, code:%s", __func__, pHandle, tstrerror(code));
    }
  }
  taosMemoryFree(pHandle);
}

bool dsSinkHasQueuedData(DataSinkHandle sink) {
  if (sink == NULL) {
    return false;
  }
  SDataSinkHandle* pSink = (SDataSinkHandle*)sink;
  if (pSink->fSinkHasQueuedData != NULL) {
    return pSink->fSinkHasQueuedData(pSink);
  }
  return true;
}

bool dsShardHasQueuedData(DataSinkHandle sink, int32_t outputShardId) {
  if (sink == NULL) {
    return false;
  }
  SDataSinkHandle* pSink = (SDataSinkHandle*)sink;
  if (pSink->fShardHasQueuedData != NULL) {
    return pSink->fShardHasQueuedData(pSink, outputShardId);
  }
  return true;
}

void dsDumpSinkState(DataSinkHandle sink) {
  if (sink == NULL) {
    return;
  }
  SDataSinkHandle* pSink = (SDataSinkHandle*)sink;
  if (pSink->fDumpState != NULL) {
    pSink->fDumpState(pSink);
  } else {
    qDebug("sink state dump unavailable, sink:%p has no dump hook", pSink);
  }

  if (dsLockProducerRegistry() != TSDB_CODE_SUCCESS) {
    return;
  }
  SDataSinkProducerState* pState = dsFindProducerState(sink);
  if (pState == NULL) {
    qDebug("sink producer state dump, sink:%p has no producer state", pSink);
    (void)taosThreadMutexUnlock(&gProducerLock);
    return;
  }
  if (taosThreadRwlockWrlock(&pState->lock) == TSDB_CODE_SUCCESS) {
    qDebug("sink producer state dump, sink:%p, expected:%d, registered:%d, ended:%d, active:%d, endedFlag:%d, "
          "failed:%d, destroying:%d, errCode:0x%x",
          pSink, pState->expectedCount, pState->registeredCount, pState->endedCount, pState->activeCount,
          (int32_t)pState->ended, (int32_t)pState->failed, (int32_t)pState->destroying, pState->errCode);
    int32_t index = 0;
    for (SDataSinkProducerHandle* p = pState->pProducers; p != NULL && index < 32; p = p->pNext, ++index) {
      qDebug("sink producer dump, sink:%p, paraId:%d, ended:%d, failed:%d, endCode:0x%x", pSink, p->paraId,
            (int32_t)p->ended, (int32_t)p->failed, p->endCode);
    }
    (void)taosThreadRwlockUnlock(&pState->lock);
  }
  (void)taosThreadMutexUnlock(&gProducerLock);
}

void dsSetProducerCapacity(DataSinkHandle sink, int32_t capacity) {
  if (sink == NULL || capacity <= 0) {
    return;
  }
  ((SDataSinkHandle*)sink)->producerCapacity = capacity;
}

int32_t dsPrepareProducers(DataSinkHandle sink, int32_t expectedProducerCount) {
  if (NULL == sink || expectedProducerCount <= 0) {
    qError("%s invalid parameter, sink:%p, expected:%d", __func__, sink, expectedProducerCount);
    return TSDB_CODE_INVALID_PARA;
  }

  /* A sink that indexes its outputs by producer learns the producer count here, before anyone
   * registers. It runs ahead of the registry lock because it publishes its shard catalogue, which
   * takes that same lock -- and it is safe to run first because nothing can be registered yet. */
  SDataSinkHandle* pSink = (SDataSinkHandle*)sink;
  if (NULL != pSink->fPrepareProducers) {
    int32_t code = pSink->fPrepareProducers(pSink, expectedProducerCount);
    if (TSDB_CODE_SUCCESS != code) {
      qError("%s sink rejected producer set, sink:%p, expected:%d, code:%s", __func__, sink, expectedProducerCount,
             tstrerror(code));
      return code;
    }
  }

  int32_t code = dsLockProducerRegistry();
  if (TSDB_CODE_SUCCESS != code) {
    qError("%s failed to lock producer registry, sink:%p, code:%s", __func__, sink, tstrerror(code));
    return code;
  }
  SDataSinkProducerState* pState = dsFindProducerState(sink);
  if (NULL != pState) {
    code = taosThreadRwlockWrlock(&pState->lock);
    if (TSDB_CODE_SUCCESS == code) {
      if (pState->registeredCount != 0 || pState->activeCount != 0 || pState->expectedCount != expectedProducerCount) {
        code = TSDB_CODE_QRY_INVALID_INPUT;
        qError("%s producer set already active, sink:%p, expected:%d, registered:%d, active:%d", __func__, sink,
               pState->expectedCount, pState->registeredCount, pState->activeCount);
      }
      int32_t unlockStateCode = taosThreadRwlockUnlock(&pState->lock);
      if (TSDB_CODE_SUCCESS == code && TSDB_CODE_SUCCESS != unlockStateCode) {
        qError("%s failed to unlock producer state, sink:%p, code:%s", __func__, sink, tstrerror(unlockStateCode));
        code = unlockStateCode;
      }
    }
  } else {
    code = dsCreateProducerState(sink, expectedProducerCount, &pState);
  }
  int32_t unlockCode = taosThreadMutexUnlock(&gProducerLock);
  if (TSDB_CODE_SUCCESS == code && TSDB_CODE_SUCCESS != unlockCode) {
    qError("%s failed to unlock producer registry, sink:%p, code:%s", __func__, sink, tstrerror(unlockCode));
    code = unlockCode;
  }
  return code;
}

static int32_t dsSelectWakeupParasImpl(DataSinkHandle sink, int32_t outputShardId, SArray* pParaIds) {
  if (sink == NULL || pParaIds == NULL) {
    qError("%s invalid parameter, sink:%p, paraIds:%p", __func__, sink, pParaIds);
    return TSDB_CODE_INVALID_PARA;
  }
  if (((SDataSinkHandle*)sink)->fSelectParasByShard != NULL) {
    return ((SDataSinkHandle*)sink)->fSelectParasByShard((SDataSinkHandle*)sink, outputShardId, pParaIds);
  }
  int32_t code = dsLockProducerRegistry();
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed to lock producer registry, code:%s", __func__, tstrerror(code));
    return code;
  }
  SDataSinkProducerState* state = dsFindProducerState(sink);
  if (state == NULL) {
    taosThreadMutexUnlock(&gProducerLock);
    return TSDB_CODE_QRY_TASK_CTX_NOT_EXIST;
  }
  code = taosThreadRwlockWrlock(&state->lock);
  if (code == TSDB_CODE_SUCCESS) {
    for (SDataSinkProducerHandle* p = state->pProducers; p != NULL; p = p->pNext) {
      if (!p->ended && !p->failed && taosArrayPush(pParaIds, &p->paraId) == NULL) {
        code = terrno;
        qError("%s failed to append paraId:%d, code:%s", __func__, p->paraId, tstrerror(code));
        break;
      }
    }
    int32_t unlockState = taosThreadRwlockUnlock(&state->lock);
    if (code == TSDB_CODE_SUCCESS && unlockState != TSDB_CODE_SUCCESS) code = unlockState;
  }
  int32_t unlockRegistry = taosThreadMutexUnlock(&gProducerLock);
  if (code == TSDB_CODE_SUCCESS && unlockRegistry != TSDB_CODE_SUCCESS) code = unlockRegistry;
  return code;
}

int32_t dsSelectWakeupParas(DataSinkHandle sink, SArray* pParaIds) {
  return dsSelectWakeupParasImpl(sink, -1, pParaIds);
}

int32_t dsSelectWakeupParasByOutputShard(DataSinkHandle sink, int32_t outputShardId, SArray* pParaIds) {
  if (outputShardId < 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  return dsSelectWakeupParasImpl(sink, outputShardId, pParaIds);
}

int32_t dsAddProducerRoutes(DataSinkHandle sink, int32_t paraId, int32_t sourceParaId) {
  if (NULL == sink || paraId < 0 || sourceParaId < 0 || paraId == sourceParaId) {
    qError("%s invalid parameter, sink:%p, paraId:%d, sourceParaId:%d", __func__, sink, paraId, sourceParaId);
    return TSDB_CODE_INVALID_PARA;
  }
  if (((SDataSinkHandle*)sink)->fAddProducerRoutes == NULL) {
    qError("%s sink does not support immutable output-shard routes, sink:%p", __func__, sink);
    return TSDB_CODE_QRY_INVALID_INPUT;
  }

  int32_t code = dsLockProducerRegistry();
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  SDataSinkProducerState* pState = dsFindProducerState(sink);
  if (NULL == pState) {
    code = TSDB_CODE_QRY_TASK_CTX_NOT_EXIST;
    goto _return_registry;
  }
  code = taosThreadRwlockWrlock(&pState->lock);
  if (TSDB_CODE_SUCCESS != code) {
    goto _return_registry;
  }
  if (pState->ended || pState->failed || dsProducerExistsLocked(pState, paraId) ||
      !dsProducerExistsLocked(pState, sourceParaId)) {
    code = TSDB_CODE_ACTION_IN_PROGRESS;
  } else {
    code = ((SDataSinkHandle*)sink)->fAddProducerRoutes((SDataSinkHandle*)sink, paraId, sourceParaId);
    if (TSDB_CODE_SUCCESS == code) {
      ++pState->expectedCount;
    }
  }
  {
    int32_t unlockCode = taosThreadRwlockUnlock(&pState->lock);
    if (TSDB_CODE_SUCCESS == code && TSDB_CODE_SUCCESS != unlockCode) {
      code = unlockCode;
    }
  }

_return_registry:
  {
    int32_t unlockCode = taosThreadMutexUnlock(&gProducerLock);
    if (TSDB_CODE_SUCCESS == code && TSDB_CODE_SUCCESS != unlockCode) {
      code = unlockCode;
    }
  }
  return code;
}

int32_t dsAddProducerRoutesToShard(DataSinkHandle sink, int32_t paraId, int32_t outputShardId) {
  if (NULL == sink || paraId < 0 || outputShardId < 0) {
    qError("%s invalid parameter, sink:%p, paraId:%d, shard:%d", __func__, sink, paraId, outputShardId);
    return TSDB_CODE_INVALID_PARA;
  }
  if (((SDataSinkHandle*)sink)->fAddProducerRoutesToShard == NULL) {
    qError("%s sink does not support explicit shard routes, sink:%p", __func__, sink);
    return TSDB_CODE_QRY_INVALID_INPUT;
  }

  int32_t code = dsLockProducerRegistry();
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  SDataSinkProducerState* pState = dsFindProducerState(sink);
  if (NULL == pState) {
    code = TSDB_CODE_QRY_TASK_CTX_NOT_EXIST;
    goto _return_registry;
  }
  code = taosThreadRwlockWrlock(&pState->lock);
  if (TSDB_CODE_SUCCESS != code) {
    goto _return_registry;
  }
  if (pState->ended || pState->failed || dsProducerExistsLocked(pState, paraId)) {
    code = TSDB_CODE_ACTION_IN_PROGRESS;
  } else {
    code = ((SDataSinkHandle*)sink)->fAddProducerRoutesToShard((SDataSinkHandle*)sink, paraId, outputShardId);
    if (TSDB_CODE_SUCCESS == code) {
      ++pState->expectedCount;
    }
  }
  {
    int32_t unlockCode = taosThreadRwlockUnlock(&pState->lock);
    if (TSDB_CODE_SUCCESS == code && TSDB_CODE_SUCCESS != unlockCode) {
      code = unlockCode;
    }
  }

_return_registry:
  {
    int32_t unlockCode = taosThreadMutexUnlock(&gProducerLock);
    if (TSDB_CODE_SUCCESS == code && TSDB_CODE_SUCCESS != unlockCode) {
      code = unlockCode;
    }
  }
  return code;
}

int32_t dsEndOutputShard(DataSinkHandle sink, int32_t outputShardId) {
  if (NULL == sink || outputShardId < 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  FEndOutputShard fp = ((SDataSinkHandle*)sink)->fEndOutputShard;
  if (NULL == fp) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  return fp((SDataSinkHandle*)sink, outputShardId);
}

int32_t dsResetOutputShard(DataSinkHandle sink, int32_t outputShardId) {
  if (NULL == sink || outputShardId < 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  FResetOutputShard fp = ((SDataSinkHandle*)sink)->fResetOutputShard;
  if (NULL == fp) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  return fp((SDataSinkHandle*)sink, outputShardId);
}

int32_t dsRemoveProducerRoutes(DataSinkHandle sink, int32_t paraId) {
  if (NULL == sink || paraId < 0 || ((SDataSinkHandle*)sink)->fRemoveProducerRoutes == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  int32_t code = dsLockProducerRegistry();
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }

  SDataSinkProducerState* pState = dsFindProducerState(sink);
  if (NULL == pState) {
    code = TSDB_CODE_QRY_TASK_CTX_NOT_EXIST;
    goto _return_registry;
  }
  code = taosThreadRwlockWrlock(&pState->lock);
  if (TSDB_CODE_SUCCESS != code) {
    goto _return_registry;
  }
  if (pState->ended || pState->failed) {
    code = TSDB_CODE_ACTION_IN_PROGRESS;
    goto _return_state;
  }

  SDataSinkProducerHandle** ppProducer = &pState->pProducers;
  while (NULL != *ppProducer && (*ppProducer)->paraId != paraId) {
    ppProducer = &(*ppProducer)->pNext;
  }
  SDataSinkProducerHandle* pProducer = *ppProducer;
  if (NULL != pProducer && (pProducer->ended || pProducer->failed)) {
    code = TSDB_CODE_ACTION_IN_PROGRESS;
    goto _return_state;
  }

  code = ((SDataSinkHandle*)sink)->fRemoveProducerRoutes((SDataSinkHandle*)sink, paraId);
  if (TSDB_CODE_SUCCESS == code) {
    --pState->expectedCount;
    if (NULL != pProducer) {
      *ppProducer = pProducer->pNext;
      --pState->registeredCount;
      --pState->activeCount;
    }
  }

_return_state:
  {
    int32_t unlockCode = taosThreadRwlockUnlock(&pState->lock);
    if (TSDB_CODE_SUCCESS == code && TSDB_CODE_SUCCESS != unlockCode) {
      code = unlockCode;
    }
  }
_return_registry:
  {
    int32_t unlockCode = taosThreadMutexUnlock(&gProducerLock);
    if (TSDB_CODE_SUCCESS == code && TSDB_CODE_SUCCESS != unlockCode) {
      code = unlockCode;
    }
  }
  if (TSDB_CODE_SUCCESS == code && NULL != pProducer) {
    taosMemoryFree(pProducer);
  }
  return code;
}

int32_t dsRegisterProducer(DataSinkHandle sink, int32_t paraId, DataSinkProducerHandle* ppProducer) {
  if (sink == NULL || ppProducer == NULL || paraId < 0) {
    qError("%s invalid parameter, sink:%p, output:%p, paraId:%d", __func__, sink, ppProducer, paraId);
    return TSDB_CODE_INVALID_PARA;
  }
  *ppProducer = NULL;
  SDataSinkProducerHandle* producer = taosMemoryCalloc(1, sizeof(*producer));
  if (producer == NULL) {
    qError("%s failed to allocate producer, code:%s", __func__, tstrerror(terrno));
    return terrno;
  }

  int32_t code = dsLockProducerRegistry();
  if (TSDB_CODE_SUCCESS != code) {
    qError("%s failed to lock producer registry, sink:%p, paraId:%d, code:%s", __func__, sink, paraId, tstrerror(code));
    taosMemoryFree(producer);
    return code;
  }
  SDataSinkProducerState* pState = dsFindProducerState(sink);
  bool                    stateLocked = false;
  if (NULL == pState) {
    code = dsCreateProducerState(sink, 1, &pState);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = taosThreadRwlockWrlock(&pState->lock);
    stateLocked = TSDB_CODE_SUCCESS == code;
  }
  if (TSDB_CODE_SUCCESS == code) {
    if (dsProducerExistsLocked(pState, paraId)) {
      code = TSDB_CODE_QRY_INVALID_INPUT;
      qError("%s duplicate producer, sink:%p, paraId:%d", __func__, sink, paraId);
    }
  }
  if (TSDB_CODE_SUCCESS == code && (pState->ended || pState->failed || pState->registeredCount >= pState->expectedCount)) {
    code = TSDB_CODE_QRY_INVALID_INPUT;
    qError("%s producer registration closed, sink:%p, paraId:%d, expected:%d, registered:%d, ended:%d, failed:%d",
           __func__, sink, paraId, pState->expectedCount, pState->registeredCount, (int)pState->ended,
           (int)pState->failed);
  }
  if (TSDB_CODE_SUCCESS == code) {
    producer->pState = pState;
    producer->paraId = paraId;
    producer->pNext = pState->pProducers;
    pState->pProducers = producer;
    ++pState->registeredCount;
    ++pState->activeCount;
  }
  if (stateLocked) {
    int32_t unlockStateCode = taosThreadRwlockUnlock(&pState->lock);
    if (TSDB_CODE_SUCCESS == code && TSDB_CODE_SUCCESS != unlockStateCode) {
      qError("%s failed to unlock producer state, sink:%p, paraId:%d, code:%s", __func__, sink, paraId,
             tstrerror(unlockStateCode));
      code = unlockStateCode;
    }
  }
  int32_t unlockCode = taosThreadMutexUnlock(&gProducerLock);
  if (TSDB_CODE_SUCCESS == code && TSDB_CODE_SUCCESS != unlockCode) {
    qError("%s failed to unlock producer registry, sink:%p, paraId:%d, code:%s", __func__, sink, paraId,
           tstrerror(unlockCode));
    code = unlockCode;
  }
  if (TSDB_CODE_SUCCESS != code) {
    taosMemoryFree(producer);
    return code;
  }
  *ppProducer = producer;
  return TSDB_CODE_SUCCESS;
}

int32_t dsPutDataBlockByProducer(DataSinkProducerHandle producer, const SInputData* pInput, bool* pContinue) {
  if (producer == NULL || producer->pState == NULL || pInput == NULL || pContinue == NULL) {
    qError("%s invalid parameter, producer:%p, input:%p, continue:%p", __func__, producer, pInput, pContinue);
    return TSDB_CODE_INVALID_PARA;
  }
  *pContinue = false;
  SDataSinkProducerState* pState = producer->pState;
  /* A put only reads the producer's state; the block is prepared and handed to the sink under
   * the read side so producers encode in parallel. */
  int32_t code = taosThreadRwlockRdlock(&pState->lock);
  if (TSDB_CODE_SUCCESS != code) {
    qError("%s failed to lock producer state, producer:%p, paraId:%d, code:%s", __func__, producer, producer->paraId,
           tstrerror(code));
    return code;
  }
  if (producer->ended || producer->failed || pState->ended || pState->failed || pState->destroying) {
    qError("%s producer is closed, paraId:%d, ended:%d, failed:%d, destroying:%d", __func__, producer->paraId,
           producer->ended, producer->failed, pState->destroying);
    code = TSDB_CODE_QRY_INVALID_INPUT;
  } else {
    SDataSinkHandle* sink = (SDataSinkHandle*)pState->sink;
    code = (sink->producerPutEnabled && sink->fPutByProducer != NULL)
               ? sink->fPutByProducer(sink, producer->paraId, pInput, pContinue)
               : dsPutDataBlock(pState->sink, pInput, pContinue);
  }
  int32_t unlockCode = taosThreadRwlockUnlock(&pState->lock);
  if (TSDB_CODE_SUCCESS == code && TSDB_CODE_SUCCESS != unlockCode) {
    qError("%s failed to unlock producer state, producer:%p, paraId:%d, code:%s", __func__, producer, producer->paraId,
           tstrerror(unlockCode));
    code = unlockCode;
  }
  return code;
}

int32_t dsSetFetchWindow(DataSinkHandle sink, int32_t window) {
  if (sink == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (((SDataSinkHandle*)sink)->fSetFetchWindow == NULL) {
    return TSDB_CODE_SUCCESS;
  }
  return ((SDataSinkHandle*)sink)->fSetFetchWindow((SDataSinkHandle*)sink, window);
}

int32_t dsEndPutByProducer(DataSinkProducerHandle producer, uint64_t useconds) {
  if (producer == NULL || producer->pState == NULL) {
    qError("%s invalid producer:%p", __func__, producer);
    return TSDB_CODE_INVALID_PARA;
  }
  SDataSinkProducerState* pState = producer->pState;
  int32_t code = taosThreadRwlockWrlock(&pState->lock);
  if (TSDB_CODE_SUCCESS != code) {
    qError("%s failed to lock producer state, producer:%p, paraId:%d, code:%s", __func__, producer, producer->paraId,
           tstrerror(code));
    return code;
  }
  if (producer->ended) {
    code = producer->endCode;
  } else if (producer->failed || pState->failed || pState->destroying) {
    code = producer->failed ? producer->endCode : pState->errCode;
    if (TSDB_CODE_SUCCESS == code) {
      code = TSDB_CODE_QRY_INVALID_INPUT;
    }
    qError("%s producer is unavailable, paraId:%d, producerFailed:%d, sinkFailed:%d, destroying:%d, code:%s",
           __func__, producer->paraId, producer->failed, pState->failed, pState->destroying, tstrerror(code));
  } else {
    producer->ended = true;
    if (((SDataSinkHandle*)pState->sink)->fEndProducer != NULL) {
      ((SDataSinkHandle*)pState->sink)->fEndProducer(((SDataSinkHandle*)pState->sink), producer->paraId, &code);
    }
    producer->endCode = code;
    if (code == TSDB_CODE_SUCCESS) {
      ++pState->endedCount;
      if (pState->endedCount == pState->expectedCount) {
        pState->ended = true;
        if (((SDataSinkHandle*)pState->sink)->fEndPut != NULL) {
          dsEndPut(pState->sink, useconds);
        }
      }
    } else {
      producer->failed = true;
      pState->failed = true;
      pState->errCode = code;
      qError("%s failed to end producer, reject remaining puts, paraId:%d, code:%s", __func__, producer->paraId,
             tstrerror(code));
    }
  }
  int32_t unlockCode = taosThreadRwlockUnlock(&pState->lock);
  if (TSDB_CODE_SUCCESS == code && TSDB_CODE_SUCCESS != unlockCode) {
    qError("%s failed to unlock producer state, producer:%p, paraId:%d, code:%s", __func__, producer, producer->paraId,
           tstrerror(unlockCode));
    code = unlockCode;
  }
  return code;
}

int32_t dsFailProducer(DataSinkProducerHandle producer, int32_t code) {
  if (producer == NULL || producer->pState == NULL || code == TSDB_CODE_SUCCESS) {
    qError("%s invalid parameter, producer:%p, code:%d", __func__, producer, code);
    return TSDB_CODE_INVALID_PARA;
  }
  SDataSinkProducerState* pState = producer->pState;
  int32_t lockCode = taosThreadRwlockWrlock(&pState->lock);
  if (TSDB_CODE_SUCCESS != lockCode) {
    qError("%s failed to lock producer state, producer:%p, paraId:%d, code:%s", __func__, producer, producer->paraId,
           tstrerror(lockCode));
    return lockCode;
  }
  if (producer->ended) {
    qError("%s rejected late producer failure, paraId:%d, endCode:%s", __func__, producer->paraId,
           tstrerror(producer->endCode));
    int32_t unlockCode = taosThreadRwlockUnlock(&pState->lock);
    return TSDB_CODE_SUCCESS == unlockCode ? TSDB_CODE_ACTION_IN_PROGRESS : unlockCode;
  }
  producer->failed = true;
  producer->endCode = code;
  if (!pState->failed) {
    pState->failed = true;
    pState->errCode = code;
  }
  int32_t unlockCode = taosThreadRwlockUnlock(&pState->lock);
  if (TSDB_CODE_SUCCESS != unlockCode) {
    qError("%s failed to unlock producer state, producer:%p, paraId:%d, code:%s", __func__, producer, producer->paraId,
           tstrerror(unlockCode));
    return unlockCode;
  }
  return code;
}

void dsReleaseProducer(DataSinkProducerHandle producer) {
  if (NULL == producer || NULL == producer->pState) {
    return;
  }
  SDataSinkProducerState* pState = producer->pState;
  int32_t code = dsLockProducerRegistry();
  if (TSDB_CODE_SUCCESS != code) {
    qError("%s failed to lock producer registry, producer:%p, paraId:%d, code:%s", __func__, producer, producer->paraId,
           tstrerror(code));
    return;
  }
  code = taosThreadRwlockWrlock(&pState->lock);
  if (TSDB_CODE_SUCCESS != code) {
    qError("%s failed to lock producer state, producer:%p, paraId:%d, code:%s", __func__, producer, producer->paraId,
           tstrerror(code));
    int32_t unlockRegistryCode = taosThreadMutexUnlock(&gProducerLock);
    if (TSDB_CODE_SUCCESS != unlockRegistryCode) {
      qError("%s failed to unlock producer registry, producer:%p, paraId:%d, code:%s", __func__, producer,
             producer->paraId, tstrerror(unlockRegistryCode));
    }
    return;
  }
  if (!producer->ended && !producer->failed) {
    if (!pState->failed) {
      pState->failed = true;
      pState->errCode = TSDB_CODE_QRY_INVALID_INPUT;
    }
    qError("%s released active producer, sink:%p, paraId:%d", __func__, pState->sink, producer->paraId);
  }
  SDataSinkProducerHandle** ppProducer = &pState->pProducers;
  while (NULL != *ppProducer && *ppProducer != producer) {
    ppProducer = &(*ppProducer)->pNext;
  }
  if (NULL != *ppProducer) {
    *ppProducer = producer->pNext;
    --pState->activeCount;
  }
  bool destroyState = pState->activeCount == 0;
  bool destroySink = destroyState && pState->destroying;
  SDataSinkHandle* pSink = destroySink ? (SDataSinkHandle*)pState->sink : NULL;
  int32_t unlockStateCode = taosThreadRwlockUnlock(&pState->lock);
  if (TSDB_CODE_SUCCESS != unlockStateCode) {
    qError("%s failed to unlock producer state, producer:%p, paraId:%d, code:%s", __func__, producer, producer->paraId,
           tstrerror(unlockStateCode));
    destroyState = false;
    destroySink = false;
  }
  if (destroyState) {
    dsRemoveProducerState(pState);
  }
  int32_t unlockRegistryCode = taosThreadMutexUnlock(&gProducerLock);
  if (TSDB_CODE_SUCCESS != unlockRegistryCode) {
    qError("%s failed to unlock producer registry, producer:%p, paraId:%d, code:%s", __func__, producer,
           producer->paraId, tstrerror(unlockRegistryCode));
  }
  taosMemoryFree(producer);
  if (destroySink) {
    dsDestroySinkHandle(pSink);
  }
}

int32_t dsDataSinkMgtInit(SDataSinkMgtCfg* cfg, SStorageAPI* pAPI, void** ppSinkManager) {
  SDataSinkManager* pSinkManager = taosMemoryMalloc(sizeof(SDataSinkManager));
  if (NULL == pSinkManager) {
    return terrno;
  }

  pSinkManager->cfg = *cfg;
  pSinkManager->pAPI = pAPI;

  *ppSinkManager = pSinkManager;
  return TSDB_CODE_SUCCESS;  // to avoid compiler error
}

int32_t dsDataSinkGetCacheSize(SDataSinkStat* pStat) {
  pStat->cachedSize = atomic_load_64(&gDataSinkStat.cachedSize);

  return TSDB_CODE_SUCCESS;
}

int32_t dsCreateDataSinker(void* pSinkManager, SDataSinkNode** ppDataSink, DataSinkHandle* pHandle, void* pParam, const char* id, bool processOneBlock) {
  SDataSinkManager* pManager = pSinkManager;
  switch ((int)nodeType(*ppDataSink)) {
    case QUERY_NODE_PHYSICAL_PLAN_DISPATCH:
      return createDataDispatcher(pManager, ppDataSink, pHandle, processOneBlock);
    case QUERY_NODE_PHYSICAL_PLAN_DELETE: {
      return createDataDeleter(pManager, ppDataSink, pHandle, pParam);
    }
    case QUERY_NODE_PHYSICAL_PLAN_QUERY_INSERT: {
      return createDataInserter(pManager, ppDataSink, pHandle, pParam);
    }
    case QUERY_NODE_PHYSICAL_PLAN_SHARDER: {
      return createDataSharder(pManager, ppDataSink, pHandle);
    }
    default:
      break;
  }

  taosMemoryFree(pSinkManager);
  qError("invalid input node type:%d, %s", nodeType(*ppDataSink), id);
  
  return TSDB_CODE_QRY_INVALID_INPUT;
}

int32_t dsGetOutputShard(DataSinkHandle sink, int32_t outputShardId, SOutputData* pOutput) {
  if (sink == NULL || pOutput == NULL || outputShardId < 0) {
    qError("%s invalid parameter, sink:%p, shard:%d, output:%p", __func__, sink, outputShardId, pOutput);
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t code = dsLockProducerRegistry();
  if (code != TSDB_CODE_SUCCESS) return code;
  SDataSinkRuntimeInfo* info = dsFindRuntime(sink);
  bool valid = (info == NULL && outputShardId == 0);
  if (info != NULL) {
    for (int32_t i = 0; i < (int32_t)taosArrayGetSize(info->pShards); ++i) {
      SDataSinkOutputShardDesc* shard = taosArrayGet(info->pShards, i);
      if (shard != NULL && shard->outputShardId == outputShardId) {
        valid = true;
        break;
      }
    }
  }
  taosThreadMutexUnlock(&gProducerLock);
  if (!valid) {
    qError("%s unknown output shard, sink:%p, shard:%d", __func__, sink, outputShardId);
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  if (((SDataSinkHandle*)sink)->fGetDataByShard != NULL) {
    return ((SDataSinkHandle*)sink)->fGetDataByShard((SDataSinkHandle*)sink, outputShardId, pOutput);
  }
  return dsGetDataBlock(sink, pOutput);
}


int32_t dsGetOutputShardForConsumer(DataSinkHandle sink, int32_t outputShardId, uint64_t exchangeId,
                                    SOutputData* pOutput) {
  if (sink == NULL || pOutput == NULL || outputShardId < 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (((SDataSinkHandle*)sink)->fGetDataByShardConsumer != NULL) {
    return ((SDataSinkHandle*)sink)->fGetDataByShardConsumer((SDataSinkHandle*)sink, outputShardId, exchangeId,
                                                             pOutput);
  }
  return dsGetOutputShard(sink, outputShardId, pOutput);
}

int32_t dsGetOutputShardLength(DataSinkHandle sink, int32_t outputShardId, int64_t* pLen, int64_t* pRawLen,
                               bool* pQueryEnd) {
  if (sink == NULL || pLen == NULL || outputShardId < 0) return TSDB_CODE_INVALID_PARA;
  if (((SDataSinkHandle*)sink)->fGetDataLengthByShard != NULL) {
    ((SDataSinkHandle*)sink)->fGetDataLengthByShard((SDataSinkHandle*)sink, outputShardId, pLen, pRawLen, pQueryEnd);
    return TSDB_CODE_SUCCESS;
  }
  if (outputShardId != 0) return TSDB_CODE_QRY_INVALID_INPUT;
  dsGetDataLength(sink, pLen, pRawLen, pQueryEnd);
  return TSDB_CODE_SUCCESS;
}

int32_t dsGetOutputShardLengthForConsumer(DataSinkHandle sink, int32_t outputShardId, uint64_t exchangeId,
                                          int64_t* pLen, int64_t* pRawLen, bool* pQueryEnd) {
  if (sink == NULL || pLen == NULL || outputShardId < 0) return TSDB_CODE_INVALID_PARA;
  if (((SDataSinkHandle*)sink)->fGetDataLengthByShardConsumer != NULL) {
    ((SDataSinkHandle*)sink)->fGetDataLengthByShardConsumer((SDataSinkHandle*)sink, outputShardId, exchangeId, pLen,
                                                            pRawLen, pQueryEnd);
    return TSDB_CODE_SUCCESS;
  }
  return dsGetOutputShardLength(sink, outputShardId, pLen, pRawLen, pQueryEnd);
}

int32_t dsConfigureOutputShards(DataSinkHandle sink, EOutputShardMode mode, int32_t shardCount,
                                uint64_t version) {
  if (sink == NULL || mode == OUTPUT_SHARD_NONE || shardCount <= 0 || version == 0) {
    qError("%s invalid parameter, sink:%p, mode:%d, count:%d, version:%" PRIu64, __func__, sink, mode, shardCount,
           version);
    return TSDB_CODE_INVALID_PARA;
  }
  SArray* shards = taosArrayInit(shardCount, sizeof(SDataSinkOutputShardDesc));
  if (shards == NULL) return terrno;
  for (int32_t i = 0; i < shardCount; ++i) {
    SDataSinkOutputShardDesc desc = {.outputShardId = i, .outputShardVersion = version};
    if (taosArrayPush(shards, &desc) == NULL) {
      int32_t code = terrno;
      taosArrayDestroy(shards);
      qError("%s failed to append shard:%d, code:%s", __func__, i, tstrerror(code));
      return code;
    }
  }
  int32_t code = dsLockProducerRegistry();
  if (code != TSDB_CODE_SUCCESS) {
    taosArrayDestroy(shards);
    return code;
  }
  SDataSinkRuntimeInfo* info = dsFindRuntime(sink);
  if (info == NULL) {
    info = taosMemoryCalloc(1, sizeof(*info));
    if (info == NULL) {
      code = terrno;
    } else {
      info->sink = sink;
      info->pNext = gSinkRuntime;
      gSinkRuntime = info;
    }
  }
  if (code == TSDB_CODE_SUCCESS && NULL != info) {
    bool sameTopology = info->mode == mode && info->pShards != NULL &&
                        taosArrayGetSize(info->pShards) == shardCount;
    if (version < info->version || (version == info->version && !sameTopology)) {
      qError("%s rejected non-monotonic shard version, sink:%p, current:%" PRIu64 ", requested:%" PRIu64,
             __func__, sink, info->version, version);
      code = TSDB_CODE_QRY_INVALID_INPUT;
    } else if (version == info->version && sameTopology) {
      taosArrayDestroy(shards);
      shards = NULL;
    } else {
      SDataSinkProducerState* pState = dsFindProducerState(sink);
      if (NULL != pState) {
        int32_t lockCode = taosThreadRwlockWrlock(&pState->lock);
        if (TSDB_CODE_SUCCESS != lockCode) {
          code = lockCode;
        } else {
          bool active = pState->registeredCount > 0 || pState->activeCount > 0 || pState->endedCount > 0;
          (void)taosThreadRwlockUnlock(&pState->lock);
          if (active) {
            qError("%s output shard version is fenced by active producers, sink:%p, current:%" PRIu64
                   ", requested:%" PRIu64, __func__, sink, info->version, version);
            code = TSDB_CODE_ACTION_IN_PROGRESS;
          }
        }
      }
    }
  }
  if (code == TSDB_CODE_SUCCESS && NULL != shards) {
    taosArrayDestroy(info->pShards);
    info->pShards = shards;
    info->mode = mode;
    info->version = version;
    shards = NULL;
  }
  taosThreadMutexUnlock(&gProducerLock);
  taosArrayDestroy(shards);
  return code;
}

int32_t dsGetOutputShardList(DataSinkHandle sink, SArray** ppShards, uint64_t* pVersion) {
  if (sink == NULL || ppShards == NULL || pVersion == NULL) {
    qError("%s invalid parameter, sink:%p, shards:%p, version:%p", __func__, sink, ppShards, pVersion);
    return TSDB_CODE_INVALID_PARA;
  }
  *ppShards = NULL;
  *pVersion = 0;
  int32_t code = dsLockProducerRegistry();
  if (code != TSDB_CODE_SUCCESS) return code;
  SDataSinkRuntimeInfo* info = dsFindRuntime(sink);
  if (info != NULL) {
    if (info->pShards == NULL || info->version == 0) {
      code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    } else {
      *ppShards = taosArrayDup(info->pShards, NULL);
      if (*ppShards == NULL) code = terrno;
      else *pVersion = info->version;
    }
  }
  int32_t unlockCode = taosThreadMutexUnlock(&gProducerLock);
  if (code == TSDB_CODE_SUCCESS && unlockCode != TSDB_CODE_SUCCESS) code = unlockCode;
  return code;
}

int32_t dsPutDataBlock(DataSinkHandle handle, const SInputData* pInput, bool* pContinue) {
  SDataSinkHandle* pHandleImpl = (SDataSinkHandle*)handle;
  return pHandleImpl->fPut(pHandleImpl, pInput, pContinue);
}

void dsEndPut(DataSinkHandle handle, uint64_t useconds) {
  SDataSinkHandle* pHandleImpl = (SDataSinkHandle*)handle;
  return pHandleImpl->fEndPut(pHandleImpl, useconds);
}

void dsReset(DataSinkHandle handle) {
  SDataSinkHandle* pHandleImpl = (SDataSinkHandle*)handle;
  if (pHandleImpl->fReset) {
    return pHandleImpl->fReset(pHandleImpl);
  }
}

void dsGetDataLength(DataSinkHandle handle, int64_t* pLen, int64_t* pRawLen, bool* pQueryEnd) {
  SDataSinkHandle* pHandleImpl = (SDataSinkHandle*)handle;
  pHandleImpl->fGetLen(pHandleImpl, pLen, pRawLen, pQueryEnd);
}

int32_t dsGetDataBlock(DataSinkHandle handle, SOutputData* pOutput) {
  SDataSinkHandle* pHandleImpl = (SDataSinkHandle*)handle;
  return pHandleImpl->fGetData(pHandleImpl, pOutput);
}

void dsReleaseOutputData(DataSinkHandle handle, const void* pPayload) {
  if (NULL == handle || NULL == pPayload) {
    return;
  }
  SDataSinkHandle* pHandleImpl = (SDataSinkHandle*)handle;
  if (pHandleImpl->fReleaseOutputData != NULL) {
    pHandleImpl->fReleaseOutputData(pHandleImpl, pPayload);
  }
}

int32_t dsGetCacheSize(DataSinkHandle handle, uint64_t* pSize) {
  SDataSinkHandle* pHandleImpl = (SDataSinkHandle*)handle;
  return pHandleImpl->fGetCacheSize(pHandleImpl, pSize);
}

void dsScheduleProcess(void* ahandle, void* pItem) {
  // todo
}

void dsDestroyDataSinker(DataSinkHandle handle) {
  if (NULL == handle) {
    return;
  }
  SDataSinkHandle* pHandleImpl = (SDataSinkHandle*)handle;
  int32_t lockCode = dsLockProducerRegistry();
  if (lockCode != TSDB_CODE_SUCCESS) {
    qError("%s failed to lock runtime registry, sink:%p, code:%s", __func__, handle, tstrerror(lockCode));
    return;
  }
  dsRemoveRuntime(handle);

  bool destroyNow = true;
  SDataSinkProducerState* pState = dsFindProducerState(handle);
  if (NULL != pState) {
    int32_t stateCode = taosThreadRwlockWrlock(&pState->lock);
    if (TSDB_CODE_SUCCESS != stateCode) {
      qError("%s failed to lock producer state, sink:%p, code:%s", __func__, handle, tstrerror(stateCode));
      taosThreadMutexUnlock(&gProducerLock);
      return;
    }
    pState->destroying = true;
    if (!pState->failed) {
      pState->failed = true;
      pState->errCode = TSDB_CODE_TSC_QUERY_CANCELLED;
    }
    destroyNow = pState->activeCount == 0;
    stateCode = taosThreadRwlockUnlock(&pState->lock);
    if (TSDB_CODE_SUCCESS != stateCode) {
      qError("%s failed to unlock producer state, sink:%p, code:%s", __func__, handle, tstrerror(stateCode));
      destroyNow = false;
    }
    if (destroyNow) {
      dsRemoveProducerState(pState);
    }
  }
  int32_t unlockCode = taosThreadMutexUnlock(&gProducerLock);
  if (TSDB_CODE_SUCCESS != unlockCode) {
    qError("%s failed to unlock producer registry, sink:%p, code:%s", __func__, handle, tstrerror(unlockCode));
    return;
  }
  if (destroyNow) {
    dsDestroySinkHandle(pHandleImpl);
  }
}

int32_t dsGetSinkFlags(DataSinkHandle handle, uint64_t* pFlags) {
  SDataSinkHandle* pHandleImpl = (SDataSinkHandle*)handle;
  return pHandleImpl->fGetFlags(pHandleImpl, pFlags);
}
