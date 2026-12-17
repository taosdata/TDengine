/*
 * Copyright (c) 2025 TAOS Data, Inc. <jhtao@taosdata.com>
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 */

#include <inttypes.h>
#include <stdlib.h>
#include <string.h>

#include "osAtomic.h"
#include "osMemPool.h"
#include "osMemory.h"
#include "osThread.h"
#include "osTime.h"
#include "thash.h"
#include "streamSharedPlan.h"

/*
 * Dnode-level registry of immutable stream plan bundles.
 *
 * Every Reader of a stream on this dnode (across all vnodes) acquires the same
 * bundle. The bundle is built lazily from a deploy message and kept alive only
 * while at least one Reader holds it: when the last Reader releases, the entry
 * is removed from the registry and the parsed plans are freed. A later deploy
 * pulls the task plans from the mnode again and rebuilds the bundle on demand.
 */

static bool         gSharedPlanEnabled = true;
static TdThreadOnce gSharedPlanEnabledOnce = PTHREAD_ONCE_INIT;

static void stSharedPlanEnabledInit(void) {
  const char* v = getenv("TD_STREAM_SHARED_PLAN");
  gSharedPlanEnabled = (v == NULL || strcmp(v, "0") != 0);
}

bool stSharedPlanEnabled(void) {
  /* getenv/tzset are not thread-safe; run this exactly once, like the other
   * lazy stream initialisers in this module. */
  (void)taosThreadOnce(&gSharedPlanEnabledOnce, stSharedPlanEnabledInit);
  return gSharedPlanEnabled;
}

static uint64_t stPlanHashBytes(uint64_t h, const void* p, int32_t len) {
  const uint8_t* b = (const uint8_t*)p;
  /* FNV-1a 64-bit */
  for (int32_t i = 0; i < len; ++i) {
    h ^= b[i];
    h *= 1099511628211ULL;
  }
  return h;
}

static uint64_t stPlanHashStr(uint64_t h, const char* s) {
  if (s == NULL) {
    return stPlanHashBytes(h, "-", 1);
  }
  /* Plan serialization is a NUL-terminated text string without embedded NULs
   * (streamMsg encodes strlen+1). Keep this format dependency local. */
  int32_t len = (int32_t)strlen(s);
  h = stPlanHashBytes(h, &len, (int32_t)sizeof(len));
  return stPlanHashBytes(h, s, len);
}

static uint64_t stPlanHashInt(uint64_t h, int64_t v) { return stPlanHashBytes(h, &v, (int32_t)sizeof(v)); }

typedef struct SStreamSharedPlanKey {
  int64_t  streamId;
  uint64_t hash;
} SStreamSharedPlanKey;

static SHashObj*     gTriggerPlans = NULL;
static SHashObj*     gCalcPlans = NULL;
static TdThreadMutex gSharedPlanLock;
static TdThreadOnce  gSharedPlanLockOnce = PTHREAD_ONCE_INIT;
static bool          gSharedPlanLockReady = false;

static void stSharedPlanLockInit(void) {
  gSharedPlanLockReady = taosThreadMutexInit(&gSharedPlanLock, NULL) == TSDB_CODE_SUCCESS;
}

static bool stSharedPlanLockAcquire(void) {
  if (taosThreadOnce(&gSharedPlanLockOnce, stSharedPlanLockInit) != TSDB_CODE_SUCCESS ||
      !gSharedPlanLockReady) {
    return false;
  }
  return taosThreadMutexLock(&gSharedPlanLock) == TSDB_CODE_SUCCESS;
}

static void stSharedPlanLockRelease(void) { taosThreadMutexUnlock(&gSharedPlanLock); }

static SHashObj* stSharedPlanEnsureMap(SHashObj** ppMap) {
  if (*ppMap == NULL) {
    *ppMap = taosHashInit(64, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_NO_LOCK);
  }
  return *ppMap;
}

static void stFreeTriggerPlan(SStreamSharedTriggerPlan* p) {
  if (p == NULL) return;
  nodesDestroyNode((SNode*)p->triggerAst);
  nodesDestroyNode((SNode*)p->calcCacheAst);
  nodesDestroyList(p->partitionCols);
  nodesDestroyList(p->rollupTagCols);
  taosMemoryFree(p);
}

static void stFreeCalcPlan(SStreamSharedCalcPlan* p) {
  if (p == NULL) return;
  nodesDestroyNode((SNode*)p->calcAst);
  taosMemoryFree(p);
}

static uint64_t stHashTriggerMsg(const SStreamReaderDeployMsg* pMsg) {
  uint64_t h = 1469598103934665603ULL;
  h = stPlanHashStr(h, (const char*)pMsg->msg.trigger.triggerScanPlan);
  h = stPlanHashStr(h, (const char*)pMsg->msg.trigger.calcCacheScanPlan);
  h = stPlanHashStr(h, (const char*)pMsg->msg.trigger.partitionCols);
  h = stPlanHashStr(h, (const char*)pMsg->msg.trigger.rollupTagCols);
  h = stPlanHashInt(h, pMsg->msg.trigger.triggerTblUid);
  h = stPlanHashInt(h, pMsg->msg.trigger.triggerTblSuid);
  h = stPlanHashInt(h, pMsg->msg.trigger.triggerTblType);
  h = stPlanHashInt(h, pMsg->msg.trigger.isTriggerTblVirt);
  h = stPlanHashInt(h, pMsg->msg.trigger.timeAlignConsumer);
  h = stPlanHashInt(h, pMsg->msg.trigger.deleteReCalc);
  h = stPlanHashInt(h, pMsg->msg.trigger.deleteOutTbl);
  h = stPlanHashInt(h, pMsg->msg.trigger.requireLocalVtableRefs);
  return h;
}

static uint64_t stHashCalcMsg(const SStreamReaderDeployMsg* pMsg) {
  uint64_t h = 1469598103934665603ULL;
  h = stPlanHashStr(h, (const char*)pMsg->msg.calc.calcScanPlan);
  h = stPlanHashInt(h, pMsg->msg.calc.execReplica);
  return h;
}

static int32_t stBuildTriggerPlan(int64_t streamId, uint64_t hash, const SStreamReaderDeployMsg* pMsg,
                                  SStreamSharedTriggerPlan** ppPlan) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  SStreamSharedTriggerPlan* p = taosMemoryCalloc(1, sizeof(*p));
  STREAM_CHECK_NULL_GOTO(p, terrno);

  p->streamId = streamId;
  p->hash = hash;

  code = nodesStringToNode((const char*)pMsg->msg.trigger.triggerScanPlan, (SNode**)&p->triggerAst);
  if (code != TSDB_CODE_SUCCESS) {
    lino = __LINE__;
    goto end;
  }
  STREAM_CHECK_NULL_GOTO(p->triggerAst, TSDB_CODE_STREAM_NOT_TABLE_SCAN_PLAN);
  STREAM_CHECK_CONDITION_GOTO(
      QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN != nodeType(p->triggerAst->pNode) &&
          QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN != nodeType(p->triggerAst->pNode),
      TSDB_CODE_STREAM_NOT_TABLE_SCAN_PLAN);

  if (pMsg->msg.trigger.calcCacheScanPlan != NULL) {
    code = nodesStringToNode((const char*)pMsg->msg.trigger.calcCacheScanPlan, (SNode**)&p->calcCacheAst);
    if (code != TSDB_CODE_SUCCESS) {
      lino = __LINE__;
      goto end;
    }
    STREAM_CHECK_NULL_GOTO(p->calcCacheAst, TSDB_CODE_STREAM_NOT_TABLE_SCAN_PLAN);
    STREAM_CHECK_CONDITION_GOTO(
        QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN != nodeType(p->calcCacheAst->pNode) &&
            QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN != nodeType(p->calcCacheAst->pNode),
        TSDB_CODE_STREAM_NOT_TABLE_SCAN_PLAN);
  }

  if (pMsg->msg.trigger.partitionCols != NULL) {
    code = nodesStringToList((const char*)pMsg->msg.trigger.partitionCols, &p->partitionCols);
    if (code != TSDB_CODE_SUCCESS) {
      lino = __LINE__;
      goto end;
    }
  }

  if (pMsg->msg.trigger.rollupTagCols != NULL) {
    code = nodesStringToList((const char*)pMsg->msg.trigger.rollupTagCols, &p->rollupTagCols);
    if (code != TSDB_CODE_SUCCESS) {
      lino = __LINE__;
      goto end;
    }
    STREAM_CHECK_CONDITION_GOTO(
        LIST_LENGTH(p->rollupTagCols) != 1 || nodesListGetNode(p->rollupTagCols, 0) == NULL,
        TSDB_CODE_INVALID_PARA);
    nodesListGetNode(p->rollupTagCols, 0)->type = QUERY_NODE_COLUMN;
    p->isRollupReader = true;
  }

  p->groupByTbname = (p->partitionCols != NULL) ? qStreamPartitionByTbname(p->partitionCols) : false;
  /* The shared trigger AST is immutable and is exactly the tree every Reader
   * uses, so this scanRange matches the non-shared path in streamReader.c. */
  p->twindows = ((STableScanPhysiNode*)(p->triggerAst->pNode))->scanRange;
  *ppPlan = p;
  return TSDB_CODE_SUCCESS;

end:
  stFreeTriggerPlan(p);
  STREAM_PRINT_LOG_END(code, lino);
  return code;
}

static int32_t stBuildCalcPlan(int64_t streamId, uint64_t hash, const SStreamReaderDeployMsg* pMsg,
                               SStreamSharedCalcPlan** ppPlan) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  SStreamSharedCalcPlan* p = taosMemoryCalloc(1, sizeof(*p));
  STREAM_CHECK_NULL_GOTO(p, terrno);

  p->streamId = streamId;
  p->hash = hash;

  if (pMsg->msg.calc.calcScanPlan == NULL) {
    code = TSDB_CODE_INVALID_PARA;
    lino = __LINE__;
    goto end;
  }

  code = nodesStringToNode((const char*)pMsg->msg.calc.calcScanPlan, (SNode**)&p->calcAst);
  if (code != TSDB_CODE_SUCCESS) {
    lino = __LINE__;
    goto end;
  }
  /* The calc scan plan is not required to be a bare table-scan node; the
   * executor accepts the full subplan. Only the trigger/cache plans have the
   * table-scan restriction. The plan text itself is not retained: the AST is
   * the single copy, and the text is regenerated on demand when an executor
   * task is built. */
  STREAM_CHECK_NULL_GOTO(p->calcAst, TSDB_CODE_STREAM_NOT_TABLE_SCAN_PLAN);

  *ppPlan = p;
  return TSDB_CODE_SUCCESS;

end:
  stFreeCalcPlan(p);
  STREAM_PRINT_LOG_END(code, lino);
  return code;
}

int32_t stSharedTriggerPlanAcquire(int64_t streamId, const SStreamReaderDeployMsg* pMsg,
                                   SStreamSharedTriggerPlan** ppPlan) {
  if (ppPlan == NULL || pMsg == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  *ppPlan = NULL;

  SStreamSharedPlanKey key = {.streamId = streamId, .hash = stHashTriggerMsg(pMsg)};

  if (!stSharedPlanLockAcquire()) {
    return TSDB_CODE_FAILED;
  }
  SHashObj* pMap = stSharedPlanEnsureMap(&gTriggerPlans);
  if (pMap == NULL) {
    stSharedPlanLockRelease();
    return terrno;
  }
  SStreamSharedTriggerPlan** ppFound =
      (SStreamSharedTriggerPlan**)taosHashGet(pMap, &key, sizeof(key));
  if (ppFound != NULL && *ppFound != NULL) {
    SStreamSharedTriggerPlan* p = *ppFound;
    atomic_add_fetch_32(&p->refs, 1);
    p->lastUsedMs = taosGetTimestampMs();
    stSharedPlanLockRelease();
    *ppPlan = p;
    return TSDB_CODE_SUCCESS;
  }
  stSharedPlanLockRelease();

  SStreamSharedTriggerPlan* pNew = NULL;
  int32_t code = stBuildTriggerPlan(streamId, key.hash, pMsg, &pNew);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  if (!stSharedPlanLockAcquire()) {
    stFreeTriggerPlan(pNew);
    return TSDB_CODE_FAILED;
  }
  pMap = stSharedPlanEnsureMap(&gTriggerPlans);
  if (pMap == NULL) {
    stSharedPlanLockRelease();
    stFreeTriggerPlan(pNew);
    return terrno;
  }
  ppFound = (SStreamSharedTriggerPlan**)taosHashGet(pMap, &key, sizeof(key));
  if (ppFound != NULL && *ppFound != NULL) {
    SStreamSharedTriggerPlan* p = *ppFound;
    atomic_add_fetch_32(&p->refs, 1);
    p->lastUsedMs = taosGetTimestampMs();
    stSharedPlanLockRelease();
    stFreeTriggerPlan(pNew);
    *ppPlan = p;
    return TSDB_CODE_SUCCESS;
  }

  code = taosHashPut(pMap, &key, sizeof(key), &pNew, POINTER_BYTES);
  if (code != TSDB_CODE_SUCCESS) {
    stSharedPlanLockRelease();
    stFreeTriggerPlan(pNew);
    return code;
  }
  atomic_store_32(&pNew->refs, 2); /* registry + caller */
  pNew->lastUsedMs = taosGetTimestampMs();
  stSharedPlanLockRelease();
  *ppPlan = pNew;
  return TSDB_CODE_SUCCESS;
}

int32_t stSharedCalcPlanAcquire(int64_t streamId, const SStreamReaderDeployMsg* pMsg,
                                SStreamSharedCalcPlan** ppPlan) {
  if (ppPlan == NULL || pMsg == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  *ppPlan = NULL;

  SStreamSharedPlanKey key = {.streamId = streamId, .hash = stHashCalcMsg(pMsg)};

  if (!stSharedPlanLockAcquire()) {
    return TSDB_CODE_FAILED;
  }
  SHashObj* pMap = stSharedPlanEnsureMap(&gCalcPlans);
  if (pMap == NULL) {
    stSharedPlanLockRelease();
    return terrno;
  }
  SStreamSharedCalcPlan** ppFound = (SStreamSharedCalcPlan**)taosHashGet(pMap, &key, sizeof(key));
  if (ppFound != NULL && *ppFound != NULL) {
    SStreamSharedCalcPlan* p = *ppFound;
    atomic_add_fetch_32(&p->refs, 1);
    p->lastUsedMs = taosGetTimestampMs();
    stSharedPlanLockRelease();
    *ppPlan = p;
    return TSDB_CODE_SUCCESS;
  }
  stSharedPlanLockRelease();

  SStreamSharedCalcPlan* pNew = NULL;
  int32_t code = stBuildCalcPlan(streamId, key.hash, pMsg, &pNew);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  if (!stSharedPlanLockAcquire()) {
    stFreeCalcPlan(pNew);
    return TSDB_CODE_FAILED;
  }
  pMap = stSharedPlanEnsureMap(&gCalcPlans);
  if (pMap == NULL) {
    stSharedPlanLockRelease();
    stFreeCalcPlan(pNew);
    return terrno;
  }
  ppFound = (SStreamSharedCalcPlan**)taosHashGet(pMap, &key, sizeof(key));
  if (ppFound != NULL && *ppFound != NULL) {
    SStreamSharedCalcPlan* p = *ppFound;
    atomic_add_fetch_32(&p->refs, 1);
    p->lastUsedMs = taosGetTimestampMs();
    stSharedPlanLockRelease();
    stFreeCalcPlan(pNew);
    *ppPlan = p;
    return TSDB_CODE_SUCCESS;
  }

  code = taosHashPut(pMap, &key, sizeof(key), &pNew, POINTER_BYTES);
  if (code != TSDB_CODE_SUCCESS) {
    stSharedPlanLockRelease();
    stFreeCalcPlan(pNew);
    return code;
  }
  atomic_store_32(&pNew->refs, 2); /* registry + caller */
  pNew->lastUsedMs = taosGetTimestampMs();
  stSharedPlanLockRelease();
  *ppPlan = pNew;
  return TSDB_CODE_SUCCESS;
}

void stSharedTriggerPlanRelease(SStreamSharedTriggerPlan* pPlan) {
  if (pPlan == NULL) return;

  /* Take the registry lock before the final decrement: the registry reference
   * and the Reader references share one count, so the transition 2 -> 1 is the
   * only safe point at which the registry entry can be removed and the bundle
   * freed. Doing this under the same lock as acquire also prevents a concurrent
   * acquire from resurrecting an object that is being freed. */
  if (!stSharedPlanLockAcquire()) {
    /* Releasing without the registry lock could free an object another thread
     * is about to acquire. Leak the reference and make the abnormal state
     * visible instead of risking a double free. */
    stError("shared trigger plan lock unavailable, leaking reference for stream:%" PRId64, pPlan->streamId);
    return;
  }
  int32_t refs = atomic_sub_fetch_32(&pPlan->refs, 1);
  if (refs == 1) {
    SStreamSharedPlanKey key = {.streamId = pPlan->streamId, .hash = pPlan->hash};
    if (gTriggerPlans != NULL) {
      taosHashRemove(gTriggerPlans, &key, sizeof(key));
    }
    atomic_store_32(&pPlan->refs, 0);
    stSharedPlanLockRelease();
    stFreeTriggerPlan(pPlan);
    return;
  }
  if (refs <= 0) {
    /* Misuse: the object was already released or the count was corrupted.
     * Do not free it again while the registry may still hold a pointer. */
    stError("shared trigger plan refcount underflow, refs:%d stream:%" PRId64, refs, pPlan->streamId);
    stSharedPlanLockRelease();
    return;
  }
  stSharedPlanLockRelease();
}

void stSharedCalcPlanRelease(SStreamSharedCalcPlan* pPlan) {
  if (pPlan == NULL) return;

  if (!stSharedPlanLockAcquire()) {
    stError("shared calc plan lock unavailable, leaking reference for stream:%" PRId64, pPlan->streamId);
    return;
  }
  int32_t refs = atomic_sub_fetch_32(&pPlan->refs, 1);
  if (refs == 1) {
    SStreamSharedPlanKey key = {.streamId = pPlan->streamId, .hash = pPlan->hash};
    if (gCalcPlans != NULL) {
      taosHashRemove(gCalcPlans, &key, sizeof(key));
    }
    atomic_store_32(&pPlan->refs, 0);
    stSharedPlanLockRelease();
    stFreeCalcPlan(pPlan);
    return;
  }
  if (refs <= 0) {
    stError("shared calc plan refcount underflow, refs:%d stream:%" PRId64, refs, pPlan->streamId);
    stSharedPlanLockRelease();
    return;
  }
  stSharedPlanLockRelease();
}
