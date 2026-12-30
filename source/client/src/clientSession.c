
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

#include "clientSession.h"
#include "clientInt.h"
#include "clientLog.h"

static SSessionMgt sessMgt = {0};
static int32_t     sessMetricAlive = 0;

// sessMgt.lock is initialized exactly once and lives for the whole process.
// sessMgtDestroy() only tears down the metric map under this lock, so threads
// that already passed the lock-free HANDLE_SESSION_CONTROL() check can always
// wait on a valid lock and observe inited == 0 / pSessMetricMap == NULL inside.
static TdThreadOnce sessMgtLockOnce = PTHREAD_ONCE_INIT;
static int32_t      sessMgtLockInitCode = 0;

static void sessMgtLockInitRoutine(void) {
  sessMgtLockInitCode = taosThreadRwlockInit(&sessMgt.lock, NULL);
}

static int32_t sessMgtEnsureLockInit(void) {
  int32_t code = taosThreadOnce(&sessMgtLockOnce, sessMgtLockInitRoutine);
  if (code != 0) {
    return code;
  }
  return sessMgtLockInitCode;
}

#define HANDLE_SESSION_CONTROL()               \
  do {                                         \
    if (atomic_load_8(&sessMgt.inited) == 0) { \
      return TSDB_CODE_SUCCESS;                \
    }                                          \
  } while (0)

static int32_t tscCheckConnStatus(STscObj *pTsc);

static int32_t sessPerUserCheckFn(int64_t *value, int64_t *limit) {
  int32_t code = 0;
  int64_t cValue = atomic_load_64(value);
  int64_t cLimit = atomic_load_64(limit);
  if (cLimit <= 0) {
    return 0;
  }

  if (cValue >= cLimit) {
    code = TSDB_CODE_TSC_SESS_PER_USER_LIMIT;
  }

  return code;
}

static int32_t sessPerUserUpdateFn(int64_t *value, int64_t limit) {
  int32_t code = 0;
  int64_t ref = 0;
  if (limit > 0) {
    ref = atomic_add_fetch_64(value, limit);
  } else {
    ref = atomic_sub_fetch_64(value, -limit);
  }
  tscDebug("sessPerUserUpdateFn updated value:%" PRId64 ", limit:%" PRId64, ref, limit);
  return code;
}

static int32_t sessConnTimeCheckFn(int64_t *value, int64_t *limit) {
  int32_t code = 0;

  int64_t cValue = atomic_load_64(value);
  int64_t cLimit = atomic_load_64(limit);
  if (cLimit <= 0) {
    return code;
  }
  int64_t currentTime = taosGetTimestampMs();
  if ((cValue + cLimit * 1000) < currentTime) {
    code = TSDB_CODE_TSC_SESS_CONN_TIMEOUT;
  }

  return code;
}

static int32_t sessConnTimeUpdateFn(int64_t *value, int64_t limit) {
  int32_t code = 0;
  int64_t now = taosGetTimestampMs();
  atomic_store_64(value, now);
  return code;
}

static int32_t sessConnIdleTimeCheckFn(int64_t *value, int64_t *limit) {
  int32_t code = 0;

  int64_t currentTime = taosGetTimestampMs();
  int64_t cValue = atomic_load_64(value);
  int64_t cLimit = atomic_load_64(limit);
  if (cLimit <= 0) {
    return 0;
  }

  if ((cValue + cLimit * 1000) < currentTime) {
    code = TSDB_CODE_TSC_SESS_CONN_IDLE_TIMEOUT;
  }
  return code;
}

static int32_t sessConnIdleTimeUpdateFn(int64_t *value, int64_t limit) {
  int32_t code = 0;
  int64_t now = taosGetTimestampMs();
  atomic_store_64(value, now);

  return code;
}

static int32_t sessMaxConnCurrencyCheckFn(int64_t *value, int64_t *limit) {
  int32_t code = 0;
  int64_t cValue = atomic_load_64(value);
  int64_t cLimit = atomic_load_64(limit);
  if (cLimit <= 0) {
    return code;
  }
  if (cValue >= cLimit) {
    code = TSDB_CODE_TSC_SESS_MAX_CONCURRENCY_LIMIT;
  }
  return code;
}

static int32_t sessMaxConnCurrencyUpdateFn(int64_t *value, int64_t delta) {
  int32_t code = 0;
  int64_t ref = 0;
  if (delta > 0) {
    ref = atomic_fetch_add_64(value, delta);
  } else {
    ref = atomic_fetch_sub_64(value, -delta);
  }

  tscDebug("sessMaxConnCurrencyUpdateFn updated value:%" PRId64 ", delta:%" PRId64, ref, delta);
  return code;
}

static int32_t sessVnodeCallCheckFn(int64_t *value, int64_t *limit) {
  int32_t code = 0;
  int64_t cValue = atomic_load_64(value);
  int64_t cLimit = atomic_load_64(limit);
  if (cLimit <= 0) {
    return code;
  }

  if (cValue > cLimit) {
    code = TSDB_CODE_TSC_SESS_MAX_CALL_VNODE_LIMIT;
  }
  return code;
}

static int32_t sessVnodeCallNumUpdateFn(int64_t *value, int64_t delta) {
  int32_t code = 0;
  int64_t ref = 0;
  if (delta > 0) {
    ref = atomic_fetch_add_64(value, delta);
  } else {
    ref = atomic_fetch_sub_64(value, -delta);
  }
  tscDebug("sessVnodeCallNumUpdateFn updated value:%" PRId64 ", delta:%" PRId64, ref, delta);
  return code;
}
static int32_t sessSetValueLimitFn(int64_t *pLimit, int64_t src) {
  int32_t code = 0;
  atomic_store_64(pLimit, src);
  tscDebug("sessSetValueLimitFn set limit value:%" PRId64, src);
  return code;
}

static SSessionError sessFnSet[] = {
    {SESSION_PER_USER, sessPerUserCheckFn, sessPerUserUpdateFn, sessSetValueLimitFn},
    {SESSION_CONN_TIME, sessConnTimeCheckFn, sessConnTimeUpdateFn, sessSetValueLimitFn},
    {SESSION_CONN_IDLE_TIME, sessConnIdleTimeCheckFn, sessConnIdleTimeUpdateFn, sessSetValueLimitFn},
    {SESSION_MAX_CONCURRENCY, sessMaxConnCurrencyCheckFn, sessMaxConnCurrencyUpdateFn, sessSetValueLimitFn},
    {SESSION_MAX_CALL_VNODE_NUM, sessVnodeCallCheckFn, sessVnodeCallNumUpdateFn, sessSetValueLimitFn},
};

int32_t sessMetricCreate(const char *user, SSessMetric **ppMetric) {
  if (ppMetric == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  *ppMetric = NULL;
  HANDLE_SESSION_CONTROL();
  int32_t      code = 0;
  SSessMetric *pMetric = (SSessMetric *)taosMemoryCalloc(1, sizeof(SSessMetric));
  if (pMetric == NULL) {
    code = terrno;
    return code;
  }

  memset(pMetric->value, 0, sizeof(pMetric->value));

  pMetric->limit[SESSION_PER_USER] = sessionPerUser;
  pMetric->limit[SESSION_CONN_TIME] = sessionConnTime;
  pMetric->limit[SESSION_CONN_IDLE_TIME] = sessionConnIdleTime;
  pMetric->limit[SESSION_MAX_CONCURRENCY] = sessionMaxConcurrency;
  pMetric->limit[SESSION_MAX_CALL_VNODE_NUM] = sessionMaxCallVnodeNum;

  tstrncpy(pMetric->user, user, sizeof(pMetric->user));
  (void)atomic_add_fetch_32(&sessMetricAlive, 1);
  *ppMetric = pMetric;
  return code;
}

int32_t sessMetricUpdateLimit(SSessMetric *pMetric, ESessionType type, int32_t value) {
  int32_t code = 0;

  code = sessFnSet[type].limitFn(&pMetric->limit[type], value);
  return code;
}

int32_t sessMetricCheckImpl(SSessMetric *pMetric) {
  int32_t code = 0;

  for (int32_t i = 0; i < sizeof(pMetric->limit) / sizeof(pMetric->limit[0]); i++) {
    code = sessFnSet[i].checkFn(&pMetric->value[i], &pMetric->limit[i]);
    if (code != 0) {
      break;
    }
  }

  return code;
}
int32_t sessMetricCheckByTypeImpl(SSessMetric *pMetric, ESessionType type) {
  return sessFnSet[type].checkFn(&pMetric->value[type], &pMetric->limit[type]);
}

int32_t sessMetricUpdate(SSessMetric *pMetric, SSessParam *p) {
  int32_t code = 0;
  int32_t lino = 0;

  if (p->noCheck == 0) {
    code = sessMetricCheckByTypeImpl(pMetric, p->type);
    TAOS_CHECK_GOTO(code, &lino, _error);
  }

  code = sessFnSet[p->type].updateFn(&pMetric->value[p->type], p->value);
_error:
  return code;
}

// Atomically check the limit and add one to the counter. Used for counts that
// occupy one slot per connection/request so concurrent callers cannot both pass
// a check-then-update sequence and exceed the limit.
int32_t sessMetricReserve(SSessMetric *pMetric, ESessionType type) {
  int32_t code = 0;
  if (pMetric == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (type != SESSION_PER_USER && type != SESSION_MAX_CONCURRENCY) {
    return TSDB_CODE_INVALID_PARA;
  }
  int64_t *value = &pMetric->value[type];
  int64_t *limit = &pMetric->limit[type];
  for (;;) {
    int64_t cLimit = atomic_load_64(limit);
    if (cLimit <= 0) {
      (void)atomic_add_fetch_64(value, 1);
      return TSDB_CODE_SUCCESS;
    }
    int64_t cValue = atomic_load_64(value);
    if (cValue >= cLimit) {
      return (type == SESSION_PER_USER) ? TSDB_CODE_TSC_SESS_PER_USER_LIMIT
                                        : TSDB_CODE_TSC_SESS_MAX_CONCURRENCY_LIMIT;
    }
    if (atomic_val_compare_exchange_64(value, cValue, cValue + 1) == cValue) {
      return TSDB_CODE_SUCCESS;
    }
  }
}

int32_t sessMetricCheckValue(SSessMetric *pMetric, ESessionType type, int64_t value) {
  int32_t code = 0;
  if (pMetric == NULL) {
    return code;
  }
  code = sessFnSet[type].checkFn(&value, &pMetric->limit[type]);
  return code;
}
void sessMetricDestroy(SSessMetric *pMetric) {
  if (pMetric == NULL) {
    return;
  }
  (void)atomic_sub_fetch_32(&sessMetricAlive, 1);
  taosMemoryFree(pMetric);
}
void sessMetricRef(SSessMetric *pMetric) {
  if (pMetric != NULL) {
    TAOS_UNUSED(atomic_add_fetch_32(&pMetric->refCnt, 1));
  }
}
int32_t sessMetricRefCount(SSessMetric *pMetric) {
  if (pMetric == NULL) {
    return 0;
  }
  return atomic_load_32(&pMetric->refCnt) & SESS_METRIC_REF_MASK;
}
int32_t sessMetricIsDetached(SSessMetric *pMetric) {
  if (pMetric == NULL) {
    return 0;
  }
  return (atomic_load_32(&pMetric->refCnt) & SESS_METRIC_DETACHED_BIT) != 0;
}
int32_t sessMetricAliveCount(void) { return atomic_load_32(&sessMetricAlive); }
int32_t sessMetricUnref(SSessMetric *pMetric) {
  if (pMetric == NULL) {
    return 0;
  }
  // The caller still owns a reference here, so pMetric is guaranteed alive.
  // Copy the user name onto the stack before publishing refCnt == 0: once the
  // CAS below succeeds, a concurrent sessMgtDestroy() / sessMgtRemoveUser()
  // may free pMetric immediately, so pMetric must not be dereferenced after
  // that point.
  char user[TSDB_USER_LEN] = {0};
  tstrncpy(user, pMetric->user, sizeof(user));
  for (;;) {
    int32_t oldVal = atomic_load_32(&pMetric->refCnt);
    int32_t count = oldVal & SESS_METRIC_REF_MASK;
    if (count <= 0) {
      tscWarn("sessMetricUnref, ref count underflow for user:%s", user);
      return 0;
    }
    int32_t newVal = oldVal - 1;
    if (atomic_val_compare_exchange_32(&pMetric->refCnt, oldVal, newVal) == oldVal) {
      int32_t ref = newVal & SESS_METRIC_REF_MASK;
      if (ref == 0) {
        if (newVal & SESS_METRIC_DETACHED_BIT) {
          tscDebug("sessMetricUnref, destroy detached sess metric for user:%s", user);
          sessMetricDestroy(pMetric);
        } else {
          tscDebug("sessMetricUnref, sess metric ref reached 0 for user:%s", user);
        }
      }
      return ref;
    }
  }
}

// Detach a metric from the session map under the map write lock. Must only be
// called while holding the map lock so no new references can be acquired. If
// the metric still has holders, mark it detached so the last sessMetricUnref()
// frees it; otherwise free it now.
static void sessMetricDetachOrDestroy(SSessMetric *pMetric) {
  if (pMetric == NULL) {
    return;
  }
  for (;;) {
    int32_t oldVal = atomic_load_32(&pMetric->refCnt);
    int32_t count = oldVal & SESS_METRIC_REF_MASK;
    if (count == 0) {
      if ((oldVal & SESS_METRIC_DETACHED_BIT) == 0) {
        sessMetricDestroy(pMetric);
      }
      return;
    }
    if (oldVal & SESS_METRIC_DETACHED_BIT) {
      return;
    }
    // Copy the user name while the metric is known to be alive (not detached
    // and count > 0). Once the CAS succeeds the last holder may unref and free
    // pMetric immediately, so only the stack copy may be logged afterwards.
    char user[TSDB_USER_LEN] = {0};
    tstrncpy(user, pMetric->user, sizeof(user));
    int32_t newVal = oldVal | SESS_METRIC_DETACHED_BIT;
    if (atomic_val_compare_exchange_32(&pMetric->refCnt, oldVal, newVal) == oldVal) {
      tscDebug("sessMgt: detach metric for user:%s with %d active refs", user, count);
      return;
    }
  }
}

int32_t sessMgtInit() {
  int32_t code = 0;
  int32_t lino = 0;

  code = sessMgtEnsureLockInit();
  if (code != 0) {
    tscError("failed to init session mgt lock, code:%d", code);
    return code;
  }

  (void)taosThreadRwlockWrlock(&sessMgt.lock);
  if (atomic_load_8(&sessMgt.inited) != 0) {
    TAOS_UNUSED(taosThreadRwlockUnlock(&sessMgt.lock));
    return 0;
  }

  if (sessMgt.pSessMetricMap == NULL) {
    sessMgt.pSessMetricMap = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_ENTRY_LOCK);
    if (sessMgt.pSessMetricMap == NULL) {
      code = terrno;
      TAOS_CHECK_GOTO(code, &lino, _error);
    }
  }
  atomic_store_8(&sessMgt.inited, 1);

_error:
  TAOS_UNUSED(taosThreadRwlockUnlock(&sessMgt.lock));
  if (code != 0) {
    tscError("failed to init session mgt, line:%d, code:%d", lino, code);
  }
  return code;
}

int32_t sessMgtGetOrCreateUserMetric(char *user, SSessMetric **pMetric) {
  if (pMetric == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  *pMetric = NULL;
  HANDLE_SESSION_CONTROL();
  int32_t lino = 0;
  int32_t code = 0;

  if (sessMgtEnsureLockInit() != 0) {
    return code;
  }
  SSessMetric *p = NULL;

  (void)taosThreadRwlockWrlock(&sessMgt.lock);
  if (atomic_load_8(&sessMgt.inited) == 0 || sessMgt.pSessMetricMap == NULL) {
    (void)taosThreadRwlockUnlock(&sessMgt.lock);
    return code;
  }
  SSessMetric **ppMetric = taosHashGet(sessMgt.pSessMetricMap, user, strlen(user));
  if (ppMetric == NULL || *ppMetric == NULL) {
    code = sessMetricCreate(user, &p);
    TAOS_CHECK_GOTO(code, &lino, _error);
    if (p == NULL) {
      goto _error;
    }

    code = taosHashPut(sessMgt.pSessMetricMap, user, strlen(user), &p, sizeof(SSessMetric *));
    if (code != 0) {
      sessMetricDestroy(p);
      p = NULL;
      TAOS_CHECK_GOTO(code, &lino, _error);
    }
  } else {
    p = *ppMetric;
  }

  // Take the reference while the map lock is held so a concurrent
  // sessMgtRemoveUser()/sessMgtDestroy() cannot detach and free the metric
  // between the lookup and the reference increment.
  if (p != NULL) {
    sessMetricRef(p);
    *pMetric = p;
  }

_error:
  (void)taosThreadRwlockUnlock(&sessMgt.lock);
  return code;
}

int32_t sessMgtUpdataLimit(char *user, ESessionType type, int32_t value) {
  HANDLE_SESSION_CONTROL();
  int32_t      code = 0;
  int32_t      lino = 0;
  SSessionMgt *pMgt = &sessMgt;

  if (type >= SESSION_MAX_TYPE || type < SESSION_PER_USER) {
    return TSDB_CODE_INVALID_PARA;
  }

  SSessMetric *pMetric = NULL;
  if (sessMgtEnsureLockInit() != 0) {
    return TSDB_CODE_SUCCESS;
  }
  (void)taosThreadRwlockWrlock(&pMgt->lock);
  if (atomic_load_8(&pMgt->inited) == 0 || pMgt->pSessMetricMap == NULL) {
    TAOS_UNUSED(taosThreadRwlockUnlock(&pMgt->lock));
    return TSDB_CODE_SUCCESS;
  }

  SSessMetric **ppMetric = taosHashGet(pMgt->pSessMetricMap, user, strlen(user));
  if (ppMetric == NULL || *ppMetric == NULL) {
    code = sessMetricCreate(user, &pMetric);
    TAOS_CHECK_GOTO(code, &lino, _error);
    if (pMetric == NULL) {
      goto _error;
    }

    code = taosHashPut(pMgt->pSessMetricMap, user, strlen(user), &pMetric, sizeof(SSessMetric *));
    if (code != 0) {
      sessMetricDestroy(pMetric);
      TAOS_CHECK_GOTO(code, &lino, _error);
    }

  } else {
    pMetric = *ppMetric;
  }

  if (pMetric != NULL) {
    code = sessMetricUpdateLimit(pMetric, type, value);
  }
  TAOS_CHECK_GOTO(code, &lino, _error);

_error:
  if (code != 0) {
    uError("failed to update session mgt type:%d, line:%d, code:%d", type, lino, code);
  }

  TAOS_UNUSED(taosThreadRwlockUnlock(&pMgt->lock));

  return code;
}

int32_t sessMgtUpdateUserMetric(char *user, SSessParam *pPara) {
  HANDLE_SESSION_CONTROL();

  int32_t code = 0;
  int32_t lino = 0;

  SSessionMgt *pMgt = &sessMgt;

  SSessMetric *pMetric = NULL;
  if (sessMgtEnsureLockInit() != 0) {
    return TSDB_CODE_SUCCESS;
  }
  (void)taosThreadRwlockWrlock(&pMgt->lock);
  if (atomic_load_8(&pMgt->inited) == 0 || pMgt->pSessMetricMap == NULL) {
    TAOS_UNUSED(taosThreadRwlockUnlock(&pMgt->lock));
    return TSDB_CODE_SUCCESS;
  }

  SSessMetric **ppMetric = taosHashGet(pMgt->pSessMetricMap, user, strlen(user));
  if (ppMetric == NULL || *ppMetric == NULL) {
    code = sessMetricCreate(user, &pMetric);
    TAOS_CHECK_GOTO(code, &lino, _error);
    if (pMetric == NULL) {
      goto _error;
    }

    code = taosHashPut(pMgt->pSessMetricMap, user, strlen(user), &pMetric, sizeof(SSessMetric *));
    if (code != 0) {
      sessMetricDestroy(pMetric);
      TAOS_CHECK_GOTO(code, &lino, _error);
    }
  } else {
    pMetric = *ppMetric;
  }

  if (pMetric != NULL) {
    code = sessMetricUpdate(pMetric, pPara);
  }
  TAOS_CHECK_GOTO(code, &lino, _error);

_error:
  if (code != 0) {
    uError("failed to update user session metric, line:%d, code:%d", lino, code);
  }

  TAOS_UNUSED(taosThreadRwlockUnlock(&pMgt->lock));
  return code;
}

int32_t sessMgtRemoveUser(char *user) {
  HANDLE_SESSION_CONTROL();

  int32_t      code = 0;
  int32_t      lino = 0;
  SSessionMgt *pMgt = &sessMgt;

  if (sessMgtEnsureLockInit() != 0) {
    return TSDB_CODE_SUCCESS;
  }
  code = taosThreadRwlockWrlock(&pMgt->lock);
  TAOS_CHECK_GOTO(code, &lino, _error);
  if (atomic_load_8(&pMgt->inited) == 0 || pMgt->pSessMetricMap == NULL) {
    TAOS_UNUSED(taosThreadRwlockUnlock(&pMgt->lock));
    return TSDB_CODE_SUCCESS;
  }

  SSessMetric **ppMetric = taosHashGet(pMgt->pSessMetricMap, user, strlen(user));
  if (ppMetric != NULL && *ppMetric != NULL) {
    SSessMetric *p = *ppMetric;
    int32_t      refs = sessMetricRefCount(p);
    TAOS_UNUSED(taosHashRemove(pMgt->pSessMetricMap, user, strlen(user)));
    if (refs > 0) {
      tscWarn("sessMgtRemoveUser: user:%s still has %d active connections, detach metric", user, refs);
    }
    sessMetricDetachOrDestroy(p);
  }
_error:
  TAOS_UNUSED(taosThreadRwlockUnlock(&pMgt->lock));
  return code;
}

int32_t sessMgtIsInited(void) {
  return atomic_load_8(&sessMgt.inited) != 0 ? 1 : 0;
}

void sessMgtDestroy() {
  SSessionMgt *pMgt = &sessMgt;

  if (sessMgtEnsureLockInit() != 0) {
    return;
  }

  // Publish inited == 0 only while holding the write lock so map API threads
  // always observe a consistent (inited, pSessMetricMap) pair under the lock.
  (void)taosThreadRwlockWrlock(&pMgt->lock);
  atomic_store_8(&pMgt->inited, 0);
  if (pMgt->pSessMetricMap != NULL) {
    void *p = taosHashIterate(pMgt->pSessMetricMap, NULL);
    while (p) {
      SSessMetric *pMetric = *(SSessMetric **)p;
      if (pMetric != NULL) {
        int32_t refVal = atomic_load_32(&pMetric->refCnt);
        int32_t refs = refVal & SESS_METRIC_REF_MASK;
        if (refs == 0) {
          sessMetricDestroy(pMetric);
        } else if (refVal & SESS_METRIC_DETACHED_BIT) {
          // Already detached; the last holder will free it.
        } else {
          // Not detached and refs > 0: a concurrent unref cannot free pMetric
          // until we detach it, so reading user here is safe.
          char user[TSDB_USER_LEN] = {0};
          tstrncpy(user, pMetric->user, sizeof(user));
          tscWarn("sessMgtDestroy: user:%s still has %d active connections, detach metric", user, refs);
          sessMetricDetachOrDestroy(pMetric);
        }
      }
      p = taosHashIterate(pMgt->pSessMetricMap, p);
    }
    taosHashCleanup(pMgt->pSessMetricMap);
    pMgt->pSessMetricMap = NULL;
  }
  TAOS_UNUSED(taosThreadRwlockUnlock(&pMgt->lock));
}
int32_t tscCheckConnStatus(STscObj *pTsc) {
  HANDLE_SESSION_CONTROL();

  int32_t code = 0;
  int32_t lino = 0;

  SConnAccessInfo *p = &pTsc->sessInfo;
  SSessMetric     *pMetric = (SSessMetric *)atomic_load_ptr(&pTsc->pSessMetric);
  int64_t          startTime = atomic_load_64(&p->startTime);
  int64_t          lastAccessTime = atomic_load_64(&p->lastAccessTime);

  code = sessMetricCheckValue(pMetric, SESSION_CONN_TIME, startTime);
  TAOS_CHECK_GOTO(code, &lino, _error);

  code = sessMetricCheckValue(pMetric, SESSION_CONN_IDLE_TIME, lastAccessTime);
  TAOS_CHECK_GOTO(code, &lino, _error);

_error:
  if (code != 0) {
    uError("failed to check connection status line:%d, code:%d", lino, code);
  }
  return code;
}

// Session preflight for a top-level request: attach the per-connection metric
// when session control is enabled, check connection time/idle time, refresh the
// access timestamp and atomically reserve one MAX_CONCURRENCY slot. *pIncremented
// reports whether a slot was reserved and must later be released with -1.
int32_t tscSessionPreflight(STscObj *pTscObj, bool *pIncremented) {
  if (pIncremented != NULL) {
    *pIncremented = false;
  }
  HANDLE_SESSION_CONTROL();

  int32_t code = 0;
  int32_t lino = 0;

  if (pTscObj == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (atomic_load_ptr(&pTscObj->pSessMetric) == NULL) {
    code = tscRefSessMetric(pTscObj);
    TAOS_CHECK_GOTO(code, &lino, _error);
    if (atomic_load_ptr(&pTscObj->pSessMetric) == NULL) {
      // Session control got disabled concurrently (or was never enabled):
      // behave like the HANDLE_SESSION_CONTROL() early return and report that
      // SESSION_MAX_CONCURRENCY was not incremented.
      return TSDB_CODE_SUCCESS;
    }
  }

  code = tscCheckConnStatus(pTscObj);
  TAOS_CHECK_GOTO(code, &lino, _error);

  updateConnAccessInfo(&pTscObj->sessInfo);

  code = sessMetricReserve((SSessMetric *)atomic_load_ptr(&pTscObj->pSessMetric), SESSION_MAX_CONCURRENCY);
  TAOS_CHECK_GOTO(code, &lino, _error);
  if (pIncremented != NULL) {
    *pIncremented = true;
  }

_error:
  if (code != 0) {
    tscError("conn:0x%" PRIx64 ", session preflight failed at line:%d, code:%s", pTscObj->id, lino,
             tstrerror(code));
  }
  return code;
}

int32_t connCheckAndUpateMetric(int64_t connId, bool *pIncremented) {
  if (pIncremented != NULL) {
    *pIncremented = false;
  }
  HANDLE_SESSION_CONTROL();

  int32_t code = 0;

  STscObj *pTscObj = acquireTscObj(connId);
  if (pTscObj == NULL) {
    code = TSDB_CODE_INVALID_PARA;
    return code;
  }

  code = tscSessionPreflight(pTscObj, pIncremented);

  releaseTscObj(connId);
  return code;
}

int32_t tscUpdateSessMetric(STscObj *pTscObj, SSessParam *pParam) {
  HANDLE_SESSION_CONTROL();

  int32_t code = 0;
  int32_t lino = 0;

  if (pTscObj == NULL) {
    code = TSDB_CODE_INVALID_PARA;
    return code;
  }

  SSessMetric *pMetric = (SSessMetric *)pTscObj->pSessMetric;
  if (pTscObj->pSessMetric == NULL) {
    return code;
  }

  code = sessMetricUpdate(pMetric, pParam);

  TAOS_CHECK_GOTO(code, &lino, _error);

_error:

  return code;
}

int32_t tscCheckConnSessionMetric(STscObj *pTscObj) {
  HANDLE_SESSION_CONTROL();

  int32_t code = 0;
  if (pTscObj == NULL) {
    code = TSDB_CODE_INVALID_PARA;
    return code;
  }
  code = tscCheckConnStatus(pTscObj);

_error:
  if (code != 0) {
    uError("failed to check connection session metric, code:%d", code);
  }
  return code;
}

int32_t tscRefSessMetric(STscObj *pTscObj) {
  HANDLE_SESSION_CONTROL();

  int32_t code = 0;
  int32_t lino = 0;

  if (pTscObj == NULL) {
    code = TSDB_CODE_INVALID_PARA;
    return code;
  }
  if (atomic_load_ptr(&pTscObj->pSessMetric) != NULL) {
    return TSDB_CODE_SUCCESS;
  }

  SSessMetric *pMetric = NULL;
  code = sessMgtGetOrCreateUserMetric((char *)pTscObj->user, &pMetric);
  TAOS_CHECK_GOTO(code, &lino, _error);
  if (pMetric == NULL) {
    return code;
  }

  if (atomic_val_compare_exchange_ptr(&pTscObj->pSessMetric, NULL, pMetric) != NULL) {
    // Another thread attached a metric concurrently; drop our extra reference.
    (void)sessMetricUnref(pMetric);
  }
_error:
  return code;
}
int32_t tscUnrefSessMetric(STscObj *pTscObj) {
  int32_t code = 0;

  if (pTscObj == NULL) {
    return code;
  }
  // Do not gate on sessMgt.inited here: after sessMgtDestroy() the metric is
  // detached from the session map and the last connection reference must still
  // drop its reference and free it.
  int32_t      ref = 0;
  SSessMetric *pMetric = (SSessMetric *)atomic_exchange_ptr(&pTscObj->pSessMetric, NULL);
  if (pMetric != NULL) {
    ref = sessMetricUnref(pMetric);
    tscDebug("tscUnrefSessMetric conn:0x%" PRIx64 ", sess metric ref:%d", pTscObj->id, ref);
  }
  return code;
}