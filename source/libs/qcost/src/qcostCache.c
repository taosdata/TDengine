/*
 * Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License, version 3
 * or later, as published by the Free Software Foundation.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */

/*
 * Client-side vgroup statistics cache for the cost model.
 *
 * This cache is intentionally independent from the catalog's schema cache: its own hash, its own
 * mutex, its own TTL/LRU and its own invalidation entry points. It stores only what the caller
 * provides; it never issues metadata requests itself.
 */

#include "qcostInt.h"

#include "osMemory.h"
#include "osString.h"
#include "osThread.h"
#include "osTime.h"
#include "taoserror.h"
#include "thash.h"
#include "ttypes.h"
#include "tutil.h"

static TdThreadOnce g_qcostOnce = PTHREAD_ONCE_INIT;
static TdThreadMutex g_qcostLock;
static SHashObj     *g_qcostCache = NULL;
static bool          g_qcostReady = false;

static void qcostInitOnce(void) {
  if (taosThreadMutexInit(&g_qcostLock, NULL) != 0) {
    return;
  }

  g_qcostCache = taosHashInit(QCOST_CACHE_CAPACITY, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false,
                              HASH_ENTRY_LOCK);
  if (g_qcostCache == NULL) {
    (void)taosThreadMutexDestroy(&g_qcostLock);
    return;
  }

  g_qcostReady = true;
}

static bool qcostEnsureInit(void) {
  (void)taosThreadOnce(&g_qcostOnce, qcostInitOnce);
  return g_qcostReady;
}

static int32_t qcostMakeKey(const char *dbFName, int32_t vgId, SQCostCacheKey *pKey) {
  if (dbFName == NULL || pKey == NULL || dbFName[0] == '\0') {
    return TSDB_CODE_INVALID_PARA;
  }

  memset(pKey, 0, sizeof(*pKey));
  tstrncpy(pKey->dbFName, dbFName, sizeof(pKey->dbFName));
  pKey->vgId = vgId;
  return TSDB_CODE_SUCCESS;
}

/* Caller holds the cache lock. Returns the oldest entry's key, or false when empty. */
static bool qcostFindOldestLocked(SQCostCacheKey *pKey) {
  SQCostCacheEntry *pOldest = NULL;
  void             *pIter = taosHashIterate(g_qcostCache, NULL);
  while (pIter != NULL) {
    SQCostCacheEntry *pEntry = pIter;
    if (pOldest == NULL || pEntry->lastAccessMs < pOldest->lastAccessMs) {
      pOldest = pEntry;
    }
    pIter = taosHashIterate(g_qcostCache, pIter);
  }

  if (pOldest == NULL) {
    return false;
  }

  *pKey = pOldest->key;
  return true;
}

/* Caller holds the cache lock. */
static bool qcostFindDbKeyLocked(const char *dbFName, SQCostCacheKey *pKey) {
  void *pIter = taosHashIterate(g_qcostCache, NULL);
  while (pIter != NULL) {
    SQCostCacheEntry *pEntry = pIter;
    if (strcmp(pEntry->key.dbFName, dbFName) == 0) {
      *pKey = pEntry->key;
      taosHashCancelIterate(g_qcostCache, pIter);
      return true;
    }
    pIter = taosHashIterate(g_qcostCache, pIter);
  }

  return false;
}

bool qcostGetVgroupStats(const char *dbFName, int32_t vgId, SQCostVgroupStats *pOut) {
  if (pOut == NULL || !qcostEnsureInit()) {
    return false;
  }

  SQCostCacheKey key = {0};
  if (qcostMakeKey(dbFName, vgId, &key) != TSDB_CODE_SUCCESS) {
    return false;
  }

  if (taosThreadMutexLock(&g_qcostLock) != 0) {
    return false;
  }

  bool              found = false;
  SQCostCacheEntry *pEntry = taosHashGet(g_qcostCache, &key, sizeof(key));
  if (pEntry != NULL) {
    int64_t now = taosGetTimestampMs();
    if (pEntry->stats.updatedAtMs > 0 && now - pEntry->stats.updatedAtMs <= QCOST_CACHE_TTL_MS) {
      *pOut = pEntry->stats;
      pEntry->lastAccessMs = now;
      found = true;
    } else {
      taosHashRemove(g_qcostCache, &key, sizeof(key));
    }
  }

  (void)taosThreadMutexUnlock(&g_qcostLock);
  return found;
}

int32_t qcostPutVgroupStats(const char *dbFName, const SQCostVgroupStats *pStats) {
  if (pStats == NULL || !qcostEnsureInit()) {
    return TSDB_CODE_INVALID_PARA;
  }

  SQCostCacheKey key = {0};
  int32_t        code = qcostMakeKey(dbFName, pStats->vgId, &key);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  SQCostCacheEntry entry = {0};
  entry.key = key;
  entry.stats = *pStats;
  entry.lastAccessMs = taosGetTimestampMs();
  if (entry.stats.updatedAtMs <= 0) {
    entry.stats.updatedAtMs = entry.lastAccessMs;
  }

  if (taosThreadMutexLock(&g_qcostLock) != 0) {
    return TSDB_CODE_INVALID_PARA;
  }

  SQCostCacheEntry *pExisting = taosHashGet(g_qcostCache, &key, sizeof(key));
  if (pExisting != NULL) {
    *pExisting = entry;
  } else {
    if (taosHashGetSize(g_qcostCache) >= QCOST_CACHE_CAPACITY) {
      SQCostCacheKey oldest = {0};
      if (qcostFindOldestLocked(&oldest)) {
        taosHashRemove(g_qcostCache, &oldest, sizeof(oldest));
      }
    }

    if (taosHashPut(g_qcostCache, &key, sizeof(key), &entry, sizeof(entry)) != 0) {
      code = terrno;
    }
  }

  (void)taosThreadMutexUnlock(&g_qcostLock);
  return code;
}

void qcostInvalidateVgroupStats(const char *dbFName, int32_t vgId) {
  if (!qcostEnsureInit()) {
    return;
  }

  SQCostCacheKey key = {0};
  if (qcostMakeKey(dbFName, vgId, &key) != TSDB_CODE_SUCCESS) {
    return;
  }

  if (taosThreadMutexLock(&g_qcostLock) != 0) {
    return;
  }
  taosHashRemove(g_qcostCache, &key, sizeof(key));
  (void)taosThreadMutexUnlock(&g_qcostLock);
}

void qcostInvalidateDbStats(const char *dbFName) {
  if (dbFName == NULL || dbFName[0] == '\0' || !qcostEnsureInit()) {
    return;
  }

  if (taosThreadMutexLock(&g_qcostLock) != 0) {
    return;
  }

  SQCostCacheKey key = {0};
  while (qcostFindDbKeyLocked(dbFName, &key)) {
    if (taosHashRemove(g_qcostCache, &key, sizeof(key)) != 0) {
      break;
    }
    memset(&key, 0, sizeof(key));
  }

  (void)taosThreadMutexUnlock(&g_qcostLock);
}

void qcostClearStats(void) {
  if (!qcostEnsureInit()) {
    return;
  }

  if (taosThreadMutexLock(&g_qcostLock) != 0) {
    return;
  }
  taosHashClear(g_qcostCache);
  (void)taosThreadMutexUnlock(&g_qcostLock);
}

int32_t qcostStatsSize(void) {
  if (!qcostEnsureInit()) {
    return 0;
  }

  if (taosThreadMutexLock(&g_qcostLock) != 0) {
    return 0;
  }
  int32_t size = (int32_t)taosHashGetSize(g_qcostCache);
  (void)taosThreadMutexUnlock(&g_qcostLock);
  return size;
}
