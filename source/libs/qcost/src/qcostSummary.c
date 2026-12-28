/*
 * Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 *
 * This program is free software: you can use, redistribute, and/or modify
 * it under the terms of the GNU Affero General Public License, version 3
 * or later, as published by the Free Software Foundation.
 *
 * This program is distributed in the hope that it will be useful, but WITHOUT ANY WARRANTY;
 * without even the implied warranty of MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.
 */

/*
 * Long-lived metadata summaries used by the stage planner.
 *
 * These are not query-result measurements: they describe a vnode, a super table or a normal table
 * and the dimensions that can divide its data. They therefore refresh on catalog/table-list/block
 * version changes rather than on a short TTL. Capacity is bounded with LRU so a client that visits
 * many databases cannot grow the cache without limit.
 *
 * The cache is intentionally independent from the catalog's schema cache and from the vgroup stats
 * cache: it has its own hash, mutex and invalidation entry points, and it never requests metadata
 * itself.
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

#define QCOST_SUMMARY_CAPACITY 4096

static TdThreadOnce   g_qcostSummaryOnce = PTHREAD_ONCE_INIT;
static TdThreadMutex  g_qcostSummaryLock;
static SHashObj      *g_qcostSummaryCache = NULL;
static bool           g_qcostSummaryReady = false;

static void qcostSummaryInitOnce(void) {
  if (taosThreadMutexInit(&g_qcostSummaryLock, NULL) != 0) {
    return;
  }

  g_qcostSummaryCache = taosHashInit(QCOST_SUMMARY_CAPACITY,
                                     taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_ENTRY_LOCK);
  if (g_qcostSummaryCache == NULL) {
    (void)taosThreadMutexDestroy(&g_qcostSummaryLock);
    return;
  }

  g_qcostSummaryReady = true;
}

static bool qcostSummaryEnsureInit(void) {
  (void)taosThreadOnce(&g_qcostSummaryOnce, qcostSummaryInitOnce);
  return g_qcostSummaryReady;
}

static bool qcostSummaryScopeValid(int32_t scope) {
  return scope == QCOST_SUMMARY_SCOPE_VNODE || scope == QCOST_SUMMARY_SCOPE_SUPERTABLE ||
         scope == QCOST_SUMMARY_SCOPE_TABLE;
}

static int32_t qcostMakeSummaryKey(const char *dbFName, uint64_t tableId, int32_t vgId, int32_t scope,
                                   SQCostSummaryKey *pKey) {
  if (dbFName == NULL || dbFName[0] == '\0' || pKey == NULL || !qcostSummaryScopeValid(scope)) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (scope == QCOST_SUMMARY_SCOPE_VNODE) {
    if (vgId <= 0) {
      return TSDB_CODE_INVALID_PARA;
    }
  } else if (tableId == 0) {
    return TSDB_CODE_INVALID_PARA;
  }

  memset(pKey, 0, sizeof(*pKey));
  tstrncpy(pKey->dbFName, dbFName, sizeof(pKey->dbFName));
  pKey->tableId = tableId;
  pKey->vgId = vgId;
  pKey->scope = scope;
  return TSDB_CODE_SUCCESS;
}

/* Caller holds the cache lock. */
static bool qcostSummaryFindOldestLocked(SQCostSummaryKey *pKey) {
  SQCostSummaryEntry *pOldest = NULL;
  void               *pIter = taosHashIterate(g_qcostSummaryCache, NULL);
  while (pIter != NULL) {
    SQCostSummaryEntry *pEntry = pIter;
    if (pOldest == NULL || pEntry->lastAccessMs < pOldest->lastAccessMs) {
      pOldest = pEntry;
    }
    pIter = taosHashIterate(g_qcostSummaryCache, pIter);
  }
  if (pOldest == NULL) {
    return false;
  }
  *pKey = pOldest->key;
  return true;
}

static bool qcostSummaryVersionNotOlder(const SQCostSummary *pNew, const SQCostSummary *pOld) {
  // Unknown versions (0) are treated as absent, not as older: a preprocess snapshot and a catalog
  // response may fill different fields for the same object.
  if (pNew->catalogEpoch != 0 && pNew->catalogEpoch < pOld->catalogEpoch) {
    return false;
  }
  if (pNew->tableListVersion != 0 && pNew->tableListVersion < pOld->tableListVersion) {
    return false;
  }
  if (pNew->blockVersion != 0 && pNew->blockVersion < pOld->blockVersion) {
    return false;
  }
  return true;
}

int32_t qcostPutSummary(const char *dbFName, const SQCostSummary *pSummary) {
  if (pSummary == NULL || !qcostSummaryEnsureInit()) {
    return TSDB_CODE_INVALID_PARA;
  }

  SQCostSummaryKey key = {0};
  int32_t          code = qcostMakeSummaryKey(dbFName, pSummary->tableId, pSummary->vgId, pSummary->scope, &key);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  SQCostSummaryEntry entry = {0};
  entry.key = key;
  entry.summary = *pSummary;
  if (entry.summary.numOfDimensions < 0) {
    entry.summary.numOfDimensions = 0;
  }
  if (entry.summary.numOfDimensions > QCOST_SUMMARY_MAX_DIMENSIONS) {
    entry.summary.numOfDimensions = QCOST_SUMMARY_MAX_DIMENSIONS;
  }
  entry.lastAccessMs = taosGetTimestampMs();
  if (entry.summary.updatedAtMs <= 0) {
    entry.summary.updatedAtMs = entry.lastAccessMs;
  }

  if (taosThreadMutexLock(&g_qcostSummaryLock) != 0) {
    return TSDB_CODE_INVALID_PARA;
  }

  SQCostSummaryEntry *pExisting = taosHashGet(g_qcostSummaryCache, &key, sizeof(key));
  if (pExisting != NULL) {
    if (!qcostSummaryVersionNotOlder(&entry.summary, &pExisting->summary)) {
      (void)taosThreadMutexUnlock(&g_qcostSummaryLock);
      return TSDB_CODE_SUCCESS;
    }
    *pExisting = entry;
  } else {
    if (taosHashGetSize(g_qcostSummaryCache) >= QCOST_SUMMARY_CAPACITY) {
      SQCostSummaryKey oldest = {0};
      if (qcostSummaryFindOldestLocked(&oldest)) {
        taosHashRemove(g_qcostSummaryCache, &oldest, sizeof(oldest));
      }
    }
    if (taosHashPut(g_qcostSummaryCache, &key, sizeof(key), &entry, sizeof(entry)) != 0) {
      code = terrno;
    }
  }

  (void)taosThreadMutexUnlock(&g_qcostSummaryLock);
  return code;
}

bool qcostGetSummary(const char *dbFName, uint64_t tableId, int32_t vgId, int32_t scope,
                     SQCostSummary *pOut) {
  if (pOut == NULL || !qcostSummaryEnsureInit()) {
    return false;
  }

  SQCostSummaryKey key = {0};
  if (qcostMakeSummaryKey(dbFName, tableId, vgId, scope, &key) != TSDB_CODE_SUCCESS) {
    return false;
  }

  if (taosThreadMutexLock(&g_qcostSummaryLock) != 0) {
    return false;
  }

  bool                found = false;
  SQCostSummaryEntry *pEntry = taosHashGet(g_qcostSummaryCache, &key, sizeof(key));
  if (pEntry != NULL) {
    *pOut = pEntry->summary;
    pEntry->lastAccessMs = taosGetTimestampMs();
    found = true;
  }

  (void)taosThreadMutexUnlock(&g_qcostSummaryLock);
  return found;
}

void qcostInvalidateSummary(const char *dbFName, uint64_t tableId, int32_t vgId, int32_t scope) {
  if (!qcostSummaryEnsureInit()) {
    return;
  }

  SQCostSummaryKey key = {0};
  if (qcostMakeSummaryKey(dbFName, tableId, vgId, scope, &key) != TSDB_CODE_SUCCESS) {
    return;
  }

  if (taosThreadMutexLock(&g_qcostSummaryLock) != 0) {
    return;
  }
  taosHashRemove(g_qcostSummaryCache, &key, sizeof(key));
  (void)taosThreadMutexUnlock(&g_qcostSummaryLock);
}

/* Caller holds the cache lock. Removes every entry matching db + tableId (or db only). Collecting
 * first is required: mutating the hash while the iterate cursor is alive can skip the entry that
 * shifts into the freed slot. */
static void qcostSummaryRemoveMatchingLocked(const char *dbFName, uint64_t tableId, bool useTableId) {
  int32_t           capacity = (int32_t)taosHashGetSize(g_qcostSummaryCache);
  SQCostSummaryKey *pKeys = NULL;
  if (capacity > 0) {
    pKeys = taosMemoryCalloc(capacity, sizeof(*pKeys));
    if (pKeys == NULL) {
      return;
    }
  }

  int32_t count = 0;
  void   *pIter = taosHashIterate(g_qcostSummaryCache, NULL);
  while (pIter != NULL && count < capacity) {
    SQCostSummaryEntry *pEntry = pIter;
    bool matches = strcmp(pEntry->key.dbFName, dbFName) == 0 &&
                   (!useTableId || pEntry->key.tableId == tableId);
    if (matches) {
      pKeys[count++] = pEntry->key;
    }
    pIter = taosHashIterate(g_qcostSummaryCache, pIter);
  }
  if (pIter != NULL) {
    taosHashCancelIterate(g_qcostSummaryCache, pIter);
  }

  for (int32_t i = 0; i < count; ++i) {
    taosHashRemove(g_qcostSummaryCache, &pKeys[i], sizeof(pKeys[i]));
  }
  taosMemoryFree(pKeys);
}

void qcostInvalidateTableSummaries(const char *dbFName, uint64_t tableId) {
  if (dbFName == NULL || dbFName[0] == '\0' || tableId == 0 || !qcostSummaryEnsureInit()) {
    return;
  }

  if (taosThreadMutexLock(&g_qcostSummaryLock) != 0) {
    return;
  }
  qcostSummaryRemoveMatchingLocked(dbFName, tableId, true);
  (void)taosThreadMutexUnlock(&g_qcostSummaryLock);
}

void qcostInvalidateDbSummaries(const char *dbFName) {
  if (dbFName == NULL || dbFName[0] == '\0' || !qcostSummaryEnsureInit()) {
    return;
  }

  if (taosThreadMutexLock(&g_qcostSummaryLock) != 0) {
    return;
  }
  qcostSummaryRemoveMatchingLocked(dbFName, 0, false);
  (void)taosThreadMutexUnlock(&g_qcostSummaryLock);
}

void qcostClearSummaries(void) {
  if (!qcostSummaryEnsureInit()) {
    return;
  }

  if (taosThreadMutexLock(&g_qcostSummaryLock) != 0) {
    return;
  }
  taosHashClear(g_qcostSummaryCache);
  (void)taosThreadMutexUnlock(&g_qcostSummaryLock);
}

int32_t qcostSummarySize(void) {
  if (!qcostSummaryEnsureInit()) {
    return 0;
  }

  if (taosThreadMutexLock(&g_qcostSummaryLock) != 0) {
    return 0;
  }
  int32_t size = (int32_t)taosHashGetSize(g_qcostSummaryCache);
  (void)taosThreadMutexUnlock(&g_qcostSummaryLock);
  return size;
}

const SQCostDimensionStats *qcostSummaryGetDimension(const SQCostSummary *pSummary, int32_t dimension) {
  if (pSummary == NULL || dimension < 0 || dimension >= QCOST_DIM__COUNT) {
    return NULL;
  }
  int32_t count = pSummary->numOfDimensions;
  if (count < 0) {
    count = 0;
  }
  if (count > QCOST_SUMMARY_MAX_DIMENSIONS) {
    count = QCOST_SUMMARY_MAX_DIMENSIONS;
  }
  for (int32_t i = 0; i < count; ++i) {
    if (pSummary->dimensions[i].dimension == dimension) {
      return &pSummary->dimensions[i];
    }
  }
  return NULL;
}

bool qcostSummarySetDimension(SQCostSummary *pSummary, const SQCostDimensionStats *pStats) {
  if (pSummary == NULL || pStats == NULL || pStats->dimension < 0 || pStats->dimension >= QCOST_DIM__COUNT) {
    return false;
  }

  int32_t count = pSummary->numOfDimensions;
  if (count < 0) {
    count = 0;
  }
  if (count > QCOST_SUMMARY_MAX_DIMENSIONS) {
    count = QCOST_SUMMARY_MAX_DIMENSIONS;
  }
  for (int32_t i = 0; i < count; ++i) {
    if (pSummary->dimensions[i].dimension == pStats->dimension) {
      pSummary->dimensions[i] = *pStats;
      pSummary->numOfDimensions = count;
      return true;
    }
  }
  if (count >= QCOST_SUMMARY_MAX_DIMENSIONS) {
    return false;
  }
  pSummary->dimensions[count] = *pStats;
  pSummary->numOfDimensions = count + 1;
  return true;
}
