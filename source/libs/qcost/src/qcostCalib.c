/*
 * Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 *
 * This program is free software: you can use, redistribute, and/or modify
 * it under the terms of the GNU Affero General Public License, version 3
 * or later ("AGPL"), as published by the Free Software Foundation.
 *
 * This program is distributed in the hope that it will be useful, but WITHOUT
 * ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or FITNESS
 * FOR A PARTICULAR PURPOSE.  See the GNU Affero General Public License for more
 * details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program. If not, see <http://www.gnu.org/licenses/>.
 */

/*
 * Same-process calibration written by a manual EXPLAIN ANALYZE.
 *
 * The cache is deliberately separate from the vgroup statistics cache: different key, different
 * TTL, different capacity and a different lifecycle. It stores only measurements supplied by the
 * caller; it never starts a query or samples one by itself.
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

#define QCOST_CALIB_CAPACITY 1024
#define QCOST_CALIB_TTL_MS   (24 * 60 * 60 * 1000LL)
#define QCOST_CALIB_SAMPLES  8

typedef struct {
  uint64_t querySignature;
  uint64_t planFingerprint;
  uint64_t dataEpoch;
  uint64_t envFingerprint;
  int32_t  opType;
} SQCostCalibKey;

typedef struct {
  SQCostCalibKey         key;
  SQCostCalibrationSample samples[QCOST_CALIB_SAMPLES];
  int32_t                sampleCount;
  int32_t                nextSample;
  int64_t                lastAccessMs;
} SQCostCalibEntry;

static TdThreadOnce g_calibOnce = PTHREAD_ONCE_INIT;
static TdThreadMutex g_calibLock;
static SHashObj     *g_calibCache = NULL;
static bool          g_calibReady = false;

static void qcostCalibInitOnce(void) {
  if (taosThreadMutexInit(&g_calibLock, NULL) != 0) {
    return;
  }
  g_calibCache = taosHashInit(QCOST_CALIB_CAPACITY, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true,
                              HASH_ENTRY_LOCK);
  if (g_calibCache == NULL) {
    (void)taosThreadMutexDestroy(&g_calibLock);
    return;
  }
  g_calibReady = true;
}

static bool qcostCalibEnsureInit(void) {
  (void)taosThreadOnce(&g_calibOnce, qcostCalibInitOnce);
  return g_calibReady;
}

static uint64_t qcostFnv1a(const void *pData, size_t len, uint64_t hash) {
  const uint8_t *p = (const uint8_t *)pData;
  for (size_t i = 0; i < len; ++i) {
    hash ^= p[i];
    hash *= 1099511628211ULL;
  }
  return hash;
}

uint64_t qcostFingerprintText(const char *text) {
  uint64_t hash = 1469598103934665603ULL;
  if (text != NULL) {
    hash = qcostFnv1a(text, strlen(text), hash);
  }
  return hash;
}

uint64_t qcostQuerySignature(const char *sql) {
  uint64_t hash = 1469598103934665603ULL;
  if (sql == NULL) {
    return hash;
  }

  /*
   * A trailing semicolon and surrounding whitespace are statement separators, not part of the
   * query. Folding them keeps "explain analyze select ...;" keyed like the same SELECT sent
   * without the separator.
   */
  const char *end = sql + strlen(sql);
  while (end > sql && (end[-1] == ' ' || end[-1] == '\t' || end[-1] == '\r' || end[-1] == '\n' ||
                       end[-1] == ';')) {
    --end;
  }

  const char *p = sql;
  bool        pendingSpace = false;
  bool        suppressSpace = false;
  bool        emittedAny = false;
  while (p < end) {
    char c = *p;

    if (c == '-' && p[1] == '-') {
      p += 2;
      while (*p != '\0' && *p != '\n') ++p;
      pendingSpace = true;
      continue;
    }
    if (c == '/' && p[1] == '*') {
      p += 2;
      while (*p != '\0' && !(p[0] == '*' && p[1] == '/')) ++p;
      if (*p != '\0') p += 2;
      pendingSpace = true;
      continue;
    }

    if (c == ' ' || c == '\t' || c == '\r' || c == '\n') {
      pendingSpace = true;
      ++p;
      continue;
    }

    if (c == '\'' || c == '"') {
      char quote = c;
      if (pendingSpace && !suppressSpace && emittedAny) {
        const char space = ' ';
        hash = qcostFnv1a(&space, 1, hash);
      }
      pendingSpace = false;
      suppressSpace = false;
      emittedAny = true;
      hash = qcostFnv1a(&quote, 1, hash);
      const char placeholder = '?';
      hash = qcostFnv1a(&placeholder, 1, hash);
      hash = qcostFnv1a(&quote, 1, hash);
      ++p;
      while (*p != '\0') {
        if (*p == '\\' && p[1] != '\0') {
          p += 2;
          continue;
        }
        if (*p == quote) {
          if (p[1] == quote) {
            p += 2;
            continue;
          }
          ++p;
          break;
        }
        ++p;
      }
      continue;
    }

    if (c == '`') {
      if (pendingSpace && !suppressSpace && emittedAny) {
        const char space = ' ';
        hash = qcostFnv1a(&space, 1, hash);
      }
      pendingSpace = false;
      suppressSpace = false;
      emittedAny = true;
      hash = qcostFnv1a(p, 1, hash);
      ++p;
      while (*p != '\0' && *p != '`') {
        char id = *p;
        if (id >= 'A' && id <= 'Z') id = (char)(id - 'A' + 'a');
        hash = qcostFnv1a(&id, 1, hash);
        ++p;
      }
      if (*p == '`') {
        hash = qcostFnv1a(p, 1, hash);
        ++p;
      }
      continue;
    }

    bool token = (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_' ||
                 c == '$';
    if (!token) {
      /* Punctuation binds tightly: whitespace around it is irrelevant. */
      pendingSpace = false;
      emittedAny = true;
      hash = qcostFnv1a(&c, 1, hash);
      suppressSpace = true;
      ++p;
      continue;
    }

    if (pendingSpace && !suppressSpace && emittedAny) {
      const char space = ' ';
      hash = qcostFnv1a(&space, 1, hash);
    }
    pendingSpace = false;
    suppressSpace = false;
    emittedAny = true;

    if (c >= '0' && c <= '9') {
      const char zero = '0';
      hash = qcostFnv1a(&zero, 1, hash);
      while ((*p >= '0' && *p <= '9') || *p == '.' || *p == 'e' || *p == 'E' || *p == '+' || *p == '-') {
        ++p;
      }
      continue;
    }

    if (c >= 'A' && c <= 'Z') {
      c = (char)(c - 'A' + 'a');
    }
    hash = qcostFnv1a(&c, 1, hash);
    ++p;
  }
  return hash;
}

uint64_t qcostExplainQuerySignature(const char *sql) {
  if (sql == NULL) {
    return qcostQuerySignature(NULL);
  }

  const char *p = sql;
  while (*p == ' ' || *p == '\t' || *p == '\r' || *p == '\n') ++p;
  if (0 == strncasecmp(p, "explain", 7)) {
    p += 7;
    for (;;) {
      while (*p == ' ' || *p == '\t' || *p == '\r' || *p == '\n') ++p;
      const char *pWord = p;
      while (*p != '\0' && *p != ' ' && *p != '\t' && *p != '\r' && *p != '\n') {
        ++p;
      }
      size_t len = (size_t)(p - pWord);
      if (len == 0) {
        break;
      }
      if ((len == 6 && 0 == strncasecmp(pWord, "select", 6)) ||
          (len == 4 && 0 == strncasecmp(pWord, "with", 4)) ||
          (len == 6 && 0 == strncasecmp(pWord, "insert", 6)) ||
          (len == 6 && 0 == strncasecmp(pWord, "delete", 6)) ||
          (len == 6 && 0 == strncasecmp(pWord, "update", 6))) {
        p = pWord;
        break;
      }
    }
  }
  return qcostQuerySignature(p);
}

uint64_t qcostEnvironmentFingerprint(const char *version, int32_t queryThreads, int32_t taskCap,
                                     bool localBlockExchange) {
  uint64_t hash = 1469598103934665603ULL;
  if (version != NULL) {
    hash = qcostFnv1a(version, strlen(version), hash);
  }
  hash = qcostFnv1a(&queryThreads, sizeof(queryThreads), hash);
  hash = qcostFnv1a(&taskCap, sizeof(taskCap), hash);
  const int8_t handoff = localBlockExchange ? 1 : 0;
  hash = qcostFnv1a(&handoff, sizeof(handoff), hash);
  return hash;
}

static bool qcostCalibMakeKey(uint64_t querySignature, uint64_t planFingerprint, uint64_t dataEpoch,
                              uint64_t envFingerprint, int32_t opType, SQCostCalibKey *pKey) {
  if (pKey == NULL || querySignature == 0) {
    return false;
  }
  *pKey = (SQCostCalibKey){.querySignature = querySignature,
                           .planFingerprint = planFingerprint,
                           .dataEpoch = dataEpoch,
                           .envFingerprint = envFingerprint,
                           .opType = opType};
  return true;
}

/* Caller holds the lock. Returns the oldest key when the cache is at capacity. */
static bool qcostCalibFindOldestLocked(SQCostCalibKey *pKey) {
  SQCostCalibEntry *pOldest = NULL;
  void             *pIter = taosHashIterate(g_calibCache, NULL);
  while (pIter != NULL) {
    SQCostCalibEntry *pEntry = pIter;
    if (pOldest == NULL || pEntry->lastAccessMs < pOldest->lastAccessMs) {
      pOldest = pEntry;
    }
    pIter = taosHashIterate(g_calibCache, pIter);
  }
  if (pOldest == NULL) {
    return false;
  }
  *pKey = pOldest->key;
  return true;
}

int32_t qcostPutCalibration(uint64_t querySignature, uint64_t planFingerprint, uint64_t dataEpoch,
                            uint64_t envFingerprint, const SQCostCalibrationSample *pSample) {
  if (pSample == NULL || !qcostCalibEnsureInit()) {
    return TSDB_CODE_INVALID_PARA;
  }

  SQCostCalibKey key = {0};
  if (!qcostCalibMakeKey(querySignature, planFingerprint, dataEpoch, envFingerprint, pSample->opType, &key)) {
    return TSDB_CODE_INVALID_PARA;
  }

  if (taosThreadMutexLock(&g_calibLock) != 0) {
    return TSDB_CODE_QRY_TASK_CTX_NOT_EXIST;
  }
  int32_t code = TSDB_CODE_SUCCESS;
  int64_t now = taosGetTimestampMs();

  if (taosHashGetSize(g_calibCache) >= QCOST_CALIB_CAPACITY) {
    if (taosHashGet(g_calibCache, &key, sizeof(key)) == NULL) {
      SQCostCalibKey oldest = {0};
      if (qcostCalibFindOldestLocked(&oldest)) {
        taosHashRemove(g_calibCache, &oldest, sizeof(oldest));
      }
    }
  }

  SQCostCalibEntry *pEntry = taosHashGet(g_calibCache, &key, sizeof(key));
  if (pEntry == NULL) {
    SQCostCalibEntry entry = {.key = key, .lastAccessMs = now};
    entry.samples[0] = *pSample;
    entry.sampleCount = 1;
    entry.nextSample = 1;
    code = taosHashPut(g_calibCache, &key, sizeof(key), &entry, sizeof(entry));
  } else {
    pEntry->samples[pEntry->nextSample] = *pSample;
    pEntry->nextSample = (pEntry->nextSample + 1) % QCOST_CALIB_SAMPLES;
    if (pEntry->sampleCount < QCOST_CALIB_SAMPLES) {
      ++pEntry->sampleCount;
    }
    pEntry->lastAccessMs = now;
  }

  (void)taosThreadMutexUnlock(&g_calibLock);
  return code == TSDB_CODE_DUP_KEY ? TSDB_CODE_SUCCESS : code;
}

static double qcostMedianDouble(double *pValues, int32_t count) {
  for (int32_t i = 1; i < count; ++i) {
    double value = pValues[i];
    int32_t j = i - 1;
    while (j >= 0 && pValues[j] > value) {
      pValues[j + 1] = pValues[j];
      --j;
    }
    pValues[j + 1] = value;
  }
  return count <= 0 ? 0.0 : pValues[count / 2];
}

static int64_t qcostMedianInt64(int64_t *pValues, int32_t count) {
  for (int32_t i = 1; i < count; ++i) {
    int64_t value = pValues[i];
    int32_t j = i - 1;
    while (j >= 0 && pValues[j] > value) {
      pValues[j + 1] = pValues[j];
      --j;
    }
    pValues[j + 1] = value;
  }
  return count <= 0 ? 0 : pValues[count / 2];
}

bool qcostGetCalibration(uint64_t querySignature, uint64_t planFingerprint, uint64_t dataEpoch,
                         uint64_t envFingerprint, int32_t opType, SQCostCalibration *pOut) {
  if (pOut == NULL || !qcostCalibEnsureInit()) {
    return false;
  }
  SQCostCalibKey key = {0};
  if (!qcostCalibMakeKey(querySignature, planFingerprint, dataEpoch, envFingerprint, opType, &key)) {
    return false;
  }
  if (taosThreadMutexLock(&g_calibLock) != 0) {
    return false;
  }

  bool              found = false;
  SQCostCalibEntry *pEntry = taosHashGet(g_calibCache, &key, sizeof(key));
  int64_t           now = taosGetTimestampMs();
  if (pEntry != NULL) {
    if (now - pEntry->lastAccessMs > QCOST_CALIB_TTL_MS || pEntry->sampleCount <= 0) {
      taosHashRemove(g_calibCache, &key, sizeof(key));
    } else {
      double  perRow[QCOST_CALIB_SAMPLES];
      double  selectivity[QCOST_CALIB_SAMPLES];
      double  startup[QCOST_CALIB_SAMPLES];
      double  wait[QCOST_CALIB_SAMPLES];
      int64_t rows[QCOST_CALIB_SAMPLES];
      int32_t count = pEntry->sampleCount;
      for (int32_t i = 0; i < count; ++i) {
        perRow[i] = pEntry->samples[i].usPerInputRow;
        selectivity[i] = pEntry->samples[i].selectivity;
        startup[i] = pEntry->samples[i].startupUs;
        wait[i] = pEntry->samples[i].waitRatio;
        rows[i] = pEntry->samples[i].inputRows;
      }
      pOut->usPerInputRow = qcostMedianDouble(perRow, count);
      pOut->selectivity = qcostMedianDouble(selectivity, count);
      pOut->startupUs = qcostMedianDouble(startup, count);
      pOut->waitRatio = qcostMedianDouble(wait, count);
      pOut->inputRows = qcostMedianInt64(rows, count);
      pOut->sampleCount = count;
      pEntry->lastAccessMs = now;
      found = true;
    }
  }

  (void)taosThreadMutexUnlock(&g_calibLock);
  return found;
}

void qcostInvalidateCalibration(uint64_t querySignature) {
  if (querySignature == 0 || !qcostCalibEnsureInit()) {
    return;
  }
  if (taosThreadMutexLock(&g_calibLock) != 0) {
    return;
  }
  SArray *pKeys = taosArrayInit(8, sizeof(SQCostCalibKey));
  if (pKeys != NULL) {
    void *pIter = taosHashIterate(g_calibCache, NULL);
    while (pIter != NULL) {
      SQCostCalibEntry *pEntry = pIter;
      if (pEntry->key.querySignature == querySignature) {
        taosArrayPush(pKeys, &pEntry->key);
      }
      pIter = taosHashIterate(g_calibCache, pIter);
    }
    for (int32_t i = 0; i < taosArrayGetSize(pKeys); ++i) {
      SQCostCalibKey *pKey = taosArrayGet(pKeys, i);
      taosHashRemove(g_calibCache, pKey, sizeof(*pKey));
    }
    taosArrayDestroy(pKeys);
  }
  (void)taosThreadMutexUnlock(&g_calibLock);
}

void qcostClearCalibrations(void) {
  if (!qcostCalibEnsureInit()) {
    return;
  }
  if (taosThreadMutexLock(&g_calibLock) != 0) {
    return;
  }
  taosHashClear(g_calibCache);
  (void)taosThreadMutexUnlock(&g_calibLock);
}

int32_t qcostCalibrationSize(void) {
  if (!qcostCalibEnsureInit()) {
    return 0;
  }
  if (taosThreadMutexLock(&g_calibLock) != 0) {
    return 0;
  }
  int32_t size = (int32_t)taosHashGetSize(g_calibCache);
  (void)taosThreadMutexUnlock(&g_calibLock);
  return size;
}
