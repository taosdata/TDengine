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

#define ALLOW_FORBID_FUNC

#include "tconv.h"
#include "osEnv.h"
#include "osString.h"
#include "osTime.h"
#include "thash.h"

#define CONV_MAX_NUM 512

// Upper bound on the number of converter slot arrays kept resident. It does
// NOT limit charset names: an SConvInfo is allocated once per charset and kept
// for the process lifetime, because callers hold SConvInfo* without any
// release API (connection options, plan decoding). What LRU reclaims is the
// slot array behind an entry; it is rebuilt on the next borrow. Slots inside a
// pool are opened lazily, because each iconv handle allocates ~32KB inside
// glibc -- pre-opening all 2*CONV_MAX_NUM of them per charset is what made the
// old "10 charsets" cap expensive.
static SHashObj *gConvInfo = NULL;

// Serializes cache creation, lookup, insertion, pool open/close and teardown.
// It prevents taosConvDestroy from freeing the hash while taosConvInit or a
// pool rebuild accesses it; it does not make teardown safe while callers hold
// or use a converter context.
static int32_t gConvLock = 0;

// Entries whose slot array is currently allocated. Guarded by gConvLock.
static int32_t gConvOpenPools = 0;

// A full scan found every resident pool busy. A release that can make a
// pool idle, or opening another pool, invalidates that observation.
static int32_t gConvAllBusy = 0;

static inline void taosConvPoolSetState(SConvInfo *info, int32_t state) {
  (void)atomic_exchange_32(&info->state, state);
}

// M2C: Mbs --> Ucs4
// C2M: Ucs4--> Mbs

// Closes every opened handle and frees both slot arrays. Slots are opened
// lazily, so most are NULL and skipped.
static void taosConvSlotsFree(SConvInfo *info) {
#ifndef DISALLOW_NCHAR_WITHOUT_ICONV
  for (int32_t type = 0; type < CM_NUM; ++type) {
    if (info->gConv[type] == NULL) {
      continue;
    }
    for (int32_t i = 0; i < info->openCount[type]; ++i) {
      if (info->gConv[type][i].conv != NULL) {
        (void)iconv_close(info->gConv[type][i].conv);
      }
    }
    taosMemFree(info->gConv[type]);
    info->gConv[type] = NULL;
  }

  info->freeList[M2C] = NULL;
  info->freeList[C2M] = NULL;
  info->retryList[M2C] = NULL;
  info->retryList[C2M] = NULL;
  info->openCount[M2C] = 0;
  info->openCount[C2M] = 0;
#else
  (void)info;
#endif
}

// Hash-entry free callback. Also runs on a local entry that never reached the
// hash, so it only releases the slots: the resident-pool counter is owned by
// taosConvPoolOpen/taosConvPoolClose.
static void taosConvDestroyInner(void *arg) {
#ifndef DISALLOW_NCHAR_WITHOUT_ICONV
  SConvInfo *info = (SConvInfo *)arg;
  if (info == NULL) {
    return;
  }
  taosConvSlotsFree(info);

  info->gConvMaxNum[M2C] = -1;
  info->gConvMaxNum[C2M] = -1;
#endif
}

static void taosConvLock(void) {
  for (uint32_t i = 1; atomic_val_compare_exchange_32(&gConvLock, 0, 1) != 0;
       ++i) {
    if (i % 1000 == 0) {
      uInfo("haven't acquired converter cache lock after spinning %u times", i);
      (void)sched_yield();
    }
  }
}

static void taosConvUnlock(void) { (void)atomic_exchange_32(&gConvLock, 0); }

// Allocates an empty slot array; slots are opened on first borrow. Caller holds
// gConvLock.
static int32_t taosConvPoolOpen(SConvInfo *info) {
  // A process-wide pool can be built and reclaimed by different queries.
  SConv *m2c = taosMemCalloc(CONV_MAX_NUM, sizeof(SConv));
  if (m2c == NULL) {
    return TSDB_CODE_OUT_OF_MEMORY;
  }

  SConv *c2m = taosMemCalloc(CONV_MAX_NUM, sizeof(SConv));
  if (c2m == NULL) {
    taosMemFree(m2c);
    return TSDB_CODE_OUT_OF_MEMORY;
  }

  info->gConv[M2C] = m2c;
  info->gConv[C2M] = c2m;
  info->gConvMaxNum[M2C] = CONV_MAX_NUM;
  info->gConvMaxNum[C2M] = CONV_MAX_NUM;
  info->freeList[M2C] = NULL;
  info->freeList[C2M] = NULL;
  info->retryList[M2C] = NULL;
  info->retryList[C2M] = NULL;
  info->openCount[M2C] = 0;
  info->openCount[C2M] = 0;
  info->freeLock = 0;
  taosConvPoolSetState(info, CONV_POOL_READY);
  (void)atomic_add_fetch_32(&gConvOpenPools, 1);
  return TSDB_CODE_SUCCESS;
}

// Caller holds gConvLock and verified that no slot is borrowed.
static void taosConvPoolClose(SConvInfo *info) {
  taosConvSlotsFree(info);

  info->gConvMaxNum[M2C] = 0;
  info->gConvMaxNum[C2M] = 0;
  taosConvPoolSetState(info, CONV_POOL_EMPTY);
  (void)atomic_sub_fetch_32(&gConvOpenPools, 1);
}

// No slot is borrowed or about to be. A borrower claims a slot (convUsed)
// before reading the pool state, so a non-zero counter also covers the window
// between claiming a slot and reading its handle.
static bool taosConvPoolIdle(SConvInfo *info) {
  return taosConvLoad32(&info->convUsed[M2C]) == 0 &&
         taosConvLoad32(&info->convUsed[C2M]) == 0;
}

// Reclaims one pool. Returns false when the entry could not be reclaimed, in
// which case the caller leaves it resident (a temporary budget overshoot).
static bool taosConvPoolEvict(SConvInfo *info) {
  bool evicted = false;

  if (taosConvLoad32(&info->state) == CONV_POOL_READY &&
      taosConvPoolIdle(info)) {
    // Close the door before re-checking: a borrower claims a slot, then reads
    // the state. Both sides use seq_cst atomics, so the two store/load pairs
    // cannot both pass -- either we see convUsed != 0 or it sees CLOSING.
    taosConvPoolSetState(info, CONV_POOL_CLOSING);
    if (taosConvPoolIdle(info)) {
      taosConvPoolClose(info);
      evicted = true;
    } else {
      taosConvPoolSetState(info, CONV_POOL_READY);
    }
  }
  return evicted;
}

static inline bool taosConvOverBudget(void) {
  int32_t budget = atomic_load_32(&tsCharsetCacheSize);
  return budget > 0 && atomic_load_32(&gConvOpenPools) > budget;
}

// Caller holds gConvLock. Evicts least-recently-used idle pools until the
// resident count fits the configured budget. `keep` is the entry just built,
// which must not be reclaimed immediately.
static void taosConvEvictOverBudget(const SConvInfo *keep) {
  // Publish before scanning so a concurrent last release can clear the hint.
  // A scan that skips a newly opened pool cannot prove all pools are busy.
  (void)atomic_exchange_32(&gConvAllBusy, keep == NULL);
  while (taosConvOverBudget()) {
    SConvInfo *victim = NULL;
    SConvInfo *entry = NULL;
    void      *iter = NULL;

    while ((entry = (SConvInfo *)taosHashIterate(gConvInfo, iter)) != NULL) {
      iter = entry;
      if (entry == keep) {
        continue;
      }
      if (taosConvLoad32(&entry->state) != CONV_POOL_READY) {
        continue;
      }
      if (!taosConvPoolIdle(entry)) {
        continue;
      }
      if (victim == NULL ||
          atomic_load_64(&entry->lastUse) <
              atomic_load_64(&victim->lastUse)) {
        victim = entry;
      }
    }

    if (victim == NULL) {
      return;
    }
    if (!taosConvPoolEvict(victim)) {
      break;
    }
  }
  (void)atomic_exchange_32(&gConvAllBusy, 0);
}

int32_t taosConvEnsurePool(SConvInfo *info) {
#ifndef DISALLOW_NCHAR_WITHOUT_ICONV
  if (info == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return terrno;
  }

  int32_t code = TSDB_CODE_SUCCESS;

  taosConvLock();
  // Pool open/close and CLOSING are serialized by this lock; a borrower that
  // saw CLOSING waits here and re-checks after the evictor finishes.
  if (taosConvLoad32(&info->state) != CONV_POOL_READY) {
    code = taosConvPoolOpen(info);
    if (code == TSDB_CODE_SUCCESS) {
      atomic_store_64(&info->lastUse, taosGetTimestampUs());
      taosConvEvictOverBudget(info);
    }
  }
  taosConvUnlock();

  if (code != TSDB_CODE_SUCCESS) {
    terrno = code;
  }
  return code;
#else
  terrno = TSDB_CODE_APP_ERROR;
  return terrno;
#endif
}

// Reclaims pools left resident by a temporary budget overshoot: the budget may
// have been lowered at runtime, or many pools were simultaneously in use and no
// open/rebuild has happened since they were released. Called on the release
// path; the unlocked read is only a fast path, so a stale value merely delays
// reclaim until the next release.
void taosConvReleaseClaim(SConvInfo *info, ConvType type) {
#ifndef DISALLOW_NCHAR_WITHOUT_ICONV
  int32_t remaining = atomic_sub_fetch_32(&info->convUsed[type], 1);
  if (!taosConvOverBudget()) {
    // The budget may later shrink again while this pool is still idle.
    if (remaining == 0 && taosConvLoad32(&gConvAllBusy)) {
      (void)atomic_exchange_32(&gConvAllBusy, 0);
    }
    return;
  }
  bool busy = remaining > 0 ||
              taosConvLoad32(&info->convUsed[type == M2C ? C2M : M2C]) > 0;
  if (busy && taosConvLoad32(&gConvAllBusy)) {
    return;
  }
  taosConvLock();
  if (!busy || !taosConvLoad32(&gConvAllBusy)) {
    taosConvEvictOverBudget(NULL);
  }
  taosConvUnlock();
#endif
}

#ifndef DISALLOW_NCHAR_WITHOUT_ICONV
// Validate the spelling before iconv can silently discard punctuation or
// unknown modifiers. Keep the conversion options in the key.
static bool taosConvCharsetKey(const char *charset, char *key) {
  if (charset == NULL || *charset == '\0' ||
      strlen(charset) >= TD_CHARSET_LEN) {
    return false;
  }
  size_t i = 0;
  bool compound = false;
  for (; charset[i] != '\0'; ++i) {
    char c = charset[i];
    if (c == '/' && (charset[i + 1] == '/' || charset[i + 1] == '\0')) {
      break;
    }
    if (c >= 'a' && c <= 'z') c -= 'a' - 'A';
    if (c == '/') {
      if (i == 0 || compound) return false;
      compound = true;
    } else if (!(c >= 'A' && c <= 'Z') && !(c >= '0' && c <= '9') &&
               c != '-' && c != '_' && c != '.' && c != ':') {
      return false;
    }
    key[i] = c;
  }
  if (i == 0) return false;

  bool ignore = false;
  bool translit = false;
  const char *p = charset + i;
  while (*p != '\0') {
    if (*p != '/' && *p != ',') return false;
    ++p;
    if (*p == '/') ++p;
    if (*p == '\0') break;
    if (strncasecmp(p, "IGNORE", 6) == 0) {
      ignore = true;
      p += 6;
    } else if (strncasecmp(p, "TRANSLIT", 8) == 0) {
      translit = true;
      p += 8;
    } else {
      return false;
    }
  }
  // Use one spelling for each option set, including on libiconv targets.
  const char *suffix = translit ? "//TRANSLIT" : "";
  const char *errors = ignore ? "//IGNORE" : "";
  size_t suffixLen = strlen(suffix);
  size_t errorsLen = strlen(errors);
  if (i + suffixLen + errorsLen >= TD_CHARSET_LEN) return false;
  memcpy(key + i, suffix, suffixLen);
  memcpy(key + i + suffixLen, errors, errorsLen + 1);
  return true;
}
#endif

void *taosConvInit(const char *charset) {
#ifndef DISALLOW_NCHAR_WITHOUT_ICONV
  char csKey[TD_CHARSET_LEN];
  if (!taosConvCharsetKey(charset, csKey)) {
    terrno = TSDB_CODE_INVALID_PARA;
    return NULL;
  }
  size_t keyLen = strlen(csKey);
  void *conv = NULL;

  // Hash entries and table storage outlive the query that creates them.
  bool poolEnabled = false;
  bool randomErrors = false;
  (void)poolEnabled;
  (void)randomErrors;
  taosSaveDisableMemPoolUsage(poolEnabled, randomErrors);
  taosConvLock();

  if (gConvInfo == NULL) {
    gConvInfo = taosHashInit(0, MurmurHash3_32, false, HASH_NO_LOCK);
    if (gConvInfo == NULL) {
      goto END;
    }
    taosHashSetFreeFp(gConvInfo, taosConvDestroyInner);
  }

  SConvInfo *entry = taosHashGet(gConvInfo, csKey, keyLen);
  if (entry != NULL) {
    atomic_store_64(&entry->lastUse, taosGetTimestampUs());
    conv = entry;
    goto END;
  }

  SConvInfo info = {0};
  tstrncpy(info.charset, csKey, sizeof(info.charset));
  info.state = CONV_POOL_EMPTY;
  atomic_store_64(&info.lastUse, taosGetTimestampUs());

  int32_t code = taosConvPoolOpen(&info);
  if (code != TSDB_CODE_SUCCESS) {
    terrno = code;
    goto END;
  }

  // Prove both directions and seed slot 0 with the probe handles: an unknown
  // charset still fails here instead of on first use, and the remaining slots
  // open on demand.
  iconv_t m2c = iconv_open(DEFAULT_UNICODE_ENCODEC, csKey);
  if ((iconv_t)-1 == m2c) {
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
    goto FAILED;
  }
  iconv_t c2m = iconv_open(csKey, DEFAULT_UNICODE_ENCODEC);
  if ((iconv_t)-1 == c2m) {
    (void)iconv_close(m2c);
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
    goto FAILED;
  }
  info.gConv[M2C][0].conv = m2c;
  info.gConv[C2M][0].conv = c2m;
  // Seed the idle list with the probe handles so the first borrow reuses them
  // instead of re-opening slot 0 (which would leak the probe). openCount is 1
  // because slot 0 is already open.
  info.freeList[M2C] = &info.gConv[M2C][0];
  info.freeList[C2M] = &info.gConv[C2M][0];
  info.openCount[M2C] = 1;
  info.openCount[C2M] = 1;

  code = taosHashPut(gConvInfo, csKey, keyLen, &info, sizeof(info));
  if (code != TSDB_CODE_SUCCESS) {
    terrno = code;
    goto FAILED;
  }

  conv = taosHashGet(gConvInfo, csKey, keyLen);
  taosConvEvictOverBudget(conv);
  goto END;

FAILED:
  // taosHashPut only copies what it stored, so this local structure still owns
  // its slots.
  taosConvPoolClose(&info);

END:
  taosConvUnlock();
  taosRestoreEnableMemPoolUsage(poolEnabled, randomErrors);
  return conv;
#else
  return NULL;
#endif
}

#ifdef BUILD_TEST_SEAM
int32_t taosConvEntryCount(void) {
  taosConvLock();
  int32_t count = taosHashGetSize(gConvInfo);
  taosConvUnlock();
  return count;
}

int32_t taosConvOpenPoolCount(void) {
#ifndef DISALLOW_NCHAR_WITHOUT_ICONV
  return atomic_load_32(&gConvOpenPools);
#else
  return 0;
#endif
}
#endif

void taosConvDestroy() {
#ifndef DISALLOW_NCHAR_WITHOUT_ICONV
  // The caller must quiesce all conversion users and charset-context owners
  // before cleanup. This lock only serializes teardown with taosConvInit.
  bool poolEnabled = false;
  bool randomErrors = false;
  (void)poolEnabled;
  (void)randomErrors;
  taosSaveDisableMemPoolUsage(poolEnabled, randomErrors);
  taosConvLock();
  taosHashCleanup(gConvInfo);
  gConvInfo = NULL;
  (void)atomic_exchange_32(&gConvAllBusy, 0);
  (void)atomic_exchange_32(&gConvOpenPools, 0);
  taosConvUnlock();
  taosRestoreEnableMemPoolUsage(poolEnabled, randomErrors);
#endif
}
