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

#include "meta.h"
#include "tdTestSeam.h"

#define TAG_FILTER_RES_KEY_LEN  32
#define META_CACHE_BASE_BUCKET  1024
#define META_CACHE_STATS_BUCKET 16

// (uid , suid) : child table
// (uid,     0) : normal table
// (suid, suid) : super table
typedef struct SMetaCacheEntry SMetaCacheEntry;
struct SMetaCacheEntry {
  SMetaCacheEntry* next;
  SMetaInfo        info;
};

typedef struct SMetaStbStatsEntry {
  struct SMetaStbStatsEntry* next;
  SMetaStbStats              info;
} SMetaStbStatsEntry;

typedef struct STagFilterResEntry {
  SHashObj *set;    // the set of md5 digest, extracted from the serialized tag query condition
  uint32_t hitTimes;  // queried times for current super table
} STagFilterResEntry;

typedef struct STagCondFilterEntry {
  SArray*   pColIds;   // SArray<col_id_t>
  SHashObj* set;       // SHashObj<digest, SArray<uid>>
  int64_t   warmingGeneration;
  uint32_t  hitTimes;  // queried times for current tag filter condition
  bool      prewarmed;
  bool      warming;
  bool      skipWarmup;
} STagCondFilterEntry;

#define STABLE_TAG_FILTER_WARMUP_MAX_BYTES (2 * 1024 * 1024)
// Yield the vnode meta read lock periodically while rebuilding large maps.
#define STABLE_TAG_FILTER_WARMUP_BATCH_TABLES (8 * 1024)

typedef struct STagConds {
  SHashObj* set;       // SHashObj<tagColIdStr, STagCondFilterEntry>
  uint32_t  hitTimes;  // queried times for current super table
  uint32_t  numTagDataEntries; // total num of tag data entries in this stable
} STagConds;

struct SMetaCache {
  // child, normal, super, table entry cache
  struct SEntryCache {
    int32_t           nEntry;
    int32_t           nBucket;
    SMetaCacheEntry** aBucket;
  } sEntryCache;

  // stable stats cache
  struct SStbStatsCache {
    int32_t              nEntry;
    int32_t              nBucket;
    SMetaStbStatsEntry** aBucket;
  } sStbStatsCache;

  // query cache
  struct STagFilterResCache {
    TdThreadMutex lock;
    uint32_t      accTimes;
    SHashObj*     pTableEntry;
    SLRUCache*    pUidResCache;
  } sTagFilterResCache;

  // cache table list for tag filter conditions
  // that match format "tag1 = v1 AND tag2 = v2 AND ..."
  struct SStableTagFilterResCache {
    TdThreadRwlock rwlock;
    SHashObj*      pTableEntry;  // HashObj<suid, STagConds>
    // access times
    uint64_t       accTimes;
    // hit times
    uint64_t       hitTimes;
    // total num of tag data entries in all stables
    uint32_t       numTagDataEntries;
  } sStableTagFilterResCache;

  struct STbGroupResCache {
    TdThreadMutex lock;
    uint32_t      accTimes;
    SHashObj*     pTableEntry;
    SLRUCache*    pResCache;
  } STbGroupResCache;

  struct STbRefDbCache {
    TdThreadMutex lock;
    SHashObj*     pStbRefs;       // key: suid, value: SHashObj<dbName, refTimes>
    SHashObj*     pStbExtSources; // key: suid, value: SHashObj<sourceName, 0>
  } STbRefDbCache;
};

static void entryCacheClose(SMeta* pMeta) {
  if (pMeta->pCache) {
    // close entry cache
    for (int32_t iBucket = 0; iBucket < pMeta->pCache->sEntryCache.nBucket; iBucket++) {
      SMetaCacheEntry* pEntry = pMeta->pCache->sEntryCache.aBucket[iBucket];
      while (pEntry) {
        SMetaCacheEntry* tEntry = pEntry->next;
        taosMemoryFree(pEntry);
        pEntry = tEntry;
      }
    }
    taosMemoryFree(pMeta->pCache->sEntryCache.aBucket);
  }
}

static void statsCacheClose(SMeta* pMeta) {
  if (pMeta->pCache) {
    // close entry cache
    for (int32_t iBucket = 0; iBucket < pMeta->pCache->sStbStatsCache.nBucket; iBucket++) {
      SMetaStbStatsEntry* pEntry = pMeta->pCache->sStbStatsCache.aBucket[iBucket];
      while (pEntry) {
        SMetaStbStatsEntry* tEntry = pEntry->next;
        taosMemoryFree(pEntry);
        pEntry = tEntry;
      }
    }
    taosMemoryFree(pMeta->pCache->sStbStatsCache.aBucket);
  }
}

static void freeCacheEntryFp(void* param) {
  STagFilterResEntry** p = param;
  taosHashCleanup((*p)->set);
  taosMemoryFreeClear(*p);
}

static void freeTagFilterEntryFp(void* param) {
  STagCondFilterEntry** p = param;
  if (p == NULL || *p == NULL) {
    return;
  }
  taosArrayDestroy((*p)->pColIds);
  taosHashCleanup((*p)->set);
  taosMemoryFreeClear(*p);
}

static void freeTagCondsFp(void* param) {
  STagConds** p = param;
  if (p == NULL || *p == NULL) {
    return;
  }
  taosHashCleanup((*p)->set);
  taosMemoryFreeClear(*p);
}

static void freeRefDbFp(void* param) {
  SHashObj** p = param;
  taosHashCleanup(*p);
  *p = NULL;
}

int32_t metaCacheOpen(SMeta* pMeta) {
  int32_t code = 0;
  int32_t lino;

  pMeta->pCache = (SMetaCache*)taosMemoryCalloc(1, sizeof(SMetaCache));
  if (pMeta->pCache == NULL) {
    TSDB_CHECK_CODE(code = terrno, lino, _exit);
  }

  // open entry cache
  pMeta->pCache->sEntryCache.nEntry = 0;
  pMeta->pCache->sEntryCache.nBucket = META_CACHE_BASE_BUCKET;
  pMeta->pCache->sEntryCache.aBucket =
      (SMetaCacheEntry**)taosMemoryCalloc(pMeta->pCache->sEntryCache.nBucket, sizeof(SMetaCacheEntry*));
  if (pMeta->pCache->sEntryCache.aBucket == NULL) {
    TSDB_CHECK_CODE(code = terrno, lino, _exit);
  }

  // open stats cache
  pMeta->pCache->sStbStatsCache.nEntry = 0;
  pMeta->pCache->sStbStatsCache.nBucket = META_CACHE_STATS_BUCKET;
  pMeta->pCache->sStbStatsCache.aBucket =
      (SMetaStbStatsEntry**)taosMemoryCalloc(pMeta->pCache->sStbStatsCache.nBucket, sizeof(SMetaStbStatsEntry*));
  if (pMeta->pCache->sStbStatsCache.aBucket == NULL) {
    TSDB_CHECK_CODE(code = terrno, lino, _exit);
  }

  // open tag filter cache
  pMeta->pCache->sTagFilterResCache.pUidResCache = taosLRUCacheInit(5 * 1024 * 1024, -1, 0.5);
  if (pMeta->pCache->sTagFilterResCache.pUidResCache == NULL) {
    TSDB_CHECK_CODE(code = terrno, lino, _exit);
  }

  pMeta->pCache->sTagFilterResCache.accTimes = 0;
  pMeta->pCache->sTagFilterResCache.pTableEntry =
      taosHashInit(1024, taosGetDefaultHashFunction(TSDB_DATA_TYPE_VARCHAR), false, HASH_NO_LOCK);
  if (pMeta->pCache->sTagFilterResCache.pTableEntry == NULL) {
    TSDB_CHECK_CODE(code = terrno, lino, _exit);
  }

  taosHashSetFreeFp(pMeta->pCache->sTagFilterResCache.pTableEntry, freeCacheEntryFp);
  (void)taosThreadMutexInit(&pMeta->pCache->sTagFilterResCache.lock, NULL);

  // open stable tag filter cache
  pMeta->pCache->sStableTagFilterResCache.accTimes = 0;
  pMeta->pCache->sStableTagFilterResCache.numTagDataEntries = 0;
  pMeta->pCache->sStableTagFilterResCache.pTableEntry =
    taosHashInit(1024,
      taosGetDefaultHashFunction(TSDB_DATA_TYPE_VARCHAR), false, HASH_NO_LOCK);
  if (pMeta->pCache->sStableTagFilterResCache.pTableEntry == NULL) {
    TSDB_CHECK_CODE(code = terrno, lino, _exit);
  }
  taosHashSetFreeFp(
    pMeta->pCache->sStableTagFilterResCache.pTableEntry, freeTagCondsFp);

  TAOS_UNUSED(taosThreadRwlockInit(
    &pMeta->pCache->sStableTagFilterResCache.rwlock, NULL));

  // open group res cache
  pMeta->pCache->STbGroupResCache.pResCache = taosLRUCacheInit(5 * 1024 * 1024, -1, 0.5);
  if (pMeta->pCache->STbGroupResCache.pResCache == NULL) {
    TSDB_CHECK_CODE(code = terrno, lino, _exit);
  }

  pMeta->pCache->STbGroupResCache.accTimes = 0;
  pMeta->pCache->STbGroupResCache.pTableEntry =
      taosHashInit(1024, taosGetDefaultHashFunction(TSDB_DATA_TYPE_VARCHAR), false, HASH_NO_LOCK);
  if (pMeta->pCache->STbGroupResCache.pTableEntry == NULL) {
    TSDB_CHECK_CODE(code = terrno, lino, _exit);
  }

  taosHashSetFreeFp(pMeta->pCache->STbGroupResCache.pTableEntry, freeCacheEntryFp);
  (void)taosThreadMutexInit(&pMeta->pCache->STbGroupResCache.lock, NULL);

  // open ref db cache
  pMeta->pCache->STbRefDbCache.pStbRefs =
      taosHashInit(1024, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
  QUERY_CHECK_NULL(pMeta->pCache->STbRefDbCache.pStbRefs, code, lino, _exit, terrno);

  taosHashSetFreeFp(pMeta->pCache->STbRefDbCache.pStbRefs, freeRefDbFp);

  pMeta->pCache->STbRefDbCache.pStbExtSources =
      taosHashInit(1024, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
  QUERY_CHECK_NULL(pMeta->pCache->STbRefDbCache.pStbExtSources, code, lino, _exit, terrno);
  taosHashSetFreeFp(pMeta->pCache->STbRefDbCache.pStbExtSources, freeRefDbFp);

  (void)taosThreadMutexInit(&pMeta->pCache->STbRefDbCache.lock, NULL);


_exit:
  if (code) {
    metaError("vgId:%d, %s failed at %s:%d since %s", TD_VID(pMeta->pVnode), __func__, __FILE__, lino, tstrerror(code));
    metaCacheClose(pMeta);
  } else {
    metaDebug("vgId:%d, %s success", TD_VID(pMeta->pVnode), __func__);
  }
  return code;
}

void metaCacheClose(SMeta* pMeta) {
  if (pMeta->pCache) {
    entryCacheClose(pMeta);
    statsCacheClose(pMeta);

    taosHashClear(pMeta->pCache->sTagFilterResCache.pTableEntry);
    taosLRUCacheCleanup(pMeta->pCache->sTagFilterResCache.pUidResCache);
    (void)taosThreadMutexDestroy(&pMeta->pCache->sTagFilterResCache.lock);
    taosHashCleanup(pMeta->pCache->sTagFilterResCache.pTableEntry);

    (void)taosThreadRwlockDestroy(&pMeta->pCache->sStableTagFilterResCache.rwlock);
    taosHashCleanup(pMeta->pCache->sStableTagFilterResCache.pTableEntry);

    taosHashClear(pMeta->pCache->STbGroupResCache.pTableEntry);
    taosLRUCacheCleanup(pMeta->pCache->STbGroupResCache.pResCache);
    (void)taosThreadMutexDestroy(&pMeta->pCache->STbGroupResCache.lock);
    taosHashCleanup(pMeta->pCache->STbGroupResCache.pTableEntry);

    taosHashClear(pMeta->pCache->STbRefDbCache.pStbRefs);
    taosHashClear(pMeta->pCache->STbRefDbCache.pStbExtSources);
    (void)taosThreadMutexDestroy(&pMeta->pCache->STbRefDbCache.lock);
    taosHashCleanup(pMeta->pCache->STbRefDbCache.pStbRefs);
    taosHashCleanup(pMeta->pCache->STbRefDbCache.pStbExtSources);

    taosMemoryFree(pMeta->pCache);
    pMeta->pCache = NULL;
  }
}

// Drop the content of every cache but keep the SMetaCache container and the locks, hash tables and LRU caches in it.
// Readers reach the tag filter, group and ref db caches through their own locks without pMeta->lock, so those objects
// must stay valid while the storage of a live SMeta is replaced (see metaCloseStorage()). The caller holds the write
// lock of pMeta->lock, which protects the entry cache and the stats cache; the other caches are cleared under their own
// locks (lock order: pMeta->lock first, then the cache lock, as everywhere else).
void metaCacheReset(SMeta* pMeta) {
  SMetaCache* pCache = pMeta->pCache;
  if (pCache == NULL) return;

  // entry cache
  for (int32_t iBucket = 0; iBucket < pCache->sEntryCache.nBucket; iBucket++) {
    SMetaCacheEntry* pEntry = pCache->sEntryCache.aBucket[iBucket];
    while (pEntry) {
      SMetaCacheEntry* tEntry = pEntry->next;
      taosMemoryFree(pEntry);
      pEntry = tEntry;
    }
    pCache->sEntryCache.aBucket[iBucket] = NULL;
  }
  pCache->sEntryCache.nEntry = 0;

  // stats cache
  for (int32_t iBucket = 0; iBucket < pCache->sStbStatsCache.nBucket; iBucket++) {
    SMetaStbStatsEntry* pEntry = pCache->sStbStatsCache.aBucket[iBucket];
    while (pEntry) {
      SMetaStbStatsEntry* tEntry = pEntry->next;
      taosMemoryFree(pEntry);
      pEntry = tEntry;
    }
    pCache->sStbStatsCache.aBucket[iBucket] = NULL;
  }
  pCache->sStbStatsCache.nEntry = 0;

  // tag filter result cache
  (void)taosThreadMutexLock(&pCache->sTagFilterResCache.lock);
  taosHashClear(pCache->sTagFilterResCache.pTableEntry);
  taosLRUCacheEraseUnrefEntries(pCache->sTagFilterResCache.pUidResCache);
  pCache->sTagFilterResCache.accTimes = 0;
  (void)taosThreadMutexUnlock(&pCache->sTagFilterResCache.lock);

  // stable tag filter cache
  (void)taosThreadRwlockWrlock(&pCache->sStableTagFilterResCache.rwlock);
  taosHashClear(pCache->sStableTagFilterResCache.pTableEntry);
  pCache->sStableTagFilterResCache.accTimes = 0;
  pCache->sStableTagFilterResCache.hitTimes = 0;
  pCache->sStableTagFilterResCache.numTagDataEntries = 0;
  (void)taosThreadRwlockUnlock(&pCache->sStableTagFilterResCache.rwlock);

  // group result cache
  (void)taosThreadMutexLock(&pCache->STbGroupResCache.lock);
  taosHashClear(pCache->STbGroupResCache.pTableEntry);
  taosLRUCacheEraseUnrefEntries(pCache->STbGroupResCache.pResCache);
  pCache->STbGroupResCache.accTimes = 0;
  (void)taosThreadMutexUnlock(&pCache->STbGroupResCache.lock);

  // ref db cache
  (void)taosThreadMutexLock(&pCache->STbRefDbCache.lock);
  taosHashClear(pCache->STbRefDbCache.pStbRefs);
  taosHashClear(pCache->STbRefDbCache.pStbExtSources);
  (void)taosThreadMutexUnlock(&pCache->STbRefDbCache.lock);
}

static void metaRehashCache(SMetaCache* pCache, int8_t expand) {
  int32_t code = 0;
  int32_t nBucket;

  if (expand) {
    nBucket = pCache->sEntryCache.nBucket * 2;
  } else {
    nBucket = pCache->sEntryCache.nBucket / 2;
  }

  SMetaCacheEntry** aBucket = (SMetaCacheEntry**)taosMemoryCalloc(nBucket, sizeof(SMetaCacheEntry*));
  if (aBucket == NULL) {
    return;
  }

  // rehash
  for (int32_t iBucket = 0; iBucket < pCache->sEntryCache.nBucket; iBucket++) {
    SMetaCacheEntry* pEntry = pCache->sEntryCache.aBucket[iBucket];

    while (pEntry) {
      SMetaCacheEntry* pTEntry = pEntry->next;

      pEntry->next = aBucket[TABS(pEntry->info.uid) % nBucket];
      aBucket[TABS(pEntry->info.uid) % nBucket] = pEntry;

      pEntry = pTEntry;
    }
  }

  // final set
  taosMemoryFree(pCache->sEntryCache.aBucket);
  pCache->sEntryCache.nBucket = nBucket;
  pCache->sEntryCache.aBucket = aBucket;
  return;
}

int32_t metaCacheUpsert(SMeta* pMeta, SMetaInfo* pInfo) {
  int32_t code = 0;

  // meta is wlocked for calling this func.

  // search
  SMetaCache*       pCache = pMeta->pCache;
  int32_t           iBucket = TABS(pInfo->uid) % pCache->sEntryCache.nBucket;
  SMetaCacheEntry** ppEntry = &pCache->sEntryCache.aBucket[iBucket];
  while (*ppEntry && (*ppEntry)->info.uid != pInfo->uid) {
    ppEntry = &(*ppEntry)->next;
  }

  if (*ppEntry) {  // update
    if (pInfo->suid != (*ppEntry)->info.suid) {
      metaError("meta/cache: suid should be same as the one in cache.");
      return TSDB_CODE_INVALID_PARA;
    }
    if (pInfo->version > (*ppEntry)->info.version) {
      (*ppEntry)->info.version = pInfo->version;
      (*ppEntry)->info.skmVer = pInfo->skmVer;
    }
  } else {  // insert
    if (pCache->sEntryCache.nEntry >= pCache->sEntryCache.nBucket) {
      metaRehashCache(pCache, 1);

      iBucket = TABS(pInfo->uid) % pCache->sEntryCache.nBucket;
    }

    SMetaCacheEntry* pEntryNew = (SMetaCacheEntry*)taosMemoryMalloc(sizeof(*pEntryNew));
    if (pEntryNew == NULL) {
      code = terrno;
      goto _exit;
    }

    pEntryNew->info = *pInfo;
    pEntryNew->next = pCache->sEntryCache.aBucket[iBucket];
    pCache->sEntryCache.aBucket[iBucket] = pEntryNew;
    pCache->sEntryCache.nEntry++;
  }

_exit:
  return code;
}

int32_t metaCacheDrop(SMeta* pMeta, int64_t uid) {
  int32_t code = 0;

  SMetaCache*       pCache = pMeta->pCache;
  int32_t           iBucket = TABS(uid) % pCache->sEntryCache.nBucket;
  SMetaCacheEntry** ppEntry = &pCache->sEntryCache.aBucket[iBucket];
  while (*ppEntry && (*ppEntry)->info.uid != uid) {
    ppEntry = &(*ppEntry)->next;
  }

  SMetaCacheEntry* pEntry = *ppEntry;
  if (pEntry) {
    *ppEntry = pEntry->next;
    taosMemoryFree(pEntry);
    pCache->sEntryCache.nEntry--;
    if (pCache->sEntryCache.nEntry < pCache->sEntryCache.nBucket / 4 &&
        pCache->sEntryCache.nBucket > META_CACHE_BASE_BUCKET) {
      metaRehashCache(pCache, 0);
    }
  } else {
    code = TSDB_CODE_NOT_FOUND;
  }

_exit:
  return code;
}

int32_t metaCacheGetForDiagnostics(SMeta* pMeta, int64_t uid, SMetaInfo* pInfo, bool* pTruncated) {
  enum { MAX_DIAGNOSTIC_CACHE_ENTRIES = 64 };
  if (pTruncated == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  *pTruncated = false;
  if (pMeta == NULL || pMeta->pCache == NULL || pInfo == NULL || uid == INT64_MIN) {
    return TSDB_CODE_INVALID_PARA;
  }
  SMetaCache* pCache = pMeta->pCache;
  if (pCache->sEntryCache.nBucket <= 0 || pCache->sEntryCache.aBucket == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t iBucket = TABS(uid) % pCache->sEntryCache.nBucket;
  SMetaCacheEntry* pEntry = pCache->sEntryCache.aBucket[iBucket];
  for (int32_t visited = 0; pEntry != NULL && visited < MAX_DIAGNOSTIC_CACHE_ENTRIES; ++visited) {
    if (pEntry->info.uid == uid) {
      *pInfo = pEntry->info;
      return TSDB_CODE_SUCCESS;
    }
    pEntry = pEntry->next;
  }
  *pTruncated = pEntry != NULL;
  return TSDB_CODE_NOT_FOUND;
}

int32_t metaCacheGet(SMeta* pMeta, int64_t uid, SMetaInfo* pInfo) {
  int32_t code = 0;

  SMetaCache*      pCache = pMeta->pCache;
  int32_t          iBucket = TABS(uid) % pCache->sEntryCache.nBucket;
  SMetaCacheEntry* pEntry = pCache->sEntryCache.aBucket[iBucket];

  while (pEntry && pEntry->info.uid != uid) {
    pEntry = pEntry->next;
  }

  if (pEntry) {
    if (pInfo) {
      *pInfo = pEntry->info;
    }
  } else {
    code = TSDB_CODE_NOT_FOUND;
  }

  return code;
}

static int32_t metaRehashStatsCache(SMetaCache* pCache, int8_t expand) {
  int32_t code = 0;
  int32_t nBucket;

  if (expand) {
    nBucket = pCache->sStbStatsCache.nBucket * 2;
  } else {
    nBucket = pCache->sStbStatsCache.nBucket / 2;
  }

  SMetaStbStatsEntry** aBucket = (SMetaStbStatsEntry**)taosMemoryCalloc(nBucket, sizeof(SMetaStbStatsEntry*));
  if (aBucket == NULL) {
    code = terrno;
    goto _exit;
  }

  // rehash
  for (int32_t iBucket = 0; iBucket < pCache->sStbStatsCache.nBucket; iBucket++) {
    SMetaStbStatsEntry* pEntry = pCache->sStbStatsCache.aBucket[iBucket];

    while (pEntry) {
      SMetaStbStatsEntry* pTEntry = pEntry->next;

      pEntry->next = aBucket[TABS(pEntry->info.uid) % nBucket];
      aBucket[TABS(pEntry->info.uid) % nBucket] = pEntry;

      pEntry = pTEntry;
    }
  }

  // final set
  taosMemoryFree(pCache->sStbStatsCache.aBucket);
  pCache->sStbStatsCache.nBucket = nBucket;
  pCache->sStbStatsCache.aBucket = aBucket;

_exit:
  return code;
}

int32_t metaStatsCacheUpsert(SMeta* pMeta, SMetaStbStats* pInfo) {
  int32_t code = 0;

  // meta is wlocked for calling this func.

  // search
  SMetaCache*          pCache = pMeta->pCache;
  int32_t              iBucket = TABS(pInfo->uid) % pCache->sStbStatsCache.nBucket;
  SMetaStbStatsEntry** ppEntry = &pCache->sStbStatsCache.aBucket[iBucket];
  while (*ppEntry && (*ppEntry)->info.uid != pInfo->uid) {
    ppEntry = &(*ppEntry)->next;
  }

  if (*ppEntry) {  // update
    (*ppEntry)->info.ctbNum = pInfo->ctbNum;
    (*ppEntry)->info.colNum = pInfo->colNum;
    (*ppEntry)->info.flags = pInfo->flags;
    (*ppEntry)->info.keep = pInfo->keep;
  } else {  // insert
    if (pCache->sStbStatsCache.nEntry >= pCache->sStbStatsCache.nBucket) {
      TAOS_UNUSED(metaRehashStatsCache(pCache, 1));
      iBucket = TABS(pInfo->uid) % pCache->sStbStatsCache.nBucket;
    }

    SMetaStbStatsEntry* pEntryNew = (SMetaStbStatsEntry*)taosMemoryMalloc(sizeof(*pEntryNew));
    if (pEntryNew == NULL) {
      code = terrno;
      goto _exit;
    }

    pEntryNew->info = *pInfo;
    pEntryNew->next = pCache->sStbStatsCache.aBucket[iBucket];
    pCache->sStbStatsCache.aBucket[iBucket] = pEntryNew;
    pCache->sStbStatsCache.nEntry++;
  }

_exit:
  return code;
}

int32_t metaStatsCacheDrop(SMeta* pMeta, int64_t uid) {
  int32_t code = 0;

  SMetaCache*          pCache = pMeta->pCache;
  int32_t              iBucket = TABS(uid) % pCache->sStbStatsCache.nBucket;
  SMetaStbStatsEntry** ppEntry = &pCache->sStbStatsCache.aBucket[iBucket];
  while (*ppEntry && (*ppEntry)->info.uid != uid) {
    ppEntry = &(*ppEntry)->next;
  }

  SMetaStbStatsEntry* pEntry = *ppEntry;
  if (pEntry) {
    *ppEntry = pEntry->next;
    taosMemoryFree(pEntry);
    pCache->sStbStatsCache.nEntry--;
    if (pCache->sStbStatsCache.nEntry < pCache->sStbStatsCache.nBucket / 4 &&
        pCache->sStbStatsCache.nBucket > META_CACHE_STATS_BUCKET) {
      TAOS_UNUSED(metaRehashStatsCache(pCache, 0));
    }
  } else {
    code = TSDB_CODE_NOT_FOUND;
  }

_exit:
  return code;
}

int32_t metaStatsCacheGet(SMeta* pMeta, int64_t uid, SMetaStbStats* pInfo) {
  int32_t code = TSDB_CODE_SUCCESS;

  SMetaCache*         pCache = pMeta->pCache;
  int32_t             iBucket = TABS(uid) % pCache->sStbStatsCache.nBucket;
  SMetaStbStatsEntry* pEntry = pCache->sStbStatsCache.aBucket[iBucket];

  while (pEntry && pEntry->info.uid != uid) {
    pEntry = pEntry->next;
  }

  if (pEntry) {
    if (pInfo) {
      *pInfo = pEntry->info;
    }
  } else {
    code = TSDB_CODE_NOT_FOUND;
  }

  return code;
}

static FORCE_INLINE void setMD5DigestInKey(uint64_t* pBuf, const char* key, int32_t keyLen) {
  memcpy(&pBuf[2], key, keyLen);
}

// the format of key:
// hash table address(8bytes) + suid(8bytes) + MD5 digest(16bytes)
static void initCacheKey(uint64_t* buf, const SHashObj* pHashMap, uint64_t suid, const char* key, int32_t keyLen) {
  buf[0] = (uint64_t)pHashMap;
  buf[1] = suid;
  setMD5DigestInKey(buf, key, keyLen);
}

int32_t metaGetCachedTableUidList(void* pVnode, tb_uid_t suid, const uint8_t* pKey, int32_t keyLen, SArray* pList1,
                                  bool* acquireRes) {
  SMeta*  pMeta = ((SVnode*)pVnode)->pMeta;
  int32_t vgId = TD_VID(pMeta->pVnode);

  // generate the composed key for LRU cache
  SLRUCache*     pCache = pMeta->pCache->sTagFilterResCache.pUidResCache;
  SHashObj*      pTableMap = pMeta->pCache->sTagFilterResCache.pTableEntry;
  TdThreadMutex* pLock = &pMeta->pCache->sTagFilterResCache.lock;

  *acquireRes = 0;
  uint64_t key[4];
  initCacheKey(key, pTableMap, suid, (const char*)pKey, keyLen);
  
  // void* tmp = NULL;
  // uint32_t len = 0;
  // (void)taosAscii2Hex((const char*)key, 32, &tmp, &len);
  // qDebug("metaGetCachedTableUidList %p %"PRId64" key: %s", pTableMap, suid, tmp);
  // taosMemoryFree(tmp);

  (void)taosThreadMutexLock(pLock);
  pMeta->pCache->sTagFilterResCache.accTimes += 1;

  LRUHandle* pHandle = taosLRUCacheLookup(pCache, key, TAG_FILTER_RES_KEY_LEN);
  if (pHandle == NULL) {
    (void)taosThreadMutexUnlock(pLock);
    return TSDB_CODE_SUCCESS;
  }

  // do some book mark work after acquiring the filter result from cache
  STagFilterResEntry** pEntry = taosHashGet(pTableMap, &suid, sizeof(uint64_t));
  if (NULL == pEntry) {
    metaError("meta/cache: pEntry should not be NULL.");
    // release the handle and the mutex: metaCacheReset() takes this mutex while a meta compact replaces the storage
    TAOS_UNUSED(taosLRUCacheRelease(pCache, pHandle, false));
    (void)taosThreadMutexUnlock(pLock);
    return TSDB_CODE_NOT_FOUND;
  }

  *acquireRes = 1;

  const char* p = taosLRUCacheValue(pCache, pHandle);
  int32_t     size = *(int32_t*)p;

  // set the result into the buffer
  if (taosArrayAddBatch(pList1, p + sizeof(int32_t), size) == NULL) {
    int32_t addCode = terrno;
    TAOS_UNUSED(taosLRUCacheRelease(pCache, pHandle, false));
    (void)taosThreadMutexUnlock(pLock);
    return addCode;
  }

  (*pEntry)->hitTimes += 1;

  uint32_t acc = pMeta->pCache->sTagFilterResCache.accTimes;
  if ((*pEntry)->hitTimes % 5000 == 0 && (*pEntry)->hitTimes > 0) {
    metaDebug("vgId:%d cache hit:%d, total acc:%d, rate:%.2f", vgId, (*pEntry)->hitTimes, acc,
             ((double)(*pEntry)->hitTimes) / acc);
  }

  bool ret = taosLRUCacheRelease(pCache, pHandle, false);

  // unlock meta
  (void)taosThreadMutexUnlock(pLock);
  return TSDB_CODE_SUCCESS;
}

static int32_t addCachedUidListToArray(SArray* pList, SHashObj* pSet, const uint8_t* pKey, int32_t keyLen,
                                       bool complete, bool* acquired);

int32_t metaStableTagFilterCacheGet(void* pVnode, tb_uid_t suid, const uint8_t* pTagCondKey, int32_t tagCondKeyLen,
                                    const uint8_t* pKey, int32_t keyLen, SArray* pList1, bool* acquireRes,
                                    bool* needWarmup, int64_t* pMissGeneration) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  bool    locked = false;
  SMeta*  pMeta = ((SVnode*)pVnode)->pMeta;
  int32_t vgId = TD_VID(pMeta->pVnode);
  *acquireRes = 0;
  if (needWarmup != NULL) {
    *needWarmup = false;
  }

  // generate the composed key for LRU cache
  SHashObj*       pTableMap = pMeta->pCache->sStableTagFilterResCache.pTableEntry;
  TdThreadRwlock* pRwlock = &pMeta->pCache->sStableTagFilterResCache.rwlock;

  code = taosThreadRwlockRdlock(pRwlock);
  TSDB_CHECK_CODE(code, lino, _end);
  locked = true;
  pMeta->pCache->sStableTagFilterResCache.accTimes += 1;

  STagConds** pTagConds =
    (STagConds**)taosHashGet(pTableMap, &suid, sizeof(tb_uid_t));
  if (pTagConds == NULL) {
    if (needWarmup != NULL) {
      *needWarmup = true;
    }
    goto _end;
  }

  STagCondFilterEntry** pFilterEntry = (STagCondFilterEntry**)taosHashGet(
    (*pTagConds)->set, pTagCondKey, tagCondKeyLen);
  if (pFilterEntry == NULL) {
    if (needWarmup != NULL) {
      *needWarmup = true;
    }
    goto _end;
  }

  if (metaHasPendingTxnEntries(pMeta)) {
    metaDebug("vgId:%d, suid:%" PRIu64 " bypass stable tag filter cache during pending transaction", vgId, suid);
    goto _end;
  }

  code = addCachedUidListToArray(pList1, (*pFilterEntry)->set, pKey, keyLen, (*pFilterEntry)->prewarmed, acquireRes);
  TSDB_CHECK_CODE(code, lino, _end);

  if (!*acquireRes) {
    if (needWarmup != NULL && !(*pFilterEntry)->prewarmed && !(*pFilterEntry)->warming &&
        !(*pFilterEntry)->skipWarmup) {
      *needWarmup = true;
    }
    goto _end;
  }

  // do some bookmark work after acquiring the filter result from cache
  (*pTagConds)->hitTimes += 1;
  (*pFilterEntry)->hitTimes += 1;
  uint64_t hit = ++pMeta->pCache->sStableTagFilterResCache.hitTimes;
  uint64_t acc = pMeta->pCache->sStableTagFilterResCache.accTimes;
  if ((*pTagConds)->hitTimes % 1000 == 0 && (*pTagConds)->hitTimes > 0) {
    metaDebug(
      "vgId:%d, suid:%" PRIu64 
      ", current stable cache hit:%" PRIu32 ", this tag condition hit:%" PRIu32
      ", total cache hit:%" PRIu64 ", acc:%" PRIu64 ", hit rate:%.2f%%",
      vgId, suid, (*pTagConds)->hitTimes, (*pFilterEntry)->hitTimes, hit, acc,
      ((double)hit / acc * 100));
  }

_end:
  if (code == TSDB_CODE_SUCCESS && !*acquireRes && pMissGeneration != NULL) {
    *pMissGeneration = atomic_load_64(&pMeta->tableEntryGen);
  }
  if (TSDB_CODE_SUCCESS != code) {
    metaError("vgId:%d, %s failed at %s:%d since %s",
      vgId, __func__, __FILE__, lino, tstrerror(code));
  }
  if (locked) {
    int32_t unlockCode = taosThreadRwlockUnlock(pRwlock);
    if (TSDB_CODE_SUCCESS != unlockCode) {
      metaError("vgId:%d, %s unlock failed at %s:%d since %s", vgId, __func__, __FILE__, lino, tstrerror(unlockCode));
      if (TSDB_CODE_SUCCESS == code) {
        code = unlockCode;
      }
    }
  }
  return code;
}

static void freeUidCachePayload(const void* key, size_t keyLen, void* value, void* ud) {
  (void)ud;
  if (value == NULL) {
    return;
  }

  const uint64_t* p = key;
  if (keyLen != sizeof(int64_t) * 4) {
    metaError("key length is invalid, length:%d, expect:%d", (int32_t)keyLen, (int32_t)sizeof(uint64_t) * 2);
    return;
  }

  SHashObj* pHashObj = (SHashObj*)p[0];

  STagFilterResEntry** pEntry = taosHashGet(pHashObj, &p[1], sizeof(uint64_t));

  if (pEntry != NULL && (*pEntry) != NULL) {
    int64_t st = taosGetTimestampUs();
    int32_t code = taosHashRemove((*pEntry)->set, &p[2], sizeof(uint64_t) * 2);
    if (code == TSDB_CODE_SUCCESS) {
      double el = (taosGetTimestampUs() - st) / 1000.0;
      metaDebug("clear items in meta-cache, remain cached item:%d, elapsed time:%.2fms", taosHashGetSize((*pEntry)->set),
               el);
    }
  }

  metaDebug("free uid cache payload in lru, suid: %" PRIu64
            " origin key:%" PRIu64 ",%" PRIu64,
            p[1], p[2], p[3]);
  taosMemoryFree(value);
}

static int32_t addNewEntry(SHashObj* pTableEntry, const void* pKey, int32_t keyLen, uint64_t suid) {
  int32_t             code = TSDB_CODE_SUCCESS;
  int32_t             lino = 0;
  STagFilterResEntry* p = taosMemoryMalloc(sizeof(STagFilterResEntry));
  TSDB_CHECK_NULL(p, code, lino, _end, terrno);

  p->hitTimes = 0;
  p->set = taosHashInit(1024, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_NO_LOCK);
  TSDB_CHECK_NULL(p->set, code, lino, _end, terrno);
  code = taosHashPut(p->set, pKey, keyLen, NULL, 0);
  TSDB_CHECK_CODE(code, lino, _end);
  code = taosHashPut(pTableEntry, &suid, sizeof(uint64_t), &p, POINTER_BYTES);
  TSDB_CHECK_CODE(code, lino, _end);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    metaError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    if (p != NULL) {
      if (p->set != NULL) {
        taosHashCleanup(p->set);
      }
      taosMemoryFree(p);
    }
  }
  return code;
}

// check both the payload size and selectivity ratio
int32_t metaUidFilterCachePut(void* pVnode, uint64_t suid, const void* pKey, int32_t keyLen, void* pPayload,
                              int32_t payloadLen, double selectivityRatio) {
  int32_t code = 0;
  SMeta*  pMeta = ((SVnode*)pVnode)->pMeta;
  int32_t vgId = TD_VID(pMeta->pVnode);

  if (selectivityRatio > tsSelectivityRatio) {
    metaDebug("vgId:%d, suid:%" PRIu64
              " failed to add to uid list cache, due to selectivity ratio %.2f less than threshold %.2f",
              vgId, suid, selectivityRatio, tsSelectivityRatio);
    taosMemoryFree(pPayload);
    return TSDB_CODE_SUCCESS;
  }

  if (payloadLen > tsTagFilterResCacheSize) {
    metaDebug("vgId:%d, suid:%" PRIu64
              " failed to add to uid list cache, due to payload length %d greater than threshold %d",
              vgId, suid, payloadLen, tsTagFilterResCacheSize);
    taosMemoryFree(pPayload);
    return TSDB_CODE_SUCCESS;
  }

  SLRUCache*     pCache = pMeta->pCache->sTagFilterResCache.pUidResCache;
  SHashObj*      pTableEntry = pMeta->pCache->sTagFilterResCache.pTableEntry;
  TdThreadMutex* pLock = &pMeta->pCache->sTagFilterResCache.lock;

  uint64_t key[4] = {0};
  initCacheKey(key, pTableEntry, suid, pKey, keyLen);

  // void* tmp = NULL;
  // uint32_t len = 0;
  // (void)taosAscii2Hex((const char*)key, 32, &tmp, &len);
  // qDebug("metaUidFilterCachePut %p %"PRId64" key: %s", pTableEntry, suid, tmp);
  // taosMemoryFree(tmp);

  (void)taosThreadMutexLock(pLock);
  STagFilterResEntry** pEntry = taosHashGet(pTableEntry, &suid, sizeof(uint64_t));
  if (pEntry == NULL) {
    code = addNewEntry(pTableEntry, pKey, keyLen, suid);
    if (code != TSDB_CODE_SUCCESS) {
      goto _end;
    }
  } else {  // check if it exists or not
    code = taosHashPut((*pEntry)->set, pKey, keyLen, NULL, 0);
    if (code == TSDB_CODE_DUP_KEY) {
      // we have already found the existed items, no need to added to cache anymore.
      (void)taosThreadMutexUnlock(pLock);
      return TSDB_CODE_DUP_KEY;
    }
    if (code != TSDB_CODE_SUCCESS) {
      goto _end;
    }
  }

  // add to cache.
  (void)taosLRUCacheInsert(pCache, key, TAG_FILTER_RES_KEY_LEN, pPayload, payloadLen, freeUidCachePayload, NULL, NULL,
                           TAOS_LRU_PRIORITY_LOW, NULL);
_end:
  (void)taosThreadMutexUnlock(pLock);
  metaDebug("vgId:%d, suid:%" PRIu64 " list cache added into cache, total:%d, tables:%d", vgId, suid,
            (int32_t)taosLRUCacheGetUsage(pCache), taosHashGetSize(pTableEntry));

  return code;
}

static void freeSArrayPtr(void* pp) {
  if (pp == NULL || *(SArray**)pp == NULL) {
    return;
  }

  SArray* pArray = *(SArray**)pp;
  taosArrayDestroy(pArray);
}

static int32_t addStableTagConds(SHashObj* pTableEntry, uint64_t suid, STagConds*** pppTagConds) {
  int32_t    code = TSDB_CODE_SUCCESS;
  int32_t    lino = 0;
  STagConds* pEntry = (STagConds*)taosMemoryCalloc(1, sizeof(STagConds));
  TSDB_CHECK_NULL(pEntry, code, lino, _end, terrno);

  pEntry->set = taosHashInit(1024, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_NO_LOCK);
  TSDB_CHECK_NULL(pEntry->set, code, lino, _end, terrno);
  taosHashSetFreeFp(pEntry->set, freeTagFilterEntryFp);

  code = taosHashPut(pTableEntry, &suid, sizeof(uint64_t), &pEntry, POINTER_BYTES);
  TSDB_CHECK_CODE(code, lino, _end);

  *pppTagConds = (STagConds**)taosHashGet(pTableEntry, &suid, sizeof(uint64_t));
  TSDB_CHECK_NULL(*pppTagConds, code, lino, _end, TSDB_CODE_NOT_FOUND);
  pEntry = NULL;

_end:
  freeTagCondsFp(&pEntry);
  return code;
}

static int32_t getOrAddStableTagConds(SHashObj* pTableEntry, uint64_t suid, STagConds*** pppTagConds) {
  *pppTagConds = (STagConds**)taosHashGet(pTableEntry, &suid, sizeof(uint64_t));
  if (*pppTagConds != NULL) {
    return TSDB_CODE_SUCCESS;
  }

  return addStableTagConds(pTableEntry, suid, pppTagConds);
}

static int32_t addStableTagCondFilterEntry(STagConds* pTagConds, const void* pTagCondKey, int32_t tagCondKeyLen,
                                           const SArray* pTagColIds, STagCondFilterEntry*** pppFilterEntry) {
  int32_t              code = TSDB_CODE_SUCCESS;
  int32_t              lino = 0;
  STagCondFilterEntry* pEntry = (STagCondFilterEntry*)taosMemoryCalloc(1, sizeof(STagCondFilterEntry));
  TSDB_CHECK_NULL(pEntry, code, lino, _end, terrno);

  pEntry->pColIds = taosArrayDup(pTagColIds, NULL);
  TSDB_CHECK_NULL(pEntry->pColIds, code, lino, _end, terrno);

  pEntry->set = taosHashInit(1024, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_NO_LOCK);
  TSDB_CHECK_NULL(pEntry->set, code, lino, _end, terrno);
  taosHashSetFreeFp(pEntry->set, freeSArrayPtr);

  code = taosHashPut(pTagConds->set, pTagCondKey, tagCondKeyLen, &pEntry, POINTER_BYTES);
  TSDB_CHECK_CODE(code, lino, _end);

  *pppFilterEntry = (STagCondFilterEntry**)taosHashGet(pTagConds->set, pTagCondKey, tagCondKeyLen);
  TSDB_CHECK_NULL(*pppFilterEntry, code, lino, _end, TSDB_CODE_NOT_FOUND);
  pEntry = NULL;

_end:
  freeTagFilterEntryFp(&pEntry);
  return code;
}

static int32_t getOrAddStableTagCondFilterEntry(STagConds* pTagConds, const void* pTagCondKey, int32_t tagCondKeyLen,
                                                const SArray* pTagColIds, STagCondFilterEntry*** pppFilterEntry) {
  *pppFilterEntry = (STagCondFilterEntry**)taosHashGet(pTagConds->set, pTagCondKey, tagCondKeyLen);
  if (*pppFilterEntry != NULL) {
    return TSDB_CODE_SUCCESS;
  }

  return addStableTagCondFilterEntry(pTagConds, pTagCondKey, tagCondKeyLen, pTagColIds, pppFilterEntry);
}

static int32_t addUidListToArray(SArray* pList, SArray* pUidArray) {
  if (pUidArray == NULL) {
    return TSDB_CODE_SUCCESS;
  }

  if (taosArrayGetSize(pUidArray) == 0) {
    return TSDB_CODE_SUCCESS;
  }

  return taosArrayAddBatch(pList, TARRAY_GET_ELEM(pUidArray, 0), taosArrayGetSize(pUidArray)) == NULL
             ? terrno
             : TSDB_CODE_SUCCESS;
}

static int32_t addCachedUidListToArray(SArray* pList, SHashObj* pSet, const uint8_t* pKey, int32_t keyLen,
                                       bool complete, bool* acquired) {
  SArray** ppUidArray = (SArray**)taosHashGet(pSet, pKey, keyLen);
  if (ppUidArray == NULL) {
    if (acquired != NULL) *acquired = complete;
    return TSDB_CODE_SUCCESS;
  }

  int32_t code = addUidListToArray(pList, *ppUidArray);
  if (code == TSDB_CODE_SUCCESS && acquired != NULL) {
    *acquired = true;
  }
  return code;
}

static int32_t calcDigestUidMapPayloadLen(SHashObj* pDigestUidMap, int64_t* pPayloadLen) {
  int32_t code = TSDB_CODE_SUCCESS;
  void*   pIter = taosHashIterate(pDigestUidMap, NULL);

  while (pIter != NULL) {
    size_t   keyLen = 0;
    SArray** ppUidArray = (SArray**)pIter;
    (void)taosHashGetKey(pIter, &keyLen);
    if (ppUidArray != NULL && *ppUidArray != NULL) {
      *pPayloadLen += (int64_t)keyLen + sizeof(SArray) + sizeof(int32_t) +
                      (int64_t)taosArrayGetSize(*ppUidArray) * sizeof(uint64_t);
    }

    pIter = taosHashIterate(pDigestUidMap, pIter);
  }

  return code;
}

static int32_t buildTagDataEntryKey(const SArray* pColIds, const STag* pTag, const SSchemaWrapper* pTagSchema,
                                   T_MD5_CTX* pContext);

static int32_t rebuildTagDigestUidMap(void* pVnode, uint64_t suid, const SArray* pTagColIds,
                                      int64_t generation, SHashObj** ppDigestUidMap) {
  int32_t      code = TSDB_CODE_SUCCESS;
  int32_t      lino = 0;
  SMetaReader  mr = {0};
  SMCtbCursor* pCur = NULL;
  SHashObj*    pDigestUidMap = NULL;
  SMeta*       pMeta = ((SVnode*)pVnode)->pMeta;
  int32_t      batchTables = 0;

  TSDB_CHECK_NULL(pTagColIds, code, lino, _end, TSDB_CODE_INVALID_PARA);

  pDigestUidMap = taosHashInit(1024, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_NO_LOCK);
  TSDB_CHECK_NULL(pDigestUidMap, code, lino, _end, terrno);
  taosHashSetFreeFp(pDigestUidMap, freeSArrayPtr);

  // The caller holds the metadata read lock when entering this function.
  _metaReaderInit(&mr, pVnode, META_READER_NOLOCK, NULL, 0);
  code = metaReaderGetTableEntryByUid(&mr, suid);
  TSDB_CHECK_CODE(code, lino, _end);

  pCur = metaOpenCtbCursor(pVnode, suid, 0, 0);
  TSDB_CHECK_NULL(pCur, code, lino, _end, terrno);

  while (1) {
    tb_uid_t uid = 0;
    code = metaCtbCursorNextChecked(pCur, &uid);
    TSDB_CHECK_CODE(code, lino, _end);
    if (uid == 0) {
      break;
    }
    ++batchTables;

    T_MD5_CTX context = {0};
    code = buildTagDataEntryKey(pTagColIds, (STag*)pCur->pVal, &mr.me.stbEntry.schemaTag, &context);
    TSDB_CHECK_CODE(code, lino, _end);

    if (batchTables >= STABLE_TAG_FILTER_WARMUP_BATCH_TABLES) {
      metaPauseCtbCursor(pCur);
      metaULock(pMeta);
      metaRLock(pMeta);
      if (generation != atomic_load_64(&pMeta->tableEntryGen) || metaHasPendingTxnEntries(pMeta)) {
        metaDebug("vgId:%d, suid:%" PRIu64
                  " discard stable tag filter cache warmup after metadata changed",
                  TD_VID(pMeta->pVnode), suid);
        goto _end;
      }
      code = metaResumeCtbCursor(pCur, 0);
      TSDB_CHECK_CODE(code, lino, _end);
      batchTables = 0;
      metaDebug("vgId:%d, suid:%" PRIu64 " stable tag filter cache warmup yielded meta read lock",
                TD_VID(pMeta->pVnode), suid);
    }

    SArray** ppUidArray = (SArray**)taosHashGet(pDigestUidMap, context.digest, tListLen(context.digest));
    if (ppUidArray == NULL) {
      SArray* pUidArray = taosArrayInit(4, sizeof(uint64_t));
      TSDB_CHECK_NULL(pUidArray, code, lino, _end, terrno);

      code = taosHashPut(pDigestUidMap, context.digest, tListLen(context.digest), &pUidArray, POINTER_BYTES);
      if (code != TSDB_CODE_SUCCESS) {
        taosArrayDestroy(pUidArray);
      }
      TSDB_CHECK_CODE(code, lino, _end);

      ppUidArray = (SArray**)taosHashGet(pDigestUidMap, context.digest, tListLen(context.digest));
      TSDB_CHECK_NULL(ppUidArray, code, lino, _end, TSDB_CODE_NOT_FOUND);
    }

    TSDB_CHECK_NULL(taosArrayPush(*ppUidArray, &uid), code, lino, _end, terrno);
  }

  *ppDigestUidMap = pDigestUidMap;
  pDigestUidMap = NULL;

_end:
  metaCloseCtbCursor(pCur);
  metaReaderClear(&mr);
  taosHashCleanup(pDigestUidMap);
  return code;
}

int32_t metaWarmupStableTagFilterCache(void* pVnode, uint64_t suid, const void* pTagCondKey, int32_t tagCondKeyLen,
                                       const uint8_t* pKey, int32_t keyLen, const SArray* pTagColIds, SArray* pList,
                                       bool* acquireRes) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  bool    locked = false;
  bool    warmingSet = false;
  bool    shouldBuild = false;
  int64_t generation = 0;
  SMeta*  pMeta = ((SVnode*)pVnode)->pMeta;
  int32_t vgId = TD_VID(pMeta->pVnode);

  SHashObj*       pDigestUidMap = NULL;
  SHashObj*       pTableEntry = NULL;
  TdThreadRwlock* pRwlock = NULL;

  if (acquireRes != NULL) {
    *acquireRes = false;
  }

  // Take pMeta->lock before reading pMeta->pCache: a meta compact replaces the storage of this SMeta in place under
  // the write lock, and pCache is only guaranteed stable while the read lock is held.
  metaRLock(pMeta);
  pTableEntry = pMeta->pCache->sStableTagFilterResCache.pTableEntry;
  pRwlock = &pMeta->pCache->sStableTagFilterResCache.rwlock;
  // Transaction visibility can change without maintaining this snapshot. Retry
  // after commit/rollback and vacuum have removed all pending shadow entries.
  if (metaHasPendingTxnEntries(pMeta)) {
    goto _end;
  }
  code = taosThreadRwlockWrlock(pRwlock);
  TSDB_CHECK_CODE(code, lino, _end);
  locked = true;

  STagConds** pTagConds = NULL;
  code = getOrAddStableTagConds(pTableEntry, suid, &pTagConds);
  TSDB_CHECK_CODE(code, lino, _end_unlock);

  STagCondFilterEntry** pFilterEntry = NULL;
  code = getOrAddStableTagCondFilterEntry(*pTagConds, pTagCondKey, tagCondKeyLen, pTagColIds, &pFilterEntry);
  TSDB_CHECK_CODE(code, lino, _end_unlock);

  if ((*pFilterEntry)->prewarmed) {
    code = addCachedUidListToArray(pList, (*pFilterEntry)->set, pKey, keyLen, true, acquireRes);
    TSDB_CHECK_CODE(code, lino, _end_unlock);
  } else if (!(*pFilterEntry)->warming && !(*pFilterEntry)->skipWarmup) {
    generation = atomic_load_64(&pMeta->tableEntryGen);
    (*pFilterEntry)->warmingGeneration = generation;
    (*pFilterEntry)->warming = true;
    warmingSet = true;
    shouldBuild = true;
  }

_end_unlock:
  if (locked) {
    int32_t unlockCode = taosThreadRwlockUnlock(pRwlock);
    locked = false;
    if (TSDB_CODE_SUCCESS != unlockCode && TSDB_CODE_SUCCESS == code) {
      code = unlockCode;
      lino = __LINE__;
    }
  }
  TSDB_CHECK_CODE(code, lino, _end);

  if (!shouldBuild) {
    goto _end;
  }

  code = rebuildTagDigestUidMap(pVnode, suid, pTagColIds, generation, &pDigestUidMap);
  TSDB_CHECK_CODE(code, lino, _end);
  if (pDigestUidMap == NULL) {
    goto _end;
  }

  int64_t payloadLen = 0;
  code = calcDigestUidMapPayloadLen(pDigestUidMap, &payloadLen);
  TSDB_CHECK_CODE(code, lino, _end);

  code = taosThreadRwlockWrlock(pRwlock);
  TSDB_CHECK_CODE(code, lino, _end);
  locked = true;

  pFilterEntry = NULL;
  pTagConds = (STagConds**)taosHashGet(pTableEntry, &suid, sizeof(uint64_t));
  if (pTagConds == NULL) {
    goto _end_final_unlock;
  }

  pFilterEntry = (STagCondFilterEntry**)taosHashGet((*pTagConds)->set, pTagCondKey, tagCondKeyLen);
  if (pFilterEntry == NULL) {
    goto _end_final_unlock;
  }

  if ((*pFilterEntry)->prewarmed) {
    code = addCachedUidListToArray(pList, (*pFilterEntry)->set, pKey, keyLen, true, acquireRes);
    TSDB_CHECK_CODE(code, lino, _end_final_unlock);
  } else if (payloadLen > STABLE_TAG_FILTER_WARMUP_MAX_BYTES) {
    (*pFilterEntry)->skipWarmup = true;
    metaDebug("vgId:%d, suid:%" PRIu64 " skip stable tag filter cache warmup, payload length %" PRId64
              " greater than threshold %d",
              vgId, suid, payloadLen, STABLE_TAG_FILTER_WARMUP_MAX_BYTES);
  } else {
    uint32_t oldEntries = taosHashGetSize((*pFilterEntry)->set);
    uint32_t newEntries = taosHashGetSize(pDigestUidMap);
    (*pTagConds)->numTagDataEntries = (*pTagConds)->numTagDataEntries - oldEntries + newEntries;
    pMeta->pCache->sStableTagFilterResCache.numTagDataEntries =
        pMeta->pCache->sStableTagFilterResCache.numTagDataEntries - oldEntries + newEntries;
    // Publish the complete map without an allocation-fallible partial copy.
    TSWAP((*pFilterEntry)->set, pDigestUidMap);
    (*pFilterEntry)->prewarmed = true;
    code = addCachedUidListToArray(pList, (*pFilterEntry)->set, pKey, keyLen, true, acquireRes);
    TSDB_CHECK_CODE(code, lino, _end_final_unlock);
  }

_end_final_unlock:
  if (pFilterEntry != NULL) {
    (*pFilterEntry)->warming = false;
    warmingSet = false;
  }
  if (locked) {
    int32_t unlockCode = taosThreadRwlockUnlock(pRwlock);
    locked = false;
    if (TSDB_CODE_SUCCESS != unlockCode && TSDB_CODE_SUCCESS == code) {
      code = unlockCode;
      lino = __LINE__;
    }
  }

_end:
  if (warmingSet) {
    int32_t clearCode = taosThreadRwlockWrlock(pRwlock);
    if (TSDB_CODE_SUCCESS == clearCode) {
      STagConds** pTagConds = (STagConds**)taosHashGet(pTableEntry, &suid, sizeof(uint64_t));
      if (pTagConds != NULL) {
        STagCondFilterEntry** pFilterEntry =
            (STagCondFilterEntry**)taosHashGet((*pTagConds)->set, pTagCondKey, tagCondKeyLen);
        if (pFilterEntry != NULL && (*pFilterEntry)->warmingGeneration == generation) {
          (*pFilterEntry)->warming = false;
        }
      }
      (void)taosThreadRwlockUnlock(pRwlock);
    }
  }
  taosHashCleanup(pDigestUidMap);
  metaULock(pMeta);
  if (TSDB_CODE_SUCCESS != code) {
    metaError("vgId:%d, %s failed at %s:%d since %s", vgId, __func__, __FILE__, lino, tstrerror(code));
  }
  return code;
}

int32_t metaStableTagFilterCachePut(void* pVnode, uint64_t suid, const void* pTagCondKey, int32_t tagCondKeyLen,
                                    const void* pKey, int32_t keyLen, SArray* pUidList, SArray** pTagColIds,
                                    int64_t missGeneration, bool* pCacheable) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  bool    locked = false;
  bool    inserted = false;
  SMeta*  pMeta = ((SVnode*)pVnode)->pMeta;
  int32_t vgId = TD_VID(pMeta->pVnode);

  *pCacheable = false;
  metaRLock(pMeta);
  if (missGeneration != atomic_load_64(&pMeta->tableEntryGen) || metaHasPendingTxnEntries(pMeta)) {
    metaDebug("vgId:%d, suid:%" PRIu64 " discard stable tag filter cache fill after metadata changed", vgId, suid);
    metaULock(pMeta);
    return TSDB_CODE_SUCCESS;
  }

  SHashObj*       pTableEntry = pMeta->pCache->sStableTagFilterResCache.pTableEntry;
  TdThreadRwlock* pRwlock = &pMeta->pCache->sStableTagFilterResCache.rwlock;

  code = taosThreadRwlockWrlock(pRwlock);
  TSDB_CHECK_CODE(code, lino, _end);
  locked = true;

  STagConds** pTagConds = NULL;
  code = getOrAddStableTagConds(pTableEntry, suid, &pTagConds);
  TSDB_CHECK_CODE(code, lino, _end);

  STagCondFilterEntry** pFilterEntry = NULL;
  pFilterEntry = (STagCondFilterEntry**)taosHashGet((*pTagConds)->set, pTagCondKey, tagCondKeyLen);
  if (pFilterEntry == NULL) {
    code = addStableTagCondFilterEntry(*pTagConds, pTagCondKey, tagCondKeyLen, *pTagColIds, &pFilterEntry);
    TSDB_CHECK_CODE(code, lino, _end);
    taosArrayDestroy(*pTagColIds);
    *pTagColIds = NULL;
  } else {
    // pColIds is already set, so we can destroy the new one
    taosArrayDestroy(*pTagColIds);
    *pTagColIds = NULL;
  }

  // A per-key lookup may have started before a complete map was published.
  if ((*pFilterEntry)->prewarmed) {
    goto _end;
  }

  // add to cache.
  SArray* pPayload = taosArrayDup(pUidList, NULL);
  TSDB_CHECK_NULL(pPayload, code, lino, _end, terrno);
  code = taosHashPut((*pFilterEntry)->set, pKey, keyLen, &pPayload, POINTER_BYTES);
  if (code == TSDB_CODE_DUP_KEY) {
    taosArrayDestroy(pPayload);
    code = TSDB_CODE_SUCCESS;
    goto _end;
  } else if (code != TSDB_CODE_SUCCESS) {
    taosArrayDestroy(pPayload);
  }
  TSDB_CHECK_CODE(code, lino, _end);
  pMeta->pCache->sStableTagFilterResCache.numTagDataEntries += 1;
  (*pTagConds)->numTagDataEntries += 1;
  inserted = true;

_end:
  if (TSDB_CODE_SUCCESS != code) {
    metaError("vgId:%d, %s failed at %s:%d since %s",
      vgId, __func__, __FILE__, lino, tstrerror(code));
  } else if (inserted) {
    metaDebug("vgId:%d, suid:%" PRIu64 " new tag data filter entry added, "
      "uid num:%d, current stable tag conditions num:%d, "
      "this tag condition data entries num:%d, "
      "cache stable num:%d, total tag data entries num:%" PRIu32 ", "
      "total tag data entries num:%" PRIu32,
      vgId, suid, (int32_t)taosArrayGetSize(pUidList), 
      pTagConds ? (int32_t)taosHashGetSize((*pTagConds)->set) : 0,
      pFilterEntry ? (int32_t)taosHashGetSize((*pFilterEntry)->set) : 0,
      (int32_t)taosHashGetSize(pTableEntry),
      pMeta->pCache->sStableTagFilterResCache.numTagDataEntries,
      (*pTagConds)->numTagDataEntries);
  }
  if (locked) {
    int32_t unlockCode = taosThreadRwlockUnlock(pRwlock);
    if (TSDB_CODE_SUCCESS != unlockCode) {
      metaError("vgId:%d, %s unlock failed at %s:%d since %s", vgId, __func__, __FILE__, lino, tstrerror(unlockCode));
      if (TSDB_CODE_SUCCESS == code) {
        code = unlockCode;
      }
    }
  }

  *pCacheable = code == TSDB_CODE_SUCCESS;
  metaULock(pMeta);
  return code;
}

// drop all the cache entries for a super table 
int32_t metaStableTagFilterCacheDropSTable(
  SMeta* pMeta, tb_uid_t suid) {
  if (pMeta == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t   lino = 0;
  int32_t   code = TSDB_CODE_SUCCESS;
  SHashObj* pTableEntry = pMeta->pCache->sStableTagFilterResCache.pTableEntry;
  TdThreadRwlock* pRwlock = &pMeta->pCache->sStableTagFilterResCache.rwlock;

  code = taosThreadRwlockWrlock(pRwlock);
  TSDB_CHECK_CODE(code, lino, _end);
  STagConds** pTagConds = taosHashGet(pTableEntry, &suid, sizeof(tb_uid_t));
  if (pTagConds != NULL) {
    pMeta->pCache->sStableTagFilterResCache.
      numTagDataEntries -= (*pTagConds)->numTagDataEntries;
  }
  code = taosHashRemove(pTableEntry, &suid, sizeof(tb_uid_t));
  TSDB_CHECK_CODE(code, lino, _end);

_end:
  if (TSDB_CODE_SUCCESS != code) {
    metaError("vgId:%d, %s failed at %s:%d since %s",
      TD_VID(pMeta->pVnode), __func__, __FILE__, lino, tstrerror(code));
  } else {
    metaDebug(
      "vgId:%d, suid:%" PRIu64 " stable tag filter cache dropped from cache"
      "left stable num:%d, tag conditions num:%" PRIu32,
      TD_VID(pMeta->pVnode), suid, (int32_t)taosHashGetSize(pTableEntry),
      pMeta->pCache->sStableTagFilterResCache.numTagDataEntries);
  }
  code = taosThreadRwlockUnlock(pRwlock);
  if (TSDB_CODE_SUCCESS != code) {
    metaError("vgId:%d, %s unlock failed at %s:%d since %s",
      TD_VID(pMeta->pVnode), __func__, __FILE__, lino, tstrerror(code));
  }
  return code;
}

static int32_t getTagColSize(
  const SSchema* pTagSchemas, int32_t nTagCols, col_id_t cid) {
  for (int32_t i = 0; i < nTagCols; i++) {
    if (pTagSchemas[i].colId == cid) {
      return pTagSchemas[i].bytes;
    }
  }
  return 0;
}

static int32_t buildTagDataEntryKey(const SArray* pColIds, const STag* pTag, const SSchemaWrapper* pTagSchema,
                                   T_MD5_CTX* pContext) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  int32_t keyLen = 0;
  char* pKey = NULL;
  // get length first
  for (int32_t i = 0; i < taosArrayGetSize(pColIds); i++) {
    STagVal pTagValue = {.cid = *(col_id_t*)taosArrayGet(pColIds, i)};
    int32_t colSize = getTagColSize(pTagSchema->pSchema, pTagSchema->nCols, pTagValue.cid);
    code = colSize > 0 ? TSDB_CODE_SUCCESS : TSDB_CODE_NOT_FOUND;
    QUERY_CHECK_CODE(code, lino, _end);
    keyLen += sizeof(col_id_t);
    if (tTagGet(pTag, &pTagValue) && pTagValue.type != TSDB_DATA_TYPE_NULL) {
      if (IS_VAR_DATA_TYPE(pTagValue.type)) {
        keyLen += sizeof(pTagValue.nData) + pTagValue.nData;
      } else {
        keyLen += tDataTypes[pTagValue.type].bytes;
      }
    }
  }

  pKey = taosMemoryCalloc(1, keyLen);
  if (NULL == pKey) {
    code = terrno;
    return code;
  }

  // build the key
  char* pStart = pKey;
  for (int32_t i = 0; i < taosArrayGetSize(pColIds); i++) {
    STagVal pTagValue = {.cid = *(col_id_t*)taosArrayGet(pColIds, i)};
    bool      isNull = !tTagGet(pTag, &pTagValue) || pTagValue.type == TSDB_DATA_TYPE_NULL;
    col_id_t  keyColId = isNull ? -pTagValue.cid : pTagValue.cid;
    memcpy(pStart, &keyColId, sizeof(keyColId));
    pStart += sizeof(keyColId);
    if (!isNull) {
      if (IS_VAR_DATA_TYPE(pTagValue.type)) {
        // Match query keys: actual lengths delimit values independently of TAG schema widths.
        memcpy(pStart, &pTagValue.nData, sizeof(pTagValue.nData));
        pStart += sizeof(pTagValue.nData);
        if (pTagValue.nData > 0) memcpy(pStart, pTagValue.pData, pTagValue.nData);
        pStart += pTagValue.nData;
      } else {
        memcpy(pStart, &pTagValue.i64, tDataTypes[pTagValue.type].bytes);
        pStart += tDataTypes[pTagValue.type].bytes;
      }
    }
  }

  // update MD5
  tMD5Init(pContext);
  tMD5Update(pContext, (uint8_t*)pKey, (uint32_t)keyLen);
  tMD5Final(pContext);

_end:
  taosMemFreeClear(pKey);
  return code;
}

static int32_t updateStableTagFilterCacheUidLocked(SMeta* pMeta, STagConds* pTagConds,
                                                   const SMetaEntry* pChildTable, const SMetaEntry* pSuperTable,
                                                   ETagFilterCacheAction action) {
  int32_t   lino = 0;
  int32_t   code = TSDB_CODE_SUCCESS;
  tb_uid_t              suid = pChildTable->ctbEntry.suid;
  STagCondFilterEntry** ppFilterEntry = NULL;
  while ((ppFilterEntry = taosHashIterate(pTagConds->set, ppFilterEntry)) != NULL) {
    STagCondFilterEntry* pFilterEntry = *ppFilterEntry;
    T_MD5_CTX context = {0};
    code = buildTagDataEntryKey(pFilterEntry->pColIds, (STag*)pChildTable->ctbEntry.pTags,
                                &pSuperTable->stbEntry.schemaTag, &context);
    TSDB_CHECK_CODE(code, lino, _end);

    SArray** pArray = taosHashGet(pFilterEntry->set, context.digest, tListLen(context.digest));
    if (action == STABLE_TAG_FILTER_CACHE_DROP_TABLE) {
      if (pArray == NULL) continue;
      for (int32_t i = 0; i < taosArrayGetSize(*pArray); i++) {
        uint64_t uid = *(uint64_t*)taosArrayGet(*pArray, i);
        if (uid == pChildTable->uid) {
          taosArrayRemove(*pArray, i);
          break;
        }
      }
    } else if (pArray != NULL) {
      TSDB_CHECK_NULL(taosArrayPush(*pArray, &pChildTable->uid), code, lino, _end, terrno);
    } else if (pFilterEntry->prewarmed) {
      SArray* pUidArray = taosArrayInit(4, sizeof(uint64_t));
      TSDB_CHECK_NULL(pUidArray, code, lino, _end, terrno);

      if (taosArrayPush(pUidArray, &pChildTable->uid) == NULL) {
        code = terrno;
        lino = __LINE__;
        taosArrayDestroy(pUidArray);
        goto _end;
      }

      code = taosHashPut(pFilterEntry->set, context.digest, tListLen(context.digest), &pUidArray, POINTER_BYTES);
      if (code != TSDB_CODE_SUCCESS) taosArrayDestroy(pUidArray);
      TSDB_CHECK_CODE(code, lino, _end);

      pTagConds->numTagDataEntries += 1;
      pMeta->pCache->sStableTagFilterResCache.numTagDataEntries += 1;
    }
  }

_end:
  if (TSDB_CODE_SUCCESS != code) {
    taosHashCancelIterate(pTagConds->set, ppFilterEntry);
    metaError("vgId:%d, suid:%" PRIu64 " failed to update uid:%" PRIu64
              " in stable tag filter cache, action:%d, line:%d, reason:%s",
              TD_VID(pMeta->pVnode), suid, pChildTable->uid, action, lino, tstrerror(code));
  }
  return code;
}

static int32_t updateStableTagFilterCacheUid(SMeta* pMeta, const SMetaEntry* pOldChild, const SMetaEntry* pNewChild,
                                             const SMetaEntry* pSuperTable) {
  const SMetaEntry* pChild = pNewChild != NULL ? pNewChild : pOldChild;
  if (pMeta == NULL || pChild == NULL || pSuperTable == NULL) return TSDB_CODE_INVALID_PARA;

  tb_uid_t suid = pChild->ctbEntry.suid;
  SHashObj* pTableEntry = pMeta->pCache->sStableTagFilterResCache.pTableEntry;
  TdThreadRwlock* pRwlock = &pMeta->pCache->sStableTagFilterResCache.rwlock;
  int32_t code = taosThreadRwlockWrlock(pRwlock);
  if (code != TSDB_CODE_SUCCESS) {
    metaError("vgId:%d, suid:%" PRIu64 " failed to lock stable tag filter cache since %s",
              TD_VID(pMeta->pVnode), suid, tstrerror(code));
    return code;
  }

  STagConds** pTagConds = taosHashGet(pTableEntry, &suid, sizeof(suid));
  if (pTagConds != NULL) {
    if (pOldChild != NULL) {
      code = updateStableTagFilterCacheUidLocked(pMeta, *pTagConds, pOldChild, pSuperTable,
                                                 STABLE_TAG_FILTER_CACHE_DROP_TABLE);
    }
    if (code == TSDB_CODE_SUCCESS && pNewChild != NULL) {
      code = updateStableTagFilterCacheUidLocked(pMeta, *pTagConds, pNewChild, pSuperTable,
                                                 STABLE_TAG_FILTER_CACHE_ADD_TABLE);
    }
  }

  if (code != TSDB_CODE_SUCCESS) {
    // A failed maintenance operation makes both cached UID lists and empty hits unreliable.
    int64_t numEntries = (*pTagConds)->numTagDataEntries;
    int32_t removeCode = taosHashRemove(pTableEntry, &suid, sizeof(suid));
    if (removeCode != TSDB_CODE_SUCCESS) {
      metaError("vgId:%d, suid:%" PRIu64 " failed to invalidate stable tag filter cache since %s",
                TD_VID(pMeta->pVnode), suid, tstrerror(removeCode));
    } else {
      pMeta->pCache->sStableTagFilterResCache.numTagDataEntries -= numEntries;
      if (pOldChild != NULL && pNewChild != NULL) {
        metaDebug("vgId:%d, suid:%" PRIu64 " invalidated stable tag filter cache after uid:%" PRIu64
                  " replacement failed, reason:%s",
                  TD_VID(pMeta->pVnode), suid, pChild->uid, tstrerror(code));
        code = TSDB_CODE_SUCCESS;
      }
    }
  } else {
    metaDebug("vgId:%d, suid:%" PRIu64 " updated table uid:%" PRIu64
              " in stable tag filter cache, remove old:%d, add new:%d",
              TD_VID(pMeta->pVnode), suid, pChild->uid, pOldChild != NULL, pNewChild != NULL);
  }
  int32_t unlockCode = taosThreadRwlockUnlock(pRwlock);
  return code == TSDB_CODE_SUCCESS ? unlockCode : code;
}

int32_t metaStableTagFilterCacheUpdateUid(SMeta* pMeta, const SMetaEntry* pChildTable, const SMetaEntry* pSuperTable,
                                          ETagFilterCacheAction action) {
  if (action == STABLE_TAG_FILTER_CACHE_DROP_TABLE) {
    return updateStableTagFilterCacheUid(pMeta, pChildTable, NULL, pSuperTable);
  }
  return updateStableTagFilterCacheUid(pMeta, NULL, pChildTable, pSuperTable);
}

int32_t metaStableTagFilterCacheReplaceUid(SMeta* pMeta, const SMetaEntry* pOldChild, const SMetaEntry* pNewChild,
                                           const SMetaEntry* pSuperTable) {
  return updateStableTagFilterCacheUid(pMeta, pOldChild, pNewChild, pSuperTable);
}

int32_t metaStableTagFilterCacheDropTag(
  SMeta* pMeta, tb_uid_t suid, col_id_t cid) {
  if (pMeta == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t   lino = 0;
  int32_t   code = TSDB_CODE_SUCCESS;
  SHashObj* pTableEntry = pMeta->pCache->sStableTagFilterResCache.pTableEntry;
  TdThreadRwlock* pRwlock = &pMeta->pCache->sStableTagFilterResCache.rwlock;

  code = taosThreadRwlockWrlock(pRwlock);
  TSDB_CHECK_CODE(code, lino, _end);

  STagConds** pTagConds =
    (STagConds**)taosHashGet(pTableEntry, &suid, sizeof(tb_uid_t));
  if (pTagConds != NULL) {
    void* pIter = taosHashIterate((*pTagConds)->set, NULL);
    while (pIter) {
      STagCondFilterEntry* pFilterEntry = *(STagCondFilterEntry**)pIter;
      bool found = false;
      for (int32_t i = 0; i < taosArrayGetSize(pFilterEntry->pColIds); i++) {
        col_id_t existCid = *(col_id_t*)taosArrayGet(pFilterEntry->pColIds, i);
        if (existCid == cid) {
          found = true;
          break;
        }
      }
      if (found) {
        uint32_t numEntries = taosHashGetSize(pFilterEntry->set);
        size_t keyLen = 0;
        char  *key = (char *)taosHashGetKey(pIter, &keyLen);
        code = taosHashRemove((*pTagConds)->set, key, keyLen);
        TSDB_CHECK_CODE(code, lino, _end);
        (*pTagConds)->numTagDataEntries -= numEntries;
        pMeta->pCache->sStableTagFilterResCache.numTagDataEntries -= numEntries;
      }
      pIter = taosHashIterate((*pTagConds)->set, pIter);
    }
  }
_end:
  if (TSDB_CODE_SUCCESS != code) {
    metaError("vgId:%d, %s failed at %s:%d since %s",
      TD_VID(pMeta->pVnode), __func__, __FILE__, lino, tstrerror(code));
  } else {
    metaDebug(
      "vgId:%d, suid:%" PRIu64 " dropped tag cid:%d "
      "from stable tag filter cache",
      TD_VID(pMeta->pVnode), suid, cid);
  }
  code = taosThreadRwlockUnlock(pRwlock);
  if (TSDB_CODE_SUCCESS != code) {
    metaError("vgId:%d, %s unlock failed at %s:%d since %s",
      TD_VID(pMeta->pVnode), __func__, __FILE__, lino, tstrerror(code));
  }
  return code;
}

void metaCacheClear(SMeta* pMeta) {
  metaWLock(pMeta);
  metaCacheClose(pMeta);
  (void)metaCacheOpen(pMeta);
  metaULock(pMeta);
}

// remove the lru cache that are expired due to the tags value update, or creating, or dropping, of child tables
int32_t metaUidCacheClear(SMeta* pMeta, uint64_t suid) {
  uint64_t  p[4] = {0};
  int32_t   vgId = TD_VID(pMeta->pVnode);
  SHashObj* pEntryHashMap = pMeta->pCache->sTagFilterResCache.pTableEntry;

  uint64_t dummy[2] = {0};
  initCacheKey(p, pEntryHashMap, suid, (char*)&dummy[0], 16);

  TdThreadMutex* pLock = &pMeta->pCache->sTagFilterResCache.lock;
  (void)taosThreadMutexLock(pLock);

  STagFilterResEntry** pEntry = taosHashGet(pEntryHashMap, &suid, sizeof(uint64_t));
  if (pEntry == NULL || taosHashGetSize((*pEntry)->set) == 0) {
    (void)taosThreadMutexUnlock(pLock);
    return TSDB_CODE_SUCCESS;
  }

  (*pEntry)->hitTimes = 0;

  char *iter = taosHashIterate((*pEntry)->set, NULL);
  while (iter != NULL) {
    setMD5DigestInKey(p, iter, 2 * sizeof(uint64_t));
    taosLRUCacheErase(pMeta->pCache->sTagFilterResCache.pUidResCache, p, TAG_FILTER_RES_KEY_LEN);
    iter = taosHashIterate((*pEntry)->set, iter);
  }
  taosHashClear((*pEntry)->set);
  (void)taosThreadMutexUnlock(pLock);

  metaDebug("vgId:%d suid:%" PRId64 " cached related tag filter uid list cleared", vgId, suid);
  return TSDB_CODE_SUCCESS;
}

int32_t metaGetCachedTbGroup(void* pVnode, tb_uid_t suid, const uint8_t* pKey, int32_t keyLen, SArray** pList) {
  SMeta*  pMeta = ((SVnode*)pVnode)->pMeta;
  int32_t vgId = TD_VID(pMeta->pVnode);

  // generate the composed key for LRU cache
  SLRUCache*     pCache = pMeta->pCache->STbGroupResCache.pResCache;
  SHashObj*      pTableMap = pMeta->pCache->STbGroupResCache.pTableEntry;
  TdThreadMutex* pLock = &pMeta->pCache->STbGroupResCache.lock;

  *pList = NULL;
  uint64_t key[4];
  initCacheKey(key, pTableMap, suid, (const char*)pKey, keyLen);

  (void)taosThreadMutexLock(pLock);
  pMeta->pCache->STbGroupResCache.accTimes += 1;

  LRUHandle* pHandle = taosLRUCacheLookup(pCache, key, TAG_FILTER_RES_KEY_LEN);
  if (pHandle == NULL) {
    (void)taosThreadMutexUnlock(pLock);
    return TSDB_CODE_SUCCESS;
  }

  STagFilterResEntry** pEntry = taosHashGet(pTableMap, &suid, sizeof(uint64_t));
  if (NULL == pEntry) {
    metaDebug("suid %" PRIu64 " not in tb group cache", suid);
    // release the handle and the mutex: metaCacheReset() takes this mutex while a meta compact replaces the storage
    TAOS_UNUSED(taosLRUCacheRelease(pCache, pHandle, false));
    (void)taosThreadMutexUnlock(pLock);
    return TSDB_CODE_NOT_FOUND;
  }

  *pList = taosArrayDup(taosLRUCacheValue(pCache, pHandle), NULL);

  (*pEntry)->hitTimes += 1;

  uint32_t acc = pMeta->pCache->STbGroupResCache.accTimes;
  if ((*pEntry)->hitTimes % 5000 == 0 && (*pEntry)->hitTimes > 0) {
    metaDebug("vgId:%d tb group cache hit:%d, total acc:%d, rate:%.2f", vgId, (*pEntry)->hitTimes, acc,
             ((double)(*pEntry)->hitTimes) / acc);
  }

  bool ret = taosLRUCacheRelease(pCache, pHandle, false);

  // unlock meta
  (void)taosThreadMutexUnlock(pLock);
  return TSDB_CODE_SUCCESS;
}

static void freeTbGroupCachePayload(const void* key, size_t keyLen, void* value, void* ud) {
  (void)ud;
  if (value == NULL) {
    return;
  }

  const uint64_t* p = key;
  if (keyLen != sizeof(int64_t) * 4) {
    metaError("tb group key length is invalid, length:%d, expect:%d", (int32_t)keyLen, (int32_t)sizeof(uint64_t) * 2);
    return;
  }

  SHashObj* pHashObj = (SHashObj*)p[0];

  STagFilterResEntry** pEntry = taosHashGet(pHashObj, &p[1], sizeof(uint64_t));

  if (pEntry != NULL && (*pEntry) != NULL) {
    int64_t st = taosGetTimestampUs();
    int32_t code = taosHashRemove((*pEntry)->set, &p[2], sizeof(uint64_t) * 2);
    if (code == TSDB_CODE_SUCCESS) {
      double el = (taosGetTimestampUs() - st) / 1000.0;
      metaDebug("clear one item in tb group cache, remain cached item:%d, elapsed time:%.2fms",
                taosHashGetSize((*pEntry)->set), el);
    }
  }

  taosArrayDestroy((SArray*)value);
}

int32_t metaPutTbGroupToCache(void* pVnode, uint64_t suid, const void* pKey, int32_t keyLen, void* pPayload,
                              int32_t payloadLen) {
  int32_t code = 0;
  SMeta*  pMeta = ((SVnode*)pVnode)->pMeta;
  int32_t vgId = TD_VID(pMeta->pVnode);

  if (payloadLen > tsTagFilterResCacheSize) {
    metaDebug("vgId:%d, suid:%" PRIu64
              " ignore to add to tb group cache, due to payload length %d greater than threshold %d",
              vgId, suid, payloadLen, tsTagFilterResCacheSize);
    taosArrayDestroy((SArray*)pPayload);
    return TSDB_CODE_SUCCESS;
  }

  SLRUCache*     pCache = pMeta->pCache->STbGroupResCache.pResCache;
  SHashObj*      pTableEntry = pMeta->pCache->STbGroupResCache.pTableEntry;
  TdThreadMutex* pLock = &pMeta->pCache->STbGroupResCache.lock;

  uint64_t key[4] = {0};
  initCacheKey(key, pTableEntry, suid, pKey, keyLen);

  (void)taosThreadMutexLock(pLock);
  STagFilterResEntry** pEntry = taosHashGet(pTableEntry, &suid, sizeof(uint64_t));
  if (pEntry == NULL) {
    code = addNewEntry(pTableEntry, pKey, keyLen, suid);
    if (code != TSDB_CODE_SUCCESS) {
      goto _end;
    }
  } else {  // check if it exists or not
    code = taosHashPut((*pEntry)->set, pKey, keyLen, NULL, 0);
    if (code == TSDB_CODE_DUP_KEY) {
      // we have already found the existed items, no need to added to cache anymore.
      (void)taosThreadMutexUnlock(pLock);
      return TSDB_CODE_SUCCESS;
    }
    if (code != TSDB_CODE_SUCCESS) {
      goto _end;
    }
  }

  // add to cache.
  (void)taosLRUCacheInsert(pCache, key, TAG_FILTER_RES_KEY_LEN, pPayload, payloadLen, freeTbGroupCachePayload, NULL, NULL,
                           TAOS_LRU_PRIORITY_LOW, NULL);
_end:
  (void)taosThreadMutexUnlock(pLock);
  metaDebug("vgId:%d, suid:%" PRIu64 " tb group added into cache, total:%d, tables:%d", vgId, suid,
            (int32_t)taosLRUCacheGetUsage(pCache), taosHashGetSize(pTableEntry));

  return code;
}

// remove the lru cache that are expired due to the tags value update, or creating, or dropping, of child tables
int32_t metaTbGroupCacheClear(SMeta* pMeta, uint64_t suid) {
  uint64_t  p[4] = {0};
  int32_t   vgId = TD_VID(pMeta->pVnode);
  SHashObj* pEntryHashMap = pMeta->pCache->STbGroupResCache.pTableEntry;

  uint64_t dummy[2] = {0};
  initCacheKey(p, pEntryHashMap, suid, (char*)&dummy[0], 16);

  TdThreadMutex* pLock = &pMeta->pCache->STbGroupResCache.lock;
  (void)taosThreadMutexLock(pLock);

  STagFilterResEntry** pEntry = taosHashGet(pEntryHashMap, &suid, sizeof(uint64_t));
  if (pEntry == NULL || taosHashGetSize((*pEntry)->set) == 0) {
    (void)taosThreadMutexUnlock(pLock);
    return TSDB_CODE_SUCCESS;
  }

  (*pEntry)->hitTimes = 0;

  char *iter = taosHashIterate((*pEntry)->set, NULL);
  while (iter != NULL) {
    setMD5DigestInKey(p, iter, 2 * sizeof(uint64_t));
    taosLRUCacheErase(pMeta->pCache->STbGroupResCache.pResCache, p, TAG_FILTER_RES_KEY_LEN);
    iter = taosHashIterate((*pEntry)->set, iter);
  }
  taosHashClear((*pEntry)->set);
  (void)taosThreadMutexUnlock(pLock);

  metaDebug("vgId:%d suid:%" PRId64 " cached related tb group cleared", vgId, suid);
  return TSDB_CODE_SUCCESS;
}

#define META_CACHED_SUID_IN_UID_OR_GROUP 0x1
#define META_CACHED_SUID_IN_STABLE       0x2

// Collect the super table uids that hold entries in one of the per-suid tag caches (keys of pTableEntry), each
// with the set of caches it was found in (flag bits).
static int32_t metaCollectCachedSuids(SHashObj* pTableEntry, SSHashObj* pSuids, int8_t flag) {
  void* pIter = taosHashIterate(pTableEntry, NULL);
  while (pIter != NULL) {
    size_t   keyLen = 0;
    uint64_t suid = *(uint64_t*)taosHashGetKey(pIter, &keyLen);
    int8_t*  pOld = tSimpleHashGet(pSuids, &suid, sizeof(suid));
    int8_t   flags = (int8_t)((pOld != NULL ? *pOld : 0) | flag);
    int32_t  code = tSimpleHashPut(pSuids, &suid, sizeof(suid), &flags, sizeof(flags));
    if (code != TSDB_CODE_SUCCESS) {
      taosHashCancelIterate(pTableEntry, pIter);
      return code;
    }
    pIter = taosHashIterate(pTableEntry, pIter);
  }
  return TSDB_CODE_SUCCESS;
}

// Batch meta txn: drop every cached tag filter result of this vnode (uid lists, table groups, stable tag filter
// results). A finalized txn flips what every reader sees at once (its PRE_* entries become committed / rolled back
// for all of them), while the B+ tree work, and the per-table cache maintenance that comes with it, is left to the
// vacuum. Results cached before the flip must not outlive it. The cost depends on the number of super tables with
// cached results, not on the size of the txn.
int32_t metaTagFilterCachesClearAll(SMeta* pMeta) {
  TD_SEAM_RET(metaTagFilterCachesClearAll, int32_t (*)(SMeta*), (pMeta));  // the vnode txn unit test runs on a dummy pMeta
  if (pMeta == NULL || pMeta->pCache == NULL) return TSDB_CODE_SUCCESS;
  SSHashObj* pSuids = tSimpleHashInit(16, taosGetDefaultHashFunction(TSDB_DATA_TYPE_UBIGINT));
  if (pSuids == NULL) return terrno;

  int32_t code = TSDB_CODE_SUCCESS;
  (void)taosThreadMutexLock(&pMeta->pCache->sTagFilterResCache.lock);
  code = metaCollectCachedSuids(pMeta->pCache->sTagFilterResCache.pTableEntry, pSuids, META_CACHED_SUID_IN_UID_OR_GROUP);
  (void)taosThreadMutexUnlock(&pMeta->pCache->sTagFilterResCache.lock);
  if (code == TSDB_CODE_SUCCESS) {
    (void)taosThreadMutexLock(&pMeta->pCache->STbGroupResCache.lock);
    code = metaCollectCachedSuids(pMeta->pCache->STbGroupResCache.pTableEntry, pSuids,
                                  META_CACHED_SUID_IN_UID_OR_GROUP);
    (void)taosThreadMutexUnlock(&pMeta->pCache->STbGroupResCache.lock);
  }
  if (code == TSDB_CODE_SUCCESS) {
    code = taosThreadRwlockRdlock(&pMeta->pCache->sStableTagFilterResCache.rwlock);
    if (code == TSDB_CODE_SUCCESS) {
      code = metaCollectCachedSuids(pMeta->pCache->sStableTagFilterResCache.pTableEntry, pSuids,
                                    META_CACHED_SUID_IN_STABLE);
      (void)taosThreadRwlockUnlock(&pMeta->pCache->sStableTagFilterResCache.rwlock);
    }
  }
  if (code != TSDB_CODE_SUCCESS) {
    tSimpleHashCleanup(pSuids);
    return code;
  }

  int32_t iter = 0;
  void*   pData = NULL;
  while ((pData = tSimpleHashIterate(pSuids, pData, &iter)) != NULL) {
    size_t   keyLen = 0;
    uint64_t suid = *(uint64_t*)tSimpleHashGetKey(pData, &keyLen);
    int8_t   flags = *(int8_t*)pData;
    int32_t  ret = TSDB_CODE_SUCCESS;
    if (flags & META_CACHED_SUID_IN_UID_OR_GROUP) {
      ret = metaUidCacheClear(pMeta, suid);
      if (ret < 0) code = ret;
      ret = metaTbGroupCacheClear(pMeta, suid);
      if (ret < 0) code = ret;
    }
    if (flags & META_CACHED_SUID_IN_STABLE) {  // dropping an absent entry would be reported as a failure
      ret = metaStableTagFilterCacheDropSTable(pMeta, (tb_uid_t)suid);
      if (ret < 0) code = ret;
    }
  }
  metaDebug("vgId:%d, all tag filter caches cleared, %d super tables", TD_VID(pMeta->pVnode),
            tSimpleHashGetSize(pSuids));
  tSimpleHashCleanup(pSuids);
  return code;
}

// Batch meta txn: drop the cached tag filter results of one super table, in all three caches (an absent entry is
// fine). Used when a txn's change of its child tables becomes (or stops being) what other readers see.
int32_t metaTagFilterCachesClearSuid(SMeta* pMeta, uint64_t suid) {
  TD_SEAM_RET(metaTagFilterCachesClearSuid, int32_t (*)(SMeta*, uint64_t), (pMeta, suid));
  if (pMeta == NULL || pMeta->pCache == NULL) return TSDB_CODE_SUCCESS;
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t ret = metaUidCacheClear(pMeta, suid);
  if (ret < 0) code = ret;
  ret = metaTbGroupCacheClear(pMeta, suid);
  if (ret < 0) code = ret;

  bool cached = false;
  if (taosThreadRwlockRdlock(&pMeta->pCache->sStableTagFilterResCache.rwlock) == 0) {
    cached = taosHashGet(pMeta->pCache->sStableTagFilterResCache.pTableEntry, &suid, sizeof(tb_uid_t)) != NULL;
    (void)taosThreadRwlockUnlock(&pMeta->pCache->sStableTagFilterResCache.rwlock);
  }
  if (cached) {
    ret = metaStableTagFilterCacheDropSTable(pMeta, (tb_uid_t)suid);
    // an entry removed concurrently between the check and the drop is gone anyway
    if (ret < 0 && ret != TSDB_CODE_NOT_FOUND) code = ret;
  }
  return code;
}

int64_t metaGetStbKeep(SMeta* pMeta, int64_t uid) {
  SMetaStbStats stats = {0};

  if (metaStatsCacheGet(pMeta, uid, &stats) == TSDB_CODE_SUCCESS) {
    return stats.keep;
  }

  SMetaEntry* pEntry = NULL;
  metaRLock(pMeta);
  int32_t fetchCode = metaFetchEntryByUid(pMeta, uid, &pEntry);
  metaULock(pMeta);
  if (fetchCode == TSDB_CODE_SUCCESS) {
    int64_t keep = -1;
    if (pEntry->type == TSDB_SUPER_TABLE) {
      keep = pEntry->stbEntry.keep;
    }
    metaFetchEntryFree(&pEntry);
    return keep;
  }

  return -1;
}

int32_t metaRefDbsCacheClear(SMeta* pMeta, uint64_t suid) {
  int32_t        code = TSDB_CODE_SUCCESS;
  int32_t        line = 0;
  int32_t        vgId = TD_VID(pMeta->pVnode);
  SHashObj*      pEntryHashMap = pMeta->pCache->STbRefDbCache.pStbRefs;
  SHashObj*      pExtSourceMap = pMeta->pCache->STbRefDbCache.pStbExtSources;
  TdThreadMutex* pLock = &pMeta->pCache->STbRefDbCache.lock;

  (void)taosThreadMutexLock(pLock);

  SHashObj** pEntry = taosHashGet(pEntryHashMap, &suid, sizeof(uint64_t));
  if (pEntry != NULL) {
    code = taosHashRemove(pEntryHashMap, &suid, sizeof(uint64_t));
    QUERY_CHECK_CODE(code, line, _return);
  }

  SHashObj** pExtSourceEntry = taosHashGet(pExtSourceMap, &suid, sizeof(uint64_t));
  if (pExtSourceEntry != NULL) {
    code = taosHashRemove(pExtSourceMap, &suid, sizeof(uint64_t));
    QUERY_CHECK_CODE(code, line, _return);
  }

  metaDebug("vgId:%d suid:%" PRId64 " cached virtual stable ref db cleared", vgId, suid);

_return:
  (void)taosThreadMutexUnlock(pLock);
  return code;
}

int32_t metaGetCachedRefDbs(void* pVnode, tb_uid_t suid, SArray* pList) {
  int32_t        code = TSDB_CODE_SUCCESS;
  int32_t        line = 0;
  SMeta*         pMeta = ((SVnode*)pVnode)->pMeta;
  SHashObj*      pTableMap = pMeta->pCache->STbRefDbCache.pStbRefs;
  TdThreadMutex* pLock = &pMeta->pCache->STbRefDbCache.lock;

  (void)taosThreadMutexLock(pLock);

  SHashObj** pEntry = taosHashGet(pTableMap, &suid, sizeof(uint64_t));
  if (pEntry) {
    void *iter = taosHashIterate(*pEntry, NULL);
    while (iter != NULL) {
      size_t   dbNameLen = 0;
      char*    name = NULL;
      char*    dbName = NULL;
      name = taosHashGetKey(iter, &dbNameLen);
      TSDB_CHECK_NULL(name, code, line, _return, terrno);
      dbName = taosMemoryMalloc(dbNameLen + 1);
      TSDB_CHECK_NULL(dbName, code, line, _return, terrno);
      tstrncpy(dbName, name, dbNameLen + 1);
      TSDB_CHECK_NULL(taosArrayPush(pList, &dbName), code, line, _return, terrno);
      iter = taosHashIterate(*pEntry, iter);
    }
  }

_return:
  if (code) {
    metaError("%s failed at line %d since %s", __func__, line, tstrerror(code));
  }
  (void)taosThreadMutexUnlock(pLock);
  return code;
}

static int32_t addRefDbsCacheNewEntry(SHashObj* pRefDbs, uint64_t suid, SHashObj **pEntry) {
  int32_t      code = TSDB_CODE_SUCCESS;
  int32_t      lino = 0;
  SHashObj*    p = NULL;

  p = taosHashInit(1024, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_NO_LOCK);
  TSDB_CHECK_NULL(p, code, lino, _end, terrno);

  code = taosHashPut(pRefDbs, &suid, sizeof(uint64_t), &p, POINTER_BYTES);
  TSDB_CHECK_CODE(code, lino, _end);

  *pEntry = p;

_end:
  if (code != TSDB_CODE_SUCCESS) {
    metaError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

int32_t metaPutRefDbsToCache(void* pVnode, tb_uid_t suid, SArray* pList) {
  int32_t        code = 0;
  int32_t        line = 0;
  SMeta*         pMeta = ((SVnode*)pVnode)->pMeta;
  SHashObj*      pStbRefs = pMeta->pCache->STbRefDbCache.pStbRefs;
  TdThreadMutex* pLock = &pMeta->pCache->STbRefDbCache.lock;

  (void)taosThreadMutexLock(pLock);

  SHashObj*  pEntry = NULL;
  SHashObj** find = taosHashGet(pStbRefs, &suid, sizeof(uint64_t));
  if (find == NULL) {
    code = addRefDbsCacheNewEntry(pStbRefs, suid, &pEntry);
    TSDB_CHECK_CODE(code, line, _return);
  } else {  // check if it exists or not
    pEntry = *find;
  }

  for (int32_t i = 0; i < taosArrayGetSize(pList); i++) {
    char* dbName = taosArrayGetP(pList, i);
    void* pItem = taosHashGet(pEntry, dbName, strlen(dbName));
    if (pItem == NULL) {
      code = taosHashPut(pEntry, dbName, strlen(dbName), NULL, 0);
      TSDB_CHECK_CODE(code, line, _return);
    }
  }

_return:
  if (code) {
    metaError("%s failed at line %d since %s", __func__, line, tstrerror(code));
  }
  (void)taosThreadMutexUnlock(pLock);

  return code;
}

int32_t metaGetCachedExtSources(void* pVnode, tb_uid_t suid, SArray* pList) {
  int32_t        code = TSDB_CODE_SUCCESS;
  int32_t        line = 0;
  SMeta*         pMeta = ((SVnode*)pVnode)->pMeta;
  SHashObj*      pTableMap = pMeta->pCache->STbRefDbCache.pStbExtSources;
  TdThreadMutex* pLock = &pMeta->pCache->STbRefDbCache.lock;

  (void)taosThreadMutexLock(pLock);

  SHashObj** pEntry = taosHashGet(pTableMap, &suid, sizeof(uint64_t));
  if (pEntry) {
    void* iter = taosHashIterate(*pEntry, NULL);
    while (iter != NULL) {
      size_t keyLen = 0;
      char*  name = taosHashGetKey(iter, &keyLen);
      TSDB_CHECK_NULL(name, code, line, _return, terrno);
      char* dup = taosMemoryMalloc(keyLen + 1);
      TSDB_CHECK_NULL(dup, code, line, _return, terrno);
      tstrncpy(dup, name, keyLen + 1);
      TSDB_CHECK_NULL(taosArrayPush(pList, &dup), code, line, _return, terrno);
      iter = taosHashIterate(*pEntry, iter);
    }
  }

_return:
  if (code) {
    metaError("%s failed at line %d since %s", __func__, line, tstrerror(code));
  }
  (void)taosThreadMutexUnlock(pLock);
  return code;
}

int32_t metaPutExtSourcesToCache(void* pVnode, tb_uid_t suid, SArray* pList) {
  int32_t        code = 0;
  int32_t        line = 0;
  SMeta*         pMeta = ((SVnode*)pVnode)->pMeta;
  SHashObj*      pStbExtSources = pMeta->pCache->STbRefDbCache.pStbExtSources;
  TdThreadMutex* pLock = &pMeta->pCache->STbRefDbCache.lock;

  (void)taosThreadMutexLock(pLock);

  SHashObj*  pEntry = NULL;
  SHashObj** find = taosHashGet(pStbExtSources, &suid, sizeof(uint64_t));
  if (find == NULL) {
    code = addRefDbsCacheNewEntry(pStbExtSources, suid, &pEntry);
    TSDB_CHECK_CODE(code, line, _return);
  } else {
    pEntry = *find;
  }

  for (int32_t i = 0; i < taosArrayGetSize(pList); i++) {
    char* srcName = taosArrayGetP(pList, i);
    void* pItem = taosHashGet(pEntry, srcName, strlen(srcName));
    if (pItem == NULL) {
      code = taosHashPut(pEntry, srcName, strlen(srcName), NULL, 0);
      TSDB_CHECK_CODE(code, line, _return);
    }
  }

_return:
  if (code) {
    metaError("%s failed at line %d since %s", __func__, line, tstrerror(code));
  }
  (void)taosThreadMutexUnlock(pLock);

  return code;
}
