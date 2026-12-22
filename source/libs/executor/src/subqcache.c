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
 * ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
 * FITNESS FOR A PARTICULAR PURPOSE.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program. If not, see <http://www.gnu.org/licenses/>.
 */

#include "subqcacheInt.h"

#include "executorInt.h"
#include "querytask.h"
#include "tdatablock.h"
#include "thash.h"
#include "trpc.h"
#include "ttime.h"

#define SUBQ_CACHE_INIT_BUCKETS         64
#define SUBQ_CACHE_INIT_SCOPES          64
#define SUBQ_CACHE_DEFAULT_WAIT_SLICE_MS 1000
#define SUBQ_CACHE_DEFAULT_MAX_SLICES   100
#define SUBQ_CACHE_ID_STR_LEN           64

typedef enum ESubQEntryState {
  SUBQ_ENTRY_FETCHING = 0,
  SUBQ_ENTRY_READY    = 1,
  SUBQ_ENTRY_FAILED   = 2,
} ESubQEntryState;

typedef struct SSubQMemPoolGuard {
  bool enabled;
  bool randErr;
} SSubQMemPoolGuard;

typedef struct SSubQScopeKey {
  uint64_t rootQueryId;
  uint64_t rootClientId;
} SSubQScopeKey;

/* Flat scalar fields only (72 bytes, 8-byte aligned, zero implicit padding). */
typedef struct SSubQCacheKey {
  uint64_t producerQueryId;  // pSource->producerQueryId ? pSource->producerQueryId : ctx->queryId
  uint64_t clientId;         // pSource->clientId
  uint64_t sId;              // pSource->sId
  uint64_t taskId;           // pSource->taskId
  int32_t  execId;           // pSource->execId
  int32_t  nodeId;           // pSource->addr.nodeId
  int32_t  fetchMsgType;     // DOWNSTREAM_SOURCE_FETCH_TYPE(pSource->fetchMsgType)
  int32_t  nodeType;         // QUERY_NODE_REMOTE_VALUE_LIST or QUERY_NODE_REMOTE_TABLE
  int32_t  targetType;       // VALUE_LIST: pRemote->targetType; TABLE: 0
  STypeMod targetTypeMod;    // VALUE_LIST: pRemote->targetTypeMod; TABLE: 0
  int32_t  resCols;          // TABLE: pRemote->resCols; VALUE_LIST: 0
  int32_t  resBytes;         // VALUE_LIST: pExpr->resType.bytes; TABLE: 0
  uint8_t  resType;          // VALUE_LIST: pExpr->resType.type; TABLE: 0
  uint8_t  resPrecision;     // VALUE_LIST: pExpr->resType.precision; TABLE: 0
  uint8_t  resScale;         // VALUE_LIST: pExpr->resType.scale; TABLE: 0
  uint8_t  timestampKey;     // VALUE_LIST uses the canonical cross-precision timestamp key.
  uint8_t  reserved[4];      // Explicit zero padding to 72 bytes (8-byte aligned)
} SSubQCacheKey;

/* C99-portable compile-time layout assertions (compatible with GCC 7/13, Clang, MSVC). */
typedef char subq_scope_key_size_check[(sizeof(SSubQScopeKey) == 16) ? 1 : -1];
typedef char subq_cache_key_size_check[(sizeof(SSubQCacheKey) == 72) ? 1 : -1];

typedef struct SSubQWaiter {
  STaskSubJobCtx*     pTaskCtx;
  struct SSubQWaiter* pPrev;
  struct SSubQWaiter* pNext;
  bool                linked;
  bool                notified;
} SSubQWaiter;

struct SSubQQueryScope {
  SSubQScopeKey            key;
  SSubQResultCache*        pCache;
  int32_t                  activeTaskCnt;  // Guarded by pCache->lock
  struct SSubQCacheEntry*  pEntryHead;     // Guarded by pCache->lock
};

struct SSubQCacheEntry {
  SSubQCacheKey            key;
  SSubQResultCache*        pCache;
  SSubQQueryScope*         pScope;          // Guarded by pCache->lock

  TdThreadMutex            lock;            // Lock order: pCache->lock -> pEntry->lock
  volatile int32_t         refCnt;          // Map(1) + consumer tasks + in-flight RPCs
  volatile int32_t         consumerRefs;    // Consumer tasks currently holding this entry

  ESubQEntryState          state;           // Guarded by pEntry->lock
  int32_t                  code;            // Guarded by pEntry->lock
  bool                     cacheableErr;    // Guarded by pEntry->lock
  bool                     inCache;         // Guarded by pCache->lock
  bool                     noScopeHold;     // Guarded by pCache->lock

  /* Fetch state accessed serially by leader setup -> DNODE-CLI callback chain. */
  void*                    rpcHandle;
  SDownstreamSourceNode    source;
  uint64_t                 requestQueryId;
  uint64_t                 srcTaskId;
  uint64_t                 blockIdx;
  char                     idStr[SUBQ_CACHE_ID_STR_LEN];

  /* Result snapshot: written solely on DNODE-CLI before READY; immutable after READY. */
  SNode*                   pResult;
  int64_t                  memBytes;        // Estimated bytes of entry + pResult
  int64_t                  accountedBytes;  // Charge to one READY byte counter under pCache->lock

  /* Waiter doubly-linked list (guarded by pEntry->lock). */
  SSubQWaiter*             pWaitHead;
  SSubQWaiter*             pWaitTail;

  /* Scope doubly-linked list (guarded by pCache->lock). */
  struct SSubQCacheEntry*  pScopePrev;
  struct SSubQCacheEntry*  pScopeNext;

  /* Local retire chain used only after unlinking from both pMap and pScope. */
  struct SSubQCacheEntry*  pRetireNext;
};

typedef struct SSubQFetchParam {
  SSubQCacheEntry* pEntry;
  int64_t          transId;
  void*            pTransporter;
} SSubQFetchParam;

struct SSubQResultCache {
  TdThreadMutex    lock;            // Lock order: pCache->lock -> pEntry->lock
  SHashObj*        pMap;            // SSubQCacheKey -> SSubQCacheEntry*
  SHashObj*        pQueryScopes;    // SSubQScopeKey -> SSubQQueryScope*
  int64_t          totalBytes;       // Scope-retained READY bytes, bounded by maxBytes
  int64_t          consumerOnlyBytes;  // Indexed READY bytes without scope retention
  int64_t          maxBytes;
  int8_t           closing;         // Set under pCache->lock; read atomically by DNODE-CLI
  volatile int32_t activeEntries;
  SSubQCacheStat   stat;
};

#define SUBQ_CACHE_EXTRA_CAPACITY 2

typedef struct {
  STaskSubJobCtx*              pCtx;
  const SDownstreamSourceNode* pSource;
  const SNode*                 pRes;
  SSubQCacheKey                key;
} SSubQFetchReq;

typedef struct {
  bool           isLeader;
  bool           waited;
  ESubQEntryState state;
  int32_t        code;
} SSubQWaitOutcome;

#if defined(BUILD_TEST)
/* Tests configure these before starting workers and restore them after joining. */
static FSubQCacheSendHook gSubQCacheSendHook;
static int64_t gSubqSliceMs = SUBQ_CACHE_DEFAULT_WAIT_SLICE_MS;
static int32_t gSubqMaxSlices = SUBQ_CACHE_DEFAULT_MAX_SLICES;
#else
#define gSubqSliceMs SUBQ_CACHE_DEFAULT_WAIT_SLICE_MS
#define gSubqMaxSlices SUBQ_CACHE_DEFAULT_MAX_SLICES
#endif

static void subqMemPoolEnter(SSubQMemPoolGuard* pGuard) {
#if defined(BUILD_TEST) || defined(TD_ASTRA)
  (void)pGuard;
#else
  taosSaveDisableMemPoolUsage(pGuard->enabled, pGuard->randErr);
#endif
}

static void subqMemPoolLeave(const SSubQMemPoolGuard* pGuard) {
#if defined(BUILD_TEST) || defined(TD_ASTRA)
  (void)pGuard;
#else
  taosRestoreEnableMemPoolUsage(pGuard->enabled, pGuard->randErr);
#endif
}

static void subqBuildProducerKey(const STaskSubJobCtx* pCtx, const SDownstreamSourceNode* pSource,
                                 SSubQCacheKey* pKey) {
  memset(pKey, 0, sizeof(*pKey));
  pKey->producerQueryId = pSource->producerQueryId ? pSource->producerQueryId : pCtx->queryId;
  pKey->clientId = pSource->clientId;
  pKey->sId = pSource->sId;
  pKey->taskId = pSource->taskId;
  pKey->execId = pSource->execId;
  pKey->nodeId = pSource->addr.nodeId;
  pKey->fetchMsgType = DOWNSTREAM_SOURCE_FETCH_TYPE(pSource->fetchMsgType);
}

static int32_t subqBuildCacheKey(SSubQFetchReq* pReq) {
  SSubQCacheKey* pKey = &pReq->key;
  subqBuildProducerKey(pReq->pCtx, pReq->pSource, pKey);
  pKey->nodeType = nodeType(pReq->pRes);
  if (pKey->nodeType == QUERY_NODE_REMOTE_TABLE) {
    pKey->resCols = ((const SRemoteTableNode*)pReq->pRes)->resCols;
  } else if (pKey->nodeType == QUERY_NODE_REMOTE_VALUE_LIST) {
    const SRemoteValueListNode* pList = (const SRemoteValueListNode*)pReq->pRes;
    pKey->targetType = pList->targetType;
    pKey->targetTypeMod = pList->targetTypeMod;
    pKey->resType = pList->node.resType.type;
    pKey->resBytes = pList->node.resType.bytes;
    pKey->resPrecision = pList->node.resType.precision;
    pKey->resScale = pList->node.resType.scale;
    pKey->timestampKey = (pList->flag & VALUELIST_FLAG_TIMESTAMP_KEY) != 0;
  } else {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t subqCreateResultSkeleton(const SNode* pRes, SNode** ppResult) {
  int32_t code = nodesMakeNode(nodeType(pRes), ppResult);
  if (code) return code;
  if (nodeType(pRes) == QUERY_NODE_REMOTE_TABLE) {
    SRemoteTableNode* pTable = (SRemoteTableNode*)*ppResult;
    pTable->resCols = ((const SRemoteTableNode*)pRes)->resCols;
    pTable->flag = REMOTE_TABLE_FLAG_VAL_UNSET;
  } else {
    const SRemoteValueListNode* pSrc = (const SRemoteValueListNode*)pRes;
    SRemoteValueListNode* pList = (SRemoteValueListNode*)*ppResult;
    pList->node.resType = pSrc->node.resType;
    pList->targetType = pSrc->targetType;
    pList->targetTypeMod = pSrc->targetTypeMod;
    pList->flag = VALUELIST_FLAG_VAL_UNSET | (pSrc->flag & VALUELIST_FLAG_TIMESTAMP_KEY);
    // The entry also owns a partially built hash when decoding the first block fails.
    pList->hashAllocated = true;
  }
  return TSDB_CODE_SUCCESS;
}

/* taosHashGetMemSize counts the buckets and node headers, but excludes the keys. */
static int64_t subqListHashBytes(SHashObj* pHash, int32_t keyType, bool timestampKey) {
  if (!pHash) return 0;
  int64_t bytes = taosHashGetMemSize(pHash);
  int64_t count = taosHashGetSize(pHash);
  if (!IS_VAR_DATA_TYPE(keyType)) {
    int64_t keyLen = timestampKey ? (int64_t)sizeof(STimestampKey) : tDataTypes[keyType].bytes;
    return bytes + count * (keyLen + 1);
  }
  void* it = NULL;
  while ((it = taosHashIterate(pHash, it))) {
    size_t keyLen = 0;
    (void)taosHashGetKey(it, &keyLen);
    bytes += (int64_t)keyLen + 1;
  }
  return bytes;
}

static int64_t subqEstimateResultMemBytes(const SSubQCacheEntry* pEntry) {
  int64_t bytes = sizeof(*pEntry);
  if (pEntry->key.nodeType == QUERY_NODE_REMOTE_VALUE_LIST) {
    const SRemoteValueListNode* pList = (const SRemoteValueListNode*)pEntry->pResult;
    bool timestampKey = (pList->flag & VALUELIST_FLAG_TIMESTAMP_KEY) && pList->filterValueType == TSDB_DATA_TYPE_TIMESTAMP;
    return bytes + sizeof(*pList) + subqListHashBytes(pList->pHashFilter, pList->filterValueType, timestampKey) +
           subqListHashBytes(pList->pHashFilterOthers, pList->otherKeyType, false);
  }

  const SRemoteTableNode* pTable = (const SRemoteTableNode*)pEntry->pResult;
  bytes += sizeof(*pTable);
  const SArray* blocks = pTable->pResBlks;
  if (!blocks) return bytes;
  bytes += sizeof(*blocks) + (int64_t)blocks->capacity * blocks->elemSize;
  for (size_t i = 0; i < taosArrayGetSize(blocks); ++i) {
    size_t blockBytes = blockDataGetMemorySize(taosArrayGetP(blocks, i));
    if (blockBytes > (uint64_t)(INT64_MAX - bytes)) return INT64_MAX;
    bytes += (int64_t)blockBytes;
  }
  return bytes;
}

/* Called under the allocator guard, with cache->lock held. */
static int32_t subqEntryCreate(SSubQResultCache* pCache, const SSubQFetchReq* pReq, SSubQCacheEntry** ppEntry) {
  SSubQCacheEntry* pEntry = taosMemoryCalloc(1, sizeof(*pEntry));
  if (!pEntry) return terrno;
  int32_t code = taosThreadMutexInit(&pEntry->lock, NULL);
  if (code) {
    taosMemoryFree(pEntry);
    return code;
  }
  code = subqCreateResultSkeleton(pReq->pRes, &pEntry->pResult);
  if (code) {
    (void)taosThreadMutexDestroy(&pEntry->lock);
    taosMemoryFree(pEntry);
    return code;
  }
  pEntry->pCache = pCache;
  pEntry->key = pReq->key;
  pEntry->source = *pReq->pSource;
  pEntry->rpcHandle = pReq->pCtx->rpcHandle;
  pEntry->requestQueryId = pReq->pCtx->queryId;
  pEntry->srcTaskId = pReq->pCtx->taskId;
  tstrncpy(pEntry->idStr, pReq->pCtx->idStr, sizeof(pEntry->idStr));
  pEntry->state = SUBQ_ENTRY_FETCHING;
  pEntry->refCnt = 2;
  pEntry->consumerRefs = 1;
  (void)atomic_add_fetch_32(&pCache->activeEntries, 1);
  *ppEntry = pEntry;
  return TSDB_CODE_SUCCESS;
}

static void subqLogFetch(const SSubQCacheEntry* pEntry, const char* event, int32_t code) {
  qDebug("%s subquery cache %s, producerQueryId:0x%" PRIx64 ", taskId:0x%" PRIx64 ", execId:%d, nodeType:%d, %s",
         pEntry->idStr, event, pEntry->key.producerQueryId, pEntry->key.taskId, pEntry->key.execId,
         pEntry->key.nodeType, tstrerror(code));
}

static void subqEntryDestroy(SSubQCacheEntry* pEntry) {
  SSubQMemPoolGuard guard;
  subqMemPoolEnter(&guard);
  nodesDestroyNode(pEntry->pResult);
  (void)taosThreadMutexDestroy(&pEntry->lock);
  (void)atomic_sub_fetch_32(&pEntry->pCache->activeEntries, 1);
  taosMemoryFree(pEntry);
  subqMemPoolLeave(&guard);
}

static void subqEntryRelease(SSubQCacheEntry* pEntry) {
  if (atomic_sub_fetch_32(&pEntry->refCnt, 1) == 0) subqEntryDestroy(pEntry);
}

static void subqScopeLinkEntryLocked(SSubQQueryScope* pScope, SSubQCacheEntry* pEntry) {
  pEntry->pScope = pScope;
  pEntry->pScopeNext = pScope->pEntryHead;
  if (pScope->pEntryHead) pScope->pEntryHead->pScopePrev = pEntry;
  pScope->pEntryHead = pEntry;
}

static void subqScopeUnlinkEntryLocked(SSubQCacheEntry* pEntry) {
  if (!pEntry->pScope) return;
  if (pEntry->pScopePrev) {
    pEntry->pScopePrev->pScopeNext = pEntry->pScopeNext;
  } else {
    pEntry->pScope->pEntryHead = pEntry->pScopeNext;
  }
  if (pEntry->pScopeNext) pEntry->pScopeNext->pScopePrev = pEntry->pScopePrev;
  pEntry->pScope = NULL;
  pEntry->pScopePrev = NULL;
  pEntry->pScopeNext = NULL;
}

static void subqUntrackEntryLocked(SSubQResultCache* pCache, SSubQCacheEntry* pEntry) {
  subqScopeUnlinkEntryLocked(pEntry);
  pEntry->inCache = false;
  if (pEntry->noScopeHold) {
    pCache->consumerOnlyBytes -= pEntry->accountedBytes;
  } else {
    pCache->totalBytes -= pEntry->accountedBytes;
  }
  pEntry->accountedBytes = 0;
}

static bool subqUnlinkEntryFromMapLocked(SSubQResultCache* pCache, SSubQCacheEntry* pEntry) {
  if (!pEntry->inCache) return false;
  if (taosHashRemove(pCache->pMap, &pEntry->key, sizeof(pEntry->key))) {
    qError("%s subquery entry missing from map, task:0x%" PRIx64, pEntry->idStr, pEntry->key.taskId);
    return false;
  }
  subqUntrackEntryLocked(pCache, pEntry);
  return true;
}

static void subqWaiterLinkLocked(SSubQCacheEntry* pEntry, SSubQWaiter* pWaiter) {
  pWaiter->pPrev = pEntry->pWaitTail;
  if (pEntry->pWaitTail) {
    pEntry->pWaitTail->pNext = pWaiter;
  } else {
    pEntry->pWaitHead = pWaiter;
  }
  pEntry->pWaitTail = pWaiter;
  pWaiter->linked = true;
}

static void subqWaiterUnlinkLocked(SSubQCacheEntry* pEntry, SSubQWaiter* pWaiter) {
  if (!pWaiter->linked) return;
  if (pWaiter->pPrev) {
    pWaiter->pPrev->pNext = pWaiter->pNext;
  } else {
    pEntry->pWaitHead = pWaiter->pNext;
  }
  if (pWaiter->pNext) {
    pWaiter->pNext->pPrev = pWaiter->pPrev;
  } else {
    pEntry->pWaitTail = pWaiter->pPrev;
  }
  pWaiter->linked = false;
  pWaiter->pPrev = NULL;
  pWaiter->pNext = NULL;
}

static void subqWakeAllWaitersLocked(SSubQCacheEntry* pEntry) {
  while (pEntry->pWaitHead) {
    SSubQWaiter* pWaiter = pEntry->pWaitHead;
    subqWaiterUnlinkLocked(pEntry, pWaiter);
    pWaiter->notified = true;
    int32_t ret = tsem_post(&pWaiter->pTaskCtx->ready);
    if (ret != TSDB_CODE_SUCCESS) {
      qError("%s failed to wake subquery cache waiter: %s", pEntry->idStr, tstrerror(ret));
    }
  }
}

static bool subqIsDeterministicError(int32_t code) {
  return code == TSDB_CODE_PAR_INVALID_SCALAR_SUBQ_RES_COLS || code == TSDB_CODE_SCALAR_CONVERT_ERROR;
}

static bool subqPublishReadyLocked(SSubQCacheEntry* pEntry) {
  SSubQResultCache* pCache = pEntry->pCache;
  pEntry->state = SUBQ_ENTRY_READY;
  /* The last task can retire the scope before a late callback finishes. */
  if (!pEntry->inCache) return false;
  int64_t bytes = pEntry->memBytes;
  bool oversized = bytes > pCache->maxBytes / 2 || bytes > pCache->maxBytes - pCache->totalBytes;
  pEntry->noScopeHold = oversized || !pEntry->pScope;
  if (pEntry->noScopeHold) {
    /* Keep the result discoverable until the last consumer releases it. */
    if (!atomic_load_32(&pEntry->consumerRefs)) {
      (void)atomic_add_fetch_64(&pCache->stat.evictLarge, 1);
      return subqUnlinkEntryFromMapLocked(pCache, pEntry);
    }
    // An overflowing block estimate can itself be INT64_MAX. Undo only the charge made here.
    pEntry->accountedBytes = TMIN(bytes, INT64_MAX - pCache->consumerOnlyBytes);
    pCache->consumerOnlyBytes += pEntry->accountedBytes;
  } else {
    pEntry->accountedBytes = bytes;
    pCache->totalBytes += bytes;
  }
  return false;
}

static void subqFinishEntry(SSubQCacheEntry* pEntry, int32_t code) {
  SSubQResultCache* pCache = pEntry->pCache;
  bool release = false;
  SNode* pDiscard = NULL;
  (void)taosThreadMutexLock(&pCache->lock);
  (void)taosThreadMutexLock(&pEntry->lock);
  if (pEntry->state == SUBQ_ENTRY_FETCHING) {
    pEntry->code = code;
    if (!code) {
      release = subqPublishReadyLocked(pEntry);
    } else {
      pEntry->state = SUBQ_ENTRY_FAILED;
      pDiscard = pEntry->pResult;
      pEntry->pResult = NULL;
      pEntry->cacheableErr = subqIsDeterministicError(code);
      if (!pEntry->cacheableErr || !pEntry->pScope) release = subqUnlinkEntryFromMapLocked(pCache, pEntry);
    }
    subqWakeAllWaitersLocked(pEntry);
  }
  (void)taosThreadMutexUnlock(&pEntry->lock);
  (void)taosThreadMutexUnlock(&pCache->lock);
  nodesDestroyNode(pDiscard);
  if (release) subqEntryRelease(pEntry);
}

static void subqReleaseRetired(SSubQCacheEntry* pHead) {
  while (pHead) {
    SSubQCacheEntry* pNext = pHead->pRetireNext;
    subqEntryRelease(pHead);
    pHead = pNext;
  }
}

static int32_t subqInitCache(int64_t maxBytes, SSubQResultCache** ppCache) {
  SSubQResultCache* pCache = taosMemoryCalloc(1, sizeof(*pCache));
  if (!pCache) return terrno;
  int32_t code = taosThreadMutexInit(&pCache->lock, NULL);
  if (code) {
    taosMemoryFree(pCache);
    return code;
  }
  pCache->pMap = taosHashInit(SUBQ_CACHE_INIT_BUCKETS, MurmurHash3_32, false, HASH_NO_LOCK);
  if (pCache->pMap) pCache->pQueryScopes = taosHashInit(SUBQ_CACHE_INIT_SCOPES, MurmurHash3_32, false, HASH_NO_LOCK);
  if (!pCache->pQueryScopes) {
    code = terrno;
    taosHashCleanup(pCache->pMap);
    (void)taosThreadMutexDestroy(&pCache->lock);
    taosMemoryFree(pCache);
    return code;
  }
  pCache->maxBytes = maxBytes > 0 ? maxBytes : SUBQ_CACHE_DEFAULT_MAX_BYTES;
  *ppCache = pCache;
  return TSDB_CODE_SUCCESS;
}

int32_t qSubQCacheCreate(int64_t maxBytes, SSubQResultCache** ppCache) {
  if (!ppCache) return TSDB_CODE_INVALID_PARA;
  *ppCache = NULL;
  SSubQMemPoolGuard guard;
  subqMemPoolEnter(&guard);
  int32_t code = subqInitCache(maxBytes, ppCache);
  subqMemPoolLeave(&guard);
  return code;
}

static int32_t subqGetScopeLocked(SSubQResultCache* pCache, const SSubQScopeKey* pKey, SSubQQueryScope** ppScope) {
  if (atomic_load_8(&pCache->closing)) return TSDB_CODE_APP_IS_STOPPING;
  SSubQQueryScope** ppSlot = taosHashGet(pCache->pQueryScopes, pKey, sizeof(*pKey));
  SSubQQueryScope* pScope = ppSlot ? *ppSlot : NULL;
  if (!pScope) {
    pScope = taosMemoryCalloc(1, sizeof(*pScope));
    if (!pScope) return terrno;
    pScope->key = *pKey;
    pScope->pCache = pCache;
    int32_t code = taosHashPut(pCache->pQueryScopes, pKey, sizeof(*pKey), &pScope, sizeof(pScope));
    if (code) {
      taosMemoryFree(pScope);
      return code;
    }
  }
  ++pScope->activeTaskCnt;
  *ppScope = pScope;
  return TSDB_CODE_SUCCESS;
}

int32_t qSubQCacheAttachQueryScope(SSubQResultCache* pCache, uint64_t queryId, uint64_t clientId,
                                   SSubQQueryScope** ppScope) {
  if (!pCache || !ppScope) return TSDB_CODE_INVALID_PARA;
  *ppScope = NULL;
  SSubQScopeKey key;
  memset(&key, 0, sizeof(key));
  key.rootQueryId = queryId;
  key.rootClientId = clientId;
  SSubQMemPoolGuard guard;
  subqMemPoolEnter(&guard);
  (void)taosThreadMutexLock(&pCache->lock);
  int32_t code = subqGetScopeLocked(pCache, &key, ppScope);
  (void)taosThreadMutexUnlock(&pCache->lock);
  subqMemPoolLeave(&guard);
  return code;
}

void qSubQCacheDetachQueryScope(SSubQQueryScope* pScope) {
  if (!pScope) return;
  SSubQResultCache* pCache = pScope->pCache;
  SSubQCacheEntry* pHead = NULL;
  SSubQMemPoolGuard guard;
  subqMemPoolEnter(&guard);
  (void)taosThreadMutexLock(&pCache->lock);
  bool last = --pScope->activeTaskCnt == 0;
  if (last) {
    int32_t ret = taosHashRemove(pCache->pQueryScopes, &pScope->key, sizeof(pScope->key));
    if (ret) qError("subquery scope removal failed, query:0x%" PRIx64, pScope->key.rootQueryId);
    while (pScope->pEntryHead) {
      SSubQCacheEntry* pEntry = pScope->pEntryHead;
      if (!subqUnlinkEntryFromMapLocked(pCache, pEntry)) break;
      pEntry->pRetireNext = pHead;
      pHead = pEntry;
      (void)atomic_add_fetch_64(&pCache->stat.scopeCleaned, 1);
    }
  }
  (void)taosThreadMutexUnlock(&pCache->lock);
  if (last) {
    subqReleaseRetired(pHead);
    (void)taosThreadMutexLock(&pCache->lock);
    qDebug("subquery scope closed, queryId:0x%" PRIx64 ", clientId:0x%" PRIx64
           ", scopeCount:%d, activeEntries:%d, totalBytes:%" PRId64 ", consumerOnlyBytes:%" PRId64,
           pScope->key.rootQueryId, pScope->key.rootClientId, taosHashGetSize(pCache->pQueryScopes),
           atomic_load_32(&pCache->activeEntries), pCache->totalBytes, pCache->consumerOnlyBytes);
    (void)taosThreadMutexUnlock(&pCache->lock);
    taosMemoryFree(pScope);
  }
  subqMemPoolLeave(&guard);
}

void qSubQCacheReleaseEntry(SSubQCacheEntry* pEntry) {
  if (!pEntry) return;
  bool releaseMap = false;
  SSubQResultCache* pCache = pEntry->pCache;
  if (!atomic_sub_fetch_32(&pEntry->consumerRefs, 1)) {
    SSubQMemPoolGuard guard;
    subqMemPoolEnter(&guard);
    (void)taosThreadMutexLock(&pCache->lock);
    if (pEntry->inCache && pEntry->noScopeHold && !atomic_load_32(&pEntry->consumerRefs)) {
      releaseMap = subqUnlinkEntryFromMapLocked(pCache, pEntry);
      if (releaseMap) (void)atomic_add_fetch_64(&pCache->stat.evictLarge, 1);
    }
    (void)taosThreadMutexUnlock(&pCache->lock);
    subqMemPoolLeave(&guard);
  }
  if (releaseMap) subqEntryRelease(pEntry);
  subqEntryRelease(pEntry);
}

void qSubQCacheClose(SSubQResultCache* pCache) {
  if (!pCache) return;
  SSubQMemPoolGuard guard;
  SSubQCacheEntry* pHead = NULL;
  subqMemPoolEnter(&guard);
  (void)taosThreadMutexLock(&pCache->lock);
  atomic_store_8(&pCache->closing, 1);
  SSubQCacheEntry** ppSlot = NULL;
  while ((ppSlot = taosHashIterate(pCache->pMap, ppSlot))) {
    SSubQCacheEntry* pEntry = *ppSlot;
    (void)taosThreadMutexLock(&pEntry->lock);
    if (pEntry->state == SUBQ_ENTRY_FETCHING) {
      pEntry->state = SUBQ_ENTRY_FAILED;
      pEntry->code = TSDB_CODE_APP_IS_STOPPING;
      subqWakeAllWaitersLocked(pEntry);
    }
    (void)taosThreadMutexUnlock(&pEntry->lock);
    subqUntrackEntryLocked(pCache, pEntry);
    pEntry->pRetireNext = pHead;
    pHead = pEntry;
  }
  taosHashClear(pCache->pMap);
  (void)taosThreadMutexUnlock(&pCache->lock);
  subqReleaseRetired(pHead);
  subqMemPoolLeave(&guard);
}

void qSubQCacheDestroy(SSubQResultCache* pCache) {
  if (!pCache) return;
  qSubQCacheClose(pCache);
  SSubQMemPoolGuard guard;
  subqMemPoolEnter(&guard);
  int32_t active = atomic_load_32(&pCache->activeEntries);
  if (active) qWarn("destroying subquery cache with %d active entries", active);
  SSubQQueryScope** ppSlot = NULL;
  while ((ppSlot = taosHashIterate(pCache->pQueryScopes, ppSlot))) taosMemoryFree(*ppSlot);
  taosHashCleanup(pCache->pQueryScopes);
  taosHashCleanup(pCache->pMap);
  (void)taosThreadMutexDestroy(&pCache->lock);
  taosMemoryFree(pCache);
  subqMemPoolLeave(&guard);
}

static void subqFreeConn(SSubQFetchParam* pParam) {
  if (pParam->transId > 0) {
    int32_t code = asyncFreeConnById(pParam->pTransporter, pParam->transId);
    if (code) qWarn("%s release subquery fetch connection failed: %s", pParam->pEntry->idStr, tstrerror(code));
    pParam->transId = 0;
  }
}

static void subqFetchParamFree(void* param) {
  if (!param) return;
  SSubQFetchParam* pParam = param;
  SSubQMemPoolGuard guard;
  subqMemPoolEnter(&guard);
  subqFreeConn(pParam);
  SSubQCacheEntry* pEntry = pParam->pEntry;
  taosMemoryFree(pParam);
  subqEntryRelease(pEntry);
  subqMemPoolLeave(&guard);
}

static int32_t subqFetchCallBack(void* param, SDataBuf* pMsg, int32_t code);

static int32_t subqBuildFetchMsg(SSubQCacheEntry* pEntry, uint64_t blockIdx, SMsgSendInfo* pInfo) {
  SResFetchReq req = {0};
  req.header.vgId = pEntry->key.nodeId;
  req.sId = pEntry->key.sId;
  req.clientId = pEntry->key.clientId;
  req.taskId = pEntry->key.taskId;
  req.srcTaskId = pEntry->srcTaskId;
  req.blockIdx = blockIdx;
  req.queryId = pEntry->key.producerQueryId;
  req.execId = pEntry->key.execId;
  req.allowFollowerRead = pEntry->source.allowFollowerRead;
  int32_t len = tSerializeSResFetchReq(NULL, 0, &req, false, false);
  if (len < 0) return len;
  pInfo->msgInfo.pData = taosMemoryMalloc(len);
  if (!pInfo->msgInfo.pData) return terrno;
  len = tSerializeSResFetchReq(pInfo->msgInfo.pData, len, &req, false, false);
  if (len < 0) return len;
  pInfo->msgInfo.len = len;
  pInfo->msgType = pEntry->key.fetchMsgType;
  pInfo->requestId = pEntry->requestQueryId;
  pInfo->fp = subqFetchCallBack;
  return TSDB_CODE_SUCCESS;
}

/* The transport takes ownership on every return path, including synchronous failure. */
static int32_t subqSendFetch(SSubQCacheEntry* pEntry, uint64_t blockIdx) {
  SMsgSendInfo* pInfo = taosMemoryCalloc(1, sizeof(*pInfo));
  if (!pInfo) return terrno;
  int32_t code = subqBuildFetchMsg(pEntry, blockIdx, pInfo);
  SSubQFetchParam* pParam = NULL;
  if (!code) {
    pParam = taosMemoryCalloc(1, sizeof(*pParam));
    if (!pParam) code = terrno;
  }
  if (code) {
    destroySendMsgInfo(pInfo);
    return code;
  }
  (void)atomic_add_fetch_32(&pEntry->refCnt, 1);
  pParam->pEntry = pEntry;
  pParam->pTransporter = pEntry->rpcHandle;
  pInfo->param = pParam;
  pInfo->paramFreeFp = subqFetchParamFree;
#if defined(BUILD_TEST)
  if (gSubQCacheSendHook) {
    return gSubQCacheSendHook(pEntry->rpcHandle, &pEntry->source.addr.epSet, &pParam->transId, pInfo);
  }
#endif
  return asyncSendMsgToServer(pEntry->rpcHandle, &pEntry->source.addr.epSet, &pParam->transId, pInfo);
}

static int32_t subqSendNextFetch(SSubQCacheEntry* pEntry, uint64_t blockIdx) {
  SSubQMemPoolGuard guard;
  subqMemPoolEnter(&guard);
  int32_t code = subqSendFetch(pEntry, blockIdx);
  subqMemPoolLeave(&guard);
  return code;
}

static int32_t subqApplyResponse(SSubQCacheEntry* pEntry, SDataBuf* pMsg, bool* pDone) {
  if (!pMsg->pData || pMsg->len < (int32_t)sizeof(SRetrieveTableRsp)) return TSDB_CODE_QRY_INVALID_MSG;
  SRetrieveTableRsp* pRsp = pMsg->pData;
  pRsp->numOfRows = htobe64(pRsp->numOfRows);
  pRsp->compLen = htonl(pRsp->compLen);
  pRsp->payloadLen = htonl(pRsp->payloadLen);
  pRsp->numOfCols = htonl(pRsp->numOfCols);
  pRsp->useconds = htobe64(pRsp->useconds);
  pRsp->numOfBlocks = htonl(pRsp->numOfBlocks);
  if (pEntry->key.nodeType == QUERY_NODE_REMOTE_VALUE_LIST) {
    return qApplyRemoteValueListRspBlock(pEntry->idStr, (SRemoteValueListNode*)pEntry->pResult, pRsp, pMsg->len, pDone);
  }
  return qApplyRemoteTableRspBlock(pEntry->idStr, (SRemoteTableNode*)pEntry->pResult, pRsp, pMsg->len, pDone);
}

static int32_t subqContinueFetch(SSubQCacheEntry* pEntry) {
  SSubQResultCache* pCache = pEntry->pCache;
  (void)taosThreadMutexLock(&pCache->lock);
  (void)taosThreadMutexLock(&pEntry->lock);
  bool abort = !pEntry->pWaitHead || atomic_load_8(&pCache->closing);
  /* A new consumer must start a fresh flight after this decision. */
  bool release = abort && subqUnlinkEntryFromMapLocked(pCache, pEntry);
  (void)taosThreadMutexUnlock(&pEntry->lock);
  (void)taosThreadMutexUnlock(&pCache->lock);
  if (release) subqEntryRelease(pEntry);
  if (abort) {
    (void)atomic_add_fetch_64(&pEntry->pCache->stat.abortNoWaiter, 1);
    subqLogFetch(pEntry, "abortNoWaiter", TSDB_CODE_TSC_QUERY_CANCELLED);
    return TSDB_CODE_TSC_QUERY_CANCELLED;
  }
  return subqSendNextFetch(pEntry, ++pEntry->blockIdx);
}

static int32_t subqFetchCallBack(void* param, SDataBuf* pMsg, int32_t code) {
  SSubQFetchParam* pParam = param;
  SSubQCacheEntry* pEntry = pParam->pEntry;
  SSubQMemPoolGuard guard;
  subqMemPoolEnter(&guard);
  taosMemoryFreeClear(pMsg->pEpSet);
  subqFreeConn(pParam);
  bool done = false;
  if (code) {
    code = rpcCvtErrCode(code);
  } else if (atomic_load_8(&pEntry->pCache->closing)) {
    code = TSDB_CODE_APP_IS_STOPPING;
  } else {
    code = subqApplyResponse(pEntry, pMsg, &done);
    if (!code && done) pEntry->memBytes = subqEstimateResultMemBytes(pEntry);
    if (!code && !done) code = subqContinueFetch(pEntry);
  }
  if (code || done) subqFinishEntry(pEntry, code);
  taosMemoryFree(pMsg->pData);
  subqMemPoolLeave(&guard);
  return TSDB_CODE_SUCCESS;
}

static void subqRetainConsumer(SSubQCacheEntry* pEntry) {
  (void)atomic_add_fetch_32(&pEntry->refCnt, 1);
  (void)atomic_add_fetch_32(&pEntry->consumerRefs, 1);
}

static int32_t subqLookupLocked(SSubQFetchReq* pReq, SSubQCacheEntry** ppEntry, bool* pLeader) {
  SSubQResultCache* pCache = pReq->pCtx->pSubQCache;
  if (atomic_load_8(&pCache->closing)) return TSDB_CODE_APP_IS_STOPPING;
  SSubQCacheEntry** ppSlot = taosHashGet(pCache->pMap, &pReq->key, sizeof(pReq->key));
  if (ppSlot) {
    *ppEntry = *ppSlot;
    subqRetainConsumer(*ppEntry);
    return TSDB_CODE_SUCCESS;
  }
  int32_t code = subqEntryCreate(pCache, pReq, ppEntry);
  if (code) return code;
  SSubQCacheEntry* pEntry = *ppEntry;
  code = taosHashPut(pCache->pMap, &pReq->key, sizeof(pReq->key), ppEntry, sizeof(*ppEntry));
  if (code) return code;
  pEntry->inCache = true;
  if (pReq->pCtx->pSubQScope) {
    subqScopeLinkEntryLocked(pReq->pCtx->pSubQScope, pEntry);
  } else {
    pEntry->noScopeHold = true;
  }
  *pLeader = true;
  (void)atomic_add_fetch_64(&pCache->stat.missFetch, 1);
  return TSDB_CODE_SUCCESS;
}

static int32_t subqAcquireEntry(SSubQFetchReq* pReq, SSubQCacheEntry** ppEntry, SSubQWaiter* pWaiter,
                                SSubQWaitOutcome* pOut) {
  SSubQResultCache* pCache = pReq->pCtx->pSubQCache;
  SSubQMemPoolGuard guard;
  subqMemPoolEnter(&guard);
  (void)taosThreadMutexLock(&pCache->lock);
  int32_t code = subqLookupLocked(pReq, ppEntry, &pOut->isLeader);
  if (!code) {
    /* Publish each interested task before a callback can retire a flight with no waiters. */
    (void)taosThreadMutexLock(&(*ppEntry)->lock);
    if ((*ppEntry)->state == SUBQ_ENTRY_FETCHING) {
      subqWaiterLinkLocked(*ppEntry, pWaiter);
      pOut->waited = !pOut->isLeader;
    }
    (void)taosThreadMutexUnlock(&(*ppEntry)->lock);
  }
  (void)taosThreadMutexUnlock(&pCache->lock);
  if (code && *ppEntry) {
    /* Insertion failed. Neither of these initial references escaped. */
    subqEntryRelease(*ppEntry);
    subqEntryRelease(*ppEntry);
    *ppEntry = NULL;
  }
  subqMemPoolLeave(&guard);
  return code;
}

static void subqDrainReadySem(STaskSubJobCtx* pCtx) {
  int32_t ret = tsem_timewait(&pCtx->ready, 0);
  if (ret != TSDB_CODE_SUCCESS && ret != TSDB_CODE_TIMEOUT_ERROR) {
    qWarn("%s drain subquery cache ready sem failed: %s", pCtx->idStr, tstrerror(ret));
  }
}

static int32_t subqWaitLoop(SSubQCacheEntry* pEntry, SSubQWaiter* pWaiter, SSubQWaitOutcome* pOut) {
  STaskSubJobCtx* pCtx = pWaiter->pTaskCtx;
  int32_t timeouts = 0;
  for (;;) {
    int32_t ret = tsem_timewait(&pCtx->ready, gSubqSliceMs);
    (void)taosThreadMutexLock(&pEntry->lock);
    int32_t code = getTaskCode(pCtx->pTaskInfo);
    pOut->state = pEntry->state;
    pOut->code = pEntry->code;
    if (ret && ++timeouts >= gSubqMaxSlices && !code && pOut->state == SUBQ_ENTRY_FETCHING) {
      code = TSDB_CODE_TIMEOUT_ERROR;
    }
    if (code || pOut->state != SUBQ_ENTRY_FETCHING) {
      subqWaiterUnlinkLocked(pEntry, pWaiter);
      bool drain = ret && pWaiter->notified;
      (void)taosThreadMutexUnlock(&pEntry->lock);
      if (drain) subqDrainReadySem(pCtx);
      return code;
    }
    (void)taosThreadMutexUnlock(&pEntry->lock);
  }
}

static int32_t subqWaitEntry(SSubQCacheEntry* pEntry, SSubQWaiter* pWaiter, SSubQWaitOutcome* pOut) {
  STaskSubJobCtx* pCtx = pWaiter->pTaskCtx;
  SExecTaskInfo* pTask = pCtx->pTaskInfo;
  (void)taosThreadMutexLock(&pEntry->lock);
  int32_t code = getTaskCode(pTask);
  pOut->state = pEntry->state;
  pOut->code = pEntry->code;
  if (code || pEntry->state != SUBQ_ENTRY_FETCHING) {
    subqWaiterUnlinkLocked(pEntry, pWaiter);
    (void)taosThreadMutexUnlock(&pEntry->lock);
    if (pWaiter->notified) subqDrainReadySem(pCtx);
    return code;
  }
  (void)taosThreadMutexUnlock(&pEntry->lock);
  if (!pTask->pWorkerCb) return subqWaitLoop(pEntry, pWaiter, pOut);
  code = pTask->pWorkerCb->beforeBlocking(pTask->pWorkerCb->pPool);
  if (code) {
    (void)taosThreadMutexLock(&pEntry->lock);
    subqWaiterUnlinkLocked(pEntry, pWaiter);
    (void)taosThreadMutexUnlock(&pEntry->lock);
    if (pWaiter->notified) subqDrainReadySem(pCtx);
    int32_t prior = atomic_val_compare_exchange_32(&pTask->code, TSDB_CODE_SUCCESS, code);
    if (prior) return prior;
    return code;
  }
  code = subqWaitLoop(pEntry, pWaiter, pOut);
  int32_t ret = pTask->pWorkerCb->afterRecoverFromBlocking(pTask->pWorkerCb->pPool);
  if (!code && ret) {
    int32_t prior = atomic_val_compare_exchange_32(&pTask->code, TSDB_CODE_SUCCESS, ret);
    code = prior ? prior : ret;
  }
  return code ? code : getTaskCode(pTask);
}

static int32_t subqBindEntryToTask(STaskSubJobCtx* pCtx, int32_t idx, SSubQCacheEntry* pEntry) {
  SSubQCacheEntry* pSlot = taosArrayGetP(pCtx->subCacheEntries, idx);
  if (!pSlot) {
    taosArraySet(pCtx->subCacheEntries, idx, &pEntry);
    return TSDB_CODE_SUCCESS;
  }
  for (int32_t i = 0; pSlot != pEntry && i < taosArrayGetSize(pCtx->extraCacheEntries); ++i) {
    pSlot = taosArrayGetP(pCtx->extraCacheEntries, i);
  }
  if (pSlot == pEntry) {
    qSubQCacheReleaseEntry(pEntry);
    return TSDB_CODE_SUCCESS;
  }
  if (!pCtx->extraCacheEntries) pCtx->extraCacheEntries = taosArrayInit(SUBQ_CACHE_EXTRA_CAPACITY, POINTER_BYTES);
  if (pCtx->extraCacheEntries && taosArrayPush(pCtx->extraCacheEntries, &pEntry)) return TSDB_CODE_SUCCESS;
  int32_t code = terrno;
  qSubQCacheReleaseEntry(pEntry);
  return code;
}

static SSubQCacheEntry* subqFindBoundEntry(STaskSubJobCtx* pCtx, int32_t idx, const SSubQCacheKey* pKey) {
  SSubQCacheEntry* pEntry = taosArrayGetP(pCtx->subCacheEntries, idx);
  if (!pEntry || !memcmp(&pEntry->key, pKey, sizeof(*pKey))) return pEntry;
  /* Another target type for the same subquery can be bound in an extra slot. */
  for (size_t i = 0; i < taosArrayGetSize(pCtx->extraCacheEntries); ++i) {
    pEntry = taosArrayGetP(pCtx->extraCacheEntries, i);
    if (!memcmp(&pEntry->key, pKey, sizeof(*pKey))) return pEntry;
  }
  return NULL;
}

int32_t qSubQCacheFetch(STaskSubJobCtx* pCtx, int32_t idx, SNode* pRes) {
  if (!pCtx || pCtx->isStream || !pCtx->pSubQCache || !pCtx->pTaskInfo || !pRes ||
      idx < 0 || idx >= taosArrayGetSize(pCtx->subCacheEntries) || idx >= taosArrayGetSize(pCtx->subEndPoints)) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  SSubQFetchReq req = {.pCtx = pCtx, .pRes = pRes, .pSource = taosArrayGetP(pCtx->subEndPoints, idx)};
  if (!req.pSource || !req.pSource->fetchMsgType) return TSDB_CODE_QRY_SUBQ_NOT_FOUND;
  int32_t code = subqBuildCacheKey(&req);
  if (code) return code;
  code = getTaskCode(pCtx->pTaskInfo);
  if (code) return code;
  SSubQCacheEntry* pSlot = subqFindBoundEntry(pCtx, idx, &req.key);
  if (pSlot) return remoteNodeCopy(pSlot->pResult, pRes);
  SSubQCacheEntry* pEntry = NULL;
  SSubQWaiter waiter = {.pTaskCtx = pCtx};
  SSubQWaitOutcome outcome = {0};
  code = subqAcquireEntry(&req, &pEntry, &waiter, &outcome);
  if (code) return code;
  if (outcome.isLeader) {
    subqLogFetch(pEntry, "missFetch", TSDB_CODE_SUCCESS);
    code = subqSendNextFetch(pEntry, 0);
    if (code) {
      SSubQMemPoolGuard guard;
      subqMemPoolEnter(&guard);
      subqFinishEntry(pEntry, code);
      subqMemPoolLeave(&guard);
    }
  }
  code = subqWaitEntry(pEntry, &waiter, &outcome);
  if (!outcome.isLeader && (outcome.waited || outcome.state == SUBQ_ENTRY_READY)) {
    SSubQCacheStat* pStat = &pCtx->pSubQCache->stat;
    (void)atomic_add_fetch_64(outcome.waited ? &pStat->hitCoalesced : &pStat->hitReady, 1);
    subqLogFetch(pEntry, outcome.waited ? "hitCoalesced" : "hitReady", code);
  }
  if (!code && outcome.state != SUBQ_ENTRY_READY) {
    code = outcome.code ? outcome.code : TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  if (code) {
    subqLogFetch(pEntry, "failed", code);
    qSubQCacheReleaseEntry(pEntry);
    return code;
  }
  code = subqBindEntryToTask(pCtx, idx, pEntry);
  return code ? code : remoteNodeCopy(pEntry->pResult, pRes);
}

const SNode* qSubQCacheEntryResult(const SSubQCacheEntry* pEntry) {
  /* A bound consumer reference is published only after observing READY under the entry lock. */
  return pEntry ? pEntry->pResult : NULL;
}

const SNode* qSubQCachePeek(STaskSubJobCtx* pCtx, int32_t idx) {
  if (!pCtx || pCtx->isStream || !pCtx->pSubQCache || !pCtx->pSubQScope || idx < 0 ||
      idx >= taosArrayGetSize(pCtx->subCacheEntries) || idx >= taosArrayGetSize(pCtx->subEndPoints)) return NULL;
  const SDownstreamSourceNode* pSource = taosArrayGetP(pCtx->subEndPoints, idx);
  if (!pSource) return NULL;
  SSubQCacheKey key;
  subqBuildProducerKey(pCtx, pSource, &key);
  SSubQCacheEntry* pMatch = NULL;
  SSubQResultCache* pCache = pCtx->pSubQCache;
  (void)taosThreadMutexLock(&pCache->lock);
  for (SSubQCacheEntry* p = pCtx->pSubQScope->pEntryHead; p; p = p->pScopeNext) {
    if (p->key.nodeType != QUERY_NODE_REMOTE_VALUE_LIST || memcmp(&p->key, &key, offsetof(SSubQCacheKey, nodeType))) {
      continue;
    }
    (void)taosThreadMutexLock(&p->lock);
    bool ready = p->state == SUBQ_ENTRY_READY;
    (void)taosThreadMutexUnlock(&p->lock);
    if (!ready) continue;
    if (pMatch) {
      pMatch = NULL;
      break;
    }
    pMatch = p;
  }
  if (pMatch) {
    subqRetainConsumer(pMatch);
    (void)atomic_add_fetch_64(&pCache->stat.peekHit, 1);
  }
  (void)taosThreadMutexUnlock(&pCache->lock);
  if (!pMatch || subqBindEntryToTask(pCtx, idx, pMatch)) return NULL;
  return pMatch->pResult;
}

#if defined(BUILD_TEST)
void qSubQCacheTestSetSendHook(FSubQCacheSendHook hook) { gSubQCacheSendHook = hook; }

void qSubQCacheTestSetWaitConfig(int64_t sliceMs, int32_t maxSlices) {
  gSubqSliceMs = sliceMs > 0 ? sliceMs : SUBQ_CACHE_DEFAULT_WAIT_SLICE_MS;
  gSubqMaxSlices = maxSlices > 0 ? maxSlices : SUBQ_CACHE_DEFAULT_MAX_SLICES;
}

void qSubQCacheTestGetStat(const SSubQResultCache* pCache, SSubQCacheStat* pOut) {
  /* Project atomic loads accept volatile, non-const pointers. */
  SSubQCacheStat* pStat = (SSubQCacheStat*)&pCache->stat;
  pOut->missFetch = atomic_load_64(&pStat->missFetch);
  pOut->hitReady = atomic_load_64(&pStat->hitReady);
  pOut->hitCoalesced = atomic_load_64(&pStat->hitCoalesced);
  pOut->peekHit = atomic_load_64(&pStat->peekHit);
  pOut->evictLarge = atomic_load_64(&pStat->evictLarge);
  pOut->abortNoWaiter = atomic_load_64(&pStat->abortNoWaiter);
  pOut->scopeCleaned = atomic_load_64(&pStat->scopeCleaned);
}

int32_t qSubQCacheTestGetMapSize(SSubQResultCache* pCache) {
  (void)taosThreadMutexLock(&pCache->lock);
  int32_t size = taosHashGetSize(pCache->pMap);
  (void)taosThreadMutexUnlock(&pCache->lock);
  return size;
}

int32_t qSubQCacheTestGetScopeSize(SSubQResultCache* pCache) {
  (void)taosThreadMutexLock(&pCache->lock);
  int32_t size = taosHashGetSize(pCache->pQueryScopes);
  (void)taosThreadMutexUnlock(&pCache->lock);
  return size;
}

int32_t qSubQCacheTestGetActiveEntries(const SSubQResultCache* pCache) {
  return atomic_load_32((volatile int32_t*)&pCache->activeEntries);
}

int64_t qSubQCacheTestGetTotalBytes(SSubQResultCache* pCache) {
  (void)taosThreadMutexLock(&pCache->lock);
  int64_t bytes = pCache->totalBytes;
  (void)taosThreadMutexUnlock(&pCache->lock);
  return bytes;
}

int64_t qSubQCacheTestGetConsumerOnlyBytes(SSubQResultCache* pCache) {
  (void)taosThreadMutexLock(&pCache->lock);
  int64_t bytes = pCache->consumerOnlyBytes;
  (void)taosThreadMutexUnlock(&pCache->lock);
  return bytes;
}
#endif
