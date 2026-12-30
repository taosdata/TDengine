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

#include "bseCache.h"
#include "tdef.h"

typedef struct {
  int32_t cap;
  int32_t size;

  SHashObj *pCache;
  SList    *lruList;

  SCacheFreeElemFn freeElemFunc;
  TdThreadMutex    mutex;
} SLruCache;

static int32_t lruCacheCreate(int32_t cap, int32_t keySize, SCacheFreeElemFn freeElemFunc, SLruCache **pCache);
static int32_t lruCacheGet(SLruCache *pCache, SSeqRange *key, int32_t keyLen, void **pElem);
static int32_t lruCachePut(SLruCache *pCache, SSeqRange *key, int32_t keyLen, void *pElem);
static int32_t lruCacheRemove(SLruCache *pCache, SSeqRange *key, int32_t keyLen);
static int32_t lruCacheRemoveNolock(SLruCache *pCache, SSeqRange *key, int32_t keyLen);
static int32_t lrcCacheResize(SLruCache *pCache, int32_t newCap);
static void    lruCacheFree(SLruCache *pCache);
static void    freeItemInListNode(SListNode *pItem, CacheFreeFn fn);
static void    lruCacheClear(SLruCache *pCache);

void freeItemInListNode(SListNode *pItem, CacheFreeFn fn) {
  if (pItem == NULL || fn == NULL) return;
  SCacheItem *pCacheItem = *(SCacheItem **)pItem->data;
  if (pCacheItem->pItem != NULL) {
    fn(pCacheItem->pItem);
  }
}

int32_t lruCacheCreate(int32_t cap, int32_t keySize, SCacheFreeElemFn freeElemFunc, SLruCache **pCache) {
  int32_t code = 0;
  int32_t lino = 0;

  SLruCache *p = taosMemoryCalloc(1, sizeof(SLruCache));
  if (p == NULL) {
    return (terrno != 0 ? terrno : TSDB_CODE_OUT_OF_MEMORY);
  }
  p->cap = cap;
  p->lruList = tdListNew(sizeof(SCacheItem *));
  if (p->lruList == NULL) {
    TSDB_CHECK_CODE(code = (terrno != 0 ? terrno : TSDB_CODE_OUT_OF_MEMORY), lino, _error);
  }
  p->pCache = taosHashInit(16, MurmurHash3_32, true, HASH_NO_LOCK);
  if (p->pCache == NULL) {
    TSDB_CHECK_CODE(code = (terrno != 0 ? terrno : TSDB_CODE_OUT_OF_MEMORY), lino, _error);
  }

  p->freeElemFunc = freeElemFunc;

  code = taosThreadMutexInit(&p->mutex, NULL);
  TSDB_CHECK_CODE(code, lino, _error);
  *pCache = p;
  return code;

_error:
  // lruCacheFree() assumes a fully initialized cache (non-NULL list/hash and an initialized
  // mutex), so tear down only what was actually created here
  if (p != NULL) {
    if (p->pCache != NULL) taosHashCleanup(p->pCache);
    if (p->lruList != NULL) tdListFree(p->lruList);
    taosMemoryFree(p);
  }
  bseError("failed to create cache lru at line %d since %s", lino, tstrerror(code));
  return code;
}

int32_t lruCacheGet(SLruCache *pCache, SSeqRange *key, int32_t keyLen, void **pElem) {
  int32_t code = 0;
  int32_t lino = 0;

  (void)taosThreadMutexLock(&pCache->mutex);

  SCacheItem **ppItem = taosHashGet(pCache->pCache, key, keyLen);
  if (ppItem == NULL || *ppItem == NULL) {
    TSDB_CHECK_CODE(code = TSDB_CODE_NOT_FOUND, lino, _error);
  }
  SCacheItem *pItem = (SCacheItem *)*ppItem;

  pItem->pNode = tdListPopNode(pCache->lruList, pItem->pNode);
  tdListPrependNode(pCache->lruList, pItem->pNode);

  bseCacheRefItem(pItem);

  *pElem = pItem;

_error:
  if (code != 0) {
    bseDebug("failed to get cache lru at line %d since %s", lino, tstrerror(code));
  }
  (void)taosThreadMutexUnlock(&pCache->mutex);
  return code;
}

// On success the cache owns pElem; if ppRef is not NULL the caller additionally gets one reference on the new item
// (taken under the cache mutex) and must release it with bseCacheUnrefItem. On failure pElem is still owned by the
// caller.
int32_t cacheLRUPut(SLruCache *pCache, SSeqRange *key, int32_t keyLen, void *pElem, SCacheItem **ppRef) {
  int32_t code = 0;
  int32_t lino = 0;
  SCacheItem *pItem = NULL;
  SListNode *pListNode = NULL;

  (void)taosThreadMutexLock(&pCache->mutex);

  SCacheItem **ppItem = taosHashGet(pCache->pCache, key, keyLen);
  if (ppItem != NULL && *ppItem != NULL) {
    code = lruCacheRemoveNolock(pCache, key, keyLen);
    TSDB_CHECK_CODE(code, lino, _error);
  }

  while (pCache->size >= pCache->cap) {
    SListNode *pNode = tdListGetTail(pCache->lruList);
    if (pNode != NULL) {
      SCacheItem *pCacheItem = *(SCacheItem **)pNode->data;
      code = lruCacheRemoveNolock(pCache, &pCacheItem->pKey, sizeof(pCacheItem->pKey));
      TSDB_CHECK_CODE(code, lino, _error);
    }
  }

  pItem = taosMemCalloc(1, sizeof(SCacheItem));
  if (pItem == NULL) {
    TSDB_CHECK_CODE(code = terrno, lino, _error);
  }

  pItem->pItem = pElem;
  pItem->pKey = *(SSeqRange *)key;
  pItem->freeFunc = pCache->freeElemFunc;

  pListNode = tdListAdd(pCache->lruList, &pItem);
  if (pListNode == NULL) {
    TSDB_CHECK_CODE(code = (terrno != 0 ? terrno : TSDB_CODE_OUT_OF_MEMORY), lino, _error);
  }
  pItem->pNode = pListNode;

  code = taosHashPut(pCache->pCache, key, keyLen, &pItem, sizeof(SCacheItem *));
  // on failure the cleanup below unlinks pListNode again (otherwise the item is list-linked
  // but hash-absent and every later eviction misses it in the hash, failing all subsequent
  // puts on this cache) and frees both the node and pItem
  TSDB_CHECK_CODE(code, lino, _error);
  bseCacheRefItem(pItem);  // reference owned by the cache
  if (ppRef != NULL) {
    bseCacheRefItem(pItem);  // reference owned by the caller, keeps the block alive against eviction
    *ppRef = pItem;
  }

_error:
  if (code != 0) {
    // A failed insertion leaves ownership of pElem with the caller.
    if (pListNode != NULL) {
      SListNode *pDetached = tdListPopNode(pCache->lruList, pListNode);
      taosMemoryFree(pDetached);
    }
    taosMemoryFree(pItem);
    bseError("failed to put cache lru at line %d since %s", lino, tstrerror(code));
  } else {
    pCache->size++;
  }
  (void)taosThreadMutexUnlock(&pCache->mutex);
  return code;
}
int32_t lruCacheRemoveNolock(SLruCache *pCache, SSeqRange *key, int32_t keyLen) {
  int32_t code = 0;
  int32_t lino = 0;

  SCacheItem **ppItem = taosHashGet(pCache->pCache, key, keyLen);
  if (ppItem == NULL || *ppItem == NULL) {
    TSDB_CHECK_CODE(code = TSDB_CODE_NOT_FOUND, lino, _error);
  }
  SCacheItem *pItem = (SCacheItem *)*ppItem;

  code = taosHashRemove(pCache->pCache, key, keyLen);
  TSDB_CHECK_CODE(code, lino, _error);

  // the popped node is owned by pItem (pItem->pNode) and released by freeCacheItem
  // when the last reference drops; do not free it here
  if (tdListPopNode(pCache->lruList, pItem->pNode) == NULL) {
    bseWarn("node does not exist in lru list");
  }

  bseCacheUnrefItem(pItem);
_error:
  if (code != 0) {
    bseError("failed to remove cache lru at line %d since %s", lino, tstrerror(code));
  } else {
    pCache->size--;
  }
  return code;
}

int32_t lruCacheResize(SLruCache *pCache, int32_t newCap) {
  int32_t code = 0;
  int32_t lino = 0;

  (void)taosThreadMutexLock(&pCache->mutex);
  pCache->cap = newCap;
  while (pCache->size > pCache->cap) {
    SListNode *pNode = tdListGetTail(pCache->lruList);
    if (pNode != NULL) {
      SCacheItem *pCacheItem = *(SCacheItem **)pNode->data;
      code = lruCacheRemoveNolock(pCache, &pCacheItem->pKey, sizeof(pCacheItem->pKey));
      TSDB_CHECK_CODE(code, lino, _error);
    }
  }
_error:
  if (code != 0) {
    bseError("failed to resize cache lru at line %d since %s", lino, tstrerror(code));
  }
  (void)taosThreadMutexUnlock(&pCache->mutex);
  return code;
}
int32_t lruCacheRemove(SLruCache *pCache, SSeqRange *key, int32_t keyLen) {
  int32_t code = 0;
  int32_t lino = 0;
  (void)taosThreadMutexLock(&pCache->mutex);
  code = lruCacheRemoveNolock(pCache, key, keyLen);
  (void)taosThreadMutexUnlock(&pCache->mutex);

  return code;
}

void lruCacheFree(SLruCache *pCache) {
  if (pCache == NULL) {
    return;
  }
  taosHashCleanup(pCache->pCache);

  while (!isListEmpty(pCache->lruList)) {
    SListNode *pNode = tdListPopTail(pCache->lruList);
    if (pNode == NULL) {
      break;
    }
    SCacheItem *pCacheItem = *(SCacheItem **)pNode->data;
    bseCacheUnrefItem(pCacheItem);
  }

  if (tdListFree(pCache->lruList) == NULL) {
    bseTrace("failed to free lru list");
  }
  pCache->lruList = NULL;

  (void)taosThreadMutexDestroy(&pCache->mutex);
  taosMemoryFree(pCache);
}
void lruCacheClear(SLruCache *pCache) {
  (void)taosThreadMutexLock(&pCache->mutex);
  while (!isListEmpty(pCache->lruList)) {
    SListNode *pNode = tdListPopTail(pCache->lruList);
    if (pNode == NULL) {
      break;
    }
    SCacheItem *pCacheItem = *(SCacheItem **)pNode->data;
    bseCacheUnrefItem(pCacheItem);
  }

  taosHashClear(pCache->pCache);
  pCache->size = 0;
  (void)taosThreadMutexUnlock(&pCache->mutex);
}

int32_t tableCacheOpen(int32_t cap, CacheFreeFn fn, STableCache **p) {
  int32_t      code = 0;
  int32_t      line = 0;
  STableCache *pCache = taosMemoryCalloc(1, sizeof(STableCache));
  if (pCache == NULL) {
    return terrno;
  }

  code = lruCacheCreate(cap, sizeof(SSeqRange), (SCacheFreeElemFn)fn, (SLruCache **)&pCache->pCache);
  if (code != 0) {
    TSDB_CHECK_CODE(code, line, _error);
  }

  pCache->size = 0;
  pCache->cap = cap;

  *p = pCache;
_error:
  if (code != 0) {
    if (p != NULL) {
      *p = NULL;
    }
    tableCacheClose(pCache);
    bseError("failed to create table cache at line %d since %s", line, tstrerror(code));
  }
  return code;
}

void tableCacheClose(STableCache *p) {
  if (p == NULL) return;

  lruCacheFree((SLruCache *)p->pCache);
  taosMemoryFree(p);
}
int32_t tableCacheClear(STableCache *p) {
  int32_t code = 0;
  if (p == NULL) return 0;

  lruCacheClear((SLruCache *)p->pCache);
  p->size = 0;
  return code;
}

int32_t tableCacheGet(STableCache *pCache, SSeqRange *key, SCacheItem **pItem) {
  int32_t code = 0;
  int32_t lino = 0;

  void *pElem = NULL;
  code = lruCacheGet(pCache->pCache, key, sizeof(*key), &pElem);
  TSDB_CHECK_CODE(code, lino, _error);

  *pItem = pElem;
_error:
  if (code != 0) {
    bseWarn("failed to get table cache at line %d since %s", lino, tstrerror(code));
  }
  return code;
}

int32_t tableCachePut(STableCache *pCache, SSeqRange *key, STableReader *pReader) {
  int32_t code = 0;
  int32_t lino = 0;

  code = cacheLRUPut(pCache->pCache, key, sizeof(*key), pReader, NULL);
  TSDB_CHECK_CODE(code, lino, _error);

_error:
  if (code != 0) {
    bseError("failed to put table cache at line %d since %s", lino, tstrerror(code));
  }
  return code;
}
int32_t tableCacheRemove(STableCache *pCache, SSeqRange *key) {
  int32_t code = 0;
  int32_t lino = 0;

  code = lruCacheRemove(pCache->pCache, key, sizeof(*key));
  TSDB_CHECK_CODE(code, lino, _error);
_error:
  if (code != 0) {
    bseError("failed to remove table cache at line %d since %s", lino, tstrerror(code));
  }
  return code;
}

int32_t tableCacheResize(STableCache *pCache, int32_t newCap) {
  int32_t code = 0;
  int32_t lino = 0;

  code = lruCacheResize((SLruCache *)pCache->pCache, newCap);
  return code;
}
int32_t blockCacheOpen(int32_t cap, SCacheFreeElemFn freeFn, SBlockCache **pCache) {
  int32_t code = 0;
  int32_t lino = 0;

  SBlockCache *p = taosMemoryCalloc(1, sizeof(SBlockCache));
  if (p == NULL) {
    return terrno;
  }
  code = lruCacheCreate(cap, sizeof(char *), freeFn, (SLruCache **)&p->pCache);
  TSDB_CHECK_CODE(code, lino, _error);

  p->size = 0;
  p->cap = cap;

  *pCache = p;
_error:
  if (code != 0) {
    blockCacheClose(p);
    bseError("failed to create block cache at line %d since %s", lino, tstrerror(code));
  }
  return code;
}
int32_t blockCacheGet(SBlockCache *pCache, SSeqRange *key, void **pBlock) {
  int32_t code = 0;
  int32_t lino = 0;

  code = lruCacheGet(pCache->pCache, (SSeqRange *)key, sizeof(SSeqRange), (void **)pBlock);
  TSDB_CHECK_CODE(code, lino, _error);

_error:
  if (code != 0) {
    bseDebug("failed to get block cache at line %d since %s", lino, tstrerror(code));
  }
  return code;
}

int32_t blockCachePut(SBlockCache *pCache, SSeqRange *key, void *pBlock) {
  return blockCachePutRef(pCache, key, pBlock, NULL);
}

// Same as blockCachePut, but also returns the new cache item holding one extra reference in *ppItem when ppItem is
// not NULL. The caller must release it with bseCacheUnrefItem. On failure the block is still owned by the caller.
int32_t blockCachePutRef(SBlockCache *pCache, SSeqRange *key, void *pBlock, SCacheItem **ppItem) {
  int32_t code = 0;
  int32_t lino = 0;

  code = cacheLRUPut(pCache->pCache, key, sizeof(SSeqRange), pBlock, ppItem);
  TSDB_CHECK_CODE(code, lino, _error);
_error:
  if (code != 0) {
    bseError("failed to put block cache at line %d since %s", lino, tstrerror(code));
  }
  return code;
}

int32_t blockCacheRemove(SBlockCache *pCache, SSeqRange *key) {
  int32_t code = 0;
  int32_t lino = 0;

  code = lruCacheRemove(pCache->pCache, key, sizeof(SSeqRange));
  TSDB_CHECK_CODE(code, lino, _error);
_error:
  if (code != 0) {
    bseError("failed to remove block cache at line %d since %s", lino, tstrerror(code));
  }
  return code;
}
void blockCacheClose(SBlockCache *p) {
  if (p == NULL) return;

  lruCacheFree((SLruCache *)p->pCache);
  taosMemoryFree(p);
}

int32_t blockCacheClear(SBlockCache *p) {
  if (p == NULL) return 0;

  lruCacheClear((SLruCache *)p->pCache);
  p->size = 0;
  return 0;
}

int32_t blockCacheResize(SBlockCache *p, int32_t newCap) {
  int32_t code = 0;
  int32_t lino = 0;

  code = lruCacheResize((SLruCache *)p->pCache, newCap);

  return code;
}

void freeCacheItem(SCacheItem *pItem) {
  if (pItem == NULL) return;
  if (pItem->pNode != NULL) {
    freeItemInListNode(pItem->pNode, pItem->freeFunc);
    taosMemoryFree(pItem->pNode);
  }
  taosMemoryFree(pItem);
}

void bseCacheRefItem(SCacheItem *pItem) {
  if (pItem == NULL) return;
  T_REF_INC(pItem);
}

void bseCacheUnrefItem(SCacheItem *pItem) {
  if (pItem == NULL) return;
  T_REF_DEC(pItem);
  if (T_REF_VAL_GET(pItem) == 0) {
    freeCacheItem(pItem);
  }
}