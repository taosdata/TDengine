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

#include "tsimplehash.h"
#include "taoserror.h"
#include "tlog.h"
#include "tdef.h"

#define SHASH_DEFAULT_LOAD_FACTOR 0.75
#define HASH_MAX_CAPACITY         (1024 * 1024 * 16L)
#define SHASH_NEED_RESIZE(_h)     ((_h)->size >= (_h)->capacity * SHASH_DEFAULT_LOAD_FACTOR)

#define GET_SHASH_NODE_DATA(_n)     (((SHNode*)_n)->data)

#define HASH_INDEX(v, c) ((v) & ((c)-1))

struct SSHashObj {
  SHNode        **hashList;
  size_t          capacity;  // number of slots
  int64_t         size;      // number of elements in hash table
  _hash_fn_t      hashFp;    // hash function
  size_t          payloadBytes;
  _hash_free_fn_t freeFp;    // free function
  size_t          extendedNodes;
};

static FORCE_INLINE int32_t taosHashCapacity(int32_t length) {
  int32_t len = (length < HASH_MAX_CAPACITY ? length : HASH_MAX_CAPACITY);

  int32_t i = 4;
//  while ((i * SHASH_DEFAULT_LOAD_FACTOR) < len) i = (i << 1u);
  while (i < len) i = (i << 1u);
  return i;
}

SSHashObj *tSimpleHashInit(size_t capacity, _hash_fn_t fn) {
  if (fn == NULL) {
    return NULL;
  }

  if (capacity == 0) {
    capacity = 4;
  }

  SSHashObj *pHashObj = (SSHashObj *)taosMemoryMalloc(sizeof(SSHashObj));
  if (!pHashObj) {
    return NULL;
  }

  // the max slots is not defined by user
  pHashObj->hashFp = fn;
  pHashObj->capacity = taosHashCapacity((int32_t)capacity);
  pHashObj->payloadBytes = 0;

  pHashObj->freeFp = NULL;
  pHashObj->extendedNodes = 0;
  pHashObj->size = 0;
  
  pHashObj->hashList = (SHNode **)taosMemoryCalloc(pHashObj->capacity, sizeof(void *));
  if (!pHashObj->hashList) {
    taosMemoryFree(pHashObj);
    return NULL;
  }

  return pHashObj;
}

int32_t tSimpleHashGetSize(const SSHashObj *pHashObj) {
  if (!pHashObj) {
    return 0;
  }
  return (int32_t) pHashObj->size;
}

void tSimpleHashSetFreeFp(SSHashObj* pHashObj, _hash_free_fn_t freeFp) {
  pHashObj->freeFp = freeFp;
}

static size_t nodePrefixSize(size_t keyLen, size_t dataLen) {
  if (tSimpleHashHasLengthPrefix(keyLen, dataLen)) return sizeof(SHNodeLengths);
  return 0;
}

static bool nodeFits(size_t keyLen, size_t dataLen) {
  size_t overhead = sizeof(SHNode) + nodePrefixSize(keyLen, dataLen);
  size_t available = INT32_MAX - overhead;
  return keyLen <= available && dataLen <= available - keyLen;
}

static SHNode *doCreateHashNode(SSHashObj *pHashObj, const void *key,
                                size_t keyLen, const void *data, size_t dataLen,
                                uint32_t hashVal) {
  size_t prefix = nodePrefixSize(keyLen, dataLen);
  size_t size = prefix + sizeof(SHNode) + keyLen + dataLen;
  char  *allocation = taosMemoryMalloc((int32_t)size);
  if (!allocation) {
    return NULL;
  }

  SHNode *pNewNode = (SHNode *)(allocation + prefix);
  if (prefix) {
    SHNodeLengths lengths = {keyLen, dataLen};
    memcpy(allocation, &lengths, sizeof(lengths));
    pNewNode->keyLen = SHASH_INLINE_KEY_MAX;
    pNewNode->dataLen = SHASH_INLINE_DATA_MAX;
    ++pHashObj->extendedNodes;
  } else {
    pNewNode->keyLen = (uint32_t)keyLen;
    pNewNode->dataLen = (uint32_t)dataLen;
  }
  pNewNode->next = NULL;
  pNewNode->hashVal = hashVal;
  pHashObj->payloadBytes += keyLen + dataLen;

  if (data) {
    memcpy(pNewNode->data, data, dataLen);
  }
  memcpy(pNewNode->data + dataLen, key, keyLen);
  return pNewNode;
}

static void freeHashNode(SSHashObj *pHashObj, SHNode *pNode) {
  SHNodeLengths lengths = tSimpleHashNodeLengths(pNode);
  pHashObj->payloadBytes -= (size_t)(lengths.keyLen + lengths.dataLen);
  char *allocation = (char *)pNode;
  if (tSimpleHashHasLengthPrefix(pNode->keyLen, pNode->dataLen)) {
    allocation -= sizeof(SHNodeLengths);
    --pHashObj->extendedNodes;
  }
  if (pHashObj->freeFp) {
    pHashObj->freeFp(pNode->data);
  }
  taosMemoryFree(allocation);
}

static int32_t tSimpleHashTableResize(SSHashObj *pHashObj) {
  int32_t code = 0;
  if (!SHASH_NEED_RESIZE(pHashObj)) {
    return code;
  }

  int32_t newCapacity = (int32_t)(pHashObj->capacity << 1u);
  if (newCapacity > HASH_MAX_CAPACITY) {
    uDebug("current capacity:%" PRIzu ", maximum capacity:%" PRId32 ", no resize applied due to limitation is reached",
           pHashObj->capacity, (int32_t)HASH_MAX_CAPACITY);
    return code;
  }

//  int64_t st = taosGetTimestampUs();
  void   *pNewEntryList = taosMemoryRealloc(pHashObj->hashList, POINTER_BYTES * newCapacity);
  if (!pNewEntryList) {
    uWarn("hash resize failed due to out of memory, capacity remain:%zu", pHashObj->capacity);
    return terrno;
  }

  size_t inc = newCapacity - pHashObj->capacity;
  memset((char *)pNewEntryList + pHashObj->capacity * POINTER_BYTES, 0, inc * sizeof(void *));

  pHashObj->hashList = pNewEntryList;
  pHashObj->capacity = newCapacity;

  for (int32_t idx = 0; idx < pHashObj->capacity; ++idx) {
    SHNode *pNode = pHashObj->hashList[idx];
    if (!pNode) {
      continue;
    }

    SHNode *pNext = NULL;
    SHNode *pPrev = NULL;

    while (pNode != NULL) {
      int32_t newIdx = HASH_INDEX(pNode->hashVal, pHashObj->capacity);
      pNext = pNode->next;
      if (newIdx != idx) {
        if (!pPrev) {
          pHashObj->hashList[idx] = pNext;
        } else {
          pPrev->next = pNext;
        }

        pNode->next = pHashObj->hashList[newIdx];
        pHashObj->hashList[newIdx] = pNode;
      } else {
        pPrev = pNode;
      }

      pNode = pNext;
    }
  }

//  int64_t et = taosGetTimestampUs();
  //  uDebug("hash table resize completed, new capacity:%d, load factor:%f, elapsed time:%fms",
  //  (int32_t)pHashObj->capacity,
  //         ((double)pHashObj->size) / pHashObj->capacity, (et - st) / 1000.0);
  return code;
}

static FORCE_INLINE bool nodeKeyMatches(SHNode *pNode, const void *key,
                                        size_t keyLen) {
  size_t storedLen;
  void  *stored = tSimpleHashGetKey(pNode->data, &storedLen);
  return storedLen == keyLen && memcmp(stored, key, keyLen) == 0;
}

static FORCE_INLINE SHNode *doSearchInEntryList(SSHashObj *pHashObj,
                                               const void *key, size_t keyLen,
                                               int32_t index) {
  SHNode *pNode = pHashObj->hashList[index];
  while (pNode) {
    if (nodeKeyMatches(pNode, key, keyLen)) {
      break;
    }
    pNode = pNode->next;
  }

  return pNode;
}

static int32_t doPut(SSHashObj *pHashObj, const void *key, size_t keyLen,
                     const void *data, size_t dataLen, SHNode **result,
                     bool *inserted) {
  if (!pHashObj || !key || !nodeFits(keyLen, dataLen)) {
    return TSDB_CODE_INVALID_PARA;
  }

  uint32_t hashVal = pHashObj->hashFp(key, (uint32_t)keyLen);
  int32_t slot = HASH_INDEX(hashVal, pHashObj->capacity);
  SHNode *pNode = doSearchInEntryList(pHashObj, key, keyLen, slot);
  if (inserted) *inserted = false;
  if (!pNode) {
    if (SHASH_NEED_RESIZE(pHashObj)) {
      int32_t code = tSimpleHashTableResize(pHashObj);
      if (code != TSDB_CODE_SUCCESS) return code;
      slot = HASH_INDEX(hashVal, pHashObj->capacity);
    }
    pNode = doCreateHashNode(pHashObj, key, keyLen, data, dataLen, hashVal);
    if (!pNode) return terrno;
    pNode->next = pHashObj->hashList[slot];
    pHashObj->hashList[slot] = pNode;
    pHashObj->size++;
    if (inserted) *inserted = true;
  } else if (data) {
    if (dataLen > tSimpleHashNodeLengths(pNode).dataLen) {
      return TSDB_CODE_INVALID_PARA;
    }
    // Only unconditional Put replaces an existing value.
    if (!inserted) memcpy(GET_SHASH_NODE_DATA(pNode), data, dataLen);
  }
  if (result) *result = pNode;
  return TSDB_CODE_SUCCESS;
}

int32_t tSimpleHashPut(SSHashObj *pHashObj, const void *key, size_t keyLen,
                       const void *data, size_t dataLen) {
  return doPut(pHashObj, key, keyLen, data, dataLen, NULL, NULL);
}

int32_t tSimpleHashGetOrPut(SSHashObj *hash, const void *key, size_t keyLen,
                            const void *data, size_t dataLen, void **storedData,
                            bool *inserted) {
  if (!storedData || !inserted || !data || !dataLen) {
    return TSDB_CODE_INVALID_PARA;
  }
  SHNode *node = NULL;
  int32_t code = doPut(hash, key, keyLen, data, dataLen, &node, inserted);
  if (code == TSDB_CODE_SUCCESS) *storedData = node->data;
  return code;
}

int32_t tSimpleHashGetOrPutKey(SSHashObj *pHashObj, const void *key,
                               size_t keyLen, const void **storedKey,
                               bool *inserted) {
  if (!storedKey || !inserted) return TSDB_CODE_INVALID_PARA;
  SHNode *pNode = NULL;
  int32_t code = doPut(pHashObj, key, keyLen, NULL, 0, &pNode, inserted);
  if (code == TSDB_CODE_SUCCESS) {
    *storedKey = tSimpleHashGetKey(pNode->data, NULL);
  }
  return code;
}

static FORCE_INLINE bool taosHashTableEmpty(const SSHashObj *pHashObj) { return tSimpleHashGetSize(pHashObj) == 0; }

void *tSimpleHashGet(SSHashObj *pHashObj, const void *key, size_t keyLen) {
  if (!pHashObj || taosHashTableEmpty(pHashObj) || !key ||
      !nodeFits(keyLen, 0)) {
    return NULL;
  }

  uint32_t hashVal = (*pHashObj->hashFp)(key, (uint32_t)keyLen);

  int32_t slot = HASH_INDEX(hashVal, pHashObj->capacity);
  SHNode *pNode = pHashObj->hashList[slot];
  if (!pNode) {
    return NULL;
  }

  char *data = NULL;
  pNode = doSearchInEntryList(pHashObj, key, keyLen, slot);
  if (pNode != NULL) {
    data = GET_SHASH_NODE_DATA(pNode);
  }

  return data;
}

int32_t tSimpleHashRemove(SSHashObj *pHashObj, const void *key, size_t keyLen) {
  int32_t code = TSDB_CODE_INVALID_PARA;
  if (!pHashObj || !key || !nodeFits(keyLen, 0)) {
    return code;
  }

  uint32_t hashVal = (*pHashObj->hashFp)(key, (uint32_t)keyLen);

  int32_t slot = HASH_INDEX(hashVal, pHashObj->capacity);

  SHNode *pNode = pHashObj->hashList[slot];
  SHNode *pPrev = NULL;
  while (pNode) {
    if (nodeKeyMatches(pNode, key, keyLen)) {
      if (!pPrev) {
        pHashObj->hashList[slot] = pNode->next;
      } else {
        pPrev->next = pNode->next;
      }

      freeHashNode(pHashObj, pNode);
      pHashObj->size -= 1;
      code = TSDB_CODE_SUCCESS;
      break;
    }
    pPrev = pNode;
    pNode = pNode->next;
  }

  return code;
}

int32_t tSimpleHashIterateRemove(SSHashObj *pHashObj, const void *key, size_t keyLen, void **pIter, int32_t *iter) {
  if (!pHashObj || !key || !nodeFits(keyLen, 0)) {
    return TSDB_CODE_FAILED;
  }

  uint32_t hashVal = (*pHashObj->hashFp)(key, (uint32_t)keyLen);

  int32_t slot = HASH_INDEX(hashVal, pHashObj->capacity);

  SHNode *pNode = pHashObj->hashList[slot];
  SHNode *pPrev = NULL;
  while (pNode) {
    if (nodeKeyMatches(pNode, key, keyLen)) {
      if (!pPrev) {
        pHashObj->hashList[slot] = pNode->next;
      } else {
        pPrev->next = pNode->next;
      }

      if (*pIter == (void *)GET_SHASH_NODE_DATA(pNode)) {
        *pIter = pPrev ? GET_SHASH_NODE_DATA(pPrev) : NULL;
      }

      freeHashNode(pHashObj, pNode);
      pHashObj->size -= 1;
      break;
    }
    pPrev = pNode;
    pNode = pNode->next;
  }

  return TSDB_CODE_SUCCESS;
}

void tSimpleHashClear(SSHashObj *pHashObj) {
  if (!pHashObj || taosHashTableEmpty(pHashObj)) {
    return;
  }

  SHNode *pNode = NULL, *pNext = NULL;
  for (int32_t i = 0; i < pHashObj->capacity; ++i) {
    pNode = pHashObj->hashList[i];
    if (!pNode) {
      continue;
    }

    while (pNode) {
      pNext = pNode->next;
      freeHashNode(pHashObj, pNode);
      pNode = pNext;
    }

    pHashObj->hashList[i] = NULL;
  }

  pHashObj->size = 0;
}

void tSimpleHashCleanup(SSHashObj *pHashObj) {
  if (!pHashObj) {
    return;
  }

  tSimpleHashClear(pHashObj);
  taosMemoryFreeClear(pHashObj->hashList);
  taosMemoryFree(pHashObj);
}

size_t tSimpleHashGetMemSize(const SSHashObj *pHashObj) {
  if (!pHashObj) {
    return 0;
  }

  return sizeof(SSHashObj) + pHashObj->capacity * sizeof(void *) +
         sizeof(SHNode) * pHashObj->size +
         sizeof(SHNodeLengths) * pHashObj->extendedNodes;
}

size_t tSimpleHashGetPayloadSize(const SSHashObj *pHashObj) {
  return pHashObj ? pHashObj->payloadBytes : 0;
}

void *tSimpleHashIterate(const SSHashObj *pHashObj, void *data, int32_t *iter) {
  if (!pHashObj) {
    return NULL;
  }

  SHNode *pNode = NULL;

  if (!data) {
    for (int32_t i = *iter; i < pHashObj->capacity; ++i) {
      pNode = pHashObj->hashList[i];
      if (!pNode) {
        continue;
      }
      *iter = i;
      return GET_SHASH_NODE_DATA(pNode);
    }
    return NULL;
  }

  pNode = (SHNode *)((char *)data - offsetof(SHNode, data));

  if (pNode->next) {
    return GET_SHASH_NODE_DATA(pNode->next);
  }

  ++(*iter);
  for (int32_t i = *iter; i < pHashObj->capacity; ++i) {
    pNode = pHashObj->hashList[i];
    if (!pNode) {
      continue;
    }
    *iter = i;
    return GET_SHASH_NODE_DATA(pNode);
  }

  return NULL;
}
