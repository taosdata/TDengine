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

#ifndef TDENGINE_TSIMPLEHASH_H
#define TDENGINE_TSIMPLEHASH_H

#include "tarray.h"
#include "thash.h"

#ifdef __cplusplus
extern "C" {
#endif

/**
 * @brief single thread hash
 *
 */
typedef struct SSHashObj SSHashObj;

/**
 * init the hash table
 *
 * @param capacity    initial capacity of the hash table
 * @param fn          hash function to generate the hash value
 * @return
 */
SSHashObj *tSimpleHashInit(size_t capacity, _hash_fn_t fn);

/**
 * return the size of hash table
 * @param pHashObj
 * @return
 */
int32_t tSimpleHashGetSize(const SSHashObj *pHashObj);

/**
 * set the free function pointer
 * @param pHashObj
 * @param freeFp
 */
void tSimpleHashSetFreeFp(SSHashObj* pHashObj, _hash_free_fn_t freeFp);

int32_t tSimpleHashPrint(const SSHashObj *pHashObj);

/**
 * @brief put element into hash table, if the element with the same key exists, update it
 *
 * @param pHashObj
 * @param key
 * @param keyLen
 * @param data
 * @param dataLen
 * @return int32_t
 */
// An update supplying more bytes than the original value capacity returns
// TSDB_CODE_INVALID_PARA and preserves the existing key and value.
int32_t tSimpleHashPut(SSHashObj *pHashObj, const void *key, size_t keyLen,
                       const void *data, size_t dataLen);

// Only copy data on insertion. The returned value and its key remain valid
// across resizes until the entry is removed or the table cleared or freed.
int32_t tSimpleHashGetOrPut(SSHashObj *hash, const void *key, size_t keyLen,
                            const void *data, size_t dataLen, void **storedData,
                            bool *inserted);

// The stored key remains valid across resizes until removal or cleanup.
int32_t tSimpleHashGetOrPutKey(SSHashObj *pHashObj, const void *key,
                               size_t keyLen, const void **storedKey,
                               bool *inserted);

/**
 * @brief single search that inserts when the key is absent and returns the node payload.
 *
 * The payload is overwritten only when data != NULL. When inserted is true and data == NULL,
 * the payload bytes are uninitialized and belong to the caller.
 */
int32_t tSimpleHashGetOrPut(SSHashObj *pHashObj, const void *key, size_t keyLen,
                            const void *data, size_t dataLen, void **ppData,
                            bool *pInserted);
/*
 * Fetch the node payload for key, inserting a zeroed payload of dataLen bytes when the key is
 * absent. Unlike tSimpleHashGetOrPut a payload already stored for the key is never overwritten.
 */
int32_t tSimpleHashGetOrInsert(SSHashObj *pHashObj, const void *key, size_t keyLen,
                               size_t dataLen, void **ppData, bool *pInserted);

/**
 * @brief opt-in arena allocation for hash nodes.
 *
 * Nodes are bump-allocated from pages of pageSize bytes and released in bulk by
 * tSimpleHashCleanup; tSimpleHashClear resets the bump cursor so the pages are reused.
 * Must be called before the first insert. Removal does not reclaim node memory in this mode.
 */
int32_t tSimpleHashEnableArena(SSHashObj *pHashObj, size_t pageSize);
void   *tSimpleHashGetUserData(const SSHashObj *pHashObj);
void    tSimpleHashSetUserData(SSHashObj *pHashObj, void *userData);

/**
 * return the payload data with the specified key
 *
 * @param pHashObj
 * @param key
 * @param keyLen
 * @return
 */
void *tSimpleHashGet(SSHashObj *pHashObj, const void *key, size_t keyLen);

/**
 * remove item with the specified key
 * @param pHashObj
 * @param key
 * @param keyLen
 */
int32_t tSimpleHashRemove(SSHashObj *pHashObj, const void *key, size_t keyLen);

/**
 * remove item with the specified key during hash iterate
 *
 * @param pHashObj
 * @param key
 * @param keyLen
 * @param pIter
 * @param iter
 * @return int32_t
 */
int32_t tSimpleHashIterateRemove(SSHashObj *pHashObj, const void *key, size_t keyLen, void **pIter, int32_t *iter);

/**
 * Clear the hash table.
 * @param pHashObj
 */
void tSimpleHashClear(SSHashObj *pHashObj);

/**
 * Clean up hash table and release all allocated resources.
 * @param handle
 */
void tSimpleHashCleanup(SSHashObj *pHashObj);

// Table, buckets, node headers and extended length prefixes only.
size_t tSimpleHashGetMemSize(const SSHashObj *pHashObj);

// Allocated key and value bytes. A shorter update retains the old capacity.
size_t tSimpleHashGetPayloadSize(const SSHashObj *pHashObj);

#pragma pack(push, 4)
typedef struct SHNode {
  struct SHNode *next;
  uint32_t       keyLen : 20;
  uint32_t       dataLen : 12;
  uint32_t       hashVal;
  char           data[];
} SHNode;
#pragma pack(pop)

#define SHASH_INLINE_KEY_MAX  ((1U << 20) - 1)
#define SHASH_INLINE_DATA_MAX ((1U << 12) - 1)

// Both marker fields together locate this prefix immediately before SHNode.
// Its size preserves the alignment of the payload and the stored key.
typedef struct {
  uint64_t keyLen;
  uint64_t dataLen;
} SHNodeLengths;

static FORCE_INLINE bool tSimpleHashHasLengthPrefix(size_t keyLen,
                                                    size_t dataLen) {
  return keyLen > SHASH_INLINE_KEY_MAX || dataLen > SHASH_INLINE_DATA_MAX ||
         (keyLen == SHASH_INLINE_KEY_MAX && dataLen == SHASH_INLINE_DATA_MAX);
}

static FORCE_INLINE SHNodeLengths tSimpleHashNodeLengths(const SHNode *node) {
  SHNodeLengths lengths = {node->keyLen, node->dataLen};
  if (tSimpleHashHasLengthPrefix(node->keyLen, node->dataLen)) {
    memcpy(&lengths, (const char *)node - sizeof(lengths), sizeof(lengths));
  }
  return lengths;
}

static FORCE_INLINE size_t tSimpleHashGetDataLen(const void *data) {
  const char *header = (const char *)data - offsetof(SHNode, data);
  return (size_t)tSimpleHashNodeLengths((const SHNode *)header).dataLen;
}

/**
 * Get the corresponding key information for a given data in hash table
 * @param data
 * @param keyLen
 * @return
 */
static FORCE_INLINE void *tSimpleHashGetKey(void *data, size_t *keyLen) {
  SHNode *node = (SHNode *)((char *)data - offsetof(SHNode, data));
  SHNodeLengths lengths = tSimpleHashNodeLengths(node);
  if (keyLen) *keyLen = (size_t)lengths.keyLen;
  return (char *)data + (size_t)lengths.dataLen;
}

/**
 * Create the hash table iterator
 * @param pHashObj
 * @param data
 * @param iter
 * @return void*
 */
void *tSimpleHashIterate(const SSHashObj *pHashObj, void *data, int32_t *iter);

#ifdef __cplusplus
}
#endif
#endif  // TDENGINE_TSIMPLEHASH_H
