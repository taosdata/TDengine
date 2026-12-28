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

#include "functionMgt.h"
#include "tsdb.h"
#ifndef _WIN32
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

#ifdef USE_ROCKSDB
#include <rocksdb/c.h>
#endif

#include "tsdbDataFileRW.h"
#include "tsdbFS2.h"
#include "tsdbIter.h"
#include "tsdbReadUtil.h"
#include "tss.h"
#include "vnd.h"


void tsdbLRUCacheRelease(SLRUCache *cache, LRUHandle *handle, bool eraseIfLastRef) {
  if (!taosLRUCacheRelease(cache, handle, eraseIfLastRef)) {
    tsdbTrace(" release lru cache failed");
  }
}

#ifdef USE_SHARED_STORAGE

static int32_t tsdbOpenBCache(STsdb *pTsdb) {
  int32_t code = 0, lino = 0;
  int32_t szPage = pTsdb->pVnode->config.tsdbPageSize;
  int64_t szBlock = tsSsBlockSize <= 1024 ? 1024 : tsSsBlockSize;

  SLRUCache *pCache = taosLRUCacheInit((int64_t)tsSsBlockCacheSize * szBlock * szPage, 0, .5);
  if (pCache == NULL) {
    TAOS_CHECK_GOTO(TSDB_CODE_OUT_OF_MEMORY, &lino, _err);
  }

  taosLRUCacheSetStrictCapacity(pCache, false);

  (void)taosThreadMutexInit(&pTsdb->bMutex, NULL);

  pTsdb->bCache = pCache;

_err:
  if (code) {
    tsdbError("tsdb/bcache: vgId:%d, %s failed at line %d since %s.", TD_VID(pTsdb->pVnode), __func__, lino,
              tstrerror(code));
  }

  TAOS_RETURN(code);
}

static void tsdbCloseBCache(STsdb *pTsdb) {
  SLRUCache *pCache = pTsdb->bCache;
  if (pCache) {
    int32_t elems = taosLRUCacheGetElems(pCache);
    tsdbTrace("vgId:%d, elems: %d", TD_VID(pTsdb->pVnode), elems);
    taosLRUCacheEraseUnrefEntries(pCache);
    elems = taosLRUCacheGetElems(pCache);
    tsdbTrace("vgId:%d, elems: %d", TD_VID(pTsdb->pVnode), elems);

    taosLRUCacheCleanup(pCache);

    (void)taosThreadMutexDestroy(&pTsdb->bMutex);
  }
}

static int32_t tsdbOpenPgCache(STsdb *pTsdb) {
  int32_t code = 0, lino = 0;
  int32_t szPage = pTsdb->pVnode->config.tsdbPageSize;

  SLRUCache *pCache = taosLRUCacheInit((int64_t)tsSsPageCacheSize * szPage, 0, .5);
  if (pCache == NULL) {
    TAOS_CHECK_GOTO(TSDB_CODE_OUT_OF_MEMORY, &lino, _err);
  }

  taosLRUCacheSetStrictCapacity(pCache, false);

  (void)taosThreadMutexInit(&pTsdb->pgMutex, NULL);

  pTsdb->pgCache = pCache;

_err:
  if (code) {
    tsdbError("tsdb/pgcache: vgId:%d, open failed at line %d since %s.", TD_VID(pTsdb->pVnode), lino, tstrerror(code));
  }

  TAOS_RETURN(code);
}

static void tsdbClosePgCache(STsdb *pTsdb) {
  SLRUCache *pCache = pTsdb->pgCache;
  if (pCache) {
    int32_t elems = taosLRUCacheGetElems(pCache);
    tsdbTrace("vgId:%d, elems: %d", TD_VID(pTsdb->pVnode), elems);
    taosLRUCacheEraseUnrefEntries(pCache);
    elems = taosLRUCacheGetElems(pCache);
    tsdbTrace("vgId:%d, elems: %d", TD_VID(pTsdb->pVnode), elems);

    taosLRUCacheCleanup(pCache);

    (void)taosThreadMutexDestroy(&pTsdb->pgMutex);
  }
}

#endif  // USE_SHARED_STORAGE

#define IS_LAST_ROW_KEY(k) (((k).lflag & LFLAG_LAST) == LFLAG_LAST_ROW)
#define IS_LAST_KEY(k)     (((k).lflag & LFLAG_LAST) == LFLAG_LAST)

#define LAST_KEY_LEN (sizeof(tb_uid_t) + sizeof(int16_t) + sizeof(int8_t))

enum {
  LFLAG_LAST_ROW = 0,
  LFLAG_LAST = 1,
};

typedef struct {
  tb_uid_t uid;
  int16_t  cid;
  int8_t   lflag;
} SLastKey;

static int32_t tsdbCacheReallocSLastCol(SLastCol *pCol, size_t *pCharge);
static void    tsdbLastStoreMarkDirty(STsdb *pTsdb, const SLastKey *pKey, uint8_t op, const SLastCol *pCol);
static int32_t tsdbLastStoreOpen(STsdb *pTsdb);
static void    tsdbLastStoreCleanupTemp(const char *lastPath);
static void    tsdbLastStoreClose(STsdb *pTsdb);
static int32_t tsdbLastStoreCommit(STsdb *pTsdb);

/* The last cache used to persist to a per-vnode RocksDB at <tsdb>/cache.rdb. That engine is
 * gone; an old directory left behind is no longer read or written. Warn once and leave it
 * untouched -- cleaning up user disk data is the operator's call. */
static void tsdbWarnLegacyRocksCache(STsdb *pTsdb) {
  char    path[TSDB_PATH_LEN] = {0};
  SVnode *pVnode = pTsdb->pVnode;
  vnodeGetPrimaryPath(pVnode, false, path, TSDB_PATH_LEN);

  int32_t offset = strlen(path);
  snprintf(path + offset, TSDB_PATH_LEN - offset - 1, "%s%s%scache.rdb", TD_DIRSEP, pTsdb->name, TD_DIRSEP);
  if (taosDirExist(path)) {
    tsdbWarn("vgId:%d, legacy last cache RocksDB directory %s is ignored; remove it to reclaim disk space",
             TD_VID(pTsdb->pVnode), path);
  }
}

static int32_t tsdbOpenLastCacheCtx(STsdb *pTsdb) {
  pTsdb->lastCacheCtx.sver = -1;
  pTsdb->lastCacheCtx.suid = -1;
  pTsdb->lastCacheCtx.uid = -1;
  pTsdb->lastCacheCtx.pTSchema = NULL;
  pTsdb->lastCacheCtx.ctxArray = taosArrayInit(16, sizeof(SLastUpdateCtx));
  if (!pTsdb->lastCacheCtx.ctxArray) {
    TAOS_RETURN(terrno);
  }

  tsdbWarnLegacyRocksCache(pTsdb);
  TAOS_RETURN(TSDB_CODE_SUCCESS);
}

static void tsdbCloseLastCacheCtx(STsdb *pTsdb) {
  taosMemoryFree(pTsdb->lastCacheCtx.pTSchema);
  taosArrayDestroy(pTsdb->lastCacheCtx.ctxArray);
}

int32_t tsdbGetLastCacheStats(STsdb *pTsdb, SLastCacheStats *pStats) {
  if (pTsdb == NULL || pStats == NULL) {
    TAOS_RETURN(TSDB_CODE_INVALID_PARA);
  }

  memset(pStats, 0, sizeof(SLastCacheStats));

  TAOS_RETURN(TSDB_CODE_SUCCESS);
}

static bool tsdbKeyDeleted(TSDBKEY *key, SArray *pSkyline, int64_t *iSkyline) {
  bool deleted = false;
  while (*iSkyline > 0) {
    TSDBKEY *pItemBack = (TSDBKEY *)taosArrayGet(pSkyline, *iSkyline);
    TSDBKEY *pItemFront = (TSDBKEY *)taosArrayGet(pSkyline, *iSkyline - 1);

    if (key->ts > pItemBack->ts) {
      return false;
    } else if (key->ts >= pItemFront->ts && key->ts <= pItemBack->ts) {
      if (key->version <= pItemFront->version || (key->ts == pItemBack->ts && key->version <= pItemBack->version)) {
        // if (key->version <= pItemFront->version || key->version <= pItemBack->version) {
        return true;
      } else {
        if (*iSkyline > 1) {
          --*iSkyline;
        } else {
          return false;
        }
      }
    } else {
      if (*iSkyline > 1) {
        --*iSkyline;
      } else {
        return false;
      }
    }
  }

  return deleted;
}

// Get next non-deleted row from imem
static TSDBROW *tsdbImemGetNextRow(STbDataIter *pTbIter, SArray *pSkyline, int64_t *piSkyline) {
  int32_t code = 0;

  while (tsdbTbDataIterNext(pTbIter)) {
    TSDBROW *pMemRow = tsdbTbDataIterGet(pTbIter);
    TSDBKEY  rowKey = TSDBROW_KEY(pMemRow);
    bool     deleted = tsdbKeyDeleted(&rowKey, pSkyline, piSkyline);
    if (!deleted) {
      return pMemRow;
    }
  }

  return NULL;
}

// Get first non-deleted row from imem
static TSDBROW *tsdbImemGetFirstRow(SMemTable *imem, STbData *pIMem, STbDataIter *pTbIter, SArray *pSkyline,
                                    int64_t *piSkyline) {
  int32_t code = 0;

  tsdbTbDataIterOpen(pIMem, NULL, 1, pTbIter);
  TSDBROW *pMemRow = tsdbTbDataIterGet(pTbIter);
  if (pMemRow) {
    // if non deleted, return the found row.
    TSDBKEY rowKey = TSDBROW_KEY(pMemRow);
    bool    deleted = tsdbKeyDeleted(&rowKey, pSkyline, piSkyline);
    if (!deleted) {
      return pMemRow;
    }
  } else {
    return NULL;
  }

  // continue to find the non-deleted first row from imem, using get next row
  return tsdbImemGetNextRow(pTbIter, pSkyline, piSkyline);
}

void tsdbCacheInvalidateSchema(STsdb *pTsdb, tb_uid_t suid, tb_uid_t uid, int32_t sver) {
  SLastCacheCtx *pRCache = &pTsdb->lastCacheCtx;
  if (!pRCache->pTSchema || sver <= pTsdb->lastCacheCtx.sver) return;

  if (suid > 0 && suid == pRCache->suid) {
    pRCache->sver = -1;
    pRCache->suid = -1;
  }
  if (suid == 0 && uid == pRCache->uid) {
    pRCache->sver = -1;
    pRCache->uid = -1;
  }
}

static int32_t tsdbUpdateSkm(STsdb *pTsdb, tb_uid_t suid, tb_uid_t uid, int32_t sver) {
  SLastCacheCtx *pRCache = &pTsdb->lastCacheCtx;
  if (pRCache->pTSchema && sver == pRCache->sver) {
    if (suid > 0 && suid == pRCache->suid) {
      return 0;
    }
    if (suid == 0 && uid == pRCache->uid) {
      return 0;
    }
  }

  pRCache->suid = suid;
  pRCache->uid = uid;
  pRCache->sver = sver;
  tDestroyTSchema(pRCache->pTSchema);
  return metaGetTbTSchemaEx(pTsdb->pVnode->pMeta, suid, uid, sver, &pRCache->pTSchema);
}


/* ------------------------------------------------------------------ */
/* persistent last / last_row store (<tsdb path>/last.db)             */
/* ------------------------------------------------------------------ */
/*
 * The last cache is a cache of last()/last_row() results derived from the
 * committed data.  It is persisted in one append-only file per tsdb:
 *
 *   header : "LSTC", version, flags                          (12 bytes)
 *   frame  : u32 payloadLen, u32 fnv1a32(payload), payload
 *   payload: u32 numRecords, record[]
 *   record : u8 op, SLastKey (11 bytes)
 *            put      : u32 valueLen, SLastCol serialized bytes
 *            del      : nothing
 *            del range: i64 sKey, i64 eKey
 *
 * The log is ordered but NOT last-writer-wins: a commit may carry rows older
 * than what is already cached (out-of-order writes).  Every record therefore
 * goes through tsdbLastStoreApply(), which compares row keys.  The live commit,
 * the replay on open and the delta merge of a rebuild all share that function,
 * so they always end up in the same state.
 *
 * A key is either VALID (value in the file), NO_CACHE (value unknown, `ts` is a
 * floor: no surviving row is newer than it) or absent.  Only VALID keys answer
 * queries; everything else falls back to the raw data.
 *
 * An absent key means "never had a value" only while the store is complete.  In
 * an incomplete store (upgrade, snapshot, lost update) older raw data may hold a
 * newer row, so nothing is cached until an explicit rebuild.
 */
#define LAST_STORE_DIR_NAME   "last"
#define LAST_STORE_FILE_NAME  "last.db"
#define LAST_STORE_MAGIC      "LSTC"
#define LAST_STORE_VERSION    2
#define LAST_STORE_HDR_SIZE   12
#define LAST_STORE_FLAG_COMPLETE 0x1
#define LAST_STORE_FRAME_HDR  8
#define LAST_STORE_MAX_FRAME  (64 * 1024 * 1024)
#define LAST_STORE_FRAME_RECS 4096
#define LAST_STORE_COMPACT_SLACK (128LL * 1024 * 1024)

enum {
  LAST_STORE_OP_PUT = 0,
  LAST_STORE_OP_DEL = 1,
  LAST_STORE_OP_DEL_RANGE = 2,
};

typedef struct {
  uint8_t *p;
  size_t   len;
  size_t   cap;
} SLastStoreBuf;

static int32_t tsdbLastStoreBufReserve(SLastStoreBuf *b, size_t need) {
  if (need <= b->cap) return TSDB_CODE_SUCCESS;
  size_t cap = b->cap ? b->cap : 4096;
  while (cap < need) cap *= 2;
  uint8_t *p = taosMemoryRealloc(b->p, cap);
  if (!p) return terrno;
  b->p = p;
  b->cap = cap;
  return TSDB_CODE_SUCCESS;
}

static int32_t tsdbLastStoreBufAppend(SLastStoreBuf *b, const void *src, size_t n) {
  if (n == 0) return TSDB_CODE_SUCCESS;
  int32_t code = tsdbLastStoreBufReserve(b, b->len + n);
  if (code) return code;
  memcpy(b->p + b->len, src, n);
  b->len += n;
  return TSDB_CODE_SUCCESS;
}

static int32_t tsdbLastStoreBufU8(SLastStoreBuf *b, uint8_t v) { return tsdbLastStoreBufAppend(b, &v, 1); }
static int32_t tsdbLastStoreBufU16(SLastStoreBuf *b, uint16_t v) { return tsdbLastStoreBufAppend(b, &v, sizeof(v)); }
static int32_t tsdbLastStoreBufU32(SLastStoreBuf *b, uint32_t v) { return tsdbLastStoreBufAppend(b, &v, sizeof(v)); }
static int32_t tsdbLastStoreBufI64(SLastStoreBuf *b, int64_t v) { return tsdbLastStoreBufAppend(b, &v, sizeof(v)); }

static uint32_t tsdbLastStoreCrc(const uint8_t *p, size_t n) {
  uint32_t h = 2166136261u;
  for (size_t i = 0; i < n; ++i) {
    h ^= p[i];
    h *= 16777619u;
  }
  return h;
}

static int32_t tsdbLastStoreWriteAt(TdFilePtr f, int64_t offset, const void *buf, int64_t len) {
  const uint8_t *p = (const uint8_t *)buf;
  int64_t done = 0;
  while (done < len) {
    int64_t n = taosPWriteFile(f, p + done, len - done, offset + done);
    if (n <= 0) return terrno ? terrno : TSDB_CODE_FILE_CORRUPTED;
    done += n;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t tsdbLastStoreReadAt(TdFilePtr f, int64_t offset, void *buf, int64_t len) {
  uint8_t *p = (uint8_t *)buf;
  int64_t done = 0;
  while (done < len) {
    int64_t n = taosPReadFile(f, p + done, len - done, offset + done);
    if (n <= 0) return TSDB_CODE_FILE_CORRUPTED;
    done += n;
  }
  return TSDB_CODE_SUCCESS;
}

typedef struct {
  int64_t  gen;
  int64_t  size;
  uint8_t *base;
#ifndef _WIN32
  int      fd;
#endif
} SLastStoreMap;

static void tsdbLastStoreMapFree(SLastStoreMap *m) {
  if (!m) return;
#ifndef _WIN32
  if (m->base && m->base != MAP_FAILED && m->size > 0) {
    (void)munmap(m->base, (size_t)m->size);
  }
  if (m->fd >= 0) (void)close(m->fd);
#endif
  taosMemoryFree(m);
}

static void tsdbLastStoreMapRelease(STsdb *pTsdb) {
#ifndef _WIN32
  SLastStoreMap *old = (SLastStoreMap *)atomic_load_ptr((void *)&pTsdb->lastStoreMap);
  if (old) {
    atomic_store_ptr((void *)&pTsdb->lastStoreMap, NULL);
    tsdbLastStoreMapFree(old);
  }
#endif
}

static int32_t tsdbLastStoreMapRefresh(STsdb *pTsdb) {
#ifndef _WIN32
  (void)taosThreadMutexLock(&pTsdb->lruMutex);
  int64_t gen = pTsdb->lastStoreMapGen;
  char    path[TD_PATH_MAX];
  snprintf(path, sizeof(path), "%s", pTsdb->lastStorePath);
  int64_t fileSize = pTsdb->lastStoreFileSize;
  (void)taosThreadMutexUnlock(&pTsdb->lruMutex);

  int fd = open(path, O_RDONLY);
  if (fd < 0) return terrno;
  struct stat st;
  if (fstat(fd, &st) != 0) {
    (void)close(fd);
    return terrno;
  }
  int64_t size = (int64_t)st.st_size;
  if (size != fileSize && size > 0) {
    /* keep the mapping aligned with what the index references */
  }
  if (size <= 0) {
    (void)close(fd);
    return TSDB_CODE_SUCCESS;
  }
  /* Reserve address space beyond the current EOF so appends during commits do
   * not require remapping (and taking the write lock) on every growth. The
   * mapping is read-only; pages are populated on access and grow with the file. */
  int64_t mapLen = size * 2;
  if (mapLen < (64LL << 20)) mapLen = (64LL << 20);
  void *base = mmap(NULL, (size_t)mapLen, PROT_READ, MAP_SHARED, fd, 0);
  if (base == MAP_FAILED) {
    (void)close(fd);
    return terrno;
  }
  SLastStoreMap *nm = taosMemoryCalloc(1, sizeof(SLastStoreMap));
  if (!nm) {
    (void)munmap(base, (size_t)mapLen);
    (void)close(fd);
    return terrno;
  }
  nm->base = (uint8_t *)base;
  nm->size = mapLen;
  nm->gen = gen;
  nm->fd = fd;
  SLastStoreMap *old = (SLastStoreMap *)atomic_load_ptr((void *)&pTsdb->lastStoreMap);
  atomic_store_ptr((void *)&pTsdb->lastStoreMap, nm);
  tsdbLastStoreMapFree(old);
#else
  (void)pTsdb;
#endif
  return TSDB_CODE_SUCCESS;
}

static int32_t tsdbLastStoreAppendValue(SLastStoreBuf *b, const SValue *v) {
  int32_t code = tsdbLastStoreBufU8(b, (uint8_t)v->type);
  if (code) return code;
  if (IS_VAR_DATA_TYPE(v->type) || v->type == TSDB_DATA_TYPE_DECIMAL) {
    code = tsdbLastStoreBufU32(b, v->nData);
    if (code) return code;
    if (v->nData > 0) {
      code = tsdbLastStoreBufAppend(b, v->pData, v->nData);
      if (code) return code;
    }
  } else {
    code = tsdbLastStoreBufI64(b, v->val);
  }
  return code;
}

static int32_t tsdbLastStoreSerializeColFast(const SLastCol *c, SLastStoreBuf *b) {
  size_t need = sizeof(int64_t) + 1;
  for (int8_t i = 0; i < c->rowKey.numOfPKs; ++i) {
    const SValue *v = &c->rowKey.pks[i];
    need += 1;
    if (IS_VAR_DATA_TYPE(v->type) || v->type == TSDB_DATA_TYPE_DECIMAL) {
      need += sizeof(uint32_t) + v->nData;
    } else {
      need += sizeof(int64_t);
    }
  }
  need += 1 + sizeof(uint16_t) + 1 + 1;
  const SValue *cv = &c->colVal.value;
  if (IS_VAR_DATA_TYPE(cv->type) || cv->type == TSDB_DATA_TYPE_DECIMAL) {
    need += sizeof(uint32_t) + cv->nData;
  } else {
    need += sizeof(int64_t);
  }
  int32_t code = tsdbLastStoreBufReserve(b, b->len + need);
  if (code != TSDB_CODE_SUCCESS) return code;

  uint8_t *p = b->p + b->len;
  memcpy(p, &c->rowKey.ts, sizeof(c->rowKey.ts));
  p += sizeof(c->rowKey.ts);
  *p++ = (uint8_t)c->rowKey.numOfPKs;
  for (int8_t i = 0; i < c->rowKey.numOfPKs; ++i) {
    const SValue *v = &c->rowKey.pks[i];
    *p++ = (uint8_t)v->type;
    if (IS_VAR_DATA_TYPE(v->type) || v->type == TSDB_DATA_TYPE_DECIMAL) {
      memcpy(p, &v->nData, sizeof(uint32_t));
      p += sizeof(uint32_t);
      if (v->nData > 0) {
        memcpy(p, v->pData, v->nData);
        p += v->nData;
      }
    } else {
      memcpy(p, &v->val, sizeof(int64_t));
      p += sizeof(int64_t);
    }
  }
  *p++ = (uint8_t)c->cacheStatus;
  uint16_t cid = (uint16_t)c->colVal.cid;
  memcpy(p, &cid, sizeof(cid));
  p += sizeof(cid);
  *p++ = (uint8_t)c->colVal.flag;
  *p++ = (uint8_t)cv->type;
  if (IS_VAR_DATA_TYPE(cv->type) || cv->type == TSDB_DATA_TYPE_DECIMAL) {
    memcpy(p, &cv->nData, sizeof(uint32_t));
    p += sizeof(uint32_t);
    if (cv->nData > 0) {
      memcpy(p, cv->pData, cv->nData);
      p += cv->nData;
    }
  } else {
    memcpy(p, &cv->val, sizeof(int64_t));
    p += sizeof(int64_t);
  }
  b->len = (size_t)(p - b->p);
  return TSDB_CODE_SUCCESS;
}

static int32_t tsdbLastStoreSerializeCol(const SLastCol *c, SLastStoreBuf *b) {
  int32_t code = 0;
  if ((code = tsdbLastStoreBufI64(b, c->rowKey.ts)) != 0) return code;
  if ((code = tsdbLastStoreBufU8(b, c->rowKey.numOfPKs)) != 0) return code;
  for (int8_t i = 0; i < c->rowKey.numOfPKs; ++i) {
    if ((code = tsdbLastStoreAppendValue(b, &c->rowKey.pks[i])) != 0) return code;
  }
  if ((code = tsdbLastStoreBufU8(b, (uint8_t)c->cacheStatus)) != 0) return code;
  if ((code = tsdbLastStoreBufU16(b, (uint16_t)c->colVal.cid)) != 0) return code;
  if ((code = tsdbLastStoreBufU8(b, (uint8_t)c->colVal.flag)) != 0) return code;
  return tsdbLastStoreAppendValue(b, &c->colVal.value);
}

typedef struct {
  const uint8_t *p;
  const uint8_t *end;
} SLastStoreReader;

static int32_t tsdbLastStoreReadBytes(SLastStoreReader *r, void *dst, size_t n) {
  if ((size_t)(r->end - r->p) < n) return TSDB_CODE_FILE_CORRUPTED;
  memcpy(dst, r->p, n);
  r->p += n;
  return TSDB_CODE_SUCCESS;
}

static int32_t tsdbLastStoreReadValue(SLastStoreReader *r, SValue *v) {
  int8_t type = 0;
  int32_t code = tsdbLastStoreReadBytes(r, &type, 1);
  if (code) return code;
  v->type = type;
  v->nData = 0;
  v->val = 0;
  if (IS_VAR_DATA_TYPE(type) || type == TSDB_DATA_TYPE_DECIMAL) {
    uint32_t n = 0;
    if ((code = tsdbLastStoreReadBytes(r, &n, sizeof(n))) != 0) return code;
    if (n > (uint32_t)(r->end - r->p)) return TSDB_CODE_FILE_CORRUPTED;
    v->nData = n;
    v->pData = NULL;
    if (n > 0) {
      v->pData = taosMemoryMalloc(n);
      if (!v->pData) return terrno;
      if ((code = tsdbLastStoreReadBytes(r, v->pData, n)) != 0) return code;
    }
  } else {
    code = tsdbLastStoreReadBytes(r, &v->val, sizeof(v->val));
  }
  return code;
}

static int32_t tsdbLastStoreDeserializeCol(SLastStoreReader *r, SLastCol **ppCol) {
  SLastCol *c = taosMemoryCalloc(1, sizeof(SLastCol));
  if (!c) return terrno;
  int32_t code = tsdbLastStoreReadBytes(r, &c->rowKey.ts, sizeof(c->rowKey.ts));
  if (code) goto _err;
  uint8_t nPK = 0;
  if ((code = tsdbLastStoreReadBytes(r, &nPK, 1)) != 0) goto _err;
  if (nPK > TD_MAX_PK_COLS) { code = TSDB_CODE_FILE_CORRUPTED; goto _err; }
  c->rowKey.numOfPKs = nPK;
  for (int8_t i = 0; i < c->rowKey.numOfPKs; ++i) {
    if ((code = tsdbLastStoreReadValue(r, &c->rowKey.pks[i])) != 0) goto _err;
  }
  uint8_t status = 0;
  if ((code = tsdbLastStoreReadBytes(r, &status, 1)) != 0) goto _err;
  c->cacheStatus = (ELastCacheStatus)status;
  uint16_t cid = 0;
  if ((code = tsdbLastStoreReadBytes(r, &cid, sizeof(cid))) != 0) goto _err;
  c->colVal.cid = (int16_t)cid;
  uint8_t flag = 0;
  if ((code = tsdbLastStoreReadBytes(r, &flag, 1)) != 0) goto _err;
  c->colVal.flag = (int8_t)flag;
  if ((code = tsdbLastStoreReadValue(r, &c->colVal.value)) != 0) goto _err;
  *ppCol = c;
  return TSDB_CODE_SUCCESS;
_err:
  tsdbCacheFreeSLastColItem(c);
  taosMemoryFree(c);
  return code;
}

static int32_t tsdbLastStoreDeserializeColInto(SLastStoreReader *r, SLastCol *dst) {
  const uint8_t *p = r->p;
  const uint8_t *end = r->end;
  SLastCol       c;
  memset(&c, 0, sizeof(c));
  int32_t code = TSDB_CODE_FILE_CORRUPTED;

#define TD_LS_NEED(n) do { if ((size_t)(end - p) < (size_t)(n)) goto _err; } while (0)
#define TD_LS_READ_VALUE(v)                                                                      \
  do {                                                                                             \
    TD_LS_NEED(1);                                                                                 \
    (v).type = (int8_t)*p++;                                                                      \
    (v).nData = 0;                                                                                \
    (v).val = 0;                                                                                  \
    if (IS_VAR_DATA_TYPE((v).type) || (v).type == TSDB_DATA_TYPE_DECIMAL) {                    \
      TD_LS_NEED(4);                                                                                \
      uint32_t n = 0;                                                                               \
      memcpy(&n, p, 4);                                                                             \
      p += 4;                                                                                       \
      TD_LS_NEED(n);                                                                                \
      (v).nData = (int32_t)n;                                                                     \
      (v).pData = NULL;                                                                           \
      if (n > 0) {                                                                                  \
        (v).pData = taosMemoryMalloc(n);                                                          \
        if ((v).pData == NULL) { code = terrno; goto _err; }                                      \
        memcpy((v).pData, p, n);                                                                  \
        p += n;                                                                                     \
      }                                                                                             \
    } else {                                                                                        \
      TD_LS_NEED(sizeof((v).val));                                                                \
      memcpy(&(v).val, p, sizeof((v).val));                                                     \
      p += sizeof((v).val);                                                                       \
    }                                                                                               \
  } while (0)

  TD_LS_NEED(sizeof(c.rowKey.ts));
  memcpy(&c.rowKey.ts, p, sizeof(c.rowKey.ts));
  p += sizeof(c.rowKey.ts);
  TD_LS_NEED(1);
  uint8_t nPK = *p++;
  if (nPK > TD_MAX_PK_COLS) goto _err;
  c.rowKey.numOfPKs = nPK;
  for (int8_t i = 0; i < c.rowKey.numOfPKs; ++i) {
    TD_LS_READ_VALUE(c.rowKey.pks[i]);
  }
  TD_LS_NEED(1);
  c.cacheStatus = (ELastCacheStatus)*p++;
  TD_LS_NEED(2);
  uint16_t cid = 0;
  memcpy(&cid, p, 2);
  p += 2;
  c.colVal.cid = (int16_t)cid;
  TD_LS_NEED(1);
  c.colVal.flag = (int8_t)*p++;
  TD_LS_READ_VALUE(c.colVal.value);
  r->p = p;
  *dst = c;
#undef TD_LS_READ_VALUE
#undef TD_LS_NEED
  return TSDB_CODE_SUCCESS;
_err:
#undef TD_LS_READ_VALUE
#undef TD_LS_NEED
  r->p = p;
  tsdbCacheFreeSLastColItem(&c);
  return code;
}

static void tsdbLastStorePackKey(const SLastKey *k, uint8_t out[LAST_KEY_LEN]) {
  memcpy(out, &k->uid, sizeof(k->uid));
  memcpy(out + sizeof(k->uid), &k->cid, sizeof(k->cid));
  memcpy(out + sizeof(k->uid) + sizeof(k->cid), &k->lflag, sizeof(k->lflag));
}

static void tsdbLastStoreUnpackKey(const uint8_t in[LAST_KEY_LEN], SLastKey *k) {
  memset(k, 0, sizeof(*k));
  memcpy(&k->uid, in, sizeof(k->uid));
  memcpy(&k->cid, in + sizeof(k->uid), sizeof(k->cid));
  memcpy(&k->lflag, in + sizeof(k->uid) + sizeof(k->cid), sizeof(k->lflag));
}

typedef struct {
  int64_t off;
  uint32_t len;
} SLastStoreLoc;

typedef struct {
  SLastKey      key;
  SLastStoreLoc loc;
  uint64_t      hash;
  TSKEY         ts;      // row ts of a VALID value, upper bound of the surviving rows for NO_CACHE
  uint8_t       state;   // 0 empty, 1 used, 2 tombstone
  uint8_t       status;  // ELastCacheStatus
  uint8_t       pad[6];
} SLastStoreIdxSlot;

#ifndef _WIN32
#define LAST_STORE_IDX_HDR_SIZE 4096
#define LAST_STORE_IDX_MAGIC    "LSIX"
#define LAST_STORE_IDX_VERSION  2
#define LAST_STORE_IDX_DB_SIZE_OPEN (-1)  // never matches a file size: index not closed cleanly

typedef struct {
  char     magic[4];
  uint32_t version;
  uint32_t slotSize;
  uint32_t cap;
  uint32_t used;
  uint32_t tomb;
  uint32_t reserved;
  int64_t  dbSize;
  int64_t  baseSize;
  uint32_t complete;
  uint32_t reserved2;
} SLastStoreIdxFileHdr;
#endif

typedef struct {
  SLastStoreIdxSlot *slots;
  int32_t            cap;
  int32_t            used;
  int32_t            tomb;
#ifndef _WIN32
  void     *mapBase;
  size_t    mapLen;
  int       fd;
  bool      fileBacked;
  char      path[TD_PATH_MAX];
#endif
} SLastStoreIdx;

static uint64_t tsdbLastStoreIdxHash(const SLastKey *k) {
  uint64_t x = (uint64_t)k->uid * 0x9e3779b97f4a7c15ULL;
  x ^= ((uint64_t)(uint16_t)k->cid << 32) ^ (uint64_t)(uint8_t)k->lflag;
  x ^= x >> 29;
  x *= 0xbf58476d1ce4e5b9ULL;
  x ^= x >> 32;
  return x;
}

static bool tsdbLastStoreIdxPow2(int32_t v) { return v > 0 && (v & (v - 1)) == 0; }

#ifndef _WIN32
static int32_t tsdbLastStoreIdxMapNewFile(SLastStoreIdx *idx, const char *path, int32_t cap) {
  int fd = open(path, O_RDWR | O_CREAT | O_TRUNC, 0600);
  if (fd < 0) return errno;
  size_t len = (size_t)LAST_STORE_IDX_HDR_SIZE + (size_t)cap * sizeof(SLastStoreIdxSlot);
  if (ftruncate(fd, (off_t)len) != 0) {
    int e = errno;
    close(fd);
    return e;
  }
  void *base = mmap(NULL, len, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
  if (base == MAP_FAILED) {
    int e = errno;
    close(fd);
    return e;
  }
  SLastStoreIdxFileHdr *hdr = (SLastStoreIdxFileHdr *)base;
  memcpy(hdr->magic, LAST_STORE_IDX_MAGIC, 4);
  hdr->version = LAST_STORE_IDX_VERSION;
  hdr->slotSize = (uint32_t)sizeof(SLastStoreIdxSlot);
  hdr->cap = (uint32_t)cap;
  hdr->used = 0;
  hdr->tomb = 0;
  hdr->dbSize = 0;
  hdr->baseSize = 0;
  hdr->complete = 0;
  idx->slots = (SLastStoreIdxSlot *)((char *)base + LAST_STORE_IDX_HDR_SIZE);
  idx->cap = cap;
  idx->used = 0;
  idx->tomb = 0;
  idx->mapBase = base;
  idx->mapLen = len;
  idx->fd = fd;
  idx->fileBacked = true;
  tstrncpy(idx->path, path, sizeof(idx->path) - 1);
  return TSDB_CODE_SUCCESS;
}

static bool tsdbLastStoreIdxTryOpenFile(SLastStoreIdx *idx, const char *path, int64_t dbSize,
                                        int64_t *pBaseSize) {
  int fd = open(path, O_RDWR);
  if (fd < 0) return false;
  struct stat st = {0};
  if (fstat(fd, &st) != 0 || st.st_size < (off_t)(LAST_STORE_IDX_HDR_SIZE + sizeof(SLastStoreIdxFileHdr))) {
    close(fd);
    return false;
  }
  size_t len = (size_t)st.st_size;
  void *base = mmap(NULL, len, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
  if (base == MAP_FAILED) {
    close(fd);
    return false;
  }
  SLastStoreIdxFileHdr *hdr = (SLastStoreIdxFileHdr *)base;
  uint32_t cap = hdr->cap;
  if (memcmp(hdr->magic, LAST_STORE_IDX_MAGIC, 4) != 0 || hdr->version != LAST_STORE_IDX_VERSION ||
      hdr->slotSize != (uint32_t)sizeof(SLastStoreIdxSlot) || !tsdbLastStoreIdxPow2((int32_t)cap) ||
      hdr->dbSize != dbSize ||
      len < (size_t)LAST_STORE_IDX_HDR_SIZE + (size_t)cap * sizeof(SLastStoreIdxSlot)) {
    munmap(base, len);
    close(fd);
    return false;
  }
  idx->slots = (SLastStoreIdxSlot *)((char *)base + LAST_STORE_IDX_HDR_SIZE);
  idx->cap = (int32_t)cap;
  idx->used = (int32_t)hdr->used;
  idx->tomb = (int32_t)hdr->tomb;
  idx->mapBase = base;
  idx->mapLen = len;
  idx->fd = fd;
  idx->fileBacked = true;
  tstrncpy(idx->path, path, sizeof(idx->path) - 1);
  if (pBaseSize) *pBaseSize = hdr->baseSize;
  // The slots are updated in place from now on. Unless the index is closed cleanly it
  // must not be reused, otherwise it could describe a state last.db never reached.
  hdr->dbSize = LAST_STORE_IDX_DB_SIZE_OPEN;
  if (msync(base, LAST_STORE_IDX_HDR_SIZE, MS_SYNC) != 0) {
    munmap(base, len);
    close(fd);
    return false;
  }
  return true;
}
#endif

static SLastStoreIdx *tsdbLastStoreIdxCreate(int32_t cap) {
  SLastStoreIdx *idx = taosMemoryCalloc(1, sizeof(SLastStoreIdx));
  if (!idx) return NULL;
  idx->slots = taosMemoryCalloc((size_t)cap, sizeof(SLastStoreIdxSlot));
  if (!idx->slots) {
    taosMemoryFree(idx);
    return NULL;
  }
  idx->cap = cap;
  return idx;
}

static SLastStoreIdx *tsdbLastStoreIdxCreateFile(const char *path, int32_t cap) {
#ifndef _WIN32
  SLastStoreIdx *idx = taosMemoryCalloc(1, sizeof(SLastStoreIdx));
  if (!idx) return NULL;
  if (tsdbLastStoreIdxMapNewFile(idx, path, cap) == TSDB_CODE_SUCCESS) return idx;
  taosMemoryFree(idx);
#endif
  return tsdbLastStoreIdxCreate(cap);
}

static void tsdbLastStoreIdxSyncHeader(SLastStoreIdx *idx, int64_t dbSize, int64_t baseSize, bool complete) {
#ifndef _WIN32
  if (!idx || !idx->fileBacked || idx->mapBase == NULL) return;
  SLastStoreIdxFileHdr *hdr = (SLastStoreIdxFileHdr *)idx->mapBase;
  memcpy(hdr->magic, LAST_STORE_IDX_MAGIC, 4);
  hdr->version = LAST_STORE_IDX_VERSION;
  hdr->slotSize = (uint32_t)sizeof(SLastStoreIdxSlot);
  hdr->cap = (uint32_t)idx->cap;
  hdr->used = (uint32_t)idx->used;
  hdr->tomb = (uint32_t)idx->tomb;
  hdr->dbSize = dbSize;
  hdr->baseSize = baseSize;
  hdr->complete = complete ? 1 : 0;
  (void)msync(idx->mapBase, idx->mapLen, MS_SYNC);
#endif
}

static void tsdbLastStoreIdxDestroy(SLastStoreIdx *idx) {
  if (!idx) return;
#ifndef _WIN32
  if (idx->fileBacked) {
    if (idx->mapBase && idx->mapLen > 0) (void)munmap(idx->mapBase, idx->mapLen);
    if (idx->fd >= 0) (void)close(idx->fd);
    taosMemoryFree(idx);
    return;
  }
#endif
  taosMemoryFree(idx->slots);
  taosMemoryFree(idx);
}

// newCap may equal the current capacity: rehashing in place is how tombstones are purged.
static int32_t tsdbLastStoreIdxResize(SLastStoreIdx *idx, int32_t newCap) {
#ifndef _WIN32
  if (idx->fileBacked) {
    char oldPath[TD_PATH_MAX] = {0};
    char tmpPath[TD_PATH_MAX] = {0};
    tstrncpy(oldPath, idx->path, sizeof(oldPath) - 1);
    snprintf(tmpPath, sizeof(tmpPath), "%s.tmp", oldPath);
    SLastStoreIdx tmp = {.fd = -1};
    int32_t rc = tsdbLastStoreIdxMapNewFile(&tmp, tmpPath, newCap);
    if (rc != TSDB_CODE_SUCCESS) return TAOS_SYSTEM_ERROR(rc);
    int32_t mask = newCap - 1;
    for (int32_t i = 0; i < idx->cap; ++i) {
      SLastStoreIdxSlot *old = &idx->slots[i];
      if (old->state != 1) continue;
      int32_t p = (int32_t)(old->hash & (uint64_t)mask);
      while (tmp.slots[p].state == 1) p = (p + 1) & mask;
      tmp.slots[p] = *old;
    }
    tmp.used = idx->used;
    tmp.tomb = 0;
    SLastStoreIdxFileHdr *th = (SLastStoreIdxFileHdr *)tmp.mapBase;
    th->used = (uint32_t)tmp.used;
    th->tomb = 0;
    if (rename(tmpPath, oldPath) != 0) {
      int e = errno;
      (void)munmap(tmp.mapBase, tmp.mapLen);
      (void)close(tmp.fd);
      return TAOS_SYSTEM_ERROR(e);
    }
    if (idx->mapBase && idx->mapLen > 0) (void)munmap(idx->mapBase, idx->mapLen);
    if (idx->fd >= 0) (void)close(idx->fd);
    idx->slots = tmp.slots;
    idx->cap = newCap;
    idx->tomb = 0;
    idx->mapBase = tmp.mapBase;
    idx->mapLen = tmp.mapLen;
    idx->fd = tmp.fd;
    tstrncpy(idx->path, oldPath, sizeof(idx->path) - 1);
    return TSDB_CODE_SUCCESS;
  }
#endif
  SLastStoreIdxSlot *ns = taosMemoryCalloc((size_t)newCap, sizeof(SLastStoreIdxSlot));
  if (!ns) return terrno;
  int32_t mask = newCap - 1;
  for (int32_t i = 0; i < idx->cap; ++i) {
    SLastStoreIdxSlot *old = &idx->slots[i];
    if (old->state != 1) continue;
    int32_t p = (int32_t)(old->hash & (uint64_t)mask);
    while (ns[p].state == 1) p = (p + 1) & mask;
    ns[p] = *old;
  }
  taosMemoryFree(idx->slots);
  idx->slots = ns;
  idx->cap = newCap;
  idx->tomb = 0;
  return TSDB_CODE_SUCCESS;
}

static void tsdbLastStoreIdxShrinkIfNeeded(SLastStoreIdx *idx) {
  if (!idx || idx->cap <= 1024) return;
  int32_t target = 1024;
  int32_t need = (int32_t)((int64_t)idx->used * 10 / 7 + 1);
  while (target < need && target < (1 << 30)) target <<= 1;
  if (target < idx->cap / 2) (void)tsdbLastStoreIdxResize(idx, target);
}

static SLastStoreIdxSlot *tsdbLastStoreIdxFind(SLastStoreIdx *idx, const SLastKey *key, uint64_t hash) {
  int32_t mask = idx->cap - 1;
  int32_t p = (int32_t)(hash & (uint64_t)mask);
  for (int32_t n = 0; n < idx->cap; ++n) {
    SLastStoreIdxSlot *sl = &idx->slots[p];
    if (sl->state == 0) return NULL;
    if (sl->state == 1 && sl->hash == hash && sl->key.uid == key->uid && sl->key.cid == key->cid &&
        sl->key.lflag == key->lflag) {
      return sl;
    }
    p = (p + 1) & mask;
  }
  return NULL;
}

static int32_t tsdbLastStoreIdxPutRaw(SLastStoreIdx *idx, const SLastKey *key, SLastStoreLoc loc, TSKEY ts,
                                      uint8_t status) {
  uint64_t hash = tsdbLastStoreIdxHash(key);
  SLastStoreIdxSlot *old = tsdbLastStoreIdxFind(idx, key, hash);
  if (old) {
    old->loc = loc;
    old->ts = ts;
    old->status = status;
    return TSDB_CODE_SUCCESS;
  }
  if (((int64_t)idx->used + idx->tomb + 1) * 10 >= (int64_t)idx->cap * 7) {
    int32_t newCap = idx->cap;
    if (((int64_t)idx->used + 1) * 10 >= (int64_t)idx->cap * 7) {
      newCap = (idx->cap <= (1 << 24)) ? idx->cap * 4 : idx->cap * 2;
    }
    int32_t code = tsdbLastStoreIdxResize(idx, newCap);
    if (code != TSDB_CODE_SUCCESS) return code;
  }
  int32_t mask = idx->cap - 1;
  int32_t p = (int32_t)(hash & (uint64_t)mask);
  int32_t firstTomb = -1;
  for (;;) {
    SLastStoreIdxSlot *sl = &idx->slots[p];
    if (sl->state == 0) break;
    if (sl->state == 2 && firstTomb < 0) firstTomb = p;
    p = (p + 1) & mask;
  }
  int32_t use = (firstTomb >= 0) ? firstTomb : p;
  if (firstTomb >= 0) idx->tomb--;
  SLastStoreIdxSlot *sl = &idx->slots[use];
  sl->key = *key;
  sl->loc = loc;
  sl->hash = hash;
  sl->ts = ts;
  sl->status = status;
  sl->state = 1;
  idx->used++;
  return TSDB_CODE_SUCCESS;
}

static void tsdbLastStoreIdxDel(SLastStoreIdx *idx, const SLastKey *key) {
  SLastStoreIdxSlot *sl = tsdbLastStoreIdxFind(idx, key, tsdbLastStoreIdxHash(key));
  if (sl) {
    sl->state = 2;
    idx->used--;
    idx->tomb++;
  }
}

static void tsdbLastStoreIdxClear(SLastStoreIdx *idx) {
  if (idx == NULL) return;
  (void)memset(idx->slots, 0, (size_t)idx->cap * sizeof(SLastStoreIdxSlot));
  idx->used = 0;
  idx->tomb = 0;
}

static bool tsdbLastStoreSlotInRange(const SLastStoreIdxSlot *sl, TSKEY sKey, TSKEY eKey) {
  return sl != NULL && sl->status == TSDB_LAST_CACHE_VALID && sl->ts != TSKEY_MIN && sl->ts >= sKey && sl->ts <= eKey;
}

// One decoded log record. `val` points into the caller's payload buffer.
typedef struct {
  uint8_t        op;
  SLastKey       key;
  const uint8_t *val;
  SLastStoreLoc  loc;
  TSKEY          ts;
  uint8_t        nPK;
  uint8_t        status;
  int8_t         flag;
  TSKEY          sKey;
  TSKEY          eKey;
} SLastStoreRec;

static int32_t tsdbLastStoreSkipValue(SLastStoreReader *r) {
  int8_t  type = 0;
  int32_t code = tsdbLastStoreReadBytes(r, &type, sizeof(type));
  if (code != TSDB_CODE_SUCCESS) return code;
  size_t n = sizeof(int64_t);
  if (IS_VAR_DATA_TYPE(type) || type == TSDB_DATA_TYPE_DECIMAL) {
    uint32_t nData = 0;
    if ((code = tsdbLastStoreReadBytes(r, &nData, sizeof(nData))) != TSDB_CODE_SUCCESS) return code;
    n = nData;
  }
  if ((size_t)(r->end - r->p) < n) return TSDB_CODE_FILE_CORRUPTED;
  r->p += n;
  return TSDB_CODE_SUCCESS;
}

// Extract what the merge rules need from a serialized SLastCol without allocating.
static int32_t tsdbLastStoreParseMeta(SLastStoreRec *pRec) {
  SLastStoreReader r = {.p = pRec->val, .end = pRec->val + pRec->loc.len};
  int16_t          cid = 0;
  TAOS_CHECK_RETURN(tsdbLastStoreReadBytes(&r, &pRec->ts, sizeof(pRec->ts)));
  TAOS_CHECK_RETURN(tsdbLastStoreReadBytes(&r, &pRec->nPK, sizeof(pRec->nPK)));
  if (pRec->nPK > TD_MAX_PK_COLS) return TSDB_CODE_FILE_CORRUPTED;
  for (uint8_t i = 0; i < pRec->nPK; ++i) {
    TAOS_CHECK_RETURN(tsdbLastStoreSkipValue(&r));
  }
  TAOS_CHECK_RETURN(tsdbLastStoreReadBytes(&r, &pRec->status, sizeof(pRec->status)));
  TAOS_CHECK_RETURN(tsdbLastStoreReadBytes(&r, &cid, sizeof(cid)));
  TAOS_CHECK_RETURN(tsdbLastStoreReadBytes(&r, &pRec->flag, sizeof(pRec->flag)));
  TAOS_CHECK_RETURN(tsdbLastStoreSkipValue(&r));
  return (r.p == r.end) ? TSDB_CODE_SUCCESS : TSDB_CODE_FILE_CORRUPTED;
}

// Decode the next record. `payload` starts at file offset `payloadOff`.
static int32_t tsdbLastStoreNextRec(SLastStoreReader *r, const uint8_t *payload, int64_t payloadOff,
                                    SLastStoreRec *pRec) {
  uint8_t keyBuf[LAST_KEY_LEN];
  memset(pRec, 0, sizeof(*pRec));
  TAOS_CHECK_RETURN(tsdbLastStoreReadBytes(r, &pRec->op, sizeof(pRec->op)));
  TAOS_CHECK_RETURN(tsdbLastStoreReadBytes(r, keyBuf, sizeof(keyBuf)));
  tsdbLastStoreUnpackKey(keyBuf, &pRec->key);
  switch (pRec->op) {
    case LAST_STORE_OP_PUT:
      TAOS_CHECK_RETURN(tsdbLastStoreReadBytes(r, &pRec->loc.len, sizeof(pRec->loc.len)));
      if ((size_t)(r->end - r->p) < pRec->loc.len) return TSDB_CODE_FILE_CORRUPTED;
      pRec->val = r->p;
      pRec->loc.off = payloadOff + (int64_t)(r->p - payload);
      r->p += pRec->loc.len;
      return tsdbLastStoreParseMeta(pRec);
    case LAST_STORE_OP_DEL:
      return TSDB_CODE_SUCCESS;
    case LAST_STORE_OP_DEL_RANGE:
      TAOS_CHECK_RETURN(tsdbLastStoreReadBytes(r, &pRec->sKey, sizeof(pRec->sKey)));
      return tsdbLastStoreReadBytes(r, &pRec->eKey, sizeof(pRec->eKey));
    default:
      return TSDB_CODE_FILE_CORRUPTED;
  }
}

// Compare the composite keys of two values that share the same ts.
static int32_t tsdbLastStoreComparePk(STsdb *pTsdb, const SLastStoreRec *pRec, const SLastStoreLoc *pOldLoc,
                                      int32_t *pCmp) {
  SLastCol *pNew = NULL;
  SLastCol *pOld = NULL;
  uint8_t  *buf = taosMemoryMalloc(pOldLoc->len);
  if (buf == NULL) return terrno;

  int32_t          code = tsdbLastStoreReadAt((TdFilePtr)pTsdb->lastStoreFile, pOldLoc->off, buf, pOldLoc->len);
  SLastStoreReader newReader = {.p = pRec->val, .end = pRec->val + pRec->loc.len};
  SLastStoreReader oldReader = {.p = buf, .end = buf + pOldLoc->len};
  if (code == TSDB_CODE_SUCCESS) code = tsdbLastStoreDeserializeCol(&newReader, &pNew);
  if (code == TSDB_CODE_SUCCESS) code = tsdbLastStoreDeserializeCol(&oldReader, &pOld);
  if (code == TSDB_CODE_SUCCESS) *pCmp = tRowKeyCompare(&pNew->rowKey, &pOld->rowKey);

  if (pNew) {
    tsdbCacheFreeSLastColItem(pNew);
    taosMemoryFree(pNew);
  }
  if (pOld) {
    tsdbCacheFreeSLastColItem(pOld);
    taosMemoryFree(pOld);
  }
  taosMemoryFree(buf);
  return code;
}

// Merge one log record into the index; see the state rules at the top of this section.
// The caller holds lastStoreIdxLock for writing and the record is already in last.db.
static int32_t tsdbLastStoreApply(STsdb *pTsdb, const SLastStoreRec *pRec) {
  SLastStoreIdx *idx = (SLastStoreIdx *)pTsdb->lastStoreIndex;
  if (pRec->op == LAST_STORE_OP_DEL) {
    tsdbLastStoreIdxDel(idx, &pRec->key);
    return TSDB_CODE_SUCCESS;
  }

  SLastStoreIdxSlot *sl = tsdbLastStoreIdxFind(idx, &pRec->key, tsdbLastStoreIdxHash(&pRec->key));
  if (pRec->op == LAST_STORE_OP_DEL_RANGE) {
    if (tsdbLastStoreSlotInRange(sl, pRec->sKey, pRec->eKey)) {
      // keep ts: the deleted value was the newest one, so it bounds what is left
      sl->status = TSDB_LAST_CACHE_NO_CACHE;
      sl->loc = (SLastStoreLoc){0};
    }
    return TSDB_CODE_SUCCESS;
  }

  if (pRec->status != TSDB_LAST_CACHE_VALID) {  // floor written by a compaction
    return tsdbLastStoreIdxPutRaw(idx, &pRec->key, (SLastStoreLoc){0}, pRec->ts, TSDB_LAST_CACHE_NO_CACHE);
  }

  if (sl == NULL) {
    if (!pTsdb->lastStoreComplete) return TSDB_CODE_SUCCESS;
  } else if (pRec->ts < sl->ts) {
    return TSDB_CODE_SUCCESS;
  } else if (pRec->ts == sl->ts && sl->status == TSDB_LAST_CACHE_VALID) {
    int32_t cmp = 0;
    if (pRec->nPK > 0) {
      TAOS_CHECK_RETURN(tsdbLastStoreComparePk(pTsdb, pRec, &sl->loc, &cmp));
    }
    // same row: a partial update must not erase the columns it does not carry
    if (cmp < 0 || (cmp == 0 && pRec->flag == CV_FLAG_NONE)) return TSDB_CODE_SUCCESS;
  }
  return tsdbLastStoreIdxPutRaw(idx, &pRec->key, pRec->loc, pRec->ts, TSDB_LAST_CACHE_VALID);
}

// Apply every record of one frame payload. The caller holds lastStoreIdxLock for writing.
static int32_t tsdbLastStoreApplyFrame(STsdb *pTsdb, const uint8_t *payload, size_t len, int64_t payloadOff,
                                       int64_t *pCount) {
  SLastStoreReader r = {.p = payload, .end = payload + len};
  uint32_t         nRec = 0;
  TAOS_CHECK_RETURN(tsdbLastStoreReadBytes(&r, &nRec, sizeof(nRec)));
  for (uint32_t i = 0; i < nRec; ++i) {
    SLastStoreRec rec;
    TAOS_CHECK_RETURN(tsdbLastStoreNextRec(&r, payload, payloadOff, &rec));
    TAOS_CHECK_RETURN(tsdbLastStoreApply(pTsdb, &rec));
  }
  if (r.p != r.end) return TSDB_CODE_FILE_CORRUPTED;
  if (pCount) *pCount += nRec;
  return TSDB_CODE_SUCCESS;
}

#ifdef BUILD_TEST
static int32_t tsdbLastStoreGet(STsdb *pTsdb, const SLastKey *key, SLastCol **ppCol) {
  *ppCol = NULL;
  if (pTsdb == NULL || pTsdb->lastStoreIndex == NULL || pTsdb->lastStoreFile == NULL) {
    return TSDB_CODE_NOT_FOUND;
  }
  SLastStoreIdxSlot *sl = tsdbLastStoreIdxFind((SLastStoreIdx *)pTsdb->lastStoreIndex, key, tsdbLastStoreIdxHash(key));
  if (sl == NULL || sl->loc.len == 0) return TSDB_CODE_NOT_FOUND;
  uint8_t *buf = taosMemoryMalloc(sl->loc.len);
  if (buf == NULL) return terrno;
  int32_t          code = tsdbLastStoreReadAt((TdFilePtr)pTsdb->lastStoreFile, sl->loc.off, buf, sl->loc.len);
  SLastStoreReader r = {.p = buf, .end = buf + sl->loc.len};
  if (code == TSDB_CODE_SUCCESS) code = tsdbLastStoreDeserializeCol(&r, ppCol);
  taosMemoryFree(buf);
  return code;
}
#endif

typedef struct SLastStoreDirtyFrame {
  SLastStoreBuf                payload;
  uint32_t                     recs;
  struct SLastStoreDirtyFrame *next;
} SLastStoreDirtyFrame;

#define LAST_STORE_DIRTY_INIT_CAP 1024
#define LAST_STORE_DIRTY_FLUSH_BYTES (48 * 1024)

static void tsdbLastStoreDirtyFramesFree(SLastStoreDirtyFrame *fr) {
  while (fr) {
    SLastStoreDirtyFrame *next = fr->next;
    if (fr->payload.p) taosMemoryFree(fr->payload.p);
    taosMemoryFree(fr);
    fr = next;
  }
}

// An update that cannot be logged leaves a stale value behind. Remember it; the next
// commit resets the store instead of serving wrong results. Requires lruMutex.
static void tsdbLastStoreSetLost(STsdb *pTsdb, int32_t code) {
  if (!pTsdb->lastStoreLost) {
    tsdbError("vgId:%d, last store update lost since %s, it will be reset by the next commit", TD_VID(pTsdb->pVnode),
              tstrerror(code));
  }
  pTsdb->lastStoreLost = true;
}

static void tsdbLastStoreMarkLost(STsdb *pTsdb, int32_t code) {
  (void)taosThreadMutexLock(&pTsdb->lruMutex);
  tsdbLastStoreSetLost(pTsdb, code);
  (void)taosThreadMutexUnlock(&pTsdb->lruMutex);
}

// An incomplete store never caches a value, so logging is pointless until a rebuild needs the delta.
static bool tsdbLastStoreIsLogging(STsdb *pTsdb) {
  return pTsdb != NULL && pTsdb->lastStoreReady && pTsdb->lastStoreFile != NULL &&
         (pTsdb->lastStoreComplete || pTsdb->lastStoreBuilding);
}

static int32_t tsdbLastStoreDirtyFrame(STsdb *pTsdb, SLastStoreDirtyFrame **ppFrame) {
  SLastStoreDirtyFrame *fr = (SLastStoreDirtyFrame *)pTsdb->lastStoreDirtyTail;
  if (fr == NULL || fr->payload.len >= LAST_STORE_DIRTY_FLUSH_BYTES || fr->recs >= LAST_STORE_FRAME_RECS) {
    SLastStoreDirtyFrame *nf = taosMemoryCalloc(1, sizeof(SLastStoreDirtyFrame));
    if (nf == NULL) return terrno;
    nf->payload.p = taosMemoryMalloc(LAST_STORE_DIRTY_INIT_CAP);
    if (nf->payload.p == NULL) {
      taosMemoryFree(nf);
      return terrno;
    }
    nf->payload.cap = LAST_STORE_DIRTY_INIT_CAP;
    nf->payload.len = sizeof(uint32_t);
    if (fr != NULL) {
      fr->next = nf;
    } else {
      pTsdb->lastStoreDirty = nf;
    }
    pTsdb->lastStoreDirtyTail = nf;
    fr = nf;
  }
  *ppFrame = fr;
  return TSDB_CODE_SUCCESS;
}

static int32_t tsdbLastStoreAppendRecHead(SLastStoreBuf *b, uint8_t op, const SLastKey *pKey) {
  uint8_t keyBuf[LAST_KEY_LEN];
  tsdbLastStorePackKey(pKey, keyBuf);
  TAOS_CHECK_RETURN(tsdbLastStoreBufU8(b, op));
  return tsdbLastStoreBufAppend(b, keyBuf, LAST_KEY_LEN);
}

static void tsdbLastStoreMarkDirty(STsdb *pTsdb, const SLastKey *pKey, uint8_t op, const SLastCol *pCol) {
  if (!tsdbLastStoreIsLogging(pTsdb)) return;
  if (op == LAST_STORE_OP_PUT && pCol == NULL) op = LAST_STORE_OP_DEL;

  SLastStoreDirtyFrame *fr = NULL;
  int32_t               code = tsdbLastStoreDirtyFrame(pTsdb, &fr);
  if (code != TSDB_CODE_SUCCESS) {
    tsdbLastStoreSetLost(pTsdb, code);
    return;
  }

  size_t saved = fr->payload.len;
  code = tsdbLastStoreAppendRecHead(&fr->payload, op, pKey);
  if (code == TSDB_CODE_SUCCESS && op == LAST_STORE_OP_PUT) {
    size_t lenPos = fr->payload.len;
    code = tsdbLastStoreBufU32(&fr->payload, 0);
    if (code == TSDB_CODE_SUCCESS) {
      size_t valPos = fr->payload.len;
      code = tsdbLastStoreSerializeColFast(pCol, &fr->payload);
      if (code == TSDB_CODE_SUCCESS) {
        uint32_t vlen = (uint32_t)(fr->payload.len - valPos);
        memcpy(fr->payload.p + lenPos, &vlen, sizeof(vlen));
      }
    }
  }
  if (code != TSDB_CODE_SUCCESS) {
    fr->payload.len = saved;
    tsdbLastStoreSetLost(pTsdb, code);
    return;
  }
  fr->recs++;
}

static void tsdbLastStoreMarkDeleteRange(STsdb *pTsdb, const SLastKey *pKey, TSKEY sKey, TSKEY eKey) {
  if (!tsdbLastStoreIsLogging(pTsdb)) return;

  SLastStoreDirtyFrame *fr = NULL;
  int32_t               code = tsdbLastStoreDirtyFrame(pTsdb, &fr);
  if (code != TSDB_CODE_SUCCESS) {
    tsdbLastStoreSetLost(pTsdb, code);
    return;
  }

  size_t saved = fr->payload.len;
  code = tsdbLastStoreAppendRecHead(&fr->payload, LAST_STORE_OP_DEL_RANGE, pKey);
  if (code == TSDB_CODE_SUCCESS) code = tsdbLastStoreBufI64(&fr->payload, sKey);
  if (code == TSDB_CODE_SUCCESS) code = tsdbLastStoreBufI64(&fr->payload, eKey);
  if (code != TSDB_CODE_SUCCESS) {
    fr->payload.len = saved;
    tsdbLastStoreSetLost(pTsdb, code);
    return;
  }
  fr->recs++;
}

static int32_t tsdbLastStoreWriteFrame(TdFilePtr f, int64_t *pOffset, SLastStoreBuf *payload) {
  int32_t  code = 0;
  uint32_t len = (uint32_t)payload->len;
  uint32_t crc = tsdbLastStoreCrc(payload->p, payload->len);
  uint8_t  hdr[LAST_STORE_FRAME_HDR];
  memcpy(hdr, &len, sizeof(len));
  memcpy(hdr + sizeof(len), &crc, sizeof(crc));
  code = tsdbLastStoreWriteAt(f, *pOffset, hdr, sizeof(hdr));
  if (code == TSDB_CODE_SUCCESS) {
    code = tsdbLastStoreWriteAt(f, *pOffset + sizeof(hdr), payload->p, payload->len);
  }
  if (code == TSDB_CODE_SUCCESS) {
    *pOffset += (int64_t)sizeof(hdr) + (int64_t)payload->len;
  }
  return code;
}

static int32_t tsdbLastStoreWriteHeaderFlags(TdFilePtr f, int64_t *pOffset, uint32_t flags) {
  uint8_t hdr[LAST_STORE_HDR_SIZE];
  memset(hdr, 0, sizeof(hdr));
  memcpy(hdr, LAST_STORE_MAGIC, 4);
  uint32_t ver = LAST_STORE_VERSION;
  memcpy(hdr + 4, &ver, sizeof(ver));
  memcpy(hdr + 8, &flags, sizeof(flags));
  int32_t code = tsdbLastStoreWriteAt(f, 0, hdr, sizeof(hdr));
  if (code == TSDB_CODE_SUCCESS && pOffset) *pOffset = LAST_STORE_HDR_SIZE;
  return code;
}

static int32_t tsdbLastStoreWriteHeader(TdFilePtr f, int64_t *pOffset, bool complete) {
  return tsdbLastStoreWriteHeaderFlags(f, pOffset, complete ? LAST_STORE_FLAG_COMPLETE : 0);
}

static bool tsdbLastStoreReadHeader(TdFilePtr f, uint32_t *pFlags) {
  uint8_t  hdr[LAST_STORE_HDR_SIZE];
  uint32_t ver = 0;
  if (tsdbLastStoreReadAt(f, 0, hdr, LAST_STORE_HDR_SIZE) != TSDB_CODE_SUCCESS) return false;
  memcpy(&ver, hdr + 4, sizeof(ver));
  memcpy(pFlags, hdr + 8, sizeof(*pFlags));
  return memcmp(hdr, LAST_STORE_MAGIC, 4) == 0 && ver == LAST_STORE_VERSION;
}

// Make the file an empty log. The header is rewritten before truncating so that a crash
// in between never leaves the old records behind a flag that calls them complete.
static int32_t tsdbLastStoreWriteEmptyFile(TdFilePtr f, bool complete) {
  TAOS_CHECK_RETURN(tsdbLastStoreWriteHeader(f, NULL, complete));
  if (taosFtruncateFile(f, LAST_STORE_HDR_SIZE) != 0) return terrno;
  if (taosFsyncFile(f) != 0) return terrno;
  return TSDB_CODE_SUCCESS;
}

// Replay last.db into an empty index. The caller holds lastStoreIdxLock for writing.
static int32_t tsdbLastStoreReplay(STsdb *pTsdb) {
  TdFilePtr f = (TdFilePtr)pTsdb->lastStoreFile;
  int64_t   size = 0, mtime = 0;
  uint32_t  flags = 0;
  if (taosFStatFile(f, &size, &mtime) != 0) return terrno;
  if (!tsdbLastStoreReadHeader(f, &flags)) return TSDB_CODE_FILE_CORRUPTED;
  pTsdb->lastStoreComplete = (flags & LAST_STORE_FLAG_COMPLETE) != 0;

  int32_t code = TSDB_CODE_SUCCESS;
  int64_t off = LAST_STORE_HDR_SIZE;
  int64_t nEntries = 0;
  while (off + LAST_STORE_FRAME_HDR <= size) {
    uint8_t  fh[LAST_STORE_FRAME_HDR];
    uint32_t len = 0, crc = 0;
    TAOS_CHECK_RETURN(tsdbLastStoreReadAt(f, off, fh, sizeof(fh)));
    memcpy(&len, fh, sizeof(len));
    memcpy(&crc, fh + sizeof(len), sizeof(crc));
    if (len == 0 || len > LAST_STORE_MAX_FRAME || off + (int64_t)sizeof(fh) + (int64_t)len > size) break;
    uint8_t *buf = taosMemoryMalloc(len);
    if (!buf) return terrno;
    int64_t payloadOff = off + (int64_t)sizeof(fh);
    code = tsdbLastStoreReadAt(f, payloadOff, buf, len);
    if (code == TSDB_CODE_SUCCESS && tsdbLastStoreCrc(buf, len) != crc) {
      taosMemoryFree(buf);
      break;
    }
    if (code == TSDB_CODE_SUCCESS) code = tsdbLastStoreApplyFrame(pTsdb, buf, len, payloadOff, &nEntries);
    taosMemoryFree(buf);
    if (code != TSDB_CODE_SUCCESS) return code;
    off = payloadOff + (int64_t)len;
  }

  // A torn tail belongs to a commit that never finished; the WAL replays its rows.
  if (off < size && taosFtruncateFile(f, off) != 0) return terrno;
  pTsdb->lastStoreFileSize = off;
  pTsdb->lastStoreBaseSize = off;
  if (nEntries > 0) {
    tsdbInfo("vgId:%d, last store loaded %" PRId64 " records from %s, size:%" PRId64, TD_VID(pTsdb->pVnode), nEntries,
             pTsdb->lastStorePath, off);
  }
  return TSDB_CODE_SUCCESS;
}

// Drop everything that is cached; queries use the raw data until the next rebuild. When
// even the empty file cannot be written, the store is disabled and its file removed.
// Requires lastStoreCommitMutex, lastStoreMapLock (write) and lruMutex.
static int32_t tsdbLastStoreResetLocked(STsdb *pTsdb) {
  (void)taosThreadRwlockWrlock(&pTsdb->lastStoreIdxLock);
  // unmap first: touching a page beyond the truncated file raises SIGBUS
  tsdbLastStoreMapRelease(pTsdb);
  tsdbLastStoreDirtyFramesFree((SLastStoreDirtyFrame *)pTsdb->lastStoreDirty);
  pTsdb->lastStoreDirty = NULL;
  pTsdb->lastStoreDirtyTail = NULL;
  pTsdb->lastStoreComplete = false;
  pTsdb->lastStoreLost = false;
  pTsdb->lastStoreResetGen++;
  tsdbLastStoreIdxClear((SLastStoreIdx *)pTsdb->lastStoreIndex);

  int32_t code = TSDB_CODE_SUCCESS;
  if (pTsdb->lastStoreFile == NULL) {
    pTsdb->lastStoreFile = taosOpenFile(pTsdb->lastStorePath, TD_FILE_CREATE | TD_FILE_READ | TD_FILE_WRITE);
    if (pTsdb->lastStoreFile == NULL) code = terrno;
  }
  if (code == TSDB_CODE_SUCCESS) code = tsdbLastStoreWriteEmptyFile((TdFilePtr)pTsdb->lastStoreFile, false);
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("vgId:%d, reset last store failed since %s, disable it", TD_VID(pTsdb->pVnode), tstrerror(code));
    TdFilePtr f = (TdFilePtr)pTsdb->lastStoreFile;
    if (f) (void)taosCloseFile(&f);
    pTsdb->lastStoreFile = NULL;
    pTsdb->lastStoreReady = false;
    // a stale file must not survive, it would be trusted again after a restart
    if (!taosCheckExistFile(pTsdb->lastStorePath) || taosRemoveFile(pTsdb->lastStorePath) == 0) {
      code = TSDB_CODE_SUCCESS;
    }
  }
  pTsdb->lastStoreFileSize = LAST_STORE_HDR_SIZE;
  pTsdb->lastStoreBaseSize = LAST_STORE_HDR_SIZE;
  atomic_store_64((volatile int64_t *)&pTsdb->lastStoreMapGen, pTsdb->lastStoreMapGen + 1);
  (void)taosThreadRwlockUnlock(&pTsdb->lastStoreIdxLock);
  return code;
}

int32_t tsdbLastStoreReset(STsdb *pTsdb) {
  if (pTsdb == NULL || !pTsdb->lastStoreReady) return TSDB_CODE_SUCCESS;
  (void)taosThreadMutexLock(&pTsdb->lastStoreCommitMutex);
  (void)taosThreadRwlockWrlock(&pTsdb->lastStoreMapLock);
  (void)taosThreadMutexLock(&pTsdb->lruMutex);
  int32_t code = tsdbLastStoreResetLocked(pTsdb);
  (void)taosThreadMutexUnlock(&pTsdb->lruMutex);
  (void)taosThreadRwlockUnlock(&pTsdb->lastStoreMapLock);
  (void)taosThreadMutexUnlock(&pTsdb->lastStoreCommitMutex);
  return code;
}

// Replace last.db with the finished file at newPath and load it. On failure the store is
// reset, so the caller never has to deal with a half-installed file.
// Requires lastStoreCommitMutex.
static int32_t tsdbLastStoreInstall(STsdb *pTsdb, const char *newPath, int64_t newSize) {
  // Readers hold lastStoreMapLock from the index lookup until the value is read.
  (void)taosThreadRwlockWrlock(&pTsdb->lastStoreMapLock);
  (void)taosThreadMutexLock(&pTsdb->lruMutex);
  tsdbLastStoreMapRelease(pTsdb);
  TdFilePtr oldf = (TdFilePtr)pTsdb->lastStoreFile;
  if (oldf) (void)taosCloseFile(&oldf);
  pTsdb->lastStoreFile = NULL;

  int32_t code = taosRenameFile(newPath, pTsdb->lastStorePath);
  if (code == TSDB_CODE_SUCCESS) {
    pTsdb->lastStoreFile = taosOpenFile(pTsdb->lastStorePath, TD_FILE_READ | TD_FILE_WRITE);
    if (pTsdb->lastStoreFile == NULL) code = terrno;
  }
  if (code == TSDB_CODE_SUCCESS) {
    (void)taosThreadRwlockWrlock(&pTsdb->lastStoreIdxLock);
    tsdbLastStoreIdxClear((SLastStoreIdx *)pTsdb->lastStoreIndex);
    code = tsdbLastStoreReplay(pTsdb);
    if (code == TSDB_CODE_SUCCESS && pTsdb->lastStoreFileSize != newSize) code = TSDB_CODE_FILE_CORRUPTED;
    if (code == TSDB_CODE_SUCCESS) tsdbLastStoreIdxShrinkIfNeeded((SLastStoreIdx *)pTsdb->lastStoreIndex);
    atomic_store_64((volatile int64_t *)&pTsdb->lastStoreMapGen, pTsdb->lastStoreMapGen + 1);
    (void)taosThreadRwlockUnlock(&pTsdb->lastStoreIdxLock);
  }
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("vgId:%d, install last store %s failed since %s", TD_VID(pTsdb->pVnode), newPath, tstrerror(code));
    int32_t resetCode = tsdbLastStoreResetLocked(pTsdb);
    if (resetCode != TSDB_CODE_SUCCESS) code = resetCode;
  }
  (void)taosThreadMutexUnlock(&pTsdb->lruMutex);
  (void)taosThreadRwlockUnlock(&pTsdb->lastStoreMapLock);
  return code;
}

static bool tsdbLastStoreWalHasLogs(STsdb *pTsdb) {
  char walDir[TD_PATH_MAX] = {0};
  vnodeGetPrimaryPath(pTsdb->pVnode, false, walDir, sizeof(walDir));
  size_t len = strlen(walDir);
  snprintf(walDir + len, sizeof(walDir) - len, "%s%s", TD_DIRSEP, VNODE_WAL_DIR);
  TdDirPtr pDir = taosOpenDir(walDir);
  if (pDir == NULL) return false;
  bool hasLog = false;
  TdDirEntryPtr pEntry = NULL;
  while ((pEntry = taosReadDir(pDir)) != NULL) {
    char *name = taosGetDirEntryName(pEntry);
    if (name == NULL) continue;
    size_t nlen = strlen(name);
    if (nlen >= 4 && strcmp(name + nlen - 4, ".log") == 0) {
      hasLog = true;
      break;
    }
  }
  (void)taosCloseDir(&pDir);
  return hasLog;
}

static bool tsdbLastStoreIsFreshVnode(STsdb *pTsdb) {
  if (pTsdb == NULL || pTsdb->pFS == NULL) return false;
  STFileSystem *fs = (STFileSystem *)pTsdb->pFS;
  TFileSetArray *fsets = fs->fSetArr;
  TFileSetArray *arr = fsets;
  STFileSet *fset = NULL;
  TARRAY2_FOREACH(arr, fset) {
    if (fset != NULL && !tsdbTFileSetIsEmpty(fset)) return false;
  }
  if (tsdbLastStoreWalHasLogs(pTsdb)) return false;
  return true;
}

static int32_t tsdbLastStoreOpen(STsdb *pTsdb) {
  if (pTsdb == NULL) return TSDB_CODE_SUCCESS;
  char    dirPath[TD_PATH_MAX] = {0};
  vnodeGetPrimaryPath(pTsdb->pVnode, false, dirPath, sizeof(dirPath));
  int32_t pathOff = (int32_t)strlen(dirPath);
  snprintf(dirPath + pathOff, sizeof(dirPath) - (size_t)pathOff, "%s%s%s%s", TD_DIRSEP, pTsdb->name, TD_DIRSEP,
           LAST_STORE_DIR_NAME);
  if (!taosDirExist(dirPath)) {
    int32_t mrc = taosMkDir(dirPath);
    if (mrc != 0 && !taosDirExist(dirPath)) {
      tsdbError("vgId:%d, create last store dir %s failed since %s", TD_VID(pTsdb->pVnode), dirPath, tstrerror(terrno));
      return terrno;
    }
  }
  snprintf(pTsdb->lastStorePath, sizeof(pTsdb->lastStorePath), "%s%s%s", dirPath, TD_DIRSEP, LAST_STORE_FILE_NAME);
  TdFilePtr f = taosOpenFile(pTsdb->lastStorePath, TD_FILE_CREATE | TD_FILE_READ | TD_FILE_WRITE);
  if (f == NULL) {
    tsdbError("vgId:%d, open last store %s failed since %s", TD_VID(pTsdb->pVnode), pTsdb->lastStorePath,
              tstrerror(terrno));
    return terrno;
  }
  pTsdb->lastStoreFile = f;
  pTsdb->lastStoreDirty = NULL;
  pTsdb->lastStoreDirtyTail = NULL;
  pTsdb->lastStoreFileSize = 0;
  pTsdb->lastStoreBaseSize = 0;

  int64_t size = 0, mtime = 0;
  if (taosFStatFile(f, &size, &mtime) != 0) size = 0;

  char idxPath[TD_PATH_MAX] = {0};
  snprintf(idxPath, sizeof(idxPath), "%s.idx", pTsdb->lastStorePath);

  uint32_t flags = 0;
  bool     isNew = size < LAST_STORE_HDR_SIZE;
  bool     hdrOk = !isNew && tsdbLastStoreReadHeader(f, &flags);
  bool     reused = false;
  if (!isNew && !hdrOk) {
    tsdbWarn("vgId:%d, last store %s has an unknown format, discard it", TD_VID(pTsdb->pVnode), pTsdb->lastStorePath);
  }
#ifndef _WIN32
  if (hdrOk) {
    SLastStoreIdx *idx = taosMemoryCalloc(1, sizeof(SLastStoreIdx));
    int64_t        baseSize = 0;
    if (idx != NULL && tsdbLastStoreIdxTryOpenFile(idx, idxPath, size, &baseSize)) {
      pTsdb->lastStoreIndex = idx;
      pTsdb->lastStoreFileSize = size;
      pTsdb->lastStoreBaseSize = baseSize;
      pTsdb->lastStoreComplete = (flags & LAST_STORE_FLAG_COMPLETE) != 0;
      reused = true;
    } else {
      taosMemoryFree(idx);
    }
  }
#endif

  if (!reused) {
    int32_t initCap = 1024;
    if (hdrOk) {
      int64_t est = size / 16;
      while (initCap < est && initCap < (1 << 24)) initCap <<= 1;
    }
    pTsdb->lastStoreIndex = tsdbLastStoreIdxCreateFile(idxPath, initCap);
    if (pTsdb->lastStoreIndex == NULL) {
      int32_t code = terrno;
      tsdbError("vgId:%d, create last store index failed", TD_VID(pTsdb->pVnode));
      tsdbLastStoreClose(pTsdb);
      return code;
    }
    int32_t code = TSDB_CODE_FILE_CORRUPTED;
    if (hdrOk) {
      code = tsdbLastStoreReplay(pTsdb);
      if (code != TSDB_CODE_SUCCESS) {
        tsdbError("vgId:%d, replay last store %s failed since %s, discard it", TD_VID(pTsdb->pVnode),
                  pTsdb->lastStorePath, tstrerror(code));
        tsdbLastStoreIdxClear((SLastStoreIdx *)pTsdb->lastStoreIndex);
      }
    }
    if (code != TSDB_CODE_SUCCESS) {
      pTsdb->lastStoreComplete = isNew && tsdbLastStoreIsFreshVnode(pTsdb);
      pTsdb->lastStoreFileSize = LAST_STORE_HDR_SIZE;
      pTsdb->lastStoreBaseSize = LAST_STORE_HDR_SIZE;
      code = tsdbLastStoreWriteEmptyFile(f, pTsdb->lastStoreComplete);
      if (code != TSDB_CODE_SUCCESS) {
        tsdbLastStoreClose(pTsdb);
        return code;
      }
    }
  }
  pTsdb->lastStoreReady = true;
  tsdbLastStoreCleanupTemp(pTsdb->lastStorePath);
  tsdbInfo("vgId:%d, last store opened %s, size:%" PRId64, TD_VID(pTsdb->pVnode), pTsdb->lastStorePath,
           pTsdb->lastStoreFileSize);
  return TSDB_CODE_SUCCESS;
}

static void tsdbLastStoreClose(STsdb *pTsdb) {
  if (pTsdb == NULL) return;
  if (pTsdb->lastStoreIndex) {
    tsdbLastStoreIdxSyncHeader((SLastStoreIdx *)pTsdb->lastStoreIndex, pTsdb->lastStoreFileSize,
                               pTsdb->lastStoreBaseSize, pTsdb->lastStoreComplete);
  }
  if (pTsdb->lastStoreFile) {
    TdFilePtr f = (TdFilePtr)pTsdb->lastStoreFile;
    TAOS_UNUSED(taosFsyncFile(f));
    (void)taosCloseFile(&f);
    pTsdb->lastStoreFile = NULL;
  }
  tsdbLastStoreDirtyFramesFree((SLastStoreDirtyFrame *)pTsdb->lastStoreDirty);
  pTsdb->lastStoreDirty = NULL;
  pTsdb->lastStoreDirtyTail = NULL;
  if (pTsdb->lastStoreIndex) {
    tsdbLastStoreIdxDestroy((SLastStoreIdx *)pTsdb->lastStoreIndex);
    pTsdb->lastStoreIndex = NULL;
  }
  pTsdb->lastStoreReady = false;
}

static int32_t tsdbLastStoreFrameInit(SLastStoreBuf *b) {
  b->len = 0;
  return tsdbLastStoreBufU32(b, 0);
}

static int32_t tsdbLastStoreFlushFrame(TdFilePtr f, int64_t *pOff, SLastStoreBuf *b, uint32_t *pRecs) {
  if (*pRecs == 0) return TSDB_CODE_SUCCESS;
  memcpy(b->p, pRecs, sizeof(*pRecs));
  int32_t code = tsdbLastStoreWriteFrame(f, pOff, b);
  if (code == TSDB_CODE_SUCCESS) {
    *pRecs = 0;
    b->len = sizeof(*pRecs);
  }
  return code;
}

// Append the current state of one index slot as a put record.
static int32_t tsdbLastStoreWriteSlot(TdFilePtr f, const SLastStoreIdxSlot *sl, SLastStoreBuf *frame,
                                      SLastStoreBuf *val) {
  val->len = 0;
  if (sl->status == TSDB_LAST_CACHE_VALID) {
    TAOS_CHECK_RETURN(tsdbLastStoreBufReserve(val, sl->loc.len));
    TAOS_CHECK_RETURN(tsdbLastStoreReadAt(f, sl->loc.off, val->p, sl->loc.len));
    val->len = sl->loc.len;
  } else {
    // without the floor an older row written later would look like the newest one
    SLastCol floorCol = {.rowKey.ts = sl->ts,
                         .colVal = COL_VAL_NONE(sl->key.cid, TSDB_DATA_TYPE_NULL),
                         .cacheStatus = TSDB_LAST_CACHE_NO_CACHE};
    TAOS_CHECK_RETURN(tsdbLastStoreSerializeCol(&floorCol, val));
  }
  TAOS_CHECK_RETURN(tsdbLastStoreAppendRecHead(frame, LAST_STORE_OP_PUT, &sl->key));
  TAOS_CHECK_RETURN(tsdbLastStoreBufU32(frame, (uint32_t)val->len));
  return tsdbLastStoreBufAppend(frame, val->p, val->len);
}

// Write a snapshot of the index into a fresh file and switch to it. Only the commit mutex
// is held while copying: nobody else changes the index or last.db, so queries go on.
// Requires lastStoreCommitMutex.
static int32_t tsdbLastStoreCompact(STsdb *pTsdb) {
  char tmpPath[TD_PATH_MAX + 8] = {0};
  snprintf(tmpPath, sizeof(tmpPath), "%s.tmp", pTsdb->lastStorePath);
  (void)taosRemoveFile(tmpPath);

  TdFilePtr nf = taosOpenFile(tmpPath, TD_FILE_CREATE | TD_FILE_READ | TD_FILE_WRITE | TD_FILE_TRUNC);
  if (nf == NULL) return terrno;

  int64_t        off = 0;
  uint32_t       recs = 0;
  SLastStoreBuf  frame = {0};
  SLastStoreBuf  val = {0};
  SLastStoreIdx *idx = (SLastStoreIdx *)pTsdb->lastStoreIndex;
  int32_t        code = tsdbLastStoreWriteHeader(nf, &off, pTsdb->lastStoreComplete);
  if (code == TSDB_CODE_SUCCESS) code = tsdbLastStoreFrameInit(&frame);
  for (int32_t i = 0; i < idx->cap && code == TSDB_CODE_SUCCESS; ++i) {
    if (idx->slots[i].state != 1) continue;
    code = tsdbLastStoreWriteSlot((TdFilePtr)pTsdb->lastStoreFile, &idx->slots[i], &frame, &val);
    recs++;
    if (code == TSDB_CODE_SUCCESS && (recs >= LAST_STORE_FRAME_RECS || frame.len >= LAST_STORE_DIRTY_FLUSH_BYTES)) {
      code = tsdbLastStoreFlushFrame(nf, &off, &frame, &recs);
    }
  }
  if (code == TSDB_CODE_SUCCESS) code = tsdbLastStoreFlushFrame(nf, &off, &frame, &recs);
  if (code == TSDB_CODE_SUCCESS && taosFsyncFile(nf) != 0) code = terrno;
  taosMemoryFree(frame.p);
  taosMemoryFree(val.p);
  (void)taosCloseFile(&nf);

  if (code != TSDB_CODE_SUCCESS) {
    // the current file is untouched and stays in use
    tsdbError("vgId:%d, last store compact failed since %s", TD_VID(pTsdb->pVnode), tstrerror(code));
    (void)taosRemoveFile(tmpPath);
    return code;
  }
  code = tsdbLastStoreInstall(pTsdb, tmpPath, off);
  if (code == TSDB_CODE_SUCCESS) {
    tsdbInfo("vgId:%d, last store compacted to %" PRId64 " bytes", TD_VID(pTsdb->pVnode), off);
  }
  return code;
}

// Append the pending frames to last.db and merge them into the index. Requires lastStoreCommitMutex.
static int32_t tsdbLastStoreFlushDirty(STsdb *pTsdb, SLastStoreDirtyFrame *fr) {
  TdFilePtr f = (TdFilePtr)pTsdb->lastStoreFile;
  int64_t   off = pTsdb->lastStoreFileSize;
  for (; fr != NULL; fr = fr->next) {
    if (fr->recs == 0) continue;
    memcpy(fr->payload.p, &fr->recs, sizeof(uint32_t));
    int64_t payloadOff = off + LAST_STORE_FRAME_HDR;
    TAOS_CHECK_RETURN(tsdbLastStoreWriteFrame(f, &off, &fr->payload));
    (void)taosThreadRwlockWrlock(&pTsdb->lastStoreIdxLock);
    int32_t code = tsdbLastStoreApplyFrame(pTsdb, fr->payload.p, fr->payload.len, payloadOff, NULL);
    (void)taosThreadRwlockUnlock(&pTsdb->lastStoreIdxLock);
    if (code != TSDB_CODE_SUCCESS) return code;
  }
  // The WAL of these rows may be dropped once the vnode commit finishes.
  if (taosFsyncFile(f) != 0) return terrno;

  (void)taosThreadMutexLock(&pTsdb->lruMutex);
  pTsdb->lastStoreFileSize = off;
  (void)taosThreadMutexUnlock(&pTsdb->lruMutex);
  return TSDB_CODE_SUCCESS;
}

static int32_t tsdbLastStoreCommit(STsdb *pTsdb) {
  if (pTsdb == NULL || !pTsdb->lastStoreReady) return TSDB_CODE_SUCCESS;

  int32_t code = TSDB_CODE_SUCCESS;
  (void)taosThreadMutexLock(&pTsdb->lastStoreCommitMutex);
  (void)taosThreadMutexLock(&pTsdb->lruMutex);
  bool                  lost = pTsdb->lastStoreLost;
  SLastStoreDirtyFrame *frames = (SLastStoreDirtyFrame *)pTsdb->lastStoreDirty;
  pTsdb->lastStoreDirty = NULL;
  pTsdb->lastStoreDirtyTail = NULL;
  (void)taosThreadMutexUnlock(&pTsdb->lruMutex);

  if (!lost && frames != NULL) {
    code = tsdbLastStoreFlushDirty(pTsdb, frames);
    if (code != TSDB_CODE_SUCCESS) {
      tsdbError("vgId:%d, last store commit failed since %s", TD_VID(pTsdb->pVnode), tstrerror(code));
      lost = true;
    }
  }
  tsdbLastStoreDirtyFramesFree(frames);

  if (lost) {
    // The cache is derived data: drop it rather than fail the vnode commit.
    tsdbWarn("vgId:%d, last store is reset, rebuild the last cache to use it again", TD_VID(pTsdb->pVnode));
    (void)taosThreadRwlockWrlock(&pTsdb->lastStoreMapLock);
    (void)taosThreadMutexLock(&pTsdb->lruMutex);
    int32_t resetCode = tsdbLastStoreResetLocked(pTsdb);
    (void)taosThreadMutexUnlock(&pTsdb->lruMutex);
    (void)taosThreadRwlockUnlock(&pTsdb->lastStoreMapLock);
    if (resetCode != TSDB_CODE_SUCCESS) {
      // The store is disabled by the reset; never fail the vnode commit for the cache.
      tsdbError("vgId:%d, reset last store failed since %s, last cache disabled", TD_VID(pTsdb->pVnode),
                tstrerror(resetCode));
    }
    code = TSDB_CODE_SUCCESS;
  } else if (!pTsdb->lastStoreBuilding &&
             pTsdb->lastStoreFileSize > pTsdb->lastStoreBaseSize * 2 + LAST_STORE_COMPACT_SLACK) {
    // a rebuild remembers an offset of the current file, so never replace it meanwhile
    TAOS_UNUSED(tsdbLastStoreCompact(pTsdb));
  }
  (void)taosThreadMutexUnlock(&pTsdb->lastStoreCommitMutex);
  return code;
}

static int32_t tsdbCacheUpdateNoLock(STsdb *pTsdb, tb_uid_t suid, tb_uid_t uid, SArray *updCtxArray);
static int32_t tsdbCacheUpdate(STsdb *pTsdb, tb_uid_t suid, tb_uid_t uid, SArray *updCtxArray);

// Snapshot of the current mem table's tombstone state for one table.
typedef struct {
  SMemTable *mem;
  STbData   *pTbData;
  SDelData  *pTail;
} SMemDelSnap;

static void tsdbSnapMemDel(STsdb *pTsdb, int64_t suid, int64_t uid, SMemDelSnap *pSnap) {
  pSnap->mem = NULL;
  pSnap->pTbData = NULL;
  pSnap->pTail = NULL;

  (void)taosThreadMutexLock(&pTsdb->mutex);
  pSnap->mem = pTsdb->mem;
  // Pin the mem table while still under pTsdb->mutex so the commit thread cannot free it (and its tbdata/tombstones)
  // once the mutex is released.  Released by tsdbSnapMemDelRelease().
  if (pSnap->mem) {
    (void)atomic_add_fetch_32(&pSnap->mem->nRef, 1);
  }
  (void)taosThreadMutexUnlock(&pTsdb->mutex);

  if (pSnap->mem) {
    pSnap->pTbData = tsdbGetTbDataFromMemTable(pSnap->mem, suid, uid);
  }
  if (pSnap->pTbData) {
    taosRLockLatch(&pSnap->pTbData->lock);
    pSnap->pTail = pSnap->pTbData->pTail;
    taosRUnLockLatch(&pSnap->pTbData->lock);
  }
}

static void tsdbSnapMemDelRelease(SMemDelSnap *pSnap) {
  if (pSnap->mem) {
    tsdbUnrefMemTable(pSnap->mem, NULL, true);
    pSnap->mem = NULL;
  }
}

static bool tsdbMemDelSnapEqual(const SMemDelSnap *a, const SMemDelSnap *b) {
  return a->mem == b->mem && a->pTbData == b->pTbData && a->pTail == b->pTail;
}

// *pRetry is set when the current mem's tombstones changed while the cache rows were being computed; the caller must
// recompute.
static int32_t tsdbLoadFromImemOnce(SMemTable *imem, int64_t suid, int64_t uid, bool *pRetry) {
  int32_t      code = 0;
  int32_t      lino = 0;
  STsdb       *pTsdb = imem->pTsdb;
  SArray      *pMemDelData = NULL;
  SArray      *pSkyline = NULL;
  int64_t      iSkyline = 0;
  STbDataIter  tbIter = {0};
  TSDBROW     *pMemRow = NULL;
  STSchema    *pTSchema = NULL;
  SSHashObj   *iColHash = NULL;
  int32_t      sver;
  int32_t      nCol;
  SArray      *ctxArray = pTsdb->lastCacheCtx.ctxArray;
  STsdbRowKey  tsdbRowKey = {0};
  STSDBRowIter iter = {0};

  STbData *pIMem = tsdbGetTbDataFromMemTable(imem, suid, uid);

  // The imem rows are immutable, but a delete may race ahead of this async
  // commit: the delete marker is appended to the current mem table while the
  // last cache is populated here.  Load the current mem's tombstones as well,
  // otherwise a deleted row could be cached back and returned by last_row.
  //
  // lruMutex must NOT be held while computing the rows: tsdbUpdateSkm() may take
  // the meta read lock, while the drop-table path holds the meta write lock and
  // then takes lruMutex (tsdbCacheDropTable), which would be an AB-BA deadlock.
  // Instead snapshot the mem tombstone state here, and re-validate it under
  // lruMutex right before publishing (see below).
  SMemDelSnap snap = {0};
  tsdbSnapMemDel(pTsdb, suid, uid, &snap);
  STbData *pMem = snap.pTbData;

  // load mem + imem tomb data and build skyline
  TAOS_CHECK_GOTO(loadMemTombData(&pMemDelData, pMem, pIMem, INT64_MAX), &lino, _exit);

  // tsdbBuildDeleteSkyline
  size_t delSize = TARRAY_SIZE(pMemDelData);
  if (delSize > 0) {
    pSkyline = taosArrayInit(32, sizeof(TSDBKEY));
    if (!pSkyline) {
      TAOS_CHECK_EXIT(terrno);
    }

    TAOS_CHECK_EXIT(tsdbBuildDeleteSkyline(pMemDelData, 0, (int32_t)(delSize - 1), pSkyline));
    iSkyline = taosArrayGetSize(pSkyline) - 1;
  }

  pMemRow = tsdbImemGetFirstRow(imem, pIMem, &tbIter, pSkyline, &iSkyline);
  if (!pMemRow) {
    goto _exit;
  }

  // iter first row to last_row/last col values to ctxArray, and mark last null col ids
  sver = TSDBROW_SVERSION(pMemRow);
  TAOS_CHECK_GOTO(tsdbUpdateSkm(pTsdb, suid, uid, sver), &lino, _exit);
  pTSchema = pTsdb->lastCacheCtx.pTSchema;
  nCol = pTSchema->numOfCols;

  tsdbRowGetKey(pMemRow, &tsdbRowKey);

  TAOS_CHECK_EXIT(tsdbRowIterOpen(&iter, pMemRow, pTSchema));

  int32_t iCol = 0;
  for (SColVal *pColVal = tsdbRowIterNext(&iter); pColVal && iCol < nCol; pColVal = tsdbRowIterNext(&iter), iCol++) {
    SLastUpdateCtx updateCtx = {.lflag = LFLAG_LAST_ROW, .tsdbRowKey = tsdbRowKey, .colVal = *pColVal};
    if (!taosArrayPush(ctxArray, &updateCtx)) {
      TAOS_CHECK_EXIT(terrno);
    }

    if (COL_VAL_IS_VALUE(pColVal)) {
      updateCtx.lflag = LFLAG_LAST;
      if (!taosArrayPush(ctxArray, &updateCtx)) {
        TAOS_CHECK_EXIT(terrno);
      }
    } else {
      if (!iColHash) {
        iColHash = tSimpleHashInit(16, taosGetDefaultHashFunction(TSDB_DATA_TYPE_SMALLINT));
        if (iColHash == NULL) {
          TAOS_CHECK_EXIT(terrno);
        }
      }

      if (tSimpleHashPut(iColHash, &pColVal->cid, sizeof(pColVal->cid), &pColVal->cid, sizeof(pColVal->cid))) {
        TAOS_CHECK_EXIT(terrno);
      }
    }
  }
  tsdbRowClose(&iter);

  // continue to get next row to fill null last col values
  pMemRow = tsdbImemGetNextRow(&tbIter, pSkyline, &iSkyline);
  while (pMemRow) {
    if (tSimpleHashGetSize(iColHash) == 0) {
      break;
    }

    sver = TSDBROW_SVERSION(pMemRow);
    TAOS_CHECK_EXIT(tsdbUpdateSkm(pTsdb, suid, uid, sver));
    pTSchema = pTsdb->lastCacheCtx.pTSchema;

    STsdbRowKey tsdbRowKey = {0};
    tsdbRowGetKey(pMemRow, &tsdbRowKey);

    TAOS_CHECK_EXIT(tsdbRowIterOpen(&iter, pMemRow, pTSchema));

    int32_t iCol = 0;
    for (SColVal *pColVal = tsdbRowIterNext(&iter); pColVal && iCol < nCol; pColVal = tsdbRowIterNext(&iter), iCol++) {
      if (tSimpleHashGet(iColHash, &pColVal->cid, sizeof(pColVal->cid)) && COL_VAL_IS_VALUE(pColVal)) {
        SLastUpdateCtx updateCtx = {.lflag = LFLAG_LAST, .tsdbRowKey = tsdbRowKey, .colVal = *pColVal};
        if (!taosArrayPush(ctxArray, &updateCtx)) {
          TAOS_CHECK_EXIT(terrno);
        }

        TAOS_CHECK_EXIT(tSimpleHashRemove(iColHash, &pColVal->cid, sizeof(pColVal->cid)));
      }
    }
    tsdbRowClose(&iter);

    pMemRow = tsdbImemGetNextRow(&tbIter, pSkyline, &iSkyline);
  }

  // Publish under lruMutex.  A concurrent delete appends its tombstone to the
  // current mem and only then calls tsdbCacheDel(), which needs lruMutex.  So if
  // the tombstone state is unchanged here, any later delete's tsdbCacheDel() runs
  // after this publish and marks the cached row NO_CACHE; if it changed, the
  // delete is already visible and the rows are recomputed with it.
  (void)taosThreadMutexLock(&pTsdb->lruMutex);
  SMemDelSnap cur = {0};
  tsdbSnapMemDel(pTsdb, suid, uid, &cur);
  if (tsdbMemDelSnapEqual(&snap, &cur)) {
    code = tsdbCacheUpdateNoLock(pTsdb, suid, uid, ctxArray);
    lino = __LINE__;
  } else {
    *pRetry = true;
  }
  (void)taosThreadMutexUnlock(&pTsdb->lruMutex);
  tsdbSnapMemDelRelease(&cur);
  TAOS_CHECK_GOTO(code, &lino, _exit);

_exit:
  if (code) {
    tsdbError("vgId:%d %s failed at %s:%d since %s", TD_VID(pTsdb->pVnode), __func__, __FILE__, lino, tstrerror(code));

    tsdbRowClose(&iter);
  }

  // snap.mem stays pinned until here since pMem/pMemDelData reference it
  tsdbSnapMemDelRelease(&snap);

  taosArrayClear(ctxArray);
  // destroy any allocated resource
  tSimpleHashCleanup(iColHash);
  if (pMemDelData) {
    taosArrayDestroy(pMemDelData);
  }
  if (pSkyline) {
    taosArrayDestroy(pSkyline);
  }

  TAOS_RETURN(code);
}

int32_t tsdbLoadFromImem(SMemTable *imem, int64_t suid, int64_t uid) {
  int32_t code = 0;
  bool    retry = false;

  do {
    retry = false;
    code = tsdbLoadFromImemOnce(imem, suid, uid, &retry);
  } while (code == 0 && retry);

  return code;
}

static int32_t tsdbCacheUpdateFromIMem(STsdb *pTsdb) {
  if (!pTsdb) return 0;
  if (!pTsdb->imem) return 0;

  int32_t    code = 0;
  int32_t    lino = 0;
  SMemTable *imem = pTsdb->imem;
  int32_t    nTbData = imem->nTbData;
  int64_t    nRow = imem->nRow;
  int64_t    nDel = imem->nDel;

  if (nRow == 0 || nTbData == 0) return 0;

  TAOS_CHECK_EXIT(tsdbMemTableSaveToCache(imem, tsdbLoadFromImem));

_exit:
  if (code) {
    tsdbError("vgId:%d %s failed at %s:%d since %s", TD_VID(pTsdb->pVnode), __func__, __FILE__, lino, tstrerror(code));
  } else {
    tsdbDebug("vgId:%d %s done, nRow:%" PRId64 " nDel:%" PRId64, TD_VID(pTsdb->pVnode), __func__, nRow, nDel);
  }

  TAOS_RETURN(code);
}

static void tsdbLastStoreSetCommitting(STsdb *pTsdb, bool committing) {
  (void)taosThreadMutexLock(&pTsdb->lruMutex);
  pTsdb->lastStoreCommitting = committing;
  (void)taosThreadMutexUnlock(&pTsdb->lruMutex);
}

int32_t tsdbCacheCommit(STsdb *pTsdb) {
  if (pTsdb == NULL) return TSDB_CODE_SUCCESS;

  // From here until the log is applied, the index lags behind the published rows.
  tsdbLastStoreSetCommitting(pTsdb, true);

  // update the last cache from the memtable being committed
  if (tsUpdateCacheBatch) {
    int32_t code = tsdbCacheUpdateFromIMem(pTsdb);
    if (code) {
      tsdbError("vgId:%d, %s failed at line %d since %s", TD_VID(pTsdb->pVnode), __func__, __LINE__, tstrerror(code));
      tsdbLastStoreMarkLost(pTsdb, code);
    }
  }

  // persist the entries changed since the previous commit into <tsdb path>/last.db
  int32_t code = tsdbLastStoreCommit(pTsdb);
  tsdbLastStoreSetCommitting(pTsdb, false);

  TAOS_RETURN(code);
}

static int32_t reallocVarDataVal(SValue *pValue) {
  if (IS_VAR_DATA_TYPE(pValue->type)) {
    uint8_t *pVal = pValue->pData;
    uint32_t nData = pValue->nData;
    if (nData > 0) {
      uint8_t *p = taosMemoryMalloc(nData);
      if (!p) {
        TAOS_RETURN(terrno);
      }
      pValue->pData = p;
      (void)memcpy(pValue->pData, pVal, nData);
    } else {
      pValue->pData = NULL;
    }
  }

  TAOS_RETURN(TSDB_CODE_SUCCESS);
}

static int32_t reallocVarData(SColVal *pColVal) { return reallocVarDataVal(&pColVal->value); }

// realloc pk data and col data.
static int32_t tsdbCacheReallocSLastCol(SLastCol *pCol, size_t *pCharge) {
  int32_t code = TSDB_CODE_SUCCESS, lino = 0;
  size_t  charge = sizeof(SLastCol);

  int8_t i = 0;
  for (; i < pCol->rowKey.numOfPKs; i++) {
    SValue *pValue = &pCol->rowKey.pks[i];
    if (IS_VAR_DATA_TYPE(pValue->type)) {
      TAOS_CHECK_EXIT(reallocVarDataVal(pValue));
      charge += pValue->nData;
    }
  }

  if (IS_VAR_DATA_TYPE(pCol->colVal.value.type)) {
    TAOS_CHECK_EXIT(reallocVarData(&pCol->colVal));
    charge += pCol->colVal.value.nData;
  }

  if (pCol->colVal.value.type == TSDB_DATA_TYPE_DECIMAL) {
    if (pCol->colVal.value.nData > 0) {
      void *p = taosMemoryMalloc(pCol->colVal.value.nData);
      if (!p) TAOS_CHECK_EXIT(terrno);
      (void)memcpy(p, pCol->colVal.value.pData, pCol->colVal.value.nData);
      pCol->colVal.value.pData = p;
    }else {
      pCol->colVal.value.pData = NULL;
    }
    charge += pCol->colVal.value.nData;
  }

  if (pCharge) {
    *pCharge = charge;
  }

_exit:
  if (TSDB_CODE_SUCCESS != code) {
    for (int8_t j = 0; j < i; j++) {
      if (IS_VAR_DATA_TYPE(pCol->rowKey.pks[j].type)) {
        taosMemoryFree(pCol->rowKey.pks[j].pData);
      }
    }

    (void)memset(pCol, 0, sizeof(SLastCol));
  }

  TAOS_RETURN(code);
}

void tsdbCacheFreeSLastColItem(void *pItem) {
  SLastCol *pCol = (SLastCol *)pItem;
  for (int i = 0; i < pCol->rowKey.numOfPKs; i++) {
    if (IS_VAR_DATA_TYPE(pCol->rowKey.pks[i].type)) {
      taosMemoryFree(pCol->rowKey.pks[i].pData);
    }
  }

  if ((IS_VAR_DATA_TYPE(pCol->colVal.value.type) || pCol->colVal.value.type == TSDB_DATA_TYPE_DECIMAL) &&
      pCol->colVal.value.pData) {
    taosMemoryFree(pCol->colVal.value.pData);
  }
}

static int32_t tsdbCacheNewTableColumn(STsdb *pTsdb, int64_t uid, int16_t cid, int8_t col_type, int8_t lflag) {
  SRowKey  emptyRowKey = {.ts = TSKEY_MIN, .numOfPKs = 0};
  SLastCol emptyCol = {
      .rowKey = emptyRowKey, .colVal = COL_VAL_NONE(cid, col_type), .dirty = 1, .cacheStatus = TSDB_LAST_CACHE_VALID};

  SLastKey *pLastKey = &(SLastKey){.lflag = lflag, .uid = uid, .cid = cid};
  // Logging failures are tracked by tsdbLastStoreMarkDirty() itself.
  tsdbLastStoreMarkDirty(pTsdb, pLastKey, 0, &emptyCol);

  TAOS_RETURN(TSDB_CODE_SUCCESS);
}

static int32_t tsdbCacheDropTableColumn(STsdb *pTsdb, int64_t uid, int16_t cid, bool hasPrimaryKey) {
  (void)hasPrimaryKey;
  SLastKey keys[2] = {{.lflag = LFLAG_LAST, .uid = uid, .cid = cid},
                      {.lflag = LFLAG_LAST_ROW, .uid = uid, .cid = cid}};

  for (int i = 0; i < 2; i++) {
    tsdbLastStoreMarkDirty(pTsdb, &keys[i], 1, NULL);
  }

  TAOS_RETURN(TSDB_CODE_SUCCESS);
}

int32_t tsdbCacheNewTable(STsdb *pTsdb, tb_uid_t uid, tb_uid_t suid, const SSchemaWrapper *pSchemaRow) {
  (void)uid;
  (void)suid;
  (void)pSchemaRow;
  /* A newly created table has no data yet; missing keys resolve to the same
   * empty value as an explicit empty last.db entry, so avoid persisting them. */
  TAOS_RETURN(TSDB_CODE_SUCCESS);
}

int32_t tsdbCacheDropTable(STsdb *pTsdb, tb_uid_t uid, tb_uid_t suid, SSchemaWrapper *pSchemaRow) {
  int32_t code = 0;

  (void)taosThreadMutexLock(&pTsdb->lruMutex);

  if (pSchemaRow != NULL) {
    bool hasPrimayKey = false;
    int  nCols = pSchemaRow->nCols;
    if (nCols >= 2) {
      hasPrimayKey = (pSchemaRow->pSchema[1].flags & COL_IS_KEY) ? true : false;
    }

    for (int i = 0; i < nCols; ++i) {
      int16_t cid = pSchemaRow->pSchema[i].colId;

      code = tsdbCacheDropTableColumn(pTsdb, uid, cid, hasPrimayKey);
      if (code != TSDB_CODE_SUCCESS) {
        tsdbTrace("vgId:%d, %s drop table column failed at line %d since %s", TD_VID(pTsdb->pVnode), __func__, __LINE__,
                  tstrerror(code));
      }
    }
  } else {
    STSchema *pTSchema = NULL;
    code = metaGetTbTSchemaEx(pTsdb->pVnode->pMeta, suid, uid, -1, &pTSchema);
    if (code != TSDB_CODE_SUCCESS) {
      (void)taosThreadMutexUnlock(&pTsdb->lruMutex);

      TAOS_RETURN(code);
    }

    bool hasPrimayKey = false;
    int  nCols = pTSchema->numOfCols;
    if (nCols >= 2) {
      hasPrimayKey = (pTSchema->columns[1].flags & COL_IS_KEY) ? true : false;
    }

    for (int i = 0; i < nCols; ++i) {
      int16_t cid = pTSchema->columns[i].colId;

      code = tsdbCacheDropTableColumn(pTsdb, uid, cid, hasPrimayKey);
      if (code != TSDB_CODE_SUCCESS) {
        tsdbTrace("vgId:%d, %s drop table column failed at line %d since %s", TD_VID(pTsdb->pVnode), __func__, __LINE__,
                  tstrerror(code));
      }
    }

    taosMemoryFree(pTSchema);
  }

  (void)taosThreadMutexUnlock(&pTsdb->lruMutex);

  TAOS_RETURN(code);
}

int32_t tsdbCacheDropSubTables(STsdb *pTsdb, SArray *uids, tb_uid_t suid) {
  int32_t code = 0;

  (void)taosThreadMutexLock(&pTsdb->lruMutex);

  STSchema *pTSchema = NULL;
  code = metaGetTbTSchemaEx(pTsdb->pVnode->pMeta, suid, suid, -1, &pTSchema);
  if (code != TSDB_CODE_SUCCESS) {
    (void)taosThreadMutexUnlock(&pTsdb->lruMutex);

    TAOS_RETURN(code);
  }

  bool hasPrimayKey = false;
  int  nCols = pTSchema->numOfCols;
  if (nCols >= 2) {
    hasPrimayKey = (pTSchema->columns[1].flags & COL_IS_KEY) ? true : false;
  }

  for (int i = 0; i < TARRAY_SIZE(uids); ++i) {
    int64_t uid = ((tb_uid_t *)TARRAY_DATA(uids))[i];

    for (int j = 0; j < nCols; ++j) {
      int16_t cid = pTSchema->columns[j].colId;

      code = tsdbCacheDropTableColumn(pTsdb, uid, cid, hasPrimayKey);
      if (code != TSDB_CODE_SUCCESS) {
        tsdbTrace("vgId:%d, %s drop table column failed at line %d since %s", TD_VID(pTsdb->pVnode), __func__, __LINE__,
                  tstrerror(code));
      }
    }
  }

  taosMemoryFree(pTSchema);

  (void)taosThreadMutexUnlock(&pTsdb->lruMutex);

  TAOS_RETURN(code);
}

int32_t tsdbCacheNewNTableColumn(STsdb *pTsdb, int64_t uid, int16_t cid, int8_t col_type) {
  int32_t code = 0;

  (void)taosThreadMutexLock(&pTsdb->lruMutex);

  code = tsdbCacheNewTableColumn(pTsdb, uid, cid, col_type, 0);
  if (code != TSDB_CODE_SUCCESS) {
    tsdbTrace("vgId:%d, %s new table column failed at line %d since %s", TD_VID(pTsdb->pVnode), __func__, __LINE__,
              tstrerror(code));
  }
  code = tsdbCacheNewTableColumn(pTsdb, uid, cid, col_type, 1);
  if (code != TSDB_CODE_SUCCESS) {
    tsdbTrace("vgId:%d, %s new table column failed at line %d since %s", TD_VID(pTsdb->pVnode), __func__, __LINE__,
              tstrerror(code));
  }
  (void)taosThreadMutexUnlock(&pTsdb->lruMutex);

  TAOS_RETURN(code);
}

int32_t tsdbCacheDropNTableColumn(STsdb *pTsdb, int64_t uid, int16_t cid, bool hasPrimayKey) {
  int32_t code = 0;

  (void)taosThreadMutexLock(&pTsdb->lruMutex);

  code = tsdbCacheDropTableColumn(pTsdb, uid, cid, hasPrimayKey);
  if (code != TSDB_CODE_SUCCESS) {
    tsdbTrace("vgId:%d, %s drop table column failed at line %d since %s", TD_VID(pTsdb->pVnode), __func__, __LINE__,
              tstrerror(code));
  }

  (void)taosThreadMutexUnlock(&pTsdb->lruMutex);

  TAOS_RETURN(code);
}

int32_t tsdbCacheNewSTableColumn(STsdb *pTsdb, SArray *uids, int16_t cid, int8_t col_type) {
  int32_t code = 0;

  (void)taosThreadMutexLock(&pTsdb->lruMutex);

  for (int i = 0; i < TARRAY_SIZE(uids); ++i) {
    tb_uid_t uid = ((tb_uid_t *)TARRAY_DATA(uids))[i];

    code = tsdbCacheNewTableColumn(pTsdb, uid, cid, col_type, 0);
    if (code != TSDB_CODE_SUCCESS) {
      tsdbTrace("vgId:%d, %s new table column failed at line %d since %s", TD_VID(pTsdb->pVnode), __func__, __LINE__,
                tstrerror(code));
    }
    code = tsdbCacheNewTableColumn(pTsdb, uid, cid, col_type, 1);
    if (code != TSDB_CODE_SUCCESS) {
      tsdbTrace("vgId:%d, %s new table column failed at line %d since %s", TD_VID(pTsdb->pVnode), __func__, __LINE__,
                tstrerror(code));
    }
  }

  (void)taosThreadMutexUnlock(&pTsdb->lruMutex);
  TAOS_RETURN(code);
}

int32_t tsdbCacheDropSTableColumn(STsdb *pTsdb, SArray *uids, int16_t cid, bool hasPrimayKey) {
  int32_t code = 0;

  (void)taosThreadMutexLock(&pTsdb->lruMutex);

  for (int i = 0; i < TARRAY_SIZE(uids); ++i) {
    int64_t uid = ((tb_uid_t *)TARRAY_DATA(uids))[i];

    code = tsdbCacheDropTableColumn(pTsdb, uid, cid, hasPrimayKey);
    if (code != TSDB_CODE_SUCCESS) {
      tsdbTrace("vgId:%d, %s drop table column failed at line %d since %s", TD_VID(pTsdb->pVnode), __func__, __LINE__,
                tstrerror(code));
    }
  }

  (void)taosThreadMutexUnlock(&pTsdb->lruMutex);

  TAOS_RETURN(code);
}

typedef struct {
  int      idx;
  SLastKey key;
} SIdxKey;

static void tsdbCacheUpdateLastColToNone(SLastCol *pLastCol, ELastCacheStatus cacheStatus) {
  // update rowkey
  pLastCol->rowKey.ts = TSKEY_MIN;
  for (int8_t i = 0; i < pLastCol->rowKey.numOfPKs; i++) {
    SValue *pPKValue = &pLastCol->rowKey.pks[i];
    if (IS_VAR_DATA_TYPE(pPKValue->type) && pPKValue->nData > 0) {
      taosMemoryFreeClear(pPKValue->pData);
      pPKValue->nData = 0;
    } else {
      valueClearDatum(pPKValue, pPKValue->type);
    }
  }
  pLastCol->rowKey.numOfPKs = 0;

  // update colval
  if (IS_VAR_DATA_TYPE(pLastCol->colVal.value.type) && pLastCol->colVal.value.nData > 0) {
    taosMemoryFreeClear(pLastCol->colVal.value.pData);
    pLastCol->colVal.value.nData = 0;
  } else {
    valueClearDatum(&pLastCol->colVal.value, pLastCol->colVal.value.type);
  }

  pLastCol->colVal = COL_VAL_NONE(pLastCol->colVal.cid, pLastCol->colVal.value.type);
  pLastCol->dirty = 1;
  pLastCol->cacheStatus = cacheStatus;
}

static int32_t tsdbCacheUpdateNoLock(STsdb *pTsdb, tb_uid_t suid, tb_uid_t uid, SArray *updCtxArray) {
  (void)suid;
  if (!updCtxArray || TARRAY_SIZE(updCtxArray) == 0) {
    TAOS_RETURN(TSDB_CODE_SUCCESS);
  }

  int numKeys = TARRAY_SIZE(updCtxArray);
  for (int i = 0; i < numKeys; ++i) {
    SLastUpdateCtx *updCtx = &((SLastUpdateCtx *)TARRAY_DATA(updCtxArray))[i];
    int8_t          lflag = updCtx->lflag;
    SRowKey        *pRowKey = &updCtx->tsdbRowKey.key;
    SColVal        *pColVal = &updCtx->colVal;

    if (lflag == LFLAG_LAST && !COL_VAL_IS_VALUE(pColVal)) {
      continue;
    }

    SLastKey key = {.lflag = lflag, .uid = uid, .cid = pColVal->cid};
    SLastCol newLastCol = {
         .rowKey = *pRowKey, .colVal = *pColVal, .dirty = 1, .cacheStatus = TSDB_LAST_CACHE_VALID};
    tsdbLastStoreMarkDirty(pTsdb, &key, 0, &newLastCol);
  }

  TAOS_RETURN(TSDB_CODE_SUCCESS);
}

static int32_t tsdbCacheUpdate(STsdb *pTsdb, tb_uid_t suid, tb_uid_t uid, SArray *updCtxArray) {
  int32_t code = 0;

  (void)taosThreadMutexLock(&pTsdb->lruMutex);
  code = tsdbCacheUpdateNoLock(pTsdb, suid, uid, updCtxArray);
  (void)taosThreadMutexUnlock(&pTsdb->lruMutex);

  TAOS_RETURN(code);
}

int32_t tsdbCacheRowFormatUpdate(STsdb *pTsdb, tb_uid_t suid, tb_uid_t uid, int64_t version, int32_t nRow,
                                 SRow **aRow) {
  int32_t code = 0, lino = 0;

  // 1. prepare last
  TSDBROW      lRow = {.type = TSDBROW_ROW_FMT, .pTSRow = aRow[nRow - 1], .version = version};
  STSchema    *pTSchema = NULL;
  int32_t      sver = TSDBROW_SVERSION(&lRow);
  SSHashObj   *iColHash = NULL;
  STSDBRowIter iter = {0};

  TAOS_CHECK_GOTO(tsdbUpdateSkm(pTsdb, suid, uid, sver), &lino, _exit);
  pTSchema = pTsdb->lastCacheCtx.pTSchema;

  TSDBROW tRow = {.type = TSDBROW_ROW_FMT, .version = version};
  int32_t nCol = pTSchema->numOfCols;
  SArray *ctxArray = pTsdb->lastCacheCtx.ctxArray;

  // 1. prepare by lrow
  STsdbRowKey tsdbRowKey = {0};
  tsdbRowGetKey(&lRow, &tsdbRowKey);

  TAOS_CHECK_GOTO(tsdbRowIterOpen(&iter, &lRow, pTSchema), &lino, _exit);

  int32_t iCol = 0;
  for (SColVal *pColVal = tsdbRowIterNext(&iter); pColVal && iCol < nCol; pColVal = tsdbRowIterNext(&iter), iCol++) {
    SLastUpdateCtx updateCtx = {.lflag = LFLAG_LAST_ROW, .tsdbRowKey = tsdbRowKey, .colVal = *pColVal};
    if (!taosArrayPush(ctxArray, &updateCtx)) {
      TAOS_CHECK_GOTO(terrno, &lino, _exit);
    }

    if (COL_VAL_IS_VALUE(pColVal)) {
      updateCtx.lflag = LFLAG_LAST;
      if (!taosArrayPush(ctxArray, &updateCtx)) {
        TAOS_CHECK_GOTO(terrno, &lino, _exit);
      }
    } else {
      if (!iColHash) {
        iColHash = tSimpleHashInit(16, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT));
        if (iColHash == NULL) {
          TAOS_CHECK_GOTO(TSDB_CODE_OUT_OF_MEMORY, &lino, _exit);
        }
      }

      if (tSimpleHashPut(iColHash, &iCol, sizeof(iCol), NULL, 0)) {
        TAOS_CHECK_GOTO(TSDB_CODE_OUT_OF_MEMORY, &lino, _exit);
      }
    }
  }

  // 2. prepare by the other rows
  for (int32_t iRow = nRow - 2; iRow >= 0; --iRow) {
    if (tSimpleHashGetSize(iColHash) == 0) {
      break;
    }

    tRow.pTSRow = aRow[iRow];

    STsdbRowKey tsdbRowKey = {0};
    tsdbRowGetKey(&tRow, &tsdbRowKey);

    void   *pIte = NULL;
    int32_t iter = 0;
    while ((pIte = tSimpleHashIterate(iColHash, pIte, &iter)) != NULL) {
      int32_t iCol = ((int32_t *)pIte)[0];
      SColVal colVal = COL_VAL_NONE(0, 0);
      tsdbRowGetColVal(&tRow, pTSchema, iCol, &colVal);

      if (COL_VAL_IS_VALUE(&colVal)) {
        SLastUpdateCtx updateCtx = {.lflag = LFLAG_LAST, .tsdbRowKey = tsdbRowKey, .colVal = colVal};
        if (!taosArrayPush(ctxArray, &updateCtx)) {
          TAOS_CHECK_GOTO(terrno, &lino, _exit);
        }
        code = tSimpleHashIterateRemove(iColHash, &iCol, sizeof(iCol), &pIte, &iter);
        if (code != TSDB_CODE_SUCCESS) {
          tsdbTrace("vgId:%d, %s tSimpleHashIterateRemove failed at line %d since %s", TD_VID(pTsdb->pVnode), __func__,
                    __LINE__, tstrerror(code));
        }
      }
    }
  }

  TAOS_CHECK_GOTO(tsdbCacheUpdate(pTsdb, suid, uid, ctxArray), &lino, _exit);

_exit:
  if (code) {
    tsdbError("vgId:%d, %s failed at line %d since %s", TD_VID(pTsdb->pVnode), __func__, __LINE__, tstrerror(code));
    tsdbLastStoreMarkLost(pTsdb, code);
  }

  tsdbRowClose(&iter);
  tSimpleHashCleanup(iColHash);
  taosArrayClear(ctxArray);

  TAOS_RETURN(code);
}

int32_t tsdbCacheColFormatUpdate(STsdb *pTsdb, tb_uid_t suid, tb_uid_t uid, SBlockData *pBlockData) {
  int32_t      code = 0, lino = 0;
  STSDBRowIter iter = {0};
  STSchema    *pTSchema = NULL;
  SArray      *ctxArray = NULL;

  TSDBROW lRow = tsdbRowFromBlockData(pBlockData, pBlockData->nRow - 1);
  int32_t sver = TSDBROW_SVERSION(&lRow);

  TAOS_CHECK_RETURN(metaGetTbTSchemaEx(pTsdb->pVnode->pMeta, suid, uid, sver, &pTSchema));

  ctxArray = taosArrayInit(pBlockData->nColData, sizeof(SLastUpdateCtx));
  if (ctxArray == NULL) {
    TAOS_CHECK_GOTO(terrno, &lino, _exit);
  }

  // 1. prepare last
  STsdbRowKey tsdbRowKey = {0};
  tsdbRowGetKey(&lRow, &tsdbRowKey);

  {
    SValue tsVal = {.type = TSDB_DATA_TYPE_TIMESTAMP};
    VALUE_SET_TRIVIAL_DATUM(&tsVal, lRow.pBlockData->aTSKEY[lRow.iRow]);
    SLastUpdateCtx updateCtx = {
        .lflag = LFLAG_LAST, .tsdbRowKey = tsdbRowKey, .colVal = COL_VAL_VALUE(PRIMARYKEY_TIMESTAMP_COL_ID, tsVal)};
    if (!taosArrayPush(ctxArray, &updateCtx)) {
      TAOS_CHECK_GOTO(terrno, &lino, _exit);
    }
  }

  TSDBROW tRow = tsdbRowFromBlockData(pBlockData, 0);

  for (int32_t iColData = 0; iColData < pBlockData->nColData; ++iColData) {
    SColData *pColData = &pBlockData->aColData[iColData];
    if ((pColData->flag & HAS_VALUE) != HAS_VALUE) {
      continue;
    }

    for (tRow.iRow = pBlockData->nRow - 1; tRow.iRow >= 0; --tRow.iRow) {
      STsdbRowKey tsdbRowKey = {0};
      tsdbRowGetKey(&tRow, &tsdbRowKey);

      uint8_t colType = tColDataGetBitValue(pColData, tRow.iRow);
      if (colType == 2) {
        SColVal colVal = COL_VAL_NONE(pColData->cid, pColData->type);
        TAOS_CHECK_GOTO(tColDataGetValue(pColData, tRow.iRow, &colVal), &lino, _exit);

        SLastUpdateCtx updateCtx = {.lflag = LFLAG_LAST, .tsdbRowKey = tsdbRowKey, .colVal = colVal};
        if (!taosArrayPush(ctxArray, &updateCtx)) {
          TAOS_CHECK_GOTO(terrno, &lino, _exit);
        }
        break;
      }
    }
  }

  // 2. prepare last row
  TAOS_CHECK_GOTO(tsdbRowIterOpen(&iter, &lRow, pTSchema), &lino, _exit);
  for (SColVal *pColVal = tsdbRowIterNext(&iter); pColVal; pColVal = tsdbRowIterNext(&iter)) {
    SLastUpdateCtx updateCtx = {.lflag = LFLAG_LAST_ROW, .tsdbRowKey = tsdbRowKey, .colVal = *pColVal};
    if (!taosArrayPush(ctxArray, &updateCtx)) {
      TAOS_CHECK_GOTO(terrno, &lino, _exit);
    }
  }

  TAOS_CHECK_GOTO(tsdbCacheUpdate(pTsdb, suid, uid, ctxArray), &lino, _exit);

_exit:
  if (code) tsdbLastStoreMarkLost(pTsdb, code);
  tsdbRowClose(&iter);
  taosMemoryFreeClear(pTSchema);
  taosArrayDestroy(ctxArray);

  TAOS_RETURN(code);
}

static int32_t mergeLastCid(tb_uid_t uid, STsdb *pTsdb, SArray **ppLastArray, SCacheRowsReader *pr, int16_t *aCols,
                            int nCols, int16_t *slotIds);

static int32_t mergeLastRowCid(tb_uid_t uid, STsdb *pTsdb, SArray **ppLastArray, SCacheRowsReader *pr, int16_t *aCols,
                               int nCols, int16_t *slotIds);

static int32_t tsdbLastStoreResolveKeys(STsdb *pTsdb, tb_uid_t uid, SArray *pLastArray, int32_t base,
                                        const SLastKey *keys, int32_t nKeys) {
  (void)uid;
  if (pTsdb == NULL || !pTsdb->lastStoreReady || pTsdb->lastStoreIndex == NULL || nKeys <= 0)
    return TSDB_CODE_SUCCESS;

  typedef struct {
    SLastStoreLoc loc;
    uint8_t       found;
  } SStoreLocItem;
  SStoreLocItem  stackItems[16];
  SStoreLocItem *items = stackItems;
  bool           heap = false;
  if (nKeys > 16) {
    items = taosMemoryMalloc((size_t)nKeys * sizeof(SStoreLocItem));
    if (items == NULL) return terrno;
    heap = true;
  }

#ifndef _WIN32
  for (int attempt = 0; attempt < 2; ++attempt) {
    memset(items, 0, (size_t)nKeys * sizeof(SStoreLocItem));
    // Keep the map lock across lookup and read, so last.db cannot be replaced in between.
    (void)taosThreadRwlockRdlock(&pTsdb->lastStoreMapLock);
    (void)taosThreadRwlockRdlock(&pTsdb->lastStoreIdxLock);
    int64_t gen = atomic_load_64((volatile int64_t *)&pTsdb->lastStoreMapGen);
    for (int i = 0; i < nKeys; ++i) {
      SLastStoreIdxSlot *sl = tsdbLastStoreIdxFind((SLastStoreIdx *)pTsdb->lastStoreIndex, &keys[i],
                                                   tsdbLastStoreIdxHash(&keys[i]));
      if (sl != NULL && sl->loc.len > 0) {
        items[i].loc = sl->loc;
        items[i].found = 1;
      }
    }
    (void)taosThreadRwlockUnlock(&pTsdb->lastStoreIdxLock);

    bool           parsed = false;
    bool           needRefresh = false;
    SLastStoreMap *map = (SLastStoreMap *)atomic_load_ptr((void *)&pTsdb->lastStoreMap);
    int64_t        curGen = atomic_load_64((volatile int64_t *)&pTsdb->lastStoreMapGen);
    if (map == NULL || map->gen != gen || map->gen != curGen) {
      needRefresh = true;
    } else {
      for (int i = 0; i < nKeys; ++i) {
        if (items[i].found &&
            (items[i].loc.off < 0 || items[i].loc.off + (int64_t)items[i].loc.len > map->size)) {
          needRefresh = true;
          break;
        }
      }
      if (!needRefresh) {
        for (int i = 0; i < nKeys; ++i) {
          if (!items[i].found) continue;
          SLastStoreReader r = {.p = map->base + items[i].loc.off,
                                .end = map->base + items[i].loc.off + items[i].loc.len};
          SLastCol         tmp;
          int32_t          dcode = tsdbLastStoreDeserializeColInto(&r, &tmp);
          if (dcode != TSDB_CODE_SUCCESS || r.p != r.end) {
            if (dcode == TSDB_CODE_SUCCESS) tsdbCacheFreeSLastColItem(&tmp);
            continue;
          }
          SLastCol *slot = (SLastCol *)taosArrayGet(pLastArray, base + i);
          if (slot == NULL) {
            tsdbCacheFreeSLastColItem(&tmp);
            continue;
          }
          tsdbCacheFreeSLastColItem(slot);
          *slot = tmp;
        }
        parsed = true;
      }
    }
    (void)taosThreadRwlockUnlock(&pTsdb->lastStoreMapLock);

    if (parsed) {
      if (heap) taosMemoryFree(items);
      return TSDB_CODE_SUCCESS;
    }
    if (needRefresh) {
      (void)taosThreadRwlockWrlock(&pTsdb->lastStoreMapLock);
      (void)tsdbLastStoreMapRefresh(pTsdb);
      (void)taosThreadRwlockUnlock(&pTsdb->lastStoreMapLock);
    }
  }
#endif
  /* fallback path: copy each record out with pread (e.g. platform without mmap) */
  memset(items, 0, (size_t)nKeys * sizeof(SStoreLocItem));
  (void)taosThreadRwlockRdlock(&pTsdb->lastStoreMapLock);
  (void)taosThreadRwlockRdlock(&pTsdb->lastStoreIdxLock);
  for (int i = 0; i < nKeys; ++i) {
    SLastStoreIdxSlot *sl = tsdbLastStoreIdxFind((SLastStoreIdx *)pTsdb->lastStoreIndex, &keys[i],
                                                 tsdbLastStoreIdxHash(&keys[i]));
    if (sl != NULL && sl->loc.len > 0) {
      items[i].loc = sl->loc;
      items[i].found = 1;
    }
  }
  (void)taosThreadRwlockUnlock(&pTsdb->lastStoreIdxLock);

  TdFilePtr f = (TdFilePtr)pTsdb->lastStoreFile;
  uint8_t   stackBuf[256];
  for (int i = 0; i < nKeys; ++i) {
    if (!items[i].found || f == NULL) continue;
    uint32_t len = items[i].loc.len;
    uint8_t *buf = (len <= sizeof(stackBuf)) ? stackBuf : taosMemoryMalloc(len);
    if (buf == NULL) continue;
    if (tsdbLastStoreReadAt(f, items[i].loc.off, buf, len) != TSDB_CODE_SUCCESS) {
      if (buf != stackBuf) taosMemoryFree(buf);
      continue;
    }
    SLastStoreReader r = {.p = buf, .end = buf + len};
    SLastCol         tmp;
    int32_t          dcode = tsdbLastStoreDeserializeColInto(&r, &tmp);
    if (buf != stackBuf) taosMemoryFree(buf);
    if (dcode != TSDB_CODE_SUCCESS || r.p != r.end) {
      if (dcode == TSDB_CODE_SUCCESS) tsdbCacheFreeSLastColItem(&tmp);
      continue;
    }
    SLastCol *slot = (SLastCol *)taosArrayGet(pLastArray, base + i);
    if (slot == NULL) {
      tsdbCacheFreeSLastColItem(&tmp);
      continue;
    }
    tsdbCacheFreeSLastColItem(slot);
    *slot = tmp;
  }
  (void)taosThreadRwlockUnlock(&pTsdb->lastStoreMapLock);
  if (heap) taosMemoryFree(items);
  return TSDB_CODE_SUCCESS;
}

static int32_t tsdbCacheLoadMissingFromRaw(STsdb *pTsdb, tb_uid_t uid, SArray *pLastArray, int32_t base,
                                           SCacheRowsReader *pr, const SLastKey *keys, int32_t nKeys,
                                           const bool *missing) {
  typedef struct {
    int32_t idx;
    int16_t cid;
    int16_t slotId;
  } SRawReq;
  SRawReq *reqs[2] = {NULL, NULL};
  int32_t  cnts[2] = {0, 0};
  for (int32_t i = 0; i < nKeys; ++i) {
    if (!missing[i]) continue;
    int8_t lflag = keys[i].lflag;
    int32_t g = (lflag == LFLAG_LAST_ROW) ? 0 : 1;
    cnts[g]++;
  }
  if (cnts[0] == 0 && cnts[1] == 0) return TSDB_CODE_SUCCESS;

  for (int32_t g = 0; g < 2; ++g) {
    if (cnts[g] > 0) {
      reqs[g] = taosMemoryMalloc((size_t)cnts[g] * sizeof(SRawReq));
      if (!reqs[g]) {
        taosMemoryFree(reqs[0]);
        return terrno;
      }
    }
  }
  int32_t pos[2] = {0, 0};
  for (int32_t i = 0; i < nKeys; ++i) {
    if (!missing[i]) continue;
    int8_t lflag = keys[i].lflag;
    int32_t g = (lflag == LFLAG_LAST_ROW) ? 0 : 1;
    SRawReq *r = &reqs[g][pos[g]++];
    r->idx = base + i;
    r->cid = keys[i].cid;
    int32_t slot = pr->pSlotIds ? pr->pSlotIds[i] : -1;
    r->slotId = (slot >= 0) ? (int16_t)slot : -1;
  }

  int32_t code = TSDB_CODE_SUCCESS;
  for (int32_t g = 0; g < 2 && code == TSDB_CODE_SUCCESS; ++g) {
    int32_t n = cnts[g];
    if (n == 0) continue;
    bool extraTS = (reqs[g][0].cid != PRIMARYKEY_TIMESTAMP_COL_ID);
    int32_t m = n + (extraTS ? 1 : 0);
    int16_t *aCols = taosMemoryMalloc((size_t)m * sizeof(int16_t));
    int16_t *slotIds = taosMemoryMalloc((size_t)m * sizeof(int16_t));
    int32_t *outIdx = taosMemoryMalloc((size_t)m * sizeof(int32_t));
    if (!aCols || !slotIds || !outIdx) {
      taosMemoryFree(aCols); taosMemoryFree(slotIds); taosMemoryFree(outIdx);
      code = terrno;
      break;
    }
    int32_t off = 0;
    if (extraTS) {
      aCols[0] = PRIMARYKEY_TIMESTAMP_COL_ID;
      slotIds[0] = 0;
      outIdx[0] = -1;
      off = 1;
    }
    for (int32_t i = 0; i < n; ++i) {
      aCols[off + i] = reqs[g][i].cid;
      slotIds[off + i] = reqs[g][i].slotId;
      outIdx[off + i] = i;
    }

    SArray *pColArray = NULL;
    if (g == 0) {
      code = mergeLastRowCid(uid, pTsdb, &pColArray, pr, aCols, m, slotIds);
    } else {
      code = mergeLastCid(uid, pTsdb, &pColArray, pr, aCols, m, slotIds);
    }
    if (code == TSDB_CODE_SUCCESS && pColArray != NULL) {
      int32_t sz = (int32_t)TARRAY_SIZE(pColArray);
      for (int32_t j = 0; j < m; ++j) {
        SLastCol *res = (j < sz) ? (SLastCol *)taosArrayGet(pColArray, j) : NULL;
        int32_t out = outIdx[j];
        if (out < 0 || reqs[g][out].slotId < 0 || reqs[g][out].slotId >= pr->pSchema->numOfCols) {
          if (res) tsdbCacheFreeSLastColItem(res);
          continue;
        }
        if (res == NULL) continue;
        SLastCol *slot = (SLastCol *)taosArrayGet(pLastArray, reqs[g][out].idx);
        if (!slot) {
          tsdbCacheFreeSLastColItem(res);
          continue;
        }
        if (g == 1 && !COL_VAL_IS_VALUE(&res->colVal)) {
          /* LFLAG_LAST only carries real values; keep the none placeholder otherwise */
          tsdbCacheFreeSLastColItem(res);
          continue;
        }
        tsdbCacheFreeSLastColItem(slot);
        *slot = *res;
      }
      taosArrayDestroy(pColArray);
    } else if (pColArray) {
      taosArrayDestroyEx(pColArray, tsdbCacheFreeSLastColItem);
    }
    taosMemoryFree(aCols);
    taosMemoryFree(slotIds);
    taosMemoryFree(outIdx);
  }
  taosMemoryFree(reqs[0]);
  taosMemoryFree(reqs[1]);
  return code;
}

static int32_t tsdbCacheLoadMemDeletes(STsdb *pTsdb, tb_uid_t uid, SCacheRowsReader *pr, SArray **ppDel) {
  *ppDel = NULL;
  if (pTsdb == NULL || pr == NULL || pr->pReadSnap == NULL) return TSDB_CODE_SUCCESS;

  STbData *pMem = NULL;
  STbData *pIMem = NULL;
  if (pr->pReadSnap->pMem) {
    pMem = tsdbGetTbDataFromMemTable(pr->pReadSnap->pMem, pr->info.suid, uid);
  }
  if (pr->pReadSnap->pIMem) {
    pIMem = tsdbGetTbDataFromMemTable(pr->pReadSnap->pIMem, pr->info.suid, uid);
  }
  if (pMem == NULL && pIMem == NULL) return TSDB_CODE_SUCCESS;

  SArray *del = NULL;
  int32_t code = loadMemTombData(&del, pMem, pIMem, pr->info.verRange.maxVer);
  if (code != TSDB_CODE_SUCCESS) {
    if (del) taosArrayDestroy(del);
    return code;
  }
  if (TARRAY_SIZE(del) == 0) {
    taosArrayDestroy(del);
    return TSDB_CODE_SUCCESS;
  }
  *ppDel = del;
  return TSDB_CODE_SUCCESS;
}

static bool tsdbCacheTsDeleted(const SArray *del, TSKEY ts) {
  if (del == NULL) return false;
  for (size_t i = 0; i < TARRAY_SIZE(del); ++i) {
    const SDelData *d = (const SDelData *)taosArrayGet((SArray *)del, i);
    if (d != NULL && ts >= d->sKey && ts <= d->eKey) return true;
  }
  return false;
}

static int32_t tsdbCacheGetBatchFromLru(STsdb *pTsdb, tb_uid_t uid, SArray *pLastArray, SCacheRowsReader *pr,
                                        int8_t ltype, SArray *keyArray) {
  int32_t code = 0;
  SArray *pCidList = pr->pCidList;
  int     numKeys = TARRAY_SIZE(pCidList);
  if (numKeys <= 0) TAOS_RETURN(TSDB_CODE_SUCCESS);

  SLastKey stackKeys[16];
  SLastKey *keys = stackKeys;
  bool      heap = false;
  if (numKeys > 16) {
    keys = taosMemoryMalloc((size_t)numKeys * sizeof(SLastKey));
    if (!keys) TAOS_RETURN(terrno);
    heap = true;
  }

  int32_t base = TARRAY_SIZE(pLastArray);
  for (int i = 0; i < numKeys; ++i) {
    int16_t  cid = ((int16_t *)TARRAY_DATA(pCidList))[i];
    SLastKey key = {.lflag = ltype, .uid = uid, .cid = cid};
    int32_t  funcType = FUNCTION_TYPE_CACHE_LAST;
    if (pr->pFuncTypeList != NULL && taosArrayGetSize(pr->pFuncTypeList) > i) {
      funcType = ((int32_t *)TARRAY_DATA(pr->pFuncTypeList))[i];
    }
    if (((pr->type & CACHESCAN_RETRIEVE_LAST) == CACHESCAN_RETRIEVE_LAST) && FUNCTION_TYPE_CACHE_LAST_ROW == funcType) {
      int8_t tempType = CACHESCAN_RETRIEVE_LAST_ROW | (pr->type ^ CACHESCAN_RETRIEVE_LAST);
      key.lflag = (tempType & CACHESCAN_RETRIEVE_LAST) >> 3;
    }
    keys[i] = key;
    if (keyArray != NULL && !taosArrayPush(keyArray, &key)) {
      code = terrno;
      goto _exit;
    }
    // Default to NO_CACHE until tsdbLastStoreResolveKeys actually finds and
    // deserializes this key. A key absent from the index must fall back to raw
    // data the same way an explicit NO_CACHE marker does; leaving this VALID
    // (the zero value) would make an unresolved key look like a confirmed
    // NULL and skip the fallback entirely.
    SLastCol noneCol = {.rowKey.ts = TSKEY_MIN,
                        .colVal = COL_VAL_NONE(cid, pr->pSchema->columns[pr->pSlotIds[i]].type),
                        .cacheStatus = TSDB_LAST_CACHE_NO_CACHE};
    if (!taosArrayPush(pLastArray, &noneCol)) {
      code = terrno;
      goto _exit;
    }
  }

  (void)tsdbLastStoreResolveKeys(pTsdb, uid, pLastArray, base, keys, numKeys);

  SArray *memDel = NULL;
  (void)tsdbCacheLoadMemDeletes(pTsdb, uid, pr, &memDel);
  if (memDel != NULL) {
    for (int32_t i = 0; i < numKeys; ++i) {
      SLastCol *slot = (SLastCol *)taosArrayGet(pLastArray, base + i);
      if (slot == NULL || slot->cacheStatus != TSDB_LAST_CACHE_VALID || slot->rowKey.ts == TSKEY_MIN) continue;
      if (!tsdbCacheTsDeleted(memDel, slot->rowKey.ts)) continue;
      tsdbCacheFreeSLastColItem(slot);
      SLastCol noneCol = {.rowKey.ts = TSKEY_MIN,
                          .colVal = COL_VAL_NONE(keys[i].cid, pr->pSchema->columns[pr->pSlotIds[i]].type),
                          .dirty = 1,
                          .cacheStatus = TSDB_LAST_CACHE_NO_CACHE};
      *slot = noneCol;
    }
    taosArrayDestroy(memDel);
  }

  bool  needRaw = !pTsdb->lastStoreComplete;
  bool  anyMissing = false;
  bool  stackMissing[16];
  bool *missing = (numKeys <= 16) ? stackMissing : taosMemoryMalloc((size_t)numKeys * sizeof(bool));
  if (missing != NULL) {
    for (int32_t i = 0; i < numKeys; ++i) {
      SLastCol *slot = (SLastCol *)taosArrayGet(pLastArray, base + i);
      bool noCache = (slot != NULL && slot->cacheStatus == TSDB_LAST_CACHE_NO_CACHE);
      bool empty = (slot == NULL) ||
                   (slot->rowKey.ts == TSKEY_MIN && !COL_VAL_IS_VALUE(&slot->colVal) &&
                    !COL_VAL_IS_NULL(&slot->colVal));
      missing[i] = noCache || (needRaw && empty);
      anyMissing = anyMissing || missing[i];
    }
    if (anyMissing) {
      (void)tsdbCacheLoadMissingFromRaw(pTsdb, uid, pLastArray, base, pr, keys, numKeys, missing);
    }
    if (missing != stackMissing) taosMemoryFree(missing);
  }

_exit:
  if (heap) taosMemoryFree(keys);
  TAOS_RETURN(code);
}

typedef enum SMEMNEXTROWSTATES {
  SMEMNEXTROW_ENTER,
  SMEMNEXTROW_NEXT,
} SMEMNEXTROWSTATES;

typedef struct SMemNextRowIter {
  SMEMNEXTROWSTATES state;
  STbData          *pMem;  // [input]
  STbDataIter       iter;  // mem buffer skip list iterator
  int64_t           lastTs;
} SMemNextRowIter;

static int32_t getNextRowFromMem(void *iter, TSDBROW **ppRow, bool *pIgnoreEarlierTs, bool isLast, int16_t *aCols,
                                 int nCols) {
  SMemNextRowIter *state = (SMemNextRowIter *)iter;
  int32_t          code = 0;
  *pIgnoreEarlierTs = false;
  switch (state->state) {
    case SMEMNEXTROW_ENTER: {
      if (state->pMem != NULL) {
        /*
        if (state->pMem->maxKey <= state->lastTs) {
          *ppRow = NULL;
          *pIgnoreEarlierTs = true;

          TAOS_RETURN(code);
        }
        */
        tsdbTbDataIterOpen(state->pMem, NULL, 1, &state->iter);

        TSDBROW *pMemRow = tsdbTbDataIterGet(&state->iter);
        if (pMemRow) {
          *ppRow = pMemRow;
          state->state = SMEMNEXTROW_NEXT;

          TAOS_RETURN(code);
        }
      }

      *ppRow = NULL;

      TAOS_RETURN(code);
    }
    case SMEMNEXTROW_NEXT:
      if (tsdbTbDataIterNext(&state->iter)) {
        *ppRow = tsdbTbDataIterGet(&state->iter);

        TAOS_RETURN(code);
      } else {
        *ppRow = NULL;

        TAOS_RETURN(code);
      }
    default:
      break;
  }

_err:
  *ppRow = NULL;

  TAOS_RETURN(code);
}

typedef int32_t (*_next_row_fn_t)(void *iter, TSDBROW **ppRow, bool *pIgnoreEarlierTs, bool isLast, int16_t *aCols,
                                  int nCols);
typedef int32_t (*_next_row_clear_fn_t)(void *iter);

typedef struct {
  TSDBROW             *pRow;
  bool                 stop;
  bool                 next;
  bool                 ignoreEarlierTs;
  void                *iter;
  _next_row_fn_t       nextRowFn;
  _next_row_clear_fn_t nextRowClearFn;
} TsdbNextRowState;

typedef struct {
  SArray           *pMemDelData;
  SArray           *pSkyline;
  int64_t           iSkyline;
  SBlockIdx         idx;
  SMemNextRowIter   memState;
  SMemNextRowIter   imemState;
  TSDBROW           memRow, imemRow;
  TsdbNextRowState  input[2];
  SCacheRowsReader *pr;
  STsdb            *pTsdb;
} MemNextRowIter;

static int32_t memRowIterOpen(MemNextRowIter *pIter, tb_uid_t uid, STsdb *pTsdb, STSchema *pTSchema, tb_uid_t suid,
                              STsdbReadSnap *pReadSnap, SCacheRowsReader *pr) {
  int32_t code = 0, lino = 0;

  STbData *pMem = NULL;
  if (pReadSnap->pMem) {
    pMem = tsdbGetTbDataFromMemTable(pReadSnap->pMem, suid, uid);
  }

  STbData *pIMem = NULL;
  if (pReadSnap->pIMem) {
    pIMem = tsdbGetTbDataFromMemTable(pReadSnap->pIMem, suid, uid);
  }

  pIter->pTsdb = pTsdb;

  pIter->pMemDelData = NULL;

  TAOS_CHECK_GOTO(loadMemTombData(&pIter->pMemDelData, pMem, pIMem, pr->info.verRange.maxVer), &lino, _exit);

  pIter->idx = (SBlockIdx){.suid = suid, .uid = uid};

  pIter->input[0] = (TsdbNextRowState){&pIter->memRow, true, false, false, &pIter->memState, getNextRowFromMem, NULL};
  pIter->input[1] = (TsdbNextRowState){&pIter->imemRow, true, false, false, &pIter->imemState, getNextRowFromMem, NULL};

  if (pMem) {
    pIter->memState.pMem = pMem;
    pIter->memState.state = SMEMNEXTROW_ENTER;
    pIter->input[0].stop = false;
    pIter->input[0].next = true;
  }

  if (pIMem) {
    pIter->imemState.pMem = pIMem;
    pIter->imemState.state = SMEMNEXTROW_ENTER;
    pIter->input[1].stop = false;
    pIter->input[1].next = true;
  }

  pIter->pr = pr;

_exit:
  if (code) {
    tsdbError("tsdb/cache: %s failed at line %d since %s.", __func__, lino, tstrerror(code));
  }

  TAOS_RETURN(code);
}

static void memRowIterClose(MemNextRowIter *pIter) {
  for (int i = 0; i < 2; ++i) {
    if (pIter->input[i].nextRowClearFn) {
      (void)pIter->input[i].nextRowClearFn(pIter->input[i].iter);
    }
  }

  if (pIter->pSkyline) {
    taosArrayDestroy(pIter->pSkyline);
  }

  if (pIter->pMemDelData) {
    taosArrayDestroy(pIter->pMemDelData);
  }
}

static void freeTableInfoFunc(void *param) {
  void **p = (void **)param;
  taosMemoryFreeClear(*p);
}

static STableLoadInfo *getTableLoadInfo(SCacheRowsReader *pReader, uint64_t uid) {
  if (!pReader->pTableMap) {
    pReader->pTableMap = tSimpleHashInit(pReader->numOfTables, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
    if (!pReader->pTableMap) {
      return NULL;
    }

    tSimpleHashSetFreeFp(pReader->pTableMap, freeTableInfoFunc);
  }

  STableLoadInfo  *pInfo = NULL;
  STableLoadInfo **ppInfo = tSimpleHashGet(pReader->pTableMap, &uid, sizeof(uid));
  if (!ppInfo) {
    pInfo = taosMemoryCalloc(1, sizeof(STableLoadInfo));
    if (pInfo) {
      if (tSimpleHashPut(pReader->pTableMap, &uid, sizeof(uint64_t), &pInfo, POINTER_BYTES)) {
        return NULL;
      }
    }

    return pInfo;
  }

  return *ppInfo;
}

static TSDBROW *memRowIterGet(MemNextRowIter *pIter, bool isLast, int16_t *aCols, int nCols) {
  int32_t code = 0, lino = 0;

  for (;;) {
    for (int i = 0; i < 2; ++i) {
      if (pIter->input[i].next && !pIter->input[i].stop) {
        TAOS_CHECK_GOTO(pIter->input[i].nextRowFn(pIter->input[i].iter, &pIter->input[i].pRow,
                                                  &pIter->input[i].ignoreEarlierTs, isLast, aCols, nCols),
                        &lino, _exit);

        if (pIter->input[i].pRow == NULL) {
          pIter->input[i].stop = true;
          pIter->input[i].next = false;
        }
      }
    }

    if (pIter->input[0].stop && pIter->input[1].stop) {
      return NULL;
    }

    TSDBROW *max[2] = {0};
    int      iMax[2] = {-1, -1};
    int      nMax = 0;
    SRowKey  maxKey = {.ts = TSKEY_MIN};

    for (int i = 0; i < 2; ++i) {
      if (!pIter->input[i].stop && pIter->input[i].pRow != NULL) {
        STsdbRowKey tsdbRowKey = {0};
        tsdbRowGetKey(pIter->input[i].pRow, &tsdbRowKey);

        // merging & deduplicating on client side
        int c = tRowKeyCompare(&maxKey, &tsdbRowKey.key);
        if (c <= 0) {
          if (c < 0) {
            nMax = 0;
            maxKey = tsdbRowKey.key;
          }

          iMax[nMax] = i;
          max[nMax++] = pIter->input[i].pRow;
        }
        pIter->input[i].next = false;
      }
    }

    TSDBROW *merge[2] = {0};
    int      iMerge[2] = {-1, -1};
    int      nMerge = 0;
    for (int i = 0; i < nMax; ++i) {
      TSDBKEY maxKey1 = TSDBROW_KEY(max[i]);

      if (!pIter->pSkyline) {
        pIter->pSkyline = taosArrayInit(32, sizeof(TSDBKEY));
        TSDB_CHECK_NULL(pIter->pSkyline, code, lino, _exit, terrno);

        uint64_t        uid = pIter->idx.uid;
        STableLoadInfo *pInfo = getTableLoadInfo(pIter->pr, uid);
        TSDB_CHECK_NULL(pInfo, code, lino, _exit, TSDB_CODE_OUT_OF_MEMORY);

        if (pInfo->pTombData == NULL) {
          pInfo->pTombData = taosArrayInit(4, sizeof(SDelData));
          TSDB_CHECK_NULL(pInfo->pTombData, code, lino, _exit, terrno);
        }

        if (!taosArrayAddAll(pInfo->pTombData, pIter->pMemDelData)) {
          TAOS_CHECK_GOTO(terrno, &lino, _exit);
        }

        size_t delSize = TARRAY_SIZE(pInfo->pTombData);
        if (delSize > 0) {
          code = tsdbBuildDeleteSkyline(pInfo->pTombData, 0, (int32_t)(delSize - 1), pIter->pSkyline);
          TAOS_CHECK_GOTO(code, &lino, _exit);
        }
        pIter->iSkyline = taosArrayGetSize(pIter->pSkyline) - 1;
      }

      bool deleted = tsdbKeyDeleted(&maxKey1, pIter->pSkyline, &pIter->iSkyline);
      if (!deleted) {
        iMerge[nMerge] = iMax[i];
        merge[nMerge++] = max[i];
      }

      pIter->input[iMax[i]].next = deleted;
    }

    if (nMerge > 0) {
      pIter->input[iMerge[0]].next = true;

      return merge[0];
    }
  }

_exit:
  if (code) {
    tsdbError("tsdb/cache: %s failed at line %d since %s.", __func__, lino, tstrerror(code));
  }

  return NULL;
}

static int32_t cloneTSchema(STSchema *pSrc, STSchema **ppDst) {
  int32_t len = sizeof(STSchema) + sizeof(STColumn) * pSrc->numOfCols;
  *ppDst = taosMemoryMalloc(len);
  if (NULL == *ppDst) {
    TAOS_RETURN(terrno);
  }
  memcpy(*ppDst, pSrc, len);

  TAOS_RETURN(TSDB_CODE_SUCCESS);
}

static int32_t updateTSchema(int32_t sversion, SCacheRowsReader *pReader, uint64_t uid) {
  if (NULL == pReader->pCurrSchema && sversion == pReader->pSchema->version) {
    TAOS_RETURN(cloneTSchema(pReader->pSchema, &pReader->pCurrSchema));
  }

  if (NULL != pReader->pCurrSchema && sversion == pReader->pCurrSchema->version) {
    TAOS_RETURN(TSDB_CODE_SUCCESS);
  }

  taosMemoryFreeClear(pReader->pCurrSchema);
  TAOS_RETURN(
      metaGetTbTSchemaEx(pReader->pTsdb->pVnode->pMeta, pReader->info.suid, uid, sversion, &pReader->pCurrSchema));
}

static int32_t tsdbCacheGetBatchFromMem(STsdb *pTsdb, tb_uid_t uid, SArray *pLastArray, SCacheRowsReader *pr,
                                        SArray *keyArray) {
  int32_t        code = 0;
  int32_t        lino = 0;
  STSchema      *pTSchema = pr->pSchema;
  SArray        *pCidList = pr->pCidList;
  int            numKeys = TARRAY_SIZE(pCidList);
  MemNextRowIter iter = {0};
  SSHashObj     *iColHash = NULL;
  STSDBRowIter   rowIter = {0};

  // 1, get from mem, imem filtered with delete info
  TAOS_CHECK_EXIT(memRowIterOpen(&iter, uid, pTsdb, pTSchema, pr->info.suid, pr->pReadSnap, pr));

  TSDBROW *pRow = memRowIterGet(&iter, false, NULL, 0);
  if (!pRow) {
    goto _exit;
  }

  int32_t sversion = TSDBROW_SVERSION(pRow);
  if (sversion != -1) {
    TAOS_CHECK_EXIT(updateTSchema(sversion, pr, uid));

    pTSchema = pr->pCurrSchema;
  }
  int32_t nCol = pTSchema->numOfCols;

  STsdbRowKey rowKey = {0};
  tsdbRowGetKey(pRow, &rowKey);

  TAOS_CHECK_EXIT(tsdbRowIterOpen(&rowIter, pRow, pTSchema));

  int32_t iCol = 0, jCol = 0, jnCol = TARRAY_SIZE(pLastArray);
  for (SColVal *pColVal = tsdbRowIterNext(&rowIter); pColVal && iCol < nCol && jCol < jnCol;) {
    SLastCol *pTargetCol = &((SLastCol *)TARRAY_DATA(pLastArray))[jCol];
    if (pColVal->cid < pTargetCol->colVal.cid) {
      pColVal = tsdbRowIterNext(&rowIter), ++iCol;

      continue;
    }
    if (pColVal->cid > pTargetCol->colVal.cid) {
      break;
    }

    int32_t cmp_res = tRowKeyCompare(&pTargetCol->rowKey, &rowKey.key);
    if (!IS_LAST_KEY(((SLastKey *)TARRAY_DATA(keyArray))[jCol])) {
      if (cmp_res < 0 || (cmp_res == 0 && !COL_VAL_IS_NONE(pColVal))) {
        SLastCol lastCol = {.rowKey = rowKey.key, .colVal = *pColVal, .dirty = 1, .cacheStatus = TSDB_LAST_CACHE_VALID};
        TAOS_CHECK_EXIT(tsdbCacheReallocSLastCol(&lastCol, NULL));

        tsdbDebug("vgId:%d, %s qid:%s uid:%" PRId64 " from memtable, col_id:%d col_flag:%d ts:%" PRId64,
                  TD_VID(pTsdb->pVnode), __func__, pr && pr->idstr ? pr->idstr : "null", uid, lastCol.colVal.cid,
                  lastCol.colVal.flag, rowKey.key.ts);

        tsdbCacheFreeSLastColItem(pTargetCol);
        taosArraySet(pLastArray, jCol, &lastCol);
      }
    } else {
      if (COL_VAL_IS_VALUE(pColVal)) {
        if (cmp_res <= 0) {
          SLastCol lastCol = {
              .rowKey = rowKey.key, .colVal = *pColVal, .dirty = 1, .cacheStatus = TSDB_LAST_CACHE_VALID};
          TAOS_CHECK_EXIT(tsdbCacheReallocSLastCol(&lastCol, NULL));

          tsdbDebug("vgId:%d, %s qid:%s uid:%" PRId64
                    " from memtable(last) and memtable(newer), col_id:%d col_flag:%d ts:%" PRId64,
                    TD_VID(pTsdb->pVnode), __func__, pr && pr->idstr ? pr->idstr : "null", uid, lastCol.colVal.cid,
                    lastCol.colVal.flag, rowKey.key.ts);

          tsdbCacheFreeSLastColItem(pTargetCol);
          taosArraySet(pLastArray, jCol, &lastCol);
        }
      } else {
        if (!iColHash) {
          iColHash = tSimpleHashInit(16, taosGetDefaultHashFunction(TSDB_DATA_TYPE_SMALLINT));
          if (iColHash == NULL) {
            TAOS_CHECK_EXIT(terrno);
          }
        }

        if (tSimpleHashPut(iColHash, &pColVal->cid, sizeof(pColVal->cid), &jCol, sizeof(jCol))) {
          TAOS_CHECK_EXIT(terrno);
        }
      }
    }

    ++jCol;

    if (jCol < jnCol && ((SLastCol *)TARRAY_DATA(pLastArray))[jCol].colVal.cid > pColVal->cid) {
      pColVal = tsdbRowIterNext(&rowIter), ++iCol;
    }
  }
  tsdbRowClose(&rowIter);

  if (iColHash && tSimpleHashGetSize(iColHash) > 0) {
    pRow = memRowIterGet(&iter, false, NULL, 0);
    while (pRow) {
      if (tSimpleHashGetSize(iColHash) == 0) {
        break;
      }

      sversion = TSDBROW_SVERSION(pRow);
      if (sversion != -1) {
        TAOS_CHECK_EXIT(updateTSchema(sversion, pr, uid));

        pTSchema = pr->pCurrSchema;
      }
      nCol = pTSchema->numOfCols;

      STsdbRowKey tsdbRowKey = {0};
      tsdbRowGetKey(pRow, &tsdbRowKey);

      TAOS_CHECK_EXIT(tsdbRowIterOpen(&rowIter, pRow, pTSchema));

      iCol = 0;
      for (SColVal *pColVal = tsdbRowIterNext(&rowIter); pColVal && iCol < nCol;
           pColVal = tsdbRowIterNext(&rowIter), iCol++) {
        int32_t *pjCol = tSimpleHashGet(iColHash, &pColVal->cid, sizeof(pColVal->cid));
        if (pjCol && COL_VAL_IS_VALUE(pColVal)) {
          SLastCol *pTargetCol = &((SLastCol *)TARRAY_DATA(pLastArray))[*pjCol];

          int32_t cmp_res = tRowKeyCompare(&pTargetCol->rowKey, &tsdbRowKey.key);
          if (cmp_res <= 0) {
            SLastCol lastCol = {
                .rowKey = tsdbRowKey.key, .colVal = *pColVal, .dirty = 1, .cacheStatus = TSDB_LAST_CACHE_VALID};
            TAOS_CHECK_EXIT(tsdbCacheReallocSLastCol(&lastCol, NULL));

            tsdbDebug("vgId:%d, %s qid:%s uid:%" PRId64 " from memtable(hash), col_id:%d col_flag:%d ts:%" PRId64,
                      TD_VID(pTsdb->pVnode), __func__, pr && pr->idstr ? pr->idstr : "null", uid, lastCol.colVal.cid,
                      lastCol.colVal.flag, tsdbRowKey.key.ts);

            tsdbCacheFreeSLastColItem(pTargetCol);
            taosArraySet(pLastArray, *pjCol, &lastCol);
          }

          TAOS_CHECK_EXIT(tSimpleHashRemove(iColHash, &pColVal->cid, sizeof(pColVal->cid)));
        }
      }
      tsdbRowClose(&rowIter);

      pRow = memRowIterGet(&iter, false, NULL, 0);
    }
  }

_exit:
  if (code) {
    tsdbError("vgId:%d %s failed at %s:%d since %s", TD_VID(pTsdb->pVnode), __func__, __FILE__, lino, tstrerror(code));

    tsdbRowClose(&rowIter);
  }

  tSimpleHashCleanup(iColHash);

  memRowIterClose(&iter);

  TAOS_RETURN(code);
}

int32_t tsdbCacheGetBatch(STsdb *pTsdb, tb_uid_t uid, SArray *pLastArray, SCacheRowsReader *pr, int8_t ltype) {
  int32_t code = 0;
  int32_t lino = 0;

  tsdbDebug("vgId:%d, %s start, qid:%s uid:%" PRId64 " ltype:%d", TD_VID(pTsdb->pVnode), __func__,
            pr && pr->idstr ? pr->idstr : "null", uid, ltype);

  bool hasMem = false;
  if (tsUpdateCacheBatch && pr->pReadSnap != NULL && pr->memMayHaveData) {
    SMemTable *pm = pr->pReadSnap->pMem;
    SMemTable *pi = pr->pReadSnap->pIMem;
    if (pm != NULL && tsdbGetTbDataFromMemTable(pm, pr->info.suid, uid) != NULL) {
      hasMem = true;
    } else if (pi != NULL && tsdbGetTbDataFromMemTable(pi, pr->info.suid, uid) != NULL) {
      hasMem = true;
    }
  }

  SArray *keyArray = NULL;
  if (hasMem) {
    keyArray = taosArrayInit(16, sizeof(SLastKey));
    if (!keyArray) {
      TAOS_CHECK_EXIT(terrno);
    }
  }

  TAOS_CHECK_EXIT(tsdbCacheGetBatchFromLru(pTsdb, uid, pLastArray, pr, ltype, keyArray));

  if (hasMem) {
    TAOS_CHECK_EXIT(tsdbCacheGetBatchFromMem(pTsdb, uid, pLastArray, pr, keyArray));
  }

_exit:
  if (code) {
    tsdbError("vgId:%d %s failed at %s:%d since %s", TD_VID(pTsdb->pVnode), __func__, __FILE__, lino, tstrerror(code));
  }

  if (keyArray) {
    taosArrayDestroy(keyArray);
  }

  TAOS_RETURN(code);
}

int32_t tsdbCacheDel(STsdb *pTsdb, tb_uid_t suid, tb_uid_t uid, TSKEY sKey, TSKEY eKey) {
  STSchema *pTSchema = NULL;
  int       sver = -1;
  int32_t   code = metaGetTbTSchemaEx(pTsdb->pVnode->pMeta, suid, uid, sver, &pTSchema);
  if (code != TSDB_CODE_SUCCESS) {
    tsdbLastStoreMarkLost(pTsdb, code);
    TAOS_RETURN(code);
  }

  (void)taosThreadMutexLock(&pTsdb->lruMutex);
  if (tsdbLastStoreIsLogging(pTsdb)) {
    // The index alone tells whether a cached value is hit, except while values are on
    // their way into it. Then log the range and let the merge decide.
    bool pending = pTsdb->lastStoreCommitting || pTsdb->lastStoreBuilding || !tsUpdateCacheBatch;
    for (int32_t i = 0; i < pTSchema->numOfCols; ++i) {
      for (int8_t lflag = LFLAG_LAST_ROW; lflag <= LFLAG_LAST; ++lflag) {
        SLastKey lastKey = {.lflag = lflag, .uid = uid, .cid = pTSchema->columns[i].colId};
        bool     hit = pending;
        if (!hit) {
          (void)taosThreadRwlockRdlock(&pTsdb->lastStoreIdxLock);
          hit = tsdbLastStoreSlotInRange(tsdbLastStoreIdxFind((SLastStoreIdx *)pTsdb->lastStoreIndex, &lastKey,
                                                              tsdbLastStoreIdxHash(&lastKey)),
                                         sKey, eKey);
          (void)taosThreadRwlockUnlock(&pTsdb->lastStoreIdxLock);
        }
        if (hit) tsdbLastStoreMarkDeleteRange(pTsdb, &lastKey, sKey, eKey);
      }
    }
  }
  (void)taosThreadMutexUnlock(&pTsdb->lruMutex);
  taosMemoryFree(pTSchema);

  TAOS_RETURN(TSDB_CODE_SUCCESS);
}


/* ------------------------------------------------------------------ */
/* explicit last.db rebuild (raw data source)                          */
/* ------------------------------------------------------------------ */
enum {
  LAST_BUILD_IDLE = 0,
  LAST_BUILD_RUNNING = 1,
  LAST_BUILD_DONE = 2,
  LAST_BUILD_CANCELLED = 3,
  LAST_BUILD_FAILED = 4,
};

typedef struct {
  tb_uid_t uid;
  tb_uid_t suid;
} SLastBuildTable;

typedef struct {
  STsdb            *pTsdb;
  TdThreadMutex     mutex;
  TdThread          thread;
  bool              threadCreated;
  int32_t           jobId;
  int8_t            source;
  int8_t            status;
  bool              cancel;
  int64_t           startTime;
  int64_t           endTime;
  int64_t           totalTables;
  int64_t           doneTables;
  int64_t           bytesWritten;
  int32_t           errorCode;
  char              error[128];
} SLastStoreBuild;

typedef struct {
  TdFilePtr    f;
  int64_t      off;
  SLastStoreBuf frame;
  uint32_t     recs;
  int64_t      bytes;
} SLastBuildWriter;

static void tsdbLastBuildSetError(SLastStoreBuild *b, int32_t code, const char *msg) {
  (void)taosThreadMutexLock(&b->mutex);
  b->errorCode = code;
  if (msg) tstrncpy(b->error, msg, sizeof(b->error));
  (void)taosThreadMutexUnlock(&b->mutex);
}

static int32_t tsdbLastBuildWriterInit(SLastBuildWriter *w, TdFilePtr f) {
  memset(w, 0, sizeof(*w));
  w->f = f;
  int32_t code = tsdbLastStoreWriteHeader(f, &w->off, true);
  if (code != TSDB_CODE_SUCCESS) return code;
  return tsdbLastStoreFrameInit(&w->frame);
}

static int32_t tsdbLastBuildWriterFlush(SLastBuildWriter *w) {
  if (w->recs == 0) return TSDB_CODE_SUCCESS;
  memcpy(w->frame.p, &w->recs, sizeof(w->recs));
  int64_t startOff = w->off;
  int32_t code = tsdbLastStoreWriteFrame(w->f, &w->off, &w->frame);
  if (code == TSDB_CODE_SUCCESS) {
    w->bytes += w->off - startOff;
    w->recs = 0;
    w->frame.len = sizeof(uint32_t);
  }
  return code;
}

static int32_t tsdbLastBuildWriterPut(SLastBuildWriter *w, const SLastKey *key, const SLastCol *pCol) {
  uint8_t keyBuf[LAST_KEY_LEN];
  tsdbLastStorePackKey(key, keyBuf);
  uint8_t op = (pCol == NULL) ? 1 : 0;
  int32_t code = tsdbLastStoreBufU8(&w->frame, op);
  if (code == TSDB_CODE_SUCCESS) code = tsdbLastStoreBufAppend(&w->frame, keyBuf, LAST_KEY_LEN);
  if (code == TSDB_CODE_SUCCESS && op == 0) {
    size_t lenPos = w->frame.len;
    code = tsdbLastStoreBufU32(&w->frame, 0);
    if (code == TSDB_CODE_SUCCESS) {
      size_t valPos = w->frame.len;
      code = tsdbLastStoreSerializeColFast(pCol, &w->frame);
      if (code == TSDB_CODE_SUCCESS) {
        uint32_t vlen = (uint32_t)(w->frame.len - valPos);
        memcpy(w->frame.p + lenPos, &vlen, sizeof(vlen));
      }
    }
  }
  if (code != TSDB_CODE_SUCCESS) return code;
  w->recs++;
  if (w->frame.len >= LAST_STORE_DIRTY_FLUSH_BYTES || w->recs >= LAST_STORE_FRAME_RECS) {
    return tsdbLastBuildWriterFlush(w);
  }
  return TSDB_CODE_SUCCESS;
}

typedef struct {
  TSKEY  ts;
  int8_t dirty;
  struct {
    int16_t cid;
    int8_t  type;
    int8_t  flag;
    union {
      int64_t val;
      struct {
        uint32_t nData;
        uint8_t *pData;
      };
    } value;
  } colVal;
} SLastColRdbV0;

static int32_t tsdbLastBuildDecodeRocksCol(const char *value, size_t size, SLastCol *pCol) {
  if (value == NULL || size < sizeof(SLastColRdbV0)) return TSDB_CODE_INVALID_DATA_FMT;
  const SLastColRdbV0 *v0 = (const SLastColRdbV0 *)value;
  memset(pCol, 0, sizeof(*pCol));
  pCol->rowKey.ts = v0->ts;
  pCol->dirty = v0->dirty;
  pCol->colVal.cid = v0->colVal.cid;
  pCol->colVal.flag = v0->colVal.flag;
  pCol->colVal.value.type = v0->colVal.type;
  pCol->cacheStatus = TSDB_LAST_CACHE_VALID;
  int64_t offset = 0;
  if (IS_VAR_DATA_TYPE(pCol->colVal.value.type) || pCol->colVal.value.type == TSDB_DATA_TYPE_DECIMAL) {
    uint32_t nData = v0->colVal.value.nData;
    if ((uint64_t)nData > size - sizeof(SLastColRdbV0)) return TSDB_CODE_INVALID_DATA_FMT;
    pCol->colVal.value.nData = nData;
    pCol->colVal.value.pData = nData > 0 ? (uint8_t *)(v0 + 1) : NULL;
    offset = (int64_t)sizeof(SLastColRdbV0) + nData;
  } else {
    pCol->colVal.value.val = v0->colVal.value.val;
    offset = (int64_t)sizeof(SLastColRdbV0);
  }
  if ((size_t)offset == size) return TSDB_CODE_SUCCESS;
  if ((size_t)offset + 2 > size) return TSDB_CODE_INVALID_DATA_FMT;
  int8_t  version = *(const int8_t *)(value + offset);
  offset += 1;
  uint8_t numOfPKs = *(const uint8_t *)(value + offset);
  offset += 1;
  if (numOfPKs > TD_MAX_PK_COLS) return TSDB_CODE_INVALID_DATA_FMT;
  pCol->rowKey.numOfPKs = numOfPKs;
  for (int32_t i = 0; i < numOfPKs; ++i) {
    if ((size_t)offset + sizeof(SValue) > size) return TSDB_CODE_INVALID_DATA_FMT;
    pCol->rowKey.pks[i] = *(const SValue *)(value + offset);
    offset += (int64_t)sizeof(SValue);
    if (IS_VAR_DATA_TYPE(pCol->rowKey.pks[i].type)) {
      uint32_t nData = pCol->rowKey.pks[i].nData;
      pCol->rowKey.pks[i].pData = NULL;
      if (nData > 0) {
        if ((size_t)offset + nData > size) return TSDB_CODE_INVALID_DATA_FMT;
        pCol->rowKey.pks[i].pData = (uint8_t *)(value + offset);
        offset += nData;
      }
    }
  }
  if (version >= 0x2) {
    if ((size_t)offset + 1 > size) return TSDB_CODE_INVALID_DATA_FMT;
    pCol->cacheStatus = *(const uint8_t *)(value + offset);
    offset += 1;
  }
  if ((size_t)offset > size) return TSDB_CODE_INVALID_DATA_FMT;
  return TSDB_CODE_SUCCESS;
}

#ifdef USE_ROCKSDB
static const char *tsdbLastBuildRocksCmpName(void *state) {
  (void)state;
  return "myCmp";
}

static void tsdbLastBuildRocksCmpDestroy(void *state) { (void)state; }

static int tsdbLastBuildRocksCmp(void *state, const char *a, size_t alen, const char *b, size_t blen) {
  (void)state;
  (void)alen;
  (void)blen;
  const SLastKey *lhs = (const SLastKey *)a;
  const SLastKey *rhs = (const SLastKey *)b;
  if (lhs->uid < rhs->uid) return -1;
  if (lhs->uid > rhs->uid) return 1;
  if (lhs->cid < rhs->cid) return -1;
  if (lhs->cid > rhs->cid) return 1;
  int8_t la = lhs->lflag & LFLAG_LAST;
  int8_t lb = rhs->lflag & LFLAG_LAST;
  if (la < lb) return -1;
  if (la > lb) return 1;
  return 0;
}

static int32_t tsdbLastBuildRocksPath(STsdb *pTsdb, char *path, int32_t cap) {
  char dir[TD_PATH_MAX + 1] = {0};
  vnodeGetPrimaryPath(pTsdb->pVnode, false, dir, sizeof(dir));
  int32_t n = snprintf(path, cap, "%s%s%s%scache.rdb", dir, TD_DIRSEP, pTsdb->name, TD_DIRSEP);
  return (n > 0 && n < cap) ? TSDB_CODE_SUCCESS : TSDB_CODE_INVALID_PARA;
}

static int32_t tsdbLastBuildFromRocks(STsdb *pTsdb, SLastBuildWriter *w, SHashObj *validUids, SHashObj *rocksKeys,
                                      bool *pUsed, int64_t *pCount) {
  *pUsed = false;
  *pCount = 0;
  char path[TD_PATH_MAX + 1] = {0};
  int32_t code = tsdbLastBuildRocksPath(pTsdb, path, sizeof(path));
  if (code != TSDB_CODE_SUCCESS) return code;
  if (!taosDirExist(path)) {
    tsdbDebug("vgId:%d, legacy last cache RocksDB path not found: %s", TD_VID(pTsdb->pVnode), path);
    return TSDB_CODE_NOT_FOUND;
  }

  rocksdb_options_t *opts = rocksdb_options_create();
  rocksdb_options_set_create_if_missing(opts, 0);
  rocksdb_comparator_t *cmp = rocksdb_comparator_create(NULL, tsdbLastBuildRocksCmpDestroy, tsdbLastBuildRocksCmp,
                                                        tsdbLastBuildRocksCmpName);
  rocksdb_options_set_comparator(opts, cmp);
  char *err = NULL;
  rocksdb_t *db = rocksdb_open_for_read_only(opts, path, 0, &err);
  if (db == NULL) {
    tsdbWarn("vgId:%d, failed to open legacy last cache RocksDB %s: %s", TD_VID(pTsdb->pVnode), path,
             err ? err : "unknown");
    if (err) rocksdb_free(err);
    rocksdb_comparator_destroy(cmp);
    rocksdb_options_destroy(opts);
    return TSDB_CODE_NOT_FOUND;
  }
  *pUsed = true;

  rocksdb_readoptions_t *ro = rocksdb_readoptions_create();
  rocksdb_iterator_t  *it = rocksdb_create_iterator(db, ro);
  for (rocksdb_iter_seek_to_first(it); rocksdb_iter_valid(it); rocksdb_iter_next(it)) {
    size_t klen = 0;
    const char *k = rocksdb_iter_key(it, &klen);
    if (k == NULL || klen != LAST_KEY_LEN) continue;
    SLastKey key = {0};
    tsdbLastStoreUnpackKey((const uint8_t *)k, &key);
    if (key.lflag != LFLAG_LAST && key.lflag != LFLAG_LAST_ROW) continue;
    if (validUids && taosHashGet(validUids, &key.uid, sizeof(key.uid)) == NULL) continue;
    size_t vlen = 0;
    const char *v = rocksdb_iter_value(it, &vlen);
    SLastCol col = {0};
    if (tsdbLastBuildDecodeRocksCol(v, vlen, &col) != TSDB_CODE_SUCCESS) continue;
    if (col.cacheStatus == TSDB_LAST_CACHE_NO_CACHE) continue;
    code = tsdbLastBuildWriterPut(w, &key, &col);
    if (code != TSDB_CODE_SUCCESS) break;
    if (rocksKeys) {
      uint8_t keyBuf[LAST_KEY_LEN];
      tsdbLastStorePackKey(&key, keyBuf);
      TAOS_UNUSED(taosHashPut(rocksKeys, keyBuf, LAST_KEY_LEN, &key, sizeof(key)));
    }
    (*pCount)++;
  }
  rocksdb_iter_destroy(it);
  rocksdb_readoptions_destroy(ro);
  rocksdb_close(db);
  rocksdb_comparator_destroy(cmp);
  rocksdb_options_destroy(opts);
  return code;
}
#else
static int32_t tsdbLastBuildFromRocks(STsdb *pTsdb, SLastBuildWriter *w, SHashObj *validUids, SHashObj *rocksKeys,
                                      bool *pUsed, int64_t *pCount) {
  (void)pTsdb; (void)w; (void)validUids; (void)rocksKeys;
  *pUsed = false;
  *pCount = 0;
  return TSDB_CODE_NOT_SUPPORTED;
}
#endif

static int32_t tsdbLastBuildReseek(void *pHandle) {
  (void)pHandle;
  return TSDB_CODE_VND_QUERY_BUSY;
}

static int32_t tsdbLastBuildRawTable(STsdb *pTsdb, tb_uid_t uid, tb_uid_t suid, SLastBuildWriter *w,
                                     SHashObj *skipKeys) {
  int32_t   code = 0;
  STSchema *pTSchema = NULL;
  SArray   *cidList = NULL;
  int32_t  *slotIds32 = NULL;
  int16_t  *slotIds16 = NULL;
  void     *reader = NULL;
  SArray   *rowCols = NULL;
  SArray   *lastCols = NULL;

  code = metaGetTbTSchemaEx(pTsdb->pVnode->pMeta, suid, uid, -1, &pTSchema);
  if (code != TSDB_CODE_SUCCESS || pTSchema == NULL) {
    if (pTSchema) taosMemoryFree(pTSchema);
    SMetaInfo info = {0};
    if (metaGetInfo(pTsdb->pVnode->pMeta, uid, &info, NULL) != 0) return TSDB_CODE_SUCCESS;  // table dropped meanwhile
    // skipping a live table would declare the new store complete without its values
    return code != TSDB_CODE_SUCCESS ? code : TSDB_CODE_FAILED;
  }
  int32_t nCols = pTSchema->numOfCols;
  if (nCols <= 0) {
    taosMemoryFree(pTSchema);
    return TSDB_CODE_SUCCESS;
  }
  cidList = taosArrayInit((size_t)nCols, sizeof(int16_t));
  slotIds32 = taosMemoryMalloc((size_t)nCols * sizeof(int32_t));
  slotIds16 = taosMemoryMalloc((size_t)nCols * sizeof(int16_t));
  if (!cidList || !slotIds32 || !slotIds16) {
    code = terrno;
    goto _end;
  }
  for (int32_t i = 0; i < nCols; ++i) {
    int16_t cid = pTSchema->columns[i].colId;
    if (!taosArrayPush(cidList, &cid)) {
      code = terrno;
      goto _end;
    }
    slotIds32[i] = i;
    slotIds16[i] = (int16_t)i;
  }
  taosMemoryFree(pTSchema);
  pTSchema = NULL;

  STableKeyInfo keyInfo = {.uid = uid};
  code = tsdbCacherowsReaderOpen(pTsdb->pVnode, CACHESCAN_RETRIEVE_TYPE_ALL | CACHESCAN_RETRIEVE_LAST, &keyInfo, 1,
                                 nCols, cidList, slotIds32, suid, &reader, "last-rebuild", NULL, NULL, 0);
  if (code != TSDB_CODE_SUCCESS) {
    if (code == TSDB_CODE_PAR_TABLE_NOT_EXIST) code = TSDB_CODE_SUCCESS;
    goto _end;
  }
  SCacheRowsReader *pr = (SCacheRowsReader *)reader;
  (void)taosThreadMutexLock(&pr->readerMutex);
  STsdbReadSnap *snap = NULL;
  code = tsdbTakeReadSnap2((STsdbReader *)pr, tsdbLastBuildReseek, &snap, "last-rebuild");
  if (code == TSDB_CODE_SUCCESS) {
    pr->pReadSnap = snap;
    pr->lastTs = INT64_MIN;
    int16_t *cids = (int16_t *)TARRAY_DATA(cidList);
    code = mergeLastRowCid(uid, pTsdb, &rowCols, pr, cids, nCols, slotIds16);
    if (code == TSDB_CODE_SUCCESS) {
      code = mergeLastCid(uid, pTsdb, &lastCols, pr, cids, nCols, slotIds16);
    }
    if (code == TSDB_CODE_SUCCESS) {
      int32_t rowSz = rowCols ? (int32_t)TARRAY_SIZE(rowCols) : 0;
      int32_t lastSz = lastCols ? (int32_t)TARRAY_SIZE(lastCols) : 0;
      for (int32_t i = 0; i < nCols && code == TSDB_CODE_SUCCESS; ++i) {
        int16_t cid = cids[i];
        if (i < rowSz) {
          SLastCol *pCol = (SLastCol *)taosArrayGet(rowCols, i);
          if (pCol) {
            SLastKey key = {.lflag = LFLAG_LAST_ROW, .uid = uid, .cid = cid};
            uint8_t keyBuf[LAST_KEY_LEN];
            tsdbLastStorePackKey(&key, keyBuf);
            if (skipKeys == NULL || taosHashGet(skipKeys, keyBuf, LAST_KEY_LEN) == NULL) {
              code = tsdbLastBuildWriterPut(w, &key, pCol);
            }
          }
        }
        if (code == TSDB_CODE_SUCCESS && i < lastSz) {
          SLastCol *pCol = (SLastCol *)taosArrayGet(lastCols, i);
          if (pCol && COL_VAL_IS_VALUE(&pCol->colVal)) {
            SLastKey key = {.lflag = LFLAG_LAST, .uid = uid, .cid = cid};
            uint8_t keyBuf[LAST_KEY_LEN];
            tsdbLastStorePackKey(&key, keyBuf);
            if (skipKeys == NULL || taosHashGet(skipKeys, keyBuf, LAST_KEY_LEN) == NULL) {
              code = tsdbLastBuildWriterPut(w, &key, pCol);
            }
          }
        }
      }
    }
    tsdbUntakeReadSnap2((STsdbReader *)pr, snap, true);
    pr->pReadSnap = NULL;
  }
  (void)taosThreadMutexUnlock(&pr->readerMutex);

_end:
  if (rowCols) taosArrayDestroyEx(rowCols, tsdbCacheFreeSLastColItem);
  if (lastCols) taosArrayDestroyEx(lastCols, tsdbCacheFreeSLastColItem);
  if (reader) tsdbCacherowsReaderClose(reader);
  taosArrayDestroy(cidList);
  taosMemoryFree(slotIds32);
  taosMemoryFree(slotIds16);
  if (pTSchema) taosMemoryFree(pTSchema);
  return code;
}

// Append the frames committed since the rebuild started; they are merged by row key when the
// new file is loaded. Requires lastStoreCommitMutex.
static int32_t tsdbLastBuildCopyDelta(STsdb *pTsdb, SLastBuildWriter *w, int64_t startOffset) {
  const int64_t bufSize = 256 * 1024;
  if (pTsdb->lastStoreFileSize <= startOffset) return TSDB_CODE_SUCCESS;
  uint8_t *buf = taosMemoryMalloc(bufSize);
  if (buf == NULL) return terrno;
  int32_t code = TSDB_CODE_SUCCESS;
  for (int64_t pos = startOffset; pos < pTsdb->lastStoreFileSize && code == TSDB_CODE_SUCCESS;) {
    int64_t n = TMIN(pTsdb->lastStoreFileSize - pos, bufSize);
    code = tsdbLastStoreReadAt((TdFilePtr)pTsdb->lastStoreFile, pos, buf, n);
    if (code == TSDB_CODE_SUCCESS) code = tsdbLastStoreWriteAt(w->f, w->off, buf, n);
    w->off += n;
    pos += n;
  }
  taosMemoryFree(buf);
  return code;
}

static bool tsdbLastBuildIsCancelled(SLastStoreBuild *b) {
  (void)taosThreadMutexLock(&b->mutex);
  bool cancelled = b->cancel;
  (void)taosThreadMutexUnlock(&b->mutex);
  return cancelled;
}

static void *tsdbLastBuildThreadMain(void *arg) {
  SLastStoreBuild *b = (SLastStoreBuild *)arg;
  STsdb           *pTsdb = b->pTsdb;
  SArray          *tables = NULL;
  SMTbCursor      *cur = NULL;
  SLastBuildWriter w = {0};
  SHashObj        *validUids = NULL;
  SHashObj        *rocksKeys = NULL;
  char             tmpPath[TD_PATH_MAX + 32] = {0};
  bool             tmpOpened = false;
  int32_t          code = TSDB_CODE_SUCCESS;
  int8_t           finalStatus = LAST_BUILD_FAILED;
  TdFilePtr        tf = NULL;

  // Everything logged after startOffset is merged on top of the raw values. The commit mutex
  // keeps a running compaction from replacing the file the offset refers to.
  (void)taosThreadMutexLock(&pTsdb->lastStoreCommitMutex);
  (void)taosThreadMutexLock(&pTsdb->lruMutex);
  pTsdb->lastStoreBuilding = true;
  int64_t startOffset = pTsdb->lastStoreFileSize;
  int64_t resetGen = pTsdb->lastStoreResetGen;
  (void)taosThreadMutexUnlock(&pTsdb->lruMutex);
  (void)taosThreadMutexUnlock(&pTsdb->lastStoreCommitMutex);

  tables = taosArrayInit(1024, sizeof(SLastBuildTable));
  if (!tables) {
    code = terrno;
    goto _exit;
  }

  cur = metaOpenTbCursor(pTsdb->pVnode);
  if (!cur) {
    code = terrno;
    goto _exit;
  }
  cur->typeMask = (1 << TSDB_CHILD_TABLE) | (1 << TSDB_NORMAL_TABLE);
  int ret;
  while ((ret = metaTbCursorNext(cur, TSDB_TABLE_MAX)) == 0) {
    bool cancelled = false;
    (void)taosThreadMutexLock(&b->mutex);
    cancelled = b->cancel;
    (void)taosThreadMutexUnlock(&b->mutex);
    if (cancelled) {
      code = TSDB_CODE_SUCCESS;
      finalStatus = LAST_BUILD_CANCELLED;
      goto _exit;
    }
    if (cur->mr.me.type != TSDB_CHILD_TABLE && cur->mr.me.type != TSDB_NORMAL_TABLE) continue;
    SLastBuildTable t = {0};
    t.uid = *(tb_uid_t *)cur->pKey;
    t.suid = (cur->mr.me.type == TSDB_CHILD_TABLE) ? cur->mr.me.ctbEntry.suid : 0;
    if (!taosArrayPush(tables, &t)) {
      code = terrno;
      goto _exit;
    }
  }
  if (ret != 0) {
    ret = 0;
  }
  metaCloseTbCursor(cur);
  cur = NULL;

  int64_t nTables = (int64_t)taosArrayGetSize(tables);
  (void)taosThreadMutexLock(&b->mutex);
  b->totalTables = nTables;
  (void)taosThreadMutexUnlock(&b->mutex);

  // AUTO never reads the legacy cache: it is not updated any more after an upgrade, and a stale
  // value would hide the newer raw data.
  if (b->source == LAST_CACHE_BUILD_SOURCE_ROCKSDB) {
    validUids = taosHashInit((size_t)TMAX(nTables, 16), taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false,
                             HASH_NO_LOCK);
    if (!validUids) {
      code = terrno;
      goto _exit;
    }
    for (int64_t i = 0; i < nTables; ++i) {
      SLastBuildTable *t = (SLastBuildTable *)taosArrayGet(tables, i);
      uint8_t dummy = 0;
      TAOS_UNUSED(taosHashPut(validUids, &t->uid, sizeof(t->uid), &dummy, sizeof(dummy)));
    }
  }

  snprintf(tmpPath, sizeof(tmpPath), "%s.rebuild.%d", pTsdb->lastStorePath, b->jobId);
  (void)taosRemoveFile(tmpPath);
  tf = taosOpenFile(tmpPath, TD_FILE_CREATE | TD_FILE_READ | TD_FILE_WRITE | TD_FILE_TRUNC);
  if (tf == NULL) {
    code = terrno;
    goto _exit;
  }
  tmpOpened = true;
  code = tsdbLastBuildWriterInit(&w, tf);
  if (code != TSDB_CODE_SUCCESS) goto _exit;

  bool rocksUsed = false;
  int64_t rocksCount = 0;
  if (b->source == LAST_CACHE_BUILD_SOURCE_ROCKSDB) {
    int32_t rcode = TSDB_CODE_SUCCESS;
    rocksKeys = taosHashInit(1024, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_NO_LOCK);
    if (!rocksKeys) {
      code = terrno;
      goto _exit;
    }
    rcode = tsdbLastBuildFromRocks(pTsdb, &w, validUids, rocksKeys, &rocksUsed, &rocksCount);
    if (!rocksUsed) {
      code = rcode != TSDB_CODE_SUCCESS ? rcode : TSDB_CODE_NOT_FOUND;
      goto _exit;
    }
    tsdbInfo("vgId:%d, last cache rebuild read %" PRId64 " records from legacy RocksDB", TD_VID(pTsdb->pVnode),
             rocksCount);
  }

  for (int64_t i = 0; i < nTables; ++i) {
    bool cancelled = false;
    (void)taosThreadMutexLock(&b->mutex);
    cancelled = b->cancel;
    (void)taosThreadMutexUnlock(&b->mutex);
    if (cancelled) {
      code = TSDB_CODE_SUCCESS;
      finalStatus = LAST_BUILD_CANCELLED;
      goto _exit;
    }
    SLastBuildTable *t = (SLastBuildTable *)taosArrayGet(tables, i);
    code = tsdbLastBuildRawTable(pTsdb, t->uid, t->suid, &w, rocksKeys);
    if (code != TSDB_CODE_SUCCESS) goto _exit;
    (void)taosThreadMutexLock(&b->mutex);
    b->doneTables = i + 1;
    b->bytesWritten = w.bytes;
    (void)taosThreadMutexUnlock(&b->mutex);
  }
  if (tsdbLastBuildIsCancelled(b)) {
    code = TSDB_CODE_SUCCESS;
    finalStatus = LAST_BUILD_CANCELLED;
    goto _exit;
  }
  code = tsdbLastBuildWriterFlush(&w);
  if (code != TSDB_CODE_SUCCESS) goto _exit;

  (void)taosThreadMutexLock(&pTsdb->lastStoreCommitMutex);
  // A cancel that arrived before the publish point must discard the result.
  if (tsdbLastBuildIsCancelled(b)) {
    (void)taosThreadMutexUnlock(&pTsdb->lastStoreCommitMutex);
    code = TSDB_CODE_SUCCESS;
    finalStatus = LAST_BUILD_CANCELLED;
    goto _exit;
  }
  if (pTsdb->lastStoreResetGen != resetGen) {
    // e.g. a snapshot replaced the data files this rebuild has read
    tsdbWarn("vgId:%d, last store was reset during the rebuild, discard the result", TD_VID(pTsdb->pVnode));
    code = TSDB_CODE_FAILED;
  }
  if (code == TSDB_CODE_SUCCESS) code = tsdbLastBuildCopyDelta(pTsdb, &w, startOffset);
  if (code == TSDB_CODE_SUCCESS && taosFsyncFile(tf) != 0) code = terrno;
  (void)taosCloseFile(&tf);
  tf = NULL;
  if (code == TSDB_CODE_SUCCESS && tsdbLastBuildIsCancelled(b)) {
    code = TSDB_CODE_SUCCESS;
    finalStatus = LAST_BUILD_CANCELLED;
  }
  if (code == TSDB_CODE_SUCCESS && finalStatus != LAST_BUILD_CANCELLED) {
    code = tsdbLastStoreInstall(pTsdb, tmpPath, w.off);
    if (code == TSDB_CODE_SUCCESS) {
      tmpOpened = false;
      finalStatus = LAST_BUILD_DONE;
    }
  }
  (void)taosThreadMutexUnlock(&pTsdb->lastStoreCommitMutex);

_exit:
  (void)taosThreadMutexLock(&pTsdb->lruMutex);
  pTsdb->lastStoreBuilding = false;
  (void)taosThreadMutexUnlock(&pTsdb->lruMutex);
  if (w.frame.p) taosMemoryFree(w.frame.p);
  if (validUids) taosHashCleanup(validUids);
  if (rocksKeys) taosHashCleanup(rocksKeys);
  if (cur) metaCloseTbCursor(cur);
  if (tables) taosArrayDestroy(tables);
  if (tf) (void)taosCloseFile(&tf);
  if (tmpOpened && tmpPath[0]) (void)taosRemoveFile(tmpPath);
  if (code != TSDB_CODE_SUCCESS) {
    tsdbError("vgId:%d, last cache rebuild job %d failed since %s", TD_VID(pTsdb->pVnode), b->jobId, tstrerror(code));
  } else {
    tsdbInfo("vgId:%d, last cache rebuild job %d finished, status:%d tables:%" PRId64 " bytes:%" PRId64,
             TD_VID(pTsdb->pVnode), b->jobId, finalStatus, b->doneTables, b->bytesWritten);
  }
  (void)taosThreadMutexLock(&b->mutex);
  b->status = finalStatus;
  b->endTime = taosGetTimestampMs();
  b->errorCode = code;
  if (code != TSDB_CODE_SUCCESS) tstrncpy(b->error, tstrerror(code), sizeof(b->error));
  (void)taosThreadMutexUnlock(&b->mutex);
  return NULL;
}

static void tsdbLastBuildStop(STsdb *pTsdb) {
  SLastStoreBuild *b = (SLastStoreBuild *)pTsdb->lastStoreBuild;
  if (!b) return;
  (void)taosThreadMutexLock(&b->mutex);
  b->cancel = true;
  bool created = b->threadCreated;
  b->threadCreated = false;
  (void)taosThreadMutexUnlock(&b->mutex);
  if (created) (void)taosThreadJoin(b->thread, NULL);
  (void)taosThreadMutexDestroy(&b->mutex);
  taosMemoryFree(b);
  pTsdb->lastStoreBuild = NULL;
  pTsdb->lastStoreBuilding = false;
}

int32_t tsdbLastCacheRebuildStart(STsdb *pTsdb, int32_t jobId, int8_t source) {
  if (pTsdb == NULL || !pTsdb->lastStoreReady) return TSDB_CODE_ACTION_IN_PROGRESS;
  if (source < 0 || source > 2) return TSDB_CODE_INVALID_PARA;
  SLastStoreBuild *b = (SLastStoreBuild *)pTsdb->lastStoreBuild;
  if (b == NULL) return TSDB_CODE_ACTION_IN_PROGRESS;

  (void)taosThreadMutexLock(&b->mutex);
  if (b->status == LAST_BUILD_RUNNING) {
    (void)taosThreadMutexUnlock(&b->mutex);
    return TSDB_CODE_ACTION_IN_PROGRESS;
  }
  bool created = b->threadCreated;
  b->threadCreated = false;
  (void)taosThreadMutexUnlock(&b->mutex);
  if (created) (void)taosThreadJoin(b->thread, NULL);

  (void)taosThreadMutexLock(&b->mutex);
  b->jobId = jobId;
  b->source = source;
  b->status = LAST_BUILD_RUNNING;
  b->cancel = false;
  b->startTime = taosGetTimestampMs();
  b->endTime = 0;
  b->totalTables = 0;
  b->doneTables = 0;
  b->bytesWritten = 0;
  b->errorCode = 0;
  b->error[0] = 0;
  (void)taosThreadMutexUnlock(&b->mutex);

  TdThreadAttr thAttr;
  (void)taosThreadAttrInit(&thAttr);
  (void)taosThreadAttrSetDetachState(&thAttr, PTHREAD_CREATE_JOINABLE);
  int32_t code = taosThreadCreate(&b->thread, &thAttr, tsdbLastBuildThreadMain, b);
  (void)taosThreadAttrDestroy(&thAttr);
  if (code != 0) {
    (void)taosThreadMutexLock(&b->mutex);
    b->status = LAST_BUILD_FAILED;
    b->errorCode = code;
    tstrncpy(b->error, tstrerror(code), sizeof(b->error));
    (void)taosThreadMutexUnlock(&b->mutex);
    return code;
  }
  (void)taosThreadMutexLock(&b->mutex);
  b->threadCreated = true;
  (void)taosThreadMutexUnlock(&b->mutex);
  return TSDB_CODE_SUCCESS;
}

int32_t tsdbLastCacheRebuildCancel(STsdb *pTsdb, int32_t jobId) {
  SLastStoreBuild *b = pTsdb ? (SLastStoreBuild *)pTsdb->lastStoreBuild : NULL;
  if (!b) return TSDB_CODE_NOT_FOUND;
  (void)taosThreadMutexLock(&b->mutex);
  if (b->status != LAST_BUILD_RUNNING || (jobId != 0 && b->jobId != jobId)) {
    (void)taosThreadMutexUnlock(&b->mutex);
    return TSDB_CODE_NOT_FOUND;
  }
  b->cancel = true;
  (void)taosThreadMutexUnlock(&b->mutex);
  return TSDB_CODE_SUCCESS;
}

int32_t tsdbLastCacheRebuildGetProgress(STsdb *pTsdb, int32_t jobId, SLastCacheRebuildProgress *pProgress) {
  if (!pProgress) return TSDB_CODE_INVALID_PARA;
  memset(pProgress, 0, sizeof(*pProgress));
  SLastStoreBuild *b = pTsdb ? (SLastStoreBuild *)pTsdb->lastStoreBuild : NULL;
  if (!b) return TSDB_CODE_SUCCESS;
  (void)taosThreadMutexLock(&b->mutex);
  if (jobId != 0 && b->jobId != jobId) {
    (void)taosThreadMutexUnlock(&b->mutex);
    return TSDB_CODE_NOT_FOUND;
  }
  pProgress->jobId = b->jobId;
  pProgress->source = b->source;
  pProgress->status = b->status;
  pProgress->totalTables = b->totalTables;
  pProgress->doneTables = b->doneTables;
  pProgress->bytesWritten = b->bytesWritten;
  pProgress->startTime = b->startTime;
  pProgress->errorCode = b->errorCode;
  tstrncpy(pProgress->error, b->error, sizeof(pProgress->error));
  if (b->status == LAST_BUILD_DONE) {
    pProgress->progress = 100;
  } else if (b->totalTables > 0) {
    pProgress->progress = (int32_t)(b->doneTables * 100 / b->totalTables);
  }
  int64_t end = (b->status == LAST_BUILD_RUNNING) ? taosGetTimestampMs() : b->endTime;
  int64_t elapsed = end - b->startTime;
  if (pProgress->progress > 0 && elapsed > 0) {
    pProgress->remainTime = elapsed * (100 - pProgress->progress) / pProgress->progress;
  }
  (void)taosThreadMutexUnlock(&b->mutex);
  return TSDB_CODE_SUCCESS;
}

static void tsdbLastStoreCleanupTemp(const char *lastPath) {
  if (!lastPath || lastPath[0] == 0) return;
  char dir[TD_PATH_MAX + 1] = {0};
  tstrncpy(dir, lastPath, sizeof(dir) - 1);
  char *pSlash = strrchr(dir, '/');
  char *pSlashWin = strrchr(dir, '\\');
  if (pSlashWin && (!pSlash || pSlashWin > pSlash)) pSlash = pSlashWin;
  if (!pSlash) return;
  *pSlash = 0;
  const char *base = pSlash + 1;
  char prefix[128] = {0};
  snprintf(prefix, sizeof(prefix), "%s.rebuild.", base);
  size_t prefixLen = strlen(prefix);
  TdDirPtr pDir = taosOpenDir(dir);
  if (!pDir) return;
  TdDirEntryPtr pEntry = NULL;
  while ((pEntry = taosReadDir(pDir)) != NULL) {
    char *name = taosGetDirEntryName(pEntry);
    if (!name || strncmp(name, prefix, prefixLen) != 0) continue;
    char path[TD_PATH_MAX + 1] = {0};
    snprintf(path, sizeof(path), "%s/%s", dir, name);
    (void)taosRemoveFile(path);
  }
  (void)taosCloseDir(&pDir);
}

int32_t tsdbOpenCache(STsdb *pTsdb) {
  int32_t code = 0, lino = 0;

#ifdef USE_SHARED_STORAGE
  if (tsSsEnabled) {
    TAOS_CHECK_GOTO(tsdbOpenBCache(pTsdb), &lino, _err);
    TAOS_CHECK_GOTO(tsdbOpenPgCache(pTsdb), &lino, _err);
  }
#endif

  TAOS_CHECK_GOTO(tsdbOpenLastCacheCtx(pTsdb), &lino, _err);
  (void)taosThreadMutexInit(&pTsdb->lruMutex, NULL);
  (void)taosThreadRwlockInit(&pTsdb->schemaCacheLock, NULL);
  (void)taosThreadRwlockInit(&pTsdb->lastStoreMapLock, NULL);
  (void)taosThreadRwlockInit(&pTsdb->lastStoreIdxLock, NULL);
  (void)taosThreadMutexInit(&pTsdb->lastStoreCommitMutex, NULL);

  code = tsdbLastStoreOpen(pTsdb);
  if (code) {
    tsdbError("vgId:%d, open last store failed since %s", TD_VID(pTsdb->pVnode), tstrerror(code));
    // Run without it, but remove the file: it misses all updates from now on and
    // would be trusted again after the next restart.
    if (pTsdb->lastStorePath[0] == 0 || !taosCheckExistFile(pTsdb->lastStorePath) ||
        taosRemoveFile(pTsdb->lastStorePath) == 0) {
      code = 0;
    }
    TAOS_CHECK_GOTO(code, &lino, _err);
  }
  {
    SLastStoreBuild *b = taosMemoryCalloc(1, sizeof(SLastStoreBuild));
    if (b) {
      b->pTsdb = pTsdb;
      (void)taosThreadMutexInit(&b->mutex, NULL);
      b->status = LAST_BUILD_IDLE;
      pTsdb->lastStoreBuild = b;
    }
  }

  TAOS_RETURN(0);

_err:
  if (code) {
    tsdbError("tsdb/cache: vgId:%d, open failed at line %d since %s.", TD_VID(pTsdb->pVnode), lino, tstrerror(code));
    tsdbCloseLastCacheCtx(pTsdb);
  }
  TAOS_RETURN(code);
}

void tsdbCloseCache(STsdb *pTsdb) {
  tsdbLastBuildStop(pTsdb);
  tsdbLastStoreClose(pTsdb);
  tsdbLastStoreMapRelease(pTsdb);
  (void)taosThreadRwlockDestroy(&pTsdb->lastStoreMapLock);
  (void)taosThreadRwlockDestroy(&pTsdb->lastStoreIdxLock);
  (void)taosThreadMutexDestroy(&pTsdb->lastStoreCommitMutex);
  for (int i = 0; i < 32; ++i) {
    taosMemoryFreeClear(pTsdb->schemaCache[i].pSchema);
  }
  (void)taosThreadRwlockDestroy(&pTsdb->schemaCacheLock);
  (void)taosThreadMutexDestroy(&pTsdb->lruMutex);

#ifdef USE_SHARED_STORAGE
  if (tsSsEnabled) {
    tsdbCloseBCache(pTsdb);
    tsdbClosePgCache(pTsdb);
  }
#endif

  tsdbCloseLastCacheCtx(pTsdb);
}

int32_t tsdbRebuildLastCache(STsdb *pTsdb, int32_t numShardBits) {
  (void)pTsdb;
  (void)numShardBits;
  TAOS_RETURN(TSDB_CODE_SUCCESS);
}

void tsdbCacheInvalidateAll(STsdb *pTsdb) { (void)pTsdb; }

static void getTableCacheKey(tb_uid_t uid, int cacheType, char *key, int *len) {
  if (cacheType == 0) {  // last_row
    *(uint64_t *)key = (uint64_t)uid;
  } else {  // last
    *(uint64_t *)key = ((uint64_t)uid) | 0x8000000000000000;
  }

  *len = sizeof(uint64_t);
}

static tb_uid_t getTableSuidByUid(tb_uid_t uid, STsdb *pTsdb) {
  tb_uid_t suid = 0;

  SMetaReader mr = {0};
  metaReaderDoInit(&mr, pTsdb->pVnode->pMeta, META_READER_LOCK, 0);
  if (metaReaderGetTableEntryByUidCache(&mr, uid) < 0) {
    metaReaderClear(&mr);  // table not esist
    return 0;
  }

  if (mr.me.type == TSDB_CHILD_TABLE) {
    suid = mr.me.ctbEntry.suid;
  } else if (mr.me.type == TSDB_NORMAL_TABLE) {
    suid = 0;
  } else {
    suid = 0;
  }

  metaReaderClear(&mr);

  return suid;
}

static int32_t getTableDelDataFromDelIdx(SDelFReader *pDelReader, SDelIdx *pDelIdx, SArray *aDelData) {
  int32_t code = 0;

  if (pDelIdx) {
    code = tsdbReadDelDatav1(pDelReader, pDelIdx, aDelData, INT64_MAX);
  }

  TAOS_RETURN(code);
}

static int32_t getTableDelDataFromTbData(STbData *pTbData, SArray *aDelData) {
  int32_t   code = 0;
  SDelData *pDelData = pTbData ? pTbData->pHead : NULL;

  for (; pDelData; pDelData = pDelData->pNext) {
    if (!taosArrayPush(aDelData, pDelData)) {
      TAOS_RETURN(terrno);
    }
  }

  TAOS_RETURN(code);
}

static uint64_t *getUidList(SCacheRowsReader *pReader) {
  if (!pReader->uidList) {
    int32_t numOfTables = pReader->numOfTables;

    pReader->uidList = taosMemoryMalloc(numOfTables * sizeof(uint64_t));
    if (!pReader->uidList) {
      return NULL;
    }

    for (int32_t i = 0; i < numOfTables; ++i) {
      uint64_t uid = pReader->pTableList[i].uid;
      pReader->uidList[i] = uid;
    }

    taosSort(pReader->uidList, numOfTables, sizeof(uint64_t), uidComparFunc);
  }

  return pReader->uidList;
}

static int32_t loadTombFromBlk(const TTombBlkArray *pTombBlkArray, SCacheRowsReader *pReader, void *pFileReader,
                               bool isFile) {
  int32_t   code = 0;
  int32_t   numOfTables = pReader->numOfTables;
  int64_t   suid = pReader->info.suid;
  uint64_t *uidList = getUidList(pReader);

  if (!uidList) {
    TAOS_RETURN(terrno);
  }

  for (int i = 0, j = 0; i < pTombBlkArray->size && j < numOfTables; ++i) {
    STombBlk *pTombBlk = &pTombBlkArray->data[i];
    if (pTombBlk->maxTbid.suid < suid || (pTombBlk->maxTbid.suid == suid && pTombBlk->maxTbid.uid < uidList[0])) {
      continue;
    }

    if (pTombBlk->minTbid.suid > suid ||
        (pTombBlk->minTbid.suid == suid && pTombBlk->minTbid.uid > uidList[numOfTables - 1])) {
      break;
    }

    STombBlock block = {0};
    code = isFile ? tsdbDataFileReadTombBlock(pFileReader, &pTombBlkArray->data[i], &block)
                  : tsdbSttFileReadTombBlock(pFileReader, &pTombBlkArray->data[i], &block);
    if (code != TSDB_CODE_SUCCESS) {
      TAOS_RETURN(code);
    }

    uint64_t        uid = uidList[j];
    STableLoadInfo *pInfo = getTableLoadInfo(pReader, uid);
    if (!pInfo) {
      tTombBlockDestroy(&block);
      TAOS_RETURN(TSDB_CODE_OUT_OF_MEMORY);
    }

    if (pInfo->pTombData == NULL) {
      pInfo->pTombData = taosArrayInit(4, sizeof(SDelData));
    }

    STombRecord record = {0};
    bool        finished = false;
    for (int32_t k = 0; k < TOMB_BLOCK_SIZE(&block); ++k) {
      code = tTombBlockGet(&block, k, &record);
      if (code != TSDB_CODE_SUCCESS) {
        finished = true;
        break;
      }

      if (record.suid < suid) {
        continue;
      }
      if (record.suid > suid) {
        finished = true;
        break;
      }

      bool newTable = false;
      if (uid < record.uid) {
        while (j < numOfTables && uidList[j] < record.uid) {
          ++j;
          newTable = true;
        }

        if (j >= numOfTables) {
          finished = true;
          break;
        }

        uid = uidList[j];
      }

      if (record.uid < uid) {
        continue;
      }

      if (newTable) {
        pInfo = getTableLoadInfo(pReader, uid);
        if (!pInfo) {
          code = TSDB_CODE_OUT_OF_MEMORY;
          finished = true;
          break;
        }
        if (pInfo->pTombData == NULL) {
          pInfo->pTombData = taosArrayInit(4, sizeof(SDelData));
          if (!pInfo->pTombData) {
            code = terrno;
            finished = true;
            break;
          }
        }
      }

      if (record.version <= pReader->info.verRange.maxVer) {
        /*tsdbError("tomb xx load/cache: vgId:%d fid:%d record %" PRId64 "~%" PRId64 "~%" PRId64 " tomb records",
          TD_VID(pReader->pTsdb->pVnode), pReader->pCurFileSet->fid, record.skey, record.ekey, uid);*/

        SDelData delData = {.version = record.version, .sKey = record.skey, .eKey = record.ekey};
        if (!taosArrayPush(pInfo->pTombData, &delData)) {
          TAOS_RETURN(terrno);
        }
      }
    }

    tTombBlockDestroy(&block);

    if (finished) {
      TAOS_RETURN(code);
    }
  }

  TAOS_RETURN(TSDB_CODE_SUCCESS);
}

static int32_t loadDataTomb(SCacheRowsReader *pReader, SDataFileReader *pFileReader) {
  const TTombBlkArray *pBlkArray = NULL;

  TAOS_CHECK_RETURN(tsdbDataFileReadTombBlk(pFileReader, &pBlkArray));

  TAOS_RETURN(loadTombFromBlk(pBlkArray, pReader, pFileReader, true));
}

static int32_t loadSttTomb(STsdbReader *pTsdbReader, SSttFileReader *pSttFileReader, SSttBlockLoadInfo *pLoadInfo) {
  SCacheRowsReader    *pReader = (SCacheRowsReader *)pTsdbReader;
  const TTombBlkArray *pBlkArray = NULL;

  TAOS_CHECK_RETURN(tsdbSttFileReadTombBlk(pSttFileReader, &pBlkArray));

  TAOS_RETURN(loadTombFromBlk(pBlkArray, pReader, pSttFileReader, false));
}

typedef struct {
  SMergeTree  mergeTree;
  SMergeTree *pMergeTree;
} SFSLastIter;

static int32_t lastIterOpen(SFSLastIter *iter, STFileSet *pFileSet, STsdb *pTsdb, STSchema *pTSchema, tb_uid_t suid,
                            tb_uid_t uid, SCacheRowsReader *pr, int64_t lastTs, int16_t *aCols, int nCols) {
  int32_t code = 0;
  if (pr->pLDataIterArray == NULL) {
    pr->pLDataIterArray = taosArrayInit(4, POINTER_BYTES);
    if (pr->pLDataIterArray == NULL) return terrno;
    pr->pSttIterFileSet = pFileSet;
    pr->sttIterSuid = suid;
  } else if (pr->pSttIterFileSet != pFileSet || pr->sttIterSuid != suid) {
    destroySttBlockReader(pr->pLDataIterArray, NULL);
    pr->pLDataIterArray = taosArrayInit(4, POINTER_BYTES);
    if (pr->pLDataIterArray == NULL) return terrno;
    pr->pSttIterFileSet = pFileSet;
    pr->sttIterSuid = suid;
  }

  SMergeTreeConf conf = {
      .uid = uid,
      .suid = suid,
      .pTsdb = pTsdb,
      .timewindow = (STimeWindow){.skey = lastTs, .ekey = TSKEY_MAX},
      .verRange = (SVersionRange){.minVer = 0, .maxVer = INT64_MAX},
      .strictTimeRange = false,
      .cacheStatis = false,
      .pSchema = pTSchema,
      .pCurrentFileset = pFileSet,
      .backward = 1,
      .pSttFileBlockIterArray = pr->pLDataIterArray,
      .pCols = aCols,
      .numOfCols = nCols,
      .loadTombFn = loadSttTomb,
      .pReader = pr,
      .idstr = pr->idstr,
      .pCurRowKey = &pr->rowKey,
  };

  TAOS_CHECK_RETURN(tMergeTreeOpen2(&iter->mergeTree, &conf, NULL));

  iter->pMergeTree = &iter->mergeTree;

  TAOS_RETURN(code);
}

static int32_t lastIterClose(SFSLastIter **iter) {
  int32_t code = 0;

  if ((*iter)->pMergeTree) {
    tMergeTreeClose((*iter)->pMergeTree);
    (*iter)->pMergeTree = NULL;
  }

  *iter = NULL;

  TAOS_RETURN(code);
}

static int32_t lastIterNext(SFSLastIter *iter, TSDBROW **ppRow) {
  bool hasVal = false;
  *ppRow = NULL;

  int32_t code = tMergeTreeNext(iter->pMergeTree, &hasVal);
  if (code != 0) {
    return code;
  }

  if (!hasVal) {
    *ppRow = NULL;
    TAOS_RETURN(code);
  }

  *ppRow = tMergeTreeGetRow(iter->pMergeTree);
  TAOS_RETURN(code);
}

typedef enum SFSNEXTROWSTATES {
  SFSNEXTROW_FS,
  SFSNEXTROW_FILESET,
  SFSNEXTROW_INDEXLIST,
  SFSNEXTROW_BRINBLOCK,
  SFSNEXTROW_BRINRECORD,
  SFSNEXTROW_BLOCKDATA,
  SFSNEXTROW_BLOCKROW,
  SFSNEXTROW_NEXTSTTROW
} SFSNEXTROWSTATES;

struct CacheNextRowIter;

typedef struct SFSNextRowIter {
  SFSNEXTROWSTATES         state;         // [input]
  SBlockIdx               *pBlockIdxExp;  // [input]
  STSchema                *pTSchema;      // [input]
  tb_uid_t                 suid;
  tb_uid_t                 uid;
  int32_t                  iFileSet;
  STFileSet               *pFileSet;
  TFileSetArray           *aDFileSet;
  SArray                  *pIndexList;
  int32_t                  iBrinIndex;
  SBrinBlock               brinBlock;
  SBrinBlock              *pBrinBlock;
  int32_t                  iBrinRecord;
  SBrinRecord              brinRecord;
  SBlockData               blockData;
  SBlockData              *pBlockData;
  int32_t                  nRow;
  int32_t                  iRow;
  TSDBROW                  row;
  int64_t                  lastTs;
  SFSLastIter              lastIter;
  SFSLastIter             *pLastIter;
  int8_t                   lastEmpty;
  TSDBROW                 *pLastRow;
  SRow                    *pTSRow;
  SRowMerger               rowMerger;
  SCacheRowsReader        *pr;
  struct CacheNextRowIter *pRowIter;
} SFSNextRowIter;

static void clearLastFileSet(SFSNextRowIter *state);


static int32_t getNextRowFromFS(void *iter, TSDBROW **ppRow, bool *pIgnoreEarlierTs, bool isLast, int16_t *aCols,
                                int nCols) {
  int32_t         code = 0, lino = 0;
  SFSNextRowIter *state = (SFSNextRowIter *)iter;
  STsdb          *pTsdb = state->pr->pTsdb;

  if (SFSNEXTROW_FS == state->state) {
    state->iFileSet = TARRAY2_SIZE(state->aDFileSet);

    state->state = SFSNEXTROW_FILESET;
  }

  if (SFSNEXTROW_FILESET == state->state) {
  _next_fileset:
    clearLastFileSet(state);

    if (--state->iFileSet < 0) {
      *ppRow = NULL;

      TAOS_RETURN(code);
    } else {
      state->pFileSet = TARRAY2_GET(state->aDFileSet, state->iFileSet);
    }

    if (state->pr->pCurFileSet != state->pFileSet) {
      if (state->pr->pFileReader != NULL) {
        tsdbDataFileReaderClose(&state->pr->pFileReader);
      }
      state->pr->pCurFileSet = NULL;
      state->pr->pBlkArray = NULL;
    }

    STFileObj **pFileObj = state->pFileSet->farr;
    if (pFileObj[0] != NULL || pFileObj[3] != NULL) {
      if (state->pFileSet != state->pr->pCurFileSet) {
        SDataFileReaderConfig conf = {.tsdb = pTsdb, .szPage = pTsdb->pVnode->config.tsdbPageSize};
        const char           *filesName[4] = {0};
        if (pFileObj[0] != NULL) {
          conf.files[0].file = *pFileObj[0]->f;
          conf.files[0].exist = true;
          filesName[0] = pFileObj[0]->fname;

          conf.files[1].file = *pFileObj[1]->f;
          conf.files[1].exist = true;
          filesName[1] = pFileObj[1]->fname;

          // The sma file is optional: a head-only repair drops it when unreadable.
          // This iterator only reads block data; every block-SMA read goes through
          // tsdbDataFileReadBlockSma(), which answers "unknown" when the record
          // references a file that is not open, so an aggregate is never silently
          // taken from a missing file.
          if (pFileObj[2] != NULL) {
            conf.files[2].file = *pFileObj[2]->f;
            conf.files[2].exist = true;
            filesName[2] = pFileObj[2]->fname;
          }
        }

        if (pFileObj[3] != NULL) {
          conf.files[3].exist = true;
          conf.files[3].file = *pFileObj[3]->f;
          filesName[3] = pFileObj[3]->fname;
        }

        TAOS_CHECK_GOTO(tsdbDataFileReaderOpen(filesName, &conf, &state->pr->pFileReader), &lino, _err);

        state->pr->pCurFileSet = state->pFileSet;

        code = loadDataTomb(state->pr, state->pr->pFileReader);
        if (code != TSDB_CODE_SUCCESS) {
          tsdbError("vgId:%d, %s load tomb failed at line %d since %s", TD_VID(pTsdb->pVnode), __func__, __LINE__,
                    tstrerror(code));
          TAOS_CHECK_GOTO(code, &lino, _err);
        }

        TAOS_CHECK_GOTO(tsdbDataFileReadBrinBlk(state->pr->pFileReader, &state->pr->pBlkArray), &lino, _err);
      }

      if (!state->pIndexList) {
        state->pIndexList = taosArrayInit(1, sizeof(SBrinBlk));
        if (!state->pIndexList) {
          TAOS_CHECK_GOTO(terrno, &lino, _err);
        }
      } else {
        taosArrayClear(state->pIndexList);
      }

      const TBrinBlkArray *pBlkArray = state->pr->pBlkArray;

      for (int i = TARRAY2_SIZE(pBlkArray) - 1; i >= 0; --i) {
        SBrinBlk *pBrinBlk = &pBlkArray->data[i];
        /* (suid, uid) is one key: comparing uid alone across two suids is meaningless */
        bool geMin = (state->suid > pBrinBlk->minTbid.suid) ||
                     (state->suid == pBrinBlk->minTbid.suid && state->uid >= pBrinBlk->minTbid.uid);
        bool leMax = (state->suid < pBrinBlk->maxTbid.suid) ||
                     (state->suid == pBrinBlk->maxTbid.suid && state->uid <= pBrinBlk->maxTbid.uid);
        if (geMin && leMax) {
          if (!taosArrayPush(state->pIndexList, pBrinBlk)) {
            TAOS_CHECK_GOTO(terrno, &lino, _err);
          }
        } else if (state->suid > pBrinBlk->maxTbid.suid ||
                   (state->suid == pBrinBlk->maxTbid.suid && state->uid > pBrinBlk->maxTbid.uid)) {
          break;
        }
      }

      int indexSize = TARRAY_SIZE(state->pIndexList);
      if (indexSize <= 0) {
        goto _check_stt_data;
      }

      state->state = SFSNEXTROW_INDEXLIST;
      state->iBrinIndex = 1;
    }

  _check_stt_data:
    TAOS_CHECK_GOTO(lastIterOpen(&state->lastIter, state->pFileSet, pTsdb, state->pTSchema, state->suid, state->uid,
                                 state->pr, state->lastTs, aCols, nCols),
                    &lino, _err);

    TAOS_CHECK_GOTO(lastIterNext(&state->lastIter, &state->pLastRow), &lino, _err);

    if (!state->pLastRow) {
      state->lastEmpty = 1;

      if (SFSNEXTROW_INDEXLIST != state->state) {
        clearLastFileSet(state);
        goto _next_fileset;
      }
    } else {
      state->lastEmpty = 0;

      if (SFSNEXTROW_INDEXLIST != state->state) {
        state->state = SFSNEXTROW_NEXTSTTROW;

        *ppRow = state->pLastRow;
        state->pLastRow = NULL;

        TAOS_RETURN(code);
      }
    }

    state->pLastIter = &state->lastIter;
  }

  if (SFSNEXTROW_NEXTSTTROW == state->state) {
    TAOS_CHECK_GOTO(lastIterNext(&state->lastIter, &state->pLastRow), &lino, _err);

    if (!state->pLastRow) {
      if (state->pLastIter) {
        code = lastIterClose(&state->pLastIter);
        if (code != TSDB_CODE_SUCCESS) {
          tsdbError("vgId:%d, %s close last iter failed at line %d since %s", TD_VID(pTsdb->pVnode), __func__, __LINE__,
                    tstrerror(code));
          TAOS_RETURN(code);
        }
      }

      clearLastFileSet(state);
      state->state = SFSNEXTROW_FILESET;
      goto _next_fileset;
    } else {
      *ppRow = state->pLastRow;
      state->pLastRow = NULL;

      TAOS_RETURN(code);
    }
  }

  if (SFSNEXTROW_INDEXLIST == state->state) {
    SBrinBlk *pBrinBlk = NULL;
  _next_brinindex:
    if (--state->iBrinIndex < 0) {
      if (state->pLastRow) {
        state->state = SFSNEXTROW_NEXTSTTROW;
        *ppRow = state->pLastRow;
        state->pLastRow = NULL;
        return code;
      }

      clearLastFileSet(state);
      goto _next_fileset;
    } else {
      pBrinBlk = taosArrayGet(state->pIndexList, state->iBrinIndex);
    }

    if (!state->pBrinBlock) {
      state->pBrinBlock = &state->brinBlock;
    } else {
      tBrinBlockClear(&state->brinBlock);
    }

    TAOS_CHECK_GOTO(tsdbDataFileReadBrinBlock(state->pr->pFileReader, pBrinBlk, &state->brinBlock), &lino, _err);

    state->iBrinRecord = state->brinBlock.numOfRecords - 1;
    state->state = SFSNEXTROW_BRINBLOCK;
  }

  if (SFSNEXTROW_BRINBLOCK == state->state) {
  _next_brinrecord:
    if (state->iBrinRecord < 0) {  // empty brin block, goto _next_brinindex
      tBrinBlockClear(&state->brinBlock);
      goto _next_brinindex;
    }

    TAOS_CHECK_GOTO(tBrinBlockGet(&state->brinBlock, state->iBrinRecord, &state->brinRecord), &lino, _err);

    SBrinRecord *pRecord = &state->brinRecord;
    if (pRecord->uid != state->uid) {
      // TODO: goto next brin block early
      --state->iBrinRecord;
      goto _next_brinrecord;
    }

    state->state = SFSNEXTROW_BRINRECORD;
  }

  if (SFSNEXTROW_BRINRECORD == state->state) {
    SBrinRecord *pRecord = &state->brinRecord;


    if (!state->pBlockData) {
      state->pBlockData = &state->blockData;

      TAOS_CHECK_GOTO(tBlockDataCreate(&state->blockData), &lino, _err);
    } else {
      tBlockDataReset(state->pBlockData);
    }

    if (aCols[0] == PRIMARYKEY_TIMESTAMP_COL_ID) {
      --nCols;
      ++aCols;
    }

    TAOS_CHECK_GOTO(tsdbDataFileReadBlockDataByColumn(state->pr->pFileReader, pRecord, state->pBlockData,
                                                      state->pTSchema, aCols, nCols),
                    &lino, _err);

    state->nRow = state->blockData.nRow;
    state->iRow = state->nRow - 1;

    state->state = SFSNEXTROW_BLOCKROW;
  }

  if (SFSNEXTROW_BLOCKROW == state->state) {
    if (state->iRow < 0) {
      --state->iBrinRecord;
      goto _next_brinrecord;
    }

    state->row = tsdbRowFromBlockData(state->pBlockData, state->iRow);
    if (!state->pLastIter) {
      *ppRow = &state->row;
      --state->iRow;
      return code;
    }

    if (!state->pLastRow) {
      // get next row from fslast and process with fs row, --state->Row if select fs row
      TAOS_CHECK_GOTO(lastIterNext(&state->lastIter, &state->pLastRow), &lino, _err);
    }

    if (!state->pLastRow) {
      if (state->pLastIter) {
        code = lastIterClose(&state->pLastIter);
        if (code != TSDB_CODE_SUCCESS) {
          tsdbError("vgId:%d, %s close last iter failed at line %d since %s", TD_VID(pTsdb->pVnode), __func__, __LINE__,
                    tstrerror(code));
          TAOS_RETURN(code);
        }
      }

      *ppRow = &state->row;
      --state->iRow;
      return code;
    }

    // process state->pLastRow & state->row
    TSKEY rowTs = TSDBROW_TS(&state->row);
    TSKEY lastRowTs = TSDBROW_TS(state->pLastRow);
    if (lastRowTs > rowTs) {
      *ppRow = state->pLastRow;
      state->pLastRow = NULL;

      TAOS_RETURN(code);
    } else if (lastRowTs < rowTs) {
      *ppRow = &state->row;
      --state->iRow;

      TAOS_RETURN(code);
    } else {
      // TODO: merge rows and *ppRow = mergedRow
      SRowMerger *pMerger = &state->rowMerger;
      code = tsdbRowMergerInit(pMerger, state->pTSchema);
      if (code != TSDB_CODE_SUCCESS) {
        tsdbError("vgId:%d, %s init row merger failed at line %d since %s", TD_VID(pTsdb->pVnode), __func__, __LINE__,
                  tstrerror(code));
        TAOS_RETURN(code);
      }

      TAOS_CHECK_GOTO(tsdbRowMergerAdd(pMerger, &state->row, state->pTSchema), &lino, _err);
      TAOS_CHECK_GOTO(tsdbRowMergerAdd(pMerger, state->pLastRow, state->pTSchema), &lino, _err);

      if (state->pTSRow) {
        taosMemoryFree(state->pTSRow);
        state->pTSRow = NULL;
      }

      TAOS_CHECK_GOTO(tsdbRowMergerGetRow(pMerger, &state->pTSRow), &lino, _err);

      state->row = tsdbRowFromTSRow(TSDBROW_VERSION(&state->row), state->pTSRow);
      *ppRow = &state->row;
      --state->iRow;

      tsdbRowMergerClear(pMerger);

      TAOS_RETURN(code);
    }
  }

_err:
  clearLastFileSet(state);

  *ppRow = NULL;

  if (code) {
    tsdbError("tsdb/cache: vgId:%d, %s failed at line %d since %s.", TD_VID(pTsdb->pVnode), __func__, lino,
              tstrerror(code));
  }

  TAOS_RETURN(code);
}

typedef struct CacheNextRowIter {
  SArray           *pMemDelData;
  SArray           *pSkyline;
  int64_t           iSkyline;
  SBlockIdx         idx;
  SMemNextRowIter   memState;
  SMemNextRowIter   imemState;
  SFSNextRowIter    fsState;
  TSDBROW           memRow, imemRow, fsLastRow, fsRow;
  TsdbNextRowState  input[3];
  SCacheRowsReader *pr;
  STsdb            *pTsdb;
} CacheNextRowIter;

int32_t clearNextRowFromFS(void *iter) {
  int32_t code = 0;

  SFSNextRowIter *state = (SFSNextRowIter *)iter;
  if (!state) {
    TAOS_RETURN(code);
  }

  if (state->pLastIter) {
    code = lastIterClose(&state->pLastIter);
    if (code != TSDB_CODE_SUCCESS) {
      tsdbError("%s close last iter failed at line %d since %s", __func__, __LINE__, tstrerror(code));
      TAOS_RETURN(code);
    }
  }

  if (state->pBlockData) {
    tBlockDataDestroy(state->pBlockData);
    state->pBlockData = NULL;
  }

  if (state->pBrinBlock) {
    tBrinBlockDestroy(state->pBrinBlock);
    state->pBrinBlock = NULL;
  }

  if (state->pIndexList) {
    taosArrayDestroy(state->pIndexList);
    state->pIndexList = NULL;
  }

  if (state->pTSRow) {
    taosMemoryFree(state->pTSRow);
    state->pTSRow = NULL;
  }

  if (state->pRowIter->pSkyline) {
    taosArrayDestroy(state->pRowIter->pSkyline);
    state->pRowIter->pSkyline = NULL;
  }

  TAOS_RETURN(code);
}

static void clearLastFileSet(SFSNextRowIter *state) {
  if (state->pLastIter) {
    int code = lastIterClose(&state->pLastIter);
    if (code != TSDB_CODE_SUCCESS) {
      tsdbError("%s close last iter failed at line %d since %s", __func__, __LINE__, tstrerror(code));
      return;
    }
  }

  if (state->pBlockData) {
    tBlockDataDestroy(state->pBlockData);
    state->pBlockData = NULL;
  }

  if (state->pTSRow) {
    taosMemoryFree(state->pTSRow);
    state->pTSRow = NULL;
  }

  if (state->pRowIter->pSkyline) {
    taosArrayDestroy(state->pRowIter->pSkyline);
    state->pRowIter->pSkyline = NULL;
  }
}

static int32_t nextRowIterOpen(CacheNextRowIter *pIter, tb_uid_t uid, STsdb *pTsdb, STSchema *pTSchema, tb_uid_t suid,
                               SArray *pLDataIterArray, STsdbReadSnap *pReadSnap, int64_t lastTs,
                               SCacheRowsReader *pr) {
  int32_t code = 0, lino = 0;

  STbData *pMem = NULL;
  if (pReadSnap->pMem) {
    pMem = tsdbGetTbDataFromMemTable(pReadSnap->pMem, suid, uid);
  }

  STbData *pIMem = NULL;
  if (pReadSnap->pIMem) {
    pIMem = tsdbGetTbDataFromMemTable(pReadSnap->pIMem, suid, uid);
  }

  pIter->pTsdb = pTsdb;

  pIter->pMemDelData = NULL;

  TAOS_CHECK_GOTO(loadMemTombData(&pIter->pMemDelData, pMem, pIMem, pr->info.verRange.maxVer), &lino, _err);

  pIter->idx = (SBlockIdx){.suid = suid, .uid = uid};

  pIter->fsState.pRowIter = pIter;
  pIter->fsState.state = SFSNEXTROW_FS;
  pIter->fsState.aDFileSet = pReadSnap->pfSetArray;
  pIter->fsState.pBlockIdxExp = &pIter->idx;
  pIter->fsState.pTSchema = pTSchema;
  pIter->fsState.suid = suid;
  pIter->fsState.uid = uid;
  pIter->fsState.lastTs = lastTs;
  pIter->fsState.pr = pr;

  pIter->input[0] = (TsdbNextRowState){&pIter->memRow, true, false, false, &pIter->memState, getNextRowFromMem, NULL};
  pIter->input[1] = (TsdbNextRowState){&pIter->imemRow, true, false, false, &pIter->imemState, getNextRowFromMem, NULL};
  pIter->input[2] =
      (TsdbNextRowState){&pIter->fsRow, false, true, false, &pIter->fsState, getNextRowFromFS, clearNextRowFromFS};

  if (pMem) {
    pIter->memState.pMem = pMem;
    pIter->memState.state = SMEMNEXTROW_ENTER;
    pIter->memState.lastTs = lastTs;
    pIter->input[0].stop = false;
    pIter->input[0].next = true;
  }

  if (pIMem) {
    pIter->imemState.pMem = pIMem;
    pIter->imemState.state = SMEMNEXTROW_ENTER;
    pIter->imemState.lastTs = lastTs;
    pIter->input[1].stop = false;
    pIter->input[1].next = true;
  }

  pIter->pr = pr;

_err:
  TAOS_RETURN(code);
}

static void nextRowIterClose(CacheNextRowIter *pIter) {
  for (int i = 0; i < 3; ++i) {
    if (pIter->input[i].nextRowClearFn) {
      (void)pIter->input[i].nextRowClearFn(pIter->input[i].iter);
    }
  }

  if (pIter->pSkyline) {
    taosArrayDestroy(pIter->pSkyline);
  }

  if (pIter->pMemDelData) {
    taosArrayDestroy(pIter->pMemDelData);
  }
}

// iterate next row non deleted backward ts, version (from high to low)
static int32_t nextRowIterGet(CacheNextRowIter *pIter, TSDBROW **ppRow, bool *pIgnoreEarlierTs, bool isLast,
                              int16_t *aCols, int nCols) {
  int32_t code = 0, lino = 0;

  for (;;) {
    for (int i = 0; i < 3; ++i) {
      if (pIter->input[i].next && !pIter->input[i].stop) {
        TAOS_CHECK_GOTO(pIter->input[i].nextRowFn(pIter->input[i].iter, &pIter->input[i].pRow,
                                                  &pIter->input[i].ignoreEarlierTs, isLast, aCols, nCols),
                        &lino, _err);

        if (pIter->input[i].pRow == NULL) {
          pIter->input[i].stop = true;
          pIter->input[i].next = false;
        }
      }
    }

    if (pIter->input[0].stop && pIter->input[1].stop && pIter->input[2].stop) {
      *ppRow = NULL;
      *pIgnoreEarlierTs =
          (pIter->input[0].ignoreEarlierTs || pIter->input[1].ignoreEarlierTs || pIter->input[2].ignoreEarlierTs);

      TAOS_RETURN(code);
    }

    // select maxpoint(s) from mem, imem, fs and last
    TSDBROW *max[4] = {0};
    int      iMax[4] = {-1, -1, -1, -1};
    int      nMax = 0;
    SRowKey  maxKey = {.ts = TSKEY_MIN};

    for (int i = 0; i < 3; ++i) {
      if (!pIter->input[i].stop && pIter->input[i].pRow != NULL) {
        STsdbRowKey tsdbRowKey = {0};
        tsdbRowGetKey(pIter->input[i].pRow, &tsdbRowKey);

        // merging & deduplicating on client side
        int c = tRowKeyCompare(&maxKey, &tsdbRowKey.key);
        if (c <= 0) {
          if (c < 0) {
            nMax = 0;
            maxKey = tsdbRowKey.key;
          }

          iMax[nMax] = i;
          max[nMax++] = pIter->input[i].pRow;
        }
        pIter->input[i].next = false;
      }
    }

    // delete detection
    TSDBROW *merge[4] = {0};
    int      iMerge[4] = {-1, -1, -1, -1};
    int      nMerge = 0;
    for (int i = 0; i < nMax; ++i) {
      TSDBKEY maxKey1 = TSDBROW_KEY(max[i]);

      if (!pIter->pSkyline) {
        pIter->pSkyline = taosArrayInit(32, sizeof(TSDBKEY));
        TSDB_CHECK_NULL(pIter->pSkyline, code, lino, _err, terrno);

        uint64_t        uid = pIter->idx.uid;
        STableLoadInfo *pInfo = getTableLoadInfo(pIter->pr, uid);
        TSDB_CHECK_NULL(pInfo, code, lino, _err, TSDB_CODE_OUT_OF_MEMORY);

        if (pInfo->pTombData == NULL) {
          pInfo->pTombData = taosArrayInit(4, sizeof(SDelData));
          TSDB_CHECK_NULL(pInfo->pTombData, code, lino, _err, terrno);
        }

        if (!taosArrayAddAll(pInfo->pTombData, pIter->pMemDelData)) {
          TAOS_CHECK_GOTO(terrno, &lino, _err);
        }

        size_t delSize = TARRAY_SIZE(pInfo->pTombData);
        if (delSize > 0) {
          code = tsdbBuildDeleteSkyline(pInfo->pTombData, 0, (int32_t)(delSize - 1), pIter->pSkyline);
          TAOS_CHECK_GOTO(code, &lino, _err);
        }
        pIter->iSkyline = taosArrayGetSize(pIter->pSkyline) - 1;
      }

      bool deleted = tsdbKeyDeleted(&maxKey1, pIter->pSkyline, &pIter->iSkyline);
      if (!deleted) {
        iMerge[nMerge] = iMax[i];
        merge[nMerge++] = max[i];
      }

      pIter->input[iMax[i]].next = deleted;
    }

    if (nMerge > 0) {
      pIter->input[iMerge[0]].next = true;

      *ppRow = merge[0];

      TAOS_RETURN(code);
    }
  }

_err:
  if (code) {
    tsdbError("tsdb/cache: %s failed at line %d since %s.", __func__, lino, tstrerror(code));
  }

  TAOS_RETURN(code);
}

static int32_t initLastColArrayPartial(STSchema *pTSchema, SArray **ppColArray, int16_t *slotIds, int nCols) {
  SArray *pColArray = taosArrayInit(nCols, sizeof(SLastCol));
  if (NULL == pColArray) {
    TAOS_RETURN(terrno);
  }

  for (int32_t i = 0; i < nCols; ++i) {
    int16_t  slotId = slotIds[i];
    SLastCol col = {.rowKey.ts = 0,
                    .colVal = COL_VAL_NULL(pTSchema->columns[slotId].colId, pTSchema->columns[slotId].type)};
    if (!taosArrayPush(pColArray, &col)) {
      TAOS_RETURN(terrno);
    }
  }
  *ppColArray = pColArray;

  TAOS_RETURN(TSDB_CODE_SUCCESS);
}

static int32_t mergeLastCid(tb_uid_t uid, STsdb *pTsdb, SArray **ppLastArray, SCacheRowsReader *pr, int16_t *aCols,
                            int nCols, int16_t *slotIds) {
  int32_t   code = 0, lino = 0;
  STSchema *pTSchema = pr->pSchema;  // metaGetTbTSchema(pTsdb->pVnode->pMeta, uid, -1, 1);
  int16_t   nLastCol = nCols;
  int16_t   noneCol = 0;
  bool      setNoneCol = false;
  bool      hasRow = false;
  bool      ignoreEarlierTs = false;
  SArray   *pColArray = NULL;
  SColVal  *pColVal = &(SColVal){0};

  TAOS_CHECK_RETURN(initLastColArrayPartial(pTSchema, &pColArray, slotIds, nCols));

  SArray *aColArray = taosArrayInit(nCols, sizeof(int16_t));
  if (NULL == aColArray) {
    taosArrayDestroy(pColArray);

    TAOS_RETURN(terrno);
  }

  for (int i = 0; i < nCols; ++i) {
    if (!taosArrayPush(aColArray, &aCols[i])) {
      taosArrayDestroy(pColArray);

      TAOS_RETURN(terrno);
    }
  }

  STsdbRowKey lastRowKey = {.key.ts = TSKEY_MAX};

  // inverse iterator
  CacheNextRowIter iter = {0};
  code =
      nextRowIterOpen(&iter, uid, pTsdb, pTSchema, pr->info.suid, pr->pLDataIterArray, pr->pReadSnap, pr->lastTs, pr);
  TAOS_CHECK_GOTO(code, &lino, _err);


  do {
    TSDBROW *pRow = NULL;
    code = nextRowIterGet(&iter, &pRow, &ignoreEarlierTs, true, TARRAY_DATA(aColArray), TARRAY_SIZE(aColArray));

    if (!pRow) {
      break;
    }

    hasRow = true;

    int32_t sversion = TSDBROW_SVERSION(pRow);
    if (sversion != -1) {
      TAOS_CHECK_GOTO(updateTSchema(sversion, pr, uid), &lino, _err);

      pTSchema = pr->pCurrSchema;
    }
    // int16_t nCol = pTSchema->numOfCols;

    STsdbRowKey rowKey = {0};
    tsdbRowGetKey(pRow, &rowKey);

    if (lastRowKey.key.ts == TSKEY_MAX) {  // first time
      lastRowKey = rowKey;

      for (int16_t iCol = noneCol; iCol < nCols; ++iCol) {
        if (iCol >= nLastCol) {
          break;
        }
        SLastCol *pCol = taosArrayGet(pColArray, iCol);
        if (slotIds[iCol] > pTSchema->numOfCols - 1) {
          if (!setNoneCol) {
            noneCol = iCol;
            setNoneCol = true;
          }
          continue;
        }
        if (pCol->colVal.cid != pTSchema->columns[slotIds[iCol]].colId) {
          continue;
        }
        if (slotIds[iCol] == 0) {
          STColumn *pTColumn = &pTSchema->columns[0];
          SValue    val = {.type = pTColumn->type};
          VALUE_SET_TRIVIAL_DATUM(&val, rowKey.key.ts);
          *pColVal = COL_VAL_VALUE(pTColumn->colId, val);

          SLastCol colTmp = {.rowKey = rowKey.key, .colVal = *pColVal, .cacheStatus = TSDB_LAST_CACHE_VALID};
          TAOS_CHECK_GOTO(tsdbCacheReallocSLastCol(&colTmp, NULL), &lino, _err);

          taosArraySet(pColArray, 0, &colTmp);
          continue;
        }
        tsdbRowGetColVal(pRow, pTSchema, slotIds[iCol], pColVal);

        *pCol = (SLastCol){.rowKey = rowKey.key, .colVal = *pColVal, .cacheStatus = TSDB_LAST_CACHE_VALID};
        TAOS_CHECK_GOTO(tsdbCacheReallocSLastCol(pCol, NULL), &lino, _err);

        if (!COL_VAL_IS_VALUE(pColVal)) {
          if (!setNoneCol) {
            noneCol = iCol;
            setNoneCol = true;
          }
        } else {
          int32_t aColIndex = taosArraySearchIdx(aColArray, &pColVal->cid, compareInt16Val, TD_EQ);
          if (aColIndex >= 0) {
            taosArrayRemove(aColArray, aColIndex);
          }
        }
      }
      if (!setNoneCol) {
        // done, goto return pColArray
        break;
      } else {
        continue;
      }
    }

    // merge into pColArray
    setNoneCol = false;
    for (int16_t iCol = noneCol; iCol < nCols; ++iCol) {
      if (iCol >= nLastCol) {
        break;
      }
      // high version's column value
      if (slotIds[iCol] > pTSchema->numOfCols - 1) {
        continue;
      }

      SLastCol *lastColVal = (SLastCol *)taosArrayGet(pColArray, iCol);
      if (lastColVal->colVal.cid != pTSchema->columns[slotIds[iCol]].colId) {
        continue;
      }
      SColVal *tColVal = &lastColVal->colVal;
      if (COL_VAL_IS_VALUE(tColVal)) continue;

      tsdbRowGetColVal(pRow, pTSchema, slotIds[iCol], pColVal);
      if (COL_VAL_IS_VALUE(pColVal)) {
        SLastCol lastCol = {.rowKey = rowKey.key, .colVal = *pColVal, .cacheStatus = TSDB_LAST_CACHE_VALID};
        TAOS_CHECK_GOTO(tsdbCacheReallocSLastCol(&lastCol, NULL), &lino, _err);

        tsdbCacheFreeSLastColItem(lastColVal);
        taosArraySet(pColArray, iCol, &lastCol);
        int32_t aColIndex = taosArraySearchIdx(aColArray, &lastCol.colVal.cid, compareInt16Val, TD_EQ);
        if (aColIndex >= 0) {
          taosArrayRemove(aColArray, aColIndex);
        }
      } else if (!COL_VAL_IS_VALUE(pColVal) && !setNoneCol) {
        noneCol = iCol;
        setNoneCol = true;
      }
    }
  } while (setNoneCol);

  if (!hasRow) {
    if (ignoreEarlierTs) {
      taosArrayDestroy(pColArray);
      pColArray = NULL;
    } else {
      taosArrayClear(pColArray);
    }
  }
  *ppLastArray = pColArray;

  nextRowIterClose(&iter);
  taosArrayDestroy(aColArray);

  TAOS_RETURN(code);

_err:
  nextRowIterClose(&iter);
  // taosMemoryFreeClear(pTSchema);
  *ppLastArray = NULL;
  taosArrayDestroyEx(pColArray, tsdbCacheFreeSLastColItem);
  taosArrayDestroy(aColArray);

  if (code) {
    tsdbError("tsdb/cache: vgId:%d, %s failed at line %d since %s.", TD_VID(pTsdb->pVnode), __func__, lino,
              tstrerror(code));
  }

  TAOS_RETURN(code);
}

static int32_t mergeLastRowCid(tb_uid_t uid, STsdb *pTsdb, SArray **ppLastArray, SCacheRowsReader *pr, int16_t *aCols,
                               int nCols, int16_t *slotIds) {
  int32_t   code = 0, lino = 0;
  STSchema *pTSchema = pr->pSchema;  // metaGetTbTSchema(pTsdb->pVnode->pMeta, uid, -1, 1);
  int16_t   nLastCol = nCols;
  int16_t   noneCol = 0;
  bool      setNoneCol = false;
  bool      hasRow = false;
  bool      ignoreEarlierTs = false;
  SArray   *pColArray = NULL;
  SColVal  *pColVal = &(SColVal){0};

  TAOS_CHECK_RETURN(initLastColArrayPartial(pTSchema, &pColArray, slotIds, nCols));

  SArray *aColArray = taosArrayInit(nCols, sizeof(int16_t));
  if (NULL == aColArray) {
    taosArrayDestroy(pColArray);

    TAOS_RETURN(terrno);
  }

  for (int i = 0; i < nCols; ++i) {
    if (!taosArrayPush(aColArray, &aCols[i])) {
      taosArrayDestroy(pColArray);

      TAOS_RETURN(terrno);
    }
  }

  // inverse iterator
  CacheNextRowIter iter = {0};
  code =
      nextRowIterOpen(&iter, uid, pTsdb, pTSchema, pr->info.suid, pr->pLDataIterArray, pr->pReadSnap, pr->lastTs, pr);
  TAOS_CHECK_GOTO(code, &lino, _err);

  do {
    TSDBROW *pRow = NULL;
    code = nextRowIterGet(&iter, &pRow, &ignoreEarlierTs, false, TARRAY_DATA(aColArray), TARRAY_SIZE(aColArray));

    if (!pRow) {
      break;
    }

    hasRow = true;

    int32_t sversion = TSDBROW_SVERSION(pRow);
    if (sversion != -1) {
      TAOS_CHECK_GOTO(updateTSchema(sversion, pr, uid), &lino, _err);

      pTSchema = pr->pCurrSchema;
    }
    // int16_t nCol = pTSchema->numOfCols;

    STsdbRowKey rowKey = {0};
    tsdbRowGetKey(pRow, &rowKey);

    for (int16_t iCol = noneCol; iCol < nCols; ++iCol) {
      if (iCol >= nLastCol) {
        break;
      }
      SLastCol *pCol = taosArrayGet(pColArray, iCol);
      if (slotIds[iCol] > pTSchema->numOfCols - 1) {
        continue;
      }
      if (pCol->colVal.cid != pTSchema->columns[slotIds[iCol]].colId) {
        continue;
      }
      if (slotIds[iCol] == 0) {
        STColumn *pTColumn = &pTSchema->columns[0];
        SValue    val = {.type = pTColumn->type};
        VALUE_SET_TRIVIAL_DATUM(&val, rowKey.key.ts);
        *pColVal = COL_VAL_VALUE(pTColumn->colId, val);

        SLastCol colTmp = {.rowKey = rowKey.key, .colVal = *pColVal, .cacheStatus = TSDB_LAST_CACHE_VALID};
        TAOS_CHECK_GOTO(tsdbCacheReallocSLastCol(&colTmp, NULL), &lino, _err);

        taosArraySet(pColArray, 0, &colTmp);
        continue;
      }
      tsdbRowGetColVal(pRow, pTSchema, slotIds[iCol], pColVal);

      *pCol = (SLastCol){.rowKey = rowKey.key, .colVal = *pColVal, .cacheStatus = TSDB_LAST_CACHE_VALID};
      TAOS_CHECK_GOTO(tsdbCacheReallocSLastCol(pCol, NULL), &lino, _err);

      int32_t aColIndex = taosArraySearchIdx(aColArray, &pColVal->cid, compareInt16Val, TD_EQ);
      if (aColIndex >= 0) {
        taosArrayRemove(aColArray, aColIndex);
      }
    }

    break;
  } while (1);

  if (!hasRow) {
    if (ignoreEarlierTs) {
      taosArrayDestroy(pColArray);
      pColArray = NULL;
    } else {
      taosArrayClear(pColArray);
    }
  }
  *ppLastArray = pColArray;

  nextRowIterClose(&iter);
  taosArrayDestroy(aColArray);

  TAOS_RETURN(code);

_err:
  nextRowIterClose(&iter);

  *ppLastArray = NULL;
  taosArrayDestroyEx(pColArray, tsdbCacheFreeSLastColItem);
  taosArrayDestroy(aColArray);

  if (code) {
    tsdbError("tsdb/cache: vgId:%d, %s failed at line %d since %s.", TD_VID(pTsdb->pVnode), __func__, lino,
              tstrerror(code));
  }

  TAOS_RETURN(code);
}

void tsdbCacheRelease(SLRUCache *pCache, LRUHandle *h) { tsdbLRUCacheRelease(pCache, h, false); }

void tsdbCacheSetCapacity(SVnode *pVnode, size_t capacity) {
  (void)pVnode;
  (void)capacity;
}

#ifdef BUILD_NO_CALL
size_t tsdbCacheGetCapacity(SVnode *pVnode) {
  (void)pVnode;
  return 0;
}
#endif

size_t tsdbCacheGetUsage(SVnode *pVnode) {
  (void)pVnode;
  return 0;
}

int32_t tsdbCacheGetElems(SVnode *pVnode) {
  int32_t elems = 0;
  (void)pVnode;
  return elems;
}

#ifdef USE_SHARED_STORAGE
// block cache
static void getBCacheKey(int32_t fid, int64_t commitID, int64_t blkno, char *key, int *len) {
  struct {
    int32_t fid;
    int64_t commitID;
    int64_t blkno;
  } bKey = {0};

  bKey.fid = fid;
  bKey.commitID = commitID;
  bKey.blkno = blkno;

  *len = sizeof(bKey);
  memcpy(key, &bKey, *len);
}

static int32_t tsdbCacheLoadBlockSs(STsdbFD *pFD, uint8_t **ppBlock) {
  int32_t code = 0;

  int64_t block_size = tsSsBlockSize * pFD->szPage;
  int64_t block_offset = (pFD->blkno - 1) * block_size;

  char *buf = taosMemoryMalloc(block_size);
  if (buf == NULL) {
    code = TSDB_CODE_OUT_OF_MEMORY;
    goto _exit;
  }

  // TODO: pFD->objName is not initialized, but this function is never called.
  code = tssReadFileFromDefault(pFD->objName, block_offset, buf, &block_size);
  if (code != TSDB_CODE_SUCCESS) {
    taosMemoryFree(buf);
    goto _exit;
  }
  *ppBlock = buf;

_exit:
  return code;
}

static void deleteBCache(const void *key, size_t keyLen, void *value, void *ud) {
  (void)ud;
  uint8_t *pBlock = (uint8_t *)value;

  taosMemoryFree(pBlock);
}

int32_t tsdbCacheGetBlockSs(SLRUCache *pCache, STsdbFD *pFD, LRUHandle **handle) {
  int32_t code = 0;
  char    key[128] = {0};
  int     keyLen = 0;

  getBCacheKey(pFD->fid, pFD->cid, pFD->blkno, key, &keyLen);
  LRUHandle *h = taosLRUCacheLookup(pCache, key, keyLen);
  if (!h) {
    STsdb *pTsdb = pFD->pTsdb;
    (void)taosThreadMutexLock(&pTsdb->bMutex);

    h = taosLRUCacheLookup(pCache, key, keyLen);
    if (!h) {
      uint8_t *pBlock = NULL;
      code = tsdbCacheLoadBlockSs(pFD, &pBlock);
      //  if table's empty or error, return code of -1
      if (code != TSDB_CODE_SUCCESS || pBlock == NULL) {
        (void)taosThreadMutexUnlock(&pTsdb->bMutex);

        *handle = NULL;
        if (code == TSDB_CODE_SUCCESS && !pBlock) {
          code = TSDB_CODE_OUT_OF_MEMORY;
        }

        TAOS_RETURN(code);
      }

      size_t              charge = tsSsBlockSize * pFD->szPage;
      _taos_lru_deleter_t deleter = deleteBCache;
      LRUStatus           status =
          taosLRUCacheInsert(pCache, key, keyLen, pBlock, charge, deleter, NULL, &h, TAOS_LRU_PRIORITY_LOW, NULL);
      if (status != TAOS_LRU_STATUS_OK) {
        // code = -1;
      }
    }

    (void)taosThreadMutexUnlock(&pTsdb->bMutex);
  }

  *handle = h;

  TAOS_RETURN(code);
}

int32_t tsdbCacheGetPageSs(SLRUCache *pCache, STsdbFD *pFD, int64_t pgno, LRUHandle **handle) {
  if (!tsSsEnabled) {
    uError("%s failed since shared storage is disabled: %s", __func__, tstrerror(TSDB_CODE_OPS_NOT_SUPPORT));
    return TSDB_CODE_OPS_NOT_SUPPORT;
  }

  int32_t code = 0;
  char    key[128] = {0};
  int     keyLen = 0;

  getBCacheKey(pFD->fid, pFD->cid, pgno, key, &keyLen);
  *handle = taosLRUCacheLookup(pCache, key, keyLen);

  return code;
}

void tsdbCacheSetPageSs(SLRUCache *pCache, STsdbFD *pFD, int64_t pgno, uint8_t *pPage) {
  if (!tsSsEnabled) {
    return;
  }

  char       key[128] = {0};
  int        keyLen = 0;
  LRUHandle *handle = NULL;

  getBCacheKey(pFD->fid, pFD->cid, pgno, key, &keyLen);
  (void)taosThreadMutexLock(&pFD->pTsdb->pgMutex);
  handle = taosLRUCacheLookup(pFD->pTsdb->pgCache, key, keyLen);
  if (!handle) {
    size_t              charge = pFD->szPage;
    _taos_lru_deleter_t deleter = deleteBCache;
    uint8_t            *pPg = taosMemoryMalloc(charge);
    if (!pPg) {
      (void)taosThreadMutexUnlock(&pFD->pTsdb->pgMutex);

      return;  // ignore error with ss cache and leave error untouched
    }
    memcpy(pPg, pPage, charge);

    LRUStatus status =
        taosLRUCacheInsert(pCache, key, keyLen, pPg, charge, deleter, NULL, &handle, TAOS_LRU_PRIORITY_LOW, NULL);
    if (status != TAOS_LRU_STATUS_OK) {
      // ignore cache updating if not ok
      // code = TSDB_CODE_OUT_OF_MEMORY;
    }
  }
  (void)taosThreadMutexUnlock(&pFD->pTsdb->pgMutex);

  tsdbCacheRelease(pFD->pTsdb->pgCache, handle);
}
#endif

#ifdef BUILD_TEST
int32_t tsdbLastStoreTestSerializeCol(const SLastCol *c, void **ppBuf, int32_t *pLen, bool fast) {
  if (c == NULL || ppBuf == NULL || pLen == NULL) return TSDB_CODE_INVALID_PARA;
  SLastStoreBuf b = {0};
  int32_t code = fast ? tsdbLastStoreSerializeColFast(c, &b) : tsdbLastStoreSerializeCol(c, &b);
  if (code != TSDB_CODE_SUCCESS) {
    taosMemoryFree(b.p);
    return code;
  }
  *ppBuf = b.p;
  *pLen = (int32_t)b.len;
  return TSDB_CODE_SUCCESS;
}

int32_t tsdbLastStoreTestDeserializeCol(const void *buf, int32_t len, SLastCol **ppCol) {
  if (buf == NULL || len <= 0 || ppCol == NULL) return TSDB_CODE_INVALID_PARA;
  SLastStoreReader r = {.p = (const uint8_t *)buf, .end = (const uint8_t *)buf + len};
  return tsdbLastStoreDeserializeCol(&r, ppCol);
}

uint32_t tsdbLastStoreTestCrc(const void *buf, int32_t len) {
  if (buf == NULL || len <= 0) return tsdbLastStoreCrc(NULL, 0);
  return tsdbLastStoreCrc((const uint8_t *)buf, (size_t)len);
}

void tsdbLastStoreTestPackKey(const void *k, uint8_t out[LAST_KEY_LEN]) {
  tsdbLastStorePackKey((const SLastKey *)k, out);
}

void tsdbLastStoreTestUnpackKey(const uint8_t in[LAST_KEY_LEN], void *k) {
  tsdbLastStoreUnpackKey(in, (SLastKey *)k);
}

int32_t tsdbLastStoreTestDecodeRocksCol(const void *buf, int32_t len, SLastCol *pCol) {
  if (buf == NULL || len < 0 || pCol == NULL) return TSDB_CODE_INVALID_PARA;
  return tsdbLastBuildDecodeRocksCol((const char *)buf, (size_t)len, pCol);
}

void *tsdbLastStoreTestIdxCreate(int32_t cap) { return tsdbLastStoreIdxCreate(cap); }
void  tsdbLastStoreTestIdxDestroy(void *pIdx) { tsdbLastStoreIdxDestroy((SLastStoreIdx *)pIdx); }

void tsdbLastStoreTestIdxPut(void *pIdx, const void *key, int64_t off, uint32_t len) {
  SLastStoreLoc loc = {.off = off, .len = len};
  TAOS_UNUSED(tsdbLastStoreIdxPutRaw((SLastStoreIdx *)pIdx, (const SLastKey *)key, loc, 0, TSDB_LAST_CACHE_VALID));
}

int32_t tsdbLastStoreTestIdxGet(void *pIdx, const void *key, int64_t *off, uint32_t *len) {
  SLastStoreIdx *idx = (SLastStoreIdx *)pIdx;
  SLastStoreIdxSlot *sl = tsdbLastStoreIdxFind(idx, (const SLastKey *)key, tsdbLastStoreIdxHash((const SLastKey *)key));
  if (sl == NULL) return TSDB_CODE_NOT_FOUND;
  if (off) *off = sl->loc.off;
  if (len) *len = sl->loc.len;
  return TSDB_CODE_SUCCESS;
}

void tsdbLastStoreTestIdxDel(void *pIdx, const void *key) {
  tsdbLastStoreIdxDel((SLastStoreIdx *)pIdx, (const SLastKey *)key);
}

int32_t tsdbLastStoreTestIdxCap(void *pIdx) { return ((SLastStoreIdx *)pIdx)->cap; }
int32_t tsdbLastStoreTestIdxUsed(void *pIdx) { return ((SLastStoreIdx *)pIdx)->used; }

int32_t tsdbLastStoreTestOpen(STsdb *pTsdb) {
  (void)taosThreadMutexInit(&pTsdb->lruMutex, NULL);
  (void)taosThreadRwlockInit(&pTsdb->lastStoreMapLock, NULL);
  (void)taosThreadRwlockInit(&pTsdb->lastStoreIdxLock, NULL);
  (void)taosThreadMutexInit(&pTsdb->lastStoreCommitMutex, NULL);
  return tsdbLastStoreOpen(pTsdb);
}

void tsdbLastStoreTestClose(STsdb *pTsdb) {
  tsdbLastStoreClose(pTsdb);
  (void)taosThreadRwlockDestroy(&pTsdb->lastStoreMapLock);
  (void)taosThreadRwlockDestroy(&pTsdb->lastStoreIdxLock);
  (void)taosThreadMutexDestroy(&pTsdb->lastStoreCommitMutex);
  (void)taosThreadMutexDestroy(&pTsdb->lruMutex);
}

void tsdbLastStoreTestMarkDirty(STsdb *pTsdb, const void *key, uint8_t op, const SLastCol *col) {
  tsdbLastStoreMarkDirty(pTsdb, (const SLastKey *)key, op, col);
}

void tsdbLastStoreTestDeleteRange(STsdb *pTsdb, const void *key, TSKEY sKey, TSKEY eKey) {
  tsdbLastStoreMarkDeleteRange(pTsdb, (const SLastKey *)key, sKey, eKey);
}

int32_t tsdbLastStoreTestCommit(STsdb *pTsdb) { return tsdbLastStoreCommit(pTsdb); }

int32_t tsdbLastStoreTestCompact(STsdb *pTsdb) {
  (void)taosThreadMutexLock(&pTsdb->lastStoreCommitMutex);
  int32_t code = tsdbLastStoreCompact(pTsdb);
  (void)taosThreadMutexUnlock(&pTsdb->lastStoreCommitMutex);
  return code;
}

int32_t tsdbLastStoreTestGet(STsdb *pTsdb, const void *key, SLastCol **ppCol) {
  return tsdbLastStoreGet(pTsdb, (const SLastKey *)key, ppCol);
}

int32_t tsdbLastStoreTestSetComplete(STsdb *pTsdb, bool complete) {
  if (pTsdb == NULL || pTsdb->lastStoreFile == NULL) return TSDB_CODE_INVALID_PARA;
  int32_t code = tsdbLastStoreWriteHeaderFlags((TdFilePtr)pTsdb->lastStoreFile, NULL,
                                               complete ? LAST_STORE_FLAG_COMPLETE : 0);
  if (code == TSDB_CODE_SUCCESS) {
    TAOS_UNUSED(taosFsyncFile((TdFilePtr)pTsdb->lastStoreFile));
    pTsdb->lastStoreComplete = complete;
  }
  return code;
}
#endif
