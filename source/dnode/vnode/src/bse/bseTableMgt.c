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

#include "bseTableMgt.h"
#include "bse.h"
#include "bseTable.h"
#include "bseUtil.h"
#include "tglobal.h"
#include "thash.h"

static int32_t tableReaderMgtInit(STableReaderMgt *pReader, SBse *pBse, int64_t timestamp);
static int32_t tableReaderMgtSeek(STableReaderMgt *pReaderMgt, int64_t seq, uint8_t **pValue, int32_t *len);
// static int32_t tableReaderMgtClear(STableReaderMgt *pReader);
static void    tableReaderMgtDestroy(STableReaderMgt *pReader);

static int32_t tableBuilderMgtInit(STableBuilderMgt *pMgt, SBse *pBse, int64_t timestamp);
static int32_t tableBuilderMgtOpenBuilder(STableBuilderMgt *pMgt, int64_t seq, STableBuilder **p);
static int32_t tableBuilderMgtCommit(STableBuilderMgt *pMgt, SBseLiveFileInfo *pInfo, int8_t *pMoreData);
static int32_t tableBuilderMgtSeek(STableBuilderMgt *pMgt, int64_t seq, uint8_t **pValue, int32_t *len);
static int32_t tableBuilderMgtPutBatch(STableBuilderMgt *pMgt, SBseBatch *pBatch);
static int32_t tableBuilderMgtClear(STableBuilderMgt *pMgt);
static void    tableBuilderMgtDestroy(STableBuilderMgt *pMgt);

static int32_t tableBuilderMgtRecover(STableBuilderMgt *pMgt, int64_t seq, STableBuilder **pBuilder, int64_t size);

static int32_t tableMetaMgtInit(STableMetaMgt *pMgt, SBse *pBse, int64_t timestamp);
static void    tableMetaMgtDestroy(STableMetaMgt *pMgt);

static void tableReaderFree(void *pReader);  // lru table reader free func
static void blockFree(void *pBlock);         // block free func

int32_t bseTableMgtCreate(SBse *pBse, void **pMgt) {
  int32_t code = 0;
  int32_t lino = 0;

  STableMgt *p = taosMemoryCalloc(1, sizeof(STableMgt));
  if (p == NULL) {
    return terrno;
  }
  p->pBse = pBse;
  p->pHashObj = taosHashInit(64, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_ENTRY_LOCK);
  if (p->pHashObj == NULL) {
    TSDB_CHECK_CODE(code = terrno, lino, _error);
  }

  *pMgt = p;
_error:
  if (code != 0) {
    if (p != NULL)
      bseError("vgId:%d failed to open table pBuilderMgt at line %d since %s", BSE_VGID((SBse *)p->pBse), lino,
               tstrerror(code));
    bseTableMgtCleanup(p);
  }
  return code;
}

int32_t bseTableMgtSetLastTableId(STableMgt *pMgt, int64_t timestamp) {
  if (pMgt == NULL) return 0;

  pMgt->timestamp = timestamp;
  return 0;
}

int32_t createSubTableMgt(int64_t timestamp, int32_t readOnly, STableMgt *pMgt, SSubTableMgt **pSubMgt) {
  int32_t code = 0;
  int32_t lino = 0;

  SSubTableMgt *p = taosMemCalloc(1, sizeof(SSubTableMgt));
  if (p == NULL) {
    code = terrno;
    TSDB_CHECK_CODE(code, lino, _error);
  }

  if (!readOnly) {
    code = tableBuilderMgtInit(p->pBuilderMgt, pMgt->pBse, timestamp);
    TSDB_CHECK_CODE(code, lino, _error);

    p->pBuilderMgt->pMgt = p;
  }

  code = tableReaderMgtInit(p->pReaderMgt, pMgt->pBse, timestamp);
  TSDB_CHECK_CODE(code, lino, _error);

  p->pReaderMgt->pMgt = p;

  code = tableMetaMgtInit(p->pTableMetaMgt, pMgt->pBse, timestamp);
  TSDB_CHECK_CODE(code, lino, _error);

  p->pTableMetaMgt->pMgt = p;

  *pSubMgt = p;
_error:
  if (code != 0) {
    bseError("failed to create sub table mgt at line %d since %s", lino, tstrerror(code));
    destroySubTableMgt(p);
  }
  return code;
}
void destroySubTableMgt(SSubTableMgt *p) {
  if (p != NULL) {
    tableBuilderMgtDestroy(p->pBuilderMgt);
    tableReaderMgtDestroy(p->pReaderMgt);
    tableMetaMgtDestroy(p->pTableMetaMgt);
  }
  taosMemoryFree(p);
}
int32_t bseTableMgtGet(STableMgt *pMgt, int64_t seq, uint8_t **pValue, int32_t *len) {
  if (pMgt == NULL) return TSDB_CODE_INVALID_PARA;

  int32_t       code = 0;
  int32_t       lino = 0;
  int32_t       readOnly = 1;
  SSubTableMgt *pSubMgt = NULL;
  SBse *pBse = pMgt->pBse;

  int64_t timestamp = 0;
  code = bseGetTableIdBySeq(pBse, seq, &timestamp);
  TSDB_CHECK_CODE(code, lino, _error);

  if (timestamp > 0) {
    SSubTableMgt **ppSubMgt = taosHashGet(pMgt->pHashObj, &timestamp, sizeof(timestamp));
    if (ppSubMgt == NULL || *ppSubMgt == NULL) {
      code = createSubTableMgt(timestamp, 0, pMgt, &pSubMgt);
      TSDB_CHECK_CODE(code, lino, _error);

      code = taosHashPut(pMgt->pHashObj, &timestamp, sizeof(timestamp), &pSubMgt, sizeof(SSubTableMgt *));
      if (code != TSDB_CODE_SUCCESS) {
        // a concurrent reader published its own sub mgt for this table first: use that
        // one and drop ours instead of failing the query and leaking it. keep the original
        // put error in the log so a non-race cause (e.g. OOM) is still diagnosable
        int32_t putCode = code;
        SSubTableMgt **ppWinner = taosHashGet(pMgt->pHashObj, &timestamp, sizeof(timestamp));
        destroySubTableMgt(pSubMgt);
        pSubMgt = NULL;
        if (ppWinner == NULL || *ppWinner == NULL) {
          TSDB_CHECK_CODE(code, lino, _error);
        }
        bseInfo("vgId:%d hash-put for table %" PRId64 " failed with %s, adopting the concurrent winner",
                BSE_VGID(pBse), timestamp, tstrerror(putCode));
        pSubMgt = *ppWinner;
        // the winner was adopted: the hash-put error no longer applies, clear it so no
        // later code can mistake this path for a failure
        code = TSDB_CODE_SUCCESS;
      }
    } else {
      pSubMgt = *ppSubMgt;
    }
  } else {
    pSubMgt = pMgt->pCurrTableMgt;
    if (pSubMgt == NULL) {
      // assignment required: without it the macro only jumps and code stays 0 (fake success)
      TSDB_CHECK_CODE(code = TSDB_CODE_BLOB_SEQ_NOT_FOUND, lino, _error);
    }
    readOnly = 0;
  }

  if (readOnly) {
    code = tableReaderMgtSeek(pSubMgt->pReaderMgt, seq, pValue, len);
    TSDB_CHECK_CODE(code, lino, _error);
  } else {
    code = tableBuilderMgtSeek(pSubMgt->pBuilderMgt, seq, pValue, len);
    if (code == TSDB_CODE_NOT_FOUND || code == TSDB_CODE_OUT_OF_RANGE ||
        code == TSDB_CODE_BLOB_SEQ_NOT_FOUND) {
      // only genuine misses fall back to the committed reader: NOT_FOUND means the seq is
      // not in the memtables, BLOB_SEQ_NOT_FOUND is the in-memory block wrapper's miss and
      // OUT_OF_RANGE is the builder's explicit "check the reader" sentinel (see
      // tableBuilderMgtSeek / findTargetBlock). Real failures (IO, corruption, OOM) must
      // propagate, not be masked as a reader-side not-found.
      code = tableReaderMgtSeek(pSubMgt->pReaderMgt, seq, pValue, len);
      TSDB_CHECK_CODE(code, lino, _error);
    } else if (code != TSDB_CODE_SUCCESS) {
      TSDB_CHECK_CODE(code, lino, _error);
    }
  }
_error:
  if (code != 0) {
    bseError("vgId:%d failed to get table at line %d since %s", BSE_VGID(pBse), lino, tstrerror(code));
  }
  return code;
}

int32_t bseTableMgtRecoverTable(STableMgt *pMgt, SBseLiveFileInfo *pInfo) {
  int32_t code = 0;
  int32_t lino = 0;
  if (pMgt == NULL) return 0;

  SSubTableMgt *pSubMgt = NULL;

  code = createSubTableMgt(pInfo->timestamp, 0, pMgt, &pSubMgt);
  TSDB_CHECK_CODE(code, lino, _error);

  code = tableBuilderMgtRecover(pSubMgt->pBuilderMgt, 0, NULL, pInfo->size);
  TSDB_CHECK_CODE(code, lino, _error);

_error:
  if (code != 0) {
    bseError("failed to recover table at line %d since %s", lino, tstrerror(code));
  }
  // the sub mgt is dropped on success as well: recovery only truncates the data file back
  // to the committed size, and the sub mgt for this table is rebuilt lazily on first access
  destroySubTableMgt(pSubMgt);
  return code;
}

void bseTableMgtCleanup(void *pMgt) {
  if (pMgt == NULL) return;

  STableMgt *p = (STableMgt *)pMgt;

  void *pIter = taosHashIterate(p->pHashObj, NULL);
  while (pIter) {
    SSubTableMgt **ppSubMgt = pIter;
    destroySubTableMgt(*ppSubMgt);
    pIter = taosHashIterate(p->pHashObj, pIter);
  }

  destroySubTableMgt(p->pCurrTableMgt);

  taosHashCleanup(p->pHashObj);
  taosMemoryFree(p);
}

static int32_t bseCalcNowTimestamp(int8_t precision, int64_t *dst) {
  int64_t nowSec = taosGetTimestampSec();
  int32_t code = 0;
  if (precision == TSDB_TIME_PRECISION_MILLI) {
    nowSec = nowSec * 1000;
  } else if (precision == TSDB_TIME_PRECISION_MICRO) {
    nowSec = nowSec * 1000000l;
  } else if (precision == TSDB_TIME_PRECISION_NANO) {
    nowSec = nowSec * 1000000000l;
  } else {
    bseError("bse invalid time precision:%d", precision);
    return TSDB_CODE_INVALID_PARA;
  }
  *dst = nowSec;
  return code;
}

static int32_t bseShouldSwitchToTable(int64_t nowTimestamp, int64_t timestamp, int8_t precision, int32_t keepDays) {
  if (timestamp == 0) return 1;
  if (keepDays <= 0) return 0;

  int64_t threshold = keepDays * 24 * tsTickPerHour[precision];
  int64_t diff = nowTimestamp - timestamp;

  if (diff < threshold) {
    return 0;
  } else {
    return 1;
  }

  return 0;
}
static int32_t bseTableMgtGetTable(STableMgt *pMgt, SSubTableMgt **ppSubGgt) {
  int32_t code = 0;
  int32_t lino = 0;

  int64_t       startTs = 0;
  SBse         *pBse = pMgt->pBse;
  SSubTableMgt *pSubMgt = pMgt->pCurrTableMgt;

  code = bseCalcNowTimestamp(BSE_TIME_PRECISION(pBse), &startTs);
  TSDB_CHECK_CODE(code, lino, _error);

  if (pSubMgt == NULL) {
    if (pMgt->timestamp != 0) {
      if (!bseShouldSwitchToTable(startTs, pMgt->timestamp, BSE_TIME_PRECISION(pBse), BSE_KEEY_DAYS(pBse))) {
        startTs = pMgt->timestamp;
      }
    }

    // publish under the write lock so concurrent readers see either NULL or the fully
    // built sub mgt, never a half built one
    (void)taosThreadRwlockWrlock(&pBse->rwlock);
    code = createSubTableMgt(startTs, 0, pMgt, &pMgt->pCurrTableMgt);
    (void)taosThreadRwlockUnlock(&pBse->rwlock);
    TSDB_CHECK_CODE(code, lino, _error);

    pSubMgt = pMgt->pCurrTableMgt;
  } else {
    if (bseShouldSwitchToTable(startTs, pSubMgt->pBuilderMgt->timestamp, BSE_TIME_PRECISION(pBse),
                               BSE_KEEY_DAYS(pBse))) {
      // table rotation. the caller (bseCommitBatch) holds pBse->mutex, so the commit chain
      // below must never re-acquire it (calling bseCommit() here would self-deadlock).
      // everything runs under the rwlock write lock: a concurrent reader holding the read
      // lock must never be inside the sub mgt being destroyed.
      // bseTableMgtCommit fills info, but CURRENT only follows a successfully published
      // pending meta (pendingInfo), never this raw prepare result
      SBseLiveFileInfo unusedInfo = {0};
      SBseLiveFileInfo pendingInfo = {0};
      SBseLiveFileInfo preInfo = {0};
      SArray          *pLiveFile = NULL;
      int8_t           moreData = 0;
      int8_t           hasPending = 0;
      int8_t           preHasPending = 0;

      (void)taosThreadMutexLock(&pBse->commitMetaMutex);
      (void)taosThreadRwlockWrlock(&pBse->rwlock);

      // finish a dirty CURRENT or a meta commit prepared by an earlier failed bseCommit
      // before this commit prepares (and overwrites) the same temp meta file
      code = bseCommitInfoFlushDirty(pBse);
      if (code == TSDB_CODE_SUCCESS) {
        code = bseTableMgtPublishPendingMeta(pMgt, &preInfo, &preHasPending);
      }
      if (code == TSDB_CODE_SUCCESS && preHasPending) {
        code = bseTableMgtCommitFinish(pMgt);
        if (code == TSDB_CODE_SUCCESS && !bseSkipCommit(pBse, &preInfo)) {
          code = bseCommitMeta(pBse, &preInfo, &pLiveFile);
          taosArrayDestroy(pLiveFile);
          pLiveFile = NULL;
        }
      }

      while (code == TSDB_CODE_SUCCESS) {
        moreData = 0;
        unusedInfo = (SBseLiveFileInfo){0};
        code = bseTableMgtCommit(pMgt, &unusedInfo, &moreData);
        if (code != TSDB_CODE_SUCCESS) break;

        hasPending = 0;
        pendingInfo = (SBseLiveFileInfo){0};
        code = bseTableMgtPublishPendingMeta(pMgt, &pendingInfo, &hasPending);
        if (code != TSDB_CODE_SUCCESS) break;
        code = bseTableMgtCommitFinish(pMgt);
        if (code != TSDB_CODE_SUCCESS) break;
        if (hasPending && !bseSkipCommit(pBse, &pendingInfo)) {
          code = bseCommitMeta(pBse, &pendingInfo, &pLiveFile);
          taosArrayDestroy(pLiveFile);
          pLiveFile = NULL;
          if (code != TSDB_CODE_SUCCESS) break;
        }
        if (!moreData) break;
      }
      taosArrayDestroy(pLiveFile);

      if (code == TSDB_CODE_SUCCESS) {
        pMgt->pCurrTableMgt = NULL;
        destroySubTableMgt(pSubMgt);
        code = createSubTableMgt(startTs, 0, pMgt, &pMgt->pCurrTableMgt);
      }
      (void)taosThreadRwlockUnlock(&pBse->rwlock);
      (void)taosThreadMutexUnlock(&pBse->commitMetaMutex);
      TSDB_CHECK_CODE(code, lino, _error);
    }

    pSubMgt = pMgt->pCurrTableMgt;
  }

_error:
  if (code != 0) {
    bseError("failed to get sub table at line %d since %s", lino, tstrerror(code));
  } else {
    *ppSubGgt = pSubMgt;
  }

  return code;
}
int32_t bseTableMgtAppend(STableMgt *pMgt, SBseBatch *pBatch) {
  int32_t code = 0;
  int32_t lino = 0;

  SBse         *pBse = pMgt->pBse;
  SSubTableMgt *pSubMgt = NULL;
  code = bseTableMgtGetTable(pMgt, &pSubMgt);
  TSDB_CHECK_CODE(code, lino, _error);

  code = tableBuilderMgtPutBatch(pSubMgt->pBuilderMgt, pBatch);
  TSDB_CHECK_CODE(code, lino, _error);

_error:
  if (code != 0) {
    bseError("failed to append table at line %d since %s", lino, tstrerror(code));
  }
  return code;
}

int32_t bseTableMgtGetLiveFileSet(STableMgt *pMgt, SArray **pList) {
  int32_t code = 0;
  return code;
}

int32_t bseTableMgtCommit(STableMgt *pMgt, SBseLiveFileInfo *pInfo, int8_t *pMoreData) {
  int32_t code = 0;
  int32_t lino = 0;

  if (pMoreData) {
    *pMoreData = 0;
  }

  SSubTableMgt *pSubMgt = pMgt->pCurrTableMgt;
  if (pSubMgt == NULL) {
    bseDebug("nothing to commit table");
    return code;
  }

  code = tableBuilderMgtCommit(pSubMgt->pBuilderMgt, pInfo, pMoreData);
  TSDB_CHECK_CODE(code, lino, _error);
_error:
  if (code != 0) {
    bseError("failed to commit table at line %d since %s", lino, tstrerror(code));
  } else {
    bseDebug("succ to commit bse table");
  }
  return code;
}

int8_t bseTableMgtHasPendingMeta(STableMgt *pMgt) { return (pMgt != NULL && pMgt->pPendingMeta != NULL) ? 1 : 0; }

int32_t bseTableMgtPublishPendingMeta(STableMgt *pMgt, SBseLiveFileInfo *pInfo, int8_t *pHasPending) {
  int32_t code = 0;
  int32_t lino = 0;

  if (pHasPending) {
    *pHasPending = 0;
  }
  if (pMgt == NULL || pMgt->pPendingMeta == NULL) {
    return 0;
  }

  SBTableMeta *pMeta = pMgt->pPendingMeta;
  code = tableMetaCommitPublish(pMeta);
  TSDB_CHECK_CODE(code, lino, _error);

  if (pInfo) {
    *pInfo = pMeta->pendingInfo;
  }
  pMgt->pPendingMeta = NULL;
  if (pHasPending) {
    *pHasPending = 1;
  }

_error:
  if (code != 0) {
    bseError("failed to publish pending table meta since %s", tstrerror(code));
  }
  return code;
}

// phase 3 of a prepared commit: consume the immutable memtable. Must run under the
// pBse->rwlock write lock after the prepared meta was published (or when no meta was
// prepared), so a concurrent reader always finds the data either in the memtable or in
// the live meta file. Takes the builder-mgt lock itself.
int32_t bseTableMgtCommitFinish(STableMgt *pMgt) {
  int32_t code = 0;
  int32_t lino = 0;

  if (pMgt == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  SSubTableMgt *pSubMgt = pMgt->pCurrTableMgt;
  if (pSubMgt == NULL) {
    return code;
  }

  STableBuilderMgt *pBuilderMgt = pSubMgt->pBuilderMgt;
  (void)taosThreadRwlockWrlock(&pBuilderMgt->mutex);
  STableBuilder *pBuilder = pBuilderMgt->p;
  if (pBuilder != NULL) {
    lino = __LINE__;
    code = tableBuilderClearImmuMemTable(pBuilder);
  }
  (void)taosThreadRwlockUnlock(&pBuilderMgt->mutex);
  if (code != 0) {
    bseError("failed to finish table commit at line %d since %s", lino, tstrerror(code));
  }
  return code;
}

int32_t bseTableMgtUpdateLiveFileSet(STableMgt *pMgt, SArray *pLiveFileSet) {
  int32_t code = 0;
  return code;
}

int32_t bseTableMgtSetBlockCacheSize(STableMgt *pMgt, int32_t cap) {
  int32_t code = 0;
  return code;
  // return blockCacheResize(pMgt->pReaderMgt->pBlockCache, cap);
}

int32_t bseTableMgtSetTableCacheSize(STableMgt *pMgt, int32_t cap) {
  int32_t code = 0;
  return code;
  // return tableCacheResize(pMgt->pReaderMgt->pTableCache, cap);
}

int32_t bseTableMgtClear(STableMgt *pMgt) {
  int32_t code = 0;
  int32_t lino = 0;
  if (pMgt == NULL) return 0;

  destroySubTableMgt(pMgt->pCurrTableMgt);
  pMgt->pCurrTableMgt = NULL;
  pMgt->pPendingMeta = NULL;

  void *pIter = taosHashIterate(pMgt->pHashObj, NULL);
  while (pIter) {
    SSubTableMgt **ppSubMgt = pIter;
    destroySubTableMgt(*ppSubMgt);
    pIter = taosHashIterate(pMgt->pHashObj, pIter);
  }
  taosHashClear(pMgt->pHashObj);

_error:
  if (code != 0) {
    bseError("failed to clear table at line %d since %s", lino, tstrerror(code));
  }
  return code;
}

void tableReaderFree(void *pReader) {
  STableReader *p = (STableReader *)pReader;
  if (p != NULL) {
    tableReaderClose(p);
  }
}
void blockFree(void *pBlock) {
  SBlockWithMeta *p = pBlock;
  if (p != NULL) {
    taosMemoryFree(p->pBlock);
    blockWithMetaCleanup(p);
  }
}

int32_t tableReaderMgtInit(STableReaderMgt *pReader, SBse *pBse, int64_t timestamp) {
  int32_t code = 0;
  int32_t lino = 0;

  pReader->pCachedReader = NULL;
  pReader->readerEpoch = 0;
  (void)taosThreadRwlockInit(&pReader->mutex, NULL);

  code = blockCacheOpen(48, blockFree, &pReader->pBlockCache);
  TSDB_CHECK_CODE(code, lino, _error);

  code = tableCacheOpen(32, tableReaderFree, &pReader->pTableCache);
  TSDB_CHECK_CODE(code, lino, _error);

  pReader->pBse = pBse;
  pReader->timestamp = timestamp;

_error:
  if (code != 0) {
    bseError("failed to init table pReaderMgt mgt at line %d since %s", lino, tstrerror(code));
  }
  return code;
}

// int32_t tableReaderMgtClear(STableReaderMgt *pReader) {
//   int32_t code = 0;

//   (void)taosThreadRwlockWrlock(&pReader->mutex);

//   (void)(tableCacheClear(pReader->pTableCache));

//   (void)(blockCacheClear(pReader->pBlockCache));
//   (void)taosThreadRwlockUnlock(&pReader->mutex);

//   return code;
// }

void tableReaderMgtDestroy(STableReaderMgt *pReader) {
  tableReaderClose(pReader->pCachedReader);
  tableCacheClose(pReader->pTableCache);
  blockCacheClose(pReader->pBlockCache);
  (void)taosThreadRwlockDestroy(&pReader->mutex);
}

int32_t tableReaderMgtSeek(STableReaderMgt *pReaderMgt, int64_t seq, uint8_t **pValue, int32_t *len) {
  int32_t code = 0;
  int32_t lino = 0;

  if (pReaderMgt == NULL || pReaderMgt->pBse == NULL) {
    bseError("failed to seek cached reader since %s", tstrerror(TSDB_CODE_INVALID_PARA));
    return TSDB_CODE_INVALID_PARA;
  }
  // A reader owns mutable file positions and buffers; do not share them
  // between lookups without holding the manager's exclusive lock.
  (void)taosThreadRwlockWrlock(&pReaderMgt->mutex);
  int64_t epoch = atomic_load_64(&pReaderMgt->pBse->readerEpoch);
  if (pReaderMgt->pCachedReader != NULL && pReaderMgt->readerEpoch != epoch) {
    tableReaderClose(pReaderMgt->pCachedReader);
    pReaderMgt->pCachedReader = NULL;
  }
  if (pReaderMgt->pCachedReader == NULL) {
    code = tableReaderOpen(pReaderMgt->timestamp, &pReaderMgt->pCachedReader, pReaderMgt);
    TSDB_CHECK_CODE(code, lino, _error);
    pReaderMgt->readerEpoch = epoch;
  }

  code = tableReaderGet(pReaderMgt->pCachedReader, seq, pValue, len);
  TSDB_CHECK_CODE(code, lino, _error);

_error:
  if (code != 0) {
    bseError("failed to seek table pReaderMgt at line %d since %s", lino, tstrerror(code));
    tableReaderClose(pReaderMgt->pCachedReader);
    pReaderMgt->pCachedReader = NULL;
  }
  (void)taosThreadRwlockUnlock(&pReaderMgt->mutex);
  return code;
}

int32_t tableBuilderMgtInit(STableBuilderMgt *pMgt, SBse *pBse, int64_t timestamp) {
  int32_t code = 0;
  int32_t lino = 0;

  (void)taosThreadRwlockInit(&pMgt->mutex, NULL);
  pMgt->pBse = pBse;
  pMgt->timestamp = timestamp;
  return code;
}

int32_t tableBuilderMgtClear(STableBuilderMgt *pMgt) {
  int32_t code = 0;
  int32_t lino = 0;

  (void)taosThreadRwlockWrlock(&pMgt->mutex);
  tableBuilderClose(pMgt->p, 0);
  (void)taosThreadRwlockUnlock(&pMgt->mutex);
  return code;
}

int32_t tableBuilderMgtPutBatch(STableBuilderMgt *pMgt, SBseBatch *pBatch) {
  int32_t code = 0;
  int32_t lino = 0;
  int64_t seq = pBatch->startSeq;

  (void)taosThreadRwlockWrlock(&pMgt->mutex);
  STableBuilder *p = pMgt->p;

  if (p == NULL) {
    code = tableBuilderMgtOpenBuilder(pMgt, seq, &p);
    if (code != 0) {
      TSDB_CHECK_CODE(code, lino, _error);
    }
  }
  if (p->pMemTable == NULL) {
    code = bseMemTableCreate(&p->pMemTable, BSE_BLOCK_SIZE(pMgt->pBse));
    if (code != 0) {
      TSDB_CHECK_CODE(code, lino, _error);
    }

    p->pMemTable->pTableBuilder = p;
  }
  code = tableBuilderPut(p, pBatch);
_error:
  if (code != 0) {
    bseError("failed to put batch to table builder at line %d since %s", lino, tstrerror(code));
  } else {
    bseTrace("succ to put batch to table builder mem %p, imumm table %p", p->pMemTable, p->pImmuMemTable);
  }
  (void)taosThreadRwlockUnlock(&pMgt->mutex);

  return code;
}

int32_t tableBuilderMgtSeek(STableBuilderMgt *pMgt, int64_t seq, uint8_t **pValue, int32_t *len) {
  int32_t        code = 0;
  int32_t        lino = 0;
  STableBuilder *pBuilder = NULL;

  (void)taosThreadRwlockRdlock(&pMgt->mutex);
  pBuilder = pMgt->p;

  if (pBuilder) {
    code = tableBuilderGet(pBuilder, seq, pValue, len);
  } else {
    code = TSDB_CODE_OUT_OF_RANGE;  //  continue to read from reader
  }
  (void)taosThreadRwlockUnlock(&pMgt->mutex);
  return code;
}

int32_t tableBuilderMgtOpenBuilder(STableBuilderMgt *pMgt, int64_t seq, STableBuilder **pBuilder) {
  int32_t code = 0;
  int32_t lino = 0;

  SBse *pBse = pMgt->pBse;

  STableBuilder *p = NULL;

  code = tableBuilderOpen(pMgt->timestamp, &p, pBse);
  TSDB_CHECK_CODE(code, lino, _error);

  p->pTableMeta = pMgt->pMgt->pTableMetaMgt->pTableMeta;
  p->pBuilderMgt = pMgt;
  pMgt->p = p;

  *pBuilder = p;

_error:
  if (code != 0) {
    bseError("failed to open table builder at line %d since %s", __LINE__, tstrerror(code));
  }

  return code;
}

int32_t tableBuilderMgtRecover(STableBuilderMgt *pMgt, int64_t seq, STableBuilder **pBuilder, int64_t size) {
  int32_t        code = 0;
  int32_t        lino = 0;
  STableBuilder *pTable = NULL;

  code = tableBuilderMgtOpenBuilder(pMgt, seq, &pTable);
  TSDB_CHECK_CODE(code, lino, _error);

  if (pTable->offset > size) {
    code = tableBuilderTruncFile(pTable, size);
    TSDB_CHECK_CODE(code, lino, _error);
  }
_error:
  if (code != 0) {
    bseError("failed to open table builder at line %d since %s", lino, tstrerror(code));
  }

  return code;
}
int32_t tableBuilderMgtCommit(STableBuilderMgt *pMgt, SBseLiveFileInfo *pInfo, int8_t *pMoreData) {
  int32_t        code = 0;
  int32_t        lino = 0;
  int64_t        commitSize = 0;
  int8_t         drainOnly = 0;
  STableBuilder *pBuilder = NULL;
  SArray        *pMetaBlock = NULL;

  if (pMoreData) {
    *pMoreData = 0;
  }

  (void)taosThreadRwlockWrlock(&pMgt->mutex);
  pBuilder = pMgt->p;

  if (pBuilder == NULL) {
    // no builder was opened, e.g. the sub mgt was created but no batch was appended yet
    (void)taosThreadRwlockUnlock(&pMgt->mutex);
    return code;
  }

  if (pBuilder->pMemTable == NULL && pBuilder->pImmuMemTable == NULL) {
    // nothing new since the last commit (or a concurrent commit already flushed it)
    (void)taosThreadRwlockUnlock(&pMgt->mutex);
    return code;
  }

  if (pBuilder->pMemTable != NULL && pBuilder->pImmuMemTable != NULL) {
    // a previous commit failed midway and left an unflushed immutable memtable: commit
    // that one first (drain) and leave the active memtable for the next iteration of the
    // caller's commit loop, so its meta is prepared against the already-published meta of
    // this drained batch instead of overwriting its temp file
    drainOnly = 1;
  } else if (pBuilder->pMemTable != NULL) {
    pBuilder->pImmuMemTable = pBuilder->pMemTable;
    pBuilder->pMemTable = NULL;
  }

  // publish the pending immutable memtable: tableBuilderPut checks this flag to keep
  // buffering into the fresh active memtable instead of flushing it (its mutable flush
  // would interleave a block with the commit's phase-2 unlocked fsync window). It only
  // guards the phase-2 window: cleared on phase-2 failure and on phase-2 completion (the
  // immu memtable itself stays readable until bseTableMgtCommitFinish clears it after
  // publish)
  atomic_store_8(&pBuilder->hasImmuMemTable, 1);

  // phase 1 under the write lock: flush the immutable memtable to the data file and capture
  // the committed size. The lock is dropped right after so concurrent puts proceed on the
  // fresh active memtable while the slow fsync + meta prepare runs in phase 2
  code = tableBuilderCommitFlush(pBuilder, &commitSize);
  lino = __LINE__;
  if (code != TSDB_CODE_SUCCESS) {
    atomic_store_8(&pBuilder->hasImmuMemTable, 0);
    (void)taosThreadRwlockUnlock(&pMgt->mutex);
    goto _error;
  }

  code = tableBuilderCollectMeta(pBuilder, &pMetaBlock);
  lino = __LINE__;
  (void)taosThreadRwlockUnlock(&pMgt->mutex);
  if (code != TSDB_CODE_SUCCESS) {
    atomic_store_8(&pBuilder->hasImmuMemTable, 0);
    taosArrayDestroy(pMetaBlock);
    pMetaBlock = NULL;
    goto _error;
  }

  // phase 2 without the builder lock. The builder can not be destroyed meanwhile: the
  // caller of the commit chain holds pBse->rwlock (read for bseCommit, write for
  // rotation), which excludes rotation and bseClear. This only writes and fsyncs the temp
  // meta file; the live meta is published later under pBse->rwlock write together with
  // CURRENT. On failure the immutable memtable stays pending and is retried on the next
  // commit
  code = tableBuilderCommitPrepareMeta(pBuilder, pMetaBlock, commitSize, pInfo);
  lino = __LINE__;
  taosArrayDestroy(pMetaBlock);
  if (code != TSDB_CODE_SUCCESS) {
    // phase 2 is over (no unlocked window left): allow puts to flush their active memtable
    // again. Without this the flag stays set until a later commit succeeds, so on a
    // persistently failing fsync/meta rewrite the active memtable grows without bound
    atomic_store_8(&pBuilder->hasImmuMemTable, 0);
    goto _error;
  }

  // phase 3 (consume the immutable memtable) is deferred to
  // bseTableMgtCommitFinish(), which the caller runs under the pBse->rwlock write lock
  // AFTER publishing the new meta: clearing it here would make reads fall back to the
  // live meta file before the published meta is visible (the reader would see no data).
  if (code == TSDB_CODE_SUCCESS) {
    // phase 2 is over: stop suppressing mutable flushes of the active memtable even if
    // the later publish needs a retry, otherwise a persistently failing publish would
    // leave the flag set and grow the active memtable without bound
    atomic_store_8(&pBuilder->hasImmuMemTable, 0);
    if (drainOnly && pMoreData) {
      *pMoreData = 1;
    }
    bseTrace("succ to commit bse table builder mem %p, immu mem %p", pBuilder->pMemTable, pBuilder->pImmuMemTable);
  }

_error:
  if (code != 0) {
    bseError("failed to commit table builder at line %d since %s", lino, tstrerror(code));
  }
  return code;
}

void tableBuilderMgtDestroy(STableBuilderMgt *pMgt) {
  tableBuilderClose(pMgt->p, 0);
  (void)taosThreadRwlockDestroy(&pMgt->mutex);
}

int32_t tableMetaMgtInit(STableMetaMgt *pMgt, SBse *pBse, int64_t timestamp) {
  int32_t code = 0;
  int32_t lino = 0;
  pMgt->pBse = pBse;

  code = tableMetaOpen(NULL, &pMgt->pTableMeta, pMgt);
  TSDB_CHECK_CODE(code, lino, _error);

  pMgt->timestamp = timestamp;
  pMgt->pTableMeta->timestamp = timestamp;
  pMgt->pTableMeta->pBse = pBse;

_error:
  if (code != 0) {
    bseError("failed to init table meta mgt at line %d since %s", lino, tstrerror(code));
  }
  return code;
}

static void tableMetaMgtDestroy(STableMetaMgt *pMgt) {
  if (pMgt->pTableMeta != NULL) {
    tableMetaClose(pMgt->pTableMeta);
    pMgt->pTableMeta = NULL;
  }
}
