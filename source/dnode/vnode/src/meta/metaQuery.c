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
#include "osAtomic.h"
#include "osTime.h"
#include "tencode.h"
#include "thash.h"
#include "types.h"

void _metaReaderInit(SMetaReader *pReader, void *pVnode, int32_t flags, SStoreMeta *pAPI, int64_t txnId) {
  SMeta *pMeta = ((SVnode *)pVnode)->pMeta;
  metaReaderDoInit(pReader, pMeta, flags, txnId);
  pReader->pAPI = pAPI;
}

void metaReaderDoInit(SMetaReader *pReader, SMeta *pMeta, int32_t flags, int64_t txnId) {
  memset(pReader, 0, sizeof(*pReader));
  pReader->pMeta = pMeta;
  pReader->flags = flags;
  pReader->txnId = txnId;
  if (pReader->pMeta && !(flags & META_READER_NOLOCK)) {
    metaRLock(pMeta);
  }
}

void metaReaderReleaseLock(SMetaReader *pReader) {
  if (pReader->pMeta && !(pReader->flags & META_READER_NOLOCK)) {
    metaULock(pReader->pMeta);
    pReader->flags |= META_READER_NOLOCK;
  }
}

void metaReaderClear(SMetaReader *pReader) {
  if (pReader->pMeta && !(pReader->flags & META_READER_NOLOCK)) {
    metaULock(pReader->pMeta);
  }
  tFreeSSeriesWrapper(&pReader->me.series);
  tFreeVtableReferenceExt(&pReader->me.referenceExt);
  tDecoderClear(&pReader->coder);
  tdbFree(pReader->pBuf);
  pReader->pBuf = NULL;
}

// Decode the table.db entry already loaded into pReader->pBuf (by a previous
// tdbTbGet) into pReader->me. Shared by metaGetTableEntryByVersion and the
// typeMask pre-filter path in metaTbCursorNext, so a matched record is decoded
// exactly once.
static int32_t metaDecodeLoadedTableEntry(SMetaReader *pReader) {
  // decode the entry
  tFreeSSeriesWrapper(&pReader->me.series);
  tFreeVtableReferenceExt(&pReader->me.referenceExt);
  // The bit-5 tag trailer is optional: a record without it must leave the tag fields
  // zeroed. Otherwise the reader keeps stale decoder-pool pointers from the previously
  // decoded entry, and cursor reuse shows phantom tags on tag-less tables.
  pReader->me.ntbEntry.schemaTag.nCols = 0;
  pReader->me.ntbEntry.schemaTag.version = 0;
  pReader->me.ntbEntry.schemaTag.pSchema = NULL;
  pReader->me.ntbEntry.pTags = NULL;
  tDecoderClear(&pReader->coder);
  tDecoderInit(&pReader->coder, pReader->pBuf, pReader->szBuf);

  int32_t code = metaDecodeEntry(&pReader->coder, &pReader->me);
  if (code) {
    tDecoderClear(&pReader->coder);
    return code;
  }
  // taosMemoryFreeClear(pReader->me.colCmpr.pColCmpr);

  return 0;
}

int metaGetTableEntryByVersion(SMetaReader *pReader, int64_t version, tb_uid_t uid) {
  int32_t  code = 0;
  SMeta   *pMeta = pReader->pMeta;
  STbDbKey tbDbKey = {.version = version, .uid = uid};

  // query table.db
  if ((code = tdbTbGet(pMeta->pTbDb, &tbDbKey, sizeof(tbDbKey), &pReader->pBuf, &pReader->szBuf)) < 0) {
    return terrno = (TSDB_CODE_NOT_FOUND == code ? TSDB_CODE_PAR_TABLE_NOT_EXIST : code);
  }

  return metaDecodeLoadedTableEntry(pReader);
}

/*
 * Cheap header-only type peek for cursor pre-filtering: load the table.db entry
 * into the reader's reusable buffer (pReader->pBuf) and decode only
 * {version, type, uid} without materializing schemas/refs/tags. On a match the
 * caller keeps the buffer and full-decodes it with metaDecodeLoadedTableEntry,
 * avoiding a second B-tree lookup; on a mismatch the caller frees the buffer.
 * Mirrors metaRebuildVTableStats in metaOpen.c.
 */
static int32_t metaPeekTableEntryType(SMetaReader *pReader, int64_t version, tb_uid_t uid, ETableType *pType) {
  SMeta   *pMeta = pReader->pMeta;
  STbDbKey tbDbKey = {.version = version, .uid = uid};
  SDecoder dc = {0};
  SMetaEntry me = {0};
  int32_t  code = 0;

  code = tdbTbGet(pMeta->pTbDb, &tbDbKey, sizeof(tbDbKey), &pReader->pBuf, &pReader->szBuf);
  if (code < 0) {
    return terrno = (TSDB_CODE_NOT_FOUND == code ? TSDB_CODE_PAR_TABLE_NOT_EXIST : code);
  }

  tDecoderInit(&dc, (uint8_t *)pReader->pBuf, pReader->szBuf);
  code = metaDecodeEntryImpl(&dc, &me, true);
  tDecoderClear(&dc);

  if (code == TSDB_CODE_SUCCESS) {
    *pType = (ETableType)me.type;
  }
  return code;
}

bool metaIsTableExist(void *pVnode, tb_uid_t uid) {
  SVnode *pVnodeObj = pVnode;
  metaRLock(pVnodeObj->pMeta);  // query uid.idx

  if (tdbTbGet(pVnodeObj->pMeta->pUidIdx, &uid, sizeof(uid), NULL, NULL) < 0) {
    metaULock(pVnodeObj->pMeta);
    return false;
  }

  // batch meta txn: check txn.idx for PRE_CREATE entries (invisible to external readers)
  if (metaHasPendingTxnEntries(pVnodeObj->pMeta)) {
    void   *pTxnVal = NULL;
    int32_t txnValLen = 0;
    if (tdbTbGet(pVnodeObj->pMeta->pTxnIdx, &uid, sizeof(uid), &pTxnVal, &txnValLen) == 0) {
      STxnIdxVal txnVal = *(const STxnIdxVal *)pTxnVal;
      if (txnVal.txnStatus == META_TXN_PRE_CREATE) {
        // Check if txn is committed  ->  table exists
        int8_t finalStatus = metaGetTxnMetaStatus(pVnodeObj->pMeta, txnVal.txnId);
        if (finalStatus != TXN_META_COMMITTED) {
          tdbFree(pTxnVal);
          metaULock(pVnodeObj->pMeta);
          return false;
        }
      }
      // Check if txn is committed + PRE_DROP  ->  table doesn't exist
      if (txnVal.txnStatus == META_TXN_PRE_DROP) {
        int8_t finalStatus = metaGetTxnMetaStatus(pVnodeObj->pMeta, txnVal.txnId);
        if (finalStatus == TXN_META_COMMITTED) {
          tdbFree(pTxnVal);
          metaULock(pVnodeObj->pMeta);
          return false;
        }
      }
      tdbFree(pTxnVal);
    }
  }  // metaHasPendingTxnEntries

  metaULock(pVnodeObj->pMeta);
  return true;
}

// batch meta txn: a table the reader's OWN txn has dropped (PRE_DROP, not committed yet) no longer exists for
// that reader (read your own writes), exactly as the cursor scan already treats it. Every other reader keeps
// seeing it until COMMIT. The "committed PRE_DROP" case is handled by each caller's finalized-txn check.
static FORCE_INLINE bool metaIsDroppedByOwnTxn(const SMetaReader *pReader) {
  return pReader->txnId != 0 && pReader->txnId == pReader->me.txnId && pReader->me.txnStatus == META_TXN_PRE_DROP;
}

// batch meta txn: what the reader may see of the entry it has just loaded into pReader->me. The single place that
// holds the visibility rules; every by-uid entry getter ends here, so they cannot drift apart again.
//   - txn already COMMITTED (the vacuum has not normalised the entry yet): PRE_DROP is gone, the rest is visible
//   - PRE_CREATE: invisible once ROLLEDBACK, and to every reader but the creating txn (snapshot isolation);
//     the creating txn reads its own write
//   - PRE_DROP by the reader's own txn: gone for it, still visible to everyone else until COMMIT
//   - PRE_ALTER: every reader but the altering txn is redirected to the pre-txn version (txnOrigVer)
static int32_t metaApplyTxnVisibility(SMetaReader *pReader, tb_uid_t uid) {
  int8_t finalStatus = metaGetTxnMetaStatus(pReader->pMeta, pReader->me.txnId);  // NONE when me.txnId == 0
  if (finalStatus == TXN_META_COMMITTED) {
    return pReader->me.txnStatus == META_TXN_PRE_DROP ? (terrno = TSDB_CODE_PAR_TABLE_NOT_EXIST) : 0;
  }

  if (pReader->me.txnStatus == META_TXN_PRE_CREATE) {
    if (finalStatus == TXN_META_ROLLEDBACK || pReader->txnId == 0 || pReader->txnId != pReader->me.txnId) {
      return terrno = TSDB_CODE_PAR_TABLE_NOT_EXIST;
    }
  }

  // a ROLLEDBACK txn restored the table (the vacuum has not normalised the entry yet): its PRE_DROP is void
  if (finalStatus != TXN_META_ROLLEDBACK && metaIsDroppedByOwnTxn(pReader)) {
    return terrno = TSDB_CODE_PAR_TABLE_NOT_EXIST;
  }

  if (pReader->me.txnStatus == META_TXN_PRE_ALTER && pReader->me.txnOrigVer > 0 &&
      (pReader->txnId == 0 || pReader->txnId != pReader->me.txnId)) {
    tDecoderClear(&pReader->coder);
    int32_t code = metaGetTableEntryByVersion(pReader, pReader->me.txnOrigVer, uid);
    if (code) return terrno = code;
  }

  return 0;
}

int metaReaderGetTableEntryByUid(SMetaReader *pReader, tb_uid_t uid) {
  SMeta  *pMeta = pReader->pMeta;
  int64_t version1;

  // query uid.idx
  int code = tdbTbGet(pMeta->pUidIdx, &uid, sizeof(uid), &pReader->pBuf, &pReader->szBuf);
  if (code < 0) {
    return terrno = (TSDB_CODE_NOT_FOUND == code ? TSDB_CODE_PAR_TABLE_NOT_EXIST : code);
  }

  version1 = ((SUidIdxVal *)pReader->pBuf)[0].version;
  code = metaGetTableEntryByVersion(pReader, version1, uid);
  if (code) return terrno = code;

  return metaApplyTxnVisibility(pReader, uid);
}

static int32_t metaScanTableVersions(SMeta *pMeta, int64_t version, SHashObj *pVersions, int32_t remaining) {
  const int32_t scanBatchSize = 128;
  STbDbKey resume = {.version = version, .uid = INT64_MAX};
  bool resumed = false;
  int32_t code = 0;
  while (remaining > 0) {
    TBC *pCur = NULL;
    metaRLock(pMeta);
    code = tdbTbcOpen(pMeta->pTbDb, &pCur, NULL);
    int32_t comparison = 0;
    if (code == 0) code = tdbTbcMoveTo(pCur, &resume, sizeof(resume), &comparison);
    for (int32_t step = 0; code == 0 && step < scanBatchSize && remaining > 0; ++step) {
      const void *pKey = NULL;
      int32_t keyLen = 0;
      code = tdbTbcGet(pCur, &pKey, &keyLen, NULL, NULL);
      if (code == TSDB_CODE_FAILED) code = TSDB_CODE_PAR_TABLE_NOT_EXIST;
      if (code != 0) break;
      if (keyLen != sizeof(STbDbKey)) {
        code = TSDB_CODE_FILE_CORRUPTED;
        break;
      }
      STbDbKey key = {0};
      memcpy(&key, pKey, sizeof(key));
      if (key.version <= version &&
          (!resumed || key.version < resume.version || (key.version == resume.version && key.uid < resume.uid))) {
        int64_t *pVersion = taosHashGet(pVersions, &key.uid, sizeof(key.uid));
        if (pVersion != NULL && *pVersion == -1) {
          *pVersion = key.version;
          --remaining;
        }
      }
      resume = key;
      resumed = true;
      if (remaining > 0) code = tdbTbcMoveToPrev(pCur);
    }
    tdbTbcClose(pCur);
    metaULock(pMeta);
    if (code != 0) break;
  }
  return code;
}

static int32_t metaGetTableVersionsImpl(SMeta *pMeta, int64_t version, SHashObj *pVersions, bool allowMissing) {
  if (version < 0 || pVersions == NULL) return TSDB_CODE_INVALID_PARA;
  const int32_t lookupBatchSize = 128;
  int32_t remaining = 0;
  int32_t count = 0;
  int32_t code = 0;
  void *pLatest = NULL;
  int32_t latestLen = 0;
  if (taosHashGetSize(pVersions) == 0) return TSDB_CODE_SUCCESS;
  metaRLock(pMeta);
  int64_t *pVersion = taosHashIterate(pVersions, NULL);
  while (pVersion != NULL) {
    tb_uid_t uid = 0;
    memcpy(&uid, taosHashGetKey(pVersion, NULL), sizeof(uid));
    code = tdbTbGet(pMeta->pUidIdx, &uid, sizeof(uid), &pLatest, &latestLen);
    if (code == TSDB_CODE_NOT_FOUND && allowMissing) {
      *pVersion = -2;
      code = 0;
      goto next;
    }
    if (code != 0) break;
    if (latestLen != sizeof(SUidIdxVal)) {
      code = TSDB_CODE_FILE_CORRUPTED;
      break;
    }
    *pVersion = TMIN(((SUidIdxVal *)pLatest)->version, version);
    tdbFree(pLatest);
    pLatest = NULL;
    STbDbKey key = {.version = *pVersion, .uid = uid};
    code = tdbTbGet(pMeta->pTbDb, &key, sizeof(key), NULL, NULL);
    if (code == TSDB_CODE_NOT_FOUND) {
      *pVersion = -1;
      ++remaining;
      code = 0;
    }
    if (code != 0) break;
next:
    pVersion = taosHashIterate(pVersions, pVersion);
    if (++count % lookupBatchSize == 0) {
      metaULock(pMeta);
      metaRLock(pMeta);
    }
  }
  if (pVersion != NULL) taosHashCancelIterate(pVersions, pVersion);
  metaULock(pMeta);
  tdbFree(pLatest);
  if (code == TSDB_CODE_NOT_FOUND) code = TSDB_CODE_PAR_TABLE_NOT_EXIST;
  if (code == 0 && remaining > 0) code = metaScanTableVersions(pMeta, version, pVersions, remaining);
  if (allowMissing && code == TSDB_CODE_PAR_TABLE_NOT_EXIST) code = TSDB_CODE_SUCCESS;
  return code;
}

int32_t metaGetTableVersions(SMeta *pMeta, int64_t version, SHashObj *pVersions) {
  return metaGetTableVersionsImpl(pMeta, version, pVersions, false);
}

int32_t metaGetTableVersionsAllowMissing(SMeta *pMeta, int64_t version, SHashObj *pVersions) {
  return metaGetTableVersionsImpl(pMeta, version, pVersions, true);
}

int32_t metaGetTableVersionHistory(SMeta *pMeta, int64_t minVersion, int64_t maxVersion, SHashObj *pVersions) {
  if (minVersion < 0 || maxVersion < minVersion || pVersions == NULL) return TSDB_CODE_INVALID_PARA;
  const int32_t scanBatchSize = 128;
  STbDbKey resume = {.version = maxVersion, .uid = INT64_MAX};
  int32_t remaining = taosHashGetSize(pVersions);
  bool resumed = false;
  int32_t code = 0;
  while (remaining > 0) {
    TBC *pCur = NULL;
    metaRLock(pMeta);
    code = tdbTbcOpen(pMeta->pTbDb, &pCur, NULL);
    int32_t comparison = 0;
    if (code == 0) code = tdbTbcMoveTo(pCur, &resume, sizeof(resume), &comparison);
    for (int32_t step = 0; code == 0 && step < scanBatchSize && remaining > 0; ++step) {
      const void *pKey = NULL;
      int32_t keyLen = 0;
      code = tdbTbcGet(pCur, &pKey, &keyLen, NULL, NULL);
      if (code == TSDB_CODE_FAILED) code = TSDB_CODE_PAR_TABLE_NOT_EXIST;
      if (code != 0) break;
      if (keyLen != sizeof(STbDbKey)) {
        code = TSDB_CODE_FILE_CORRUPTED;
        break;
      }
      STbDbKey key = {0};
      memcpy(&key, pKey, sizeof(key));
      if (key.version <= maxVersion &&
          (!resumed || key.version < resume.version || (key.version == resume.version && key.uid < resume.uid))) {
        SArray **ppHistory = taosHashGet(pVersions, &key.uid, sizeof(key.uid));
        if (ppHistory != NULL) {
          const int64_t *pOldest = taosArrayGetLast(*ppHistory);
          if (pOldest == NULL || *pOldest > minVersion) {
            if (taosArrayPush(*ppHistory, &key.version) == NULL) {
              code = terrno;
              break;
            }
            if (key.version <= minVersion) --remaining;
          }
        }
      }
      resume = key;
      resumed = true;
      if (remaining > 0) code = tdbTbcMoveToPrev(pCur);
    }
    tdbTbcClose(pCur);
    metaULock(pMeta);
    if (code != 0) break;
  }
  return code == TSDB_CODE_PAR_TABLE_NOT_EXIST ? TSDB_CODE_SUCCESS : code;
}

static int32_t getUidVersion(SMetaReader *pReader, int64_t *version, tb_uid_t uid) {
  int32_t code = 0;
  SMeta *pMeta = pReader->pMeta;
  void* pKey = NULL;
  int   kLen = 0;

  TBC* pCur = NULL;
  code = tdbTbcOpen(pMeta->pTbDb, (TBC**)&pCur, NULL);
  if (code != 0) {
    return TAOS_GET_TERRNO(code);
  }
  STbDbKey key = {.version = *version, .uid = INT64_MAX};
  int      c = 0;
  code = tdbTbcMoveTo(pCur, &key, sizeof(key), &c);
  if (code != 0) {
    goto END;
  }

  void   *tKey = NULL;
  code = tdbTbcGet(pCur, (const void**)&tKey, &kLen, NULL, NULL);
  if (code != 0) {
    goto END;
  }
  STbDbKey* tmp = (STbDbKey*)tKey;
  if (tmp->uid == uid && tmp->version <= *version) {
    *version = tmp->version;
    goto END;
  }

  while (1) {
    int32_t ret = tdbTbcPrev(pCur, &pKey, &kLen, NULL, NULL);
    if (ret < 0) break;

    STbDbKey* tmp = (STbDbKey*)pKey;
    if (tmp->uid == uid && tmp->version <= *version) {
      *version = tmp->version;
      goto END;
    }
  }
  code = TSDB_CODE_NOT_FOUND;
  metaError("%s uid:%" PRId64 " version:%" PRId64 " not found", __func__, uid, *version);
END:
  tdbFree(pKey);
  tdbTbcClose(pCur);
  return code;
}

// get table entry according to the latest version number that is less than or equal to version and uid, if version < 0, get latest version
int metaReaderGetTableEntryByVersionUid(SMetaReader *pReader, int64_t version, tb_uid_t uid) {
  if (version < 0) {
    return metaReaderGetTableEntryByUid(pReader, uid);
  }
  SMeta *pMeta = pReader->pMeta;

  SMetaInfo info;
  int32_t   code = metaGetInfo(pMeta, uid, &info, pReader);
  if (TSDB_CODE_SUCCESS != code) {
    return terrno = (TSDB_CODE_NOT_FOUND == code ? TSDB_CODE_PAR_TABLE_NOT_EXIST : code);
  }
  if (info.version <= version) {
    version = info.version;
  }
  // Bulk SET TAG records share a WAL version. Probe the exact entry before
  // scanning older records, even when a newer batch has already been applied.
  code = metaGetTableEntryByVersion(pReader, version, uid);
  if (code == TSDB_CODE_PAR_TABLE_NOT_EXIST && info.version > version) {
    if (getUidVersion(pReader, &version, uid) != 0) {
      version = -1;
    }
    code = metaGetTableEntryByVersion(pReader, version, uid);
  }
  if (code) return terrno = code;

  return metaApplyTxnVisibility(pReader, uid);
}

int metaReaderGetTableEntryByUidCache(SMetaReader *pReader, tb_uid_t uid) {
  SMeta *pMeta = pReader->pMeta;

  SMetaInfo info;
  int32_t   code = metaGetInfo(pMeta, uid, &info, pReader);
  if (TSDB_CODE_SUCCESS != code) {
    return terrno = (TSDB_CODE_NOT_FOUND == code ? TSDB_CODE_PAR_TABLE_NOT_EXIST : code);
  }

  code = metaGetTableEntryByVersion(pReader, info.version, uid);
  if (code) return terrno = code;

  return metaApplyTxnVisibility(pReader, uid);
}

int metaGetTableEntryByVersionName(SMetaReader *pReader, int64_t version, const char *name) {
  SMeta   *pMeta = pReader->pMeta;
  tb_uid_t uid;

  // query name.idx. Only "no such name" is the not-found verdict, the same rule
  // the uid readers apply; an IO, corruption or OOM error keeps its own code so a
  // caller can tell a transient read failure from a missing table.
  int32_t code = tdbTbGet(pMeta->pNameIdx, name, strlen(name) + 1, &pReader->pBuf, &pReader->szBuf);
  if (code < 0) {
    return terrno = (TSDB_CODE_NOT_FOUND == code) ? TSDB_CODE_PAR_TABLE_NOT_EXIST : code;
  }

  uid = *(tb_uid_t *)pReader->pBuf;
  // PRE_CREATE filtering is handled inside metaReaderGetTableEntryByVersionUid
  return metaReaderGetTableEntryByVersionUid(pReader, version, uid);
}

int metaGetTableEntryByName(SMetaReader *pReader, const char *name) {
  return metaGetTableEntryByVersionName(pReader, -1, name);
}

tb_uid_t metaGetTableEntryUidByName(SMeta *pMeta, const char *name) {
  void    *pData = NULL;
  int      nData = 0;
  tb_uid_t uid = 0;

  metaRLock(pMeta);

  if (tdbTbGet(pMeta->pNameIdx, name, strlen(name) + 1, &pData, &nData) == 0) {
    uid = *(tb_uid_t *)pData;
    tdbFree(pData);
  }

  metaULock(pMeta);

  return uid;
}

int metaGetTableNameByUid(void *pVnode, uint64_t uid, char *tbName, int64_t txnId) {
  int         code = 0;
  SMetaReader mr = {0};
  metaReaderDoInit(&mr, ((SVnode *)pVnode)->pMeta, META_READER_LOCK, txnId);
  code = metaReaderGetTableEntryByUid(&mr, uid);
  if (code < 0) {
    metaReaderClear(&mr);
    return code;
  }

  STR_TO_VARSTR(tbName, mr.me.name);
  metaReaderClear(&mr);

  return 0;
}

int metaGetTableSzNameByUid(void *meta, uint64_t uid, char *tbName) {
  int         code = 0;
  SMetaReader mr = {0};
  metaReaderDoInit(&mr, (SMeta *)meta, META_READER_LOCK, 0);
  code = metaReaderGetTableEntryByUid(&mr, uid);
  if (code < 0) {
    metaReaderClear(&mr);
    return code;
  }
  tstrncpy(tbName, mr.me.name, TSDB_TABLE_NAME_LEN);
  metaReaderClear(&mr);

  return 0;
}

int metaGetTableUidByName(void *pVnode, char *tbName, uint64_t *uid, int64_t txnId) {
  int         code = 0;
  SMetaReader mr = {0};
  metaReaderDoInit(&mr, ((SVnode *)pVnode)->pMeta, META_READER_LOCK, txnId);

  SMetaReader *pReader = &mr;

  // query name.idx
  if (tdbTbGet(((SMeta *)pReader->pMeta)->pNameIdx, tbName, strlen(tbName) + 1, &pReader->pBuf, &pReader->szBuf) < 0) {
    metaReaderClear(&mr);
    return terrno = TSDB_CODE_TDB_TABLE_NOT_EXIST;
  }

  *uid = *(tb_uid_t *)pReader->pBuf;

  metaReaderClear(&mr);

  return 0;
}

int32_t metaGetTableUidsByNames(void *pVnode, const SArray *pTbNames, SArray *pUids, int64_t txnId) {
  int32_t            code = TSDB_CODE_SUCCESS;
  int32_t            numOfNames = 0;
  STdbTbBatchGetArg *pArgs = NULL;
  SMeta             *pMeta = ((SVnode *)pVnode)->pMeta;

  TAOS_UNUSED(txnId);
  if (NULL == pTbNames || NULL == pUids) {
    return TSDB_CODE_INVALID_PARA;
  }

  numOfNames = taosArrayGetSize(pTbNames);
  if (numOfNames == 0) {
    return TSDB_CODE_SUCCESS;
  }

  pArgs = taosMemoryCalloc(numOfNames, sizeof(*pArgs));
  if (NULL == pArgs) {
    return terrno;
  }

  for (int32_t i = 0; i < numOfNames; ++i) {
    char *name = taosArrayGetP(pTbNames, i);
    if (NULL == name) {
      code = TSDB_CODE_INVALID_PARA;
      goto _exit;
    }
    pArgs[i].pKey = name;
    pArgs[i].kLen = (int32_t)strlen(name) + 1;
  }

  metaRLock(pMeta);
  code = tdbTbGetBatch(pMeta->pNameIdx, pArgs, numOfNames);
  metaULock(pMeta);
  if (code != TSDB_CODE_SUCCESS) {
    goto _exit;
  }

  for (int32_t i = 0; i < numOfNames; ++i) {
    uint64_t uid = 0;
    if (pArgs[i].code == TSDB_CODE_SUCCESS) {
      if (pArgs[i].vLen != sizeof(uid)) {
        code = TSDB_CODE_INVALID_DATA_FMT;
        goto _exit;
      }
      uid = *(uint64_t *)pArgs[i].pVal;
    }

    if (NULL == taosArrayPush(pUids, &uid)) {
      code = terrno;
      goto _exit;
    }
  }

_exit:
  for (int32_t i = 0; i < numOfNames; ++i) {
    tdbFree(pArgs[i].pVal);
  }
  taosMemoryFree(pArgs);
  return code;
}

static void metaSetTableBatchInfo(SMetaTableBatchInfo *pInfo, const SMetaEntry *pEntry) {
  pInfo->type = pEntry->type;
  if (pEntry->type == TSDB_CHILD_TABLE || pEntry->type == TSDB_VIRTUAL_CHILD_TABLE) {
    pInfo->suid = pEntry->ctbEntry.suid;
  } else if (pEntry->type == TSDB_SUPER_TABLE) {
    pInfo->suid = pEntry->uid;
  } else {
    pInfo->suid = 0;
  }
}

static int32_t metaDecodeTableBatchInfo(SMeta *pMeta, const STdbTbBatchGetArg *pArg, SMetaTableBatchInfo *pInfo,
                                        int64_t txnId, bool checkTxn, bool *pNeedOldVersion) {
  SDecoder   decoder = {0};
  SMetaEntry entry = {0};
  int32_t    code = TSDB_CODE_SUCCESS;

  if (pArg->code != TSDB_CODE_SUCCESS) {
    return TSDB_CODE_PAR_TABLE_NOT_EXIST;
  }

  tDecoderInit(&decoder, pArg->pVal, pArg->vLen);
  code = metaDecodeEntry(&decoder, &entry);
  if (code == TSDB_CODE_SUCCESS) {
    metaSetTableBatchInfo(pInfo, &entry);
    if (checkTxn && entry.txnId != 0) {
      int8_t finalStatus = metaGetTxnMetaStatus(pMeta, entry.txnId);
      if (finalStatus == TXN_META_COMMITTED) {
        if (entry.txnStatus == META_TXN_PRE_DROP) {
          code = TSDB_CODE_PAR_TABLE_NOT_EXIST;
        }
      } else if (entry.txnStatus == META_TXN_PRE_CREATE) {
        if (finalStatus == TXN_META_ROLLEDBACK || txnId == 0 || txnId != entry.txnId) {
          code = TSDB_CODE_PAR_TABLE_NOT_EXIST;
        }
      } else if (entry.txnStatus == META_TXN_PRE_ALTER && entry.txnOrigVer > 0 &&
                 (txnId == 0 || txnId != entry.txnId)) {
        *pNeedOldVersion = true;
      }
    }
  }

  tFreeSSeriesWrapper(&entry.series);

  tFreeVtableReferenceExt(&entry.referenceExt);
  tDecoderClear(&decoder);
  return code;
}

int32_t metaGetTableInfosByNames(void *pVnode, const SArray *pTbNames, SArray *pInfos, int64_t txnId) {
  int32_t            code = TSDB_CODE_SUCCESS;
  int32_t            numOfNames = 0;
  STdbTbBatchGetArg *pNameArgs = NULL;
  STdbTbBatchGetArg *pUidArgs = NULL;
  STdbTbBatchGetArg *pTableArgs = NULL;
  STdbTbBatchGetArg *pOldTableArgs = NULL;
  STbDbKey          *pTableKeys = NULL;
  STbDbKey          *pOldTableKeys = NULL;
  bool               hasOldVersion = false;
  SMeta             *pMeta = ((SVnode *)pVnode)->pMeta;

  if (NULL == pTbNames || NULL == pInfos) {
    return TSDB_CODE_INVALID_PARA;
  }

  numOfNames = taosArrayGetSize(pTbNames);
  if (numOfNames == 0) {
    return TSDB_CODE_SUCCESS;
  }

  pNameArgs = taosMemoryCalloc(numOfNames, sizeof(*pNameArgs));
  pUidArgs = taosMemoryCalloc(numOfNames, sizeof(*pUidArgs));
  pTableArgs = taosMemoryCalloc(numOfNames, sizeof(*pTableArgs));
  pOldTableArgs = taosMemoryCalloc(numOfNames, sizeof(*pOldTableArgs));
  pTableKeys = taosMemoryCalloc(numOfNames, sizeof(*pTableKeys));
  pOldTableKeys = taosMemoryCalloc(numOfNames, sizeof(*pOldTableKeys));
  if (NULL == pNameArgs || NULL == pUidArgs || NULL == pTableArgs || NULL == pOldTableArgs || NULL == pTableKeys ||
      NULL == pOldTableKeys) {
    code = terrno;
    goto _exit;
  }

  for (int32_t i = 0; i < numOfNames; ++i) {
    SMetaTableBatchInfo info = {.type = TSDB_TABLE_MAX, .code = TSDB_CODE_PAR_TABLE_NOT_EXIST};
    char               *name = taosArrayGetP(pTbNames, i);
    if (NULL == name) {
      info.code = TSDB_CODE_INVALID_PARA;
    } else {
      pNameArgs[i].pKey = name;
      pNameArgs[i].kLen = (int32_t)strlen(name) + 1;
    }
    if (NULL == taosArrayPush(pInfos, &info)) {
      code = terrno;
      goto _exit;
    }
  }

  metaRLock(pMeta);
  code = tdbTbGetBatch(pMeta->pNameIdx, pNameArgs, numOfNames);
  if (code != TSDB_CODE_SUCCESS) {
    goto _unlock;
  }

  for (int32_t i = 0; i < numOfNames; ++i) {
    SMetaTableBatchInfo *pInfo = taosArrayGet(pInfos, i);
    if (NULL == pInfo || pNameArgs[i].code != TSDB_CODE_SUCCESS || pNameArgs[i].vLen != sizeof(pInfo->uid)) {
      continue;
    }
    memcpy(&pInfo->uid, pNameArgs[i].pVal, sizeof(pInfo->uid));
    pUidArgs[i].pKey = &pInfo->uid;
    pUidArgs[i].kLen = sizeof(pInfo->uid);
  }

  code = tdbTbGetBatch(pMeta->pUidIdx, pUidArgs, numOfNames);
  if (code != TSDB_CODE_SUCCESS) {
    goto _unlock;
  }

  for (int32_t i = 0; i < numOfNames; ++i) {
    SMetaTableBatchInfo *pInfo = taosArrayGet(pInfos, i);
    SUidIdxVal           uidInfo = {0};
    if (NULL == pInfo || pNameArgs[i].code != TSDB_CODE_SUCCESS || pUidArgs[i].code != TSDB_CODE_SUCCESS ||
        pUidArgs[i].vLen != sizeof(uidInfo)) {
      continue;
    }
    memcpy(&uidInfo, pUidArgs[i].pVal, sizeof(uidInfo));
    pTableKeys[i] = (STbDbKey){.version = uidInfo.version, .uid = pInfo->uid};
    pTableArgs[i].pKey = &pTableKeys[i];
    pTableArgs[i].kLen = sizeof(pTableKeys[i]);
  }

  code = tdbTbGetBatch(pMeta->pTbDb, pTableArgs, numOfNames);
  if (code != TSDB_CODE_SUCCESS) {
    goto _unlock;
  }

  for (int32_t i = 0; i < numOfNames; ++i) {
    SMetaTableBatchInfo *pInfo = taosArrayGet(pInfos, i);
    bool                 needOldVersion = false;
    if (NULL == pInfo || pNameArgs[i].code != TSDB_CODE_SUCCESS || pUidArgs[i].code != TSDB_CODE_SUCCESS) {
      continue;
    }
    pInfo->code = metaDecodeTableBatchInfo(pMeta, &pTableArgs[i], pInfo, txnId, true, &needOldVersion);
    if (pInfo->code == TSDB_CODE_SUCCESS && needOldVersion) {
      SDecoder   decoder = {0};
      SMetaEntry entry = {0};
      tDecoderInit(&decoder, pTableArgs[i].pVal, pTableArgs[i].vLen);
      code = metaDecodeEntry(&decoder, &entry);
      if (code == TSDB_CODE_SUCCESS) {
        pOldTableKeys[i] = (STbDbKey){.version = entry.txnOrigVer, .uid = pInfo->uid};
        pOldTableArgs[i].pKey = &pOldTableKeys[i];
        pOldTableArgs[i].kLen = sizeof(pOldTableKeys[i]);
        hasOldVersion = true;
      } else {
        pInfo->code = code;
      }
      tFreeSSeriesWrapper(&entry.series);
      tFreeVtableReferenceExt(&entry.referenceExt);
      tDecoderClear(&decoder);
    }
  }

  if (hasOldVersion) {
    code = tdbTbGetBatch(pMeta->pTbDb, pOldTableArgs, numOfNames);
    if (code != TSDB_CODE_SUCCESS) {
      goto _unlock;
    }

    for (int32_t i = 0; i < numOfNames; ++i) {
      SMetaTableBatchInfo *pInfo = taosArrayGet(pInfos, i);
      bool                 unused = false;
      if (NULL == pInfo || NULL == pOldTableArgs[i].pKey) {
        continue;
      }
      pInfo->code = metaDecodeTableBatchInfo(pMeta, &pOldTableArgs[i], pInfo, txnId, false, &unused);
    }
  }

_unlock:
  metaULock(pMeta);
_exit:
  for (int32_t i = 0; i < numOfNames; ++i) {
    if (NULL != pNameArgs) {
      tdbFree(pNameArgs[i].pVal);
    }
    if (NULL != pUidArgs) {
      tdbFree(pUidArgs[i].pVal);
    }
    if (NULL != pTableArgs) {
      tdbFree(pTableArgs[i].pVal);
    }
    if (NULL != pOldTableArgs) {
      tdbFree(pOldTableArgs[i].pVal);
    }
  }
  taosMemoryFree(pNameArgs);
  taosMemoryFree(pUidArgs);
  taosMemoryFree(pTableArgs);
  taosMemoryFree(pOldTableArgs);
  taosMemoryFree(pTableKeys);
  taosMemoryFree(pOldTableKeys);
  return code;
}

int metaGetTableTypeSuidByName(void *pVnode, char *tbName, ETableType *tbType, uint64_t *suid, int64_t txnId) {
  int         code = 0;
  SMetaReader mr = {0};
  metaReaderDoInit(&mr, ((SVnode *)pVnode)->pMeta, META_READER_LOCK, txnId);

  code = metaGetTableEntryByName(&mr, tbName);
  if (code == 0) *tbType = mr.me.type;
  if (TSDB_CHILD_TABLE == mr.me.type || TSDB_VIRTUAL_CHILD_TABLE == mr.me.type) {
    *suid = mr.me.ctbEntry.suid;
  } else if (TSDB_SUPER_TABLE == mr.me.type) {
    *suid = mr.me.uid;
  } else {
    *suid = 0;
  }
  metaDebug("metaGetTableTypeSuidByName table %s code:%d", tbName, code);

  metaReaderClear(&mr);
  return code;
}

int metaReadNext(SMetaReader *pReader) {
  SMeta *pMeta = pReader->pMeta;

  // TODO

  return 0;
}

int metaGetTableTtlByUid(void *meta, uint64_t uid, int64_t *ttlDays) {
  int         code = -1;
  SMetaReader mr = {0};
  metaReaderDoInit(&mr, (SMeta *)meta, META_READER_LOCK, 0);
  code = metaReaderGetTableEntryByUid(&mr, uid);
  if (code < 0) {
    goto _exit;
  }
  if (mr.me.type == TSDB_CHILD_TABLE || mr.me.type == TSDB_VIRTUAL_CHILD_TABLE) {
    *ttlDays = mr.me.ctbEntry.ttlDays;
  } else if (mr.me.type == TSDB_NORMAL_TABLE || mr.me.type == TSDB_VIRTUAL_NORMAL_TABLE) {
    *ttlDays = mr.me.ntbEntry.ttlDays;
  } else {
    goto _exit;
  }

  code = 0;

_exit:
  metaReaderClear(&mr);
  return code;
}

#if 1  // ===================================================
SMTbCursor *metaOpenTbCursor(void *pVnode) {
  SMTbCursor *pTbCur = NULL;
  int32_t     code;

  pTbCur = (SMTbCursor *)taosMemoryCalloc(1, sizeof(*pTbCur));
  if (pTbCur == NULL) {
    return NULL;
  }

  SVnode *pVnodeObj = pVnode;
  // tdbTbcMoveToFirst((TBC *)pTbCur->pDbc);
  pTbCur->pMeta = pVnodeObj->pMeta;
  pTbCur->paused = 1;
  code = metaResumeTbCursor(pTbCur, 1, 0);
  if (code) {
    terrno = code;
    taosMemoryFree(pTbCur);
    return NULL;
  }
  return pTbCur;
}

void metaCloseTbCursor(SMTbCursor *pTbCur) {
  if (pTbCur) {
    tdbFree(pTbCur->pKey);
    tdbFree(pTbCur->pVal);
    if (!pTbCur->paused) {
      // close the tdb cursor while the reader still holds the meta lock (see metaCloseStorage())
      if (pTbCur->pDbc) {
        tdbTbcClose((TBC *)pTbCur->pDbc);
      }
      metaReaderClear(&pTbCur->mr);
    }
    taosMemoryFree(pTbCur);
  }
}

void metaPauseTbCursor(SMTbCursor *pTbCur) {
  if (!pTbCur->paused) {
    // close the tdb cursor while the reader still holds the meta lock (see metaCloseStorage())
    tdbTbcClose((TBC *)pTbCur->pDbc);
    metaReaderClear(&pTbCur->mr);
    pTbCur->paused = 1;
  }
}
int32_t metaResumeTbCursor(SMTbCursor *pTbCur, int8_t first, int8_t move) {
  int32_t code = 0;
  int32_t lino;
  int8_t  locked = 0;
  bool    dbcOpened = false;
  if (pTbCur->paused) {
    metaReaderDoInit(&pTbCur->mr, pTbCur->pMeta, META_READER_LOCK, 0);
    locked = 1;
    code = tdbTbcOpen(((SMeta *)pTbCur->pMeta)->pUidIdx, (TBC **)&pTbCur->pDbc, NULL);
    if (code != 0) {
      TSDB_CHECK_CODE(code, lino, _exit);
    }
    dbcOpened = true;

    if (first) {
      code = tdbTbcMoveToFirst((TBC *)pTbCur->pDbc);
      TSDB_CHECK_CODE(code, lino, _exit);
    } else {
      int c = 1;
      code = tdbTbcMoveTo(pTbCur->pDbc, pTbCur->pKey, pTbCur->kLen, &c);
      TSDB_CHECK_CODE(code, lino, _exit);
      if (c == 0) {
        if (move) tdbTbcMoveToNext(pTbCur->pDbc);
      } else if (c < 0) {
        code = tdbTbcMoveToPrev(pTbCur->pDbc);
        TSDB_CHECK_CODE(code, lino, _exit);
      } else {
        code = tdbTbcMoveToNext(pTbCur->pDbc);
        TSDB_CHECK_CODE(code, lino, _exit);
      }
    }

    pTbCur->paused = 0;
  }

_exit:
  if (code != 0) {
    // tdbTbcOpen succeeded but a later positioning step failed: close the dbc
    // opened above. pDbc is NULLed and paused stays 1, so a subsequent
    // metaCloseTbCursor (which skips tdbTbcClose when paused) will not
    // double-free; a retry re-opens a fresh dbc via tdbTbcOpen.
    if (dbcOpened && pTbCur->pDbc) {
      tdbTbcClose((TBC *)pTbCur->pDbc);
      pTbCur->pDbc = NULL;
    }
    if (locked) {
      metaReaderReleaseLock(&pTbCur->mr);
    }
  }
  return code;
}

int32_t metaTbCursorNext(SMTbCursor *pTbCur, ETableType jumpTableType) {
  int    ret;
  void  *pBuf;
  STbCfg tbCfg;
  SMeta *pMeta = (SMeta *)pTbCur->mr.pMeta;
  // 1-entry suid cache: avoids a tdbTbGet(pTxnIdx) per CTB when consecutive loop
  // iterations skip children of the same dropped STB.
  tb_uid_t lastSuid = 0;
  bool     lastSkip = false;

  for (;;) {
    ret = tdbTbcNext((TBC *)pTbCur->pDbc, &pTbCur->pKey, &pTbCur->kLen, &pTbCur->pVal, &pTbCur->vLen);
    if (ret < 0) {
      return ret;
    }

    tDecoderClear(&pTbCur->mr.coder);

    // Classify the entry from uid.idx alone, before touching table.db. The rule
    // matches the startup accounting in metaOpen.c: a nonzero suid equal to the
    // uid is a super table, suid == 0 is a normal table, and any other suid is a
    // child (TSMA entries store uid == suid == indexUid, so they land in the
    // super class and are excluded there or by the exact typeMask after the peek).
    // A whole excluded class can be skipped without paying the table.db read.
    SUidIdxVal *pUidIdx = (SUidIdxVal *)pTbCur->pVal;
    tb_uid_t    uid = *(tb_uid_t *)pTbCur->pKey;
    if (pTbCur->hasSuidFilter) {
      bool isChild = (pUidIdx->suid != 0 && pUidIdx->suid != uid);
      if (!isChild || pUidIdx->suid != pTbCur->suidFilter) {
        continue;
      }
    } else if (pTbCur->typeMask != 0) {
      int32_t classMask;
      if (pUidIdx->suid != 0 && pUidIdx->suid == uid) {
        classMask = (1 << TSDB_SUPER_TABLE);
      } else if (pUidIdx->suid == 0) {
        // Types without an explicit suid rule in metaBuildEntryInfo default to
        // suid == 0, so they share the normal class and must stay in this mask
        // or an early skip could drop a wanted type.
        classMask = (1 << TSDB_NORMAL_TABLE) | (1 << TSDB_VIRTUAL_NORMAL_TABLE) | (1 << TSDB_TEMP_TABLE) |
                    (1 << TSDB_SYSTEM_TABLE) | (1 << TSDB_VIEW_TABLE);
      } else {
        classMask = (1 << TSDB_CHILD_TABLE) | (1 << TSDB_VIRTUAL_CHILD_TABLE) | (1 << TSDB_TSMA_TABLE);
      }
      if ((pTbCur->typeMask & classMask) == 0) {
        continue;
      }
    }

    // Caller veto for child tables, decided from uid.idx alone. Avoids reading
    // table.db for children whose parent schema cannot satisfy the query (e.g.
    // a column/tag name that the super table does not define).
    if (pTbCur->entryFilter != NULL && pUidIdx->suid != 0 && pUidIdx->suid != uid &&
        pTbCur->entryFilter(pTbCur->entryFilterArg, uid, pUidIdx->suid)) {
      continue;
    }

    // Cheap header-only pre-filter: reject unwanted exact types and
    // jumpTableType before paying the full decode. The peek loads the record
    // into the reusable reader buffer, so a wanted type is then full-decoded in
    // place without a second B-tree lookup.
    ETableType peekType = TSDB_TABLE_MAX;
    ret = metaPeekTableEntryType(&pTbCur->mr, pUidIdx->version, uid, &peekType);
    if (ret) return ret;
    if (pTbCur->typeMask != 0) {
      if (peekType <= 0 || peekType >= TSDB_TABLE_MAX) {
        metaError("vgId:%d, invalid table type:%d while applying cursor type mask", TD_VID(pMeta->pVnode),
                  peekType);
        return TSDB_CODE_INVALID_MSG;
      }
      if ((pTbCur->typeMask & (1 << peekType)) == 0) {
        // Not a wanted type: drop the buffered record and move on.
        tdbFree(pTbCur->mr.pBuf);
        pTbCur->mr.pBuf = NULL;
        pTbCur->mr.szBuf = 0;
        continue;
      }
    }
    if (jumpTableType != TSDB_TABLE_MAX && peekType == jumpTableType) {
      tdbFree(pTbCur->mr.pBuf);
      pTbCur->mr.pBuf = NULL;
      pTbCur->mr.szBuf = 0;
      continue;
    }

    // Wanted type: full-decode the record already loaded by the peek.
    ret = metaDecodeLoadedTableEntry(&pTbCur->mr);
    if (ret) return ret;

    // batch meta txn: all visibility filtering is gated on a single fast-path check.
    // metaHasPendingTxnEntries() returns false in the common case (no active txns),
    // making the entire block below free.
    if (metaHasPendingTxnEntries(pMeta)) {
      // 1. Parent STB PRE_DROP: child tables are logically gone when the STB is
      //    dropped by the same transaction or committed-but-not-yet-vacuumed.
      //    This check is INDEPENDENT of the entry's own txnStatus  -  a CTB can
      //    simultaneously have its own PRE_CREATE/PRE_ALTER and a dropped parent.
      //    1-entry suid cache: all CTBs of the same STB share one tdbTbGet call.
      if (pTbCur->mr.me.type == TSDB_CHILD_TABLE || pTbCur->mr.me.type == TSDB_VIRTUAL_CHILD_TABLE) {
        tb_uid_t suid = pTbCur->mr.me.ctbEntry.suid;
        bool     skipChild;
        if (suid == lastSuid) {
          skipChild = lastSkip;
        } else {
          skipChild = false;
          void   *pSuTxnVal = NULL;
          int32_t suTxnValLen = 0;
          if (tdbTbGet(pMeta->pTxnIdx, &suid, sizeof(suid), &pSuTxnVal, &suTxnValLen) == 0) {
            STxnIdxVal suTxnVal = *(const STxnIdxVal *)pSuTxnVal;
            tdbFree(pSuTxnVal);
            if (suTxnVal.txnStatus == META_TXN_PRE_DROP) {
              if ((pTbCur->txnId != 0 && pTbCur->txnId == suTxnVal.txnId) ||
                  metaGetTxnMetaStatus(pMeta, suTxnVal.txnId) == TXN_META_COMMITTED) {
                skipChild = true;
              }
            }
          }
          lastSuid = suid;
          lastSkip = skipChild;
        }
        if (skipChild) continue;
      }

      // 2. Entry-level txn status: short-circuit for normal (txnStatus == 0) entries.
      if (pTbCur->mr.me.txnStatus != META_TXN_NORMAL) {
        int8_t finalStatus = metaGetTxnMetaStatus(pMeta, pTbCur->mr.me.txnId);
        if (pTbCur->mr.me.txnStatus == META_TXN_PRE_CREATE) {
          // skip uncommitted shadow-creates; allow same-txn and committed
          if (finalStatus != TXN_META_COMMITTED && (pTbCur->txnId == 0 || pTbCur->txnId != pTbCur->mr.me.txnId)) {
            continue;
          }
        } else if (pTbCur->mr.me.txnStatus == META_TXN_PRE_DROP) {
          // logically deleted once committed
          if ((finalStatus == TXN_META_COMMITTED) ||
              ((pTbCur->txnId != 0) && (pTbCur->txnId == pTbCur->mr.me.txnId))) {
            continue;
          }
        } else if (pTbCur->mr.me.txnStatus == META_TXN_PRE_ALTER) {
          // redirect other-txn readers to old version for snapshot isolation
          if (finalStatus != TXN_META_COMMITTED && (pTbCur->txnId == 0 || pTbCur->txnId != pTbCur->mr.me.txnId)) {
            if (pTbCur->mr.me.txnOrigVer > 0) {
              tb_uid_t uid = *(tb_uid_t *)pTbCur->pKey;
              tDecoderClear(&pTbCur->mr.coder);
              ret = metaGetTableEntryByVersion(&pTbCur->mr, pTbCur->mr.me.txnOrigVer, uid);
              if (ret != 0) return ret;
              // If the old version is PRE_CREATE (same-txn CREATE then ALTER),
              // the table never existed outside this txn  -  skip for other sessions.
              if (pTbCur->mr.me.txnStatus == META_TXN_PRE_CREATE) {
                int8_t prevEntryFinalStatus = metaGetTxnMetaStatus(pMeta, pTbCur->mr.me.txnId);
                if (prevEntryFinalStatus != TXN_META_COMMITTED) {
                  continue;
                }
              }
            }
          }
        }
      }
    }  // metaHasPendingTxnEntries

    break;
  }

  return 0;
}

int32_t metaTbCursorPrev(SMTbCursor *pTbCur, ETableType jumpTableType) {
  int      ret;
  void    *pBuf;
  STbCfg   tbCfg;
  SMeta   *pMeta = (SMeta *)pTbCur->mr.pMeta;
  tb_uid_t lastSuid = 0;
  bool     lastSkip = false;

  for (;;) {
    ret = tdbTbcPrev((TBC *)pTbCur->pDbc, &pTbCur->pKey, &pTbCur->kLen, &pTbCur->pVal, &pTbCur->vLen);
    if (ret < 0) {
      return -1;
    }

    tDecoderClear(&pTbCur->mr.coder);

    ret = metaGetTableEntryByVersion(&pTbCur->mr, ((SUidIdxVal *)pTbCur->pVal)[0].version, *(tb_uid_t *)pTbCur->pKey);
    if (ret < 0) {
      return ret;
    }

    if (pTbCur->mr.me.type == jumpTableType) {
      continue;
    }

    // batch meta txn: all visibility filtering is gated on a single fast-path check.
    // metaHasPendingTxnEntries() returns false in the common case (no active txns),
    // making the entire block below free.
    if (metaHasPendingTxnEntries(pMeta)) {
      // 1. Parent STB PRE_DROP: child tables are logically gone when the STB is
      //    dropped by the same transaction or committed-but-not-yet-vacuumed.
      //    This check is INDEPENDENT of the entry's own txnStatus  -  a CTB can
      //    simultaneously have its own PRE_CREATE/PRE_ALTER and a dropped parent.
      //    1-entry suid cache: all CTBs of the same STB share one tdbTbGet call.
      if (pTbCur->mr.me.type == TSDB_CHILD_TABLE || pTbCur->mr.me.type == TSDB_VIRTUAL_CHILD_TABLE) {
        tb_uid_t suid = pTbCur->mr.me.ctbEntry.suid;
        bool     skipChild;
        if (suid == lastSuid) {
          skipChild = lastSkip;
        } else {
          skipChild = false;
          void   *pSuTxnVal = NULL;
          int32_t suTxnValLen = 0;
          if (tdbTbGet(pMeta->pTxnIdx, &suid, sizeof(suid), &pSuTxnVal, &suTxnValLen) == 0) {
            STxnIdxVal suTxnVal = *(const STxnIdxVal *)pSuTxnVal;
            tdbFree(pSuTxnVal);
            if (suTxnVal.txnStatus == META_TXN_PRE_DROP) {
              if ((pTbCur->txnId != 0 && pTbCur->txnId == suTxnVal.txnId) ||
                  metaGetTxnMetaStatus(pMeta, suTxnVal.txnId) == TXN_META_COMMITTED) {
                skipChild = true;
              }
            }
          }
          lastSuid = suid;
          lastSkip = skipChild;
        }
        if (skipChild) continue;
      }

      // 2. Entry-level txn status: short-circuit for normal (txnStatus == 0) entries.
      if (pTbCur->mr.me.txnStatus != META_TXN_NORMAL) {
        int8_t finalStatus = metaGetTxnMetaStatus(pMeta, pTbCur->mr.me.txnId);
        if (pTbCur->mr.me.txnStatus == META_TXN_PRE_CREATE) {
          // skip uncommitted shadow-creates; allow same-txn and committed
          if (finalStatus != TXN_META_COMMITTED && (pTbCur->txnId == 0 || pTbCur->txnId != pTbCur->mr.me.txnId)) {
            continue;
          }
        } else if (pTbCur->mr.me.txnStatus == META_TXN_PRE_DROP) {
          // logically deleted once committed
          if ((finalStatus == TXN_META_COMMITTED) ||
              ((pTbCur->txnId != 0) && (pTbCur->txnId == pTbCur->mr.me.txnId))) {
            continue;
          }
        } else if (pTbCur->mr.me.txnStatus == META_TXN_PRE_ALTER) {
          // redirect other-txn readers to old version for snapshot isolation
          if (finalStatus != TXN_META_COMMITTED && (pTbCur->txnId == 0 || pTbCur->txnId != pTbCur->mr.me.txnId)) {
            if (pTbCur->mr.me.txnOrigVer > 0) {
              tb_uid_t uid = *(tb_uid_t *)pTbCur->pKey;
              tDecoderClear(&pTbCur->mr.coder);
              ret = metaGetTableEntryByVersion(&pTbCur->mr, pTbCur->mr.me.txnOrigVer, uid);
              if (ret != 0) return ret;
              // If the old version is PRE_CREATE (same-txn CREATE then ALTER),
              // the table never existed outside this txn  -  skip for other sessions.
              if (pTbCur->mr.me.txnStatus == META_TXN_PRE_CREATE) {
                int8_t prevEntryFinalStatus = metaGetTxnMetaStatus(pMeta, pTbCur->mr.me.txnId);
                if (prevEntryFinalStatus != TXN_META_COMMITTED) {
                  continue;
                }
              }
            }
          }
        }
      }
    }  // metaHasPendingTxnEntries

    break;
  }

  return 0;
}

static SSchemaWrapper * getSchemaWithVer(SMeta *pMeta, tb_uid_t uid, int32_t sver, SExtSchema **extSchema) {
  SDecoder        dc = {0};
  int32_t         code = 0;
  void           *pData = NULL;
  int             nData = 0;
  SSchemaWrapper  schema = {0};
  SSchemaWrapper *pSchema = NULL;
  
  // query from skm ext db
  if (extSchema != NULL) {
    if ((tdbTbGet(pMeta->pSkmExtDb, &(SSkmDbKey){.uid = uid, .sver = sver}, sizeof(SSkmDbKey), &pData, &nData)) == 0) {
      *extSchema = taosMemoryMalloc(nData);
      if (*extSchema) {
        (void)memcpy(*extSchema, pData, nData);
      }
    }
    tdbFree(pData);
    pData = NULL;
  }
  
  // query from skm db
  if ((code = tdbTbGet(pMeta->pSkmDb, &(SSkmDbKey){.uid = uid, .sver = sver}, sizeof(SSkmDbKey), &pData, &nData)) < 0) {
    goto _err;
  }

  tDecoderInit(&dc, pData, nData);
  if ((code = tDecodeSSchemaWrapperEx(&dc, &schema)) != 0) {
    tDecoderClear(&dc);
    goto _err;
  }
  pSchema = tCloneSSchemaWrapper(&schema);
  if (pSchema == NULL) {
    tDecoderClear(&dc);
    code = terrno;
    goto _err;
  }
  tDecoderClear(&dc);

  tdbFree(pData);
  return pSchema;

_err:
  tdbFree(pData);
  tDeleteSchemaWrapper(pSchema);
  if (extSchema != NULL) {
    taosMemoryFreeClear(*extSchema);
  }
  terrno = code;
  return NULL;
}

static int32_t metaGetSuidByUidIfTableNotExist(SMeta *pMeta, int64_t uid, int64_t* id){
  int32_t code = 0;
  void   *pKey = NULL;
  void   *pVal = NULL;
  int     kLen = 0;
  int     vLen = 0;

  int64_t* suid = (int64_t*)taosHashGet(pMeta->uidSuidHash, &uid, sizeof(uid));
  if (suid != NULL) {
    *id = *suid;
    return code;
  }

  TBC *pCur = NULL;
  code = tdbTbcOpen(pMeta->pTbDb, (TBC**)&pCur, NULL);
  if (code != 0) {
    goto END;
  }
  code = tdbTbcMoveToFirst(pCur);
  if (code != 0) {
    goto END;
  }

  void       *tKey = NULL;
  void       *tVal = NULL;
  int         tKLen = 0;
  int         tVLen = 0;
  code = tdbTbcGet(pCur, (const void**)&tKey, &tKLen, (const void**)&tVal, &tVLen);
  if (code != 0) {
    goto END;
  }
  STbDbKey *tmp = (STbDbKey*)tKey;
  if (tmp->uid == uid) {
    SMetaEntry  me = {0};
    SDecoder    dc = {0};
    tDecoderInit(&dc, tVal, tVLen);
    if (metaDecodeEntry(&dc, &me) == 0 && (me.type == TSDB_CHILD_TABLE || me.type == TSDB_VIRTUAL_CHILD_TABLE)) {
      *id = me.ctbEntry.suid;
    }
    tDecoderClear(&dc);
    goto END;
  }

  while (1) {
    int32_t ret = tdbTbcNext(pCur, &pKey, &kLen, &pVal, &vLen);
    if (ret < 0) break;

    tmp = (STbDbKey*)pKey;
    if (tmp->uid == uid) {
      SMetaEntry  me = {0};
      SDecoder    dc = {0};
      tDecoderInit(&dc, pVal, vLen);
      if (metaDecodeEntry(&dc, &me) == 0 && (me.type == TSDB_CHILD_TABLE || me.type == TSDB_VIRTUAL_CHILD_TABLE)) {
        *id = me.ctbEntry.suid;
      }
      tDecoderClear(&dc);
      goto END;
    }
  }

END:
  tdbFree(pKey);
  tdbFree(pVal);
  tdbTbcClose(pCur);
  if (code != 0) {
    metaError("%s failed to get suid reason:%s", __func__, tstrerror(terrno));
  } else {
    code = taosHashPut(pMeta->uidSuidHash, &uid, sizeof(uid), id, sizeof(*id));
    if (code != 0) {
      metaError("%s failed to put suid into uidSuidHash, reason:%s", __func__, tstrerror(terrno));
    }
  }
  return code;
}

int32_t metaGetTbnameByIdIfTableNotExist(SMeta *pMeta, int64_t uid, char *tbname){
  int32_t code = 0;
  void   *pKey = NULL;
  void   *pVal = NULL;
  int     kLen = 0;
  int     vLen = 0;

  char* name = (char*)taosHashGet(pMeta->uidNameHash, &uid, sizeof(uid));
  if (name != NULL) {
    tstrncpy(tbname, name, TSDB_TABLE_NAME_LEN);
    return code;
  }

  TBC *pCur = NULL;
  code = tdbTbcOpen(pMeta->pTbDb, (TBC**)&pCur, NULL);
  if (code != 0) {
    goto END;
  }
  code = tdbTbcMoveToFirst(pCur);
  if (code != 0) {
    goto END;
  }

  void       *tKey = NULL;
  void       *tVal = NULL;
  int         tKLen = 0;
  int         tVLen = 0;
  code = tdbTbcGet(pCur, (const void**)&tKey, &tKLen, (const void**)&tVal, &tVLen);
  if (code != 0) {
    goto END;
  }
  STbDbKey *tmp = (STbDbKey*)tKey;
  if (tmp->uid == uid) {
    SMetaEntry  me = {0};
    SDecoder    dc = {0};
    tDecoderInit(&dc, tVal, tVLen);
    code = metaDecodeEntry(&dc, &me);
    if (code == 0){
      tstrncpy(tbname, me.name, TSDB_TABLE_NAME_LEN);
    }
    tDecoderClear(&dc);
    goto END;
  }

  while (1) {
    int32_t ret = tdbTbcNext(pCur, &pKey, &kLen, &pVal, &vLen);
    if (ret < 0) break;

    tmp = (STbDbKey*)pKey;
    if (tmp->uid == uid) {
      SMetaEntry  me = {0};
      SDecoder    dc = {0};
      tDecoderInit(&dc, pVal, vLen);
      code = metaDecodeEntry(&dc, &me);
      if (code == 0){
        tstrncpy(tbname, me.name, TSDB_TABLE_NAME_LEN);
      }
      tDecoderClear(&dc);
      goto END;
    }
  }

END:
  tdbFree(pKey);
  tdbFree(pVal);
  tdbTbcClose(pCur);
  if (code != 0) {
    metaError("%s failed to get suid reason:%s", __func__, tstrerror(terrno));
  } else {
    code = taosHashPut(pMeta->uidNameHash, &uid, sizeof(uid), tbname, strlen(tbname) + 1);
    if (code != 0) {
      metaError("%s failed to put suid into uidSuidHash, reason:%s", __func__, tstrerror(terrno));
    }
  }
  return code;
}

/**
 * @param type 0x01 fetchRsmaSchema if table is rsma
 */
SSchemaWrapper *metaGetTableSchema(SMeta *pMeta, tb_uid_t uid, int32_t sver, int lock, SExtSchema **extSchema,
                                   int8_t type, bool ignoreExist) {
  int32_t         code = 0;
  void           *pData = NULL;
  int             nData = 0;
  int64_t         version;
  SSchemaWrapper  schema = {0};
  SSchemaWrapper *pSchema = NULL;
  SDecoder        dc = {0};
  if (lock) {
    metaRLock(pMeta);
  }
_query:
  code = tdbTbGet(pMeta->pUidIdx, &uid, sizeof(uid), &pData, &nData);
  if (code == TSDB_CODE_NOT_FOUND && ignoreExist){
    int64_t id = 0;
    code = metaGetSuidByUidIfTableNotExist(pMeta, uid, &id);
    if (code != 0) {
      goto _err;
    }
    pSchema = getSchemaWithVer(pMeta, id, sver, extSchema);
    goto _exit;
  }

  if (code < 0) {
    goto _err;
  }

  version = ((SUidIdxVal *)pData)[0].version;

  if ((code = tdbTbGet(pMeta->pTbDb, &(STbDbKey){.uid = uid, .version = version}, sizeof(STbDbKey), &pData, &nData)) !=
      0) {
    goto _err;
  }

  SMetaEntry me = {0};
  tDecoderInit(&dc, pData, nData);
  code = metaDecodeEntry(&dc, &me);
  if (code) {
    tDecoderClear(&dc);
    goto _err;
  }

  // batch meta txn: finalized txn visibility adjustment
  if (me.txnId != 0) {
    int8_t finalStatus = metaGetTxnMetaStatus(pMeta, me.txnId);
    if (finalStatus == TXN_META_COMMITTED) {
      if (me.txnStatus == META_TXN_PRE_DROP) {
        tDecoderClear(&dc);
        code = TSDB_CODE_PAR_TABLE_NOT_EXIST;
        goto _err;
      }
      // PRE_CREATE and PRE_ALTER: visible with current version, skip filters below
      goto _schema;
    }
  }

  if (me.txnStatus != META_TXN_NORMAL) {
    // batch meta txn: PRE_CREATE entries are invisible  -  return error
    if (me.txnStatus == META_TXN_PRE_CREATE) {
      tDecoderClear(&dc);
      code = TSDB_CODE_PAR_TABLE_NOT_EXIST;
      goto _err;
    }

    // batch meta txn: PRE_ALTER entries should return old schema (snapshot isolation)
    // Redirect to old version entry via txnOrigVer
    if (me.txnStatus == META_TXN_PRE_ALTER && me.txnOrigVer > 0) {
      int64_t oldVersion = me.txnOrigVer;
      tDecoderClear(&dc);

      if ((code = tdbTbGet(pMeta->pTbDb, &(STbDbKey){.uid = me.uid, .version = oldVersion}, sizeof(STbDbKey), &pData,
                           &nData)) != 0) {
        metaError("vgId:%d, PRE_ALTER: old version %" PRId64 " not found for uid %" PRId64, TD_VID(pMeta->pVnode),
                  oldVersion, me.uid);
        goto _err;
      }

      memset(&me, 0, sizeof(me));
      tDecoderInit(&dc, pData, nData);
      code = metaDecodeEntry(&dc, &me);
      if (code) {
        tDecoderClear(&dc);
        goto _err;
      }
    }
  }

_schema:
  if (me.type == TSDB_SUPER_TABLE) {
    if (sver == -1 || sver == me.stbEntry.schemaRow.version) {
      pSchema = tCloneSSchemaWrapper(&me.stbEntry.schemaRow);
      if (extSchema != NULL) *extSchema = metaGetSExtSchema(&me);
      if (TABLE_IS_ROLLUP(me.flags)) {
        if ((type == 0x01) && (code = metaGetRsmaSchema(&me, &pSchema->pRsma)) != 0) {
          tDecoderClear(&dc);
          goto _err;
        }
      }
      tDecoderClear(&dc);
      goto _exit;
    }
  } else if (me.type == TSDB_CHILD_TABLE || me.type == TSDB_VIRTUAL_CHILD_TABLE) {
    uid = me.ctbEntry.suid;
    tDecoderClear(&dc);
    goto _query;
  } else {
    if (sver == -1 || sver == me.ntbEntry.schemaRow.version) {
      pSchema = tCloneSSchemaWrapper(&me.ntbEntry.schemaRow);
      if (extSchema != NULL) *extSchema = metaGetSExtSchema(&me);
      tDecoderClear(&dc);
      goto _exit;
    }
  }
  tDecoderClear(&dc);

  pSchema = getSchemaWithVer(pMeta, uid, sver, extSchema);

_exit:
  if (lock) {
    metaULock(pMeta);
  }
  tdbFree(pData);
  return pSchema;

_err:
  if (lock) {
    metaULock(pMeta);
  }
  tdbFree(pData);
  tDeleteSchemaWrapper(pSchema);
  if (extSchema != NULL) {
    taosMemoryFreeClear(*extSchema);
  }
  terrno = code;
  return NULL;
}

int64_t metaGetTableCreateTime(SMeta *pMeta, tb_uid_t uid, int lock) {
  void    *pData = NULL;
  int      nData = 0;
  int64_t  version = 0;
  SDecoder dc = {0};
  int64_t  createTime = INT64_MAX;
  if (lock) {
    metaRLock(pMeta);
  }

  if (tdbTbGet(pMeta->pUidIdx, &uid, sizeof(uid), &pData, &nData) < 0) {
    goto _exit;
  }

  version = ((SUidIdxVal *)pData)[0].version;

  if (tdbTbGet(pMeta->pTbDb, &(STbDbKey){.uid = uid, .version = version}, sizeof(STbDbKey), &pData, &nData) != 0) {
    goto _exit;
  }

  SMetaEntry me = {0};
  tDecoderInit(&dc, pData, nData);
  int32_t code = metaDecodeEntry(&dc, &me);
  if (code) {
    tDecoderClear(&dc);
    goto _exit;
  }
  if (me.type == TSDB_CHILD_TABLE || me.type == TSDB_VIRTUAL_CHILD_TABLE) {
    createTime = me.ctbEntry.btime;
  } else if (me.type == TSDB_NORMAL_TABLE || me.type == TSDB_VIRTUAL_NORMAL_TABLE) {
    createTime = me.ntbEntry.btime;
  }
  tDecoderClear(&dc);

_exit:
  if (lock) {
    metaULock(pMeta);
  }
  tdbFree(pData);
  return createTime;
}

SMCtbCursor *metaOpenCtbCursor(void *pVnode, tb_uid_t uid, int lock, int64_t txnId) {
  SMeta       *pMeta = ((SVnode *)pVnode)->pMeta;
  SMCtbCursor *pCtbCur = NULL;
  SCtbIdxKey   ctbIdxKey;
  int          ret = 0;
  int          c = 0;

  pCtbCur = (SMCtbCursor *)taosMemoryCalloc(1, sizeof(*pCtbCur));
  if (pCtbCur == NULL) {
    return NULL;
  }

  pCtbCur->pMeta = pMeta;
  pCtbCur->suid = uid;
  pCtbCur->lock = lock;
  pCtbCur->txnId = txnId;
  pCtbCur->paused = 1;

  ret = metaResumeCtbCursor(pCtbCur, 1);
  if (ret < 0) {
    metaCloseCtbCursor(pCtbCur);
    terrno = ret;
    return NULL;
  }
  return pCtbCur;
}

void metaCloseCtbCursor(SMCtbCursor *pCtbCur) {
  if (pCtbCur) {
    if (!pCtbCur->paused) {
      // close the tdb cursor before the meta lock is released (see metaCloseStorage())
      if (pCtbCur->pCur) {
        tdbTbcClose(pCtbCur->pCur);
      }
      if (pCtbCur->pMeta && pCtbCur->lock) metaULock(pCtbCur->pMeta);
    }
    tdbFree(pCtbCur->pKey);
    tdbFree(pCtbCur->pVal);
  }
  taosMemoryFree(pCtbCur);
}

void metaPauseCtbCursor(SMCtbCursor *pCtbCur) {
  if (!pCtbCur->paused) {
    tdbTbcClose((TBC *)pCtbCur->pCur);
    if (pCtbCur->lock) {
      metaULock(pCtbCur->pMeta);
    }
    pCtbCur->paused = 1;
  }
}

int32_t metaResumeCtbCursor(SMCtbCursor *pCtbCur, int8_t first) {
  if (pCtbCur->paused) {
    pCtbCur->paused = 0;

    if (pCtbCur->lock) {
      metaRLock(pCtbCur->pMeta);
    }

    // Check STB PRE_DROP state once here, under the lock, so metaCtbCursorNext
    // can skip the B+ tree lookup on every iteration.
    pCtbCur->stbTxnDropped = 0;
    if (metaHasPendingTxnEntries(pCtbCur->pMeta)) {
      void   *pSuTxnVal = NULL;
      int32_t suTxnValLen = 0;
      if (tdbTbGet(pCtbCur->pMeta->pTxnIdx, &pCtbCur->suid, sizeof(pCtbCur->suid), &pSuTxnVal, &suTxnValLen) == 0) {
        STxnIdxVal suTxnVal = *(const STxnIdxVal *)pSuTxnVal;
        tdbFree(pSuTxnVal);
        if (suTxnVal.txnStatus == META_TXN_PRE_DROP) {
          if (pCtbCur->txnId != 0 && pCtbCur->txnId == suTxnVal.txnId) {
            pCtbCur->stbTxnDropped = 1;
          } else if (metaGetTxnMetaStatus(pCtbCur->pMeta, suTxnVal.txnId) == TXN_META_COMMITTED) {
            pCtbCur->stbTxnDropped = 1;
          }
        }
      }
    }

    int ret = 0;
    ret = tdbTbcOpen(pCtbCur->pMeta->pCtbIdx, (TBC **)&pCtbCur->pCur, NULL);
    if (ret < 0) {
      return ret;
    }

    if (first) {
      SCtbIdxKey ctbIdxKey;
      // move to the suid
      ctbIdxKey.suid = pCtbCur->suid;
      ctbIdxKey.uid = INT64_MIN;
      int c = 0;
      ret = tdbTbcMoveTo(pCtbCur->pCur, &ctbIdxKey, sizeof(ctbIdxKey), &c);
      if (ret < 0) {
        return ret;
      }
      if (c > 0 && tdbTbcIsValid(pCtbCur->pCur)) {
        ret = tdbTbcMoveToNext(pCtbCur->pCur);
      }
    } else {
      int c = 0;
      ret = tdbTbcMoveTo(pCtbCur->pCur, pCtbCur->pKey, pCtbCur->kLen, &c);
      if (ret < 0 || !tdbTbcIsValid(pCtbCur->pCur)) {
        return ret;
      }
      if (c < 0) {
        // MoveTo already positioned the cursor at the first key greater than the
        // missing target. Advancing again would skip it, while moving back would
        // emit the already-consumed predecessor twice.
        metaDebug("vgId:%d, resume ctb cursor after missing key, suid:%" PRIu64 " uid:%" PRIu64,
                  TD_VID(pCtbCur->pMeta->pVnode), pCtbCur->suid, ((SCtbIdxKey*)pCtbCur->pKey)->uid);
        ret = 0;
      } else {
        ret = tdbTbcMoveToNext(pCtbCur->pCur);
      }
    }
    return ret;
  }
  return 0;
}

int32_t metaCtbCursorNextChecked(SMCtbCursor *pCtbCur, tb_uid_t *pUid) {
  int         ret;
  SCtbIdxKey *pCtbIdxKey;
  *pUid = 0;

  // STB PRE_DROP was checked once in metaResumeCtbCursor (under the lock).
  // If it was dropped, all children are invisible  -  no need to iterate.
  if (pCtbCur->stbTxnDropped) {
    return 0;
  }

  while (tdbTbcIsValid(pCtbCur->pCur)) {
    ret = tdbTbcNext(pCtbCur->pCur, &pCtbCur->pKey, &pCtbCur->kLen, &pCtbCur->pVal, &pCtbCur->vLen);
    if (ret < 0) {
      return ret;
    }

    pCtbIdxKey = pCtbCur->pKey;
    if (pCtbIdxKey->suid > pCtbCur->suid) {
      return 0;
    }

    // batch meta txn: skip PRE_CREATE entries via txn.idx lookup
    // but allow same-txn visibility: if cursor's txnId matches the entry's, don't skip
    if (metaHasPendingTxnEntries(pCtbCur->pMeta)) {
      void   *pTxnVal = NULL;
      int32_t txnValLen = 0;
      if (tdbTbGet(pCtbCur->pMeta->pTxnIdx, &pCtbIdxKey->uid, sizeof(pCtbIdxKey->uid), &pTxnVal, &txnValLen) == 0) {
        STxnIdxVal txnVal      = *(const STxnIdxVal *)pTxnVal;
        int8_t     st          = txnVal.txnStatus;
        int64_t    entryTxnId  = txnVal.txnId;
        tdbFree(pTxnVal);
        if (st == META_TXN_PRE_CREATE) {
          int8_t finalStatus = metaGetTxnMetaStatus(pCtbCur->pMeta, entryTxnId);
          if (finalStatus == TXN_META_COMMITTED) {
            // Committed PRE_CREATE: visible, don't skip
          } else if (pCtbCur->txnId == 0 || pCtbCur->txnId != entryTxnId) {
            continue;
          }
        }
        // Committed PRE_DROP: skip (logically deleted)
        if (st == META_TXN_PRE_DROP) {
          int8_t finalStatus = metaGetTxnMetaStatus(pCtbCur->pMeta, entryTxnId);
          if (finalStatus == TXN_META_COMMITTED) {
            continue;
          }
        }
      }
    }  // metaHasPendingTxnEntries

    *pUid = pCtbIdxKey->uid;
    return 0;
  }
  return 0;
}

tb_uid_t metaCtbCursorNext(SMCtbCursor *pCtbCur) {
  tb_uid_t uid = 0;
  int32_t  code = metaCtbCursorNextChecked(pCtbCur, &uid);
  if (code != 0) {
    terrno = code;
  }
  return uid;
}

struct SMStbCursor {
  SMeta   *pMeta;
  TBC     *pCur;
  tb_uid_t suid;
  void    *pKey;
  void    *pVal;
  int      kLen;
  int      vLen;
};

SMStbCursor *metaOpenStbCursor(SMeta *pMeta, tb_uid_t suid) {
  SMStbCursor *pStbCur = NULL;
  int          ret = 0;
  int          c = 0;

  pStbCur = (SMStbCursor *)taosMemoryCalloc(1, sizeof(*pStbCur));
  if (pStbCur == NULL) {
    terrno = TSDB_CODE_OUT_OF_MEMORY;
    return NULL;
  }

  pStbCur->pMeta = pMeta;
  pStbCur->suid = suid;
  metaRLock(pMeta);

  ret = tdbTbcOpen(pMeta->pSuidIdx, &pStbCur->pCur, NULL);
  if (ret < 0) {
    terrno = TSDB_CODE_OUT_OF_MEMORY;
    metaULock(pMeta);
    taosMemoryFree(pStbCur);
    return NULL;
  }

  // move to the suid
  ret = tdbTbcMoveTo(pStbCur->pCur, &suid, sizeof(suid), &c);
  if (c > 0) {
    ret = tdbTbcMoveToNext(pStbCur->pCur);
  }

  return pStbCur;
}

void metaCloseStbCursor(SMStbCursor *pStbCur) {
  if (pStbCur) {
    // close the tdb cursor before the meta lock is released (see metaCloseStorage())
    if (pStbCur->pCur) {
      tdbTbcClose(pStbCur->pCur);

      tdbFree(pStbCur->pKey);
      tdbFree(pStbCur->pVal);
    }
    if (pStbCur->pMeta) metaULock(pStbCur->pMeta);

    taosMemoryFree(pStbCur);
  }
}

tb_uid_t metaStbCursorNext(SMStbCursor *pStbCur) {
  int ret;

  ret = tdbTbcNext(pStbCur->pCur, &pStbCur->pKey, &pStbCur->kLen, &pStbCur->pVal, &pStbCur->vLen);
  if (ret < 0) {
    return 0;
  }
  return *(tb_uid_t *)pStbCur->pKey;
}

STSchema *metaGetTbTSchema(SMeta *pMeta, tb_uid_t uid, int32_t sver, int lock) {
  STSchema       *pTSchema = NULL;
  SSchemaWrapper *pSW = NULL;

  pSW = metaGetTableSchema(pMeta, uid, sver, lock, NULL, 0, false);
  if (!pSW) return NULL;

  pTSchema = tBuildTSchema(pSW->pSchema, pSW->nCols, pSW->version);

  tDeleteSchemaWrapper(pSW);
  return pTSchema;
}

/**
 * Fetch rsma schema if table is rsma
 */
SRSchema *metaGetTbTSchemaR(SMeta *pMeta, tb_uid_t uid, int32_t sver, int lock) {
  SRSchema       *pRSchema = NULL;
  SSchemaWrapper *pSW = NULL;

  if (!(pRSchema = (SRSchema *)taosMemoryCalloc(1, sizeof(SRSchema)))) goto _err;
  if (!(pSW = metaGetTableSchema(pMeta, uid, sver, lock, (SExtSchema **)&pRSchema->extSchema, 0x01, false))) goto _err;
  if (!(pRSchema->tSchema = tBuildTSchema(pSW->pSchema, pSW->nCols, pSW->version))) goto _err;

  if (pSW->pRsma) {
    if (!(pRSchema->funcIds = taosMemoryCalloc(pSW->nCols, sizeof(func_id_t)))) goto _err;
    memcpy(pRSchema->funcIds, pSW->pRsma->funcIds, pSW->nCols * sizeof(func_id_t));

    pRSchema->tbType = pSW->pRsma->tbType;
    pRSchema->tbUid = uid;
    tstrncpy(pRSchema->tbName, pSW->pRsma->tbName, TSDB_TABLE_NAME_LEN);
    pRSchema->interval[0] = pSW->pRsma->interval[0];
    pRSchema->interval[1] = pSW->pRsma->interval[1];
  }

_exit:
  tDeleteSchemaWrapper(pSW);
  return pRSchema;
_err:
  tDeleteSchemaWrapper(pSW);
  tFreeSRSchema(&pRSchema);
  return NULL;
}

int32_t metaGetTbTSchemaNotNull(SMeta *pMeta, tb_uid_t uid, int32_t sver, int lock, STSchema **ppTSchema) {
  *ppTSchema = metaGetTbTSchema(pMeta, uid, sver, lock);
  if (*ppTSchema == NULL) {
    return terrno;
  }
  return TSDB_CODE_SUCCESS;
}

int32_t metaGetTbTSchemaMaybeNull(SMeta *pMeta, tb_uid_t uid, int32_t sver, int lock, STSchema **ppTSchema) {
  *ppTSchema = metaGetTbTSchema(pMeta, uid, sver, lock);
  if (*ppTSchema == NULL && terrno == TSDB_CODE_OUT_OF_MEMORY) {
    return terrno;
  }
  return TSDB_CODE_SUCCESS;
}

int32_t metaCacheGet(SMeta *pMeta, int64_t uid, SMetaInfo *pInfo);

static void metaCollectSchemaFailureSnapshot(SMeta *pMeta, tb_uid_t suid, tb_uid_t uid, int32_t sver) {
  if (pMeta == NULL || pMeta->pVnode == NULL) {
    metaDebug("schema failure snapshot skipped, metadata is unavailable");
    return;
  }

  tb_uid_t  schemaUid = suid ? suid : uid;
  SMetaInfo table = {.version = -1, .skmVer = -1};
  SMetaInfo owner = {.version = -1, .skmVer = -1};
  bool      tableTruncated = false, ownerTruncated = false;

  // Sample only the in-memory cache. Even a TDB read can flush dirty pages or
  // wait for memory, so diagnostics must not perform additional TDB operations.
  int32_t lockCode = taosThreadRwlockTryRdlock(&pMeta->lock);
  if (lockCode != 0) {
    metaDebug("vgId:%d, schema failure snapshot skipped, uid:%" PRId64
              ", suid:%" PRId64 ", sver:%d, lockCode:%d",
              TD_VID(pMeta->pVnode), uid, suid, sver, lockCode);
    return;
  }
  int32_t tableCode = metaCacheGetForDiagnostics(pMeta, uid, &table, &tableTruncated);
  int32_t ownerCode = tableCode;
  if (schemaUid == uid) {
    owner = table;
    ownerTruncated = tableTruncated;
  } else {
    ownerCode = metaCacheGetForDiagnostics(pMeta, schemaUid, &owner, &ownerTruncated);
  }
  metaULock(pMeta);

  // Cache misses/truncated walks do not establish that table/schema.db is missing.
  metaDebug("vgId:%d, schema failure snapshot, source:cache, uid:%" PRId64
            ", suid:%" PRId64 ", schemaUid:%" PRId64 ", sver:%d"
            ", tableCacheCode:0x%x, tableCacheTruncated:%d, cachedSuid:%" PRId64
            ", tableCacheMetaVer:%" PRId64 ", tableCacheSver:%d"
            ", ownerCacheCode:0x%x, ownerCacheTruncated:%d"
            ", ownerCacheMetaVer:%" PRId64 ", ownerCacheSver:%d",
            TD_VID(pMeta->pVnode), uid, suid, schemaUid, sver,
            tableCode, tableTruncated, table.suid, table.version, table.skmVer,
            ownerCode, ownerTruncated, owner.version, owner.skmVer);
}

static void metaLogSchemaFailureSnapshot(SMeta *pMeta, tb_uid_t suid, tb_uid_t uid, int32_t sver) {
  enum { SCHEMA_DIAG_INTERVAL_MS = 5000 };
  // Process-wide budget shared by all vnodes. busy also prevents overlapping
  // samples when sampling/logging exceeds the interval; it protects nextMs.
  static int32_t busy = 0;
  static int64_t nextMs = 0;
  if (!(metaDebugFlag & DEBUG_DEBUG) || atomic_val_compare_exchange_32(&busy, 0, 1) != 0) {
    return;
  }

  int32_t savedErrno = terrno;
  int64_t now = taosGetMonoTimestampMs();
  if (now >= nextMs) {
    // Failed/contended attempts consume the budget too, avoiding a retry storm.
    nextMs = now + SCHEMA_DIAG_INTERVAL_MS;
    metaCollectSchemaFailureSnapshot(pMeta, suid, uid, sver);
  }
  terrno = savedErrno;
  (void)atomic_exchange_32(&busy, 0);
}

int32_t metaGetTbTSchemaEx(SMeta *pMeta, tb_uid_t suid, tb_uid_t uid, int32_t sver, STSchema **ppTSchema) {
  int32_t code = 0;
  int32_t lino;
  const int32_t requestedSver = sver;
  const char   *stage = "latest-schema";
  int32_t       storageCode = 0;

  void     *pData = NULL;
  int       nData = 0;
  SSkmDbKey skmDbKey;
  if (sver <= 0) {
    SMetaInfo info;
    if (metaGetInfo(pMeta, suid ? suid : uid, &info, NULL) == 0) {
      sver = info.skmVer;
    } else {
      TBC *pSkmDbC = NULL;
      int  c;

      skmDbKey.uid = suid ? suid : uid;
      skmDbKey.sver = INT32_MAX;

      // Take the lock before the cursor is opened on pMeta->pSkmDb: a meta compact replaces the tables under the
      // write lock, a cursor opened before the lock could point into the replaced storage.
      stage = "schema-cursor-open";
      metaRLock(pMeta);
      code = tdbTbcOpen(pMeta->pSkmDb, &pSkmDbC, NULL);
      if (code) {
        metaULock(pMeta);
        TSDB_CHECK_CODE(code, lino, _exit);
      }

      stage = "schema-cursor-seek";
      storageCode = tdbTbcMoveTo(pSkmDbC, &skmDbKey, sizeof(skmDbKey), &c);
      if (storageCode < 0) {
        tdbTbcClose(pSkmDbC);
        metaULock(pMeta);
        code = TSDB_CODE_NOT_FOUND;
        goto _exit;
      }

      if (c == 0) {
        tdbTbcClose(pSkmDbC);
        metaULock(pMeta);
        code = TSDB_CODE_FAILED;
        metaError("meta/query: incorrect c: %" PRId32 ".", c);
        goto _exit;
      }

      if (c < 0) {
        int32_t ret = tdbTbcMoveToPrev(pSkmDbC);
      }

      const void *pKey = NULL;
      int32_t     nKey = 0;
      int32_t     ret = tdbTbcGet(pSkmDbC, &pKey, &nKey, NULL, NULL);

      stage = "schema-cursor-entry";
      storageCode = ret;
      if (ret != 0 || ((SSkmDbKey *)pKey)->uid != skmDbKey.uid) {
        tdbTbcClose(pSkmDbC);
        metaULock(pMeta);
        code = TSDB_CODE_NOT_FOUND;
        goto _exit;
      }

      sver = ((SSkmDbKey *)pKey)->sver;

      tdbTbcClose(pSkmDbC);  // before the unlock, see metaCloseStorage()
      metaULock(pMeta);
    }
  }

  stage = "schema-version";
  if (!(sver > 0)) {
    code = TSDB_CODE_NOT_FOUND;
    goto _exit;
  }

  skmDbKey.uid = suid ? suid : uid;
  skmDbKey.sver = sver;
  stage = "schema-db-get";
  metaRLock(pMeta);
  storageCode = tdbTbGet(pMeta->pSkmDb, &skmDbKey, sizeof(SSkmDbKey), &pData, &nData);
  if (storageCode < 0) {
    metaULock(pMeta);
    code = TSDB_CODE_NOT_FOUND;
    goto _exit;
  }
  metaULock(pMeta);

  // decode
  SDecoder        dc = {0};
  SSchemaWrapper  schema;
  SSchemaWrapper *pSchemaWrapper = &schema;

  stage = "schema-decode";
  tDecoderInit(&dc, pData, nData);
  code = tDecodeSSchemaWrapper(&dc, pSchemaWrapper);
  tDecoderClear(&dc);
  tdbFree(pData);
  if (TSDB_CODE_SUCCESS != code) {
    taosMemoryFree(pSchemaWrapper->pSchema);
    goto _exit;
  }

  // convert
  stage = "schema-build";
  STSchema *pTSchema = tBuildTSchema(pSchemaWrapper->pSchema, pSchemaWrapper->nCols, pSchemaWrapper->version);
  if (pTSchema == NULL) {
    code = TSDB_CODE_OUT_OF_MEMORY;
  }

  *ppTSchema = pTSchema;
  taosMemoryFree(pSchemaWrapper->pSchema);

_exit:
  if (code != TSDB_CODE_SUCCESS) {
    int32_t savedErrno = terrno;
    // Preserve the underlying TDB result: callers still receive the original
    // API error, which maps failed schema reads to NOT_FOUND.
    metaError("vgId:%d, schema lookup failed, stage:%s, suid:%" PRId64
              ", uid:%" PRId64 ", schemaUid:%" PRId64
              ", requestedSver:%d, resolvedSver:%d, schemaBytes:%d"
              ", storageCode:0x%x(%s), code:0x%x(%s)",
              TD_VID(pMeta->pVnode), stage, suid, uid, suid ? suid : uid,
              requestedSver, sver, nData, storageCode, tstrerror(storageCode),
              code, tstrerror(code));
    // Skip extra diagnostics when NOT_FOUND masked an I/O/allocation error.
    if (code == TSDB_CODE_NOT_FOUND &&
        (storageCode == TSDB_CODE_SUCCESS || storageCode == TSDB_CODE_NOT_FOUND)) {
      metaLogSchemaFailureSnapshot(pMeta, suid, uid, sver);
    }
    terrno = savedErrno;
  }
  return code;
}

// N.B. Called by statusReq per second
int64_t metaGetTbNum(SMeta *pMeta) {
  // num of child tables (excluding normal tables , stables and others)

  /* int64_t num = 0; */
  /* vnodeGetAllCtbNum(pMeta->pVnode, &num); */

  return pMeta->pVnode->config.vndStats.numOfCTables + pMeta->pVnode->config.vndStats.numOfNTables;
}

void metaUpdTimeSeriesNum(SMeta *pMeta) {
  int64_t nCtbTimeSeries = 0;
  if (vnodeGetTimeSeriesNum(pMeta->pVnode, &nCtbTimeSeries) == 0) {
    atomic_store_64(&pMeta->pVnode->config.vndStats.numOfTimeSeries, nCtbTimeSeries);
  }
}

static FORCE_INLINE int64_t metaGetTimeSeriesNumImpl(SMeta *pMeta, bool forceUpd) {
  // sum of (number of columns of stable -  1) * number of ctables (excluding timestamp column)
  SVnodeStats *pStats = &pMeta->pVnode->config.vndStats;
  if (vnodeIsTimeSeriesExcluded(pMeta->pVnode)) {
    return 0;
  }
  if (forceUpd || pStats->numOfTimeSeries <= 0) {
    metaUpdTimeSeriesNum(pMeta);
  }

  return pStats->numOfTimeSeries + pStats->numOfNTimeSeries;
}

// type: 1 reported timeseries
int64_t metaGetTimeSeriesNum(SMeta *pMeta, int type) {
  int64_t nTimeSeries = metaGetTimeSeriesNumImpl(pMeta, false);
  if (type == 1) {
    atomic_store_64(&pMeta->pVnode->config.vndStats.numOfReportedTimeSeries, nTimeSeries);
  }
  return nTimeSeries;
}

typedef struct {
  SMeta   *pMeta;
  TBC     *pCur;
  tb_uid_t uid;
  void    *pKey;
  void    *pVal;
  int      kLen;
  int      vLen;
} SMSmaCursor;

SMSmaCursor *metaOpenSmaCursor(SMeta *pMeta, tb_uid_t uid) {
  SMSmaCursor *pSmaCur = NULL;
  SSmaIdxKey   smaIdxKey;
  int          ret;
  int          c;

  pSmaCur = (SMSmaCursor *)taosMemoryCalloc(1, sizeof(*pSmaCur));
  if (pSmaCur == NULL) {
    terrno = TSDB_CODE_OUT_OF_MEMORY;
    return NULL;
  }

  pSmaCur->pMeta = pMeta;
  pSmaCur->uid = uid;
  metaRLock(pMeta);

  ret = tdbTbcOpen(pMeta->pSmaIdx, &pSmaCur->pCur, NULL);
  if (ret < 0) {
    metaULock(pMeta);
    taosMemoryFree(pSmaCur);
    return NULL;
  }

  // move to the suid
  smaIdxKey.uid = uid;
  smaIdxKey.smaUid = INT64_MIN;
  ret = tdbTbcMoveTo(pSmaCur->pCur, &smaIdxKey, sizeof(smaIdxKey), &c);
  if (c > 0) {
    ret = tdbTbcMoveToNext(pSmaCur->pCur);
  }

  return pSmaCur;
}

void metaCloseSmaCursor(SMSmaCursor *pSmaCur) {
  if (pSmaCur) {
    // close the tdb cursor before the meta lock is released (see metaCloseStorage())
    if (pSmaCur->pCur) {
      tdbTbcClose(pSmaCur->pCur);
      pSmaCur->pCur = NULL;

      tdbFree(pSmaCur->pKey);
      tdbFree(pSmaCur->pVal);
    }
    if (pSmaCur->pMeta) metaULock(pSmaCur->pMeta);

    taosMemoryFree(pSmaCur);
  }
}

tb_uid_t metaSmaCursorNext(SMSmaCursor *pSmaCur) {
  int         ret;
  SSmaIdxKey *pSmaIdxKey;

  ret = tdbTbcNext(pSmaCur->pCur, &pSmaCur->pKey, &pSmaCur->kLen, &pSmaCur->pVal, &pSmaCur->vLen);
  if (ret < 0) {
    return 0;
  }

  pSmaIdxKey = pSmaCur->pKey;
  if (pSmaIdxKey->uid > pSmaCur->uid) {
    return 0;
  }

  return pSmaIdxKey->uid;
}

STSmaWrapper *metaGetSmaInfoByTable(SMeta *pMeta, tb_uid_t uid, bool deepCopy) {
  STSmaWrapper *pSW = NULL;
  SArray       *pSmaIds = NULL;
  SMetaReader   mr = {0};

  if (!(pSmaIds = metaGetSmaIdsByTable(pMeta, uid))) {
    return NULL;
  }

  pSW = taosMemoryCalloc(1, sizeof(*pSW));
  if (!pSW) {
    terrno = TSDB_CODE_OUT_OF_MEMORY;
    goto _err;
  }

  pSW->number = taosArrayGetSize(pSmaIds);
  pSW->tSma = taosMemoryCalloc(pSW->number, sizeof(STSma));

  if (!pSW->tSma) {
    terrno = TSDB_CODE_OUT_OF_MEMORY;
    goto _err;
  }

  metaReaderDoInit(&mr, pMeta, META_READER_LOCK, 0);
  int64_t smaId;
  int     smaIdx = 0;
  STSma  *pTSma = NULL;
  for (int i = 0; i < pSW->number; ++i) {
    smaId = *(tb_uid_t *)taosArrayGet(pSmaIds, i);
    if (metaReaderGetTableEntryByUid(&mr, smaId) < 0) {
      tDecoderClear(&mr.coder);
      metaWarn("vgId:%d, no entry for tbId:%" PRIi64 ", smaId:%" PRIi64, TD_VID(pMeta->pVnode), uid, smaId);
      continue;
    }
    tDecoderClear(&mr.coder);
    pTSma = pSW->tSma + smaIdx;
    memcpy(pTSma, mr.me.smaEntry.tsma, sizeof(STSma));
    if (deepCopy) {
      if (pTSma->exprLen > 0) {
        if (!(pTSma->expr = taosMemoryCalloc(1, pTSma->exprLen))) {
          terrno = TSDB_CODE_OUT_OF_MEMORY;
          goto _err;
        }
        memcpy((void *)pTSma->expr, mr.me.smaEntry.tsma->expr, pTSma->exprLen);
      }
      if (pTSma->tagsFilterLen > 0) {
        if (!(pTSma->tagsFilter = taosMemoryCalloc(1, pTSma->tagsFilterLen))) {
          terrno = TSDB_CODE_OUT_OF_MEMORY;
          goto _err;
        }
      }
      memcpy((void *)pTSma->tagsFilter, mr.me.smaEntry.tsma->tagsFilter, pTSma->tagsFilterLen);
    } else {
      pTSma->exprLen = 0;
      pTSma->expr = NULL;
      pTSma->tagsFilterLen = 0;
      pTSma->tagsFilter = NULL;
    }

    ++smaIdx;
  }

  if (smaIdx <= 0) goto _err;
  pSW->number = smaIdx;

  metaReaderClear(&mr);
  taosArrayDestroy(pSmaIds);
  return pSW;
_err:
  metaReaderClear(&mr);
  taosArrayDestroy(pSmaIds);
  pSW = tFreeTSmaWrapper(pSW, deepCopy);
  return NULL;
}

STSma *metaGetSmaInfoByIndex(SMeta *pMeta, int64_t indexUid) {
  STSma      *pTSma = NULL;
  SMetaReader mr = {0};
  metaReaderDoInit(&mr, pMeta, META_READER_LOCK, 0);
  if (metaReaderGetTableEntryByUid(&mr, indexUid) < 0) {
    metaWarn("vgId:%d, failed to get table entry for smaId:%" PRIi64, TD_VID(pMeta->pVnode), indexUid);
    metaReaderClear(&mr);
    return NULL;
  }
  pTSma = (STSma *)taosMemoryMalloc(sizeof(STSma));
  if (!pTSma) {
    terrno = TSDB_CODE_OUT_OF_MEMORY;
    metaReaderClear(&mr);
    return NULL;
  }

  memcpy(pTSma, mr.me.smaEntry.tsma, sizeof(STSma));

  metaReaderClear(&mr);
  return pTSma;
}

SArray *metaGetSmaIdsByTable(SMeta *pMeta, tb_uid_t uid) {
  SArray     *pUids = NULL;
  SSmaIdxKey *pSmaIdxKey = NULL;

  SMSmaCursor *pCur = metaOpenSmaCursor(pMeta, uid);
  if (!pCur) {
    return NULL;
  }

  while (1) {
    tb_uid_t id = metaSmaCursorNext(pCur);
    if (id == 0) {
      break;
    }

    if (!pUids) {
      pUids = taosArrayInit(16, sizeof(tb_uid_t));
      if (!pUids) {
        terrno = TSDB_CODE_OUT_OF_MEMORY;
        metaCloseSmaCursor(pCur);
        return NULL;
      }
    }

    pSmaIdxKey = (SSmaIdxKey *)pCur->pKey;

    if (!taosArrayPush(pUids, &pSmaIdxKey->smaUid)) {
      terrno = TSDB_CODE_OUT_OF_MEMORY;
      metaCloseSmaCursor(pCur);
      taosArrayDestroy(pUids);
      return NULL;
    }
  }

  metaCloseSmaCursor(pCur);
  return pUids;
}

SArray *metaGetSmaTbUids(SMeta *pMeta) {
  SArray     *pUids = NULL;
  SSmaIdxKey *pSmaIdxKey = NULL;
  tb_uid_t    lastUid = 0;

  SMSmaCursor *pCur = metaOpenSmaCursor(pMeta, 0);
  if (!pCur) {
    return NULL;
  }

  while (1) {
    tb_uid_t uid = metaSmaCursorNext(pCur);
    if (uid == 0) {
      break;
    }

    if (lastUid == uid) {
      continue;
    }

    lastUid = uid;

    if (!pUids) {
      pUids = taosArrayInit(16, sizeof(tb_uid_t));
      if (!pUids) {
        terrno = TSDB_CODE_OUT_OF_MEMORY;
        metaCloseSmaCursor(pCur);
        return NULL;
      }
    }

    if (!taosArrayPush(pUids, &uid)) {
      terrno = TSDB_CODE_OUT_OF_MEMORY;
      metaCloseSmaCursor(pCur);
      taosArrayDestroy(pUids);
      return NULL;
    }
  }

  metaCloseSmaCursor(pCur);
  return pUids;
}

#endif

const void *metaGetTableTagVal(const void *pTag, int16_t type, STagVal *val) {
  STag *tag = (STag *)pTag;
  if (type == TSDB_DATA_TYPE_JSON) {
    return tag;
  }
  bool find = tTagGet(tag, val);

  if (!find) {
    return NULL;
  }

  return val;
}

typedef struct {
  SMeta   *pMeta;
  TBC     *pCur;
  tb_uid_t suid;
  int16_t  cid;
  int16_t  type;
  void    *pKey;
  void    *pVal;
  int32_t  kLen;
  int32_t  vLen;
} SIdxCursor;

int32_t metaFilterCreateTime(void *pVnode, SMetaFltParam *arg, SArray *pUids) {
  SMeta         *pMeta = ((SVnode *)pVnode)->pMeta;
  SMetaFltParam *param = arg;
  int32_t        ret = 0;

  SIdxCursor *pCursor = NULL;
  pCursor = (SIdxCursor *)taosMemoryCalloc(1, sizeof(SIdxCursor));
  if (pCursor == NULL) {
    return terrno;
  }
  pCursor->pMeta = pMeta;
  pCursor->suid = param->suid;
  pCursor->cid = param->cid;
  pCursor->type = param->type;

  metaRLock(pMeta);
  ret = tdbTbcOpen(pMeta->pBtimeIdx, &pCursor->pCur, NULL);
  if (ret != 0) {
    goto END;
  }
  int64_t uidLimit = param->reverse ? INT64_MAX : 0;

  SBtimeIdxKey  btimeKey = {.btime = *(int64_t *)(param->val), .uid = uidLimit};
  SBtimeIdxKey *pBtimeKey = &btimeKey;

  int cmp = 0;
  if (tdbTbcMoveTo(pCursor->pCur, &btimeKey, sizeof(btimeKey), &cmp) < 0) {
    goto END;
  }

  int32_t valid = 0;
  int32_t count = 0;

  static const int8_t TRY_ERROR_LIMIT = 1;
  do {
    void   *entryKey = NULL;
    int32_t nEntryKey = -1;
    valid = tdbTbcGet(pCursor->pCur, (const void **)&entryKey, &nEntryKey, NULL, NULL);
    if (valid < 0) break;

    SBtimeIdxKey *p = entryKey;
    if (count > TRY_ERROR_LIMIT) break;

    terrno = TSDB_CODE_SUCCESS;
    int32_t cmp = (*param->filterFunc)((void *)&p->btime, (void *)&pBtimeKey->btime, param->type);
    if (terrno != TSDB_CODE_SUCCESS) {
      ret = terrno;
      break;
    }
    if (cmp == 0) {
      if (taosArrayPush(pUids, &p->uid) == NULL) {
        ret = terrno;
        break;
      }
    } else {
      if (param->equal == true) {
        if (count > TRY_ERROR_LIMIT) break;
        count++;
      }
    }
    valid = param->reverse ? tdbTbcMoveToPrev(pCursor->pCur) : tdbTbcMoveToNext(pCursor->pCur);
    if (valid < 0) break;
  } while (1);

END:
  // close the tdb cursor before the meta lock is released (see metaCloseStorage())
  if (pCursor->pCur) tdbTbcClose(pCursor->pCur);
  if (pCursor->pMeta) metaULock(pCursor->pMeta);
  taosMemoryFree(pCursor);
  return ret;
}

int32_t metaFilterTableName(void *pVnode, SMetaFltParam *arg, SArray *pUids) {
  SMeta         *pMeta = ((SVnode *)pVnode)->pMeta;
  SMetaFltParam *param = arg;
  int32_t        ret = 0;
  char          *buf = NULL;

  STagIdxKey *pKey = NULL;
  int32_t     nKey = 0;

  SIdxCursor *pCursor = NULL;
  pCursor = (SIdxCursor *)taosMemoryCalloc(1, sizeof(SIdxCursor));
  if (pCursor == NULL) {
    return terrno;
  }
  pCursor->pMeta = pMeta;
  pCursor->suid = param->suid;
  pCursor->cid = param->cid;
  pCursor->type = param->type;

  char *pName = param->val;

  metaRLock(pMeta);
  ret = tdbTbcOpen(pMeta->pNameIdx, &pCursor->pCur, NULL);
  if (ret != 0) {
    goto END;
  }

  int cmp = 0;
  if (tdbTbcMoveTo(pCursor->pCur, pName, strlen(pName) + 1, &cmp) < 0) {
    goto END;
  }
  int32_t valid = 0;
  int32_t count = 0;

  int32_t TRY_ERROR_LIMIT = 1;
  do {
    void   *pEntryKey = NULL, *pEntryVal = NULL;
    int32_t nEntryKey = -1, nEntryVal = 0;
    valid = tdbTbcGet(pCursor->pCur, (const void **)pEntryKey, &nEntryKey, (const void **)&pEntryVal, &nEntryVal);
    if (valid < 0) break;

    if (count > TRY_ERROR_LIMIT) break;

    char *pTableKey = (char *)pEntryKey;
    terrno = TSDB_CODE_SUCCESS;
    cmp = (*param->filterFunc)(pTableKey, pName, pCursor->type);
    if (terrno != TSDB_CODE_SUCCESS) {
      ret = terrno;
      goto END;
    }
    if (cmp == 0) {
      tb_uid_t tuid = *(tb_uid_t *)pEntryVal;
      if (taosArrayPush(pUids, &tuid) == NULL) {
        ret = terrno;
        goto END;
      }
    } else {
      if (param->equal == true) {
        if (count > TRY_ERROR_LIMIT) break;
        count++;
      }
    }
    valid = param->reverse ? tdbTbcMoveToPrev(pCursor->pCur) : tdbTbcMoveToNext(pCursor->pCur);
    if (valid < 0) {
      break;
    }
  } while (1);

END:
  // close the tdb cursor before the meta lock is released (see metaCloseStorage())
  if (pCursor->pCur) tdbTbcClose(pCursor->pCur);
  if (pCursor->pMeta) metaULock(pCursor->pMeta);
  taosMemoryFree(buf);
  taosMemoryFree(pKey);

  taosMemoryFree(pCursor);

  return ret;
}
int32_t metaFilterTtl(void *pVnode, SMetaFltParam *arg, SArray *pUids) {
  SMeta         *pMeta = ((SVnode *)pVnode)->pMeta;
  SMetaFltParam *param = arg;
  int32_t        ret = 0;
  char          *buf = NULL;

  STtlIdxKey *pKey = NULL;
  int32_t     nKey = 0;

  SIdxCursor *pCursor = NULL;
  pCursor = (SIdxCursor *)taosMemoryCalloc(1, sizeof(SIdxCursor));
  if (pCursor == NULL) {
    return terrno;
  }
  pCursor->pMeta = pMeta;
  pCursor->suid = param->suid;
  pCursor->cid = param->cid;
  pCursor->type = param->type;

  metaRLock(pMeta);
  // ret = tdbTbcOpen(pMeta->pTtlIdx, &pCursor->pCur, NULL);

END:
  // close the tdb cursor before the meta lock is released (see metaCloseStorage())
  if (pCursor->pCur) tdbTbcClose(pCursor->pCur);
  if (pCursor->pMeta) metaULock(pCursor->pMeta);
  taosMemoryFree(buf);
  taosMemoryFree(pKey);

  taosMemoryFree(pCursor);

  return ret;
  // impl later
  return 0;
}
int32_t metaFilterTableIds(void *pVnode, SMetaFltParam *arg, SArray *pUids) {
  SMeta         *pMeta = ((SVnode *)pVnode)->pMeta;
  SMetaFltParam *param = arg;

  SMetaEntry oStbEntry = {0};
  int32_t    code = 0;
  void      *pData = NULL;
  int        nData = 0;

  SDecoder    dc = {0};
  STbDbKey    tbDbKey = {0};
  STagIdxKey *pKey = NULL;
  int32_t     nKey = 0;

  SIdxCursor *pCursor = NULL;
  pCursor = (SIdxCursor *)taosMemoryCalloc(1, sizeof(SIdxCursor));
  if (!pCursor) {
    return terrno;
  }
  pCursor->pMeta = pMeta;
  pCursor->suid = param->suid;
  pCursor->cid = param->cid;
  pCursor->type = param->type;

  metaRLock(pMeta);

  TAOS_CHECK_GOTO(tdbTbGet(pMeta->pUidIdx, &param->suid, sizeof(tb_uid_t), &pData, &nData), NULL, END);

  tbDbKey.uid = param->suid;
  tbDbKey.version = ((SUidIdxVal *)pData)[0].version;

  TAOS_CHECK_GOTO(tdbTbGet(pMeta->pTbDb, &tbDbKey, sizeof(tbDbKey), &pData, &nData), NULL, END);

  tDecoderInit(&dc, pData, nData);

  code = metaDecodeEntry(&dc, &oStbEntry);
  if (code) {
    tDecoderClear(&dc);
    goto END;
  }

  if (oStbEntry.stbEntry.schemaTag.pSchema == NULL || oStbEntry.stbEntry.schemaTag.pSchema == NULL) {
    TAOS_CHECK_GOTO(TSDB_CODE_INVALID_PARA, NULL, END);
  }

  code = TSDB_CODE_INVALID_PARA;

  for (int i = 0; i < oStbEntry.stbEntry.schemaTag.nCols; i++) {
    SSchema *schema = oStbEntry.stbEntry.schemaTag.pSchema + i;
    if (IS_IDX_ON(schema)) {
      if (schema->colId == param->cid && param->type == schema->type) {
        code = 0;
        break;
      }
    }
  }

  TAOS_CHECK_GOTO(code, NULL, END);

  code = tdbTbcOpen(pMeta->pTagIdx, &pCursor->pCur, NULL);
  if (code != 0) {
    TAOS_CHECK_GOTO(terrno, NULL, END);
  }

  int32_t nTagData = 0;
  void   *tagData = NULL;
  bool    nullMatch = (param->matchType == SMETA_FLT_MATCH_IS_NULL ||
                       param->matchType == SMETA_FLT_MATCH_IS_NOT_NULL);
  int     expectedNull = (param->matchType == SMETA_FLT_MATCH_IS_NULL) ? 1 : 0;

  if (!nullMatch) {
    if (param->val == NULL) {
      metaError("vgId:%d, failed to filter NULL data", TD_VID(pMeta->pVnode));
      code = TSDB_CODE_INVALID_PARA;
      goto END;
    }
    if (IS_VAR_DATA_TYPE(param->type)) {
      // NCHAR probe constants are converted to UCS-4 by index execution before
      // parameter initialization; the tag-index key uses the same encoding.
      tagData = varDataVal(param->val);
      nTagData = varDataLen(param->val);
    } else {
      tagData = param->val;
      nTagData = tDataTypes[param->type].bytes;
    }
    TAOS_CHECK_GOTO(metaCreateTagIdxKey(pCursor->suid, pCursor->cid, tagData, nTagData, pCursor->type,
                                        param->reverse ? INT64_MAX : INT64_MIN, &pKey, &nKey),
                    NULL, END);
  } else {
    // NULL entries carry isNull=1 and sort before non-NULL entries of the same tag. Seek to the start of that range
    // and walk forward: IS NULL stops at the first non-NULL entry, IS NOT NULL skips the NULL entries.
    int32_t probeLen = IS_VAR_DATA_TYPE(param->type) ? 0 : tDataTypes[param->type].bytes;
    TAOS_CHECK_GOTO(metaCreateTagIdxKey(pCursor->suid, pCursor->cid, NULL, probeLen, pCursor->type, INT64_MIN,
                                        &pKey, &nKey),
                    NULL, END);
  }

  int cmp = 0;
  TAOS_CHECK_GOTO(tdbTbcMoveTo(pCursor->pCur, pKey, nKey, &cmp), 0, END);

  int     count = 0;
  int32_t valid = 0;
  bool    found = false;

  static const int8_t TRY_ERROR_LIMIT = 1;

  /// src:   [[suid, cid1, type1]....[suid, cid2, type2]....[suid, cid3, type3]...]
  /// target:                        [suid, cid2, type2]
  int diffCidCount = 0;
  do {
    void   *entryKey = NULL, *entryVal = NULL;
    int32_t nEntryKey, nEntryVal;

    valid = tdbTbcGet(pCursor->pCur, (const void **)&entryKey, &nEntryKey, (const void **)&entryVal, &nEntryVal);
    if (valid < 0) {
      break;
    }
    if (count > TRY_ERROR_LIMIT) {
      break;
    }

    STagIdxKey *p = entryKey;
    if (p == NULL) break;

    if (p->type != pCursor->type || p->suid != pCursor->suid || p->cid != pCursor->cid) {
      if (nullMatch) {
        // tdbTbcMoveTo() may leave the cursor at the key immediately before the lower bound. Walk forward
        // while the current key still sorts before the target tag group; stop once it is past that group.
        bool before = (p->suid < pCursor->suid) ||
                      (p->suid == pCursor->suid && p->cid < pCursor->cid) ||
                      (p->suid == pCursor->suid && p->cid == pCursor->cid && p->type < pCursor->type);
        if (!before) break;
        valid = tdbTbcMoveToNext(pCursor->pCur);
        if (valid < 0) {
          code = valid;
          break;
        }
        continue;
      }
      if (found == true) break;  //
      if (diffCidCount > TRY_ERROR_LIMIT) break;
      diffCidCount++;
      count++;
      valid = param->reverse ? tdbTbcMoveToPrev(pCursor->pCur) : tdbTbcMoveToNext(pCursor->pCur);
      if (valid < 0) {
        code = valid;
        break;
      } else {
        continue;
      }
    }

    if (nullMatch) {
      if (p->isNull != expectedNull) {
        // NULL keys sort before non-NULL keys: for IS NULL this ends the NULL range; for IS NOT NULL skip them.
        if (param->matchType == SMETA_FLT_MATCH_IS_NULL) break;
      } else {
        tb_uid_t tuid = 0;
        if (IS_VAR_DATA_TYPE(p->type)) {
          tuid = *(tb_uid_t *)(p->data + varDataTLen(p->data));
        } else {
          tuid = *(tb_uid_t *)(p->data + tDataTypes[p->type].bytes);
        }
        if (taosArrayPush(pUids, &tuid) == NULL) {
          TAOS_CHECK_GOTO(terrno, NULL, END);
        }
      }
      valid = tdbTbcMoveToNext(pCursor->pCur);
      if (valid < 0) {
        code = valid;
        break;
      }
      continue;
    }

    if (p->isNull) {
      // NULL values never satisfy a comparison. In a reverse scan they are the last keys of the tag group
      // (NULL sorts before every non-NULL value), so the scan is done; in a forward scan just skip them.
      if (param->reverse) break;
      valid = tdbTbcMoveToNext(pCursor->pCur);
      if (valid < 0) {
        code = valid;
        break;
      }
      continue;
    }

    terrno = TSDB_CODE_SUCCESS;
    int32_t cmp = (*param->filterFunc)(p->data, pKey->data, pKey->type);
    if (terrno != TSDB_CODE_SUCCESS) {
      TAOS_CHECK_GOTO(terrno, NULL, END);
      break;
    }
    if (cmp == 0) {
      // match
      tb_uid_t tuid = 0;
      if (IS_VAR_DATA_TYPE(pKey->type)) {
        tuid = *(tb_uid_t *)(p->data + varDataTLen(p->data));
      } else {
        tuid = *(tb_uid_t *)(p->data + tDataTypes[pCursor->type].bytes);
      }
      if (taosArrayPush(pUids, &tuid) == NULL) {
        TAOS_CHECK_GOTO(terrno, NULL, END);
      }
      found = true;
    } else {
      if (param->equal == true) {
        if (count > TRY_ERROR_LIMIT) break;
        count++;
      }
    }
    valid = param->reverse ? tdbTbcMoveToPrev(pCursor->pCur) : tdbTbcMoveToNext(pCursor->pCur);
    if (valid < 0) {
      code = valid;
      break;
    }
  } while (1);

END:
  // close the tdb cursor before the meta lock is released (see metaCloseStorage())
  if (pCursor->pCur) tdbTbcClose(pCursor->pCur);
  if (pCursor->pMeta) metaULock(pCursor->pMeta);
  if (oStbEntry.pBuf) taosMemoryFree(oStbEntry.pBuf);
  tDecoderClear(&dc);
  tdbFree(pData);

  taosMemoryFree(pKey);

  taosMemoryFree(pCursor);

  return code;
}

static int32_t metaGetTableTagByUidVersion(SMeta *pMeta, int64_t suid, int64_t uid, int64_t version, void** tag) {
  void   *val = NULL;
  int32_t len = 0;
  int ret = 0;

  if (version != -1) {
    SMetaReader mr = {0};
    metaReaderDoInit(&mr, pMeta, META_READER_NOLOCK, 0);
    // A batch SET TAG writes many UIDs at one WAL version. Avoid rescanning
    // that version's records for each UID when its exact entry is present.
    ret = metaGetTableEntryByVersion(&mr, version, uid);
    if (ret == TSDB_CODE_PAR_TABLE_NOT_EXIST) {
      if (getUidVersion(&mr, &version, uid) != 0) {
        version = -1;
      }
      ret = metaGetTableEntryByVersion(&mr, version, uid);
    }
    if (ret == 0) {
      // ctbEntry/ntbEntry share a union: child tables carry tags in ctbEntry.pTags, normal and
      // virtual-normal tables carry owned tags in ntbEntry.pTags (NULL when tag-less).
      const STag *pTags = NULL;
      if (mr.me.type == TSDB_NORMAL_TABLE || mr.me.type == TSDB_VIRTUAL_NORMAL_TABLE) {
        pTags = (const STag *)mr.me.ntbEntry.pTags;
      } else {
        pTags = (const STag *)mr.me.ctbEntry.pTags;
      }
      if (pTags != NULL) {
        val = (void *)pTags;
        len = pTags->len;
        *tag = taosMemoryMalloc(len);
        if (*tag) {
          memcpy(*tag, val, len);
        } else {
          ret = terrno;
        }
      }
    }
    metaReaderClear(&mr);
  } else {
    SCtbIdxKey ctbIdxKey = {.suid = suid, .uid = uid};
    ret = tdbTbGet(pMeta->pCtbIdx, &ctbIdxKey, sizeof(SCtbIdxKey), &val, &len);
    if (ret == 0) {
      *tag = taosMemoryMalloc(len);
      if (*tag) {
        memcpy(*tag, val, len);
      } else {
        ret = terrno;
      }
      tdbFree(val);
    } else {
      // normal / virtual-normal tables are not indexed in pCtbIdx; fetch the entry directly and
      // copy the owned tags so tag-cond pruning sees them (NULL when tag-less).
      SMetaEntry *pEntry = NULL;
      ret = 0;
      if (metaFetchEntryByUid(pMeta, uid, &pEntry) == 0 && pEntry != NULL) {
        if (pEntry->type == TSDB_NORMAL_TABLE || pEntry->type == TSDB_VIRTUAL_NORMAL_TABLE) {
          if (pEntry->ntbEntry.pTags != NULL) {
            const STag *pTags = (const STag *)pEntry->ntbEntry.pTags;
            *tag = taosMemoryMalloc(pTags->len);
            if (*tag) {
              memcpy(*tag, pTags, pTags->len);
            } else {
              ret = terrno;
            }
          }
          metaFetchEntryFree(&pEntry);
        } else {
          // a non-ntb entry (e.g. a child table) missing from pCtbIdx is an index inconsistency --
          // surface the original lookup failure instead of silently treating it as tag-less.
          int32_t type = pEntry->type;
          metaFetchEntryFree(&pEntry);
          ret = TSDB_CODE_INTERNAL_ERROR;
          metaError("vgId:%d, table uid:%" PRId64 " type:%d missing from ctbIdx", TD_VID(pMeta->pVnode), uid, type);
        }
      }
    }
  }

  return ret;
}

/**
 * batch-meta-txn: if uid has an uncommitted PRE_ALTER, return the old tag blob
 * from pTbDb at txnOrigVer so that non-owning readers see the pre-alter value.
 * Returns a taosMemoryMalloc'd buffer on redirect (caller owns), NULL otherwise.
 * Must be called under metaRLock (held by the caller).
 */
static void *metaGetOldTagIfPreAlter(SMeta *pMeta, tb_uid_t uid, int64_t txnId, int32_t *pOutLen) {
  void   *pTxnVal = NULL;
  int32_t txnValLen = 0;
  if (tdbTbGet(pMeta->pTxnIdx, &uid, sizeof(uid), &pTxnVal, &txnValLen) != 0) {
    return NULL;
  }
  STxnIdxVal txnVal = *(const STxnIdxVal *)pTxnVal;
  tdbFree(pTxnVal);

  if (txnVal.txnStatus != META_TXN_PRE_ALTER || txnVal.txnOrigVer < 0) {
    return NULL;
  }
  // Read-your-own-writes: the txn that made the alter sees its new tag value, only other readers
  // (and non-txn readers, txnId == 0) are redirected to the pre-alter value.
  if (txnId != 0 && txnVal.txnId == txnId) {
    return NULL;
  }
  // If the txn is already committed the dirty pCtbIdx value is correct  -  no redirect.
  if (metaGetTxnMetaStatus(pMeta, txnVal.txnId) == TXN_META_COMMITTED) {
    return NULL;
  }

  // Read old entry from pTbDb at txnOrigVer.
  void    *pOldBuf = NULL;
  int32_t  oldLen = 0;
  STbDbKey oldKey = {.version = txnVal.txnOrigVer, .uid = uid};
  if (tdbTbGet(pMeta->pTbDb, &oldKey, sizeof(oldKey), &pOldBuf, &oldLen) != 0) {
    return NULL;
  }

  SDecoder   dc = {0};
  SMetaEntry me = {0};
  tDecoderInit(&dc, pOldBuf, oldLen);
  void *result = NULL;
  if (metaDecodeEntry(&dc, &me) == 0) {
    // ctbEntry/ntbEntry share a union: child tables carry tags in ctbEntry.pTags, normal and
    // virtual-normal tables carry owned tags in ntbEntry.pTags.
    const STag *pOldTags = NULL;
    if (me.type == TSDB_CHILD_TABLE || me.type == TSDB_VIRTUAL_CHILD_TABLE) {
      pOldTags = (const STag *)me.ctbEntry.pTags;
    } else if (me.type == TSDB_NORMAL_TABLE || me.type == TSDB_VIRTUAL_NORMAL_TABLE) {
      pOldTags = (const STag *)me.ntbEntry.pTags;
    }
    if (pOldTags != NULL) {
      result = taosMemoryMalloc(pOldTags->len);
      if (result != NULL) {
        memcpy(result, pOldTags, pOldTags->len);
        *pOutLen = pOldTags->len;
      }
    }
  }
  tDecoderClear(&dc);
  tdbFree(pOldBuf);
  return result;
}
int32_t metaGetTableTagsByUidsVersion(void *pVnode, int64_t suid, SArray *uidList, int64_t version, int64_t txnId) {
  SMeta        *pMeta = ((SVnode *)pVnode)->pMeta;
  const int32_t LIMIT = 128;

  int32_t isLock = false;
  int32_t sz = uidList ? taosArrayGetSize(uidList) : 0;
  for (int i = 0; i < sz; i++) {
    STUidTagInfo *p = taosArrayGet(uidList, i);
    if (p->pTagVal != NULL) continue;

    if (i % LIMIT == 0) {
      if (isLock) metaULock(pMeta);

      metaRLock(pMeta);
      isLock = true;
    }
    // batch-meta-txn: redirect uncommitted PRE_ALTER to the old tag
    if (metaHasPendingTxnEntries(pMeta)) {
      int32_t oldLen = 0;
      void   *pOldTags = metaGetOldTagIfPreAlter(pMeta, p->uid, txnId, &oldLen);
      if (pOldTags != NULL) {
        p->pTagVal = pOldTags;
        continue;
      }
    }
    int32_t code = metaGetTableTagByUidVersion(pMeta, suid, p->uid, version, &p->pTagVal);
    if (code != 0) {
      metaError("vgId:%d, failed to table tags, code:%d, suid: %" PRId64 ", uid: %" PRId64 " version: %" PRId64, TD_VID(pMeta->pVnode), code, suid, p->uid, version);
    }
  }
  if (isLock) metaULock(pMeta);
  return 0;
}

int32_t metaGetTableTags(void *pVnode, uint64_t suid, SArray *pUidTagInfo, int64_t txnId) {
  SMeta       *pMeta = ((SVnode *)pVnode)->pMeta;
  SMCtbCursor *pCur = metaOpenCtbCursor(pVnode, suid, 1, txnId);
  if (!pCur) {
    TAOS_RETURN(TSDB_CODE_OUT_OF_MEMORY);
  }

  while (1) {
    tb_uid_t uid = metaCtbCursorNext(pCur);
    if (uid == 0) {
      metaDebug("got uid 0 and uidTagSize:%d", (int32_t)taosArrayGetSize(pUidTagInfo));
      break;
    }

    STUidTagInfo info = {.uid = uid};

    // batch-meta-txn: redirect uncommitted PRE_ALTER to the old tag blob
    if (metaHasPendingTxnEntries(pMeta)) {
      int32_t oldLen = 0;
      void   *pOldTags = metaGetOldTagIfPreAlter(pMeta, uid, txnId, &oldLen);
      if (pOldTags != NULL) {
        info.pTagVal = pOldTags;
        if (taosArrayPush(pUidTagInfo, &info) == NULL) {
          taosMemoryFree(pOldTags);
          metaCloseCtbCursor(pCur);
          return terrno;
        }
        continue;
      }
    }

    info.pTagVal = taosMemoryMalloc(pCur->vLen);
    if (!info.pTagVal) {
      metaCloseCtbCursor(pCur);
      return terrno;
    }
    memcpy(info.pTagVal, pCur->pVal, pCur->vLen);
    if (taosArrayPush(pUidTagInfo, &info) == NULL) {
      taosMemoryFreeClear(info.pTagVal);
      metaCloseCtbCursor(pCur);
      return terrno;
    }
  }
  metaCloseCtbCursor(pCur);
  return TSDB_CODE_SUCCESS;
}

int32_t metaFlagCache(SVnode *pVnode) {
  SMStbCursor *pCur = metaOpenStbCursor(pVnode->pMeta, 0);
  if (!pCur) {
    return terrno;
  }

  SArray *suids = NULL;
  while (1) {
    tb_uid_t id = metaStbCursorNext(pCur);
    if (id == 0) {
      break;
    }

    if (!suids) {
      suids = taosArrayInit(8, sizeof(tb_uid_t));
      if (!suids) {
        metaCloseStbCursor(pCur);
        return terrno;
      }
    }

    if (taosArrayPush(suids, &id) == NULL) {
      metaCloseStbCursor(pCur);
      taosArrayDestroy(suids);
      return terrno;
    }
  }

  metaCloseStbCursor(pCur);

  for (int idx = 0; suids && idx < TARRAY_SIZE(suids); ++idx) {
    tb_uid_t id = ((tb_uid_t *)TARRAY_DATA(suids))[idx];
    STsdb   *pTsdb = pVnode->pTsdb;
    SMeta   *pMeta = pVnode->pMeta;
    SArray  *uids = NULL;

    metaRLock(pMeta);  // the async txn vacuum may already be resuming on this vnode
    int32_t code = metaGetChildUidsOfSuperTable(pMeta, id, &uids);
    metaULock(pMeta);
    if (code) {
      metaError("vgId:%d, failed to get subtables, suid:%" PRId64 " since %s.", TD_VID(pVnode), id, tstrerror(code));

      taosArrayDestroy(uids);
      taosArrayDestroy(suids);

      return code;
    }

    if (uids && TARRAY_SIZE(uids) > 0) {
      STSchema *pTSchema = NULL;

      code = metaGetTbTSchemaEx(pMeta, id, id, -1, &pTSchema);
      if (code) {
        metaError("vgId:%d, failed to get schema, suid:%" PRId64 " since %s.", TD_VID(pVnode), id, tstrerror(code));

        taosArrayDestroy(uids);
        taosArrayDestroy(suids);

        return code;
      }

      int32_t nCol = pTSchema->numOfCols;
      for (int32_t i = 0; i < nCol; ++i) {
        int16_t cid = pTSchema->columns[i].colId;
        int8_t  col_type = pTSchema->columns[i].type;

        code = tsdbCacheNewSTableColumn(pTsdb, uids, cid, col_type);
        if (code) {
          metaError("vgId:%d, failed to flag cache, suid:%" PRId64 " since %s.", TD_VID(pVnode), id, tstrerror(code));

          tDestroyTSchema(pTSchema);
          taosArrayDestroy(uids);
          taosArrayDestroy(suids);

          return code;
        }
      }

      tDestroyTSchema(pTSchema);
    }

    taosArrayDestroy(uids);
  }

  taosArrayDestroy(suids);

  return TSDB_CODE_SUCCESS;
}

int32_t metaGetInfo(SMeta *pMeta, int64_t uid, SMetaInfo *pInfo, SMetaReader *pReader) {
  int32_t code = 0;
  void   *pData = NULL;
  int     nData = 0;
  int     lock = 0;

  if (pReader && !(pReader->flags & META_READER_NOLOCK)) {
    lock = 1;
  }

  if (!lock) metaRLock(pMeta);

  // search cache
  if (metaCacheGet(pMeta, uid, pInfo) == 0) {
    if (!lock) metaULock(pMeta);
    goto _exit;
  }

  // search TDB
  if ((code = tdbTbGet(pMeta->pUidIdx, &uid, sizeof(uid), &pData, &nData)) < 0) {
    // not found
    if (!lock) metaULock(pMeta);
    goto _exit;
  }

  if (!lock) metaULock(pMeta);

  pInfo->uid = uid;
  pInfo->suid = ((SUidIdxVal *)pData)->suid;
  pInfo->version = ((SUidIdxVal *)pData)->version;
  pInfo->skmVer = ((SUidIdxVal *)pData)->skmVer;

  if (lock) {
    metaULock(pReader->pMeta);
    // metaReaderReleaseLock(pReader);
  }
  // Refill the cache opportunistically: never block the read path on the write
  // lock. If another writer holds it, skip this refill; the write path or a
  // later reader that misses the cache will fill it in.
  int32_t savedTerrno = terrno;
  if (taosThreadRwlockTryWrlock(&pMeta->lock) == 0) {
    int32_t ret = metaCacheUpsert(pMeta, pInfo);
    if (ret != 0) {
      metaError("vgId:%d, failed to upsert cache, uid:%" PRId64, TD_VID(pMeta->pVnode), uid);
    }
    metaULock(pMeta);
  } else {
    // A contended try-lock is a normal skip, not an error for this read.
    terrno = savedTerrno;
  }

  if (lock) {
    metaRLock(pReader->pMeta);
  }

_exit:
  tdbFree(pData);
  return code;
}

int32_t metaGetStbStats(void *pVnode, int64_t uid, int64_t *numOfTables, int32_t *numOfCols, int8_t *flags) {
  int32_t code = 0;

  if (!numOfTables && !numOfCols) goto _exit;

  SVnode *pVnodeObj = pVnode;
  metaRLock(pVnodeObj->pMeta);

  // fast path: search cache
  SMetaStbStats state = {0};
  if (metaStatsCacheGet(pVnodeObj->pMeta, uid, &state) == TSDB_CODE_SUCCESS) {
    metaULock(pVnodeObj->pMeta);
    if (numOfTables) *numOfTables = state.ctbNum;
    if (numOfCols) *numOfCols = state.colNum;
    if (flags) *flags = state.flags;
    goto _exit;
  }
  metaULock(pVnodeObj->pMeta);

  // slow path: search TDB and fill the cache under ONE write lock. Releasing the lock between the TDB
  // read and the cache upsert lets a concurrent child table create / alter stb run while the cache has
  // no entry (metaUpdateStbStats is a no-op on a miss), after which a stale ctbNum/colNum would be
  // upserted and every later incremental update (ctbNum * deltaCol) would be computed from it.
  // The helpers below do not take the meta lock themselves (lock=0 / NOLOCK).
  metaWLock(pVnodeObj->pMeta);

  // re-check: another thread may have filled or updated the entry while the lock was released
  if (metaStatsCacheGet(pVnodeObj->pMeta, uid, &state) == TSDB_CODE_SUCCESS) {
    metaULock(pVnodeObj->pMeta);
    if (numOfTables) *numOfTables = state.ctbNum;
    if (numOfCols) *numOfCols = state.colNum;
    if (flags) *flags = state.flags;
    goto _exit;
  }

  int64_t ctbNum = 0;
  int32_t colNum = 2;
  int64_t keep = 0;
  int8_t  flag = 0;

  code = vnodeGetCtbNum(pVnode, uid, &ctbNum);
  if (TSDB_CODE_SUCCESS == code) {
    // One decode of the super table entry covers column count, keep and flags.
    // Defaults on a failed read match the old per-helper fallbacks.
    SMetaReader mr = {0};
    metaReaderDoInit(&mr, pVnodeObj->pMeta, META_READER_NOLOCK, 0);
    if (metaReaderGetTableEntryByUid(&mr, uid) == TSDB_CODE_SUCCESS) {
      colNum = mr.me.stbEntry.schemaRow.nCols;
      keep = mr.me.stbEntry.keep;
      flag = mr.me.flags;
    }
    metaReaderClear(&mr);
  }
  if (TSDB_CODE_SUCCESS != code) {
    metaULock(pVnodeObj->pMeta);
    goto _exit;
  }

  state.uid = uid;
  state.ctbNum = ctbNum;
  state.colNum = colNum;
  state.flags = flag;
  state.keep = keep;

  int32_t ret = metaStatsCacheUpsert(pVnodeObj->pMeta, &state);
  if (ret) {
    metaError("failed to upsert stats, uid:%" PRId64 ", ctbNum:%" PRId64 ", colNum:%d, keep:%" PRId64 ", flags:%" PRIi8,
              uid, ctbNum, colNum, keep, flag);
  }

  metaULock(pVnodeObj->pMeta);

  if (numOfTables) *numOfTables = ctbNum;
  if (numOfCols) *numOfCols = colNum;
  if (flags) *flags = flag;

_exit:
  return code;
}

int64_t metaGetVtableGenFromVnode(void* pVnode) {
  SVnode* pVnodeObj = pVnode;
  return metaGetVtableGen(pVnodeObj->pMeta);
}

static int64_t metaLookupVtableSuidGen(SMeta *pMeta, int64_t suid) {
  int64_t gen = 0;
  if (taosHashGetDup(pMeta->vtableSuidGen, &suid, sizeof(suid), &gen) != TSDB_CODE_SUCCESS || gen == 0) {
    return 0;
  }
  int64_t floor = atomic_load_64(&pMeta->vtableGenForAll);
  return TMAX(gen, floor);
}

int64_t metaGetVtableSuidGen(SMeta *pMeta, int64_t suid) {
  int64_t gen = metaLookupVtableSuidGen(pMeta, suid);
  if (gen == 0) {
    metaRLock(pMeta);
    int32_t code = taosThreadMutexLock(&pMeta->vtableGenLock);
    if (code == TSDB_CODE_SUCCESS) {
      gen = metaLookupVtableSuidGen(pMeta, suid);
      if (gen == 0) {
        code = tdbTbGet(pMeta->pUidIdx, &suid, sizeof(suid), NULL, NULL);
        if (code == TSDB_CODE_SUCCESS) {
          gen = atomic_load_64(&pMeta->vtableGen);
          code = taosHashPut(pMeta->vtableSuidGen, &suid, sizeof(suid), &gen, sizeof(gen));
          if (code == TSDB_CODE_SUCCESS) {
            metaDebug("vgId:%d, registered vc_cols generation:%" PRId64 " for suid:%" PRId64,
                      TD_VID(pMeta->pVnode), gen, suid);
          }
        }
      }
      (void)taosThreadMutexUnlock(&pMeta->vtableGenLock);
    }
    metaULock(pMeta);
    if (code != TSDB_CODE_SUCCESS) {
      metaDebug("vgId:%d, vc_cols generation unavailable for suid:%" PRId64 ", code:%d",
                TD_VID(pMeta->pVnode), suid, code);
      return 0;
    }
  }
  return gen;
}

int64_t metaGetVtableSuidGenFromVnode(void *pVnode, int64_t suid) {
  SVnode *pVnodeObj = pVnode;
  return metaGetVtableSuidGen(pVnodeObj->pMeta, suid);
}

int64_t metaGetRegisteredVtableSuidGenFromVnode(void *pVnode, int64_t suid) {
  SVnode *pVnodeObj = pVnode;
  return metaLookupVtableSuidGen(pVnodeObj->pMeta, suid);
}

int64_t metaGetVtableGenForAllFromVnode(void *pVnode) {
  SVnode *pVnodeObj = pVnode;
  return atomic_load_64(&pVnodeObj->pMeta->vtableGenForAll);
}

void metaUpdateStbStats(SMeta *pMeta, int64_t uid, int64_t deltaCtb, int32_t deltaCol, int64_t deltaKeep) {
  SMetaStbStats stats = {0};

  if (metaStatsCacheGet(pMeta, uid, &stats) == TSDB_CODE_SUCCESS) {
    stats.ctbNum += deltaCtb;
    stats.colNum += deltaCol;
    if (deltaKeep > 0) {
      stats.keep = deltaKeep;
    }

    int32_t code = metaStatsCacheUpsert(pMeta, &stats);
    if (code) {
      metaError("vgId:%d, failed to update stats, uid:%" PRId64 ", ctbNum:%" PRId64 ", colNum:%d, keep:%" PRId64,
                TD_VID(pMeta->pVnode), uid, deltaCtb, deltaCol, deltaKeep > 0 ? deltaKeep : stats.keep);
    }
  }
}
