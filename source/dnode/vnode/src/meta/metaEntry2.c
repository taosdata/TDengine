/*
 * Copyright (c) 2023 Hongze Cheng <hzcheng@umich.edu>.
 * All rights reserved.
 *
 * This code is the intellectual property of Hongze Cheng.
 * Any reproduction or distribution, in whole or in part,
 * without the express written permission of Hongze Cheng is
 * strictly prohibited.
 */

#include "meta.h"
#include "streamReader.h"
#include "vnodeInt.h"
#include "tdTestSeam.h"

extern SDmNotifyHandle dmNotifyHdl;

int32_t metaCloneEntry(const SMetaEntry *pEntry, SMetaEntry **ppEntry);
void    metaCloneEntryFree(SMetaEntry **ppEntry);
void    metaDestroyTagIdxKey(STagIdxKey *pTagIdxKey);
int     metaSaveJsonVarToIdx(SMeta *pMeta, const SMetaEntry *pCtbEntry);
int     metaDelJsonVarFromIdx(SMeta *pMeta, const SMetaEntry *pCtbEntry);
int     tagIdxKeyCmpr(const void *pKey1, int kLen1, const void *pKey2, int kLen2);

static void    metaTimeSeriesNotifyCheck(SMeta *pMeta);
static int32_t metaFetchTagIdxKey(SMeta *pMeta, const SMetaEntry *pEntry, const SSchema *pTagColumn,
                                  STagIdxKey **ppTagIdxKey, int32_t *pTagIdxKeySize);
static void    metaFetchTagIdxKeyFree(STagIdxKey **ppTagIdxKey);

#define metaErr(VGID, ERRNO)                                                                                     \
  do {                                                                                                           \
    metaError("vgId:%d, %s failed at %s:%d since %s, version:%" PRId64 " type:%d uid:%" PRId64 " name:%s", VGID, \
              __func__, __FILE__, __LINE__, tstrerror(ERRNO), pEntry->version, pEntry->type, pEntry->uid,        \
              pEntry->type > 0 ? pEntry->name : NULL);                                                           \
  } while (0)

typedef enum {
  META_ENTRY_TABLE = 0,
  META_SCHEMA_TABLE,
  META_UID_IDX,
  META_NAME_IDX,
  META_SUID_IDX,
  META_CHILD_IDX,
  META_TAG_IDX,
  META_BTIME_IDX,
  META_TTL_IDX,
  META_TABLE_MAX,
} EMetaTable;

typedef enum {
  META_TABLE_OP_INSERT = 0,
  META_TABLE_OP_UPDATA,
  META_TABLE_OP_DELETE,
  META_TABLE_OP_MAX,
} EMetaTableOp;

typedef struct {
  const SMetaEntry *pEntry;
  const SMetaEntry *pSuperEntry;
  const SMetaEntry *pOldEntry;
  int64_t          *pVcColsDropGen;
} SMetaHandleParam;

// Forward declaration for metaRollbackChildTableTags
static int32_t metaTagIdxUpdate(SMeta *pMeta, const SMetaHandleParam *pParam);

typedef struct {
  EMetaTable   table;
  EMetaTableOp op;
} SMetaTableOp;

// Bump the vnode-wide virtual-table metadata generation. Declared in meta.h as
// a real function (not inline) so the vnode txn unit test can seam it out.
// This is the un-attributed form: it cannot tell which virtual super table
// changed, so it raises the floor that every suid compares against.
// The floor only moves forward: two writers (the write queue and the vacuum thread) can bump
// concurrently, and a late store of an older generation would let a suid whose generation
// already moved look fresh again.
static void metaRaiseVtableGenForAll(SMeta *pMeta, int64_t gen) {
  int64_t cur = atomic_load_64(&pMeta->vtableGenForAll);
  while (gen > cur) {
    if (atomic_val_compare_exchange_64(&pMeta->vtableGenForAll, cur, gen) == cur) return;
    cur = atomic_load_64(&pMeta->vtableGenForAll);
  }
}

void metaBumpVtableGen(SMeta *pMeta) {
  TD_SEAM_VOID(metaBumpVtableGen, void (*)(SMeta *), (pMeta));
  int64_t gen = atomic_add_fetch_64(&pMeta->vtableGen, 1);
  metaRaiseVtableGenForAll(pMeta, gen);
}

// Bump the generation of one virtual super table. A change to one super table
// only alters the ins_virtual_child_columns rows of that super table, so
// attributing the bump keeps every other super table's cached scan valid.
void metaBumpVtableSuidGen(SMeta *pMeta, int64_t suid) {
  TD_SEAM_VOID(metaBumpVtableSuidGen, void (*)(SMeta *, int64_t), (pMeta, suid));
  int32_t code = taosThreadMutexLock(&pMeta->vtableGenLock);
  if (code != TSDB_CODE_SUCCESS) {
    metaError("vgId:%d, failed to lock vc_cols generations, code:%d", TD_VID(pMeta->pVnode), code);
    metaBumpVtableGen(pMeta);
    return;
  }
  int64_t gen = atomic_add_fetch_64(&pMeta->vtableGen, 1);
  if (taosHashGet(pMeta->vtableSuidGen, &suid, sizeof(suid)) != NULL) {
    code = taosHashPut(pMeta->vtableSuidGen, &suid, sizeof(suid), &gen, sizeof(gen));
    if (code != TSDB_CODE_SUCCESS) {
      metaRaiseVtableGenForAll(pMeta, gen);
    }
  }
  (void)taosThreadMutexUnlock(&pMeta->vtableGenLock);
}

// Resolve the virtual super table an entry's vc_cols rows belong to. A virtual
// child belongs to its super table; a virtual super table renders its own
// children. Anything else returns false so the caller falls back to the
// vnode-wide bump. pEntry->type carries the operation direction in its sign, so
// it is normalized first; a drop entry that lost its suid is not attributed.
static bool metaVtableSuidOfEntry(const SMetaEntry *pEntry, int64_t *pSuid) {
  if (pEntry == NULL) return false;
  int8_t type = pEntry->type > 0 ? pEntry->type : (int8_t)(-pEntry->type);
  if (type == TSDB_VIRTUAL_CHILD_TABLE) {
    *pSuid = (int64_t)pEntry->ctbEntry.suid;
    return *pSuid != 0;
  }
  if (type == TSDB_SUPER_TABLE && TABLE_IS_VIRTUAL(pEntry->flags)) {
    *pSuid = (int64_t)pEntry->uid;
    return *pSuid != 0;
  }
  return false;
}

void metaBumpVtableGenForEntry(SMeta *pMeta, const SMetaEntry *pEntry) {
  int64_t suid = 0;
  if (metaVtableSuidOfEntry(pEntry, &suid)) {
    metaBumpVtableSuidGen(pMeta, suid);
  } else {
    // Virtual normal tables are referenced from other super tables, so their
    // change cannot be attributed to a single suid.
    metaBumpVtableGen(pMeta);
  }
}

int32_t metaFetchEntryByUid(SMeta *pMeta, int64_t uid, SMetaEntry **ppEntry) {
  TD_SEAM_RET(metaFetchEntryByUid, int32_t (*)(SMeta *, int64_t, SMetaEntry **), (pMeta, uid, ppEntry));

  int32_t code = TSDB_CODE_SUCCESS;
  void   *value = NULL;
  int32_t valueSize = 0;

  // search uid index
  code = tdbTbGet(pMeta->pUidIdx, &uid, sizeof(uid), &value, &valueSize);
  if (TSDB_CODE_SUCCESS != code) {
    metaError("vgId:%d, failed to get entry by uid:%" PRId64 " since %s", TD_VID(pMeta->pVnode), uid, tstrerror(code));
    return code;
  }

  // search entry table
  STbDbKey key = {
      .version = ((SUidIdxVal *)value)->version,
      .uid = uid,
  };
  tdbFreeClear(value);

  code = tdbTbGet(pMeta->pTbDb, &key, sizeof(key), &value, &valueSize);
  if (TSDB_CODE_SUCCESS != code) {
    metaError("vgId:%d, failed to get entry by uid:%" PRId64 " since %s", TD_VID(pMeta->pVnode), uid, tstrerror(code));
    code = TSDB_CODE_INTERNAL_ERROR;
    return code;
  }

  // decode entry
  SDecoder   decoder = {0};
  SMetaEntry entry = {0};

  tDecoderInit(&decoder, value, valueSize);
  code = metaDecodeEntry(&decoder, &entry);
  if (code) {
    metaError("vgId:%d, failed to decode entry by uid:%" PRId64 " since %s", TD_VID(pMeta->pVnode), uid,
              tstrerror(code));
    tFreeSSeriesWrapper(&entry.series);
    tFreeVtableReferenceExt(&entry.referenceExt);
    tDecoderClear(&decoder);
    tdbFreeClear(value);
    return code;
  }

  code = metaCloneEntry(&entry, ppEntry);
  if (code) {
    metaError("vgId:%d, failed to clone entry by uid:%" PRId64 " since %s", TD_VID(pMeta->pVnode), uid,
              tstrerror(code));
    tFreeSSeriesWrapper(&entry.series);
    tFreeVtableReferenceExt(&entry.referenceExt);
    tDecoderClear(&decoder);
    tdbFreeClear(value);
    return code;
  }

  tFreeSSeriesWrapper(&entry.series);

  tFreeVtableReferenceExt(&entry.referenceExt);
  tdbFreeClear(value);
  tDecoderClear(&decoder);
  return code;
}

int32_t metaFetchEntryByName(SMeta *pMeta, const char *name, SMetaEntry **ppEntry) {
  int32_t code = TSDB_CODE_SUCCESS;
  void   *value = NULL;
  int32_t valueSize = 0;

  code = tdbTbGet(pMeta->pNameIdx, name, strlen(name) + 1, &value, &valueSize);
  if (TSDB_CODE_SUCCESS != code) {
    metaError("vgId:%d, failed to get entry by name:%s since %s", TD_VID(pMeta->pVnode), name, tstrerror(code));
    return code;
  }
  int64_t uid = *(int64_t *)value;
  tdbFreeClear(value);

  code = metaFetchEntryByUid(pMeta, uid, ppEntry);
  if (TSDB_CODE_SUCCESS != code) {
    metaError("vgId:%d, failed to get entry by uid:%" PRId64 " since %s", TD_VID(pMeta->pVnode), uid, tstrerror(code));
    code = TSDB_CODE_INTERNAL_ERROR;
  }
  return code;
}

void metaFetchEntryFree(SMetaEntry **ppEntry) {
  TD_SEAM_VOID(metaFetchEntryFree, void (*)(SMetaEntry **), (ppEntry));
  metaCloneEntryFree(ppEntry);
}

// ============================================================================
// txn.idx  -  small B+ tree tracking pending txn entries for O(k) startup rebuild
// Key: uid (tb_uid_t).  Value: STxnIdxVal {txnId, txnStatus, txnOrigVer}.
// ============================================================================

int32_t metaTxnIdxUpsert(SMeta *pMeta, tb_uid_t uid, int64_t txnId, int8_t txnStatus, int64_t txnOrigVer) {
  TD_SEAM_RET(metaTxnIdxUpsert, int32_t (*)(SMeta *, tb_uid_t, int64_t, int8_t, int64_t),
              (pMeta, uid, txnId, txnStatus, txnOrigVer));
  STxnIdxVal val = {.txnId = txnId, .txnStatus = txnStatus, .txnOrigVer = txnOrigVer};
  // Serialize with concurrent vacuum-thread upsert/delete on pTxnIdx; without
  // this lock, btree corruption (e.g. invalid idx N, nCells N-1) can occur
  // when foreground CREATE and async vacuum-commit promote the same B+tree
  // pages concurrently via the shared pMeta->txn handle.
  metaWLock(pMeta);
  int32_t code = tdbTbUpsert(pMeta->pTxnIdx, &uid, sizeof(uid), &val, sizeof(val), pMeta->txn);
  metaULock(pMeta);
  if (code != 0) {
    metaError("vgId:%d, metaTxnIdxUpsert failed, uid:%" PRId64 " txnId:%" PRId64 " since %s", TD_VID(pMeta->pVnode),
              uid, txnId, tstrerror(code));
  }
  return code;
}

int32_t metaTxnIdxDelete(SMeta *pMeta, tb_uid_t uid) {
  TD_SEAM_RET(metaTxnIdxDelete, int32_t (*)(SMeta *, tb_uid_t), (pMeta, uid));
  metaWLock(pMeta);
  int32_t code = tdbTbDelete(pMeta->pTxnIdx, &uid, sizeof(uid), pMeta->txn);
  metaULock(pMeta);
  if (code == TSDB_CODE_NOT_FOUND) {
    return TSDB_CODE_SUCCESS;
  }
  return code;
}

/**
 * Rollback tag index (pTagIdx) and child index (pCtbIdx) changes for a child table ALTER.
 * Called from metaRollbackAlterTable when the altered entry is a CHILD_TABLE.
 *
 * Strategy: swap old/new entries and call metaTagIdxUpdate (which deletes old, inserts new).
 * With swapped params, it deletes the NEW (uncommitted) tag keys and restores the OLD ones.
 * Then upsert pCtbIdx with the old tag blob.
 */
int32_t metaRollbackChildTableTags(SMeta *pMeta, int64_t uid, int64_t prevVersion, int64_t newVersion) {
  int32_t     code = TSDB_CODE_SUCCESS;
  SMetaReader mrOld = {0};
  SMetaReader mrNew = {0};
  SMetaEntry *pSuperEntry = NULL;

  // All readers use NOLOCK  -  we manage lock scope manually to avoid:
  // 1. META_READER_LOCK + metaWLock later = deadlock (RLock cannot upgrade to WLock)
  // 2. metaReaderReleaseLock/metaReaderClear double-release confusion
  metaReaderDoInit(&mrOld, pMeta, META_READER_NOLOCK, 0);
  metaReaderDoInit(&mrNew, pMeta, META_READER_NOLOCK, 0);

  // Phase 1: Read all entries under a single RLock
  metaRLock(pMeta);
  code = metaGetTableEntryByVersion(&mrOld, prevVersion, uid);
  if (code != 0) {
    metaULock(pMeta);
    metaWarn("vgId:%d, rollback child tags: old entry not found for uid %" PRId64 " ver %" PRId64,
             TD_VID(pMeta->pVnode), uid, prevVersion);
    goto _exit;
  }

  code = metaGetTableEntryByVersion(&mrNew, newVersion, uid);
  if (code != 0) {
    metaULock(pMeta);
    metaWarn("vgId:%d, rollback child tags: new entry not found for uid %" PRId64 " ver %" PRId64,
             TD_VID(pMeta->pVnode), uid, newVersion);
    goto _exit;
  }

  if (mrOld.me.type != TSDB_CHILD_TABLE && mrOld.me.type != TSDB_VIRTUAL_CHILD_TABLE) {
    metaULock(pMeta);
    goto _exit;
  }

  code = metaFetchEntryByUid(pMeta, mrOld.me.ctbEntry.suid, &pSuperEntry);
  metaULock(pMeta);
  if (code != 0 || pSuperEntry == NULL) {
    metaWarn("vgId:%d, rollback child tags: super table uid %" PRId64 " not found, skip tag/ctb rollback",
             TD_VID(pMeta->pVnode), mrOld.me.ctbEntry.suid);
    code = TSDB_CODE_SUCCESS;
    goto _exit;
  }

  // Phase 2: Write tag/ctb index under WLock (no RLock held  -  no deadlock risk)
  SMetaHandleParam param = {
      .pEntry = &mrOld.me,     // "new" from metaTagIdxUpdate's perspective  ->  old (restore target)
      .pOldEntry = &mrNew.me,  // "old" from metaTagIdxUpdate's perspective  ->  new (to be undone)
      .pSuperEntry = pSuperEntry,
  };
  metaWLock(pMeta);
  code = metaTagIdxUpdate(pMeta, &param);
  if (code != 0) {
    metaWarn("vgId:%d, rollback child tags: metaTagIdxUpdate failed for uid %" PRId64 ", code:0x%x",
             TD_VID(pMeta->pVnode), uid, code);
  }

  SCtbIdxKey  ctbKey = {.suid = mrOld.me.ctbEntry.suid, .uid = uid};
  const STag *pOldTags = (const STag *)mrOld.me.ctbEntry.pTags;
  int32_t     ctbCode = tdbTbUpsert(pMeta->pCtbIdx, &ctbKey, sizeof(ctbKey), pOldTags, pOldTags->len, pMeta->txn);
  metaULock(pMeta);
  if (ctbCode != 0) {
    metaWarn("vgId:%d, rollback child tags: pCtbIdx upsert failed for uid %" PRId64 ", code:0x%x",
             TD_VID(pMeta->pVnode), uid, ctbCode);
    if (code == 0) code = ctbCode;
  } else {
    metaInfo("vgId:%d, rollback child tags: restored pTagIdx + pCtbIdx for uid %" PRId64, TD_VID(pMeta->pVnode), uid);
  }

_exit:
  metaFetchEntryFree(&pSuperEntry);
  metaReaderClear(&mrOld);
  metaReaderClear(&mrNew);
  return code;
}

/**
 * Scan txn.idx (O(k) where k = pending txn entries, typically 0~dozens).
 * Used by vnodeTxnRebuildFromMeta at VNode startup to reconstruct in-memory txn state.
 * Returns an SArray of SMetaTxnScanEntry (caller must destroy).
 */
int32_t metaScanTxnEntries(SMeta *pMeta, SArray **ppResult) {
  TD_SEAM_RET(metaScanTxnEntries, int32_t (*)(SMeta *, SArray **), (pMeta, ppResult));
  int32_t code = TSDB_CODE_SUCCESS;
  TBC    *pCursor = NULL;

  SArray *pResult = taosArrayInit(16, sizeof(SMetaTxnScanEntry));
  if (pResult == NULL) return terrno;

  code = tdbTbcOpen(pMeta->pTxnIdx, &pCursor, NULL);
  if (code != 0) {
    taosArrayDestroy(pResult);
    return code;
  }

  code = tdbTbcMoveToFirst(pCursor);
  if (code != 0) {
    tdbTbcClose(pCursor);
    taosArrayDestroy(pResult);
    return code;
  }

  for (;;) {
    const void *pKey = NULL;
    int         kLen = 0;
    const void *pVal = NULL;
    int         vLen = 0;

    if (tdbTbcGet(pCursor, &pKey, &kLen, &pVal, &vLen) < 0) break;

    tb_uid_t          uid = *(tb_uid_t *)pKey;
    const STxnIdxVal *pTxnV = (const STxnIdxVal *)pVal;
    STxnIdxVal        txnVal = *pTxnV;

    SMetaTxnScanEntry scanEntry = {
        .uid = uid,
        .txnId = txnVal.txnId,
        .txnStatus = txnVal.txnStatus,
        .txnOrigVer = txnVal.txnOrigVer,
    };
    if (taosArrayPush(pResult, &scanEntry) == NULL) {
      tdbTbcClose(pCursor);
      taosArrayDestroy(pResult);
      return terrno != 0 ? terrno : TSDB_CODE_OUT_OF_MEMORY;
    }

    if (tdbTbcMoveToNext(pCursor) < 0) break;
  }

  tdbTbcClose(pCursor);
  *ppResult = pResult;
  return TSDB_CODE_SUCCESS;
}

// ============================================================================
// txn.meta  -  lazy COMMIT/ROLLBACK finalization records
// Key: txnId (int64_t).  Value: STxnMetaVal {status, timestamp, beginWalIndex}.
// Written once per COMMIT/ROLLBACK (O(1)), background vacuum clears after cleanup.
// ============================================================================

int32_t metaTxnMetaUpsert(SMeta *pMeta, int64_t txnId, const STxnMetaVal *pVal) {
  TD_SEAM_RET(metaTxnMetaUpsert, int32_t (*)(SMeta *, int64_t, const STxnMetaVal *), (pMeta, txnId, pVal));
  int32_t code = tdbTbUpsert(pMeta->pTxnMeta, &txnId, sizeof(txnId), pVal, sizeof(STxnMetaVal), pMeta->txn);
  if (code != 0) {
    metaError("vgId:%d, metaTxnMetaUpsert failed, txnId:%" PRId64 " status:%d code:0x%x",
              TD_VID(pMeta->pVnode), txnId, pVal->status, code);
  }
  return code;
}

int32_t metaTxnMetaDelete(SMeta *pMeta, int64_t txnId) {
  TD_SEAM_RET(metaTxnMetaDelete, int32_t (*)(SMeta *, int64_t), (pMeta, txnId));
  int32_t code = tdbTbDelete(pMeta->pTxnMeta, &txnId, sizeof(txnId), pMeta->txn);
  if (code == TSDB_CODE_NOT_FOUND) {
    return TSDB_CODE_SUCCESS;
  }
  if (code != 0) {
    metaError("vgId:%d, metaTxnMetaDelete failed, txnId:%" PRId64 " code:0x%x", TD_VID(pMeta->pVnode), txnId, code);
  }
  return code;
}

int32_t metaTxnMetaGet(SMeta *pMeta, int64_t txnId, STxnMetaVal *pVal) {
  TD_SEAM_RET(metaTxnMetaGet, int32_t (*)(SMeta *, int64_t, STxnMetaVal *), (pMeta, txnId, pVal));
  void   *pData = NULL;
  int32_t nData = 0;
  int32_t code = tdbTbGet(pMeta->pTxnMeta, &txnId, sizeof(txnId), &pData, &nData);
  if (code != 0) {
    return code;
  }
  if (nData == sizeof(STxnMetaVal)) {
    *pVal = *(STxnMetaVal *)pData;
  } else {
    code = TSDB_CODE_INTERNAL_ERROR;
  }
  tdbFree(pData);
  return code;
}

int32_t metaScanTxnMetaEntries(SMeta *pMeta, SArray **ppResult) {
  TD_SEAM_RET(metaScanTxnMetaEntries, int32_t (*)(SMeta *, SArray **), (pMeta, ppResult));
  int32_t code = TSDB_CODE_SUCCESS;
  TBC    *pCursor = NULL;

  SArray *pResult = taosArrayInit(4, sizeof(STxnMetaVal) + sizeof(int64_t));
  if (pResult == NULL) return terrno;

  code = tdbTbcOpen(pMeta->pTxnMeta, &pCursor, NULL);
  if (code != 0) {
    taosArrayDestroy(pResult);
    return code;
  }

  code = tdbTbcMoveToFirst(pCursor);
  if (code != 0) {
    tdbTbcClose(pCursor);
    taosArrayDestroy(pResult);
    return code;
  }

  for (;;) {
    const void *pKey = NULL;
    int         kLen = 0;
    const void *pVal = NULL;
    int         vLen = 0;

    if (tdbTbcGet(pCursor, &pKey, &kLen, &pVal, &vLen) < 0) break;

    int64_t             txnId = *(int64_t *)pKey;
    const STxnMetaVal *pFinalVal = (const STxnMetaVal *)pVal;

    // Pack txnId + STxnMetaVal together: first 8 bytes = txnId, next 9 bytes = STxnMetaVal
    struct {
      int64_t      txnId;
      STxnMetaVal val;
    } entry = {.txnId = txnId, .val = *pFinalVal};

    if (taosArrayPush(pResult, &entry) == NULL) {
      tdbTbcClose(pCursor);
      taosArrayDestroy(pResult);
      return terrno != 0 ? terrno : TSDB_CODE_OUT_OF_MEMORY;
    }

    if (tdbTbcMoveToNext(pCursor) < 0) break;
  }

  tdbTbcClose(pCursor);
  *ppResult = pResult;
  return TSDB_CODE_SUCCESS;
}

/**
 * Check if a txn is finalized (O(1) hash lookup in pVnode->pTxnMetaCache).
 * Returns TXN_META_NONE (0) if not finalized (txn in progress).
 * Returns TXN_META_COMMITTED (1) or TXN_META_ROLLEDBACK (2) if finalized.
 * Thread-safe: pTxnMetaCache uses HASH_ENTRY_LOCK.
 */
int8_t metaGetTxnMetaStatus(SMeta *pMeta, int64_t txnId) {
  if (txnId == 0 || pMeta->pVnode == NULL) return TXN_META_NONE;
  SVnode *pVnode = pMeta->pVnode;
  if (pVnode->pTxnMetaCache == NULL) return TXN_META_NONE;
  int8_t *pStatus = (int8_t *)taosHashGet(pVnode->pTxnMetaCache, &txnId, sizeof(txnId));
  return pStatus ? *pStatus : TXN_META_NONE;
}

// Entry Table
static int32_t metaEntryTableUpsert(SMeta *pMeta, const SMetaHandleParam *pParam, EMetaTableOp op) {
  const SMetaEntry *pEntry = pParam->pEntry;

  int32_t  code = TSDB_CODE_SUCCESS;
  int32_t  vgId = TD_VID(pMeta->pVnode);
  void    *value = NULL;
  int32_t  valueSize = 0;
  SEncoder encoder = {0};
  STbDbKey key = {
      .version = pEntry->version,
      .uid = pEntry->uid,
  };

  // encode entry
  tEncodeSize(metaEncodeEntry, pEntry, valueSize, code);
  if (code != 0) {
    metaErr(vgId, code);
    return code;
  }

  value = taosMemoryMalloc(valueSize);
  if (NULL == value) {
    metaErr(vgId, terrno);
    return terrno;
  }

  tEncoderInit(&encoder, value, valueSize);
  code = metaEncodeEntry(&encoder, pEntry);
  if (code) {
    metaErr(vgId, code);
    tEncoderClear(&encoder);
    taosMemoryFree(value);
    return code;
  }
  tEncoderClear(&encoder);

  // put to tdb
  if (META_TABLE_OP_INSERT == op) {
    code = tdbTbInsert(pMeta->pTbDb, &key, sizeof(key), value, valueSize, pMeta->txn);
  } else if (META_TABLE_OP_UPDATA == op) {
    code = tdbTbUpsert(pMeta->pTbDb, &key, sizeof(key), value, valueSize, pMeta->txn);
  } else if (META_TABLE_OP_DELETE == op) {
    code = tdbTbInsert(pMeta->pTbDb, &key, sizeof(key), value, valueSize, pMeta->txn);
  } else {
    code = TSDB_CODE_INVALID_PARA;
  }
  if (TSDB_CODE_SUCCESS != code) {
    metaErr(vgId, code);
  }
  taosMemoryFree(value);
  return code;
}

static int32_t metaEntryTableInsert(SMeta *pMeta, const SMetaHandleParam *pParam) {
  return metaEntryTableUpsert(pMeta, pParam, META_TABLE_OP_INSERT);
}

static int32_t metaEntryTableUpdate(SMeta *pMeta, const SMetaHandleParam *pParam) {
  return metaEntryTableUpsert(pMeta, pParam, META_TABLE_OP_UPDATA);
}

static int32_t metaEntryTableDelete(SMeta *pMeta, const SMetaHandleParam *pParam) {
  return metaEntryTableUpsert(pMeta, pParam, META_TABLE_OP_DELETE);
}

// Schema Table
static int32_t metaSchemaTableUpsert(SMeta *pMeta, const SMetaHandleParam *pParam, EMetaTableOp op) {
  int32_t  code = TSDB_CODE_SUCCESS;
  int32_t  vgId = TD_VID(pMeta->pVnode);
  SEncoder encoder = {0};
  void    *value = NULL;
  int32_t  valueSize = 0;
  int32_t  valueSizeExt = 0;
  bool     hasTypeMods = false;

  const SMetaEntry     *pEntry = pParam->pEntry;
  const SSchemaWrapper *pSchema = NULL;
  const SExtSchema     *pSchemaExt = NULL;
  if (pEntry->type == TSDB_SUPER_TABLE) {
    pSchema = &pEntry->stbEntry.schemaRow;
    pSchemaExt = pEntry->pExtSchemas;
    valueSizeExt = sizeof(SExtSchema) * pEntry->stbEntry.schemaRow.nCols;
    hasTypeMods = schemasHasTypeMod(pSchema->pSchema, pEntry->stbEntry.schemaRow.nCols);
  } else if (pEntry->type == TSDB_NORMAL_TABLE || pEntry->type == TSDB_VIRTUAL_NORMAL_TABLE) {
    pSchema = &pEntry->ntbEntry.schemaRow;
    pSchemaExt = pEntry->pExtSchemas;
    valueSizeExt = sizeof(SExtSchema) * pEntry->ntbEntry.schemaRow.nCols;
    hasTypeMods = schemasHasTypeMod(pSchema->pSchema, pEntry->ntbEntry.schemaRow.nCols);
  } else {
    return TSDB_CODE_INVALID_PARA;
  }
  

  SSkmDbKey key = {
      .uid = pEntry->uid,
      .sver = pSchema->version,
  };

  // encode schema
  tEncodeSize(tEncodeSSchemaWrapper, pSchema, valueSize, code);
  if (TSDB_CODE_SUCCESS != code) {
    metaErr(vgId, code);
    return code;
  }

  value = taosMemoryMalloc(valueSize);
  if (NULL == value) {
    metaErr(vgId, terrno);
    return terrno;
  }

  tEncoderInit(&encoder, value, valueSize);
  code = tEncodeSSchemaWrapper(&encoder, pSchema);
  if (TSDB_CODE_SUCCESS != code) {
    metaErr(vgId, code);
    tEncoderClear(&encoder);
    taosMemoryFree(value);
    return code;
  }
  tEncoderClear(&encoder);

  // put to tdb
  if (META_TABLE_OP_INSERT == op) {
    code = tdbTbInsert(pMeta->pSkmDb, &key, sizeof(key), value, valueSize, pMeta->txn);
    if (code == 0 && hasTypeMods){
      code = tdbTbInsert(pMeta->pSkmExtDb, &key, sizeof(key), pSchemaExt, valueSizeExt, pMeta->txn);
    }
  } else if (META_TABLE_OP_UPDATA == op) {
    code = tdbTbUpsert(pMeta->pSkmDb, &key, sizeof(key), value, valueSize, pMeta->txn);
    if (code == 0 && hasTypeMods){
      code = tdbTbUpsert(pMeta->pSkmExtDb, &key, sizeof(key), pSchemaExt, valueSizeExt, pMeta->txn);
    }
  } else {
    code = TSDB_CODE_INVALID_PARA;
  }
  if (TSDB_CODE_SUCCESS != code) {
    metaError("vgId:%d, schema write failed, op:%s, schemaUid:%" PRId64
              ", sver:%d, metaVer:%" PRId64 ", txnId:%" PRId64
              ", txnStatus:%d, code:0x%x(%s)",
              vgId, op == META_TABLE_OP_INSERT ? "insert" : "upsert",
              key.uid, key.sver, pEntry->version, pEntry->txnId,
              pEntry->txnStatus, code, tstrerror(code));
  }
  taosMemoryFree(value);
  return code;
}

static int32_t metaSchemaTableInsert(SMeta *pMeta, const SMetaHandleParam *pParam) {
  return metaSchemaTableUpsert(pMeta, pParam, META_TABLE_OP_INSERT);
}

static int32_t metaAddOrDropTagIndexOfSuperTable(SMeta *pMeta, const SMetaHandleParam *pParam,
                                                 const SSchema *pOldColumn, const SSchema *pNewColumn) {
  int32_t code = TSDB_CODE_SUCCESS;

  const SMetaEntry *pEntry = pParam->pEntry;
  const SMetaEntry *pOldEntry = pParam->pOldEntry;
  enum { ADD_INDEX, DROP_INDEX } action;

  if (pOldColumn && pNewColumn) {
    if (IS_IDX_ON(pOldColumn) && IS_IDX_ON(pNewColumn)) {
      return TSDB_CODE_SUCCESS;
    } else if (IS_IDX_ON(pOldColumn) && !IS_IDX_ON(pNewColumn)) {
      action = DROP_INDEX;
    } else if (!IS_IDX_ON(pOldColumn) && IS_IDX_ON(pNewColumn)) {
      action = ADD_INDEX;
    } else {
      return TSDB_CODE_SUCCESS;
    }
  } else if (pOldColumn) {
    if (IS_IDX_ON(pOldColumn)) {
      action = DROP_INDEX;
    } else {
      return TSDB_CODE_SUCCESS;
    }
  } else {
    if (IS_IDX_ON(pNewColumn)) {
      action = ADD_INDEX;
    } else {
      return TSDB_CODE_SUCCESS;
    }
  }

  // fetch all child tables
  SArray *childTables = 0;
  code = metaGetChildUidsOfSuperTable(pMeta, pEntry->uid, &childTables);
  if (code) {
    metaErr(TD_VID(pMeta->pVnode), code);
    return code;
  }

  // do drop or add index
  for (int32_t i = 0; i < taosArrayGetSize(childTables); i++) {
    int64_t uid = *(int64_t *)taosArrayGet(childTables, i);

    // fetch child entry
    SMetaEntry *pChildEntry = NULL;
    code = metaFetchEntryByUid(pMeta, uid, &pChildEntry);
    if (code) {
      metaErr(TD_VID(pMeta->pVnode), code);
      taosArrayDestroy(childTables);
      return code;
    }

    STagIdxKey *pTagIdxKey = NULL;
    int32_t     tagIdxKeySize = 0;

    if (action == ADD_INDEX) {
      code = metaFetchTagIdxKey(pMeta, pChildEntry, pNewColumn, &pTagIdxKey, &tagIdxKeySize);
      if (code) {
        metaErr(TD_VID(pMeta->pVnode), code);
        taosArrayDestroy(childTables);
        metaFetchEntryFree(&pChildEntry);
        return code;
      }

      code = tdbTbInsert(pMeta->pTagIdx, pTagIdxKey, tagIdxKeySize, NULL, 0, pMeta->txn);
      if (code) {
        metaErr(TD_VID(pMeta->pVnode), code);
        taosArrayDestroy(childTables);
        metaFetchEntryFree(&pChildEntry);
        metaFetchTagIdxKeyFree(&pTagIdxKey);
        return code;
      }
    } else {
      code = metaFetchTagIdxKey(pMeta, pChildEntry, pOldColumn, &pTagIdxKey, &tagIdxKeySize);
      if (code) {
        metaErr(TD_VID(pMeta->pVnode), code);
        taosArrayDestroy(childTables);
        metaFetchEntryFree(&pChildEntry);
        return code;
      }

      code = tdbTbDelete(pMeta->pTagIdx, pTagIdxKey, tagIdxKeySize, pMeta->txn);
      if (code) {
        metaErr(TD_VID(pMeta->pVnode), code);
        taosArrayDestroy(childTables);
        metaFetchEntryFree(&pChildEntry);
        metaFetchTagIdxKeyFree(&pTagIdxKey);
        return code;
      }
    }

    metaFetchTagIdxKeyFree(&pTagIdxKey);
    metaFetchEntryFree(&pChildEntry);
  }

  taosArrayDestroy(childTables);
  return code;
}

// Fail a vstb schema change that would collide with a vchild's own (extension) column/tag
// names: mnode is not aware of vchild tables, so the conflict can only be detected here, on
// the vnode owning them. Returning an error fails the whole stb alter on this vnode.
// pConflict (optional) receives the conflicting child table / name so the client-facing error
// message can name the conflict source (defect 7160321463).
static int32_t metaCheckVchildOwnNameConflict(SMeta *pMeta, const SMetaEntry *pChildEntry, const char *pName,
                                              SOwnNameConflictInfo *pConflict) {
  if (pChildEntry->type != TSDB_VIRTUAL_CHILD_TABLE) {
    return TSDB_CODE_SUCCESS;
  }
  for (int32_t i = 0; i < pChildEntry->own.nOwnCols; i++) {
    if (strncmp(pChildEntry->own.pOwnColSchemas[i].name, pName, TSDB_COL_NAME_LEN) == 0) {
      metaError("vgId:%d, super table alter on %s conflicts with own column %s of virtual child table uid %" PRId64,
                TD_VID(pMeta->pVnode), pChildEntry->name, pName, pChildEntry->uid);
      if (pConflict != NULL) {
        tstrncpy(pConflict->childName, pChildEntry->name, TSDB_TABLE_NAME_LEN);
        tstrncpy(pConflict->colName, pName, TSDB_COL_NAME_LEN);
        pConflict->isTag = false;
      }
      return TSDB_CODE_VND_COL_ALREADY_EXISTS;
    }
  }
  for (int32_t i = 0; i < pChildEntry->own.nOwnTags; i++) {
    if (strncmp(pChildEntry->own.pOwnTagSchemas[i].name, pName, TSDB_COL_NAME_LEN) == 0) {
      metaError("vgId:%d, super table alter on %s conflicts with own tag %s of virtual child table uid %" PRId64,
                TD_VID(pMeta->pVnode), pChildEntry->name, pName, pChildEntry->uid);
      if (pConflict != NULL) {
        tstrncpy(pConflict->childName, pChildEntry->name, TSDB_TABLE_NAME_LEN);
        tstrncpy(pConflict->colName, pName, TSDB_COL_NAME_LEN);
        pConflict->isTag = true;
      }
      return TSDB_CODE_VND_COL_ALREADY_EXISTS;
    }
  }
  return TSDB_CODE_SUCCESS;
}

// Check ALL names in pNames (an SArray of inline char[TSDB_COL_NAME_LEN] elements, each a
// column/tag name) against
// every vchild's own (extension) column/tag names, fetching the child entries only once. Used
// by vstb schema-change paths so an alter touching several names does not re-fetch every child
// once per name. On conflict, pConflict (optional) receives the first conflicting child table
// and name for the client-facing error message.
int32_t metaCheckOwnNameConflictsOfChildTables(SMeta *pMeta, tb_uid_t suid, SArray *pNames,
                                               SOwnNameConflictInfo *pConflict) {
  int32_t code = TSDB_CODE_SUCCESS;
  SOwnNameConflictInfo conflict = {0};

  if (pNames == NULL || taosArrayGetSize(pNames) == 0) {
    return TSDB_CODE_SUCCESS;
  }

  SArray *childTables = 0;
  code = metaGetChildUidsOfSuperTable(pMeta, suid, &childTables);
  if (code) {
    metaError("vgId:%d, %s failed at %s:%d since %s, suid:%" PRId64, TD_VID(pMeta->pVnode), __func__, __FILE__,
              __LINE__, tstrerror(code), suid);
    // metaGetChildUidsOfSuperTable frees and NULLs its out array on every failure path;
    // destroy (NULL-safe) anyway so this exit stays self-contained like the ones below
    taosArrayDestroy(childTables);
    return code;
  }

  for (int32_t i = 0; i < taosArrayGetSize(childTables); i++) {
    int64_t uid = *(int64_t *)taosArrayGet(childTables, i);

    SMetaEntry *pChildEntry = NULL;
    code = metaFetchEntryByUid(pMeta, uid, &pChildEntry);
    if (code) {
      metaError("vgId:%d, %s failed at %s:%d since %s, child uid:%" PRId64, TD_VID(pMeta->pVnode), __func__, __FILE__,
                __LINE__, tstrerror(code), uid);
      taosArrayDestroy(childTables);
      return code;
    }

    for (int32_t j = 0; j < taosArrayGetSize(pNames); j++) {
      // pNames stores inline char[TSDB_COL_NAME_LEN] elements, not char* pointers
      const char *pName = (const char *)taosArrayGet(pNames, j);
      code = metaCheckVchildOwnNameConflict(pMeta, pChildEntry, pName, &conflict);
      if (code) {
        break;
      }
    }

    metaFetchEntryFree(&pChildEntry);
    if (code) {
      if (pConflict != NULL) {
        *pConflict = conflict;
      }
      taosArrayDestroy(childTables);
      return code;
    }
  }

  taosArrayDestroy(childTables);
  return code;
}

// Pre-check for a virtual stb schema change: reject the alter before any mutation if any name
// of the new row/tag schema collides with a vchild's own (extension) column/tag names. All
// names of the new schema are checked, not just the diff: after a failed first attempt the
// persisted stb entry may already carry the new schema, so an mnode-driven retry shows no
// version diff (metaSchemaTableUpdate then skips the in-op check) while the conflicting name
// is still present. The child entries are fetched exactly once for all names, so this costs
// O(children) disk lookups instead of O(names x children).
static int32_t metaCheckNewSchemaOwnNameConflicts(SMeta *pMeta, const SMetaEntry *pEntry) {
  int32_t code = TSDB_CODE_SUCCESS;

  // pNames carries inline char[TSDB_COL_NAME_LEN] elements (the wire format the shared
  // consumer metaCheckOwnNameConflictsOfChildTables expects); pushing &pName would store
  // a pointer value the consumer would read as raw name bytes
  SArray *pNames = taosArrayInit(pEntry->stbEntry.schemaRow.nCols + pEntry->stbEntry.schemaTag.nCols,
                                 TSDB_COL_NAME_LEN);
  if (NULL == pNames) {
    return terrno != 0 ? terrno : TSDB_CODE_OUT_OF_MEMORY;
  }

  for (int32_t i = 0; i < pEntry->stbEntry.schemaRow.nCols; i++) {
    if (taosArrayPush(pNames, pEntry->stbEntry.schemaRow.pSchema[i].name) == NULL) {
      code = terrno != 0 ? terrno : TSDB_CODE_OUT_OF_MEMORY;
      goto _exit;
    }
  }
  for (int32_t i = 0; i < pEntry->stbEntry.schemaTag.nCols; i++) {
    if (taosArrayPush(pNames, pEntry->stbEntry.schemaTag.pSchema[i].name) == NULL) {
      code = terrno != 0 ? terrno : TSDB_CODE_OUT_OF_MEMORY;
      goto _exit;
    }
  }

  code = metaCheckOwnNameConflictsOfChildTables(pMeta, pEntry->uid, pNames, NULL);

_exit:
  taosArrayDestroy(pNames);
  return code;
}

static int32_t metaAddOrDropColumnIndexOfVirtualSuperTable(SMeta *pMeta, const SMetaHandleParam *pParam,
                                                           const SSchema *pOldColumn, const SSchema *pNewColumn) {
  int32_t code = TSDB_CODE_SUCCESS;

  const SMetaEntry *pEntry = pParam->pEntry;
  const SMetaEntry *pOldEntry = pParam->pOldEntry;
  enum { ADD_COLUMN, DROP_COLUMN, RENAME_COLUMN } action;

  if (pOldColumn && pNewColumn) {
    // same colId on both sides: type/bytes change or rename. Only a rename can collide with
    // a vchild's own column/tag names, and it needs no colRef update.
    if (strncmp(pOldColumn->name, pNewColumn->name, TSDB_COL_NAME_LEN) == 0) {
      return TSDB_CODE_SUCCESS;
    }
    action = RENAME_COLUMN;
  } else if (pOldColumn) {
    action = DROP_COLUMN;
  } else {
    action = ADD_COLUMN;
  }

  // fetch all child tables. A virtual child created by the same batch meta txn is still PRE_CREATE here, but its
  // persisted colRef must follow this change like any other child's: left out, it would be committed with a colRef
  // array that no longer matches the super table's row schema.
  SArray *childTables = 0;
  code = metaGetChildUidsOfSuperTableTxn(pMeta, pEntry->uid, pEntry->txnId, false, &childTables);
  if (code) {
    metaErr(TD_VID(pMeta->pVnode), code);
    return code;
  }

  // do drop or add index
  for (int32_t i = 0; i < taosArrayGetSize(childTables); i++) {
    int64_t uid = *(int64_t *)taosArrayGet(childTables, i);

    // fetch child entry
    SMetaEntry *pChildEntry = NULL;
    code = metaFetchEntryByUid(pMeta, uid, &pChildEntry);
    if (code) {
      metaErr(TD_VID(pMeta->pVnode), code);
      taosArrayDestroy(childTables);
      return code;
    }

    SMetaHandleParam param = {.pEntry = pChildEntry};

    if (action == ADD_COLUMN) {
      // the vstb's new column must not collide with the vchild's own (extension)
      // columns/tags; a conflict fails the whole stb alter on this vnode
      code = metaCheckVchildOwnNameConflict(pMeta, pChildEntry, pNewColumn->name, NULL);
      if (code) {
        taosArrayDestroy(childTables);
        metaFetchEntryFree(&pChildEntry);
        return code;
      }

      code = updataTableColRef(&pChildEntry->colRef, pNewColumn, 1, NULL);
      if (code) {
        metaErr(TD_VID(pMeta->pVnode), code);
        taosArrayDestroy(childTables);
        metaFetchEntryFree(&pChildEntry);
        return code;
      }

      code = metaEntryTableUpdate(pMeta, &param);
      if (code) {
        metaErr(TD_VID(pMeta->pVnode), code);
        taosArrayDestroy(childTables);
        metaFetchEntryFree(&pChildEntry);
        return code;
      }
    } else if (action == RENAME_COLUMN) {
      // conflict check only; the colRef array is keyed by colId and needs no update
      code = metaCheckVchildOwnNameConflict(pMeta, pChildEntry, pNewColumn->name, NULL);
      if (code) {
        taosArrayDestroy(childTables);
        metaFetchEntryFree(&pChildEntry);
        return code;
      }
    } else {
      for (int32_t binding = 0; binding < pChildEntry->referenceExt.nBindings; ++binding) {
        SVtableBindingLink *link = &pChildEntry->referenceExt.pBindings[binding];
        if (link->colId == pOldColumn->colId) {
          memmove(link, link + 1, (pChildEntry->referenceExt.nBindings - binding - 1) * sizeof(*link));
          --pChildEntry->referenceExt.nBindings;
          break;
        }
      }
      code = updataTableColRef(&pChildEntry->colRef, pOldColumn, 0, NULL);
      if (code) {
        metaErr(TD_VID(pMeta->pVnode), code);
        taosArrayDestroy(childTables);
        metaFetchEntryFree(&pChildEntry);
        return code;
      }

      code = metaEntryTableUpdate(pMeta, &param);
      if (code) {
        metaErr(TD_VID(pMeta->pVnode), code);
        taosArrayDestroy(childTables);
        metaFetchEntryFree(&pChildEntry);
        return code;
      }
    }
    metaFetchEntryFree(&pChildEntry);
  }

  taosArrayDestroy(childTables);
  return code;
}

static int32_t metaUpdateSuperTableTagSchema(SMeta *pMeta, const SMetaHandleParam *pParam) {
  int32_t               code = TSDB_CODE_SUCCESS;
  const SMetaEntry     *pEntry = pParam->pEntry;
  const SMetaEntry     *pOldEntry = pParam->pOldEntry;
  const SSchemaWrapper *pNewTagSchema = &pEntry->stbEntry.schemaTag;
  const SSchemaWrapper *pOldTagSchema = &pOldEntry->stbEntry.schemaTag;

  // for a virtual stb, a new/renamed tag must not collide with any vchild's own (extension)
  // column/tag names (mnode is not aware of vchild tables, so check on this vnode). Collect
  // all new/renamed tag names first and check them in a single child scan, before any tag
  // index mutation below.
  bool checkOwnConflict = TABLE_IS_VIRTUAL(pEntry->flags);
  if (checkOwnConflict) {
    // inline char[TSDB_COL_NAME_LEN] elements, matching the shared consumer
    SArray *pNames = taosArrayInit(4, TSDB_COL_NAME_LEN);
    if (NULL == pNames) {
      return terrno != 0 ? terrno : TSDB_CODE_OUT_OF_MEMORY;
    }
    int32_t iOldName = 0, iNewName = 0;
    for (; iOldName < pOldTagSchema->nCols && iNewName < pNewTagSchema->nCols;) {
      SSchema *pOldColumn = pOldTagSchema->pSchema + iOldName;
      SSchema *pNewColumn = pNewTagSchema->pSchema + iNewName;
      if (pOldColumn->colId == pNewColumn->colId) {
        if (strncmp(pOldColumn->name, pNewColumn->name, TSDB_COL_NAME_LEN) != 0) {
          if (taosArrayPush(pNames, pNewColumn->name) == NULL) {
            taosArrayDestroy(pNames);
            return terrno != 0 ? terrno : TSDB_CODE_OUT_OF_MEMORY;
          }
        }
        iOldName++;
        iNewName++;
      } else if (pOldColumn->colId < pNewColumn->colId) {
        iOldName++;  // dropped tag: no new name to check
      } else {
        if (taosArrayPush(pNames, pNewColumn->name) == NULL) {
          taosArrayDestroy(pNames);
          return terrno != 0 ? terrno : TSDB_CODE_OUT_OF_MEMORY;
        }
        iNewName++;
      }
    }
    for (; iNewName < pNewTagSchema->nCols; iNewName++) {
      if (taosArrayPush(pNames, pNewTagSchema->pSchema[iNewName].name) == NULL) {
        taosArrayDestroy(pNames);
        return terrno != 0 ? terrno : TSDB_CODE_OUT_OF_MEMORY;
      }
    }
    code = metaCheckOwnNameConflictsOfChildTables(pMeta, pEntry->uid, pNames, NULL);
    taosArrayDestroy(pNames);
    if (code) {
      return code;
    }
  }

  int32_t iOld = 0, iNew = 0;
  for (; iOld < pOldTagSchema->nCols && iNew < pNewTagSchema->nCols;) {
    SSchema *pOldColumn = pOldTagSchema->pSchema + iOld;
    SSchema *pNewColumn = pNewTagSchema->pSchema + iNew;

    if (pOldColumn->colId == pNewColumn->colId) {
      code = metaAddOrDropTagIndexOfSuperTable(pMeta, pParam, pOldColumn, pNewColumn);
      if (code) {
        metaErr(TD_VID(pMeta->pVnode), code);
        return code;
      }

      iOld++;
      iNew++;
    } else if (pOldColumn->colId < pNewColumn->colId) {
      code = metaAddOrDropTagIndexOfSuperTable(pMeta, pParam, pOldColumn, NULL);
      if (code) {
        metaErr(TD_VID(pMeta->pVnode), code);
        return code;
      }

      // drop old tag from meta stable tag filter cache
      code = metaStableTagFilterCacheDropTag(pMeta, pEntry->uid, pOldColumn->colId);
      if (code) {
        metaErr(TD_VID(pMeta->pVnode), code);
        return code;
      }

      iOld++;
    } else {
      code = metaAddOrDropTagIndexOfSuperTable(pMeta, pParam, NULL, pNewColumn);
      if (code) {
        metaErr(TD_VID(pMeta->pVnode), code);
        return code;
      }

      iNew++;
    }
  }

  for (; iOld < pOldTagSchema->nCols; iOld++) {
    SSchema *pOldColumn = pOldTagSchema->pSchema + iOld;
    code = metaAddOrDropTagIndexOfSuperTable(pMeta, pParam, pOldColumn, NULL);
    if (code) {
      metaErr(TD_VID(pMeta->pVnode), code);
      return code;
    }
    // drop old tag from meta stable tag filter cache
    code = metaStableTagFilterCacheDropTag(pMeta, pEntry->uid, pOldColumn->colId);
    if (code) {
      metaErr(TD_VID(pMeta->pVnode), code);
      return code;
    }
  }

  for (; iNew < pNewTagSchema->nCols; iNew++) {
    SSchema *pNewColumn = pNewTagSchema->pSchema + iNew;
    code = metaAddOrDropTagIndexOfSuperTable(pMeta, pParam, NULL, pNewColumn);
    if (code) {
      metaErr(TD_VID(pMeta->pVnode), code);
      return code;
    }
  }

  return code;
}

static int32_t metaUpdateSuperTableRowSchema(SMeta *pMeta, const SMetaHandleParam *pParam) {
  int32_t               code = TSDB_CODE_SUCCESS;
  const SMetaEntry     *pEntry = pParam->pEntry;
  const SMetaEntry     *pOldEntry = pParam->pOldEntry;
  const SSchemaWrapper *pNewRowSchema = &pEntry->stbEntry.schemaRow;
  const SSchemaWrapper *pOldRowSchema = &pOldEntry->stbEntry.schemaRow;

  int32_t iOld = 0, iNew = 0;
  for (; iOld < pOldRowSchema->nCols && iNew < pNewRowSchema->nCols;) {
    SSchema *pOldColumn = pOldRowSchema->pSchema + iOld;
    SSchema *pNewColumn = pNewRowSchema->pSchema + iNew;

    if (pOldColumn->colId == pNewColumn->colId) {
      code = metaAddOrDropColumnIndexOfVirtualSuperTable(pMeta, pParam, pOldColumn, pNewColumn);
      if (code) {
        metaErr(TD_VID(pMeta->pVnode), code);
        return code;
      }

      iOld++;
      iNew++;
    } else if (pOldColumn->colId < pNewColumn->colId) {
      code = metaAddOrDropColumnIndexOfVirtualSuperTable(pMeta, pParam, pOldColumn, NULL);
      if (code) {
        metaErr(TD_VID(pMeta->pVnode), code);
        return code;
      }

      iOld++;
    } else {
      code = metaAddOrDropColumnIndexOfVirtualSuperTable(pMeta, pParam, NULL, pNewColumn);
      if (code) {
        metaErr(TD_VID(pMeta->pVnode), code);
        return code;
      }

      iNew++;
    }
  }

  for (; iOld < pOldRowSchema->nCols; iOld++) {
    SSchema *pOldColumn = pOldRowSchema->pSchema + iOld;
    code = metaAddOrDropColumnIndexOfVirtualSuperTable(pMeta, pParam, pOldColumn, NULL);
    if (code) {
      metaErr(TD_VID(pMeta->pVnode), code);
      return code;
    }
  }

  for (; iNew < pNewRowSchema->nCols; iNew++) {
    SSchema *pNewColumn = pNewRowSchema->pSchema + iNew;
    code = metaAddOrDropColumnIndexOfVirtualSuperTable(pMeta, pParam, NULL, pNewColumn);
    if (code) {
      metaErr(TD_VID(pMeta->pVnode), code);
      return code;
    }
  }

  return code;
}

static int32_t metaSchemaTableUpdate(SMeta *pMeta, const SMetaHandleParam *pParam) {
  int32_t code = TSDB_CODE_SUCCESS;

  const SMetaEntry *pEntry = pParam->pEntry;
  const SMetaEntry *pOldEntry = pParam->pOldEntry;

  if (NULL == pOldEntry) {
    return metaSchemaTableUpsert(pMeta, pParam, META_TABLE_OP_UPDATA);
  }

  if (pEntry->type == TSDB_NORMAL_TABLE || pEntry->type == TSDB_VIRTUAL_NORMAL_TABLE) {
    // check row schema
    if (pOldEntry->ntbEntry.schemaRow.version != pEntry->ntbEntry.schemaRow.version) {
      return metaSchemaTableUpsert(pMeta, pParam, META_TABLE_OP_UPDATA);
    }
  } else if (pEntry->type == TSDB_SUPER_TABLE) {
    // check row schema
    if (pOldEntry->stbEntry.schemaRow.version != pEntry->stbEntry.schemaRow.version) {
      if (TABLE_IS_VIRTUAL(pEntry->flags)) {
        return metaUpdateSuperTableRowSchema(pMeta, pParam);
      } else {
        return metaSchemaTableUpsert(pMeta, pParam, META_TABLE_OP_UPDATA);
      }
    }

    // check tag schema
    code = metaUpdateSuperTableTagSchema(pMeta, pParam);
    if (code) {
      metaErr(TD_VID(pMeta->pVnode), code);
      return code;
    }

  } else {
    return TSDB_CODE_INVALID_PARA;
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t metaSchemaTableDelete(SMeta *pMeta, const SMetaHandleParam *pEntry) {
  // TODO
  return TSDB_CODE_SUCCESS;
}

// Uid Index
static void metaBuildEntryInfo(const SMetaEntry *pEntry, SMetaInfo *pInfo) {
  pInfo->uid = pEntry->uid;
  pInfo->version = pEntry->version;
  if (pEntry->type == TSDB_SUPER_TABLE) {
    pInfo->suid = pEntry->uid;
    pInfo->skmVer = pEntry->stbEntry.schemaRow.version;
  } else if (pEntry->type == TSDB_CHILD_TABLE || pEntry->type == TSDB_VIRTUAL_CHILD_TABLE) {
    pInfo->suid = pEntry->ctbEntry.suid;
    pInfo->skmVer = 0;
  } else if (pEntry->type == TSDB_NORMAL_TABLE || pEntry->type == TSDB_VIRTUAL_NORMAL_TABLE) {
    pInfo->suid = 0;
    pInfo->skmVer = pEntry->ntbEntry.schemaRow.version;
  }
}

static int32_t metaUidIdxUpsert(SMeta *pMeta, const SMetaHandleParam *pParam, EMetaTableOp op) {
  atomic_add_fetch_64(&pMeta->tableEntryGen, 1);
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t vgId = TD_VID(pMeta->pVnode);

  const SMetaEntry *pEntry = pParam->pEntry;

  // update cache
  SMetaInfo info = {0};
  metaBuildEntryInfo(pEntry, &info);
  code = metaCacheUpsert(pMeta, &info);
  if (code) {
    metaErr(vgId, code);
  }

  // put to tdb
  SUidIdxVal value = {
      .suid = info.suid,
      .skmVer = info.skmVer,
      .version = pEntry->version,
  };
  if (META_TABLE_OP_INSERT == op) {
    code = tdbTbInsert(pMeta->pUidIdx, &pEntry->uid, sizeof(pEntry->uid), &value, sizeof(value), pMeta->txn);
  } else if (META_TABLE_OP_UPDATA == op) {
    code = tdbTbUpsert(pMeta->pUidIdx, &pEntry->uid, sizeof(pEntry->uid), &value, sizeof(value), pMeta->txn);
  }
  return code;
}

static int32_t metaUidIdxInsert(SMeta *pMeta, const SMetaHandleParam *pParam) {
  return metaUidIdxUpsert(pMeta, pParam, META_TABLE_OP_INSERT);
}

static int32_t metaUidIdxUpdate(SMeta *pMeta, const SMetaHandleParam *pParam) {
  return metaUidIdxUpsert(pMeta, pParam, META_TABLE_OP_UPDATA);
}

static int32_t metaUidIdxDelete(SMeta *pMeta, const SMetaHandleParam *pParam) {
  atomic_add_fetch_64(&pMeta->tableEntryGen, 1);
  int32_t code = 0;

  const SMetaEntry *pEntry = pParam->pOldEntry;
  if (pParam->pVcColsDropGen != NULL) {
    code = taosThreadMutexLock(&pMeta->vtableGenLock);
    if (code != TSDB_CODE_SUCCESS) {
      metaErr(TD_VID(pMeta->pVnode), code);
      return code;
    }
  }

  // delete tdb
  code = tdbTbDelete(pMeta->pUidIdx, &pEntry->uid, sizeof(pEntry->uid), pMeta->txn);
  if (code) {
    metaErr(TD_VID(pMeta->pVnode), code);
  } else if (pParam->pVcColsDropGen != NULL) {
    if (taosHashGet(pMeta->vtableSuidGen, &pEntry->uid, sizeof(pEntry->uid)) != NULL) {
      int32_t removeCode = taosHashRemove(pMeta->vtableSuidGen, &pEntry->uid, sizeof(pEntry->uid));
      if (removeCode != TSDB_CODE_SUCCESS) {
        metaError("vgId:%d, failed to remove vc_cols generation for suid:%" PRId64 ", code:%d",
                  TD_VID(pMeta->pVnode), pEntry->uid, removeCode);
      }
    }
    *pParam->pVcColsDropGen = atomic_add_fetch_64(&pMeta->vtableGen, 1);
  }
  if (pParam->pVcColsDropGen != NULL) {
    (void)taosThreadMutexUnlock(&pMeta->vtableGenLock);
  }

  // delete cache
  (void)metaCacheDrop(pMeta, pEntry->uid);
  return code;
}

// Name Index
static int32_t metaNameIdxUpsert(SMeta *pMeta, const SMetaHandleParam *pParam, EMetaTableOp op) {
  int32_t code = TSDB_CODE_SUCCESS;

  const SMetaEntry *pEntry = pParam->pEntry;

  if (META_TABLE_OP_INSERT == op) {
    code = tdbTbInsert(pMeta->pNameIdx, pEntry->name, strlen(pEntry->name) + 1, &pEntry->uid, sizeof(pEntry->uid),
                       pMeta->txn);
  } else if (META_TABLE_OP_UPDATA == op) {
    code = tdbTbUpsert(pMeta->pNameIdx, pEntry->name, strlen(pEntry->name) + 1, &pEntry->uid, sizeof(pEntry->uid),
                       pMeta->txn);
  } else {
    code = TSDB_CODE_INVALID_PARA;
  }
  if (code) {
    metaErr(TD_VID(pMeta->pVnode), code);
  }
  return code;
}

static int32_t metaNameIdxInsert(SMeta *pMeta, const SMetaHandleParam *pParam) {
  int32_t code = TSDB_CODE_SUCCESS;
  return metaNameIdxUpsert(pMeta, pParam, META_TABLE_OP_INSERT);
}

static int32_t metaNameIdxUpdate(SMeta *pMeta, const SMetaHandleParam *pParam) {
  return metaNameIdxUpsert(pMeta, pParam, META_TABLE_OP_UPDATA);
}

static int32_t metaNameIdxDelete(SMeta *pMeta, const SMetaHandleParam *pParam) {
  int32_t code = TSDB_CODE_SUCCESS;

  const SMetaEntry *pEntry = pParam->pOldEntry;
  code = tdbTbDelete(pMeta->pNameIdx, pEntry->name, strlen(pEntry->name) + 1, pMeta->txn);
  if (code) {
    metaErr(TD_VID(pMeta->pVnode), code);
  }
  return code;
}

// Suid Index
static int32_t metaSUidIdxInsert(SMeta *pMeta, const SMetaHandleParam *pParam) {
  const SMetaEntry *pEntry = pParam->pEntry;

  int32_t code = tdbTbInsert(pMeta->pSuidIdx, &pEntry->uid, sizeof(pEntry->uid), NULL, 0, pMeta->txn);
  if (code) {
    metaErr(TD_VID(pMeta->pVnode), code);
  }
  return code;
}

static int32_t metaSUidIdxDelete(SMeta *pMeta, const SMetaHandleParam *pParam) {
  const SMetaEntry *pEntry = pParam->pOldEntry;

  int32_t code = tdbTbDelete(pMeta->pSuidIdx, &pEntry->uid, sizeof(pEntry->uid), pMeta->txn);
  if (code) {
    metaErr(TD_VID(pMeta->pVnode), code);
  }
  return code;
}

// Child Index
static int32_t metaChildIdxUpsert(SMeta *pMeta, const SMetaHandleParam *pParam, EMetaTableOp op) {
  int32_t code = TSDB_CODE_SUCCESS;

  const SMetaEntry *pEntry = pParam->pEntry;

  SCtbIdxKey key = {
      .suid = pEntry->ctbEntry.suid,
      .uid = pEntry->uid,
  };

  if (META_TABLE_OP_INSERT == op) {
    code = tdbTbInsert(pMeta->pCtbIdx, &key, sizeof(key), pEntry->ctbEntry.pTags,
                       ((STag *)(pEntry->ctbEntry.pTags))->len, pMeta->txn);
  } else if (META_TABLE_OP_UPDATA == op) {
    code = tdbTbUpsert(pMeta->pCtbIdx, &key, sizeof(key), pEntry->ctbEntry.pTags,
                       ((STag *)(pEntry->ctbEntry.pTags))->len, pMeta->txn);
  } else {
    code = TSDB_CODE_INVALID_PARA;
  }
  return code;
}

static int32_t metaChildIdxInsert(SMeta *pMeta, const SMetaHandleParam *pParam) {
  return metaChildIdxUpsert(pMeta, pParam, META_TABLE_OP_INSERT);
}

static int32_t metaChildIdxUpdate(SMeta *pMeta, const SMetaHandleParam *pParam) {
  const SMetaEntry *pEntry = pParam->pEntry;
  const SMetaEntry *pOldEntry = pParam->pOldEntry;
  const SMetaEntry *pSuperEntry = pParam->pSuperEntry;

  const STag *pNewTags = (const STag *)pEntry->ctbEntry.pTags;
  const STag *pOldTags = (const STag *)pOldEntry->ctbEntry.pTags;
  if (pNewTags->len != pOldTags->len || memcmp(pNewTags, pOldTags, pNewTags->len)) {
    return metaChildIdxUpsert(pMeta, pParam, META_TABLE_OP_UPDATA);
  }
  return 0;
}

static int32_t metaChildIdxDelete(SMeta *pMeta, const SMetaHandleParam *pParam) {
  const SMetaEntry *pEntry = pParam->pOldEntry;

  SCtbIdxKey key = {
      .suid = pEntry->ctbEntry.suid,
      .uid = pEntry->uid,
  };
  return tdbTbDelete(pMeta->pCtbIdx, &key, sizeof(key), pMeta->txn);
}

// Tag Index
static int32_t metaFetchTagIdxKey(SMeta *pMeta, const SMetaEntry *pEntry, const SSchema *pTagColumn,
                                  STagIdxKey **ppTagIdxKey, int32_t *pTagIdxKeySize) {
  int32_t code = TSDB_CODE_SUCCESS;

  STagIdxKey *pTagIdxKey = NULL;
  int32_t     nTagIdxKey;
  const void *pTagData = NULL;
  int32_t     nTagData = 0;

  STagVal tagVal = {
      .cid = pTagColumn->colId,
  };

  if (tTagGet((const STag *)pEntry->ctbEntry.pTags, &tagVal)) {
    if (IS_VAR_DATA_TYPE(pTagColumn->type)) {
      pTagData = tagVal.pData;
      nTagData = (int32_t)tagVal.nData;
    } else {
      pTagData = &(tagVal.i64);
      nTagData = tDataTypes[pTagColumn->type].bytes;
    }
  } else {
    if (!IS_VAR_DATA_TYPE(pTagColumn->type)) {
      nTagData = tDataTypes[pTagColumn->type].bytes;
    }
  }

  code = metaCreateTagIdxKey(pEntry->ctbEntry.suid, pTagColumn->colId, pTagData, nTagData, pTagColumn->type,
                             pEntry->uid, &pTagIdxKey, &nTagIdxKey);
  if (code) {
    metaErr(TD_VID(pMeta->pVnode), code);
    return code;
  }

  *ppTagIdxKey = pTagIdxKey;
  *pTagIdxKeySize = nTagIdxKey;
  return code;
}

static void metaFetchTagIdxKeyFree(STagIdxKey **ppTagIdxKey) {
  metaDestroyTagIdxKey(*ppTagIdxKey);
  *ppTagIdxKey = NULL;
}

static int32_t metaTagIdxInsert(SMeta *pMeta, const SMetaHandleParam *pParam) {
  int32_t code = TSDB_CODE_SUCCESS;

  const SMetaEntry *pEntry = pParam->pEntry;
  const SMetaEntry *pSuperEntry = pParam->pSuperEntry;

  const SSchemaWrapper *pTagSchema = &pSuperEntry->stbEntry.schemaTag;
  if (pTagSchema->nCols == 1 && pTagSchema->pSchema[0].type == TSDB_DATA_TYPE_JSON) {
    const SSchema *pTagColumn = &pTagSchema->pSchema[0];

    STagVal tagVal = {
        .cid = pTagColumn->colId,
    };

    const void *pTagData = pEntry->ctbEntry.pTags;
    int32_t     nTagData = ((const STag *)pEntry->ctbEntry.pTags)->len;
    code = metaSaveJsonVarToIdx(pMeta, pEntry);
    if (code) {
      metaErr(TD_VID(pMeta->pVnode), code);
    }
  } else {
    for (int32_t i = 0; i < pTagSchema->nCols; i++) {
      STagIdxKey    *pTagIdxKey = NULL;
      int32_t        nTagIdxKey;
      const SSchema *pTagColumn = &pTagSchema->pSchema[i];

      if (!IS_IDX_ON(pTagColumn)) {
        continue;
      }

      code = metaFetchTagIdxKey(pMeta, pEntry, pTagColumn, &pTagIdxKey, &nTagIdxKey);
      if (code) {
        metaErr(TD_VID(pMeta->pVnode), code);
        return code;
      }

      code = tdbTbInsert(pMeta->pTagIdx, pTagIdxKey, nTagIdxKey, NULL, 0, pMeta->txn);
      if (code) {
        metaErr(TD_VID(pMeta->pVnode), code);
        metaFetchTagIdxKeyFree(&pTagIdxKey);
        return code;
      }
      metaFetchTagIdxKeyFree(&pTagIdxKey);
    }
  }
  return code;
}

static int32_t metaTagIdxUpdate(SMeta *pMeta, const SMetaHandleParam *pParam) {
  int32_t code = TSDB_CODE_SUCCESS;

  const SMetaEntry     *pEntry = pParam->pEntry;
  const SMetaEntry     *pOldEntry = pParam->pOldEntry;
  const SMetaEntry     *pSuperEntry = pParam->pSuperEntry;
  const SSchemaWrapper *pTagSchema = &pSuperEntry->stbEntry.schemaTag;
  const STag           *pNewTags = (const STag *)pEntry->ctbEntry.pTags;
  const STag           *pOldTags = (const STag *)pOldEntry->ctbEntry.pTags;

  if (pNewTags->len == pOldTags->len && !memcmp(pNewTags, pOldTags, pNewTags->len)) {
    return code;
  }

  if (pTagSchema->nCols == 1 && pTagSchema->pSchema[0].type == TSDB_DATA_TYPE_JSON) {
    code = metaDelJsonVarFromIdx(pMeta, pOldEntry);
    if (code) {
      metaErr(TD_VID(pMeta->pVnode), code);
      return code;
    }

    code = metaSaveJsonVarToIdx(pMeta, pEntry);
    if (code) {
      metaErr(TD_VID(pMeta->pVnode), code);
      return code;
    }
  } else {
    for (int32_t i = 0; i < pTagSchema->nCols; i++) {
      const SSchema *pTagColumn = &pTagSchema->pSchema[i];

      if (!IS_IDX_ON(pTagColumn)) {
        continue;
      }

      STagIdxKey *pOldTagIdxKey = NULL;
      int32_t     oldTagIdxKeySize = 0;
      STagIdxKey *pNewTagIdxKey = NULL;
      int32_t     newTagIdxKeySize = 0;

      code = metaFetchTagIdxKey(pMeta, pOldEntry, pTagColumn, &pOldTagIdxKey, &oldTagIdxKeySize);
      if (code) {
        metaErr(TD_VID(pMeta->pVnode), code);
        return code;
      }

      code = metaFetchTagIdxKey(pMeta, pEntry, pTagColumn, &pNewTagIdxKey, &newTagIdxKeySize);
      if (code) {
        metaErr(TD_VID(pMeta->pVnode), code);
        metaFetchTagIdxKeyFree(&pOldTagIdxKey);
        return code;
      }

      if (tagIdxKeyCmpr(pOldTagIdxKey, oldTagIdxKeySize, pNewTagIdxKey, newTagIdxKeySize)) {
        code = tdbTbDelete(pMeta->pTagIdx, pOldTagIdxKey, oldTagIdxKeySize, pMeta->txn);
        if (code) {
          metaErr(TD_VID(pMeta->pVnode), code);
          metaFetchTagIdxKeyFree(&pOldTagIdxKey);
          metaFetchTagIdxKeyFree(&pNewTagIdxKey);
          return code;
        }

        code = tdbTbInsert(pMeta->pTagIdx, pNewTagIdxKey, newTagIdxKeySize, NULL, 0, pMeta->txn);
        if (code) {
          metaErr(TD_VID(pMeta->pVnode), code);
          metaFetchTagIdxKeyFree(&pOldTagIdxKey);
          metaFetchTagIdxKeyFree(&pNewTagIdxKey);
          return code;
        }
      }

      metaFetchTagIdxKeyFree(&pOldTagIdxKey);
      metaFetchTagIdxKeyFree(&pNewTagIdxKey);
    }
  }
  return code;
}

static int32_t metaTagIdxDelete(SMeta *pMeta, const SMetaHandleParam *pParam) {
  int32_t code = TSDB_CODE_SUCCESS;

  const SMetaEntry     *pEntry = pParam->pEntry;
  const SMetaEntry     *pChild = pParam->pOldEntry;
  const SMetaEntry     *pSuper = pParam->pSuperEntry;
  const SSchemaWrapper *pTagSchema = &pSuper->stbEntry.schemaTag;
  const SSchema        *pTagColumn = NULL;
  const STag           *pTags = (const STag *)pChild->ctbEntry.pTags;

  if (pTagSchema->nCols == 1 && pTagSchema->pSchema[0].type == TSDB_DATA_TYPE_JSON) {
    pTagColumn = &pTagSchema->pSchema[0];
    code = metaDelJsonVarFromIdx(pMeta, pChild);
    if (code) {
      metaErr(TD_VID(pMeta->pVnode), code);
    }
  } else {
    for (int32_t i = 0; i < pTagSchema->nCols; i++) {
      pTagColumn = &pTagSchema->pSchema[i];
      if (!IS_IDX_ON(pTagColumn)) {
        continue;
      }

      STagIdxKey *pTagIdxKey = NULL;
      int32_t     nTagIdxKey;

      code = metaFetchTagIdxKey(pMeta, pChild, pTagColumn, &pTagIdxKey, &nTagIdxKey);
      if (code) {
        metaErr(TD_VID(pMeta->pVnode), code);
        return code;
      }

      code = tdbTbDelete(pMeta->pTagIdx, pTagIdxKey, nTagIdxKey, pMeta->txn);
      if (code) {
        metaErr(TD_VID(pMeta->pVnode), code);
        metaFetchTagIdxKeyFree(&pTagIdxKey);
        return code;
      }
      metaFetchTagIdxKeyFree(&pTagIdxKey);
    }
  }
  return code;
}

// Btime Index
static int32_t metaBtimeIdxUpsert(SMeta *pMeta, const SMetaHandleParam *pParam, EMetaTableOp op) {
  int32_t code = TSDB_CODE_SUCCESS;

  const SMetaEntry *pEntry;
  if (META_TABLE_OP_DELETE == op) {
    pEntry = pParam->pOldEntry;
  } else {
    pEntry = pParam->pEntry;
  }

  SBtimeIdxKey key = {
      .uid = pEntry->uid,
  };

  if (TSDB_CHILD_TABLE == pEntry->type || TSDB_VIRTUAL_CHILD_TABLE == pEntry->type) {
    key.btime = pEntry->ctbEntry.btime;
  } else if (TSDB_NORMAL_TABLE == pEntry->type || TSDB_VIRTUAL_NORMAL_TABLE == pEntry->type) {
    key.btime = pEntry->ntbEntry.btime;
  } else {
    return TSDB_CODE_INVALID_PARA;
  }

  if (META_TABLE_OP_INSERT == op) {
    code = tdbTbInsert(pMeta->pBtimeIdx, &key, sizeof(key), NULL, 0, pMeta->txn);
  } else if (META_TABLE_OP_UPDATA == op) {
    code = tdbTbUpsert(pMeta->pBtimeIdx, &key, sizeof(key), NULL, 0, pMeta->txn);
  } else if (META_TABLE_OP_DELETE == op) {
    code = tdbTbDelete(pMeta->pBtimeIdx, &key, sizeof(key), pMeta->txn);
  } else {
    code = TSDB_CODE_INVALID_PARA;
  }
  if (code) {
    metaErr(TD_VID(pMeta->pVnode), code);
  }
  return code;
}

static int32_t metaBtimeIdxInsert(SMeta *pMeta, const SMetaHandleParam *pParam) {
  return metaBtimeIdxUpsert(pMeta, pParam, META_TABLE_OP_INSERT);
}

static int32_t metaBtimeIdxUpdate(SMeta *pMeta, const SMetaHandleParam *pParam) {
  return metaBtimeIdxUpsert(pMeta, pParam, META_TABLE_OP_UPDATA);
}

static int32_t metaBtimeIdxDelete(SMeta *pMeta, const SMetaHandleParam *pParam) {
  return metaBtimeIdxUpsert(pMeta, pParam, META_TABLE_OP_DELETE);
}

// TTL Index
static int32_t metaTtlIdxUpsert(SMeta *pMeta, const SMetaHandleParam *pParam, EMetaTableOp op) {
  const SMetaEntry *pEntry = pParam->pEntry;

  STtlUpdTtlCtx ctx = {
      .uid = pEntry->uid,
      .pTxn = pMeta->txn,
  };
  if (TSDB_CHILD_TABLE == pEntry->type) {
    ctx.ttlDays = pEntry->ctbEntry.ttlDays;
    ctx.changeTimeMs = pEntry->ctbEntry.btime;
  } else if (TSDB_NORMAL_TABLE == pEntry->type) {
    ctx.ttlDays = pEntry->ntbEntry.ttlDays;
    ctx.changeTimeMs = pEntry->ntbEntry.btime;
  } else {
    return TSDB_CODE_INVALID_PARA;
  }

  int32_t ret = ttlMgrInsertTtl(pMeta->pTtlMgr, &ctx);
  if (ret < 0) {
    metaError("vgId:%d, failed to insert ttl, uid: %" PRId64 " %s", TD_VID(pMeta->pVnode), pEntry->uid, tstrerror(ret));
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t metaTtlIdxInsert(SMeta *pMeta, const SMetaHandleParam *pParam) {
  return metaTtlIdxUpsert(pMeta, pParam, META_TABLE_OP_INSERT);
}

static int32_t metaTtlIdxDelete(SMeta *pMeta, const SMetaHandleParam *pParam);

static int32_t metaTtlIdxUpdate(SMeta *pMeta, const SMetaHandleParam *pParam) {
  int32_t code = TSDB_CODE_SUCCESS;

  const SMetaEntry *pEntry = pParam->pEntry;
  const SMetaEntry *pOldEntry = pParam->pOldEntry;

  if ((pEntry->type == TSDB_CHILD_TABLE && pOldEntry->ctbEntry.ttlDays != pEntry->ctbEntry.ttlDays) ||
      (pEntry->type == TSDB_NORMAL_TABLE && pOldEntry->ntbEntry.ttlDays != pEntry->ntbEntry.ttlDays)) {
    code = metaTtlIdxDelete(pMeta, pParam);
    if (code) {
      metaErr(TD_VID(pMeta->pVnode), code);
    }

    code = metaTtlIdxInsert(pMeta, pParam);
    if (code) {
      metaErr(TD_VID(pMeta->pVnode), code);
    }
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t metaTtlIdxDelete(SMeta *pMeta, const SMetaHandleParam *pParam) {
  int32_t code = TSDB_CODE_SUCCESS;

  const SMetaEntry *pEntry = pParam->pOldEntry;
  STtlDelTtlCtx     ctx = {
          .uid = pEntry->uid,
          .pTxn = pMeta->txn,
  };

  if (TSDB_CHILD_TABLE == pEntry->type) {
    ctx.ttlDays = pEntry->ctbEntry.ttlDays;
  } else if (TSDB_NORMAL_TABLE == pEntry->type) {
    ctx.ttlDays = pEntry->ntbEntry.ttlDays;
  } else {
    code = TSDB_CODE_INVALID_PARA;
  }

  if (TSDB_CODE_SUCCESS == code) {
    int32_t ret = ttlMgrDeleteTtl(pMeta->pTtlMgr, &ctx);
    if (ret < 0) {
      metaError("vgId:%d, failed to delete ttl, uid: %" PRId64 " %s", TD_VID(pMeta->pVnode), pEntry->uid,
                tstrerror(ret));
    }
  }
  return code;
}

static void metaTimeSeriesNotifyCheck(SMeta *pMeta) {
#if defined(TD_ENTERPRISE)
  int64_t nTimeSeries = metaGetTimeSeriesNum(pMeta, 0);
  int64_t deltaTS = nTimeSeries - pMeta->pVnode->config.vndStats.numOfReportedTimeSeries;
  if (deltaTS > tsTimeSeriesThreshold) {
    if (0 == atomic_val_compare_exchange_8(&dmNotifyHdl.state, 1, 2)) {
      if (tsem_post(&dmNotifyHdl.sem) != 0) {
        metaError("vgId:%d, failed to post semaphore, errno:%d", TD_VID(pMeta->pVnode), ERRNO);
      }
    }
  }
#endif
}

static int32_t (*metaTableOpFn[META_TABLE_MAX][META_TABLE_OP_MAX])(SMeta *pMeta, const SMetaHandleParam *pParam) =
    {
        [META_ENTRY_TABLE] =
            {
                [META_TABLE_OP_INSERT] = metaEntryTableInsert,
                [META_TABLE_OP_UPDATA] = metaEntryTableUpdate,
                [META_TABLE_OP_DELETE] = metaEntryTableDelete,
            },
        [META_SCHEMA_TABLE] =
            {
                [META_TABLE_OP_INSERT] = metaSchemaTableInsert,
                [META_TABLE_OP_UPDATA] = metaSchemaTableUpdate,
                [META_TABLE_OP_DELETE] = metaSchemaTableDelete,
            },
        [META_UID_IDX] =
            {
                [META_TABLE_OP_INSERT] = metaUidIdxInsert,
                [META_TABLE_OP_UPDATA] = metaUidIdxUpdate,
                [META_TABLE_OP_DELETE] = metaUidIdxDelete,
            },
        [META_NAME_IDX] =
            {
                [META_TABLE_OP_INSERT] = metaNameIdxInsert,
                [META_TABLE_OP_UPDATA] = metaNameIdxUpdate,
                [META_TABLE_OP_DELETE] = metaNameIdxDelete,
            },
        [META_SUID_IDX] =
            {
                [META_TABLE_OP_INSERT] = metaSUidIdxInsert,
                [META_TABLE_OP_UPDATA] = NULL,
                [META_TABLE_OP_DELETE] = metaSUidIdxDelete,
            },
        [META_CHILD_IDX] =
            {
                [META_TABLE_OP_INSERT] = metaChildIdxInsert,
                [META_TABLE_OP_UPDATA] = metaChildIdxUpdate,
                [META_TABLE_OP_DELETE] = metaChildIdxDelete,
            },
        [META_TAG_IDX] =
            {
                [META_TABLE_OP_INSERT] = metaTagIdxInsert,
                [META_TABLE_OP_UPDATA] = metaTagIdxUpdate,
                [META_TABLE_OP_DELETE] = metaTagIdxDelete,
            },
        [META_BTIME_IDX] =
            {
                [META_TABLE_OP_INSERT] = metaBtimeIdxInsert,
                [META_TABLE_OP_UPDATA] = metaBtimeIdxUpdate,
                [META_TABLE_OP_DELETE] = metaBtimeIdxDelete,
            },
        [META_TTL_IDX] =
            {
                [META_TABLE_OP_INSERT] = metaTtlIdxInsert,
                [META_TABLE_OP_UPDATA] = metaTtlIdxUpdate,
                [META_TABLE_OP_DELETE] = metaTtlIdxDelete,
            },
};

static int32_t metaHandleSuperTableCreateImpl(SMeta *pMeta, const SMetaEntry *pEntry) {
  int32_t code = TSDB_CODE_SUCCESS;

  SMetaTableOp ops[] = {
      {META_ENTRY_TABLE, META_TABLE_OP_INSERT},   //
      {META_SCHEMA_TABLE, META_TABLE_OP_UPDATA},  // TODO: here should be insert
      {META_UID_IDX, META_TABLE_OP_INSERT},       //
      {META_NAME_IDX, META_TABLE_OP_INSERT},      //
      {META_SUID_IDX, META_TABLE_OP_INSERT},      //
  };

  for (int i = 0; i < sizeof(ops) / sizeof(ops[0]); i++) {
    SMetaTableOp          *op = &ops[i];
    const SMetaHandleParam param = {
        .pEntry = pEntry,
    };
    code = metaTableOpFn[op->table][op->op](pMeta, &param);
    if (TSDB_CODE_SUCCESS != code) {
      metaErr(TD_VID(pMeta->pVnode), code);
      return code;
    }
  }

  return code;
}
static int32_t metaHandleSuperTableCreate(SMeta *pMeta, const SMetaEntry *pEntry) {
  int32_t code = TSDB_CODE_SUCCESS;

  metaWLock(pMeta);
  code = metaHandleSuperTableCreateImpl(pMeta, pEntry);
  metaULock(pMeta);

  if (TSDB_CODE_SUCCESS == code) {
    pMeta->pVnode->config.vndStats.numOfSTables++;

    metaInfo("vgId:%d, %s success, version:%" PRId64 " type:%d uid:%" PRId64 " name:%s", TD_VID(pMeta->pVnode),
             __func__, pEntry->version, pEntry->type, pEntry->uid, pEntry->name);
  } else {
    metaErr(TD_VID(pMeta->pVnode), code);
  }
  return code;
}

static int32_t metaHandleNormalTableCreateImpl(SMeta *pMeta, const SMetaEntry *pEntry) {
  int32_t code = TSDB_CODE_SUCCESS;

  SMetaTableOp ops[] = {
      {META_ENTRY_TABLE, META_TABLE_OP_INSERT},   //
      {META_SCHEMA_TABLE, META_TABLE_OP_UPDATA},  // TODO: need to be insert
      {META_UID_IDX, META_TABLE_OP_INSERT},       //
      {META_NAME_IDX, META_TABLE_OP_INSERT},      //
      {META_BTIME_IDX, META_TABLE_OP_INSERT},     //
      {META_TTL_IDX, META_TABLE_OP_INSERT},       //
  };

  for (int i = 0; i < sizeof(ops) / sizeof(ops[0]); i++) {
    SMetaTableOp *op = &ops[i];

    SMetaHandleParam param = {
        .pEntry = pEntry,
    };

    code = metaTableOpFn[op->table][op->op](pMeta, &param);
    if (TSDB_CODE_SUCCESS != code) {
      metaErr(TD_VID(pMeta->pVnode), code);
      return code;
    }
  }

  return code;
}
static int32_t metaHandleNormalTableCreate(SMeta *pMeta, const SMetaEntry *pEntry) {
  int32_t code = TSDB_CODE_SUCCESS;

  // update TDB
  metaWLock(pMeta);
  code = metaHandleNormalTableCreateImpl(pMeta, pEntry);
  metaULock(pMeta);

  // update other stuff
  if (TSDB_CODE_SUCCESS == code) {
    pMeta->pVnode->config.vndStats.numOfNTables++;
    pMeta->pVnode->config.vndStats.numOfNTimeSeries += pEntry->ntbEntry.schemaRow.nCols - 1;

    if (!TSDB_CACHE_NO(pMeta->pVnode->config) && pMeta->pVnode->pTsdb) {
      int32_t rc = tsdbCacheNewTable(pMeta->pVnode->pTsdb, pEntry->uid, -1, &pEntry->ntbEntry.schemaRow);
      if (rc < 0) {
        metaError("vgId:%d, failed to create table:%s since %s", TD_VID(pMeta->pVnode), pEntry->name, tstrerror(rc));
      }
    }
    metaTimeSeriesNotifyCheck(pMeta);
  } else {
    metaErr(TD_VID(pMeta->pVnode), code);
  }
  return code;
}

static int32_t metaHandleChildTableCreateImpl(SMeta *pMeta, const SMetaEntry *pEntry, const SMetaEntry *pSuperEntry) {
  int32_t code = TSDB_CODE_SUCCESS;

  SMetaTableOp ops[] = {
      {META_ENTRY_TABLE, META_TABLE_OP_INSERT},  //
      {META_UID_IDX, META_TABLE_OP_INSERT},      //
      {META_NAME_IDX, META_TABLE_OP_INSERT},     //
      {META_CHILD_IDX, META_TABLE_OP_INSERT},    //
      {META_TAG_IDX, META_TABLE_OP_INSERT},      //
      {META_BTIME_IDX, META_TABLE_OP_INSERT},    //
      {META_TTL_IDX, META_TABLE_OP_INSERT},      //
  };

  for (int i = 0; i < sizeof(ops) / sizeof(ops[0]); i++) {
    SMetaTableOp *op = &ops[i];

    SMetaHandleParam param = {
        .pEntry = pEntry,
        .pSuperEntry = pSuperEntry,
    };

    code = metaTableOpFn[op->table][op->op](pMeta, &param);
    if (TSDB_CODE_SUCCESS != code) {
      metaErr(TD_VID(pMeta->pVnode), code);
      return code;
    }
  }

  if (TSDB_CODE_SUCCESS == code) {
    metaUpdateStbStats(pMeta, pSuperEntry->uid, 1, 0, -1);
    int32_t ret = metaUidCacheClear(pMeta, pSuperEntry->uid);
    if (ret < 0) {
      metaErr(TD_VID(pMeta->pVnode), ret);
    }

    ret = metaStableTagFilterCacheUpdateUid(
      pMeta, pEntry, pSuperEntry, STABLE_TAG_FILTER_CACHE_ADD_TABLE);
    if (ret < 0) {
      metaErr(TD_VID(pMeta->pVnode), ret);
    }

    ret = metaTbGroupCacheClear(pMeta, pSuperEntry->uid);
    if (ret < 0) {
      metaErr(TD_VID(pMeta->pVnode), ret);
    }
  }
  return code;
}

static int32_t metaHandleChildTableCreate(SMeta *pMeta, const SMetaEntry *pEntry) {
  int32_t     code = TSDB_CODE_SUCCESS;
  SMetaEntry *pSuperEntry = NULL;

  // get the super table entry
  metaRLock(pMeta);
  code = metaFetchEntryByUid(pMeta, pEntry->ctbEntry.suid, &pSuperEntry);
  metaULock(pMeta);
  if (code) {
    metaErr(TD_VID(pMeta->pVnode), code);
    return code;
  }

  // update TDB
  metaWLock(pMeta);
  code = metaHandleChildTableCreateImpl(pMeta, pEntry, pSuperEntry);
  metaULock(pMeta);

  // update other stuff
  if (TSDB_CODE_SUCCESS == code) {
    pMeta->pVnode->config.vndStats.numOfCTables++;

    if (!vnodeIsTimeSeriesExcluded(pMeta->pVnode)) {
      int32_t nCols = 0;
      int32_t ret = metaGetStbStats(pMeta->pVnode, pSuperEntry->uid, 0, &nCols, 0);
      if (ret < 0) {
        metaErr(TD_VID(pMeta->pVnode), ret);
      }
      pMeta->pVnode->config.vndStats.numOfTimeSeries += (nCols > 0 ? nCols - 1 : 0);
    }

    if (!TSDB_CACHE_NO(pMeta->pVnode->config) && pMeta->pVnode->pTsdb) {
      int32_t rc = tsdbCacheNewTable(pMeta->pVnode->pTsdb, pEntry->uid, pEntry->ctbEntry.suid, NULL);
      if (rc < 0) {
        metaError("vgId:%d, %s failed at %s:%d since %s", TD_VID(pMeta->pVnode), __func__, __FILE__, __LINE__,
                  tstrerror(rc));
      }
    }

  } else {
    metaErr(TD_VID(pMeta->pVnode), code);
  }
  metaTimeSeriesNotifyCheck(pMeta);
  metaFetchEntryFree(&pSuperEntry);
  return code;
}

static int32_t metaHandleVirtualNormalTableCreateImpl(SMeta *pMeta, const SMetaEntry *pEntry) {
  int32_t code = TSDB_CODE_SUCCESS;

  SMetaTableOp ops[] = {
      {META_ENTRY_TABLE, META_TABLE_OP_INSERT},   //
      {META_SCHEMA_TABLE, META_TABLE_OP_UPDATA},  // TODO: need to be insert
      {META_UID_IDX, META_TABLE_OP_INSERT},       //
      {META_NAME_IDX, META_TABLE_OP_INSERT},      //
      {META_BTIME_IDX, META_TABLE_OP_INSERT},     //
  };

  for (int i = 0; i < sizeof(ops) / sizeof(ops[0]); i++) {
    SMetaTableOp *op = &ops[i];

    SMetaHandleParam param = {
        .pEntry = pEntry,
    };

    code = metaTableOpFn[op->table][op->op](pMeta, &param);
    if (TSDB_CODE_SUCCESS != code) {
      metaErr(TD_VID(pMeta->pVnode), code);
      return code;
    }
  }

  return code;
}

static int32_t metaHandleVirtualNormalTableCreate(SMeta *pMeta, const SMetaEntry *pEntry) {
  int32_t code = TSDB_CODE_SUCCESS;

  // update TDB
  metaWLock(pMeta);
  code = metaHandleVirtualNormalTableCreateImpl(pMeta, pEntry);
  metaULock(pMeta);

  // update other stuff
  if (TSDB_CODE_SUCCESS == code) {
    pMeta->pVnode->config.vndStats.numOfVTables++;
  } else {
    metaErr(TD_VID(pMeta->pVnode), code);
  }
  return code;
}

static int32_t metaHandleVirtualChildTableCreateImpl(SMeta *pMeta, const SMetaEntry *pEntry,
                                                     const SMetaEntry *pSuperEntry) {
  int32_t code = TSDB_CODE_SUCCESS;

  SMetaTableOp ops[] = {
      {META_ENTRY_TABLE, META_TABLE_OP_INSERT},  //
      {META_UID_IDX, META_TABLE_OP_INSERT},      //
      {META_NAME_IDX, META_TABLE_OP_INSERT},     //
      {META_CHILD_IDX, META_TABLE_OP_INSERT},    //
      {META_TAG_IDX, META_TABLE_OP_INSERT},      //
      {META_BTIME_IDX, META_TABLE_OP_INSERT},    //
  };

  for (int i = 0; i < sizeof(ops) / sizeof(ops[0]); i++) {
    SMetaTableOp *op = &ops[i];

    SMetaHandleParam param = {
        .pEntry = pEntry,
        .pSuperEntry = pSuperEntry,
    };

    code = metaTableOpFn[op->table][op->op](pMeta, &param);
    if (TSDB_CODE_SUCCESS != code) {
      metaErr(TD_VID(pMeta->pVnode), code);
      return code;
    }
  }

  if (TSDB_CODE_SUCCESS == code) {
    metaUpdateStbStats(pMeta, pSuperEntry->uid, 1, 0, -1);
    int32_t ret = metaUidCacheClear(pMeta, pSuperEntry->uid);
    if (ret < 0) {
      metaErr(TD_VID(pMeta->pVnode), ret);
    }

    ret = metaStableTagFilterCacheUpdateUid(
      pMeta, pEntry, pSuperEntry, STABLE_TAG_FILTER_CACHE_ADD_TABLE);
    if (ret < 0) {
      metaErr(TD_VID(pMeta->pVnode), ret);
    }

    ret = metaTbGroupCacheClear(pMeta, pSuperEntry->uid);
    if (ret < 0) {
      metaErr(TD_VID(pMeta->pVnode), ret);
    }

    ret = metaRefDbsCacheClear(pMeta, pSuperEntry->uid);
    if (ret < 0) {
      metaErr(TD_VID(pMeta->pVnode), ret);
    }
  }

  return code;
}

static int32_t metaHandleVirtualChildTableCreate(SMeta *pMeta, const SMetaEntry *pEntry) {
  int32_t     code = TSDB_CODE_SUCCESS;
  SMetaEntry *pSuperEntry = NULL;

  // get the super table entry
  metaRLock(pMeta);
  code = metaFetchEntryByUid(pMeta, pEntry->ctbEntry.suid, &pSuperEntry);
  metaULock(pMeta);
  if (code) {
    metaErr(TD_VID(pMeta->pVnode), code);
    return code;
  }

  // update TDB
  metaWLock(pMeta);
  code = metaHandleVirtualChildTableCreateImpl(pMeta, pEntry, pSuperEntry);
  metaULock(pMeta);

  // update other stuff
  if (TSDB_CODE_SUCCESS == code) {
    pMeta->pVnode->config.vndStats.numOfVCTables++;
  } else {
    metaErr(TD_VID(pMeta->pVnode), code);
  }

  metaFetchEntryFree(&pSuperEntry);
  return code;
}

static int32_t metaHandleNormalTableDropImpl(SMeta *pMeta, SMetaHandleParam *pParam) {
  int32_t code = TSDB_CODE_SUCCESS;

  SMetaTableOp ops[] = {
      {META_ENTRY_TABLE, META_TABLE_OP_DELETE},  //
      {META_UID_IDX, META_TABLE_OP_DELETE},      //
      {META_NAME_IDX, META_TABLE_OP_DELETE},     //
      {META_BTIME_IDX, META_TABLE_OP_DELETE},    //
      {META_TTL_IDX, META_TABLE_OP_DELETE},      //

      // {META_SCHEMA_TABLE, META_TABLE_OP_DELETE},  //
  };

  for (int32_t i = 0; i < sizeof(ops) / sizeof(ops[0]); i++) {
    SMetaTableOp *op = &ops[i];
    code = metaTableOpFn[op->table][op->op](pMeta, pParam);
    if (code) {
      const SMetaEntry *pEntry = pParam->pEntry;
      metaErr(TD_VID(pMeta->pVnode), code);
    }
  }

  return code;
}

static int32_t metaHandleNormalTableDrop(SMeta *pMeta, const SMetaEntry *pEntry) {
  int32_t     code = TSDB_CODE_SUCCESS;
  SMetaEntry *pOldEntry = NULL;

  // fetch the entry
  metaRLock(pMeta);
  code = metaFetchEntryByUid(pMeta, pEntry->uid, &pOldEntry);
  metaULock(pMeta);
  if (code) {
    metaErr(TD_VID(pMeta->pVnode), code);
    return code;
  }

  SMetaHandleParam param = {
      .pEntry = pEntry,
      .pOldEntry = pOldEntry,
  };

  // do the drop
  metaWLock(pMeta);
  code = metaHandleNormalTableDropImpl(pMeta, &param);
  metaULock(pMeta);
  if (code) {
    metaErr(TD_VID(pMeta->pVnode), code);
    metaFetchEntryFree(&pOldEntry);
    return code;
  }

  // update other stuff
  pMeta->pVnode->config.vndStats.numOfNTables--;
  pMeta->pVnode->config.vndStats.numOfNTimeSeries -= (pOldEntry->ntbEntry.schemaRow.nCols - 1);

#if 0
  if (tbUids) {
    if (taosArrayPush(tbUids, &uid) == NULL) {
      rc = terrno;
      goto _exit;
    }
  }
#endif

  if (!TSDB_CACHE_NO(pMeta->pVnode->config) && pMeta->pVnode->pTsdb) {
    int32_t ret = tsdbCacheDropTable(pMeta->pVnode->pTsdb, pOldEntry->uid, 0, NULL);
    if (ret < 0) {
      metaErr(TD_VID(pMeta->pVnode), ret);
    }
  }

  metaFetchEntryFree(&pOldEntry);
  return code;
}

static int32_t metaHandleChildTableDropImpl(SMeta *pMeta, const SMetaHandleParam *pParam, bool superDropped) {
  int32_t code = TSDB_CODE_SUCCESS;

  const SMetaEntry *pEntry = pParam->pEntry;
  const SMetaEntry *pChild = pParam->pOldEntry;
  const SMetaEntry *pSuper = pParam->pSuperEntry;

  SMetaTableOp ops[] = {
      {META_ENTRY_TABLE, META_TABLE_OP_DELETE},  //
      {META_UID_IDX, META_TABLE_OP_DELETE},      //
      {META_NAME_IDX, META_TABLE_OP_DELETE},     //
      {META_CHILD_IDX, META_TABLE_OP_DELETE},    //
      {META_TAG_IDX, META_TABLE_OP_DELETE},      //
      {META_BTIME_IDX, META_TABLE_OP_DELETE},    //
      {META_TTL_IDX, META_TABLE_OP_DELETE},      //
  };

  for (int i = 0; i < sizeof(ops) / sizeof(ops[0]); i++) {
    SMetaTableOp *op = &ops[i];

    if (op->table == META_ENTRY_TABLE && superDropped) {
      continue;
    }

    // TAG_IDX delete requires parent schema  -  skip when parent is absent
    // (orphan tag index entries under a non-existent suid are unreachable and benign)
    if (op->table == META_TAG_IDX && pSuper == NULL) {
      continue;
    }

    code = metaTableOpFn[op->table][op->op](pMeta, pParam);
    if (code) {
      metaErr(TD_VID(pMeta->pVnode), code);
      return code;
    }
  }

  --pMeta->pVnode->config.vndStats.numOfCTables;

  // Parent-dependent cache/stats updates  -  skip when parent is absent
  if (pSuper != NULL) {
    metaUpdateStbStats(pMeta, pSuper->uid, -1, 0, -1);
    int32_t ret = metaUidCacheClear(pMeta, pSuper->uid);
    if (ret < 0) {
      metaErr(TD_VID(pMeta->pVnode), ret);
    }

    ret = metaStableTagFilterCacheUpdateUid(
      pMeta, pChild, pSuper, STABLE_TAG_FILTER_CACHE_DROP_TABLE);
    if (ret < 0) {
      metaErr(TD_VID(pMeta->pVnode), ret);
    }

    ret = metaTbGroupCacheClear(pMeta, pSuper->uid);
    if (ret < 0) {
      metaErr(TD_VID(pMeta->pVnode), ret);
    }
  }
  return code;
}

static int32_t metaHandleChildTableDrop(SMeta *pMeta, const SMetaEntry *pEntry, bool superDropped) {
  int32_t     code = TSDB_CODE_SUCCESS;
  SMetaEntry *pChild = NULL;
  SMetaEntry *pSuper = NULL;

  // fetch old entry
  metaRLock(pMeta);
  code = metaFetchEntryByUid(pMeta, pEntry->uid, &pChild);
  metaULock(pMeta);
  if (code) {
    metaErr(TD_VID(pMeta->pVnode), code);
    return code;
  }

  // fetch super entry  -  may be absent if parent STB was already dropped
  // (e.g. during txn rollback: STB cascade-delete didn't reach this child
  // because metaGetChildUidsOfSuperTable skips PRE_CREATE entries)
  metaRLock(pMeta);
  code = metaFetchEntryByUid(pMeta, pChild->ctbEntry.suid, &pSuper);
  metaULock(pMeta);
  if (code) {
    metaWarn("vgId:%d, %s parent suid:%" PRId64 " not found for child uid:%" PRId64 ", orphan cleanup",
             TD_VID(pMeta->pVnode), __func__, pChild->ctbEntry.suid, pEntry->uid);
    code = TSDB_CODE_SUCCESS;
    pSuper = NULL;  // proceed without parent
  }

  SMetaHandleParam param = {
      .pEntry = pEntry,
      .pOldEntry = pChild,
      .pSuperEntry = pSuper,
  };

  // do the drop
  metaWLock(pMeta);
  code = metaHandleChildTableDropImpl(pMeta, &param, superDropped);
  metaULock(pMeta);
  if (code) {
    metaErr(TD_VID(pMeta->pVnode), code);
    metaFetchEntryFree(&pChild);
    metaFetchEntryFree(&pSuper);
    return code;
  }

  // do other stuff
  // Use pSuper's already-fetched schema directly  -  avoids a redundant
  // metaGetStbStats round-trip through the stats cache.
  if (pSuper != NULL && !vnodeIsTimeSeriesExcluded(pMeta->pVnode)) {
    int32_t nCols = pSuper->stbEntry.schemaRow.nCols;
    pMeta->pVnode->config.vndStats.numOfTimeSeries -= nCols - 1;
  }

  if (pSuper != NULL && !TSDB_CACHE_NO(pMeta->pVnode->config) && pMeta->pVnode->pTsdb) {
    int32_t ret = tsdbCacheDropTable(pMeta->pVnode->pTsdb, pChild->uid, pSuper->uid, NULL);
    if (ret < 0) {
      metaErr(TD_VID(pMeta->pVnode), ret);
    }
  }

#if 0
  if (tbUids) {
    if (taosArrayPush(tbUids, &uid) == NULL) {
      rc = terrno;
      goto _exit;
    }
  }

  if ((type == TSDB_CHILD_TABLE) && tbUid) {
    *tbUid = uid;
  }
#endif
  metaFetchEntryFree(&pChild);
  metaFetchEntryFree(&pSuper);
  return code;
}

static int32_t metaHandleVirtualNormalTableDropImpl(SMeta *pMeta, SMetaHandleParam *pParam) {
  int32_t code = TSDB_CODE_SUCCESS;

  SMetaTableOp ops[] = {
      {META_ENTRY_TABLE, META_TABLE_OP_DELETE},  //
      {META_UID_IDX, META_TABLE_OP_DELETE},      //
      {META_NAME_IDX, META_TABLE_OP_DELETE},     //
      {META_BTIME_IDX, META_TABLE_OP_DELETE},    //

      // {META_SCHEMA_TABLE, META_TABLE_OP_DELETE},  //
  };

  for (int32_t i = 0; i < sizeof(ops) / sizeof(ops[0]); i++) {
    SMetaTableOp *op = &ops[i];
    code = metaTableOpFn[op->table][op->op](pMeta, pParam);
    if (code) {
      const SMetaEntry *pEntry = pParam->pEntry;
      metaErr(TD_VID(pMeta->pVnode), code);
    }
  }

  return code;
}

static int32_t metaHandleVirtualNormalTableDrop(SMeta *pMeta, const SMetaEntry *pEntry) {
  int32_t     code = TSDB_CODE_SUCCESS;
  SMetaEntry *pOldEntry = NULL;

  // fetch the entry
  metaRLock(pMeta);
  code = metaFetchEntryByUid(pMeta, pEntry->uid, &pOldEntry);
  metaULock(pMeta);
  if (code) {
    metaErr(TD_VID(pMeta->pVnode), code);
    return code;
  }

  SMetaHandleParam param = {
      .pEntry = pEntry,
      .pOldEntry = pOldEntry,
  };

  // do the drop
  metaWLock(pMeta);
  code = metaHandleVirtualNormalTableDropImpl(pMeta, &param);
  metaULock(pMeta);
  if (code) {
    metaErr(TD_VID(pMeta->pVnode), code);
    metaFetchEntryFree(&pOldEntry);
    return code;
  }

  // update other stuff
  pMeta->pVnode->config.vndStats.numOfVTables--;

#if 0
  if (tbUids) {
    if (taosArrayPush(tbUids, &uid) == NULL) {
      rc = terrno;
      goto _exit;
    }
  }
#endif

  if (!TSDB_CACHE_NO(pMeta->pVnode->config) && pMeta->pVnode->pTsdb) {
    int32_t ret = tsdbCacheDropTable(pMeta->pVnode->pTsdb, pOldEntry->uid, 0, NULL);
    if (ret < 0) {
      metaErr(TD_VID(pMeta->pVnode), ret);
    }
  }

  metaFetchEntryFree(&pOldEntry);
  return code;
}

static int32_t metaHandleVirtualChildTableDropImpl(SMeta *pMeta, const SMetaHandleParam *pParam, bool superDropped) {
  int32_t code = TSDB_CODE_SUCCESS;

  const SMetaEntry *pEntry = pParam->pEntry;
  const SMetaEntry *pChild = pParam->pOldEntry;
  const SMetaEntry *pSuper = pParam->pSuperEntry;

  SMetaTableOp ops[] = {
      {META_ENTRY_TABLE, META_TABLE_OP_DELETE},  //
      {META_UID_IDX, META_TABLE_OP_DELETE},      //
      {META_NAME_IDX, META_TABLE_OP_DELETE},     //
      {META_CHILD_IDX, META_TABLE_OP_DELETE},    //
      {META_TAG_IDX, META_TABLE_OP_DELETE},      //
      {META_BTIME_IDX, META_TABLE_OP_DELETE},    //
  };

  for (int i = 0; i < sizeof(ops) / sizeof(ops[0]); i++) {
    SMetaTableOp *op = &ops[i];

    if (op->table == META_ENTRY_TABLE && superDropped) {
      continue;
    }

    // TAG_IDX delete requires parent schema  -  skip when parent is absent
    if (op->table == META_TAG_IDX && pSuper == NULL) {
      continue;
    }

    code = metaTableOpFn[op->table][op->op](pMeta, pParam);
    if (code) {
      metaErr(TD_VID(pMeta->pVnode), code);
      return code;
    }
  }

  --pMeta->pVnode->config.vndStats.numOfVCTables;

  // Parent-dependent cache/stats updates  -  skip when parent is absent
  if (pSuper != NULL) {
    metaUpdateStbStats(pMeta, pSuper->uid, -1, 0, -1);
    int32_t ret = metaUidCacheClear(pMeta, pSuper->uid);
    if (ret < 0) {
      metaErr(TD_VID(pMeta->pVnode), ret);
    }

    ret = metaStableTagFilterCacheUpdateUid(
      pMeta, pChild, pSuper, STABLE_TAG_FILTER_CACHE_DROP_TABLE);
    if (ret < 0) {
      metaErr(TD_VID(pMeta->pVnode), ret);
    }

    ret = metaTbGroupCacheClear(pMeta, pSuper->uid);
    if (ret < 0) {
      metaErr(TD_VID(pMeta->pVnode), ret);
    }

    ret = metaRefDbsCacheClear(pMeta, pSuper->uid);
    if (ret < 0) {
      metaErr(TD_VID(pMeta->pVnode), ret);
    }
  }

  return code;
}

static int32_t metaHandleVirtualChildTableDrop(SMeta *pMeta, const SMetaEntry *pEntry, bool superDropped) {
  int32_t     code = TSDB_CODE_SUCCESS;
  SMetaEntry *pChild = NULL;
  SMetaEntry *pSuper = NULL;

  // fetch old entry
  metaRLock(pMeta);
  code = metaFetchEntryByUid(pMeta, pEntry->uid, &pChild);
  metaULock(pMeta);
  if (code) {
    metaErr(TD_VID(pMeta->pVnode), code);
    return code;
  }

  // fetch super entry  -  may be absent if parent STB was already dropped
  metaRLock(pMeta);
  code = metaFetchEntryByUid(pMeta, pChild->ctbEntry.suid, &pSuper);
  metaULock(pMeta);
  if (code) {
    metaWarn("vgId:%d, %s parent suid:%" PRId64 " not found for child uid:%" PRId64 ", orphan cleanup",
             TD_VID(pMeta->pVnode), __func__, pChild->ctbEntry.suid, pEntry->uid);
    code = TSDB_CODE_SUCCESS;
    pSuper = NULL;  // proceed without parent
  }

  SMetaHandleParam param = {
      .pEntry = pEntry,
      .pOldEntry = pChild,
      .pSuperEntry = pSuper,
  };

  // do the drop
  metaWLock(pMeta);
  code = metaHandleVirtualChildTableDropImpl(pMeta, &param, superDropped);
  metaULock(pMeta);
  if (code) {
    metaErr(TD_VID(pMeta->pVnode), code);
    metaFetchEntryFree(&pChild);
    metaFetchEntryFree(&pSuper);
    return code;
  }

  // Attribute the invalidation to this child's super table. The drop entry is a
  // tombstone without a suid and the generic bump in metaHandleEntry2 skips
  // drops for that reason, so the suid has to come from the entries fetched
  // here. A super table drop already invalidated its own suid once.
  if (!superDropped) {
    if (pSuper != NULL) {
      metaBumpVtableSuidGen(pMeta, (int64_t)pSuper->uid);
    } else if (pChild->ctbEntry.suid != 0) {
      metaBumpVtableSuidGen(pMeta, (int64_t)pChild->ctbEntry.suid);
    } else {
      metaBumpVtableGen(pMeta);
    }
  }

  metaFetchEntryFree(&pChild);
  metaFetchEntryFree(&pSuper);
  return code;
}

/**
 * Drop an orphaned entry by uid, skipping the name index (since the name was
 * reclaimed by another table). Used by vacuum to clean up residual B+ tree
 * entries for rolled-back CREATEs whose names have been reused.
 *
 * Caller must hold NO meta lock (this function acquires rlock/wlock internally).
 * @param pMeta     The meta handle
 * @param uid       The orphaned uid
 * @param pOldEntry The already-fetched SMetaEntry for this uid (from metaFetchEntryByUid)
 */
int32_t metaDropOrphanedEntry(SMeta *pMeta, tb_uid_t uid, const SMetaEntry *pOldEntry) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t vgId = TD_VID(pMeta->pVnode);

  // Construct the "drop" entry (tombstone marker with negative type)
  SMetaEntry dropEntry = {
      .version = -1,
      .uid = uid,
  };

  SMetaEntry *pSuper = NULL;
  bool                needSuper = false;
  const SMetaTableOp *ops = NULL;
  int32_t             nOps = 0;

  static const SMetaTableOp childOps[] = {
      {META_ENTRY_TABLE, META_TABLE_OP_DELETE}, {META_UID_IDX, META_TABLE_OP_DELETE},
      {META_CHILD_IDX, META_TABLE_OP_DELETE},   {META_TAG_IDX, META_TABLE_OP_DELETE},
      {META_BTIME_IDX, META_TABLE_OP_DELETE},   {META_TTL_IDX, META_TABLE_OP_DELETE},
  };
  static const SMetaTableOp virtualChildOps[] = {
      {META_ENTRY_TABLE, META_TABLE_OP_DELETE}, {META_UID_IDX, META_TABLE_OP_DELETE},
      {META_CHILD_IDX, META_TABLE_OP_DELETE},   {META_TAG_IDX, META_TABLE_OP_DELETE},
      {META_BTIME_IDX, META_TABLE_OP_DELETE},
  };
  static const SMetaTableOp normalOps[] = {
      {META_ENTRY_TABLE, META_TABLE_OP_DELETE},
      {META_UID_IDX, META_TABLE_OP_DELETE},
      {META_BTIME_IDX, META_TABLE_OP_DELETE},
      {META_TTL_IDX, META_TABLE_OP_DELETE},
  };
  static const SMetaTableOp virtualNormalOps[] = {
      {META_ENTRY_TABLE, META_TABLE_OP_DELETE},
      {META_UID_IDX, META_TABLE_OP_DELETE},
      {META_BTIME_IDX, META_TABLE_OP_DELETE},
  };
  static const SMetaTableOp superOps[] = {
      {META_ENTRY_TABLE, META_TABLE_OP_DELETE},
      {META_UID_IDX, META_TABLE_OP_DELETE},
      {META_SUID_IDX, META_TABLE_OP_DELETE},
  };

  switch (pOldEntry->type) {
    case TSDB_CHILD_TABLE:
      dropEntry.type = -TSDB_CHILD_TABLE;
      needSuper = true;
      ops = childOps;
      nOps = sizeof(childOps) / sizeof(childOps[0]);
      break;
    case TSDB_NORMAL_TABLE:
      dropEntry.type = -TSDB_NORMAL_TABLE;
      ops = normalOps;
      nOps = sizeof(normalOps) / sizeof(normalOps[0]);
      break;
    case TSDB_VIRTUAL_CHILD_TABLE:
      dropEntry.type = -TSDB_VIRTUAL_CHILD_TABLE;
      needSuper = true;
      ops = virtualChildOps;
      nOps = sizeof(virtualChildOps) / sizeof(virtualChildOps[0]);
      break;
    case TSDB_VIRTUAL_NORMAL_TABLE:
      dropEntry.type = -TSDB_VIRTUAL_NORMAL_TABLE;
      ops = virtualNormalOps;
      nOps = sizeof(virtualNormalOps) / sizeof(virtualNormalOps[0]);
      break;
    case TSDB_SUPER_TABLE:
      dropEntry.type = -TSDB_SUPER_TABLE;
      ops = superOps;
      nOps = sizeof(superOps) / sizeof(superOps[0]);
      break;
    default:
      metaError("vgId:%d, metaDropOrphanedEntry: unsupported type %d for uid %" PRId64, vgId, pOldEntry->type, uid);
      return TSDB_CODE_INVALID_PARA;
  }

  // For child tables, fetch the parent STB (may be absent if STB was already dropped)
  if (needSuper) {
    metaRLock(pMeta);
    code = metaFetchEntryByUid(pMeta, pOldEntry->ctbEntry.suid, &pSuper);
    metaULock(pMeta);
    if (code != 0) {
      metaDebug("vgId:%d, metaDropOrphanedEntry: parent suid %" PRId64 " not found for orphan uid %" PRId64 " since %s",
                vgId, pOldEntry->ctbEntry.suid, uid, tstrerror(code));
      code = TSDB_CODE_SUCCESS;
      pSuper = NULL;
    }
  }

  int64_t vcColsDropGen = 0;
  SMetaHandleParam param = {
      .pEntry = &dropEntry,
      .pOldEntry = pOldEntry,
      .pSuperEntry = pSuper,
      .pVcColsDropGen = pOldEntry->type == TSDB_SUPER_TABLE && TABLE_IS_VIRTUAL(pOldEntry->flags) ? &vcColsDropGen : NULL,
  };

  // Execute index deletions under write lock  -  all ops EXCEPT META_NAME_IDX
  metaWLock(pMeta);
  for (int32_t i = 0; i < nOps; i++) {
    if (ops[i].table == META_TAG_IDX && pSuper == NULL) continue;
    code = metaTableOpFn[ops[i].table][ops[i].op](pMeta, &param);
    if (code != 0) {
      metaError("vgId:%d, metaDropOrphanedEntry: op[%d] failed for uid %" PRId64 " since %s", vgId, ops[i].table, uid,
                tstrerror(code));
      break;
    }
  }
  metaULock(pMeta);
  if (vcColsDropGen != 0) {
    stStreamVcColsCacheCleanupSuid(vgId, uid, vcColsDropGen);
    stStreamVtResolveCacheCleanupSuid(vgId, uid, vcColsDropGen);
  }

  if (code == 0) {
    // Update stats
    switch (pOldEntry->type) {
      case TSDB_CHILD_TABLE:
        --pMeta->pVnode->config.vndStats.numOfCTables;
        if (pSuper != NULL) {
          metaUpdateStbStats(pMeta, pSuper->uid, -1, 0, -1);
          (void)metaUidCacheClear(pMeta, pSuper->uid);
          (void)metaTbGroupCacheClear(pMeta, pSuper->uid);
        }
        break;
      case TSDB_VIRTUAL_CHILD_TABLE:
        --pMeta->pVnode->config.vndStats.numOfVCTables;
        if (pSuper != NULL) {
          metaUpdateStbStats(pMeta, pSuper->uid, -1, 0, -1);
          (void)metaUidCacheClear(pMeta, pSuper->uid);
          (void)metaTbGroupCacheClear(pMeta, pSuper->uid);
        }
        break;
      case TSDB_VIRTUAL_NORMAL_TABLE:
        --pMeta->pVnode->config.vndStats.numOfVTables;
        break;
      case TSDB_NORMAL_TABLE:
        pMeta->pVnode->config.vndStats.numOfNTables--;
        pMeta->pVnode->config.vndStats.numOfNTimeSeries -= (pOldEntry->ntbEntry.schemaRow.nCols - 1);
        break;
      case TSDB_SUPER_TABLE: {
        pMeta->pVnode->config.vndStats.numOfSTables--;
        int32_t ret = metaStatsCacheDrop(pMeta, uid);
        if (ret < 0) {
          metaError("vgId:%d, metaDropOrphanedEntry: metaStatsCacheDrop failed for uid %" PRId64 " since %s", vgId, uid,
                    tstrerror(ret));
        }
        break;
      }
      default:
        break;
    }

    // Drop tsdb cache for this uid
    if (!TSDB_CACHE_NO(pMeta->pVnode->config) && pMeta->pVnode->pTsdb) {
      int32_t ret = tsdbCacheDropTable(pMeta->pVnode->pTsdb, uid, 0, NULL);
      if (ret < 0) {
        metaWarn("vgId:%d, metaDropOrphanedEntry: tsdbCacheDropTable failed for uid %" PRId64 " since %s", vgId, uid,
                 tstrerror(ret));
      }
    }

    metaInfo("vgId:%d, metaDropOrphanedEntry: cleaned orphan uid %" PRId64 " type %d", vgId, uid, pOldEntry->type);
  }

  metaFetchEntryFree(&pSuper);
  return code;
}

int32_t metaGetChildUidsOfSuperTable(SMeta *pMeta, tb_uid_t suid, SArray **childList) {
  return metaGetChildUidsOfSuperTableTxn(pMeta, suid, 0, false, childList);
}

// Child tables of a super table. Children that are PRE_CREATE in another (or no) batch meta txn are skipped: they
// are not visible yet. Children created by batch meta txn `txnId` itself are included, so that a super table
// change made by that txn reaches them too (their persisted state must stay aligned with the super table).
// includeAllPreCreate: no visibility filter, every child that belongs to the super table. For a caller that removes
// the super table physically: which children belong to it does not depend on who may see them, and a child that was
// created in a txn but is still PRE_CREATE (not vacuumed yet) must go with it, or it outlives its super table as an
// orphan.
int32_t metaGetChildUidsOfSuperTableTxn(SMeta *pMeta, tb_uid_t suid, int64_t txnId, bool includeAllPreCreate,
                                        SArray **childList) {
  int32_t code = TSDB_CODE_SUCCESS;
  void   *key = NULL;
  int32_t keySize = 0;
  int32_t c;

  *childList = taosArrayInit(64, sizeof(tb_uid_t));
  if (*childList == NULL) {
    return terrno;
  }

  TBC *cursor = NULL;
  code = tdbTbcOpen(pMeta->pCtbIdx, &cursor, NULL);
  if (code) {
    taosArrayDestroy(*childList);
    *childList = NULL;
    return code;
  }

  int32_t rc = tdbTbcMoveTo(cursor,
                            &(SCtbIdxKey){
                                .suid = suid,
                                .uid = INT64_MIN,
                            },
                            sizeof(SCtbIdxKey), &c);
  if (rc < 0) {
    tdbTbcClose(cursor);
    return 0;
  }

  for (;;) {
    if (tdbTbcNext(cursor, &key, &keySize, NULL, NULL) < 0) {
      break;
    }

    if (((SCtbIdxKey *)key)->suid < suid) {
      continue;
    } else if (((SCtbIdxKey *)key)->suid > suid) {
      break;
    }

    // batch meta txn: skip PRE_CREATE entries via txn.idx lookup
    if (metaHasPendingTxnEntries(pMeta)) {
      tb_uid_t childUid = ((SCtbIdxKey *)key)->uid;
      void    *pTxnVal = NULL;
      int32_t  txnValLen = 0;
      if (tdbTbGet(pMeta->pTxnIdx, &childUid, sizeof(childUid), &pTxnVal, &txnValLen) == 0) {
        STxnIdxVal txnVal = *(const STxnIdxVal *)pTxnVal;
        int8_t     st = txnVal.txnStatus;
        tdbFree(pTxnVal);
        if (st == META_TXN_PRE_CREATE && !includeAllPreCreate && !(txnId != 0 && txnVal.txnId == txnId)) {
          continue;
        }
        // created and dropped inside one txn: gone for every reader, including that txn itself
        if (st == META_TXN_PRE_CREATE_DROP && !includeAllPreCreate) {
          continue;
        }
      }
    }

    if (taosArrayPush(*childList, &(((SCtbIdxKey *)key)->uid)) == NULL) {
      tdbFreeClear(key);
      tdbTbcClose(cursor);
      taosArrayDestroy(*childList);
      *childList = NULL;
      return terrno;
    }
  }

  tdbTbcClose(cursor);
  tdbFreeClear(key);
  return code;
}

static int32_t metaHandleSuperTableDropImpl(SMeta *pMeta, const SMetaHandleParam *pParam) {
  int32_t           code = TSDB_CODE_SUCCESS;
  const SMetaEntry *pEntry = pParam->pEntry;

  SMetaTableOp ops[] = {
      {META_ENTRY_TABLE, META_TABLE_OP_DELETE},  //
      {META_UID_IDX, META_TABLE_OP_DELETE},      //
      {META_NAME_IDX, META_TABLE_OP_DELETE},     //
      {META_SUID_IDX, META_TABLE_OP_DELETE},     //

      // {META_SCHEMA_TABLE, META_TABLE_OP_UPDATA},  // TODO: here should be insert
  };

  for (int i = 0; i < sizeof(ops) / sizeof(ops[0]); i++) {
    SMetaTableOp *op = &ops[i];

    code = metaTableOpFn[op->table][op->op](pMeta, pParam);
    if (TSDB_CODE_SUCCESS != code) {
      metaErr(TD_VID(pMeta->pVnode), code);
      return code;
    }
  }

  int32_t ret = metaStatsCacheDrop(pMeta, pEntry->uid);
  if (ret < 0) {
    metaErr(TD_VID(pMeta->pVnode), ret);
  }
  return code;
}

static int32_t metaHandleNormalTableUpdateImpl(SMeta *pMeta, const SMetaHandleParam *pParam) {
  int32_t code = TSDB_CODE_SUCCESS;

  const SMetaEntry *pEntry = pParam->pEntry;

  SMetaTableOp ops[] = {
      {META_ENTRY_TABLE, META_TABLE_OP_UPDATA},   //
      {META_SCHEMA_TABLE, META_TABLE_OP_UPDATA},  //
      {META_UID_IDX, META_TABLE_OP_UPDATA},       //
      {META_TTL_IDX, META_TABLE_OP_UPDATA},       //
  };
  for (int32_t i = 0; i < sizeof(ops) / sizeof(ops[0]); i++) {
    SMetaTableOp *op = &ops[i];
    code = metaTableOpFn[op->table][op->op](pMeta, pParam);
    if (code) {
      metaErr(TD_VID(pMeta->pVnode), code);
      return code;
    }
  }
#if 0
  if (metaUpdateChangeTime(pMeta, entry.uid, pAlterTbReq->ctimeMs) < 0) {
    metaError("vgId:%d, failed to update change time:%s uid:%" PRId64, TD_VID(pMeta->pVnode), entry.name, entry.uid);
  }
#endif
  return code;
}

static int32_t metaCheckEntryReferenceVersion(SMeta *pMeta, const SMetaEntry *pEntry) {
  if (!pEntry->hasExpectedRversion) return TSDB_CODE_SUCCESS;
  SMetaEntry *current = NULL;
  int32_t code = metaFetchEntryByUid(pMeta, pEntry->uid, &current);
  if (code == TSDB_CODE_SUCCESS && current->colRef.version != pEntry->expectedRversion) {
    code = TSDB_CODE_VTABLE_REFERENCE_VERSION_CONFLICT;
  }
  metaFetchEntryFree(&current);
  return code;
}

static int32_t metaHandleVirtualNormalTableUpdateImpl(SMeta *pMeta, const SMetaHandleParam *pParam) {
  int32_t code = TSDB_CODE_SUCCESS;

  const SMetaEntry *pEntry = pParam->pEntry;
  TAOS_CHECK_RETURN(metaCheckEntryReferenceVersion(pMeta, pEntry));

  SMetaTableOp ops[] = {
      {META_ENTRY_TABLE, META_TABLE_OP_UPDATA},   //
      {META_SCHEMA_TABLE, META_TABLE_OP_UPDATA},  //
      {META_UID_IDX, META_TABLE_OP_UPDATA},       //
  };
  for (int32_t i = 0; i < sizeof(ops) / sizeof(ops[0]); i++) {
    SMetaTableOp *op = &ops[i];
    code = metaTableOpFn[op->table][op->op](pMeta, pParam);
    if (code) {
      metaErr(TD_VID(pMeta->pVnode), code);
      return code;
    }
  }
#if 0
  if (metaUpdateChangeTime(pMeta, entry.uid, pAlterTbReq->ctimeMs) < 0) {
    metaError("vgId:%d, failed to update change time:%s uid:%" PRId64, TD_VID(pMeta->pVnode), entry.name, entry.uid);
  }
#endif
  return code;
}

static int32_t metaHandleVirtualChildTableUpdateImpl(SMeta *pMeta, const SMetaHandleParam *pParam) {
  int32_t code = TSDB_CODE_SUCCESS;

  const SMetaEntry *pEntry = pParam->pEntry;
  TAOS_CHECK_RETURN(metaCheckEntryReferenceVersion(pMeta, pEntry));
  const SMetaEntry *pOldEntry = pParam->pOldEntry;
  const SMetaEntry *pSuperEntry = pParam->pSuperEntry;

  SMetaTableOp ops[] = {
      {META_ENTRY_TABLE, META_TABLE_OP_UPDATA},  //
      {META_UID_IDX, META_TABLE_OP_UPDATA},      //
      {META_TAG_IDX, META_TABLE_OP_UPDATA},      //
      {META_CHILD_IDX, META_TABLE_OP_UPDATA},    //
  };

  for (int i = 0; i < sizeof(ops) / sizeof(ops[0]); i++) {
    SMetaTableOp *op = &ops[i];
    code = metaTableOpFn[op->table][op->op](pMeta, pParam);
    if (code) {
      metaErr(TD_VID(pMeta->pVnode), code);
      return code;
    }
  }

  if (metaUidCacheClear(pMeta, pSuperEntry->uid) < 0) {
    metaErr(TD_VID(pMeta->pVnode), code);
  }

  // update stable tag filter cache: drop old then add new
  code = metaStableTagFilterCacheUpdateUid(
    pMeta, pOldEntry, pSuperEntry, STABLE_TAG_FILTER_CACHE_DROP_TABLE);
  if (TSDB_CODE_SUCCESS != code) {
    metaErr(TD_VID(pMeta->pVnode), code);
  }
  code = metaStableTagFilterCacheUpdateUid(
    pMeta, pEntry, pSuperEntry, STABLE_TAG_FILTER_CACHE_ADD_TABLE);
  if (TSDB_CODE_SUCCESS != code) {
    metaErr(TD_VID(pMeta->pVnode), code);
  }

  if (metaTbGroupCacheClear(pMeta, pSuperEntry->uid) < 0) {
    metaErr(TD_VID(pMeta->pVnode), code);
  }

  if (metaRefDbsCacheClear(pMeta, pSuperEntry->uid) < 0) {
    metaErr(TD_VID(pMeta->pVnode), code);
  }
  return code;
}

static int32_t metaHandleChildTableUpdateImpl(SMeta *pMeta, const SMetaHandleParam *pParam) {
  int32_t code = TSDB_CODE_SUCCESS;

  const SMetaEntry *pEntry = pParam->pEntry;
  const SMetaEntry *pOldEntry = pParam->pOldEntry;
  const SMetaEntry *pSuperEntry = pParam->pSuperEntry;

  SMetaTableOp ops[] = {
      {META_ENTRY_TABLE, META_TABLE_OP_UPDATA},  //
      {META_UID_IDX, META_TABLE_OP_UPDATA},      //
      {META_TAG_IDX, META_TABLE_OP_UPDATA},      //
      {META_CHILD_IDX, META_TABLE_OP_UPDATA},    //
      {META_TTL_IDX, META_TABLE_OP_UPDATA},      //
  };

  for (int i = 0; i < sizeof(ops) / sizeof(ops[0]); i++) {
    SMetaTableOp *op = &ops[i];
    code = metaTableOpFn[op->table][op->op](pMeta, pParam);
    if (code) {
      metaErr(TD_VID(pMeta->pVnode), code);
      return code;
    }
  }

  if (metaUidCacheClear(pMeta, pSuperEntry->uid) < 0) {
    metaErr(TD_VID(pMeta->pVnode), code);
  }

  // update stable tag filter cache: drop old then add new
  code = metaStableTagFilterCacheUpdateUid(
    pMeta, pOldEntry, pSuperEntry, STABLE_TAG_FILTER_CACHE_DROP_TABLE);
  if (TSDB_CODE_SUCCESS != code) {
    metaErr(TD_VID(pMeta->pVnode), code);
  }
  code = metaStableTagFilterCacheUpdateUid(
    pMeta, pEntry, pSuperEntry, STABLE_TAG_FILTER_CACHE_ADD_TABLE);
  if (TSDB_CODE_SUCCESS != code) {
    metaErr(TD_VID(pMeta->pVnode), code);
  }

  if (metaTbGroupCacheClear(pMeta, pSuperEntry->uid) < 0) {
    metaErr(TD_VID(pMeta->pVnode), code);
  }
  return code;
#if 0
  if (metaUpdateChangeTime(pMeta, ctbEntry.uid, pReq->ctimeMs) < 0) {
    metaError("meta/table: failed to update change time:%s uid:%" PRId64, ctbEntry.name, ctbEntry.uid);
  }
#endif
}

static int32_t metaHandleSuperTableUpdateImpl(SMeta *pMeta, SMetaHandleParam *pParam) {
  int32_t code = TSDB_CODE_SUCCESS;

  const SMetaEntry *pEntry = pParam->pEntry;
  const SMetaEntry *pOldEntry = pParam->pOldEntry;

  // Virtual stb: reject a column/tag name that collides with any vchild's own
  // (extension) column/tag BEFORE any mutation. The same conflict is re-checked inside
  // META_SCHEMA_TABLE handling (metaUpdateSuperTableRowSchema /
  // metaUpdateSuperTableTagSchema), but only after META_ENTRY_TABLE has upserted the
  // new schema; a first-attempt rejection thus leaves the stb half-applied, and the
  // mnode-driven retry then sees no schemaRow/schemaTag version diff and skips the
  // in-op check  -  silently succeeding. Pre-checking here keeps the rejection
  // idempotent across retries. All names of the new schema are checked (not only the
  // diff, which is empty on such a retry); existing names are safe to re-check because
  // own-schema creation already forbids names colliding with stb columns/tags. The
  // child entries are fetched exactly once for all names.
  if (TABLE_IS_VIRTUAL(pEntry->flags)) {
    code = metaCheckNewSchemaOwnNameConflicts(pMeta, pEntry);
    if (code) {
      metaErr(TD_VID(pMeta->pVnode), code);
      return code;
    }
  }

  SMetaTableOp ops[] = {
      {META_ENTRY_TABLE, META_TABLE_OP_UPDATA},   //
      {META_UID_IDX, META_TABLE_OP_UPDATA},       //
      {META_SCHEMA_TABLE, META_TABLE_OP_UPDATA},  //
  };

  for (int i = 0; i < sizeof(ops) / sizeof(ops[0]); i++) {
    SMetaTableOp *op = &ops[i];
    code = metaTableOpFn[op->table][op->op](pMeta, pParam);
    if (code) {
      metaErr(TD_VID(pMeta->pVnode), code);
      return code;
    }
  }

  if (TSDB_CODE_SUCCESS == code) {
    metaUpdateStbStats(pMeta, pEntry->uid, 0, pEntry->stbEntry.schemaRow.nCols - pOldEntry->stbEntry.schemaRow.nCols,
                       pEntry->stbEntry.keep);
  }

  return code;
}

static int32_t metaHandleSuperTableUpdate(SMeta *pMeta, const SMetaEntry *pEntry) {
  int32_t code = TSDB_CODE_SUCCESS;

  SMetaEntry *pOldEntry = NULL;

  metaRLock(pMeta);
  code = metaFetchEntryByUid(pMeta, pEntry->uid, &pOldEntry);
  metaULock(pMeta);
  if (code) {
    metaErr(TD_VID(pMeta->pVnode), code);
    return code;
  }

  SMetaHandleParam param = {
      .pEntry = pEntry,
      .pOldEntry = pOldEntry,
  };
  metaWLock(pMeta);
  code = metaHandleSuperTableUpdateImpl(pMeta, &param);
  metaULock(pMeta);
  if (code) {
    metaErr(TD_VID(pMeta->pVnode), code);
    metaFetchEntryFree(&pOldEntry);
    return code;
  }

  int     nCols = pEntry->stbEntry.schemaRow.nCols;
  int     onCols = pOldEntry->stbEntry.schemaRow.nCols;
  int32_t deltaCol = nCols - onCols;
  bool    updStat = deltaCol != 0 && !TABLE_IS_VIRTUAL(pEntry->flags) && !vnodeIsTimeSeriesExcluded(pMeta->pVnode);

  if (!TSDB_CACHE_NO(pMeta->pVnode->config)) {
    STsdb  *pTsdb = pMeta->pVnode->pTsdb;
    SArray *uids = NULL; /*taosArrayInit(8, sizeof(int64_t));
     if (uids == NULL) {
       metaErr(TD_VID(pMeta->pVnode), code);
       metaFetchEntryFree(&pOldEntry);
       return terrno;
       }*/
    if (deltaCol == 1) {
      int16_t cid = pEntry->stbEntry.schemaRow.pSchema[nCols - 1].colId;
      int8_t  col_type = pEntry->stbEntry.schemaRow.pSchema[nCols - 1].type;

      code = metaGetChildUidsOfSuperTable(pMeta, pEntry->uid, &uids);
      if (code) {
        metaErr(TD_VID(pMeta->pVnode), code);
        metaFetchEntryFree(&pOldEntry);
        return code;
      }
      if (pTsdb) {
        TAOS_CHECK_RETURN(tsdbCacheNewSTableColumn(pTsdb, uids, cid, col_type));
      }
    } else if (deltaCol == -1) {
      int16_t cid = -1;
      bool    hasPrimaryKey = false;
      if (onCols >= 2) {
        hasPrimaryKey = (pOldEntry->stbEntry.schemaRow.pSchema[1].flags & COL_IS_KEY) ? true : false;
      }
      for (int i = 0, j = 0; i < nCols && j < onCols; ++i, ++j) {
        if (pEntry->stbEntry.schemaRow.pSchema[i].colId != pOldEntry->stbEntry.schemaRow.pSchema[j].colId) {
          cid = pOldEntry->stbEntry.schemaRow.pSchema[j].colId;
          break;
        }
      }

      if (cid != -1) {
        code = metaGetChildUidsOfSuperTable(pMeta, pEntry->uid, &uids);
        if (code) {
          metaErr(TD_VID(pMeta->pVnode), code);
          metaFetchEntryFree(&pOldEntry);
          return code;
        }
        if (pTsdb) {
          TAOS_CHECK_RETURN(tsdbCacheDropSTableColumn(pTsdb, uids, cid, hasPrimaryKey));
        }
      }
    }
    if (uids) taosArrayDestroy(uids);

    if (pTsdb) {
      tsdbCacheInvalidateSchema(pTsdb, pEntry->uid, -1, pEntry->stbEntry.schemaRow.version);
    }
  }
  if (updStat) {
    int64_t ctbNum = 0;
    int32_t ret = metaGetStbStats(pMeta->pVnode, pEntry->uid, &ctbNum, 0, 0);
    if (ret < 0) {
      metaError("vgId:%d, failed to get stb stats:%s uid:%" PRId64 " since %s", TD_VID(pMeta->pVnode), pEntry->name,
                pEntry->uid, tstrerror(ret));
    }
    pMeta->pVnode->config.vndStats.numOfTimeSeries += (ctbNum * deltaCol);
    if (deltaCol > 0) metaTimeSeriesNotifyCheck(pMeta);
  }
  metaFetchEntryFree(&pOldEntry);
  return code;
}

static int32_t metaHandleChildTableUpdate(SMeta *pMeta, const SMetaEntry *pEntry) {
  int32_t code = TSDB_CODE_SUCCESS;

  SMetaEntry *pOldEntry = NULL;
  SMetaEntry *pSuperEntry = NULL;

  metaRLock(pMeta);
  code = metaFetchEntryByUid(pMeta, pEntry->uid, &pOldEntry);
  metaULock(pMeta);
  if (code) {
    metaErr(TD_VID(pMeta->pVnode), code);
    return code;
  }

  metaRLock(pMeta);
  code = metaFetchEntryByUid(pMeta, pEntry->ctbEntry.suid, &pSuperEntry);
  metaULock(pMeta);
  if (code) {
    metaErr(TD_VID(pMeta->pVnode), code);
    metaFetchEntryFree(&pOldEntry);
    return code;
  }

  SMetaHandleParam param = {
      .pEntry = pEntry,
      .pOldEntry = pOldEntry,
      .pSuperEntry = pSuperEntry,
  };

  metaWLock(pMeta);
  code = metaHandleChildTableUpdateImpl(pMeta, &param);
  metaULock(pMeta);
  if (code) {
    metaErr(TD_VID(pMeta->pVnode), code);
    metaFetchEntryFree(&pOldEntry);
    metaFetchEntryFree(&pSuperEntry);
    return code;
  }

  metaFetchEntryFree(&pOldEntry);
  metaFetchEntryFree(&pSuperEntry);
  return code;
}

static int32_t metaHandleNormalTableUpdate(SMeta *pMeta, const SMetaEntry *pEntry) {
  int32_t     code = TSDB_CODE_SUCCESS;
  SMetaEntry *pOldEntry = NULL;

  // fetch old entry
  metaRLock(pMeta);
  code = metaFetchEntryByUid(pMeta, pEntry->uid, &pOldEntry);
  metaULock(pMeta);
  if (code) {
    metaErr(TD_VID(pMeta->pVnode), code);
    return code;
  }

  // handle update
  SMetaHandleParam param = {
      .pEntry = pEntry,
      .pOldEntry = pOldEntry,
  };
  metaWLock(pMeta);
  code = metaHandleNormalTableUpdateImpl(pMeta, &param);
  metaULock(pMeta);
  if (code) {
    metaErr(TD_VID(pMeta->pVnode), code);
    metaFetchEntryFree(&pOldEntry);
    return code;
  }

  // do other stuff
  if (!TSDB_CACHE_NO(pMeta->pVnode->config) &&
      pEntry->ntbEntry.schemaRow.version != pOldEntry->ntbEntry.schemaRow.version) {
#if 0
    {  // for add column
      int16_t cid = pSchema->pSchema[entry.ntbEntry.schemaRow.nCols - 1].colId;
      int8_t  col_type = pSchema->pSchema[entry.ntbEntry.schemaRow.nCols - 1].type;
      int32_t ret = tsdbCacheNewNTableColumn(pMeta->pVnode->pTsdb, entry.uid, cid, col_type);
      if (ret < 0) {
        terrno = ret;
        goto _err;
      }
    }
    {  // for drop column

      if (!TSDB_CACHE_NO(pMeta->pVnode->config)) {
        int16_t cid = pColumn->colId;

        if (tsdbCacheDropNTableColumn(pMeta->pVnode->pTsdb, entry.uid, cid, hasPrimayKey) != 0) {
          metaError("vgId:%d, failed to drop ntable column:%s uid:%" PRId64, TD_VID(pMeta->pVnode), entry.name,
                    entry.uid);
        }
        tsdbCacheInvalidateSchema(pMeta->pVnode->pTsdb, 0, entry.uid, pSchema->version);
      }
    }
    }
#endif
    if (pMeta->pVnode->pTsdb) {
      tsdbCacheInvalidateSchema(pMeta->pVnode->pTsdb, 0, pEntry->uid, pEntry->ntbEntry.schemaRow.version);
    }
  }
  int32_t deltaCol = pEntry->ntbEntry.schemaRow.nCols - pOldEntry->ntbEntry.schemaRow.nCols;
  pMeta->pVnode->config.vndStats.numOfNTimeSeries += deltaCol;
  if (deltaCol > 0) metaTimeSeriesNotifyCheck(pMeta);
  metaFetchEntryFree(&pOldEntry);
  return code;
}

static int32_t metaHandleVirtualNormalTableUpdate(SMeta *pMeta, const SMetaEntry *pEntry) {
  int32_t     code = TSDB_CODE_SUCCESS;
  SMetaEntry *pOldEntry = NULL;

  // fetch old entry
  metaRLock(pMeta);
  code = metaFetchEntryByUid(pMeta, pEntry->uid, &pOldEntry);
  metaULock(pMeta);
  if (code) {
    metaErr(TD_VID(pMeta->pVnode), code);
    return code;
  }

  // handle update
  SMetaHandleParam param = {
      .pEntry = pEntry,
      .pOldEntry = pOldEntry,
  };
  metaWLock(pMeta);
  code = metaHandleVirtualNormalTableUpdateImpl(pMeta, &param);
  metaULock(pMeta);
  if (code) {
    metaErr(TD_VID(pMeta->pVnode), code);
    metaFetchEntryFree(&pOldEntry);
    return code;
  }

  metaTimeSeriesNotifyCheck(pMeta);
  metaFetchEntryFree(&pOldEntry);
  return code;
}

static int32_t metaHandleVirtualChildTableUpdate(SMeta *pMeta, const SMetaEntry *pEntry) {
  int32_t code = TSDB_CODE_SUCCESS;

  SMetaEntry *pOldEntry = NULL;
  SMetaEntry *pSuperEntry = NULL;

  metaRLock(pMeta);
  code = metaFetchEntryByUid(pMeta, pEntry->uid, &pOldEntry);
  metaULock(pMeta);
  if (code) {
    metaErr(TD_VID(pMeta->pVnode), code);
    return code;
  }

  metaRLock(pMeta);
  code = metaFetchEntryByUid(pMeta, pEntry->ctbEntry.suid, &pSuperEntry);
  metaULock(pMeta);
  if (code) {
    metaErr(TD_VID(pMeta->pVnode), code);
    metaFetchEntryFree(&pOldEntry);
    return code;
  }

  SMetaHandleParam param = {
      .pEntry = pEntry,
      .pOldEntry = pOldEntry,
      .pSuperEntry = pSuperEntry,
  };

  metaWLock(pMeta);
  code = metaHandleVirtualChildTableUpdateImpl(pMeta, &param);
  metaULock(pMeta);
  if (code) {
    metaErr(TD_VID(pMeta->pVnode), code);
    metaFetchEntryFree(&pOldEntry);
    metaFetchEntryFree(&pSuperEntry);
    return code;
  }

  metaFetchEntryFree(&pOldEntry);
  metaFetchEntryFree(&pSuperEntry);
  return code;
}

static int32_t metaHandleSuperTableDrop(SMeta *pMeta, const SMetaEntry *pEntry) {
  int32_t     code = TSDB_CODE_SUCCESS;
  SArray     *childList = NULL;
  SMetaEntry *pOldEntry = NULL;

  metaRLock(pMeta);
  code = metaFetchEntryByUid(pMeta, pEntry->uid, &pOldEntry);
  metaULock(pMeta);
  if (code) {
    metaErr(TD_VID(pMeta->pVnode), code);
    return code;
  }

  // The child enumeration walks pCtbIdx and probes pTxnIdx. The async txn vacuum thread mutates both trees under
  // metaWLock, so an unlocked walk can read a page that is being split/merged/freed: that crashed taosd (SEGV in
  // tdbTbGet from here) and could silently skip children, leaving them behind as orphans of the dropped STB.
  // Hold the read lock for the whole enumeration (no caller holds the meta lock here).
  metaRLock(pMeta);
  code = metaGetChildUidsOfSuperTableTxn(pMeta, pEntry->uid, 0, true, &childList);
  metaULock(pMeta);
  if (code) {
    metaErr(TD_VID(pMeta->pVnode), code);
    metaFetchEntryFree(&pOldEntry);
    return code;
  }

  if (pMeta->pVnode->pTsdb && tsdbCacheDropSubTables(pMeta->pVnode->pTsdb, childList, pEntry->uid) < 0) {
    metaError("vgId:%d, failed to drop stb:%s uid:%" PRId64 " since %s", TD_VID(pMeta->pVnode), pEntry->name,
              pEntry->uid, tstrerror(terrno));
  }

  // loop to drop all child tables
  // Virtual STBs own VCTBs  -  route to the virtual-child handler so that
  // the correct counter (numOfVCTables), B+tree ops, and cache cleanup are used.
  // Hoist both the child type and the handler out of the loop: stbIsVirtual is
  // loop-invariant, so the two conditional expressions need only be evaluated once.
  int32_t childCount = taosArrayGetSize(childList);
  int32_t (*dropChild)(SMeta *, const SMetaEntry *, bool) =
      TABLE_IS_VIRTUAL(pOldEntry->flags) ? metaHandleVirtualChildTableDrop : metaHandleChildTableDrop;
  SMetaEntry childEntry = {.version = pEntry->version,
                           .type = TABLE_IS_VIRTUAL(pOldEntry->flags) ? -TSDB_VIRTUAL_CHILD_TABLE : -TSDB_CHILD_TABLE};
  for (int32_t i = 0; i < childCount; ++i) {
    childEntry.uid = *(tb_uid_t *)TARRAY_GET_ELEM(childList, i);
    code = dropChild(pMeta, &childEntry, true);
    if (code) {
      metaErr(TD_VID(pMeta->pVnode), code);
    }
  }

  // do drop super table
  int64_t vcColsDropGen = 0;
  SMetaHandleParam param = {
      .pEntry = pEntry,
      .pOldEntry = pOldEntry,
      .pVcColsDropGen = TABLE_IS_VIRTUAL(pOldEntry->flags) ? &vcColsDropGen : NULL,
  };
  metaWLock(pMeta);
  code = metaHandleSuperTableDropImpl(pMeta, &param);
  metaULock(pMeta);
  if (vcColsDropGen != 0) {
    stStreamVcColsCacheCleanupSuid(TD_VID(pMeta->pVnode), pOldEntry->uid, vcColsDropGen);
    stStreamVtResolveCacheCleanupSuid(TD_VID(pMeta->pVnode), pOldEntry->uid, vcColsDropGen);
  }
  if (code) {
    metaErr(TD_VID(pMeta->pVnode), code);
    taosArrayDestroy(childList);
    metaFetchEntryFree(&pOldEntry);
    return code;
  }

  // do other stuff
  pMeta->pVnode->config.vndStats.numOfSTables--;

  // free resource and return
  taosArrayDestroy(childList);
  metaFetchEntryFree(&pOldEntry);
  return code;
}

int32_t metaHandleEntry2(SMeta *pMeta, const SMetaEntry *pEntry) {
  int32_t   code = TSDB_CODE_SUCCESS;
  int32_t   vgId = TD_VID(pMeta->pVnode);
  SMetaInfo info = {0};
  int8_t    type = pEntry->type > 0 ? pEntry->type : -pEntry->type;

  if (NULL == pMeta || NULL == pEntry) {
    metaError("%s failed at %s:%d since invalid parameter", __func__, __FILE__, __LINE__);
    return TSDB_CODE_INVALID_PARA;
  }

  if (pEntry->type > 0) {
    bool isExist = false;
    if (TSDB_CODE_SUCCESS == metaGetInfo(pMeta, pEntry->uid, &info, NULL)) {
      isExist = true;
    }

    switch (type) {
      case TSDB_SUPER_TABLE: {
        if (isExist) {
          code = metaHandleSuperTableUpdate(pMeta, pEntry);
        } else {
          code = metaHandleSuperTableCreate(pMeta, pEntry);
        }
        break;
      }
      case TSDB_CHILD_TABLE: {
        if (isExist) {
          code = metaHandleChildTableUpdate(pMeta, pEntry);
        } else {
          code = metaHandleChildTableCreate(pMeta, pEntry);
        }
        break;
      }
      case TSDB_NORMAL_TABLE: {
        if (isExist) {
          code = metaHandleNormalTableUpdate(pMeta, pEntry);
        } else {
          code = metaHandleNormalTableCreate(pMeta, pEntry);
        }
        break;
      }
      case TSDB_VIRTUAL_NORMAL_TABLE: {
        if (isExist) {
          code = metaHandleVirtualNormalTableUpdate(pMeta, pEntry);
        } else {
          code = metaHandleVirtualNormalTableCreate(pMeta, pEntry);
        }
        break;
      }
      case TSDB_VIRTUAL_CHILD_TABLE: {
        if (isExist) {
          code = metaHandleVirtualChildTableUpdate(pMeta, pEntry);
        } else {
          code = metaHandleVirtualChildTableCreate(pMeta, pEntry);
        }
        break;
      }
      default: {
        code = TSDB_CODE_INVALID_PARA;
        break;
      }
    }
  } else {
    switch (type) {
      case TSDB_SUPER_TABLE: {
        code = metaHandleSuperTableDrop(pMeta, pEntry);
        break;
      }
      case TSDB_CHILD_TABLE: {
        code = metaHandleChildTableDrop(pMeta, pEntry, false);
        break;
      }
      case TSDB_NORMAL_TABLE: {
        code = metaHandleNormalTableDrop(pMeta, pEntry);
        break;
      }
      case TSDB_VIRTUAL_NORMAL_TABLE: {
        code = metaHandleVirtualNormalTableDrop(pMeta, pEntry);
        break;
      }
      case TSDB_VIRTUAL_CHILD_TABLE: {
        code = metaHandleVirtualChildTableDrop(pMeta, pEntry, false);
        break;
      }
      default: {
        code = TSDB_CODE_INVALID_PARA;
        break;
      }
    }
  }

  if (TSDB_CODE_SUCCESS == code) {
    pMeta->changed = true;
    // Any create/update/drop of a virtual table entry changes the ins_virtual_child_columns
    // scan result (children, own columns/tags, column references, or tag values). A virtual
    // super table schema change (ALTER ... ADD/DROP/MODIFY COLUMN/TAG) changes the vc_cols
    // output too, because vchild rows are rendered from the parent schema
    // (sysTableUserColsFillOneVirtualTableCols), so bump for it as well. Bump the generation
    // counter so calc-side vc_cols caches are invalidated on the next serve. A virtual child
    // and a virtual super table only change their own super table's rows, so the bump is
    // attributed to that suid; a virtual normal table can be referenced from others and stays
    // vnode-wide.
    // A virtual child drop carries a tombstone entry without its suid, so its
    // invalidation is attributed inside metaHandleVirtualChildTableDrop().
    if (type == TSDB_VIRTUAL_NORMAL_TABLE || (type == TSDB_VIRTUAL_CHILD_TABLE && pEntry->type > 0) ||
        (type == TSDB_SUPER_TABLE && TABLE_IS_VIRTUAL(pEntry->flags))) {
      metaBumpVtableGenForEntry(pMeta, pEntry);
    }
    metaDebug("vgId:%d, index:%" PRId64 ", handle meta entry success, type:%d tb:%s uid:%" PRId64, vgId,
              pEntry->version, pEntry->type, pEntry->type > 0 ? pEntry->name : "", pEntry->uid);
  } else {
    metaErr(vgId, code);
  }
  TAOS_RETURN(code);
}

void metaHandleSyncEntry(SMeta *pMeta, const SMetaEntry *pEntry) {
  int32_t code = TSDB_CODE_SUCCESS;
  code = metaHandleEntry2(pMeta, pEntry);
  if (code) {
    metaErr(TD_VID(pMeta->pVnode), code);
  }
  return;
}
