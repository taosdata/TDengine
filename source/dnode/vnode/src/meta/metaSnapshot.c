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

#include <string.h>
#include "meta.h"
#include "tdataformat.h"

// SMetaSnapReader ========================================
struct SMetaSnapReader {
  SMeta*  pMeta;
  int64_t sver;
  int64_t ever;
  TBC*    pTbc;
  int32_t iLoop;
  // batch meta txn: PRE_ALTER prev-version rescue map.
  // Key = uid, Value = txnOrigVer. Populated at open time by scanning txn.idx for
  // entries with status==META_TXN_PRE_ALTER && 0 <= txnOrigVer < sver. When the
  // walker is about to emit such a uid's row in iLoop 0/1, we first emit the
  // (txnOrigVer, uid) row from pTbDb so the destination keeps the prev-version
  // entry  -  required for vnodeTxnRollbackShadowEntries to correctly restore the
  // pre-ALTER schema on ROLLBACK after an incremental snapshot transfer.
  SHashObj* pPrevVerNeeded;
};

int32_t metaSnapReaderOpen(SMeta* pMeta, int64_t sver, int64_t ever, SMetaSnapReader** ppReader) {
  int32_t          code = 0;
  int32_t          lino;
  int32_t          c = 0;
  SMetaSnapReader* pReader = NULL;

  // alloc
  pReader = (SMetaSnapReader*)taosMemoryCalloc(1, sizeof(*pReader));
  if (pReader == NULL) {
    TSDB_CHECK_CODE(code = terrno, lino, _exit);
  }
  pReader->pMeta = pMeta;
  pReader->sver = sver;
  pReader->ever = ever;

  // batch meta txn: if there are pending transactions, adjust sver to include
  // all entries touched by uncommitted txns so that an incremental snapshot
  // correctly transfers their shadow entries. The replay on destination is
  // idempotent (metaHandleEntry2 routes existing UIDs to Update path).
  {
    SArray* pTxnArr = NULL;
    if (metaScanTxnEntries(pMeta, &pTxnArr) == 0 && pTxnArr != NULL) {
      int32_t nTxn = (int32_t)taosArrayGetSize(pTxnArr);
      if (nTxn > 0) {
        int64_t minTxnVer = INT64_MAX;

        // Find the minimum version among all pending txn entries
        for (int32_t i = 0; i < nTxn; i++) {
          SMetaTxnScanEntry* e = (SMetaTxnScanEntry*)taosArrayGet(pTxnArr, i);
          SMetaInfo          info = {0};
          if (metaGetInfo(pMeta, e->uid, &info, NULL) == TSDB_CODE_SUCCESS) {
            if (info.version < minTxnVer) {
              minTxnVer = info.version;
            }
          }
          // PRE_ALTER: also consider the previous version entry
          if (e->txnStatus == META_TXN_PRE_ALTER && e->txnOrigVer >= 0) {
            if (e->txnOrigVer < minTxnVer) {
              minTxnVer = e->txnOrigVer;
            }
          }
        }

        // Adjust sver to include pending txn entries
        if (minTxnVer < sver && minTxnVer != INT64_MAX) {
          metaInfo("vgId:%d, snap: adjusting sver from %" PRId64 " to %" PRId64 " due to %d pending meta txn entries",
                   TD_VID(pMeta->pVnode), sver, minTxnVer, nTxn);
          sver = minTxnVer;
          pReader->sver = sver;
        }

        // Build PRE_ALTER prev-version rescue map for entries whose prevVer is still
        // below the (possibly adjusted) sver  -  these need explicit injection.
        pReader->pPrevVerNeeded =
            taosHashInit(nTxn, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
        if (pReader->pPrevVerNeeded == NULL) {
          metaWarn("vgId:%d, snap: taosHashInit failed for PRE_ALTER map, skip rescue path", TD_VID(pMeta->pVnode));
        } else {
          for (int32_t i = 0; i < nTxn; i++) {
            SMetaTxnScanEntry* e = (SMetaTxnScanEntry*)taosArrayGet(pTxnArr, i);
            if (e->txnStatus == META_TXN_PRE_ALTER && e->txnOrigVer >= 0 && e->txnOrigVer < sver) {
              int32_t hrc =
                  taosHashPut(pReader->pPrevVerNeeded, &e->uid, sizeof(e->uid), &e->txnOrigVer, sizeof(int64_t));
              if (hrc != 0) {
                metaWarn("vgId:%d, snap: taosHashPut failed for uid:%" PRId64 " rc:%d, skip entry",
                         TD_VID(pMeta->pVnode), e->uid, hrc);
              }
            }
          }
          if (taosHashGetSize(pReader->pPrevVerNeeded) == 0) {
            taosHashCleanup(pReader->pPrevVerNeeded);
            pReader->pPrevVerNeeded = NULL;
          } else {
            metaInfo("vgId:%d, snap: PRE_ALTER prev-ver rescue map built, size:%d sver:%" PRId64, TD_VID(pMeta->pVnode),
                     taosHashGetSize(pReader->pPrevVerNeeded), sver);
          }
        }
      }
      taosArrayDestroy(pTxnArr);
    }
  }

  // impl: open cursor and position at (adjusted) sver
  code = tdbTbcOpen(pMeta->pTbDb, &pReader->pTbc, NULL);
  TSDB_CHECK_CODE(code, lino, _exit);

  code = tdbTbcMoveTo(pReader->pTbc, &(STbDbKey){.version = sver, .uid = INT64_MIN}, sizeof(STbDbKey), &c);
  TSDB_CHECK_CODE(code, lino, _exit);

_exit:
  if (code) {
    metaError("vgId:%d, %s failed at %s:%d since %s", TD_VID(pMeta->pVnode), __func__, __FILE__, lino, tstrerror(code));
    metaSnapReaderClose(&pReader);
    *ppReader = NULL;
  } else {
    metaInfo("vgId:%d, %s success", TD_VID(pMeta->pVnode), __func__);
    *ppReader = pReader;
  }
  return code;
}

void metaSnapReaderClose(SMetaSnapReader** ppReader) {
  if (ppReader && *ppReader) {
    tdbTbcClose((*ppReader)->pTbc);
    if ((*ppReader)->pPrevVerNeeded != NULL) {
      taosHashCleanup((*ppReader)->pPrevVerNeeded);
      (*ppReader)->pPrevVerNeeded = NULL;
    }
    taosMemoryFree(*ppReader);
    *ppReader = NULL;
  }
}

extern int metaDecodeEntryImpl(SDecoder* pCoder, SMetaEntry* pME, bool headerOnly);

static int32_t metaDecodeEntryHeader(void* data, int32_t size, SMetaEntry* entry) {
  SDecoder decoder = {0};
  tDecoderInit(&decoder, (uint8_t*)data, size);

  int32_t code = metaDecodeEntryImpl(&decoder, entry, true);
  if (code) {
    tDecoderClear(&decoder);
    return code;
  }

  tDecoderClear(&decoder);
  return 0;
}

int32_t metaSnapRead(SMetaSnapReader* pReader, uint8_t** ppData) {
  int32_t     code = 0;
  const void* pKey = NULL;
  const void* pData = NULL;
  int32_t     nKey = 0;
  int32_t     nData = 0;
  STbDbKey    key;
  int32_t     c;

  *ppData = NULL;
  while (pReader->iLoop < 2) {
    if (tdbTbcGet(pReader->pTbc, &pKey, &nKey, &pData, &nData) != 0 || ((STbDbKey*)pKey)->version > pReader->ever) {
      pReader->iLoop++;

      // Reopen the cursor to read from the beginning
      tdbTbcClose(pReader->pTbc);
      pReader->pTbc = NULL;
      code = tdbTbcOpen(pReader->pMeta->pTbDb, &pReader->pTbc, NULL);
      if (code) {
        metaError("vgId:%d, %s failed at %s:%d since %s", TD_VID(pReader->pMeta->pVnode), __func__, __FILE__, __LINE__,
                  tstrerror(code));
        goto _exit;
      }

      code = tdbTbcMoveTo(pReader->pTbc, &(STbDbKey){.version = pReader->sver, .uid = INT64_MIN}, sizeof(STbDbKey), &c);
      if (code) {
        metaError("vgId:%d, %s failed at %s:%d since %s", TD_VID(pReader->pMeta->pVnode), __func__, __FILE__, __LINE__,
                  tstrerror(code));
        goto _exit;
      }

      continue;
    }

    // Decode meta entry
    SMetaEntry entry = {0};
    code = metaDecodeEntryHeader((void*)pData, nData, &entry);
    if (code) {
      metaError("vgId:%d, %s failed at %s:%d since %s", TD_VID(pReader->pMeta->pVnode), __func__, __FILE__, __LINE__,
                tstrerror(code));
      goto _exit;
    }

    key = ((STbDbKey*)pKey)[0];
    if (key.version < pReader->sver                                       //
        || (pReader->iLoop == 0 && TABS(entry.type) != TSDB_SUPER_TABLE)  // First loop send super table entry
        || (pReader->iLoop == 1 && TABS(entry.type) == TSDB_SUPER_TABLE)  // Second loop send non-super table entry
    ) {
      if (tdbTbcMoveToNext(pReader->pTbc) != 0) {
        metaTrace("vgId:%d, vnode snapshot meta read data done", TD_VID(pReader->pMeta->pVnode));
      }
      continue;
    }

    if (!pData || !nData) {
      metaError("meta/snap: invalid nData: %" PRId32 " meta snap read failed.", nData);
      code = TSDB_CODE_INVALID_DATA_FMT;
      goto _exit;
    }

    // batch meta txn: PRE_ALTER prev-version rescue.
    // If this uid is in pPrevVerNeeded, emit the (txnOrigVer, uid) row from pTbDb FIRST,
    // WITHOUT advancing the cursor. The next call will re-read this same row and (since the
    // hash entry is removed) fall through to the normal send path.
    // Order matters: prev row must arrive before the PRE_ALTER row so that on the destination
    // side metaHandleEntry2 first creates the entry with the OLD schema and then updates to
    // the new schema, leaving BOTH versions resident in pTbDb (required for ROLLBACK).
    if (pReader->pPrevVerNeeded != NULL) {
      int64_t* pPrev = (int64_t*)taosHashGet(pReader->pPrevVerNeeded, &key.uid, sizeof(key.uid));
      if (pPrev != NULL) {
        int64_t prevVer = *pPrev;
        // Remove FIRST. If remove fails the entry would persist in the map and the
        // next metaSnapRead call would re-read the same cursor position and re-emit the
        // prev-ver row indefinitely (infinite loop). On remove failure skip the rescue
        // entirely and fall through to the normal send path.
        int32_t hrc = taosHashRemove(pReader->pPrevVerNeeded, &key.uid, sizeof(key.uid));
        if (hrc != 0) {
          metaError(
              "vgId:%d, snap: taosHashRemove failed for uid:%" PRId64
              " rc:%d, skip rescue"
              " (orphan entry remains in map; may cause spurious prev-ver injection for later versions of same uid)",
              TD_VID(pReader->pMeta->pVnode), key.uid, hrc);
          // fall through to normal send  -  avoids infinite loop at the cost of missing prev-ver row
        } else {
          void*    pPrevData = NULL;
          int      nPrevData = 0;
          STbDbKey prevKey = {.version = prevVer, .uid = key.uid};
          if (tdbTbGet(pReader->pMeta->pTbDb, &prevKey, sizeof(prevKey), &pPrevData, &nPrevData) == 0 &&
              pPrevData != NULL && nPrevData > 0) {
            *ppData = taosMemoryMalloc(sizeof(SSnapDataHdr) + nPrevData);
            if (*ppData == NULL) {
              tdbFree(pPrevData);
              code = terrno;
              goto _exit;
            }
            SSnapDataHdr* pHdr = (SSnapDataHdr*)(*ppData);
            pHdr->type = SNAP_DATA_META;
            pHdr->size = nPrevData;
            memcpy(pHdr->data, pPrevData, nPrevData);
            tdbFree(pPrevData);

            metaInfo("vgId:%d, snap: emit PRE_ALTER prev-ver row uid:%" PRId64 " prevVer:%" PRId64 " (sver:%" PRId64
                     ") for ROLLBACK safety",
                     TD_VID(pReader->pMeta->pVnode), key.uid, prevVer, pReader->sver);
            // Do NOT advance cursor  -  the current PRE_ALTER row will be re-emitted on next call.
            break;
          }
          if (pPrevData) tdbFree(pPrevData);
          metaError("vgId:%d, snap: PRE_ALTER prev-ver row uid:%" PRId64 " prevVer:%" PRId64
                    " not found in pTbDb (possible vacuum race or txn-index inconsistency);"
                    " ROLLBACK on destination will not restore original schema",
                    TD_VID(pReader->pMeta->pVnode), key.uid, prevVer);
          // fall through to normal send of the current PRE_ALTER row
        }  // end else (taosHashRemove succeeded)
      }
    }

    *ppData = taosMemoryMalloc(sizeof(SSnapDataHdr) + nData);
    if (*ppData == NULL) {
      code = terrno;
      goto _exit;
    }

    SSnapDataHdr* pHdr = (SSnapDataHdr*)(*ppData);
    pHdr->type = SNAP_DATA_META;
    pHdr->size = nData;
    memcpy(pHdr->data, pData, nData);

    metaDebug("vgId:%d, vnode snapshot meta read data, version:%" PRId64 " uid:%" PRId64 " blockLen:%d",
              TD_VID(pReader->pMeta->pVnode), key.version, key.uid, nData);

    if (tdbTbcMoveToNext(pReader->pTbc) != 0) {
      metaTrace("vgId:%d, vnode snapshot meta read data done", TD_VID(pReader->pMeta->pVnode));
    }
    break;
  }

_exit:
  if (code) {
    metaError("vgId:%d, vnode snapshot meta read data failed since %s", TD_VID(pReader->pMeta->pVnode),
              tstrerror(code));
  }
  return code;
}

// SMetaSnapWriter ========================================
struct SMetaSnapWriter {
  SMeta*  pMeta;
  int64_t sver;
  int64_t ever;
};

int32_t metaSnapWriterOpen(SMeta* pMeta, int64_t sver, int64_t ever, SMetaSnapWriter** ppWriter) {
  int32_t          code = 0;
  int32_t          lino;
  SMetaSnapWriter* pWriter;

  // alloc
  pWriter = (SMetaSnapWriter*)taosMemoryCalloc(1, sizeof(*pWriter));
  if (pWriter == NULL) {
    TSDB_CHECK_CODE(code = terrno, lino, _exit);
  }
  pWriter->pMeta = pMeta;
  pWriter->sver = sver;
  pWriter->ever = ever;

  code = metaBegin(pMeta, META_BEGIN_HEAP_NIL);
  TSDB_CHECK_CODE(code, lino, _exit);

_exit:
  if (code) {
    metaError("vgId:%d, %s failed at %s:%d since %s", TD_VID(pMeta->pVnode), __func__, __FILE__, lino, tstrerror(code));
    taosMemoryFree(pWriter);
    *ppWriter = NULL;
  } else {
    metaDebug("vgId:%d, %s success", TD_VID(pMeta->pVnode), __func__);
    *ppWriter = pWriter;
  }
  return code;
}

int32_t metaSnapWriterClose(SMetaSnapWriter** ppWriter, int8_t rollback) {
  int32_t          code = 0;
  SMetaSnapWriter* pWriter = *ppWriter;

  if (rollback) {
    metaInfo("vgId:%d, meta snapshot writer close and rollback start ", TD_VID(pWriter->pMeta->pVnode));
    code = metaAbort(pWriter->pMeta);
    metaInfo("vgId:%d, meta snapshot writer close and rollback finished, code:0x%x", TD_VID(pWriter->pMeta->pVnode),
             code);
    if (code) goto _err;
  } else {
    code = metaCommit(pWriter->pMeta, pWriter->pMeta->txn);
    if (code) goto _err;
    code = metaFinishCommit(pWriter->pMeta, pWriter->pMeta->txn);
    if (code) goto _err;
  }
  taosMemoryFree(pWriter);
  *ppWriter = NULL;

  return code;

_err:
  metaError("vgId:%d, meta snapshot writer close failed since %s", TD_VID(pWriter->pMeta->pVnode), tstrerror(code));
  return code;
}

int32_t metaSnapWrite(SMetaSnapWriter* pWriter, uint8_t* pData, uint32_t nData) {
  int32_t    code = 0;
  int32_t    lino = 0;
  SMeta*     pMeta = pWriter->pMeta;
  SMetaEntry metaEntry = {0};
  SDecoder*  pDecoder = &(SDecoder){0};

  tDecoderInit(pDecoder, pData + sizeof(SSnapDataHdr), nData - sizeof(SSnapDataHdr));
  code = metaDecodeEntry(pDecoder, &metaEntry);
  TSDB_CHECK_CODE(code, lino, _exit);

  (void)metaHandleSyncEntry(pMeta, &metaEntry);

  // Batch-meta-txn: if the snapshot entry carries a pending txn marker (txnId != 0),
  // populate txn.idx so vnodeTxnRebuildFromMeta can reconstruct in-memory txn state
  // on the follower after snapshot apply.  Without this, shadow entries (PRE_CREATE /
  // PRE_ALTER / PRE_DROP) become zombie when COMMIT/ROLLBACK arrives later.
  // Only insert/update entries (type > 0) carry meaningful txn state.
  if (metaEntry.txnId != 0 && metaEntry.type > 0) {
    int64_t txnOrigVer = (metaEntry.txnStatus == META_TXN_PRE_ALTER) ? metaEntry.txnOrigVer : -1;
    TAOS_CHECK_EXIT(metaTxnIdxUpsert(pMeta, metaEntry.uid, metaEntry.txnId, metaEntry.txnStatus, txnOrigVer));
    metaDebug("vgId:%d, snap write: upserted txn.idx uid:%" PRId64 " txnId:%" PRId64 " status:%d",
              TD_VID(pMeta->pVnode), metaEntry.uid, metaEntry.txnId, metaEntry.txnStatus);
    // Persist beginWalIndex into txn.meta (TXN_META_NONE = in-progress marker) if not already present.
    // metaEntry.version is the unified Raft WAL index (same on leader and follower).
    STxnMetaVal existingFinal = {0};
    if (metaTxnMetaGet(pMeta, metaEntry.txnId, &existingFinal) != 0 || existingFinal.beginWalIndex == 0) {
      STxnMetaVal beginVal = {
          .status = existingFinal.status,  // preserve if already COMMITTED/ROLLEDBACK
          .timestamp = existingFinal.timestamp,
          .beginWalIndex = metaEntry.version,
      };
      TAOS_CHECK_EXIT(metaTxnMetaUpsert(pMeta, metaEntry.txnId, &beginVal));
    }
  }

_exit:
  if (code) {
    metaError("vgId:%d, %s failed at %s:%d since %s", TD_VID(pMeta->pVnode), __func__, __FILE__, lino, tstrerror(code));
  }
  tDecoderClear(pDecoder);
  return code;
}

typedef struct STableInfoForChildTable {
  char*           tableName;
  SSchemaWrapper* schemaRow;
  SSchemaWrapper* tagRow;
  SExtSchema*     pExtSchemas;
} STableInfoForChildTable;

static void destroySTableInfoForChildTable(void* data) {
  STableInfoForChildTable* pData = (STableInfoForChildTable*)data;
  taosMemoryFree(pData->tableName);
  tDeleteSchemaWrapper(pData->schemaRow);
  tDeleteSchemaWrapper(pData->tagRow);
  taosMemoryFreeClear(pData->pExtSchemas);
}

static int32_t MoveToSnapShotVersion(SSnapContext* ctx) {
  int32_t code = 0;
  tdbTbcClose((TBC*)ctx->pCur);
  code = tdbTbcOpen(ctx->pMeta->pTbDb, (TBC**)&ctx->pCur, NULL);
  if (code != 0) {
    return TAOS_GET_TERRNO(code);
  }
  STbDbKey key = {.version = ctx->snapVersion, .uid = INT64_MAX};
  int      c = 0;
  code = tdbTbcMoveTo((TBC*)ctx->pCur, &key, sizeof(key), &c);
  if (code != 0) {
    return TAOS_GET_TERRNO(code);
  }
  if (c < 0) {
    if (tdbTbcMoveToPrev((TBC*)ctx->pCur) != 0) {
      metaTrace("vgId:%d, vnode snapshot move to prev failed", TD_VID(ctx->pMeta->pVnode));
    }
  }
  return 0;
}

static int32_t MoveToPosition(SSnapContext* ctx, int64_t ver, int64_t uid) {
  tdbTbcClose((TBC*)ctx->pCur);
  int32_t code = tdbTbcOpen(ctx->pMeta->pTbDb, (TBC**)&ctx->pCur, NULL);
  if (code != 0) {
    return TAOS_GET_TERRNO(code);
  }
  STbDbKey key = {.version = ver, .uid = uid};
  int      c = 0;
  code = tdbTbcMoveTo((TBC*)ctx->pCur, &key, sizeof(key), &c);
  if (code != 0) {
    return TAOS_GET_TERRNO(code);
  }
  return c;
}

static int32_t MoveToFirst(SSnapContext* ctx) {
  tdbTbcClose((TBC*)ctx->pCur);
  int32_t code = tdbTbcOpen(ctx->pMeta->pTbDb, (TBC**)&ctx->pCur, NULL);
  if (code != 0) {
    return TAOS_GET_TERRNO(code);
  }
  code = tdbTbcMoveToFirst((TBC*)ctx->pCur);
  if (code != 0) {
    return TAOS_GET_TERRNO(code);
  }
  return 0;
}

static int32_t saveSuperTableInfoForChildTable(SMetaEntry* me, SHashObj* suidInfo) {
  STableInfoForChildTable* data = (STableInfoForChildTable*)taosHashGet(suidInfo, &me->uid, sizeof(tb_uid_t));
  if (data) {
    return 0;
  }
  int32_t                 code = 0;
  STableInfoForChildTable dataTmp = {0};
  dataTmp.tableName = taosStrdup(me->name);
  if (dataTmp.tableName == NULL) {
    code = terrno;
    goto END;
  }
  dataTmp.schemaRow = tCloneSSchemaWrapper(&me->stbEntry.schemaRow);
  if (dataTmp.schemaRow == NULL) {
    code = TSDB_CODE_OUT_OF_MEMORY;
    goto END;
  }
  // RECORD_RECV_TIME: the hidden receive-time column (always last) must not reach subscribers
  if (HAS_RECV_TIME_COL(dataTmp.schemaRow->pSchema, dataTmp.schemaRow->nCols)) {
    dataTmp.schemaRow->nCols--;
  }
  dataTmp.tagRow = tCloneSSchemaWrapper(&me->stbEntry.schemaTag);
  if (dataTmp.tagRow == NULL) {
    code = TSDB_CODE_OUT_OF_MEMORY;
    goto END;
  }
  if (me->pExtSchemas != NULL) {
    dataTmp.pExtSchemas = taosMemoryMalloc(sizeof(SExtSchema) * me->stbEntry.schemaRow.nCols);
    if (dataTmp.pExtSchemas == NULL) {
      code = TSDB_CODE_OUT_OF_MEMORY;
      goto END;
    }
    memcpy(dataTmp.pExtSchemas, me->pExtSchemas, sizeof(SExtSchema) * me->stbEntry.schemaRow.nCols);
  }
  
  code = taosHashPut(suidInfo, &me->uid, sizeof(tb_uid_t), &dataTmp, sizeof(STableInfoForChildTable));
  if (code != 0) {
    goto END;
  }
  return 0;

END:
  destroySTableInfoForChildTable(&dataTmp);
  return TAOS_GET_TERRNO(code);
}

static bool snapCtxUidMatched(SHashObj* pTbUidHash, uint64_t uid) {
  if (pTbUidHash == NULL) {
    return true;
  }
  return taosHashGet(pTbUidHash, &uid, sizeof(uint64_t)) != NULL;
}

int32_t buildSnapContext(SVnode* pVnode, int64_t snapVersion, int64_t suid, int8_t subType, int8_t withMeta,
                         const SArray* pTbUidList, SSnapContext** ctxRet) {
  int32_t code = 0;
  int32_t lino = 0;
  SDecoder   dc = {0};
  void* pKey = NULL;
  void* pVal = NULL;
  int   vLen = 0, kLen = 0;
  SHashObj* pTbUidHash = NULL;

  if (pTbUidList != NULL) {
    pTbUidHash = taosHashInit(64, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), true, HASH_NO_LOCK);
    if (pTbUidHash == NULL) {
      return terrno;
    }
    int32_t numOfTables = (int32_t)taosArrayGetSize(pTbUidList);
    for (int32_t i = 0; i < numOfTables; ++i) {
      uint64_t* pUid = (uint64_t*)taosArrayGet(pTbUidList, i);
      if (pUid == NULL) {
        continue;
      }
      if (taosHashPut(pTbUidHash, pUid, sizeof(uint64_t), NULL, 0) != 0) {
        taosHashCleanup(pTbUidHash);
        return terrno;
      }
    }
  }

  metaRLock(pVnode->pMeta);
  SSnapContext* ctx = taosMemoryCalloc(1, sizeof(SSnapContext));
  TSDB_CHECK_NULL(ctx, code, lino, END, terrno);
  *ctxRet = ctx;
  ctx->pMeta = pVnode->pMeta;
  ctx->snapVersion = snapVersion;
  ctx->suid = suid;
  ctx->subType = subType;
  ctx->queryMeta = withMeta;
  ctx->withMeta = withMeta;
  ctx->idVersion = taosHashInit(100, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), true, HASH_NO_LOCK);
  TSDB_CHECK_NULL(ctx->idVersion, code, lino, END, terrno);
  ctx->suidInfo = taosHashInit(100, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), true, HASH_NO_LOCK);
  TSDB_CHECK_NULL(ctx->suidInfo, code, lino, END, terrno);
  taosHashSetFreeFp(ctx->suidInfo, destroySTableInfoForChildTable);

  ctx->index = 0;
  ctx->idList = taosArrayInit(100, sizeof(int64_t));
  TSDB_CHECK_NULL(ctx->idList, code, lino, END, terrno);

  metaDebug("tmqsnap init snapVersion:%" PRIi64, ctx->snapVersion);
  code = MoveToFirst(ctx);
  TSDB_CHECK_CODE(code, lino, END);
  while (1) {
    int32_t ret = tdbTbcNext((TBC*)ctx->pCur, &pKey, &kLen, &pVal, &vLen);
    if (ret < 0) break;
    STbDbKey* tmp = (STbDbKey*)pKey;
    if (tmp->version > ctx->snapVersion) break;

    SIdInfo* idData = (SIdInfo*)taosHashGet(ctx->idVersion, &tmp->uid, sizeof(tb_uid_t));
    if (idData) {
      continue;
    }

    // check if table exist for now, need optimize later
    if (tdbTbGet(ctx->pMeta->pUidIdx, &tmp->uid, sizeof(tb_uid_t), NULL, NULL) < 0) {
      continue;
    }

    SMetaEntry me = {0};
    tDecoderInit(&dc, pVal, vLen);
    code = metaDecodeEntry(&dc, &me);
    TSDB_CHECK_CODE(code, lino, END);
    if (ctx->subType == TOPIC_SUB_TYPE__TABLE) {
      if (!((me.uid == ctx->suid && me.type == TSDB_SUPER_TABLE) ||
          (me.ctbEntry.suid == ctx->suid && (me.type == TSDB_CHILD_TABLE || me.type == TSDB_VIRTUAL_CHILD_TABLE)))) {
        tDecoderClear(&dc);
        continue;
      }
      // Only keep child tables in the subscribed table list (e.g. qualified
      // by a tbname like 'f1%' filter); the super table itself is always kept.
      if (me.uid != ctx->suid && !snapCtxUidMatched(pTbUidHash, me.uid)) {
        metaDebug("tmqsnap skip child table name:%s, uid:%" PRIi64 ", not in subscribed table list", me.name, me.uid);
        tDecoderClear(&dc);
        continue;
      }
    }

    TSDB_CHECK_NULL(taosArrayPush(ctx->idList, &tmp->uid), code, lino, END, terrno);
    metaDebug("tmqsnap init idlist name:%s, uid:%" PRIi64, me.name, tmp->uid);
    tDecoderClear(&dc);

    SIdInfo info = {0};
    code = taosHashPut(ctx->idVersion, &tmp->uid, sizeof(tb_uid_t), &info, sizeof(SIdInfo));
    TSDB_CHECK_CODE(code, lino, END);
  }
  taosHashClear(ctx->idVersion);

  code = MoveToSnapShotVersion(ctx);
  TSDB_CHECK_CODE(code, lino, END);

  while (1) {
    int32_t ret = tdbTbcPrev((TBC*)ctx->pCur, &pKey, &kLen, &pVal, &vLen);
    if (ret < 0) break;

    STbDbKey* tmp = (STbDbKey*)pKey;
    SIdInfo*  idData = (SIdInfo*)taosHashGet(ctx->idVersion, &tmp->uid, sizeof(tb_uid_t));
    if (idData) {
      continue;
    }

    SMetaEntry me = {0};
    tDecoderInit(&dc, pVal, vLen);
    code = metaDecodeEntry(&dc, &me);
    TSDB_CHECK_CODE(code, lino, END);

    if (ctx->subType == TOPIC_SUB_TYPE__TABLE) {
      if (!((me.uid == ctx->suid && me.type == TSDB_SUPER_TABLE) ||
          (me.ctbEntry.suid == ctx->suid && (me.type == TSDB_CHILD_TABLE || me.type == TSDB_VIRTUAL_CHILD_TABLE)))) {
        tDecoderClear(&dc);
        continue;
      }
      // Keep the same filtering as the idList collection above.
      if (me.uid != ctx->suid && !snapCtxUidMatched(pTbUidHash, me.uid)) {
        metaDebug("tmqsnap skip child table name:%s, uid:%" PRIi64 ", not in subscribed table list", me.name, me.uid);
        tDecoderClear(&dc);
        continue;
      }
    }

    SIdInfo info = {.version = tmp->version, .index = 0};
    code = taosHashPut(ctx->idVersion, &tmp->uid, sizeof(tb_uid_t), &info, sizeof(SIdInfo));
    TSDB_CHECK_CODE(code, lino, END);

    if ((ctx->subType == TOPIC_SUB_TYPE__DB && me.type == TSDB_SUPER_TABLE) ||
        (ctx->subType == TOPIC_SUB_TYPE__TABLE && me.uid == ctx->suid)) {
      code = saveSuperTableInfoForChildTable(&me, ctx->suidInfo);
      TSDB_CHECK_CODE(code, lino, END);
    }
    tDecoderClear(&dc);

  }

  for (int i = 0; i < taosArrayGetSize(ctx->idList); i++) {
    int64_t* uid = taosArrayGet(ctx->idList, i);
    TSDB_CHECK_NULL(uid, code, lino, END, terrno);
    SIdInfo* idData = (SIdInfo*)taosHashGet(ctx->idVersion, uid, sizeof(int64_t));
    TSDB_CHECK_NULL(idData, code, lino, END, terrno);

    idData->index = i;
    metaDebug("tmqsnap init idVersion uid:%" PRIi64 " version:%" PRIi64 " index:%d", *uid, idData->version, idData->index);
  }

END:
  tdbFree(pKey);
  tdbFree(pVal);
  tDecoderClear(&dc);
  if (pTbUidHash != NULL) {
    taosHashCleanup(pTbUidHash);
  }

  if (ctx != NULL) {
    tdbTbcClose((TBC*)ctx->pCur);
    ctx->pCur = NULL;
  }
  metaULock(pVnode->pMeta);

  if(code != 0) {
    destroySnapContext(ctx);
    *ctxRet = NULL;
    metaError("tmqsnap build snap context failed line:%d since %s", lino, tstrerror(code));
  }
  return code;
}

void destroySnapContext(SSnapContext* ctx) {
  if (ctx == NULL) {
    return;
  }
  taosArrayDestroy(ctx->idList);
  taosHashCleanup(ctx->idVersion);
  taosHashCleanup(ctx->suidInfo);
  taosMemoryFree(ctx);
}

static int32_t buildNormalChildTableInfo(SVCreateTbReq* req, void** pBuf, int32_t* contLen) {
  int32_t            ret = 0;
  SVCreateTbBatchReq reqs = {0};

  reqs.pArray = taosArrayInit(1, sizeof(struct SVCreateTbReq));
  if (NULL == reqs.pArray) {
    ret = TAOS_GET_TERRNO(TSDB_CODE_OUT_OF_MEMORY);
    goto end;
  }
  if (taosArrayPush(reqs.pArray, req) == NULL) {
    ret = TAOS_GET_TERRNO(TSDB_CODE_OUT_OF_MEMORY);
    goto end;
  }
  reqs.nReqs = 1;

  tEncodeSize(tEncodeSVCreateTbBatchReq, &reqs, *contLen, ret);
  if (ret < 0) {
    ret = TAOS_GET_TERRNO(ret);
    goto end;
  }
  *contLen += sizeof(SMsgHead);
  *pBuf = taosMemoryMalloc(*contLen);
  if (NULL == *pBuf) {
    ret = TAOS_GET_TERRNO(TSDB_CODE_OUT_OF_MEMORY);
    goto end;
  }
  SEncoder coder = {0};
  tEncoderInit(&coder, POINTER_SHIFT(*pBuf, sizeof(SMsgHead)), *contLen);
  ret = tEncodeSVCreateTbBatchReq(&coder, &reqs);
  tEncoderClear(&coder);

  if (ret < 0) {
    taosMemoryFreeClear(*pBuf);
    ret = TAOS_GET_TERRNO(ret);
    goto end;
  }

end:
  taosArrayDestroy(reqs.pArray);
  return ret;
}

static int32_t buildSuperTableInfo(SVCreateStbReq* req, void** pBuf, int32_t* contLen) {
  int32_t ret = 0;
  tEncodeSize(tEncodeSVCreateStbReq, req, *contLen, ret);
  if (ret < 0) {
    return TAOS_GET_TERRNO(ret);
  }

  *contLen += sizeof(SMsgHead);
  *pBuf = taosMemoryMalloc(*contLen);
  if (NULL == *pBuf) {
    return TAOS_GET_TERRNO(TSDB_CODE_OUT_OF_MEMORY);
  }

  SEncoder encoder = {0};
  tEncoderInit(&encoder, POINTER_SHIFT(*pBuf, sizeof(SMsgHead)), *contLen);
  ret = tEncodeSVCreateStbReq(&encoder, req);
  tEncoderClear(&encoder);
  if (ret < 0) {
    taosMemoryFreeClear(*pBuf);
    return TAOS_GET_TERRNO(ret);
  }
  return 0;
}

int32_t setForSnapShot(SSnapContext* ctx, int64_t uid) {
  // Restore the meta phase on snapshot reposition. queryMeta is cleared once the
  // handle finishes the meta scan; if the client retries with the original
  // SNAPSHOT_META position after a consumer rebalance (epoch bump), resetting
  // only the scan index without restoring queryMeta would make the executor skip
  // create-table meta delivery and the destination lose child tables.
  ctx->queryMeta = ctx->withMeta;

  if (uid == 0) {
    ctx->index = 0;
    return 0;
  }

  SIdInfo* idInfo = (SIdInfo*)taosHashGet(ctx->idVersion, &uid, sizeof(tb_uid_t));
  if (idInfo == NULL) {
    return terrno;
  }

  ctx->index = idInfo->index;

  return 0;
}

void taosXSetTablePrimaryKey(SSnapContext* ctx, int64_t uid) {
  bool            ret = false;
  SSchemaWrapper* schema = metaGetTableSchema(ctx->pMeta, uid, -1, 1, NULL, 0, false);
  if (schema && schema->nCols >= 2 && schema->pSchema[1].flags & COL_IS_KEY) {
    ret = true;
  }
  tDeleteSchemaWrapper(schema);
  ctx->hasPrimaryKey = ret;
}

bool taosXGetTablePrimaryKey(SSnapContext* ctx) { return ctx->hasPrimaryKey; }

int32_t getTableInfoFromSnapshot(SSnapContext* ctx, void** pBuf, int32_t* contLen, int16_t* type, int64_t* uid) {
  int32_t ret = 0;
  int32_t lino = 0;
  void*   pKey = NULL;
  void*   pVal = NULL;
  int     vLen = 0, kLen = 0;
  SDecoder   dc = {0};
  SArray* tagName = NULL;
  SArray* pTagVals = NULL;

  metaRLock(ctx->pMeta);
  while (1) {
    // Skip create-table meta once the meta phase is finished (queryMeta == 0),
    // consistent with the if (!queryMeta) check in scanoperator.c.
    if (!ctx->queryMeta) {
      goto END;
    }

    if (ctx->index >= taosArrayGetSize(ctx->idList)) {
      metaDebug("tmqsnap get meta end");
      ctx->index = 0;
      ctx->queryMeta = 0;  // change to get data
      goto END;
    }

    int64_t* uidTmp = taosArrayGet(ctx->idList, ctx->index);
    TSDB_CHECK_NULL(uidTmp, ret, lino, END, terrno);
    ctx->index++;
    SIdInfo* idInfo = (SIdInfo*)taosHashGet(ctx->idVersion, uidTmp, sizeof(tb_uid_t));
    TSDB_CHECK_NULL(idInfo, ret, lino, END, terrno);

    *uid = *uidTmp;
    ret = MoveToPosition(ctx, idInfo->version, *uidTmp);
    if (ret == 0) {
      break;
    }
    metaDebug("tmqsnap get meta does not exist uid:%" PRIi64 " version:%" PRIi64, *uid, idInfo->version);
  }

  ret = tdbTbcGet((TBC*)ctx->pCur, (const void**)&pKey, &kLen, (const void**)&pVal, &vLen);
  TSDB_CHECK_CONDITION(ret >= 0, ret, lino, END, TAOS_GET_TERRNO(ret));
  SMetaEntry me = {0};
  tDecoderInit(&dc, pVal, vLen);
  ret = metaDecodeEntry(&dc, &me);
  TSDB_CHECK_CONDITION(ret >= 0, ret, lino, END, TAOS_GET_TERRNO(ret));
  metaDebug("tmqsnap get meta uid:%" PRIi64 " name:%s index:%d", *uid, me.name, ctx->index - 1);

  if ((ctx->subType == TOPIC_SUB_TYPE__DB && me.type == TSDB_SUPER_TABLE) ||
      (ctx->subType == TOPIC_SUB_TYPE__TABLE && me.uid == ctx->suid)) {
    SVCreateStbReq req = {0};
    req.name = me.name;
    req.suid = me.uid;
    req.schemaRow = me.stbEntry.schemaRow;
    req.schemaTag = me.stbEntry.schemaTag;
    req.schemaRow.version = 1;
    req.schemaTag.version = 1;
    req.colCmpr = me.colCmpr;
    // RECORD_RECV_TIME: drop the hidden receive-time column (always last) from the copies sent to the consumer
    if (HAS_RECV_TIME_COL(req.schemaRow.pSchema, req.schemaRow.nCols)) {
      req.schemaRow.nCols--;
      if (req.colCmpr.nCols > req.schemaRow.nCols) req.colCmpr.nCols = req.schemaRow.nCols;
    }
    req.pExtSchemas = me.pExtSchemas;
    req.virtualStb = TABLE_IS_VIRTUAL(me.flags);

    // VST inheritance (BASE ON): carry the persisted parent names + own-column/tag
    // boundaries into the rebuilt create-stb meta, so a consumer bootstrapping from a
    // snapshot reconstructs the inheritance just like the incremental WAL path does.
    // parentSuids are intentionally left zero: they are source-local and the consumer
    // re-resolves parents by name on replay.
    req.numParents = me.stbEntry.numParents;
    req.ownColStart = me.stbEntry.ownColStart;
    req.ownTagStart = me.stbEntry.ownTagStart;
    if (me.stbEntry.numParents > 0 && me.stbEntry.numParents <= TSDB_MAX_VST_PARENTS) {
      memcpy(req.parentStbFNames, me.stbEntry.parentStbFNames,
             sizeof(char) * me.stbEntry.numParents * TSDB_TABLE_FNAME_LEN);
    }

    ret = buildSuperTableInfo(&req, pBuf, contLen);
    *type = TDMT_VND_CREATE_STB;
  } else if ((ctx->subType == TOPIC_SUB_TYPE__DB && (me.type == TSDB_CHILD_TABLE || me.type == TSDB_VIRTUAL_CHILD_TABLE)) ||
             (ctx->subType == TOPIC_SUB_TYPE__TABLE && (me.type == TSDB_CHILD_TABLE || me.type == TSDB_VIRTUAL_CHILD_TABLE) && me.ctbEntry.suid == ctx->suid)) {
    STableInfoForChildTable* data =
        (STableInfoForChildTable*)taosHashGet(ctx->suidInfo, &me.ctbEntry.suid, sizeof(tb_uid_t));
    TSDB_CHECK_NULL(data, ret, lino, END, terrno);

    SVCreateTbReq req = {0};

    req.type = me.type;
    req.name = me.name;
    req.uid = me.uid;
    req.commentLen = -1;
    req.ctb.suid = me.ctbEntry.suid;
    req.ctb.tagNum = data->tagRow->nCols;
    req.ctb.stbName = data->tableName;

    tagName = taosArrayInit(req.ctb.tagNum, TSDB_COL_NAME_LEN);
    TSDB_CHECK_NULL(tagName, ret, lino, END, terrno);
    STag* p = (STag*)me.ctbEntry.pTags;
    if (tTagIsJson(p)) {
      if (p->nTag != 0) {
        SSchema* schema = &data->tagRow->pSchema[0];
        TSDB_CHECK_NULL(taosArrayPush(tagName, schema->name), ret, lino, END, terrno);
      }
    } else {
      ret = tTagToValArray((const STag*)p, &pTagVals);
      TSDB_CHECK_CODE(ret, lino, END);
      int16_t nCols = taosArrayGetSize(pTagVals);
      for (int j = 0; j < nCols; ++j) {
        STagVal* pTagVal = (STagVal*)taosArrayGet(pTagVals, j);
        for (int i = 0; pTagVal && i < data->tagRow->nCols; i++) {
          SSchema* schema = &data->tagRow->pSchema[i];
          if (schema->colId == pTagVal->cid) {
            TSDB_CHECK_NULL(taosArrayPush(tagName, schema->name), ret, lino, END, terrno);
          }
        }
      }
    }
    req.ctb.pTag = me.ctbEntry.pTags;
    req.ctb.tagName = tagName;
    req.colRef = me.colRef;
    req.series = me.series;
    // batch meta txn: propagate txn fields for snapshot replication
    req.txnId = me.txnId;
    req.txnStatus = me.txnStatus;
    if (me.type == TSDB_VIRTUAL_CHILD_TABLE) {
      SMetaEntry *pSuper = NULL;
      int32_t code = metaFetchEntryByUid(ctx->pMeta, me.ctbEntry.suid, &pSuper);
      if (code == 0) {
        for (int i = 0; i < req.colRef.nCols && i < pSuper->stbEntry.schemaRow.nCols; i++) {
          SColRef *p = &req.colRef.pColRef[i];
          if (p->hasRef) {
            SSchema *schema = &pSuper->stbEntry.schemaRow.pSchema[i];
            tstrncpy(p->colName, schema->name, TSDB_COL_NAME_LEN);
          }
        }
      }
      metaFetchEntryFree(&pSuper);
    }
    ret = buildNormalChildTableInfo(&req, pBuf, contLen);
    *type = TDMT_VND_CREATE_TABLE;
  } else if (ctx->subType == TOPIC_SUB_TYPE__DB && (me.type == TSDB_NORMAL_TABLE || me.type == TSDB_VIRTUAL_NORMAL_TABLE)) {
    SVCreateTbReq req = {0};
    req.type = me.type;
    req.name = me.name;
    req.uid = me.uid;
    req.commentLen = -1;
    req.ntb.schemaRow = me.ntbEntry.schemaRow;
    req.colCmpr = me.colCmpr;
    // RECORD_RECV_TIME: drop the hidden receive-time column (always last) from the copies sent to the consumer
    if (me.type == TSDB_NORMAL_TABLE && HAS_RECV_TIME_COL(req.ntb.schemaRow.pSchema, req.ntb.schemaRow.nCols)) {
      req.ntb.schemaRow.nCols--;
      if (req.colCmpr.nCols > req.ntb.schemaRow.nCols) req.colCmpr.nCols = req.ntb.schemaRow.nCols;
    }
    req.pExtSchemas = me.pExtSchemas;
    req.colRef = me.colRef;
    req.series = me.series;
    // batch meta txn: propagate txn fields for snapshot replication
    req.txnId = me.txnId;
    req.txnStatus = me.txnStatus;
    ret = buildNormalChildTableInfo(&req, pBuf, contLen);
    *type = TDMT_VND_CREATE_TABLE;
  } else {
    metaError("meta/snap: invalid topic sub type: %" PRId8 " get meta from snap failed.", ctx->subType);
    ret = TSDB_CODE_SDB_INVALID_TABLE_TYPE;
  }

END:
  tdbTbcClose((TBC*)ctx->pCur);
  ctx->pCur = NULL;
  taosArrayDestroy(pTagVals);
  taosArrayDestroy(tagName);
  tDecoderClear(&dc);
  metaULock(ctx->pMeta);

  if(ret != 0) {
    metaError("tmqsnap get table info from snapshot failed line:%d since %s", lino, tstrerror(ret));
  }
  return ret;
}

int32_t getMetaTableInfoFromSnapshot(SSnapContext* ctx, SMetaTableInfo* result) {
  void* pKey = NULL;
  void* pVal = NULL;
  int   vLen = 0;
  int   kLen = 0;
  int32_t code = 0;
  int32_t lino = 0;
  SDecoder   dc = {0};

  metaRLock(ctx->pMeta);
  while (1) {
    if (ctx->index >= taosArrayGetSize(ctx->idList)) {
      metaDebug("tmqsnap get uid info end");
      goto END;
    }
    int64_t* uidTmp = taosArrayGet(ctx->idList, ctx->index);
    TSDB_CHECK_NULL(uidTmp, code, lino, END, terrno);
    ctx->index++;
    SIdInfo* idInfo = (SIdInfo*)taosHashGet(ctx->idVersion, uidTmp, sizeof(tb_uid_t));
    TSDB_CHECK_NULL(idInfo, code, lino, END, terrno);

    if (MoveToPosition(ctx, idInfo->version, *uidTmp) != 0) {
      metaDebug("tmqsnap getMetaTableInfoFromSnapshot does not exist uid:%" PRIi64 " version:%" PRIi64, *uidTmp,
                idInfo->version);
      continue;
    }
    code = tdbTbcGet((TBC*)ctx->pCur, (const void**)&pKey, &kLen, (const void**)&pVal, &vLen);
    TSDB_CHECK_CODE(code, lino, END);
    SMetaEntry me = {0};
    tDecoderInit(&dc, pVal, vLen);
    code = metaDecodeEntry(&dc, &me);
    TSDB_CHECK_CODE(code, lino, END);
    metaDebug("tmqsnap get uid info uid:%" PRIi64 " name:%s index:%d", me.uid, me.name, ctx->index - 1);

    if ((ctx->subType == TOPIC_SUB_TYPE__DB && me.type == TSDB_CHILD_TABLE) ||
        (ctx->subType == TOPIC_SUB_TYPE__TABLE && me.type == TSDB_CHILD_TABLE && me.ctbEntry.suid == ctx->suid)) {
      STableInfoForChildTable* data =
          (STableInfoForChildTable*)taosHashGet(ctx->suidInfo, &me.ctbEntry.suid, sizeof(tb_uid_t));
      TSDB_CHECK_NULL(data, code, lino, END, terrno);
      result->suid = me.ctbEntry.suid;
      result->schema = tCloneSSchemaWrapper(data->schemaRow);
      if (data->pExtSchemas != NULL) {
        result->pExtSchemas = taosMemoryMalloc(sizeof(SExtSchema) * data->schemaRow->nCols);
        TSDB_CHECK_NULL(result->pExtSchemas, code, lino, END, terrno);
        memcpy(result->pExtSchemas, data->pExtSchemas, sizeof(SExtSchema) * data->schemaRow->nCols);
      }
    } else if (ctx->subType == TOPIC_SUB_TYPE__DB && me.type == TSDB_NORMAL_TABLE) {
      result->suid = 0;
      result->schema = tCloneSSchemaWrapper(&me.ntbEntry.schemaRow);
      // RECORD_RECV_TIME: the hidden receive-time column (always last) must not reach subscribers
      if (result->schema != NULL && HAS_RECV_TIME_COL(result->schema->pSchema, result->schema->nCols)) {
        result->schema->nCols--;
      }
      if (me.pExtSchemas != NULL) {
        result->pExtSchemas = taosMemoryMalloc(sizeof(SExtSchema) * me.ntbEntry.schemaRow.nCols);
        TSDB_CHECK_NULL(result->pExtSchemas, code, lino, END, terrno);
        memcpy(result->pExtSchemas, me.pExtSchemas, sizeof(SExtSchema) * me.ntbEntry.schemaRow.nCols);
      }
    } else {
      metaDebug("tmqsnap get uid continue");
      tDecoderClear(&dc);
      continue;
    }
    result->uid = me.uid;
    tstrncpy(result->tbName, me.name, TSDB_TABLE_NAME_LEN);
    TSDB_CHECK_NULL(result->schema, code, lino, END, TAOS_GET_TERRNO(TSDB_CODE_OUT_OF_MEMORY));
    break;
  }

END:
  tDecoderClear(&dc);
  tdbTbcClose((TBC*)ctx->pCur);
  ctx->pCur = NULL;
  metaULock(ctx->pMeta);

  if (code != 0) {
    metaError("tmqsnap get meta table info from snapshot failed line:%d since %s", lino, tstrerror(code));
  }
  return code;
}

// ============================================================================
// txn.meta snapshot read/write (section 44 lazy COMMIT/ROLLBACK durable transfer)
// ----------------------------------------------------------------------------
// Wire format (per SSnapDataHdr block):
//   uint32_t nEntries;              // number of txn.meta records in block
//   for each entry:
//     int64_t      txnId;
//     int8_t       status;          // ETxnMetaStatus
//     int64_t      timestamp;
//
// All entries are sent as-is (including in-progress TXN_META_NONE records).
// The follower's WAL replay will deliver the COMMIT/ROLLBACK messages that
// finalize any in-progress entries.
// ============================================================================

#define META_SNAP_TXN_META_ENTRY_SIZE \
  (sizeof(int64_t) + sizeof(int8_t) + sizeof(int64_t))  // txnId+status+ts = 17B

int32_t metaSnapTxnMetaRead(SMeta* pMeta, uint8_t** ppData) {
  int32_t code = 0;
  SArray* pResult = NULL;
  *ppData = NULL;

  code = metaScanTxnMetaEntries(pMeta, &pResult);
  if (code != 0) {
    metaError("vgId:%d, metaSnapTxnMetaRead scan failed since %s", TD_VID(pMeta->pVnode), tstrerror(code));
    return code;
  }

  uint32_t nEntries = pResult ? (uint32_t)taosArrayGetSize(pResult) : 0;
  if (nEntries == 0) {
    if (pResult) taosArrayDestroy(pResult);
    return 0;  // *ppData remains NULL  ->  caller treats as "stream done"
  }

  uint32_t bodyLen = sizeof(uint32_t) + nEntries * META_SNAP_TXN_META_ENTRY_SIZE;
  uint8_t* pBuf = taosMemoryMalloc(sizeof(SSnapDataHdr) + bodyLen);
  if (pBuf == NULL) {
    taosArrayDestroy(pResult);
    return terrno;
  }

  SSnapDataHdr* pHdr = (SSnapDataHdr*)pBuf;
  pHdr->type = SNAP_DATA_TXN_META;
  pHdr->size = (int64_t)bodyLen;

  uint8_t* pCur = pHdr->data;
  memcpy(pCur, &nEntries, sizeof(uint32_t));
  pCur += sizeof(uint32_t);

  for (uint32_t i = 0; i < nEntries; i++) {
    // metaScanTxnMetaEntries packs: { int64_t txnId; STxnMetaVal val; }
    struct {
      int64_t      txnId;
      STxnMetaVal val;
    } *pE = taosArrayGet(pResult, i);

    memcpy(pCur, &pE->txnId, sizeof(int64_t));
    pCur += sizeof(int64_t);
    *pCur = (uint8_t)pE->val.status;
    pCur += sizeof(int8_t);
    memcpy(pCur, &pE->val.timestamp, sizeof(int64_t));
    pCur += sizeof(int64_t);
  }

  taosArrayDestroy(pResult);
  *ppData = pBuf;
  metaInfo("vgId:%d, snap txn.meta read %u entries (bodyLen:%u)",
           TD_VID(pMeta->pVnode), nEntries, bodyLen);
  return 0;
}

int32_t metaSnapTxnMetaWrite(SMeta* pMeta, uint8_t* pData, uint32_t nData) {
  if (pData == NULL || nData < sizeof(SSnapDataHdr) + sizeof(uint32_t)) {
    metaError("vgId:%d, metaSnapTxnMetaWrite invalid input nData:%u", TD_VID(pMeta->pVnode), nData);
    return TSDB_CODE_INVALID_DATA_FMT;
  }

  SSnapDataHdr* pHdr = (SSnapDataHdr*)pData;
  if (pHdr->type != SNAP_DATA_TXN_META) {
    metaError("vgId:%d, metaSnapTxnMetaWrite type mismatch:%d", TD_VID(pMeta->pVnode), pHdr->type);
    return TSDB_CODE_INVALID_DATA_FMT;
  }

  if (pHdr->size < (int64_t)sizeof(uint32_t) ||
      pHdr->size > (int64_t)(nData - sizeof(SSnapDataHdr))) {  // bound payload by transport
    metaError("vgId:%d, metaSnapTxnMetaWrite size mismatch hdr->size:%" PRId64 " nData:%u",
              TD_VID(pMeta->pVnode), (int64_t)pHdr->size, nData);
    return TSDB_CODE_INVALID_DATA_FMT;
  }

  uint8_t* pCur = pHdr->data;
  uint8_t* pEnd = pHdr->data + pHdr->size;
  uint32_t nEntries = 0;
  memcpy(&nEntries, pCur, sizeof(uint32_t));
  pCur += sizeof(uint32_t);

  if ((uint64_t)nEntries * META_SNAP_TXN_META_ENTRY_SIZE != (uint64_t)(pEnd - pCur)) {
    metaError("vgId:%d, metaSnapTxnMetaWrite entry-count mismatch nEntries:%u remaining:%lld",
              TD_VID(pMeta->pVnode), nEntries, (long long)(pEnd - pCur));
    return TSDB_CODE_INVALID_DATA_FMT;
  }

  // The caller (vnodeSnapshot.c) owns the surrounding meta txn (opened by
  // SMetaSnapWriter for the META stage, still in flight when SNAP_DATA_TXN_META arrives,
  // committed by metaSnapWriterClose). We piggy-back on that txn so our
  // upserts atomically land with the snapshot's meta-entry writes.
  // If a SNAP_DATA_TXN_META block arrives without any prior META block (no shadow
  // entries on source), pMeta->txn may be NULL  -  open a private one.
  bool    ownTxn = (pMeta->txn == NULL);
  int32_t code = 0;
  if (ownTxn) {
    code = metaBegin(pMeta, META_BEGIN_HEAP_NIL);
    if (code != 0) {
      metaError("vgId:%d, metaSnapTxnMetaWrite metaBegin failed since %s",
                TD_VID(pMeta->pVnode), tstrerror(code));
      return code;
    }
  }

  uint32_t applied = 0;
  for (uint32_t i = 0; i < nEntries; i++) {
    int64_t txnId = 0;
    memcpy(&txnId, pCur, sizeof(int64_t));
    pCur += sizeof(int64_t);
    STxnMetaVal val = {0};
    val.status = (int8_t)*pCur;
    pCur += sizeof(int8_t);
    memcpy(&val.timestamp, pCur, sizeof(int64_t));
    pCur += sizeof(int64_t);

    if (txnId == 0) {
      metaError("vgId:%d, metaSnapTxnMetaWrite reject entry with txnId=0", TD_VID(pMeta->pVnode));
      code = TSDB_CODE_INVALID_DATA_FMT;
      goto _abort;
    }

    code = metaTxnMetaUpsert(pMeta, txnId, &val);
    if (code != 0) {
      metaError("vgId:%d, metaSnapTxnMetaWrite upsert failed txnId:%" PRId64 " since %s",
                TD_VID(pMeta->pVnode), txnId, tstrerror(code));
      goto _abort;
    }
    applied++;
  }

  if (ownTxn) {
    code = metaCommit(pMeta, pMeta->txn);
    if (code == 0) code = metaFinishCommit(pMeta, pMeta->txn);
    if (code != 0) {
      metaError("vgId:%d, metaSnapTxnMetaWrite commit failed since %s",
                TD_VID(pMeta->pVnode), tstrerror(code));
      return code;
    }
  }

  metaInfo("vgId:%d, snap txn_final write applied %u/%u entries (ownTxn=%d)",
           TD_VID(pMeta->pVnode), applied, nEntries, (int)ownTxn);
  return 0;

_abort:
  if (ownTxn) (void)metaAbort(pMeta);
  return code;
}
