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

#include "dmRepair.h"
#include "meta.h"
#include "tdTestSeam.h"
#include "thash.h"
#include "vnd.h"

#ifndef NO_UNALIGNED_ACCESS
#define TDB_KEY_ALIGN(k1, k2, kType)
#else
#define TDB_KEY_ALIGN(k1, k2, kType)   \
  kType _k1, _k2;                      \
  if (((uintptr_t)(k1) & 7)) {         \
    memcpy(&_k1, (k1), sizeof(kType)); \
    (k1) = &_k1;                       \
  }                                    \
  if (((uintptr_t)(k2) & 7)) {         \
    memcpy(&_k2, (k2), sizeof(kType)); \
    (k2) = &_k2;                       \
  }
#endif

static int tbDbKeyCmpr(const void *pKey1, int kLen1, const void *pKey2, int kLen2);
static int skmDbKeyCmpr(const void *pKey1, int kLen1, const void *pKey2, int kLen2);
static int ctbIdxKeyCmpr(const void *pKey1, int kLen1, const void *pKey2, int kLen2);
int        tagIdxKeyCmpr(const void *pKey1, int kLen1, const void *pKey2, int kLen2);
static int uidIdxKeyCmpr(const void *pKey1, int kLen1, const void *pKey2, int kLen2);
static int smaIdxKeyCmpr(const void *pKey1, int kLen1, const void *pKey2, int kLen2);
static int taskIdxKeyCmpr(const void *pKey1, int kLen1, const void *pKey2, int kLen2);

static int btimeIdxCmpr(const void *pKey1, int kLen1, const void *pKey2, int kLen2);
static int ncolIdxCmpr(const void *pKey1, int kLen1, const void *pKey2, int kLen2);

static void metaInitLock(SMeta *pMeta) {
  TdThreadRwlockAttr attr;
  (void)taosThreadRwlockAttrInit(&attr);
  (void)taosThreadRwlockAttrSetKindNP(&attr, PTHREAD_RWLOCK_PREFER_WRITER_NONRECURSIVE_NP);
  (void)taosThreadRwlockInit(&pMeta->lock, &attr);
  (void)taosThreadRwlockAttrDestroy(&attr);
  return;
}
static void metaDestroyLock(SMeta *pMeta) { (void)taosThreadRwlockDestroy(&pMeta->lock); }

static void metaCleanup(SMeta **ppMeta);

static void doScan(SMeta *pMeta) {
  TBC    *cursor = NULL;
  int32_t code;

  // open file to write
  char path[TSDB_PATH_LEN] = {0};
  snprintf(path, TSDB_PATH_LEN - 1, "%s%s", pMeta->path, TD_DIRSEP "scan.txt");
  TdFilePtr fp = taosOpenFile(path, TD_FILE_CREATE | TD_FILE_WRITE | TD_FILE_TRUNC);
  if (fp == NULL) {
    metaError("failed to open file:%s, reason:%s", path, tstrerror(terrno));
    return;
  }

  code = tdbTbcOpen(pMeta->pTbDb, &cursor, NULL);
  if (code) {
    if (taosCloseFile(&fp) != 0) {
      metaError("failed to close file:%s, reason:%s", path, tstrerror(terrno));
    }
    metaError("failed to open table.db cursor, reason:%s", tstrerror(terrno));
    return;
  }

  code = tdbTbcMoveToFirst(cursor);
  if (code) {
    if (taosCloseFile(&fp) != 0) {
      metaError("failed to close file:%s, reason:%s", path, tstrerror(terrno));
    }
    tdbTbcClose(cursor);
    metaError("failed to move to first, reason:%s", tstrerror(terrno));
    return;
  }

  for (;;) {
    const void *pKey;
    int         kLen;
    const void *pVal;
    int         vLen;
    if (tdbTbcGet(cursor, &pKey, &kLen, &pVal, &vLen) < 0) {
      break;
    }

    // decode entry
    SDecoder   dc = {0};
    SMetaEntry me = {0};

    tDecoderInit(&dc, (uint8_t *)pVal, vLen);

    if (metaDecodeEntry(&dc, &me) < 0) {
      metaError("Failed to decode entry, uid:%" PRId64 ", reason:%s", me.uid, tstrerror(terrno));
      tDecoderClear(&dc);
      break;
    }

    // skip deleted entry
    if (tdbTbGet(pMeta->pUidIdx, &me.uid, sizeof(me.uid), NULL, NULL) == 0) {
      // print entry
      char buf[1024] = {0};
      if (me.type == TSDB_SUPER_TABLE) {
        snprintf(buf, sizeof(buf) - 1, "type: super table, version:%" PRId64 " uid: %" PRId64 " name: %s\n", me.version,
                 me.uid, me.name);

      } else if (me.type == TSDB_CHILD_TABLE) {
        snprintf(buf, sizeof(buf) - 1,
                 "type: child table, version:%" PRId64 " uid: %" PRId64 " name: %s suid:%" PRId64 "\n", me.version,
                 me.uid, me.name, me.ctbEntry.suid);
      } else {
        snprintf(buf, sizeof(buf) - 1, "type: normal table, version:%" PRId64 " uid: %" PRId64 " name: %s\n",
                 me.version, me.uid, me.name);
      }

      if (taosWriteFile(fp, buf, strlen(buf)) < 0) {
        metaError("failed to write file:%s, reason:%s", path, tstrerror(terrno));
        tDecoderClear(&dc);
        break;
      }
    }

    tDecoderClear(&dc);

    if (tdbTbcMoveToNext(cursor) < 0) {
      break;
    }
  }

  tdbTbcClose(cursor);

  // close file
  if (taosFsyncFile(fp) < 0) {
    metaError("failed to fsync file:%s, reason:%s", path, tstrerror(terrno));
  }
  if (taosCloseFile(&fp) < 0) {
    metaError("failed to close file:%s, reason:%s", path, tstrerror(terrno));
  }
}

// Identify the on-disk format by directory name, not by the server release
// number: older binaries wrote charset-dependent JSON terms under invert/.
// This directory holds UCS-4 terms and must not reuse those legacy files.
// Only a fully rebuilt and flushed index is renamed to this published name.
#define META_JSON_UCS4_INDEX "invert-ucs4-v1"
#define META_JSON_UCS4_BUILD "invert-ucs4-v1.building"

int metaSaveJsonVarToIdx(SMeta *pMeta, const SMetaEntry *pEntry);

// Rebuild from authoritative tag metadata rather than decoding legacy index
// terms, whose original server charset may no longer be known. Walk uid.idx to
// select the current table.db version of each live table, not historical entries.
// Any failure aborts publication: skipping a table would silently lose matches.
static int32_t metaRebuildJsonIndex(SMeta *pMeta) {
  TBC *cursor = NULL;
  int32_t code = tdbTbcOpen(pMeta->pUidIdx, &cursor, NULL);
  if (code != 0) return code;
  code = tdbTbcMoveToFirst(cursor);
  while (code == 0 && tdbTbcIsValid(cursor)) {
    const void *key = NULL;
    const void *value = NULL;
    int keyLen = 0, valueLen = 0;
    code = tdbTbcGet(cursor, &key, &keyLen, &value, &valueLen);
    if (code != 0) {
      metaError("vgId:%d JSON index rebuild failed reading uid index, reason:%s", TD_VID(pMeta->pVnode), tstrerror(code));
      break;
    }
    if (keyLen != sizeof(tb_uid_t) || valueLen != sizeof(SUidIdxVal)) {
      code = TSDB_CODE_INVALID_DATA_FMT;
      metaError("vgId:%d JSON index rebuild invalid uid entry, keyLen:%d, valueLen:%d",
                TD_VID(pMeta->pVnode), keyLen, valueLen);
      break;
    }
    SUidIdxVal uidValue = {0};
    STbDbKey tableKey = {0};
    memcpy(&tableKey.uid, key, sizeof(tableKey.uid));
    memcpy(&uidValue, value, sizeof(uidValue));
    tableKey.version = uidValue.version;
    void *entryData = NULL;
    int entryLen = 0;
    code = tdbTbGet(pMeta->pTbDb, &tableKey, sizeof(tableKey), &entryData, &entryLen);
    if (code != 0) {
      metaError("vgId:%d JSON index rebuild failed fetching uid:%" PRId64 ", version:%" PRId64 ", reason:%s",
                TD_VID(pMeta->pVnode), tableKey.uid, tableKey.version, tstrerror(code));
      break;
    }
    SDecoder decoder = {0};
    SMetaEntry entry = {0};
    tDecoderInit(&decoder, entryData, entryLen);
    const char *stage = "decode metadata";
    code = metaDecodeEntry(&decoder, &entry);
    if (code == 0 && (entry.type == TSDB_CHILD_TABLE || entry.type == TSDB_VIRTUAL_CHILD_TABLE) &&
        entry.ctbEntry.pTags != NULL && tTagIsJson(entry.ctbEntry.pTags)) {
      stage = "index JSON tags";
      code = metaSaveJsonVarToIdx(pMeta, &entry);
    }
    tDecoderClear(&decoder);
    tdbFree(entryData);
    if (code != 0) {
      metaError("vgId:%d JSON index rebuild failed to %s, uid:%" PRId64 ", version:%" PRId64 ", reason:%s",
                TD_VID(pMeta->pVnode), stage, tableKey.uid, tableKey.version, tstrerror(code));
      break;
    }
    code = tdbTbcMoveToNext(cursor);
  }
  tdbTbcClose(cursor);
  return code;
}

static int32_t metaSyncIndexDirectory(const char *path) {
#ifndef WINDOWS
  TdFilePtr directory = taosOpenFile(path, TD_FILE_READ);
  if (directory == NULL) return terrno;
  int32_t code = taosFsyncFile(directory);
  int32_t closeCode = taosCloseFile(&directory);
  return code != 0 ? code : closeCode;
#else
  // No directory flush is implemented here on Windows. Process-interruption
  // recovery follows the same directory states, but this is not a power-loss
  // durability barrier equivalent to the POSIX path above.
  return TSDB_CODE_SUCCESS;
#endif
}

// Called during meta open, before the vnode serves requests. Startup states:
// - Published directory present: load it; rebuild only on confirmed corruption.
// - Published directory absent: initialize/rebuild from metadata. This covers a
//   new vnode, a legacy invert/ index, and interruption before publication.
// - .building and .corrupt are never opened for queries. Discard .building and
//   restart the rebuild; .corrupt is retained only for diagnosis.
// There is no separate release-version check or migration-complete marker.
static int32_t metaOpenJsonIndex(SMeta *pMeta) {
  char finalPath[TSDB_PATH_LEN] = {0};
  char buildPath[TSDB_PATH_LEN] = {0};
  char corruptPath[TSDB_PATH_LEN] = {0};
  snprintf(finalPath, sizeof(finalPath), "%s/%s", pMeta->path, META_JSON_UCS4_INDEX);
  snprintf(buildPath, sizeof(buildPath), "%s/%s", pMeta->path, META_JSON_UCS4_BUILD);
  snprintf(corruptPath, sizeof(corruptPath), "%s/%s.corrupt", pMeta->path, META_JSON_UCS4_INDEX);
  SIndexOpts opts = {.cacheSize = 8 * 1024 * 1024};
  const char *stage = "open published index";
  int32_t code = 0;
  bool replace = taosCheckExistFile(finalPath);
  if (replace) {
    code = indexOpen(&opts, finalPath, (SIndex **)&pMeta->pTagIvtIdx);
    if (code == 0) return 0;
    // I/O, permission and allocation failures do not prove corruption. Preserve
    // them and leave the published directory untouched instead of rebuilding.
    if (code != TSDB_CODE_INDEX_INVALID_FILE) goto _error;
    metaError("vgId:%d JSON index is corrupt, rebuilding from metadata, path:%s", TD_VID(pMeta->pVnode), finalPath);
  }
  // Only published indexes are trusted. If interrupted between the two renames,
  // finalPath is absent and the next startup rebuilds from authoritative metadata.
  // The legacy invert/ directory is retained but is never updated or reused;
  // downgrading cannot safely query it without rebuilding the legacy format.
  stage = "discard interrupted rebuild";
  taosRemoveDir(buildPath);
  if (taosCheckExistFile(buildPath)) { code = TAOS_SYSTEM_ERROR(EIO); goto _error; }
  stage = "create staging index";
  code = taosMkDir(buildPath);
  if (code != 0) goto _error;
  code = indexOpen(&opts, buildPath, (SIndex **)&pMeta->pTagIvtIdx);
  if (code != 0) goto _error;
  metaInfo("vgId:%d rebuilding JSON UCS-4 index before serving requests", TD_VID(pMeta->pVnode));
  stage = "rebuild JSON index";
  code = metaRebuildJsonIndex(pMeta);
  // Closing waits for asynchronous merges and reports their flush failures.
  // Always close, even after a scan failure; never publish on either error.
  int32_t flushCode = indexCloseChecked(pMeta->pTagIvtIdx);
  pMeta->pTagIvtIdx = NULL;
  if (code != 0) goto _error;
  stage = "flush staging index";
  code = flushCode;
  if (code != 0) goto _error;
  code = metaSyncIndexDirectory(buildPath);
  if (code != 0) goto _error;
  if (replace) {
    stage = "quarantine corrupt index";
    // Keep the current corrupt index until its replacement is fully flushed.
    // An older quarantine may be discarded here; finalPath still holds the
    // current failed index until the following rename succeeds.
    taosRemoveDir(corruptPath);
    if (taosCheckExistFile(corruptPath)) { code = TAOS_SYSTEM_ERROR(EIO); goto _error; }
    code = taosRenameDir(finalPath, corruptPath);
    if (code != 0) goto _error;
    code = metaSyncIndexDirectory(pMeta->path);
    if (code != 0) goto _error;
  }
  // Both paths share a parent/filesystem. Interruption after quarantine but
  // before this rename leaves no finalPath, so startup rebuilds from metadata.
  // After this rename, startup loads finalPath normally; it does not restart a
  // rebuild merely because the diagnostic .corrupt directory still exists.
  stage = "publish rebuilt index";
  code = taosRenameDir(buildPath, finalPath);
  if (code != 0) goto _error;
  code = metaSyncIndexDirectory(pMeta->path);
  if (code != 0) goto _error;
  stage = "open rebuilt index";
  code = indexOpen(&opts, finalPath, (SIndex **)&pMeta->pTagIvtIdx);
  if (code != 0) goto _error;
  // Retain quarantined files for diagnosis. They are never used for queries.
  metaInfo("vgId:%d JSON UCS-4 index rebuild complete", TD_VID(pMeta->pVnode));
  return 0;
_error:
  metaError("vgId:%d failed to %s, path:%s, reason:%s", TD_VID(pMeta->pVnode), stage, finalPath, tstrerror(code));
  return code;
}

// resetTmpDir: drop an existing meta.tmp first and open an empty one (the start of a rebuild). metaOpenCompacted() passes
// false: it opens the meta.tmp that a rebuild has just written, to check it.
static int32_t metaOpenInternal(SVnode *pVnode, SMeta **ppMeta, const char *metaDir, int8_t rollback, bool openJsonIndex,
                                bool resetTmpDir) {
  SMeta  *pMeta = NULL;
  int32_t code = 0;
  int32_t lino = 0;
  int32_t offset;
  int32_t pathLen = 0;
  char    path[TSDB_PATH_LEN] = {0};

  // create handle
  vnodeGetPrimaryPath(pVnode, false, path, TSDB_PATH_LEN);
  offset = strlen(path);
  snprintf(path + offset, TSDB_PATH_LEN - offset - 1, "%s%s", TD_DIRSEP, metaDir);

  if (resetTmpDir && strncmp(metaDir, VNODE_META_TMP_DIR, strlen(VNODE_META_TMP_DIR)) == 0) {
    taosRemoveDir(path);
  }

  pathLen = strlen(path) + 1;
  if ((pMeta = taosMemoryCalloc(1, sizeof(*pMeta) + pathLen)) == NULL) {
    TSDB_CHECK_CODE(code = terrno, lino, _exit);
  }

  // Seed the vtable metadata generation with a non-zero value. A reopened vnode
  // gets a fresh (calloc-zeroed) SMeta, but the process-wide vc_cols cache
  // registry survives across close/reopen of the same vgId; if both sides
  // started from 0, a stale cached result could be treated as still valid. The
  // seed is monotonic wall time so it differs across reopen cycles.
  pMeta->vtableGen = taosGetTimestampNs();
  pMeta->vtableGenForAll = pMeta->vtableGen;
  code = taosThreadMutexInit(&pMeta->vtableGenLock, NULL);
  if (code != TSDB_CODE_SUCCESS) {
    taosMemoryFreeClear(pMeta);
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  metaInitLock(pMeta);

  pMeta->path = (char *)&pMeta[1];
  tstrncpy(pMeta->path, path, pathLen);
  int32_t ret = taosRealPath(pMeta->path, NULL, strlen(path) + 1);

  pMeta->pVnode = pVnode;

  // create path if not created yet
  code = taosMkDir(pMeta->path);
  TSDB_CHECK_CODE(code, lino, _exit);

  // open env
  code = tdbOpen(pMeta->path, pVnode->config.szPage, pVnode->config.szCache, &pMeta->pEnv, rollback,
                 &(pVnode->config.tdbEncryptData));
  TSDB_CHECK_CODE(code, lino, _exit);

  // open pTbDb
  code = tdbTbOpen("table.db", sizeof(STbDbKey), -1, tbDbKeyCmpr, pMeta->pEnv, &pMeta->pTbDb, 0);
  TSDB_CHECK_CODE(code, lino, _exit);

  // open pSkmDb
  code = tdbTbOpen("schema.db", sizeof(SSkmDbKey), -1, skmDbKeyCmpr, pMeta->pEnv, &pMeta->pSkmDb, 0);
  TSDB_CHECK_CODE(code, lino, _exit);

  // open pSkmExtDb
  code = tdbTbOpen("schema_ext.db", sizeof(SSkmDbKey), -1, skmDbKeyCmpr, pMeta->pEnv, &pMeta->pSkmExtDb, 0);
  TSDB_CHECK_CODE(code, lino, _exit);

  // open pUidIdx
  code = tdbTbOpen("uid.idx", sizeof(tb_uid_t), sizeof(SUidIdxVal), uidIdxKeyCmpr, pMeta->pEnv, &pMeta->pUidIdx, 0);
  TSDB_CHECK_CODE(code, lino, _exit);

  // open pNameIdx
  code = tdbTbOpen("name.idx", -1, sizeof(tb_uid_t), NULL, pMeta->pEnv, &pMeta->pNameIdx, 0);
  TSDB_CHECK_CODE(code, lino, _exit);

  // open pCtbIdx
  code = tdbTbOpen("ctb.idx", sizeof(SCtbIdxKey), -1, ctbIdxKeyCmpr, pMeta->pEnv, &pMeta->pCtbIdx, 0);
  TSDB_CHECK_CODE(code, lino, _exit);

  // open pSuidIdx
  code = tdbTbOpen("suid.idx", sizeof(tb_uid_t), 0, uidIdxKeyCmpr, pMeta->pEnv, &pMeta->pSuidIdx, 0);
  TSDB_CHECK_CODE(code, lino, _exit);

  code = tdbTbOpen("tag.idx", -1, 0, tagIdxKeyCmpr, pMeta->pEnv, &pMeta->pTagIdx, 0);
  TSDB_CHECK_CODE(code, lino, _exit);

  // open pTtlMgr ("ttlv1.idx")
  char logPrefix[128] = {0};
  (void)snprintf(logPrefix, sizeof(logPrefix), "vgId:%d", TD_VID(pVnode));
  code = ttlMgrOpen(&pMeta->pTtlMgr, pMeta->pEnv, 0, logPrefix, tsTtlFlushThreshold);
  TSDB_CHECK_CODE(code, lino, _exit);

  // open pSmaIdx
  code = tdbTbOpen("sma.idx", sizeof(SSmaIdxKey), 0, smaIdxKeyCmpr, pMeta->pEnv, &pMeta->pSmaIdx, 0);
  TSDB_CHECK_CODE(code, lino, _exit);

  // idx table create time
  code = tdbTbOpen("ctime.idx", sizeof(SBtimeIdxKey), 0, btimeIdxCmpr, pMeta->pEnv, &pMeta->pBtimeIdx, 0);
  TSDB_CHECK_CODE(code, lino, _exit);

  // idx num of col, normal table only
  code = tdbTbOpen("ncol.idx", sizeof(SNcolIdxKey), 0, ncolIdxCmpr, pMeta->pEnv, &pMeta->pNcolIdx, 0);
  TSDB_CHECK_CODE(code, lino, _exit);

  code = tdbTbOpen("stream.task.db", sizeof(int64_t), -1, taskIdxKeyCmpr, pMeta->pEnv, &pMeta->pStreamDb, 0);
  TSDB_CHECK_CODE(code, lino, _exit);

  code = tdbTbOpen("stream.create.idx", sizeof(STbDbKey), 0, tbDbKeyCmpr, pMeta->pEnv, &pMeta->pStreamCreateIdx, 0);
  TSDB_CHECK_CODE(code, lino, _exit);

  // open pTxnIdx  -  small B+ tree tracking pending txn entries (key=uid, value=STxnIdxVal)
  code = tdbTbOpen("txn.idx", sizeof(tb_uid_t), sizeof(STxnIdxVal), uidIdxKeyCmpr, pMeta->pEnv, &pMeta->pTxnIdx, 0);
  TSDB_CHECK_CODE(code, lino, _exit);

  // open pTxnMeta  -  lazy COMMIT/ROLLBACK finalization records (key=txnId, value=STxnMetaVal)
  code = tdbTbOpen("txn.meta", sizeof(int64_t), sizeof(STxnMetaVal), uidIdxKeyCmpr, pMeta->pEnv,
                   &pMeta->pTxnMeta, 0);
  TSDB_CHECK_CODE(code, lino, _exit);

  code = metaCacheOpen(pMeta);
  TSDB_CHECK_CODE(code, lino, _exit);

  pMeta->uidSuidHash = taosHashInit(64, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_ENTRY_LOCK);
  TSDB_CHECK_NULL(pMeta->uidSuidHash, code, lino, _exit, terrno);

  pMeta->uidNameHash = taosHashInit(64, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_ENTRY_LOCK);
  TSDB_CHECK_NULL(pMeta->uidNameHash, code, lino, _exit, terrno);

  pMeta->vtableSuidGen = taosHashInit(16, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), true, HASH_ENTRY_LOCK);
  TSDB_CHECK_NULL(pMeta->vtableSuidGen, code, lino, _exit, terrno);

  if (openJsonIndex) {
    code = metaOpenJsonIndex(pMeta);
    TSDB_CHECK_CODE(code, lino, _exit);
  }

#if 0
  // Do NOT remove this code, it is used to do debug stuff
  doScan(pMeta);
#endif

_exit:
  if (code) {
    metaError("vgId:%d %s failed at %s:%d since %s, path:%s", TD_VID(pVnode), __func__, __FILE__, lino, tstrerror(code),
              path);
    metaCleanup(&pMeta);
    *ppMeta = NULL;
  } else {
    metaDebug("vgId:%d %s success", TD_VID(pVnode), __func__);
    *ppMeta = pMeta;
  }
  TAOS_RETURN(code);
}

int32_t metaOpenImpl(SVnode *pVnode, SMeta **ppMeta, const char *metaDir, int8_t rollback) {
  return metaOpenInternal(pVnode, ppMeta, metaDir, rollback, true, true);
}

void vnodeGetMetaPath(SVnode *pVnode, const char *metaDir, char *fname) {
  vnodeGetPrimaryPath(pVnode, false, fname, TSDB_PATH_LEN);
  int32_t offset = strlen(fname);
  snprintf(fname + offset, TSDB_PATH_LEN - offset - 1, "%s%s", TD_DIRSEP, metaDir);
}

// Open the meta in metaDir and hand it back to the caller. Used by "compact ... meta_only" to make sure the rebuilt
// meta can be read back before it replaces the live one: the caller keeps this SMeta and adopts its storage once the
// directories are swapped, so nothing has to be opened after the old meta is closed. A missing directory is an error
// here (an open would create it and succeed on an empty meta), and nothing in metaDir is removed or reset.
int32_t metaOpenCompacted(SVnode *pVnode, SMeta **ppMeta) {
  char path[TSDB_PATH_LEN] = {0};
  vnodeGetMetaPath(pVnode, VNODE_META_TMP_DIR, path);
  if (!taosCheckExistFile(path)) {
    metaError("vgId:%d, %s failed since meta dir %s is missing", TD_VID(pVnode), __func__, path);
    TAOS_RETURN(TSDB_CODE_FILE_CORRUPTED);
  }

  int32_t code = metaOpenInternal(pVnode, ppMeta, VNODE_META_TMP_DIR, 0, true, false);
  if (code) {
    metaError("vgId:%d, %s failed to open %s since %s", TD_VID(pVnode), __func__, path, tstrerror(code));
    TAOS_RETURN(code);
  }
  return 0;
}

static bool metaShouldForceRepair(SVnode *pVnode, EDmRepairStrategy *pStrategy) {
  if (!dmRepairFlowEnabled()) {
    return false;
  }

  int32_t vgId = TD_VID(pVnode);
  const SRepairMetaVnodeOpt *pOpt = dmRepairGetMetaVnodeOpt(vgId);
  if (pOpt == NULL) {
    return false;
  }

  if (pStrategy != NULL) {
    *pStrategy = pOpt->strategy;
  }
  return true;
}

static int32_t metaCopyDirRecursive(const char *srcDir, const char *dstDir) {
  int32_t code = taosMulMkDir(dstDir);
  if (code != 0) {
    return code;
  }

  TdDirPtr pDir = taosOpenDir(srcDir);
  if (pDir == NULL) {
    return terrno;
  }

  while (true) {
    TdDirEntryPtr pEntry = taosReadDir(pDir);
    if (pEntry == NULL) {
      break;
    }

    char *name = taosGetDirEntryName(pEntry);
    if (name == NULL || strcmp(name, ".") == 0 || strcmp(name, "..") == 0) {
      continue;
    }

    char srcPath[TSDB_PATH_LEN] = {0};
    char dstPath[TSDB_PATH_LEN] = {0};
    snprintf(srcPath, sizeof(srcPath), "%s%s%s", srcDir, TD_DIRSEP, name);
    snprintf(dstPath, sizeof(dstPath), "%s%s%s", dstDir, TD_DIRSEP, name);

    if (taosDirEntryIsDir(pEntry)) {
      code = metaCopyDirRecursive(srcPath, dstPath);
    } else {
      if (taosCopyFile(srcPath, dstPath) < 0) {
        code = terrno != 0 ? terrno : TSDB_CODE_FAILED;
      } else {
        code = 0;
      }
    }

    if (code != 0) {
      (void)taosCloseDir(&pDir);
      return code;
    }
  }

  return taosCloseDir(&pDir);
}

static int32_t metaBuildRepairBackupDir(SVnode *pVnode, char *buf, int32_t bufLen) {
  const char *root = dmRepairHasBackupPath() ? dmRepairBackupPath() : TD_TMP_DIR_PATH;
  const char *sep = root[strlen(root) - 1] == TD_DIRSEP[0] ? "" : TD_DIRSEP;
  time_t      now = (time_t)taosGetTimestampSec();
  struct tm   tmInfo = {0};
  if (taosLocalTime(&now, &tmInfo, NULL, 0, NULL) == NULL) {
    return TSDB_CODE_FAILED;
  }

  char dateBuf[16] = {0};
  if (taosStrfTime(dateBuf, sizeof(dateBuf), "%Y%m%d", &tmInfo) == 0) {
    return TSDB_CODE_FAILED;
  }

  snprintf(buf, bufLen, "%s%staos_backup_%s%svnode%d%smeta", root, sep, dateBuf, TD_DIRSEP, TD_VID(pVnode), TD_DIRSEP);
  return TSDB_CODE_SUCCESS;
}

static int32_t metaBackupCurrentMeta(SVnode *pVnode) {
  char metaDir[TSDB_PATH_LEN] = {0};
  char backupDir[TSDB_PATH_LEN] = {0};

  vnodeGetMetaPath(pVnode, VNODE_META_DIR, metaDir);

  int32_t code = metaBuildRepairBackupDir(pVnode, backupDir, sizeof(backupDir));
  if (code != 0) {
    return code;
  }

  if (taosCheckExistFile(backupDir)) {
    metaError("vgId:%d repair backup dir already exists: %s", TD_VID(pVnode), backupDir);
    return TSDB_CODE_FS_FILE_ALREADY_EXISTS;
  }

  code = metaCopyDirRecursive(metaDir, backupDir);
  if (code != 0) {
    metaError("vgId:%d failed to back up meta from %s to %s, reason:%s", TD_VID(pVnode), metaDir, backupDir,
              tstrerror(code));
    return code;
  }

  metaInfo("vgId:%d backed up meta to %s", TD_VID(pVnode), backupDir);
  return TSDB_CODE_SUCCESS;
}

static void metaResetStatisInfo(SMeta *pMeta) {
  pMeta->pVnode->config.vndStats.numOfSTables = 0;
  pMeta->pVnode->config.vndStats.numOfCTables = 0;
  pMeta->pVnode->config.vndStats.numOfNTables = 0;
  pMeta->pVnode->config.vndStats.numOfVTables = 0;
  pMeta->pVnode->config.vndStats.numOfVCTables = 0;
  pMeta->pVnode->config.vndStats.numOfNTimeSeries = 0;
  pMeta->pVnode->config.vndStats.numOfTimeSeries = 0;
  pMeta->pVnode->config.vndStats.numOfRSMAs = 0;
}

// One-time rebuild of the virtual-table counters for vnodes whose config was
// written before numOfVTables/numOfVCTables were persisted. Iterates uid.idx
// and joins table.db by {version, uid}, the same path metaTbCursorNext uses,
// so table.db rows whose uid was already removed from the index (dropped
// tables) are not counted. The runtime counters track physical presence in
// meta (PRE_CREATE shadows included until vacuumed), so no txn-status
// filtering is applied here; the other counters are left untouched.
int32_t metaRebuildVTableStats(SMeta *pMeta) {
  int32_t code = TSDB_CODE_SUCCESS;
  int64_t nVTables = 0;
  int64_t nVCTables = 0;
  TBC    *cursor = NULL;

  code = tdbTbcOpen(pMeta->pUidIdx, &cursor, NULL);
  if (code) {
    metaError("vgId:%d failed to open uid index cursor, reason:%s", TD_VID(pMeta->pVnode), tstrerror(code));
    return code;
  }

  code = tdbTbcMoveToFirst(cursor);
  if (code) {
    metaError("vgId:%d failed to move to first, reason:%s", TD_VID(pMeta->pVnode), tstrerror(code));
    tdbTbcClose(cursor);
    return code;
  }

  for (;;) {
    const void *pKey;
    int         kLen;
    const void *pVal;
    int         vLen;

    if (tdbTbcGet(cursor, &pKey, &kLen, &pVal, &vLen) < 0) {
      break;
    }

    tb_uid_t    uid = *(tb_uid_t *)pKey;
    SUidIdxVal *pUidIdxVal = (SUidIdxVal *)pVal;
    void       *pEntryVal = NULL;
    int         entryValLen = 0;
    STbDbKey    tbDbKey = {.version = pUidIdxVal->version, .uid = uid};

    code = tdbTbGet(pMeta->pTbDb, &tbDbKey, sizeof(tbDbKey), &pEntryVal, &entryValLen);
    if (code == TSDB_CODE_NOT_FOUND) {
      // The uid index references a table entry that is gone, so this table is already
      // unresolvable through metaGetTableEntryByUid; exclude it and keep counting.
      metaWarn("vgId:%d table entry missing for uid:%" PRId64 ", skipped", TD_VID(pMeta->pVnode), uid);
      code = TSDB_CODE_SUCCESS;
    } else if (code != TSDB_CODE_SUCCESS) {
      metaError("vgId:%d failed to fetch table entry for uid:%" PRId64 ", reason:%s", TD_VID(pMeta->pVnode), uid,
                tstrerror(code));
      break;
    } else {
      SDecoder   dc = {0};
      SMetaEntry me = {0};

      tDecoderInit(&dc, (uint8_t *)pEntryVal, entryValLen);
      int32_t dcode = metaDecodeEntryImpl(&dc, &me, true);
      if (dcode != TSDB_CODE_SUCCESS) {
        code = dcode;
        metaError("vgId:%d failed to decode entry header for uid:%" PRId64 ", reason:%s", TD_VID(pMeta->pVnode), uid,
                  tstrerror(code));
        tDecoderClear(&dc);
        tdbFree(pEntryVal);
        break;
      } else if (me.type == TSDB_VIRTUAL_NORMAL_TABLE) {
        nVTables++;
      } else if (me.type == TSDB_VIRTUAL_CHILD_TABLE) {
        nVCTables++;
      }
      tDecoderClear(&dc);
      tdbFree(pEntryVal);
    }

    code = tdbTbcMoveToNext(cursor);
    if (code) {
      metaError("vgId:%d failed to move to next, reason:%s", TD_VID(pMeta->pVnode), tstrerror(code));
      break;
    }
  }

  tdbTbcClose(cursor);

  if (code == TSDB_CODE_SUCCESS) {
    pMeta->pVnode->config.vndStats.numOfVTables = nVTables;
    pMeta->pVnode->config.vndStats.numOfVCTables = nVCTables;
    metaInfo("vgId:%d rebuilt virtual table stats, vtables:%" PRId64 ", vctables:%" PRId64, TD_VID(pMeta->pVnode),
             nVTables, nVCTables);
  }
  return code;
}

typedef enum {
  E_META_REPAIR_FROM_UID,
  E_META_REPAIR_FROM_REDO,
} EMetaRepairStrategy;

static EMetaRepairStrategy metaGetRepairStrategy(EDmRepairStrategy strategy) {
  if (strategy == DM_REPAIR_STRATEGY_META_FROM_REDO) {
    return E_META_REPAIR_FROM_REDO;
  }

  return E_META_REPAIR_FROM_UID;
}

static int32_t metaForceRepairFromUid(SVnode *pVnode, SMeta *pMeta, SMeta *pNewMeta) {
  int32_t code = TSDB_CODE_SUCCESS;

  // i == 0, scan super table
  // i == 1, scan normal table and child table
  for (int i = 0; i < 2; i++) {
    TBC    *uidCursor = NULL;
    int32_t counter = 0;

    code = tdbTbcOpen(pMeta->pUidIdx, &uidCursor, NULL);
    if (code) {
      metaError("vgId:%d failed to open uid index cursor, reason:%s", TD_VID(pVnode), tstrerror(code));
      return code;
    }

    code = tdbTbcMoveToFirst(uidCursor);
    if (code) {
      metaError("vgId:%d failed to move to first, reason:%s", TD_VID(pVnode), tstrerror(code));
      tdbTbcClose(uidCursor);
      return code;
    }

    for (;;) {
      const void *pKey;
      int         kLen;
      const void *pVal;
      int         vLen;

      if (tdbTbcGet(uidCursor, &pKey, &kLen, &pVal, &vLen) < 0) {
        break;
      }

      tb_uid_t    uid = *(tb_uid_t *)pKey;
      SUidIdxVal *pUidIdxVal = (SUidIdxVal *)pVal;
      if ((i == 0 && (pUidIdxVal->suid && pUidIdxVal->suid == uid))          // super table
          || (i == 1 && (pUidIdxVal->suid == 0 || pUidIdxVal->suid != uid))  // normal table and child table
      ) {
        counter++;
        if (i == 0) {
          metaDebug("vgId:%d counter:%d new meta handle %s table uid:%" PRId64, TD_VID(pVnode), counter, "super", uid);
        } else {
          metaDebug("vgId:%d counter:%d new meta handle %s table uid:%" PRId64, TD_VID(pVnode), counter,
                   pUidIdxVal->suid == 0 ? "normal" : "child", uid);
        }

        // fetch table entry
        void *value = NULL;
        int   valueSize = 0;
        if (tdbTbGet(pMeta->pTbDb,
                     &(STbDbKey){
                         .version = pUidIdxVal->version,
                         .uid = uid,
                     },
                     sizeof(uid), &value, &valueSize) == 0) {
          SDecoder   dc = {0};
          SMetaEntry me = {0};
          tDecoderInit(&dc, value, valueSize);
          if (metaDecodeEntry(&dc, &me) == 0) {
            if (me.type == TSDB_CHILD_TABLE &&
                tdbTbGet(pMeta->pUidIdx, &me.ctbEntry.suid, sizeof(me.ctbEntry.suid), NULL, NULL) != 0) {
              metaError("vgId:%d failed to get super table uid:%" PRId64 " for child table uid:%" PRId64,
                        TD_VID(pVnode), me.ctbEntry.suid, uid);
            } else if (metaHandleEntry2(pNewMeta, &me) != 0) {
              metaError("vgId:%d failed to handle entry, uid:%" PRId64, TD_VID(pVnode), uid);
            }
          }
          tDecoderClear(&dc);
        }
        tdbFree(value);
      }

      code = tdbTbcMoveToNext(uidCursor);
      if (code) {
        metaError("vgId:%d failed to move to next, reason:%s", TD_VID(pVnode), tstrerror(code));
        return code;
      }
    }

    tdbTbcClose(uidCursor);
  }

  return code;
}

static int32_t metaForceRepairFromRedo(SVnode *pVnode, SMeta *pMeta, SMeta *pNewMeta) {
  int32_t code = TSDB_CODE_SUCCESS;

  TBC *cursor = NULL;

  code = tdbTbcOpen(pMeta->pTbDb, &cursor, NULL);
  if (code) {
    metaError("vgId:%d failed to open table.db cursor, reason:%s", TD_VID(pVnode), tstrerror(code));
    return code;
  }

  code = tdbTbcMoveToFirst(cursor);
  if (code) {
    metaError("vgId:%d failed to move to first, reason:%s", TD_VID(pVnode), tstrerror(code));
    tdbTbcClose(cursor);
    return code;
  }

  while (tdbTbcIsValid(cursor)) {
    const void *pKey;
    const void *pVal;
    int kLen, vLen;
    code = tdbTbcGet(cursor, &pKey, &kLen, &pVal, &vLen);
    if (code != 0) break;

    SDecoder dc = {0};
    SMetaEntry me = {0};
    tDecoderInit(&dc, (uint8_t *)pVal, vLen);
    code = metaDecodeEntry(&dc, &me);
    if (code == 0) code = metaHandleEntry2(pNewMeta, &me);
    tDecoderClear(&dc);
    if (code != 0) {
      metaError("vgId:%d redo repair failed to replay metadata entry, reason:%s", TD_VID(pVnode), tstrerror(code));
      break;
    }

    code = tdbTbcMoveToNext(cursor);
    if (code) {
      metaError("vgId:%d failed to move to next, reason:%s", TD_VID(pVnode), tstrerror(code));
      break;
    }
  }

  tdbTbcClose(cursor);
  return code;
}

int32_t metaForceRepairCleanupTmpDir(const char *tmpDir) {
  if (tmpDir == NULL || tmpDir[0] == '\0' || !taosCheckExistFile(tmpDir)) {
    return 0;
  }

  taosRemoveDir(tmpDir);
  return 0;
}

// Expand batch markers from the original table.db before a rebuild discards old versions.
// Already expanded keys survive later rebuilds without replaying dropped children into live indexes.
static int32_t metaCopyStreamCreateKeysImpl(SMeta *src, SMeta *dst, int64_t version, bool expandBatch) {
  TBC     *cursor = NULL;
  STbDbKey start = {.version = version, .uid = INT64_MIN};
  int      cmp = 0;
  int32_t  code = tdbTbcOpen(expandBatch ? src->pTbDb : src->pStreamCreateIdx, &cursor, NULL);
  if (code) return code;
  code = tdbTbcMoveTo(cursor, &start, sizeof(start), &cmp);
  if (!code && cmp > 0) code = tdbTbcMoveToNext(cursor);
  while (!code && tdbTbcIsValid(cursor)) {
    if (atomic_load_8(&src->pVnode->closing)) {
      code = TSDB_CODE_VND_STOPPED;
      break;
    }
    const void *data = NULL;
    int         len = 0;
    code = tdbTbcGet(cursor, &data, &len, NULL, NULL);
    if (code) break;
    STbDbKey key;
    if (len != sizeof(key)) {
      code = TSDB_CODE_FILE_CORRUPTED;
      break;
    }
    memcpy(&key, data, sizeof(key));
    if (expandBatch && key.version != version) break;
    if (!expandBatch && !key.uid) {
      code = metaCopyStreamCreateKeysImpl(src, dst, key.version, true);
    } else {
      code = tdbTbInsert(dst->pStreamCreateIdx, &key, sizeof(key), NULL, 0, dst->txn);
    }
    if (!code) code = tdbTbcMoveToNext(cursor);
  }
  tdbTbcClose(cursor);
  return code;
}

int32_t metaCopyStreamCreateKeys(SMeta *src, SMeta *dst, int64_t minVersion) {
  return metaCopyStreamCreateKeysImpl(src, dst, minVersion, false);
}

static int32_t metaForceRepair(SMeta **ppMeta, EDmRepairStrategy repairStrategy) {
  int32_t code = TSDB_CODE_SUCCESS;
  SMeta  *pNewMeta = NULL;
  SMeta  *pMeta = *ppMeta;
  SVnode *pVnode = pMeta->pVnode;
  bool    cleanupTmpDirOnError = false;
  char    metaDir[TSDB_PATH_LEN] = {0};
  char    metaTempDir[TSDB_PATH_LEN] = {0};
  char    metaBackupDir[TSDB_PATH_LEN] = {0};

  vnodeGetMetaPath(pVnode, VNODE_META_DIR, metaDir);
  vnodeGetMetaPath(pVnode, VNODE_META_TMP_DIR, metaTempDir);
  vnodeGetMetaPath(pVnode, VNODE_META_BACKUP_DIR, metaBackupDir);

  metaInfo("vgId:%d start to generate new meta", TD_VID(pMeta->pVnode));

  code = metaBackupCurrentMeta(pVnode);
  if (code != 0) {
    metaError("vgId:%d failed to back up current meta, reason:%s", TD_VID(pVnode), tstrerror(code));
    return code;
  }
  // Reset statistics info
  metaResetStatisInfo(pMeta);

  // Open a new meta for organization
  code = metaOpenImpl(pMeta->pVnode, &pNewMeta, VNODE_META_TMP_DIR, false);
  if (code) {
    goto _exit;
  }
  cleanupTmpDirOnError = true;

  code = metaBegin(pNewMeta, META_BEGIN_HEAP_NIL);
  if (code) {
    goto _exit;
  }

  EMetaRepairStrategy strategy = metaGetRepairStrategy(repairStrategy);
  if (strategy == E_META_REPAIR_FROM_UID) {
    code = metaForceRepairFromUid(pVnode, pMeta, pNewMeta);
    if (code) {
      metaError("vgId:%d, %s failed at %s:%d since %s", TD_VID(pVnode), __func__, __FILE__, __LINE__, tstrerror(code));
      goto _exit;
    }
  } else if (strategy == E_META_REPAIR_FROM_REDO) {
    code = metaForceRepairFromRedo(pVnode, pMeta, pNewMeta);
    if (code) {
      metaError("vgId:%d, %s failed at %s:%d since %s", TD_VID(pVnode), __func__, __FILE__, __LINE__, tstrerror(code));
      goto _exit;
    }
  }

  // Repair precedes WAL open. Keep all available keys until compaction knows the retention boundary.
  code = metaCopyStreamCreateKeys(pMeta, pNewMeta, INT64_MIN);
  if (code) {
    metaError("vgId:%d failed to preserve stream creates, reason:%s", TD_VID(pVnode), tstrerror(code));
    goto _exit;
  }

  code = metaCommit(pNewMeta, pNewMeta->txn);
  if (code) {
    metaError("vgId:%d failed to commit, reason:%s", TD_VID(pVnode), tstrerror(code));
    goto _exit;
  }

  code = metaFinishCommit(pNewMeta, pNewMeta->txn);
  if (code) {
    metaError("vgId:%d failed to finish commit, reason:%s", TD_VID(pVnode), tstrerror(code));
    goto _exit;
  }

  if ((code = metaBegin(pNewMeta, META_BEGIN_HEAP_NIL)) != 0) {
    metaError("vgId:%d failed to begin new meta, reason:%s", TD_VID(pVnode), tstrerror(code));
    goto _exit;
  }
  if (pNewMeta->pTagIvtIdx == NULL) {
    code = TSDB_CODE_INTERNAL_ERROR;
    metaError("vgId:%d repaired metadata has no JSON index", TD_VID(pVnode));
    goto _exit;
  }
  code = indexCloseChecked(pNewMeta->pTagIvtIdx);
  pNewMeta->pTagIvtIdx = NULL;
  if (code != 0) goto _exit;
  metaClose(&pNewMeta);
  cleanupTmpDirOnError = false;
  metaInfo("vgId:%d finish to generate new meta", TD_VID(pVnode));

  // Commit the new metadata
  metaClose(ppMeta);
  if (taosRenameFile(metaDir, metaBackupDir) != 0) {
    metaError("vgId:%d failed to rename old meta to backup, reason:%s", TD_VID(pVnode), tstrerror(terrno));
    return terrno;
  }

  // rename the new meta to old meta
  if (taosRenameFile(metaTempDir, metaDir) != 0) {
    metaError("vgId:%d failed to rename new meta to old meta, reason:%s", TD_VID(pVnode), tstrerror(terrno));
    return terrno;
  }

  code = metaOpenImpl(pVnode, ppMeta, VNODE_META_DIR, false);
  if (code) {
    metaError("vgId:%d failed to open new meta, reason:%s", TD_VID(pVnode), tstrerror(code));
    return code;
  }

  metaInfo("vgId:%d successfully opened new meta", TD_VID(pVnode));

  return 0;

_exit:
  if (pNewMeta != NULL) {
    metaClose(&pNewMeta);
  }

  if (cleanupTmpDirOnError) {
    int32_t cleanupCode = metaForceRepairCleanupTmpDir(metaTempDir);
    if (cleanupCode != 0) {
      metaError("vgId:%d failed to clean tmp meta dir:%s, reason:%s", TD_VID(pVnode), metaTempDir,
                tstrerror(cleanupCode));
      if (code == 0) {
        code = cleanupCode;
      }
    }
  }

  return code;
}

static int32_t metaRollbackFromRepair(SVnode *pVnode) {
  int32_t code = TSDB_CODE_SUCCESS;
  char    metaDir[TSDB_PATH_LEN] = {0};
  char    metaBackupDir[TSDB_PATH_LEN] = {0};
  char    metaTempDir[TSDB_PATH_LEN] = {0};

  vnodeGetMetaPath(pVnode, VNODE_META_DIR, metaDir);
  vnodeGetMetaPath(pVnode, VNODE_META_BACKUP_DIR, metaBackupDir);
  vnodeGetMetaPath(pVnode, VNODE_META_TMP_DIR, metaTempDir);

  bool metaExists = taosCheckExistFile(metaDir);
  bool metaBackupExists = taosCheckExistFile(metaBackupDir);
  bool metaTempExists = taosCheckExistFile(metaTempDir);

  if ((!metaBackupExists && !metaExists && metaTempExists)     //
      || (metaBackupExists && !metaExists && !metaTempExists)  //
      || (metaBackupExists && metaExists && metaTempExists)    //
  ) {
    metaError("vgId:%d, invalid meta state, please check!", TD_VID(pVnode));
    TAOS_RETURN(TSDB_CODE_FAILED);
  } else if (!metaBackupExists && metaExists && metaTempExists) {
    taosRemoveDir(metaTempDir);
  } else if (metaBackupExists && !metaExists && metaTempExists) {
    code = taosRenameFile(metaTempDir, metaDir);
    if (code) {
      metaError("vgId:%d, %s failed at %s:%d since %s", TD_VID(pVnode), __func__, __FILE__, __LINE__, tstrerror(code));
      TAOS_RETURN(code);
    }
    taosRemoveDir(metaBackupDir);
  } else if (metaBackupExists && metaExists && !metaTempExists) {
    taosRemoveDir(metaBackupDir);
  }
  return code;
}

int32_t metaOpen(SVnode *pVnode, SMeta **ppMeta, int8_t rollback) {
  int32_t code = TSDB_CODE_SUCCESS;

  // Rollback if in the middle stage of a repair mode
  code = metaRollbackFromRepair(pVnode);
  if (code) {
    metaError("vgId:%d, %s failed at %s:%d since %s", TD_VID(pVnode), __func__, __FILE__, __LINE__, tstrerror(code));
    TAOS_RETURN(code);
  }

  // Repair reads the source metadata directly. Its derived index may itself need repair.
  EDmRepairStrategy strategy = DM_REPAIR_STRATEGY_META_FROM_UID;
  bool repair = metaShouldForceRepair(pVnode, &strategy);
  code = metaOpenInternal(pVnode, ppMeta, VNODE_META_DIR, rollback, !repair, true);
  if (code) {
    metaError("vgId:%d, %s failed at %s:%d since %s", TD_VID(pVnode), __func__, __FILE__, __LINE__, tstrerror(code));
    TAOS_RETURN(code);
  }

  // Repair meta data if should
  if (!repair) return TSDB_CODE_SUCCESS;
  code = metaForceRepair(ppMeta, strategy);
  if (code) {
    metaError("vgId:%d, %s failed at %s:%d since %s", TD_VID(pVnode), __func__, __FILE__, __LINE__, tstrerror(code));
    TAOS_RETURN(code);
  }

  return TSDB_CODE_SUCCESS;
}

int32_t metaUpgrade(SVnode *pVnode, SMeta **ppMeta) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino;
  SMeta  *pMeta = *ppMeta;

  if (ttlMgrNeedUpgrade(pMeta->pEnv)) {
    code = metaBegin(pMeta, META_BEGIN_HEAP_OS);
    TSDB_CHECK_CODE(code, lino, _exit);

    code = ttlMgrUpgrade(pMeta->pTtlMgr, pMeta);
    TSDB_CHECK_CODE(code, lino, _exit);

    code = metaCommit(pMeta, pMeta->txn);
    TSDB_CHECK_CODE(code, lino, _exit);
  }

_exit:
  if (code) {
    metaError("vgId:%d %s failed at %s:%d since %s", TD_VID(pVnode), __func__, __FILE__, __LINE__, tstrerror(code));
    metaCleanup(ppMeta);
  }
  return code;
}

void metaClose(SMeta **ppMeta) {
  metaCleanup(ppMeta);
  return;
}

int metaAlterCache(SMeta *pMeta, int32_t nPage) {
  int32_t code = 0;
  metaWLock(pMeta);
  code = tdbAlter(pMeta->pEnv, nPage);
  metaULock(pMeta);

  if (code) {
    metaError("vgId:%d %s failed since %s", TD_VID(pMeta->pVnode), __func__, tstrerror(code));
  }
  return code;
}

void metaRLock(SMeta *pMeta) {
  TD_SEAM_VOID(metaRLock, void (*)(SMeta *), (pMeta));
  metaTrace("meta rlock %p", &pMeta->lock);
  if (taosThreadRwlockRdlock(&pMeta->lock) != 0) {
    metaError("vgId:%d failed to lock %p", TD_VID(pMeta->pVnode), &pMeta->lock);
  }
}

void metaWLock(SMeta *pMeta) {
  metaTrace("meta wlock %p", &pMeta->lock);
  if (taosThreadRwlockWrlock(&pMeta->lock) != 0) {
    metaError("vgId:%d failed to lock %p", TD_VID(pMeta->pVnode), &pMeta->lock);
  }
}

void metaULock(SMeta *pMeta) {
  TD_SEAM_VOID(metaULock, void (*)(SMeta *), (pMeta));
  metaTrace("meta ulock %p", &pMeta->lock);
  if (taosThreadRwlockUnlock(&pMeta->lock) != 0) {
    metaError("vgId:%d failed to unlock %p", TD_VID(pMeta->pVnode), &pMeta->lock);
  }
}

static void metaCleanup(SMeta **ppMeta) {
  SMeta *pMeta = *ppMeta;
  if (pMeta) {
    metaInfo("vgId:%d meta clean up, path:%s", TD_VID(pMeta->pVnode), pMeta->path);
    if (pMeta->pEnv) metaAbort(pMeta);
    if (pMeta->pCache) metaCacheClose(pMeta);
#ifdef BUILD_NO_CALL
    if (pMeta->pIdx) metaCloseIdx(pMeta);
#endif
    if (pMeta->pTxnIdx) tdbTbClose(pMeta->pTxnIdx);
    if (pMeta->pTxnMeta) tdbTbClose(pMeta->pTxnMeta);
    if (pMeta->pStreamDb) tdbTbClose(pMeta->pStreamDb);
    if (pMeta->pStreamCreateIdx) tdbTbClose(pMeta->pStreamCreateIdx);
    if (pMeta->pNcolIdx) tdbTbClose(pMeta->pNcolIdx);
    if (pMeta->pBtimeIdx) tdbTbClose(pMeta->pBtimeIdx);
    if (pMeta->pSmaIdx) tdbTbClose(pMeta->pSmaIdx);
    if (pMeta->pTtlMgr) ttlMgrClose(pMeta->pTtlMgr);
    if (pMeta->pTagIvtIdx) indexClose(pMeta->pTagIvtIdx);
    if (pMeta->pTagIdx) tdbTbClose(pMeta->pTagIdx);
    if (pMeta->pCtbIdx) tdbTbClose(pMeta->pCtbIdx);
    if (pMeta->pSuidIdx) tdbTbClose(pMeta->pSuidIdx);
    if (pMeta->pNameIdx) tdbTbClose(pMeta->pNameIdx);
    if (pMeta->pUidIdx) tdbTbClose(pMeta->pUidIdx);
    if (pMeta->pSkmDb) tdbTbClose(pMeta->pSkmDb);
    if (pMeta->pSkmExtDb) tdbTbClose(pMeta->pSkmExtDb);
    if (pMeta->pTbDb) tdbTbClose(pMeta->pTbDb);
    if (pMeta->pEnv) tdbClose(pMeta->pEnv);
    metaDestroyLock(pMeta);

    taosHashCleanup(pMeta->uidSuidHash);
    taosHashCleanup(pMeta->uidNameHash);
    taosHashCleanup(pMeta->vtableSuidGen);
    taosMemoryFree(pMeta->pStreamLiteralTagCache);
    (void)taosThreadMutexDestroy(&pMeta->vtableGenLock);
    taosMemoryFreeClear(*ppMeta);
  }
}

// The block kept across a storage swap must hold exactly pCache, vtableGen and tableEntryGen, in this order: a field
// added in between would silently survive the swap, a field moved out of it would be overwritten. Compile-time check.
// Spelled with a fallback because this file is also built with MSVC on Windows, whose C compiler does not support
// _Static_assert; GCC/Clang accept it as an extension in gnu99, the C standard used by this project.
#if defined(__GNUC__) || defined(__clang__)
_Static_assert(offsetof(SMeta, vtableGen) == offsetof(SMeta, pCache) + sizeof(void *) &&
                   offsetof(SMeta, tableEntryGen) == offsetof(SMeta, vtableGen) + sizeof(int64_t) &&
                   offsetof(SMeta, uidSuidHash) == offsetof(SMeta, tableEntryGen) + sizeof(int64_t),
               "SMeta layout changed: review metaStorageFields()");
#else
// The negative-size array fails to compile when the layout drifts.
typedef char metaStorageLayoutCheck[(offsetof(SMeta, vtableGen) == offsetof(SMeta, pCache) + sizeof(void *) &&
                                     offsetof(SMeta, tableEntryGen) == offsetof(SMeta, vtableGen) + sizeof(int64_t) &&
                                     offsetof(SMeta, uidSuidHash) == offsetof(SMeta, tableEntryGen) + sizeof(int64_t))
                                        ? 1
                                        : -1];
#endif

// Fields that are replaced when the storage of a live SMeta is swapped: everything from 'changed' on, except the block
// [pCache, uidSuidHash) which holds pCache, vtableGen and tableEntryGen.
// - lock, path and pVnode sit in front of 'changed', and pCache is skipped, because readers reach them without
//   pMeta->lock (cache entry points, TD_VID(pMeta->pVnode), logging). They must never be seen as NULL, not even for the
//   moment between a memset and a restore.
// - vtableGen and tableEntryGen are generation stamps read lock-free (atomic) by stream readers and compared for
//   equality. They must keep growing across the swap: resetting them would let an old stamp match again (ABA) and keep
//   a stale cache alive, and overwriting them with memcpy would race with the atomic readers. metaReplaceStorage()
//   bumps them instead, which invalidates every cache taken before the swap.
// - vtableGenForAll, vtableSuidGen and vtableGenLock also sit in front of 'changed' so the live generation state
//   survives. metaReplaceStorage() raises the generation floor and clears the registrations in place.
// pSrc == NULL zeroes the fields, otherwise they are copied from pSrc.
static void metaStorageFields(SMeta *pDst, const SMeta *pSrc) {
  const size_t kBegin = offsetof(SMeta, changed);
  const size_t kKeepBegin = offsetof(SMeta, pCache);
  const size_t kKeepEnd = offsetof(SMeta, uidSuidHash);
  if (pSrc == NULL) {
    memset((char *)pDst + kBegin, 0, kKeepBegin - kBegin);
    memset((char *)pDst + kKeepEnd, 0, sizeof(SMeta) - kKeepEnd);
  } else {
    memcpy((char *)pDst + kBegin, (const char *)pSrc + kBegin, kKeepBegin - kBegin);
    memcpy((char *)pDst + kKeepEnd, (const char *)pSrc + kKeepEnd, sizeof(SMeta) - kKeepEnd);
  }
}

// Close the storage of a live SMeta but keep the SMeta object, its lock, pVnode and path. The caller must hold the write
// lock of pMeta->lock (taken with metaWLock) and has to call metaReplaceStorage() before releasing it. Unlike
// metaCleanup() this must not call metaAbort(): that goes through metaCacheClear() which takes the same lock again.
void metaCloseStorage(SMeta *pMeta) {
  if (pMeta == NULL) return;
  metaInfo("vgId:%d meta close storage in place, path:%s", TD_VID(pMeta->pVnode), pMeta->path);
  if (pMeta->pEnv && pMeta->txn) {
    tdbAbort(pMeta->pEnv, pMeta->txn);
    pMeta->txn = NULL;
  }
  // The cache container and the locks inside it are reached by readers without pMeta->lock, so they must outlive the
  // swap: only its content is dropped, it is destroyed by metaClose() when the vnode closes.
  if (pMeta->pCache) metaCacheReset(pMeta);
  if (pMeta->pTxnIdx) tdbTbClose(pMeta->pTxnIdx);
  if (pMeta->pTxnMeta) tdbTbClose(pMeta->pTxnMeta);
  if (pMeta->pStreamDb) tdbTbClose(pMeta->pStreamDb);
  if (pMeta->pStreamCreateIdx) tdbTbClose(pMeta->pStreamCreateIdx);
  if (pMeta->pNcolIdx) tdbTbClose(pMeta->pNcolIdx);
  if (pMeta->pBtimeIdx) tdbTbClose(pMeta->pBtimeIdx);
  if (pMeta->pSmaIdx) tdbTbClose(pMeta->pSmaIdx);
  if (pMeta->pTtlMgr) ttlMgrClose(pMeta->pTtlMgr);
  if (pMeta->pTagIvtIdx) indexClose(pMeta->pTagIvtIdx);
  if (pMeta->pTagIdx) tdbTbClose(pMeta->pTagIdx);
  if (pMeta->pCtbIdx) tdbTbClose(pMeta->pCtbIdx);
  if (pMeta->pSuidIdx) tdbTbClose(pMeta->pSuidIdx);
  if (pMeta->pNameIdx) tdbTbClose(pMeta->pNameIdx);
  if (pMeta->pUidIdx) tdbTbClose(pMeta->pUidIdx);
  if (pMeta->pSkmDb) tdbTbClose(pMeta->pSkmDb);
  if (pMeta->pSkmExtDb) tdbTbClose(pMeta->pSkmExtDb);
  if (pMeta->pTbDb) tdbTbClose(pMeta->pTbDb);
  if (pMeta->pEnv) tdbClose(pMeta->pEnv);
  taosHashCleanup(pMeta->uidSuidHash);
  taosHashCleanup(pMeta->uidNameHash);

  // Keep the locks, pVnode, path, cache container and virtual-table generation state available to readers.
  metaStorageFields(pMeta, NULL);
}

// Move the storage of pSrc into the live SMeta and free the empty shell of pSrc. pSrc must be an SMeta opened by
// metaOpenImpl()/metaOpenCompacted() and the caller must have closed the storage of pMeta with metaCloseStorage().
// The storage swap itself needs no I/O. The caller holds the live metadata write lock throughout.
void metaReplaceStorage(SMeta *pMeta, SMeta *pSrc) {
  metaStorageFields(pMeta, pSrc);

  // Every table entry may have changed under the readers' feet, so invalidate whatever was cached against the old
  // storage: the stamps only ever grow, a reader holding an old stamp sees a mismatch and rebuilds.
  (void)atomic_add_fetch_64(&pMeta->tableEntryGen, 1);
  metaBumpVtableGen(pMeta);

  int32_t code = taosThreadMutexLock(&pMeta->vtableGenLock);
  if (code == TSDB_CODE_SUCCESS) {
    taosHashClear(pMeta->vtableSuidGen);
    (void)taosThreadMutexUnlock(&pMeta->vtableGenLock);
    metaDebug("vgId:%d cleared registered vc_cols generations after storage replacement", TD_VID(pMeta->pVnode));
  } else {
    metaError("vgId:%d failed to lock vc_cols generations after storage replacement, code:%d", TD_VID(pMeta->pVnode),
              code);
  }

  // The live cache container stays (readers hold pointers into it). Its content belongs to the old storage, so
  // drop it. If there was no live cache (should not happen), adopt the one opened by the temporary object.
  if (pMeta->pCache != NULL) {
    metaCacheReset(pMeta);
    metaCacheClose(pSrc);  // frees the fresh cache of the temporary object, pSrc->pCache is cleared by it
  } else {
    pMeta->pCache = pSrc->pCache;
    pSrc->pCache = NULL;
  }

  // Free the temporary object's generation state and shell after moving its storage.
  taosHashCleanup(pSrc->vtableSuidGen);
  (void)taosThreadMutexDestroy(&pSrc->vtableGenLock);
  metaDestroyLock(pSrc);
  taosMemoryFree(pSrc);
  metaInfo("vgId:%d meta storage replaced in place, path:%s", TD_VID(pMeta->pVnode), pMeta->path);
}

static int tbDbKeyCmpr(const void *pKey1, int kLen1, const void *pKey2, int kLen2) {
  STbDbKey *pTbDbKey1 = (STbDbKey *)pKey1;
  STbDbKey *pTbDbKey2 = (STbDbKey *)pKey2;

  TDB_KEY_ALIGN(pTbDbKey1, pTbDbKey2, STbDbKey);

  if (pTbDbKey1->version > pTbDbKey2->version) {
    return 1;
  } else if (pTbDbKey1->version < pTbDbKey2->version) {
    return -1;
  }

  if (pTbDbKey1->uid > pTbDbKey2->uid) {
    return 1;
  } else if (pTbDbKey1->uid < pTbDbKey2->uid) {
    return -1;
  }

  return 0;
}

static int skmDbKeyCmpr(const void *pKey1, int kLen1, const void *pKey2, int kLen2) {
  SSkmDbKey *pSkmDbKey1 = (SSkmDbKey *)pKey1;
  SSkmDbKey *pSkmDbKey2 = (SSkmDbKey *)pKey2;

  TDB_KEY_ALIGN(pSkmDbKey1, pSkmDbKey2, SSkmDbKey);

  if (pSkmDbKey1->uid > pSkmDbKey2->uid) {
    return 1;
  } else if (pSkmDbKey1->uid < pSkmDbKey2->uid) {
    return -1;
  }

  if (pSkmDbKey1->sver > pSkmDbKey2->sver) {
    return 1;
  } else if (pSkmDbKey1->sver < pSkmDbKey2->sver) {
    return -1;
  }

  return 0;
}

static int uidIdxKeyCmpr(const void *pKey1, int kLen1, const void *pKey2, int kLen2) {
  tb_uid_t uid1 = taosGetInt64Aligned((int64_t *)pKey1);
  tb_uid_t uid2 = taosGetInt64Aligned((int64_t *)pKey2);

  if (uid1 > uid2) {
    return 1;
  } else if (uid1 < uid2) {
    return -1;
  }

  return 0;
}

static int ctbIdxKeyCmpr(const void *pKey1, int kLen1, const void *pKey2, int kLen2) {
  SCtbIdxKey *pCtbIdxKey1 = (SCtbIdxKey *)pKey1;
  SCtbIdxKey *pCtbIdxKey2 = (SCtbIdxKey *)pKey2;

  TDB_KEY_ALIGN(pCtbIdxKey1, pCtbIdxKey2, SCtbIdxKey);

  if (pCtbIdxKey1->suid > pCtbIdxKey2->suid) {
    return 1;
  } else if (pCtbIdxKey1->suid < pCtbIdxKey2->suid) {
    return -1;
  }

  if (pCtbIdxKey1->uid > pCtbIdxKey2->uid) {
    return 1;
  } else if (pCtbIdxKey1->uid < pCtbIdxKey2->uid) {
    return -1;
  }

  return 0;
}

int tagIdxKeyCmpr(const void *pKey1, int kLen1, const void *pKey2, int kLen2) {
  STagIdxKey *pTagIdxKey1 = (STagIdxKey *)pKey1;
  STagIdxKey *pTagIdxKey2 = (STagIdxKey *)pKey2;
  tb_uid_t    uid1 = 0, uid2 = 0;
  int         c;

  TDB_KEY_ALIGN(pTagIdxKey1, pTagIdxKey2, STagIdxKey);

  // compare suid
  if (pTagIdxKey1->suid > pTagIdxKey2->suid) {
    return 1;
  } else if (pTagIdxKey1->suid < pTagIdxKey2->suid) {
    return -1;
  }

  // compare column id
  if (pTagIdxKey1->cid > pTagIdxKey2->cid) {
    return 1;
  } else if (pTagIdxKey1->cid < pTagIdxKey2->cid) {
    return -1;
  }

  if (pTagIdxKey1->type != pTagIdxKey2->type) {
    metaError("meta/open: incorrect tag idx type.");
    return TSDB_CODE_FAILED;
  }

  // check NULL, NULL is always the smallest
  if (pTagIdxKey1->isNull && !pTagIdxKey2->isNull) {
    return -1;
  } else if (!pTagIdxKey1->isNull && pTagIdxKey2->isNull) {
    return 1;
  } else if (!pTagIdxKey1->isNull && !pTagIdxKey2->isNull) {
    // all not NULL, compr tag vals
    __compar_fn_t func = getComparFunc(pTagIdxKey1->type, 0);
    if (func == NULL) {
      metaError("meta/open: %s", terrstr());
      return TSDB_CODE_FAILED;
    }
    c = func(pTagIdxKey1->data, pTagIdxKey2->data);
    if (c) return c;
  }

  // both null or tag values are equal, then continue to compare uids
  if (IS_VAR_DATA_TYPE(pTagIdxKey1->type)) {
    uid1 = *(tb_uid_t *)(pTagIdxKey1->data + varDataTLen(pTagIdxKey1->data));
    uid2 = *(tb_uid_t *)(pTagIdxKey2->data + varDataTLen(pTagIdxKey2->data));
  } else {
    uid1 = *(tb_uid_t *)(pTagIdxKey1->data + tDataTypes[pTagIdxKey1->type].bytes);
    uid2 = *(tb_uid_t *)(pTagIdxKey2->data + tDataTypes[pTagIdxKey2->type].bytes);
  }

  // compare uid
  if (uid1 < uid2) {
    return -1;
  } else if (uid1 > uid2) {
    return 1;
  } else {
    return 0;
  }

  return 0;
}

static int btimeIdxCmpr(const void *pKey1, int kLen1, const void *pKey2, int kLen2) {
  SBtimeIdxKey *pBtimeIdxKey1 = (SBtimeIdxKey *)pKey1;
  SBtimeIdxKey *pBtimeIdxKey2 = (SBtimeIdxKey *)pKey2;

  TDB_KEY_ALIGN(pBtimeIdxKey1, pBtimeIdxKey2, SBtimeIdxKey);

  if (pBtimeIdxKey1->btime > pBtimeIdxKey2->btime) {
    return 1;
  } else if (pBtimeIdxKey1->btime < pBtimeIdxKey2->btime) {
    return -1;
  }

  if (pBtimeIdxKey1->uid > pBtimeIdxKey2->uid) {
    return 1;
  } else if (pBtimeIdxKey1->uid < pBtimeIdxKey2->uid) {
    return -1;
  }

  return 0;
}

static int ncolIdxCmpr(const void *pKey1, int kLen1, const void *pKey2, int kLen2) {
  SNcolIdxKey *pNcolIdxKey1 = (SNcolIdxKey *)pKey1;
  SNcolIdxKey *pNcolIdxKey2 = (SNcolIdxKey *)pKey2;

  TDB_KEY_ALIGN(pNcolIdxKey1, pNcolIdxKey2, SNcolIdxKey);

  if (pNcolIdxKey1->ncol > pNcolIdxKey2->ncol) {
    return 1;
  } else if (pNcolIdxKey1->ncol < pNcolIdxKey2->ncol) {
    return -1;
  }

  if (pNcolIdxKey1->uid > pNcolIdxKey2->uid) {
    return 1;
  } else if (pNcolIdxKey1->uid < pNcolIdxKey2->uid) {
    return -1;
  }

  return 0;
}

static int smaIdxKeyCmpr(const void *pKey1, int kLen1, const void *pKey2, int kLen2) {
  SSmaIdxKey *pSmaIdxKey1 = (SSmaIdxKey *)pKey1;
  SSmaIdxKey *pSmaIdxKey2 = (SSmaIdxKey *)pKey2;

  TDB_KEY_ALIGN(pSmaIdxKey1, pSmaIdxKey2, SSmaIdxKey);

  if (pSmaIdxKey1->uid > pSmaIdxKey2->uid) {
    return 1;
  } else if (pSmaIdxKey1->uid < pSmaIdxKey2->uid) {
    return -1;
  }

  if (pSmaIdxKey1->smaUid > pSmaIdxKey2->smaUid) {
    return 1;
  } else if (pSmaIdxKey1->smaUid < pSmaIdxKey2->smaUid) {
    return -1;
  }

  return 0;
}

static int taskIdxKeyCmpr(const void *pKey1, int kLen1, const void *pKey2, int kLen2) {
  int32_t uid1 = *(int32_t *)pKey1;
  int32_t uid2 = *(int32_t *)pKey2;

  if (uid1 > uid2) {
    return 1;
  } else if (uid1 < uid2) {
    return -1;
  }

  return 0;
}
