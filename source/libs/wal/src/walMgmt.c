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

#define _DEFAULT_SOURCE
#include "os.h"
#include "taoserror.h"
#include "tcompare.h"
#include "tref.h"
#include "walInt.h"

typedef struct {
  int8_t      stop;
  int8_t      inited;
  uint32_t    seq;
  int32_t     refSetId;
  TdThread    thread;
  stopDnodeFn stopDnode;
} SWalMgmt;

static SWalMgmt tsWal = {0, .seq = 1};
static int32_t  walCreateThread();
static void     walStopThread();
static void     walFreeObj(void *pWal);

int64_t walGetSeq() { return (int64_t)atomic_load_32((volatile int32_t *)&tsWal.seq); }

int32_t walInit(stopDnodeFn stopDnode) {
  int8_t old;
  while (1) {
    old = atomic_val_compare_exchange_8(&tsWal.inited, 0, 2);
    if (old != 2) break;
  }

  if (old == 0) {
    tsWal.refSetId = taosOpenRef(TSDB_MIN_VNODES, walFreeObj);

    int32_t code = walCreateThread();
    if (TSDB_CODE_SUCCESS != code) {
      wError("failed to init wal module since %s", tstrerror(code));
      atomic_store_8(&tsWal.inited, 0);

      TAOS_RETURN(code);
    }

    wInfo("wal module is initialized, rsetId:%d", tsWal.refSetId);
    atomic_store_8(&tsWal.inited, 1);
  }

  if (stopDnode == NULL) {
    wWarn("failed to set stop dnode call back");
  }
  tsWal.stopDnode = stopDnode;

  return 0;
}

void walCleanUp() {
  int8_t old;
  while (1) {
    old = atomic_val_compare_exchange_8(&tsWal.inited, 1, 2);
    if (old != 2) break;
  }

  if (old == 1) {
    walStopThread();
    taosCloseRef(tsWal.refSetId);
    wInfo("wal module is cleaned up");
    atomic_store_8(&tsWal.inited, 0);
  }
}

static int32_t walInitLock(SWal *pWal) {
  TdThreadRwlockAttr attr;
  (void)taosThreadRwlockAttrInit(&attr);
  (void)taosThreadRwlockAttrSetKindNP(&attr, PTHREAD_RWLOCK_PREFER_WRITER_NONRECURSIVE_NP);
  (void)taosThreadRwlockInit(&pWal->mutex, &attr);
  (void)taosThreadRwlockAttrDestroy(&attr);
  return 0;
}

int32_t walInitWriteFileForSkip(SWal *pWal) {
  TdFilePtr pIdxTFile = NULL, pLogTFile = NULL;
  int64_t   fileFirstVer = 0;
  int32_t   code = 0;

  char fnameStr[WAL_FILE_LEN];
  walBuildIdxName(pWal, fileFirstVer, fnameStr);
  pIdxTFile = taosOpenFile(fnameStr, TD_FILE_CREATE | TD_FILE_WRITE | TD_FILE_APPEND);
  if (pIdxTFile == NULL) {
    wError("vgId:%d, failed to open file %s since %s", pWal->cfg.vgId, fnameStr, tstrerror(terrno));
    code = terrno;
    goto _exit;
  }
  walBuildLogName(pWal, fileFirstVer, fnameStr);
  pLogTFile = taosOpenFile(fnameStr, TD_FILE_CREATE | TD_FILE_WRITE | TD_FILE_APPEND);
  if (pLogTFile == NULL) {
    wError("vgId:%d, failed to open file %s since %s", pWal->cfg.vgId, fnameStr, tstrerror(terrno));
    code = terrno;
    goto _exit;
  }
  // switch file
  pWal->pIdxFile = pIdxTFile;
  pWal->pLogFile = pLogTFile;
  SWalFileInfo fileInfo;
  (void)memset(&fileInfo, -1, sizeof(SWalFileInfo));
  if (!taosArrayPush(pWal->fileInfoSet, &fileInfo)) {
    wError("vgId:%d, failed to push fileInfo into array since %s", pWal->cfg.vgId, tstrerror(terrno));
    code = terrno;
    goto _exit;
  }
  pWal->writeCur = 0;
_exit:
  if (code != TSDB_CODE_SUCCESS) {
    (void)taosCloseFile(&pIdxTFile);
    (void)taosCloseFile(&pLogTFile);
  }
  TAOS_RETURN(code);
}

SWal *walOpen(const char *path, SWalCfg *pCfg) {
  int32_t code = 0;
  SWal   *pWal = taosMemoryCalloc(1, sizeof(SWal));
  if (pWal == NULL) {
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
    return NULL;
  }

  if (walInitLock(pWal) < 0) {
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
    taosMemoryFree(pWal);
    return NULL;
  }

  // set config
  (void)memcpy(&pWal->cfg, pCfg, sizeof(SWalCfg));

  // Bind tfs here, before walLoadMeta/walCheckAndRepairMeta/walCheckAndRepairIdx run
  // below -- those need pTfs/relDir already set so the open-time repair pass can find
  // historical segments on every mount point instead of only pWal->path.
  pWal->pTfs = pCfg->pTfs;
  if (pCfg->pTfs != NULL) {
    tstrncpy(pWal->relDir, pCfg->relDir, sizeof(pWal->relDir));
  }

  pWal->fsyncSeq = pCfg->fsyncPeriod / 1000;
  if (pWal->cfg.retentionSize > 0) {
    pWal->cfg.retentionSize *= 1024;
  }

  if (pWal->cfg.segSize > 0) {
    pWal->cfg.segSize *= 1024;
  }

  if (pWal->fsyncSeq <= 0) pWal->fsyncSeq = 1;

  tstrncpy(pWal->path, path, sizeof(pWal->path));
  if (taosMkDir(pWal->path) != 0) {
    wError("vgId:%d, path:%s, failed to create directory since %s", pWal->cfg.vgId, pWal->path, tstrerror(terrno));
    goto _err;
  }

  // init ref
  pWal->pRefHash = taosHashInit(64, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), true, HASH_ENTRY_LOCK);
  if (pWal->pRefHash == NULL) {
    wError("vgId:%d, failed to init hash since %s", pWal->cfg.vgId, tstrerror(terrno));
    goto _err;
  }

  // open meta
  walResetVer(&pWal->vers);
  pWal->pLogFile = NULL;
  pWal->pIdxFile = NULL;
  pWal->writeCur = -1;
  pWal->keepVersion = -1;
  pWal->fileInfoSet = taosArrayInit(8, sizeof(SWalFileInfo));
  if (pWal->fileInfoSet == NULL) {
    wError("vgId:%d, failed to init taosArray of fileInfoSet since %s, path:%s", pWal->cfg.vgId, strerror(ERRNO),
           pWal->path);
    goto _err;
  }

  // init gc
  pWal->toDeleteFiles = taosArrayInit(8, sizeof(SWalFileInfo));
  if (pWal->toDeleteFiles == NULL) {
    wError("vgId:%d, failed to init taosArray of toDeleteFiles since %s, path:%s", pWal->cfg.vgId, strerror(ERRNO),
           pWal->path);
    goto _err;
  }

  // init status
  pWal->totSize = 0;
  pWal->lastRollSeq = -1;

  // init write buffer
  (void)memset(&pWal->writeHead, 0, sizeof(SWalCkHead));
  WAL_SET_PROTO_VER(&pWal->writeHead.head, WAL_PROTO_VER);
  pWal->writeHead.magic = WAL_MAGIC;

  // load meta
  code = walLoadMeta(pWal);
  if (code < 0) {
    wWarn("vgId:%d, failed to load meta, code:0x%x", pWal->cfg.vgId, code);
  }
  /*
   * A level-0 WAL normally only holds the skip-mode placeholder files. If a segment written
   * after a switch to a persistent level remains (the vnode config may not have survived an
   * abrupt stop), repair it as a normal WAL so the recovered last version matches the files
   * instead of the stale meta.
   */
  bool hasRealSegment = false;
  if (pWal->cfg.level == TAOS_WAL_SKIP && pWal->fileInfoSet != NULL) {
    int32_t numOfFiles = (int32_t)taosArrayGetSize(pWal->fileInfoSet);
    for (int32_t i = 0; i < numOfFiles; ++i) {
      SWalFileInfo* pInfo = (SWalFileInfo*)taosArrayGet(pWal->fileInfoSet, i);
      if (pInfo != NULL && pInfo->firstVer >= 0) {
        hasRealSegment = true;
        break;
      }
    }
  }
  if (pWal->cfg.level != TAOS_WAL_SKIP || hasRealSegment) {
    code = walCheckAndRepairMeta(pWal);
    if (code < 0) {
      wError("vgId:%d, cannot open wal since repair meta file failed since %s", pWal->cfg.vgId, tstrerror(code));
      goto _err;
    }

    code = walCheckAndRepairIdx(pWal);
    if (code < 0) {
      wError("vgId:%d, cannot open wal since repair idx file failed since %s", pWal->cfg.vgId, tstrerror(code));
      goto _err;
    }

    // Open .txn files and recover any missing entries (after main WAL repair).
    if (pWal->cfg.level != TAOS_WAL_SKIP && pWal->cfg.enableTxnFile) {
      code = walTxnFilesOpen(pWal);
      if (code != TSDB_CODE_SUCCESS) {
        wWarn("vgId:%d, walTxnFilesOpen failed since %s, disabling .txn support", pWal->cfg.vgId, tstrerror(code));
        pWal->cfg.enableTxnFile = 0;
        code = TSDB_CODE_SUCCESS;
      } else {
        int32_t recoverCode = walTxnFilesRecover(pWal, pWal->vers.lastVer);
        if (recoverCode != TSDB_CODE_SUCCESS) {
          wWarn("vgId:%d, walTxnFilesRecover failed since %s (non-fatal)", pWal->cfg.vgId, tstrerror(recoverCode));
        }
      }
    }
  } else {
    code = walInitWriteFileForSkip(pWal);
    if (code < 0) {
      wError("vgId:%d, cannot open wal since init write file for wal_level = 0 failed since %s", pWal->cfg.vgId,
             tstrerror(code));
      goto _err;
    }
  }

  // add ref
  pWal->refId = taosAddRef(tsWal.refSetId, pWal);
  if (pWal->refId < 0) {
    wError("failed to add ref for Wal since %s", tstrerror(terrno));
    goto _err;
  }

  pWal->stopDnode = tsWal.stopDnode;

  wDebug("vgId:%d, wal:%p is opened, level:%d fsyncPeriod:%d", pWal->cfg.vgId, pWal, pWal->cfg.level,
         pWal->cfg.fsyncPeriod);
  return pWal;

_err:
  taosArrayDestroy(pWal->fileInfoSet);
  taosArrayDestroy(pWal->toDeleteFiles);
  taosHashCleanup(pWal->pRefHash);
  TAOS_UNUSED(taosThreadRwlockDestroy(&pWal->mutex));
  taosMemoryFreeClear(pWal);

  return NULL;
}

int32_t walAlter(SWal *pWal, SWalCfg *pCfg) {
  if (pWal == NULL) TAOS_RETURN(TSDB_CODE_APP_ERROR);

  TAOS_UNUSED(taosThreadRwlockWrlock(&pWal->mutex));
  if (pWal->cfg.level == pCfg->level && pWal->cfg.fsyncPeriod == pCfg->fsyncPeriod &&
      pWal->cfg.retentionPeriod == pCfg->retentionPeriod && pWal->cfg.retentionSize == pCfg->retentionSize) {
    wDebug("vgId:%d, walLevel:%d fsync:%d walRetentionPeriod:%d walRetentionSize:%" PRId64 " not change",
           pWal->cfg.vgId, pWal->cfg.level, pWal->cfg.fsyncPeriod, pWal->cfg.retentionPeriod, pWal->cfg.retentionSize);
    TAOS_UNUSED(taosThreadRwlockUnlock(&pWal->mutex));

    TAOS_RETURN(TSDB_CODE_SUCCESS);
  }

  wInfo("vgId:%d, change old walLevel:%d fsync:%d walRetentionPeriod:%d walRetentionSize:%" PRId64
        ", new walLevel:%d fsync:%d walRetentionPeriod:%d walRetentionSize:%" PRId64,
        pWal->cfg.vgId, pWal->cfg.level, pWal->cfg.fsyncPeriod, pWal->cfg.retentionPeriod, pWal->cfg.retentionSize,
        pCfg->level, pCfg->fsyncPeriod, pCfg->retentionPeriod, pCfg->retentionSize);

  if (pWal->cfg.level == TAOS_WAL_SKIP && pCfg->level != TAOS_WAL_SKIP) {
    wInfo("vgId:%d, remove all wals, path:%s", pWal->cfg.vgId, pWal->path);
    /*
     * The skip level keeps placeholder files and one placeholder file-info entry. Close those
     * handles and drop the placeholder state before deleting the directory, so the next append
     * opens a normal segment at vers.lastVer + 1 instead of writing through handles whose files
     * were just unlinked.
     */
    walTxnFilesClose(pWal);
    TAOS_UNUSED(taosCloseFile(&pWal->pLogFile));
    TAOS_UNUSED(taosCloseFile(&pWal->pIdxFile));
    pWal->pLogFile = NULL;
    pWal->pIdxFile = NULL;
    taosArrayClear(pWal->fileInfoSet);
    taosArrayClear(pWal->toDeleteFiles);
    pWal->writeCur = -1;
    pWal->totSize = 0;
    pWal->lastRollSeq = -1;
    // empty-but-anchored state, same convention as walClearCorruption: [lastVer + 1, lastVer]
    pWal->vers.firstVer = pWal->vers.lastVer + 1;
    taosRemoveDir(pWal->path);
    if (taosMkDir(pWal->path) != 0) {
      wError("vgId:%d, path:%s, failed to create directory since %s", pWal->cfg.vgId, pWal->path, tstrerror(terrno));
    }
  }

  pWal->cfg.level = pCfg->level;
  pWal->cfg.fsyncPeriod = pCfg->fsyncPeriod;
  pWal->cfg.retentionPeriod = pCfg->retentionPeriod;
  pWal->cfg.retentionSize = pCfg->retentionSize;

  pWal->fsyncSeq = pCfg->fsyncPeriod / 1000;
  if (pWal->fsyncSeq <= 0) pWal->fsyncSeq = 1;
  TAOS_UNUSED(taosThreadRwlockUnlock(&pWal->mutex));

  TAOS_RETURN(TSDB_CODE_SUCCESS);
}

// Re-bind a dnode-level shared tfs handle on an already-opened WAL, e.g. after a mount
// point is hot-added. Pure assignment: no disk I/O, no roll is triggered here, so it
// never changes behavior at the instant it is called -- it only affects the *next* roll.
//
// IMPORTANT: this does NOT retroactively affect the one-time repair pass walOpen() already
// ran (walCheckAndRepairMeta/walCheckAndRepairIdx). To have that pass see every mount point
// a historical segment might live on, pTfs/relDir must be set on SWalCfg *before* calling
// walOpen() -- see the SWalCfg.pTfs comment in wal.h. Not calling either leaves
// pWal->pTfs == NULL, in which case every name-builder falls back to pWal->path and WAL
// behavior is exactly what it was before this feature existed.
int32_t walSetTfs(SWal *pWal, STfs *pTfs, const char *relDir) {
  if (pWal == NULL) TAOS_RETURN(TSDB_CODE_APP_ERROR);

  pWal->pTfs = pTfs;
  if (relDir != NULL) {
    tstrncpy(pWal->relDir, relDir, sizeof(pWal->relDir));
  }

  TAOS_RETURN(TSDB_CODE_SUCCESS);
}

int32_t walPersist(SWal *pWal) {
  int32_t code = 0;

  TAOS_UNUSED(taosThreadRwlockWrlock(&pWal->mutex));
  code = walSaveMeta(pWal);
  TAOS_UNUSED(taosThreadRwlockUnlock(&pWal->mutex));

  TAOS_RETURN(code);
}

void walClose(SWal *pWal) {
  TAOS_UNUSED(taosThreadRwlockWrlock(&pWal->mutex));
  if (walSaveMeta(pWal) < 0) {
    wError("vgId:%d, failed to save meta since %s", pWal->cfg.vgId, tstrerror(terrno));
  }
  walTxnFilesClose(pWal);  // fsync + close .txn and txn.pending
  TAOS_UNUSED(taosCloseFile(&pWal->pLogFile));
  pWal->pLogFile = NULL;
  (void)taosCloseFile(&pWal->pIdxFile);
  pWal->pIdxFile = NULL;
  taosArrayDestroy(pWal->fileInfoSet);
  pWal->fileInfoSet = NULL;
  taosArrayDestroy(pWal->toDeleteFiles);
  pWal->toDeleteFiles = NULL;

  void *pIter = NULL;
  while (1) {
    pIter = taosHashIterate(pWal->pRefHash, pIter);
    if (pIter == NULL) break;
    SWalRef *pRef = *(SWalRef **)pIter;
    taosMemoryFree(pRef);
  }
  taosHashCleanup(pWal->pRefHash);
  pWal->pRefHash = NULL;
  (void)taosThreadRwlockUnlock(&pWal->mutex);

  if (pWal->cfg.level == TAOS_WAL_SKIP) {
    wInfo("vgId:%d, remove all wals, path:%s", pWal->cfg.vgId, pWal->path);
    taosRemoveDir(pWal->path);
    if (taosMkDir(pWal->path) != 0) {
      wError("vgId:%d, path:%s, failed to create directory since %s", pWal->cfg.vgId, pWal->path, tstrerror(terrno));
    }
  }

  if (taosRemoveRef(tsWal.refSetId, pWal->refId) < 0) {
    wError("vgId:%d, failed to remove ref for Wal since %s", pWal->cfg.vgId, tstrerror(terrno));
  }
}

static void walFreeObj(void *wal) {
  SWal *pWal = wal;
  wDebug("vgId:%d, wal:%p is freed", pWal->cfg.vgId, pWal);

  (void)taosThreadRwlockDestroy(&pWal->mutex);
  taosMemoryFreeClear(pWal);
}

static bool walNeedFsync(SWal *pWal) {
  if (pWal->cfg.fsyncPeriod <= 0 || pWal->cfg.level != TAOS_WAL_FSYNC) {
    return false;
  }

  if (atomic_load_32((volatile int32_t *)&tsWal.seq) % pWal->fsyncSeq == 0) {
    return true;
  }

  return false;
}

static void walUpdateSeq() {
  taosMsleep(WAL_REFRESH_MS);
  if (atomic_add_fetch_32((volatile int32_t *)&tsWal.seq, 1) < 0) {
    wError("failed to update wal seq since %s", strerror(ERRNO));
  }
}

static void walFsyncAll() {
  SWal *pWal = taosIterateRef(tsWal.refSetId, 0);
  while (pWal) {
    if (walNeedFsync(pWal)) {
      wTrace("vgId:%d, do fsync, level:%d seq:%d rseq:%d", pWal->cfg.vgId, pWal->cfg.level, pWal->fsyncSeq,
             atomic_load_32((volatile int32_t *)&tsWal.seq));
      // Every path that replaces or closes the .log/.idx/.txn handles -- walClose,
      // walRollback (via walChangeWrite), walRollImpl (via the writers and
      // walBeginSnapshot) and walRestoreFromSnapshot -- does so under the write lock.
      // This thread used to walk the same handles without any lock, so a roll or a close
      // landing between the read of pLogFile/txnWriteFd and the fflush() inside
      // taosFsyncFile() handed fflush() a FILE* that had already been freed.  Hold the
      // read lock for the whole Step A -> fsync -> Step C+D sequence; no callee below
      // takes pWal->mutex, so this cannot deadlock.
      TAOS_UNUSED(taosThreadRwlockRdlock(&pWal->mutex));
      walTxnPreFsync(pWal);  // Step A
      int32_t code = taosFsyncFile(pWal->pLogFile);
      if (code != 0) {
        wError("vgId:%d, file:%" PRId64 ".log, failed to fsync since %s", pWal->cfg.vgId, walGetLastFileFirstVer(pWal),
               strerror(ERRNO));
      }
      walTxnPostFsync(pWal);  // Steps C+D
      TAOS_UNUSED(taosThreadRwlockUnlock(&pWal->mutex));
    }
    pWal = taosIterateRef(tsWal.refSetId, pWal->refId);
  }
}

static void *walThreadFunc(void *param) {
  setThreadName("wal");
  taosSetCpuAffinity(THREAD_CAT_MANAGEMENT);
  while (1) {
    walUpdateSeq();
    walFsyncAll();

    if (atomic_load_8(&tsWal.stop)) break;
  }

  return NULL;
}

static int32_t walCreateThread() {
  TdThreadAttr thAttr;
  (void)taosThreadAttrInit(&thAttr);
  (void)taosThreadAttrSetDetachState(&thAttr, PTHREAD_CREATE_JOINABLE);
#ifdef TD_COMPACT_OS
    (void)taosThreadAttrSetStackSize(&thAttr, STACK_SIZE_SMALL);
#endif
  if (taosThreadCreate(&tsWal.thread, &thAttr, walThreadFunc, NULL) != 0) {
    wError("failed to create wal thread since %s", strerror(ERRNO));

    TAOS_RETURN(TAOS_SYSTEM_ERROR(ERRNO));
  }

  (void)taosThreadAttrDestroy(&thAttr);
  wDebug("wal thread is launched, thread:0x%08" PRIx64, taosGetPthreadId(tsWal.thread));

  TAOS_RETURN(TSDB_CODE_SUCCESS);
}

static void walStopThread() {
  atomic_store_8(&tsWal.stop, 1);

  if (taosCheckPthreadValid(tsWal.thread)) {
    (void)taosThreadJoin(tsWal.thread, NULL);
    taosThreadClear(&tsWal.thread);
  }

  wDebug("wal thread is stopped");
}
