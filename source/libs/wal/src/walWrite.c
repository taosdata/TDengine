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

#include "crypt.h"
#include "os.h"
#include "taoserror.h"
#include "tchecksum.h"
#include "tglobal.h"
#include "walInt.h"

int32_t walRestoreFromSnapshot(SWal *pWal, int64_t ver) {
  int32_t code = 0;

  TAOS_UNUSED(taosThreadRwlockWrlock(&pWal->mutex));

  wInfo("vgId:%d, restore from snapshot, index:%" PRId64, pWal->cfg.vgId, ver);

  void *pIter = NULL;
  while (1) {
    pIter = taosHashIterate(pWal->pRefHash, pIter);
    if (pIter == NULL) break;
    SWalRef *pRef = *(SWalRef **)pIter;
    if (pRef->refVer != -1 && pRef->refVer <= ver) {
      taosHashCancelIterate(pWal->pRefHash, pIter);
      TAOS_UNUSED(taosThreadRwlockUnlock(&pWal->mutex));

      TAOS_RETURN(TSDB_CODE_FAILED);
    }
  }

  // Close txn write file before we delete all segments.
  walTxnFilesClose(pWal);

  TAOS_UNUSED(taosCloseFile(&pWal->pLogFile));
  TAOS_UNUSED(taosCloseFile(&pWal->pIdxFile));

  if (pWal->vers.firstVer != -1) {
    int32_t fileSetSize = taosArrayGetSize(pWal->fileInfoSet);
    for (int32_t i = 0; i < fileSetSize; i++) {
      SWalFileInfo *pFileInfo = taosArrayGet(pWal->fileInfoSet, i);
      char          fnameStr[WAL_FILE_LEN];
      walBuildLogName(pWal, pFileInfo->firstVer, fnameStr);
      if (taosRemoveFile(fnameStr) < 0) {
        wError("vgId:%d, restore from snapshot, cannot remove file %s since %s", pWal->cfg.vgId, fnameStr, terrstr());
        TAOS_UNUSED(taosThreadRwlockUnlock(&pWal->mutex));

        TAOS_RETURN(terrno);
      }
      wInfo("vgId:%d, restore from snapshot, remove file %s", pWal->cfg.vgId, fnameStr);

      walBuildIdxName(pWal, pFileInfo->firstVer, fnameStr);
      if (taosRemoveFile(fnameStr) < 0) {
        wError("vgId:%d, cannot remove file %s since %s", pWal->cfg.vgId, fnameStr, terrstr());
        TAOS_UNUSED(taosThreadRwlockUnlock(&pWal->mutex));

        TAOS_RETURN(terrno);
      }
      wInfo("vgId:%d, restore from snapshot, remove file %s", pWal->cfg.vgId, fnameStr);

      // Remove .txn only for segments beyond the snapshot boundary.
      // Segments with firstVer <= ver may have been populated by walSnapTxnWrite;
      // deleting them here would discard snapshot-received .txn data.
      if (pFileInfo->firstVer > ver) {
        walBuildTxnName(pWal, pFileInfo->firstVer, fnameStr);
        (void)taosRemoveFile(fnameStr);
      }
    }
  }

  TAOS_CHECK_RETURN(walRemoveMeta(pWal));

  pWal->writeCur = -1;
  pWal->totSize = 0;
  pWal->lastRollSeq = -1;

  taosArrayClear(pWal->fileInfoSet);
  pWal->vers.firstVer = ver + 1;
  pWal->vers.lastVer = ver;
  pWal->vers.commitVer = ver;
  pWal->vers.snapshotVer = ver;
  pWal->vers.verInSnapshotting = -1;

  TAOS_UNUSED(taosThreadRwlockUnlock(&pWal->mutex));

  TAOS_RETURN(TSDB_CODE_SUCCESS);
}

void walApplyVer(SWal *pWal, int64_t ver) {
  // TODO: error check
  atomic_store_64(&pWal->vers.appliedVer, ver);
}

int32_t walCommit(SWal *pWal, int64_t ver) {
  if (ver < pWal->vers.commitVer) TAOS_RETURN(TSDB_CODE_SUCCESS);
  if (ver > pWal->vers.lastVer || pWal->vers.commitVer < pWal->vers.snapshotVer) TAOS_RETURN(TSDB_CODE_WAL_INVALID_VER);

  pWal->vers.commitVer = ver;

  TAOS_RETURN(TSDB_CODE_SUCCESS);
}

int64_t walChangeWrite(SWal *pWal, int64_t ver) {
  int       code;
  TdFilePtr pIdxTFile, pLogTFile;
  char      fnameStr[WAL_FILE_LEN];
  if (pWal->pLogFile != NULL) {
    if (pWal->cfg.level != TAOS_WAL_SKIP && (code = taosFsyncFile(pWal->pLogFile)) != 0) {
      return -1;
    }
    code = taosCloseFile(&pWal->pLogFile);
    if (code != 0) {
      return -1;
    }
  }
  if (pWal->pIdxFile != NULL) {
    if (pWal->cfg.level != TAOS_WAL_SKIP && (code = taosFsyncFile(pWal->pIdxFile)) != 0) {
      return -1;
    }
    code = taosCloseFile(&pWal->pIdxFile);
    if (code != 0) {
      return -1;
    }
  }

  SWalFileInfo tmpInfo;
  tmpInfo.firstVer = ver;
  // bsearch in fileSet
  int32_t idx = taosArraySearchIdx(pWal->fileInfoSet, &tmpInfo, compareWalFileInfo, TD_LE);
  /*A(idx != -1);*/
  SWalFileInfo *pFileInfo = taosArrayGet(pWal->fileInfoSet, idx);

  int64_t fileFirstVer = pFileInfo->firstVer;
  walBuildIdxName(pWal, fileFirstVer, fnameStr);
  pIdxTFile = taosOpenFile(fnameStr, TD_FILE_CREATE | TD_FILE_WRITE | TD_FILE_APPEND);
  if (pIdxTFile == NULL) {
    pWal->pIdxFile = NULL;

    return -1;
  }
  walBuildLogName(pWal, fileFirstVer, fnameStr);
  pLogTFile = taosOpenFile(fnameStr, TD_FILE_CREATE | TD_FILE_WRITE | TD_FILE_APPEND);
  if (pLogTFile == NULL) {
    TAOS_UNUSED(taosCloseFile(&pIdxTFile));
    pWal->pLogFile = NULL;

    return -1;
  }

  pWal->pLogFile = pLogTFile;
  pWal->pIdxFile = pIdxTFile;
  pWal->writeCur = idx;

  return fileFirstVer;
}

int32_t walRollback(SWal *pWal, int64_t ver) {
  TAOS_UNUSED(taosThreadRwlockWrlock(&pWal->mutex));
  wInfo("vgId:%d, wal rollback for index:%" PRId64, pWal->cfg.vgId, ver);
  int32_t   code = 0;
  int32_t   lino = 0;
  int64_t   ret;
  char      fnameStr[WAL_FILE_LEN];
  TdFilePtr pIdxFile = NULL, pLogFile = NULL;
  if (ver > pWal->vers.lastVer || ver <= pWal->vers.commitVer || ver <= pWal->vers.snapshotVer) {
    code = TSDB_CODE_WAL_INVALID_VER;
    goto _exit;
  }

  // find correct file
  if (ver < walGetLastFileFirstVer(pWal)) {
    // change current files
    TAOS_CHECK_EXIT_SET_CODE(walChangeWrite(pWal, ver), code, terrno);

    // delete files in descending order
    int fileSetSize = taosArrayGetSize(pWal->fileInfoSet);
    for (int i = pWal->writeCur + 1; i < fileSetSize; i++) {
      SWalFileInfo *pInfo = taosArrayPop(pWal->fileInfoSet);

      // taosArrayPop only decrements size and returns the element in place, so this
      // segment is already invisible to walBuildLogName's reverse lookup (it iterates up
      // to taosArrayGetSize) and the name would fall back to the primary dir. Resolve
      // from the popped entry's own diskId instead -- leaving a rolled-back segment
      // behind on another mount point would let walScanActualLogFiles resurrect it into
      // fileInfoSet on the next restart.
      char segDir[WAL_PATH_LEN];
      walResolveFileDirAt(pWal, pInfo->diskId, segDir, sizeof(segDir));

      walBuildLogNameAt(segDir, pInfo->firstVer, fnameStr);
      wDebug("vgId:%d, wal remove file %s for rollback", pWal->cfg.vgId, fnameStr);
      if (taosRemoveFile(fnameStr) != 0) {
        wWarn("vgId:%d, failed to remove file %s for rollback since %s", pWal->cfg.vgId, fnameStr, terrstr());
      }
      walBuildIdxNameAt(segDir, pInfo->firstVer, fnameStr);
      wDebug("vgId:%d, wal remove file %s for rollback", pWal->cfg.vgId, fnameStr);
      if (taosRemoveFile(fnameStr) != 0) {
        wWarn("vgId:%d, failed to remove file %s for rollback since %s", pWal->cfg.vgId, fnameStr, terrstr());
      }
    }
  }

  walBuildIdxName(pWal, walGetCurFileFirstVer(pWal), fnameStr);
  pIdxFile = taosOpenFile(fnameStr, TD_FILE_WRITE | TD_FILE_READ | TD_FILE_APPEND);
  TSDB_CHECK_NULL(pIdxFile, code, lino, _exit, terrno);
  int64_t idxOff = walGetVerIdxOffset(pWal, ver);
  ret = taosLSeekFile(pIdxFile, idxOff, SEEK_SET);
  if (ret < 0) {
    code = terrno;
    goto _exit;
  }
  // read idx file and get log file pos
  SWalIdxEntry entry;
  if (taosReadFile(pIdxFile, &entry, sizeof(SWalIdxEntry)) != sizeof(SWalIdxEntry)) {
    code = terrno;
    goto _exit;
  }

  walBuildLogName(pWal, walGetCurFileFirstVer(pWal), fnameStr);
  pLogFile = taosOpenFile(fnameStr, TD_FILE_WRITE | TD_FILE_READ | TD_FILE_APPEND);
  wDebug("vgId:%d, wal truncate file %s", pWal->cfg.vgId, fnameStr);
  TSDB_CHECK_NULL(pLogFile, code, lino, _exit, terrno);

  ret = taosLSeekFile(pLogFile, entry.offset, SEEK_SET);
  if (ret < 0) {
    // TODO
    code = terrno;
    goto _exit;
  }
  // validate offset
  SWalCkHead head;
  int64_t    size = taosReadFile(pLogFile, &head, sizeof(SWalCkHead));
  if (size != sizeof(SWalCkHead)) {
    code = terrno;
    goto _exit;
  }
  code = walValidHeadCksum(&head);

  if (code != 0 || head.head.version != ver) {
    code = TSDB_CODE_WAL_FILE_CORRUPTED;
    goto _exit;
  }

  // truncate old files
  if ((code = taosFtruncateFile(pLogFile, entry.offset)) < 0) goto _exit;

  if ((code = taosFtruncateFile(pIdxFile, idxOff)) < 0) goto _exit;

  pWal->vers.lastVer = ver - 1;
  ((SWalFileInfo *)taosArrayGetLast(pWal->fileInfoSet))->lastVer = ver - 1;
  ((SWalFileInfo *)taosArrayGetLast(pWal->fileInfoSet))->fileSize = entry.offset;

  TAOS_CHECK_EXIT(walSaveMeta(pWal));

_exit:
  if (code != 0) {
    wError("vgId:%d, %s failed at line %d since %s", pWal->cfg.vgId, __func__, lino, tstrerror(code));
  }
  TAOS_UNUSED(taosCloseFile(&pIdxFile));
  TAOS_UNUSED(taosCloseFile(&pLogFile));
  TAOS_UNUSED(taosThreadRwlockUnlock(&pWal->mutex));

  TAOS_RETURN(code);
}

// Pick a level-0 tfs disk for the next WAL segment. Always uses level 0 (never falls
// through to level 1/2, unlike tfsAllocDisk's tiering fallback) since WAL must stay on
// the hottest tier. Falls back to the primary directory (id = -1) when tfs is unbound,
// the walMultiMountEnable switch is off, or no level-0 disk currently has room -- the
// roll must never be blocked by a placement decision.
int32_t walTfsAllocDisk(SWal *pWal, SDiskID *pDiskId) {
  pDiskId->level = 0;
  pDiskId->id = -1;
  if (pWal->pTfs == NULL || !tsWalMultiMountEnable) {
    TAOS_RETURN(TSDB_CODE_SUCCESS);
  }
  int32_t code = tfsAllocDiskAtLevel(pWal->pTfs, 0, "wal", pDiskId);
  if (code != TSDB_CODE_SUCCESS) {
    pDiskId->level = 0;
    pDiskId->id = -1;
    code = TSDB_CODE_SUCCESS;
  }
  TAOS_RETURN(code);
}

// Resolve the on-disk directory for the given diskId and make sure it exists.
int32_t walResolveSegDir(SWal *pWal, SDiskID diskId, char *dirBuf, int32_t bufLen) {
  if (diskId.id < 0 || pWal->pTfs == NULL) {
    tstrncpy(dirBuf, pWal->path, bufLen);
    TAOS_RETURN(TSDB_CODE_SUCCESS);
  }
  const char *diskPath = tfsGetDiskPath(pWal->pTfs, diskId);
  if (diskPath == NULL) {
    tstrncpy(dirBuf, pWal->path, bufLen);
    TAOS_RETURN(TSDB_CODE_SUCCESS);
  }
  TAOS_UNUSED(snprintf(dirBuf, bufLen, "%s%s%s", diskPath, TD_DIRSEP, pWal->relDir));
  TAOS_RETURN(tfsMkdirRecurAt(pWal->pTfs, pWal->relDir, diskId));
}

int32_t walRollImpl(SWal *pWal) {
  int32_t code = 0, lino = 0;

  if (pWal->cfg.level == TAOS_WAL_SKIP && pWal->pIdxFile != NULL && pWal->pLogFile != NULL) {
    TAOS_RETURN(TSDB_CODE_SUCCESS);
  }
  if (pWal->pIdxFile != NULL) {
    if ((code = taosFsyncFile(pWal->pIdxFile)) != 0) {
      TAOS_CHECK_GOTO(terrno, &lino, _exit);
    }
    code = taosCloseFile(&pWal->pIdxFile);
    if (code != 0) {
      TAOS_CHECK_GOTO(terrno, &lino, _exit);
    }
  }

  if (pWal->pLogFile != NULL) {
    if ((code = taosFsyncFile(pWal->pLogFile)) != 0) {
      TAOS_CHECK_GOTO(terrno, &lino, _exit);
    }
    code = taosCloseFile(&pWal->pLogFile);
    if (code != 0) {
      TAOS_CHECK_GOTO(terrno, &lino, _exit);
    }
  }

  TdFilePtr pIdxFile, pLogFile;
  // create new file
  int64_t newFileFirstVer = pWal->vers.lastVer + 1;
  char    fnameStr[WAL_FILE_LEN];

  // Pick the disk for this new segment before opening any file. fileInfoSet does not
  // yet contain an entry for newFileFirstVer, so we cannot resolve it through
  // walResolveFileDir here -- build the names directly against the resolved segDir
  // via the *At variants instead.
  SDiskID diskId;
  char    segDir[WAL_PATH_LEN];
  TAOS_CHECK_GOTO(walTfsAllocDisk(pWal, &diskId), &lino, _exit);
  TAOS_CHECK_GOTO(walResolveSegDir(pWal, diskId, segDir, sizeof(segDir)), &lino, _exit);

  walBuildIdxNameAt(segDir, newFileFirstVer, fnameStr);
  // A new segment starts empty. Recovery may leave its old idx behind when
  // the matching log is missing; appending would reuse those stale entries.
  pIdxFile = taosOpenFile(fnameStr, TD_FILE_CREATE | TD_FILE_READ | TD_FILE_WRITE | TD_FILE_TRUNC);
  TSDB_CHECK_NULL(pIdxFile, code, lino, _exit, terrno);

  walBuildLogNameAt(segDir, newFileFirstVer, fnameStr);
  pLogFile = taosOpenFile(fnameStr, TD_FILE_CREATE | TD_FILE_READ | TD_FILE_WRITE | TD_FILE_TRUNC);
  wDebug("vgId:%d, wal create new file for write:%s", pWal->cfg.vgId, fnameStr);
  TSDB_CHECK_NULL(pLogFile, code, lino, _exit, terrno);

  TAOS_CHECK_GOTO(walRollFileInfo(pWal), &lino, _exit);
  // Record the chosen disk on the just-registered segment so every subsequent lookup
  // (walBuildLogName/walBuildIdxName/walBuildTxnName via walResolveFileDir, including
  // the walTxnFilesRotate call right below) resolves to the same directory.
  ((SWalFileInfo *)taosArrayGetLast(pWal->fileInfoSet))->diskId = diskId;

  // switch file
  pWal->pIdxFile = pIdxFile;
  pWal->pLogFile = pLogFile;
  pWal->writeCur = taosArrayGetSize(pWal->fileInfoSet) - 1;

  // Open new .txn file for the new segment (closes old one with fsync inside).
  walTxnFilesRotate(pWal, newFileFirstVer);

  pWal->lastRollSeq = walGetSeq();

  TAOS_CHECK_GOTO(walSaveMeta(pWal), &lino, _exit);

_exit:
  if (code) {
    wError("vgId:%d, %s failed at line %d since %s", pWal->cfg.vgId, __func__, lino, tstrerror(code));
  }

  TAOS_RETURN(code);
}

static FORCE_INLINE int32_t walCheckAndRoll(SWal *pWal) {
  if (taosArrayGetSize(pWal->fileInfoSet) == 0) {
    TAOS_CHECK_RETURN(walRollImpl(pWal));

    TAOS_RETURN(TSDB_CODE_SUCCESS);
  }

  int64_t passed = walGetSeq() - pWal->lastRollSeq;
  if (pWal->cfg.rollPeriod != -1 && pWal->cfg.rollPeriod != 0 && passed > pWal->cfg.rollPeriod) {
    TAOS_CHECK_RETURN(walRollImpl(pWal));
  } else if (pWal->cfg.segSize != -1 && pWal->cfg.segSize != 0 && walGetLastFileSize(pWal) > pWal->cfg.segSize) {
    TAOS_CHECK_RETURN(walRollImpl(pWal));
  }

  if (walGetLastFileCachedSize(pWal) > tsWalFsyncDataSizeLimit) {
    TAOS_CHECK_RETURN(walSaveMeta(pWal));
  }

  TAOS_RETURN(TSDB_CODE_SUCCESS);
}

int32_t walBeginSnapshot(SWal *pWal, int64_t ver, int64_t logRetention) {
  int32_t code = 0;
  int32_t lino = 0;

  if (pWal->cfg.level == TAOS_WAL_SKIP) {
    TAOS_RETURN(TSDB_CODE_SUCCESS);
  }

  if (logRetention < 0) {
    TAOS_RETURN(TSDB_CODE_FAILED);
  }

  TAOS_UNUSED(taosThreadRwlockWrlock(&pWal->mutex));
  pWal->vers.verInSnapshotting = ver;
  pWal->vers.logRetention = logRetention;

  wDebug("vgId:%d, wal begin snapshot for index:%" PRId64 ", log retention:%" PRId64 " first index:%" PRId64
         ", last index:%" PRId64,
         pWal->cfg.vgId, ver, pWal->vers.logRetention, pWal->vers.firstVer, pWal->vers.lastVer);

  // Truncate speculative .txn entries beyond the snapshot boundary BEFORE rolling.
  // This ensures the segment closed by walRollImpl does not contain entries > ver.
  TAOS_CHECK_GOTO(walTxnTruncateCurrent(pWal, ver), &lino, _exit);

  // check file rolling
  if (walGetLastFileSize(pWal) != 0 && (code = walRollImpl(pWal)) < 0) goto _exit;

_exit:
  if (code) {
    wError("vgId:%d, %s failed since %s at line %d", pWal->cfg.vgId, __func__, tstrerror(code), lino);
  }
  TAOS_UNUSED(taosThreadRwlockUnlock(&pWal->mutex));
  TAOS_RETURN(code);
}

int32_t walEndSnapshot(SWal *pWal, bool forceTrim) {
  int32_t code = 0, lino = 0;

  if (pWal->cfg.level == TAOS_WAL_SKIP) {
    TAOS_RETURN(TSDB_CODE_SUCCESS);
  }

  TAOS_UNUSED(taosThreadRwlockWrlock(&pWal->mutex));
  int64_t ver = pWal->vers.verInSnapshotting;

  wDebug("vgId:%d, wal end snapshot for index:%" PRId64 ", log retention:%" PRId64 " first index:%" PRId64
         ", last index:%" PRId64 ", keep version:%" PRId64 ", forceTrim:%d",
         pWal->cfg.vgId, ver, pWal->vers.logRetention, pWal->vers.firstVer, pWal->vers.lastVer, pWal->keepVersion, forceTrim);

  if (ver == -1) {
    TAOS_CHECK_GOTO(TSDB_CODE_FAILED, &lino, _exit);
  }

  pWal->vers.snapshotVer = ver;
  int ts = taosGetTimestampSec();
  ver = TMAX(ver - pWal->vers.logRetention, pWal->vers.firstVer - 1);

  // compatible mode for refVer
  bool    hasTopic = false;
  int64_t refVer = INT64_MAX;
  void   *pIter = NULL;
  while (1) {
    pIter = taosHashIterate(pWal->pRefHash, pIter);
    if (pIter == NULL) break;
    SWalRef *pRef = *(SWalRef **)pIter;
    if (pRef->refVer == -1) continue;
    refVer = TMIN(refVer, pRef->refVer - 1);
    hasTopic = true;
  }
  if (pWal->cfg.retentionPeriod == 0 && hasTopic) {
    wInfo("vgId:%d, wal found ref index:%" PRId64 " in compatible mode, index:%" PRId64, pWal->cfg.vgId, refVer, ver);
    ver = TMIN(ver, refVer);
  }

  // check keepVersion constraint (skip if forceTrim is true)
  if (!forceTrim && pWal->keepVersion >= 0) {
    wInfo("vgId:%d, wal keep version constraint, keep version:%" PRId64 ", calculated ver:%" PRId64, pWal->cfg.vgId,
          pWal->keepVersion, ver);
    ver = TMIN(ver, pWal->keepVersion - 1);
  } else if (forceTrim && pWal->keepVersion >= 0) {
    wInfo("vgId:%d, wal force trim, ignore keep version constraint:%" PRId64 ", calculated ver:%" PRId64, 
          pWal->cfg.vgId, pWal->keepVersion, ver);
  }

  // find files safe to delete
  int          deleteCnt = 0;
  int64_t      newTotSize = pWal->totSize;
  SWalFileInfo tmp = {0};
  tmp.firstVer = ver;
  SWalFileInfo *pInfo = taosArraySearch(pWal->fileInfoSet, &tmp, compareWalFileInfo, TD_LE);

  if (pInfo) {
    wDebug("vgId:%d, wal search found file info, index:%" PRId64 ", first index:%" PRId64 ", last index:%" PRId64,
           pWal->cfg.vgId, ver, pInfo->firstVer, pInfo->lastVer);
    if (ver > pInfo->lastVer) {
      TAOS_CHECK_GOTO(TSDB_CODE_FAILED, &lino, _exit);
    }

    if (ver == pInfo->lastVer) {
      pInfo++;
    }

    // iterate files, until the searched result
    // delete according to file size or close time
    SWalFileInfo *pUntil = NULL;
    for (SWalFileInfo *iter = pWal->fileInfoSet->pData; iter < pInfo; iter++) {
      if ((pWal->cfg.retentionSize > 0 && newTotSize > pWal->cfg.retentionSize) ||
          (pWal->cfg.retentionPeriod == 0 ||
           pWal->cfg.retentionPeriod > 0 && iter->closeTs >= 0 && iter->closeTs + pWal->cfg.retentionPeriod < ts)) {
        newTotSize -= iter->fileSize;
        pUntil = iter;
      }
    }
    for (SWalFileInfo *iter = pWal->fileInfoSet->pData; iter <= pUntil; iter++) {
      deleteCnt++;
      if (taosArrayPush(pWal->toDeleteFiles, iter) == NULL) {
        wError("vgId:%d, failed to push file info to delete list", pWal->cfg.vgId);
      }
    }

    // make new array, remove files
    taosArrayPopFrontBatch(pWal->fileInfoSet, deleteCnt);
    if (taosArrayGetSize(pWal->fileInfoSet) == 0) {
      pWal->writeCur = -1;
      pWal->vers.firstVer = pWal->vers.lastVer + 1;
    } else {
      pWal->vers.firstVer = ((SWalFileInfo *)taosArrayGet(pWal->fileInfoSet, 0))->firstVer;
    }
  }

  // update meta
  pWal->writeCur = taosArrayGetSize(pWal->fileInfoSet) - 1;
  pWal->totSize = newTotSize;
  pWal->vers.verInSnapshotting = -1;

  TAOS_CHECK_GOTO(walSaveMeta(pWal), &lino, _exit);

  // delete files
  deleteCnt = taosArrayGetSize(pWal->toDeleteFiles);
  char fnameStr[WAL_FILE_LEN] = {0};
  pInfo = NULL;

  for (int i = 0; i < deleteCnt; i++) {
    pInfo = taosArrayGet(pWal->toDeleteFiles, i);

    // These segments were popped off fileInfoSet above, so walBuildLogName's reverse
    // lookup can no longer find them and would silently resolve to the primary dir.
    // toDeleteFiles holds whole-struct copies, so use each entry's own diskId instead.
    char segDir[WAL_PATH_LEN];
    walResolveFileDirAt(pWal, pInfo->diskId, segDir, sizeof(segDir));

    walBuildLogNameAt(segDir, pInfo->firstVer, fnameStr);
    if (taosRemoveFile(fnameStr) < 0 && ERRNO != ENOENT) {
      wError("vgId:%d, failed to remove log file %s since %s", pWal->cfg.vgId, fnameStr, strerror(ERRNO));
      goto _exit;
    }
    walBuildIdxNameAt(segDir, pInfo->firstVer, fnameStr);
    if (taosRemoveFile(fnameStr) < 0 && ERRNO != ENOENT) {
      wError("vgId:%d, failed to remove idx file %s since %s", pWal->cfg.vgId, fnameStr, strerror(ERRNO));
      goto _exit;
    }
  }
  if (pInfo != NULL) {
    wInfo("vgId:%d, wal log files recycled, count:%d, until index:%" PRId64 ", closeTs:%" PRId64, pWal->cfg.vgId,
          deleteCnt, pInfo->lastVer, pInfo->closeTs);
  }
  taosArrayClear(pWal->toDeleteFiles);

  // Trim .txn files following the same snapshot boundary (Retention rules A+B).
  walTxnFilesTrim(pWal);

_exit:
  taosThreadRwlockUnlock(&pWal->mutex);

  if (code) {
    wError("vgId:%d, %s failed at line %d since %s", pWal->cfg.vgId, __func__, lino, tstrerror(code));
  }

  return code;
}

static void walStopDnode(SWal *pWal) {
  if (pWal->stopDnode != NULL) {
    wWarn("vgId:%d, set stop dnode flag", pWal->cfg.vgId);
    pWal->stopDnode();
  }
}

static int32_t walWriteIndex(SWal *pWal, int64_t ver, int64_t offset, const STraceId *trace) {
  int32_t code = 0;

  SWalIdxEntry  entry = {.ver = ver, .offset = offset};
  SWalFileInfo *pFileInfo = walGetCurFileInfo(pWal);

  int64_t idxOffset = (entry.ver - pFileInfo->firstVer) * sizeof(SWalIdxEntry);
  wGTrace(trace, "vgId:%d, index:%" PRId64 ", write log entry at %" PRId64 ", offset:%" PRId64, pWal->cfg.vgId, ver,
          idxOffset, offset);

  // TD_FILE_APPEND is not append semantics on Windows: it opens with
  // FILE_APPEND_DATA|GENERIC_WRITE, and GENERIC_WRITE includes FILE_WRITE_DATA, which
  // makes WriteFile write at the handle's current position instead of the end of file.
  // walRollback truncates the segment through separate handles, so this handle can be
  // left past the new EOF; an unpositioned write would then skip the slot for `ver`
  // (leaving zeros there) and place the entry after a hole. Seek to the slot's own
  // offset so the on-disk layout never depends on the handle's inherited position.
  int64_t pos = taosLSeekFile(pWal->pIdxFile, idxOffset, SEEK_SET);
  if (pos != idxOffset) {
    int32_t seekCode = (terrno != 0) ? terrno : TSDB_CODE_WAL_FILE_CORRUPTED;
    wGError(trace, "vgId:%d, index:%" PRId64 ", failed to seek idx file, offset:%" PRId64 ", pos:%" PRId64
                  ", since %s",
            pWal->cfg.vgId, ver, idxOffset, pos, tstrerror(seekCode));
    walStopDnode(pWal);
    TAOS_RETURN(seekCode);
  }

  int64_t size = taosWriteFile(pWal->pIdxFile, &entry, sizeof(SWalIdxEntry));
  if (size != sizeof(SWalIdxEntry)) {
    wGError(trace, "vgId:%d, index:%" PRId64 ", failed to write entry since %s", pWal->cfg.vgId, ver, tstrerror(terrno));
    walStopDnode(pWal);
    TAOS_RETURN(terrno);
  }

  // check alignment of idx entries: after positioning, the entry must be the last one
  int64_t endOffset = taosLSeekFile(pWal->pIdxFile, 0, SEEK_END);
  if (endOffset < 0) {
    wGFatal(trace, "vgId:%d, index:%" PRId64 ", failed to seek end of WAL idxfile since %s, endOffset:%" PRId64,
            pWal->cfg.vgId, ver, tstrerror(terrno), endOffset);
    taosMsleep(100);
    exit(EXIT_FAILURE);
  }
  // Misalignment here is not recoverable in-process: the slot was already written at
  // idxOffset, and the file no longer describes the log. Stop the node -- the
  // restart-time repair (walCheckAndRepairIdxFile) rebuilds the idx file from the log.
  if (endOffset != idxOffset + (int64_t)sizeof(SWalIdxEntry)) {
    wGError(trace, "vgId:%d, index:%" PRId64 ", idx file misaligned, expected end:%" PRId64 ", actual end:%" PRId64,
            pWal->cfg.vgId, ver, idxOffset + (int64_t)sizeof(SWalIdxEntry), endOffset);
    walStopDnode(pWal);
    TAOS_RETURN(TSDB_CODE_WAL_FILE_CORRUPTED);
  }

  TAOS_RETURN(TSDB_CODE_SUCCESS);
}

static FORCE_INLINE int32_t walWriteImpl(SWal *pWal, int64_t index, tmsg_t msgType, SWalSyncInfo syncMeta,
                                         const void *body, int32_t bodyLen, txn_id_t txnId, const STraceId *trace) {
  int32_t code = 0, lino = 0;
  // For transaction WAL entries, the on-disk body is prefixed with [txnExtFlags:8B][txnId:8B] (16 bytes).
  // bodyLen passed in is the original pCont length; plainBodyLen accounts for the prefix.
  int32_t plainBodyLen = (txnId != 0) ? bodyLen + (int32_t)WAL_TXN_HDR_SIZE : bodyLen;

  // Determine txnExtFlags: IS_BEGIN is set on the first WAL entry for a given txnId on this vnode.
  // We peek at txnBeginIndexMap WITHOUT updating it yet  -  update happens after successful write.
  uint64_t txnExtFlags = 0;
  if (txnId != 0 && pWal->cfg.enableTxnFile && pWal->txnBeginIndexMap != NULL) {
    if (taosHashGet(pWal->txnBeginIndexMap, &txnId, sizeof(int64_t)) == NULL) {
      txnExtFlags |= WAL_TXN_EXT_IS_BEGIN;
    }
  }

  // walGetCurFileOffset() is pFileInfo->fileSize, which walRollback() already set to
  // the truncated entry's offset, so this anchor is exactly the append point after a
  // rollback -- never a stale end past the new EOF.
  int64_t       offset = walGetCurFileOffset(pWal);
  SWalFileInfo *pFileInfo = walGetCurFileInfo(pWal);

  pWal->writeHead.head.version = index;
  pWal->writeHead.head.bodyLen = plainBodyLen;
  pWal->writeHead.head.msgType = msgType;
  pWal->writeHead.head.ingestTs = taosGetTimestampUs();
  if (txnId != 0) {
    WAL_SET_TXN_MSG(&pWal->writeHead.head);
  } else {
    WAL_CLEAR_TXN_MSG(&pWal->writeHead.head);
  }

  // sync info for sync module
  pWal->writeHead.head.syncMeta = syncMeta;

  // For non-encrypted transactional entries, build the combined [txnExtFlags:8B][txnId:8B]+body
  // buffer up front so the checksum below and the write further down both operate on the exact
  // same bytes. Computing the checksum from two independently-seeded CRCs XOR'd together (as
  // this used to do) does NOT equal the CRC of the concatenation for a real CRC32 (crc32c here)
  //  -  CRC combination requires shifting one operand by the other's length, not a plain XOR  -  so
  // that always produced a checksum that mismatched what walValidBodyCksum() checks on replay,
  // silently corrupting every non-encrypted transactional WAL entry.
  // Owned heap buffers are declared here  -  BEFORE any `goto _exit` below  -  so the
  // centralized cleanup at _exit can free them on every error path without touching
  // an uninitialized variable (jumping over an initializer leaves indeterminate value).
  char *nonEncTxnBody = NULL;
  char *newBody = NULL;
  char *newBodyEncrypted = NULL;
  if (txnId != 0 && pWal->cfg.encryptData.encryptAlgrName[0] == '\0') {
    nonEncTxnBody = taosMemoryMalloc(plainBodyLen);
    TSDB_CHECK_NULL(nonEncTxnBody, code, lino, _exit, terrno);
    (void)memcpy(nonEncTxnBody, &txnExtFlags, sizeof(uint64_t));
    (void)memcpy(nonEncTxnBody + sizeof(uint64_t), &txnId, sizeof(int64_t));
    (void)memcpy(nonEncTxnBody + WAL_TXN_HDR_SIZE, body, bodyLen);
  }

  pWal->writeHead.cksumHead = walCalcHeadCksum(&pWal->writeHead);
  // Body checksum must cover the full on-disk body: [txnExtFlags:8B][txnId:8B] prefix + content.
  if (nonEncTxnBody != NULL) {
    pWal->writeHead.cksumBody = walCalcBodyCksum(nonEncTxnBody, plainBodyLen);
  } else {
    pWal->writeHead.cksumBody = walCalcBodyCksum(body, plainBodyLen);
  }
  wGDebug(trace, "vgId:%d, index:%" PRId64 ", write log, type:%s, isTxn:%d, cksum head:%u, cksum body:%u",
          pWal->cfg.vgId, index, TMSG_INFO(msgType), (int)(txnId != 0), pWal->writeHead.cksumHead,
          pWal->writeHead.cksumBody);

  if (pWal->cfg.level != TAOS_WAL_SKIP) {
    TAOS_CHECK_GOTO(walWriteIndex(pWal, index, offset, trace), &lino, _exit);
  }

  if (pWal->cfg.level != TAOS_WAL_SKIP) {
    // Anchor the record at the offset the idx entry recorded. As with walWriteIndex,
    // Windows writes at the handle's position rather than at EOF (TD_FILE_APPEND maps
    // to FILE_APPEND_DATA|GENERIC_WRITE), so a handle left past the new EOF by
    // walRollback must be repositioned before this append or the record lands after a
    // zero-filled hole and no longer matches its idx entry.
    int64_t pos = taosLSeekFile(pWal->pLogFile, offset, SEEK_SET);
    if (pos != offset) {
      code = terrno != 0 ? terrno : TSDB_CODE_WAL_FILE_CORRUPTED;
      wGError(trace, "vgId:%d, file:%" PRId64 ".log, failed to seek since %s, offset:%" PRId64 ", pos:%" PRId64,
              pWal->cfg.vgId, walGetLastFileFirstVer(pWal), tstrerror(code), offset, pos);
      walStopDnode(pWal);
      TAOS_CHECK_GOTO(code, &lino, _exit);
    }
    if (taosWriteFile(pWal->pLogFile, &pWal->writeHead, sizeof(SWalCkHead)) != sizeof(SWalCkHead)) {
      code = terrno;
      wGError(trace, "vgId:%d, file:%" PRId64 ".log, failed to write since %s", pWal->cfg.vgId,
              walGetLastFileFirstVer(pWal), tstrerror(terrno));
      walStopDnode(pWal);
      TAOS_CHECK_GOTO(code, &lino, _exit);
    }
  }

  int32_t cyptedBodyLen = plainBodyLen;
  char   *buf = (char *)body;

  if (pWal->cfg.encryptData.encryptAlgrName[0] != '\0') {
    cyptedBodyLen = ENCRYPTED_LEN(cyptedBodyLen);

    newBody = taosMemoryMalloc(cyptedBodyLen);
    TSDB_CHECK_NULL(newBody, code, lino, _exit, terrno);

    (void)memset(newBody, 0, cyptedBodyLen);
    // For transaction entries, prepend [txnExtFlags:8B][txnId:8B] into the plaintext buffer.
    if (txnId != 0) {
      (void)memcpy(newBody, &txnExtFlags, sizeof(uint64_t));
      (void)memcpy(newBody + sizeof(uint64_t), &txnId, sizeof(int64_t));
      (void)memcpy(newBody + WAL_TXN_HDR_SIZE, body, bodyLen);
    } else {
      (void)memcpy(newBody, body, plainBodyLen);
    }

    newBodyEncrypted = taosMemoryMalloc(cyptedBodyLen);
    if (newBodyEncrypted == NULL) {
      wGError(trace, "vgId:%d, file:%" PRId64 ".log, failed to malloc since %s", pWal->cfg.vgId,
              walGetLastFileFirstVer(pWal), strerror(ERRNO));

      // newBody is freed centrally at _exit.
      TAOS_CHECK_GOTO(terrno, &lino, _exit);
    }

    SCryptOpts opts = {0};
    opts.len = cyptedBodyLen;
    opts.source = newBody;
    opts.result = newBodyEncrypted;
    opts.unitLen = 16;
    opts.pOsslAlgrName = pWal->cfg.encryptData.encryptAlgrName;
    tstrncpy((char *)opts.key, pWal->cfg.encryptData.encryptKey, ENCRYPT_KEY_LEN + 1);

    int32_t count = CBC_Encrypt(&opts);
    if (count != opts.len) TAOS_CHECK_GOTO(terrno, &lino, _exit);
    // wDebug("vgId:%d, file:%" PRId64 ".log, index:%" PRId64 ", CBC Encrypt cryptedBodyLen:%d, plainBodyLen:%d, %s",
    //       pWal->cfg.vgId, walGetLastFileFirstVer(pWal), index, count, plainBodyLen, __FUNCTION__);

    buf = newBodyEncrypted;
  } else if (nonEncTxnBody != NULL) {
    // No encryption but transactional: the combined [txnExtFlags:8B][txnId:8B][body] buffer
    // built above (also used for the checksum) is written with a SINGLE syscall below. This
    // used to be 3 separate taosWriteFile() calls; a crash (SIGKILL/OOM-kill/power loss)
    // between any of them left a WAL entry whose header/checksum (already written) claim a
    // complete record while the on-disk bytes are truncated  -  permanently corrupting that
    // entry, since restart always replays the same WAL and the vnode could never reopen again.
    // A single write call makes the append atomic from the WAL's perspective: it either lands
    // in full or not at all.
    buf = nonEncTxnBody;
  }

  // For non-encrypted non-txn entries, write the original body directly.
  // For encrypted entries (txnId prefix already merged into newBodyEncrypted), use buf.
  // For non-encrypted txn entries, the combined [txnExtFlags+txnId+body] buffer (buf) is used.
  if (pWal->cfg.level != TAOS_WAL_SKIP) {
    int32_t writeLen = (pWal->cfg.encryptData.encryptAlgrName[0] != '\0') ? cyptedBodyLen
                        : (nonEncTxnBody != NULL)                         ? plainBodyLen
                                                                           : bodyLen;
    if (taosWriteFile(pWal->pLogFile, (char *)buf, writeLen) != writeLen) {
      code = terrno;
      wGError(trace, "vgId:%d, file:%" PRId64 ".log, failed to write since %s", pWal->cfg.vgId,
              walGetLastFileFirstVer(pWal), strerror(ERRNO));

      // Heap buffers (newBody/newBodyEncrypted/nonEncTxnBody) are freed centrally at _exit.
      walStopDnode(pWal);
      TAOS_CHECK_GOTO(code, &lino, _exit);
    }
  }

  // Write same entry to .txn file (vnode CDC lazy load support).
  // Must happen before freeing encrypted buffers (buf may point to newBodyEncrypted).
  if (pWal->cfg.enableTxnFile && txnId != 0) {
    const void *encBuf    = (pWal->cfg.encryptData.encryptAlgrName[0] != '\0') ? buf : NULL;
    int32_t     encLen    = (encBuf != NULL) ? cyptedBodyLen : 0;
    walTxnWriteEntry(pWal, index, txnExtFlags, txnId, body, bodyLen, encBuf, encLen);
  }

  if (pWal->cfg.encryptData.encryptAlgrName[0] != '\0') {
    taosMemoryFreeClear(newBody);
    taosMemoryFreeClear(newBodyEncrypted);
  } else if (nonEncTxnBody != NULL) {
    taosMemoryFreeClear(nonEncTxnBody);
  }

  // set status
  if (pWal->vers.firstVer == -1) {
    pWal->vers.firstVer = index;
  }
  pWal->vers.lastVer = index;
  pWal->totSize += sizeof(SWalCkHead) + cyptedBodyLen;
  pFileInfo->lastVer = index;
  pFileInfo->fileSize += sizeof(SWalCkHead) + cyptedBodyLen;

  // Update txnBeginIndexMap now that the write succeeded.
  if (txnId != 0 && pWal->cfg.enableTxnFile && pWal->txnBeginIndexMap != NULL) {
    if (txnExtFlags & WAL_TXN_EXT_IS_BEGIN) {
      int32_t putCode = taosHashPut(pWal->txnBeginIndexMap, &txnId, sizeof(int64_t), &index, sizeof(int64_t));
      if (putCode != 0) {
        // Critical error: WAL write succeeded but hash map update failed.
        // This indicates severe memory/system issues. Propagate error to prevent inconsistency.
        wError("vgId:%d, txnBeginIndexMap put failed txnId:%" PRId64 " walIdx:%" PRId64 " since %s (WAL written but map update failed, system may be unstable)",
               pWal->cfg.vgId, txnId, index, tstrerror(putCode));
        code = putCode;
        lino = __LINE__;
        goto _exit;
      }
    }
    if (msgType == TDMT_VND_TXN_COMMIT || msgType == TDMT_VND_TXN_ROLLBACK) {
      int32_t removeCode = taosHashRemove(pWal->txnBeginIndexMap, &txnId, sizeof(int64_t));
      if (removeCode != 0) {
        wDebug("vgId:%d, txnBeginIndexMap remove failed txnId:%" PRId64 " (likely already removed or not in map)",
               pWal->cfg.vgId, txnId);
      }
    }
  }

  return 0;

_exit:
  if (code) {
    wGError(trace, "vgId:%d, %s failed at line %d since %s", pWal->cfg.vgId, __func__, lino, tstrerror(code));
  }

  // Free owned heap buffers on every error path. These are declared at the top of the
  // function and cleared on the success path, so this is always safe (and a no-op for
  // NULL). Covers the early `goto _exit` sites (walWriteIndex / header write / encrypt
  // failure / body write) that previously leaked nonEncTxnBody / newBody / newBodyEncrypted.
  taosMemoryFreeClear(nonEncTxnBody);
  taosMemoryFreeClear(newBody);
  taosMemoryFreeClear(newBodyEncrypted);

  // recover in a reverse order
  if (taosFtruncateFile(pWal->pLogFile, offset) < 0) {
    wGFatal(trace, "vgId:%d, failed to recover WAL logfile from write error since %s, offset:%" PRId64, pWal->cfg.vgId,
            terrstr(), offset);
    taosMsleep(100);
    exit(EXIT_FAILURE);
  }

  int64_t idxOffset = (index - pFileInfo->firstVer) * sizeof(SWalIdxEntry);
  if (taosFtruncateFile(pWal->pIdxFile, idxOffset) < 0) {
    wGFatal(trace, "vgId:%d, failed to recover WAL idxfile from write error since %s, offset:%" PRId64, pWal->cfg.vgId,
            terrstr(), idxOffset);
    taosMsleep(100);
    exit(EXIT_FAILURE);
  }

  TAOS_RETURN(TSDB_CODE_FAILED);
}

static int32_t walInitWriteFile(SWal *pWal) {
  TdFilePtr     pIdxTFile, pLogTFile;
  int64_t       fileFirstVer = -1;
  int32_t       code = 0;
  SWalFileInfo *pRet = taosArrayGetLast(pWal->fileInfoSet);
  if (pRet == NULL) {
    fileFirstVer = pWal->vers.lastVer + 1;
  }
  fileFirstVer = pRet->firstVer;

  char fnameStr[WAL_FILE_LEN];
  walBuildIdxName(pWal, fileFirstVer, fnameStr);
  pIdxTFile = taosOpenFile(fnameStr, TD_FILE_CREATE | TD_FILE_READ | TD_FILE_WRITE | TD_FILE_APPEND);
  if (pIdxTFile == NULL) {
    TAOS_RETURN(terrno);
  }
  walBuildLogName(pWal, fileFirstVer, fnameStr);
  pLogTFile = taosOpenFile(fnameStr, TD_FILE_CREATE | TD_FILE_READ |TD_FILE_WRITE | TD_FILE_APPEND);
  if (pLogTFile == NULL) {
    TAOS_UNUSED(taosCloseFile(&pIdxTFile));
    TAOS_RETURN(terrno);
  }
  // switch file
  pWal->pIdxFile = pIdxTFile;
  pWal->pLogFile = pLogTFile;
  if (taosArrayGetSize(pWal->fileInfoSet) == 0) {
    code = walRollFileInfo(pWal);
    if (code < 0) {
      wError("vgId:%d, failed to roll file info while init write file since %s", pWal->cfg.vgId, terrstr());
      TAOS_RETURN(code);
    }
  }
  pWal->writeCur = taosArrayGetSize(pWal->fileInfoSet) - 1;

  TAOS_RETURN(TSDB_CODE_SUCCESS);
}

int32_t walAppendLog(SWal *pWal, int64_t index, tmsg_t msgType, SWalSyncInfo syncMeta, const void *body,
                     int32_t bodyLen, txn_id_t txnId, const STraceId *trace) {
  int32_t code = 0, lino = 0;

  TAOS_UNUSED(taosThreadRwlockWrlock(&pWal->mutex));

  if (index != pWal->vers.lastVer + 1) {
    TAOS_CHECK_GOTO(TSDB_CODE_WAL_INVALID_VER, &lino, _exit);
  }

  TAOS_CHECK_GOTO(walCheckAndRoll(pWal), &lino, _exit);

  if (pWal->pLogFile == NULL || pWal->pIdxFile == NULL || pWal->writeCur < 0) {
    TAOS_CHECK_GOTO(walInitWriteFile(pWal), &lino, _exit);
  }

  TAOS_CHECK_GOTO(walWriteImpl(pWal, index, msgType, syncMeta, body, bodyLen, txnId, trace), &lino, _exit);

_exit:
  if (code) {
    wError("vgId:%d, %s failed at line %d since %s", pWal->cfg.vgId, __func__, lino, tstrerror(code));
  }

  TAOS_UNUSED(taosThreadRwlockUnlock(&pWal->mutex));
  return code;
}

int32_t walFsync(SWal *pWal, bool forceFsync) {
  int32_t code = 0;

  if (pWal->cfg.level == TAOS_WAL_SKIP) {
    return code;
  }

  TAOS_UNUSED(taosThreadRwlockWrlock(&pWal->mutex));
  if (forceFsync || (pWal->cfg.level == TAOS_WAL_FSYNC && pWal->cfg.fsyncPeriod == 0)) {
    wTrace("vgId:%d, fileId:%" PRId64 ".log, do fsync", pWal->cfg.vgId, walGetCurFileFirstVer(pWal));
    walTxnPreFsync(pWal);  // Step A: write txn.pending before .log fsync
    if (taosFsyncFile(pWal->pLogFile) < 0) {
      wError("vgId:%d, file:%" PRId64 ".log, fsync failed since %s", pWal->cfg.vgId, walGetCurFileFirstVer(pWal),
             strerror(ERRNO));
      code = terrno;
    }
    walTxnPostFsync(pWal);  // Steps C+D: fsync .txn, clear txn.pending
  }
  TAOS_UNUSED(taosThreadRwlockUnlock(&pWal->mutex));

  return code;
}
