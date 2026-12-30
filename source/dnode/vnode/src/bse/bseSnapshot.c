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

#include "bseSnapshot.h"
#include "bseInc.h"
#include "bseTable.h"
#include "bseTableMgt.h"
#include "bseUtil.h"
#include "vnodeInt.h"

static int32_t bseRawFileWriterOpen(SBse *pBse, int64_t sver, int64_t ever, SBseSnapMeta *pMeta,
                                    SBseRawFileWriter **pWriter);
static int32_t bseRawFileWriterDoWrite(SBseRawFileWriter *p, uint8_t *data, int32_t len);
static int32_t bseRawFileWriterClose(SBseRawFileWriter *p, int8_t rollback);
static void    bseRawFileGenLiveInfo(SBseRawFileWriter *p, SBseLiveFileInfo *pInfo);

static int32_t bseSnapReaderReadImpl(SBseSnapReader *p, uint8_t **data, int32_t *len);

// max times a snapshot iteration restarts after detecting a concurrent commit; beyond this
// the read fails and the sync layer retries the whole snapshot
#define BSE_SNAP_MAX_RESTART 5

static int32_t bseReadCurrentRaw(SBse *pBse, uint8_t **ppBuf, int64_t *pLen);

static int32_t bseRawFileWriterOpen(SBse *pBse, int64_t sver, int64_t ever, SBseSnapMeta *pMeta,
                                    SBseRawFileWriter **pWriter) {
  int32_t code = 0;
  int32_t lino = 0;

  char name[TSDB_FILENAME_LEN] = {0};
  char path[TSDB_FILENAME_LEN] = {0};

  SBseRawFileWriter *p = taosMemoryCalloc(1, sizeof(SBseRawFileWriter));
  if (p == NULL) {
    TSDB_CHECK_CODE(code = terrno, lino, _error);
  }

  SSeqRange *range = &pMeta->range;
  if (pMeta->fileType == BSE_TABLE_SNAP) {
    bseBuildDataName(pMeta->timestamp, name);
    bseBuildFullName(pBse, name, path);
  } else if (pMeta->fileType == BSE_TABLE_META_TYPE) {
    bseBuildMetaName(pMeta->timestamp, name);
    bseBuildFullName(pBse, name, path);
  } else if (pMeta->fileType == BSE_CURRENT_SNAP) {
    bseBuildCurrentFullName(pBse, path);
  } else {
    return TSDB_CODE_INVALID_MSG;
  }

  p->fileType = pMeta->fileType;
  p->timestamp = pMeta->timestamp;
  p->range = *range;
  p->pBse = pBse;
  p->pFile = taosOpenFile(path, TD_FILE_CREATE | TD_FILE_WRITE | TD_FILE_READ | TD_FILE_APPEND | TD_FILE_TRUNC);
  if (p->pFile == NULL) {
    TSDB_CHECK_CODE(code = terrno, lino, _error);
  }

  *pWriter = p;
_error:
  if (code) {
    if (p != NULL) {
      bseError("vgId:%d failed to open table pWriter at line %d since %s", BSE_VGID((SBse *)pBse), lino,
               tstrerror(code));
      // the open already failed: discard the half-built writer without fsync-ing it
      (void)bseRawFileWriterClose(p, 1);
    }
    *pWriter = NULL;
  }

  return code;
}

int32_t bseRawFileWriterDoWrite(SBseRawFileWriter *p, uint8_t *data, int32_t len) {
  int32_t code = 0;
  int32_t nwrite = taosWriteFile(p->pFile, data, len);
  if (nwrite != len) {
    return terrno;
  }
  p->offset += len;

  return code;
}

int32_t bseRawFileWriterClose(SBseRawFileWriter *p, int8_t rollback) {
  int32_t code = 0;
  if (p == NULL) return code;

  // fsync before close so a committed snapshot survives a power loss; on rollback the file
  // is thrown away anyway
  if (!rollback && p->pFile != NULL && taosFsyncFile(p->pFile) != 0) {
    code = terrno;
    bseError("vgId:%d failed to fsync snapshot file since %s", BSE_VGID((SBse *)p->pBse), tstrerror(terrno));
  }
  if (taosCloseFile(&p->pFile) != 0) {
    if (code == 0) code = terrno;
    bseError("vgId:%d failed to close table pWriter since %s", BSE_VGID((SBse *)p->pBse), tstrerror(terrno));
  }
  taosMemoryFree(p);

  return code;
}

void bseRawFileGenLiveInfo(SBseRawFileWriter *p, SBseLiveFileInfo *pInfo) {
  pInfo->range = p->range;
  pInfo->size = p->offset;
  memcpy(pInfo->name, p->name, sizeof(p->name));
}

int32_t bseSnapMayOpenNewFile(SBseSnapWriter *pWriter, SBseSnapMeta *pMeta) {
  int32_t code = 0;

  SBse *pBse = pWriter->pBse;

  SBseRawFileWriter *pOld = pWriter->pWriter;

  if (pOld == NULL || pOld->fileType != pMeta->fileType || pOld->timestamp != pMeta->timestamp) {
    if (pOld != NULL) {
      SBseLiveFileInfo info;
      bseRawFileGenLiveInfo(pOld, &info);

      if (taosArrayPush(pWriter->pFileSet, &info) == NULL) {
        code = terrno;
        bseError("vgId:%d failed to push file info since %s", BSE_VGID((SBse *)pBse), tstrerror(code));
        return code;
      }
      // the old file is complete: propagate a failed fsync so the sync layer retries the
      // whole snapshot instead of shipping a file that may not survive a power loss
      code = bseRawFileWriterClose(pOld, 0);
      pWriter->pWriter = NULL;
      if (code != 0) {
        bseError("vgId:%d failed to close rotated table pWriter since %s", BSE_VGID((SBse *)pBse), tstrerror(code));
        return code;
      }
    }

    SBseRawFileWriter *pNew = NULL;
    code = bseRawFileWriterOpen(pBse, 0, 0, pMeta, &pNew);
    if (code) {
      bseError("vgId:%d failed to open table pWriter since %s", BSE_VGID((SBse *)pBse), tstrerror(code));
      return code;
    }
    pWriter->pWriter = pNew;
  }
  return code;
}

int32_t bseSnapWriterOpen(SBse *pBse, int64_t sver, int64_t ever, SBseSnapWriter **pWriter) {
  int32_t code = 0;
  int32_t lino = 0;

  SBseSnapWriter *p = taosMemoryCalloc(1, sizeof(SBseSnapWriter));
  if (p == NULL) {
    TSDB_CHECK_CODE(code = terrno, lino, _error);
  }

  p->pFileSet = taosArrayInit(128, sizeof(SBseLiveFileInfo));
  if (p->pFileSet == NULL) {
    TSDB_CHECK_CODE(code = terrno, lino, _error);
  }
  p->pBse = pBse;

  *pWriter = p;

_error:
  if (code) {
    if (p != NULL) {
      bseError("vgId:%d failed to open table pWriter at line %d since %s", BSE_VGID((SBse *)pBse), lino,
               tstrerror(code));
      // the open already failed: discard the half-built snap writer, ignore secondary errors
      (void)bseSnapWriterClose(&p, 1);
    }
    *pWriter = NULL;
  }

  return code;
}
int32_t bseSnapWriterWrite(SBseSnapWriter *p, uint8_t *data, int32_t len) {
  int32_t       code = 0;
  int32_t       lino = 0;
  SSnapDataHdr *pHdr = (SSnapDataHdr *)data;
  if (pHdr->size + sizeof(SSnapDataHdr) != len) {
    return TSDB_CODE_INVALID_MSG;
  }
  SBseSnapMeta *pMeta = (SBseSnapMeta *)pHdr->data;

  uint8_t *pBuf = pHdr->data + sizeof(SBseSnapMeta);
  int64_t  tlen = len - sizeof(SSnapDataHdr) - sizeof(SBseSnapMeta);

  if (pMeta->fileType == BSE_CURRENT_SNAP && tlen <= 0) {
    // a header-only CURRENT block carries no config content: writing it would leave an
    // empty CURRENT file on disk that fails to open as corrupted on reload; treat it as
    // absent (an empty CURRENT is never a valid committed state)
    return code;
  }

  code = bseSnapMayOpenNewFile(p, pMeta);
  TSDB_CHECK_CODE(code, lino, _error);

  code = bseRawFileWriterDoWrite(p->pWriter, pBuf, tlen);
  TSDB_CHECK_CODE(code, lino, _error);
_error:
  if (code) {
    if (p->pWriter != NULL) {
      bseError("vgId:%d failed to write snapshot data since %s", BSE_VGID((SBse *)p->pBse), tstrerror(code));
      // the write already failed: discard the partially written file, do not fsync it
      (void)bseRawFileWriterClose(p->pWriter, 1);
      // the sync layer still calls bseSnapWriterClose on failure: NULL the pointer or that
      // close would run bseRawFileWriterClose again on the freed writer (double free, plus
      // the fsync-on-close dereferencing freed memory)
      p->pWriter = NULL;
    }
    return code;
  }
  return code;
}
int32_t bseSnapWriterClose(SBseSnapWriter **pp, int8_t rollback) {
  int32_t code = 0;

  SBseSnapWriter *p = *pp;
  if (p == NULL) {
    return code;
  }

  taosArrayDestroy(p->pFileSet);
  code = bseRawFileWriterClose(p->pWriter, rollback);
  // fsync the directory so the newly created snapshot file names are durable too. The
  // snapshot files are already in place (the receiver wrote them under their live names),
  // so a dir-fsync failure is a durability concern only - same as CURRENT/meta rename:
  // warn instead of failing, which would make the caller skip the BSE reload even though
  // on-disk state has already moved to the snapshot
  if (!rollback && p->pBse != NULL) {
    int32_t fsyncCode = taosFsyncDirectory(p->pBse->path);
    if (fsyncCode != 0 && fsyncCode != TSDB_CODE_OPS_NOT_SUPPORT) {
      bseWarn("vgId:%d failed to fsync snapshot dir since %s", BSE_VGID(p->pBse), tstrerror(fsyncCode));
    }
  }
  taosMemoryFree(p);
  *pp = NULL;

  // a failed file fsync/close means the shipped snapshot may not survive a power loss. The
  // snapshot files are already in place and the CURRENT rename took effect, so the caller
  // must still reload the BSE from the shipped files regardless of this return value; it
  // is reported for logging only (the sync layer does not retry an applied snapshot)
  return code;
}

int32_t bseSnapReaderOpen(SBse *pBse, int64_t sver, int64_t ever, SBseSnapReader **ppReader) {
  int32_t code = 0;
  int32_t lino = 0;

  SBseSnapReader *p = taosMemoryCalloc(1, sizeof(SBseSnapReader));
  if (p == NULL) {
    TSDB_CHECK_CODE(code = terrno, lino, _error);
  }

  code = bseOpenIter(pBse, (SBseIter **)&p->pIter);
  TSDB_CHECK_CODE(code, lino, _error);

  p->pBse = pBse;

  *ppReader = p;
_error:
  if (code) {
    if (p != NULL) {
      bseError("vgId:%d failed to open table pReader at line %d since %s", BSE_VGID((SBse *)pBse), lino,
               tstrerror(code));
      bseSnapReaderClose(&p);
    }
    *ppReader = NULL;
  }
  return code;
}

int32_t bseSnapReaderReadImpl(SBseSnapReader *p, uint8_t **data, int32_t *len) {
  int32_t code = 0;
  int32_t line = 0;
  int32_t size = 0;

  uint8_t *pBuf = NULL;
  int32_t  bufLen = 0;

  if (bseIterIsOver(p->pIter)) {
    *data = NULL;
    return code;
  }

  code = bseIterNext(p->pIter, &pBuf, &bufLen);
  TSDB_CHECK_CODE(code, line, _error);

  if (bufLen == 0) {
    *data = NULL;
    return 0;
  }

  *data = taosMemoryCalloc(1, sizeof(SSnapDataHdr) + bufLen);
  if (*data == NULL) {
    TSDB_CHECK_CODE(code = terrno, line, _error);
  }

  SSnapDataHdr *pHdr = (SSnapDataHdr *)(*data);
  pHdr->type = SNAP_DATA_BSE;
  pHdr->size = bufLen;
  memcpy(pHdr->data, pBuf, bufLen);

  if (len != NULL) {
    *len = sizeof(SSnapDataHdr) + bufLen;
  }

_error:
  if (code) {
    if (*data != NULL) {
      taosMemoryFree(*data);
      *data = NULL;
    }
    bseError("vgId:%d failed to read snapshot data at line %d since %s", BSE_VGID((SBse *)p->pBse), line,
             tstrerror(code));
  }
  return code;
}
int32_t bseSnapReaderRead(SBseSnapReader *p, uint8_t **data) {
  int32_t len = 0;
  return bseSnapReaderReadImpl(p, data, NULL);
}
// test func
int32_t bseSnapReaderRead2(SBseSnapReader *p, uint8_t **data, int32_t *len) {
  return bseSnapReaderReadImpl(p, data, len);
}

void bseSnapReaderClose(SBseSnapReader **p) {
  int32_t code = 0;
  if (p == NULL || *p == NULL) {
    return;
  }

  SBseSnapReader *pReader = *p;
  bseIterDestroy(pReader->pIter);
  taosMemoryFree(pReader);

  *p = NULL;
}

// read the CURRENT file as raw bytes (no snapshot header): the bytes are what the snapshot
// ships verbatim, and what bseIterNext compares against to detect a mid-iteration commit.
// A missing CURRENT file is not an error and yields a NULL buffer with length 0
static int32_t bseReadCurrentRaw(SBse *pBse, uint8_t **ppBuf, int64_t *pLen) {
  int32_t   code = 0;
  int32_t   lino = 0;
  TdFilePtr fd = NULL;
  int64_t   sz = 0;
  char      path[TSDB_FILENAME_LEN] = {0};
  uint8_t  *pBuf = NULL;

  *ppBuf = NULL;
  *pLen = 0;

  bseBuildCurrentFullName(pBse, path);
  if (taosCheckExistFile(path) == 0) {
    return 0;
  }

  code = taosStatFile(path, &sz, NULL, NULL);
  TSDB_CHECK_CODE(code, lino, _error);

  if (sz == 0) {
    return 0;
  }

  // the snapshot payload length is carried as int32_t (bseBuildCurrentSnapFromRaw): reject a
  // corrupt/absurd CURRENT size up front instead of truncating it on the cast or allocating
  // an arbitrary huge buffer
  if (sz > (int64_t)INT32_MAX - (int64_t)sizeof(SBseSnapMeta)) {
    TSDB_CHECK_CODE(code = TSDB_CODE_FILE_CORRUPTED, lino, _error);
  }

  fd = taosOpenFile(path, TD_FILE_READ);
  if (fd == NULL) {
    TSDB_CHECK_CODE(code = terrno, lino, _error);
  }

  pBuf = taosMemoryMalloc(sz);
  if (pBuf == NULL) {
    TSDB_CHECK_CODE(code = terrno, lino, _error);
  }

  if (taosReadFile(fd, pBuf, sz) != sz) {
    // a short read does not necessarily set errno (e.g. CURRENT was concurrently
    // truncated): with terrno == 0 the check below would NOT jump to _error, and a
    // subsequent matching re-stat could then ship a torn buffer (old prefix + new
    // suffix) as a consistent CURRENT - force an explicit error instead
    code = (terrno != 0) ? terrno : TSDB_CODE_INTERNAL_ERROR;
    TSDB_CHECK_CODE(code, lino, _error);
  }

  // CURRENT may be concurrently rewritten between the stat above and the read: re-stat and
  // treat a size change as an unstable file so the caller restarts instead of decoding a
  // torn read (old prefix + new suffix) as a consistent snapshot
  int64_t szNow = 0;
  if (taosStatFile(path, &szNow, NULL, NULL) != 0 || szNow != sz) {
    TSDB_CHECK_CODE(code = TSDB_CODE_INTERNAL_ERROR, lino, _error);
  }

  *ppBuf = pBuf;
  pBuf = NULL;
  *pLen = sz;

_error:
  if (code != 0) {
    bseError("vgId:%d failed to read current file raw at line %d since %s", BSE_VGID(pBse), lino, tstrerror(code));
    taosMemoryFree(pBuf);
  }
  if (taosCloseFile(&fd) != 0 && code == 0) {
    code = terrno;
  }
  return code;
}

// wrap already-read CURRENT bytes as a snapshot payload (SBseSnapMeta header + raw bytes),
// mirroring bseReadCurrentSnap's output format but WITHOUT re-reading the file, so the
// shipped CURRENT is byte-identical to the one the consistency check compared against
static int32_t bseBuildCurrentSnapFromRaw(uint8_t *pRaw, int64_t rawLen, uint8_t **pValue, int32_t *len) {
  int32_t code = 0;
  int32_t lino = 0;

  // keep the int32 payload length in range even if a future caller passes an unchecked len
  if (rawLen < 0 || rawLen > (int64_t)INT32_MAX - (int64_t)sizeof(SBseSnapMeta) || (rawLen > 0 && pRaw == NULL)) {
    return TSDB_CODE_INVALID_PARA;
  }

  uint8_t *pCurrent = (uint8_t *)taosMemoryCalloc(1, sizeof(SBseSnapMeta) + rawLen);
  if (pCurrent == NULL) {
    TSDB_CHECK_CODE(code = terrno, lino, _error);
  }

  if (rawLen > 0) {
    memcpy(pCurrent + sizeof(SBseSnapMeta), pRaw, rawLen);
  }

  SBseSnapMeta *pMeta = (SBseSnapMeta *)(pCurrent);
  pMeta->fileType = BSE_CURRENT_SNAP;

  *pValue = pCurrent;
  *len = (int32_t)(sizeof(SBseSnapMeta) + rawLen);
  pCurrent = NULL;

_error:
  if (code != 0) {
    bseError("failed to build CURRENT snapshot payload since %s", tstrerror(code));
    taosMemoryFree(pCurrent);
  }
  return code;
}

// capture the alive file list and the CURRENT bytes under one rwlock read section: commits
// update commitInfo and rewrite CURRENT under the write lock, so this pair comes from one
// engine state. Reading them in two steps lets a commit land in between and pairs an old
// file list with a newer CURRENT baseline - the snapshot would then ship a CURRENT that
// references files missing from the shipped list.
// publish consistency: a commit writes and fsyncs its temp meta under the read lock (the
// live meta and CURRENT are untouched, data appends are unreferenced by the old meta) and
// then renames the live meta and rewrites CURRENT in ONE write-lock section. The
// end-of-iteration capture below takes the read lock, so if the CURRENT bytes still match
// the baseline, no commit publish happened since open and the iterated data/meta/CURRENT
// are all from the same committed state; otherwise the iterator restarts. A failed CURRENT
// write after the meta rename sets commitInfoDirty; both the initial and the end capture
// refuse to proceed while that flag is set, so the snapshot fails and is retried after the
// next commit refresh of CURRENT.
static int32_t bseSnapCaptureState(SBse *pBse, SArray **ppFileList, uint8_t **ppCurrentRaw,
                                   int64_t *pCurrentLen) {
  int32_t  code = 0;
  int32_t  lino = 0;
  SArray  *pFiles = NULL;
  uint8_t *pRaw = NULL;
  int64_t  rawLen = 0;

  (void)taosThreadRwlockRdlock(&pBse->rwlock);
  // commits mutate commitInfoDirty under the rwlock write lock; if it is set, the
  // in-memory commit file list is ahead of the CURRENT file (a commit published the new
  // meta but the CURRENT write failed). Try to repair CURRENT under the commit locks
  // (same order as bseCommit) before giving up, so an idle vnode can still serve a
  // snapshot after the disk/IO error that caused the failed CURRENT write went away.
  if (pBse->commitInfoDirty) {
    (void)taosThreadRwlockUnlock(&pBse->rwlock);
    (void)taosThreadMutexLock(&pBse->commitMetaMutex);
    (void)taosThreadRwlockWrlock(&pBse->rwlock);
    code = bseCommitInfoFlushDirty(pBse);
    (void)taosThreadRwlockUnlock(&pBse->rwlock);
    (void)taosThreadMutexUnlock(&pBse->commitMetaMutex);
    if (code != TSDB_CODE_SUCCESS) {
      // locks are already released and the out-params are still NULL
      return code;
    }
    (void)taosThreadRwlockRdlock(&pBse->rwlock);
    if (pBse->commitInfoDirty) {
      bseWarn("vgId:%d commit info is still dirty after CURRENT retry, refuse snapshot state capture",
              BSE_VGID(pBse));
      TSDB_CHECK_CODE(code = TSDB_CODE_INTERNAL_ERROR, lino, _error);
    }
  }
  code = bseGetAliveFileList(pBse, &pFiles, 0);
  TSDB_CHECK_CODE(code, lino, _error);
  code = bseReadCurrentRaw(pBse, &pRaw, &rawLen);
  TSDB_CHECK_CODE(code, lino, _error);
  (void)taosThreadRwlockUnlock(&pBse->rwlock);

  *ppFileList = pFiles;
  *ppCurrentRaw = pRaw;
  *pCurrentLen = rawLen;
  return code;

_error:
  (void)taosThreadRwlockUnlock(&pBse->rwlock);
  taosArrayDestroy(pFiles);
  taosMemoryFree(pRaw);
  return code;
}

int32_t bseOpenIter(SBse *pBse, SBseIter **ppIter) {
  int32_t code = 0;
  int32_t line = 0;

  SBseIter *pIter = taosMemoryCalloc(1, sizeof(SBseIter));
  if (pIter == NULL) {
    return TSDB_CODE_OUT_OF_MEMORY;
  }

  SArray *pAliveFile = NULL;
  // capture the alive file list and the CURRENT bytes together (same lock section) as the
  // consistency baseline: bseIterNext compares CURRENT again at the end and restarts the
  // iteration if a commit rewrote it in between
  code = bseSnapCaptureState(pBse, &pAliveFile, &pIter->pCurrentRaw, &pIter->currentRawLen);
  TSDB_CHECK_CODE(code, line, _error);

  pIter->index = 0;
  pIter->pFileSet = pAliveFile;
  pIter->fileType = BSE_TABLE_SNAP;
  pIter->pBse = pBse;

  *ppIter = pIter;

_error:
  if (code != 0) {
    bseError("vgId:%d failed to open iter since %s", BSE_VGID(pBse), tstrerror(code));
    taosMemoryFreeClear(pIter->pCurrentRaw);
    taosMemoryFree(pIter);
    taosArrayDestroy(pAliveFile);
    return code;
  }
  return code;
}

int32_t bseIterNext(SBseIter *pIter, uint8_t **pValue, int32_t *len) {
  int32_t code = 0;
  int32_t lino = 0;

  STableReaderIter *pTableIter = NULL;

_begin:
  if (pIter->fileType == BSE_TABLE_SNAP) {
    pTableIter = pIter->pTableIter;
    if (pTableIter != NULL && tableReaderIterValid(pTableIter)) {
      code = tableReaderIterNext(pTableIter, pValue, len);
      TSDB_CHECK_CODE(code, lino, _error);

      pTableIter->fileType = pIter->fileType;
      if (!tableReaderIterValid(pTableIter)) {
        // current file is over
        tableReaderIterDestroy(pTableIter);
        pIter->pTableIter = NULL;
      } else {
        return code;
      }
    }

    if (pIter->index >= taosArrayGetSize(pIter->pFileSet)) {
      pIter->fileType = BSE_TABLE_META_SNAP;
      pIter->index = 0;
    } else {
      if (pIter->pTableIter != NULL) {
        tableReaderIterDestroy(pIter->pTableIter);
        pIter->pTableIter = NULL;
      }

      SBseLiveFileInfo *pInfo = taosArrayGet(pIter->pFileSet, pIter->index);
      code = tableReaderIterInit(pInfo->timestamp, BSE_TABLE_DATA_TYPE, &pTableIter, pIter->pBse);
      TSDB_CHECK_CODE(code, lino, _error);

      pTableIter->fileType = BSE_TABLE_SNAP;
      code = tableReaderIterNext(pTableIter, pValue, len);
      TSDB_CHECK_CODE(code, lino, _error);

      pIter->pTableIter = pTableIter;

      pIter->index++;
      return code;
    }
  }

  if (pIter->fileType == BSE_TABLE_META_SNAP) {
    pTableIter = pIter->pTableIter;
    if (pTableIter != NULL && tableReaderIterValid(pTableIter)) {
      code = tableReaderIterNext(pTableIter, pValue, len);
      TSDB_CHECK_CODE(code, lino, _error);

      if (!tableReaderIterValid(pTableIter)) {
        tableReaderIterDestroy(pTableIter);
        pIter->pTableIter = NULL;
      } else {
        return code;
      }
    }
    if (pIter->index >= taosArrayGetSize(pIter->pFileSet)) {
      pIter->fileType = BSE_CURRENT_SNAP;
    } else {
      if (pIter->pTableIter != NULL) {
        tableReaderIterDestroy(pIter->pTableIter);
        pIter->pTableIter = NULL;
      }

      SBseLiveFileInfo *pInfo = taosArrayGet(pIter->pFileSet, pIter->index);
      code = tableReaderIterInit(pInfo->timestamp, BSE_TABLE_META_TYPE, &pTableIter, pIter->pBse);
      TSDB_CHECK_CODE(code, lino, _error);

      code = tableReaderIterNext(pTableIter, pValue, len);
      TSDB_CHECK_CODE(code, lino, _error);

      pIter->pTableIter = pTableIter;
      pIter->index++;
      return code;
    }
  }

  if (pIter->fileType == BSE_CURRENT_SNAP) {
    // a commit that landed while we were iterating is invisible to the file list we started
    // from; detect it by comparing the CURRENT file with the baseline captured at open and
    // restart the whole iteration so the snapshot stays self-consistent. Capture the list
    // and CURRENT together under the read lock: reading CURRENT unlocked can race with the
    // temp+rename rewrite and turn a would-be restart into a hard snapshot failure. Restart
    // is safe for the receiver: it opens every file with TRUNC per (fileType, timestamp), so
    // re-sent blocks overwrite instead of duplicating
    SArray  *pNewFileSet = NULL;
    uint8_t *pRaw = NULL;
    int64_t  rawLen = 0;
    code = bseSnapCaptureState(pIter->pBse, &pNewFileSet, &pRaw, &rawLen);
    TSDB_CHECK_CODE(code, lino, _error);

    if (rawLen != pIter->currentRawLen || (rawLen > 0 && memcmp(pRaw, pIter->pCurrentRaw, rawLen) != 0)) {
      if (pIter->retries >= BSE_SNAP_MAX_RESTART) {
        taosMemoryFree(pRaw);
        taosArrayDestroy(pNewFileSet);
        // mark the iterator over: its internal state no longer matches any single snapshot,
        // so further bseIterValid/bseIterNext calls must report invalid instead of resuming
        // from the stale mid-iteration state
        pIter->isOver = 1;
        TSDB_CHECK_CODE(code = TSDB_CODE_INTERNAL_ERROR, lino, _error);
      }
      pIter->retries++;
      bseInfo("vgId:%d, current meta changed during snapshot, restart iteration (retry %d)", BSE_VGID(pIter->pBse),
              pIter->retries);

      if (pIter->pTableIter != NULL) {
        tableReaderIterDestroy(pIter->pTableIter);
        pIter->pTableIter = NULL;
      }
      taosArrayDestroy(pIter->pFileSet);
      pIter->pFileSet = pNewFileSet;
      pNewFileSet = NULL;

      // adopt the fresh pair (list + CURRENT) as the new baseline
      taosMemoryFreeClear(pIter->pCurrentRaw);
      pIter->pCurrentRaw = pRaw;
      pIter->currentRawLen = rawLen;
      pRaw = NULL;

      pIter->index = 0;
      pIter->fileType = BSE_TABLE_SNAP;
      taosMemoryFreeClear(pIter->pCurrentBuf);
      goto _begin;
    }
    taosMemoryFree(pRaw);
    taosArrayDestroy(pNewFileSet);

    if (pIter->currentRawLen == 0) {
      // sender has no CURRENT file (empty BSE): emit nothing, matching the old
      // bseReadCurrentSnap skip. A header-only CURRENT block would make the receiver create
      // an empty CURRENT file, which fails to reload as corrupted
      pIter->fileType = BSE_MAX_SNAP;
      pIter->isOver = 1;
      pIter->pCurrentBuf = NULL;
      return code;
    }

    // ship the EXACT bytes that were just compared against the baseline: re-reading
    // CURRENT (what bseReadCurrentSnap does) opens a window where a commit lands between
    // the compare and the re-read, and the snapshot would ship a CURRENT newer than the
    // file list it was built from - the receiver would then reference data files that were
    // never sent
    code = bseBuildCurrentSnapFromRaw(pIter->pCurrentRaw, pIter->currentRawLen, pValue, len);
    TSDB_CHECK_CODE(code, lino, _error);
    // do read current
    pIter->fileType = BSE_MAX_SNAP;
    pIter->isOver = 1;

    pIter->pCurrentBuf = *pValue;
  } else if (pIter->fileType == BSE_MAX_SNAP) {
    pIter->isOver = 1;
  }

_error:
  if (code != 0) {
    bseError("vgId:%d failed to get next iter since %s", BSE_VGID(pIter->pBse), tstrerror(code));
  }
  return code;
}

void bseIterDestroy(SBseIter *pIter) {
  if (pIter == NULL) {
    return;
  }

  if (pIter->pTableIter != NULL) {
    tableReaderIterDestroy(pIter->pTableIter);
  }

  taosArrayDestroy(pIter->pFileSet);
  if (pIter->pCurrentBuf != NULL) {
    taosMemoryFreeClear(pIter->pCurrentBuf);
  }
  taosMemoryFreeClear(pIter->pCurrentRaw);
  taosMemFree(pIter);
  return;
}
int8_t bseIterValid(SBseIter *pIter) {
  if (pIter == NULL) {
    return 0;
  }
  return pIter->isOver == 0;
}
int8_t bseIterIsOver(SBseIter *pIter) {
  if (pIter == NULL) {
    return 1;
  }
  return pIter->isOver == 1;
}