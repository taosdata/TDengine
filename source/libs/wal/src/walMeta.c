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

#include "cJSON.h"
#include "dmRepair.h"
#include "os.h"
#include "taoserror.h"
#include "tencrypt.h"
#include "tglobal.h"
#include "tutil.h"
#include "walInt.h"

bool FORCE_INLINE walLogExist(SWal* pWal, int64_t ver) {
  return !walIsEmpty(pWal) && walGetFirstVer(pWal) <= ver && walGetLastVer(pWal) >= ver;
}

bool FORCE_INLINE walIsEmpty(SWal* pWal) {
  return (pWal->vers.firstVer == -1 || pWal->vers.lastVer < pWal->vers.firstVer);  // [firstVer, lastVer + 1)
}

int64_t FORCE_INLINE walGetFirstVer(SWal* pWal) { return pWal->vers.firstVer; }

int64_t FORCE_INLINE walGetSnapshotVer(SWal* pWal) { return pWal->vers.snapshotVer; }

int64_t FORCE_INLINE walGetLastVer(SWal* pWal) { return pWal->vers.lastVer; }

int64_t FORCE_INLINE walGetCommittedVer(SWal* pWal) { return pWal->vers.commitVer; }

int64_t FORCE_INLINE walGetAppliedVer(SWal* pWal) { return atomic_load_64(&pWal->vers.appliedVer); }

static FORCE_INLINE bool walShouldDeleteCorruption(const SWal* pWal);

int32_t walSetKeepVersion(SWal *pWal, int64_t ver) {
  int32_t code = 0;

  if (pWal == NULL) {
    wError("failed to set keep version, pWal is NULL");
    return TSDB_CODE_INVALID_PARA;
  }

  // -1 is the valid "release" sentinel (no keep constraint); other negative values are invalid.
  if (ver < -1) {
    wError("vgId:%d, failed to set keep version, invalid ver:%" PRId64, pWal->cfg.vgId, ver);
    return TSDB_CODE_INVALID_PARA;
  }

  TAOS_UNUSED(taosThreadRwlockWrlock(&pWal->mutex));
  
  int64_t oldKeepVersion = pWal->keepVersion;
  pWal->keepVersion = ver;

  // Save metadata to persist keepVersion
  code = walSaveMeta(pWal);

  TAOS_UNUSED(taosThreadRwlockUnlock(&pWal->mutex));

  if (code != TSDB_CODE_SUCCESS) {
    wError("vgId:%d, failed to save wal meta after setting keep version to %" PRId64 " since %s", pWal->cfg.vgId, ver,
           tstrerror(code));
    return code;
  }

  wInfo("vgId:%d, wal keep version set from %" PRId64 " to %" PRId64 " and persisted", pWal->cfg.vgId, oldKeepVersion,
        ver);

  return TSDB_CODE_SUCCESS;
}

static FORCE_INLINE int walBuildMetaName(SWal* pWal, int64_t metaVer, char* buf) {
  return snprintf(buf, WAL_FILE_LEN, "%s%smeta-ver%" PRIi64, pWal->path, TD_DIRSEP, metaVer);
}

static FORCE_INLINE int walBuildTmpMetaName(SWal* pWal, char* buf) {
  return snprintf(buf, WAL_FILE_LEN, "%s%smeta-ver.tmp", pWal->path, TD_DIRSEP);
}

// ---------------------------------------------------------------------------
// WAL segment recovery scan
//
// A segment file is a chain of records, each [SWalCkHead][body], carrying strictly
// consecutive versions. A record body is opaque bytes supplied by whoever proposed the
// entry (a raft peer via TDMT_SYNC_CLIENT_REQUEST, or any client via INSERT), so a body
// may contain a byte sequence that is byte-for-byte indistinguishable from real framing:
// WAL_MAGIC plus the two CRC32 values, none of which is keyed, so all of them can be
// precomputed by whoever chose the body. Recovery must therefore never *search* the file
// for a record boundary -- a magic search lets body content decide the recovered
// lastVer/fileSize, and those in turn decide which committed entries survive, where the
// rebuilt idx entries point, and where later appends are recorded.
//
// Instead the scan starts from a boundary it can trust and walks the chain forward,
// record by record:
//   * an idx entry that is self-consistent (it sits in the slot its own version maps to)
//     and resolves to a header carrying that same version. The idx file is a separate
//     file holding fixed-size {ver, offset} pairs written only by walWriteIndex; nothing
//     in it is ever derived from a record body, so it cannot be forged through the write
//     path; or
//   * offset 0, the first byte of the segment, which is a record boundary by construction.
// Every step then requires the record to lie fully inside the file, to declare a sane
// bodyLen, to pass both checksums, and to carry exactly "previous version + 1". The walk
// stops at the first record that fails any of these and the file is truncated there,
// which is what raft log semantics require anyway (no holes in the log).
//
// Because each step advances by at least sizeof(SWalCkHead) bytes towards a fixed
// fileSize, the walk is also guaranteed to terminate -- the previous window-based scan
// could re-read the same window forever when a forward-stage header check failed.
// ---------------------------------------------------------------------------

// Hard cap on how many idx slots the scan probes backwards while looking for a trusted
// boundary. Giving up and starting from offset 0 is always correct, only slower, so this
// bounds the cost of a pathological idx file without changing the result.
#define WAL_SCAN_IDX_PROBE_MAX 256

typedef struct {
  TdFilePtr pFile;
  int64_t   fileSize;   // size of the segment on disk, fixed for the whole scan
  char*     buf;        // sliding read window over the segment
  int64_t   capacity;   // bytes allocated for buf
  int64_t   bufOffset;  // file offset that buf[0] maps to
  int64_t   bufLen;     // valid bytes currently held in buf
} SWalScanBuf;

// Make the bytes at [offset, offset + need) available in the scan window and hand back a
// pointer to them. On success *ppData is NULL only when offset is at/past EOF; *pAvail
// may be smaller than `need` when the file ends first, which callers treat as a torn
// record rather than an error.
static int32_t walScanBufAt(SWal* pWal, SWalScanBuf* pScan, int64_t offset, int64_t need, char** ppData,
                            int64_t* pAvail) {
  *ppData = NULL;
  *pAvail = 0;

  if (offset < 0 || offset >= pScan->fileSize) {
    TAOS_RETURN(TSDB_CODE_SUCCESS);
  }

  int64_t remain = pScan->fileSize - offset;
  int64_t want = TMIN(need, remain);

  if (offset >= pScan->bufOffset && offset + want <= pScan->bufOffset + pScan->bufLen) {
    *ppData = pScan->buf + (offset - pScan->bufOffset);
    *pAvail = pScan->bufOffset + pScan->bufLen - offset;
    TAOS_RETURN(TSDB_CODE_SUCCESS);
  }

  // refill: always read at least a full scan block so that walking a segment record by
  // record still costs one read per block, not one read per record
  int64_t readSize = TMIN(TMAX(need, (int64_t)WAL_SCAN_BUF_SIZE), remain);
  if (pScan->capacity < readSize) {
    void* ptr = taosMemoryRealloc(pScan->buf, readSize);
    if (ptr == NULL) {
      TAOS_RETURN(terrno);
    }
    pScan->buf = ptr;
    pScan->capacity = readSize;
  }

  pScan->bufOffset = 0;
  pScan->bufLen = 0;

  if (taosLSeekFile(pScan->pFile, offset, SEEK_SET) < 0) {
    wError("vgId:%d, failed to lseek log file since %s, offset:%" PRId64, pWal->cfg.vgId, strerror(ERRNO), offset);
    TAOS_RETURN(terrno);
  }

  int64_t n = taosReadFile(pScan->pFile, pScan->buf, readSize);
  if (n < 0) {
    wError("vgId:%d, failed to read log file since %s, offset:%" PRId64 ", readSize:%" PRId64, pWal->cfg.vgId,
           strerror(ERRNO), offset, readSize);
    TAOS_RETURN(terrno);
  }

  pScan->bufOffset = offset;
  pScan->bufLen = n;

  *ppData = (n > 0) ? pScan->buf : NULL;
  *pAvail = n;

  TAOS_RETURN(TSDB_CODE_SUCCESS);
}

// Validate the single record that is supposed to start at `offset`. `prevVer` is the
// version of the record immediately before it (firstVer - 1 for the first record of a
// segment); the version must be exactly prevVer + 1, which is what keeps a chain from
// ever stepping into a record that the write path never produced.
static int32_t walScanCheckRecord(SWal* pWal, SWalScanBuf* pScan, int64_t offset, int64_t prevVer,
                                  int64_t* pRecordLen, int64_t* pVer) {
  const int64_t walCkHeadSz = sizeof(SWalCkHead);
  const uint64_t magic = WAL_MAGIC;
  char*          data = NULL;
  int64_t        avail = 0;

  *pRecordLen = 0;
  *pVer = -1;

  TAOS_CHECK_RETURN(walScanBufAt(pWal, pScan, offset, walCkHeadSz, &data, &avail));
  if (data == NULL || avail < walCkHeadSz) {
    TAOS_RETURN(TSDB_CODE_WAL_FILE_CORRUPTED);
  }

  // compare the magic bytewise: `offset` is arbitrary, so the header is not aligned
  if (memcmp(data, &magic, sizeof(magic)) != 0) {
    TAOS_RETURN(TSDB_CODE_WAL_FILE_CORRUPTED);
  }

  SWalCkHead* pHead = (SWalCkHead*)data;
  if (walValidHeadCksum(pHead) != 0) {
    TAOS_RETURN(TSDB_CODE_WAL_CHKSUM_MISMATCH);
  }

  // bodyLen is attacker-influenced until the body checksum below passes, and it is used
  // as an unsigned length by the checksum helpers and as an offset delta by every caller,
  // so range-check it before it is used for anything at all
  int32_t plainBodyLen = pHead->head.bodyLen;
  if (!walValidBodyLen(plainBodyLen)) {
    wWarn("vgId:%d, invalid body length:%d in wal entry header, offset:%" PRId64, pWal->cfg.vgId, plainBodyLen, offset);
    TAOS_RETURN(TSDB_CODE_WAL_FILE_CORRUPTED);
  }

  int32_t cryptedBodyLen = plainBodyLen;
  if (pWal->cfg.encryptData.encryptAlgrName[0] != '\0') {
    cryptedBodyLen = ENCRYPTED_LEN(cryptedBodyLen);
  }

  int64_t recordLen = walCkHeadSz + cryptedBodyLen;
  if (offset + recordLen > pScan->fileSize) {
    TAOS_RETURN(TSDB_CODE_WAL_FILE_CORRUPTED);
  }

  // the body checksum needs the whole record resident
  TAOS_CHECK_RETURN(walScanBufAt(pWal, pScan, offset, recordLen, &data, &avail));
  if (data == NULL || avail < recordLen) {
    TAOS_RETURN(TSDB_CODE_WAL_FILE_CORRUPTED);
  }

  pHead = (SWalCkHead*)data;
  TAOS_CHECK_RETURN(decryptBody(&pWal->cfg, pHead, plainBodyLen, __FUNCTION__));

  if (walValidBodyCksum(pHead) != 0) {
    wWarn("vgId:%d, failed to validate checksum of wal entry body, offset:%" PRId64, pWal->cfg.vgId, offset);
    TAOS_RETURN(TSDB_CODE_WAL_CHKSUM_MISMATCH);
  }

  int64_t ver = taosGetInt64Aligned(&pHead->head.version);
  if (ver != prevVer + 1) {
    // Versions in a segment are strictly consecutive. A gap here means the bytes at
    // `offset` are not the record that follows prevVer, however well-formed they look.
    wWarn("vgId:%d, wal entry index:%" PRId64 " does not follow index:%" PRId64 ", offset:%" PRId64, pWal->cfg.vgId,
          ver, prevVer, offset);
    TAOS_RETURN(TSDB_CODE_WAL_FILE_CORRUPTED);
  }

  *pRecordLen = recordLen;
  *pVer = ver;

  TAOS_RETURN(TSDB_CODE_SUCCESS);
}

// Pick the boundary the forward walk starts from: the highest idx slot that resolves to
// a real record, or the start of the segment. Never fails -- any problem with the idx
// file just leaves the caller walking the whole segment, which is always correct.
static int32_t walScanFindAnchor(SWal* pWal, SWalFileInfo* pFileInfo, SWalScanBuf* pScan, int64_t* pAnchorVer,
                                 int64_t* pNextOffset) {
  *pAnchorVer = pFileInfo->firstVer - 1;
  *pNextOffset = 0;

  char fnameStr[WAL_FILE_LEN];
  walBuildIdxName(pWal, pFileInfo->firstVer, fnameStr);

  int64_t idxSize = 0;
  if (taosStatFile(fnameStr, &idxSize, NULL, NULL) < 0) {
    TAOS_RETURN(TSDB_CODE_SUCCESS);
  }

  int64_t entries = idxSize / (int64_t)sizeof(SWalIdxEntry);
  if (entries <= 0) {
    TAOS_RETURN(TSDB_CODE_SUCCESS);
  }

  TdFilePtr pIdxFile = taosOpenFile(fnameStr, TD_FILE_READ);
  if (pIdxFile == NULL) {
    wWarn("vgId:%d, failed to open idx file %s since %s, wal scan starts from the beginning of the segment",
          pWal->cfg.vgId, fnameStr, terrstr());
    TAOS_RETURN(TSDB_CODE_SUCCESS);
  }

  for (int64_t slot = entries - 1, probes = 0; slot >= 0 && probes < WAL_SCAN_IDX_PROBE_MAX; slot--, probes++) {
    SWalIdxEntry entry = {0};

    if (taosLSeekFile(pIdxFile, slot * (int64_t)sizeof(SWalIdxEntry), SEEK_SET) < 0) break;
    if (taosReadFile(pIdxFile, &entry, sizeof(SWalIdxEntry)) != sizeof(SWalIdxEntry)) break;

    // walWriteIndex stores the entry for version v at slot (v - firstVer); an entry that
    // does not satisfy that is leftover garbage, not a usable boundary
    if (entry.ver != pFileInfo->firstVer + slot || entry.offset < 0 || entry.offset >= pScan->fileSize) {
      continue;
    }

    int64_t recordLen = 0;
    int64_t ver = 0;
    if (walScanCheckRecord(pWal, pScan, entry.offset, entry.ver - 1, &recordLen, &ver) != TSDB_CODE_SUCCESS) {
      continue;
    }

    *pAnchorVer = ver;
    *pNextOffset = entry.offset + recordLen;
    wDebug("vgId:%d, wal scan anchored at index:%" PRId64 ", offset:%" PRId64 ", file:%s", pWal->cfg.vgId, ver,
           entry.offset, fnameStr);
    break;
  }

  TAOS_UNUSED(taosCloseFile(&pIdxFile));
  TAOS_RETURN(TSDB_CODE_SUCCESS);
}

int32_t walScanLogGetLastVer(SWal* pWal, int32_t fileIdx, int64_t* lastVer) {
  int32_t       code = 0, lino = 0;
  int64_t       retVer = -1;
  SWalFileInfo* pFileInfo = taosArrayGet(pWal->fileInfoSet, fileIdx);

  // Everything the _err cleanup touches is declared and initialized here, before the
  // first `goto _err` -- jumping over an initializer leaves the variable indeterminate.
  TdFilePtr   pFile = NULL;
  SWalScanBuf scan = {0};
  int64_t     fileSize = 0;
  int64_t     anchorVer = pFileInfo->firstVer - 1;
  int64_t     prevVer = anchorVer;
  int64_t     offset = 0;
  int64_t     lastEntryEndOffset = 0;

  char fnameStr[WAL_FILE_LEN];
  walBuildLogName(pWal, pFileInfo->firstVer, fnameStr);

  TAOS_CHECK_GOTO(taosStatFile(fnameStr, &fileSize, NULL, NULL), &lino, _err);

  pFile = taosOpenFile(fnameStr, TD_FILE_READ | TD_FILE_WRITE);
  TSDB_CHECK_NULL(pFile, code, lino, _err, terrno);

  // ensure size as non-negative
  pFileInfo->fileSize = TMAX(0, pFileInfo->fileSize);

  scan.pFile = pFile;
  scan.fileSize = fileSize;

  TAOS_CHECK_GOTO(walScanFindAnchor(pWal, pFileInfo, &scan, &anchorVer, &offset), &lino, _err);

  prevVer = anchorVer;
  lastEntryEndOffset = offset;
  if (offset > 0) {
    retVer = anchorVer;
  }

  // check recover size
  if (2 * tsWalFsyncDataSizeLimit + offset < fileSize) {
    wWarn("vgId:%d, possibly corrupted WAL range exceeds size limit (i.e, %" PRId64 " bytes), offset:%" PRId64
          ", end:%" PRId64 ", file:%s",
          pWal->cfg.vgId, 2 * tsWalFsyncDataSizeLimit, offset, fileSize, fnameStr);
  }

  // walk the record chain forward from the trusted boundary
  while (offset < fileSize) {
    int64_t recordLen = 0;
    int64_t ver = -1;

    code = walScanCheckRecord(pWal, &scan, offset, prevVer, &recordLen, &ver);
    if (code != TSDB_CODE_SUCCESS) {
      wWarn("vgId:%d, wal entry chain ends at offset:%" PRId64 " of %" PRId64 " since %s, last index:%" PRId64
            ", file:%s",
            pWal->cfg.vgId, offset, fileSize, tstrerror(code), retVer, fnameStr);
      break;
    }

    retVer = ver;
    prevVer = ver;
    offset += recordLen;  // recordLen >= sizeof(SWalCkHead) > 0, so this always progresses
    lastEntryEndOffset = offset;
  }

  if (retVer < 0) {
    code = TSDB_CODE_WAL_LOG_NOT_EXIST;
  }

  // truncate file to remove corruption
  // For Raft log semantics, we must truncate at the last valid entry
  // because log entries must be continuous without gaps
  if (lastEntryEndOffset != fileSize) {
    wWarn("vgId:%d, repair meta truncate file %s to %" PRId64 ", orig size %" PRId64 ", fileIdx:%d",
          pWal->cfg.vgId, fnameStr, lastEntryEndOffset, fileSize, fileIdx);

    if (taosFtruncateFile(pFile, lastEntryEndOffset) < 0) {
      wError("vgId:%d, failed to truncate file %s since %s", pWal->cfg.vgId, fnameStr, strerror(terrno));
      TAOS_CHECK_GOTO(terrno, &lino, _err);
    }

    if (pWal->cfg.level != TAOS_WAL_SKIP && taosFsyncFile(pFile) < 0) {
      wError("failed to fsync file %s since %s", fnameStr, strerror(ERRNO));
      TAOS_CHECK_GOTO(terrno, &lino, _err);
    }
  }

  pFileInfo->fileSize = lastEntryEndOffset;

_err:
  if (code != 0 && code != TSDB_CODE_WAL_LOG_NOT_EXIST) {
    wError("vgId:%d, failed at line %d to scan log file %s since %s", pWal->cfg.vgId, lino, fnameStr, tstrerror(code));
  }
  TAOS_UNUSED(taosCloseFile(&pFile));
  taosMemoryFree(scan.buf);
  *lastVer = retVer;

  TAOS_RETURN(code);
}

static int32_t walRebuildFileInfoSet(SArray* metaLogList, SArray* actualLogList) {
  int metaFileNum = taosArrayGetSize(metaLogList);
  int actualFileNum = taosArrayGetSize(actualLogList);
  int j = 0;

  // both of the lists in asc order
  for (int i = 0; i < actualFileNum; i++) {
    SWalFileInfo* pLogInfo = taosArrayGet(actualLogList, i);
    while (j < metaFileNum) {
      SWalFileInfo* pMetaInfo = taosArrayGet(metaLogList, j);
      if (pMetaInfo->firstVer < pLogInfo->firstVer) {
        j++;
      } else if (pMetaInfo->firstVer == pLogInfo->firstVer) {
        // pLogInfo->diskId comes from the disk scan (walScanActualLogFiles) and always
        // reflects where the file actually, physically lives right now -- meta's diskId
        // may be stale (e.g. disk ids were reassigned, or the whole dataDir tree was
        // moved/repointed since the meta was last saved). Preserve it across the
        // whole-struct copy below instead of letting a stale persisted value win, or
        // walBuildLogName resolves to the wrong path and taosStatFile fails with ENOENT.
        SDiskID scannedDiskId = pLogInfo->diskId;
        (*pLogInfo) = *pMetaInfo;
        pLogInfo->diskId = scannedDiskId;
        j++;
        break;
      } else {
        break;
      }
    }
  }

  taosArrayClear(metaLogList);

  for (int i = 0; i < actualFileNum; i++) {
    SWalFileInfo* pFileInfo = taosArrayGet(actualLogList, i);
    if (NULL == taosArrayPush(metaLogList, pFileInfo)) {
      TAOS_RETURN(terrno);
    }
  }

  return TSDB_CODE_SUCCESS;
}

static void walAlignVersions(SWal* pWal) {
  if (pWal->cfg.committed > 0 && pWal->cfg.committed != pWal->vers.snapshotVer) {
    wWarn("vgId:%d, snapshot index:%" PRId64 " in wal is different from commited index:%" PRId64
          ", in vnode/mnode, align with it",
          pWal->cfg.vgId, pWal->vers.snapshotVer, pWal->cfg.committed);
    pWal->vers.snapshotVer = pWal->cfg.committed;
  }
  if (pWal->vers.snapshotVer < 0 && pWal->vers.firstVer > 0) {
    wWarn("vgId:%d, snapshot index:%" PRId64 " in wal is an invalid value, align it with first index:%" PRId64,
          pWal->cfg.vgId, pWal->vers.snapshotVer, pWal->vers.firstVer);
    pWal->vers.snapshotVer = pWal->vers.firstVer;
  }
  if (pWal->vers.firstVer > pWal->vers.snapshotVer + 1) {
    wWarn("vgId:%d, first index:%" PRId64 " is larger than snapshot index:%" PRId64 " + 1, align with it",
          pWal->cfg.vgId, pWal->vers.firstVer, pWal->vers.snapshotVer);
    pWal->vers.firstVer = pWal->vers.snapshotVer + 1;
  }
  if (pWal->vers.lastVer < pWal->vers.snapshotVer) {
    wWarn("vgId:%d, last index:%" PRId64 " is less than snapshot index:%" PRId64 ", align with it", pWal->cfg.vgId,
          pWal->vers.lastVer, pWal->vers.snapshotVer);
    if (pWal->vers.lastVer < pWal->vers.firstVer) {
      pWal->vers.firstVer = pWal->vers.snapshotVer + 1;
    }
    pWal->vers.lastVer = pWal->vers.snapshotVer;
  }
  // reset commitVer and appliedVer
  pWal->vers.commitVer = pWal->vers.snapshotVer;
  atomic_store_64(&pWal->vers.appliedVer, pWal->vers.snapshotVer);
  wInfo("vgId:%d, reset commitVer to %" PRId64, pWal->cfg.vgId, pWal->vers.commitVer);
}

static int32_t walRepairLogFileTs(SWal* pWal, bool* updateMeta) {
  int32_t sz = taosArrayGetSize(pWal->fileInfoSet);
  int32_t fileIdx = -1;
  int32_t lastCloseTs = 0;
  char    fnameStr[WAL_FILE_LEN] = {0};

  while (++fileIdx < sz - 1) {
    SWalFileInfo* pFileInfo = taosArrayGet(pWal->fileInfoSet, fileIdx);
    if (pFileInfo->closeTs != -1) {
      lastCloseTs = pFileInfo->closeTs;
      continue;
    }

    walBuildLogName(pWal, pFileInfo->firstVer, fnameStr);
    int64_t mtime = 0;
    if (taosStatFile(fnameStr, NULL, &mtime, NULL) < 0) {
      wError("vgId:%d, failed to stat file %s since %s", pWal->cfg.vgId, fnameStr, strerror(ERRNO));

      TAOS_RETURN(terrno);
    }

    if (updateMeta != NULL) *updateMeta = true;
    if (pFileInfo->createTs == -1) pFileInfo->createTs = lastCloseTs;
    pFileInfo->closeTs = mtime;
    lastCloseTs = pFileInfo->closeTs;
  }

  TAOS_RETURN(TSDB_CODE_SUCCESS);
}

// Copy all files in srcDir to dstDir (non-recursive, best-effort).
static int32_t walCopyDirFiles(int32_t vgId, const char* srcDir, const char* dstDir) {
  int32_t  code = TSDB_CODE_SUCCESS;
  TdDirPtr pDir = taosOpenDir(srcDir);
  if (pDir == NULL) {
    wWarn("vgId:%d, failed to open WAL dir %s for backup", vgId, srcDir);
    return TAOS_SYSTEM_ERROR(errno);
  }

  TdDirEntryPtr pEntry;
  while ((pEntry = taosReadDir(pDir)) != NULL) {
    const char* name = taosGetDirEntryName(pEntry);
    if (strcmp(name, ".") == 0 || strcmp(name, "..") == 0) continue;
    if (taosDirEntryIsDir(pEntry)) continue;

    char srcFile[WAL_FILE_LEN + TSDB_FILENAME_LEN];
    char dstFile[WAL_FILE_LEN + TSDB_FILENAME_LEN];
    (void)snprintf(srcFile, sizeof(srcFile), "%s%s%s", srcDir, TD_DIRSEP, name);
    (void)snprintf(dstFile, sizeof(dstFile), "%s%s%s", dstDir, TD_DIRSEP, name);

    int64_t copied = taosCopyFile(srcFile, dstFile);
    if (copied < 0) {
      wWarn("vgId:%d, failed to copy WAL file %s to %s", vgId, srcFile, dstFile);
      code = TAOS_SYSTEM_ERROR(errno);
      // Continue copying remaining files even on partial failure
    } else {
      wDebug("vgId:%d, backed up WAL file %s -> %s (%" PRId64 " bytes)", vgId, srcFile, dstFile, copied);
    }
  }
  (void)taosCloseDir(&pDir);
  return code;
}

// Collect absolute paths of every non-primary mount point that currently holds files
// under pWal->relDir (skipping oldPath, the primary -- caller handles it separately),
// using tfs's own cross-disk directory iterator. Called by walRenameCorruptedDir so that
// backup/clear covers every disk this WAL's history might be spread across, not just the
// primary directory -- otherwise segments on non-primary disks would become permanent
// orphans (never backed up, never cleared) whenever the Sync layer invokes
// walClearCorruption() on a multi-mount-point WAL.
static int32_t walCollectTfsDirs(SWal* pWal, const char* oldPath, SArray* outDirs) {
  int32_t  code = 0;
  int32_t  lino = 0;
  STfsDir* pTDir = NULL;

  if (tfsOpendir(pWal->pTfs, pWal->relDir, &pTDir) != TSDB_CODE_SUCCESS) {
    TAOS_RETURN(TSDB_CODE_SUCCESS);
  }

  for (const STfsFile* pFile = NULL; (pFile = tfsReaddir(pTDir)) != NULL;) {
    if (taosIsDir(pFile->aname)) continue;
    const char* diskPath = tfsGetDiskPath(pWal->pTfs, pFile->did);
    if (diskPath == NULL) continue;

    char dirPath[WAL_PATH_LEN];
    (void)snprintf(dirPath, sizeof(dirPath), "%s%s%s", diskPath, TD_DIRSEP, pWal->relDir);
    if (strcmp(dirPath, oldPath) == 0) continue;

    bool    dup = false;
    int32_t n = (int32_t)taosArrayGetSize(outDirs);
    for (int32_t i = 0; i < n; i++) {
      if (strcmp((char*)taosArrayGet(outDirs, i), dirPath) == 0) {
        dup = true;
        break;
      }
    }
    if (!dup) {
      TSDB_CHECK_NULL(taosArrayPush(outDirs, dirPath), code, lino, _exit, terrno);
    }
  }

  tfsClosedir(pTDir);
  TAOS_RETURN(TSDB_CODE_SUCCESS);

_exit:
  tfsClosedir(pTDir);
  TAOS_RETURN(code);
}

// Backup (if configured) and then either rename-to-.corrupted or remove a single wal
// directory. Reused for the primary directory and, when tfs is bound, every non-primary
// mount point walCollectTfsDirs found.
static int32_t walClearOneCorruptedDir(SWal* pWal, const char* dirPath, int64_t now, bool hasBackupDir) {
  if (hasBackupDir) {
    char backupSubDir[PATH_MAX + 64];
    (void)snprintf(backupSubDir, sizeof(backupSubDir), "%s%swal_vgId%d_%" PRId64, tsWalCorruptionBackupDir,
                   TD_DIRSEP, pWal->cfg.vgId, now);
    // Reuse the same backupSubDir (same vgId + timestamp) across every mount point's
    // call, so all of this vnode's segments land together in one backup folder --
    // <firstVer>.log/.idx/.txn file names never collide across disks for the same vnode.
    wInfo("vgId:%d, backing up corrupted WAL directory %s to %s", pWal->cfg.vgId, dirPath, backupSubDir);
    if (taosMkDir(backupSubDir) != 0 && !taosCheckExistFile(backupSubDir)) {
      wWarn("vgId:%d, failed to create backup dir %s, skip backup of %s", pWal->cfg.vgId, backupSubDir, dirPath);
    } else {
      int32_t backupCode = walCopyDirFiles(pWal->cfg.vgId, dirPath, backupSubDir);
      if (backupCode != TSDB_CODE_SUCCESS) {
        wWarn("vgId:%d, partial failure during WAL backup of %s to %s", pWal->cfg.vgId, dirPath, backupSubDir);
      } else {
        wInfo("vgId:%d, successfully backed up corrupted WAL %s to %s", pWal->cfg.vgId, dirPath, backupSubDir);
      }
    }

    char newPath[WAL_FILE_LEN + 32];
    (void)snprintf(newPath, sizeof(newPath), "%s.corrupted.%" PRId64, dirPath, now);
    wInfo("vgId:%d, renaming corrupted WAL directory from %s to %s", pWal->cfg.vgId, dirPath, newPath);
    if (taosRenameFile(dirPath, newPath) != 0) {
      int32_t code = TAOS_SYSTEM_ERROR(errno);
      wError("vgId:%d, failed to rename WAL directory from %s to %s since %s", pWal->cfg.vgId, dirPath, newPath,
             tstrerror(code));
      TAOS_RETURN(code);
    }
  } else {
    wInfo("vgId:%d, removing corrupted WAL directory %s", pWal->cfg.vgId, dirPath);
    taosRemoveDir(dirPath);
  }

  TAOS_RETURN(TSDB_CODE_SUCCESS);
}

static int32_t walRenameCorruptedDir(SWal* pWal) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  char    oldPath[WAL_FILE_LEN];
  int64_t now = taosGetTimestampMs();
  SArray* extraDirs = NULL;  // SArray<char[WAL_PATH_LEN]>, non-primary mount points

  // Close all open file handles before renaming the directory
  // This is critical especially for Windows systems where open files prevent directory rename
  if (pWal->pLogFile != NULL) {
    wDebug("vgId:%d, closing log file before renaming corrupted directory", pWal->cfg.vgId);
    (void)taosCloseFile(&pWal->pLogFile);
    pWal->pLogFile = NULL;
  }
  if (pWal->pIdxFile != NULL) {
    wDebug("vgId:%d, closing idx file before renaming corrupted directory", pWal->cfg.vgId);
    (void)taosCloseFile(&pWal->pIdxFile);
    pWal->pIdxFile = NULL;
  }

  // Build old path
  tstrncpy(oldPath, pWal->path, sizeof(oldPath));

  bool hasBackupDir = (tsWalCorruptionBackupDir[0] != '\0');

  if (pWal->pTfs != NULL) {
    extraDirs = taosArrayInit(4, WAL_PATH_LEN);
    TSDB_CHECK_NULL(extraDirs, code, lino, _exit, terrno);
    // Best-effort: a failure to enumerate non-primary mount points should not abort
    // clearing the primary directory below.
    int32_t collectCode = walCollectTfsDirs(pWal, oldPath, extraDirs);
    if (collectCode != TSDB_CODE_SUCCESS) {
      wWarn("vgId:%d, failed to enumerate non-primary wal mount points since %s (continuing with primary only)",
            pWal->cfg.vgId, tstrerror(collectCode));
    }
  }

  TAOS_CHECK_EXIT(walClearOneCorruptedDir(pWal, oldPath, now, hasBackupDir));

  if (extraDirs != NULL) {
    int32_t n = (int32_t)taosArrayGetSize(extraDirs);
    for (int32_t i = 0; i < n; i++) {
      const char* dirPath = (char*)taosArrayGet(extraDirs, i);
      // Best-effort for non-primary disks too: log and continue rather than aborting the
      // whole clear-corruption flow because one secondary mount point had an issue.
      int32_t subCode = walClearOneCorruptedDir(pWal, dirPath, now, hasBackupDir);
      if (subCode != TSDB_CODE_SUCCESS) {
        wWarn("vgId:%d, failed to clear corrupted dir %s since %s (continuing)", pWal->cfg.vgId, dirPath,
              tstrerror(subCode));
      }
    }
  }

  // Clear the fileInfoSet
  taosArrayClear(pWal->fileInfoSet);

  // Recreate the primary WAL directory. Non-primary directories are recreated lazily by
  // tfsMkdirRecurAt the next time walRollImpl picks that disk again -- no need to
  // eagerly recreate every mount point here.
  if (taosMkDir(oldPath) != 0) {
    code = TAOS_SYSTEM_ERROR(errno);
    wError("vgId:%d, failed to recreate WAL directory %s since %s", pWal->cfg.vgId, oldPath, tstrerror(code));
    TAOS_CHECK_GOTO(code, &lino, _exit);
  }

  // Reset WAL version information
  pWal->vers.firstVer = -1;
  pWal->vers.lastVer = -1;
  pWal->writeCur = -1;
  pWal->totSize = 0;

  wInfo("vgId:%d, successfully cleared corrupted WAL directory and recreated a new one", pWal->cfg.vgId);

_exit:
  taosArrayDestroy(extraDirs);
  if (code != TSDB_CODE_SUCCESS) {
    wError("vgId:%d, failed to rename corrupted WAL directory since %s, at line:%d", pWal->cfg.vgId, tstrerror(code),
           lino);
  }
  TAOS_RETURN(code);
}

// Clear a corrupted WAL and reset it to a valid empty state anchored at commitIndex.
// This is the public interface for the Sync layer to call when it detects a WAL
// head-loss that cannot be recovered by repair alone.
int32_t walClearCorruption(SWal* pWal, int64_t commitIndex) {
  if (!walShouldDeleteCorruption(pWal)) {
    wWarn("vgId:%d, WAL corruption clear requested but not permitted by configuration", pWal->cfg.vgId);
    TAOS_RETURN(TSDB_CODE_WAL_LOG_INCOMPLETE);
  }

  wInfo("vgId:%d, clearing WAL corruption, anchoring at commitIndex:%" PRId64, pWal->cfg.vgId, commitIndex);

  int32_t code = walRenameCorruptedDir(pWal);
  if (code != TSDB_CODE_SUCCESS) {
    wError("vgId:%d, failed to clear corrupted WAL directory since %s", pWal->cfg.vgId, tstrerror(code));
    TAOS_RETURN(code);
  }

  // Mirror the state walRestoreFromSnapshot sets so that the WAL is in a
  // well-defined empty-but-anchored state: [commitIndex+1, commitIndex].
  pWal->vers.firstVer = commitIndex + 1;
  pWal->vers.lastVer = commitIndex;
  pWal->vers.commitVer = commitIndex;
  pWal->vers.snapshotVer = commitIndex;
  pWal->vers.verInSnapshotting = -1;
  pWal->lastRollSeq = -1;

  wInfo("vgId:%d, WAL corruption cleared, firstVer:%" PRId64 ", lastVer:%" PRId64, pWal->cfg.vgId, pWal->vers.firstVer,
        pWal->vers.lastVer);
  TAOS_RETURN(TSDB_CODE_SUCCESS);
}

static int32_t walLogEntriesComplete(SWal* pWal) {
  int32_t sz = taosArrayGetSize(pWal->fileInfoSet);
  bool    complete = true;
  int32_t fileIdx = -1;
  int64_t index = pWal->vers.firstVer;

  while (++fileIdx < sz) {
    SWalFileInfo* pFileInfo = taosArrayGet(pWal->fileInfoSet, fileIdx);
    if (pFileInfo->firstVer != index) {
      break;
    }
    index = pFileInfo->lastVer + ((fileIdx + 1 < sz) ? 1 : 0);
  }
  // empty is regarded as complete
  if (sz != 0) {
    complete = (index == pWal->vers.lastVer);
  }

  if (!complete) {
    wError("vgId:%d, WAL log entries incomplete in range [%" PRId64 ", %" PRId64 "], index:%" PRId64
           ", snaphot index:%" PRId64,
           pWal->cfg.vgId, pWal->vers.firstVer, pWal->vers.lastVer, index, pWal->vers.snapshotVer);
    if (walShouldDeleteCorruption(pWal)) {
      TAOS_RETURN(walRenameCorruptedDir(pWal));
    } else {
      TAOS_RETURN(TSDB_CODE_WAL_LOG_INCOMPLETE);
    }
  } else {
    TAOS_RETURN(TSDB_CODE_SUCCESS);
  }
}

static int32_t walTrimIdxFile(SWal* pWal, int32_t fileIdx) {
  int32_t   code = TSDB_CODE_SUCCESS;
  int32_t   lino = 0;
  TdFilePtr pFile = NULL;

  SWalFileInfo* pFileInfo = taosArrayGet(pWal->fileInfoSet, fileIdx);
  TSDB_CHECK_NULL(pFileInfo, code, lino, _exit, terrno);

  char fnameStr[WAL_FILE_LEN];
  walBuildIdxName(pWal, pFileInfo->firstVer, fnameStr);

  int64_t fileSize = 0;
  TAOS_CHECK_EXIT(taosStatFile(fnameStr, &fileSize, NULL, NULL) != 0);

  int64_t records = TMAX(0, pFileInfo->lastVer - pFileInfo->firstVer + 1);
  int64_t lastEndOffset = records * sizeof(SWalIdxEntry);

  if (fileSize <= lastEndOffset) TAOS_RETURN(TSDB_CODE_SUCCESS);

  pFile = taosOpenFile(fnameStr, TD_FILE_READ | TD_FILE_WRITE);
  TSDB_CHECK_NULL(pFile, code, lino, _exit, terrno);

  wInfo("vgId:%d, trim idx file %s, size:%" PRId64 ", offset:%" PRId64, pWal->cfg.vgId, fnameStr, fileSize,
        lastEndOffset);

  TAOS_CHECK_EXIT(taosFtruncateFile(pFile, lastEndOffset));

_exit:
  if (code != TSDB_CODE_SUCCESS) {
    wError("vgId:%d, failed to trim idx file %s since %s", pWal->cfg.vgId, fnameStr, tstrerror(code));
  }

  (void)taosCloseFile(&pFile);
  TAOS_RETURN(code);
}

static void printFileSet(int32_t vgId, SArray* fileSet, const char* str) {
  int32_t sz = taosArrayGetSize(fileSet);
  for (int32_t i = 0; i < sz; i++) {
    SWalFileInfo* pFileInfo = taosArrayGet(fileSet, i);
    wTrace("vgId:%d, %s-%d, first index:%" PRId64 ", last index:%" PRId64 ", fileSize:%" PRId64
           ", syncedOffset:%" PRId64 ", createTs:%" PRId64 ", closeTs:%" PRId64,
           vgId, str, i, pFileInfo->firstVer, pFileInfo->lastVer, pFileInfo->fileSize, pFileInfo->syncedOffset,
           pFileInfo->createTs, pFileInfo->closeTs);
  }
}

void walRegfree(regex_t* ptr) {
  if (ptr == NULL) {
    return;
  }
  regfree(ptr);
}

static FORCE_INLINE bool walShouldDeleteCorruption(const SWal* pWal) {
  return tsWalDeleteOnCorruption || dmRepairNeedWalRepair(pWal->cfg.vgId);
}

// Scan for actual .log segment files on disk. When pWal->pTfs is bound, a historical
// segment may live on any level-0 mount point, so this walks pWal->relDir across every
// tfs-managed disk (mirroring how tsdb itself walks tfs directories via tfsOpendir/
// tfsReaddir, see tsdbFS2.c) instead of scanning only pWal->path -- otherwise segments
// placed on non-primary disks would look "missing" and get silently dropped from
// fileInfoSet by walRebuildFileInfoSet below, permanently losing WAL data on the next
// walSaveMeta().
static int32_t walScanActualLogFiles(SWal* pWal, regex_t* pLogRegPattern, SArray* actualLog) {
  if (pWal->pTfs == NULL) {
    TdDirPtr pDir = taosOpenDir(pWal->path);
    if (pDir == NULL) {
      TAOS_RETURN(terrno);
    }

    TdDirEntryPtr pDirEntry;
    while ((pDirEntry = taosReadDir(pDir)) != NULL) {
      char* name = taosDirEntryBaseName(taosGetDirEntryName(pDirEntry));
      if (regexec(pLogRegPattern, name, 0, NULL, 0) == 0) {
        int64_t firstVer = -1;
        int32_t consumed = 0;
        // The regex's unescaped "." can match any single char, so a match doesn't
        // guarantee the name is actually "<digits>.log". sscanf's return value alone
        // isn't enough either: for e.g. "123xlog", "%lld" greedily consumes "123" and
        // succeeds (return value 1) before the literal ".log" fails to match "xlog" and
        // scanning stops -- a failed literal match doesn't undo the already-completed
        // conversion. %n records how many bytes were actually consumed once the whole
        // format string (conversion + literal ".log") matches, so comparing it against
        // strlen(name) is what actually proves the name is exactly "<digits>.log".
        if (sscanf(name, "%" PRId64 ".log%n", &firstVer, &consumed) != 1 || firstVer < 0 ||
            (size_t)consumed != strlen(name)) {
          continue;
        }
        SWalFileInfo fileInfo;
        (void)memset(&fileInfo, -1, sizeof(SWalFileInfo));
        fileInfo.firstVer = firstVer;
        // Sentinel must match walRollFileInfo/walMetaDeserialize's {level:0, id:-1}, not
        // the raw memset {-1,-1} -- walResolveFileDir treats both identically (id<0 means
        // "use pWal->path"), but a mismatched diskLevel would make walMetaSerialize's
        // output differ from a run that never rescanned, breaking byte-for-byte meta
        // round-tripping (see WalKeepEnv.readOldMeta).
        fileInfo.diskId.level = 0;
        if (taosArrayPush(actualLog, &fileInfo) == NULL) {
          int32_t code = terrno;
          TAOS_UNUSED(taosCloseDir(&pDir));
          TAOS_RETURN(code);
        }
      }
    }
    TAOS_UNUSED(taosCloseDir(&pDir));
    TAOS_RETURN(TSDB_CODE_SUCCESS);
  }

  STfsDir* pTDir = NULL;
  int32_t  code = tfsOpendir(pWal->pTfs, pWal->relDir, &pTDir);
  if (code != TSDB_CODE_SUCCESS) {
    TAOS_RETURN(code);
  }

  char bname[TSDB_FILENAME_LEN];
  for (const STfsFile* pFile = NULL; (pFile = tfsReaddir(pTDir)) != NULL;) {
    if (taosIsDir(pFile->aname)) continue;
    tstrncpy(bname, pFile->aname, sizeof(bname));
    char* name = taosDirEntryBaseName(bname);
    if (regexec(pLogRegPattern, name, 0, NULL, 0) == 0) {
      int64_t firstVer = -1;
      int32_t consumed = 0;
      // Same check as the single-mount branch above: don't trust a regex match alone,
      // and don't trust sscanf's return value alone either -- confirm the whole name was
      // consumed by comparing %n's count against strlen(name).
      if (sscanf(name, "%" PRId64 ".log%n", &firstVer, &consumed) != 1 || firstVer < 0 ||
          (size_t)consumed != strlen(name)) {
        continue;
      }
      SWalFileInfo fileInfo;
      (void)memset(&fileInfo, -1, sizeof(SWalFileInfo));
      fileInfo.firstVer = firstVer;
      fileInfo.diskId = pFile->did;
      if (taosArrayPush(actualLog, &fileInfo) == NULL) {
        code = terrno;
        tfsClosedir(pTDir);
        TAOS_RETURN(code);
      }
    }
  }
  tfsClosedir(pTDir);
  TAOS_RETURN(TSDB_CODE_SUCCESS);
}

// Physically delete segment files that the meta file no longer references because they
// were already retired, and drop them from the scan result.
//
// This is the upgrade path for clusters that ran a build where retention could not
// unlink segments on non-primary mount points. Those segments were removed from meta but
// survived on disk. walScanActualLogFiles walks every tfs mount, so on restart they come
// back into the scan result and walRebuildFileInfoSet reinserts them -- and because
// placement rotates across mounts, the survivors are not contiguous (the ones that had
// landed on the primary mount really were deleted). walLogEntriesComplete then sees a
// hole and, with walDeleteOnCorruption on by default, renames away the entire WAL
// directory.
//
// So the orphans have to go before the completeness check runs, not at the next
// retention cycle -- walOpen never gets that far.
//
// The oldest segment in the loaded meta is the authority: meta's first index is always
// exactly some segment's firstVer (both walEndSnapshot and this repair pass derive it
// from the oldest entry), so anything strictly below it lies entirely outside the live
// range and is garbage. Segments at or above it are left alone -- including ones newer
// than meta knows about, which are legitimately recovered by the existing rebuild.
//
// The minimum is computed by scanning rather than reading fileInfoSet[0]: the array is
// kept in ascending order at runtime, but walMetaDeserialize pushes entries in whatever
// order the meta file lists them without sorting. Trusting index 0 would mean a
// hand-edited or reordered meta file yields too high a bound and deletes live segments.
// n is tiny, so the scan is free insurance against deleting real data.
//
// vers.firstVer is folded in as a second, independent lower bound. walOpen only warns
// when walLoadMeta fails, so a meta file that fails to parse midway through its file
// list still reaches this point with a partially populated fileInfoSet. vers.firstVer is
// read out of the "meta" object before that list, so it survives such a parse and caps
// the bound back down. In a healthy meta the two agree exactly (walEndSnapshot derives
// one from the other); taking the lower of them only ever purges less, never more.
//
// When meta carries no usable segment at all (lost, or a fresh WAL) there is nothing to
// compare against, so nothing is purged and behavior is unchanged.
static void walPurgeOrphanLogFiles(SWal* pWal, SArray* actualLog) {
  int32_t metaFileNum = taosArrayGetSize(pWal->fileInfoSet);
  if (metaFileNum <= 0) return;

  int64_t oldestInMeta = INT64_MAX;
  for (int32_t i = 0; i < metaFileNum; i++) {
    int64_t firstVer = ((SWalFileInfo*)taosArrayGet(pWal->fileInfoSet, i))->firstVer;
    if (firstVer >= 0 && firstVer < oldestInMeta) oldestInMeta = firstVer;
  }
  if (pWal->vers.firstVer >= 0) oldestInMeta = TMIN(oldestInMeta, pWal->vers.firstVer);

  // No valid firstVer in meta, or the live range already starts at the very first
  // version: either way nothing can be below it.
  if (oldestInMeta == INT64_MAX || oldestInMeta == 0) return;

  int32_t sz = taosArrayGetSize(actualLog);
  int32_t keep = 0;
  int32_t purged = 0;

  for (int32_t i = 0; i < sz; i++) {
    SWalFileInfo* pInfo = (SWalFileInfo*)taosArrayGet(actualLog, i);

    if (pInfo->firstVer >= oldestInMeta) {
      if (keep != i) {
        *(SWalFileInfo*)taosArrayGet(actualLog, keep) = *pInfo;
      }
      keep++;
      continue;
    }

    // Resolve through the diskId the scan recorded, not through fileInfoSet: meta does
    // not reference this segment at all, so the usual reverse lookup cannot find it.
    char segDir[WAL_PATH_LEN];
    char fnameStr[WAL_FILE_LEN];
    walResolveFileDirAt(pWal, pInfo->diskId, segDir, sizeof(segDir));

    walBuildLogNameAt(segDir, pInfo->firstVer, fnameStr);
    if (taosRemoveFile(fnameStr) < 0 && ERRNO != ENOENT) {
      wError("vgId:%d, failed to remove orphan wal log file %s since %s", pWal->cfg.vgId, fnameStr, strerror(ERRNO));
    } else {
      wInfo("vgId:%d, removed orphan wal log file %s, below first index:%" PRId64 " in meta", pWal->cfg.vgId, fnameStr,
            oldestInMeta);
    }

    walBuildIdxNameAt(segDir, pInfo->firstVer, fnameStr);
    if (taosRemoveFile(fnameStr) < 0 && ERRNO != ENOENT) {
      wError("vgId:%d, failed to remove orphan wal idx file %s since %s", pWal->cfg.vgId, fnameStr, strerror(ERRNO));
    }

    purged++;
  }

  if (purged > 0) {
    taosArrayPopTailBatch(actualLog, sz - keep);
    wWarn("vgId:%d, purged %d orphan wal segment(s) left behind below first index:%" PRId64
          " in meta, likely leaked by an older build that could not delete segments on non-primary mount points",
          pWal->cfg.vgId, purged, oldestInMeta);
  }
}

int32_t walCheckAndRepairMeta(SWal* pWal) {
  // load log files, get first/snapshot/last version info
  int32_t     code = 0;
  int32_t     lino = 0;
  const char* logPattern = "^[0-9]+.log$";
  const char* idxPattern = "^[0-9]+.idx$";
  regex_t     logRegPattern, idxRegPattern;
  SArray*     actualLog = NULL;

  wInfo("vgId:%d, begin to repair meta, wal path:%s, first index:%" PRId64 ", last index:%" PRId64
        ", snapshot index:%" PRId64,
        pWal->cfg.vgId, pWal->path, pWal->vers.firstVer, pWal->vers.lastVer, pWal->vers.snapshotVer);

  TAOS_CHECK_EXIT_SET_CODE(regcomp(&logRegPattern, logPattern, REG_EXTENDED), code, terrno);

  TAOS_CHECK_EXIT_SET_CODE(regcomp(&idxRegPattern, idxPattern, REG_EXTENDED), code, terrno);

  actualLog = taosArrayInit(8, sizeof(SWalFileInfo));
  TSDB_CHECK_NULL(actualLog, code, lino, _exit, terrno);

  TAOS_CHECK_EXIT(walScanActualLogFiles(pWal, &logRegPattern, actualLog));

  taosArraySort(actualLog, compareWalFileInfo);

  wInfo("vgId:%d, actual log file, wal path:%s, num:%d", pWal->cfg.vgId, pWal->path,
        (int32_t)taosArrayGetSize(actualLog));
  printFileSet(pWal->cfg.vgId, actualLog, "actual log file");

  // Drop segments meta already retired before anything downstream can trip over the
  // holes they leave in the version range (see walPurgeOrphanLogFiles).
  walPurgeOrphanLogFiles(pWal, actualLog);

  int     metaFileNum = taosArrayGetSize(pWal->fileInfoSet);
  int     actualFileNum = taosArrayGetSize(actualLog);
  int64_t firstVerPrev = pWal->vers.firstVer;
  int64_t lastVerPrev = pWal->vers.lastVer;
  int64_t totSize = 0;
  bool    updateMeta = (metaFileNum != actualFileNum);

  // rebuild meta of file info
  TAOS_CHECK_EXIT(walRebuildFileInfoSet(pWal->fileInfoSet, actualLog));

  wInfo("vgId:%d, log file in meta, wal path:%s, num:%d", pWal->cfg.vgId, pWal->path,
        (int32_t)taosArrayGetSize(pWal->fileInfoSet));
  printFileSet(pWal->cfg.vgId, pWal->fileInfoSet, "log file in meta");

  int32_t sz = taosArrayGetSize(pWal->fileInfoSet);

  // scan and determine the lastVer
  int32_t fileIdx = sz;

  while (--fileIdx >= 0) {
    char          fnameStr[WAL_FILE_LEN];
    int64_t       fileSize = 0;
    SWalFileInfo* pFileInfo = taosArrayGet(pWal->fileInfoSet, fileIdx);

    walBuildLogName(pWal, pFileInfo->firstVer, fnameStr);
    wDebug("vgId:%d, check file %s", pWal->cfg.vgId, fnameStr);
    TAOS_CHECK_EXIT(taosStatFile(fnameStr, &fileSize, NULL, NULL));

    if (pFileInfo->lastVer >= pFileInfo->firstVer && fileSize == pFileInfo->fileSize &&
        !(fileIdx == sz - 1 && tsWalForceRepair)) {
      wDebug("vgId:%d, file %s is valid, fileSize:%" PRId64 ", fileSize in meta:%" PRId64, pWal->cfg.vgId, fnameStr,
            fileSize, pFileInfo->fileSize);
      totSize += pFileInfo->fileSize;
      continue;
    }
    if (fileSize != 0) {
      wWarn("vgId:%d, going to repair file %s, fileSize:%" PRId64 ", fileSize in meta:%" PRId64 ", LastVer:%" PRId64
            ", firstVer:%" PRId64 ", forceRepair:%d",
            pWal->cfg.vgId, fnameStr, fileSize, pFileInfo->fileSize, pFileInfo->lastVer, pFileInfo->firstVer,
            tsWalForceRepair);
    }
    updateMeta = true;

    TAOS_CHECK_EXIT(walTrimIdxFile(pWal, fileIdx));

    int64_t lastVer = -1;
    code = walScanLogGetLastVer(pWal, fileIdx, &lastVer);
    if (lastVer < 0) {
      if (code != TSDB_CODE_WAL_LOG_NOT_EXIST) {
        wError("vgId:%d, failed to scan wal last index since %s", pWal->cfg.vgId, tstrerror(code));
        if (walShouldDeleteCorruption(pWal)) {
          TAOS_RETURN(walRenameCorruptedDir(pWal));
        }
        goto _exit;
      }
      // empty log file
      lastVer = pFileInfo->firstVer - 1;

      code = TSDB_CODE_SUCCESS;
    } else if (code != TSDB_CODE_SUCCESS) {
      // The scan found a valid record chain and reports why it stopped (torn tail,
      // checksum mismatch, a record that does not continue the chain, ...). It already
      // truncated the file at the last intact record, which is the repair we want, so
      // recovery continues -- but clear the diagnostic here instead of leaving it in
      // `code` for some later step to be judged by.
      wWarn("vgId:%d, repaired file %s by dropping the damaged tail since %s", pWal->cfg.vgId, fnameStr,
            tstrerror(code));
      code = TSDB_CODE_SUCCESS;
    }
    wInfo("vgId:%d, repaired file %s, last index:%" PRId64 ", fileSize:%" PRId64 ", fileSize in meta:%" PRId64,
          pWal->cfg.vgId, fnameStr, lastVer, fileSize, pFileInfo->fileSize);

    // update lastVer
    pFileInfo->lastVer = lastVer;
    totSize += pFileInfo->fileSize;
  }

  // reset vers info and so on
  actualFileNum = taosArrayGetSize(pWal->fileInfoSet);
  pWal->writeCur = actualFileNum - 1;
  pWal->totSize = totSize;
  pWal->vers.lastVer = -1;
  if (actualFileNum > 0) {
    pWal->vers.firstVer = ((SWalFileInfo*)taosArrayGet(pWal->fileInfoSet, 0))->firstVer;
    pWal->vers.lastVer = ((SWalFileInfo*)taosArrayGetLast(pWal->fileInfoSet))->lastVer;
  }
  walAlignVersions(pWal);

  // repair ts of files
  TAOS_CHECK_EXIT(walRepairLogFileTs(pWal, &updateMeta));

  wInfo("vgId:%d, log file after repair, wal path:%s, num:%d", pWal->cfg.vgId, pWal->path,
        (int32_t)taosArrayGetSize(pWal->fileInfoSet));
  printFileSet(pWal->cfg.vgId, pWal->fileInfoSet, "file after repair");
  // update meta file
  if (updateMeta) {
    TAOS_CHECK_EXIT(walSaveMeta(pWal));
  }

  TAOS_CHECK_EXIT(walLogEntriesComplete(pWal));

  wInfo("vgId:%d, success to repair meta, wal path:%s, first index:%" PRId64 ", last index:%" PRId64
        ", snapshot index:%" PRId64,
        pWal->cfg.vgId, pWal->path, pWal->vers.firstVer, pWal->vers.lastVer, pWal->vers.snapshotVer);
_exit:
  if (code != TSDB_CODE_SUCCESS) {
    wError("vgId:%d, failed to repair meta since %s, at line:%d", pWal->cfg.vgId, tstrerror(code), lino);
  }
  taosArrayDestroy(actualLog);
  walRegfree(&logRegPattern);
  walRegfree(&idxRegPattern);

  return code;
}

static int32_t walReadLogHead(TdFilePtr pLogFile, int64_t offset, SWalCkHead* pCkHead) {
  if (offset < 0) return TSDB_CODE_WAL_FILE_CORRUPTED;

  if (taosLSeekFile(pLogFile, offset, SEEK_SET) < 0) {
    return terrno != 0 ? terrno : TSDB_CODE_WAL_FILE_CORRUPTED;
  }

  // A short read is corruption, not a system error: taosReadFile returns the number
  // of bytes actually read (0 at EOF, partial on truncation) without touching terrno,
  // so a stale terrno (or 0) must never leak out here -- callers treat a zero return
  // as "valid head" and would rebuild idx entries from garbage. Only a negative return
  // (a real read error) carries a meaningful terrno.
  int64_t n = taosReadFile(pLogFile, pCkHead, sizeof(SWalCkHead));
  if (n != sizeof(SWalCkHead)) {
    return (n < 0 && terrno != 0) ? terrno : TSDB_CODE_WAL_FILE_CORRUPTED;
  }

  if (pCkHead->magic != WAL_MAGIC) return TSDB_CODE_WAL_FILE_CORRUPTED;

  if (walValidHeadCksum(pCkHead) != 0) return TSDB_CODE_WAL_CHKSUM_MISMATCH;

  // callers advance an idx offset by this length, so it must be a usable one
  if (!walValidBodyLen(pCkHead->head.bodyLen)) return TSDB_CODE_WAL_FILE_CORRUPTED;

  return TSDB_CODE_SUCCESS;
}

// Size alone does not prove an idx file is usable. The Windows write path can leave the
// file at the expected length while a slot is a zero-filled hole (TD_FILE_APPEND does
// not append there, see walWriteIndex), and a partially flushed write can do the same on
// any platform. Validate that every slot names the version it is supposed to and points
// inside the log, and that the final entry still resolves to the record it names; when
// any of that fails the caller rebuilds the file from the durable log.
static bool walIdxFileIsConsistent(SWal* pWal, SWalFileInfo* pFileInfo, int64_t expected) {
  if (expected <= 0) return true;

  char fnameStr[WAL_FILE_LEN];
  walBuildIdxName(pWal, pFileInfo->firstVer, fnameStr);

  TdFilePtr pIdxFile = taosOpenFile(fnameStr, TD_FILE_READ);
  if (pIdxFile == NULL) {
    // The file exists (walCheckAndRepairIdxFile only calls us after the stat already
    // matched), so a read-open failure here is a real error, not a missing file. The
    // rebuild below reopens it for write and reports that error; log it here too so
    // the original failure stays visible before the rebuild attempt.
    wWarn("vgId:%d, failed to open idx file %s for consistency check since %s", pWal->cfg.vgId, fnameStr, terrstr());
    return false;
  }

  bool         ok = true;
  int64_t      done = 0;
  int64_t      prevOffset = -1;
  SWalIdxEntry entries[1024];
  while (ok && done < expected) {
    int32_t want = (int32_t)TMIN((int64_t)(sizeof(entries) / sizeof(entries[0])), expected - done);
    int64_t pos = done * (int64_t)sizeof(SWalIdxEntry);
    if (taosLSeekFile(pIdxFile, pos, SEEK_SET) != pos ||
        taosReadFile(pIdxFile, entries, (int64_t)want * sizeof(SWalIdxEntry)) !=
            (int64_t)want * sizeof(SWalIdxEntry)) {
      ok = false;
      break;
    }

    for (int32_t i = 0; i < want; ++i) {
      SWalIdxEntry* pEntry = &entries[i];
      int64_t       ver = pFileInfo->firstVer + done + i;
      if (pEntry->ver != ver || pEntry->offset < 0 || pEntry->offset >= pFileInfo->fileSize) {
        ok = false;
        break;
      }
      // Records are appended contiguously, so a slot that does not move forward cannot
      // describe the log this idx file is paired with.
      if (pEntry->offset <= prevOffset) {
        ok = false;
        break;
      }
      prevOffset = pEntry->offset;
    }
    if (ok) {
      done += want;
    }
  }

  // The last entry is the one raft reads to derive its last term. Even a slot whose
  // {ver, offset} looks self-consistent must be checked against the log head it points
  // at, or a stale offset would survive repair and fail the first election read.
  if (ok) {
    SWalIdxEntry lastEntry = {0};
    int64_t      lastPos = (expected - 1) * (int64_t)sizeof(SWalIdxEntry);
    if (taosLSeekFile(pIdxFile, lastPos, SEEK_SET) != lastPos ||
        taosReadFile(pIdxFile, &lastEntry, sizeof(SWalIdxEntry)) != sizeof(SWalIdxEntry)) {
      ok = false;
    } else {
      char      fLogNameStr[WAL_FILE_LEN];
      SWalCkHead ckHead;
      (void)memset(&ckHead, 0, sizeof(ckHead));
      walBuildLogName(pWal, pFileInfo->firstVer, fLogNameStr);
      TdFilePtr pLogFile = taosOpenFile(fLogNameStr, TD_FILE_READ);
      if (pLogFile == NULL) {
        ok = false;
      } else {
        int32_t code = walReadLogHead(pLogFile, lastEntry.offset, &ckHead);
        ok = (code == TSDB_CODE_SUCCESS && ckHead.head.version == pFileInfo->lastVer);
        TAOS_UNUSED(taosCloseFile(&pLogFile));
      }
    }
  }

  TAOS_UNUSED(taosCloseFile(&pIdxFile));
  return ok;
}

static int32_t walCheckAndRepairIdxFile(SWal* pWal, int32_t fileIdx) {
  int32_t       code = 0, lino = 0;
  int32_t       sz = taosArrayGetSize(pWal->fileInfoSet);
  SWalFileInfo* pFileInfo = taosArrayGet(pWal->fileInfoSet, fileIdx);
  char          fnameStr[WAL_FILE_LEN];
  walBuildIdxName(pWal, pFileInfo->firstVer, fnameStr);
  char fLogNameStr[WAL_FILE_LEN];
  walBuildLogName(pWal, pFileInfo->firstVer, fLogNameStr);
  int64_t fileSize = 0;

  if (taosStatFile(fnameStr, &fileSize, NULL, NULL) < 0 && ERRNO != ENOENT) {
    wError("vgId:%d, failed to stat file %s since %s", pWal->cfg.vgId, fnameStr, strerror(ERRNO));

    TAOS_RETURN(terrno);
  }

  int64_t expected = pFileInfo->lastVer - pFileInfo->firstVer + 1;
  if (expected < 0) expected = 0;
  int64_t expectedSize = expected * (int64_t)sizeof(SWalIdxEntry);

  if (fileSize == expectedSize) {
    if (walIdxFileIsConsistent(pWal, pFileInfo, expected)) {
      TAOS_RETURN(TSDB_CODE_SUCCESS);
    }
    wWarn("vgId:%d, idx file %s has the expected size:%" PRId64 " but its entries do not describe the log, rebuilding",
          pWal->cfg.vgId, fnameStr, fileSize);
  }

  // start to repair
  //
  // A size mismatch usually means the tail was lost, so the backward anchor below finds
  // the last still-usable slot and only the tail is rebuilt. A content mismatch at the
  // expected size is different: the tail can be perfectly valid while an earlier slot is
  // a hole (the Windows rollback gap zeroes a contiguous range), so anchoring at the end
  // would leave the damage in place. In that case rebuild the whole file from offset 0,
  // with the log as the source of truth.
  bool         fullRebuild = (fileSize == expectedSize);
  int64_t      offset = fullRebuild ? 0 : fileSize - fileSize % sizeof(SWalIdxEntry);
  TdFilePtr    pLogFile = NULL;
  TdFilePtr    pIdxFile = NULL;
  SWalIdxEntry idxEntry = {.ver = pFileInfo->firstVer - 1, .offset = -sizeof(SWalCkHead)};
  SWalCkHead   ckHead;
  (void)memset(&ckHead, 0, sizeof(ckHead));
  ckHead.head.version = idxEntry.ver;

  pIdxFile = taosOpenFile(fnameStr, TD_FILE_READ | TD_FILE_WRITE | TD_FILE_CREATE);
  if (pIdxFile == NULL) {
    wError("vgId:%d, failed to open file %s since %s", pWal->cfg.vgId, fnameStr, terrstr());
    TAOS_CHECK_GOTO(terrno, &lino, _err);
  }

  pLogFile = taosOpenFile(fLogNameStr, TD_FILE_READ);
  if (pLogFile == NULL) {
    wError("vgId:%d, cannot open file %s since %s", pWal->cfg.vgId, fLogNameStr, terrstr());
    TAOS_CHECK_GOTO(terrno, &lino, _err);
  }

  if (!fullRebuild) {
    // determine the last valid entry end, i.e, offset
    while ((offset -= sizeof(SWalIdxEntry)) >= 0) {
      if (taosLSeekFile(pIdxFile, offset, SEEK_SET) < 0) {
        wError("vgId:%d, failed to seek file %s since %s, offset:%" PRId64, pWal->cfg.vgId, fnameStr, strerror(terrno),
               offset);
        TAOS_CHECK_GOTO(terrno, &lino, _err);
      }

      if (taosReadFile(pIdxFile, &idxEntry, sizeof(SWalIdxEntry)) != sizeof(SWalIdxEntry)) {
        wError("vgId:%d, failed to read file %s since %s, offset:%" PRId64, pWal->cfg.vgId, fnameStr, strerror(terrno),
               offset);

        TAOS_CHECK_GOTO(terrno, &lino, _err);
      }

      if (idxEntry.ver > pFileInfo->lastVer) {
        continue;
      }

      if (offset != (idxEntry.ver - pFileInfo->firstVer) * sizeof(SWalIdxEntry)) {
        continue;
      }

      if (walReadLogHead(pLogFile, idxEntry.offset, &ckHead) < 0) {
        wWarn("vgId:%d, failed to read log file %s since %s, offset:%" PRId64 ", idx entry index:%" PRId64,
              pWal->cfg.vgId, fLogNameStr, terrstr(), idxEntry.offset, idxEntry.ver);
        continue;
      }

      if (idxEntry.ver == ckHead.head.version) {
        break;
      }
    }
    offset += sizeof(SWalIdxEntry);
  }

  /*A(offset == (idxEntry.ver - pFileInfo->firstVer + 1) * sizeof(SWalIdxEntry));*/

  // ftruncate idx file
  if (offset < fileSize) {
    if (taosFtruncateFile(pIdxFile, offset) < 0) {
      wError("vgId:%d, failed to ftruncate file %s since %s, offset:%" PRId64, pWal->cfg.vgId, fnameStr, terrstr(),
             offset);
      TAOS_CHECK_GOTO(terrno, &lino, _err);
    }
  }

  // rebuild idx file
  if (taosLSeekFile(pIdxFile, 0, SEEK_END) < 0) {
    wError("vgId:%d, failed to seek file %s since %s, offset:%" PRId64, pWal->cfg.vgId, fnameStr, terrstr(), offset);
    TAOS_CHECK_GOTO(terrno, &lino, _err);
  }

  int64_t count = 0;
  while (idxEntry.ver < pFileInfo->lastVer) {
    /*A(idxEntry.ver == ckHead.head.version);*/

    idxEntry.ver += 1;

    int32_t plainBodyLen = ckHead.head.bodyLen;
    int32_t cryptedBodyLen = plainBodyLen;
    if (pWal->cfg.encryptData.encryptAlgrName[0] != '\0') {
      cryptedBodyLen = ENCRYPTED_LEN(cryptedBodyLen);
    }
    idxEntry.offset += sizeof(SWalCkHead) + cryptedBodyLen;

    code = walReadLogHead(pLogFile, idxEntry.offset, &ckHead);
    if (code) {
      wError("vgId:%d, failed to read wal log head since %s, index:%" PRId64 ", offset:%" PRId64 ", file:%s",
             pWal->cfg.vgId, tstrerror(code), idxEntry.ver, idxEntry.offset, fLogNameStr);
      TAOS_CHECK_GOTO(code, &lino, _err);
    }
    // A well-formed head at the computed offset is not enough: it must be the record for
    // this version, otherwise the rebuilt slot would point somewhere else in the chain.
    if (ckHead.head.version != idxEntry.ver) {
      wError("vgId:%d, wal log head version mismatch while rebuilding idx, expect:%" PRId64 ", actual:%" PRId64
             ", offset:%" PRId64 ", file:%s",
             pWal->cfg.vgId, idxEntry.ver, ckHead.head.version, idxEntry.offset, fLogNameStr);
      code = TSDB_CODE_WAL_FILE_CORRUPTED;
      TAOS_CHECK_GOTO(code, &lino, _err);
    }
    if (pWal->cfg.level != TAOS_WAL_SKIP && taosWriteFile(pIdxFile, &idxEntry, sizeof(SWalIdxEntry)) < 0) {
      wError("vgId:%d, failed to append file %s since %s", pWal->cfg.vgId, fnameStr, terrstr());
      TAOS_CHECK_GOTO(terrno, &lino, _err);
    }
    count++;
  }

  if (pWal->cfg.level != TAOS_WAL_SKIP && taosFsyncFile(pIdxFile) < 0) {
    wError("vgId:%d, failed to fsync file %s since %s", pWal->cfg.vgId, fnameStr, terrstr());
    TAOS_CHECK_GOTO(TAOS_SYSTEM_ERROR(ERRNO), &lino, _err);
  }

  if (count > 0) {
    wInfo("vgId:%d, rebuilt %" PRId64 " wal idx entries until last index:%" PRId64, pWal->cfg.vgId, count,
          pFileInfo->lastVer);
  }

_err:
  if (code) {
    wError("vgId:%d, %s failed at line %d since %s", pWal->cfg.vgId, __func__, lino, tstrerror(code));
  }

  (void)taosCloseFile(&pLogFile);
  (void)taosCloseFile(&pIdxFile);

  TAOS_RETURN(code);
}

int64_t walGetVerRetention(SWal* pWal, int64_t bytes) {
  int64_t ver = -1;
  int64_t totSize = 0;
  if (taosThreadRwlockRdlock(&pWal->mutex) != 0) {
    wError("vgId:%d failed to lock %p", pWal->cfg.vgId, &pWal->mutex);
  }
  int32_t fileIdx = taosArrayGetSize(pWal->fileInfoSet);
  while (--fileIdx) {
    SWalFileInfo* pInfo = taosArrayGet(pWal->fileInfoSet, fileIdx);
    if (totSize >= bytes) {
      ver = pInfo->lastVer;
      break;
    }
    totSize += pInfo->fileSize;
  }
  if (taosThreadRwlockUnlock(&pWal->mutex) != 0) {
    wError("vgId:%d failed to lock %p", pWal->cfg.vgId, &pWal->mutex);
  }
  return ver + 1;
}

int32_t walCheckAndRepairIdx(SWal* pWal) {
  int32_t code = 0;
  int32_t sz = taosArrayGetSize(pWal->fileInfoSet);
  int32_t fileIdx = sz;

  while (--fileIdx >= 0) {
    code = walCheckAndRepairIdxFile(pWal, fileIdx);
    if (code) {
      wError("vgId:%d, failed to repair idx file since %s, fileIdx:%d", pWal->cfg.vgId, terrstr(), fileIdx);

      TAOS_RETURN(code);
    }
  }

  TAOS_RETURN(code);
}

int32_t walRollFileInfo(SWal* pWal) {
  int64_t ts = taosGetTimestampSec();

  SArray* pArray = pWal->fileInfoSet;
  if (taosArrayGetSize(pArray) != 0) {
    SWalFileInfo* pInfo = taosArrayGetLast(pArray);
    pInfo->lastVer = pWal->vers.lastVer;
    pInfo->closeTs = ts;
  }

  // TODO: change to emplace back
  SWalFileInfo* pNewInfo = taosMemoryMalloc(sizeof(SWalFileInfo));
  if (pNewInfo == NULL) {
    TAOS_RETURN(terrno);
  }
  pNewInfo->firstVer = pWal->vers.lastVer + 1;
  pNewInfo->lastVer = -1;
  pNewInfo->createTs = ts;
  pNewInfo->closeTs = -1;
  pNewInfo->fileSize = 0;
  pNewInfo->syncedOffset = 0;
  // Sentinel: "not yet assigned to a tfs disk" / "lives under pWal->path". walRollImpl
  // overwrites this right after the push when multi-mount-point write is active.
  pNewInfo->diskId.level = 0;
  pNewInfo->diskId.id = -1;
  if (!taosArrayPush(pArray, pNewInfo)) {
    taosMemoryFree(pNewInfo);
    TAOS_RETURN(terrno);
  }

  taosMemoryFree(pNewInfo);
  TAOS_RETURN(TSDB_CODE_SUCCESS);
}

int32_t walMetaSerialize(SWal* pWal, char** serialized) {
  char   buf[WAL_JSON_BUF_SIZE];
  int    sz = taosArrayGetSize(pWal->fileInfoSet);
  cJSON* pRoot = cJSON_CreateObject();
  cJSON* pMeta = cJSON_CreateObject();
  cJSON* pFiles = cJSON_CreateArray();
  cJSON* pField;
  if (pRoot == NULL || pMeta == NULL || pFiles == NULL) {
    if (pRoot) {
      cJSON_Delete(pRoot);
    }
    if (pMeta) {
      cJSON_Delete(pMeta);
    }
    if (pFiles) {
      cJSON_Delete(pFiles);
    }

    TAOS_RETURN(TSDB_CODE_OUT_OF_MEMORY);
  }
  if (!cJSON_AddItemToObject(pRoot, "meta", pMeta)) goto _err;
  snprintf(buf, WAL_JSON_BUF_SIZE, "%" PRId64, pWal->vers.firstVer);
  if (cJSON_AddStringToObject(pMeta, "firstVer", buf) == NULL) goto _err;
  (void)snprintf(buf, WAL_JSON_BUF_SIZE, "%" PRId64, pWal->vers.snapshotVer);
  if (cJSON_AddStringToObject(pMeta, "snapshotVer", buf) == NULL) goto _err;
  (void)snprintf(buf, WAL_JSON_BUF_SIZE, "%" PRId64, pWal->vers.commitVer);
  if (cJSON_AddStringToObject(pMeta, "commitVer", buf) == NULL) goto _err;
  (void)snprintf(buf, WAL_JSON_BUF_SIZE, "%" PRId64, pWal->vers.lastVer);
  if (cJSON_AddStringToObject(pMeta, "lastVer", buf) == NULL) goto _err;
  (void)snprintf(buf, WAL_JSON_BUF_SIZE, "%" PRId64, pWal->keepVersion);
  if (cJSON_AddStringToObject(pMeta, "keepVersion", buf) == NULL) goto _err;

  if (!cJSON_AddItemToObject(pRoot, "files", pFiles)) goto _err;
  SWalFileInfo* pData = pWal->fileInfoSet->pData;
  for (int i = 0; i < sz; i++) {
    SWalFileInfo* pInfo = &pData[i];
    if (!cJSON_AddItemToArray(pFiles, pField = cJSON_CreateObject())) {
      wInfo("vgId:%d, failed to add field to files", pWal->cfg.vgId);
    }
    if (pField == NULL) {
      cJSON_Delete(pRoot);
      TAOS_RETURN(TSDB_CODE_OUT_OF_MEMORY);
    }
    // cjson only support int32_t or double
    // string are used to prohibit the loss of precision
    (void)snprintf(buf, WAL_JSON_BUF_SIZE, "%" PRId64, pInfo->firstVer);
    if (cJSON_AddStringToObject(pField, "firstVer", buf) == NULL) goto _err;
    (void)snprintf(buf, WAL_JSON_BUF_SIZE, "%" PRId64, pInfo->lastVer);
    if (cJSON_AddStringToObject(pField, "lastVer", buf) == NULL) goto _err;
    (void)snprintf(buf, WAL_JSON_BUF_SIZE, "%" PRId64, pInfo->createTs);
    if (cJSON_AddStringToObject(pField, "createTs", buf) == NULL) goto _err;
    (void)snprintf(buf, WAL_JSON_BUF_SIZE, "%" PRId64, pInfo->closeTs);
    if (cJSON_AddStringToObject(pField, "closeTs", buf) == NULL) goto _err;
    (void)snprintf(buf, WAL_JSON_BUF_SIZE, "%" PRId64, pInfo->fileSize);
    if (cJSON_AddStringToObject(pField, "fileSize", buf) == NULL) goto _err;
    // diskLevel/diskId: int32_t fits exactly in a double, no string-encoding needed.
    // Optional fields -- see walMetaDeserialize for the backward-compat default.
    if (cJSON_AddNumberToObject(pField, "diskLevel", pInfo->diskId.level) == NULL) goto _err;
    if (cJSON_AddNumberToObject(pField, "diskId", pInfo->diskId.id) == NULL) goto _err;
  }
  char* pSerialized = cJSON_Print(pRoot);
  cJSON_Delete(pRoot);

  *serialized = pSerialized;

  TAOS_RETURN(TSDB_CODE_SUCCESS);
_err:
  cJSON_Delete(pRoot);
  return TSDB_CODE_FAILED;
}

int32_t walMetaDeserialize(SWal* pWal, const char* bytes) {
  /*A(taosArrayGetSize(pWal->fileInfoSet) == 0);*/
  cJSON *pRoot, *pMeta, *pFiles, *pInfoJson, *pField;
  pRoot = cJSON_Parse(bytes);
  if (!pRoot) goto _err;
  pMeta = cJSON_GetObjectItem(pRoot, "meta");
  if (!pMeta) goto _err;
  pField = cJSON_GetObjectItem(pMeta, "firstVer");
  if (!pField) goto _err;
  pWal->vers.firstVer = atoll(cJSON_GetStringValue(pField));
  pField = cJSON_GetObjectItem(pMeta, "snapshotVer");
  if (!pField) goto _err;
  pWal->vers.snapshotVer = atoll(cJSON_GetStringValue(pField));
  pField = cJSON_GetObjectItem(pMeta, "commitVer");
  if (!pField) goto _err;
  pWal->vers.commitVer = atoll(cJSON_GetStringValue(pField));
  pField = cJSON_GetObjectItem(pMeta, "lastVer");
  if (!pField) goto _err;
  pWal->vers.lastVer = atoll(cJSON_GetStringValue(pField));
  // Load keepVersion, default to -1 if not present (backward compatibility)
  pField = cJSON_GetObjectItem(pMeta, "keepVersion");
  if (pField) {
    pWal->keepVersion = atoll(cJSON_GetStringValue(pField));
  } else {
    pWal->keepVersion = -1;
  }

  pFiles = cJSON_GetObjectItem(pRoot, "files");
  int sz = cJSON_GetArraySize(pFiles);
  // deserialize
  SArray* pArray = pWal->fileInfoSet;
  if (taosArrayEnsureCap(pArray, sz)) {
    cJSON_Delete(pRoot);
    return terrno;
  }

  for (int i = 0; i < sz; i++) {
    pInfoJson = cJSON_GetArrayItem(pFiles, i);
    if (!pInfoJson) goto _err;

    SWalFileInfo info = {0};
    // Default to "not tfs-tracked / lives under pWal->path" for meta files written
    // before this feature existed (backward compatibility, same pattern as keepVersion).
    info.diskId.level = 0;
    info.diskId.id = -1;

    pField = cJSON_GetObjectItem(pInfoJson, "firstVer");
    if (!pField) goto _err;
    info.firstVer = atoll(cJSON_GetStringValue(pField));
    pField = cJSON_GetObjectItem(pInfoJson, "lastVer");
    if (!pField) goto _err;
    info.lastVer = atoll(cJSON_GetStringValue(pField));
    pField = cJSON_GetObjectItem(pInfoJson, "createTs");
    if (!pField) goto _err;
    info.createTs = atoll(cJSON_GetStringValue(pField));
    pField = cJSON_GetObjectItem(pInfoJson, "closeTs");
    if (!pField) goto _err;
    info.closeTs = atoll(cJSON_GetStringValue(pField));
    pField = cJSON_GetObjectItem(pInfoJson, "fileSize");
    if (!pField) goto _err;
    info.fileSize = atoll(cJSON_GetStringValue(pField));
    pField = cJSON_GetObjectItem(pInfoJson, "diskLevel");
    if (pField) info.diskId.level = (int32_t)cJSON_GetNumberValue(pField);
    pField = cJSON_GetObjectItem(pInfoJson, "diskId");
    if (pField) info.diskId.id = (int32_t)cJSON_GetNumberValue(pField);
    if (!taosArrayPush(pArray, &info)) {
      cJSON_Delete(pRoot);
      return terrno;
    }
  }
  pWal->fileInfoSet = pArray;
  pWal->writeCur = sz - 1;
  cJSON_Delete(pRoot);
  return TSDB_CODE_SUCCESS;

_err:
  cJSON_Delete(pRoot);
  return TSDB_CODE_FAILED;
}

static int walFindCurMetaVer(SWal* pWal, int64_t* pMetaVer) {
  const char* pattern = "^meta-ver[0-9]+$";
  regex_t     walMetaRegexPattern;
  int         ret = 0;

  if (pMetaVer) *pMetaVer = -1;
  if ((ret = regcomp(&walMetaRegexPattern, pattern, REG_EXTENDED)) != 0) {
    char msgbuf[256] = {0};
    (void)regerror(ret, &walMetaRegexPattern, msgbuf, tListLen(msgbuf));
    wError("failed to compile wal meta pattern %s, error %s", pattern, msgbuf);
    return TSDB_CODE_PAR_REGULAR_EXPRESSION_ERROR;
  }

  TdDirPtr pDir = taosOpenDir(pWal->path);
  if (pDir == NULL) {
    wError("vgId:%d, path:%s, failed to open since %s", pWal->cfg.vgId, pWal->path, tstrerror(terrno));
    regfree(&walMetaRegexPattern);
    return terrno;
  }

  TdDirEntryPtr pDirEntry;

  // find existing meta-ver[x].json
  int64_t metaVer = -1;
  while ((pDirEntry = taosReadDir(pDir)) != NULL) {
    char* name = taosDirEntryBaseName(taosGetDirEntryName(pDirEntry));
    int   code = regexec(&walMetaRegexPattern, name, 0, NULL, 0);
    if (code == 0) {
      (void)sscanf(name, "meta-ver%" PRIi64, &metaVer);
      wDebug("vgId:%d, wal find current meta:%s is the meta file, index:%" PRIi64, pWal->cfg.vgId, name, metaVer);
      break;
    }
    wDebug("vgId:%d, wal find current meta:%s is not meta file", pWal->cfg.vgId, name);
  }
  if (taosCloseDir(&pDir) != 0) {
    wError("vgId:%d, failed to close dir, ret:%s", pWal->cfg.vgId, tstrerror(terrno));
    regfree(&walMetaRegexPattern);
    return terrno;
  }
  regfree(&walMetaRegexPattern);
  if (pMetaVer) *pMetaVer = metaVer;
  return 0;
}

static void walUpdateSyncedOffset(SWal* pWal) {
  SWalFileInfo* pFileInfo = walGetCurFileInfo(pWal);
  if (pFileInfo == NULL) return;
  pFileInfo->syncedOffset = pFileInfo->fileSize;
}

int32_t walSaveMeta(SWal* pWal) {
  int  code = 0, lino = 0;
  int64_t  metaVer = -1;
  char fnameStr[WAL_FILE_LEN];
  char tmpFnameStr[WAL_FILE_LEN];
  int       n;
  char*     serialized = NULL;

  TAOS_CHECK_GOTO(walFindCurMetaVer(pWal, &metaVer), &lino, _err);
  // fsync the idx and log file at first to ensure validity of meta
  if (pWal->cfg.level != TAOS_WAL_SKIP && taosFsyncFile(pWal->pIdxFile) < 0) {
    wError("vgId:%d, failed to sync idx file since %s", pWal->cfg.vgId, strerror(ERRNO));
    TAOS_RETURN(TAOS_SYSTEM_ERROR(ERRNO));
  }

  if (pWal->cfg.level != TAOS_WAL_SKIP && taosFsyncFile(pWal->pLogFile) < 0) {
    wError("vgId:%d, failed to sync log file since %s", pWal->cfg.vgId, strerror(ERRNO));
    TAOS_RETURN(TAOS_SYSTEM_ERROR(ERRNO));
  }

  // update synced offset
  walUpdateSyncedOffset(pWal);

  // flush to a tmpfile
  n = walBuildTmpMetaName(pWal, tmpFnameStr);
  if (n >= sizeof(tmpFnameStr)) {
    TAOS_RETURN(TAOS_SYSTEM_ERROR(ERRNO));
  }

  TAOS_CHECK_RETURN(walMetaSerialize(pWal, &serialized));
  int len = strlen(serialized);

  // Use encrypted write if tsCfgKey is enabled
  code = taosWriteCfgFile(tmpFnameStr, serialized, len);
  if (code != 0) {
    wError("vgId:%d, failed to write file %s since %s", pWal->cfg.vgId, tmpFnameStr, tstrerror(code));
    TAOS_CHECK_GOTO(code, &lino, _err);
    }

  wInfo("vgId:%d, save meta file %s, first index:%" PRId64 ", last index:%" PRId64, pWal->cfg.vgId, tmpFnameStr,
        pWal->vers.firstVer, pWal->vers.lastVer);

  // rename it
  n = walBuildMetaName(pWal, metaVer + 1, fnameStr);
  if (n >= sizeof(fnameStr)) {
    TAOS_CHECK_GOTO(TSDB_CODE_FAILED, &lino, _err);
  }

  if (taosRenameFile(tmpFnameStr, fnameStr) < 0) {
    wError("failed to rename file from %s to %s since %s", tmpFnameStr, fnameStr, strerror(ERRNO));
    TAOS_CHECK_GOTO(TAOS_SYSTEM_ERROR(ERRNO), &lino, _err);
  }

  // delete old file
  if (metaVer > -1) {
    n = walBuildMetaName(pWal, metaVer, fnameStr);
    if (n >= sizeof(fnameStr)) {
      TAOS_RETURN(TAOS_SYSTEM_ERROR(ERRNO));
    }
    code = taosRemoveFile(fnameStr);
    if (code) {
      wError("vgId:%d, failed to remove file %s since %s", pWal->cfg.vgId, fnameStr, strerror(ERRNO));
    } else {
      wDebug("vgId:%d, remove old meta file %s", pWal->cfg.vgId, fnameStr);
    }
  }

  taosMemoryFree(serialized);
  return code;

_err:
  wError("vgId:%d, %s failed at line %d since %s", pWal->cfg.vgId, __func__, lino, tstrerror(code));
  taosMemoryFree(serialized);
  return code;
}
int32_t walLoadMeta(SWal* pWal) {
  int32_t   code = 0;
  int       n = 0;
  int32_t   lino = 0;
  char*     buf = NULL;
  int32_t   bufLen = 0;
  int64_t   metaVer = -1;

  // find existing meta file
  TAOS_CHECK_EXIT(walFindCurMetaVer(pWal, &metaVer));

  char fnameStr[WAL_FILE_LEN];
  n = walBuildMetaName(pWal, metaVer, fnameStr);
  if (n >= sizeof(fnameStr)) {
    TAOS_RETURN(TAOS_SYSTEM_ERROR(ERRNO));
  }
  // read metafile
  int64_t fileSize = 0;
  TAOS_CHECK_EXIT(taosStatFile(fnameStr, &fileSize, NULL, NULL));
  if (fileSize == 0) {
    code = taosRemoveFile(fnameStr);
    if (code) {
      wError("vgId:%d, failed to remove file %s since %s", pWal->cfg.vgId, fnameStr, strerror(ERRNO));
    } else {
      wInfo("vgId:%d, remove old meta file %s", pWal->cfg.vgId, fnameStr);
    }
    wDebug("vgId:%d, wal find empty meta index:%" PRIi64, pWal->cfg.vgId, metaVer);

    TAOS_RETURN(TSDB_CODE_FAILED);
  }

  // Use taosReadCfgFile for automatic decryption support (returns null-terminated string)
  code = taosReadCfgFile(fnameStr, &buf, &bufLen);
  if (code != 0) {
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  // load into fileInfoSet
  code = walMetaDeserialize(pWal, buf);
  if (code < 0) {
    wError("vgId:%d, failed to deserialize wal meta, file:%s", pWal->cfg.vgId, fnameStr);
    code = TSDB_CODE_WAL_FILE_CORRUPTED;
  }

  wInfo("vgId:%d, meta file %s loaded, first index:%" PRId64 ", last index:%" PRId64 ", fileInfoSet size:%d",
        pWal->cfg.vgId, fnameStr, pWal->vers.firstVer, pWal->vers.lastVer,
        (int32_t)taosArrayGetSize(pWal->fileInfoSet));
  printFileSet(pWal->cfg.vgId, pWal->fileInfoSet, "file in meta");

_exit:
  if (code != TSDB_CODE_SUCCESS) {
    wError("vgId:%d, failed to load meta file since %s, at line:%d", pWal->cfg.vgId, tstrerror(code), lino);
  }

  taosMemoryFree(buf);
  TAOS_RETURN(code);
}

int32_t walRemoveMeta(SWal* pWal) {
  int     code = 0;
  int64_t metaVer = -1;

  if ((code = walFindCurMetaVer(pWal, &metaVer))) {
    wError("failed at line %d to find current meta file since %s", __LINE__, tstrerror(code));
    TAOS_RETURN(code);
  }
  if (metaVer == -1) return 0;
  char fnameStr[WAL_FILE_LEN];
  int  n = walBuildMetaName(pWal, metaVer, fnameStr);
  if (n >= sizeof(fnameStr)) {
    TAOS_RETURN(TAOS_SYSTEM_ERROR(ERRNO));
  }
  return taosRemoveFile(fnameStr);
}
