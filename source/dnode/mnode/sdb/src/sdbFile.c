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
#include "crypt.h"
#include "sdb.h"

// Test/debug hook: invoked once per record inside sdbWriteFileImp. It is NULL in production and
// therefore completely inert. Unit tests set it to inject a mid-write state change (e.g. simulate a
// key/algorithm rotation between two records) so they can verify that a single snapshot keeps a
// fixed encryption mode/key (see MndTestSdb.04_Encryption_Snapshot_Consistency). Keeping the hook
// here (a single predictable NULL check per record) lets the regression test reproduce the exact
// race the fix closes without any production behavior change.
void (*tsSdbWriteRecordHook)(void) = NULL;
void (*tsSdbBeforeCloseHook)(void) = NULL;
#include "osTime.h"
#include "sync.h"
#include "tchecksum.h"
#include "tencrypt.h"
#include "tglobal.h"
#include "tjson.h"
#include "wal.h"

#define SDB_TABLE_SIZE   24
#define SDB_RESERVE_SIZE 512
#define SDB_FILE_VER     1

#define SDB_TABLE_SIZE_EXTRA   SDB_MAX
#define SDB_RESERVE_SIZE_EXTRA (512 - (SDB_TABLE_SIZE_EXTRA - SDB_TABLE_SIZE) * 2 * sizeof(int64_t))

// Forward declaration
static int32_t sdbWriteFileImp(SSdb *pSdb, int32_t skip_type);

static int32_t sdbDeployData(SSdb *pSdb) {
  int32_t code = 0;
  mInfo("start to deploy sdb");

  for (int32_t i = SDB_MAX - 1; i >= 0; --i) {
    SdbDeployFp fp = pSdb->deployFps[i];
    if (fp == NULL) continue;

    mInfo("start to deploy sdb:%s", sdbTableName(i));
    code = (*fp)(pSdb->pMnode);
    if (code != 0) {
      mError("failed to deploy sdb:%s since %s", sdbTableName(i), tstrerror(code));
      return -1;
    }
  }

  mInfo("sdb deploy success");
  return 0;
}

static int32_t sdbAfterRestoredData(SSdb *pSdb) {
  int32_t code = 0;
  mInfo("start to prepare sdb");

  for (int32_t i = SDB_MAX - 1; i >= 0; --i) {
    SdbAfterRestoredFp fp = pSdb->afterRestoredFps[i];
    if (fp == NULL) continue;

    mInfo("start to prepare sdb:%s", sdbTableName(i));
    code = (*fp)(pSdb->pMnode);
    if (code != 0) {
      mError("failed to prepare sdb:%s since %s", sdbTableName(i), tstrerror(code));
      return -1;
    }
  }

  mInfo("sdb prepare success");
  return 0;
}

void sdbResetData(SSdb *pSdb) {
  mInfo("start to reset sdb");

  for (ESdbType i = 0; i < SDB_MAX; ++i) {
    SHashObj *hash = pSdb->hashObjs[i];
    if (hash == NULL) continue;

    sdbWriteLock(pSdb, i);

    SSdbRow **ppRow = taosHashIterate(hash, NULL);
    while (ppRow != NULL) {
      SSdbRow *pRow = *ppRow;
      if (pRow == NULL) continue;

      sdbFreeRow(pSdb, pRow, true);
      ppRow = taosHashIterate(hash, ppRow);
    }

    taosHashClear(pSdb->hashObjs[i]);
    pSdb->tableVer[i] = 0;
    pSdb->maxId[i] = 0;

    sdbUnLock(pSdb, i);

    mInfo("sdb:%s is reset", sdbTableName(i));
  }

  pSdb->applyIndex = -1;
  pSdb->applyTerm = -1;
  pSdb->applyConfig = -1;
  pSdb->commitIndex = -1;
  pSdb->commitTerm = -1;
  pSdb->commitConfig = -1;
  mInfo("sdb reset success");
}

static int32_t sdbReadFileHead(SSdb *pSdb, TdFilePtr pFile) {
  int32_t code = 0;
  int64_t sver = 0;
  int32_t ret = taosReadFile(pFile, &sver, sizeof(int64_t));
  if (ret < 0) {
    return terrno;
  }
  if (ret != sizeof(int64_t)) {
    code = TSDB_CODE_FILE_CORRUPTED;
    TAOS_RETURN(code);
  }
  if (sver != SDB_FILE_VER) {
    code = TSDB_CODE_FILE_CORRUPTED;
    TAOS_RETURN(code);
  }

  ret = taosReadFile(pFile, &pSdb->applyIndex, sizeof(int64_t));
  if (ret < 0) {
    return terrno;
  }
  if (ret != sizeof(int64_t)) {
    code = TSDB_CODE_FILE_CORRUPTED;
    TAOS_RETURN(code);
  }

  ret = taosReadFile(pFile, &pSdb->applyTerm, sizeof(int64_t));
  if (ret < 0) {
    return terrno;
  }
  if (ret != sizeof(int64_t)) {
    code = TSDB_CODE_FILE_CORRUPTED;
    TAOS_RETURN(code);
  }

  ret = taosReadFile(pFile, &pSdb->applyConfig, sizeof(int64_t));
  if (ret < 0) {
    return terrno;
  }
  if (ret != sizeof(int64_t)) {
    code = TSDB_CODE_FILE_CORRUPTED;
    TAOS_RETURN(code);
  }

  for (int32_t i = 0; i < SDB_TABLE_SIZE; ++i) {
    int64_t maxId = 0;
    ret = taosReadFile(pFile, &maxId, sizeof(int64_t));
    if (ret < 0) {
      return terrno;
    }
    if (ret != sizeof(int64_t)) {
      code = TSDB_CODE_FILE_CORRUPTED;
      TAOS_RETURN(code);
    }
    if (i < SDB_MAX) {
      pSdb->maxId[i] = maxId;
    }
  }

  for (int32_t i = 0; i < SDB_TABLE_SIZE; ++i) {
    int64_t ver = 0;
    ret = taosReadFile(pFile, &ver, sizeof(int64_t));
    if (ret < 0) {
      return terrno;
    }
    if (ret != sizeof(int64_t)) {
      code = TSDB_CODE_FILE_CORRUPTED;
      TAOS_RETURN(code);
    }
    if (i < SDB_MAX) {
      pSdb->tableVer[i] = ver;
    }
  }

  // for sdb compatibility
  for (int32_t i = SDB_TABLE_SIZE; i < SDB_TABLE_SIZE_EXTRA; ++i) {
    int64_t maxId = 0;
    ret = taosReadFile(pFile, &maxId, sizeof(int64_t));
    if (ret < 0) {
      code = TAOS_SYSTEM_ERROR(ERRNO);
      TAOS_RETURN(code);
    }
    if (ret != sizeof(int64_t)) {
      code = TSDB_CODE_FILE_CORRUPTED;
      TAOS_RETURN(code);
    }
    if (i < SDB_MAX) {
      pSdb->maxId[i] = maxId;
    }

    int64_t ver = 0;
    ret = taosReadFile(pFile, &ver, sizeof(int64_t));
    if (ret < 0) {
      code = TAOS_SYSTEM_ERROR(ERRNO);
      TAOS_RETURN(code);
    }
    if (ret != sizeof(int64_t)) {
      code = TSDB_CODE_FILE_CORRUPTED;
      TAOS_RETURN(code);
    }
    if (i < SDB_MAX) {
      pSdb->tableVer[i] = ver;
    }
  }

  char reserve[SDB_RESERVE_SIZE_EXTRA] = {0};
  ret = taosReadFile(pFile, reserve, sizeof(reserve));
  if (ret < 0) {
    return terrno;
  }
  if (ret != sizeof(reserve)) {
    code = TSDB_CODE_FILE_CORRUPTED;
    TAOS_RETURN(code);
  }

  return 0;
}

static int32_t sdbWriteFileHead(SSdb *pSdb, TdFilePtr pFile) {
  int64_t sver = SDB_FILE_VER;
  if (taosWriteFile(pFile, &sver, sizeof(int64_t)) != sizeof(int64_t)) {
    return terrno;
  }

  mInfo("vgId:1, write sdb head file with sdb applyIndex:%" PRId64 " term:%" PRId64 " config:%" PRId64,
        pSdb->applyIndex, pSdb->applyTerm, pSdb->applyConfig);
  if (taosWriteFile(pFile, &pSdb->applyIndex, sizeof(int64_t)) != sizeof(int64_t)) {
    return terrno;
  }

  if (taosWriteFile(pFile, &pSdb->applyTerm, sizeof(int64_t)) != sizeof(int64_t)) {
    return terrno;
  }

  if (taosWriteFile(pFile, &pSdb->applyConfig, sizeof(int64_t)) != sizeof(int64_t)) {
    return terrno;
  }

  for (int32_t i = 0; i < SDB_TABLE_SIZE; ++i) {
    int64_t maxId = 0;
    if (i < SDB_MAX) {
      maxId = pSdb->maxId[i];
    }
    if (taosWriteFile(pFile, &maxId, sizeof(int64_t)) != sizeof(int64_t)) {
      return terrno;
    }
  }

  for (int32_t i = 0; i < SDB_TABLE_SIZE; ++i) {
    int64_t ver = 0;
    if (i < SDB_MAX) {
      ver = pSdb->tableVer[i];
    }
    if (taosWriteFile(pFile, &ver, sizeof(int64_t)) != sizeof(int64_t)) {
      return terrno;
    }
  }

  // for sdb compatibility
  for (int32_t i = SDB_TABLE_SIZE; i < SDB_TABLE_SIZE_EXTRA; ++i) {
    int64_t maxId = 0;
    if (i < SDB_MAX) {
      maxId = pSdb->maxId[i];
    }
    if (taosWriteFile(pFile, &maxId, sizeof(int64_t)) != sizeof(int64_t)) {
      return terrno;
    }

    int64_t ver = 0;
    if (i < SDB_MAX) {
      ver = pSdb->tableVer[i];
    }
    if (taosWriteFile(pFile, &ver, sizeof(int64_t)) != sizeof(int64_t)) {
      return terrno;
    }
  }

  char reserve[SDB_RESERVE_SIZE_EXTRA] = {0};
  if (taosWriteFile(pFile, reserve, sizeof(reserve)) != sizeof(reserve)) {
    return terrno;
  }

  return 0;
}

// Read encrypted flag from mnode.json for defensive check
// This is more reliable than heuristics when receiving snapshots
static bool sdbReadEncryptedFlagFromMnodeJson(SSdb *pSdb) {
  if (pSdb->mnodePath[0] == '\0') {
    // No mnode path configured, use heuristic
    return (tsMetaKey[0] != '\0');
  }

  // Read the encrypted flag from mnode.json
  char file[PATH_MAX] = {0};
  snprintf(file, sizeof(file), "%s%smnode.json", pSdb->mnodePath, TD_DIRSEP);

  // Try to read mnode.json
  char   *pData = NULL;
  int32_t dataLen = 0;
  if (taosReadCfgFile(file, &pData, &dataLen) != 0) {
    // Cannot read, use heuristic
    return (tsMetaKey[0] != '\0');
  }

  SJson *pJson = tjsonParse(pData);
  taosMemoryFree(pData);

  if (pJson == NULL) {
    return (tsMetaKey[0] != '\0');
  }

  // Read encrypted field (default to false if not found)
  int32_t encrypted = 0;
  int32_t code = 0;
  tjsonGetInt32ValueFromDouble(pJson, "encrypted", encrypted, code);
  cJSON_Delete(pJson);

  return (encrypted != 0);
}

static int32_t sdbInspectRaw(TdFilePtr file, bool encrypted, SSdbRaw **ppRaw) {
  SSdbRaw head = {0};
  int64_t n = taosReadFile(file, &head, sizeof(head));
  *ppRaw = NULL;
  if (n == 0) return 0;
  if (n < 0) return terrno;
  if (n != sizeof(head) || head.dataLen < 0 ||
      head.dataLen > TSDB_MAX_MSG_SIZE || head.type < 0 ||
      head.type >= SDB_MAX || head.status < SDB_STATUS_INIT ||
      head.status > SDB_STATUS_UPDATE) {
    return TSDB_CODE_FILE_CORRUPTED;
  }
  int32_t diskLen = encrypted ? ENCRYPTED_LEN(head.dataLen) : head.dataLen;
  SSdbRaw *raw = taosMemoryMalloc(sizeof(head) + diskLen + sizeof(int32_t));
  if (raw == NULL) return terrno;
  memcpy(raw, &head, sizeof(head));
  int32_t code = 0;
  n = taosReadFile(file, raw->pData, diskLen + sizeof(int32_t));
  if (n != diskLen + sizeof(int32_t)) {
    code = n < 0 ? terrno : TSDB_CODE_FILE_CORRUPTED;
    goto _exit;
  }
  if (encrypted) {
    if (tsMetaKey[0] == '\0') {
      code = TSDB_CODE_DNODE_INVALID_ENCRYPT_CONFIG;
      goto _exit;
    }
    char *plain = taosMemoryMalloc(diskLen);
    if (plain == NULL) {
      code = terrno;
      goto _exit;
    }
    SCryptOpts opts = {0};
    opts.len = diskLen;
    opts.source = raw->pData;
    opts.result = plain;
    opts.unitLen = 16;
    opts.pOsslAlgrName = taosGetEncryptAlgoName(tsEncryptAlgorithmType);
    tstrncpy(opts.key, tsMetaKey, sizeof(opts.key));
    int32_t count = CBC_Decrypt(&opts);
    if (count != diskLen) {
      code = TSDB_CODE_DNODE_INVALID_ENCRYPT_CONFIG;
    } else {
      memcpy(raw->pData, plain, head.dataLen);
      memmove(raw->pData + head.dataLen, raw->pData + diskLen,
              sizeof(int32_t));
    }
    taosMemoryFree(plain);
    if (code != 0) goto _exit;
  }
  uint32_t checksum = 0;
  memcpy(&checksum, raw->pData + head.dataLen, sizeof(checksum));
  if (taosCheckChecksum((const uint8_t *)raw,
                        sizeof(head) + head.dataLen, checksum) != 0) {
    code = TSDB_CODE_CHECKSUM_ERROR;
    goto _exit;
  }
  *ppRaw = raw;
  return 0;

_exit:
  taosMemoryFree(raw);
  return code;
}

int32_t sdbInspectFile(const char *path, bool encrypted, SSdb *pHead,
                       int32_t (*visit)(SSdbRaw *, void *), void *param) {
  if (visit == NULL) return TSDB_CODE_INVALID_PARA;
  if (encrypted && tsMetaKey[0] == '\0') {
    return TSDB_CODE_DNODE_INVALID_ENCRYPT_CONFIG;
  }
  TdFilePtr file = taosOpenFile(path, TD_FILE_READ | TD_FILE_CLOEXEC);
  if (file == NULL) return terrno;
  int32_t code = sdbReadFileHead(pHead, file);
  while (code == 0) {
    SSdbRaw *raw = NULL;
    code = sdbInspectRaw(file, encrypted, &raw);
    if (code != 0 || raw == NULL) break;
    code = visit(raw, param);
    taosMemoryFree(raw);
  }
  int32_t closeCode = taosCloseFile(&file);
  if (code == 0) code = closeCode;
  if (code != 0) {
    mError("failed to inspect snapshot:%s since %s", path, tstrerror(code));
  }
  return code;
}

#define SDB_FILE_HEAD_SIZE                                         \
  (4 * sizeof(int64_t) + SDB_TABLE_SIZE * 2 * sizeof(int64_t) +    \
   (SDB_TABLE_SIZE_EXTRA - SDB_TABLE_SIZE) * 2 * sizeof(int64_t) + \
   SDB_RESERVE_SIZE_EXTRA)

static int32_t sdbRewriteRaw(TdFilePtr file, SSdbRaw *raw, bool encrypted) {
  if (taosWriteFile(file, raw, sizeof(SSdbRaw)) != sizeof(SSdbRaw)) {
    return terrno;
  }
  char   *data = raw->pData;
  int32_t dataLen = raw->dataLen;
  char   *encryptedData = NULL;
  if (encrypted) {
    dataLen = ENCRYPTED_LEN(raw->dataLen);
    encryptedData = taosMemoryMalloc(dataLen);
    if (encryptedData == NULL) return terrno;
    SCryptOpts opts = {0};
    opts.len = raw->dataLen;
    opts.source = raw->pData;
    opts.result = encryptedData;
    opts.unitLen = 16;
    opts.pOsslAlgrName = taosGetEncryptAlgoName(tsEncryptAlgorithmType);
    tstrncpy(opts.key, tsMetaKey, sizeof(opts.key));
    int32_t count = CBC_Encrypt(&opts);
    if (count <= 0) {
      taosMemoryFree(encryptedData);
      return terrno != 0 ? terrno : TSDB_CODE_FAILED;
    }
    data = encryptedData;
  }
  int32_t code = 0;
  if (taosWriteFile(file, data, dataLen) != dataLen) {
    code = terrno != 0 ? terrno : TAOS_SYSTEM_ERROR(EIO);
  }
  taosMemoryFree(encryptedData);
  if (code != 0) return code;
  int32_t cksum = taosCalcChecksum(0, (const uint8_t *)raw, sizeof(SSdbRaw) + raw->dataLen);
  if (taosWriteFile(file, &cksum, sizeof(int32_t)) != sizeof(int32_t)) {
    return terrno;
  }
  return 0;
}

int32_t sdbRewriteFile(const char *path, bool encrypted, SdbRewriteFp rewrite, void *param) {
  if (rewrite == NULL) return TSDB_CODE_INVALID_PARA;
  if (encrypted && tsMetaKey[0] == '\0') {
    return TSDB_CODE_DNODE_INVALID_ENCRYPT_CONFIG;
  }
  TdFilePtr file = taosOpenFile(path, TD_FILE_READ | TD_FILE_CLOEXEC);
  if (file == NULL) return terrno;
  char    tmpfile[PATH_MAX] = {0};
  int32_t n = snprintf(tmpfile, sizeof(tmpfile), "%s.tmp", path);
  int32_t code = n < 0 || n >= sizeof(tmpfile) ? TSDB_CODE_OUT_OF_BUFFER : 0;
  TdFilePtr tmp = NULL;
  bool      created = false;
  if (code == 0) {
    tmp = taosOpenFile(tmpfile, TD_FILE_CREATE | TD_FILE_WRITE | TD_FILE_TRUNC | TD_FILE_CLOEXEC);
    if (tmp == NULL) {
      code = terrno;
    } else {
      created = true;
    }
  }
  char head[SDB_FILE_HEAD_SIZE] = {0};
  if (code == 0) {
    int64_t readLen = taosReadFile(file, head, sizeof(head));
    if (readLen != sizeof(head)) {
      code = readLen < 0 ? terrno : TSDB_CODE_FILE_CORRUPTED;
    }
  }
  if (code == 0 && taosWriteFile(tmp, head, sizeof(head)) != sizeof(head)) {
    code = terrno;
  }
  while (code == 0) {
    SSdbRaw *raw = NULL;
    code = sdbInspectRaw(file, encrypted, &raw);
    if (code != 0 || raw == NULL) break;
    SSdbRaw *replacement = NULL;
    code = rewrite(raw, param, &replacement);
    if (code == 0) {
      code = sdbRewriteRaw(tmp, replacement != NULL ? replacement : raw,
                           encrypted);
    }
    taosMemoryFree(raw);
    taosMemoryFree(replacement);
  }
  if (code == 0) code = taosFsyncFile(tmp);
  int32_t closeCode = taosCloseFile(&file);
  if (code == 0) code = closeCode;
  closeCode = taosCloseFile(&tmp);
  if (code == 0) code = closeCode;
  if (code == 0) code = taosRenameFile(tmpfile, path);
  if (code != 0 && created) {
    int32_t removeCode = taosRemoveFile(tmpfile);
    if (removeCode != 0) {
      mError("failed to remove temporary snapshot:%s since %s", tmpfile,
             tstrerror(removeCode));
    }
  }
  if (code != 0) {
    mError("failed to rewrite snapshot:%s since %s", path, tstrerror(code));
  }
  return code;
}

static int32_t sdbReadFileImp(SSdb *pSdb) {
  int64_t offset = 0;
  int32_t code = 0, lino = 0;
  int32_t readLen = 0;
  int64_t ret = 0;
  char    file[PATH_MAX] = {0};
  int32_t bufLen = TSDB_MAX_MSG_SIZE;

  snprintf(file, sizeof(file), "%s%ssdb.data", pSdb->currDir, TD_DIRSEP);

  // Wait for encryption keys to be loaded
  code = taosWaitCfgKeyLoaded();
  if (code != 0) {
    mError("failed to wait for encryption keys since %s", tstrerror(code));
    return code;
  }

  // Resolve the file-wide encryption mode. The encrypted flag is the single source of truth for the
  // on-disk format (kept consistent with the actual bytes by sdbWriteFileImp). If the in-memory flag
  // disagrees with mnode.json while a meta key is available, trust mnode.json as the authoritative
  // persisted flag so the whole file is read with one uniform decision.
  bool isEncrypted = pSdb->encrypted;
  if (!isEncrypted && tsMetaKey[0] != '\0') {
    mInfo("sdb.data not encrypted but tsMetaKey available, checking encrypted flag from mnode.json");
    isEncrypted = sdbReadEncryptedFlagFromMnodeJson(pSdb);
    if (isEncrypted) {
      mInfo("reload encrypted flag from mnode.json is true, will read as encrypted");
    } else {
      mInfo("reload encrypted flag from mnode.json is false, will migrate to encrypted after reading");
    }
  }

  pSdb->encrypted = isEncrypted;

  mInfo("start to read sdb file:%s, encrypted:%d", file, isEncrypted);

  SSdbRaw *pRaw = taosMemoryMalloc(bufLen + 100);
  if (pRaw == NULL) {
    code = terrno;
    mError("failed read sdb file since %s", tstrerror(code));
    TAOS_RETURN(code);
  }

  TdFilePtr pFile = taosOpenFile(file, TD_FILE_READ);
  if (pFile == NULL) {
    taosMemoryFree(pRaw);
    code = terrno;
    mInfo("read sdb file:%s finished since %s", file, tstrerror(code));
    return 0;
  }

  code = sdbReadFileHead(pSdb, pFile);
  if (code != 0) {
    mError("failed to read sdb file:%s head since %s", file, tstrerror(code));
    taosMemoryFree(pRaw);
    int32_t ret = 0;
    if ((ret = taosCloseFile(&pFile)) != 0) {
      mError("failed to close sdb file:%s since %s", file, tstrerror(ret));
    }
    return code;
  }

  int64_t tableVer[SDB_MAX] = {0};
  memcpy(tableVer, pSdb->tableVer, sizeof(tableVer));

  while (1) {
    readLen = sizeof(SSdbRaw);
    ret = taosReadFile(pFile, pRaw, readLen);
    if (ret == 0) break;

    if (ret < 0) {
      code = terrno;
      mError("failed to read sdb file:%s since %s", file, tstrerror(code));
      TAOS_CHECK_EXIT(code);
    }

    if (ret != readLen) {
      code = TSDB_CODE_FILE_CORRUPTED;
      mError("failed to read sdb file:%s since %s, ret:%" PRId64 " != readLen:%d", file, tstrerror(code), ret, readLen);
      TAOS_CHECK_EXIT(code);
    }

    readLen = pRaw->dataLen + sizeof(int32_t);
    // Read every record with a single, file-wide decision driven by the encrypted flag (which is
    // kept consistent with the on-disk format by sdbWriteFileImp). This mirrors the write side and
    // guarantees the whole file is treated uniformly (no per-record mixing).
    if (pSdb->encrypted) {
      readLen = ENCRYPTED_LEN(pRaw->dataLen) + sizeof(int32_t);
    }
    if (readLen >= bufLen) {
      bufLen = pRaw->dataLen * 2;
      SSdbRaw *pNewRaw = taosMemoryMalloc(bufLen + 100);
      if (pNewRaw == NULL) {
        code = terrno;
        mError("failed read sdb file since malloc new sdbRaw size:%d failed", bufLen);
        TAOS_CHECK_EXIT(code);
      }
      mDebug("malloc new sdb raw size:%d, type:%d", bufLen, pRaw->type);
      memcpy(pNewRaw, pRaw, sizeof(SSdbRaw));
      sdbFreeRaw(pRaw);
      pRaw = pNewRaw;
    }

    ret = taosReadFile(pFile, pRaw->pData, readLen);
    if (ret < 0) {
      code = terrno;
      mError("failed to read sdb file:%s since %s, ret:%" PRId64 " readLen:%d", file, tstrerror(code), ret, readLen);
      TAOS_CHECK_EXIT(code);
    }

    if (ret != readLen) {
      code = TSDB_CODE_FILE_CORRUPTED;
      mError("failed to read sdb file:%s since %s, ret:%" PRId64 " != readLen:%d", file, tstrerror(code), ret, readLen);
      TAOS_CHECK_EXIT(code);
    }

    // Keys were already waited for once at the start of sdbReadFileImp, so re-checking per record
    // is unnecessary. Decrypt only when this file was written in encrypted format (flag-driven),
    // matching the write side exactly and preserving whole-file consistency.
    if (pSdb->encrypted) {
      int32_t count = 0;

      char *plantContent = taosMemoryMalloc(ENCRYPTED_LEN(pRaw->dataLen));
      if (plantContent == NULL) {
        code = terrno;
        TAOS_CHECK_EXIT(code);
      }

      SCryptOpts opts = {0};
      opts.len = ENCRYPTED_LEN(pRaw->dataLen);
      opts.source = pRaw->pData;
      opts.result = plantContent;
      opts.unitLen = 16;
      opts.pOsslAlgrName = taosGetEncryptAlgoName(tsEncryptAlgorithmType);
      tstrncpy(opts.key, tsMetaKey, ENCRYPT_KEY_LEN + 1);

      count = CBC_Decrypt(&opts);
      if (count <= 0) {
        code = terrno;
        TAOS_CHECK_EXIT(code);
      }

      // mDebug("read sdb, CBC Decrypt dataLen:%d, descrypted len:%d, %s", pRaw->dataLen, count, __FUNCTION__);

      memcpy(pRaw->pData, plantContent, pRaw->dataLen);
      taosMemoryFree(plantContent);
      memcpy(pRaw->pData + pRaw->dataLen, &pRaw->pData[ENCRYPTED_LEN(pRaw->dataLen)], sizeof(int32_t));
    }

    int32_t totalLen = sizeof(SSdbRaw) + pRaw->dataLen + sizeof(int32_t);
    if ((!taosCheckChecksumWhole((const uint8_t *)pRaw, totalLen)) != 0) {
      code = TSDB_CODE_CHECKSUM_ERROR;
      mError("failed to read sdb file:%s since %s, readLen:%d", file, tstrerror(code), readLen);
      TAOS_CHECK_EXIT(code);
    }

    if (pRaw->type >= SDB_MAX) {
      mInfo("skip sdb raw type:%d since it is not supported", pRaw->type);
      continue;
    }

    SdbLoadFilterFp filterFp = pSdb->loadFilterFps[pRaw->type];
    if (filterFp != NULL && (*filterFp)(pSdb, pRaw, 1) > 0) {
      pSdb->loadSkipped++;
      continue;
    }

    code = sdbWriteWithoutFree(pSdb, pRaw);
    if (code != 0) {
      mError("failed to exec sdbWrite while read sdb file:%s since %s", file, terrstr());
      TAOS_CHECK_EXIT(code);
    }
  }

  code = 0;
  pSdb->commitIndex = pSdb->applyIndex;
  pSdb->commitTerm = pSdb->applyTerm;
  pSdb->commitConfig = pSdb->applyConfig;
  memcpy(pSdb->tableVer, tableVer, sizeof(tableVer));
  mInfo("vgId:1, trans:0, read sdb file:%s success, commit index:%" PRId64 " term:%" PRId64 " config:%" PRId64, file,
        pSdb->commitIndex, pSdb->commitTerm, pSdb->commitConfig);

_exit:
  if ((ret = taosCloseFile(&pFile)) != 0) {
    mError("failed to close sdb file:%s since %s", file, tstrerror(ret));
  }
  if(code != 0) {
    mError("failed to read sdb file:%s at line %d since %s", file, lino, tstrerror(code));
  }
  sdbFreeRaw(pRaw);

  TAOS_RETURN(code);
}

int32_t sdbReadFile(SSdb *pSdb) {
  (void)taosThreadMutexLock(&pSdb->filelock);

  sdbResetData(pSdb);
  pSdb->loadSkipped = 0;  // reset here, sdbReadFileImp returns early when sdb.data does not exist
  int32_t code = sdbReadFileImp(pSdb);
  if (code != 0) {
    mError("failed to read sdb file since %s", tstrerror(code));
    sdbResetData(pSdb);
    (void)taosThreadMutexUnlock(&pSdb->filelock);
    return code;
  }

  // phase 2: the whole file is loaded, a filter may now drop more records from memory and returns how many it
  // dropped; they are counted together with the records skipped in phase 1, so one check decides the rewrite below
  for (int32_t i = 0; i < SDB_MAX; ++i) {
    if (pSdb->loadFilterFps[i] == NULL) continue;
    int32_t dropped = (*pSdb->loadFilterFps[i])(pSdb, NULL, 2);
    if (dropped > 0) pSdb->loadSkipped += dropped;
  }

  // Rewrite sdb.data when it needs encryption migration, or when load filters skipped records, so the skipped
  // records are gone from the file and are not read again at the next start
  bool isEncrypted = pSdb->encrypted;
  bool needMigrate = !isEncrypted && tsMetaKey[0] != '\0';
  if (pSdb->loadSkipped > 0) {
    mInfo("sdb.data: %" PRId64 " records were skipped by load filters, rewrite the file", pSdb->loadSkipped);
  }
  if (needMigrate || pSdb->loadSkipped > 0) {
    mInfo("sdb.data read successfully, now rewriting it (encryption migration or skipped records)");

    // Rewrite sdb.data with encryption (atomic operation)
    code = sdbWriteFileImp(pSdb, -1);
    if (code != 0) {
      mError("failed to rewrite sdb.data (encryption migration or skipped records) since %s", tstrerror(code));
      (void)taosThreadMutexUnlock(&pSdb->filelock);
      return code;
    }

    // sdbWriteFileImp above already rewrote the file in the correct on-disk format and persisted the
    // encrypted flag to match (with the real value, not a hardcoded true). Reuse that actual value
    // here instead of forcing true, so a plaintext migration (key still unavailable) does not leave
    // mnode.json claiming the file is encrypted while the disk holds plaintext. The flag is unchanged when the
    // rewrite was only caused by skipped records, so it is persisted for a migration only.
    if (needMigrate) {
      if (pSdb->persistEncryptedFlagFp != NULL && pSdb->pMnodeForCallback != NULL) {
        code = pSdb->persistEncryptedFlagFp(pSdb->pMnodeForCallback, pSdb->encrypted);
        if (code == 0) {
          mInfo("sdb.data migrated and persisted encrypted flag(%d) to mnode.json successfully", pSdb->encrypted);
        } else {
          mError("failed to persist encrypted flag to mnode.json since %s", tstrerror(code));
        }
      } else {
        mWarn("sdb.data migrated but no callback to persist flag");
      }
    }
  }

  (void)taosThreadMutexUnlock(&pSdb->filelock);
  return code;
}

int32_t sdbWriteFileImp(SSdb *pSdb, int32_t skip_type) {
  int32_t code = 0;

  char tmpfile[PATH_MAX] = {0};
  snprintf(tmpfile, sizeof(tmpfile), "%s%ssdb.data", pSdb->tmpDir, TD_DIRSEP);
  char curfile[PATH_MAX] = {0};
  snprintf(curfile, sizeof(curfile), "%s%ssdb.data", pSdb->currDir, TD_DIRSEP);

  mInfo("vgId:1, trans:0, start to write sdb file, apply index:%" PRId64 " term:%" PRId64 " config:%" PRId64
        ", commit index:%" PRId64 " term:%" PRId64 " config:%" PRId64 ", file:%s",
        pSdb->applyIndex, pSdb->applyTerm, pSdb->applyConfig, pSdb->commitIndex, pSdb->commitTerm, pSdb->commitConfig,
        curfile);

  TdFilePtr pFile = taosOpenFile(tmpfile, TD_FILE_CREATE | TD_FILE_WRITE | TD_FILE_TRUNC);
  if (pFile == NULL) {
    code = terrno;
    mError("failed to open sdb file:%s for write since %s", tmpfile, tstrerror(code));
    TAOS_RETURN(code);
  }

  code = sdbWriteFileHead(pSdb, pFile);
  if (code != 0) {
    mError("failed to write sdb file:%s head since %s", tmpfile, tstrerror(code));
    int32_t ret = 0;
    if ((ret = taosCloseFile(&pFile)) != 0) {
      mError("failed to close sdb file:%s since %s", tmpfile, tstrerror(ret));
    }
    // Do not leave a half-written temp snapshot behind on the error path.
    (void)taosRemoveFile(tmpfile);
    return code;
  }

  // Wait until the encryption keys reach a definitive state (LOADED / NOT_EXIST / DISABLED)
  // before deciding how to write this snapshot. While status is still UNLOADED we must block:
  // writing a snapshot before the meta key is available would either fail to encrypt an
  // encrypted-cluster file or, worse, race with a key arrival mid-write.
  if (taosWaitCfgKeyLoaded() != 0) {
    code = terrno;
    mError("failed to wait for encryption keys before writing sdb file:%s since %s", tmpfile, tstrerror(code));
    int32_t ret = 0;
    if ((ret = taosCloseFile(&pFile)) != 0) {
      mError("failed to close sdb file:%s since %s", tmpfile, tstrerror(ret));
    }
    // Do not leave a half-written temp snapshot behind on the error path.
    (void)taosRemoveFile(tmpfile);
    return code;
  }

  // FIX the encryption mode, the key AND the algorithm for the WHOLE snapshot at this single point.
  // Re-evaluating the global tsMetaKey / tsEncryptAlgorithmType per record (the previous behaviour)
  // allowed a key or algorithm arrival/rotation between two records to mix plaintext and ciphertext
  // records (or records encrypted with different algorithms) in one sdb.data file, which cannot be
  // read back with a single uniform length/algorithm. Capturing the boolean decision, a private copy
  // of the key and the algorithm guarantees the file is internally consistent (either fully
  // plaintext or fully encrypted with one key/algorithm), matching the on-disk format with the
  // encrypted flag persisted at the end of this function.
  bool sdbEncrypt = (tsMetaKey[0] != '\0');
  char sdbMetaKey[ENCRYPT_KEY_LEN + 1] = {0};
  int32_t sdbAlgo = tsEncryptAlgorithmType;  // freeze algorithm type together with the key
  if (sdbEncrypt) {
    tstrncpy(sdbMetaKey, tsMetaKey, sizeof(sdbMetaKey));
  }
  mInfo("sdb file encryption mode is fixed for this snapshot, encrypt:%d, algo:%d, file:%s", sdbEncrypt, sdbAlgo,
        tmpfile);

  // Guard against "meta encryption required but key missing": if this mnode's sdb is already known to be
  // encrypted (in-memory flag, or the encrypted flag persisted in mnode.json) yet the local meta key is
  // empty, writing a plaintext snapshot would (a) wrongly clear mnode.json's encrypted flag and (b)
  // produce a plaintext file in an encrypted cluster, which is exactly the mixed/inconsistent state this
  // guard targets. Refuse to write and keep the previous (consistent) snapshot instead.
  //
  // The guard must NOT be keyed on tsEncryptKeysStatus alone: LOADED only means the taosk key files were
  // loaded, and a cluster may enable data/cfg encryption only (meta key legitimately empty, sdb.data
  // plaintext). Refusing there makes every sdb snapshot write fail, so mnode can never apply/commit its
  // raft log. NOT_EXIST / DISABLED are likewise legitimate plaintext cases and excluded.
  if (tsEncryptKeysStatus == TSDB_ENCRYPT_KEY_STAT_LOADED && !sdbEncrypt &&
      (pSdb->encrypted || sdbReadEncryptedFlagFromMnodeJson(pSdb))) {
    mError("sdb is encrypted but meta key is empty, refusing to write a plaintext sdb snapshot to avoid "
           "corrupting mnode.json, file:%s",
           tmpfile);
    int32_t ret = 0;
    if ((ret = taosCloseFile(&pFile)) != 0) {
      mError("failed to close sdb file:%s since %s", tmpfile, tstrerror(ret));
    }
    (void)taosRemoveFile(tmpfile);
    TAOS_RETURN(TSDB_CODE_DNODE_NO_ENCRYPT_KEY);
  }

  for (int32_t i = SDB_MAX - 1; i >= 0; --i) {
    if (i == skip_type) continue;
    SdbEncodeFp encodeFp = pSdb->encodeFps[i];
    if (encodeFp == NULL) continue;

    mInfo("write %s to sdb file, total %d rows", sdbTableName(i), sdbGetSize(pSdb, i));

    SHashObj *hash = pSdb->hashObjs[i];
    // Monotonic timestamps bracket the lock acquisition so the log can separate the time spent
    // waiting for the write lock (readers may hold it back-to-back, e.g. stream traversal) from the
    // time spent actually encoding/writing rows while holding the lock.
    int64_t lockWaitStartMs = taosGetMonoTimestampMs();
    sdbWriteLock(pSdb, i);
    int64_t lockWaitMs = taosGetMonoTimestampMs() - lockWaitStartMs;
    if (lockWaitMs >= 100) {
      mInfo("sdb table:%s acquired write lock, waited %" PRId64 " ms", sdbTableName(i), lockWaitMs);
    }

    SSdbRow **ppRow = taosHashIterate(hash, NULL);
    while (ppRow != NULL) {
      SSdbRow *pRow = *ppRow;
      if (pRow == NULL) {
        ppRow = taosHashIterate(hash, ppRow);
        continue;
      }

      if (pRow->status != SDB_STATUS_READY && pRow->status != SDB_STATUS_DROPPING) {
        sdbPrintOper(pSdb, pRow, "not-write");
        ppRow = taosHashIterate(hash, ppRow);
        continue;
      }

      sdbPrintOper(pSdb, pRow, "write");

      SSdbRaw *pRaw = (*encodeFp)(pRow->pObj);
      if (pRaw != NULL) {
        pRaw->status = pRow->status;

        if (taosWriteFile(pFile, pRaw, sizeof(SSdbRaw)) != sizeof(SSdbRaw)) {
          code = terrno;
          taosHashCancelIterate(hash, ppRow);
          sdbFreeRaw(pRaw);
          break;
        }

        int32_t newDataLen = pRaw->dataLen;
        char   *newData = pRaw->pData;

        // Inert in production (tsSdbWriteRecordHook == NULL). Used by unit tests to inject a
        // mid-write state change (e.g. key/algorithm rotation) right before the per-record
        // encryption decision, so they can prove the snapshot stays consistent regardless.
        if (tsSdbWriteRecordHook) {
          tsSdbWriteRecordHook();
        }

        // Use the file-wide encryption decision captured before the loop. We must NOT re-check the
        // global tsMetaKey / tsEncryptAlgorithmType here: doing so would let the snapshot mix
        // plaintext and ciphertext records (or records encrypted with different algorithms) if the
        // key or algorithm arrives or rotates while the file is being written.
        if (sdbEncrypt) {
          newDataLen = ENCRYPTED_LEN(pRaw->dataLen);
          newData = taosMemoryMalloc(newDataLen);
          if (newData == NULL) {
            code = terrno;
            taosHashCancelIterate(hash, ppRow);
            sdbFreeRaw(pRaw);
            break;
          }

          SCryptOpts opts = {0};
          opts.len = pRaw->dataLen;
          opts.source = pRaw->pData;
          opts.result = newData;
          opts.unitLen = 16;
          opts.pOsslAlgrName = taosGetEncryptAlgoName(sdbAlgo);
          tstrncpy(opts.key, sdbMetaKey, ENCRYPT_KEY_LEN + 1);

          int32_t count = CBC_Encrypt(&opts);
          if (count <= 0) {
            code = terrno;
            taosHashCancelIterate(hash, ppRow);
            sdbFreeRaw(pRaw);
            break;
          }

          // mDebug("write sdb, CBC Encrypt encryptedDataLen:%d, dataLen:%d, %s",
          //       newDataLen, pRaw->dataLen, __FUNCTION__);
        }

        if (taosWriteFile(pFile, newData, newDataLen) != newDataLen) {
          code = terrno;
          taosHashCancelIterate(hash, ppRow);
          sdbFreeRaw(pRaw);
          break;
        }

        if (sdbEncrypt) {
          taosMemoryFree(newData);
        }

        int32_t cksum = taosCalcChecksum(0, (const uint8_t *)pRaw, sizeof(SSdbRaw) + pRaw->dataLen);
        if (taosWriteFile(pFile, &cksum, sizeof(int32_t)) != sizeof(int32_t)) {
          code = terrno;
          taosHashCancelIterate(hash, ppRow);
          sdbFreeRaw(pRaw);
          break;
        }
      } else {
        code = TSDB_CODE_APP_ERROR;
        taosHashCancelIterate(hash, ppRow);
        break;
      }

      sdbFreeRaw(pRaw);
      ppRow = taosHashIterate(hash, ppRow);
    }
    int64_t lockHoldMs = taosGetMonoTimestampMs() - lockWaitStartMs;
    sdbUnLock(pSdb, i);
    if (lockHoldMs >= 100) {
      mInfo("sdb table:%s released write lock, held %" PRId64 " ms (incl. waiting %" PRId64 " ms)", sdbTableName(i),
            lockHoldMs, lockWaitMs);
    }
  }

  if (code == 0) {
    code = taosFsyncFile(pFile);
    if (code != 0) {
      code = TAOS_SYSTEM_ERROR(ERRNO);
      mError("failed to sync sdb file:%s since %s", tmpfile, tstrerror(code));
    }
  }

  if (code == 0 && tsSdbBeforeCloseHook != NULL) tsSdbBeforeCloseHook();
  terrno = 0;
  int32_t closeCode = taosCloseFile(&pFile);
  if (code == 0 && closeCode != 0) code = terrno != 0 ? terrno : TSDB_CODE_FAILED;

  if (code == 0) {
    code = taosRenameFile(tmpfile, curfile);
  }

  if (code != 0) {
    mError("failed to write sdb file:%s since %s", curfile, tstrerror(code));
  } else {
    pSdb->commitIndex = pSdb->applyIndex;
    pSdb->commitTerm = pSdb->applyTerm;
    pSdb->commitConfig = pSdb->applyConfig;
    mInfo("vgId:1, trans:0, end to write sdb file, commit index:%" PRId64 " term:%" PRId64 " config:%" PRId64
          " file:%s",
          pSdb->commitIndex, pSdb->commitTerm, pSdb->commitConfig, curfile);

    // The on-disk format of this snapshot is fully determined by the file-wide decision captured
    // before the loop. Persist that SAME decision as the encrypted flag so the disk format and the
    // flag are always consistent (a reader trusts pSdb->encrypted / mnode.json to decide whether to
    // decrypt every record uniformly). This must happen for the plaintext case too: if a snapshot is
    // written in plaintext (e.g. keys briefly unavailable) we need to correct a stale mnode.json
    // encrypted=true, otherwise a later restart would read plaintext as ciphertext and fail.
    pSdb->encrypted = sdbEncrypt;
    if (pSdb->persistEncryptedFlagFp != NULL && pSdb->pMnodeForCallback != NULL) {
      code = pSdb->persistEncryptedFlagFp(pSdb->pMnodeForCallback, sdbEncrypt);
      if (code == 0) {
        mInfo("sdb.data written in %s format and persisted encrypted flag(%d) to mnode.json successfully",
              sdbEncrypt ? "encrypted" : "plaintext", sdbEncrypt);
      } else {
        mError("failed to persist encrypted flag(%d) to mnode.json since %s", sdbEncrypt, tstrerror(code));
        return code;
      }
    } else {
      mWarn("sdb.data written in %s format but no callback to persist flag", sdbEncrypt ? "encrypted" : "plaintext");
    }
  }

  terrno = code;
  return code;
}

int32_t sdbWriteFile(SSdb *pSdb, int32_t delta) {
  int32_t code = 0;
  if (pSdb->applyIndex == pSdb->commitIndex) {
    return 0;
  }

  if (pSdb->applyIndex - pSdb->commitIndex < delta) {
    return 0;
  }

  (void)taosThreadMutexLock(&pSdb->filelock);
  if (pSdb->pWal != NULL) {
    if (pSdb->sync > 0) {
      code = syncBeginSnapshot(pSdb->sync, pSdb->applyIndex);
    }
  }
  if (code == 0) {
    code = sdbWriteFileImp(pSdb, -1);
  }
  if (code == 0) {
    if (pSdb->pWal != NULL) {
      if (pSdb->sync > 0) {
        code = syncEndSnapshot(pSdb->sync, false);
      }
    }
  }
  if (code != 0) {
    mError("failed to write sdb file since %s", tstrerror(code));
  } else {
    mInfo("vgId:1, trans:0, write sdb file success, apply index:%" PRId64 ", term:%" PRId64 ", config:%" PRId64,
          pSdb->applyIndex, pSdb->applyTerm, pSdb->applyConfig);
  }
  (void)taosThreadMutexUnlock(&pSdb->filelock);

  return code;
}

int32_t sdbWriteFileForDump(SSdb *pSdb, int32_t skip_type) {
  int32_t code = 0;

  code = sdbWriteFileImp(pSdb, skip_type);

  return code;
}

int32_t sdbDeploy(SSdb *pSdb) {
  int32_t code = 0;
  code = sdbDeployData(pSdb);
  if (code != 0) {
    TAOS_RETURN(code);
  }

  code = sdbWriteFile(pSdb, 0);
  if (code != 0) {
    TAOS_RETURN(code);
  }

  return 0;
}

int32_t sdbUpgrade(SSdb *pSdb, int32_t version) {
  int32_t code = 0;
  mInfo("start to upgrade sdb");

  for (int32_t i = SDB_MAX - 1; i >= 0; --i) {
    SdbUpgradeFp fp = pSdb->upgradeFps[i];
    if (fp == NULL) continue;

    mInfo("start to upgrade sdb:%s", sdbTableName(i));
    code = (*fp)(pSdb->pMnode, version);
    if (code != 0) {
      mError("failed to upgrade sdb:%s since %s", sdbTableName(i), tstrerror(code));
      TAOS_RETURN(code);
    }
  }

  mInfo("sdb upgrade success");
  return 0;
}

bool sdbIsUpgraded(SSdb *pSdb) {
  for (int32_t i = SDB_MAX - 1; i >= 0; --i) {
    SdbIsUpgradedFp fp = pSdb->isUpgradedFps[i];
    if (fp == NULL) continue;

    mDebug("start to check if sdb:%s is upgraded", sdbTableName(i));
    bool isUpgraded = (*fp)(pSdb->pMnode);
    if (isUpgraded == false) {
      mInfo("sdb:%s is not upgraded yet", sdbTableName(i));
      return false;
    }
  }

  return true;
}

int32_t sdbEnsureDefaultData(SSdb *pSdb) {
  int32_t code = 0;

  for (int32_t i = SDB_MAX - 1; i >= 0; --i) {
    SdbDeployFp deployFp = pSdb->deployFps[i];
    if (deployFp == NULL) continue;
    if (pSdb->afterRestoredFps[i] != NULL) continue;  // self-heals via its own hook

    code = (*deployFp)(pSdb->pMnode);
    if (code != 0) {
      mError("failed to ensure default data of sdb:%s since %s", sdbTableName(i), tstrerror(code));
      return code;
    }
  }

  return 0;
}

int32_t sdbAfterRestored(SSdb *pSdb) {
  int32_t code = 0;
  code = sdbAfterRestoredData(pSdb);
  if (code != 0) {
    TAOS_RETURN(code);
  }
  return 0;
}

static SSdbIter *sdbCreateIter(SSdb *pSdb) {
  SSdbIter *pIter = taosMemoryCalloc(1, sizeof(SSdbIter));
  if (pIter == NULL) {
    terrno = TSDB_CODE_OUT_OF_MEMORY;
    return NULL;
  }

  char name[PATH_MAX + 100] = {0};
  snprintf(name, sizeof(name), "%s%ssdb.data.%" PRIu64, pSdb->tmpDir, TD_DIRSEP, (uint64_t)pIter);
  pIter->name = taosStrdup(name);
  if (pIter->name == NULL) {
    taosMemoryFree(pIter);
    terrno = TSDB_CODE_OUT_OF_MEMORY;
    return NULL;
  }

  return pIter;
}

static void sdbCloseIter(SSdbIter *pIter) {
  if (pIter == NULL) return;

  if (pIter->file != NULL) {
    int32_t ret = 0;
    if ((ret = taosCloseFile(&pIter->file)) != 0) {
      mError("failed to close sdb file since %s", tstrerror(ret));
    }
    pIter->file = NULL;
  }

  if (pIter->name != NULL) {
    int32_t ret = 0;
    if ((ret = taosRemoveFile(pIter->name)) != 0) {
      mError("failed to remove sdb file:%s since %s", pIter->name, tstrerror(ret));
    }
    taosMemoryFree(pIter->name);
    pIter->name = NULL;
  }

  mInfo("sdbiter:%p, is closed, total:%" PRId64, pIter, pIter->total);
  taosMemoryFree(pIter);
}

int32_t sdbStartRead(SSdb *pSdb, SSdbIter **ppIter, int64_t *index, int64_t *term, int64_t *config) {
  int32_t   code = 0;
  SSdbIter *pIter = sdbCreateIter(pSdb);
  if (pIter == NULL) return -1;

  char datafile[PATH_MAX] = {0};
  snprintf(datafile, sizeof(datafile), "%s%ssdb.data", pSdb->currDir, TD_DIRSEP);

  (void)taosThreadMutexLock(&pSdb->filelock);
  int64_t commitIndex = pSdb->commitIndex;
  int64_t commitTerm = pSdb->commitTerm;
  int64_t commitConfig = pSdb->commitConfig;
  if (taosCopyFile(datafile, pIter->name) < 0) {
    code = terrno;
    (void)taosThreadMutexUnlock(&pSdb->filelock);
    mError("failed to copy sdb file %s to %s since %s", datafile, pIter->name, tstrerror(code));
    sdbCloseIter(pIter);
    TAOS_RETURN(code);
  }
  (void)taosThreadMutexUnlock(&pSdb->filelock);

  pIter->file = taosOpenFile(pIter->name, TD_FILE_READ);
  if (pIter->file == NULL) {
    code = terrno;
    mError("failed to open sdb file:%s since %s", pIter->name, tstrerror(code));
    sdbCloseIter(pIter);
    TAOS_RETURN(code);
  }

  *ppIter = pIter;
  if (index != NULL) *index = commitIndex;
  if (term != NULL) *term = commitTerm;
  if (config != NULL) *config = commitConfig;

  mInfo("sdbiter:%p, is created to read snapshot, commit index:%" PRId64 " term:%" PRId64 " config:%" PRId64 " file:%s",
        pIter, commitIndex, commitTerm, commitConfig, pIter->name);
  return 0;
}

void sdbStopRead(SSdb *pSdb, SSdbIter *pIter) { sdbCloseIter(pIter); }

int32_t sdbDoRead(SSdb *pSdb, SSdbIter *pIter, void **ppBuf, int32_t *len) {
  int32_t code = 0;
  int32_t maxlen = 4096;
  void   *pBuf = taosMemoryCalloc(1, maxlen);
  if (pBuf == NULL) {
    code = terrno;
    TAOS_RETURN(code);
  }

  int32_t readlen = taosReadFile(pIter->file, pBuf, maxlen);
  if (readlen < 0 || readlen > maxlen) {
    code = terrno;
    mError("sdbiter:%p, failed to read snapshot since %s, total:%" PRId64, pIter, tstrerror(code), pIter->total);
    *ppBuf = NULL;
    *len = 0;
    taosMemoryFree(pBuf);
    TAOS_RETURN(code);
  } else if (readlen == 0) {
    mInfo("sdbiter:%p, read snapshot to the end, total:%" PRId64, pIter, pIter->total);
    *ppBuf = NULL;
    *len = 0;
    taosMemoryFree(pBuf);
    return 0;
  } else {  // (readlen <= maxlen)
    pIter->total += readlen;
    mDebug("sdbiter:%p, read:%d bytes from snapshot, total:%" PRId64, pIter, readlen, pIter->total);
    *ppBuf = pBuf;
    *len = readlen;
    return 0;
  }
}

int32_t sdbStartWrite(SSdb *pSdb, SSdbIter **ppIter) {
  int32_t   code = 0;
  SSdbIter *pIter = sdbCreateIter(pSdb);
  if (pIter == NULL) {
    code = terrno;
    TAOS_RETURN(code);
  }

  pIter->file = taosOpenFile(pIter->name, TD_FILE_CREATE | TD_FILE_WRITE | TD_FILE_TRUNC);
  if (pIter->file == NULL) {
    code = terrno;
    mError("failed to open %s since %s", pIter->name, tstrerror(code));
    sdbCloseIter(pIter);
    TAOS_RETURN(code);
  }

  *ppIter = pIter;
  mInfo("sdbiter:%p, is created to write snapshot, file:%s", pIter, pIter->name);
  return 0;
}

int32_t sdbStopWrite(SSdb *pSdb, SSdbIter *pIter, bool isApply, int64_t index, int64_t term, int64_t config) {
  int32_t code = -1;

  if (!isApply) {
    mInfo("sdbiter:%p, not apply to sdb", pIter);
    code = 0;
    goto _OVER;
  }

  if (taosFsyncFile(pIter->file) != 0) {
    code = TAOS_SYSTEM_ERROR(ERRNO);
    mError("sdbiter:%p, failed to fasync file %s since %s", pIter, pIter->name, tstrerror(code));
    goto _OVER;
  }

  if (taosCloseFile(&pIter->file) != 0) {
    code = TAOS_SYSTEM_ERROR(ERRNO);
    goto _OVER;
  }
  pIter->file = NULL;

  char datafile[PATH_MAX] = {0};
  snprintf(datafile, sizeof(datafile), "%s%ssdb.data", pSdb->currDir, TD_DIRSEP);
  code = taosRenameFile(pIter->name, datafile);
  if (code != 0) {
    mError("sdbiter:%p, failed to rename file %s to %s since %s", pIter, pIter->name, datafile, tstrerror(code));
    goto _OVER;
  }

  // Defensive check: re-read encrypted flag from mnode.json to ensure consistency
  // This handles edge cases like CREATE MNODE where flag might not have been passed correctly
  bool mnodeJsonEncrypted = sdbReadEncryptedFlagFromMnodeJson(pSdb);
  if (mnodeJsonEncrypted != pSdb->encrypted) {
    mInfo("sdbiter:%p, sdb encrypted flag mismatch: memory=%d, mnode.json=%d, correcting to %d", pIter, pSdb->encrypted,
          mnodeJsonEncrypted, mnodeJsonEncrypted);
    pSdb->encrypted = mnodeJsonEncrypted;
  }

  code = sdbReadFile(pSdb);
  if (code != 0) {
    mError("sdbiter:%p, failed to read from %s since %s", pIter, datafile, tstrerror(code));
    goto _OVER;
  }

  if (config > 0) {
    pSdb->commitConfig = config;
  }
  if (term > 0) {
    pSdb->commitTerm = term;
  }
  if (index > 0) {
    pSdb->commitIndex = index;
  }

  mInfo("sdbiter:%p, successfully applied to sdb", pIter);
  code = 0;

_OVER:
  sdbCloseIter(pIter);
  return code;
}

int32_t sdbDoWrite(SSdb *pSdb, SSdbIter *pIter, void *pBuf, int32_t len) {
  int32_t code = 0;
  int32_t writelen = taosWriteFile(pIter->file, pBuf, len);
  if (writelen != len) {
    code = terrno;
    mError("failed to write len:%d since %s, total:%" PRId64, len, tstrerror(code), pIter->total);
    TAOS_RETURN(code);
  }

  pIter->total += writelen;
  mDebug("sdbiter:%p, write:%d bytes to snapshot, total:%" PRId64, pIter, writelen, pIter->total);
  return 0;
}
