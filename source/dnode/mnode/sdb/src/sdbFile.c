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

#define SDB_FILE_V1_BASE_TABLE_COUNT 24

// Forward declaration
static int32_t sdbWriteFileImp(SSdb *pSdb, int32_t skip_type);
static int32_t sdbWriteFileLocked(SSdb *pSdb, int32_t delta);
static int32_t sdbGetRawDefaultFileVersion(const SSdbRaw *pRaw);
static int32_t sdbValidateSnapshotVisit(SSdbRaw *pRaw, void *param);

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

static void sdbPutU32Le(uint8_t *buffer, int32_t offset, uint32_t value) {
  for (int32_t index = 0; index < 4; ++index) {
    buffer[offset + index] = (uint8_t)((value >> (index * 8)) & 0xff);
  }
}

static void sdbPutU64Le(uint8_t *buffer, int32_t offset, uint64_t value) {
  for (int32_t index = 0; index < 8; ++index) {
    buffer[offset + index] = (uint8_t)((value >> (index * 8)) & 0xff);
  }
}

static uint32_t sdbGetU32Le(const uint8_t *buffer, int32_t offset) {
  uint32_t value = 0;
  for (int32_t index = 0; index < 4; ++index) {
    value |= (uint32_t)buffer[offset + index] << (index * 8);
  }
  return value;
}

static uint64_t sdbGetU64Le(const uint8_t *buffer, int32_t offset) {
  uint64_t value = 0;
  for (int32_t index = 0; index < 8; ++index) {
    value |= (uint64_t)buffer[offset + index] << (index * 8);
  }
  return value;
}

int32_t sdbValidateRawTypeForHeader(const SSdbFileHeader *header, int32_t type) {
  if (header == NULL) return TSDB_CODE_INVALID_PARA;
  if (header->fileVersion == SDB_FILE_VERSION_INITIAL) {
    return type >= 0 && type < SDB_FILE_V1_TABLE_COUNT ? 0 : TSDB_CODE_SDB_INVALID_DATA_VER;
  }
  if (header->fileVersion == SDB_FILE_VERSION_CURRENT) {
    return type >= 0 && type < header->tableCount ? 0 : TSDB_CODE_SDB_INVALID_DATA_VER;
  }
  return TSDB_CODE_SDB_INVALID_DATA_VER;
}

static bool sdbV1HeaderNeedsCurrentVersion(const SSdbFileHeader *header) {
  if (header == NULL || header->fileVersion != SDB_FILE_VERSION_INITIAL) return false;
#if SDB_MAX > SDB_FILE_V1_LAST_TABLE_INDEX
  for (int32_t index = SDB_FILE_V1_LAST_TABLE_INDEX; index < header->tableCount; ++index) {
    if (header->maxId[index] != 0 || header->tableVer[index] != 0) return true;
  }
#endif
  return false;
}

int32_t sdbParseFileHeader(const uint8_t *buffer, int64_t length, SSdbFileHeader *header) {
  if (buffer == NULL || header == NULL || length < (int64_t)sizeof(int64_t)) {
    return TSDB_CODE_INVALID_PARA;
  }
  memset(header, 0, sizeof(*header));

  int64_t fileVersion = 0;
  memcpy(&fileVersion, buffer, sizeof(fileVersion));
  if (fileVersion == SDB_FILE_VERSION_INITIAL) {
    if (length < SDB_FILE_V1_HEADER_SIZE) return TSDB_CODE_FILE_CORRUPTED;
    header->fileVersion = SDB_FILE_VERSION_INITIAL;
    header->headerLength = SDB_FILE_V1_HEADER_SIZE;
    header->tableCount = SDB_FILE_V1_TABLE_COUNT;
    int32_t offset = 8;
    memcpy(&header->applyIndex, buffer + offset, sizeof(int64_t));
    offset += sizeof(int64_t);
    memcpy(&header->applyTerm, buffer + offset, sizeof(int64_t));
    offset += sizeof(int64_t);
    memcpy(&header->applyConfig, buffer + offset, sizeof(int64_t));
    offset += sizeof(int64_t);
    for (int32_t table = 0; table < SDB_FILE_V1_BASE_TABLE_COUNT; ++table) {
      memcpy(&header->maxId[table], buffer + offset, sizeof(int64_t));
      offset += sizeof(int64_t);
    }
    for (int32_t table = 0; table < SDB_FILE_V1_BASE_TABLE_COUNT; ++table) {
      memcpy(&header->tableVer[table], buffer + offset, sizeof(int64_t));
      offset += sizeof(int64_t);
    }
    for (int32_t table = SDB_FILE_V1_BASE_TABLE_COUNT; table < SDB_FILE_V1_TABLE_COUNT; ++table) {
      memcpy(&header->maxId[table], buffer + offset, sizeof(int64_t));
      offset += sizeof(int64_t);
      memcpy(&header->tableVer[table], buffer + offset, sizeof(int64_t));
      offset += sizeof(int64_t);
    }
    if (offset != SDB_FILE_V1_HEADER_SIZE) return TSDB_CODE_FILE_CORRUPTED;
    return 0;
  }

  if (fileVersion != SDB_FILE_VERSION_CURRENT) return TSDB_CODE_SDB_INVALID_DATA_VER;
  if (length < SDB_FILE_V2_HEADER_FIXED_SIZE) return TSDB_CODE_FILE_CORRUPTED;
  int32_t headerLength = (int32_t)sdbGetU32Le(buffer, 8);
  int32_t tableCount = (int32_t)sdbGetU32Le(buffer, 12);
  uint32_t flags = sdbGetU32Le(buffer, 40);
  uint32_t entrySize = sdbGetU32Le(buffer, 44);
  uint64_t reserved0 = sdbGetU64Le(buffer, 48);
  uint32_t reserved1 = sdbGetU32Le(buffer, 60);
  if (tableCount <= 0 || tableCount > SDB_FILE_MAX_TABLE_COUNT ||
      headerLength != SDB_FILE_V2_HEADER_FIXED_SIZE + tableCount * SDB_FILE_V2_ENTRY_SIZE ||
      headerLength > length || flags != 0 || entrySize != SDB_FILE_V2_ENTRY_SIZE || reserved0 != 0 ||
      reserved1 != 0) {
    return TSDB_CODE_FILE_CORRUPTED;
  }

  uint8_t checked[SDB_FILE_MAX_HEADER_SIZE];
  memcpy(checked, buffer, headerLength);
  uint32_t storedChecksum = sdbGetU32Le(checked, 56);
  sdbPutU32Le(checked, 56, 0);
  uint32_t checksum = (uint32_t)taosCalcChecksum(0, checked, headerLength);
  if (storedChecksum != checksum) return TSDB_CODE_FILE_CORRUPTED;

  header->fileVersion = SDB_FILE_VERSION_CURRENT;
  header->headerLength = headerLength;
  header->tableCount = tableCount;
  header->applyIndex = (int64_t)sdbGetU64Le(buffer, 16);
  header->applyTerm = (int64_t)sdbGetU64Le(buffer, 24);
  header->applyConfig = (int64_t)sdbGetU64Le(buffer, 32);
  for (int32_t table = 0; table < tableCount; ++table) {
    int32_t offset = SDB_FILE_V2_HEADER_FIXED_SIZE + table * SDB_FILE_V2_ENTRY_SIZE;
    header->maxId[table] = (int64_t)sdbGetU64Le(buffer, offset);
    header->tableVer[table] = (int64_t)sdbGetU64Le(buffer, offset + 8);
  }
  return 0;
}

int32_t sdbSerializeFileHeader(const SSdbFileHeader *header, uint8_t *buffer, int64_t capacity,
                               int64_t *length) {
  if (header == NULL || buffer == NULL || length == NULL) return TSDB_CODE_INVALID_PARA;
  if (header->fileVersion == SDB_FILE_VERSION_INITIAL) {
    if (capacity < SDB_FILE_V1_HEADER_SIZE) return TSDB_CODE_OUT_OF_BUFFER;
    memset(buffer, 0, SDB_FILE_V1_HEADER_SIZE);
    int64_t version = SDB_FILE_VERSION_INITIAL;
    int32_t offset = 0;
    memcpy(buffer + offset, &version, sizeof(version));
    offset += sizeof(version);
    memcpy(buffer + offset, &header->applyIndex, sizeof(int64_t));
    offset += sizeof(int64_t);
    memcpy(buffer + offset, &header->applyTerm, sizeof(int64_t));
    offset += sizeof(int64_t);
    memcpy(buffer + offset, &header->applyConfig, sizeof(int64_t));
    offset += sizeof(int64_t);
    for (int32_t table = 0; table < SDB_FILE_V1_BASE_TABLE_COUNT; ++table) {
      memcpy(buffer + offset, &header->maxId[table], sizeof(int64_t));
      offset += sizeof(int64_t);
    }
    for (int32_t table = 0; table < SDB_FILE_V1_BASE_TABLE_COUNT; ++table) {
      memcpy(buffer + offset, &header->tableVer[table], sizeof(int64_t));
      offset += sizeof(int64_t);
    }
    for (int32_t table = SDB_FILE_V1_BASE_TABLE_COUNT; table < SDB_FILE_V1_TABLE_COUNT; ++table) {
      memcpy(buffer + offset, &header->maxId[table], sizeof(int64_t));
      offset += sizeof(int64_t);
      memcpy(buffer + offset, &header->tableVer[table], sizeof(int64_t));
      offset += sizeof(int64_t);
    }
    *length = offset;
    return offset == SDB_FILE_V1_HEADER_SIZE ? 0 : TSDB_CODE_FILE_CORRUPTED;
  }

  if (header->fileVersion != SDB_FILE_VERSION_CURRENT || header->tableCount <= 0 ||
      header->tableCount > SDB_FILE_MAX_TABLE_COUNT) {
    return TSDB_CODE_SDB_INVALID_DATA_VER;
  }
  int64_t headerLength =
      SDB_FILE_V2_HEADER_FIXED_SIZE + (int64_t)header->tableCount * SDB_FILE_V2_ENTRY_SIZE;
  if (capacity < headerLength) return TSDB_CODE_OUT_OF_BUFFER;
  memset(buffer, 0, headerLength);
  sdbPutU64Le(buffer, 0, SDB_FILE_VERSION_CURRENT);
  sdbPutU32Le(buffer, 8, (uint32_t)headerLength);
  sdbPutU32Le(buffer, 12, (uint32_t)header->tableCount);
  sdbPutU64Le(buffer, 16, (uint64_t)header->applyIndex);
  sdbPutU64Le(buffer, 24, (uint64_t)header->applyTerm);
  sdbPutU64Le(buffer, 32, (uint64_t)header->applyConfig);
  sdbPutU32Le(buffer, 44, SDB_FILE_V2_ENTRY_SIZE);
  for (int32_t table = 0; table < header->tableCount; ++table) {
    int32_t offset = SDB_FILE_V2_HEADER_FIXED_SIZE + table * SDB_FILE_V2_ENTRY_SIZE;
    sdbPutU64Le(buffer, offset, (uint64_t)header->maxId[table]);
    sdbPutU64Le(buffer, offset + 8, (uint64_t)header->tableVer[table]);
  }
  sdbPutU32Le(buffer, 56, 0);
  sdbPutU32Le(buffer, 56, (uint32_t)taosCalcChecksum(0, buffer, (int32_t)headerLength));
  *length = headerLength;
  return 0;
}

int32_t sdbClassifyRawFileVersion(SSdb *pSdb, const SSdbRaw *pRaw, int32_t *fileVersion) {
  if (pSdb == NULL || pRaw == NULL || fileVersion == NULL) return TSDB_CODE_INVALID_PARA;
  if (pRaw->type < 0 || pRaw->type >= SDB_MAX) return TSDB_CODE_SDB_INVALID_DATA_VER;
  if (pSdb->classifyFileVersionFps[pRaw->type] == NULL) {
    int32_t version = sdbGetRawDefaultFileVersion(pRaw);
    if (version < 0) return version;
    *fileVersion = version;
    return 0;
  }
  int32_t version = SDB_FILE_VERSION_INITIAL;
  int32_t code = pSdb->classifyFileVersionFps[pRaw->type](pSdb, pRaw, &version);
  if (code != 0) return code;
  if (version != SDB_FILE_VERSION_INITIAL && version != SDB_FILE_VERSION_CURRENT) {
    return TSDB_CODE_SDB_INVALID_DATA_VER;
  }
  *fileVersion = version;
  return 0;
}

int32_t sdbRequireFileVersion(SSdb *pSdb, int32_t fileVersion) {
  if (pSdb == NULL || (fileVersion != SDB_FILE_VERSION_INITIAL &&
                       fileVersion != SDB_FILE_VERSION_CURRENT)) {
    return TSDB_CODE_INVALID_PARA;
  }
  (void)taosThreadMutexLock(&pSdb->formatLock);
  if (fileVersion > pSdb->requiredFileVersion) pSdb->requiredFileVersion = fileVersion;
  (void)taosThreadMutexUnlock(&pSdb->formatLock);
  return 0;
}

int32_t sdbGetRequiredFileVersion(SSdb *pSdb) {
  if (pSdb == NULL) return TSDB_CODE_INVALID_PARA;
  (void)taosThreadMutexLock(&pSdb->formatLock);
  int32_t version = pSdb->requiredFileVersion;
  (void)taosThreadMutexUnlock(&pSdb->formatLock);
  return version;
}

int32_t sdbGetWrittenFileVersion(SSdb *pSdb) {
  if (pSdb == NULL) return TSDB_CODE_INVALID_PARA;
  (void)taosThreadMutexLock(&pSdb->formatLock);
  int32_t version = pSdb->writtenFileVersion;
  (void)taosThreadMutexUnlock(&pSdb->formatLock);
  return version;
}

static int32_t sdbGetRawDefaultFileVersion(const SSdbRaw *pRaw) {
  if (pRaw == NULL || pRaw->pData == NULL || pRaw->dataLen < 0) return TSDB_CODE_INVALID_MSG;
  if (pRaw->type >= SDB_FILE_V1_LAST_TABLE_INDEX) return SDB_FILE_VERSION_CURRENT;
  if (pRaw->type == SDB_CQ_TOPIC_STATE) return SDB_FILE_VERSION_CURRENT;
  if (pRaw->type != SDB_TOPIC) return SDB_FILE_VERSION_INITIAL;
  int32_t offset = TSDB_TOPIC_FNAME_LEN + TSDB_DB_FNAME_LEN + TSDB_USER_LEN +
                   3 * (int32_t)sizeof(int64_t) + (int32_t)sizeof(int64_t) +
                   (int32_t)sizeof(int32_t);
  if (offset < 0 || offset + (int32_t)sizeof(int8_t) > pRaw->dataLen) return TSDB_CODE_INVALID_MSG;
  int8_t subtype = 0;
  memcpy(&subtype, pRaw->pData + offset, sizeof(subtype));
  return subtype == TOPIC_SUB_TYPE__CQ ? SDB_FILE_VERSION_CURRENT : SDB_FILE_VERSION_INITIAL;
}

static int32_t sdbReadFileHead(SSdb *pSdb, TdFilePtr pFile, SSdbFileHeader *outHeader) {
  uint8_t buffer[SDB_FILE_MAX_HEADER_SIZE] = {0};
  int64_t readLen = taosReadFile(pFile, buffer, sizeof(buffer));
  if (readLen < 0) return terrno;
  if (readLen < (int64_t)sizeof(int64_t)) return TSDB_CODE_FILE_CORRUPTED;

  SSdbFileHeader header = {0};
  int32_t code = sdbParseFileHeader(buffer, readLen, &header);
  if (code != 0) return code;
  if (header.fileVersion == SDB_FILE_VERSION_CURRENT && header.tableCount > SDB_MAX) {
    mError("sdb file tableCount:%d exceeds supported SDB_MAX:%d", header.tableCount, SDB_MAX);
    return TSDB_CODE_SDB_INVALID_DATA_VER;
  }
  if (taosLSeekFile(pFile, header.headerLength, SEEK_SET) != header.headerLength) return terrno;

  memset(pSdb->maxId, 0, sizeof(pSdb->maxId));
  memset(pSdb->tableVer, 0, sizeof(pSdb->tableVer));
  int32_t supportedCount = TMIN(header.tableCount, SDB_MAX);
  memcpy(pSdb->maxId, header.maxId, supportedCount * sizeof(int64_t));
  memcpy(pSdb->tableVer, header.tableVer, supportedCount * sizeof(int64_t));
  pSdb->applyIndex = header.applyIndex;
  pSdb->applyTerm = header.applyTerm;
  pSdb->applyConfig = header.applyConfig;
  pSdb->readFileVersion = header.fileVersion;
  pSdb->readFileTableCount = header.tableCount;
  pSdb->writtenFileVersion = header.fileVersion;
  if (header.fileVersion > pSdb->requiredFileVersion) pSdb->requiredFileVersion = header.fileVersion;
  if (outHeader != NULL) *outHeader = header;

  mInfo("read sdb head version:%d headerLength:%d tableCount:%d apply index:%" PRId64 " term:%" PRId64
        " config:%" PRId64,
        header.fileVersion, header.headerLength, header.tableCount, header.applyIndex, header.applyTerm,
        header.applyConfig);
  return 0;
}

static int32_t sdbWriteFileHead(SSdb *pSdb, TdFilePtr pFile, int32_t fileVersion) {
  SSdbFileHeader header = {0};
  header.fileVersion = fileVersion;
  header.tableCount = fileVersion == SDB_FILE_VERSION_INITIAL ? SDB_FILE_V1_TABLE_COUNT : SDB_MAX;
  header.applyIndex = pSdb->applyIndex;
  header.applyTerm = pSdb->applyTerm;
  header.applyConfig = pSdb->applyConfig;
  int32_t copyCount = TMIN(header.tableCount, SDB_MAX);
  memcpy(header.maxId, pSdb->maxId, copyCount * sizeof(int64_t));
  memcpy(header.tableVer, pSdb->tableVer, copyCount * sizeof(int64_t));

  uint8_t buffer[SDB_FILE_MAX_HEADER_SIZE] = {0};
  int64_t length = 0;
  int32_t code = sdbSerializeFileHeader(&header, buffer, sizeof(buffer), &length);
  if (code != 0) return code;
  if (taosWriteFile(pFile, buffer, length) != length) return terrno;

  mInfo("write sdb head version:%d headerLength:%" PRId64 " tableCount:%d apply index:%" PRId64
        " term:%" PRId64 " config:%" PRId64,
        fileVersion, length, header.tableCount, pSdb->applyIndex, pSdb->applyTerm, pSdb->applyConfig);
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

static int32_t sdbInspectRaw(TdFilePtr file, bool encrypted, const SSdbFileHeader *header,
                             SSdbRaw **ppRaw) {
  SSdbRaw head = {0};
  int64_t n = taosReadFile(file, &head, sizeof(head));
  *ppRaw = NULL;
  if (n == 0) return 0;
  if (n < 0) return terrno;
  if (header == NULL) return TSDB_CODE_INVALID_PARA;
  int32_t code = sdbValidateRawTypeForHeader(header, head.type);
  if (code != 0) {
    mError("invalid sdb raw type:%d for file version:%d tableCount:%d", head.type,
           header->fileVersion, header->tableCount);
    return code;
  }
  int64_t maximumLength = TSDB_MAX_MSG_SIZE;
  if (head.type == SDB_TRANS) {
    // A transaction snapshot embeds its action raws, including CQ topic/state
    // objects whose raw size may exceed TSDB_MAX_MSG_SIZE. Keep the actual
    // allocation bounded by the on-disk length and int32 checks below.
    maximumLength = INT32_MAX;
  } else if ((head.type == SDB_TOPIC && head.sver >= 5) || head.type == SDB_CQ_TOPIC_STATE) {
    maximumLength = SDB_CQ_MAX_RAW_BYTES;
  }
  if (n != sizeof(head) || head.dataLen < 0 || head.dataLen > maximumLength ||
      head.status < SDB_STATUS_INIT || head.status > SDB_STATUS_UPDATE) {
    return TSDB_CODE_FILE_CORRUPTED;
  }
  int64_t diskLength = encrypted ? ((int64_t)head.dataLen + 15) / 16 * 16 : head.dataLen;
  int64_t allocationLength = sizeof(head) + diskLength + sizeof(int32_t);
  int64_t fileSize = 0;
  int32_t statCode = taosFStatFile(file, &fileSize, NULL);
  if (statCode != 0) return statCode;
  int64_t position = taosLSeekFile(file, 0, SEEK_CUR);
  if (position < 0) return terrno;
  if (diskLength > INT32_MAX - (int32_t)sizeof(head) - (int32_t)sizeof(int32_t) ||
      position > fileSize || diskLength + (int64_t)sizeof(int32_t) > fileSize - position) {
    return TSDB_CODE_FILE_CORRUPTED;
  }
  int32_t diskLen = (int32_t)diskLength;
  SSdbRaw *raw = taosMemoryMalloc(allocationLength);
  if (raw == NULL) return terrno;
  memcpy(raw, &head, sizeof(head));
  code = 0;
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
  SSdbFileHeader header = {0};
  int32_t code = sdbReadFileHead(pHead, file, &header);
  if (code == 0 && sdbV1HeaderNeedsCurrentVersion(&header)) {
    code = TSDB_CODE_SDB_INVALID_DATA_VER;
  }
  while (code == 0) {
    SSdbRaw *raw = NULL;
    code = sdbInspectRaw(file, encrypted, &header, &raw);
    if (code != 0 || raw == NULL) break;
    int32_t requiredVersion = SDB_FILE_VERSION_INITIAL;
    if (raw->type >= SDB_MAX) {
      code = TSDB_CODE_SDB_INVALID_DATA_VER;
    } else {
      code = sdbClassifyRawFileVersion(pHead, raw, &requiredVersion);
    }
    if (code == 0 && requiredVersion > header.fileVersion) {
      code = TSDB_CODE_SDB_INVALID_DATA_VER;
    }
    if (code != 0) {
      mError("invalid sdb raw type:%d in snapshot:%s version:%d tableCount:%d required:%d",
             raw->type, path, header.fileVersion, header.tableCount, requiredVersion);
      taosMemoryFree(raw);
      break;
    }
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

int32_t sdbValidateFile(const char *path, bool encrypted, SSdb *pClassifiers) {
  SSdb candidate = {0};
  candidate.requiredFileVersion = SDB_FILE_VERSION_INITIAL;
  candidate.writtenFileVersion = SDB_FILE_VERSION_INITIAL;
  if (pClassifiers != NULL) {
    memcpy(candidate.classifyFileVersionFps, pClassifiers->classifyFileVersionFps,
           sizeof(candidate.classifyFileVersionFps));
  }
  return sdbInspectFile(path, encrypted, &candidate, sdbValidateSnapshotVisit, NULL);
}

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

int32_t sdbRewriteFileWithClassifiers(const char *path, bool encrypted, SSdb *pClassifiers,
                                      SdbRewriteFp rewrite, void *param) {
  if (path == NULL || rewrite == NULL) return TSDB_CODE_INVALID_PARA;
  if (encrypted && tsMetaKey[0] == '\0') {
    return TSDB_CODE_DNODE_INVALID_ENCRYPT_CONFIG;
  }
  SSdb defaultClassifiers = {0};
  SSdb *classifiers = pClassifiers != NULL ? pClassifiers : &defaultClassifiers;
  TdFilePtr file = taosOpenFile(path, TD_FILE_READ | TD_FILE_CLOEXEC);
  if (file == NULL) return terrno;

  SSdb head = {0};
  head.requiredFileVersion = SDB_FILE_VERSION_INITIAL;
  head.writtenFileVersion = SDB_FILE_VERSION_INITIAL;
  SSdbFileHeader inputHeader = {0};
  int32_t code = sdbReadFileHead(&head, file, &inputHeader);
  int32_t outputVersion = head.readFileVersion;
  int32_t outputTableCount = head.readFileTableCount;
  if (code == 0 && sdbV1HeaderNeedsCurrentVersion(&inputHeader)) {
    outputVersion = SDB_FILE_VERSION_CURRENT;
  }
  while (code == 0) {
    SSdbRaw *raw = NULL;
    code = sdbInspectRaw(file, encrypted, &inputHeader, &raw);
    if (code != 0 || raw == NULL) break;
    int32_t rawVersion = SDB_FILE_VERSION_INITIAL;
    if (raw->type >= SDB_MAX) {
      code = TSDB_CODE_SDB_INVALID_DATA_VER;
    } else {
      code = sdbClassifyRawFileVersion(classifiers, raw, &rawVersion);
    }
    if (code == 0 && rawVersion > outputVersion) {
      outputVersion = rawVersion;
    }
    taosMemoryFree(raw);
  }
  int32_t closeCode = taosCloseFile(&file);
  if (code == 0) code = closeCode;
  if (code != 0) {
    mError("failed to scan snapshot:%s since %s", path, tstrerror(code));
    return code;
  }

  char bodyfile[PATH_MAX] = {0};
  int32_t bodyPathLength = snprintf(bodyfile, sizeof(bodyfile), "%s.tmp.body", path);
  if (bodyPathLength < 0 || bodyPathLength >= (int32_t)sizeof(bodyfile)) {
    return TSDB_CODE_OUT_OF_BUFFER;
  }
  (void)taosRemoveFile(bodyfile);
  TdFilePtr body = taosOpenFile(bodyfile, TD_FILE_CREATE | TD_FILE_WRITE | TD_FILE_TRUNC | TD_FILE_CLOEXEC);
  if (body == NULL) return terrno;

  file = taosOpenFile(path, TD_FILE_READ | TD_FILE_CLOEXEC);
  if (file == NULL) {
    code = terrno;
    goto _remove_body;
  }
  SSdb reread = {0};
  reread.requiredFileVersion = SDB_FILE_VERSION_INITIAL;
  reread.writtenFileVersion = SDB_FILE_VERSION_INITIAL;
  SSdbFileHeader rereadHeader = {0};
  code = sdbReadFileHead(&reread, file, &rereadHeader);
  if (code != 0) {
    (void)taosCloseFile(&file);
    goto _remove_body;
  }
  while (code == 0) {
    SSdbRaw *raw = NULL;
    code = sdbInspectRaw(file, encrypted, &rereadHeader, &raw);
    if (code != 0 || raw == NULL) break;
    SSdbRaw *replacement = NULL;
    if (code == 0) code = rewrite(raw, param, &replacement);
    SSdbRaw *output = replacement != NULL ? replacement : raw;
    int32_t replacementVersion = SDB_FILE_VERSION_INITIAL;
    if (code == 0 && output->type >= SDB_MAX) {
      code = TSDB_CODE_SDB_INVALID_DATA_VER;
    } else if (code == 0) {
      code = sdbClassifyRawFileVersion(classifiers, output, &replacementVersion);
    }
    if (code == 0 && replacementVersion > outputVersion) outputVersion = replacementVersion;
    if (code == 0) code = sdbRewriteRaw(body, output, encrypted);
    taosMemoryFree(raw);
    taosMemoryFree(replacement);
  }
  if (code == 0) code = taosFsyncFile(body);
  closeCode = taosCloseFile(&file);
  if (code == 0) code = closeCode;
  closeCode = taosCloseFile(&body);
  if (code == 0) code = closeCode;
  if (code != 0) goto _remove_body;

  char tmpfile[PATH_MAX] = {0};
  int32_t n = snprintf(tmpfile, sizeof(tmpfile), "%s.tmp", path);
  if (n < 0 || n >= (int32_t)sizeof(tmpfile)) {
    code = TSDB_CODE_OUT_OF_BUFFER;
    goto _remove_body;
  }
  TdFilePtr tmp = taosOpenFile(tmpfile, TD_FILE_CREATE | TD_FILE_WRITE | TD_FILE_TRUNC | TD_FILE_CLOEXEC);
  if (tmp == NULL) {
    code = terrno;
    goto _remove_body;
  }

  SSdbFileHeader outputHeader = {0};
  outputHeader.fileVersion = outputVersion;
  outputHeader.tableCount = outputVersion == SDB_FILE_VERSION_INITIAL ? SDB_FILE_V1_TABLE_COUNT
                                                                     : TMAX(outputTableCount, SDB_MAX);
  outputHeader.applyIndex = reread.applyIndex;
  outputHeader.applyTerm = reread.applyTerm;
  outputHeader.applyConfig = reread.applyConfig;
  int32_t copyCount = TMIN(outputHeader.tableCount, SDB_FILE_MAX_TABLE_COUNT);
  memcpy(outputHeader.maxId, inputHeader.maxId, copyCount * sizeof(int64_t));
  memcpy(outputHeader.tableVer, inputHeader.tableVer, copyCount * sizeof(int64_t));

  uint8_t headerBytes[SDB_FILE_MAX_HEADER_SIZE] = {0};
  int64_t headerLength = 0;
  code = sdbSerializeFileHeader(&outputHeader, headerBytes, sizeof(headerBytes), &headerLength);
  if (code == 0 && taosWriteFile(tmp, headerBytes, headerLength) != headerLength) code = terrno;

  body = taosOpenFile(bodyfile, TD_FILE_READ | TD_FILE_CLOEXEC);
  if (code == 0 && body == NULL) code = terrno;
  char copyBuffer[64 * 1024];
  while (code == 0 && body != NULL) {
    int64_t readLen = taosReadFile(body, copyBuffer, sizeof(copyBuffer));
    if (readLen == 0) break;
    if (readLen < 0) {
      code = terrno;
      break;
    }
    if (taosWriteFile(tmp, copyBuffer, readLen) != readLen) {
      code = terrno;
      break;
    }
  }
  if (body != NULL) {
    closeCode = taosCloseFile(&body);
    if (code == 0) code = closeCode;
  }
  if (code == 0) code = taosFsyncFile(tmp);
  closeCode = taosCloseFile(&tmp);
  if (code == 0) code = closeCode;
  if (code == 0) code = taosRenameFile(tmpfile, path);
  if (code != 0) {
    int32_t removeCode = taosRemoveFile(tmpfile);
    if (removeCode != 0) {
      mError("failed to remove temporary snapshot:%s since %s", tmpfile, tstrerror(removeCode));
    }
    mError("failed to rewrite snapshot:%s version:%d tableCount:%d since %s", path,
           outputHeader.fileVersion, outputHeader.tableCount, tstrerror(code));
  }
  (void)taosRemoveFile(bodyfile);
  return code;

_remove_body:
  (void)taosCloseFile(&file);
  (void)taosCloseFile(&body);
  (void)taosRemoveFile(bodyfile);
  return code;
}

int32_t sdbRewriteFile(const char *path, bool encrypted, SdbRewriteFp rewrite, void *param) {
  return sdbRewriteFileWithClassifiers(path, encrypted, NULL, rewrite, param);
}

static int32_t sdbReadFileImp(SSdb *pSdb) {
  int64_t offset = 0;
  int32_t code = 0, lino = 0;
  int64_t ret = 0;
  char    file[PATH_MAX] = {0};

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

  TdFilePtr pFile = taosOpenFile(file, TD_FILE_READ);
  if (pFile == NULL) {
    code = terrno;
    mInfo("read sdb file:%s finished since %s", file, tstrerror(code));
    return 0;
  }

  SSdbFileHeader fileHeader = {0};
  code = sdbReadFileHead(pSdb, pFile, &fileHeader);
  if (code != 0) {
    mError("failed to read sdb file:%s head since %s", file, tstrerror(code));
    int32_t ret = 0;
    if ((ret = taosCloseFile(&pFile)) != 0) {
      mError("failed to close sdb file:%s since %s", file, tstrerror(ret));
    }
    return code;
  }

  int64_t tableVer[SDB_MAX] = {0};
  memcpy(tableVer, pSdb->tableVer, sizeof(tableVer));
  if (sdbV1HeaderNeedsCurrentVersion(&fileHeader)) {
    code = sdbRequireFileVersion(pSdb, SDB_FILE_VERSION_CURRENT);
  }

  while (code == 0) {
    SSdbRaw *pRaw = NULL;
    code = sdbInspectRaw(pFile, pSdb->encrypted, &fileHeader, &pRaw);
    if (code != 0 || pRaw == NULL) break;
    if (pRaw->type >= SDB_MAX || pSdb->decodeFps[pRaw->type] == NULL) {
      mError("unsupported sdb raw type:%d in file version:%d tableCount:%d", pRaw->type,
             fileHeader.fileVersion, fileHeader.tableCount);
      code = TSDB_CODE_SDB_INVALID_DATA_VER;
      sdbFreeRaw(pRaw);
      break;
    }
    int32_t requiredVersion = SDB_FILE_VERSION_INITIAL;
    code = sdbClassifyRawFileVersion(pSdb, pRaw, &requiredVersion);
    if (code == 0) code = sdbRequireFileVersion(pSdb, requiredVersion);
    if (code != 0) {
      sdbFreeRaw(pRaw);
      break;
    }

    SdbLoadFilterFp filterFp = pSdb->loadFilterFps[pRaw->type];
    if (filterFp != NULL && (*filterFp)(pSdb, pRaw, 1) > 0) {
      pSdb->loadSkipped++;
      // The record was allocated by sdbInspectRaw for this iteration only, so a skipped record has to be
      // released here; the write path below frees it right after handing it over.
      sdbFreeRaw(pRaw);
      continue;
    }

    code = sdbWriteWithoutFree(pSdb, pRaw);
    sdbFreeRaw(pRaw);
    if (code != 0) {
      mError("failed to exec sdbWrite while read sdb file:%s since %s", file, terrstr());
      break;
    }
  }

  if (code != 0) goto _exit;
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

  if (code == 0 &&
      sdbGetRequiredFileVersion(pSdb) > sdbGetWrittenFileVersion(pSdb)) {
    mInfo("sdb.data requires file version:%d but is written as:%d, upgrading before open completes",
          sdbGetRequiredFileVersion(pSdb), sdbGetWrittenFileVersion(pSdb));
    code = sdbWriteFileLocked(pSdb, 0);
    if (code != 0) {
      mError("failed to upgrade sdb.data file format before open completes since %s",
             tstrerror(code));
    }
  }

  (void)taosThreadMutexUnlock(&pSdb->filelock);
  return code;
}

int32_t sdbWriteFileImp(SSdb *pSdb, int32_t skip_type) {
  int32_t code = 0;
  // First failure while encoding/writing a table. The next table assigns its own result to 'code',
  // so a later success would otherwise clear it and let a snapshot with missing rows replace the
  // current file.
  int32_t writeErr = 0;

  char tmpfile[PATH_MAX] = {0};
  snprintf(tmpfile, sizeof(tmpfile), "%s%ssdb.data", pSdb->tmpDir, TD_DIRSEP);
  char curfile[PATH_MAX] = {0};
  snprintf(curfile, sizeof(curfile), "%s%ssdb.data", pSdb->currDir, TD_DIRSEP);

  int32_t fileVersion = sdbGetRequiredFileVersion(pSdb);
  if (fileVersion != SDB_FILE_VERSION_INITIAL && fileVersion != SDB_FILE_VERSION_CURRENT) {
    return fileVersion < 0 ? fileVersion : TSDB_CODE_SDB_INVALID_DATA_VER;
  }
  if (fileVersion == SDB_FILE_VERSION_INITIAL) {
    for (int32_t table = SDB_FILE_V1_TABLE_COUNT - 1; table < SDB_MAX; ++table) {
      if (pSdb->maxId[table] != 0 || pSdb->tableVer[table] != 0) {
        fileVersion = SDB_FILE_VERSION_CURRENT;
        break;
      }
    }
  }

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

  code = sdbWriteFileHead(pSdb, pFile, fileVersion);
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
        int32_t rawVersion = SDB_FILE_VERSION_INITIAL;
        code = sdbClassifyRawFileVersion(pSdb, pRaw, &rawVersion);
        if (code == 0 && rawVersion > fileVersion) code = TSDB_CODE_SDB_INVALID_DATA_VER;
        if (code != 0) {
          taosHashCancelIterate(hash, ppRow);
          sdbFreeRaw(pRaw);
          break;
        }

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
    // Latch this table's failure before the next table can overwrite 'code' with its own result.
    if (code != 0) {
      writeErr = code;
    }
    int64_t lockHoldMs = taosGetMonoTimestampMs() - lockWaitStartMs;
    sdbUnLock(pSdb, i);
    if (lockHoldMs >= 100) {
      mInfo("sdb table:%s released write lock, held %" PRId64 " ms (incl. waiting %" PRId64 " ms)", sdbTableName(i),
            lockHoldMs, lockWaitMs);
    }
    // Stop writing once a table failed: keeping the current file and commit position is the only
    // way to avoid persisting a snapshot that silently lost rows.
    if (writeErr != 0) {
      break;
    }
  }

  if (writeErr != 0) {
    code = writeErr;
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
    (void)taosThreadMutexLock(&pSdb->formatLock);
    pSdb->writtenFileVersion = fileVersion;
    (void)taosThreadMutexUnlock(&pSdb->formatLock);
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

static int32_t sdbWriteFileLocked(SSdb *pSdb, int32_t delta) {
  int32_t code = 0;
  int32_t requiredVersion = sdbGetRequiredFileVersion(pSdb);
  int32_t writtenVersion = sdbGetWrittenFileVersion(pSdb);
  bool    needsFormatUpgrade = requiredVersion > writtenVersion;
  if (!needsFormatUpgrade && pSdb->applyIndex == pSdb->commitIndex) {
    return 0;
  }

  if (!needsFormatUpgrade && pSdb->applyIndex - pSdb->commitIndex < delta) {
    return 0;
  }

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
  return code;
}

int32_t sdbWriteFile(SSdb *pSdb, int32_t delta) {
  (void)taosThreadMutexLock(&pSdb->filelock);
  int32_t code = sdbWriteFileLocked(pSdb, delta);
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

int32_t sdbStartReadWithMetaCopy(SSdb *pSdb, SSdbIter **ppIter, int64_t *index, int64_t *term,
                                 int64_t *config, SdbSnapshotMetaCopyFp copyMeta, void *param) {
  int32_t   code = 0;
  SSdbIter *pIter = sdbCreateIter(pSdb);
  if (pIter == NULL) return -1;

  char datafile[PATH_MAX] = {0};
  snprintf(datafile, sizeof(datafile), "%s%ssdb.data", pSdb->currDir, TD_DIRSEP);

  (void)taosThreadMutexLock(&pSdb->filelock);
  // A caller that copies the file next to the metadata must see every applied change. With the
  // delta threshold used for the plain read iterator, pending rows below the threshold make the
  // write look up to date and the copy would still contain the previous snapshot. Force the write
  // (delta 0) whenever a metadata copy is requested.
  code = sdbWriteFileLocked(pSdb, copyMeta != NULL ? 0 : INT32_MAX);
  if (code != 0) {
    (void)taosThreadMutexUnlock(&pSdb->filelock);
    sdbCloseIter(pIter);
    TAOS_RETURN(code);
  }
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
  if (copyMeta != NULL) {
    code = copyMeta(param);
    if (code != 0) {
      (void)taosThreadMutexUnlock(&pSdb->filelock);
      sdbCloseIter(pIter);
      TAOS_RETURN(code);
    }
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

int32_t sdbStartRead(SSdb *pSdb, SSdbIter **ppIter, int64_t *index, int64_t *term, int64_t *config) {
  return sdbStartReadWithMetaCopy(pSdb, ppIter, index, term, config, NULL, NULL);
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

static int32_t sdbValidateSnapshotVisit(SSdbRaw *pRaw, void *param) {
  (void)pRaw;
  (void)param;
  return 0;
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

  SSdb candidate = {0};
  candidate.requiredFileVersion = SDB_FILE_VERSION_INITIAL;
  candidate.writtenFileVersion = SDB_FILE_VERSION_INITIAL;
  memcpy(candidate.classifyFileVersionFps, pSdb->classifyFileVersionFps,
         sizeof(candidate.classifyFileVersionFps));
  code = sdbInspectFile(pIter->name, pSdb->encrypted, &candidate, sdbValidateSnapshotVisit, NULL);
  if (code != 0) {
    mError("sdbiter:%p, candidate snapshot validation failed:%s", pIter, tstrerror(code));
    goto _OVER;
  }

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
