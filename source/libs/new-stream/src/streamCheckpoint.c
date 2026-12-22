/*
 * Copyright (c) 2025 TAOS Data, Inc. <jhtao@taosdata.com>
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
#include "stream.h"
#include "streamInt.h"
#include "tchecksum.h"
#include "tencrypt.h"
#include "tglobal.h"
#include "trpc.h"
#include "tuuid.h"

TdThreadMutex mtx;
SHashObj* checkpointReadyMap = NULL;

// Serialize each stream's read/compare/rename with other writers and DROP. Separate stripes
// allow unrelated streams to perform disk I/O concurrently; no network calls take these locks.
static TdThreadMutex checkpointLocks[64];
static TdThreadOnce  checkpointLocksOnce = PTHREAD_ONCE_INIT;
static int32_t       checkpointLocksCode;

static void initCheckpointLocks(void) {
  for (int32_t i = 0; i < tListLen(checkpointLocks); ++i) {
    checkpointLocksCode = taosThreadMutexInit(&checkpointLocks[i], NULL);
    if (checkpointLocksCode) {
      while (i > 0) (void)taosThreadMutexDestroy(&checkpointLocks[--i]);
      return;
    }
  }
}

static int32_t lockCheckpoint(int64_t streamId, TdThreadMutex** lock) {
  TAOS_CHECK_RETURN(taosThreadOnce(&checkpointLocksOnce, initCheckpointLocks));
  if (checkpointLocksCode) return checkpointLocksCode;
  *lock = &checkpointLocks[(uint64_t)streamId % tListLen(checkpointLocks)];
  return taosThreadMutexLock(*lock);
}

static int32_t getFilePath(char* filepath) {
  if (snprintf(filepath, PATH_MAX, "%s%ssnode%scheckpoint", tsDataDir, TD_DIRSEP, TD_DIRSEP) < 0) {
    stError("failed to generate checkpoint path for");
    return TSDB_CODE_FAILED;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t getFileName(char* filepath, int64_t streamId, const char* suffix) {
  int32_t len = snprintf(filepath, PATH_MAX, "%s%ssnode%scheckpoint%s%" PRIx64 ".%s", tsDataDir, TD_DIRSEP,
                         TD_DIRSEP, TD_DIRSEP, streamId, suffix);
  if (len < 0 || len >= PATH_MAX) return TSDB_CODE_OUT_OF_RANGE;
  return TSDB_CODE_SUCCESS;
}

static int32_t writeFile(char* filepath, const void* data, int64_t dataLen) {
  int32_t   code = 0;
  int32_t   lino = 0;
  TdFilePtr pFile = NULL;
  char*     encryptedData = NULL;
  int32_t   writeLen = dataLen;

  pFile = taosOpenFile(filepath, TD_FILE_CREATE | TD_FILE_WRITE | TD_FILE_TRUNC | TD_FILE_CLOEXEC);
  STREAM_CHECK_NULL_GOTO(pFile, terrno);

  // Wait for keys to be loaded (similar to mnode)
  if (taosWaitCfgKeyLoaded() != 0) {
    code = terrno;
    goto end;
  }

  // Encrypt data if metaKey is set (reference: sdbFile.c line 562-590)
  if (tsMetaKey[0] != '\0') {
    writeLen = ENCRYPTED_LEN(dataLen);
    encryptedData = taosMemoryMalloc(writeLen);
    STREAM_CHECK_NULL_GOTO(encryptedData, terrno);

    // Pad with zeros
    memset(encryptedData, 0, writeLen);
    memcpy(encryptedData, data, dataLen);

    // Encrypt using CBC with metaKey
    SCryptOpts opts = {0};
    opts.len = writeLen;
    opts.source = encryptedData;
    opts.result = encryptedData;
    opts.unitLen = 16;
    opts.pOsslAlgrName = taosGetEncryptAlgoName(tsEncryptAlgorithmType);
    tstrncpy(opts.key, tsMetaKey, ENCRYPT_KEY_LEN + 1);

    int32_t count = CBC_Encrypt(&opts);
    if (count != writeLen) {
      stError("failed to encrypt checkpoint data, dataLen:%" PRId64 ", encryptedLen:%d", dataLen, writeLen);
      code = terrno ? terrno : TSDB_CODE_UTIL_CRYPT_FAIL_EXEC;
      goto end;
    }

    stDebug("encrypted checkpoint: original len:%" PRId64 ", encrypted len:%d", dataLen, writeLen);
  }

  // Write original data length first (unencrypted metadata for decryption)
  STREAM_CHECK_CONDITION_GOTO(taosWriteFile(pFile, &dataLen, sizeof(int64_t)) != sizeof(int64_t),
                              terrno ? terrno : TAOS_SYSTEM_ERROR(EIO));

  // Write encrypted/plain data
  const void* writeData = (encryptedData != NULL) ? encryptedData : data;
  STREAM_CHECK_CONDITION_GOTO(taosWriteFile(pFile, writeData, writeLen) != writeLen,
                              terrno ? terrno : TAOS_SYSTEM_ERROR(EIO));

  STREAM_CHECK_CONDITION_GOTO(taosFsyncFile(pFile) < 0, terrno);
  STREAM_CHECK_CONDITION_GOTO(taosCloseFile(&pFile) != 0, terrno);

end:
  taosMemoryFree(encryptedData);
  if (pFile != NULL) {
    (void)taosCloseFile(&pFile);
  }
  STREAM_PRINT_LOG_END(code, lino);
  return code;
}

static int32_t writeCheckpointFile(int64_t streamId, bool staged, const void* data, int64_t dataLen) {
  int32_t code = 0;
  int32_t lino = 0;
  char    filepath[PATH_MAX] = {0};
  char    filepathTmp[PATH_MAX] = {0};
  if (!data || dataLen < 2 * INT_BYTES + LONG_BYTES) return TSDB_CODE_INVALID_PARA;
  if (dataLen > INT32_MAX || (tsMetaKey[0] && (ENCRYPTED_LEN(dataLen)) > INT32_MAX)) return TSDB_CODE_OUT_OF_RANGE;

  STREAM_CHECK_RET_GOTO(getFilePath(filepath));
  STREAM_CHECK_RET_GOTO(taosMkDir(filepath));

  STREAM_CHECK_RET_GOTO(getFileName(filepath, streamId, staged ? "stage" : "ck"));
  // Publish only a fully written checkpoint, including the first write.
  STREAM_CHECK_RET_GOTO(getFileName(filepathTmp, streamId, staged ? "stage.tmp" : "tmp"));
  STREAM_CHECK_RET_GOTO(writeFile(filepathTmp, data, dataLen));
  code = taosRenameFile(filepathTmp, filepath);
  if (code != 0) {
    int32_t ret = taosRemoveFile(filepathTmp);
    stError("failed to rename checkpoint file, code:%d, ret:%d from %s to %s for streamId:%" PRIx64, code, ret,
            filepathTmp, filepath, streamId);
    goto end;
  }

end:
  STREAM_PRINT_LOG_END(code, lino);
  return code;
}

int32_t streamWriteCheckPoint(int64_t streamId, void* data, int64_t dataLen) {
  TdThreadMutex* lock = NULL;
  TAOS_CHECK_RETURN(lockCheckpoint(streamId, &lock));
  int32_t code = writeCheckpointFile(streamId, false, data, dataLen);
  (void)taosThreadMutexUnlock(lock);
  return code;
}

static bool matchesMigrationRecord(int64_t streamId, bool staged, const void* data, int64_t size);

static int32_t readCheckpointFile(int64_t streamId, bool staged, void** data, int64_t* dataLen,
                                  bool* needsEncryption) {
  int32_t   code = 0;
  int32_t   lino = 0;
  char      filepath[PATH_MAX] = {0};
  TdFilePtr pFile = NULL;
  char*     encryptedData = NULL;
  int64_t   originalLen = 0;
  int64_t   readLen = 0;
  int64_t   fileSize = 0;

  if (data == NULL || dataLen == NULL) return TSDB_CODE_INVALID_PARA;
  *data = NULL;
  *dataLen = 0;
  if (needsEncryption) *needsEncryption = false;
  STREAM_CHECK_RET_GOTO(getFileName(filepath, streamId, staged ? "stage" : "ck"));

  terrno = 0;
  pFile = taosOpenFile(filepath, TD_FILE_READ);
  STREAM_CHECK_NULL_GOTO(pFile, errorIsFileNotExist(terrno) ? TSDB_CODE_SUCCESS : terrno);

  STREAM_CHECK_RET_GOTO(taosFStatFile(pFile, &fileSize, NULL));
  STREAM_CHECK_CONDITION_GOTO(fileSize < 2 * INT_BYTES + LONG_BYTES, TSDB_CODE_FILE_CORRUPTED);

  // Read candidate length header (new format has an 8-byte originalLen prefix)
  STREAM_CHECK_CONDITION_GOTO(taosReadFile(pFile, &originalLen, sizeof(int64_t)) != sizeof(int64_t),
                              TSDB_CODE_FILE_CORRUPTED);

  // Only ordinary checkpoints predate the 8-byte originalLen prefix.
  int64_t payloadSize = fileSize - (int64_t)sizeof(originalLen);
  if (originalLen <= 0 || originalLen > INT32_MAX ||
      (payloadSize != originalLen && payloadSize != (ENCRYPTED_LEN(originalLen)))) {
    STREAM_CHECK_CONDITION_GOTO(staged, TSDB_CODE_FILE_CORRUPTED);
    // Old format: entire file is plain data; seek back to beginning
    stDebug("[checkpoint] old-format checkpoint detected for streamId:%" PRIx64 ", fileSize:%" PRId64, streamId,
            fileSize);
    STREAM_CHECK_CONDITION_GOTO(taosLSeekFile(pFile, 0, SEEK_SET) < 0, terrno);
    encryptedData = taosMemoryMalloc(fileSize);
    STREAM_CHECK_NULL_GOTO(encryptedData, terrno);
    STREAM_CHECK_CONDITION_GOTO(taosReadFile(pFile, encryptedData, fileSize) != fileSize, TSDB_CODE_FILE_CORRUPTED);
    if (needsEncryption) {
      STREAM_CHECK_CONDITION_GOTO(!matchesMigrationRecord(streamId, false, encryptedData, fileSize),
                                  TSDB_CODE_FILE_CORRUPTED);
      *needsEncryption = true;
    }
    *data = encryptedData;
    *dataLen = fileSize;
    encryptedData = NULL;  // Transfer ownership
    goto end;
  }

  STREAM_CHECK_CONDITION_GOTO(originalLen < 2 * INT_BYTES + LONG_BYTES, TSDB_CODE_FILE_CORRUPTED);

  STREAM_CHECK_RET_GOTO(taosWaitCfgKeyLoaded());
  bool decrypt = tsMetaKey[0] != '\0';
  if (needsEncryption) {
    // Read precisely what was persisted. A restart can see plaintext and already migrated files together.
    readLen = payloadSize;
  } else {
    readLen = decrypt ? (ENCRYPTED_LEN(originalLen)) : originalLen;
  }
  encryptedData = taosMemoryMalloc(readLen);
  STREAM_CHECK_NULL_GOTO(encryptedData, terrno);
  STREAM_CHECK_CONDITION_GOTO(taosReadFile(pFile, encryptedData, readLen) != readLen, TSDB_CODE_FILE_CORRUPTED);
  if (needsEncryption) {
    int64_t framedSize = staged ? originalLen - (int64_t)sizeof(TSCKSUM) : originalLen;
    *needsEncryption = readLen == originalLen && matchesMigrationRecord(streamId, staged, encryptedData, framedSize);
    decrypt = !*needsEncryption;
    STREAM_CHECK_CONDITION_GOTO(decrypt && readLen != (ENCRYPTED_LEN(originalLen)), TSDB_CODE_FILE_CORRUPTED);
  }

  if (decrypt) {
    char* plainContent = taosMemoryMalloc(readLen);
    STREAM_CHECK_NULL_GOTO(plainContent, terrno);

    // Decrypt using CBC with metaKey
    SCryptOpts opts = {0};
    opts.len = readLen;
    opts.source = encryptedData;
    opts.result = plainContent;
    opts.unitLen = 16;
    opts.pOsslAlgrName = taosGetEncryptAlgoName(tsEncryptAlgorithmType);
    tstrncpy(opts.key, tsMetaKey, ENCRYPT_KEY_LEN + 1);

    int32_t count = CBC_Decrypt(&opts);
    if (count != readLen) {
      stError("failed to decrypt checkpoint for streamId:%" PRIx64 ", dataLen:%" PRId64, streamId, originalLen);
      taosMemoryFree(plainContent);
      code = terrno ? terrno : TSDB_CODE_FILE_CORRUPTED;
      goto end;
    }

    *data = plainContent;
    *dataLen = originalLen;
    stDebug("[checkpoint] decrypted checkpoint for streamId:%" PRIx64 ", encrypted len:%" PRId64
            ", original len:%" PRId64,
            streamId, readLen, originalLen);
  } else {
    *data = encryptedData;
    *dataLen = originalLen;
    encryptedData = NULL;  // Transfer ownership
  }

  if (staged) {
    STREAM_CHECK_CONDITION_GOTO(*dataLen <= sizeof(TSCKSUM), TSDB_CODE_FILE_CORRUPTED);
    TSCKSUM checksum = 0;
    *dataLen -= sizeof(checksum);
    memcpy(&checksum, (const uint8_t*)*data + *dataLen, sizeof(checksum));
    STREAM_CHECK_CONDITION_GOTO(taosCheckChecksum(*data, (uint32_t)*dataLen, checksum), TSDB_CODE_FILE_CORRUPTED);
  }

  if (needsEncryption) {
    STREAM_CHECK_CONDITION_GOTO(!matchesMigrationRecord(streamId, staged, *data, *dataLen), TSDB_CODE_FILE_CORRUPTED);
  }

  stDebug("[checkpoint] read checkpoint file for streamId:%" PRIx64 ", file:%s, content:(%d %" PRIx64") len:%"PRId64, 
    streamId, filepath, *(int32_t*)(POINTER_SHIFT(*data, INT_BYTES)), *(int64_t*)POINTER_SHIFT(*data, 2 * INT_BYTES), *dataLen);

end:
  if (code != TSDB_CODE_SUCCESS) {
    taosMemoryFreeClear(*data);
    *dataLen = 0;
  }
  taosMemoryFree(encryptedData);
  (void)taosCloseFile(&pFile);
  STREAM_PRINT_LOG_END(code, lino);
  return code;
}

int32_t streamReadCheckPoint(int64_t streamId, void** data, int64_t* dataLen) {
  return readCheckpointFile(streamId, false, data, dataLen, NULL);
}

// A delayed peer update cannot overwrite a newer local write or an already promoted handoff.
int32_t streamMergePeerCheckpoint(int64_t streamId, void* data, int32_t size, void** newer, int64_t* newerSize) {
  if (!data || size < 2 * INT_BYTES + LONG_BYTES || (newer == NULL) != (newerSize == NULL))
    return TSDB_CODE_INVALID_MSG;
  if (newer) {
    *newer = NULL;
    *newerSize = 0;
  }
  TdThreadMutex* lock = NULL;
  TAOS_CHECK_RETURN(lockCheckpoint(streamId, &lock));
  void*   local = NULL;
  int64_t localSize = 0;
  int32_t code = streamReadCheckPoint(streamId, &local, &localSize);
  // Startup explicitly requests a peer copy when it cannot read its own checkpoint.
  if (code == TSDB_CODE_FILE_CORRUPTED && !newer) code = TSDB_CODE_SUCCESS;
  if (!code) {
    int32_t incoming = 0;
    memcpy(&incoming, (char*)data + INT_BYTES, sizeof(incoming));
    int32_t localVersion = local ? *(int32_t*)POINTER_SHIFT(local, INT_BYTES) : -1;
    if (incoming > localVersion) {
      code = writeCheckpointFile(streamId, false, data, size);
    } else if (incoming < localVersion && newer) {
      *newer = local;
      *newerSize = localSize;
      local = NULL;
    }
  }
  taosMemoryFree(local);
  (void)taosThreadMutexUnlock(lock);
  return code;
}

typedef struct {
  int32_t        command;
  int64_t        streamId;
  int64_t        operation;
  int32_t        version;
  const uint8_t* checkpoint;
  int64_t        size;
} SReloadCheckpoint;

static bool checkpointHeaderMatches(const void* bytes, int64_t size, int64_t streamId, int32_t version) {
  if (size < 2 * INT_BYTES + LONG_BYTES) return false;
  int32_t frame = 0, encodedVersion = 0;
  int64_t id = 0;
  const uint8_t* data = bytes;
  memcpy(&frame, data, INT_BYTES);
  memcpy(&encodedVersion, data + INT_BYTES, INT_BYTES);
  memcpy(&id, data + 2 * INT_BYTES, LONG_BYTES);
  return frame == size - INT_BYTES && encodedVersion == version && id == streamId;
}

static bool decodeReloadCheckpoint(const void* bytes, int64_t size, SReloadCheckpoint* record) {
  if (!bytes || size < STREAM_RELOAD_CHECKPOINT_HEADER_SIZE) return false;
  const uint8_t* data = bytes;
  int32_t marker = 0;
  memcpy(&marker, data, INT_BYTES);
  memcpy(&record->command, data + INT_BYTES, INT_BYTES);
  memcpy(&record->streamId, data + 2 * INT_BYTES, LONG_BYTES);
  memcpy(&record->operation, data + 2 * INT_BYTES + LONG_BYTES, LONG_BYTES);
  memcpy(&record->version, data + 2 * INT_BYTES + 2 * LONG_BYTES, INT_BYTES);
  if (marker || !record->streamId || !record->operation || record->version <= 0) return false;
  record->checkpoint = data + STREAM_RELOAD_CHECKPOINT_HEADER_SIZE;
  record->size = size - STREAM_RELOAD_CHECKPOINT_HEADER_SIZE;
  if (record->command == STREAM_RELOAD_PROMOTE_CHECKPOINT || record->command == STREAM_RELOAD_CANCEL_CHECKPOINT)
    return record->size == 0;
  return (record->command == STREAM_RELOAD_STAGE_CHECKPOINT || record->command == STREAM_RELOAD_REPAIR_CHECKPOINT) &&
         checkpointHeaderMatches(record->checkpoint, record->size, record->streamId, record->version);
}

// A Trigger is never its own staging target. Its private file can hold the decision to freeze after all peers
// acknowledged the bytes. This frame starts with its positive encoded length; staging envelopes start with zero.
static bool decodeReloadReceipt(const void* bytes, int64_t size, int64_t streamId, SStreamReloadProbe* receipt) {
  int32_t frame = 0;
  if (!bytes || size < sizeof(frame) || size > INT32_MAX) return false;
  memcpy(&frame, bytes, sizeof(frame));
  return frame == size - (int64_t)sizeof(frame) && !tDeserializeStreamReloadProbe(bytes, (int32_t)size, receipt) &&
         (receipt->mode == STREAM_RELOAD_ARM || receipt->mode == STREAM_RELOAD_THAW) &&
         receipt->streamId == streamId && receipt->version > 0 && receipt->operation;
}

// The existing disk prefix contains the original length, not an encryption flag. A block-aligned
// plaintext record and its ciphertext have the same size. Identify the plaintext by its stream frame.
static bool matchesMigrationRecord(int64_t streamId, bool staged, const void* data, int64_t size) {
  if (!data || size < 2 * INT_BYTES + LONG_BYTES) return false;
  if (staged) {
    SReloadCheckpoint record = {0};
    SStreamReloadProbe receipt = {0};
    return (decodeReloadCheckpoint(data, size, &record) && record.size && record.streamId == streamId) ||
           decodeReloadReceipt(data, size, streamId, &receipt);
  }
  int32_t version = *(const int32_t*)POINTER_SHIFT(data, INT_BYTES);
  return version >= 0 && checkpointHeaderMatches(data, size, streamId, version);
}

static int32_t checkActiveCheckpoint(const SReloadCheckpoint* target, bool* installed) {
  void*   local = NULL;
  int64_t size = 0;
  TAOS_CHECK_RETURN(streamReadCheckPoint(target->streamId, &local, &size));
  *installed = false;
  if (!local) return TSDB_CODE_SUCCESS;
  int32_t version = *(int32_t*)POINTER_SHIFT(local, INT_BYTES);
  int32_t code = TSDB_CODE_SUCCESS;
  if (version < 0 || !checkpointHeaderMatches(local, size, target->streamId, version)) {
    code = TSDB_CODE_FILE_CORRUPTED;
  } else if (version > target->version) {
    code = TSDB_CODE_MND_STREAM_NOT_AVAILABLE;
  } else if (version == target->version) {
    *installed = size == target->size && memcmp(local, target->checkpoint, size) == 0;
    if (!*installed) code = TSDB_CODE_MND_STREAM_NOT_AVAILABLE;
  }
  taosMemoryFree(local);
  return code;
}

static int32_t syncReloadCheckpointDirectory(void) {
#ifndef WINDOWS
  char directory[PATH_MAX] = {0};
  TAOS_CHECK_RETURN(getFilePath(directory));
  TdFilePtr file = taosOpenFile(directory, TD_FILE_READ);
  if (!file) return terrno;
  int32_t code = taosFsyncFile(file);
  int32_t closeCode = taosCloseFile(&file);
  return code ? code : closeCode;
#else
  return TSDB_CODE_SUCCESS;
#endif
}

static int32_t writeAndVerifyReloadCheckpoint(int64_t streamId, bool staged, const void* data, int64_t size) {
  if (staged) {
    // Retain the checksum with the token so corruption between STAGE and PROMOTE is detected after a restart.
    if (size > INT32_MAX - (int64_t)sizeof(TSCKSUM)) return TSDB_CODE_OUT_OF_RANGE;
    uint8_t* record = taosMemoryMalloc(size + sizeof(TSCKSUM));
    if (!record) return terrno;
    TSCKSUM checksum = taosCalcChecksum(0, data, (uint32_t)size);
    memcpy(record, data, size);
    memcpy(record + size, &checksum, sizeof(checksum));
    int32_t code = writeCheckpointFile(streamId, true, record, size + sizeof(checksum));
    taosMemoryFree(record);
    if (code) return code;
  } else {
    TAOS_CHECK_RETURN(writeCheckpointFile(streamId, false, data, size));
  }
  void*   saved = NULL;
  int64_t savedSize = 0;
  TAOS_CHECK_RETURN(readCheckpointFile(streamId, staged, &saved, &savedSize, NULL));
  int32_t code = saved && savedSize == size && memcmp(saved, data, size) == 0 ? 0 : TSDB_CODE_FILE_CORRUPTED;
  taosMemoryFree(saved);
  return code;
}

int32_t streamSaveReloadReceipt(const SStreamReloadProbe* probe) {
  int32_t size = tSerializeStreamReloadProbe(NULL, 0, probe);
  if (size <= 0) return size ? size : TSDB_CODE_INVALID_MSG;
  void* data = taosMemoryMalloc(size);
  if (!data) return terrno;
  TdThreadMutex* lock = NULL;
  int32_t code = tSerializeStreamReloadProbe(data, size, probe);
  code = code == size ? lockCheckpoint(probe->streamId, &lock) : TSDB_CODE_INVALID_MSG;
  if (!code) {
    code = writeAndVerifyReloadCheckpoint(probe->streamId, true, data, size);
    if (!code) code = syncReloadCheckpointDirectory();
    (void)taosThreadMutexUnlock(lock);
  }
  taosMemoryFree(data);
  return code;
}

int32_t streamReadReloadReceipt(int64_t streamId, SStreamReloadProbe* receipt) {
  void* data = NULL;
  int64_t size = 0;
  TAOS_CHECK_RETURN(readCheckpointFile(streamId, true, &data, &size, NULL));
  SReloadCheckpoint staged = {0};
  int32_t code = 0;
  if (!data || (decodeReloadCheckpoint(data, size, &staged) && staged.size && staged.streamId == streamId)) {
    code = TSDB_CODE_NOT_FOUND;
  } else if (!decodeReloadReceipt(data, size, streamId, receipt)) {
    code = TSDB_CODE_FILE_CORRUPTED;
  }
  taosMemoryFree(data);
  return code;
}

static int32_t migrateCheckpointFile(int64_t streamId, const char* suffix) {
  TdThreadMutex* lock = NULL;
  TAOS_CHECK_RETURN(lockCheckpoint(streamId, &lock));
  bool    needsEncryption = false;
  void*   data = NULL;
  int64_t size = 0;
  int32_t code = TSDB_CODE_SUCCESS;
  if (strcmp(suffix, "tmp") == 0 || strcmp(suffix, "stage.tmp") == 0) {
    // A crash before rename can leave a plaintext partial file with no durable checkpoint ownership.
    char filepath[PATH_MAX] = {0};
    code = getFileName(filepath, streamId, suffix);
    if (!code && !taosIsDir(filepath)) {
      TdFilePtr file = taosOpenPrivateFile(filepath, TD_FILE_READ);
      if (!file) {
        code = errorIsFileNotExist(terrno) ? TSDB_CODE_SUCCESS : terrno;
      } else {
        code = taosCloseFile(&file);
        if (!code) code = taosRemoveFile(filepath);
      }
    }
  } else {
    bool staged = strcmp(suffix, "stage") == 0;
    code = readCheckpointFile(streamId, staged, &data, &size, &needsEncryption);
    if (!code && needsEncryption) code = writeAndVerifyReloadCheckpoint(streamId, staged, data, size);
  }
  taosMemoryFree(data);
  (void)taosThreadMutexUnlock(lock);
  return code;
}

int32_t streamMigrateCheckpointFiles(void) {
  TAOS_CHECK_RETURN(taosWaitCfgKeyLoaded());
  if (!tsMetaKey[0]) return TSDB_CODE_SUCCESS;
  char directory[PATH_MAX] = {0};
  TAOS_CHECK_RETURN(getFilePath(directory));
  terrno = 0;
  TdDirPtr dir = taosOpenDir(directory);
  if (!dir) {
    int32_t code = terrno ? terrno : TAOS_SYSTEM_ERROR(ERRNO);
    return errorIsFileNotExist(code) ? TSDB_CODE_SUCCESS : code;
  }
  int32_t code = TSDB_CODE_SUCCESS;
  while (!code) {
    terrno = 0;
    TdDirEntryPtr entry = taosReadDir(dir);
    if (!entry) {
      code = terrno;
      break;
    }
    if (taosDirEntryIsDir(entry) || !taosDirEntryIsRegular(entry)) continue;
    const char* name = taosGetDirEntryName(entry);
    char* end = NULL;
    int64_t id = (int64_t)taosStr2UInt64(name, &end, 16);
    if (!end || end == name) continue;
    if (strcmp(end, ".stage") && strcmp(end, ".ck") && strcmp(end, ".stage.tmp") && strcmp(end, ".tmp")) continue;
    // Only canonical writer-generated names qualify. In particular, "01234.tmp" is not "1234.tmp".
    char expected[32] = {0};
    (void)snprintf(expected, sizeof(expected), "%" PRIx64 "%s", (uint64_t)id, end);
    if (strcmp(name, expected)) continue;
    code = migrateCheckpointFile(id, end + 1);
    if (code) stError("failed to migrate checkpoint file:%s since %s", name, tstrerror(code));
  }
  int32_t closeCode = taosCloseDir(&dir);
  if (code || closeCode) return code ? code : closeCode;
  // Persist renames before the caller durably marks the whole node as encrypted.
  return syncReloadCheckpointDirectory();
}

int32_t streamProcessReloadCheckpoint(const void* request, int32_t size) {
  SReloadCheckpoint incoming = {0}, saved = {0};
  if (!decodeReloadCheckpoint(request, size, &incoming)) return TSDB_CODE_INVALID_MSG;
  TdThreadMutex* lock = NULL;
  TAOS_CHECK_RETURN(lockCheckpoint(incoming.streamId, &lock));
  void*   record = NULL;
  int64_t recordSize = 0;
  bool    installed = false;
  bool    repair = incoming.command == STREAM_RELOAD_REPAIR_CHECKPOINT;
  int32_t code = readCheckpointFile(incoming.streamId, true, &record, &recordSize, NULL);
  // Only mnode's post-STOP repair supplies the confirmed bytes again. A live, unreadable active checkpoint
  // still fails checkActiveCheckpoint; a read error other than damaged provisional data must be retried.
  if (repair && code == TSDB_CODE_FILE_CORRUPTED) code = 0;
  if (code) goto end;
  if (record && (!decodeReloadCheckpoint(record, recordSize, &saved) || !saved.size || saved.streamId != incoming.streamId)) {
    SStreamReloadProbe receipt = {0};
    if (decodeReloadReceipt(record, recordSize, incoming.streamId, &receipt)) {
      if (incoming.command == STREAM_RELOAD_CANCEL_CHECKPOINT) goto end;
      if (incoming.version <= receipt.version) {
        code = TSDB_CODE_MND_STREAM_NOT_AVAILABLE;
        goto end;
      }
    } else if (!repair) {
      code = TSDB_CODE_FILE_CORRUPTED;
      goto end;
    }
    taosMemoryFreeClear(record);
  }

  if (incoming.command == STREAM_RELOAD_CANCEL_CHECKPOINT) {
    if (!record) {
      // An earlier unlink may have succeeded before its directory sync failed.
      code = syncReloadCheckpointDirectory();
      if (errorIsFileNotExist(code)) code = 0;
      goto end;
    }
    if (saved.operation != incoming.operation || saved.version != incoming.version) goto end;
    char path[PATH_MAX] = {0};
    code = getFileName(path, incoming.streamId, "stage");
    if (!code) code = taosRemoveFile(path);
  } else if (incoming.command == STREAM_RELOAD_STAGE_CHECKPOINT || repair) {
    code = checkActiveCheckpoint(&incoming, &installed);
    if (code) goto end;
    if (record && incoming.operation == saved.operation) {
      if (saved.version != incoming.version || saved.size != incoming.size ||
          memcmp(incoming.checkpoint, saved.checkpoint, saved.size)) code = TSDB_CODE_MND_STREAM_NOT_AVAILABLE;
    } else if (record && (repair || incoming.version < saved.version)) {
      code = TSDB_CODE_MND_STREAM_NOT_AVAILABLE;
    } else {
      code = writeAndVerifyReloadCheckpoint(incoming.streamId, true, request, size);
    }
  } else if (!record || saved.operation != incoming.operation) {
    code = TSDB_CODE_NOT_FOUND;
  } else if (saved.version != incoming.version) {
    code = TSDB_CODE_MND_STREAM_NOT_AVAILABLE;
  } else {
    code = checkActiveCheckpoint(&saved, &installed);
    if (!code && !installed) code = writeAndVerifyReloadCheckpoint(saved.streamId, false, saved.checkpoint, saved.size);
  }
  // A retry must also flush the rename when a preceding attempt observed a directory sync failure.
  if (!code) code = syncReloadCheckpointDirectory();
end:
  taosMemoryFree(record);
  (void)taosThreadMutexUnlock(lock);
  return code;
}

void streamDeleteCheckPoint(int64_t streamId) {
  taosWLockLatch(streamReloadReceiptLock(streamId));
  if (gStreamMgmt.reloadReceipts && taosHashGet(gStreamMgmt.reloadReceipts, &streamId, sizeof(streamId))) {
    int32_t removeCode = taosHashRemove(gStreamMgmt.reloadReceipts, &streamId, sizeof(streamId));
    if (removeCode)
      stError("failed to remove reload receipt for stream:%" PRIx64 ", code:%s", streamId, tstrerror(removeCode));
  }
  taosWUnLockLatch(streamReloadReceiptLock(streamId));
  TdThreadMutex* lock = NULL;
  int32_t code = lockCheckpoint(streamId, &lock);
  if (code) {
    stError("failed to lock checkpoint for deletion, streamId:%" PRIx64 ", code:%s", streamId, tstrerror(code));
    return;
  }
  const char* suffixes[] = {"ck", "stage", "tmp", "stage.tmp"};
  for (int32_t i = 0; i < tListLen(suffixes); ++i) {
    char filepath[PATH_MAX] = {0};
    code = getFileName(filepath, streamId, suffixes[i]);
    if (!code) code = taosRemoveFile(filepath);
    if (code && !errorIsFileNotExist(code)) {
      stError("failed to remove checkpoint file:%s, streamId:%" PRIx64 ", code:%s", filepath, streamId, tstrerror(code));
    }
  }
  (void)taosThreadMutexUnlock(lock);
}

static int32_t sendSyncMsg(int64_t streamId, int64_t requestId, void* data, int64_t dataLen, SEpSet* epSet) {
  SRpcMsg msg = {.msgType = TDMT_STREAM_SYNC_CHECKPOINT};
  if (requestId != 0) {
    TRACE_SET_ROOTID(&msg.info.traceId, streamId);
    TRACE_SET_MSGID(&msg.info.traceId, requestId);
  }
  msg.contLen = dataLen + sizeof(SMsgHead);
  msg.pCont = rpcMallocCont(msg.contLen);
  if (msg.pCont == NULL) {
    return terrno;
  }
  SMsgHead *pMsgHead = (SMsgHead *)msg.pCont;
  pMsgHead->contLen = htonl(msg.contLen);
  pMsgHead->vgId = htonl(SNODE_HANDLE);
  memcpy((char*)msg.pCont + sizeof(SMsgHead), data, dataLen);
  return tmsgSendReq(epSet, &msg);
}

static int32_t sendDeleteMsg(int64_t streamId, SEpSet* epSet){
  int32_t code = 0;
  SRpcMsg msg = {.msgType = TDMT_STREAM_DELETE_CHECKPOINT};
  msg.contLen = LONG_BYTES + sizeof(SMsgHead);
  msg.pCont = rpcMallocCont(msg.contLen);
  if (msg.pCont == NULL) {
    return terrno;
  }
  msg.info.noResp = 1;
  SMsgHead *pMsgHead = (SMsgHead *)msg.pCont;
  pMsgHead->contLen = htonl(msg.contLen);
  pMsgHead->vgId = htonl(SNODE_HANDLE);
  memcpy((char*)msg.pCont + sizeof(SMsgHead), &streamId, LONG_BYTES);
  return tmsgSendReq(epSet, &msg);
}

bool streamCheckpointPeerUnavailable(int32_t code) {
  return code == TSDB_CODE_RPC_NETWORK_UNAVAIL || code == TSDB_CODE_RPC_BROKEN_LINK ||
         code == TSDB_CODE_RPC_NETWORK_ERROR || code == TSDB_CODE_RPC_TIMEOUT ||
         code == TSDB_CODE_RPC_SOMENODE_NOT_CONNECTED || code == TSDB_CODE_RPC_SOMENODE_BROKEN_LINK ||
         code == TSDB_CODE_APP_IS_STARTING || code == TSDB_CODE_APP_IS_STOPPING ||
         code == TSDB_CODE_SNODE_NOT_FOUND || code == TSDB_CODE_SNODE_NOT_DEPLOYED ||
         code == TSDB_CODE_SNODE_NO_AVAILABLE_NODE;
}

int32_t streamApplyCheckpointSyncResponse(int64_t streamId, int64_t requestId, int32_t result, void* data, int32_t len) {
  SStreamTriggerTask* pTriggerTask = NULL;
  void* taskAddr = NULL;
  int32_t code = streamAcquireTriggerTask(streamId, (SStreamTask**)&pTriggerTask, &taskAddr);
  bool reloadCheckpoint = pTriggerTask != NULL && pTriggerTask->reloadCheckpointVersion > 0;
  if (requestId != 0 || reloadCheckpoint) {
    // Only the current startup exchange may replace the local checkpoint.
    if (requestId == 0 || pTriggerTask == NULL ||
        atomic_val_compare_exchange_64(&pTriggerTask->checkpointSyncRequestId, requestId, 0) != requestId) {
      stDebug("[checkpoint] ignore stale startup response, streamId:%" PRIx64 ", requestId:%" PRId64,
              streamId, requestId);
      streamReleaseTask(taskAddr);
      return TSDB_CODE_SUCCESS;
    }
    if (streamCheckpointPeerUnavailable(result)) {
      // Resume from the local checkpoint when sync cannot reach the checkpoint leader.
      result = TSDB_CODE_SUCCESS;
    }
  }
  if (result == TSDB_CODE_SUCCESS && data != NULL) result = streamMergePeerCheckpoint(streamId, data, len, NULL, NULL);
  if (code == 0) {
    if (result == TSDB_CODE_SUCCESS) {
      // A late success must not clear a terminal corruption error during startup.
      (void)atomic_val_compare_exchange_8(&pTriggerTask->checkpointSyncState, STREAM_CHECKPOINT_SYNC_PENDING,
                                          STREAM_CHECKPOINT_SYNC_READY);
      (void)atomic_val_compare_exchange_8(&pTriggerTask->checkpointSyncState, STREAM_CHECKPOINT_SYNC_RETRY,
                                          STREAM_CHECKPOINT_SYNC_READY);
    } else {
      int8_t state =
          result == TSDB_CODE_FILE_CORRUPTED ? STREAM_CHECKPOINT_SYNC_CORRUPTED : STREAM_CHECKPOINT_SYNC_RETRY;
      (void)atomic_val_compare_exchange_8(&pTriggerTask->checkpointSyncState, STREAM_CHECKPOINT_SYNC_PENDING, state);
    }
    stDebug("[checkpoint] startup response applied, streamId:%" PRIx64 ", requestId:%" PRId64
            ", code:%d, state:%d, reload:%d",
            streamId, requestId, result, atomic_load_8(&pTriggerTask->checkpointSyncState), reloadCheckpoint);
    streamReleaseTask(taskAddr);
  }
  return result != TSDB_CODE_SUCCESS ? result : code;
}

static int32_t syncWriteCheckpoint(int64_t streamId, SEpSet* epSet, void* data, int64_t dataLen, int64_t requestId) {
  int32_t code = 0;
  int32_t lino = 0;

  if (data == NULL) {
    int32_t ret = streamReadCheckPoint(streamId, &data, &dataLen);
    if (ret != TSDB_CODE_SUCCESS || errorIsFileNotExist(terrno)) {
      dataLen = 2 * INT_BYTES + LONG_BYTES;
      taosMemoryFreeClear(data);
      data = taosMemoryCalloc(1, 2 * INT_BYTES + LONG_BYTES);
      STREAM_CHECK_NULL_GOTO(data, terrno);
      *(int32_t*)(POINTER_SHIFT(data, INT_BYTES)) = -1;
      *(int64_t*)(POINTER_SHIFT(data, 2 * INT_BYTES)) = streamId;
    }
  }
  STREAM_CHECK_RET_GOTO(sendSyncMsg(streamId, requestId, data, dataLen, epSet));
  stDebug("[checkpoint] sync checkpoint for streamId:%" PRIx64 ", dataLen:%" PRId64, streamId, dataLen);
end:
  if (code) {
    stsWarn("[checkpoint] %s failed at line %d, error:%s", __FUNCTION__, lino, tstrerror(code));
  }
  taosMemoryFreeClear(data);
  STREAM_PRINT_LOG_END(code, lino);
  return code;
}

int32_t streamSyncWriteCheckpoint(int64_t streamId, SEpSet* epSet, void* data, int64_t dataLen) {
  return syncWriteCheckpoint(streamId, epSet, data, dataLen, 0);
}

int32_t streamSyncStartupCheckpoint(SStreamTriggerTask* task, SEpSet* epSet) {
  if (epSet == NULL) {
    atomic_store_8(&task->checkpointSyncState, STREAM_CHECKPOINT_SYNC_READY);
    return TSDB_CODE_SUCCESS;
  }
  int64_t requestId = tGenIdPI64();
  atomic_store_64(&task->checkpointSyncRequestId, requestId);
  int32_t code = syncWriteCheckpoint(task->task.streamId, epSet, NULL, 0, requestId);
  if (code != TSDB_CODE_SUCCESS) {
    // A response callback may already have consumed this request and advanced the state.
    bool responsePending =
        atomic_val_compare_exchange_64(&task->checkpointSyncRequestId, requestId, 0) == requestId;
    if (!responsePending) return TSDB_CODE_SUCCESS;
    if (!streamCheckpointPeerUnavailable(code)) return code;
    atomic_store_8(&task->checkpointSyncState, STREAM_CHECKPOINT_SYNC_READY);
    stDebug("[checkpoint] startup sync failed, streamId:%" PRIx64 ", requestId:%" PRId64
            ", code:%d, state:%d, reload:%d",
            task->task.streamId, requestId, code, atomic_load_8(&task->checkpointSyncState),
            task->reloadCheckpointVersion > 0);
  }
  return TSDB_CODE_SUCCESS;
}

int32_t streamSyncDeleteCheckpoint(int64_t streamId, SEpSet* epSet) {
  int32_t code = 0;
  int32_t lino = 0;

  STREAM_CHECK_RET_GOTO(sendDeleteMsg(streamId, epSet));
  stDebug("[checkpoint] delete checkpoint for streamId:%" PRIx64, streamId);
end:
  STREAM_PRINT_LOG_END(code, lino);
  return code;
}

int32_t streamSyncAllCheckpoints(SEpSet* epSet) {
  int32_t code = 0;
  int32_t lino = 0;
  TdDirPtr pDir = NULL;
  
  char snodePath[PATH_MAX] = {0};
  STREAM_CHECK_RET_GOTO(getFilePath(snodePath));
  pDir = taosOpenDir(snodePath);
  STREAM_CHECK_NULL_GOTO(pDir, 0);

  TdDirEntryPtr de = NULL;
  while ((de = taosReadDir(pDir)) != NULL) {
    if (taosDirEntryIsDir(de)) {
      continue;
    }

    char* name = taosGetDirEntryName(de);
    char* end = NULL;
    int64_t streamId = (int64_t)taosStr2UInt64(name, &end, 16);
    if (end == name || !end || strcmp(end, ".ck") != 0) continue;
    code = streamSyncWriteCheckpoint(streamId, epSet, NULL, 0);
    if (code != TSDB_CODE_SUCCESS) {
      stError("failed to sync checkpoint for streamId:%" PRIx64 ", code:%d", streamId, code);
      continue;
    }
  }

  STREAM_CHECK_RET_GOTO(taosCloseDir(&pDir));
  stDebug("[checkpoint] sync all checkpoints to snodes successfully");
end:
  STREAM_PRINT_LOG_END(code, lino);
  return code;
}

void streamDeleteAllCheckpoints(void) {
  char snodePath[PATH_MAX] = {0};
  if (getFilePath(snodePath) != TSDB_CODE_SUCCESS) {
    stError("failed to get snode checkpoint path");
    return;
  }
  
  taosRemoveDir(snodePath);
}
