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
#include "tencrypt.h"
#include "crypt.h"
#include "os.h"
#include "tdef.h"
#include "tglobal.h"
#include "tmsg.h"
#include "tsha.h"

/**
 * Process-wide lock for config file writes. Serializes taosWriteCfgFile() with the
 * read-modify-write in taosEncryptSingleCfgFile(), so that the key-sync thread cannot
 * overwrite a concurrent update (e.g. mnode.json "encrypted" flag) with stale content.
 */
static TdThreadMutex sCfgWriteLock;
static TdThreadOnce  sCfgWriteOnce = PTHREAD_ONCE_INIT;
static void          taosCfgWriteLockInit(void) { (void)taosThreadMutexInit(&sCfgWriteLock, NULL); }

/**
 * Build a per-call temporary file path next to the target file.
 *
 * Two threads may write the same config file (and different files in the same
 * directory) at the same time while the mnode is being created or switched.
 * A fixed "<filepath>.tmp" makes those writers share one temporary file, so
 * one writer's rename() or failure cleanup can remove the temporary file the
 * other writer is about to rename, which surfaces as a spurious ENOENT on
 * mnode.json. Include the process id and a monotonically increasing sequence
 * number so every write owns a distinct temporary file.
 *
 * @param buf Output buffer for the temporary path
 * @param bufLen Size of buf
 * @param filepath Target file path
 * @return 0 on success, TSDB_CODE_OUT_OF_BUFFER if the path does not fit
 */
static int32_t taosBuildCfgTempPath(char *buf, int32_t bufLen, const char *filepath) {
  static int32_t sTempSeq = 0;
  int32_t        seq = atomic_add_fetch_32(&sTempSeq, 1);
  int32_t        n = snprintf(buf, bufLen, "%s.tmp.%d.%d", filepath, taosGetPId(), seq);
  if (n < 0 || n >= bufLen) {
    // Leave buf empty so callers never remove a truncated or unrelated path.
    if (bufLen > 0) {
      buf[0] = '\0';
    }
    return TSDB_CODE_OUT_OF_BUFFER;
  }
  return 0;
}

/**
 * Write file with encryption header using atomic file replacement.
 *
 * This function writes data to a file with an encryption header at the beginning.
 * The encryption header contains:
 * - Magic number "tdEncrypt" for quick identification
 * - Algorithm identifier (e.g., SM4 = 1)
 * - File format version
 * - Length of encrypted data
 *
 * Atomic file replacement strategy:
 * 1. Write to a per-call temporary file: filepath.tmp.<pid>.<seq>
 * 2. Sync temporary file to disk
 * 3. Atomically rename temporary file to target filepath
 * 4. Remove old file if rename succeeds
 *
 * This ensures the operation is atomic - no partial writes or corrupted files
 * even if the process is interrupted.
 *
 * @param filepath Target file path
 * @param algorithm Encryption algorithm identifier
 * @param data Data buffer to write (can be NULL for empty file with header only)
 * @param dataLen Length of data to write (0 for empty file)
 * @return 0 on success, error code on failure
 */
int32_t taosWriteEncryptFileHeader(const char *filepath, int32_t algorithm, const void *data, int32_t dataLen) {
  int32_t   code = 0;
  int32_t   lino = 0;
  TdFilePtr pFile = NULL;
  char      tempFile[PATH_MAX + 64] = {0};

  if (filepath == NULL) {
    code = TSDB_CODE_INVALID_PARA;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  // Validate algorithm
  if (algorithm < 0) {
    code = TSDB_CODE_INVALID_PARA;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  // Validate data parameters
  if (dataLen > 0 && data == NULL) {
    code = TSDB_CODE_INVALID_PARA;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  // Prepare encryption header (plaintext)
  STdEncryptFileHeader header;
  memset(&header, 0, sizeof(STdEncryptFileHeader));
  tstrncpy(header.magic, TD_ENCRYPT_FILE_MAGIC, TD_ENCRYPT_MAGIC_LEN);
  header.algorithm = algorithm;
  header.version = TD_ENCRYPT_FILE_VERSION;
  header.dataLen = dataLen;

  // Create temporary file for atomic write
  code = taosBuildCfgTempPath(tempFile, sizeof(tempFile), filepath);
  TSDB_CHECK_CODE(code, lino, _exit);

  // Open temp file
  pFile = taosOpenFile(tempFile, TD_FILE_CREATE | TD_FILE_WRITE | TD_FILE_TRUNC);
  if (pFile == NULL) {
    code = terrno;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  // Write header (plaintext)
  int64_t written = taosWriteFile(pFile, &header, sizeof(STdEncryptFileHeader));
  if (written != sizeof(STdEncryptFileHeader)) {
    code = (terrno != 0) ? terrno : TSDB_CODE_FILE_CORRUPTED;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  // Write data if present
  if (dataLen > 0 && data != NULL) {
    written = taosWriteFile(pFile, data, dataLen);
    if (written != dataLen) {
      code = (terrno != 0) ? terrno : TSDB_CODE_FILE_CORRUPTED;
      TSDB_CHECK_CODE(code, lino, _exit);
    }
  }

  // Sync to disk
  code = taosFsyncFile(pFile);
  TSDB_CHECK_CODE(code, lino, _exit);

  // Close temp file
  (void)taosCloseFile(&pFile);

  // Atomic replacement - rename temp file to target
  code = taosRenameFile(tempFile, filepath);
  TSDB_CHECK_CODE(code, lino, _exit);

_exit:
  if (pFile != NULL) {
    (void)taosCloseFile(&pFile);
  }
  if (code != 0) {
    if (tempFile[0] != '\0') {
      (void)taosRemoveFile(tempFile);
    }
    uError("%s failed at %s:%d since %s, file:%s", __func__, __FILE__, lino, tstrerror(code), filepath);
    terrno = code;
  }
  return code;
}

/**
 * Read encryption header from file.
 *
 * Reads and validates the encryption header from the beginning of a file.
 * Checks:
 * - Magic number matches "tdEncrypt"
 * - Version is supported
 *
 * @param filepath File path to read
 * @param header Output parameter for header data
 * @return 0 on success, error code on failure
 */
int32_t taosReadEncryptFileHeader(const char *filepath, STdEncryptFileHeader *header) {
  int32_t   code = 0;
  int32_t   lino = 0;
  TdFilePtr pFile = NULL;

  if (filepath == NULL || header == NULL) {
    code = TSDB_CODE_INVALID_PARA;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  // Open file for reading
  pFile = taosOpenFile(filepath, TD_FILE_READ);
  if (pFile == NULL) {
    code = terrno;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  // Read header
  int64_t nread = taosReadFile(pFile, header, sizeof(STdEncryptFileHeader));
  if (nread != sizeof(STdEncryptFileHeader)) {
    code = TSDB_CODE_FILE_CORRUPTED;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  // Verify magic number
  if (strncmp(header->magic, TD_ENCRYPT_FILE_MAGIC, strlen(TD_ENCRYPT_FILE_MAGIC)) != 0) {
    code = TSDB_CODE_FILE_CORRUPTED;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  // Verify version (currently only version 1 is supported)
  if (header->version != TD_ENCRYPT_FILE_VERSION) {
    code = TSDB_CODE_FILE_CORRUPTED;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

_exit:
  if (pFile != NULL) {
    (void)taosCloseFile(&pFile);
  }
  if (code != 0) {
    uDebug("%s failed at %s:%d since %s, file:%s", __func__, __FILE__, lino, tstrerror(code), filepath);
    terrno = code;
  }
  return code;
}

/**
 * Check if file has encryption header.
 *
 * Quickly checks if a file begins with the encryption magic number.
 * This is faster than reading the full header when you only need to
 * know if the file is encrypted.
 *
 * @param filepath File path to check
 * @param algorithm Output parameter for algorithm (can be NULL)
 * @return true if file is encrypted, false otherwise
 */
bool taosIsEncryptedFile(const char *filepath, int32_t *algorithm) {
  int32_t lino = 0;
  
  if (filepath == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    uError("%s failed at %s:%d since %s, file:%s", __func__, __FILE__, lino, tstrerror(terrno), "NULL");
    return false;
  }

  // Check if file exists
  if (!taosCheckExistFile(filepath)) {
    return false;
  }

  // Read header
  STdEncryptFileHeader header;
  int32_t              code = taosReadEncryptFileHeader(filepath, &header);

  if (code != 0) {
    return false;
  }

  // Return algorithm if requested
  if (algorithm != NULL) {
    *algorithm = header.algorithm;
  }

  return true;
}

/**
 * Write configuration file with encryption support using atomic file replacement.
 *
 * This function writes a configuration file with optional encryption based on tsCfgKey.
 * If tsCfgKey is enabled (not empty), it encrypts the data using SM4 CBC algorithm
 * and writes it with an encryption header. Otherwise, it writes the file normally.
 *
 * Atomic file replacement strategy (same for both encrypted and plain files):
 * 1. Write to a per-call temporary file: filepath.tmp.<pid>.<seq>
 * 2. Sync temporary file to disk
 * 3. Atomically rename temporary file to target filepath
 * 4. Remove old file if rename succeeds
 *
 * The temporary file name is unique per call because the same config file can
 * be rewritten concurrently (e.g. mnode.json while a mnode is created or the
 * mnode role is switched). A shared temporary name lets one writer's cleanup
 * delete the file another writer is about to rename.
 *
 * @param filepath Target file path
 * @param data Data buffer to write
 * @param dataLen Length of data to write
 * @return 0 on success, error code on failure
 */
static int32_t taosWriteCfgFileImpl(const char *filepath, const void *data, int32_t dataLen) {
  int32_t   code = 0;
  int32_t   lino = 0;
  TdFilePtr pFile = NULL;
  // Only set when this call created its own temporary file (plaintext path).
  // The encrypted path delegates the whole write to taosWriteEncryptFileHeader,
  // which creates and cleans up its own temporary file; removing a path here
  // could delete a different writer's in-flight temporary file.
  char      tempFile[PATH_MAX + 64] = {0};
  char     *plainBuf = NULL;
  char     *encryptedBuf = NULL;

  if (filepath == NULL || data == NULL || dataLen <= 0) {
    code = TSDB_CODE_INVALID_PARA;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  // Check if CFG_KEY encryption is enabled
  if (tsCfgKey[0] == '\0') {
    // No encryption, write file normally with atomic operation
    code = taosBuildCfgTempPath(tempFile, sizeof(tempFile), filepath);
    TSDB_CHECK_CODE(code, lino, _exit);

    pFile = taosOpenFile(tempFile, TD_FILE_CREATE | TD_FILE_WRITE | TD_FILE_TRUNC);
    if (pFile == NULL) {
      code = terrno;
      TSDB_CHECK_CODE(code, lino, _exit);
    }

    if (taosWriteFile(pFile, data, dataLen) != dataLen) {
      code = (terrno != 0) ? terrno : TSDB_CODE_FILE_CORRUPTED;
      TSDB_CHECK_CODE(code, lino, _exit);
    }

    code = taosFsyncFile(pFile);
    TSDB_CHECK_CODE(code, lino, _exit);

    (void)taosCloseFile(&pFile);
    pFile = NULL;

    // Atomic replacement - rename temp file to target
    code = taosRenameFile(tempFile, filepath);
    TSDB_CHECK_CODE(code, lino, _exit);

    return 0;
  }

  // Encryption enabled - encrypt data first
  int32_t cryptedDataLen = ENCRYPTED_LEN(dataLen);

  // Allocate buffer for padding
  plainBuf = taosMemoryMalloc(cryptedDataLen);
  if (plainBuf == NULL) {
    code = TSDB_CODE_OUT_OF_MEMORY;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  // Copy data and zero padding
  (void)memset(plainBuf, 0, cryptedDataLen);
  (void)memcpy(plainBuf, data, dataLen);

  // Allocate buffer for encrypted data
  encryptedBuf = taosMemoryMalloc(cryptedDataLen);
  if (encryptedBuf == NULL) {
    code = TSDB_CODE_OUT_OF_MEMORY;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  // Setup encryption options (similar to walWrite.c)
  SCryptOpts opts = {0};
  opts.len = cryptedDataLen;
  opts.source = plainBuf;
  opts.result = encryptedBuf;
  opts.unitLen = 16;
  opts.pOsslAlgrName = TSDB_ENCRYPT_ALGO_SM4_STR;
  tstrncpy((char *)opts.key, tsCfgKey, ENCRYPT_KEY_LEN + 1);

  // Encrypt the data
  int32_t count = Builtin_CBC_Encrypt(&opts);
  if (count != opts.len) {
    code = TSDB_CODE_FAILED;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  // Write encrypted file with header (uses atomic operation internally)
  code = taosWriteEncryptFileHeader(filepath, TSDB_ENCRYPT_ALGO_SM4, encryptedBuf, cryptedDataLen);
  TSDB_CHECK_CODE(code, lino, _exit);

_exit:
  if (pFile != NULL) {
    (void)taosCloseFile(&pFile);
  }
  if (plainBuf != NULL) {
    taosMemoryFree(plainBuf);
  }
  if (encryptedBuf != NULL) {
    taosMemoryFree(encryptedBuf);
  }
  if (code != 0) {
    if (tempFile[0] != '\0') {
      (void)taosRemoveFile(tempFile);
    }
    uError("%s failed at %s:%d since %s, file:%s", __func__, __FILE__, lino, tstrerror(code), filepath);
    terrno = code;
  }
  return code;
}

/**
 * Read configuration file with automatic decryption support.
 *
 * This function reads a configuration file and automatically handles decryption if needed.
 * It checks if the file has an encryption header:
 * - If encrypted: reads header, reads encrypted data, decrypts using tsCfgKey
 * - If not encrypted: reads file content directly
 *
 * The caller is responsible for freeing the returned buffer.
 *
 * @param filepath File path to read
 * @param data Output parameter for data buffer (caller must free)
 * @param dataLen Output parameter for data length (actual plaintext length)
 * @return 0 on success, error code on failure
 */
int32_t taosReadCfgFile(const char *filepath, char **data, int32_t *dataLen) {
  int32_t              code = 0;
  int32_t              lino = 0;
  TdFilePtr            pFile = NULL;
  char                *fileContent = NULL;
  char                *plainContent = NULL;
  STdEncryptFileHeader header;

  if (taosWaitCfgKeyLoaded() != 0) {
    code = terrno;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  if (filepath == NULL || data == NULL || dataLen == NULL) {
    code = TSDB_CODE_INVALID_PARA;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  *data = NULL;
  *dataLen = 0;
  // Check if file is encrypted
  bool isEncrypted = taosIsEncryptedFile(filepath, NULL);

  // Open file for reading
  pFile = taosOpenFile(filepath, TD_FILE_READ);
  if (pFile == NULL) {
    code = terrno;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  // Get file size
  int64_t fileSize = 0;
  code = taosFStatFile(pFile, &fileSize, NULL);
  TSDB_CHECK_CODE(code, lino, _exit);

  if (fileSize <= 0) {
    code = TSDB_CODE_FILE_CORRUPTED;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  if (isEncrypted) {
    // File is encrypted - read header first
    int64_t nread = taosReadFile(pFile, &header, sizeof(STdEncryptFileHeader));
    if (nread != sizeof(STdEncryptFileHeader)) {
      code = (terrno != 0) ? terrno : TSDB_CODE_FILE_CORRUPTED;
      TSDB_CHECK_CODE(code, lino, _exit);
    }

    // Verify magic number
    if (strncmp(header.magic, TD_ENCRYPT_FILE_MAGIC, strlen(TD_ENCRYPT_FILE_MAGIC)) != 0) {
      code = TSDB_CODE_FILE_CORRUPTED;
      TSDB_CHECK_CODE(code, lino, _exit);
    }

    // Read encrypted data
    int32_t encryptedDataLen = header.dataLen;
    if (encryptedDataLen <= 0 || encryptedDataLen > fileSize) {
      code = TSDB_CODE_FILE_CORRUPTED;
      TSDB_CHECK_CODE(code, lino, _exit);
    }

    fileContent = taosMemoryMalloc(encryptedDataLen);
    if (fileContent == NULL) {
      code = TSDB_CODE_OUT_OF_MEMORY;
      TSDB_CHECK_CODE(code, lino, _exit);
    }

    nread = taosReadFile(pFile, fileContent, encryptedDataLen);
    if (nread != encryptedDataLen) {
      code = (terrno != 0) ? terrno : TSDB_CODE_FILE_CORRUPTED;
      TSDB_CHECK_CODE(code, lino, _exit);
    }

    (void)taosCloseFile(&pFile);
    pFile = NULL;

    // Check if CFG_KEY is available
    if (tsCfgKey[0] == '\0') {
      code = TSDB_CODE_FAILED;
      TSDB_CHECK_CODE(code, lino, _exit);
    }

    // Decrypt data (reference: sdbFile.c decrypt implementation)
    // Allocate buffer for plaintext (same size as encrypted data + 1 for null terminator)
    plainContent = taosMemoryMalloc(encryptedDataLen + 1);
    if (plainContent == NULL) {
      code = TSDB_CODE_OUT_OF_MEMORY;
      TSDB_CHECK_CODE(code, lino, _exit);
    }

    // Setup decryption options
    SCryptOpts opts = {0};
    opts.len = encryptedDataLen;
    opts.source = fileContent;
    opts.result = plainContent;
    opts.unitLen = 16;
    tstrncpy(opts.key, tsCfgKey, ENCRYPT_KEY_LEN + 1);

    // Decrypt the data
    int32_t count = Builtin_CBC_Decrypt(&opts);
    if (count != encryptedDataLen) {
      code = TSDB_CODE_FAILED;
      TSDB_CHECK_CODE(code, lino, _exit);
    }

    taosMemoryFree(fileContent);
    fileContent = NULL;

    // Add null terminator for JSON parser (cJSON_Parse requires null-terminated string)
    plainContent[encryptedDataLen] = '\0';

    // Return decrypted data
    *data = plainContent;
    *dataLen = encryptedDataLen;
    plainContent = NULL;  // Transfer ownership to caller

  } else {
    // File is not encrypted - read directly
    fileContent = taosMemoryMalloc(fileSize + 1);
    if (fileContent == NULL) {
      code = TSDB_CODE_OUT_OF_MEMORY;
      TSDB_CHECK_CODE(code, lino, _exit);
    }

    int64_t nread = taosReadFile(pFile, fileContent, fileSize);
    if (nread != fileSize) {
      code = (terrno != 0) ? terrno : TSDB_CODE_FILE_CORRUPTED;
      TSDB_CHECK_CODE(code, lino, _exit);
    }

    (void)taosCloseFile(&pFile);
    pFile = NULL;

    fileContent[fileSize] = '\0';

    // Return file content
    *data = fileContent;
    *dataLen = fileSize;
    fileContent = NULL;  // Transfer ownership to caller
  }

_exit:
  if (pFile != NULL) {
    (void)taosCloseFile(&pFile);
  }
  if (fileContent != NULL) {
    taosMemoryFree(fileContent);
  }
  if (plainContent != NULL) {
    taosMemoryFree(plainContent);
  }
  if (code != 0) {
    uError("%s failed at %s:%d since %s, file:%s", __func__, __FILE__, lino, tstrerror(code), filepath);
    terrno = code;
  }
  return code;
}

/**
 * Wrapper that serializes all config file writes in this process.
 */
int32_t taosWriteCfgFile(const char *filepath, const void *data, int32_t dataLen) {
  (void)taosThreadOnce(&sCfgWriteOnce, taosCfgWriteLockInit);
  (void)taosThreadMutexLock(&sCfgWriteLock);
  int32_t code = taosWriteCfgFileImpl(filepath, data, dataLen);
  (void)taosThreadMutexUnlock(&sCfgWriteLock);
  return code;
}

/**
 * Encrypt a single configuration file if it's not already encrypted.
 *
 * This function checks if a file exists and is not encrypted, then encrypts it in place.
 * The operation is atomic - uses temporary file and rename.
 *
 * @param filepath File path to encrypt
 * @return 0 on success or file already encrypted, error code on failure
 */
static int32_t taosEncryptSingleCfgFile(const char *filepath) {
  int32_t   code = 0;
  int32_t   lino = 0;
  TdFilePtr pFile = NULL;
  char     *plainData = NULL;
  bool      locked = false;

  if (filepath == NULL) {
    code = TSDB_CODE_INVALID_PARA;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  // Hold the write lock across read + check + write so concurrent writers are never lost.
  (void)taosThreadOnce(&sCfgWriteOnce, taosCfgWriteLockInit);
  (void)taosThreadMutexLock(&sCfgWriteLock);
  locked = true;

  // Check if file exists
  if (!taosCheckExistFile(filepath)) {
    code = 0;
    goto _exit;
  }

  // Re-check under lock: a concurrent writer may already have written it encrypted
  if (taosIsEncryptedFile(filepath, NULL)) {
    code = 0;
    goto _exit;
  }

  // Read plaintext file
  pFile = taosOpenFile(filepath, TD_FILE_READ);
  if (pFile == NULL) {
    code = terrno;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  int64_t fileSize = 0;
  code = taosFStatFile(pFile, &fileSize, NULL);
  TSDB_CHECK_CODE(code, lino, _exit);

  if (fileSize <= 0) {
    (void)taosCloseFile(&pFile);
    pFile = NULL;
    // Empty file, just skip it
    code = 0;
    goto _exit;
  }

  plainData = taosMemoryMalloc(fileSize);
  if (plainData == NULL) {
    code = TSDB_CODE_OUT_OF_MEMORY;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  int64_t nread = taosReadFile(pFile, plainData, fileSize);
  if (nread != fileSize) {
    code = (terrno != 0) ? terrno : TSDB_CODE_FILE_CORRUPTED;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  (void)taosCloseFile(&pFile);
  pFile = NULL;

  // Encrypt the file using taosWriteCfgFile (which handles encryption and atomic write)
  code = taosWriteCfgFileImpl(filepath, plainData, fileSize);
  TSDB_CHECK_CODE(code, lino, _exit);

_exit:
  if (locked) {
    (void)taosThreadMutexUnlock(&sCfgWriteLock);
  }
  if (pFile != NULL) {
    (void)taosCloseFile(&pFile);
  }
  if (plainData != NULL) {
    taosMemoryFree(plainData);
  }
  if (code != 0) {
    uError("%s failed at %s:%d since %s, file:%s", __func__, __FILE__, lino, tstrerror(code), filepath);
  }
  return code;
}

/**
 * Encrypt existing configuration files that are not yet encrypted.
 *
 * This function scans common configuration file locations and encrypts any
 * plaintext files it finds. It's called after encryption keys are loaded
 * to ensure all sensitive config files are encrypted.
 *
 * Files checked:
 * - dnode: dnode.info, dnode.json
 * - mnode: mnode.json, raft_config.json, raft_store.json
 * - vnode: vnodes.json, vnode.json (all vnodes), raft_config.json, raft_store.json, current.json
 * - snode: snode.json
 *
 * @param dataDir Data directory path (tsDataDir)
 * @return 0 on success, error code on failure (first error encountered)
 */
int32_t taosEncryptExistingCfgFiles(const char *dataDir) {
  int32_t code = 0;
  int32_t lino = 0;
  char    filepath[PATH_MAX];

  if (dataDir == NULL) {
    code = TSDB_CODE_INVALID_PARA;
    TSDB_CHECK_CODE(code, lino, _exit);
  }

  // Check if encryption is enabled
  if (tsCfgKey[0] == '\0') {
    // Encryption not enabled, nothing to do
    return 0;
  }

  // 1. Encrypt dnode config files
  // dnode.info
  // snprintf(filepath, sizeof(filepath), "%s%sdnode%sdnode.info", dataDir, TD_DIRSEP, TD_DIRSEP);
  // if (taosCheckExistFile(filepath) && !taosIsEncryptedFile(filepath, NULL)) {
  //   code = taosEncryptSingleCfgFile(filepath);
  //   TSDB_CHECK_CODE(code, lino, _exit);
  //   uInfo("successfully encrypted file %s", filepath);
  // }

  // dnode.json
  snprintf(filepath, sizeof(filepath), "%s%sdnode%sdnode.json", dataDir, TD_DIRSEP, TD_DIRSEP);
  if (taosCheckExistFile(filepath) && !taosIsEncryptedFile(filepath, NULL)) {
    code = taosEncryptSingleCfgFile(filepath);
    TSDB_CHECK_CODE(code, lino, _exit);
    uInfo("successfully encrypted file %s", filepath);
  }

  // 2. Encrypt mnode config files
  snprintf(filepath, sizeof(filepath), "%s%smnode%smnode.json", dataDir, TD_DIRSEP, TD_DIRSEP);
  if (taosCheckExistFile(filepath) && !taosIsEncryptedFile(filepath, NULL)) {
    code = taosEncryptSingleCfgFile(filepath);
    TSDB_CHECK_CODE(code, lino, _exit);
    uInfo("successfully encrypted file %s", filepath);
  }

  snprintf(filepath, sizeof(filepath), "%s%smnode%ssync%sraft_config.json", dataDir, TD_DIRSEP, TD_DIRSEP, TD_DIRSEP);
  if (taosCheckExistFile(filepath) && !taosIsEncryptedFile(filepath, NULL)) {
    code = taosEncryptSingleCfgFile(filepath);
    TSDB_CHECK_CODE(code, lino, _exit);
    uInfo("successfully encrypted file %s", filepath);
  }

  snprintf(filepath, sizeof(filepath), "%s%smnode%ssync%sraft_store.json", dataDir, TD_DIRSEP, TD_DIRSEP, TD_DIRSEP);
  if (taosCheckExistFile(filepath) && !taosIsEncryptedFile(filepath, NULL)) {
    code = taosEncryptSingleCfgFile(filepath);
    TSDB_CHECK_CODE(code, lino, _exit);
    uInfo("successfully encrypted file %s", filepath);
  }

  // 3. Encrypt snode config files
  snprintf(filepath, sizeof(filepath), "%s%ssnode%ssnode.json", dataDir, TD_DIRSEP, TD_DIRSEP);
  if (taosCheckExistFile(filepath) && !taosIsEncryptedFile(filepath, NULL)) {
    code = taosEncryptSingleCfgFile(filepath);
    TSDB_CHECK_CODE(code, lino, _exit);
    uInfo("successfully encrypted file %s", filepath);
  }

  // 4. Encrypt vnode config files
  // vnodes.json
  snprintf(filepath, sizeof(filepath), "%s%svnode%svnodes.json", dataDir, TD_DIRSEP, TD_DIRSEP);
  if (taosCheckExistFile(filepath) && !taosIsEncryptedFile(filepath, NULL)) {
    code = taosEncryptSingleCfgFile(filepath);
    TSDB_CHECK_CODE(code, lino, _exit);
    uInfo("successfully encrypted file %s", filepath);
  }

  // Note: Individual vnode directories (vnode1, vnode2, etc.) are not traversed here
  // because they would require scanning the vnode directory structure.
  // These files will be encrypted on next write by taosWriteCfgFile.

  uInfo("finished encrypting existing config files");

_exit:
  if (code != 0) {
    uError("%s failed at %s:%d since %s, dataDir:%s", __func__, __FILE__, lino, tstrerror(code), dataDir);
  }
  return code;
}

/**
 * Wait for CFG encryption key to be loaded with timeout.
 *
 * This function polls the encryption key status at regular intervals (100ms).
 * It returns immediately if the key is already loaded, otherwise it waits
 * until either the key is loaded or the timeout expires.
 *
 * Timeout is controlled by TD_ENCRYPT_KEY_WAIT_TIMEOUT_MS macro.
 *
 * @return 0 if key loaded successfully, TSDB_CODE_TIMEOUT_ERROR if timeout occurs
 */
int32_t taosWaitCfgKeyLoaded(void) {
#if defined(TD_ENTERPRISE) || defined(TD_ASTRA_TODO)
  int32_t code = 0;
  int32_t lino = 0;

  if (tsSkipKeyCheckMode) {
    uDebug("skip encryption key verification in some special check mode");
    return 0;
  }

  int32_t encryptKeysLoaded = atomic_load_32(&tsEncryptKeysStatus);
  if (encryptKeysLoaded == TSDB_ENCRYPT_KEY_STAT_LOADED || encryptKeysLoaded == TSDB_ENCRYPT_KEY_STAT_NOT_EXIST ||
      encryptKeysLoaded == TSDB_ENCRYPT_KEY_STAT_DISABLED) {
    uDebug("CFG encryption key loaded successfully");
    return 0;
  }
  uDebug("CFG encryption key not loaded, waiting for %d ms", TD_ENCRYPT_KEY_WAIT_TIMEOUT_MS);

  const int32_t checkIntervalMs = 100;  // Check every 100ms
  int32_t       elapsedMs = 0;

  while (elapsedMs < TD_ENCRYPT_KEY_WAIT_TIMEOUT_MS) {
    // Check if CFG key is loaded
    encryptKeysLoaded = atomic_load_32(&tsEncryptKeysStatus);
    if (encryptKeysLoaded == TSDB_ENCRYPT_KEY_STAT_LOADED || encryptKeysLoaded == TSDB_ENCRYPT_KEY_STAT_NOT_EXIST ||
        encryptKeysLoaded == TSDB_ENCRYPT_KEY_STAT_DISABLED) {
      uDebug("CFG encryption key loaded successfully after %d ms", elapsedMs);
      return 0;
    }

    // Sleep for check interval
    taosMsleep(checkIntervalMs);
    elapsedMs += checkIntervalMs;
  }

  // Timeout occurred
  code = TSDB_CODE_TIMEOUT_ERROR;
  lino = __LINE__;
  uError("%s failed at %s:%d since %s, waited %d ms", __func__, __FILE__, lino, tstrerror(code), elapsedMs);
  terrno = code;
  return code;
#else
  uDebug("skip encryption key verification in non-enterprise mode");
  return 0;
#endif
}

// ---------------------------------------------------------------------------
// taosk cluster key fingerprint / confirmed marker / backup helpers
// ---------------------------------------------------------------------------
#define TD_KEY_CONFIRMED_FILE "keysync.confirmed"

static void taosShaPutI32(sha256_ctx *ctx, int32_t v) {
  uint8_t b[4] = {(uint8_t)(v & 0xFF), (uint8_t)((v >> 8) & 0xFF), (uint8_t)((v >> 16) & 0xFF),
                  (uint8_t)((v >> 24) & 0xFF)};  // fixed byte order, safe across architectures
  sha256_update(ctx, b, 4);
}

static void taosShaPutKey(sha256_ctx *ctx, const char *key) {
  int32_t len = (int32_t)strlen(key);
  taosShaPutI32(ctx, len);
  sha256_update(ctx, (const uint8_t *)key, len);
}

// out must hold KEY_FINGERPRINT_HEX_LEN + 1 bytes
void taosCalcKeyFingerprintEx(const char *svrKey, const char *dbKey, const char *cfgKey, const char *metaKey,
                            const char *dataKey, int32_t algorithm, int32_t keyVersion, char *out) {
  sha256_ctx ctx;
  uint8_t    digest[SHA256_DIGEST_SIZE] = {0};
  sha256_init(&ctx);
  taosShaPutI32(&ctx, algorithm);
  taosShaPutI32(&ctx, keyVersion);
  taosShaPutKey(&ctx, svrKey);
  taosShaPutKey(&ctx, dbKey);
  taosShaPutKey(&ctx, cfgKey);
  taosShaPutKey(&ctx, metaKey);
  taosShaPutKey(&ctx, dataKey);
  sha256_final(&ctx, digest);
  for (int32_t i = 0; i < SHA256_DIGEST_SIZE; ++i) {
    snprintf(out + i * 2, 3, "%02x", digest[i]);
  }
  out[KEY_FINGERPRINT_HEX_LEN] = '\0';
}

// Fingerprint of the keys currently held in the global variables.
void taosCalcKeyFingerprint(char *out) {
  taosCalcKeyFingerprintEx(tsSvrKey, tsDbKey, tsCfgKey, tsMetaKey, tsDataKey, tsEncryptAlgorithmType,
                         tsEncryptKeyVersion, out);
}

static int32_t taosKeyConfirmedPath(char *path, int32_t len) {
  int32_t n = snprintf(path, len, "%s%sdnode%sconfig%s%s", tsDataDir, TD_DIRSEP, TD_DIRSEP, TD_DIRSEP,
                       TD_KEY_CONFIRMED_FILE);
  return (n <= 0 || n >= len) ? TSDB_CODE_OUT_OF_BUFFER : 0;
}

// Returns 0 and fills fp (KEY_FINGERPRINT_HEX_LEN + 1 bytes) when a valid marker exists.
int32_t taosReadKeyConfirmed(char *fp) {
  char    path[PATH_MAX] = {0};
  char    buf[KEY_FINGERPRINT_HEX_LEN + 64] = {0};
  int32_t code = taosKeyConfirmedPath(path, sizeof(path));
  if (code != 0) return code;

  TdFilePtr pFile = taosOpenFile(path, TD_FILE_READ);
  if (pFile == NULL) return TSDB_CODE_NOT_FOUND;
  int64_t n = taosReadFile(pFile, buf, sizeof(buf) - 1);
  (void)taosCloseFile(&pFile);
  if (n < KEY_FINGERPRINT_HEX_LEN) return TSDB_CODE_INVALID_DATA_FMT;
  for (int32_t i = 0; i < KEY_FINGERPRINT_HEX_LEN; ++i) {
    if (!isxdigit((unsigned char)buf[i])) return TSDB_CODE_INVALID_DATA_FMT;
  }
  memcpy(fp, buf, KEY_FINGERPRINT_HEX_LEN);
  fp[KEY_FINGERPRINT_HEX_LEN] = '\0';
  return 0;
}

// Atomically write the confirmed marker (temp file + rename), mode 0600.
int32_t taosWriteKeyConfirmed(const char *fp) {
  char    path[PATH_MAX] = {0};
  char    tmp[PATH_MAX + 8] = {0};
  char    buf[KEY_FINGERPRINT_HEX_LEN + 40] = {0};
  int32_t code = taosKeyConfirmedPath(path, sizeof(path));
  if (code != 0) return code;
  snprintf(tmp, sizeof(tmp), "%s.tmp", path);

  int32_t len = snprintf(buf, sizeof(buf), "%s %" PRId64 "\n", fp, taosGetTimestampMs());
  TdFilePtr pFile = taosOpenFile(tmp, TD_FILE_WRITE | TD_FILE_CREATE | TD_FILE_TRUNC);
  if (pFile == NULL) return terrno;
#ifndef WINDOWS
  (void)taosFchmodFile(pFile, 0600);
#endif
  if (taosWriteFile(pFile, buf, len) != len) {
    code = terrno ? terrno : TSDB_CODE_FAILED;
  } else if (taosFsyncFile(pFile) != 0) {
    code = terrno ? terrno : TSDB_CODE_FAILED;
  }
  (void)taosCloseFile(&pFile);
  if (code == 0) code = taosRenameFile(tmp, path);
  if (code != 0) (void)taosRemoveFile(tmp);
  return code;
}

static int taosKeyCmpStr(const void *a, const void *b) { return strcmp(*(const char **)a, *(const char **)b); }

// Back up master.bin / derived.bin as <name>.bak.<yyyyMMddHHmmss>, keep at most tsKeySyncBackupKeep sets.
int32_t taosBackupKeyFiles() {
  char dir[PATH_MAX] = {0};
  snprintf(dir, sizeof(dir), "%s%sdnode%sconfig", tsDataDir, TD_DIRSEP, TD_DIRSEP);

  char       stamp[32] = {0};
  time_t     now = 0;
  (void)taosTime(&now);
  struct tm  tmBuf;
  struct tm *ptm = taosLocalTime(&now, &tmBuf, NULL, 0, NULL);
  if (ptm == NULL || taosStrfTime(stamp, sizeof(stamp), "%Y%m%d%H%M%S", ptm) == 0) {
    tstrncpy(stamp, "unknown", sizeof(stamp));
  }

  static const char *names[] = {"master.bin", "derived.bin"};
  for (int32_t i = 0; i < 2; ++i) {
    char src[PATH_MAX] = {0};
    char dst[PATH_MAX + 40] = {0};
    snprintf(src, sizeof(src), "%s%s%s", dir, TD_DIRSEP, names[i]);
    if (!taosCheckExistFile(src)) continue;  // nothing to back up
    snprintf(dst, sizeof(dst), "%s.bak.%s", src, stamp);
    if (taosCopyFile(src, dst) < 0) {
      uError("failed to back up %s to %s since %s", src, dst, tstrerror(terrno));
      return TSDB_CODE_DNODE_KEY_BACKUP_FAILED;
    }
#ifndef WINDOWS
    TdFilePtr pFile = taosOpenFile(dst, TD_FILE_READ | TD_FILE_WRITE);
    if (pFile != NULL) {
#ifndef WINDOWS
      (void)taosFchmodFile(pFile, 0600);
#endif
      (void)taosCloseFile(&pFile);
    }
#endif
    uInfo("encryption key file backed up to %s", dst);
  }

  // prune old backups: names sort chronologically thanks to the fixed-width timestamp
  for (int32_t i = 0; i < 2; ++i) {
    char prefix[64] = {0};
    snprintf(prefix, sizeof(prefix), "%s.bak.", names[i]);
    int32_t  prefixLen = (int32_t)strlen(prefix);
    int32_t  cap = 0, cnt = 0;
    char   **list = NULL;
    TdDirPtr pDir = taosOpenDir(dir);
    if (pDir == NULL) continue;
    TdDirEntryPtr pEntry = NULL;
    while ((pEntry = taosReadDir(pDir)) != NULL) {
      char *name = taosGetDirEntryName(pEntry);
      if (name == NULL || strncmp(name, prefix, prefixLen) != 0) continue;
      if (cnt == cap) {
        int32_t newCap = cap ? cap * 2 : 16;
        char  **tmp = taosMemoryRealloc(list, sizeof(char *) * newCap);
        if (tmp == NULL) break;
        list = tmp;
        cap = newCap;
      }
      list[cnt] = taosStrdup(name);
      if (list[cnt] != NULL) cnt++;
    }
    (void)taosCloseDir(&pDir);
    if (list != NULL) {
      taosSort(list, cnt, sizeof(char *), taosKeyCmpStr);
      for (int32_t k = 0; k < cnt; ++k) {
        if (cnt - k > tsKeySyncBackupKeep) {
          char old[PATH_MAX + 300] = {0};
          snprintf(old, sizeof(old), "%s%s%s", dir, TD_DIRSEP, list[k]);
          (void)taosRemoveFile(old);
        }
        taosMemoryFree(list[k]);
      }
      taosMemoryFree(list);
    }
  }
  return 0;
}

// Make sure the confirmed marker matches the keys currently held in memory.
int32_t taosEnsureKeyConfirmed(void) {
  char cur[KEY_FINGERPRINT_HEX_LEN + 1] = {0};
  char fp[KEY_FINGERPRINT_HEX_LEN + 1] = {0};
  taosCalcKeyFingerprint(fp);
  if (taosReadKeyConfirmed(cur) == 0 && strcmp(cur, fp) == 0) return 0;
  return taosWriteKeyConfirmed(fp);
}

// Build the answer to a key sync request from the keys held by this node. Shared by the mnode handler
// (legacy dnodes) and the dnode handler used by the startup sync.
// Only a node that holds a confirmed marker matching its current keys may act as key source; being the
// mnode leader is irrelevant. Returns TSDB_CODE_DNODE_KEY_NOT_CONFIRMED otherwise.
int32_t taosBuildKeySyncRsp(const SKeySyncReq *req, SKeySyncRsp *rsp) {
  if (atomic_load_32(&tsEncryptKeysStatus) != TSDB_ENCRYPT_KEY_STAT_LOADED) {
    // no keys to hand out; never push empty keys to a requester
    rsp->encryptionKeyStatus = TSDB_ENCRYPT_KEY_STAT_DISABLED;
    rsp->keyVersion = 0;
    rsp->needUpdate = 0;
    return 0;
  }
  rsp->encryptionKeyStatus = TSDB_ENCRYPT_KEY_STAT_LOADED;

  char confirmedFp[KEY_FINGERPRINT_HEX_LEN + 1] = {0};
  taosCalcKeyFingerprint(rsp->fingerprint);
  if (taosReadKeyConfirmed(confirmedFp) != 0 || strcmp(confirmedFp, rsp->fingerprint) != 0) {
    return TSDB_CODE_DNODE_KEY_NOT_CONFIRMED;
  }
  rsp->confirmed = 1;
  rsp->keyVersion = tsEncryptKeyVersion;

  bool needUpdate = false;
  if (req->fingerprint[0] != '\0') {
    needUpdate = strcmp(req->fingerprint, rsp->fingerprint) != 0;  // keyVersion is informational only
  } else {
    needUpdate = req->keyVersion != tsEncryptKeyVersion;  // legacy dnode without fingerprint
  }
  rsp->needUpdate = needUpdate ? 1 : 0;
  if (needUpdate) {
    tstrncpy(rsp->svrKey, tsSvrKey, sizeof(rsp->svrKey));
    tstrncpy(rsp->dbKey, tsDbKey, sizeof(rsp->dbKey));
    tstrncpy(rsp->cfgKey, tsCfgKey, sizeof(rsp->cfgKey));
    tstrncpy(rsp->metaKey, tsMetaKey, sizeof(rsp->metaKey));
    tstrncpy(rsp->dataKey, tsDataKey, sizeof(rsp->dataKey));
    rsp->algorithm = tsEncryptAlgorithmType;
    rsp->cfgAlgorithm = tsCfgAlgorithm;
    rsp->metaAlgorithm = tsMetaAlgorithm;
    rsp->createTime = tsEncryptKeyCreateTime;
    rsp->svrKeyUpdateTime = tsSvrKeyUpdateTime;
    rsp->dbKeyUpdateTime = tsDbKeyUpdateTime;
  }
  return 0;
}
