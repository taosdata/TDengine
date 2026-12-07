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
#include "dmUtil.h"
#include "tchecksum.h"
#include "tencrypt.h"
#include "tgrant.h"
#include "tjson.h"
#include "tglobal.h"

#if defined(TD_ENTERPRISE) && defined(TD_HAS_TAOSK)
#include "taoskInt.h"
#endif

#define MAXLEN               1024
#define DM_KEY_INDICATOR     "this indicator!"
#define DM_ENCRYPT_CODE_FILE "encryptCode.cfg"
#define DM_CHECK_CODE_FILE   "checkCode.bin"

static int32_t dmDecodeFile(SJson *pJson, bool *deployed, bool *encrypted) {
  int32_t code = 0;
  int32_t value = 0;

  tjsonGetInt32ValueFromDouble(pJson, "deployed", value, code);
  if (code < 0) return code;
  *deployed = (value != 0);

  // Read encrypted flag (optional, defaults to false for backward compatibility)
  if (encrypted != NULL) {
    int32_t encryptedValue = 0;
    tjsonGetInt32ValueFromDouble(pJson, "encrypted", encryptedValue, code);
    *encrypted = (encryptedValue != 0);
    // Reset code to 0 for backward compatibility if encrypted field not found
    code = 0;
  }

  return code;
}

int32_t dmReadFile(const char *path, const char *name, bool *pDeployed) {
  int32_t   code = -1;
  char     *content = NULL;
  int32_t   contentLen = 0;
  SJson    *pJson = NULL;
  char      file[PATH_MAX] = {0};
  int32_t   nBytes = snprintf(file, sizeof(file), "%s%s%s.json", path, TD_DIRSEP, name);
  if (nBytes <= 0 || nBytes >= PATH_MAX) {
    code = TSDB_CODE_OUT_OF_BUFFER;
    goto _OVER;
  }

  if (taosStatFile(file, NULL, NULL, NULL) < 0) {
    dInfo("file:%s does not exist", file);
    code = 0;
    goto _OVER;
  }

  // Use taosReadCfgFile for automatic decryption support (returns null-terminated string)
  code = taosReadCfgFile(file, &content, &contentLen);
  if (code != 0) {
    dError("failed to read file:%s since %s", file, tstrerror(code));
    goto _OVER;
  }

  pJson = tjsonParse(content);
  if (pJson == NULL) {
    code = TSDB_CODE_INVALID_JSON_FORMAT;
    goto _OVER;
  }

  if (dmDecodeFile(pJson, pDeployed, NULL) < 0) {
    code = TSDB_CODE_INVALID_JSON_FORMAT;
    goto _OVER;
  }

  code = 0;
  dInfo("successfully read mnode file %s", file);

_OVER:
  if (content != NULL) taosMemoryFree(content);
  if (pJson != NULL) cJSON_Delete(pJson);

  if (code != 0) {
    dError("failed to read dnode file:%s since %s", file, tstrerror(code));
  }
  return code;
}

int32_t dmReadFileJsonWithEncrypted(const char *path, const char *name, SJson **ppJson, bool *deployed,
                                    bool *encrypted) {
  int32_t   code = -1;
  char     *content = NULL;
  int32_t   contentLen = 0;
  char      file[PATH_MAX] = {0};
  int32_t   nBytes = snprintf(file, sizeof(file), "%s%s%s.json", path, TD_DIRSEP, name);
  if (nBytes <= 0 || nBytes >= PATH_MAX) {
    code = TSDB_CODE_OUT_OF_BUFFER;
    goto _OVER;
  }

  if (taosStatFile(file, NULL, NULL, NULL) < 0) {
    dInfo("file:%s does not exist", file);
    code = 0;
    goto _OVER;
  }

  // Use taosReadCfgFile for automatic decryption support (returns null-terminated string)
  code = taosReadCfgFile(file, &content, &contentLen);
  if (code != 0) {
    dError("failed to read file:%s since %s", file, tstrerror(code));
    goto _OVER;
  }

  *ppJson = tjsonParse(content);
  if (*ppJson == NULL) {
    code = TSDB_CODE_INVALID_JSON_FORMAT;
    goto _OVER;
  }

  if (dmDecodeFile(*ppJson, deployed, encrypted) < 0) {
    code = TSDB_CODE_INVALID_JSON_FORMAT;
    goto _OVER;
  }

  code = 0;
  dInfo("succeed to read file:%s, deployed:%d, encrypted:%d", file, *deployed, encrypted ? *encrypted : 0);

_OVER:
  if (content != NULL) taosMemoryFree(content);

  if (code != 0) {
    if (*ppJson != NULL) cJSON_Delete(*ppJson);
    dError("failed to read dnode file:%s since %s", file, tstrerror(code));
  }
  return code;
}

int32_t dmReadFileJson(const char *path, const char *name, SJson **ppJson, bool *deployed) {
  bool encrypted = false;
  return dmReadFileJsonWithEncrypted(path, name, ppJson, deployed, &encrypted);
}

static int32_t dmEncodeFile(SJson *pJson, bool deployed, bool encrypted) {
  if (tjsonAddDoubleToObject(pJson, "deployed", deployed) < 0) return TSDB_CODE_INVALID_JSON_FORMAT;
  if (tjsonAddDoubleToObject(pJson, "encrypted", encrypted ? 1 : 0) < 0) return TSDB_CODE_INVALID_JSON_FORMAT;
  return 0;
}

int32_t dmWriteFileWithEncrypted(const char *path, const char *name, bool deployed, bool encrypted) {
  int32_t   code = -1;
  char     *buffer = NULL;
  SJson    *pJson = NULL;
  char      realfile[PATH_MAX] = {0};

  int32_t nBytes = snprintf(realfile, sizeof(realfile), "%s%s%s.json", path, TD_DIRSEP, name);
  if (nBytes <= 0 || nBytes >= PATH_MAX) {
    code = TSDB_CODE_OUT_OF_BUFFER;
    goto _OVER;
  }

  pJson = tjsonCreateObject();
  if (pJson == NULL) {
    code = terrno;
    goto _OVER;
  }

  if ((code = dmEncodeFile(pJson, deployed, encrypted)) != 0) goto _OVER;

  buffer = tjsonToString(pJson);
  if (buffer == NULL) {
    code = TSDB_CODE_INVALID_JSON_FORMAT;
    goto _OVER;
  }

  int32_t len = strlen(buffer);
  
  // Use encrypted write if tsCfgKey is enabled
  code = taosWriteCfgFile(realfile, buffer, len);
  if (code != 0) {
    goto _OVER;
  }

  dInfo("succeed to write file:%s, deployed:%d, encrypted:%d", realfile, deployed, encrypted);

_OVER:

  if (pJson != NULL) tjsonDelete(pJson);
  if (buffer != NULL) taosMemoryFree(buffer);

  if (code != 0) {
    dError("failed to write file:%s since %s, deployed:%d, encrypted:%d", realfile, tstrerror(code), deployed,
           encrypted);
  }
  return code;
}

int32_t dmWriteFile(const char *path, const char *name, bool deployed) {
  return dmWriteFileWithEncrypted(path, name, deployed, false);
}

int32_t dmWriteFileJson(const char *path, const char *name, SJson *pJson) {
  int32_t   code = -1;
  char     *buffer = NULL;
  char      realfile[PATH_MAX] = {0};

  int32_t nBytes = snprintf(realfile, sizeof(realfile), "%s%s%s.json", path, TD_DIRSEP, name);
  if (nBytes <= 0 || nBytes >= PATH_MAX) {
    code = TSDB_CODE_OUT_OF_BUFFER;
    goto _OVER;
  }

  buffer = tjsonToString(pJson);
  if (buffer == NULL) {
    code = TSDB_CODE_INVALID_JSON_FORMAT;
    goto _OVER;
  }

  int32_t len = strlen(buffer);
  
  // Use encrypted write if tsCfgKey is enabled
  code = taosWriteCfgFile(realfile, buffer, len);
  if (code != 0) {
    goto _OVER;
  }

  dInfo("succeed to write file:%s", realfile);

_OVER:

  if (pJson != NULL) tjsonDelete(pJson);
  if (buffer != NULL) taosMemoryFree(buffer);

  if (code != 0) {
    dError("failed to write file:%s since %s", realfile, tstrerror(code));
  }
  return code;
}


int32_t dmCheckRunning(const char *dataDir, TdFilePtr *pFile) {
  int32_t code = 0;
  char    filepath[PATH_MAX] = {0};
  snprintf(filepath, sizeof(filepath), "%s%s.running", dataDir, TD_DIRSEP);

  *pFile = taosOpenFile(filepath, TD_FILE_CREATE | TD_FILE_WRITE | TD_FILE_TRUNC | TD_FILE_CLOEXEC);
  if (*pFile == NULL) {
    code = terrno;
    dError("failed to open file:%s since %s", filepath, tstrerror(code));
    return code;
  }

  int32_t retryTimes = 0;
  int32_t ret = 0;
  do {
    ret = taosLockFile(*pFile);
    if (ret == 0) break;

    code = terrno;
    taosMsleep(1000);
    retryTimes++;
    dError("failed to lock file:%s since %s, retryTimes:%d", filepath, tstrerror(code), retryTimes);
  } while (retryTimes < 12);

  if (ret < 0) {
    code = TAOS_SYSTEM_ERROR(ERRNO);
    (void)taosCloseFile(pFile);
    *pFile = NULL;
    return code;
  }

  dDebug("lock file:%s to prevent repeated starts", filepath);
  return code;
}

extern int32_t generateEncryptCode(const char *key, const char *machineId, char **encryptCode);

static int32_t dmWriteCheckCodeFile(char *file, char *realfile, char *key, bool toLogFile) {
  TdFilePtr pFile = NULL;
  char     *result = NULL;
  int32_t   code = -1;

  int32_t len = ENCRYPTED_LEN(sizeof(DM_KEY_INDICATOR));
  result = taosMemoryMalloc(len);
  if (result == NULL) {
    return terrno;
  }

  SCryptOpts opts = {0};
  tstrncpy(opts.key, key, ENCRYPT_KEY_LEN + 1);
  opts.len = len;
  opts.source = DM_KEY_INDICATOR;
  opts.result = result;
  opts.unitLen = 16;
  if (Builtin_CBC_Encrypt(&opts) <= 0) {
    code = terrno;
    encryptError("failed to encrypt checkCode, since %s", tstrerror(code));
    goto _OVER;
  }

  pFile = taosOpenFile(file, TD_FILE_CREATE | TD_FILE_WRITE | TD_FILE_TRUNC | TD_FILE_WRITE_THROUGH);
  if (pFile == NULL) {
    code = terrno;
    goto _OVER;
  }

  if (taosWriteFile(pFile, opts.result, len) <= 0) {
    code = terrno;
    goto _OVER;
  }

  if (taosFsyncFile(pFile) < 0) {
    code = TAOS_SYSTEM_ERROR(ERRNO);
    goto _OVER;
  }

  if (taosCloseFile(&pFile) != 0) {
    code = TAOS_SYSTEM_ERROR(ERRNO);
    goto _OVER;
  }

  TAOS_CHECK_GOTO(taosRenameFile(file, realfile), NULL, _OVER);

  encryptDebug("succeed to write checkCode file:%s", realfile);

  code = 0;
_OVER:
  if (pFile != NULL) taosCloseFile(&pFile);
  if (result != NULL) taosMemoryFree(result);

  return code;
}

static int32_t dmWriteEncryptCodeFile(char *file, char *realfile, char *encryptCode, bool toLogFile) {
  TdFilePtr pFile = NULL;
  int32_t   code = -1;

  pFile = taosOpenFile(file, TD_FILE_CREATE | TD_FILE_WRITE | TD_FILE_TRUNC | TD_FILE_WRITE_THROUGH);
  if (pFile == NULL) {
    code = terrno;
    goto _OVER;
  }

  int32_t len = strlen(encryptCode);
  if (taosWriteFile(pFile, encryptCode, len) <= 0) {
    code = terrno;
    goto _OVER;
  }
  if (taosFsyncFile(pFile) < 0) {
    code = terrno;
    goto _OVER;
  }

  if (taosCloseFile(&pFile) != 0) {
    code = TAOS_SYSTEM_ERROR(ERRNO);
    goto _OVER;
  }

  TAOS_CHECK_GOTO(taosRenameFile(file, realfile), NULL, _OVER);

  encryptDebug("succeed to write encryptCode file:%s", realfile);

  code = 0;
_OVER:
  if (pFile != NULL) taosCloseFile(&pFile);

  return code;
}

static int32_t dmCompareEncryptKey(char *file, char *key, bool toLogFile) {
  char     *content = NULL;
  int64_t   size = 0;
  TdFilePtr pFile = NULL;
  char     *result = NULL;
  int32_t   code = -1;

  pFile = taosOpenFile(file, TD_FILE_READ);
  if (pFile == NULL) {
    code = terrno;
    encryptError("failed to open dnode file:%s since %s", file, tstrerror(code));
    goto _OVER;
  }

  code = taosFStatFile(pFile, &size, NULL);
  if (code != 0) {
    encryptError("failed to fstat dnode file:%s since %s", file, tstrerror(code));
    goto _OVER;
  }

  content = taosMemoryMalloc(size);
  if (content == NULL) {
    code = terrno;
    goto _OVER;
  }

  if (taosReadFile(pFile, content, size) != size) {
    code = terrno;
    encryptError("failed to read dnode file:%s since %s", file, tstrerror(code));
    goto _OVER;
  }

  encryptDebug("succeed to read checkCode file:%s", file);

  int len = ENCRYPTED_LEN(size);
  result = taosMemoryMalloc(len);
  if (result == NULL) {
    code = terrno;
    encryptError("failed to alloc memory file:%s since %s", file, tstrerror(code));
    goto _OVER;
  }

  SCryptOpts opts = {0};
  tstrncpy(opts.key, key, ENCRYPT_KEY_LEN + 1);
  opts.len = len;
  opts.source = content;
  opts.result = result;
  opts.unitLen = 16;
  if (Builtin_CBC_Decrypt(&opts) <= 0) {
    code = terrno;
    encryptError("failed to decrypt checkCode since %s", tstrerror(code));
    goto _OVER;
  }

  if (strcmp(opts.result, DM_KEY_INDICATOR) != 0) {
    code = TSDB_CODE_DNODE_ENCRYPTKEY_CHANGED;
    encryptError("failed to compare decrypted result");
    goto _OVER;
  }

  encryptDebug("succeed to compare checkCode file:%s", file);
  code = 0;
_OVER:
  if (result != NULL) taosMemoryFree(result);
  if (content != NULL) taosMemoryFree(content);
  if (pFile != NULL) taosCloseFile(&pFile);

  return code;
}

int32_t dmUpdateEncryptKey(char *key, bool toLogFile) {
#if defined(TD_ENTERPRISE) || defined(TD_ASTRA_TODO)
  int32_t code = -1;
  int32_t lino = 0;
  char   *machineId = NULL;
  char   *encryptCode = NULL;

  char folder[PATH_MAX] = {0};

  char encryptFile[PATH_MAX] = {0};
  char realEncryptFile[PATH_MAX] = {0};

  char checkFile[PATH_MAX] = {0};
  char realCheckFile[PATH_MAX] = {0};

  int32_t nBytes = snprintf(folder, sizeof(folder), "%s%sdnode", tsDataDir, TD_DIRSEP);
  if (nBytes <= 0 || nBytes >= PATH_MAX) {
    return TSDB_CODE_OUT_OF_BUFFER;
  }

  nBytes = snprintf(encryptFile, sizeof(realEncryptFile), "%s%s%s.bak", folder, TD_DIRSEP, DM_ENCRYPT_CODE_FILE);
  if (nBytes <= 0 || nBytes >= PATH_MAX) {
    return TSDB_CODE_OUT_OF_BUFFER;
  }

  nBytes = snprintf(realEncryptFile, sizeof(realEncryptFile), "%s%s%s", folder, TD_DIRSEP, DM_ENCRYPT_CODE_FILE);
  if (nBytes <= 0 || nBytes >= PATH_MAX) {
    return TSDB_CODE_OUT_OF_BUFFER;
  }

  nBytes = snprintf(checkFile, sizeof(checkFile), "%s%s%s.bak", folder, TD_DIRSEP, DM_CHECK_CODE_FILE);
  if (nBytes <= 0 || nBytes >= PATH_MAX) {
    return TSDB_CODE_OUT_OF_BUFFER;
  }

  snprintf(realCheckFile, sizeof(realCheckFile), "%s%s%s", folder, TD_DIRSEP, DM_CHECK_CODE_FILE);
  if (nBytes <= 0 || nBytes >= PATH_MAX) {
    return TSDB_CODE_OUT_OF_BUFFER;
  }

  if (taosMkDir(folder) != 0) {
    code = terrno;
    encryptError("failed to create dir:%s since %s", folder, tstrerror(code));
    goto _OVER;
  }

  if (taosCheckExistFile(realCheckFile)) {
    if ((code = dmCompareEncryptKey(realCheckFile, key, toLogFile)) != 0) {
      goto _OVER;
    }
  }

  TAOS_CHECK_GOTO(tGetMachineId(&machineId), &lino, _OVER);

  TAOS_CHECK_GOTO(generateEncryptCode(key, machineId, &encryptCode), &lino, _OVER);

  if ((code = dmWriteEncryptCodeFile(encryptFile, realEncryptFile, encryptCode, toLogFile)) != 0) {
    goto _OVER;
  }

  if ((code = dmWriteCheckCodeFile(checkFile, realCheckFile, key, toLogFile)) != 0) {
    goto _OVER;
  }

  encryptInfo("Succeed to update encrypt key\n");

  code = 0;
_OVER:
  taosMemoryFree(encryptCode);
  taosMemoryFree(machineId);
  if (code != 0) {
    encryptError("failed to update encrypt key at line %d since %s", lino, tstrerror(code));
  }
  TAOS_RETURN(code);
#else
  return 0;
#endif
}

extern int32_t checkAndGetCryptKey(const char *encryptCode, const char *machineId, char **key);

extern int32_t dmGetEncryptKeyFromTaosk();

extern int32_t taoskLoadEncryptKeys(const char *masterKeyFile, const char *derivedKeyFile, char *svrKey, char *dbKey,
                                    char *cfgKey, char *metaKey, char *dataKey, int32_t *algorithm, int32_t *cfgAlgorithm,
                                    int32_t *metaAlgorithm, int32_t *fileVersion, int32_t *keyVersion, int64_t *createTime,
                                    int64_t *svrKeyUpdateTime, int64_t *dbKeyUpdateTime);

static int32_t dmReadEncryptCodeFile(char *file, char **output) {
  TdFilePtr pFile = NULL;
  int32_t   code = -1;
  char     *content = NULL;

  pFile = taosOpenFile(file, TD_FILE_READ);
  if (pFile == NULL) {
    code = terrno;
    dError("failed to open dnode file:%s since %s", file, tstrerror(code));
    goto _OVER;
  }

  int64_t size = 0;
  code = taosFStatFile(pFile, &size, NULL);
  if (code != 0) {
    dError("failed to fstat dnode file:%s since %s", file, tstrerror(code));
    goto _OVER;
  }

  content = taosMemoryMalloc(size + 1);
  if (content == NULL) {
    code = terrno;
    goto _OVER;
  }

  if (taosReadFile(pFile, content, size) != size) {
    code = terrno;
    dError("failed to read dnode file:%s since %s", file, tstrerror(code));
    goto _OVER;
  }

  content[size] = '\0';

  *output = content;
  content = NULL;

  dInfo("succeed to read encryptCode file:%s", file);
  code = 0;
_OVER:
  if (pFile != NULL) taosCloseFile(&pFile);
  taosMemoryFree(content);

  return code;
}

int32_t dmGetEncryptKeyFromTaosk() {
#if (defined(TD_ENTERPRISE) && defined(TD_HAS_TAOSK)) || defined(TD_ASTRA_TODO)
  char keyFileDir[PATH_MAX] = {0};
  char masterKeyFile[PATH_MAX] = {0};
  char derivedKeyFile[PATH_MAX] = {0};

  // Build path to key file directory: tsDataDir/dnode/config/
  int32_t nBytes = snprintf(keyFileDir, sizeof(keyFileDir), "%s%sdnode%sconfig", tsDataDir, TD_DIRSEP, TD_DIRSEP);
  if (nBytes <= 0 || nBytes >= sizeof(keyFileDir)) {
    return TSDB_CODE_OUT_OF_BUFFER;
  }

  // Build path to master.bin
  nBytes = snprintf(masterKeyFile, sizeof(masterKeyFile), "%s%smaster.bin", keyFileDir, TD_DIRSEP);
  if (nBytes <= 0 || nBytes >= sizeof(masterKeyFile)) {
    return TSDB_CODE_OUT_OF_BUFFER;
  }

  // Build path to derived.bin
  nBytes = snprintf(derivedKeyFile, sizeof(derivedKeyFile), "%s%sderived.bin", keyFileDir, TD_DIRSEP);
  if (nBytes <= 0 || nBytes >= sizeof(derivedKeyFile)) {
    return TSDB_CODE_OUT_OF_BUFFER;
  }

  // Check if master.bin exists
  if (!taosCheckExistFile(masterKeyFile)) {
    dInfo("loading encryption keys, taosk master key file not found: %s, encryption not configured", masterKeyFile);
    return TSDB_CODE_DNODE_INVALID_ENCRYPT_CONFIG;
  }

  dInfo("loading encryption keys from taosk split files: %s, %s", masterKeyFile, derivedKeyFile);

  // Prepare variables for decrypted keys
  int32_t algorithm = 0;
  int32_t fileVersion = 0;
  int32_t keyVersion = 0;
  int64_t createTime = 0;
  int64_t svrKeyUpdateTime = 0;
  int64_t dbKeyUpdateTime = 0;
  int32_t cfgAlgorithm = 0;
  int32_t metaAlgorithm = 0;

  // Call enterprise function to decrypt and load multi-layer keys from split files
  int32_t code = taoskLoadEncryptKeys(masterKeyFile, derivedKeyFile,
                                      tsSvrKey,           // output: SVR_KEY (server master key)
                                      tsDbKey,            // output: DB_KEY (database master key)
                                      tsCfgKey,           // output: CFG_KEY (config encryption key)
                                      tsMetaKey,          // output: META_KEY (metadata encryption key)
                                      tsDataKey,          // output: DATA_KEY (data encryption key)
                                      &algorithm,         // output: encryption algorithm type for master keys
                                      &cfgAlgorithm,      // output: encryption algorithm type for CFG_KEY
                                      &metaAlgorithm,     // output: encryption algorithm type for META_KEY
                                      &fileVersion,       // output: file format version
                                      &keyVersion,        // output: key update version
                                      &createTime,        // output: key creation timestamp
                                      &svrKeyUpdateTime,  // output: SVR_KEY update timestamp
                                      &dbKeyUpdateTime    // output: DB_KEY update timestamp
  );

  if (code != 0) {
    dError("failed to load encryption keys from taosk since %s", tstrerror(code));
    TAOS_RETURN(code);
  }

  // Store decrypted keys in global variables
  tsUseTaoskEncryption = true;

  // Store metadata
  tsEncryptAlgorithmType = algorithm;
  tsCfgAlgorithm = cfgAlgorithm;
  tsMetaAlgorithm = metaAlgorithm;
  tsEncryptFileVersion = fileVersion;   // file format version for compatibility
  tsEncryptKeyVersion = keyVersion;     // key update version
  tsEncryptKeyCreateTime = createTime;
  tsSvrKeyUpdateTime = svrKeyUpdateTime;
  tsDbKeyUpdateTime = dbKeyUpdateTime;

  // For backward compatibility: copy DATA_KEY to tsEncryptKey (truncated to 16 bytes)
  int keyLen = strlen(tsDataKey);
  if (keyLen > ENCRYPT_KEY_LEN) {
    keyLen = ENCRYPT_KEY_LEN;
  }
  memset(tsEncryptKey, 0, ENCRYPT_KEY_LEN + 1);
  memcpy(tsEncryptKey, tsDataKey, keyLen);
  tsEncryptKey[ENCRYPT_KEY_LEN] = '\0';

  // Update encryption key status
  tsEncryptionKeyChksum = taosCalcChecksum(0, (const uint8_t *)tsEncryptKey, strlen(tsEncryptKey));
  tsEncryptionKeyStat = ENCRYPT_KEY_STAT_LOADED;

  dInfo("successfully loaded taosk encryption keys (algorithm:%d, cfg:%s, meta:%s, data:%s)", algorithm,
        (tsCfgKey[0] != '\0') ? "enabled" : "disabled", 
        (tsMetaKey[0] != '\0') ? "enabled" : "disabled", 
        (tsDataKey[0] != '\0') ? "enabled" : "disabled");

  TAOS_RETURN(0);
#else
  return 0;
#endif
}

int32_t dmGetEncryptKey() {
#if defined(TD_ENTERPRISE) || defined(TD_ASTRA_TODO)
  int32_t code = -1;
  char    encryptFile[PATH_MAX] = {0};
  char    checkFile[PATH_MAX] = {0};
  char   *machineId = NULL;
  char   *encryptKey = NULL;
  char   *content = NULL;

  // First try to load from taosk key files (master.bin and derived.bin)
  code = dmGetEncryptKeyFromTaosk();
  if (code == 0) {
    tsEncryptKeysStatus = TSDB_ENCRYPT_KEY_STAT_LOADED;
    dInfo("encryption keys loaded from taosk key files");
    return 0;
  }

  tsEncryptKeysStatus = TSDB_ENCRYPT_KEY_STAT_NOT_EXIST;

  // Fallback to legacy encryptCode.cfg format (pre-taosk)
  dInfo("falling back to legacy encryptCode.cfg format");

  int32_t nBytes = snprintf(encryptFile, sizeof(encryptFile), "%s%sdnode%s%s", tsDataDir, TD_DIRSEP, TD_DIRSEP,
                            DM_ENCRYPT_CODE_FILE);
  if (nBytes <= 0 || nBytes >= sizeof(encryptFile)) {
    code = TSDB_CODE_OUT_OF_BUFFER;
    return code;
  }

  nBytes = snprintf(checkFile, sizeof(checkFile), "%s%sdnode%s%s", tsDataDir, TD_DIRSEP, TD_DIRSEP, DM_CHECK_CODE_FILE);
  if (nBytes <= 0 || nBytes >= sizeof(checkFile)) {
    code = TSDB_CODE_OUT_OF_BUFFER;
    return code;
  }

  if (!taosCheckExistFile(encryptFile)) {
    code = TSDB_CODE_DNODE_INVALID_ENCRYPT_CONFIG;
    dInfo("encryption key file does not exist, checkCode file:%s", encryptFile);
    return 0;
  }

  if ((code = dmReadEncryptCodeFile(encryptFile, &content)) != 0) {
    goto _OVER;
  }

  if ((code = tGetMachineId(&machineId)) != 0) {
    goto _OVER;
  }

  if ((code = checkAndGetCryptKey(content, machineId, &encryptKey)) != 0) {
    goto _OVER;
  }

  taosMemoryFreeClear(machineId);
  taosMemoryFreeClear(content);

  if (encryptKey[0] == '\0') {
    code = TSDB_CODE_DNODE_INVALID_ENCRYPTKEY;
    dError("failed to read key since %s", tstrerror(code));
    goto _OVER;
  }

  if ((code = dmCompareEncryptKey(checkFile, encryptKey, true)) != 0) {
    goto _OVER;
  }

  tstrncpy(tsEncryptKey, encryptKey, ENCRYPT_KEY_LEN + 1);
  taosMemoryFreeClear(encryptKey);
  tsEncryptionKeyChksum = taosCalcChecksum(0, tsEncryptKey, strlen(tsEncryptKey));
  tsEncryptionKeyStat = ENCRYPT_KEY_STAT_LOADED;

  code = 0;
_OVER:
  if (content != NULL) taosMemoryFree(content);
  if (encryptKey != NULL) taosMemoryFree(encryptKey);
  if (machineId != NULL) taosMemoryFree(machineId);
  if (code != 0) {
    dError("failed to get encrypt key since %s", tstrerror(code));
  }
  TAOS_RETURN(code);
#else
  return 0;
#endif
}

// Persist keys received from the cluster, switch the in-memory keys over and record the confirmed marker.
// The existing key files are backed up first; if the backup fails nothing is overwritten.
int32_t dmApplyKeySyncRsp(const SKeySyncRsp *rsp) {
#if defined(TD_ENTERPRISE) && defined(TD_HAS_TAOSK)
  char masterKeyFile[PATH_MAX] = {0};
  char derivedKeyFile[PATH_MAX] = {0};
  snprintf(masterKeyFile, sizeof(masterKeyFile), "%s%sdnode%sconfig%smaster.bin", tsDataDir, TD_DIRSEP, TD_DIRSEP,
           TD_DIRSEP);
  snprintf(derivedKeyFile, sizeof(derivedKeyFile), "%s%sdnode%sconfig%sderived.bin", tsDataDir, TD_DIRSEP, TD_DIRSEP,
           TD_DIRSEP);

  int32_t cfgAlgorithm = rsp->cfgAlgorithm != 0 ? rsp->cfgAlgorithm : rsp->algorithm;
  int32_t metaAlgorithm = rsp->metaAlgorithm != 0 ? rsp->metaAlgorithm : rsp->algorithm;

  char oldFp[KEY_FINGERPRINT_HEX_LEN + 1] = {0};
  char newFp[KEY_FINGERPRINT_HEX_LEN + 1] = {0};
  taosCalcKeyFingerprint(oldFp);
  taosCalcKeyFingerprintEx(rsp->svrKey, rsp->dbKey, rsp->cfgKey, rsp->metaKey, rsp->dataKey, rsp->algorithm,
                           rsp->keyVersion, newFp);

  int32_t code = taosBackupKeyFiles();
  if (code != 0) {
    dError("failed to back up encryption key files, keys are NOT overwritten, since %s", tstrerror(code));
    return code;
  }

  dWarn("overwriting local encryption keys with cluster keys, keyVersion:%d -> %d, fingerprint:%.8s -> %.8s",
        tsEncryptKeyVersion, rsp->keyVersion, oldFp, newFp);

  // master.bin and derived.bin are written one after the other; if the second write fails the pair on
  // disk no longer matches. Keep rollback copies of the originals and put them back on failure.
  char masterRb[PATH_MAX + 16] = {0};
  char derivedRb[PATH_MAX + 16] = {0};
  snprintf(masterRb, sizeof(masterRb), "%s.rollback", masterKeyFile);
  snprintf(derivedRb, sizeof(derivedRb), "%s.rollback", derivedKeyFile);
  bool hasMasterRb = taosCheckExistFile(masterKeyFile) && taosCopyFile(masterKeyFile, masterRb) >= 0;
  bool hasDerivedRb = taosCheckExistFile(derivedKeyFile) && taosCopyFile(derivedKeyFile, derivedRb) >= 0;

  code = taoskSaveEncryptKeys(masterKeyFile, derivedKeyFile, rsp->svrKey, rsp->dbKey, rsp->cfgKey, rsp->metaKey,
                              rsp->dataKey, rsp->algorithm, cfgAlgorithm, metaAlgorithm, rsp->keyVersion,
                              rsp->createTime, rsp->svrKeyUpdateTime, rsp->dbKeyUpdateTime);
  if (code != 0) {
    dError("failed to save encryption keys since %s, rolling back the key files", tstrerror(code));
    if (hasMasterRb && taosRenameFile(masterRb, masterKeyFile) != 0) {
      dError("failed to roll back %s, restore it from the .bak file manually", masterKeyFile);
    }
    if (hasDerivedRb && taosRenameFile(derivedRb, derivedKeyFile) != 0) {
      dError("failed to roll back %s, restore it from the .bak file manually", derivedKeyFile);
    }
    return code;
  }
  if (hasMasterRb) (void)taosRemoveFile(masterRb);
  if (hasDerivedRb) (void)taosRemoveFile(derivedRb);

  tstrncpy(tsSvrKey, rsp->svrKey, sizeof(tsSvrKey));
  tstrncpy(tsDbKey, rsp->dbKey, sizeof(tsDbKey));
  tstrncpy(tsCfgKey, rsp->cfgKey, sizeof(tsCfgKey));
  tstrncpy(tsMetaKey, rsp->metaKey, sizeof(tsMetaKey));
  tstrncpy(tsDataKey, rsp->dataKey, sizeof(tsDataKey));
  tsEncryptAlgorithmType = rsp->algorithm;
  tsCfgAlgorithm = cfgAlgorithm;
  tsMetaAlgorithm = metaAlgorithm;
  tsEncryptKeyVersion = rsp->keyVersion;
  tsEncryptKeyCreateTime = rsp->createTime;
  tsSvrKeyUpdateTime = rsp->svrKeyUpdateTime;
  tsDbKeyUpdateTime = rsp->dbKeyUpdateTime;
  tsUseTaoskEncryption = true;

  // keep the legacy data key and its checksum (reported in status messages) consistent with DATA_KEY
  int32_t keyLen = (int32_t)strlen(tsDataKey);
  if (keyLen > ENCRYPT_KEY_LEN) keyLen = ENCRYPT_KEY_LEN;
  memset(tsEncryptKey, 0, ENCRYPT_KEY_LEN + 1);
  memcpy(tsEncryptKey, tsDataKey, keyLen);
  tsEncryptionKeyChksum = taosCalcChecksum(0, (const uint8_t *)tsEncryptKey, strlen(tsEncryptKey));
  tsEncryptionKeyStat = ENCRYPT_KEY_STAT_LOADED;
  tsLocalKeyVersion = rsp->keyVersion;

  code = taosWriteKeyConfirmed(newFp);
  if (code != 0) {
    // keys are in place but unconfirmed: the next start will sync again, so this is not fatal
    dWarn("failed to write key confirmed marker since %s", tstrerror(code));
    code = 0;
  }
  return code;
#else
  return 0;
#endif
}
