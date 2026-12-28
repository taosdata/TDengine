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

#ifndef _TD_SDB_H_
#define _TD_SDB_H_

#include "os.h"

#include "thash.h"
#include "tlockfree.h"
#include "tlog.h"
#include "tmsg.h"
#include "wal.h"

#ifdef __cplusplus
extern "C" {
#endif

// clang-format off
#define mFatal(...) { if (mDebugFlag & DEBUG_FATAL) { taosPrintLog("MND FATAL ", DEBUG_FATAL, 255, __VA_ARGS__); }}
#define mError(...) { if (mDebugFlag & DEBUG_ERROR) { taosPrintLog("MND ERROR ", DEBUG_ERROR, 255, __VA_ARGS__); }}
#define mWarn(...)  { if (mDebugFlag & DEBUG_WARN)  { taosPrintLog("MND WARN  ", DEBUG_WARN,  255, __VA_ARGS__); }}
#define mInfo(...)  { if (mDebugFlag & DEBUG_INFO)  { taosPrintLog("MND INFO  ", DEBUG_INFO,  255, __VA_ARGS__); }}
#define mDebug(...) { if (mDebugFlag & DEBUG_DEBUG) { taosPrintLog("MND DEBUG ", DEBUG_DEBUG, mDebugFlag, __VA_ARGS__); }}
#define mTrace(...) { if (mDebugFlag & DEBUG_TRACE) { taosPrintLog("MND TRACE ", DEBUG_TRACE, mDebugFlag, __VA_ARGS__); }}
// clang-format on

#define SDB_GET_VAL(pData, dataPos, val, pos, func, type) \
  {                                                       \
    if ((code = func(pRaw, dataPos, val)) != 0) {         \
      lino = __LINE__;                                    \
      goto pos;                                           \
    }                                                     \
    dataPos += sizeof(type);                              \
  }

#define SDB_GET_BINARY(pRaw, dataPos, val, valLen, pos)              \
  {                                                                  \
    if ((code = sdbGetRawBinary(pRaw, dataPos, val, valLen)) != 0) { \
      lino = __LINE__;                                               \
      goto pos;                                                      \
    }                                                                \
    dataPos += valLen;                                               \
  }

#define SDB_GET_INT64(pData, dataPos, val, pos) SDB_GET_VAL(pData, dataPos, val, pos, sdbGetRawInt64, int64_t)
#define SDB_GET_FLOAT(pData, dataPos, val, pos) SDB_GET_VAL(pData, dataPos, val, pos, sdbGetRawFloat, float)
#define SDB_GET_INT32(pData, dataPos, val, pos) SDB_GET_VAL(pData, dataPos, val, pos, sdbGetRawInt32, int32_t)
#define SDB_GET_UINT32(pData, dataPos, val, pos) SDB_GET_VAL(pData, dataPos, val, pos, sdbGetRawUInt32, uint32_t)
#define SDB_GET_INT16(pData, dataPos, val, pos) SDB_GET_VAL(pData, dataPos, val, pos, sdbGetRawInt16, int16_t)
#define SDB_GET_INT8(pData, dataPos, val, pos)  SDB_GET_VAL(pData, dataPos, val, pos, sdbGetRawInt8, int8_t)
#define SDB_GET_UINT8(pData, dataPos, val, pos) SDB_GET_VAL(pData, dataPos, val, pos, sdbGetRawUInt8, uint8_t)
#define SDB_GET_BOOL(pData, dataPos, val, pos)  SDB_GET_VAL(pData, dataPos, val, pos, sdbGetRawBool, bool)

#define SDB_GET_RESERVE(pRaw, dataPos, valLen, pos) \
  {                                                 \
    char val[valLen] = {0};                         \
    SDB_GET_BINARY(pRaw, dataPos, val, valLen, pos) \
  }

#define SDB_SET_VAL(pRaw, dataPos, val, pos, func, type) \
  {                                                      \
    if ((code = func(pRaw, dataPos, val)) != 0) {        \
      lino = __LINE__;                                   \
      goto pos;                                          \
    }                                                    \
    dataPos += sizeof(type);                             \
  }

#define SDB_SET_INT64(pRaw, dataPos, val, pos) SDB_SET_VAL(pRaw, dataPos, val, pos, sdbSetRawInt64, int64_t)
#define SDB_SET_INT32(pRaw, dataPos, val, pos) SDB_SET_VAL(pRaw, dataPos, val, pos, sdbSetRawInt32, int32_t)
#define SDB_SET_UINT32(pRaw, dataPos, val, pos) SDB_SET_VAL(pRaw, dataPos, val, pos, sdbSetRawUInt32, uint32_t)
#define SDB_SET_INT16(pRaw, dataPos, val, pos) SDB_SET_VAL(pRaw, dataPos, val, pos, sdbSetRawInt16, int16_t)
#define SDB_SET_INT8(pRaw, dataPos, val, pos)  SDB_SET_VAL(pRaw, dataPos, val, pos, sdbSetRawInt8, int8_t)
#define SDB_SET_UINT8(pRaw, dataPos, val, pos) SDB_SET_VAL(pRaw, dataPos, val, pos, sdbSetRawUInt8, uint8_t)
#define SDB_SET_FLOAT(pRaw, dataPos, val, pos) SDB_SET_VAL(pRaw, dataPos, val, pos, sdbSetRawFloat, float)
#define SDB_SET_BOOL(pRaw, dataPos, val, pos)  SDB_SET_VAL(pRaw, dataPos, val, pos, sdbSetRawBool, bool)

#define SDB_SET_BINARY(pRaw, dataPos, val, valLen, pos)              \
  {                                                                  \
    if ((code = sdbSetRawBinary(pRaw, dataPos, val, valLen)) != 0) { \
      lino = __LINE__;                                               \
      goto pos;                                                      \
    }                                                                \
    dataPos += valLen;                                               \
  }

#define SDB_SET_RESERVE(pRaw, dataPos, valLen, pos) \
  {                                                 \
    char val[valLen] = {0};                         \
    SDB_SET_BINARY(pRaw, dataPos, val, valLen, pos) \
  }

#define SDB_SET_DATALEN(pRaw, dataLen, pos)              \
  {                                                      \
    if ((code = sdbSetRawDataLen(pRaw, dataLen)) != 0) { \
      lino = __LINE__;                                   \
      goto pos;                                          \
    }                                                    \
  }

typedef struct SMnode  SMnode;
typedef struct SSdb    SSdb;
typedef struct SSdbRaw SSdbRaw;
typedef struct SSdbRow SSdbRow;
typedef int32_t (*SdbInsertFp)(SSdb *pSdb, void *pObj);
// An update callback may return this disposition after merging mutable fields into the new row.
#define SDB_UPDATE_REPLACE_ROW 0x53524442
#define SDB_UPDATE_NOOP_ROW    0x53524443
typedef int32_t (*SdbUpdateFp)(SSdb *pSdb, void *pSrcObj, void *pDstObj);
// Called after a row is logically dropped from SDB, before its ref-counted storage is freed.
typedef int32_t (*SdbDropFp)(SSdb *pSdb, void *pObj);
typedef int32_t (*SdbDeleteFp)(SSdb *pSdb, void *pObj, bool callFunc);
typedef int32_t (*SdbDeleteGuardFp)(SSdb *pSdb, void *pObj, bool callFunc);
typedef int32_t (*SdbDeployFp)(SMnode *pMnode);
typedef int32_t (*SdbAfterRestoredFp)(SMnode *pMnode);
// Load filter, called while sdb.data is read. phase 1: once per record before it is loaded, return 1 to skip (not
// load) the record; phase 2: once after the whole file is loaded (pRaw is NULL), the hook may drop more records from
// memory and returns how many it dropped (must be >= 0, a negative value is ignored). Skipped and dropped records are
// counted in pSdb->loadSkipped, and when it is > 0 sdbReadFile rewrites sdb.data.
typedef int32_t (*SdbLoadFilterFp)(SSdb *pSdb, SSdbRaw *pRaw, int32_t phase);
typedef int32_t (*SdbValidateFp)(SMnode *pMnode, void *pTrans, SSdbRaw *pRaw);
typedef SSdbRow *(*SdbDecodeFp)(SSdbRaw *pRaw);
typedef SSdbRaw *(*SdbEncodeFp)(void *pObj);
typedef bool (*sdbTraverseFp)(SMnode *pMnode, void *pObj, void *p1, void *p2, void *p3);
typedef int32_t (*SdbUpgradeFp)(SMnode *pMnode, int32_t version);
typedef bool (*SdbIsUpgradedFp)(SMnode *pMnode);
typedef int32_t (*SdbClassifyFileVersionFp)(const SSdb *pSdb, const SSdbRaw *pRaw, int32_t *fileVersion);

#define SDB_FILE_VERSION_INITIAL      1
#define SDB_FILE_VERSION_CURRENT      2
#define SDB_FILE_V1_HEADER_SIZE       928
#define SDB_FILE_V1_TABLE_COUNT       56
#define SDB_FILE_V1_LAST_TABLE_INDEX  55
#define SDB_FILE_V2_HEADER_FIXED_SIZE 64
#define SDB_FILE_V2_ENTRY_SIZE        16
#define SDB_FILE_MAX_TABLE_COUNT      128
#define SDB_FILE_MAX_HEADER_SIZE \
  (SDB_FILE_V2_HEADER_FIXED_SIZE + SDB_FILE_MAX_TABLE_COUNT * SDB_FILE_V2_ENTRY_SIZE)

typedef struct SSdbFileHeader {
  int32_t fileVersion;
  int32_t headerLength;
  int32_t tableCount;
  int64_t applyIndex;
  int64_t applyTerm;
  int64_t applyConfig;
  int64_t maxId[SDB_FILE_MAX_TABLE_COUNT];
  int64_t tableVer[SDB_FILE_MAX_TABLE_COUNT];
} SSdbFileHeader;

typedef enum {
  SDB_KEY_BINARY = 1,
  SDB_KEY_INT32 = 2,
  SDB_KEY_INT64 = 3,
} EKeyType;

#define SDB_CQ_MAX_RAW_BYTES \
  ((int64_t)2 * CQ_MAX_SQL_TEXT_BYTES + \
   (int64_t)CQ_MAX_SOURCE_BINDINGS * (sizeof(SCqSourceBinding) + sizeof(SCqDatabaseDependency) + 128) + 1024 * 1024)

typedef enum {
  SDB_STATUS_INIT = 0,
  SDB_STATUS_CREATING = 1,
  SDB_STATUS_DROPPING = 2,
  SDB_STATUS_DROPPED = 3,
  SDB_STATUS_READY = 4,
  SDB_STATUS_UPDATE = 5,
} ESdbStatus;

typedef enum {
  SDB_TRANS = 0,
  SDB_CLUSTER = 1,
  SDB_MNODE = 2,
  SDB_QNODE = 3,
  SDB_SNODE = 4,
  SDB_BNODE = 5,
  SDB_DNODE = 6,
  SDB_USER = 7,
  SDB_AUTH = 8,
  SDB_ACCT = 9,
  SDB_STREAM_CK = 10,
  SDB_STREAM = 11,
  SDB_OFFSET = 12,
  SDB_SUBSCRIBE = 13,
  SDB_CONSUMER = 14,
  SDB_TOPIC = 15,
  SDB_VGROUP = 16,
  SDB_SMA = 17,
  SDB_STB = 18,
  SDB_DB = 19,
  SDB_FUNC = 20,
  SDB_IDX = 21,
  SDB_VIEW = 22,
  SDB_STREAM_SEQ = 23,
  SDB_COMPACT = 24,
  SDB_COMPACT_DETAIL = 25,
  SDB_GRANT = 26,  // grant log
  SDB_ARBGROUP = 27,
  SDB_ANODE = 28,
  SDB_CFG = 29,
  SDB_MOUNT = 30,
  SDB_MOUNT_LOG = 31,
  SDB_SSMIGRATE = 32,
  SDB_SCAN = 33,
  SDB_SCAN_DETAIL = 34,
  SDB_RSMA = 35,
  SDB_RETENTION = 36,
  SDB_RETENTION_DETAIL = 37,
  SDB_INSTANCE = 38,
  SDB_ENCRYPT_ALGORITHMS = 39,
  SDB_TOKEN = 40,
  SDB_ROLE = 41,
  SDB_XNODE = 42,
  SDB_XNODE_TASK = 43,
  SDB_XNODE_AGENT = 44,
  SDB_XNODE_JOB = 45,
  SDB_XNODE_USER_PASS = 46,
  SDB_SECURITY_POLICY = 47,
  SDB_GRANT_CLS = 48,
  SDB_TXN = 49,
  SDB_TXN_LOG = 50,  // compact persistent log of terminal (COMMITTED/ROLLEDBACK/ZOMBIE) non-replicated txns
  SDB_TXN_SEQ = 51,
  SDB_EXT_SOURCE = 52,  // federated query: external data source metadata
  SDB_BACKUP = 53,      // cluster-level backup records (SHOW BACKUPS history)
  SDB_CQ_TOPIC_STATE = 54,
  SDB_CQ_SUBSCRIBE_OP = 55,
  SDB_CQ_CONSUMER_IDENTITY = 56,
  SDB_MAX = 57
} ESdbType;

typedef struct SSdbRaw {
  int8_t  type;
  int8_t  status;
  int8_t  sver;
  int8_t  reserved;
  int32_t dataLen;
  char    pData[];
} SSdbRaw;

typedef struct SSdbRow {
  ESdbType   type;
  ESdbStatus status;
  int32_t    refCount;
  int32_t    alignmentPadding;  // SDB objects contain 64-bit atomics and need an aligned address.
  char       pObj[];
} SSdbRow;

typedef struct SSdb {
  SMnode            *pMnode;
  SWal              *pWal;
  int64_t            sync;
  char              *currDir;
  char              *tmpDir;
  char               mnodePath[PATH_MAX];  // Path to mnode directory for persisting mnode.json
  // Callback to persist the encrypted flag to mnode.json. The `encrypted` argument carries the
  // ACTUAL on-disk format of the just-written sdb.data so the callee can keep mnode.json consistent
  // with the disk (true => encrypted, false => plaintext). Persisting the real value (instead of a
  // hardcoded true) prevents a stale mnode.json from disagreeing with a plaintext snapshot.
  int32_t          (*persistEncryptedFlagFp)(void *pMnode, bool encrypted);  // Callback to persist encrypted flag
  void              *pMnodeForCallback;  // Pointer to SMnode for callback
  int64_t            commitIndex;
  int64_t            commitTerm;
  int64_t            commitConfig;
  int64_t            applyIndex;
  int64_t            applyTerm;
  int64_t            applyConfig;
  int64_t            tableVer[SDB_MAX];
  int64_t            maxId[SDB_MAX];
  EKeyType           keyTypes[SDB_MAX];
  SHashObj          *hashObjs[SDB_MAX];
  TdThreadRwlock     locks[SDB_MAX];
  SdbInsertFp        insertFps[SDB_MAX];
  SdbUpdateFp        updateFps[SDB_MAX];
  SdbDropFp          dropFps[SDB_MAX];
  SdbDeleteFp        deleteFps[SDB_MAX];
  SdbDeleteGuardFp   deleteGuardFps[SDB_MAX];
  SdbDeployFp        deployFps[SDB_MAX];
  SdbAfterRestoredFp afterRestoredFps[SDB_MAX];
  SdbLoadFilterFp    loadFilterFps[SDB_MAX];
  SdbEncodeFp        encodeFps[SDB_MAX];
  SdbDecodeFp        decodeFps[SDB_MAX];
  SdbValidateFp      validateFps[SDB_MAX];
  SdbUpgradeFp       upgradeFps[SDB_MAX];
  SdbIsUpgradedFp    isUpgradedFps[SDB_MAX];
  SdbClassifyFileVersionFp classifyFileVersionFps[SDB_MAX];
  TdThreadMutex      filelock;
  TdThreadMutex      formatLock;
  int32_t            requiredFileVersion;
  int32_t            writtenFileVersion;
  int32_t            readFileVersion;
  int32_t            readFileTableCount;
  bool               encrypted;
  int64_t            loadSkipped;  // per sdbReadFile call: records skipped in phase 1 + dropped in phase 2 of load filters
} SSdb;

typedef struct SSdbIter {
  TdFilePtr file;
  int64_t   total;
  char     *name;
} SSdbIter;

typedef struct {
  ESdbType           sdbType;
  EKeyType           keyType;
  SdbDeployFp        deployFp;
  SdbAfterRestoredFp afterRestoredFp;
  SdbLoadFilterFp    loadFilterFp;
  SdbEncodeFp        encodeFp;
  SdbDecodeFp        decodeFp;
  SdbInsertFp        insertFp;
  SdbUpdateFp        updateFp;
  SdbDropFp          dropFp;
  SdbDeleteFp        deleteFp;
  SdbDeleteGuardFp   deleteGuardFp;
  SdbValidateFp      validateFp;
  SdbUpgradeFp       upgradeFp;
  SdbIsUpgradedFp    isUpgradedFp;
  SdbClassifyFileVersionFp classifyFileVersionFp;
} SSdbTable;

typedef struct SSdbOpt {
  const char *path;
  SMnode     *pMnode;
  SWal       *pWal;
  int64_t     sync;
} SSdbOpt;

/**
 * @brief Initialize and start the sdb.
 *
 * @param pOption Option of the sdb.
 * @return SSdb* The sdb object.
 */
SSdb *sdbInit(SSdbOpt *pOption);

/**
 * @brief Stop and cleanup the sdb.
 *
 * @param pSdb The sdb object to close.
 */
void sdbCleanup(SSdb *pSdb);

/**
 * @brief Set the properties of sdb table.
 *
 * @param pSdb The sdb object.
 * @param table The properties of the table.
 * @return int32_t 0 for success, -1 for failure.
 */
int32_t sdbSetTable(SSdb *pSdb, SSdbTable table);

/**
 * @brief Set the initial rows of sdb.
 *
 * @param pSdb The sdb object.
 * @return int32_t 0 for success, -1 for failure.
 */
int32_t sdbDeploy(SSdb *pSdb);
int32_t sdbUpgrade(SSdb *pSdb, int32_t version);
bool    sdbIsUpgraded(SSdb *pSdb);
/**
 * @brief prepare the initial rows of sdb.
 *
 * @param pSdb The sdb object.
 * @return int32_t 0 for success, -1 for failure.
 */
int32_t sdbAfterRestored(SSdb *pSdb);

/**
 * @brief Re-create default metadata objects missing after an interrupted first
 *        deploy, by re-running each table's deployFp (skipping tables with their
 *        own afterRestoredFp, which self-heal via that hook). Only meaningful on
 *        a single-node deploy; a formed multi-replica cluster already has
 *        complete data. deployFp MUST be idempotent per object, since it may
 *        re-run against already-populated tables.
 * @param pSdb The sdb object.
 * @return int32_t 0 for success, non-zero for failure.
 */
int32_t sdbEnsureDefaultData(SSdb *pSdb);

/**
 * @brief Load sdb from file.
 *
 * @param pSdb The sdb object.
 * @return int32_t 0 for success, -1 for failure.
 */
int32_t sdbReadFile(SSdb *pSdb);
// Visits a persisted snapshot without opening an SDB or migrating its files.
int32_t sdbInspectFile(const char *path, bool encrypted, SSdb *pHead,
                       int32_t (*visit)(SSdbRaw *, void *), void *param);
int32_t sdbValidateFile(const char *path, bool encrypted, SSdb *pClassifiers);
typedef int32_t (*SdbRewriteFp)(SSdbRaw *pRaw, void *param, SSdbRaw **ppOut);
typedef int32_t (*SdbSnapshotMetaCopyFp)(void *param);
// Rewrites a persisted snapshot in place. The callback receives each decrypted
// row and may modify its payload in place, or decode its object, modify it and
// re-encode it into *ppOut (owned by the callee). The header is copied as read.
int32_t sdbRewriteFile(const char *path, bool encrypted, SdbRewriteFp rewrite,
                       void *param);
int32_t sdbRewriteFileWithClassifiers(const char *path, bool encrypted, SSdb *pClassifiers,
                                      SdbRewriteFp rewrite, void *param);
int32_t sdbParseFileHeader(const uint8_t *buffer, int64_t length, SSdbFileHeader *header);
int32_t sdbSerializeFileHeader(const SSdbFileHeader *header, uint8_t *buffer, int64_t capacity,
                               int64_t *length);
int32_t sdbValidateRawTypeForHeader(const SSdbFileHeader *header, int32_t type);
int32_t sdbClassifyRawFileVersion(SSdb *pSdb, const SSdbRaw *pRaw, int32_t *fileVersion);
int32_t sdbRequireFileVersion(SSdb *pSdb, int32_t fileVersion);
int32_t sdbGetRequiredFileVersion(SSdb *pSdb);
int32_t sdbGetWrittenFileVersion(SSdb *pSdb);

/**
 * @brief Reset sdb, clearing all in-memory rows and header state.
 *
 * @param pSdb The sdb object.
 */
void sdbResetData(SSdb *pSdb);

/**
 * @brief Write sdb file.
 *
 * @param pSdb The sdb object.
 * @return int32_t 0 for success, -1 for failure.
 */
int32_t sdbWriteFile(SSdb *pSdb, int32_t delta);

int32_t sdbWriteFileForDump(SSdb *pSdb, int32_t skip_type);
/**
 * @brief Parse and write raw data to sdb, then free the pRaw object
 *
 * @param pSdb The sdb object.
 * @param pRaw The raw data.
 * @return int32_t 0 for success, -1 for failure.
 */
int32_t sdbWrite(SSdb *pSdb, SSdbRaw *pRaw);

/**
 * @brief Parse and write raw data to sdb.
 *
 * @param pSdb The sdb object.
 * @param pRaw The raw data.
 * @return int32_t 0 for success, -1 for failure.
 */
int32_t sdbWriteWithoutFree(SSdb *pSdb, SSdbRaw *pRaw);

/**
 * @brief Acquire a row from sdb
 *
 * @param pSdb The sdb object.
 * @param type The type of the row.
 * @param pKey The key value of the row.
 * @return void* The object of the row.
 */
void *sdbAcquire(SSdb *pSdb, ESdbType type, const void *pKey);
void *sdbAcquireNotReadyObj(SSdb *pSdb, ESdbType type, const void *pKey);

/**
 * @brief Release a row from sdb.
 *
 * @param pSdb The sdb object.
 * @param pObj The object of the row.
 */
void sdbRelease(SSdb *pSdb, void *pObj);
void sdbReleaseLock(SSdb *pSdb, void *pObj, bool lock);

/**
 * @brief Traverse a sdb table
 *
 * @param pSdb The sdb object.
 * @param type The type of the table.
 * @param pIter The initial iterator of the table.
 * @param pObj The object of the row just fetched.
 * @return void* The next iterator of the table.
 */
void *sdbFetch(SSdb *pSdb, ESdbType type, void *pIter, void **ppObj);
void *sdbFetchAll(SSdb *pSdb, ESdbType type, void *pIter, void **ppObj, ESdbStatus *status, bool lock);

/**
 * @brief Cancel a traversal
 *
 * @param pSdb The sdb object.
 * @param pIter The initial iterator of table.
 */
void sdbCancelFetch(SSdb *pSdb, void *pIter);

/**
 * @brief Cancel a traversal
 *
 * @param pSdb The sdb object.
 * @param pIter The initial iterator of table.
 * @param type The type of table.
 */
void sdbCancelFetchByType(SSdb *pSdb, void *pIter, ESdbType type);

/**
 * @brief Traverse a sdb
 *
 * @param pSdb The sdb object.
 * @param type The initial iterator of table.
 * @param fp The function pointer.
 * @param p1 The callback param.
 * @param p2 The callback param.
 * @param p3 The callback param.
 */
void sdbTraverse(SSdb *pSdb, ESdbType type, sdbTraverseFp fp, void *p1, void *p2, void *p3);

/**
 * @brief Get the number of rows in the table
 *
 * @param pSdb The sdb object.
 * @param pIter The type of the table.
 * @return int32_t The number of rows in the table
 */
int32_t sdbGetSize(SSdb *pSdb, ESdbType type);

/**
 * @brief get valid number of rows, removed rows are ignored
 */
int32_t sdbGetValidSize(SSdb *pSdb, ESdbType type);

/**
 * @brief Get the max id of the table, keyType of table should be INT32
 *
 * @param pSdb The sdb object.
 * @param pIter The type of the table.
 * @return int32_t The max id of the table
 */
int32_t sdbGetMaxId(SSdb *pSdb, ESdbType type);

/**
 * @brief Get the version of the table
 *
 * @param pSdb The sdb object.
 * @param pIter The type of the table.
 * @return int32_t The version of the table
 */
int64_t sdbGetTableVer(SSdb *pSdb, ESdbType type);

/**
 * @brief Update the index of sdb
 *
 * @param pSdb The sdb object.
 * @param index The update value of the apply index.
 * @return int32_t The current index of sdb
 */
void sdbSetApplyInfo(SSdb *pSdb, int64_t index, int64_t term, int64_t config);
void sdbGetCommitInfo(SSdb *pSdb, int64_t *index, int64_t *term, int64_t *config);

SSdbRaw *sdbAllocRaw(ESdbType type, int8_t sver, int32_t dataLen);
void     sdbFreeRaw(SSdbRaw *pRaw);
int32_t  sdbSetRawInt8(SSdbRaw *pRaw, int32_t dataPos, int8_t val);
int32_t  sdbSetRawUInt8(SSdbRaw *pRaw, int32_t dataPos, uint8_t val);
int32_t  sdbSetRawBool(SSdbRaw *pRaw, int32_t dataPos, bool val);
int32_t  sdbSetRawInt16(SSdbRaw *pRaw, int32_t dataPos, int16_t val);
int32_t  sdbSetRawInt32(SSdbRaw *pRaw, int32_t dataPos, int32_t val);
int32_t  sdbSetRawUInt32(SSdbRaw *pRaw, int32_t dataPos, uint32_t val);
int32_t  sdbSetRawInt64(SSdbRaw *pRaw, int32_t dataPos, int64_t val);
int32_t  sdbSetRawFloat(SSdbRaw *pRaw, int32_t dataPos, float val);
int32_t  sdbSetRawBinary(SSdbRaw *pRaw, int32_t dataPos, const char *pVal, int32_t valLen);
int32_t  sdbSetRawDataLen(SSdbRaw *pRaw, int32_t dataLen);
int32_t  sdbSetRawStatus(SSdbRaw *pRaw, ESdbStatus status);
int32_t  sdbGetRawInt8(SSdbRaw *pRaw, int32_t dataPos, int8_t *val);
int32_t  sdbGetRawUInt8(SSdbRaw *pRaw, int32_t dataPos, uint8_t *val);
int32_t  sdbGetRawBool(SSdbRaw *pRaw, int32_t dataPos, bool *val);
int32_t  sdbGetRawInt16(SSdbRaw *pRaw, int32_t dataPos, int16_t *val);
int32_t  sdbGetRawInt32(SSdbRaw *pRaw, int32_t dataPos, int32_t *val);
int32_t  sdbGetRawUInt32(SSdbRaw *pRaw, int32_t dataPos, uint32_t *val);
int32_t  sdbGetRawInt64(SSdbRaw *pRaw, int32_t dataPos, int64_t *val);
int32_t  sdbGetRawFloat(SSdbRaw *pRaw, int32_t dataPos, float *val);
int32_t  sdbGetRawBinary(SSdbRaw *pRaw, int32_t dataPos, char *pVal, int32_t valLen);
int32_t  sdbGetRawSoftVer(SSdbRaw *pRaw, int8_t *sver);
int32_t  sdbGetRawTotalSize(SSdbRaw *pRaw);

SSdbRow *sdbAllocRow(int32_t objSize);
void    *sdbGetRowObj(SSdbRow *pRow);
void     sdbFreeRow(SSdb *pSdb, SSdbRow *pRow, bool callFunc);

int32_t sdbStartRead(SSdb *pSdb, SSdbIter **ppIter, int64_t *index, int64_t *term, int64_t *config);
int32_t sdbStartReadWithMetaCopy(SSdb *pSdb, SSdbIter **ppIter, int64_t *index, int64_t *term,
                                 int64_t *config, SdbSnapshotMetaCopyFp copyMeta, void *param);
void    sdbStopRead(SSdb *pSdb, SSdbIter *pIter);
int32_t sdbDoRead(SSdb *pSdb, SSdbIter *pIter, void **ppBuf, int32_t *len);

int32_t sdbStartWrite(SSdb *pSdb, SSdbIter **ppIter);
int32_t sdbStopWrite(SSdb *pSdb, SSdbIter *pIter, bool isApply, int64_t index, int64_t term, int64_t config);
int32_t sdbDoWrite(SSdb *pSdb, SSdbIter *pIter, void *pBuf, int32_t len);

const char *sdbTableName(ESdbType type);
const char *sdbStatusName(ESdbStatus status);
void        sdbPrintOper(SSdb *pSdb, SSdbRow *pRow, const char *oper);
int32_t     sdbGetIdFromRaw(SSdb *pSdb, SSdbRaw *pRaw);
bool        sdbCheckExists(SSdb *pSdb, ESdbType type, const void *pKey);

void sdbWriteLock(SSdb *pSdb, int32_t type);
void sdbReadLock(SSdb *pSdb, int32_t type);
void sdbUnLock(SSdb *pSdb, int32_t type);

#ifdef __cplusplus
}
#endif

#endif /*_TD_SDB_H_*/
