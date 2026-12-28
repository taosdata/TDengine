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

#ifndef _TD_CMD_NODES_H_
#define _TD_CMD_NODES_H_

#include "tmsg.h"
#ifdef __cplusplus
extern "C" {
#endif

#include "query.h"
#include "querynodes.h"
#include "tdef.h"
#include "tglobal.h"

#define DESCRIBE_RESULT_COLS               4
#define DESCRIBE_RESULT_COLS_COMPRESS      7
#define DESCRIBE_RESULT_COLS_REF           5
#define DESCRIBE_RESULT_FIELD_LEN          (TSDB_DB_NAME_LEN + TSDB_NAME_DELIMITER_LEN + TSDB_COL_FNAME_LEN + VARSTR_HEADER_SIZE)
#define DESCRIBE_RESULT_TYPE_LEN           (20 + VARSTR_HEADER_SIZE)
#define DESCRIBE_RESULT_NOTE_LEN           (16 + VARSTR_HEADER_SIZE)
#define DESCRIBE_RESULT_COPRESS_OPTION_LEN (TSDB_CL_COMPRESS_OPTION_LEN + VARSTR_HEADER_SIZE)
#define DESCRIBE_RESULT_COL_REF_LEN        (TSDB_COL_FNAME_LEN + VARSTR_HEADER_SIZE)

#define SHOW_CREATE_DB_RESULT_COLS       2
#define SHOW_CREATE_DB_RESULT_FIELD1_LEN (TSDB_DB_NAME_LEN + VARSTR_HEADER_SIZE)
#define SHOW_CREATE_DB_RESULT_FIELD2_LEN (TSDB_MAX_BINARY_LEN + VARSTR_HEADER_SIZE)

#define SHOW_CREATE_TB_RESULT_COLS       2
#define SHOW_CREATE_TB_RESULT_FIELD1_LEN (TSDB_TABLE_NAME_LEN + VARSTR_HEADER_SIZE)
// Use tsMaxSQLLength * 3 for buffer size to accommodate CREATE TABLE statement
// Note: This is evaluated at runtime, so it will use the configured tsMaxSQLLength value
#define SHOW_CREATE_TB_RESULT_FIELD2_LEN ((int32_t)(tsMaxSQLLength * 3))
// The "Create Table" column is BLOB (4-byte length header) so that DDL text longer than
// 65535 bytes is not truncated. Track the assembler buffer instead of a flat
// TSDB_MAX_BLOB_LEN: the DDL actually written is capped at
// min(SHOW_CREATE_TB_RESULT_FIELD2_LEN, TSDB_MAX_BLOB_LEN) (see command.c
// setShowCreateDdlIntoResultBuf), so a flat TSDB_MAX_BLOB_LEN (16MB) would
// over-declare the result column by ~4MB at the default tsMaxSQLLength (4MiB,
// i.e. a 12MB assembler buffer) and under-declare when tsMaxSQLLength * 3
// grows past TSDB_MAX_BLOB_LEN.
#define SHOW_CREATE_TB_RESULT_FIELD2_BYTES \
  ((SHOW_CREATE_TB_RESULT_FIELD2_LEN < TSDB_MAX_BLOB_LEN) ? SHOW_CREATE_TB_RESULT_FIELD2_LEN : TSDB_MAX_BLOB_LEN)
// Max payload the BLOB result form can carry: the assembler buffer capped by
// the BLOB type limit, minus the 4-byte length header. Single source for both
// the declared column width (FIELD2_BYTES above) and the clamp in command.c
// setShowCreateDdlIntoResultBuf -- keep the two derived from this one
// definition so they cannot drift apart.
#define SHOW_CREATE_TB_BLOB_RESULT_MAX_PAYLOAD (SHOW_CREATE_TB_RESULT_FIELD2_BYTES - BLOBSTR_HEADER_SIZE)
// Max payload of a 2-byte varstr length header: the largest DDL the VARCHAR result
// form (the non-FULL statement) can carry; command.c clamps the non-FULL result at
// it. Not TB-specific: the SHOW CREATE VIEW assembler's clamp reuses this as the
// plain varstr limit.
#define SHOW_CREATE_VARSTR_RESULT_MAX_LEN 65535

#define SHOW_CREATE_VIEW_RESULT_COLS       2
#define SHOW_CREATE_VIEW_RESULT_FIELD1_LEN (TSDB_VIEW_FNAME_LEN + 4 + VARSTR_HEADER_SIZE)
// Use tsMaxSQLLength + header for buffer size to accommodate CREATE VIEW statement
// Note: This is evaluated at runtime, so it will use the configured tsMaxSQLLength value
#define SHOW_CREATE_VIEW_RESULT_FIELD2_LEN ((int32_t)(tsMaxSQLLength + VARSTR_HEADER_SIZE))

#define SHOW_CREATE_STREAM_RESULT_COLS       2
#define SHOW_CREATE_STREAM_RESULT_FIELD1_LEN (TSDB_STREAM_FNAME_LEN + 4 + VARSTR_HEADER_SIZE)
#define SHOW_CREATE_STREAM_RESULT_FIELD2_LEN ((int32_t)(tsMaxSQLLength + VARSTR_HEADER_SIZE))

#define SHOW_LOCAL_VARIABLES_RESULT_COLS       6
#define SHOW_LOCAL_VARIABLES_RESULT_FIELD1_LEN (TSDB_CONFIG_OPTION_LEN + VARSTR_HEADER_SIZE)
#define SHOW_LOCAL_VARIABLES_RESULT_FIELD2_LEN (TSDB_CONFIG_PATH_LEN + VARSTR_HEADER_SIZE)
#define SHOW_LOCAL_VARIABLES_RESULT_FIELD3_LEN (TSDB_CONFIG_SCOPE_LEN + VARSTR_HEADER_SIZE)
#define SHOW_LOCAL_VARIABLES_RESULT_FIELD4_LEN (TSDB_CONFIG_CATEGORY_LEN + VARSTR_HEADER_SIZE)
#define SHOW_LOCAL_VARIABLES_RESULT_FIELD5_LEN (TSDB_CONFIG_INFO_LEN + VARSTR_HEADER_SIZE)
#define SHOW_LOCAL_VARIABLES_RESULT_FIELD6_LEN (TSDB_CONFIG_REBOOT_LEN + VARSTR_HEADER_SIZE)

#define COMPACT_DB_RESULT_COLS       3
#define COMPACT_DB_RESULT_FIELD1_LEN 32
#define COMPACT_DB_RESULT_FIELD3_LEN 128

#define SCAN_DB_RESULT_COLS       3
#define SCAN_DB_RESULT_FIELD1_LEN 32
#define SCAN_DB_RESULT_FIELD3_LEN 128

#define SHOW_ALIVE_RESULT_COLS 1

#define CREATE_TOKEN_RESULT_COLS       1
#define CREATE_TOKEN_RESULT_FIELD1_LEN (TSDB_TOKEN_LEN + VARSTR_HEADER_SIZE)

#define CREATE_TOTP_SECRET_RESULT_COLS       1
#define CREATE_TOTP_SECRET_RESULT_FIELD1_LEN ((TSDB_TOTP_SECRET_LEN * 8 + 4) / 5 + 1 + VARSTR_HEADER_SIZE)

#define BIT_FLAG_MASK(n)               (1 << n)
#define BIT_FLAG_SET_MASK(val, mask)   ((val) |= (mask))
#define BIT_FLAG_UNSET_MASK(val, mask) ((val) &= ~(mask))
#define BIT_FLAG_TEST_MASK(val, mask)  (((val) & (mask)) != 0)

#define PRIVILEGE_TYPE_ALL       BIT_FLAG_MASK(0)
#define PRIVILEGE_TYPE_READ      BIT_FLAG_MASK(1)
#define PRIVILEGE_TYPE_WRITE     BIT_FLAG_MASK(2)
#define PRIVILEGE_TYPE_SUBSCRIBE BIT_FLAG_MASK(3)
#define PRIVILEGE_TYPE_ALTER     BIT_FLAG_MASK(4)

#define EVENT_NONE         0
#define EVENT_WINDOW_CLOSE BIT_FLAG_MASK(0)
#define EVENT_WINDOW_OPEN  BIT_FLAG_MASK(1)
#define EVENT_IDLE         BIT_FLAG_MASK(2)
#define EVENT_RESUME       BIT_FLAG_MASK(3)

#define NOTIFY_NONE              0
#define NOTIFY_HISTORY           BIT_FLAG_MASK(0)
#define NOTIFY_ON_FAILURE_PAUSE  BIT_FLAG_MASK(1)
#define NOTIFY_HAS_FILTER        BIT_FLAG_MASK(2)
#define CALC_SLIDING_OVERLAP     BIT_FLAG_MASK(3)

typedef struct SDatabaseOptions {
  ENodeType   type;
  int32_t     buffer;
  char        cacheModelStr[TSDB_CACHE_MODEL_STR_LEN];
  int8_t      cacheModel;
  int32_t     cacheLastSize;
  int32_t     cacheLastShardBits;  // Number of shards for last cache LRU, -1 for auto
  int8_t      compressionLevel;
  int8_t      encryptAlgorithm;
  int32_t     daysPerFile;
  char        dnodeListStr[TSDB_DNODE_LIST_LEN];
  char        encryptAlgorithmStr[TSDB_ENCRYPT_ALGR_NAME_LEN];
  SValueNode* pDaysPerFile;
  int32_t     fsyncPeriod;
  int32_t     maxRowsPerBlock;
  int32_t     minRowsPerBlock;
  SNodeList*  pKeep;
  int64_t     keep[3];
  SValueNode* pKeepTimeOffsetNode;
  int32_t     keepTimeOffset;
  int32_t     pages;
  int32_t     pagesize;
  int32_t     tsdbPageSize;
  char        precisionStr[3];
  int8_t      precision;
  int8_t      replica;
  char        strictStr[TSDB_DB_STRICT_STR_LEN];
  int8_t      strict;
  int8_t      walLevel;
  int32_t     numOfVgroups;
  int8_t      singleStable;
  SNodeList*  pRetentions;
  int8_t      schemaless;
  int32_t     walRetentionPeriod;
  int32_t     walRetentionSize;
  int32_t     walRollPeriod;
  int32_t     walSegmentSize;
  bool        walRetentionPeriodIsSet;
  bool        walRetentionSizeIsSet;
  bool        walRollPeriodIsSet;
  int32_t     sstTrigger;
  int32_t     tablePrefix;
  int32_t     tableSuffix;
  int32_t     ssChunkSize;
  int32_t     ssKeepLocal;
  SValueNode* ssKeepLocalStr;
  int8_t      ssCompact;
  int8_t      withArbitrator;
  int8_t      isAudit;
  int8_t      allowDrop;
  int8_t      secureDelete;
  int8_t      securityLevel;
  int32_t     parallel;       // concurrency limit for GROUP_PARALLEL trans, 0 = unlimited
  // for auto-compact
  int32_t     compactTimeOffset;  // hours
  int32_t     compactInterval;    // minutes
  int32_t     compactStartTime;   // minutes
  int32_t     compactEndTime;     // minutes
  SValueNode* pCompactTimeOffsetNode;
  SValueNode* pCompactIntervalNode;
  SNodeList*  pCompactTimeRangeList;
  // for cache
  SDbCfgInfo* pDbCfg;
} SDatabaseOptions;

typedef struct SCreateDatabaseStmt {
  ENodeType         type;
  char              dbName[TSDB_DB_NAME_LEN];
  bool              ignoreExists;
  SDatabaseOptions* pOptions;
} SCreateDatabaseStmt;

typedef struct SUseDatabaseStmt {
  ENodeType type;
  char      dbName[TSDB_DB_NAME_LEN];
} SUseDatabaseStmt;

// USE source_name | USE source.ns1 | USE source.ns1.ns2 (PG 3-seg)
typedef struct SUseExtSourceStmt {
  ENodeType type;
  char      sourceName[TSDB_EXT_SOURCE_NAME_LEN];  // registered source name
  char      ns1[TSDB_EXT_SOURCE_DATABASE_LEN];     // database (MySQL/Influx) or schema (PG 2-seg)
  char      ns2[TSDB_EXT_SOURCE_SCHEMA_LEN];       // schema (PG 3-seg only; else empty)
} SUseExtSourceStmt;

typedef struct SDropDatabaseStmt {
  ENodeType type;
  char      dbName[TSDB_DB_NAME_LEN];
  bool      ignoreNotExists;
  bool      force;
} SDropDatabaseStmt;

typedef struct SAlterDatabaseStmt {
  ENodeType         type;
  char              dbName[TSDB_DB_NAME_LEN];
  SDatabaseOptions* pOptions;
} SAlterDatabaseStmt;

typedef struct SFlushDatabaseStmt {
  ENodeType type;
  char      dbName[TSDB_DB_NAME_LEN];
} SFlushDatabaseStmt;

typedef struct STrimDatabaseStmt {
  ENodeType type;
  char      dbName[TSDB_DB_NAME_LEN];
  int32_t   maxSpeed;
} STrimDatabaseStmt;

typedef struct SSsMigrateDatabaseStmt {
  ENodeType type;
  char      dbName[TSDB_DB_NAME_LEN];
} SSsMigrateDatabaseStmt;

typedef struct SCompactDatabaseStmt {
  ENodeType type;
  char      dbName[TSDB_DB_NAME_LEN];
  SNode*    pStart;
  SNode*    pEnd;
  bool      metaOnly;
  bool      force;
} SCompactDatabaseStmt;

typedef struct SCreateBackupStmt {
  ENodeType type;
  int32_t   dnodeId;
  bool      isFull;
  char      backupRoot[TSDB_FILENAME_LEN];
  int64_t   backupChainId;              // target chain for incremental; 0 = latest
  char      dbName[TSDB_DB_NAME_LEN];  // empty means whole cluster
  char      password[TSDB_USER_PASSWORD_LONGLEN];
  int32_t   parallel;                   // vgroup backup parallelism; >= 1, 1 = serial
} SCreateBackupStmt;

typedef struct SRollupDatabaseStmt {
  ENodeType type;
  char      dbName[TSDB_DB_NAME_LEN];
  SNode*    pStart;
  SNode*    pEnd;
} SRollupDatabaseStmt;

typedef struct SScanDatabaseStmt {
  ENodeType type;
  char      dbName[TSDB_DB_NAME_LEN];
  SNode*    pStart;
  SNode*    pEnd;
} SScanDatabaseStmt;

typedef struct SCreateMountStmt {
  ENodeType type;
  int32_t   dnodeId;
  bool      ignoreExists;
  char      mountName[TSDB_MOUNT_NAME_LEN];
  char      mountPath[TSDB_MOUNT_PATH_LEN];
} SCreateMountStmt;

typedef struct SDropMountStmt {
  ENodeType type;
  char      mountName[TSDB_MOUNT_NAME_LEN];
  bool      ignoreNotExists;
} SDropMountStmt;

typedef struct SCompactVgroupsStmt {
  ENodeType  type;
  SNode*     pDbName;
  SNodeList* vgidList;
  SNode*     pStart;
  SNode*     pEnd;
  bool       metaOnly;
  bool       force;
} SCompactVgroupsStmt;

typedef struct SRollupVgroupsStmt {
  ENodeType  type;
  SNode*     pDbName;
  SNodeList* vgidList;
  SNode*     pStart;
  SNode*     pEnd;
} SRollupVgroupsStmt;

typedef struct SScanVgroupsStmt {
  ENodeType  type;
  SNode*     pDbName;
  SNodeList* vgidList;
  SNode*     pStart;
  SNode*     pEnd;
} SScanVgroupsStmt;

typedef struct STableOptions {
  ENodeType   type;
  bool        virtualStb;
  bool        commentNull;
  int8_t      securityLevel;
  char        comment[TSDB_TB_COMMENT_LEN];
  SNodeList*  pMaxDelay;
  int64_t     maxDelay1;
  int64_t     maxDelay2;
  SNodeList*  pWatermark;
  int64_t     watermark1;
  int64_t     watermark2;
  SNodeList*  pDeleteMark;
  int64_t     deleteMark1;
  int64_t     deleteMark2;
  SNodeList*  pRollupFuncs;
  int32_t     ttl;
  SNodeList*  pSma;
  SValueNode* pKeepNode;
  int32_t     keep;
  int8_t      secureDelete;
  int8_t      recordRecvTime;  // RECORD_RECV_TIME: 0 off (default on create), 1 on; ALTER uses -1 for "not specified"
} STableOptions;

typedef struct SColumnOptions {
  ENodeType type;
  bool      commentNull;
  char      comment[TSDB_CL_COMMENT_LEN];
  char      encode[TSDB_CL_COMPRESS_OPTION_LEN];
  char      compress[TSDB_CL_COMPRESS_OPTION_LEN];
  char      compressLevel[TSDB_CL_COMPRESS_OPTION_LEN];
  bool      bPrimaryKey;
  bool      hasRef;
  int8_t    refPathParts;
  int8_t    bindingKind;
  char      referenceAlias[TSDB_COL_NAME_LEN];
  char      timeColumn[TSDB_COL_NAME_LEN];
  int8_t    refType;                              // 0=internal, 1=external (DS section 6.2.8)
  char      refSourceName[TSDB_EXT_SOURCE_NAME_LEN]; // non-empty = external source 4-part ref
  char      refSchema[TSDB_EXT_SOURCE_SCHEMA_LEN];   // external schema: from the path (5-part field, or the
                                                     // middle segment of a 4-part SQL Server path) or the source
                                                     // default filled by normalizeExternalRefNamespace()
  char      refDb[TSDB_DB_NAME_LEN];
  char      refTable[TSDB_TABLE_NAME_LEN];
  char      refColumn[TSDB_COL_NAME_LEN];
  SNode     *pTagCond;        // series tag condition (SOperatorNode or SLogicConditionNode), or NULL
  SNode     *pFilterCond;     // MySQL/PostgreSQL external-column filter, or NULL
} SColumnOptions;

typedef struct SColumnDefNode {
  ENodeType type;
  char      colName[TSDB_COL_NAME_LEN];
  SDataType dataType;
  SNode*    pOptions;
  bool      sma;
  SNode*    pTagVal;  // inline tag value for `TAGS(name TYPE = value)` (NULL  =>  tag is NULL/ref)
} SColumnDefNode;

typedef struct SCreateTableStmt {
  ENodeType      type;
  char           dbName[TSDB_DB_NAME_LEN];
  char           tableName[TSDB_TABLE_NAME_LEN];
  bool           ignoreExists;
  bool           stableKeyword;  // true only for CREATE STABLE syntax (never a normal table)
  SNodeList*     pCols;
  SNodeList*     pTags;
  STableOptions* pOptions;
  SNodeList*     pBaseOnList;  // list of SRealTableNode for BASE ON parents (NULL = no inheritance)
} SCreateTableStmt;

typedef struct SCreateVTableStmt {
  ENodeType  type;
  char       dbName[TSDB_DB_NAME_LEN];
  char       tableName[TSDB_TABLE_NAME_LEN];
  bool       ignoreExists;
  SNodeList* pCols;
  SNodeList* pSeriesList;     // list of SSeriesDeclNode (nullable)
  SNodeList* pTags;           // list of SColumnDefNode (virtual normal table tags, nullable)
} SCreateVTableStmt;

typedef struct SCreateVSubTableStmt {
  ENodeType  type;
  char       dbName[TSDB_DB_NAME_LEN];
  char       tableName[TSDB_TABLE_NAME_LEN];
  char       useDbName[TSDB_DB_NAME_LEN];
  char       useTableName[TSDB_TABLE_NAME_LEN];
  bool       ignoreExists;
  SNodeList* pSpecificTags;
  SNodeList* pValsOfTags;
  SNodeList* pSpecificColRefs;
  SNodeList* pColRefs;
  SNodeList* pSpecificTagRefs;  // tag_name FROM db.table.tag_col (same as specific_column_ref)
  SNodeList* pTagRefs;          // db.table.tag_col (same as column_ref, positional)
  SNodeList* pSeriesList;       // list of SSeriesDeclNode (nullable)
  SNodeList* pColDefs;          // column_def_list (name + type + FROM ext_src.db.table.col)
} SCreateVSubTableStmt;

typedef struct SReferenceDeclNode {
  ENodeType type;
  SReferenceEntry entry;
} SReferenceDeclNode;

// Series declaration: SERIES alias AS source.db.measurement (tag1='v1', ...)
typedef struct SSeriesDeclNode {
  ENodeType  type;
  char       alias[TSDB_COL_NAME_LEN];
  char       sourceName[TSDB_EXT_SOURCE_NAME_LEN];
  char       dbName[TSDB_DB_NAME_LEN];
  char       measurementName[TSDB_TABLE_NAME_LEN];
  SNode*     pTagCond;   // SOperatorNode (single tag) or SLogicConditionNode(AND) (multiple)
} SSeriesDeclNode;

typedef struct SCreateSubTableClause {
  ENodeType      type;
  char           dbName[TSDB_DB_NAME_LEN];
  char           tableName[TSDB_TABLE_NAME_LEN];
  char           useDbName[TSDB_DB_NAME_LEN];
  char           useTableName[TSDB_TABLE_NAME_LEN];
  bool           ignoreExists;
  SNodeList*     pSpecificTags;
  SNodeList*     pValsOfTags;
  STableOptions* pOptions;
} SCreateSubTableClause;

typedef struct SCreateSubTableFromFileClause {
  ENodeType  type;
  char       useDbName[TSDB_DB_NAME_LEN];
  char       useTableName[TSDB_TABLE_NAME_LEN];
  bool       ignoreExists;
  SNodeList* pSpecificTags;
  char       filePath[PATH_MAX];
} SCreateSubTableFromFileClause;

typedef struct SCreateMultiTablesStmt {
  ENodeType  type;
  SNodeList* pSubTables;
} SCreateMultiTablesStmt;

typedef struct SDropTableClause {
  ENodeType type;
  char      dbName[TSDB_DB_NAME_LEN];
  char      tableName[TSDB_TABLE_NAME_LEN];
  bool      ignoreNotExists;
  SArray*   pTsmas;
} SDropTableClause;

typedef struct SDropTableStmt {
  ENodeType  type;
  SNodeList* pTables;
  bool       withTsma;
  bool       withOpt;
} SDropTableStmt;

typedef struct SDropSuperTableStmt {
  ENodeType type;
  char      dbName[TSDB_DB_NAME_LEN];
  char      tableName[TSDB_TABLE_NAME_LEN];
  bool      ignoreNotExists;
  bool      withOpt;
} SDropSuperTableStmt;

typedef struct SDropVirtualTableStmt {
  ENodeType  type;
  SNodeList* pTables;
  bool       withOpt;
} SDropVirtualTableStmt;

typedef struct SUpdateTagValueNode {
  ENodeType   type;
  char        tagName[TSDB_COL_NAME_LEN];
  SValueNode* pVal;
  char* regexp;
  char* replacement;
} SUpdateTagValueNode;

typedef struct SAlterTableUpdateTagValClause {
  ENodeType       type;
  char            dbName[TSDB_DB_NAME_LEN];
  char            tableName[TSDB_TABLE_NAME_LEN];
  SNodeList*      pTagList; // list of SUpdateTagValueNode
} SAlterTableUpdateTagValClause;

typedef struct SAlterTableStmt {
  ENodeType       type;
  char            dbName[TSDB_DB_NAME_LEN];
  char            tableName[TSDB_TABLE_NAME_LEN];
  int8_t          alterType;
  char            colName[TSDB_COL_NAME_LEN];
  char            newColName[TSDB_COL_NAME_LEN];
  STableOptions*  pOptions;
  SDataType       dataType;
  SValueNode*     pVal;
  SColumnOptions* pColOptions;
  SNodeList*      pList; // list of tag, table or something else, depending on alter type
  char            refSourceName[TSDB_TABLE_NAME_LEN];
  char            refSchemaName[TSDB_EXT_SOURCE_SCHEMA_LEN];
  char            refDbName[TSDB_DB_NAME_LEN];
  char            refTableName[TSDB_TABLE_NAME_LEN];
  char            refColName[TSDB_COL_NAME_LEN];
  int8_t          refPathParts;
  int8_t          bindingKind;
  char            referenceAlias[TSDB_COL_NAME_LEN];
  char            timeColumn[TSDB_COL_NAME_LEN];
  int8_t          refType;  // 0=local, 1=external
  SNode*          pWhere;
  SNode*          pFilterCond;  // MySQL/PostgreSQL external-column filter, or NULL
  SNode*          pSeriesDecl;  // SSeriesDeclNode* for ADD SERIES
  char            seriesAlias[TSDB_COL_NAME_LEN]; // for REMOVE SERIES
} SAlterTableStmt;


// ip range for user options
typedef struct SIpRangeNode{
  ENodeType type;
  SIpRange range;
} SIpRangeNode;


// date time range for user options
typedef struct SDateTimeRangeNode {
  ENodeType type;
  SDateTimeRange range;
} SDateTimeRangeNode;


typedef struct SUserOptions {
  ENodeType type;

  bool hasPassword;
  bool hasTotpseed;
  bool hasEnable;
  bool hasSysinfo;
  bool hasIsImport;
  bool hasCreatedb;
  bool hasChangepass;
  bool hasSessionPerUser;
  bool hasConnectTime;
  bool hasConnectIdleTime;
  bool hasCallPerSession;
  bool hasVnodePerCall;
  bool hasFailedLoginAttempts;
  bool hasPasswordLifeTime;
  bool hasPasswordReuseTime;
  bool hasPasswordReuseMax;
  bool hasPasswordLockTime;
  bool hasPasswordGraceTime;
  bool hasInactiveAccountTime;
  bool hasAllowTokenNum;

  char   password[TSDB_USER_PASSWORD_LONGLEN];
  char   totpseed[TSDB_USER_TOTPSEED_MAX_LEN + 1];
  int8_t enable;
  int8_t sysinfo;
  int8_t isImport;
  int8_t createdb;
  int8_t changepass;
  int32_t sessionPerUser;
  int32_t connectTime;
  int32_t connectIdleTime;
  int32_t callPerSession;
  int32_t vnodePerCall;
  int32_t failedLoginAttempts;
  int32_t passwordLifeTime;
  int32_t passwordReuseTime;
  int32_t passwordReuseMax;
  int32_t passwordLockTime;
  int32_t passwordGraceTime;
  int32_t inactiveAccountTime;
  int32_t allowTokenNum;

  SNodeList* pIpRanges;
  SNodeList* pDropIpRanges;  // only for alter user
  SNodeList* pTimeRanges;
  SNodeList* pDropTimeRanges;  // only for alter user
  SNodeList* pSecurityLevels;

} SUserOptions;

typedef struct SCreateUserStmt {
  ENodeType type;

  bool hasSessionPerUser;
  bool hasConnectTime;
  bool hasConnectIdleTime;
  bool hasCallPerSession;
  bool hasVnodePerCall;
  bool hasFailedLoginAttempts;
  bool hasPasswordLifeTime;
  bool hasPasswordReuseTime;
  bool hasPasswordReuseMax;
  bool hasPasswordLockTime;
  bool hasPasswordGraceTime;
  bool hasInactiveAccountTime;
  bool hasAllowTokenNum;

  char      userName[TSDB_USER_LEN];
  char      password[TSDB_USER_PASSWORD_LONGLEN];
  char      totpseed[TSDB_USER_TOTPSEED_MAX_LEN + 1];

  int8_t ignoreExists;
  int8_t sysinfo;
  int8_t createDb;
  int8_t isImport;
  int8_t changepass;
  int8_t enable;

  int32_t sessionPerUser;
  int32_t connectTime;
  int32_t connectIdleTime;
  int32_t callPerSession;
  int32_t vnodePerCall;
  int32_t failedLoginAttempts;
  int32_t passwordLifeTime;
  int32_t passwordReuseTime;
  int32_t passwordReuseMax;
  int32_t passwordLockTime;
  int32_t passwordGraceTime;
  int32_t inactiveAccountTime;
  int32_t allowTokenNum;

  int32_t   numIpRanges;
  SIpRange* pIpRanges;

  int32_t         numTimeRanges;
  SDateTimeRange* pTimeRanges;
  SNodeList*      pSecurityLevels;
  // for privilege check
  SUserOptions userOps;
} SCreateUserStmt;

typedef struct SCreateEncryptAlgrStmt {
  ENodeType type;
  char      algorithmId[TSDB_ENCRYPT_ALGR_NAME_LEN];
  char      name[TSDB_ENCRYPT_ALGR_NAME_LEN];
  char      desc[TSDB_ENCRYPT_ALGR_DESC_LEN];
  char      algrType[TSDB_ENCRYPT_ALGR_TYPE_LEN];
  char      osslAlgrName[TSDB_ENCRYPT_ALGR_NAME_LEN];
} SCreateEncryptAlgrStmt;

typedef struct SAlterUserStmt {
  ENodeType   type;
  char        userName[TSDB_USER_LEN];
  SUserOptions* pUserOptions;
} SAlterUserStmt;

typedef struct SDropUserStmt {
  ENodeType type;
  char      userName[TSDB_USER_LEN];
  bool      ignoreNotExists;
} SDropUserStmt;

typedef struct SCreateRoleStmt {
  ENodeType type;
  char      name[TSDB_ROLE_LEN];
  bool      ignoreExists;
} SCreateRoleStmt;

typedef struct SDropRoleStmt {
  ENodeType type;
  char      name[TSDB_ROLE_LEN];
  bool      ignoreNotExists;
} SDropRoleStmt;

typedef struct SAlterRoleStmt {
  ENodeType type;
  char      name[TSDB_ROLE_LEN];
  int8_t    alterType;
  union {
    uint8_t flag;
    struct {
      uint8_t lock : 1;  // 1: lock, 0: unlock
      uint8_t reserve : 7;
    };
  };
} SAlterRoleStmt;

typedef struct STokenOptions {
  ENodeType type;

  bool hasEnable;
  bool hasTtl;
  bool hasProvider;
  bool hasExtraInfo;

  int8_t  enable;
  int32_t ttl;
  char    provider[TSDB_TOKEN_PROVIDER_LEN];
  char    extraInfo[TSDB_TOKEN_EXTRA_INFO_LEN];
} STokenOptions;

typedef struct SCreateTokenStmt {
  ENodeType type;

  char    name[TSDB_TOKEN_NAME_LEN];
  char    user[TSDB_USER_LEN];
  int8_t  enable;
  int8_t  ignoreExists;
  int32_t ttl;
  char    provider[TSDB_TOKEN_PROVIDER_LEN];
  char    extraInfo[TSDB_TOKEN_EXTRA_INFO_LEN];
} SCreateTokenStmt;

typedef struct SAlterTokenStmt {
  ENodeType type;

  char           name[TSDB_TOKEN_NAME_LEN];
  STokenOptions* pTokenOptions;
} SAlterTokenStmt;

typedef struct SDropTokenStmt {
  ENodeType type;

  char      name[TSDB_TOKEN_NAME_LEN];
  bool      ignoreNotExists;
} SDropTokenStmt;

typedef struct SCreateTotpSecretStmt {
  ENodeType type;

  char      user[TSDB_USER_LEN];
} SCreateTotpSecretStmt;

typedef struct SDropTotpSecretStmt {
  ENodeType type;

  char      user[TSDB_USER_LEN];
} SDropTotpSecretStmt;

typedef struct SDropEncryptAlgrStmt {
  ENodeType type;
  char      algorithmId[TSDB_ENCRYPT_ALGR_NAME_LEN];
} SDropEncryptAlgrStmt;

typedef struct SCreateDnodeStmt {
  ENodeType type;
  char      fqdn[TSDB_FQDN_LEN];
  int32_t   port;
} SCreateDnodeStmt;

typedef struct SDropDnodeStmt {
  ENodeType type;
  int32_t   dnodeId;
  char      fqdn[TSDB_FQDN_LEN];
  int32_t   port;
  bool      force;
  bool      unsafe;
} SDropDnodeStmt;

typedef struct SAlterDnodeStmt {
  ENodeType type;
  int32_t   dnodeId;
  char      config[TSDB_DNODE_CONFIG_LEN];
  char      value[TSDB_DNODE_VALUE_LEN];
} SAlterDnodeStmt;

typedef struct {
  ENodeType type;
  char      url[TSDB_ANALYTIC_ANODE_URL_LEN + 3];
} SCreateAnodeStmt;

typedef struct {
  ENodeType type;
  int32_t   anodeId;
} SDropAnodeStmt;

typedef struct {
  ENodeType type;
  int32_t   anodeId;
} SUpdateAnodeStmt;

typedef struct SBnodeOptions {
  ENodeType type;
  char      protoStr[TSDB_BNODE_OPT_PROTO_STR_LEN];
  int8_t    proto;
} SBnodeOptions;

typedef struct {
  ENodeType      type;
  int32_t        dnodeId;
  SBnodeOptions* pOptions;
} SCreateBnodeStmt;

typedef struct {
  ENodeType type;
  int32_t   dnodeId;
} SDropBnodeStmt;

typedef struct {
  ENodeType type;
  int32_t   dnodeId;
} SUpdateBnodeStmt;

typedef struct {
  ENodeType type;
  // xTaskOptions opts;
  // taosX Agent ID.
  int32_t via;
  int32_t triggerLen;
  char    trigger[TSDB_XNODE_TASK_TRIGGER_LEN + 3];
  int32_t healthLen;
  char    health[TSDB_XNODE_TASK_TRIGGER_LEN + 3];
  int32_t parserLen;
  char*   parser;
  int32_t optionsNum;
  char*   options[TSDB_XNODE_TASK_OPTIONS_MAX_NUM];  // options in the form of "key=value", e.g., "group.id=task1",
                                                     // "via=1", "parser=taosx"
} SXnodeTaskOptions;

typedef struct {
  ENodeType type;
  int32_t   xnodeId;
  char      url[TSDB_XNODE_URL_LEN + 3];
  bool      force;
} SDropXnodeStmt;

typedef struct {
  ENodeType type;
  int32_t   xnodeId;
} SDrainXnodeStmt;

typedef struct {
  ENodeType type;
} SRestartXnodeStmt;

typedef struct {
  ENodeType type;
  int32_t            id;
  CowStr             url;
  CowStr             token;
  CowStr             user;
  CowStr             pass;
  SXnodeTaskOptions* options;
} SAlterXnodeStmt;

typedef struct {
  ENodeType   type;
  xTaskSource source;
  // ENodeXTaskSourceType sourceType;
  // char                 database[TSDB_DB_NAME_LEN + 3];
  // char                 topic[TSDB_TOPIC_NAME_LEN + 3];
  // char                 dsn[TSDB_XNODE_TASK_SOURCE_LEN + 3];
} SXTaskSource;

typedef struct {
  ENodeType type;
  xTaskSink sink;
} SXTaskSink;

typedef struct {
  ENodeType type;
  char      url[TSDB_XNODE_URL_LEN + 3];
  // Create xnode with new user.
  char user[TSDB_USER_LEN + 3];
  // Create xnode with new user password. `user` and `pass` should exist along with each other.
  char pass[TSDB_USER_PASSWORD_LONGLEN + 3];
  char token[TSDB_TOKEN_LEN + 3];
} SCreateXnodeStmt;

typedef struct {
  ENodeType          type;
  char               name[TSDB_TABLE_NAME_LEN + 3];
  SXTaskSource*      source;
  SXTaskSink*        sink;
  SXnodeTaskOptions* options;
} SCreateXnodeTaskStmt;

typedef struct {
  ENodeType          type;
  int32_t            tid;  // task id.
  CowStr             name;
  SXTaskSource*      source;
  SXTaskSink*        sink;
  SXnodeTaskOptions* options;
} SUpdateXnodeTaskStmt;

typedef struct {
  ENodeType type;
  int32_t   tid;  // task id.
  CowStr    name;
} SStartXnodeTaskStmt, SStopXnodeTaskStmt;

typedef struct {
  ENodeType type;
  int32_t   id;  // Short for XNode task id.
  char*     name;
  bool      force;  // DROP XNODE TASK FORCE 'name'
} SDropXnodeTaskStmt;

typedef struct {
  ENodeType          type;
  int32_t            tid;
  SXnodeTaskOptions* options;
} SCreateXnodeJobStmt;
typedef struct {
  ENodeType          type;
  int32_t            jid;
  SXnodeTaskOptions* options;
} SAlterXnodeJobStmt, SRebalanceXnodeJobStmt;
typedef struct {
  ENodeType          type;
  int32_t            jid;
  int32_t            tid;
  SXnodeTaskOptions* options;
  SNode*             pWhere;
} SDropXnodeJobStmt;
typedef struct {
  ENodeType type;
  SNode*    pWhere;
} SRebalanceXnodeJobWhereStmt;

typedef struct {
  ENodeType          type;
  char               name[TSDB_XNODE_TASK_NAME_LEN + 3];
  SXnodeTaskOptions* options;
} SCreateXnodeAgentStmt;

typedef struct {
  ENodeType          type;
  int32_t            id;
  CowStr             name;
  SXnodeTaskOptions* options;
} SAlterXnodeAgentStmt;

typedef SDropXnodeTaskStmt SDropXnodeAgentStmt;

typedef struct SShowStmt {
  ENodeType     type;
  SNode*        pDbName;  // SValueNode
  SNode*        pTbName;  // SValueNode
  EOperatorType tableCondType;
  EShowKind     showKind;  // show databases: user/system, show tables: normal/child, others NULL
  bool          withFull;  // for show users full;
  int8_t        xnodeDsnOutputMode;
  SNode*        pWhere;    // WHERE clause
} SShowStmt;

typedef struct SShowCreateDatabaseStmt {
  ENodeType type;
  char      dbName[TSDB_DB_NAME_LEN];
  char      dbFName[TSDB_DB_FNAME_LEN];
  void*     pCfg;  // SDbCfgInfo
} SShowCreateDatabaseStmt;

typedef struct SShowAliveStmt {
  ENodeType type;
  char      dbName[TSDB_DB_NAME_LEN];
} SShowAliveStmt;

typedef struct SShowCreateTableStmt {
  ENodeType type;
  char      dbName[TSDB_DB_NAME_LEN];
  char      tableName[TSDB_TABLE_NAME_LEN];
  void*     pDbCfg;     // SDbCfgInfo
  void*     pTableCfg;  // STableCfg
  // The optional FULL suffix of the statement ("SHOW CREATE TABLE t FULL"):
  // when present, the "Create Table" column is typed BLOB (4-byte length header)
  // and the DDL is returned complete (up to the assembler cap). Without FULL the
  // result keeps the historical VARCHAR form: DDLs over 65535 bytes are clamped
  // to 65535, byte-identical with pre-BLOB releases, so consumers built against
  // the old result shape (e.g. connectors reading 2-byte varstr headers) are
  // unaffected unless they opt in. One deliberate exception: pre-BLOB releases
  // failed with TSDB_CODE_OUT_OF_BUFFER when a virtual table's column-reference
  // filter pushed the assembled DDL past 65535; that corner now also clamps
  // (with a qWarn pointing at the FULL suffix), turning a statement error into
  // a usable truncated result.
  bool fullResult;
} SShowCreateTableStmt;

typedef struct SShowCreateViewStmt {
  ENodeType type;
  char      dbName[TSDB_DB_NAME_LEN];
  char      viewName[TSDB_VIEW_NAME_LEN];
  bool      hasPrivilege;
  void*     pViewMeta;
} SShowCreateViewStmt;

typedef struct SShowCreateRsmaStmt {
  ENodeType type;
  char      dbName[TSDB_DB_NAME_LEN];
  char      rsmaName[TSDB_TABLE_NAME_LEN];
  void*     pRsmaMeta;  // SRsmaInfoRsp;
  void*     pTableCfg;  // STableCfg
  bool      hasPrivilege;
  // See SShowCreateTableStmt::fullResult: BLOB only under the FULL suffix. The
  // grammar factory sets it on FULL statements in both editions, but on community
  // builds the translator returns PAR_ENTERPRISE_ONLY before SHOW CREATE RSMA ever
  // executes, so the statement never renders there; treat the field as set by the
  // grammar only.
  bool fullResult;
} SShowCreateRsmaStmt;

typedef struct SShowCreateStreamStmt {
  ENodeType type;
  char      dbName[TSDB_DB_NAME_LEN];
  char      streamName[TSDB_STREAM_NAME_LEN];
  char*     sql;
} SShowCreateStreamStmt;

typedef struct SShowTableDistributedStmt {
  ENodeType type;
  char      dbName[TSDB_DB_NAME_LEN];
  char      tableName[TSDB_TABLE_NAME_LEN];
} SShowTableDistributedStmt;

typedef struct SShowDBUsageStmt {
  ENodeType type;
  char      dbName[TSDB_DB_NAME_LEN];
} SShowDBUsageStmt;

typedef struct SShowDnodeVariablesStmt {
  ENodeType type;
  SNode*    pDnodeId;
  SNode*    pLikePattern;
} SShowDnodeVariablesStmt;

typedef struct SShowVnodesStmt {
  ENodeType type;
  SNode*    pDnodeId;
  SNode*    pDnodeEndpoint;
} SShowVnodesStmt;

typedef struct SShowTableTagsStmt {
  ENodeType  type;
  SNode*     pDbName;  // SValueNode
  SNode*     pTbName;  // SValueNode
  SNodeList* pTags;
} SShowTableTagsStmt;

typedef struct SShowCompactsStmt {
  ENodeType type;
} SShowCompactsStmt;

typedef struct SRebuildLastCacheStmt {
  ENodeType type;
  char      dbName[TSDB_DB_NAME_LEN];
  int8_t    source;
} SRebuildLastCacheStmt;

typedef struct SShowBackupsStmt {
  ENodeType type;
} SShowBackupsStmt;

typedef struct SShowScansStmt {
  ENodeType type;
} SShowScansStmt;

typedef struct SShowCompactDetailsStmt {
  ENodeType type;
  SNode*    pId;
} SShowCompactDetailsStmt;

typedef SShowCompactDetailsStmt SShowRetentionDetailsStmt;

typedef struct SShowScanDetailsStmt {
  ENodeType type;
  SNode*    pScanId;
} SShowScanDetailsStmt;

typedef struct SShowSsMigratesStmt {
  ENodeType type;
} SShowSsMigratesStmt;

typedef struct SShowTokensStmt {
  ENodeType type;
} SShowTokensStmt;

// STransStmt.flags bits (BEGIN options); add new options here instead of new fields.
#define TRANS_STMT_FLAG_ALLOW_NONTXN (1 << 0)  // BEGIN ALLOW_NONTRANSACTIONAL

typedef struct STransStmt {
  ENodeType type;
  int32_t   transType;
  uint8_t   flags;  // TRANS_STMT_FLAG_*
  txn_id_t  transId;
} STransStmt;

typedef STransStmt SBeginTransStmt;
typedef STransStmt SCommitTransStmt;
typedef STransStmt SRollbackTransStmt;

typedef struct SShowTransactionDetailsStmt {
  ENodeType type;
  SNode*    pTransactionId;
} SShowTransactionDetailsStmt;

typedef enum EIndexType { INDEX_TYPE_SMA = 1, INDEX_TYPE_FULLTEXT, INDEX_TYPE_NORMAL } EIndexType;

typedef struct SIndexOptions {
  ENodeType  type;
  SNodeList* pFuncs;
  SNode*     pInterval;
  SNode*     pOffset;
  SNode*     pSliding;
  int8_t     tsPrecision;
  SNode*     pStreamOptions;
} SIndexOptions;

typedef struct SCreateIndexStmt {
  ENodeType      type;
  EIndexType     indexType;
  bool           ignoreExists;
  char           indexDbName[TSDB_DB_NAME_LEN];
  char           indexName[TSDB_INDEX_NAME_LEN];
  char           dbName[TSDB_DB_NAME_LEN];
  char           tableName[TSDB_TABLE_NAME_LEN];
  SNodeList*     pCols;
  SIndexOptions* pOptions;
} SCreateIndexStmt;

typedef struct SDropIndexStmt {
  ENodeType type;
  bool      ignoreNotExists;
  char      indexDbName[TSDB_DB_NAME_LEN];
  char      indexName[TSDB_INDEX_NAME_LEN];
} SDropIndexStmt;

typedef struct SCreateComponentNodeStmt {
  ENodeType type;
  int32_t   dnodeId;
} SCreateComponentNodeStmt;

typedef struct SDropComponentNodeStmt {
  ENodeType type;
  int32_t   dnodeId;
} SDropComponentNodeStmt;

typedef struct SRestoreComponentNodeStmt {
  ENodeType type;
  int32_t   dnodeId;
  int32_t   vgId;
  // parallel: upper limit on the number of vnodes restored in parallel. 0 means no limit
  // (fully parallel, backward compatible).
  // Only RESTORE DNODE / RESTORE VNODE ON DNODE commands set a non-zero value.
  int32_t   parallel;
} SRestoreComponentNodeStmt;

typedef struct SCqTopicOptions {
  SNode* pType;
  SNode* pStart;
  SNode* pEnd;
  SNode* pInterval;
  SNode* pDelay;
} SCqTopicOptions;

typedef struct SCreateTopicStmt {
  ENodeType        type;
  char             topicName[TSDB_TOPIC_NAME_LEN];
  char             subDbName[TSDB_DB_NAME_LEN];
  char             subSTbName[TSDB_TABLE_NAME_LEN];
  bool             ignoreExists;
  int8_t           withMeta;
  SNode*           pQuery;
  SNode*           pWhere;
  bool             reload;
  SCqTopicOptions* pCqOptions;
  char*            pQuerySql;
} SCreateTopicStmt;

typedef struct SDropTopicStmt {
  ENodeType type;
  char      topicName[TSDB_TOPIC_NAME_LEN];
  bool      ignoreNotExists;
  bool      force;
} SDropTopicStmt;

typedef struct SDropCGroupStmt {
  ENodeType type;
  char      topicName[TSDB_TOPIC_NAME_LEN];
  char      cgroup[TSDB_CGROUP_LEN];
  bool      ignoreNotExists;
  bool      force;
} SDropCGroupStmt;

typedef struct SSeekTopicStmt {
  ENodeType type;
  char      topicName[TSDB_TOPIC_NAME_LEN];
  SNode*    pTime;
} SSeekTopicStmt;

typedef struct SAlterClusterStmt {
  ENodeType type;
  char      config[TSDB_DNODE_CONFIG_LEN];
  char      value[TSDB_CLUSTER_VALUE_LEN];
} SAlterClusterStmt;

typedef struct SAlterLocalStmt {
  ENodeType type;
  char      config[TSDB_DNODE_CONFIG_LEN];
  char      value[TSDB_DNODE_VALUE_LEN];
} SAlterLocalStmt;

typedef struct SSetTimezoneStmt {
  ENodeType type;
  char      timezone[TD_TIMEZONE_LEN];
} SSetTimezoneStmt;

typedef struct SSetFirstDayOfWeekStmt {
  ENodeType type;
  int8_t    firstDayOfWeek;
} SSetFirstDayOfWeekStmt;

typedef struct SAlterEncryptKeyStmt {
  ENodeType type;
  int8_t    keyType;  // 0: SVR_KEY, 1: DB_KEY
  char      newKey[ENCRYPT_KEY_LEN + 1];
} SAlterEncryptKeyStmt;

typedef struct SAlterKeyExpirationStmt {
  ENodeType type;
  int32_t   days;
  char      strategy[ENCRYPT_KEY_EXPIRE_STRATEGY_LEN + 1];
} SAlterKeyExpirationStmt;

typedef struct SShowValidateVirtualTable {
  ENodeType type;
  char      dbName[TSDB_DB_NAME_LEN];
  char      tableName[TSDB_TABLE_NAME_LEN];

  void* pDbCfg;  // SDbCfgInfo

  void* pTableCfg;  // STableCfg
  int8_t superTable;
  SNode* pLikePattern;  // NULL when LIKE not specified; matched against virtual_col_name
} SShowValidateVirtualTable;

#define DESCRIBE_STREAM_RESULT_COLS 6
extern const SSchema describeStreamResultSchema[DESCRIBE_STREAM_RESULT_COLS];

typedef struct SDescribeStreamStmt {
  ENodeType  type;
  SNode*     pCreate;
  SNodeList* pResultCols;
} SDescribeStreamStmt;

typedef struct SDescribeStmt {
  ENodeType   type;
  char        dbName[TSDB_DB_NAME_LEN];
  char        tableName[TSDB_TABLE_NAME_LEN];
  STableMeta* pMeta;
  // External source path fields  -  mirrors SRealTableNode.numPathSegments / extSeg.
  // Set when the DESCRIBE target uses a multi-segment external path (src.tbl or src.db.schema.tbl).
  int8_t      numPathSegments;                      // 0/1 = local; 2 = src.tbl; 3 = src.mid0.tbl; 4 = src.mid0.mid1.tbl
  char        extSeg[3][TSDB_EXT_SOURCE_NAME_LEN];  // [0]=source name; [1]=mid0 (db or schema); [2]=mid1 (schema; 4-seg only)
} SDescribeStmt;

typedef struct SResetQueryCacheStmt {
  ENodeType type;
  bool      forExtSource;
  char      sourceName[TSDB_EXT_SOURCE_NAME_LEN];
} SResetQueryCacheStmt;

typedef struct SKillStmt {
  ENodeType type;
  int32_t   targetId;
  bool      force;
} SKillStmt;

typedef struct SKillBackupStmt {
  ENodeType type;
  int64_t   targetId;  // backup id
} SKillBackupStmt;

typedef struct SKillTransStmt {
  ENodeType type;
  int64_t   targetId;
} SKillTransStmt;

typedef struct SKillQueryStmt {
  ENodeType type;
  char      queryId[TSDB_QUERY_ID_LEN];
} SKillQueryStmt;

typedef struct SStreamNotifyOptions {
  ENodeType  type;
  SNodeList* pAddrUrls;
  SNode*     pWhere;
  int64_t    eventType;
  int64_t    notifyType;
  // NOTIFY_PERSIST clause. hasNotifyPersist is set whenever the clause is written, hasNotifyDb
  // distinguishes a bare clause (rejected when translating) from one carrying a database name.
  bool       hasNotifyPersist;
  bool       hasNotifyDb;
  char       notifyDb[TSDB_DB_NAME_LEN];
} SStreamNotifyOptions;

typedef struct SStreamSqlSpan {
  int32_t begin;  // inclusive byte offset in SParseContext.pSql
  int32_t end;    // exclusive byte offset in SParseContext.pSql
} SStreamSqlSpan;

typedef struct SStreamCreateTimeInfo {
  // pNonConfigOptionSpans and timezone are owned; do not shallow-copy this struct.
  bool              hasTimezone;
  bool              hasFirstDayOfWeek;
  SStreamSqlSpan    timezoneValue;           // {-1, -1} when absent
  SStreamSqlSpan    firstDayOfWeekValue;     // {-1, -1} when absent
  SStreamSqlSpan    streamOptions;           // {-1, -1} when absent
  int32_t           streamOptionsInsertPos;  // -1 when streamOptions is present
  SArray*           pNonConfigOptionSpans;   // owned SArray<SStreamSqlSpan>
  SStreamTimeConfig config;
  timezone_t        timezone;  // owned timezone handle
} SStreamCreateTimeInfo;

typedef struct SCreateStreamStmt {
  ENodeType              type;
  char       streamDbName[TSDB_DB_NAME_LEN];
  char       streamName[TSDB_TABLE_NAME_LEN];
  char       targetDbName[TSDB_DB_NAME_LEN];
  char       targetTabName[TSDB_TABLE_NAME_LEN];
  bool       ignoreExists;
  SNode*     pTrigger;  // SStreamTriggerNode
  SNode*     pQuery;
  SNode*     pSubtable;
  SNodeList* pTags;  // SStreamTagDefNode
  SNodeList* pCols;  // SColumnDefNode
  SStreamCreateTimeInfo* pTimeInfo;
  int8_t     nodelayCreateSubtable;  // 1 = create sub-tables at stream create; 0 = default
} SCreateStreamStmt;

typedef struct SDropStreamStmt {
  ENodeType  type;
  bool       ignoreNotExists;
  SNodeList* pStreamList;  // list of SStreamNode for batch drop
} SDropStreamStmt;

typedef struct SReloadStreamStmt {
  ENodeType type;
  char      dbName[TSDB_DB_NAME_LEN];
  char      streamName[TSDB_STREAM_NAME_LEN];
} SReloadStreamStmt;

typedef struct SPauseStreamStmt {
  ENodeType type;
  char      streamDbName[TSDB_DB_NAME_LEN];
  char      streamName[TSDB_TABLE_NAME_LEN];
  bool      ignoreNotExists;
} SPauseStreamStmt;

typedef struct SResumeStreamStmt {
  ENodeType type;
  char      streamDbName[TSDB_DB_NAME_LEN];
  char      streamName[TSDB_TABLE_NAME_LEN];
  bool      ignoreNotExists;
  bool      ignoreUntreated;
} SResumeStreamStmt;

typedef struct SRecalcStreamStmt {
  ENodeType type;
  char      streamDbName[TSDB_DB_NAME_LEN];
  char      streamName[TSDB_TABLE_NAME_LEN];
  SNode*    pRange;
  bool      notifyHistory;
} SRecalcStreamStmt;

typedef struct SCreateFunctionStmt {
  ENodeType type;
  bool      orReplace;
  bool      ignoreExists;
  char      funcName[TSDB_FUNC_NAME_LEN];
  bool      isAgg;
  char      libraryPath[PATH_MAX];
  SDataType outputDt;
  int32_t   bufSize;
  int8_t    language;
} SCreateFunctionStmt;

typedef struct SDropFunctionStmt {
  ENodeType type;
  char      funcName[TSDB_FUNC_NAME_LEN];
  bool      ignoreNotExists;
} SDropFunctionStmt;

typedef struct SCreateViewStmt {
  ENodeType        type;
  char             dbName[TSDB_DB_NAME_LEN];
  char             viewName[TSDB_VIEW_NAME_LEN];
  char*            pQuerySql;
  bool             orReplace;
  SNode*           pQuery;
  SCMCreateViewReq createReq;
} SCreateViewStmt;

typedef struct SDropViewStmt {
  ENodeType type;
  char      dbName[TSDB_DB_NAME_LEN];
  char      viewName[TSDB_VIEW_NAME_LEN];
  bool      ignoreNotExists;
  bool      hasPrivilege;
} SDropViewStmt;

typedef struct SGrantStmt {
  ENodeType type;
  int8_t    optrType;                    // privilege/role/...
  char      principal[TSDB_ROLE_LEN];    // user or role name
  char      objName[TSDB_OBJ_NAME_LEN];  // db or topic
  char      tabName[TSDB_TABLE_NAME_LEN];
  union {
    SPrivSetArgs privileges;
    char         roleName[TSDB_ROLE_LEN];
  };
  SNode* pCond;
} SGrantStmt;

typedef SGrantStmt SRevokeStmt;

typedef struct SBalanceVgroupStmt {
  ENodeType type;
} SBalanceVgroupStmt;

typedef struct SFlushMnodeStmt {
  ENodeType type;
} SFlushMnodeStmt;

typedef struct SAssignLeaderStmt {
  ENodeType type;
} SAssignLeaderStmt;

typedef struct SBalanceVgroupLeaderStmt {
  ENodeType type;
  int32_t   vgId;
  char      dbName[TSDB_DB_NAME_LEN];
  // true when the statement carried the FORCE keyword; consumed by the balance-leader mnode handler.
  bool force;
} SBalanceVgroupLeaderStmt;

typedef struct SSetVgroupKeepVersionStmt {
  ENodeType type;
  int32_t   vgId;
  int64_t   keepVersion;
} SSetVgroupKeepVersionStmt;

typedef struct STrimDbWalStmt {
  ENodeType type;
  char      dbName[TSDB_DB_FNAME_LEN];
} STrimDbWalStmt;

typedef struct SMergeVgroupStmt {
  ENodeType type;
  int32_t   vgId1;
  int32_t   vgId2;
} SMergeVgroupStmt;

typedef struct SRedistributeVgroupStmt {
  ENodeType  type;
  int32_t    vgId;
  int32_t    dnodeId1;
  int32_t    dnodeId2;
  int32_t    dnodeId3;
  SNodeList* pDnodes;
} SRedistributeVgroupStmt;

typedef struct SSplitVgroupStmt {
  ENodeType type;
  int32_t   vgId;
  bool      force;
} SSplitVgroupStmt;

typedef struct SCloseVnodeStmt {
  ENodeType type;
  int32_t   vgId;
  int32_t   dnodeId;
} SCloseVnodeStmt;

typedef struct SOpenVnodeStmt {
  ENodeType type;
  int32_t   vgId;
  int32_t   dnodeId;
} SOpenVnodeStmt;

typedef struct STSMAOptions {
  ENodeType  type;
  SNodeList* pFuncs;
  SNodeList* pCols;
  SNode*     pInterval;
  uint8_t    tsPrecision;
  bool       recursiveTsma;  // true if create recursive tsma
} STSMAOptions;

typedef struct SCreateTSMAStmt {
  ENodeType     type;
  bool          ignoreExists;
  char          tsmaName[TSDB_TABLE_NAME_LEN];
  char          dbName[TSDB_DB_NAME_LEN];
  char          tableName[TSDB_TABLE_NAME_LEN];  // base tb name or base tsma name
  char          originalTbName[TSDB_TABLE_NAME_LEN];
  STSMAOptions* pOptions;
  uint8_t       precision;
} SCreateTSMAStmt;

typedef struct SDropTSMAStmt {
  ENodeType type;
  bool      ignoreNotExists;
  char      dbName[TSDB_DB_NAME_LEN];
  char      tsmaName[TSDB_TABLE_NAME_LEN];
} SDropTSMAStmt;

typedef struct SCreateRsmaStmt {
  ENodeType  type;
  bool       ignoreExists;
  char       rsmaName[TSDB_TABLE_NAME_LEN];
  char       dbName[TSDB_DB_NAME_LEN];
  char       tableName[TSDB_TABLE_NAME_LEN];
  SNodeList* pFuncs;
  SNodeList* pIntervals;
} SCreateRsmaStmt;

typedef struct SDropRsmaStmt {
  ENodeType type;
  bool      ignoreNotExists;
  char      dbName[TSDB_DB_NAME_LEN];
  char      rsmaName[TSDB_TABLE_NAME_LEN];
} SDropRsmaStmt;

typedef struct SAlterRsmaStmt {
  ENodeType  type;
  char       dbName[TSDB_DB_NAME_LEN];
  char       rsmaName[TSDB_TABLE_NAME_LEN];
  bool       ignoreNotExists;
  int8_t     alterType;
  SNodeList* pFuncs;
} SAlterRsmaStmt;

// ============== Federated query: external source DDL AST nodes ==============

// CREATE EXTERNAL SOURCE [IF NOT EXISTS] name TYPE <type> HOST <host> PORT <port>
//   USER <user> PASSWORD <password> [DATABASE <db>] [SCHEMA <schema>] [OPTIONS (...)]
typedef struct SCreateExtSourceStmt {
  ENodeType  type;         // QUERY_NODE_CREATE_EXT_SOURCE_STMT
  char       sourceName[TSDB_EXT_SOURCE_NAME_LEN];
  int8_t     sourceType;   // EExtSourceType
  char       host[TSDB_EXT_SOURCE_HOST_LEN];
  int32_t    port;
  char       user[TSDB_EXT_SOURCE_USER_LEN];
  char       password[TSDB_EXT_SOURCE_PASSWORD_LEN];
  char       database[TSDB_EXT_SOURCE_DATABASE_LEN];
  char       schemaName[TSDB_EXT_SOURCE_SCHEMA_LEN];
  SNodeList* pOptions;     // list of SExtOptionNode (key-value option pairs)
  bool       ignoreExists;
} SCreateExtSourceStmt;

// ALTER EXTERNAL SOURCE [IF EXISTS] name SET key=value [, key=value ...]
typedef enum EExtCapControlAction {
  EXT_CAP_ACTION_NONE = 0,
  EXT_CAP_ACTION_ENABLE,
  EXT_CAP_ACTION_DISABLE,
} EExtCapControlAction;
typedef struct SAlterExtSourceStmt {
  ENodeType  type;           // QUERY_NODE_ALTER_EXT_SOURCE_STMT
  char       sourceName[TSDB_EXT_SOURCE_NAME_LEN];
  SNodeList* pAlterItems;    // list of SExtAlterClauseNode (one per SET clause, comma-separated)
  int8_t     capAction;      // EExtCapControlAction, non-zero for local capability control
  int8_t     capKind;        // EExtCapDemoteKind for local capability control
  char       capValue[TSDB_FUNC_NAME_LEN];
  bool       ignoreNotExists;
} SAlterExtSourceStmt;

// DROP EXTERNAL SOURCE [IF EXISTS] name
typedef struct SDropExtSourceStmt {
  ENodeType type;          // QUERY_NODE_DROP_EXT_SOURCE_STMT
  char      sourceName[TSDB_EXT_SOURCE_NAME_LEN];
  bool      ignoreNotExists;
} SDropExtSourceStmt;

// REFRESH EXTERNAL SOURCE name
typedef struct SRefreshExtSourceStmt {
  ENodeType type;          // QUERY_NODE_REFRESH_EXT_SOURCE_STMT
  char      sourceName[TSDB_EXT_SOURCE_NAME_LEN];
} SRefreshExtSourceStmt;

// SHOW EXTERNAL SOURCES
typedef struct SShowExtSourcesStmt {
  ENodeType type;          // QUERY_NODE_SHOW_EXT_SOURCES_STMT
} SShowExtSourcesStmt;

// DESCRIBE EXTERNAL SOURCE name
// Fields below are populated during rewriteDescribeExtSource (translation phase)
// and consumed by execDescribeExtSource (LOCAL command execution).
typedef struct SDescribeExtSourceStmt {
  ENodeType type;          // QUERY_NODE_DESCRIBE_EXT_SOURCE_STMT
  char      sourceName[TSDB_EXT_SOURCE_NAME_LEN];
  // Populated by rewriteDescribeExtSource: heap-allocated SExtSourceInfo copy.
  // Freed in nodesDestroyNode (QUERY_NODE_DESCRIBE_EXT_SOURCE_STMT case).
  void*     pExtSrcInfo;   // SExtSourceInfo*  -  taosMemoryMalloc'd, not in node chunk
} SDescribeExtSourceStmt;

// SHOW EXTERNAL SOURCE <name> CAPABILITY
// Populated by rewriteShowExtSourceCapability: heap-allocated SExtSourceCapability copy.
// Freed in nodesDestroyNode (QUERY_NODE_SHOW_EXT_SOURCE_CAPABILITY_STMT case).
typedef struct SShowExtSourceCapabilityStmt {
  ENodeType type;           // QUERY_NODE_SHOW_EXT_SOURCE_CAPABILITY_STMT
  char      sourceName[TSDB_EXT_SOURCE_NAME_LEN];
  void*     pExtCapability; // SExtSourceCapability* - taosMemoryMalloc'd, not in node chunk
} SShowExtSourceCapabilityStmt;
// Alter clause type for ALTER EXTERNAL SOURCE SET ...
typedef enum EExtAlterType {
  EXT_ALTER_HOST     = 1,
  EXT_ALTER_PORT     = 2,
  EXT_ALTER_USER     = 3,
  EXT_ALTER_PASSWORD = 4,
  EXT_ALTER_DATABASE = 5,
  EXT_ALTER_SCHEMA   = 6,
  EXT_ALTER_OPTIONS  = 7,
} EExtAlterType;

// Single key=value option for OPTIONS(...) or ALTER SET clause
typedef struct SExtOptionNode {
  ENodeType type;          // QUERY_NODE_EXT_OPTION
  char      key[TSDB_EXT_SOURCE_OPTION_KEY_LEN];
  char      value[TSDB_EXT_SOURCE_OPTION_VALUE_LEN];  // single option value (e.g. schema name, path)
} SExtOptionNode;

// One clause in ALTER EXTERNAL SOURCE SET ... (discriminated union on alterType):
//   - EXT_ALTER_HOST/PORT/USER/PASSWORD/DATABASE/SCHEMA: uses `value`, pOptions is NULL
//   - EXT_ALTER_OPTIONS: uses `pOptions` (list of SExtOptionNode), value is unused
typedef struct SExtAlterClauseNode {
  ENodeType     type;          // QUERY_NODE_EXT_ALTER_CLAUSE
  EExtAlterType alterType;     // discriminator: which field to alter
  char          value[TSDB_EXT_SOURCE_HOST_LEN];  // structured field value (host is longest at 257)
  SNodeList*    pOptions;      // OPTIONS key-value list; only set when alterType == EXT_ALTER_OPTIONS
} SExtAlterClauseNode;

// ============== end of federated query DDL AST nodes ==============

#ifdef __cplusplus
}
#endif

#endif /*_TD_CMD_NODES_H_*/
