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

#ifndef TDENGINE_CLIENTSTMT2_H
#define TDENGINE_CLIENTSTMT2_H

#ifdef __cplusplus
extern "C" {
#endif
#include "catalog.h"
#include "clientWlr.h"
/*
typedef enum {
STMT_TYPE_INSERT = 1,
STMT_TYPE_MULTI_INSERT,
STMT_TYPE_QUERY,
} STMT_TYPE;

typedef enum {
STMT_INIT = 1,
STMT_PREPARE,
STMT_SETTBNAME,
STMT_SETTAGS,
STMT_FETCH_FIELDS,
STMT_BIND,
STMT_BIND_COL,
STMT_ADD_BATCH,
STMT_EXECUTE,
STMT_MAX,
} STMT_STATUS;

#define STMT_TABLE_COLS_NUM 1000

typedef struct SStmtTableCache {
STableDataCxt *pDataCtx;
void          *boundTags;
} SStmtTableCache;

typedef struct SStmtQueryResInfo {
TAOS_FIELD *fields;
TAOS_FIELD *userFields;
uint32_t    numOfCols;
int32_t     precision;
} SStmtQueryResInfo;

typedef struct SStmtBindInfo {
bool     needParse;
bool     inExecCache;
uint64_t tbUid;
uint64_t tbSuid;
int32_t  tbVgId;
int32_t  sBindRowNum;
int32_t  sBindLastIdx;
int8_t   tbType;
bool     tagsCached;
void    *boundTags;
char     tbName[TSDB_TABLE_FNAME_LEN];
char     tbFName[TSDB_TABLE_FNAME_LEN];
char     stbFName[TSDB_TABLE_FNAME_LEN];
SName    sname;

char     statbName[TSDB_TABLE_FNAME_LEN];
} SStmtBindInfo;

typedef struct SStmtAsyncParam {
STableColsData *pTbData;
void*           pStmt;
} SStmtAsyncParam;

typedef struct SStmtExecInfo {
int32_t        affectedRows;
SRequestObj   *pRequest;
SHashObj      *pBlockHash;
STableDataCxt *pCurrBlock;
SSubmitTbData *pCurrTbData;
} SStmtExecInfo;
*/
typedef struct SStmt2LiteralCtx {
  tsem_t   sem;

  int32_t  code;

  uint8_t  sem_valid:1;       // sem valid or not
  uint8_t  prepared:1;        // literal statement prepared by stmt2 or not
  uint8_t  executing:1;       // literal statement executing by stmt2 or not
  uint8_t  executed:1;        // literal statement executed by stmt2 or not
  uint8_t  has_result_set:1;  // literal statement generates result set or not
} SStmt2LiteralCtx;

typedef struct SStmt2ExecResult {
  int32_t code;
  bool    valid;
  char    msg[TSDB_ERROR_MSG_LEN];
} SStmt2ExecResult;

typedef struct {
  bool              stbInterlaceMode;
  STMT_TYPE         type;
  STMT_STATUS       status;
  uint64_t          suid;
  uint64_t          runTimes;
  SHashObj         *pTableCache;  // SHash<SStmtTableCache>
  SQuery           *pQuery;
  bool              reparseAfterExecError;
  char             *sqlStr;
  char             *sqlOriginal;  // Bounded user text when UPDATE is rewritten to INSERT.
  void             *sqlCharsetCxt;  // Encoding of the prepared SQL text.
  int32_t           sqlLen;
  uint8_t          *queryBoundCols;  // Columns bound since the last accepted execution.
  int32_t           queryBoundColCount;
  SArray           *insertTableList;  // Tables needed to refresh reused INSERT metadata.
  SArray           *insertDbList;  // Databases from the parsed INSERT template.
  SArray           *nodeList;
  SStmtQueryResInfo queryRes;
  bool              autoCreateTbl;
  SHashObj         *pVgHash;
  SBindInfo2       *pBindInfo;
  bool              bindRowFormat;
  bool              fixValueTags;
  SVCreateTbReq    *fixValueTbReq;
  int32_t           placeholderOfTags;
  int32_t           placeholderOfCols;
  SStbInterlaceInfo siInfo;
  // Field cache for columnar binding (initialized lazily by column bind)
  int               cachedFieldNum;
  TAOS_FIELD_ALL   *cachedFields;
  bool              cachedIsInsert;
  bool              cachedHasTbnameColumn;
  int               cachedTbnameColIdx;
  SSHashObj        *predicateCols;
} SStmtSQLInfo2;
/*
typedef struct SStmtStatInfo {
int64_t ctgGetTbMetaNum;
int64_t getCacheTbInfo;
int64_t parseSqlNum;
int64_t bindDataNum;
int64_t setTbNameUs;
int64_t bindDataUs1;
int64_t bindDataUs2;
int64_t bindDataUs3;
int64_t bindDataUs4;
int64_t addBatchUs;
int64_t execWaitUs;
int64_t execUseUs;
} SStmtStatInfo;

typedef struct SStmtQNode {
bool                 restoreTbCols;
STableColsData       tblData;
struct SStmtQNode*   next;
} SStmtQNode;

typedef struct SStmtQueue {
bool        stopQueue;
SStmtQNode* head;
SStmtQNode* tail;
uint64_t    qRemainNum;
} SStmtQueue;
*/
typedef struct {
  TAOS_STMT2       *stmt;
  int32_t           col_idx;
  __taos_async_fn_t fp;
  void             *param;
  uint64_t          wlrCallId;
  int64_t           wlrBeginMonoNs;
  uint64_t          wlrStmtId;
  uint16_t          wlrApiType;
  bool              wlrReturnReady;
  bool              is_columnar;  // true for columnar binding, false for row binding
  union {
    TAOS_STMT2_BINDV         *bindv;         // row binding (when is_columnar=false)
    TAOS_STMT2_COLUMN_BINDV *column_bindv;   // columnar binding (when is_columnar=true)
  };
} ThreadArgs;

typedef struct AsyncBindParam {
  TdThreadMutex mutex;
  TdThreadCond  waitCond;
  int32_t       asyncBindNum;
  bool          bindInProgress;  // Protected by mutex; excludes the user callback.
} AsyncBindParam;

typedef struct {
  STscObj          *taos;
  SCatalog         *pCatalog;
  int32_t           affectedRows;
  uint32_t          seqId;
  uint32_t          seqIds[STMT_MAX];
  bool              bindThreadInUse;
  bool              bindQueueInited;
  bool              asyncBindParamInited;
  TdThread          bindThread;
  TAOS_STMT2_OPTION options;
  bool              stbInterlaceMode;
  SStmtQueue        queue;

  SStmtSQLInfo2 sql;
  SStmtExecInfo exec;
  SStmtBindInfo bInfo;

  char            *db;
  int64_t          reqid;
  int32_t          errCode;
  SStmt2ExecResult lastExec;  // Retained after request cleanup for taos_stmt2_error().
  tsem_t           asyncExecSem;
  bool             asyncExecSemInited;
  bool             execSemWaited;
  AsyncBindParam   asyncBindParam;
  bool             asyncResultAvailable;
  bool             queryBound;  // Current request has a successful binding not yet consumed by exec.
  bool             insertBatchPending;  // Report each bound batch once, including background bind failures.
  SStmtStatInfo    stat;
  SArray   *pVgDataBlocksForRetry;  // SArray<SVgDataBlocks*> saved serialized data for NEED_CLIENT_HANDLE_ERROR retry
  SHashObj *pRetryTagHash;          // table name -> deep-copied tag binds used only by TABLE_NOT_EXIST retry

  char                      msgBuf[128];
  SStmt2LiteralCtx          ctx;
  uint8_t                   literal:1;
  // Workload recorder: logical statement identity, minted at init. STMT1 and STMT2
  // share one ID space so a session's statement IDs stay unique regardless of which
  // API produced them (DS 6.9).
  uint64_t wlrStmtId;
  uint64_t wlrExecCallId;
  int64_t  wlrExecBeginMonoNs;
  uint16_t wlrExecApiType;
  bool invalidateSchemaCache;  // Discard stale bindings after a schema retry completes.
} STscStmt2;
/*
extern char *gStmtStatusStr[];

#define STMT_LOG_SEQ(n)                                                                 \
do {                                                                                  \
  (pStmt)->seqId++;                                                                   \
  (pStmt)->seqIds[n]++;                                                               \
  STMT_DLOG("the %dth:%d %s", (pStmt)->seqIds[n], (pStmt)->seqId, gStmtStatusStr[n]); \
} while (0)

#define STMT_STATUS_NE(S) (pStmt->sql.status != STMT_##S)
#define STMT_STATUS_EQ(S) (pStmt->sql.status == STMT_##S)

#define STMT_ERR_RET(c)               \
do {                                \
  int32_t _code = c;                \
  if (_code != TSDB_CODE_SUCCESS) { \
    terrno = _code;                 \
    pStmt->errCode = _code;         \
    return _code;                   \
  }                                 \
} while (0)
#define STMT_RET(c)                   \
do {                                \
  int32_t _code = c;                \
  if (_code != TSDB_CODE_SUCCESS) { \
    terrno = _code;                 \
    pStmt->errCode = _code;         \
  }                                 \
  return _code;                     \
} while (0)
#define STMT_ERR_JRET(c)             \
do {                               \
  code = c;                        \
  if (code != TSDB_CODE_SUCCESS) { \
    terrno = code;                 \
    pStmt->errCode = code;         \
    goto _return;                  \
  }                                \
} while (0)
#define STMT_ERRI_JRET(c)            \
do {                               \
  code = c;                        \
  if (code != TSDB_CODE_SUCCESS) { \
    terrno = code;                 \
    goto _return;                  \
  }                                \
} while (0)

*/
#define LEGAL_INSERT(type) ((type) == QUERY_NODE_VNODE_MODIFY_STMT || (type) == QUERY_NODE_INSERT_STMT)
#define LEGAL_SELECT(type) ((type) == QUERY_NODE_SELECT_STMT || (type) == QUERY_NODE_SET_OPERATOR)

#define STMT2_FLOG(param, ...) qFatal("stmt2:%p, " param, pStmt, __VA_ARGS__)
#define STMT2_ELOG(param, ...) qError("stmt2:%p, " param, pStmt, __VA_ARGS__)
#define STMT2_DLOG(param, ...) qDebug("stmt2:%p, " param, pStmt, __VA_ARGS__)
#define STMT2_WLOG(param, ...)  qWarn("stmt2:%p, " param, pStmt, __VA_ARGS__)
#define STMT2_ILOG(param, ...)  qInfo("stmt2:%p, " param, pStmt, __VA_ARGS__)
#define STMT2_TLOG(param, ...)  qTrace("stmt2:%p, " param, pStmt, __VA_ARGS__)

#define STMT2_ELOG_E(param) qError("stmt2:%p, " param, pStmt)
#define STMT2_DLOG_E(param) qDebug("stmt2:%p, " param, pStmt)
#define STMT2_WLOG_E(param)  qWarn("stmt2:%p, " param, pStmt)
#define STMT2_ILOG_E(param)  qInfo("stmt2:%p, " param, pStmt)
#define STMT2_TLOG_E(param)  qTrace("stmt2:%p, " param, pStmt)

extern char *gStmt2StatusStr[];

#define STMT2_LOG_SEQ(n)                                                                            \
  do {                                                                                              \
    (pStmt)->seqId++;                                                                               \
    (pStmt)->seqIds[n]++;                                                                           \
    STMT2_TLOG("switch status %dth:%d %s", (pStmt)->seqIds[n], (pStmt)->seqId, gStmt2StatusStr[n]); \
  } while (0)

TAOS_STMT2 *stmtInit2(STscObj *taos, TAOS_STMT2_OPTION *pOptions);
int         stmtClose2(TAOS_STMT2 *stmt);
int32_t     stmt2WaitForExecCompletion(TAOS_STMT2 *stmt);
int         stmtExec2(TAOS_STMT2 *stmt, int *affected_rows, const SWorkloadCallToken *wlrToken);
int         stmtPrepare2(TAOS_STMT2 *stmt, const char *sql, unsigned long length);
int         stmtBindLiteral2(TAOS_STMT2 *stmt);
int         stmtSetTbName2(TAOS_STMT2 *stmt, const char *tbName);
int         stmtSetTbTags2(TAOS_STMT2 *stmt, TAOS_STMT2_BIND *tags, SVCreateTbReq **pCreateTbReq);
int         stmtCheckTags2(TAOS_STMT2 *stmt, SVCreateTbReq **pCreateTbReq);
bool        stmt2TableExistsInCache(TAOS_STMT2 *stmt);
int         stmt2CacheRetryTags(TAOS_STMT2 *stmt, TAOS_STMT2_BIND *tags, bool fixedTags);
int         stmtBindBatch2(TAOS_STMT2 *stmt, TAOS_STMT2_BIND *bind, int32_t colIdx, SVCreateTbReq *pCreateTbReq);
int         stmtGetStbColFields2(TAOS_STMT2 *stmt, int *nums, TAOS_FIELD_ALL **fields);
int         stmtEnsureColumnFieldCache2(TAOS_STMT2 *stmt);
int         stmtGetParamNum2(TAOS_STMT2 *stmt, int *nums);
bool        stmt2IsInsert(TAOS_STMT2 *stmt);
bool        stmt2IsSelect(TAOS_STMT2 *stmt);
TAOS_RES   *stmtUseResult2(TAOS_STMT2 *stmt);
const char *stmt2Errstr(TAOS_STMT2 *stmt);
int         stmt2AsyncBind(TAOS_STMT2 *stmt, TAOS_STMT2_BINDV *bindv, int32_t col_idx, __taos_async_fn_t fp, void *param);
int         stmtAsyncBindThreadFunc(void *args);
/* Internal non-instrumented bind entries implemented beside the public wrappers in clientMain.c. */
int         stmt2BindParamImpl(TAOS_STMT2 *stmt, TAOS_STMT2_BINDV *bindv, int32_t col_idx);
int         stmt2BindParamColumnImpl(TAOS_STMT2 *stmt, TAOS_STMT2_COLUMN_BINDV *bindv);
void        stmtBuildErrorMsg(STscStmt2 *pStmt, const char *msg);
int32_t     stmtBuildErrorMsgWithCode(STscStmt2 *pStmt, const char *msg, int32_t errorCode);


int         stmtIsLiteral(TAOS_STMT2 *stmt);
void        stmtLiteralCallback(void *param, TAOS_RES *res, int32_t code);

#ifdef __cplusplus
}
#endif

#endif  // TDENGINE_CLIENTSTMT2_H
