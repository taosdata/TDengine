/*
 * Copyright (c) 2024 TAOS Data, Inc. <jhtao@taosdata.com>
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

#include "clientInt.h"
#include "clientLog.h"
#include "clientWlr.h"
#include "taoserror.h"
#include "tdef.h"
#include "tglobal.h"
#include "clientStmt.h"
#include "clientStmt2.h"
#include "cmdnodes.h"
#include "querynodes.h"
#include "tencode.h"
#include "tmsg.h"
#include "tname.h"
#include "trow.h"

#define STMT_ASYNC_BIND_QUEUE_CAPACITY 256
#define STMT_DEQUEUE_SPIN_ROUNDS       10

static int32_t stmtRefreshNormalTableBlock(STscStmt2* pStmt, STableDataCxt* pBlock, STableMeta* pTableMeta,
                                           const char* tbName, bool updateBindInfo);
static bool stmtTableSchemaMatches(const STableMeta* pOldMeta, const STableMeta* pNewMeta);
static void stmtClearExecResult2(STscStmt2* pStmt);
static int32_t stmtInvalidateSchemaCache(STscStmt2* pStmt);
static void stmtStopBindThread(STscStmt2* pStmt);
static int32_t stmtResetStbInterlaceCache(STscStmt2* pStmt);

static void stmt2WlrExecDone(STscStmt2 *pStmt, int32_t code, TAOS_RES *res) {
  SRequestObj *request = res != NULL && TD_RES_QUERY(res) ? (SRequestObj *)res : NULL;
  uint64_t callId = request != NULL ? request->wlrStmtExecCallId : 0;
  if (callId == 0) callId = pStmt->wlrExecCallId;
  if (callId == 0) return;

  SWorkloadCallToken token = {0};
  token.callId = callId;
  token.beginMonoNs = request != NULL && request->wlrStmtExecCallId != 0
                          ? request->wlrStmtExecBeginMonoNs
                          : pStmt->wlrExecBeginMonoNs;
  token.apiType = request != NULL && request->wlrStmtExecCallId != 0
                      ? request->wlrStmtExecApiType
                      : pStmt->wlrExecApiType;
  token.recorded = true;

  SWorkloadDoneArgs done = {0};
  done.code = code;
  done.logicalStmtId = pStmt->wlrStmtId;
  if (res != NULL && TD_RES_QUERY(res)) {
    SRequestObj *request = (SRequestObj *)res;
    if (request->wlrResultId == 0) request->wlrResultId = wlrNextResultId();
    done.logicalResultId = request->wlrResultId;
  }
  done.affectedRows = pStmt->exec.affectedRows;
  wlrAsyncDone(&token, &done);
  if (request != NULL && request->wlrStmtExecCallId == callId) request->wlrStmtExecCallId = 0;
  if (pStmt->wlrExecCallId == callId) pStmt->wlrExecCallId = 0;
}

static uint64_t stmt2WlrExecCallId(const STscStmt2 *pStmt, const TAOS_RES *res) {
  const SRequestObj *request = res != NULL && TD_RES_QUERY(res) ? (const SRequestObj *)res : NULL;
  return request != NULL && request->wlrStmtExecCallId != 0 ? request->wlrStmtExecCallId : pStmt->wlrExecCallId;
}

static void stmt2WlrInstallLiteralExecToken(STscStmt2 *pStmt, const SWorkloadCallToken *token) {
  if (pStmt->options.asyncExecFn == NULL || token == NULL || !token->recorded) return;
  pStmt->wlrExecCallId = token->callId;
  pStmt->wlrExecBeginMonoNs = token->beginMonoNs;
  pStmt->wlrExecApiType = token->apiType;
}

static void stmt2WlrInstallRequestExecToken(SRequestObj *request, const SWorkloadCallToken *token) {
  if (request == NULL || token == NULL || !token->recorded) return;
  request->wlrStmtExecCallId = token->callId;
  request->wlrStmtExecBeginMonoNs = token->beginMonoNs;
  request->wlrStmtExecApiType = token->apiType;
}

typedef struct SStmt2RetryTags {
  bool            fixedTags;
  int32_t         numOfTags;
  TAOS_STMT2_BIND binds[];
} SStmt2RetryTags;

static void stmtDestroyRetryTags(SStmt2RetryTags* pTags) {
  taosMemoryFree(pTags);
}

static void stmtFreeRetryTags(void* value) {
  SStmt2RetryTags* pTags = *(SStmt2RetryTags**)value;
  stmtDestroyRetryTags(pTags);
}

static void stmtClearRetryTags(STscStmt2* pStmt) {
  if (pStmt->pRetryTagHash != NULL) {
    taosHashClear(pStmt->pRetryTagHash);
  }
}

char* gStmt2StatusStr[] = {"unknown",     "init", "prepare", "settbname", "settags",
                           "fetchFields", "bind", "bindCol", "addBatch",  "exec"};

#define SET_ERR(fmt, ...) do {                                                 \
  char       *sbuf = pStmt->msgBuf;                                            \
  size_t      nlen = sizeof(pStmt->msgBuf);                                    \
  if (pStmt->exec.pRequest) {                                                  \
    sbuf = pStmt->exec.pRequest->msgBuf;                                       \
    nlen = pStmt->exec.pRequest->msgBufLen;                                    \
  }                                                                            \
  (void)snprintf(sbuf, nlen, "%s[%d]%s():" fmt "",                             \
      __FILE__, __LINE__, __func__, ##__VA_ARGS__);                            \
} while (0)

static inline void
stmt2LiteralCtxReset(SStmt2LiteralCtx *ctx) {
  ctx->code = 0;
  ctx->prepared       = 0;
  ctx->executing      = 0;
  ctx->executed       = 0;
  ctx->has_result_set = 0;
}

static inline void
stmt2LiteralCtxRelease(SStmt2LiteralCtx *ctx) {
  stmt2LiteralCtxReset(ctx);
  if (ctx->sem_valid) {
    tsem_destroy(&ctx->sem);
    ctx->sem_valid = 0;
  }
}

static inline int
stmt2LiteralCtxInit(SStmt2LiteralCtx *ctx) {
  if (ctx->sem_valid) return 0;
  if (tsem_init(&ctx->sem, 0, 0)) return -1;
  ctx->sem_valid = 1;
  return 0;
}

static inline int
stmt2LiteralCtxIsValid(SStmt2LiteralCtx *ctx) {
  return ctx && ctx->sem_valid;
}

int stmtIsLiteral(TAOS_STMT2 *stmt) {
  STscStmt2* pStmt = (STscStmt2*)stmt;
  return pStmt && pStmt->literal;
}



/* Free any existing siInfo.dbname and replace with a heap copy of src.
 * src may be NULL or empty  -  in either case dbname is left NULL. */
static int32_t stmtDupSiInfoDbname(SStbInterlaceInfo* pSi, const char* src) {
  taosMemoryFreeClear(pSi->dbname);
  if (src != NULL && src[0] != '\0') {
    pSi->dbname = taosStrdup(src);
    if (pSi->dbname == NULL) {
      return terrno;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static FORCE_INLINE int32_t stmtAllocQNodeFromBuf(STableBufInfo* pTblBuf, void** pBuf) {
  if (pTblBuf->buffOffset < pTblBuf->buffSize) {
    *pBuf = (char*)pTblBuf->pCurBuff + pTblBuf->buffOffset;
    pTblBuf->buffOffset += pTblBuf->buffUnit;
  } else if (pTblBuf->buffIdx < taosArrayGetSize(pTblBuf->pBufList)) {
    pTblBuf->pCurBuff = taosArrayGetP(pTblBuf->pBufList, pTblBuf->buffIdx++);
    if (NULL == pTblBuf->pCurBuff) {
      return TAOS_GET_TERRNO(TSDB_CODE_OUT_OF_MEMORY);
    }
    *pBuf = pTblBuf->pCurBuff;
    pTblBuf->buffOffset = pTblBuf->buffUnit;
  } else {
    void* buff = taosMemoryMalloc(pTblBuf->buffSize);
    if (NULL == buff) {
      return terrno;
    }

    if (taosArrayPush(pTblBuf->pBufList, &buff) == NULL) {
      taosMemoryFree(buff);
      return terrno;
    }

    pTblBuf->buffIdx++;
    pTblBuf->pCurBuff = buff;
    *pBuf = buff;
    pTblBuf->buffOffset = pTblBuf->buffUnit;
  }

  return TSDB_CODE_SUCCESS;
}

static bool stmtDequeue(STscStmt2* pStmt, SStmtQNode** param) {
  int i = 0;
  while (0 == atomic_load_64((int64_t*)&pStmt->queue.qRemainNum)) {
    if (atomic_load_8((int8_t*)&pStmt->queue.stopQueue)) {
      return false;
    }
    if (i < STMT_DEQUEUE_SPIN_ROUNDS) {
      taosUsleep(1);
      i++;
    } else {
      (void)taosThreadMutexLock(&pStmt->queue.mutex);
      if (atomic_load_8((int8_t*)&pStmt->queue.stopQueue)) {
        (void)taosThreadMutexUnlock(&pStmt->queue.mutex);
        return false;
      }
      if (0 == atomic_load_64((int64_t*)&pStmt->queue.qRemainNum)) {
        (void)taosThreadCondWait(&pStmt->queue.waitCond, &pStmt->queue.mutex);
      }
      (void)taosThreadMutexUnlock(&pStmt->queue.mutex);
    }
  }

  if (atomic_load_8((int8_t*)&pStmt->queue.stopQueue) &&
      0 == atomic_load_64((int64_t*)&pStmt->queue.qRemainNum)) {
    return false;
  }

  (void)taosThreadMutexLock(&pStmt->queue.mutex);
  if (pStmt->queue.head == pStmt->queue.tail) {
    atomic_store_64((int64_t*)&pStmt->queue.qRemainNum, 0);
    (void)taosThreadMutexUnlock(&pStmt->queue.mutex);
    STMT2_ELOG_E("interlace queue is empty, cannot dequeue");
    return false;
  }

  SStmtQNode* node = pStmt->queue.head->next;
  pStmt->queue.head->next = node->next;
  if (pStmt->queue.tail == node) {
    pStmt->queue.tail = pStmt->queue.head;
  }
  node->next = NULL;
  *param = node;

  int64_t remain = atomic_sub_fetch_64((int64_t*)&pStmt->queue.qRemainNum, 1);
  if (remain == STMT_ASYNC_BIND_QUEUE_CAPACITY - 1) {
    (void)taosThreadCondSignal(&pStmt->queue.waitCond);
  }
  (void)taosThreadMutexUnlock(&pStmt->queue.mutex);

  STMT2_TLOG("dequeue success, node:%p, remainNum:%" PRId64, node, remain);

  return true;
}

static int32_t stmtEnqueue(STscStmt2* pStmt, SStmtQNode* param) {
  if (param == NULL) {
    STMT2_ELOG_E("enqueue param is NULL");
    return TSDB_CODE_INVALID_PARA;
  }

  param->next = NULL;

  int64_t waitStartUs = taosGetTimestampUs();
  int32_t code = taosThreadMutexLock(&pStmt->queue.mutex);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  while (!atomic_load_8((int8_t*)&pStmt->queue.stopQueue) &&
         atomic_load_64((int64_t*)&pStmt->queue.qRemainNum) >= STMT_ASYNC_BIND_QUEUE_CAPACITY) {
    (void)taosThreadCondWait(&pStmt->queue.waitCond, &pStmt->queue.mutex);
  }
  if (atomic_load_8((int8_t*)&pStmt->queue.stopQueue)) {
    (void)taosThreadMutexUnlock(&pStmt->queue.mutex);
    STMT2_ELOG_E("stmt bind thread is stopped, cannot enqueue");
    return TSDB_CODE_TSC_STMT_API_ERROR;
  }

  pStmt->queue.tail->next = param;
  pStmt->queue.tail = param;
  pStmt->stat.bindDataNum++;
  if (param->restoreTbCols) {
    atomic_store_8((int8_t*)&pStmt->sql.siInfo.tableColsReady, false);
  }

  param->enqueueUs = taosGetTimestampUs();
  pStmt->stat.asyncBackpressureUs += param->enqueueUs - waitStartUs;
  int64_t remain = atomic_add_fetch_64((int64_t*)&pStmt->queue.qRemainNum, 1);
  if (remain > pStmt->stat.asyncQueueHighWater) {
    pStmt->stat.asyncQueueHighWater = remain;
  }
  if (remain == 1) {
    (void)taosThreadCondSignal(&(pStmt->queue.waitCond));
  }

  (void)taosThreadMutexUnlock(&pStmt->queue.mutex);

  STMT2_TLOG("enqueue param:%p, remainNum:%" PRId64 ", restoreTbCols:%d", param, remain, param->restoreTbCols);
  return TSDB_CODE_SUCCESS;
}

static int32_t stmtCreateRequest(STscStmt2* pStmt) {
  int32_t      code = 0;
  SRequestObj* request = NULL;

  if (pStmt->exec.pRequest == NULL) {
    pStmt->queryBound = false;
    code = buildStmtRequest(pStmt->taos->id, pStmt->sql.sqlStr, pStmt->sql.sqlLen, pStmt->sql.sqlOriginal,
                            &request, pStmt->reqid);
    if (code != TSDB_CODE_SUCCESS) return code;
    if (pStmt->reqid != 0) ++pStmt->reqid;
    request->type = RES_TYPE__QUERY;
    request->syncQuery = true;
    request->stmtBindVersion = 2;
    request->sqlCharsetCxt = pStmt->sql.sqlCharsetCxt;
    if (pStmt->db != NULL) {
      taosMemoryFreeClear(request->pDb);
      request->pDb = taosStrdup(pStmt->db);
      if (request->pDb == NULL) {
        code = terrno;
        goto _error;
      }
    }
    if (pStmt->sql.insertDbList != NULL) {
      request->dbList = taosArrayDup(pStmt->sql.insertDbList, NULL);
      if (request->dbList == NULL) {
        code = terrno;
        goto _error;
      }
    }
    if (pStmt->sql.insertTableList != NULL) {
      request->tableList = taosArrayDup(pStmt->sql.insertTableList, NULL);
      if (request->tableList == NULL) {
        code = terrno;
        goto _error;
      }
    }
    pStmt->exec.pRequest = request;
    STMT2_DLOG("create request:0x%" PRIx64 ", QID:0x%" PRIx64, request->self,
               request->requestId);
  }

  return code;
_error:
  destroyRequest(request);
  return code;
}

static int32_t stmtSwitchStatus(STscStmt2* pStmt, STMT_STATUS newStatus) {
  int32_t code = 0;

  if (newStatus >= STMT_INIT && newStatus < STMT_MAX) {
    STMT2_LOG_SEQ(newStatus);
  }

  if (pStmt->errCode && newStatus != STMT_PREPARE) {
    STMT2_ELOG("stmt already failed with err:%s, please use stmt prepare", tstrerror(pStmt->errCode));
    return pStmt->errCode;
  }

  switch (newStatus) {
    case STMT_PREPARE:
      pStmt->errCode = 0;
      stmtClearExecResult2(pStmt);
      pStmt->sql.reparseAfterExecError = false;
      break;
    case STMT_SETTBNAME:
      if (STMT_STATUS_EQ(INIT)) {
        code = TSDB_CODE_TSC_STMT_API_ERROR;
      }
      if (!pStmt->sql.stbInterlaceMode && (STMT_STATUS_EQ(BIND) || STMT_STATUS_EQ(BIND_COL))) {
        code = TSDB_CODE_TSC_STMT_API_ERROR;
      }
      break;
    case STMT_SETTAGS:
      if (STMT_STATUS_EQ(INIT)) {
        code = TSDB_CODE_TSC_STMT_API_ERROR;
      }
      break;
    case STMT_FETCH_FIELDS:
      if (STMT_STATUS_EQ(INIT)) {
        code = TSDB_CODE_TSC_STMT_API_ERROR;
      }
      break;
    case STMT_BIND:
      if (STMT_STATUS_EQ(INIT) || STMT_STATUS_EQ(BIND_COL)) {
        code = TSDB_CODE_TSC_STMT_API_ERROR;
      }
      /*
            if ((pStmt->sql.type == STMT_TYPE_MULTI_INSERT) && ()) {
              code = TSDB_CODE_TSC_STMT_API_ERROR;
            }
      */
      break;
    case STMT_BIND_COL:
      if (STMT_STATUS_EQ(INIT) || STMT_STATUS_EQ(BIND)) {
        code = TSDB_CODE_TSC_STMT_API_ERROR;
      }
      break;
    case STMT_ADD_BATCH:
      if (STMT_STATUS_NE(BIND) && STMT_STATUS_NE(BIND_COL) && STMT_STATUS_NE(FETCH_FIELDS)) {
        code = TSDB_CODE_TSC_STMT_API_ERROR;
      }
      break;
    case STMT_EXECUTE:
      if (STMT_TYPE_QUERY == pStmt->sql.type) {
        if (STMT_STATUS_NE(ADD_BATCH) && STMT_STATUS_NE(FETCH_FIELDS) && STMT_STATUS_NE(BIND) &&
            STMT_STATUS_NE(BIND_COL)) {
          code = TSDB_CODE_TSC_STMT_API_ERROR;
        }
      } else {
        if (STMT_STATUS_NE(ADD_BATCH) && STMT_STATUS_NE(FETCH_FIELDS)) {
          code = TSDB_CODE_TSC_STMT_API_ERROR;
        }
      }
      break;
    default:
      code = TSDB_CODE_APP_ERROR;
      break;
  }

  STMT_ERR_RET(code);

  pStmt->sql.status = newStatus;

  return TSDB_CODE_SUCCESS;
}

static int32_t stmtGetTbName(TAOS_STMT2* stmt, char** tbName) {
  STscStmt2* pStmt = (STscStmt2*)stmt;

  pStmt->sql.type = STMT_TYPE_MULTI_INSERT;

  if ('\0' == pStmt->bInfo.tbName[0]) {
    tscWarn("no table name set, OK if it is a stmt get fields");
    STMT_ERR_RET(TSDB_CODE_TSC_STMT_TBNAME_ERROR);
  }

  *tbName = pStmt->bInfo.tbName;

  return TSDB_CODE_SUCCESS;
}

static int32_t stmtUpdateBindInfo(TAOS_STMT2* stmt, STableMeta* pTableMeta, void* tags, SSHashObj** cols, SName* tbName,
                                  const char* sTableName, bool autoCreateTbl, int8_t tbNameFlag) {
  STscStmt2* pStmt = (STscStmt2*)stmt;
  char       tbFName[TSDB_TABLE_FNAME_LEN];
  int32_t    code = tNameExtractFullName(tbName, tbFName);
  if (code != 0) {
    return code;
  }

  if ((tags != NULL && ((SBoundColInfo*)tags)->numOfCols == 0) || !autoCreateTbl) {
    pStmt->sql.autoCreateTbl = false;
  }

  (void)memcpy(&pStmt->bInfo.sname, tbName, sizeof(*tbName));
  tstrncpy(pStmt->bInfo.tbFName, tbFName, sizeof(pStmt->bInfo.tbFName));
  pStmt->bInfo.tbFName[sizeof(pStmt->bInfo.tbFName) - 1] = 0;

  pStmt->bInfo.tbUid = autoCreateTbl ? 0 : pTableMeta->uid;
  pStmt->bInfo.tbSuid = pTableMeta->suid;
  pStmt->bInfo.tbVgId = pTableMeta->vgId;
  pStmt->bInfo.tbType = pTableMeta->tableType;

  if (!pStmt->bInfo.tagsCached) {
    qDestroyBoundColInfo(pStmt->bInfo.boundTags);
    taosMemoryFreeClear(pStmt->bInfo.boundTags);
  }

  // transfer ownership of cols to stmt
  if (cols) {
    pStmt->bInfo.fixedValueCols = *cols;
    *cols = NULL;
  }

  pStmt->bInfo.boundTags = tags;
  pStmt->bInfo.tagsCached = false;
  pStmt->bInfo.tbNameFlag = tbNameFlag;
  tstrncpy(pStmt->bInfo.stbFName, sTableName, sizeof(pStmt->bInfo.stbFName));

  if (pTableMeta->tableType != TSDB_CHILD_TABLE && pTableMeta->tableType != TSDB_SUPER_TABLE) {
    pStmt->sql.stbInterlaceMode = false;
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t stmtUpdateExecInfo(TAOS_STMT2* stmt, SHashObj* pVgHash, SHashObj* pBlockHash) {
  STscStmt2* pStmt = (STscStmt2*)stmt;

  pStmt->sql.pVgHash = pVgHash;
  pStmt->exec.pBlockHash = pBlockHash;

  return TSDB_CODE_SUCCESS;
}

static int32_t stmtUpdateInfo(TAOS_STMT2* stmt, STableMeta* pTableMeta, void* tags, SSHashObj** cols, SName* tbName,
                              bool autoCreateTbl, SHashObj* pVgHash, SHashObj* pBlockHash, const char* sTableName,
                              uint8_t tbNameFlag) {
  STscStmt2* pStmt = (STscStmt2*)stmt;

  STMT_ERR_RET(stmtUpdateBindInfo(stmt, pTableMeta, tags, cols, tbName, sTableName, autoCreateTbl, tbNameFlag));
  STMT_ERR_RET(stmtUpdateExecInfo(stmt, pVgHash, pBlockHash));

  pStmt->sql.autoCreateTbl = autoCreateTbl;

  return TSDB_CODE_SUCCESS;
}

static int32_t stmtGetExecInfo(TAOS_STMT2* stmt, SHashObj** pVgHash, SHashObj** pBlockHash) {
  STscStmt2* pStmt = (STscStmt2*)stmt;

  *pVgHash = pStmt->sql.pVgHash;
  pStmt->sql.pVgHash = NULL;

  *pBlockHash = pStmt->exec.pBlockHash;
  pStmt->exec.pBlockHash = NULL;

  return TSDB_CODE_SUCCESS;
}

static int32_t stmtParseSql(STscStmt2* pStmt) {
  pStmt->exec.pCurrBlock = NULL;
  if (pStmt->sql.reparseAfterExecError && pStmt->sql.type == STMT_TYPE_QUERY && pStmt->sql.pQuery != NULL) {
    qDestroyQuery(pStmt->sql.pQuery);
    pStmt->sql.pQuery = NULL;
    pStmt->sql.siInfo.pQuery = NULL;
  }

  SStmtCallback stmtCb = {
      .pStmt = pStmt,
      .getTbNameFn = stmtGetTbName,
      .setInfoFn = stmtUpdateInfo,
      .getExecInfoFn = stmtGetExecInfo,
  };

  STMT_ERR_RET(stmtCreateRequest(pStmt));
  pStmt->exec.pRequest->stmtBindVersion = 2;

  pStmt->stat.parseSqlNum++;

  STMT2_DLOG("start to parse, QID:0x%" PRIx64, pStmt->exec.pRequest->requestId);
  STMT_ERR_RET(parseSql(pStmt->exec.pRequest, false, &pStmt->sql.pQuery, &stmtCb));

  if (pStmt->sql.pQuery->pRoot && LEGAL_INSERT(nodeType(pStmt->sql.pQuery->pRoot))) {
    SArray* dbList = taosArrayDup(pStmt->exec.pRequest->dbList, NULL);
    if (pStmt->exec.pRequest->dbList != NULL && dbList == NULL) return terrno;
    SArray* tableList = taosArrayDup(pStmt->exec.pRequest->tableList, NULL);
    if (pStmt->exec.pRequest->tableList != NULL && tableList == NULL) {
      taosArrayDestroy(dbList);
      return terrno;
    }
    taosArrayDestroy(pStmt->sql.insertDbList);
    taosArrayDestroy(pStmt->sql.insertTableList);
    pStmt->sql.insertDbList = dbList;
    pStmt->sql.insertTableList = tableList;
  }

  pStmt->sql.siInfo.pQuery = pStmt->sql.pQuery;

  pStmt->bInfo.needParse = false;

  if (pStmt->sql.type == 0) {
    if (pStmt->sql.pQuery->pRoot && LEGAL_INSERT(nodeType(pStmt->sql.pQuery->pRoot))) {
      pStmt->sql.type = STMT_TYPE_INSERT;
      pStmt->sql.stbInterlaceMode = false;
    } else if (pStmt->sql.pQuery->pPrepareRoot && LEGAL_SELECT(nodeType(pStmt->sql.pQuery->pPrepareRoot))) {
      pStmt->sql.type = STMT_TYPE_QUERY;
      pStmt->sql.stbInterlaceMode = false;

      return TSDB_CODE_SUCCESS;
    } else {
      STMT2_ELOG_E("only support select or insert sql");
      if (pStmt->exec.pRequest->msgBuf) {
        tstrncpy(pStmt->exec.pRequest->msgBuf, "stmt only support select or insert", pStmt->exec.pRequest->msgBufLen);
      }
      return TSDB_CODE_PAR_SYNTAX_ERROR;
    }
  } else if (pStmt->sql.type == STMT_TYPE_QUERY) {
    pStmt->sql.stbInterlaceMode = false;
    return TSDB_CODE_SUCCESS;
  } else if (pStmt->sql.type == STMT_TYPE_INSERT) {
    pStmt->sql.stbInterlaceMode = false;
  }

  STableDataCxt** pSrc =
      (STableDataCxt**)taosHashGet(pStmt->exec.pBlockHash, pStmt->bInfo.tbFName, strlen(pStmt->bInfo.tbFName));
  if (NULL == pSrc || NULL == *pSrc) {
    STMT2_ELOG("fail to get exec.pBlockHash, maybe parse failed, tbFName:%s", pStmt->bInfo.tbFName);
    STMT_ERR_RET(TSDB_CODE_TSC_STMT_CACHE_ERROR);
  }

  STableDataCxt* pTableCtx = *pSrc;
  if (pStmt->sql.stbInterlaceMode && pTableCtx->pData->pCreateTbReq && (pStmt->bInfo.tbNameFlag & USING_CLAUSE) == 0) {
    STMT2_TLOG("destroy pCreateTbReq for no-using insert, tbFName:%s", pStmt->bInfo.tbFName);
    tdDestroySVCreateTbReq(pTableCtx->pData->pCreateTbReq);
    taosMemoryFreeClear(pTableCtx->pData->pCreateTbReq);
    pTableCtx->pData->pCreateTbReq = NULL;
  }
  // if (pStmt->sql.stbInterlaceMode) {
  //   int16_t lastIdx = -1;

  //   for (int32_t i = 0; i < pTableCtx->boundColsInfo.numOfBound; ++i) {
  //     if (pTableCtx->boundColsInfo.pColIndex[i] < lastIdx) {
  //       pStmt->sql.stbInterlaceMode = false;
  //       break;
  //     }

  //     lastIdx = pTableCtx->boundColsInfo.pColIndex[i];
  //   }
  // }

  if (NULL == pStmt->sql.pBindInfo) {
    pStmt->sql.pBindInfo = taosMemoryMalloc(pTableCtx->boundColsInfo.numOfBound * sizeof(*pStmt->sql.pBindInfo));
    if (NULL == pStmt->sql.pBindInfo) {
      STMT2_ELOG_E("fail to malloc pBindInfo");
      return terrno;
    }
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t stmtPrintBindv(TAOS_STMT2* stmt, TAOS_STMT2_BIND* bindv, int32_t col_idx, bool isTags) {
  STscStmt2* pStmt = (STscStmt2*)stmt;
  int32_t    count = 0;
  int32_t    code = 0;

  if (bindv == NULL) {
    STMT2_TLOG("bindv is NULL, col_idx:%d, isTags:%d", col_idx, isTags);
    return TSDB_CODE_SUCCESS;
  }

  if (col_idx >= 0) {
    count = 1;
    STMT2_TLOG("single col bind, col_idx:%d", col_idx);
  } else {
    if (STMT_TYPE_INSERT == pStmt->sql.type || STMT_TYPE_MULTI_INSERT == pStmt->sql.type ||
        (pStmt->sql.type == 0 && stmt2IsInsert(stmt))) {
      if (pStmt->sql.placeholderOfTags == 0 && pStmt->sql.placeholderOfCols == 0) {
        code = stmtGetStbColFields2(pStmt, NULL, NULL);
        if (code != TSDB_CODE_SUCCESS) {
          return code;
        }
      }
      if (isTags) {
        count = pStmt->sql.placeholderOfTags;
        STMT2_TLOG("print tags bindv, cols:%d", count);
      } else {
        count = pStmt->sql.placeholderOfCols;
        STMT2_TLOG("print cols bindv, cols:%d", count);
      }
    } else if (STMT_TYPE_QUERY == pStmt->sql.type || (pStmt->sql.type == 0 && stmt2IsSelect(stmt))) {
      count = taosArrayGetSize(pStmt->sql.pQuery->pPlaceholderValues);
      STMT2_TLOG("print query bindv, cols:%d", count);
    }
  }

  if (code != TSDB_CODE_SUCCESS) {
    STMT2_ELOG("failed to get param count, code:%d", code);
    return code;
  }

  for (int i = 0; i < count; i++) {
    int32_t type = bindv[i].buffer_type;
    int32_t num = bindv[i].num;
    char*   current_buf = (char*)bindv[i].buffer;

    for (int j = 0; j < num; j++) {
      char    buf[256] = {0};
      int32_t len = 0;
      bool    isNull = (bindv[i].is_null && bindv[i].is_null[j]);

      if (IS_VAR_DATA_TYPE(type) && bindv[i].length) {
        len = bindv[i].length[j];
      } else {
        len = tDataTypes[type].bytes;
      }

      if (isNull) {
        snprintf(buf, sizeof(buf), "NULL");
      } else {
        if (current_buf == NULL) {
          snprintf(buf, sizeof(buf), "NULL(Buf)");
        } else {
          switch (type) {
            case TSDB_DATA_TYPE_BOOL:
              snprintf(buf, sizeof(buf), "%d", *(int8_t*)current_buf);
              break;
            case TSDB_DATA_TYPE_TINYINT:
              snprintf(buf, sizeof(buf), "%d", *(int8_t*)current_buf);
              break;
            case TSDB_DATA_TYPE_SMALLINT:
              snprintf(buf, sizeof(buf), "%d", *(int16_t*)current_buf);
              break;
            case TSDB_DATA_TYPE_INT:
              snprintf(buf, sizeof(buf), "%d", *(int32_t*)current_buf);
              break;
            case TSDB_DATA_TYPE_BIGINT:
              snprintf(buf, sizeof(buf), "%" PRId64, *(int64_t*)current_buf);
              break;
            case TSDB_DATA_TYPE_FLOAT:
              snprintf(buf, sizeof(buf), "%f", *(float*)current_buf);
              break;
            case TSDB_DATA_TYPE_DOUBLE:
              snprintf(buf, sizeof(buf), "%f", *(double*)current_buf);
              break;
            case TSDB_DATA_TYPE_BINARY:
            case TSDB_DATA_TYPE_NCHAR:
            case TSDB_DATA_TYPE_GEOMETRY:
            case TSDB_DATA_TYPE_VARBINARY:
              snprintf(buf, sizeof(buf), "len:%d, val:%.*s", len, len, current_buf);
              break;
            case TSDB_DATA_TYPE_TIMESTAMP:
              snprintf(buf, sizeof(buf), "%" PRId64, *(int64_t*)current_buf);
              break;
            case TSDB_DATA_TYPE_UTINYINT:
              snprintf(buf, sizeof(buf), "%u", *(uint8_t*)current_buf);
              break;
            case TSDB_DATA_TYPE_USMALLINT:
              snprintf(buf, sizeof(buf), "%u", *(uint16_t*)current_buf);
              break;
            case TSDB_DATA_TYPE_UINT:
              snprintf(buf, sizeof(buf), "%u", *(uint32_t*)current_buf);
              break;
            case TSDB_DATA_TYPE_UBIGINT:
              snprintf(buf, sizeof(buf), "%" PRIu64, *(uint64_t*)current_buf);
              break;
            default:
              snprintf(buf, sizeof(buf), "UnknownType:%d", type);
              break;
          }
        }
      }

      STMT2_TLOG("bindv[%d] row[%d]: type:%s, val:%s", i, j, tDataTypes[type].name, buf);

      if (!isNull && current_buf) {
        current_buf += len;
      }
    }
  }

  return TSDB_CODE_SUCCESS;
}

static void resetRequest(STscStmt2* pStmt) {
  pStmt->queryBound = false;
  if (pStmt->exec.pRequest) {
    taos_free_result(pStmt->exec.pRequest);
    pStmt->exec.pRequest = NULL;
  }
  pStmt->asyncResultAvailable = false;
}

// Soft-reset for retry: keep the same SRequestObj (and therefore its tableList/dbList/pDb,
// which refreshMeta needs) and only clear the per-execution state set by the previous launch.
// Mirrors restartAsyncQuery + destroyCtxInRequest in clientMain.c.
static void stmtSoftResetRequestForRetry(STscStmt2* pStmt) {
  SRequestObj* pReq = pStmt->exec.pRequest;
  if (pReq == NULL) {
    return;
  }

  destroyCtxInRequest(pReq);

  pReq->code = 0;
  pReq->body.resInfo.numOfRows = 0;
  if (pReq->msgBuf != NULL) {
    pReq->msgBuf[0] = '\0';
  }

  pStmt->asyncResultAvailable = false;
}

static int32_t stmtCleanBindInfo(STscStmt2* pStmt) {
  pStmt->bInfo.tbUid = 0;
  pStmt->bInfo.tbVgId = -1;
  pStmt->bInfo.tbType = 0;
  pStmt->bInfo.needParse = true;
  pStmt->bInfo.inExecCache = false;

  pStmt->bInfo.tbName[0] = 0;
  pStmt->bInfo.tbFName[0] = 0;
  if (!pStmt->bInfo.tagsCached) {
    qDestroyBoundColInfo(pStmt->bInfo.boundTags);
    taosMemoryFreeClear(pStmt->bInfo.boundTags);
    pStmt->bInfo.boundTags = NULL;
  }

  if (!pStmt->bInfo.boundColsCached) {
    tSimpleHashCleanup(pStmt->bInfo.fixedValueCols);
    pStmt->bInfo.fixedValueCols = NULL;
  }

  if (!pStmt->sql.autoCreateTbl) {
    pStmt->bInfo.stbFName[0] = 0;
    pStmt->bInfo.tbSuid = 0;
  }

  STMT2_TLOG("finish clean bind info, tagsCached:%d, autoCreateTbl:%d", pStmt->bInfo.tagsCached,
             pStmt->sql.autoCreateTbl);

  return TSDB_CODE_SUCCESS;
}

static void stmtFreeTableBlkList(STableColsData* pTb) {
  (void)qResetStmtColumns(pTb->aCol, true);
  taosArrayDestroy(pTb->aCol);
}

static void stmtResetQueueTableBuf(STableBufInfo* pTblBuf, SStmtQueue* pQueue) {
  pTblBuf->pCurBuff = taosArrayGetP(pTblBuf->pBufList, 0);
  if (NULL == pTblBuf->pCurBuff) {
    tscError("QInfo:%p, fail to get buffer from list", pTblBuf);
    return;
  }
  pTblBuf->buffIdx = 1;
  pTblBuf->buffOffset = sizeof(*pQueue->head);

  pQueue->head = pQueue->tail = pTblBuf->pCurBuff;
  pQueue->qRemainNum = 0;
  pQueue->head->next = NULL;
}

static int32_t stmtCleanExecInfo(STscStmt2* pStmt, bool keepTable, bool deepClean) {
  stmtClearRetryTags(pStmt);
  if (pStmt->sql.stbInterlaceMode) {
    if (deepClean) {
      bool currBlockInHash = false;
      void* pIter = taosHashIterate(pStmt->exec.pBlockHash, NULL);
      while (pIter) {
        STableDataCxt* pBlock = *(STableDataCxt**)pIter;
        if (pBlock != NULL && pBlock == pStmt->exec.pCurrBlock) {
          currBlockInHash = true;
          taosMemoryFreeClear(pBlock->boundColsInfo.pColIndex);
          if (pBlock->pData != NULL) {
            tdDestroySVCreateTbReq(pBlock->pData->pCreateTbReq);
            taosMemoryFreeClear(pBlock->pData->pCreateTbReq);
            taosMemoryFreeClear(pBlock->pData);
          }
        }
        qDestroyStmtDataBlock(pBlock);
        pIter = taosHashIterate(pStmt->exec.pBlockHash, pIter);
      }
      taosHashCleanup(pStmt->exec.pBlockHash);
      pStmt->exec.pBlockHash = NULL;

      if (!currBlockInHash && NULL != pStmt->exec.pCurrBlock) {
        taosMemoryFreeClear(pStmt->exec.pCurrBlock->boundColsInfo.pColIndex);
        if (pStmt->exec.pCurrBlock->pData != NULL) {
          tdDestroySVCreateTbReq(pStmt->exec.pCurrBlock->pData->pCreateTbReq);
          taosMemoryFreeClear(pStmt->exec.pCurrBlock->pData->pCreateTbReq);
          taosMemoryFreeClear(pStmt->exec.pCurrBlock->pData);
        }
        qDestroyStmtDataBlock(pStmt->exec.pCurrBlock);
      }
      pStmt->exec.pCurrBlock = NULL;
      resetRequest(pStmt);
    } else {
      pStmt->sql.siInfo.pTableColsIdx = 0;
      stmtResetQueueTableBuf(&pStmt->sql.siInfo.tbBuf, &pStmt->queue);
      tSimpleHashClear(pStmt->sql.siInfo.pTableRowDataHash);
    }
    if (NULL != pStmt->exec.pRequest) {
      pStmt->exec.pRequest->body.resInfo.numOfRows = 0;
    }
  } else {
    if (STMT_TYPE_QUERY != pStmt->sql.type || deepClean) {
      resetRequest(pStmt);
    }

    size_t keyLen = 0;
    void*  pIter = taosHashIterate(pStmt->exec.pBlockHash, NULL);
    while (pIter) {
      STableDataCxt* pBlocks = *(STableDataCxt**)pIter;
      char*          key = taosHashGetKey(pIter, &keyLen);
      STableMeta*    pMeta = qGetTableMetaInDataBlock(pBlocks);

      if (keepTable && pBlocks == pStmt->exec.pCurrBlock) {
        TSWAP(pBlocks->pData, pStmt->exec.pCurrTbData);
        STMT_ERR_RET(qResetStmtDataBlock(pBlocks, false));

        /* After TSWAP, for row-format data the retained pData's
         * aRowP is a shallow copy aliasing the original.  When
         * pCurrTbData is destroyed next cycle those pointers
         * dangle.  Break the alias by clearing aRowP.
         * For column-format data, qResetStmtDataBlock already
         * zeroes nVal on each aCol entry and aRowP is unused,
         * so the stale entry is harmlessly skipped by
         * insMergeTableDataCxt's nVal<=0 check. */
        if (!(pBlocks->pData->flags & SUBMIT_REQ_COLUMN_DATA_FORMAT)) {
          if (pBlocks->pData->aRowP) {
            taosArrayClear(pBlocks->pData->aRowP);
          }
        }

        pIter = taosHashIterate(pStmt->exec.pBlockHash, pIter);
        continue;
      }

      qDestroyStmtDataBlock(pBlocks);
      STMT_ERR_RET(taosHashRemove(pStmt->exec.pBlockHash, key, keyLen));

      pIter = taosHashIterate(pStmt->exec.pBlockHash, pIter);
    }

    if (keepTable) {
      STMT2_TLOG("finish clean exec info, stbInterlaceMode:%d, keepTable:%d, deepClean:%d", pStmt->sql.stbInterlaceMode,
                 keepTable, deepClean);
      return TSDB_CODE_SUCCESS;
    }

    pStmt->exec.pCurrBlock = NULL;
    taosHashCleanup(pStmt->exec.pBlockHash);
    pStmt->exec.pBlockHash = NULL;

    tDestroySubmitTbData(pStmt->exec.pCurrTbData, TSDB_MSG_FLG_ENCODE);
    taosMemoryFreeClear(pStmt->exec.pCurrTbData);
  }

  STMT_ERR_RET(stmtCleanBindInfo(pStmt));
  STMT2_TLOG("finish clean exec info, stbInterlaceMode:%d, keepTable:%d, deepClean:%d", pStmt->sql.stbInterlaceMode,
             keepTable, deepClean);

  return TSDB_CODE_SUCCESS;
}

static void stmtFreeSingleVgDataBlock(void* p) {
  SVgDataBlocks* pVg = *(SVgDataBlocks**)p;
  if (pVg) {
    taosMemoryFree(pVg->pData);
    taosMemoryFree(pVg);
  }
}

static void stmtClearExecResult2(STscStmt2* pStmt) {
  pStmt->lastExec.code = TSDB_CODE_SUCCESS;
  pStmt->lastExec.valid = false;
  pStmt->lastExec.msg[0] = '\0';
}

static bool stmtHasFailedExecResult(const STscStmt2* pStmt) { return pStmt->sql.reparseAfterExecError; }

static bool stmtRequestWasDispatched(const SRequestObj* pRequest) {
  if (pRequest == NULL) {
    return false;
  }
  return pRequest->execDispatched;
}

static void stmtStoreExecResult(STscStmt2* pStmt, int32_t code, const SRequestObj* pRequest) {
  stmtClearExecResult2(pStmt);
  pStmt->lastExec.code = code;
  pStmt->lastExec.valid = true;
  pStmt->sql.reparseAfterExecError = code != TSDB_CODE_SUCCESS;
  if (code == TSDB_CODE_SUCCESS || pRequest == NULL || pRequest->code != code || pRequest->msgBuf == NULL ||
      pRequest->msgBuf[0] == '\0') {
    return;
  }

  tstrncpy(pStmt->lastExec.msg, pRequest->msgBuf, sizeof(pStmt->lastExec.msg));
}

static void stmtStoreExecOutcome(STscStmt2* pStmt, int32_t code, const SRequestObj* pRequest) {
  stmtStoreExecResult(pStmt, code, pRequest);
  if (code != TSDB_CODE_SUCCESS && !stmtRequestWasDispatched(pRequest)) {
    pStmt->sql.reparseAfterExecError = false;
    pStmt->errCode = code;
  }
}

static void stmtDiscardPendingDataBlocks(STscStmt2* pStmt) {
  if (pStmt->sql.pQuery == NULL || pStmt->sql.pQuery->pRoot == NULL ||
      nodeType(pStmt->sql.pQuery->pRoot) != QUERY_NODE_VNODE_MODIFY_STMT) {
    return;
  }

  SVnodeModifyOpStmt* pModif = (SVnodeModifyOpStmt*)pStmt->sql.pQuery->pRoot;
  taosArrayDestroyEx(pModif->pDataBlocks, stmtFreeSingleVgDataBlock);
  pModif->pDataBlocks = NULL;
}

static void stmtFreeVgDataBlocksForRetry(STscStmt2* pStmt) {
  if (pStmt->pVgDataBlocksForRetry) {
    taosArrayDestroyEx(pStmt->pVgDataBlocksForRetry, stmtFreeSingleVgDataBlock);
    pStmt->pVgDataBlocksForRetry = NULL;
  }
}

static void stmtCompleteInsertRequest(SRequestObj* pRequest, int32_t code) {
  pRequest->code = code;
  pRequest->metric.end = taosGetTimestampUs();
#ifdef USE_REPORT
  if (!pRequest->stmtMonitorSnapshotValid) {
    pRequest->stmtMonitorSnapshot = clientGetMonitorParas(pRequest->pTscObj->pAppInfo);
    pRequest->stmtMonitorSnapshotValid = true;
  }
#endif
}

static void stmtReportInsertExec(STscStmt2* pStmt, int32_t execCode) {
  bool pending = pStmt->insertBatchPending;
  pStmt->insertBatchPending = false;
  SRequestObj* pRequest = pStmt->exec.pRequest;
  if (pending && pRequest != NULL &&
      (pStmt->sql.type == STMT_TYPE_INSERT || pStmt->sql.type == STMT_TYPE_MULTI_INSERT)) {
    stmtCompleteInsertRequest(pRequest, execCode);
#ifdef USE_REPORT
    if (pRequest->stmtMonitorSnapshot.tsEnableMonitor) {
      sqlReqLog(pRequest->pTscObj, pRequest->killed, execCode, MONITORSQLTYPEINSERT);
    }
#endif
    pRequest->stmt2InsertReported = true;
    if (pStmt->sql.stbInterlaceMode) {
      clientReportRequestMetrics(pRequest);
    }
  }
}

static int32_t stmtFinalizeExecBatch(STscStmt2* pStmt, int32_t execCode, bool callbackDelivered) {
  while (0 == atomic_load_8((int8_t*)&pStmt->sql.siInfo.tableColsReady)) {
    taosUsleep(1);
  }

  // Hold the request until cleanup's final result is known. Its destructor and
  // the batch counter must observe the same code and monitor configuration.
  bool interlace = pStmt->sql.stbInterlaceMode;
  bool reportInsert = pStmt->insertBatchPending && pStmt->exec.pRequest != NULL &&
                      (pStmt->sql.type == STMT_TYPE_INSERT || pStmt->sql.type == STMT_TYPE_MULTI_INSERT);
  SRequestObj* reportRequest = NULL;
  int64_t reportRows = 0;
  if (reportInsert) {
    reportRequest = acquireRequest(pStmt->exec.pRequest->self);
    if (reportRequest == NULL) return terrno;
    reportRows = reportRequest->body.resInfo.numOfRows;
    stmtCompleteInsertRequest(reportRequest, execCode);
    reportRequest->stmt2InsertReported = true;
  }
  pStmt->insertBatchPending = false;

  int32_t cleanCode = stmtCleanExecInfo(pStmt, execCode == TSDB_CODE_SUCCESS, false);
  if (execCode != TSDB_CODE_SUCCESS) {
    stmtDiscardPendingDataBlocks(pStmt);
    if (pStmt->sql.stbInterlaceMode) {
      // The retained interlace template skips parsing on the next bind, so keep
      // the request's tableList/dbList for subsequent metadata retries.
      // This is a completed batch, so retain its result for eventual slow logging.
      int32_t completedCode = pStmt->exec.pRequest->code;
      stmtSoftResetRequestForRetry(pStmt);
      pStmt->exec.pRequest->code = completedCode;
    }
  }
  stmtFreeVgDataBlocksForRetry(pStmt);
  ++pStmt->sql.runTimes;
  if (cleanCode == TSDB_CODE_SUCCESS && pStmt->invalidateSchemaCache) {
    cleanCode = stmtInvalidateSchemaCache(pStmt);
  }
  if (reportRequest != NULL) {
    int32_t reportCode = !callbackDelivered && cleanCode != TSDB_CODE_SUCCESS ? cleanCode : execCode;
    reportRequest->code = reportCode;
#ifdef USE_REPORT
    if (reportRequest->stmtMonitorSnapshot.tsEnableMonitor) {
      sqlReqLog(reportRequest->pTscObj, reportRequest->killed, reportCode, MONITORSQLTYPEINSERT);
    }
#endif
    if (interlace) {
      // Cleanup clears rows and may replace the interlace template and request.
      // Report the completed batch with its saved rows and final synchronous code.
      reportRequest->body.resInfo.numOfRows = reportRows;
      clientReportRequestMetrics(reportRequest);
      reportRequest->body.resInfo.numOfRows = 0;
    }
    releaseRequest(reportRequest->self);
  }

  if (cleanCode != TSDB_CODE_SUCCESS) {
    stmtStoreExecResult(pStmt, cleanCode, NULL);
    pStmt->sql.reparseAfterExecError = false;
    pStmt->errCode = cleanCode;
    terrno = cleanCode;
    return cleanCode;
  }

  return execCode;
}

static int32_t stmtSaveVgDataBlocksForRetry(STscStmt2* pStmt) {
  stmtFreeVgDataBlocksForRetry(pStmt);

  SVnodeModifyOpStmt* pModif = (SVnodeModifyOpStmt*)pStmt->sql.pQuery->pRoot;
  if (!pModif || !pModif->pDataBlocks || taosArrayGetSize(pModif->pDataBlocks) == 0) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t num = taosArrayGetSize(pModif->pDataBlocks);
  pStmt->pVgDataBlocksForRetry = taosArrayInit(num, POINTER_BYTES);
  if (!pStmt->pVgDataBlocksForRetry) {
    return terrno;
  }

  for (int32_t i = 0; i < num; i++) {
    SVgDataBlocks* pSrc = taosArrayGetP(pModif->pDataBlocks, i);
    SVgDataBlocks* pDst = taosMemoryMalloc(sizeof(SVgDataBlocks));
    if (!pDst) {
      stmtFreeVgDataBlocksForRetry(pStmt);
      return terrno;
    }
    *pDst = *pSrc;
    pDst->pData = taosMemoryMalloc(pSrc->size);
    if (!pDst->pData) {
      taosMemoryFree(pDst);
      stmtFreeVgDataBlocksForRetry(pStmt);
      return terrno;
    }
    (void)memcpy(pDst->pData, pSrc->pData, pSrc->size);
    if (NULL == taosArrayPush(pStmt->pVgDataBlocksForRetry, &pDst)) {
      taosMemoryFree(pDst->pData);
      taosMemoryFree(pDst);
      stmtFreeVgDataBlocksForRetry(pStmt);
      return terrno;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t stmtRestoreVgDataBlocksForRetry(STscStmt2* pStmt) {
  SVnodeModifyOpStmt* pModif = (SVnodeModifyOpStmt*)pStmt->sql.pQuery->pRoot;
  if (!pModif || !pStmt->pVgDataBlocksForRetry) {
    return TSDB_CODE_SUCCESS;
  }
  // The planner owns pDataBlocks after createQueryPlan (via TSWAP); it has already freed
  // the old array. We simply restore a new clone here.
  pModif->pDataBlocks = pStmt->pVgDataBlocksForRetry;
  pStmt->pVgDataBlocksForRetry = NULL;
  return TSDB_CODE_SUCCESS;
}

static STableMeta* stmtCloneTableMetaForRetry(const STableMeta* pSrc) {
  int32_t sz = (int32_t)TABLE_META_FULL_SIZE(pSrc);
  if (sz <= 0) {
    return NULL;
  }
  STableMeta* p = taosMemoryMalloc(sz);
  if (p == NULL) {
    return NULL;
  }
  (void)memcpy(p, pSrc, sz);
  tableMetaResetPointers(p);
  return p;
}

static void stmtFreeUidTableMetaHash(SHashObj* pHash) {
  if (pHash == NULL) {
    return;
  }
  void* pIter = NULL;
  while ((pIter = taosHashIterate(pHash, pIter)) != NULL) {
    STableMeta* pMeta = *(STableMeta**)pIter;
    taosMemoryFree(pMeta);
  }
  taosHashCleanup(pHash);
}

// tRowGet may succeed with a wrong prefix schema but leave VAR column pointers outside the SRow allocation;
// tRowBuild would then memcpy OOB. Require all VAR payloads to lie within [pRow, pRow + pRow->len).
static bool stmtScolValVarPayloadInRow(const SRow* pRow, const SColVal* pCv, int8_t colType) {
  if (!COL_VAL_IS_VALUE(pCv) || !IS_VAR_DATA_TYPE(colType)) {
    return true;
  }
  if (pCv->value.nData == 0) {
    return true;
  }
  if (pCv->value.pData == NULL) {
    return false;
  }
  const uint8_t* rbeg = (const uint8_t*)pRow;
  const uint8_t* rend = rbeg + pRow->len;
  const uint8_t* p = (const uint8_t*)pCv->value.pData;
  return (p >= rbeg) && (p + pCv->value.nData <= rend);
}

// The bound block still owns the schema used to encode this batch. Never infer
// a row layout from the refreshed schema: DROP COLUMN changes value offsets.
static int32_t stmtFindBoundRowSchema(STscStmt2* pStmt, const SSubmitTbData* pTb, uint16_t version,
                                      SHashObj** ppSchemas, STSchema** ppSchema) {
  *ppSchema = NULL;
  if (pStmt->sql.stbInterlaceMode) {
    // Binding info is cleared between batches; the template owns the encoding schema.
    STableDataCxt* block = pStmt->sql.siInfo.pDataCtx;
    if (block != NULL && block->pMeta != NULL && pTb->suid != 0 && pTb->suid == block->pMeta->suid) {
      *ppSchema = pStmt->sql.siInfo.pTSchema;
    }
    return TSDB_CODE_SUCCESS;
  }
  // Build once, only when a row actually needs rebuilding. Entries borrow the
  // per-block encoding schema for the duration of this retry.
  if (*ppSchemas == NULL) {
    *ppSchemas = taosHashInit(64, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_NO_LOCK);
    if (*ppSchemas == NULL) return terrno;
    void* iter = NULL;
    while ((iter = taosHashIterate(pStmt->exec.pBlockHash, iter)) != NULL) {
      STableDataCxt* block = *(STableDataCxt**)iter;
      if (block->pData == NULL || block->pSchema == NULL) continue;
      uint64_t key[2] = {block->pData->uid ? block->pData->uid : block->pData->suid,
                         (uint16_t)block->pSchema->version};
      if (taosHashGet(*ppSchemas, key, sizeof(key)) != NULL) continue;
      int32_t code = taosHashPut(*ppSchemas, key, sizeof(key), &block->pSchema, POINTER_BYTES);
      if (code != TSDB_CODE_SUCCESS) {
        taosHashCancelIterate(pStmt->exec.pBlockHash, iter);
        return code;
      }
    }
  }
  uint64_t key[2] = {pTb->uid ? pTb->uid : pTb->suid, version};
  STSchema** schema = taosHashGet(*ppSchemas, key, sizeof(key));
  if (schema != NULL) *ppSchema = *schema;
  return TSDB_CODE_SUCCESS;
}

static int32_t stmtRebuildOneRowToLatestSchema(SRow* pOldRow, STSchema* pOldSch,
                                               const STableMeta* pMeta, SRow** ppNewRow) {
  if (pOldSch == NULL || (uint16_t)pOldSch->version != pOldRow->sver) {
    return TSDB_CODE_NEED_RETRY;
  }
  STSchema* pNewSch = tBuildTSchema((SSchema*)&pMeta->schema[0], pMeta->tableInfo.numOfColumns, pMeta->sversion);
  if (pNewSch == NULL) return terrno;
  SArray* values = taosArrayInit(pNewSch->numOfCols, sizeof(SColVal));
  if (values == NULL) {
    tDestroyTSchema(pNewSch);
    return terrno;
  }
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t oldIdx = 0;
  for (int32_t i = 0; i < pNewSch->numOfCols; ++i) {
    STColumn* column = &pNewSch->columns[i];
    while (oldIdx < pOldSch->numOfCols && pOldSch->columns[oldIdx].colId < column->colId) ++oldIdx;
    SColVal value = COL_VAL_NONE(column->colId, column->type);
    if (oldIdx < pOldSch->numOfCols && pOldSch->columns[oldIdx].colId == column->colId) {
      if (pOldSch->columns[oldIdx].type != column->type) {
        code = TSDB_CODE_NEED_RETRY;
        break;
      }
      code = tRowGet(pOldRow, pOldSch, oldIdx, &value);
      if (code != TSDB_CODE_SUCCESS) break;
      if (!stmtScolValVarPayloadInRow(pOldRow, &value, column->type)) {
        code = TSDB_CODE_NEED_RETRY;
        break;
      }
    }
    if (taosArrayPush(values, &value) == NULL) {
      code = terrno;
      break;
    }
  }
  if (code == TSDB_CODE_SUCCESS) {
    SRowBuildScanInfo info = {0};
    code = tRowBuild(values, pNewSch, ppNewRow, &info);
  }
  taosArrayDestroy(values);
  tDestroyTSchema(pNewSch);
  return code;
}

static void stmtFreeHeapPatchRowsArray(SArray* aHeapRows) {
  if (aHeapRows == NULL) {
    return;
  }
  int32_t n = (int32_t)taosArrayGetSize(aHeapRows);
  for (int32_t i = 0; i < n; ++i) {
    SRow* p = taosArrayGetP(aHeapRows, i);
    tRowDestroy(p);
  }
  taosArrayDestroy(aHeapRows);
}

// Decode with the binding schema and map stable column IDs into the refreshed schema.
// Heap rows are owned by aHeapRows; decoded rows remain owned by the submit payload.
static int32_t stmtPatchOneSubmitTbDataSchemaVer(STscStmt2* pStmt, SSubmitTbData* pTb,
                                                 SHashObj* pUidMetaHash, SHashObj** ppSchemas, SArray* aHeapRows) {
  // A not-yet-created child has no UID; its USING stable supplies the schema.
  uint64_t key = pTb->uid ? pTb->uid : pTb->suid;
  void* entry = taosHashGet(pUidMetaHash, &key, sizeof(key));
  if (entry == NULL && pTb->suid != 0) {
    entry = taosHashGet(pUidMetaHash, &pTb->suid, sizeof(pTb->suid));
    if (entry != NULL) {
      STableMeta* parent = *(STableMeta**)entry;
      bool sameStable = (parent->tableType == TSDB_SUPER_TABLE && parent->uid == pTb->suid) ||
                        (parent->tableType == TSDB_CHILD_TABLE && parent->suid == pTb->suid);
      if (!sameStable) return TSDB_CODE_NEED_RETRY;
    }
  }
  if (entry == NULL) return TSDB_CODE_SUCCESS;
  STableMeta* meta = *(STableMeta**)entry;
  if (pTb->sver != meta->sversion && pStmt->sql.predicateCols == NULL) {
    pStmt->invalidateSchemaCache = true;
  }
  if (!(pTb->flags & SUBMIT_REQ_COLUMN_DATA_FORMAT)) {
    STSchema* oldSchema = NULL;
    for (int32_t i = 0; i < taosArrayGetSize(pTb->aRowP); ++i) {
      SRow* row = taosArrayGetP(pTb->aRowP, i);
      if (row == NULL || row->sver == (uint16_t)meta->sversion) continue;
      // Blob references require rebuilding the associated blob set as well.
      // Ask the application to rebind rather than relabel an incompatible row.
      if (pTb->pBlobSet != NULL || (row->flag & HAS_BLOB)) return TSDB_CODE_NEED_RETRY;
      int32_t code = TSDB_CODE_SUCCESS;
      if (oldSchema == NULL) {
        code = stmtFindBoundRowSchema(pStmt, pTb, row->sver, ppSchemas, &oldSchema);
        if (code != TSDB_CODE_SUCCESS) return code;
      }
      SRow* rebuilt = NULL;
      code = stmtRebuildOneRowToLatestSchema(row, oldSchema, meta, &rebuilt);
      if (code != TSDB_CODE_SUCCESS) return code;
      if (taosArrayPush(aHeapRows, &rebuilt) == NULL) {
        tRowDestroy(rebuilt);
        return terrno;
      }
      (void)taosArraySet(pTb->aRowP, i, &rebuilt);
    }
  }
  pTb->sver = meta->sversion;
  return TSDB_CODE_SUCCESS;
}

static int32_t stmtBuildUidToTableMetaHash(STscStmt2* pStmt, SRequestObj* pRequest, SHashObj** ppHash) {
  int32_t code = TSDB_CODE_SUCCESS;
  *ppHash = NULL;

  if (NULL == pStmt->pCatalog) {
    code = catalogGetHandle(pStmt->taos->pAppInfo->clusterId, &pStmt->pCatalog);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
  }

  SHashObj* pHash =
      taosHashInit(64, taosGetDefaultHashFunction(TSDB_DATA_TYPE_UBIGINT), false, HASH_NO_LOCK);
  if (pHash == NULL) {
    return terrno;
  }

  SRequestConnInfo conn = {.pTrans = pStmt->taos->pAppInfo->pTransporter,
                           .requestId = pRequest->requestId,
                           .requestObjRefId = pRequest->self,
                           .mgmtEps = getEpSet_s(&pStmt->taos->pAppInfo->mgmtEp)};

  int32_t tblNum = pRequest->tableList ? (int32_t)taosArrayGetSize(pRequest->tableList) : 0;
  for (int32_t i = 0; i < tblNum; ++i) {
    SName*      pName = taosArrayGet(pRequest->tableList, i);
    STableMeta* pMeta = NULL;
    int32_t     c = catalogGetTableMeta(pStmt->pCatalog, &conn, pName, &pMeta);
    if (c != TSDB_CODE_SUCCESS) {
      if (pMeta != NULL) {
        taosMemoryFree(pMeta);
      }
      stmtFreeUidTableMetaHash(pHash);
      return c;
    }
    if (pMeta != NULL) {
      if (taosHashGet(pHash, &pMeta->uid, sizeof(uint64_t)) != NULL) {
        taosMemoryFree(pMeta);
        continue;
      }
      STableMeta* pDup = stmtCloneTableMetaForRetry(pMeta);
      taosMemoryFree(pMeta);
      pMeta = NULL;
      if (pDup == NULL) {
        code = terrno;
        stmtFreeUidTableMetaHash(pHash);
        return code;
      }
      if (pDup != NULL) {
        int32_t putCode = taosHashPut(pHash, &pDup->uid, sizeof(uint64_t), &pDup, POINTER_BYTES);
        if (putCode != TSDB_CODE_SUCCESS) {
          STMT2_ELOG("stmtBuildUidToTableMetaHash taosHashPut failed uid:%" PRIu64 ", code:%s", (uint64_t)pDup->uid,
                     tstrerror(putCode));
          taosMemoryFree(pDup);
          stmtFreeUidTableMetaHash(pHash);
          return putCode;
        }
      }
    }
  }

  if (taosHashGetSize(pHash) == 0 && pStmt->bInfo.sname.type != 0) {
    STableMeta* pMeta = NULL;
    code = catalogGetTableMeta(pStmt->pCatalog, &conn, &pStmt->bInfo.sname, &pMeta);
    if (code == TSDB_CODE_SUCCESS && pMeta != NULL) {
      STableMeta* pDup = stmtCloneTableMetaForRetry(pMeta);
      taosMemoryFree(pMeta);
      pMeta = NULL;
      if (pDup == NULL) {
        code = terrno;
        stmtFreeUidTableMetaHash(pHash);
        return code;
      }
      if (pDup != NULL) {
        int32_t putCode = taosHashPut(pHash, &pDup->uid, sizeof(uint64_t), &pDup, POINTER_BYTES);
        if (putCode != TSDB_CODE_SUCCESS) {
          STMT2_ELOG("stmtBuildUidToTableMetaHash taosHashPut failed uid:%" PRIu64 ", code:%s", (uint64_t)pDup->uid,
                     tstrerror(putCode));
          taosMemoryFree(pDup);
          stmtFreeUidTableMetaHash(pHash);
          return putCode;
        }
      }
    } else if (pMeta != NULL) {
      taosMemoryFree(pMeta);
    }
  }

  STableMeta* templateMeta = pStmt->sql.stbInterlaceMode && pStmt->sql.siInfo.pDataCtx != NULL
                                 ? ((STableDataCxt*)pStmt->sql.siInfo.pDataCtx)->pMeta : NULL;
  if (templateMeta != NULL && templateMeta->suid != 0 &&
      taosHashGet(pHash, &templateMeta->suid, sizeof(templateMeta->suid)) == NULL) {
    void* entry = NULL;
    STableMeta* sharedMeta = NULL;
    while ((entry = taosHashIterate(pHash, entry)) != NULL) {
      STableMeta* meta = *(STableMeta**)entry;
      if (meta->tableType == TSDB_CHILD_TABLE && meta->suid == templateMeta->suid) {
        sharedMeta = stmtCloneTableMetaForRetry(meta);
        taosHashCancelIterate(pHash, entry);
        if (sharedMeta == NULL) {
          code = terrno;
          stmtFreeUidTableMetaHash(pHash);
          return code;
        }
        break;
      }
    }
    if (sharedMeta != NULL) {
      code = taosHashPut(pHash, &sharedMeta->suid, sizeof(sharedMeta->suid), &sharedMeta, POINTER_BYTES);
      if (code != TSDB_CODE_SUCCESS) {
        taosMemoryFree(sharedMeta);
        stmtFreeUidTableMetaHash(pHash);
        return code;
      }
    }
  }

  *ppHash = pHash;
  return TSDB_CODE_SUCCESS;
}

static int32_t stmtUpdateVgDataBlocksSchemaVer(STscStmt2* pStmt, SRequestObj* pRequest) {
  if (pStmt->pVgDataBlocksForRetry == NULL || taosArrayGetSize(pStmt->pVgDataBlocksForRetry) == 0) {
    return TSDB_CODE_SUCCESS;
  }

  SHashObj* pUidMetaHash = NULL;
  int32_t   code = stmtBuildUidToTableMetaHash(pStmt, pRequest, &pUidMetaHash);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  if (pUidMetaHash == NULL || taosHashGetSize(pUidMetaHash) == 0) {
    if (pUidMetaHash != NULL) {
      stmtFreeUidTableMetaHash(pUidMetaHash);
    }
    return TSDB_CODE_SUCCESS;
  }

  SHashObj* pBoundSchemas = NULL;
  const int32_t headSz = (int32_t)sizeof(SSubmitReq2Msg);
  int32_t       nBlk = (int32_t)taosArrayGetSize(pStmt->pVgDataBlocksForRetry);

  for (int32_t b = 0; b < nBlk; ++b) {
    SVgDataBlocks* pVg = *(SVgDataBlocks**)taosArrayGet(pStmt->pVgDataBlocksForRetry, b);
    if (pVg == NULL || pVg->pData == NULL || pVg->size <= headSz) {
      continue;
    }

    SDecoder     decoder = {0};
    int32_t      bodyLen = pVg->size - headSz;
    SSubmitReq2  req = {0};

    tDecoderInit(&decoder, (uint8_t*)pVg->pData + headSz, bodyLen);
    code = tDecodeSubmitReq(&decoder, &req, NULL);
    tDecoderClear(&decoder);
    if (code != TSDB_CODE_SUCCESS) {
      STMT2_ELOG("tDecodeSubmitReq failed when patching schema ver for retry, code:%s", tstrerror(code));
      taosHashCleanup(pBoundSchemas);
      stmtFreeUidTableMetaHash(pUidMetaHash);
      return code;
    }
    if (req.raw) {
      tDestroySubmitReq(&req, TSDB_MSG_FLG_DECODE);
      continue;
    }

    SArray* aHeapRows = taosArrayInit(8, POINTER_BYTES);
    if (aHeapRows == NULL) {
      tDestroySubmitReq(&req, TSDB_MSG_FLG_DECODE);
      taosHashCleanup(pBoundSchemas);
      stmtFreeUidTableMetaHash(pUidMetaHash);
      return terrno;
    }

    int32_t nTb = (int32_t)taosArrayGetSize(req.aSubmitTbData);
    for (int32_t t = 0; t < nTb; ++t) {
      code = stmtPatchOneSubmitTbDataSchemaVer(pStmt, taosArrayGet(req.aSubmitTbData, t), pUidMetaHash,
                                              &pBoundSchemas, aHeapRows);
      if (code != TSDB_CODE_SUCCESS) {
        stmtFreeHeapPatchRowsArray(aHeapRows);
        tDestroySubmitReq(&req, TSDB_MSG_FLG_DECODE);
        taosHashCleanup(pBoundSchemas);
        stmtFreeUidTableMetaHash(pUidMetaHash);
        return code;
      }
    }

    int32_t encCap = 0;
    int32_t szRet = 0;
    tEncodeSize(tEncodeSubmitReq, &req, encCap, szRet);
    if (szRet != 0) {
      stmtFreeHeapPatchRowsArray(aHeapRows);
      tDestroySubmitReq(&req, TSDB_MSG_FLG_DECODE);
      taosHashCleanup(pBoundSchemas);
      stmtFreeUidTableMetaHash(pUidMetaHash);
      return TSDB_CODE_INVALID_PARA;
    }

    int32_t allocLen = headSz + encCap;
    void*   pNew = taosMemoryMalloc(allocLen);
    if (pNew == NULL) {
      stmtFreeHeapPatchRowsArray(aHeapRows);
      tDestroySubmitReq(&req, TSDB_MSG_FLG_DECODE);
      taosHashCleanup(pBoundSchemas);
      stmtFreeUidTableMetaHash(pUidMetaHash);
      return terrno;
    }

    (void)memcpy(pNew, pVg->pData, headSz);
    ((SSubmitReq2Msg*)pNew)->header.vgId = htonl(pVg->vg.vgId);
    ((SSubmitReq2Msg*)pNew)->version = htobe64(1);

    SEncoder encoder = {0};
    tEncoderInit(&encoder, (uint8_t*)pNew + headSz, encCap);
    code = tEncodeSubmitReq(&encoder, &req);
    int32_t bodyWritten = (int32_t)encoder.pos;
    tEncoderClear(&encoder);
    stmtFreeHeapPatchRowsArray(aHeapRows);
    tDestroySubmitReq(&req, TSDB_MSG_FLG_DECODE);

    if (code != TSDB_CODE_SUCCESS) {
      taosMemoryFree(pNew);
      taosHashCleanup(pBoundSchemas);
      stmtFreeUidTableMetaHash(pUidMetaHash);
      return code;
    }

    int32_t totalLen = headSz + bodyWritten;
    ((SSubmitReq2Msg*)pNew)->header.contLen = htonl(totalLen);

    taosMemoryFree(pVg->pData);
    pVg->pData = pNew;
    pVg->size = totalLen;
  }

  taosHashCleanup(pBoundSchemas);
  stmtFreeUidTableMetaHash(pUidMetaHash);
  return TSDB_CODE_SUCCESS;
}

typedef struct SStmtRetryTbPatch {
  uint64_t uid;
  uint64_t suid;
  int32_t  sver;
  int32_t  vgId;
} SStmtRetryTbPatch;

typedef struct SStmtRetryStbPatch {
  bool     valid;
  uint64_t oldSuid;
  uint64_t newSuid;
  int32_t  sver;
  int32_t  tver;
} SStmtRetryStbPatch;

// After refreshMeta, drop cached tbName->uid from stmt2 interlace bind so insGetStmtTableVgUid refetches from catalog.
static void stmtInvalidateStbInterlaceTableUidCache(STscStmt2* pStmt) {
  if (pStmt->sql.stbInterlaceMode && pStmt->sql.siInfo.pTableHash != NULL) {
    (void)taosThreadMutexLock(&pStmt->queue.mutex);
    tSimpleHashClear(pStmt->sql.siInfo.pTableHash);
    (void)taosThreadMutexUnlock(&pStmt->queue.mutex);
  }
}

// Super-table catalog meta uses uid == suid (see queryCreateTableMetaFromMsg); that must not be written onto
// child-table SSubmitTbData. Only use child/normal/virtual-child meta here.
static bool stmtRetryTbMetaIsSuperTable(const STableMeta* pMeta) {
  return (pMeta != NULL && pMeta->tableType == TSDB_SUPER_TABLE);
}

static int32_t stmtGetRetryTableVgroup(STscStmt2* pStmt, SRequestConnInfo* pConn, const SName* pName,
                                       int32_t suggestedVgId, int32_t* pVgId) {
  if (suggestedVgId >= 0 &&
      taosHashGet(pStmt->sql.pVgHash, (const char*)&suggestedVgId, sizeof(suggestedVgId)) != NULL) {
    *pVgId = suggestedVgId;
    return TSDB_CODE_SUCCESS;
  }

  SVgroupInfo vgInfo = {0};
  int32_t     code = catalogGetTableHashVgroup(pStmt->pCatalog, pConn, pName, &vgInfo);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  code =
      taosHashPut(pStmt->sql.pVgHash, (const char*)&vgInfo.vgId, sizeof(vgInfo.vgId), (char*)&vgInfo, sizeof(vgInfo));
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  *pVgId = vgInfo.vgId;
  return TSDB_CODE_SUCCESS;
}

static int32_t stmtSetRetryTbPatch(STscStmt2* pStmt, SRequestConnInfo* pConn, const SName* pName,
                                   const STableMeta* pMeta, SStmtRetryTbPatch* pPatch) {
  pPatch->uid = pMeta->uid;
  pPatch->suid = pMeta->suid;
  pPatch->sver = pMeta->sversion;
  pPatch->vgId = pMeta->vgId;

  int32_t code = stmtGetRetryTableVgroup(pStmt, pConn, pName, pMeta->vgId, &pPatch->vgId);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  return TSDB_CODE_SUCCESS;
}

static void stmtPatchRetryTbDataBlock(STscStmt2* pStmt, STableDataCxt* pBlock, const SStmtRetryTbPatch* pPatch,
                                      bool updateBindInfo) {
  if (pBlock == NULL || pBlock->pMeta == NULL || pBlock->pData == NULL) {
    return;
  }

  uint64_t oldUid = pBlock->pMeta->uid;
  pBlock->pMeta->uid = pPatch->uid;
  pBlock->pMeta->suid = pPatch->suid;
  pBlock->pMeta->sversion = pPatch->sver;
  pBlock->pMeta->vgId = pPatch->vgId;
  pBlock->pData->uid = pPatch->uid;
  pBlock->pData->suid = pPatch->suid;
  pBlock->pData->sver = pPatch->sver;
  if (pBlock->pSchema != NULL) {
    pBlock->pSchema->version = pPatch->sver;
  }
  if (pBlock->pData->pCreateTbReq != NULL && pBlock->pData->pCreateTbReq->type == TSDB_CHILD_TABLE) {
    pBlock->pData->pCreateTbReq->ctb.suid = pPatch->suid;
  }

  if (pStmt->exec.pCurrTbData != NULL && pStmt->exec.pCurrTbData->uid == oldUid) {
    pStmt->exec.pCurrTbData->uid = pPatch->uid;
    pStmt->exec.pCurrTbData->suid = pPatch->suid;
    pStmt->exec.pCurrTbData->sver = pPatch->sver;
  }
  if (updateBindInfo) {
    pStmt->bInfo.tbUid = pPatch->uid;
    pStmt->bInfo.tbSuid = pPatch->suid;
    pStmt->bInfo.tbVgId = pPatch->vgId;
  }
}

static void stmtPatchRetryStbDataBlock(STableDataCxt* pBlock, const SStmtRetryStbPatch* pPatch) {
  if (pBlock == NULL || pBlock->pMeta == NULL || pBlock->pData == NULL || pPatch == NULL || !pPatch->valid) {
    return;
  }

  if (pPatch->oldSuid != 0 && pBlock->pMeta->suid != pPatch->oldSuid && pBlock->pData->suid != pPatch->oldSuid) {
    return;
  }

  pBlock->pMeta->suid = pPatch->newSuid;
  pBlock->pMeta->sversion = pPatch->sver;
  pBlock->pMeta->tversion = pPatch->tver;
  pBlock->pData->suid = pPatch->newSuid;
  pBlock->pData->sver = pPatch->sver;
  if (pBlock->pSchema != NULL) {
    pBlock->pSchema->version = pPatch->sver;
  }
  if (pBlock->pData->pCreateTbReq != NULL && pBlock->pData->pCreateTbReq->type == TSDB_CHILD_TABLE) {
    pBlock->pData->pCreateTbReq->ctb.suid = pPatch->newSuid;
  }
}

static int32_t stmtMoveRetryStbTableCache(STscStmt2* pStmt, const SStmtRetryStbPatch* pPatch) {
  if (pStmt->sql.pTableCache == NULL || pPatch == NULL || !pPatch->valid || pPatch->oldSuid == 0) {
    return TSDB_CODE_SUCCESS;
  }

  SStmtTableCache* pCache = taosHashGet(pStmt->sql.pTableCache, &pPatch->oldSuid, sizeof(pPatch->oldSuid));
  if (pCache == NULL) {
    return TSDB_CODE_SUCCESS;
  }

  SStmtTableCache cache = *pCache;
  if (pPatch->oldSuid == pPatch->newSuid) {
    stmtPatchRetryStbDataBlock(cache.pDataCtx, pPatch);
    return TSDB_CODE_SUCCESS;
  }
  if (taosHashGet(pStmt->sql.pTableCache, &pPatch->newSuid, sizeof(pPatch->newSuid)) != NULL) {
    STMT2_ELOG("new stable suid already exists in stmt table cache, suid:0x%" PRIx64, pPatch->newSuid);
    return TSDB_CODE_TSC_STMT_CACHE_ERROR;
  }

  int32_t code = taosHashRemove(pStmt->sql.pTableCache, &pPatch->oldSuid, sizeof(pPatch->oldSuid));
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  code = taosHashPut(pStmt->sql.pTableCache, &pPatch->newSuid, sizeof(pPatch->newSuid), &cache, sizeof(cache));
  if (code != TSDB_CODE_SUCCESS) {
    int32_t rollbackCode =
        taosHashPut(pStmt->sql.pTableCache, &pPatch->oldSuid, sizeof(pPatch->oldSuid), &cache, sizeof(cache));
    if (rollbackCode != TSDB_CODE_SUCCESS) {
      STMT2_ELOG("failed to roll back stable table cache, old suid:0x%" PRIx64 ", new suid:0x%" PRIx64 ", code:%s",
                 pPatch->oldSuid, pPatch->newSuid, tstrerror(rollbackCode));
      return rollbackCode;
    }
    return code;
  }

  stmtPatchRetryStbDataBlock(cache.pDataCtx, pPatch);
  return TSDB_CODE_SUCCESS;
}

static int32_t stmtBuildRetryStbName(STscStmt2* pStmt, SRequestObj* pRequest, SName* pStbName) {
  if (pStmt->bInfo.stbFName[0] == '\0') {
    return TSDB_CODE_TDB_TABLE_NOT_EXIST;
  }

  const char* pShortName = strrchr(pStmt->bInfo.stbFName, TS_PATH_DELIMITER[0]);
  pShortName = (pShortName == NULL) ? pStmt->bInfo.stbFName : pShortName + 1;
  if (pStmt->bInfo.sname.type != 0) {
    tNameAssign(pStbName, &pStmt->bInfo.sname);
    return tNameAddTbName(pStbName, pShortName, strlen(pShortName));
  }

  const char* pDbName = (pRequest->pDb != NULL) ? pRequest->pDb : pStmt->taos->db;
  return qCreateSName2(pStbName, pShortName, pStmt->taos->acctId, (char*)pDbName, pRequest->msgBuf,
                       pRequest->msgBufLen);
}

// TABLE_NOT_EXIST may mean that the stable and all of its children were recreated by another connection.
// Refresh the stable once during retry, then update every stmt-owned template that is keyed by the old suid.
static int32_t stmtRefreshRetryStbMeta(STscStmt2* pStmt, SRequestObj* pRequest, SStmtRetryStbPatch* pPatch) {
  *pPatch = (SStmtRetryStbPatch){0};
  int32_t code = TSDB_CODE_SUCCESS;
  if (pStmt->bInfo.stbFName[0] == '\0' || pStmt->bInfo.tbSuid == 0) {
    return TSDB_CODE_SUCCESS;
  }

  if (pStmt->pCatalog == NULL) {
    code = catalogGetHandle(pStmt->taos->pAppInfo->clusterId, &pStmt->pCatalog);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
    pStmt->sql.siInfo.pCatalog = pStmt->pCatalog;
  }

  SName stbName = {0};
  code = stmtBuildRetryStbName(pStmt, pRequest, &stbName);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  SRequestConnInfo conn = {.pTrans = pStmt->taos->pAppInfo->pTransporter,
                           .requestId = pRequest->requestId,
                           .requestObjRefId = pRequest->self,
                           .mgmtEps = getEpSet_s(&pStmt->taos->pAppInfo->mgmtEp)};
  code = catalogRemoveTableMeta(pStmt->pCatalog, &stbName);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  STableMeta* pFreshMeta = NULL;
  code = catalogGetTableMeta(pStmt->pCatalog, &conn, &stbName, &pFreshMeta);
  pStmt->stat.ctgGetTbMetaNum++;
  if (code != TSDB_CODE_SUCCESS) {
    taosMemoryFreeClear(pFreshMeta);
    return code;
  }
  if (!stmtRetryTbMetaIsSuperTable(pFreshMeta)) {
    taosMemoryFree(pFreshMeta);
    return TSDB_CODE_TDB_INVALID_TABLE_TYPE;
  }

  STableMeta* pOldMeta = NULL;
  if (pStmt->sql.siInfo.pDataCtx != NULL) {
    pOldMeta = qGetTableMetaInDataBlock(pStmt->sql.siInfo.pDataCtx);
  } else if (pStmt->exec.pCurrBlock != NULL) {
    pOldMeta = qGetTableMetaInDataBlock(pStmt->exec.pCurrBlock);
  }
  if (pOldMeta != NULL && !stmtTableSchemaMatches(pOldMeta, pFreshMeta)) {
    STMT2_ELOG("stable %s schema changed after recreation, old suid:0x%" PRIx64 ", new suid:0x%" PRIx64,
               pStmt->bInfo.stbFName, pStmt->bInfo.tbSuid, pFreshMeta->suid);
    taosMemoryFree(pFreshMeta);
    return TSDB_CODE_TDB_INVALID_TABLE_SCHEMA_VER;
  }

  *pPatch = (SStmtRetryStbPatch){.valid = true,
                                 .oldSuid = pStmt->bInfo.tbSuid,
                                 .newSuid = pFreshMeta->suid,
                                 .sver = pFreshMeta->sversion,
                                 .tver = pFreshMeta->tversion};

  code = stmtMoveRetryStbTableCache(pStmt, pPatch);
  if (code != TSDB_CODE_SUCCESS) {
    taosMemoryFree(pFreshMeta);
    return code;
  }

  stmtPatchRetryStbDataBlock(pStmt->sql.siInfo.pDataCtx, pPatch);
  if (pStmt->exec.pCurrBlock != pStmt->sql.siInfo.pDataCtx) {
    stmtPatchRetryStbDataBlock(pStmt->exec.pCurrBlock, pPatch);
  }
  if (pStmt->exec.pBlockHash != NULL) {
    void* pIter = taosHashIterate(pStmt->exec.pBlockHash, NULL);
    while (pIter != NULL) {
      stmtPatchRetryStbDataBlock(*(STableDataCxt**)pIter, pPatch);
      pIter = taosHashIterate(pStmt->exec.pBlockHash, pIter);
    }
  }
  if (pStmt->exec.pCurrTbData != NULL && pStmt->exec.pCurrTbData->suid == pPatch->oldSuid) {
    pStmt->exec.pCurrTbData->suid = pPatch->newSuid;
    pStmt->exec.pCurrTbData->sver = pPatch->sver;
  }
  if (pStmt->sql.siInfo.pTSchema != NULL) {
    pStmt->sql.siInfo.pTSchema->version = pPatch->sver;
  }
  if (pStmt->sql.fixValueTbReq != NULL && pStmt->sql.fixValueTbReq->type == TSDB_CHILD_TABLE) {
    pStmt->sql.fixValueTbReq->ctb.suid = pPatch->newSuid;
  }

  pStmt->bInfo.tbSuid = pPatch->newSuid;
  pStmt->sql.suid = pPatch->newSuid;
  STMT2_DLOG("stable %s cache refreshed, suid:0x%" PRIx64 " -> 0x%" PRIx64, pStmt->bInfo.stbFName, pPatch->oldSuid,
             pPatch->newSuid);
  taosMemoryFree(pFreshMeta);
  return TSDB_CODE_SUCCESS;
}

static int32_t stmtFetchOneRetryTbMetaPatch(STscStmt2* pStmt, SRequestObj* pRequest, SSubmitTbData* pTb, int32_t tbIdx,
                                            int32_t nSubmitTb, SStmtRetryTbPatch* pPatch, char* retryTbName) {
  if (NULL == pStmt->pCatalog) {
    int32_t c = catalogGetHandle(pStmt->taos->pAppInfo->clusterId, &pStmt->pCatalog);
    if (c != TSDB_CODE_SUCCESS) {
      return c;
    }
  }

  SRequestConnInfo conn = {.pTrans = pStmt->taos->pAppInfo->pTransporter,
                           .requestId = pRequest->requestId,
                           .requestObjRefId = pRequest->self,
                           .mgmtEps = getEpSet_s(&pStmt->taos->pAppInfo->mgmtEp)};

  // 0) stb-interlace mode without USING: only the first child table is fully parsed into pRequest->tableList;
  // subsequent tables only exist in siInfo.pTableHash (key=name, value=STableVgUid). Iterate the hash to find
  // the table name whose cached (possibly stale) uid matches pTb->uid, then fetch fresh meta by name.
  // NOTE: stmtInvalidateStbInterlaceTableUidCache is called AFTER this function, so pTableHash is still intact.
  if (pStmt->sql.stbInterlaceMode && pStmt->sql.siInfo.pTableHash != NULL) {
    void*   pIter = NULL;
    int32_t iter = 0;
    while ((pIter = tSimpleHashIterate(pStmt->sql.siInfo.pTableHash, pIter, &iter)) != NULL) {
      STableVgUid* pVgUid = (STableVgUid*)pIter;
      if (pVgUid->uid != pTb->uid) {
        continue;
      }
      size_t keyLen = 0;
      char*  tbName = (char*)tSimpleHashGetKey(pIter, &keyLen);
      if (tbName == NULL || keyLen == 0 || keyLen >= TSDB_TABLE_NAME_LEN) {
        break;
      }
      char nameBuf[TSDB_TABLE_NAME_LEN] = {0};
      (void)memcpy(nameBuf, tbName, keyLen);
      if (retryTbName != NULL) {
        (void)memcpy(retryTbName, nameBuf, keyLen + 1);
      }
      SName       nm = {0};
      const char* dbname = (pRequest->pDb != NULL) ? pRequest->pDb : pStmt->taos->db;
      int32_t     nc = qCreateSName2(&nm, nameBuf, pStmt->taos->acctId, (char*)dbname, NULL, 0);
      if (nc != TSDB_CODE_SUCCESS) {
        break;
      }
      // Force-evict the stale catalog entry first: stb-interlace child tables are not in pRequest->tableList,
      // so refreshMeta does not refresh them. Without this, catalogGetTableMeta below would return the stale
      // cached uid and the retry would patch the submit with the same wrong uid.
      nc = catalogRemoveTableMeta(pStmt->pCatalog, &nm);
      if (nc != TSDB_CODE_SUCCESS) {
        return nc;
      }
      STableMeta* pMeta = NULL;
      nc = catalogGetTableMeta(pStmt->pCatalog, &conn, &nm, &pMeta);
      if (nc == TSDB_CODE_SUCCESS && pMeta != NULL) {
        if (!stmtRetryTbMetaIsSuperTable(pMeta)) {
          nc = stmtSetRetryTbPatch(pStmt, &conn, &nm, pMeta, pPatch);
          taosMemoryFree(pMeta);
          return nc;
        }
        taosMemoryFree(pMeta);
      } else {
        taosMemoryFreeClear(pMeta);
        if (nc != TSDB_CODE_SUCCESS) {
          return nc;
        }
      }
      break;
    }
  }

  // 0b) Non-interlace multi-VG TABLE_NOT_EXIST retry: scan exec.pBlockHash for the entry whose bind-time
  // pMeta->uid matches pTb->uid (the stale uid in the serialized submit block). exec.pBlockHash is built at
  // bind time and its pMeta->uid values are NOT changed by DROP+CREATE DDL between bind and exec, so they
  // correctly identify which table name belongs to each stale uid. Fetch fresh meta by name post-refresh.
  if (!pStmt->sql.stbInterlaceMode && pStmt->exec.pBlockHash != NULL) {
    void* pIter = taosHashIterate(pStmt->exec.pBlockHash, NULL);
    while (pIter) {
      STableDataCxt* pBlocks = *(STableDataCxt**)pIter;
      STableMeta*    pMeta2 = qGetTableMetaInDataBlock(pBlocks);
      if (pMeta2 != NULL && !stmtRetryTbMetaIsSuperTable(pMeta2) && (uint64_t)pMeta2->uid == (uint64_t)pTb->uid) {
        size_t      keyLen = 0;
        const char* key = taosHashGetKey(pIter, &keyLen);
        taosHashCancelIterate(pStmt->exec.pBlockHash, pIter);
        if (key == NULL || keyLen == 0) break;
        // key is "acctId.dbname.tname"; extract the short name after the last '.'.
        const char* tname = key;
        size_t      tnLen = keyLen;
        for (size_t i = 0; i < keyLen; ++i) {
          if (key[i] == '.') {
            tname = key + i + 1;
            tnLen = keyLen - i - 1;
          }
        }
        if (tnLen == 0 || tnLen >= TSDB_TABLE_NAME_LEN) break;
        char tnBuf[TSDB_TABLE_NAME_LEN] = {0};
        (void)memcpy(tnBuf, tname, tnLen);
        if (retryTbName != NULL) {
          (void)memcpy(retryTbName, tnBuf, tnLen + 1);
        }
        SName       nm = {0};
        const char* dbname = (pRequest->pDb != NULL) ? pRequest->pDb : pStmt->taos->db;
        int32_t     nc = qCreateSName2(&nm, tnBuf, pStmt->taos->acctId, (char*)dbname, NULL, 0);
        if (nc != TSDB_CODE_SUCCESS) break;
        // Force-evict the stale catalog entry: refreshMeta only refreshes pRequest->tableList which may
        // not cover every table touched by a multi-VG submit. Removing the cache entry guarantees the
        // fetch below goes to mnode and brings back the freshly created table's uid.
        nc = catalogRemoveTableMeta(pStmt->pCatalog, &nm);
        if (nc != TSDB_CODE_SUCCESS) {
          return nc;
        }
        STableMeta* pFresh = NULL;
        nc = catalogGetTableMeta(pStmt->pCatalog, &conn, &nm, &pFresh);
        if (nc == TSDB_CODE_SUCCESS && pFresh != NULL && !stmtRetryTbMetaIsSuperTable(pFresh)) {
          nc = stmtSetRetryTbPatch(pStmt, &conn, &nm, pFresh, pPatch);
          if (nc != TSDB_CODE_SUCCESS) {
            taosMemoryFree(pFresh);
            return nc;
          }

          if (pMeta2->tableType == TSDB_NORMAL_TABLE) {
            return stmtRefreshNormalTableBlock(pStmt, pBlocks, pFresh, tnBuf, pBlocks == pStmt->exec.pCurrBlock);
          }

          stmtPatchRetryTbDataBlock(pStmt, pBlocks, pPatch, pBlocks == pStmt->exec.pCurrBlock);
          taosMemoryFree(pFresh);
          return TSDB_CODE_SUCCESS;
        }
        taosMemoryFreeClear(pFresh);
        if (nc != TSDB_CODE_SUCCESS) return nc;
        break;
      }
      pIter = taosHashIterate(pStmt->exec.pBlockHash, pIter);
    }
  }

  // 1) Auto-create child: look up by child table name (never use STB-only name without child name).
  if (pTb->pCreateTbReq != NULL && pTb->pCreateTbReq->name != NULL) {
    SName       nm = {0};
    int32_t     nc = TSDB_CODE_SUCCESS;
    STableMeta* pMeta = NULL;
    if (retryTbName != NULL) {
      tstrncpy(retryTbName, pTb->pCreateTbReq->name, TSDB_TABLE_NAME_LEN);
    }
    if (pStmt->bInfo.sname.type != 0) {
      tNameAssign(&nm, &pStmt->bInfo.sname);
      nc = tNameAddTbName(&nm, pTb->pCreateTbReq->name, strlen(pTb->pCreateTbReq->name));
    } else if (pRequest->tableList != NULL && taosArrayGetSize(pRequest->tableList) > 0) {
      SName* p0 = taosArrayGet(pRequest->tableList, 0);
      tNameAssign(&nm, p0);
      nc = tNameAddTbName(&nm, pTb->pCreateTbReq->name, strlen(pTb->pCreateTbReq->name));
    } else {
      STMT2_ELOG_E("retry patch: no db/sname context for createTbReq name");
      return TSDB_CODE_TDB_TABLE_NOT_EXIST;
    }
    if (nc != TSDB_CODE_SUCCESS) {
      return nc;
    }
    nc = catalogGetTableMeta(pStmt->pCatalog, &conn, &nm, &pMeta);
    if (nc != TSDB_CODE_SUCCESS) {
      taosMemoryFreeClear(pMeta);
      return nc;
    }
    if (pMeta == NULL) {
      return TSDB_CODE_INTERNAL_ERROR;
    }
    if (stmtRetryTbMetaIsSuperTable(pMeta)) {
      taosMemoryFree(pMeta);
      STMT2_ELOG_E("retry patch: createTbReq resolved to super table meta (unexpected)");
      return TSDB_CODE_TDB_TABLE_NOT_EXIST;
    }
    nc = stmtSetRetryTbPatch(pStmt, &conn, &nm, pMeta, pPatch);
    taosMemoryFree(pMeta);
    return nc;
  }

  // 2) request->tableList: align tbIdx with the tbIdx-th non-super-table entry (skip super table names).
  if (pRequest->tableList != NULL) {
    int32_t nList = (int32_t)taosArrayGetSize(pRequest->tableList);
    int32_t nonStbOrd = 0;
    for (int32_t li = 0; li < nList; ++li) {
      SName*      pName = taosArrayGet(pRequest->tableList, li);
      STableMeta* pMeta = NULL;
      int32_t     c = catalogGetTableMeta(pStmt->pCatalog, &conn, pName, &pMeta);
      if (c != TSDB_CODE_SUCCESS) {
        taosMemoryFreeClear(pMeta);
        return c;
      }
      if (pMeta == NULL) {
        return TSDB_CODE_INTERNAL_ERROR;
      }
      if (stmtRetryTbMetaIsSuperTable(pMeta)) {
        taosMemoryFree(pMeta);
        continue;
      }
      if (nonStbOrd == tbIdx) {
        c = stmtSetRetryTbPatch(pStmt, &conn, pName, pMeta, pPatch);
        taosMemoryFree(pMeta);
        return c;
      }
      taosMemoryFree(pMeta);
      nonStbOrd++;
    }
  }

  // 3) Single-table statement: bInfo.sname
  if (nSubmitTb == 1 && pStmt->bInfo.sname.type != 0) {
    STableMeta* pMeta = NULL;
    int32_t     c = catalogGetTableMeta(pStmt->pCatalog, &conn, &pStmt->bInfo.sname, &pMeta);
    if (c != TSDB_CODE_SUCCESS) {
      taosMemoryFreeClear(pMeta);
      return c;
    }
    if (pMeta == NULL) {
      return TSDB_CODE_INTERNAL_ERROR;
    }
    if (stmtRetryTbMetaIsSuperTable(pMeta)) {
      taosMemoryFree(pMeta);
      STMT2_ELOG_E("retry patch: bInfo.sname resolved to super table meta; need child table name");
      return TSDB_CODE_TDB_TABLE_NOT_EXIST;
    }
    c = stmtSetRetryTbPatch(pStmt, &conn, &pStmt->bInfo.sname, pMeta, pPatch);
    taosMemoryFree(pMeta);
    return c;
  }

  STMT2_ELOG("retry patch: cannot resolve catalog meta for submit block (tb idx %d, uid %" PRId64 ")", tbIdx,
             (int64_t)pTb->uid);
  return TSDB_CODE_TDB_TABLE_NOT_EXIST;
}

static int32_t stmtBuildRetryCreateTbReq(STscStmt2* pStmt, SRequestObj* pRequest, const char* tbName,
                                         SSubmitTbData* pTb, SStmtRetryTbPatch* pPatch) {
  if (pStmt->pRetryTagHash == NULL || tbName == NULL || tbName[0] == '\0') {
    return TSDB_CODE_TDB_TABLE_NOT_EXIST;
  }

  SStmt2RetryTags** ppRetryTags = taosHashGet(pStmt->pRetryTagHash, tbName, strlen(tbName));
  if (ppRetryTags == NULL || *ppRetryTags == NULL) {
    return TSDB_CODE_TDB_TABLE_NOT_EXIST;
  }

  SStmt2RetryTags* pRetryTags = *ppRetryTags;
  SVCreateTbReq*   pCreateTbReq = NULL;
  int32_t          code = TSDB_CODE_SUCCESS;
  if (pRetryTags->fixedTags) {
    if (!pStmt->sql.fixValueTags || pStmt->sql.fixValueTbReq == NULL) {
      return TSDB_CODE_TSC_STMT_CACHE_ERROR;
    }
    code = cloneSVreateTbReq(pStmt->sql.fixValueTbReq, &pCreateTbReq);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
    taosMemoryFree(pCreateTbReq->name);
    pCreateTbReq->name = taosStrdup(tbName);
    if (pCreateTbReq->name == NULL) {
      tdDestroySVCreateTbReq(pCreateTbReq);
      taosMemoryFree(pCreateTbReq);
      return terrno;
    }
  } else {
    if (pStmt->sql.siInfo.pDataCtx == NULL || pStmt->sql.siInfo.boundTags == NULL) {
      return TSDB_CODE_TSC_STMT_CACHE_ERROR;
    }
    pCreateTbReq = taosMemoryCalloc(1, sizeof(*pCreateTbReq));
    if (pCreateTbReq == NULL) {
      return terrno;
    }
    code = qBindStmtTagsValue2(pStmt->sql.siInfo.pDataCtx, pStmt->sql.siInfo.boundTags, pTb->suid,
                               pStmt->bInfo.stbFName, (char*)tbName, pRetryTags->binds, pRequest->msgBuf,
                               pRequest->msgBufLen, pStmt->taos->optionInfo.charsetCxt, pCreateTbReq);
    if (code != TSDB_CODE_SUCCESS) {
      tdDestroySVCreateTbReq(pCreateTbReq);
      taosMemoryFree(pCreateTbReq);
      return code;
    }
  }

  pCreateTbReq->uid = 0;
  if (pCreateTbReq->type == TSDB_CHILD_TABLE) {
    pCreateTbReq->ctb.suid = pTb->suid;
  }
  if (pTb->pCreateTbReq != NULL) {
    tdDestroySVCreateTbReq(pTb->pCreateTbReq);
    taosMemoryFree(pTb->pCreateTbReq);
  }
  pTb->uid = 0;
  pTb->flags |= SUBMIT_REQ_AUTO_CREATE_TABLE;
  pTb->pCreateTbReq = pCreateTbReq;
  STMT2_DLOG("retry table %s with cached tags and auto-create request", tbName);

  SName nm = {0};
  if (pStmt->bInfo.sname.type != 0) {
    tNameAssign(&nm, &pStmt->bInfo.sname);
    code = tNameAddTbName(&nm, tbName, strlen(tbName));
  } else {
    const char* dbname = (pRequest->pDb != NULL) ? pRequest->pDb : pStmt->taos->db;
    code = qCreateSName2(&nm, tbName, pStmt->taos->acctId, (char*)dbname, pRequest->msgBuf, pRequest->msgBufLen);
  }
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  SRequestConnInfo conn = {.pTrans = pStmt->taos->pAppInfo->pTransporter,
                           .requestId = pRequest->requestId,
                           .requestObjRefId = pRequest->self,
                           .mgmtEps = getEpSet_s(&pStmt->taos->pAppInfo->mgmtEp)};
  return stmtGetRetryTableVgroup(pStmt, &conn, &nm, -1, &pPatch->vgId);
}

typedef struct SStmtRetryVgReq {
  int32_t     vgId;
  SSubmitReq2 req;
} SStmtRetryVgReq;

static void stmtDestroyRetryVgReqs(SArray* pVgReqs) {
  if (pVgReqs == NULL) {
    return;
  }

  int32_t numOfVgs = (int32_t)taosArrayGetSize(pVgReqs);
  for (int32_t i = 0; i < numOfVgs; ++i) {
    SStmtRetryVgReq* pVgReq = taosArrayGet(pVgReqs, i);
    tDestroySubmitReq(&pVgReq->req, TSDB_MSG_FLG_DECODE);
  }
  taosArrayDestroy(pVgReqs);
}

static int32_t stmtMoveRetryTbDataToVg(SArray* pVgReqs, int32_t vgId, SSubmitTbData* pTbData) {
  SStmtRetryVgReq* pVgReq = NULL;
  int32_t          numOfVgs = (int32_t)taosArrayGetSize(pVgReqs);
  for (int32_t i = 0; i < numOfVgs; ++i) {
    SStmtRetryVgReq* pItem = taosArrayGet(pVgReqs, i);
    if (pItem->vgId == vgId) {
      pVgReq = pItem;
      break;
    }
  }

  if (pVgReq == NULL) {
    SStmtRetryVgReq item = {.vgId = vgId};
    item.req.aSubmitTbData = taosArrayInit(8, sizeof(SSubmitTbData));
    if (item.req.aSubmitTbData == NULL) {
      return terrno;
    }
    pVgReq = taosArrayPush(pVgReqs, &item);
    if (pVgReq == NULL) {
      taosArrayDestroy(item.req.aSubmitTbData);
      return terrno;
    }
  }

  if (taosArrayPush(pVgReq->req.aSubmitTbData, pTbData) == NULL) {
    return terrno;
  }

  pTbData->pCreateTbReq = NULL;
  pTbData->aRowP = NULL;
  pTbData->pRowArena = NULL;  // moves with aRowP, the pushed copy now owns it
  pTbData->pBlobSet = NULL;
  return TSDB_CODE_SUCCESS;
}

static int32_t stmtBuildRetryVgDataBlock(STscStmt2* pStmt, SStmtRetryVgReq* pVgReq, SVgDataBlocks** ppVgDataBlock) {
  int32_t encCap = 0;
  int32_t code = 0;
  tEncodeSize(tEncodeSubmitReq, &pVgReq->req, encCap, code);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  SVgDataBlocks* pVgDataBlock = taosMemoryCalloc(1, sizeof(SVgDataBlocks));
  if (pVgDataBlock == NULL) {
    return terrno;
  }

  code = taosHashGetDup(pStmt->sql.pVgHash, (const char*)&pVgReq->vgId, sizeof(pVgReq->vgId), &pVgDataBlock->vg);
  if (code != TSDB_CODE_SUCCESS) {
    taosMemoryFree(pVgDataBlock);
    return code;
  }

  const int32_t headSz = (int32_t)sizeof(SSubmitReq2Msg);
  pVgDataBlock->pData = taosMemoryMalloc(headSz + encCap);
  if (pVgDataBlock->pData == NULL) {
    taosMemoryFree(pVgDataBlock);
    return terrno;
  }

  SSubmitReq2Msg* pMsg = pVgDataBlock->pData;
  pMsg->header.vgId = htonl(pVgReq->vgId);
  pMsg->version = htobe64(1);

  SEncoder encoder = {0};
  tEncoderInit(&encoder, (uint8_t*)pVgDataBlock->pData + headSz, encCap);
  code = tEncodeSubmitReq(&encoder, &pVgReq->req);
  int32_t bodyWritten = (int32_t)encoder.pos;
  tEncoderClear(&encoder);
  if (code != TSDB_CODE_SUCCESS) {
    stmtFreeSingleVgDataBlock(&pVgDataBlock);
    return code;
  }

  pVgDataBlock->numOfTables = (int32_t)taosArrayGetSize(pVgReq->req.aSubmitTbData);
  pVgDataBlock->size = headSz + bodyWritten;
  pMsg->header.contLen = htonl(pVgDataBlock->size);
  *ppVgDataBlock = pVgDataBlock;
  return TSDB_CODE_SUCCESS;
}

static int32_t stmtCloneRetryVgDataBlock(const SVgDataBlocks* pSrc, SVgDataBlocks** ppDst) {
  SVgDataBlocks* pDst = taosMemoryMalloc(sizeof(SVgDataBlocks));
  if (pDst == NULL) {
    return terrno;
  }
  *pDst = *pSrc;
  pDst->pData = taosMemoryMalloc(pSrc->size);
  if (pDst->pData == NULL) {
    taosMemoryFree(pDst);
    return terrno;
  }
  (void)memcpy(pDst->pData, pSrc->pData, pSrc->size);
  *ppDst = pDst;
  return TSDB_CODE_SUCCESS;
}

// TSDB_CODE_TDB_TABLE_NOT_EXIST: refresh child table uid/suid/sver in serialized submit from catalog.
static int32_t stmtUpdateVgDataBlocksTbMetaFromCatalog(STscStmt2* pStmt, SRequestObj* pRequest) {
  if (pStmt->pVgDataBlocksForRetry == NULL || taosArrayGetSize(pStmt->pVgDataBlocksForRetry) == 0) {
    return TSDB_CODE_SUCCESS;
  }

  SStmtRetryStbPatch stbPatch = {0};
  int32_t            code = stmtRefreshRetryStbMeta(pStmt, pRequest, &stbPatch);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  const int32_t headSz = (int32_t)sizeof(SSubmitReq2Msg);
  int32_t       nBlk = (int32_t)taosArrayGetSize(pStmt->pVgDataBlocksForRetry);
  SArray*       pVgReqs = taosArrayInit(nBlk, sizeof(SStmtRetryVgReq));
  SArray*       pNewVgDataBlocks = taosArrayInit(nBlk, POINTER_BYTES);
  if (pVgReqs == NULL || pNewVgDataBlocks == NULL) {
    stmtDestroyRetryVgReqs(pVgReqs);
    taosArrayDestroy(pNewVgDataBlocks);
    return terrno;
  }

  for (int32_t b = 0; b < nBlk; ++b) {
    SVgDataBlocks* pVg = *(SVgDataBlocks**)taosArrayGet(pStmt->pVgDataBlocksForRetry, b);
    if (pVg == NULL || pVg->pData == NULL || pVg->size <= headSz) {
      continue;
    }

    SDecoder    decoder = {0};
    int32_t     bodyLen = pVg->size - headSz;
    SSubmitReq2 req = {0};

    tDecoderInit(&decoder, (uint8_t*)pVg->pData + headSz, bodyLen);
    code = tDecodeSubmitReq(&decoder, &req, NULL);
    tDecoderClear(&decoder);
    if (code != TSDB_CODE_SUCCESS) {
      STMT2_ELOG("tDecodeSubmitReq failed when patching table meta for retry, code:%s", tstrerror(code));
      goto _exit;
    }
    if (req.raw) {
      tDestroySubmitReq(&req, TSDB_MSG_FLG_DECODE);
      SVgDataBlocks* pRawVgDataBlock = NULL;
      code = stmtCloneRetryVgDataBlock(pVg, &pRawVgDataBlock);
      if (code != TSDB_CODE_SUCCESS) {
        goto _exit;
      }
      if (taosArrayPush(pNewVgDataBlocks, &pRawVgDataBlock) == NULL) {
        stmtFreeSingleVgDataBlock(&pRawVgDataBlock);
        code = terrno;
        goto _exit;
      }
      continue;
    }

    int32_t nTb = (int32_t)taosArrayGetSize(req.aSubmitTbData);
    for (int32_t t = 0; t < nTb; ++t) {
      SStmtRetryTbPatch patch = {.vgId = pVg->vg.vgId};
      char              retryTbName[TSDB_TABLE_NAME_LEN] = {0};
      SSubmitTbData*    pRow = taosArrayGet(req.aSubmitTbData, t);
      if (stbPatch.valid && pRow->suid == stbPatch.oldSuid) {
        pRow->suid = stbPatch.newSuid;
        pRow->sver = stbPatch.sver;
        if (pRow->pCreateTbReq != NULL && pRow->pCreateTbReq->type == TSDB_CHILD_TABLE) {
          pRow->pCreateTbReq->ctb.suid = stbPatch.newSuid;
        }
      }
      code = stmtFetchOneRetryTbMetaPatch(pStmt, pRequest, pRow, t, nTb, &patch, retryTbName);
      if ((code == TSDB_CODE_TDB_TABLE_NOT_EXIST || code == TSDB_CODE_PAR_TABLE_NOT_EXIST) && retryTbName[0] != '\0') {
        code = stmtBuildRetryCreateTbReq(pStmt, pRequest, retryTbName, pRow, &patch);
        if (code == TSDB_CODE_SUCCESS) {
          code = stmtMoveRetryTbDataToVg(pVgReqs, patch.vgId, pRow);
          if (code != TSDB_CODE_SUCCESS) {
            tDestroySubmitReq(&req, TSDB_MSG_FLG_DECODE);
            goto _exit;
          }
          continue;
        }
      }
      if (code != TSDB_CODE_SUCCESS) {
        tDestroySubmitReq(&req, TSDB_MSG_FLG_DECODE);
        goto _exit;
      }
      pRow->uid = (int64_t)patch.uid;
      pRow->suid = (int64_t)patch.suid;
      pRow->sver = patch.sver;
      code = stmtMoveRetryTbDataToVg(pVgReqs, patch.vgId, pRow);
      if (code != TSDB_CODE_SUCCESS) {
        tDestroySubmitReq(&req, TSDB_MSG_FLG_DECODE);
        goto _exit;
      }
    }
    tDestroySubmitReq(&req, TSDB_MSG_FLG_DECODE);
  }

  for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pVgReqs); ++i) {
    SStmtRetryVgReq* pVgReq = taosArrayGet(pVgReqs, i);
    SVgDataBlocks*   pVgDataBlock = NULL;
    code = stmtBuildRetryVgDataBlock(pStmt, pVgReq, &pVgDataBlock);
    if (code != TSDB_CODE_SUCCESS) {
      goto _exit;
    }
    if (taosArrayPush(pNewVgDataBlocks, &pVgDataBlock) == NULL) {
      stmtFreeSingleVgDataBlock(&pVgDataBlock);
      code = terrno;
      goto _exit;
    }
  }

  stmtFreeVgDataBlocksForRetry(pStmt);
  pStmt->pVgDataBlocksForRetry = pNewVgDataBlocks;
  pNewVgDataBlocks = NULL;

_exit:
  stmtDestroyRetryVgReqs(pVgReqs);
  if (pNewVgDataBlocks != NULL) {
    taosArrayDestroyEx(pNewVgDataBlocks, stmtFreeSingleVgDataBlock);
  }
  return code;
}

// Reused fixed-table statements do not reparse, so their new request may have no tableList/dbList for refreshMeta.
// TABLE_NOT_EXIST retry can still resolve the table from the retained stmt block and fetch fresh meta by name.
static bool stmtCanPatchTableMetaAfterRefresh(int32_t code) {
  return code == TSDB_CODE_SUCCESS || code == TSDB_CODE_APP_ERROR || code == TSDB_CODE_PAR_TABLE_NOT_EXIST ||
         code == TSDB_CODE_TDB_TABLE_NOT_EXIST;
}

static bool stmtIsSchemaVersionRetryError(int32_t err) {
  return (bool)(NEED_CLIENT_REFRESH_TBLMETA_ERROR(err) || err == TSDB_CODE_TDB_IVD_TB_SCHEMA_VERSION);
}

static void stmtFreeTbBuf(void* buf) {
  void* pBuf = *(void**)buf;
  taosMemoryFree(pBuf);
}

static void stmtDestroyTableColArray(SArray* pCols) {
  if (pCols == NULL) {
    return;
  }
  int32_t n = (int32_t)taosArrayGetSize(pCols);
  for (int32_t i = 0; i < n; ++i) {
    SRow* p = taosArrayGetP(pCols, i);
    tRowDestroy(p);
  }
  taosArrayDestroy(pCols);
}

static void stmtFreeTbCols(void* buf) {
  SArray** p = (SArray**)buf;
  SArray*  pCols = *p;
  stmtDestroyTableColArray(pCols);
  *p = NULL;
}

static int32_t stmtCleanSQLInfo(STscStmt2* pStmt) {
  STMT2_TLOG_E("start to free SQL info");

  taosMemoryFree(pStmt->sql.pBindInfo);
  taosMemoryFree(pStmt->sql.queryRes.fields);
  taosMemoryFree(pStmt->sql.queryRes.userFields);
  taosMemoryFree(pStmt->sql.sqlStr);
  taosMemoryFree(pStmt->sql.sqlOriginal);
  taosMemoryFree(pStmt->sql.queryBoundCols);
  taosArrayDestroy(pStmt->sql.insertDbList);
  taosArrayDestroy(pStmt->sql.insertTableList);
  qDestroyQuery(pStmt->sql.pQuery);
  taosArrayDestroy(pStmt->sql.nodeList);
  taosHashCleanup(pStmt->sql.pVgHash);
  pStmt->sql.pVgHash = NULL;
  taosHashCleanup(pStmt->pRetryTagHash);
  pStmt->pRetryTagHash = NULL;
  if (pStmt->sql.fixValueTags) {
    pStmt->sql.fixValueTags = false;
    tdDestroySVCreateTbReq(pStmt->sql.fixValueTbReq);
    taosMemoryFreeClear(pStmt->sql.fixValueTbReq);
    pStmt->sql.fixValueTbReq = NULL;
  }

  void* pIter = taosHashIterate(pStmt->sql.pTableCache, NULL);
  while (pIter) {
    SStmtTableCache* pCache = (SStmtTableCache*)pIter;

    qDestroyStmtDataBlock(pCache->pDataCtx);
    qDestroyBoundColInfo(pCache->boundTags);
    taosMemoryFreeClear(pCache->boundTags);

    pIter = taosHashIterate(pStmt->sql.pTableCache, pIter);
  }
  taosHashCleanup(pStmt->sql.pTableCache);
  pStmt->sql.pTableCache = NULL;

  STMT_ERR_RET(stmtCleanExecInfo(pStmt, false, true));
  STMT_ERR_RET(stmtCleanBindInfo(pStmt));
  stmtFreeVgDataBlocksForRetry(pStmt);

  taos_free_result(pStmt->sql.siInfo.pRequest);
  if (pStmt->sql.siInfo.pVgroupList != NULL) {
    qDestroyStmtVgroupList(pStmt->sql.siInfo.pVgroupList);
    pStmt->sql.siInfo.pVgroupList = NULL;
  }
  taosHashCleanup(pStmt->sql.siInfo.pVgroupHash);
  tSimpleHashCleanup(pStmt->sql.siInfo.pTableHash);
  tSimpleHashCleanup(pStmt->sql.siInfo.pTableRowDataHash);
  tSimpleHashCleanup(pStmt->sql.predicateCols);
  taosArrayDestroyEx(pStmt->sql.siInfo.tbBuf.pBufList, stmtFreeTbBuf);
  taosMemoryFree(pStmt->sql.siInfo.pTSchema);
  qDestroyStmtDataBlock(pStmt->sql.siInfo.pDataCtx);
  taosArrayDestroyEx(pStmt->sql.siInfo.pTableCols, stmtFreeTbCols);
  pStmt->sql.siInfo.pTableCols = NULL;

  // Free field cache for columnar binding
  if (pStmt->sql.cachedFields != NULL) {
    taos_stmt2_free_fields((TAOS_STMT2*)pStmt, pStmt->sql.cachedFields);
    pStmt->sql.cachedFields = NULL;
  }
  taosMemoryFreeClear(pStmt->sql.siInfo.dbname);

  (void)memset(&pStmt->sql, 0, sizeof(pStmt->sql));
  pStmt->sql.siInfo.tableColsReady = true;
  pStmt->invalidateSchemaCache = false;

  STMT2_TLOG_E("end to free SQL info");

  return TSDB_CODE_SUCCESS;
}

static int32_t stmtTryAddTableVgroupInfo(STscStmt2* pStmt, int32_t* vgId) {
  if (*vgId >= 0 && taosHashGet(pStmt->sql.pVgHash, (const char*)vgId, sizeof(*vgId))) {
    return TSDB_CODE_SUCCESS;
  }

  SVgroupInfo      vgInfo = {0};
  SRequestConnInfo conn = {.pTrans = pStmt->taos->pAppInfo->pTransporter,
                           .requestId = pStmt->exec.pRequest->requestId,
                           .requestObjRefId = pStmt->exec.pRequest->self,
                           .mgmtEps = getEpSet_s(&pStmt->taos->pAppInfo->mgmtEp)};

  int32_t code = catalogGetTableHashVgroup(pStmt->pCatalog, &conn, &pStmt->bInfo.sname, &vgInfo);
  if (TSDB_CODE_SUCCESS != code) {
    STMT2_ELOG("fail to get vgroup info from catalog, code:%d", code);
    return code;
  }

  code =
      taosHashPut(pStmt->sql.pVgHash, (const char*)&vgInfo.vgId, sizeof(vgInfo.vgId), (char*)&vgInfo, sizeof(vgInfo));
  if (TSDB_CODE_SUCCESS != code) {
    STMT2_ELOG("fail to put vgroup info, code:%d", code);
    return code;
  }

  *vgId = vgInfo.vgId;

  return TSDB_CODE_SUCCESS;
}

static int32_t stmtFetchTableMetaAndValidate(STscStmt2* pStmt, STableMeta** ppTableMeta) {
  STableMeta*      pTableMeta = NULL;
  SRequestConnInfo conn = {.pTrans = pStmt->taos->pAppInfo->pTransporter,
                           .requestId = pStmt->exec.pRequest->requestId,
                           .requestObjRefId = pStmt->exec.pRequest->self,
                           .mgmtEps = getEpSet_s(&pStmt->taos->pAppInfo->mgmtEp)};
  int32_t          code = catalogGetTableMeta(pStmt->pCatalog, &conn, &pStmt->bInfo.sname, &pTableMeta);

  pStmt->stat.ctgGetTbMetaNum++;

  if (TSDB_CODE_PAR_TABLE_NOT_EXIST == code) {
    STMT2_ELOG("tb %s does not exist", pStmt->bInfo.tbFName);
    (void)stmtCleanBindInfo(pStmt);

    if (!pStmt->sql.autoCreateTbl) {
      STMT2_ELOG("table %s does not exist and autoCreateTbl is disabled", pStmt->bInfo.tbFName);
      STMT_ERR_RET(TSDB_CODE_PAR_TABLE_NOT_EXIST);
    }

    STMT_ERR_RET(code);
  }

  STMT_ERR_RET(code);

  if (pStmt->bInfo.tbSuid != pTableMeta->suid) {
    STMT2_ELOG("table %s is in other stable, suid:0x%" PRIx64 " != 0x%" PRIx64, pStmt->bInfo.tbFName,
               pStmt->bInfo.tbSuid, pTableMeta->suid);
    taosMemoryFree(pTableMeta);
    STMT_ERR_RET(TSDB_CODE_TDB_TABLE_IN_OTHER_STABLE);
  }

  pStmt->bInfo.tbVgId = pTableMeta->vgId;
  *ppTableMeta = pTableMeta;

  return TSDB_CODE_SUCCESS;
}

static int32_t stmtGetTableMetaAndValidate(STscStmt2* pStmt, uint64_t* uid, uint64_t* suid, int32_t* vgId,
                                           int8_t* tableType) {
  STableMeta* pTableMeta = NULL;
  STMT_ERR_RET(stmtFetchTableMetaAndValidate(pStmt, &pTableMeta));

  *uid = pTableMeta->uid;
  *suid = pTableMeta->suid;
  *vgId = pTableMeta->vgId;
  *tableType = pTableMeta->tableType;
  taosMemoryFree(pTableMeta);

  return TSDB_CODE_SUCCESS;
}

static int32_t stmtRebuildDataBlock(STscStmt2* pStmt, STableDataCxt* pDataBlock, STableDataCxt** newBlock, uint64_t uid,
                                    uint64_t suid, int32_t vgId) {
  STMT_ERR_RET(stmtTryAddTableVgroupInfo(pStmt, &vgId));
  STMT_ERR_RET(qRebuildStmtDataBlock(newBlock, pDataBlock, uid, suid, vgId, pStmt->sql.autoCreateTbl));

  STMT2_DLOG("uid:%" PRId64 ", rebuild table data context, vgId:%d", uid, vgId);

  return TSDB_CODE_SUCCESS;
}

static bool stmtTableSchemaMatches(const STableMeta* pOldMeta, const STableMeta* pNewMeta) {
  if (pOldMeta == NULL || pNewMeta == NULL ||
      pOldMeta->tableInfo.numOfColumns != pNewMeta->tableInfo.numOfColumns ||
      pOldMeta->tableInfo.numOfTags != pNewMeta->tableInfo.numOfTags ||
      pOldMeta->tableInfo.precision != pNewMeta->tableInfo.precision ||
      pOldMeta->tableInfo.numOfPKs != pNewMeta->tableInfo.numOfPKs ||
      pOldMeta->tableInfo.rowSize != pNewMeta->tableInfo.rowSize) {
    return false;
  }

  int32_t numOfCols = TABLE_TOTAL_COL_NUM(pOldMeta);
  for (int32_t i = 0; i < numOfCols; ++i) {
    const SSchema* pOldSchema = &pOldMeta->schema[i];
    const SSchema* pNewSchema = &pNewMeta->schema[i];
    if (pOldSchema->type != pNewSchema->type || pOldSchema->flags != pNewSchema->flags ||
        pOldSchema->colId != pNewSchema->colId || pOldSchema->bytes != pNewSchema->bytes ||
        strcmp(pOldSchema->name, pNewSchema->name) != 0) {
      return false;
    }
  }

  if ((pOldMeta->schemaExt == NULL) != (pNewMeta->schemaExt == NULL)) {
    return false;
  }
  if (pOldMeta->schemaExt != NULL) {
    for (int32_t i = 0; i < pOldMeta->tableInfo.numOfColumns; ++i) {
      const SSchemaExt* pOldExt = &pOldMeta->schemaExt[i];
      const SSchemaExt* pNewExt = &pNewMeta->schemaExt[i];
      if (pOldExt->colId != pNewExt->colId || pOldExt->typeMod != pNewExt->typeMod) {
        return false;
      }
    }
  }

  return true;
}

static bool stmtNormalTableSchemaMatches(const STableMeta* pOldMeta, const STableMeta* pNewMeta) {
  return pOldMeta != NULL && pNewMeta != NULL && pOldMeta->tableType == TSDB_NORMAL_TABLE &&
         pNewMeta->tableType == TSDB_NORMAL_TABLE && stmtTableSchemaMatches(pOldMeta, pNewMeta);
}

static int32_t stmtRemoveNormalTableCache(STscStmt2* pStmt, uint64_t uid) {
  SStmtTableCache* pCache = taosHashGet(pStmt->sql.pTableCache, &uid, sizeof(uid));
  if (pCache == NULL) {
    return TSDB_CODE_SUCCESS;
  }

  SStmtTableCache cache = *pCache;
  int32_t         code = taosHashRemove(pStmt->sql.pTableCache, &uid, sizeof(uid));
  if (code != TSDB_CODE_SUCCESS) {
    STMT2_WLOG("failed to remove stale normal table cache, uid:0x%" PRIx64 ", code:%s", uid, tstrerror(code));
    return code;
  }

  qDestroyStmtDataBlock(cache.pDataCtx);
  qDestroyBoundColInfo(cache.boundTags);
  taosMemoryFree(cache.boundTags);

  return TSDB_CODE_SUCCESS;
}

static int32_t stmtRefreshNormalTableCache(STscStmt2* pStmt, uint64_t oldUid, STableDataCxt* pBlock,
                                           const STableMeta* pTableMeta) {
  if (pStmt->sql.type != STMT_TYPE_MULTI_INSERT) {
    return TSDB_CODE_SUCCESS;
  }

  uint64_t         newUid = pTableMeta->uid;
  SStmtTableCache* pOldCache = taosHashGet(pStmt->sql.pTableCache, &oldUid, sizeof(oldUid));
  bool             hasOldCache = (pOldCache != NULL);
  SStmtTableCache  oldCache = {0};
  if (hasOldCache) {
    oldCache = *pOldCache;
  }

  if (oldUid != newUid && taosHashGet(pStmt->sql.pTableCache, &newUid, sizeof(newUid)) != NULL) {
    return stmtRemoveNormalTableCache(pStmt, oldUid);
  }

  STableDataCxt* pCachedBlock = NULL;
  STMT_ERR_RET(qCloneStmtDataBlock(&pCachedBlock, pBlock, true));

  STableMeta* pCachedMeta = stmtCloneTableMetaForRetry(pTableMeta);
  if (pCachedMeta == NULL) {
    qDestroyStmtDataBlock(pCachedBlock);
    return terrno;
  }
  taosMemoryFree(pCachedBlock->pMeta);
  pCachedBlock->pMeta = pCachedMeta;
  pCachedBlock->pData->uid = pTableMeta->uid;
  pCachedBlock->pData->suid = pTableMeta->suid;
  pCachedBlock->pData->sver = pTableMeta->sversion;
  if (pCachedBlock->pSchema != NULL) {
    pCachedBlock->pSchema->version = pTableMeta->sversion;
  }

  SStmtTableCache cache = {.pDataCtx = pCachedBlock, .boundTags = NULL};
  int32_t         code = taosHashPut(pStmt->sql.pTableCache, &newUid, sizeof(newUid), &cache, sizeof(cache));
  if (code != TSDB_CODE_SUCCESS) {
    qDestroyStmtDataBlock(pCachedBlock);
    return code;
  }

  if (hasOldCache && oldUid != newUid) {
    code = taosHashRemove(pStmt->sql.pTableCache, &oldUid, sizeof(oldUid));
    if (code != TSDB_CODE_SUCCESS) {
      int32_t rollbackCode = taosHashRemove(pStmt->sql.pTableCache, &newUid, sizeof(newUid));
      if (rollbackCode == TSDB_CODE_SUCCESS) {
        qDestroyStmtDataBlock(pCachedBlock);
      } else {
        STMT2_ELOG("failed to roll back normal table cache, old uid:0x%" PRIx64 ", new uid:0x%" PRIx64 ", code:%s",
                   oldUid, newUid, tstrerror(rollbackCode));
      }
      return code;
    }
  }

  if (hasOldCache) {
    qDestroyStmtDataBlock(oldCache.pDataCtx);
    qDestroyBoundColInfo(oldCache.boundTags);
    taosMemoryFree(oldCache.boundTags);
  }

  return TSDB_CODE_SUCCESS;
}

// pTableMeta is consumed on every return path.
static int32_t stmtRefreshNormalTableBlock(STscStmt2* pStmt, STableDataCxt* pBlock, STableMeta* pTableMeta,
                                           const char* tbName, bool updateBindInfo) {
  STableMeta* pOldMeta = qGetTableMetaInDataBlock(pBlock);
  if (pOldMeta != NULL && pOldMeta->uid == pTableMeta->uid && pOldMeta->vgId == pTableMeta->vgId &&
      pOldMeta->sversion == pTableMeta->sversion) {
    if (updateBindInfo) {
      pStmt->bInfo.tbUid = pTableMeta->uid;
      pStmt->bInfo.tbSuid = pTableMeta->suid;
      pStmt->bInfo.tbVgId = pTableMeta->vgId;
      pStmt->bInfo.tbType = pTableMeta->tableType;
      pStmt->bInfo.needParse = false;
    }
    taosMemoryFree(pTableMeta);
    return TSDB_CODE_SUCCESS;
  }

  if (!stmtNormalTableSchemaMatches(pOldMeta, pTableMeta)) {
    STMT2_ELOG("normal table %s schema changed after recreation, old uid:0x%" PRIx64 ", new uid:0x%" PRIx64, tbName,
               pOldMeta == NULL ? 0 : pOldMeta->uid, pTableMeta->uid);
    taosMemoryFree(pTableMeta);
    return TSDB_CODE_TDB_INVALID_TABLE_SCHEMA_VER;
  }

  uint64_t oldUid = pOldMeta->uid;
  int32_t  vgId = pTableMeta->vgId;
  int32_t  code = stmtTryAddTableVgroupInfo(pStmt, &vgId);
  if (code != TSDB_CODE_SUCCESS) {
    taosMemoryFree(pTableMeta);
    return code;
  }

  pTableMeta->vgId = vgId;
  code = stmtRefreshNormalTableCache(pStmt, oldUid, pBlock, pTableMeta);
  if (code != TSDB_CODE_SUCCESS) {
    taosMemoryFree(pTableMeta);
    return code;
  }

  taosMemoryFree(pBlock->pMeta);
  pBlock->pMeta = pTableMeta;
  pBlock->pData->uid = pTableMeta->uid;
  pBlock->pData->suid = pTableMeta->suid;
  pBlock->pData->sver = pTableMeta->sversion;
  if (pBlock->pSchema != NULL) {
    pBlock->pSchema->version = pTableMeta->sversion;
  }

  if (updateBindInfo) {
    pStmt->bInfo.tbUid = pTableMeta->uid;
    pStmt->bInfo.tbSuid = pTableMeta->suid;
    pStmt->bInfo.tbVgId = vgId;
    pStmt->bInfo.tbType = pTableMeta->tableType;
    pStmt->bInfo.needParse = false;
    pStmt->bInfo.inExecCache = true;

    if (pStmt->exec.pCurrTbData != NULL) {
      pStmt->exec.pCurrTbData->uid = pTableMeta->uid;
      pStmt->exec.pCurrTbData->suid = pTableMeta->suid;
      pStmt->exec.pCurrTbData->sver = pTableMeta->sversion;
    }
  }

  STMT2_DLOG("normal table %s cache refreshed, uid:0x%" PRIx64 " -> 0x%" PRIx64, tbName, oldUid, pTableMeta->uid);

  return TSDB_CODE_SUCCESS;
}

static int32_t stmtGetFromCache(STscStmt2* pStmt) {
  if (pStmt->sql.stbInterlaceMode && pStmt->sql.siInfo.pDataCtx) {
    pStmt->bInfo.needParse = false;
    pStmt->bInfo.inExecCache = false;
    return TSDB_CODE_SUCCESS;
  }

  pStmt->bInfo.needParse = true;
  pStmt->bInfo.inExecCache = false;

  if (NULL == pStmt->pCatalog) {
    STMT_ERR_RET(catalogGetHandle(pStmt->taos->pAppInfo->clusterId, &pStmt->pCatalog));
    pStmt->sql.siInfo.pCatalog = pStmt->pCatalog;
  }

  // Failed execution discards this container but retains SQL templates. Parse
  // must recreate it before a cached template can become an execution block.
  if (pStmt->exec.pBlockHash == NULL) {
    return TSDB_CODE_SUCCESS;
  }

  STableDataCxt** pCxtInExec = taosHashGet(pStmt->exec.pBlockHash, pStmt->bInfo.tbFName, strlen(pStmt->bInfo.tbFName));
  if (pCxtInExec) {
    pStmt->bInfo.needParse = false;
    pStmt->bInfo.inExecCache = true;

    pStmt->exec.pCurrBlock = *pCxtInExec;

    if (pStmt->sql.autoCreateTbl) {
      STMT2_DLOG("reuse stmt block for tb %s in execBlock", pStmt->bInfo.tbFName);
      return TSDB_CODE_SUCCESS;
    }
  }

  if (NULL == pStmt->sql.pTableCache || taosHashGetSize(pStmt->sql.pTableCache) <= 0) {
    if (pStmt->bInfo.inExecCache) {
      pStmt->bInfo.needParse = false;
      STMT2_DLOG("reuse stmt block for tb %s in execBlock", pStmt->bInfo.tbFName);
      return TSDB_CODE_SUCCESS;
    }

    STMT2_DLOG("no stmt block cache for tb %s", pStmt->bInfo.tbFName);

    return TSDB_CODE_SUCCESS;
  }

  if (pStmt->sql.autoCreateTbl) {
    SStmtTableCache* pCache = taosHashGet(pStmt->sql.pTableCache, &pStmt->bInfo.tbSuid, sizeof(pStmt->bInfo.tbSuid));
    if (pCache) {
      pStmt->bInfo.needParse = false;
      pStmt->bInfo.tbUid = 0;

      STableDataCxt* pNewBlock = NULL;
      STMT_ERR_RET(stmtRebuildDataBlock(pStmt, pCache->pDataCtx, &pNewBlock, 0, pStmt->bInfo.tbSuid, -1));

      if (taosHashPut(pStmt->exec.pBlockHash, pStmt->bInfo.tbFName, strlen(pStmt->bInfo.tbFName), &pNewBlock,
                      POINTER_BYTES)) {
        STMT_ERR_RET(terrno);
      }

      pStmt->exec.pCurrBlock = pNewBlock;

      STMT2_DLOG("reuse stmt block for tb %s in sqlBlock, suid:0x%" PRIx64, pStmt->bInfo.tbFName, pStmt->bInfo.tbSuid);

      return TSDB_CODE_SUCCESS;
    }

    STMT_RET(stmtCleanBindInfo(pStmt));
  }

  STableMeta* pTableMeta = NULL;
  STMT_ERR_RET(stmtFetchTableMetaAndValidate(pStmt, &pTableMeta));

  uint64_t uid = pTableMeta->uid;
  uint64_t suid = pTableMeta->suid;
  int32_t  vgId = pTableMeta->vgId;
  int8_t   tableType = pTableMeta->tableType;

  uint64_t cacheUid = (TSDB_CHILD_TABLE == tableType) ? suid : uid;

  if (tableType == TSDB_NORMAL_TABLE && pStmt->bInfo.inExecCache) {
    return stmtRefreshNormalTableBlock(pStmt, pStmt->exec.pCurrBlock, pTableMeta, pStmt->bInfo.tbFName, true);
  }

  taosMemoryFree(pTableMeta);

  if (uid == pStmt->bInfo.tbUid) {
    pStmt->bInfo.needParse = false;

    STMT2_DLOG("tb %s is current table", pStmt->bInfo.tbFName);

    return TSDB_CODE_SUCCESS;
  }

  if (pStmt->bInfo.inExecCache) {
    SStmtTableCache* pCache = taosHashGet(pStmt->sql.pTableCache, &cacheUid, sizeof(cacheUid));
    if (NULL == pCache) {
      STMT2_ELOG("table [%s, %" PRIx64 ", %" PRIx64 "] found in exec blockHash, but not in sql blockHash",
                 pStmt->bInfo.tbFName, uid, cacheUid);

      STMT_ERR_RET(TSDB_CODE_APP_ERROR);
    }

    pStmt->bInfo.needParse = false;

    pStmt->bInfo.tbUid = uid;
    pStmt->bInfo.tbSuid = suid;
    pStmt->bInfo.tbType = tableType;
    pStmt->bInfo.boundTags = pCache->boundTags;
    pStmt->bInfo.tagsCached = true;

    STMT2_DLOG("tb %s in execBlock list, set to current", pStmt->bInfo.tbFName);

    return TSDB_CODE_SUCCESS;
  }

  SStmtTableCache* pCache = taosHashGet(pStmt->sql.pTableCache, &cacheUid, sizeof(cacheUid));
  if (pCache) {
    pStmt->bInfo.needParse = false;

    pStmt->bInfo.tbUid = uid;
    pStmt->bInfo.tbSuid = suid;
    pStmt->bInfo.tbType = tableType;
    pStmt->bInfo.boundTags = pCache->boundTags;
    pStmt->bInfo.tagsCached = true;

    STableDataCxt* pNewBlock = NULL;
    STMT_ERR_RET(stmtRebuildDataBlock(pStmt, pCache->pDataCtx, &pNewBlock, uid, suid, vgId));

    if (taosHashPut(pStmt->exec.pBlockHash, pStmt->bInfo.tbFName, strlen(pStmt->bInfo.tbFName), &pNewBlock,
                    POINTER_BYTES)) {
      STMT_ERR_RET(terrno);
    }

    pStmt->exec.pCurrBlock = pNewBlock;

    tscDebug("tb %s in sqlBlock list, set to current", pStmt->bInfo.tbFName);

    return TSDB_CODE_SUCCESS;
  }

  if (tableType == TSDB_NORMAL_TABLE) {
    pStmt->exec.pCurrBlock = NULL;
    pStmt->bInfo.tbUid = uid;
    pStmt->bInfo.tbSuid = suid;
    pStmt->bInfo.tbVgId = vgId;
    pStmt->bInfo.tbType = tableType;
    pStmt->bInfo.needParse = true;
    pStmt->bInfo.inExecCache = false;
    return TSDB_CODE_SUCCESS;
  }

  STMT_ERR_RET(stmtCleanBindInfo(pStmt));

  return TSDB_CODE_SUCCESS;
}

static int32_t stmtInvalidateSchemaCache(STscStmt2* pStmt) {
  bool interlace = pStmt->sql.stbInterlaceMode;
  if (interlace) {
    // Batch packing has completed. Stop its idle worker before freeing the template.
    // Do not wait on asyncExecSem here: this may run inside the execution callback.
    stmtStopBindThread(pStmt);
    pStmt->bInfo.boundColsCached = false;
    pStmt->bInfo.tagsCached = false;
  }
  char* sql = pStmt->sql.sqlStr;
  char* original = pStmt->sql.sqlOriginal;
  int32_t sqlLen = pStmt->sql.sqlLen;
  void* charset = pStmt->sql.sqlCharsetCxt;
  pStmt->sql.sqlStr = NULL;
  pStmt->sql.sqlOriginal = NULL;
  int32_t code = stmtCleanSQLInfo(pStmt);
  pStmt->sql.sqlStr = sql;
  pStmt->sql.sqlOriginal = original;
  pStmt->sql.sqlLen = sqlLen;
  pStmt->sql.sqlCharsetCxt = charset;
  if (code != TSDB_CODE_SUCCESS) return code;
  memset(&pStmt->bInfo, 0, sizeof(pStmt->bInfo));
  pStmt->bInfo.needParse = true;
  pStmt->sql.status = STMT_PREPARE;
  pStmt->sql.pTableCache = taosHashInit(100, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
  if (pStmt->sql.pTableCache == NULL) return terrno;
  if (interlace) {
    pStmt->sql.stbInterlaceMode = true;
    pStmt->sql.siInfo.transport = pStmt->taos->pAppInfo->pTransporter;
    pStmt->sql.siInfo.acctId = pStmt->taos->acctId;
    const char* db = pStmt->db != NULL && pStmt->db[0] != '\0' ? pStmt->db : pStmt->taos->db;
    STMT_ERR_RET(stmtDupSiInfoDbname(&pStmt->sql.siInfo, db));
    pStmt->sql.siInfo.mgmtEpSet = getEpSet_s(&pStmt->taos->pAppInfo->mgmtEp);
    pStmt->sql.siInfo.pCatalog = pStmt->pCatalog;
    STMT_ERR_RET(stmtResetStbInterlaceCache(pStmt));
  }
  pStmt->invalidateSchemaCache = false;
  return TSDB_CODE_SUCCESS;
}

static int32_t stmtResetStmt(STscStmt2* pStmt) {
  STMT_ERR_RET(stmtCleanSQLInfo(pStmt));

  pStmt->sql.pTableCache = taosHashInit(100, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
  if (NULL == pStmt->sql.pTableCache) {
    STMT2_ELOG("fail to allocate memory for pTableCache in stmtResetStmt:%s", tstrerror(terrno));
    STMT_ERR_RET(terrno);
  }

  pStmt->sql.status = STMT_INIT;

  return TSDB_CODE_SUCCESS;
}

static void stmtAsyncOutput(STscStmt2* pStmt, void* param) {
  SStmtQNode* pParam = (SStmtQNode*)param;

  if (pParam->restoreTbCols) {
    for (int32_t i = 0; i < pStmt->sql.siInfo.pTableColsIdx; ++i) {
      SArray** p = (SArray**)TARRAY_GET_ELEM(pStmt->sql.siInfo.pTableCols, i);
      if (*p != NULL) {
        stmtDestroyTableColArray(*p);
      }
      *p = taosArrayInit(20, POINTER_BYTES);
      if (*p == NULL) {
        atomic_store_32(&pStmt->errCode, terrno);
      }
    }
    pStmt->sql.siInfo.pTableColsIdx = 0;
    atomic_store_8((int8_t*)&pStmt->sql.siInfo.tableColsReady, true);
    STMT2_TLOG_E("restore pTableCols finished");
  } else {
    int64_t startUs = taosGetTimestampUs();
    pStmt->stat.asyncQueueWaitUs += startUs - pParam->enqueueUs;
    int code = qAppendStmt2TableOutput(pStmt->sql.pQuery, pStmt->sql.pVgHash, &pParam->tblData, pStmt->exec.pCurrBlock,
                                       &pStmt->sql.siInfo, pParam->pCreateTbReq);
    // The parser consumes the request on both success and failure.
    pParam->pCreateTbReq = NULL;
    pStmt->stat.asyncAppendUs += taosGetTimestampUs() - startUs;
    pStmt->stat.asyncTaskNum++;
    if (code != TSDB_CODE_SUCCESS) {
      STMT2_ELOG("async append stmt output failed, tbname:%s, err:%s", pParam->tblData.tbName, tstrerror(code));
      atomic_store_32(&pStmt->errCode, code);
      if (pParam->tblData.aCol != NULL) {
        if (pStmt->exec.pCurrBlock != NULL && pStmt->exec.pCurrBlock->pData != NULL &&
            pStmt->exec.pCurrBlock->pData->aRowP == pParam->tblData.aCol) {
          pStmt->exec.pCurrBlock->pData->aRowP = NULL;
        }
        stmtDestroyTableColArray(pParam->tblData.aCol);
        pParam->tblData.aCol = NULL;
      }
    }
    (void)atomic_sub_fetch_64(&pStmt->sql.siInfo.tbRemainNum, 1);
  }
}

static void* stmtBindThreadFunc(void* param) {
  setThreadName("stmt2Bind");

  STscStmt2* pStmt = (STscStmt2*)param;
  STMT2_DLOG_E("stmt2 bind thread started");

  while (true) {
    SStmtQNode* asyncParam = NULL;

    if (!stmtDequeue(pStmt, &asyncParam)) {
      if (atomic_load_8((int8_t*)&pStmt->queue.stopQueue) &&
          0 == atomic_load_64((int64_t*)&pStmt->queue.qRemainNum)) {
        STMT2_DLOG_E("queue is empty and stopQueue is set, thread will exit");
        break;
      }
      continue;
    }

    stmtAsyncOutput(pStmt, asyncParam);
  }

  STMT2_DLOG_E("stmt2 bind thread stopped");
  return NULL;
}

static int32_t stmtStartBindThread(STscStmt2* pStmt) {
  TdThreadAttr thAttr;
  int32_t code = taosThreadAttrInit(&thAttr);
  if (code != TSDB_CODE_SUCCESS) return code;
  code = taosThreadAttrSetDetachState(&thAttr, PTHREAD_CREATE_JOINABLE);
  if (code == TSDB_CODE_SUCCESS) {
    code = taosThreadCreate(&pStmt->bindThread, &thAttr, stmtBindThreadFunc, pStmt);
  }
  (void)taosThreadAttrDestroy(&thAttr);
  if (code == TSDB_CODE_SUCCESS) pStmt->bindThreadInUse = true;
  return code;
}

static int32_t stmtInitQueue(STscStmt2* pStmt) {
  int32_t code = taosThreadMutexInit(&pStmt->queue.mutex, NULL);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  code = taosThreadCondInit(&pStmt->queue.waitCond, NULL);
  if (code != TSDB_CODE_SUCCESS) {
    (void)taosThreadMutexDestroy(&pStmt->queue.mutex);
    return code;
  }
  pStmt->bindQueueInited = true;
  pStmt->sql.siInfo.pTableHashMutex = &pStmt->queue.mutex;
  STMT_ERR_RET(stmtAllocQNodeFromBuf(&pStmt->sql.siInfo.tbBuf, (void**)&pStmt->queue.head));
  pStmt->queue.head->next = NULL;
  pStmt->queue.tail = pStmt->queue.head;

  return TSDB_CODE_SUCCESS;
}

static int32_t stmtIniAsyncBind(STscStmt2* pStmt) {
  int32_t code = taosThreadMutexInit(&pStmt->asyncBindParam.mutex, NULL);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  code = taosThreadCondInit(&pStmt->asyncBindParam.waitCond, NULL);
  if (code != TSDB_CODE_SUCCESS) {
    (void)taosThreadMutexDestroy(&pStmt->asyncBindParam.mutex);
    return code;
  }
  pStmt->asyncBindParamInited = true;
  pStmt->asyncBindParam.asyncBindNum = 0;

  return TSDB_CODE_SUCCESS;
}

static int32_t stmtInitTableBuf(STableBufInfo* pTblBuf) {
  pTblBuf->buffUnit = sizeof(SStmtQNode);
  pTblBuf->buffSize = pTblBuf->buffUnit * 1000;
  pTblBuf->pBufList = taosArrayInit(100, POINTER_BYTES);
  if (NULL == pTblBuf->pBufList) {
    return terrno;
  }
  void* buff = taosMemoryMalloc(pTblBuf->buffSize);
  if (NULL == buff) {
    return terrno;
  }

  if (taosArrayPush(pTblBuf->pBufList, &buff) == NULL) {
    taosMemoryFree(buff);
    return terrno;
  }

  pTblBuf->pCurBuff = buff;
  pTblBuf->buffIdx = 1;
  pTblBuf->buffOffset = 0;

  return TSDB_CODE_SUCCESS;
}

TAOS_STMT2* stmtInit2(STscObj* taos, TAOS_STMT2_OPTION* pOptions) {
  STscObj*   pObj = (STscObj*)taos;
  STscStmt2* pStmt = NULL;
  int32_t    code = 0;

  pStmt = taosMemoryCalloc(1, sizeof(STscStmt2));
  if (NULL == pStmt) {
    STMT2_ELOG_E("fail to allocate memory for pStmt");
    return NULL;
  }

  pStmt->sql.pTableCache = taosHashInit(100, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
  if (NULL == pStmt->sql.pTableCache) {
    STMT2_ELOG("fail to allocate memory for pTableCache in stmtInit2:%s", tstrerror(terrno));
    taosMemoryFree(pStmt);
    return NULL;
  }

  pStmt->taos = pObj;
  if (taos->db[0] != '\0') {
    pStmt->db = taosStrdup(taos->db);
  }
  pStmt->bInfo.needParse = true;
  pStmt->sql.status = STMT_INIT;
  pStmt->errCode = TSDB_CODE_SUCCESS;

  if (NULL != pOptions) {
    (void)memcpy(&pStmt->options, pOptions, sizeof(pStmt->options));
    if (pOptions->singleStbInsert && pOptions->singleTableBindOnce) {
      pStmt->stbInterlaceMode = true;
    }

    pStmt->reqid = pOptions->reqid;
  }

  if (pStmt->stbInterlaceMode) {
    pStmt->sql.siInfo.transport = taos->pAppInfo->pTransporter;
    pStmt->sql.siInfo.acctId = taos->acctId;
    const char* siDbSrc = (pStmt->db != NULL && pStmt->db[0] != '\0') ? pStmt->db : taos->db;
    code = stmtDupSiInfoDbname(&pStmt->sql.siInfo, siDbSrc);
    if (TSDB_CODE_SUCCESS != code) {
      STMT2_ELOG("fail to dup siInfo dbname in stmtInit2:%s", tstrerror(code));
      (void)stmtClose2(pStmt);
      return NULL;
    }
    pStmt->sql.siInfo.mgmtEpSet = getEpSet_s(&pStmt->taos->pAppInfo->mgmtEp);

    pStmt->sql.siInfo.pTableHash = tSimpleHashInit(100, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY));
    if (NULL == pStmt->sql.siInfo.pTableHash) {
      STMT2_ELOG("fail to allocate memory for pTableHash:%s", tstrerror(terrno));
      (void)stmtClose2(pStmt);
      return NULL;
    }

    pStmt->sql.siInfo.pTableRowDataHash = tSimpleHashInit(100, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY));
    if (NULL == pStmt->sql.siInfo.pTableRowDataHash) {
      STMT2_ELOG("fail to allocate memory for pTableRowDataHash:%s", tstrerror(terrno));
      (void)stmtClose2(pStmt);
      return NULL;
    }

    pStmt->sql.siInfo.pTableCols = taosArrayInit(STMT_TABLE_COLS_NUM, POINTER_BYTES);
    if (NULL == pStmt->sql.siInfo.pTableCols) {
      STMT2_ELOG("fail to allocate memory for pTableCols:%s", tstrerror(terrno));
      (void)stmtClose2(pStmt);
      return NULL;
    }

    code = stmtInitTableBuf(&pStmt->sql.siInfo.tbBuf);
    if (TSDB_CODE_SUCCESS == code) {
      code = stmtInitQueue(pStmt);
    }
    if (TSDB_CODE_SUCCESS == code) {
      code = stmtStartBindThread(pStmt);
    }
    if (TSDB_CODE_SUCCESS != code) {
      terrno = code;
      STMT2_ELOG("fail to init stmt2 bind thread:%s", tstrerror(code));
      (void)stmtClose2(pStmt);
      return NULL;
    }
  }

  pStmt->sql.siInfo.tableColsReady = true;
  if (pStmt->options.asyncExecFn) {
    if (tsem_init(&pStmt->asyncExecSem, 0, 1) != 0) {
      terrno = TAOS_SYSTEM_ERROR(ERRNO);
      STMT2_ELOG("fail to init asyncExecSem:%s", tstrerror(terrno));
      (void)stmtClose2(pStmt);
      return NULL;
    }
    pStmt->asyncExecSemInited = true;
  }
  code = stmtIniAsyncBind(pStmt);
  if (TSDB_CODE_SUCCESS != code) {
    terrno = code;
    STMT2_ELOG("fail to start init asyncExecSem:%s", tstrerror(code));

    (void)stmtClose2(pStmt);
    return NULL;
  }

  pStmt->execSemWaited = false;

  // STMT_LOG_SEQ(STMT_INIT);

  STMT2_DLOG("stmt2 initialize finished, seqId:%d, db:%s, interlaceMode:%d, asyncExec:%d", pStmt->seqId, pStmt->db,
             pStmt->stbInterlaceMode, pStmt->options.asyncExecFn != NULL);

  return pStmt;
}

static int stmtSetDbName2(TAOS_STMT2* stmt, const char* dbName) {
  STscStmt2* pStmt = (STscStmt2*)stmt;
  if (dbName == NULL || dbName[0] == '\0') {
    STMT2_ELOG_E("dbname in sql is illegal");
    return TSDB_CODE_TSC_SQL_SYNTAX_ERROR;
  }

  STMT2_DLOG("dbname is specified in sql:%s", dbName);
  if (pStmt->db == NULL || pStmt->db[0] == '\0') {
    taosMemoryFreeClear(pStmt->db);
    STMT2_DLOG("dbname:%s is by sql, not by taosconnect", dbName);
    pStmt->db = taosStrdup(dbName);
    (void)strdequote(pStmt->db);
  }
  STMT_ERR_RET(stmtCreateRequest(pStmt));

  // The SQL statement specifies a database name, overriding the previously specified database
  taosMemoryFreeClear(pStmt->exec.pRequest->pDb);
  pStmt->exec.pRequest->pDb = taosStrdup(dbName);
  (void)strdequote(pStmt->exec.pRequest->pDb);
  if (pStmt->exec.pRequest->pDb == NULL) {
    return terrno;
  }
  if (pStmt->sql.stbInterlaceMode) {
    STMT_ERR_RET(stmtDupSiInfoDbname(&pStmt->sql.siInfo, pStmt->exec.pRequest->pDb));
  }
  return TSDB_CODE_SUCCESS;
}
static int32_t stmtResetStbInterlaceCache(STscStmt2* pStmt) {
  int32_t code = TSDB_CODE_SUCCESS;

  pStmt->sql.siInfo.pTableHash = tSimpleHashInit(100, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY));
  if (NULL == pStmt->sql.siInfo.pTableHash) {
    return terrno;
  }

  pStmt->sql.siInfo.pTableRowDataHash = tSimpleHashInit(100, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY));
  if (NULL == pStmt->sql.siInfo.pTableRowDataHash) {
    return terrno;
  }

  pStmt->sql.siInfo.pTableCols = taosArrayInit(STMT_TABLE_COLS_NUM, POINTER_BYTES);
  if (NULL == pStmt->sql.siInfo.pTableCols) {
    return terrno;
  }

  code = stmtInitTableBuf(&pStmt->sql.siInfo.tbBuf);

  if (TSDB_CODE_SUCCESS == code) {
    code = stmtInitQueue(pStmt);
    atomic_store_8((int8_t*)&pStmt->queue.stopQueue, false);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = stmtStartBindThread(pStmt);
  }
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t stmtWaitAsyncBind(STscStmt2* pStmt, bool waitForCallback) {
  if (!pStmt->asyncBindParamInited) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t code = taosThreadMutexLock(&pStmt->asyncBindParam.mutex);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  while (waitForCallback ? atomic_load_32(&pStmt->asyncBindParam.asyncBindNum) > 0
                         : pStmt->asyncBindParam.bindInProgress) {
    code = taosThreadCondWait(&pStmt->asyncBindParam.waitCond, &pStmt->asyncBindParam.mutex);
    if (code != TSDB_CODE_SUCCESS) {
      break;
    }
  }
  int32_t unlockCode = taosThreadMutexUnlock(&pStmt->asyncBindParam.mutex);
  return code != TSDB_CODE_SUCCESS ? code : unlockCode;
}

static void stmtStopBindThread(STscStmt2* pStmt) {
  if (pStmt->bindThreadInUse) {
    (void)taosThreadMutexLock(&pStmt->queue.mutex);
    atomic_store_8((int8_t*)&pStmt->queue.stopQueue, true);
    (void)taosThreadCondBroadcast(&pStmt->queue.waitCond);
    (void)taosThreadMutexUnlock(&pStmt->queue.mutex);

    (void)taosThreadJoin(pStmt->bindThread, NULL);
    pStmt->bindThreadInUse = false;
  }

  if (pStmt->bindQueueInited) {
    (void)taosThreadCondDestroy(&pStmt->queue.waitCond);
    (void)taosThreadMutexDestroy(&pStmt->queue.mutex);
    pStmt->bindQueueInited = false;
  }
  pStmt->sql.siInfo.pTableHashMutex = NULL;
  pStmt->queue.head = NULL;
  pStmt->queue.tail = NULL;
  pStmt->queue.qRemainNum = 0;
}

static threadlocal STscStmt2* stmtExecCallback = NULL;

static int32_t stmtWaitExecCompletion(STscStmt2* pStmt) {
  if (pStmt->asyncExecSemInited && !pStmt->execSemWaited) {
    STMT_ERR_RET(tsem_wait(&pStmt->asyncExecSem));
    pStmt->execSemWaited = true;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t stmtWaitAsyncCompletion(STscStmt2* pStmt) {
  STMT_ERR_RET(stmtWaitAsyncBind(pStmt, true));
  return stmtWaitExecCompletion(pStmt);
}

int32_t stmt2WaitForExecCompletion(TAOS_STMT2* stmt) {
  if (stmt == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return terrno;
  }
  STscStmt2* pStmt = (STscStmt2*)stmt;
  if (stmtExecCallback == pStmt) return TSDB_CODE_SUCCESS;
  return stmtWaitExecCompletion(pStmt);
}

static int32_t stmtDeepReset(STscStmt2* pStmt) {
  // Save state that needs to be preserved
  char*             db = pStmt->db;
  TAOS_STMT2_OPTION options = pStmt->options;
  bool              stbInterlaceMode = pStmt->stbInterlaceMode;

  STMT_ERR_RET(stmtWaitAsyncCompletion(pStmt));

  stmtStopBindThread(pStmt);
  pStmt->errCode = TSDB_CODE_SUCCESS;
  pStmt->insertBatchPending = false;

  // NOTE: do NOT reset until asynchronous operations have completed
  stmt2LiteralCtxReset(&pStmt->ctx);
  pStmt->literal = 0;

  // Clean all SQL and execution info (stmtCleanSQLInfo already handles most cleanup)
  pStmt->bInfo.boundColsCached = false;
  pStmt->bInfo.tbNameFlag = 0; // NOTE:
  if (stbInterlaceMode) {
    pStmt->bInfo.tagsCached = false;
  }
  STMT_ERR_RET(stmtCleanSQLInfo(pStmt));

  // Reinitialize resources (similar to stmtInit2)
  if (stbInterlaceMode) {
    pStmt->sql.siInfo.transport = pStmt->taos->pAppInfo->pTransporter;
    pStmt->sql.siInfo.acctId = pStmt->taos->acctId;
    const char* siDbSrc = (db != NULL && db[0] != '\0') ? db : pStmt->taos->db;
    STMT_ERR_RET(stmtDupSiInfoDbname(&pStmt->sql.siInfo, siDbSrc));
    pStmt->sql.siInfo.mgmtEpSet = getEpSet_s(&pStmt->taos->pAppInfo->mgmtEp);

    if (NULL == pStmt->pCatalog) {
      STMT_ERR_RET(catalogGetHandle(pStmt->taos->pAppInfo->clusterId, &pStmt->pCatalog));
    }
    pStmt->sql.siInfo.pCatalog = pStmt->pCatalog;

    STMT_ERR_RET(stmtResetStbInterlaceCache(pStmt));
  }

  // Restore preserved state
  pStmt->db = db;
  pStmt->options = options;
  pStmt->stbInterlaceMode = stbInterlaceMode;

  pStmt->sql.pTableCache = taosHashInit(100, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
  if (NULL == pStmt->sql.pTableCache) {
    STMT2_ELOG("fail to allocate memory for pTableCache in stmtDeepReset:%s", tstrerror(terrno));
    return terrno;
  }

  pStmt->bInfo.needParse = true;
  pStmt->sql.status = STMT_INIT;
  pStmt->sql.siInfo.tableColsReady = true;

  return TSDB_CODE_SUCCESS;
}

void stmtLiteralCallback(void *param, TAOS_RES *res, int code) {
  TAOS_STMT2* stmt = (TAOS_STMT2*)param;
  STscStmt2* pStmt = (STscStmt2*)stmt;

  pStmt->ctx.code  = code; // NOTE: currently taos_stmt2_xxx is NOT thread-safe

  if (pStmt->exec.pRequest == NULL) {
    // NOTE: preparing stage for literal statement by stmt2
    //       transfer `res` which is created by buildRequest
    pStmt->exec.pRequest = res;
    // The prepare round-trip ran the full session preflight and reserved a
    // MAX_CONCURRENCY slot; release it so an idle prepared literal does not hold
    // the slot or bypass the idle/connection-time checks. The execute round-trip
    // runs preflight again from launchAsyncQuery().
    clientRequestSessionRelease(pStmt->exec.pRequest);
    // NOTE: wake up waiting thread
    tsem_post(&pStmt->ctx.sem);
  } else {
    // NOTE: executing stage for literal statement by stmt2
    if (pStmt->exec.pRequest != res) {
      // NOTE: internal logic error, not recoverable!!!
      STMT2_ELOG("%s[%d]:%s():internal logic error",
          __FILE__, __LINE__, __func__);
      abort();
    }

    // Release the MAX_CONCURRENCY slot reserved by launchAsyncQuery() for this
    // execution (or clean up nothing if preflight failed) before handing the
    // result to the user or waking the waiting thread.
    clientRequestSessionRelease(pStmt->exec.pRequest);

    pStmt->exec.pRequest->metric.end = taosGetTimestampUs();

    int nr_fields = taos_num_fields(pStmt->exec.pRequest);
    if (nr_fields ||
        (pStmt->exec.pRequest &&
          pStmt->exec.pRequest->type == TSDB_SQL_RETRIEVE_EMPTY_RESULT)) {
      // NOTE: literal sql statement generates a result set
      // 1. normal query with result set
      // 2. empty result when `QueryTbNotExistAsEmpty` is set
      //    and table not exists
      pStmt->ctx.has_result_set = 1;
    }

    if (pStmt->options.asyncExecFn) {
      // NOTE: user requires asynchronous execution via `taos_stmt2_init`
      // TODO: a well-defined reentrancy protection is desired, but ...

      // NOTE: `executing` and `executed` are mutually exclusive
      pStmt->ctx.executing = 0;
      pStmt->ctx.executed = 1;

      pStmt->exec.affectedRows =
          pStmt->ctx.code == TSDB_CODE_SUCCESS && !pStmt->ctx.has_result_set &&
                  pStmt->exec.pRequest != NULL
              ? taos_affected_rows(pStmt->exec.pRequest)
              : 0;

      uint64_t wlrParentCallId = stmt2WlrExecCallId(pStmt, pStmt->exec.pRequest);
      stmt2WlrExecDone(pStmt, pStmt->ctx.code, pStmt->exec.pRequest);
      SWlrCallbackScope scope;
      wlrCallbackScopeBegin(wlrParentCallId, &scope);
      pStmt->options.asyncExecFn(pStmt->options.userdata,
          pStmt->exec.pRequest, pStmt->ctx.code);
      wlrCallbackScopeEnd(&scope);
    } else {
      // NOTE: wake up waiting thread
      tsem_post(&pStmt->ctx.sem);
    }
  }
}

static int stmtPrepareLiteral2(TAOS_STMT2* stmt) {
  STscStmt2* pStmt = (STscStmt2*)stmt;
  int32_t    code = 0;

  pStmt->literal = 1;

  if (stmt2LiteralCtxInit(&pStmt->ctx)) {
    SET_ERR("out of memory");
    STMT_ERR_RET(TSDB_CODE_OUT_OF_MEMORY);
  }

  uint64_t          connId = pStmt->taos->id;
  const char       *sql    = pStmt->sql.sqlStr;
  int64_t           reqid  = pStmt->options.reqid;

  STscObj *pObj = acquireTscObj(connId);
  if (pObj != pStmt->taos) {
    releaseTscObj(connId);
    SET_ERR("internal logic error");
    STMT_ERR_RET(TSDB_CODE_TSC_STMT_API_ERROR); // TODO: a new error code?
  }

  taosAsyncQueryImplWithReqid(stmt, connId, sql,
      stmtLiteralCallback, stmt, false, reqid, false);
  tsem_wait(&pStmt->ctx.sem);

  releaseTscObj(connId);

  if (pStmt->ctx.code == TSDB_CODE_SUCCESS) {
    SRequestObj* pRequest = (SRequestObj*)pStmt->exec.pRequest;
    if (pRequest != NULL && pRequest->pQuery != NULL && pRequest->pQuery->pRoot != NULL &&
        nodeType(pRequest->pQuery->pRoot) == QUERY_NODE_INSERT_STMT &&
        ((SInsertStmt*)pRequest->pQuery->pRoot)->archive) {
      pStmt->ctx.code = TSDB_CODE_PAR_ARCHIVE_INSERT_TARGET;
      pStmt->ctx.prepared = 0;
      SET_ERR("%s", tstrerror(pStmt->ctx.code));
      return pStmt->ctx.code;
    }
    pStmt->ctx.prepared = 1;
  }

  return pStmt->ctx.code;
}

static int32_t stmtGetTableMeta2(STscStmt2* pStmt, STableMeta** ppTableMeta) {
  if (NULL == pStmt->pCatalog) {
    STMT_ERR_RET(catalogGetHandle(pStmt->taos->pAppInfo->clusterId, &pStmt->pCatalog));
  }

  SRequestConnInfo conn = {.pTrans = pStmt->taos->pAppInfo->pTransporter,
                           .requestId = pStmt->exec.pRequest->requestId,
                           .requestObjRefId = pStmt->exec.pRequest->self,
                           .mgmtEps = getEpSet_s(&pStmt->taos->pAppInfo->mgmtEp)};

  int32_t code = catalogGetTableMeta(pStmt->pCatalog, &conn, &pStmt->bInfo.sname, ppTableMeta);
  if (TSDB_CODE_SUCCESS != code) {
    STMT2_ELOG("get table meta failed, code: 0x%x", code);
    return code;
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t stmtBuildUpdateFieldsAll(STscStmt2* pStmt, STableDataCxt* pDataBlock, int32_t* fieldNum,
                                        TAOS_FIELD_ALL** fields) {
  TAOS_FIELD_E* pEFields = NULL;
  int32_t       totalNum = 0;

  STMT_ERR_RET(qBuildUpdateStmtColFields(pDataBlock, &totalNum, fields ? &pEFields : NULL, pStmt->sql.predicateCols));

  pStmt->sql.placeholderOfTags = 0;
  pStmt->sql.placeholderOfCols = totalNum;

  if (fieldNum != NULL) {
    *fieldNum = totalNum;
  }

  if (fields != NULL && totalNum > 0) {
    *fields = (TAOS_FIELD_ALL*)taosMemoryCalloc(totalNum, sizeof(TAOS_FIELD_ALL));
    if (NULL == *fields) {
      taosMemoryFreeClear(pEFields);
      return terrno;
    }

    for (int32_t i = 0; i < totalNum; ++i) {
      tstrncpy((*fields)[i].name, pEFields[i].name, sizeof((*fields)[i].name));
      (*fields)[i].type = pEFields[i].type;
      (*fields)[i].precision = pEFields[i].precision;
      (*fields)[i].scale = pEFields[i].scale;
      (*fields)[i].bytes = pEFields[i].bytes;
      (*fields)[i].field_type = TAOS_FIELD_COL;
    }
    taosMemoryFreeClear(pEFields);
  }

  return TSDB_CODE_SUCCESS;
}

int stmtPrepare2(TAOS_STMT2* stmt, const char* sql, unsigned long length) {
  STscStmt2* pStmt = (STscStmt2*)stmt;
  int32_t    code = 0;

  STMT2_DLOG("start to prepare with sql:%s", sql);

  if (stmt == NULL || sql == NULL) {
    STMT2_ELOG_E("stmt or sql is NULL");
    return TSDB_CODE_INVALID_PARA;
  }

  STMT_ERR_RET(stmtWaitAsyncCompletion(pStmt));
  if (pStmt->sql.status >= STMT_PREPARE) {
    STMT2_DLOG("stmt status is %d, need to reset stmt2 cache before prepare", pStmt->sql.status);
    STMT_ERR_RET(stmtDeepReset(pStmt));
  }

  if (pStmt->errCode != TSDB_CODE_SUCCESS) {
    STMT2_ELOG("errCode is not success before, ErrCode: 0x%x, errorsyt: %s\n. ", pStmt->errCode,
               tstrerror(pStmt->errCode));
    return pStmt->errCode;
  }

  STMT_ERR_RET(stmtSwitchStatus(pStmt, STMT_PREPARE));

  if (length <= 0) {
    length = strlen(sql);
  }
  pStmt->sql.sqlStr = taosStrndup(sql, length);
  if (!pStmt->sql.sqlStr) {
    STMT2_ELOG("fail to allocate memory for sqlStr:%s", tstrerror(terrno));
    STMT_ERR_RET(terrno);
  }
  pStmt->sql.sqlLen = length;
  pStmt->sql.sqlCharsetCxt = taosResolveCharsetCxt(pStmt->taos->optionInfo.charsetCxt);

  if (qIsLiteralSql(pStmt->sql.sqlStr)) {
    return stmtPrepareLiteral2(stmt);
  }

  STMT_ERR_RET(stmtCreateRequest(pStmt));

  if (qIsUpdateSetSql(pStmt->sql.sqlStr, pStmt->sql.sqlLen, &pStmt->bInfo.sname, pStmt->taos->acctId, pStmt->taos->db,
                      pStmt->exec.pRequest->msgBuf, pStmt->exec.pRequest->msgBufLen, &code)) {
    STableMeta* pTableMeta = NULL;
    STMT_ERR_RET(stmtGetTableMeta2(pStmt, &pTableMeta));

    char* newSql = NULL;

    pStmt->sql.predicateCols = tSimpleHashInit(10, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT));
    if (NULL == pStmt->sql.predicateCols) {
      taosMemoryFreeClear(pTableMeta);
      STMT2_ELOG("fail to allocate memory for predicateCols:%s", tstrerror(terrno));
      STMT_ERR_RET(terrno);
    }

    code = convertUpdateToInsert(pStmt->sql.sqlStr, &newSql, pTableMeta, pStmt->sql.predicateCols,
                                 pStmt->exec.pRequest->msgBuf, pStmt->exec.pRequest->msgBufLen);
    taosMemoryFreeClear(pTableMeta);

    if (TSDB_CODE_SUCCESS != code) {
      STMT2_ELOG("convert update sql to insert sql failed, code: 0x%x", code);
      STMT_ERR_RET(code);
    }

    pStmt->sql.sqlOriginal = taosStrdup(pStmt->exec.pRequest->sqlOriginal);
    if (pStmt->sql.sqlOriginal == NULL) {
      taosMemoryFree(newSql);
      STMT_ERR_RET(terrno);
    }

    if (pStmt->exec.pRequest->sqlstr) {
      taosMemoryFreeClear(pStmt->exec.pRequest->sqlstr);
    }
    pStmt->exec.pRequest->sqlstr = newSql;
    pStmt->exec.pRequest->sqlLen = strlen(newSql);

    taosMemoryFreeClear(pStmt->sql.sqlStr);
    pStmt->sql.sqlStr = taosStrndup(newSql, strlen(newSql));
    if (NULL == pStmt->sql.sqlStr) {
      STMT_ERR_RET(terrno);
    }
    pStmt->sql.sqlLen = strlen(newSql);
  }

  STMT_ERR_RET(code);

  if (stmt2IsInsert(pStmt)) {
    pStmt->sql.stbInterlaceMode = pStmt->stbInterlaceMode;
    char* dbName = NULL;
    if (qParseDbName(pStmt->sql.sqlStr, pStmt->sql.sqlLen, &dbName)) {
      STMT_ERR_RET(stmtSetDbName2(stmt, dbName));
      taosMemoryFreeClear(dbName);
    } else if (pStmt->db != NULL && pStmt->db[0] != '\0') {
      taosMemoryFreeClear(pStmt->exec.pRequest->pDb);
      pStmt->exec.pRequest->pDb = taosStrdup(pStmt->db);
      if (pStmt->exec.pRequest->pDb == NULL) {
        STMT_ERR_RET(terrno);
      }
      (void)strdequote(pStmt->exec.pRequest->pDb);

      if (pStmt->sql.stbInterlaceMode) {
        STMT_ERR_RET(stmtDupSiInfoDbname(&pStmt->sql.siInfo, pStmt->exec.pRequest->pDb));
      }
    }

    int             count  = 0;
    TAOS_FIELD_ALL *fields = NULL;
    code = taos_stmt2_get_fields(stmt, &count, &fields);
    taos_stmt2_free_fields(stmt, fields);
    fields = NULL;
    STMT_ERR_RET(code);
  } else if (stmt2IsSelect(pStmt)) {
    pStmt->sql.stbInterlaceMode = false;
    STMT_ERR_RET(stmtParseSql(pStmt));
  } else {
    return stmtBuildErrorMsgWithCode(pStmt, "stmt only support 'SELECT' or 'INSERT'", TSDB_CODE_PAR_SYNTAX_ERROR);
  }

  return TSDB_CODE_SUCCESS;
}

int stmtBindLiteral2(TAOS_STMT2 *stmt) {
  STscStmt2* pStmt = (STscStmt2*)stmt;

  SET_ERR("no data binding required for literal sql statement");
  STMT_RET(TSDB_CODE_TSC_STMT_API_ERROR);
}

static int32_t stmtInitStbInterlaceTableInfo(STscStmt2* pStmt) {
  STableDataCxt** pSrc = taosHashGet(pStmt->exec.pBlockHash, pStmt->bInfo.tbFName, strlen(pStmt->bInfo.tbFName));
  if (!pSrc) {
    return terrno;
  }
  STableDataCxt* pDst = NULL;

  STMT_ERR_RET(qCloneStmtDataBlock(&pDst, *pSrc, true));
  pStmt->sql.siInfo.pDataCtx = pDst;

  SArray* pTblCols = NULL;
  for (int32_t i = 0; i < STMT_TABLE_COLS_NUM; i++) {
    pTblCols = taosArrayInit(20, POINTER_BYTES);
    if (NULL == pTblCols) {
      return terrno;
    }

    if (taosArrayPush(pStmt->sql.siInfo.pTableCols, &pTblCols) == NULL) {
      taosArrayDestroy(pTblCols);
      return terrno;
    }
  }

  pStmt->sql.siInfo.boundTags = pStmt->bInfo.boundTags;

  STMT2_TLOG("init stb interlace table info, tbName:%s, pDataCtx:%p, boundTags:%p", pStmt->bInfo.tbFName,
             pStmt->sql.siInfo.pDataCtx, pStmt->sql.siInfo.boundTags);

  return TSDB_CODE_SUCCESS;
}

bool stmt2IsInsert(TAOS_STMT2* stmt) {
  STscStmt2* pStmt = (STscStmt2*)stmt;
  if (pStmt->sql.type) {
    return (STMT_TYPE_INSERT == pStmt->sql.type || STMT_TYPE_MULTI_INSERT == pStmt->sql.type);
  }

  return qIsInsertValuesSql(pStmt->sql.sqlStr, pStmt->sql.sqlLen);
}

bool stmt2IsSelect(TAOS_STMT2* stmt) {
  STscStmt2* pStmt = (STscStmt2*)stmt;

  if (pStmt->sql.type) {
    return STMT_TYPE_QUERY == pStmt->sql.type;
  }
  if (pStmt->exec.pRequest != NULL &&
      (pStmt->exec.pRequest->stmtType == QUERY_NODE_SELECT_STMT ||
       pStmt->exec.pRequest->stmtType == QUERY_NODE_SET_OPERATOR)) {
    return true;
  }
  if (pStmt->exec.pRequest != NULL && pStmt->exec.pRequest->pQuery != NULL &&
      pStmt->exec.pRequest->pQuery->pRoot != NULL) {
    int32_t stmtType = nodeType(pStmt->exec.pRequest->pQuery->pRoot);
    if (stmtType == QUERY_NODE_SELECT_STMT || stmtType == QUERY_NODE_SET_OPERATOR) {
      return true;
    }
  }
  return qIsSelectFromSql(pStmt->sql.sqlStr, pStmt->sql.sqlLen);
}

int stmtSetTbName2(TAOS_STMT2* stmt, const char* tbName) {
  STscStmt2* pStmt = (STscStmt2*)stmt;

  int64_t startUs = taosGetTimestampUs();

  STMT2_TLOG("start to set tbName:%s", tbName);

  if (pStmt->errCode != TSDB_CODE_SUCCESS) {
    return pStmt->errCode;
  }

  STMT_ERR_RET(stmtSwitchStatus(pStmt, STMT_SETTBNAME));

  int32_t insert = 0;
  if (!stmt2IsInsert(stmt)) {
    STMT2_ELOG_E("set tb name not available for no-insert statement");
    STMT_ERR_RET(TSDB_CODE_TSC_STMT_API_ERROR);
  }
  // process tbname
  STMT_ERR_RET(stmtCreateRequest(pStmt));

  STMT_ERR_RET(qCreateSName2(&pStmt->bInfo.sname, tbName, pStmt->taos->acctId, pStmt->exec.pRequest->pDb,
                             pStmt->exec.pRequest->msgBuf, pStmt->exec.pRequest->msgBufLen));
  STMT_ERR_RET(tNameExtractFullName(&pStmt->bInfo.sname, pStmt->bInfo.tbFName));
  tstrncpy(pStmt->bInfo.tbName, (char*)tNameGetTableName(&pStmt->bInfo.sname), TSDB_TABLE_NAME_LEN);

  if (!pStmt->sql.stbInterlaceMode || NULL == pStmt->sql.siInfo.pDataCtx) {
    STMT_ERR_RET(stmtGetFromCache(pStmt));

    if (pStmt->bInfo.needParse) {
      STMT_ERR_RET(stmtParseSql(pStmt));
      if (!pStmt->sql.autoCreateTbl) {
        uint64_t uid, suid;
        int32_t  vgId;
        int8_t   tableType;

        int32_t code = stmtGetTableMetaAndValidate(pStmt, &uid, &suid, &vgId, &tableType);
        if (code != TSDB_CODE_SUCCESS) {
          return code;
        }
      }
    }

  } else {
    pStmt->exec.pRequest->requestId++;
    pStmt->bInfo.needParse = false;
  }

  if (pStmt->sql.stbInterlaceMode && NULL == pStmt->sql.siInfo.pDataCtx) {
    STMT_ERR_RET(stmtInitStbInterlaceTableInfo(pStmt));
  }

  int64_t startUs2 = taosGetTimestampUs();
  pStmt->stat.setTbNameUs += startUs2 - startUs;

  return TSDB_CODE_SUCCESS;
}

int stmtSetTbTags2(TAOS_STMT2* stmt, TAOS_STMT2_BIND* tags, SVCreateTbReq** pCreateTbReq) {
  STscStmt2* pStmt = (STscStmt2*)stmt;

  STMT2_TLOG_E("start to set tbTags");
  if (qDebugFlag & DEBUG_TRACE) {
    (void)stmtPrintBindv(stmt, tags, -1, true);
  }

  if (pStmt->errCode != TSDB_CODE_SUCCESS) {
    return pStmt->errCode;
  }

  STMT_ERR_RET(stmtSwitchStatus(pStmt, STMT_SETTAGS));

  if (pStmt->bInfo.needParse && pStmt->sql.runTimes && !stmtHasFailedExecResult(pStmt) && pStmt->sql.type > 0 &&
      STMT_TYPE_MULTI_INSERT != pStmt->sql.type) {
    pStmt->bInfo.needParse = false;
  }
  STMT_ERR_RET(stmtCreateRequest(pStmt));

  if (pStmt->bInfo.needParse) {
    STMT_ERR_RET(stmtParseSql(pStmt));
  }
  if (pStmt->sql.stbInterlaceMode && NULL == pStmt->sql.siInfo.pDataCtx) {
    STMT_ERR_RET(stmtInitStbInterlaceTableInfo(pStmt));
  }

  SBoundColInfo* tags_info = (SBoundColInfo*)pStmt->bInfo.boundTags;

  STableDataCxt** pDataBlock = NULL;
  if (pStmt->exec.pCurrBlock) {
    pDataBlock = &pStmt->exec.pCurrBlock;
  } else {
    pDataBlock =
        (STableDataCxt**)taosHashGet(pStmt->exec.pBlockHash, pStmt->bInfo.tbFName, strlen(pStmt->bInfo.tbFName));
    if (NULL == pDataBlock) {
      STMT2_ELOG("table %s not found in exec blockHash:%p", pStmt->bInfo.tbFName, pStmt->exec.pBlockHash);
      STMT_ERR_RET(TSDB_CODE_TSC_STMT_CACHE_ERROR);
    }
    if (pStmt->sql.stbInterlaceMode && (*pDataBlock)->pData->pCreateTbReq) {
      tdDestroySVCreateTbReq((*pDataBlock)->pData->pCreateTbReq);
      taosMemoryFreeClear((*pDataBlock)->pData->pCreateTbReq);
      (*pDataBlock)->pData->pCreateTbReq = NULL;
    }
  }
  if (pStmt->bInfo.inExecCache && !pStmt->sql.autoCreateTbl) {
    return TSDB_CODE_SUCCESS;
  }

  STMT2_TLOG_E("start to bind stmt tag values");

  void* boundTags = NULL;
  if (pStmt->sql.stbInterlaceMode) {
    boundTags = pStmt->sql.siInfo.boundTags;
    *pCreateTbReq = taosMemoryCalloc(1, sizeof(SVCreateTbReq));
    if (NULL == pCreateTbReq) {
      return terrno;
    }
    int32_t vgId = -1;
    STMT_ERR_RET(stmtTryAddTableVgroupInfo(pStmt, &vgId));
    (*pCreateTbReq)->uid = vgId;
  } else {
    boundTags = pStmt->bInfo.boundTags;
  }

  STMT_ERR_RET(qBindStmtTagsValue2(*pDataBlock, boundTags, pStmt->bInfo.tbSuid, pStmt->bInfo.stbFName,
                                   pStmt->bInfo.sname.tname, tags, pStmt->exec.pRequest->msgBuf,
                                   pStmt->exec.pRequest->msgBufLen, pStmt->taos->optionInfo.charsetCxt, *pCreateTbReq));

  return TSDB_CODE_SUCCESS;
}

bool stmt2TableExistsInCache(TAOS_STMT2* stmt) {
  STscStmt2* pStmt = (STscStmt2*)stmt;
  if (pStmt == NULL || !pStmt->sql.stbInterlaceMode || pStmt->sql.siInfo.pTableHash == NULL ||
      pStmt->bInfo.tbName[0] == '\0') {
    return false;
  }

  (void)taosThreadMutexLock(&pStmt->queue.mutex);
  STableVgUid* pInfo = (STableVgUid*)tSimpleHashGet(pStmt->sql.siInfo.pTableHash, pStmt->bInfo.tbName,
                                                   strlen(pStmt->bInfo.tbName));
  bool exists = pInfo != NULL && pInfo->uid != 0;
  (void)taosThreadMutexUnlock(&pStmt->queue.mutex);

  if (exists) {
    STMT2_TLOG("skip tag parsing for cached table, tbname:%s", pStmt->bInfo.tbName);
  }
  return exists;
}

int stmt2CacheRetryTags(TAOS_STMT2* stmt, TAOS_STMT2_BIND* tags, bool fixedTags) {
  STscStmt2* pStmt = (STscStmt2*)stmt;
  if (pStmt == NULL || !pStmt->sql.stbInterlaceMode || pStmt->bInfo.tbName[0] == '\0') {
    return TSDB_CODE_SUCCESS;
  }

  SStmt2RetryTags* pRetryTags = NULL;

  if (fixedTags) {
    pRetryTags = taosMemoryCalloc(1, sizeof(*pRetryTags));
    if (pRetryTags == NULL) {
      return terrno;
    }
    pRetryTags->fixedTags = true;
  } else {
    SBoundColInfo* pBoundTags = (SBoundColInfo*)pStmt->sql.siInfo.boundTags;
    if (pBoundTags == NULL || tags == NULL) {
      return TSDB_CODE_TSC_STMT_CACHE_ERROR;
    }

    int32_t numOfTags = pBoundTags->numOfBound;
    if (pBoundTags->parseredTags != NULL) {
      numOfTags -= pBoundTags->parseredTags->numOfTags;
    }
    if (numOfTags < 0) {
      return TSDB_CODE_INVALID_PARA;
    }

    size_t payloadSize = 0;
    for (int32_t i = 0; i < numOfTags; ++i) {
      TAOS_STMT2_BIND* pSrc = &tags[i];
      // Tag binding consumes one value at index 0 and historically permits num == 0.
      if (IS_INVALID_TYPE(pSrc->buffer_type)) {
        return TSDB_CODE_INVALID_PARA;
      }
      if (pSrc->is_null != NULL && pSrc->is_null[0]) {
        continue;
      }
      int32_t len = tDataTypes[pSrc->buffer_type].bytes;
      if (IS_VAR_DATA_TYPE(pSrc->buffer_type)) {
        if (pSrc->length == NULL || pSrc->length[0] < 0) {
          return TSDB_CODE_INVALID_PARA;
        }
        len = pSrc->length[0];
      }
      if (len > 0 && pSrc->buffer == NULL) {
        return TSDB_CODE_INVALID_PARA;
      }
      payloadSize += len;
    }

    size_t bindSize = sizeof(TAOS_STMT2_BIND) * numOfTags;
    size_t dataOffset = sizeof(*pRetryTags) + bindSize + sizeof(int32_t) * numOfTags + sizeof(char) * numOfTags;
    dataOffset = (dataOffset + sizeof(int64_t) - 1) & ~(sizeof(int64_t) - 1);
    pRetryTags = taosMemoryCalloc(1, dataOffset + payloadSize);
    if (pRetryTags == NULL) {
      return terrno;
    }
    pRetryTags->numOfTags = numOfTags;

    int32_t* lengths = (int32_t*)((char*)pRetryTags->binds + bindSize);
    char*    nulls = (char*)(lengths + numOfTags);
    char*    payload = (char*)pRetryTags + dataOffset;
    for (int32_t i = 0; i < numOfTags; ++i) {
      TAOS_STMT2_BIND* pSrc = &tags[i];
      TAOS_STMT2_BIND* pDst = &pRetryTags->binds[i];
      *pDst = (TAOS_STMT2_BIND){.buffer_type = pSrc->buffer_type,
                                .length = &lengths[i],
                                .is_null = &nulls[i],
                                .num = 1};
      nulls[i] = (pSrc->is_null != NULL) ? pSrc->is_null[0] : 0;
      if (nulls[i]) {
        continue;
      }
      lengths[i] = IS_VAR_DATA_TYPE(pSrc->buffer_type) ? pSrc->length[0] : tDataTypes[pSrc->buffer_type].bytes;
      if (lengths[i] > 0) {
        pDst->buffer = payload;
        (void)memcpy(payload, pSrc->buffer, lengths[i]);
        payload += lengths[i];
      }
    }
  }

  if (pStmt->pRetryTagHash == NULL) {
    pStmt->pRetryTagHash =
        taosHashInit(64, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_ENTRY_LOCK);
    if (pStmt->pRetryTagHash == NULL) {
      stmtDestroyRetryTags(pRetryTags);
      return terrno;
    }
    taosHashSetFreeFp(pStmt->pRetryTagHash, stmtFreeRetryTags);
  }

  int32_t code = taosHashPut(pStmt->pRetryTagHash, pStmt->bInfo.tbName, strlen(pStmt->bInfo.tbName), &pRetryTags,
                             POINTER_BYTES);
  if (code != TSDB_CODE_SUCCESS) {
    stmtDestroyRetryTags(pRetryTags);
    return code;
  }
  return TSDB_CODE_SUCCESS;
}

int stmtCheckTags2(TAOS_STMT2* stmt, SVCreateTbReq** pCreateTbReq) {
  STscStmt2* pStmt = (STscStmt2*)stmt;

  STMT2_TLOG_E("start to clone createTbRequest for fixed tags");

  if (pStmt->errCode != TSDB_CODE_SUCCESS) {
    return pStmt->errCode;
  }

  STMT_ERR_RET(stmtSwitchStatus(pStmt, STMT_SETTAGS));

  if (!pStmt->sql.stbInterlaceMode) {
    // A failed execution clears the blocks; rebuild them before cloning tags.
    if (pStmt->bInfo.needParse) {
      STMT_ERR_RET(stmtParseSql(pStmt));
    }

    STableDataCxt** pDataBlock = NULL;
    if (pStmt->exec.pCurrBlock) {
      pDataBlock = &pStmt->exec.pCurrBlock;
    } else {
      pDataBlock =
          (STableDataCxt**)taosHashGet(pStmt->exec.pBlockHash, pStmt->bInfo.tbFName, strlen(pStmt->bInfo.tbFName));
      if (NULL == pDataBlock) {
        STMT2_ELOG("table %s not found in exec blockHash:%p", pStmt->bInfo.tbFName, pStmt->exec.pBlockHash);
        STMT_ERR_RET(TSDB_CODE_TSC_STMT_CACHE_ERROR);
      }
    }

    if (!((*pDataBlock)->pData->flags & SUBMIT_REQ_AUTO_CREATE_TABLE)) {
      return TSDB_CODE_SUCCESS;
    }

    if (!pStmt->sql.fixValueTags) {
      if ((*pDataBlock)->pData->pCreateTbReq == NULL || (*pDataBlock)->pData->pCreateTbReq->name == NULL) {
        STMT2_ELOG("fixed tag create table request is incomplete, tbFName:%s", pStmt->bInfo.tbFName);
        STMT_ERR_RET(TSDB_CODE_TSC_STMT_CACHE_ERROR);
      }
      STMT_ERR_RET(cloneSVreateTbReq((*pDataBlock)->pData->pCreateTbReq, &pStmt->sql.fixValueTbReq));
      pStmt->sql.fixValueTags = true;
      return TSDB_CODE_SUCCESS;
    }

    tdDestroySVCreateTbReq((*pDataBlock)->pData->pCreateTbReq);
    taosMemoryFreeClear((*pDataBlock)->pData->pCreateTbReq);
    STMT_ERR_RET(cloneSVreateTbReq(pStmt->sql.fixValueTbReq, &(*pDataBlock)->pData->pCreateTbReq));
    taosMemoryFreeClear((*pDataBlock)->pData->pCreateTbReq->name);
    (*pDataBlock)->pData->pCreateTbReq->name = taosStrdup(tNameGetTableName(&pStmt->bInfo.sname));
    if ((*pDataBlock)->pData->pCreateTbReq->name == NULL) {
      STMT_ERR_RET(terrno);
    }
    return TSDB_CODE_SUCCESS;
  }

  if (pStmt->sql.fixValueTags) {
    STMT2_TLOG_E("tags are fixed, use one createTbReq");
    STMT_ERR_RET(cloneSVreateTbReq(pStmt->sql.fixValueTbReq, pCreateTbReq));
    if ((*pCreateTbReq)->name) {
      taosMemoryFree((*pCreateTbReq)->name);
    }
    (*pCreateTbReq)->name = taosStrdup(pStmt->bInfo.tbName);
    int32_t vgId = -1;
    STMT_ERR_RET(stmtTryAddTableVgroupInfo(pStmt, &vgId));
    (*pCreateTbReq)->uid = vgId;
    return TSDB_CODE_SUCCESS;
  }

  STMT_ERR_RET(stmtCreateRequest(pStmt));
  if (pStmt->bInfo.needParse) {
    STMT_ERR_RET(stmtParseSql(pStmt));
    if (!pStmt->sql.autoCreateTbl) {
      STMT2_WLOG_E("don't need to create table, will not check tags");
      return TSDB_CODE_SUCCESS;
    }
  }

  if (pStmt->sql.stbInterlaceMode && NULL == pStmt->sql.siInfo.pDataCtx) {
    STMT_ERR_RET(stmtInitStbInterlaceTableInfo(pStmt));
  }

  STableDataCxt** pDataBlock = NULL;
  if (pStmt->exec.pCurrBlock) {
    pDataBlock = &pStmt->exec.pCurrBlock;
  } else {
    pDataBlock =
        (STableDataCxt**)taosHashGet(pStmt->exec.pBlockHash, pStmt->bInfo.tbFName, strlen(pStmt->bInfo.tbFName));
    if (NULL == pDataBlock) {
      STMT2_ELOG("table %s not found in exec blockHash:%p", pStmt->bInfo.tbFName, pStmt->exec.pBlockHash);
      STMT_ERR_RET(TSDB_CODE_TSC_STMT_CACHE_ERROR);
    }
  }

  if (!((*pDataBlock)->pData->flags & SUBMIT_REQ_AUTO_CREATE_TABLE)) {
    if ((pStmt->bInfo.tbNameFlag & IS_FIXED_TAG) && !pStmt->sql.fixValueTags) {
      *pCreateTbReq = taosMemoryCalloc(1, sizeof(SVCreateTbReq));
      if (*pCreateTbReq == NULL) {
        return terrno;
      }
      STMT_ERR_RET(qBindStmtTagsValue2(*pDataBlock, pStmt->sql.siInfo.boundTags, pStmt->bInfo.tbSuid,
                                       pStmt->bInfo.stbFName, pStmt->bInfo.sname.tname, NULL,
                                       pStmt->exec.pRequest->msgBuf, pStmt->exec.pRequest->msgBufLen,
                                       pStmt->taos->optionInfo.charsetCxt, *pCreateTbReq));
      STMT_ERR_RET(cloneSVreateTbReq(*pCreateTbReq, &pStmt->sql.fixValueTbReq));
      pStmt->sql.fixValueTags = true;
    }
    STMT2_DLOG_E("table exists; keep only the fixed-tag retry template");
    return TSDB_CODE_SUCCESS;
  }


  if ((*pDataBlock)->pData->pCreateTbReq) {
    STMT2_TLOG_E("tags are fixed, set createTbReq first time");
    STMT_ERR_RET(cloneSVreateTbReq((*pDataBlock)->pData->pCreateTbReq, &pStmt->sql.fixValueTbReq));
    pStmt->sql.fixValueTags = true;
    STMT_ERR_RET(cloneSVreateTbReq(pStmt->sql.fixValueTbReq, pCreateTbReq));
    (*pCreateTbReq)->uid = (*pDataBlock)->pMeta->vgId;

    // destroy the createTbReq in the data block
    tdDestroySVCreateTbReq((*pDataBlock)->pData->pCreateTbReq);
    taosMemoryFreeClear((*pDataBlock)->pData->pCreateTbReq);
    (*pDataBlock)->pData->pCreateTbReq = NULL;
  }

  return TSDB_CODE_SUCCESS;
}

static int stmtFetchColFields2(STscStmt2* pStmt, int32_t* fieldNum, TAOS_FIELD_E** fields) {
  if (pStmt->errCode != TSDB_CODE_SUCCESS) {
    return pStmt->errCode;
  }

  if (STMT_TYPE_QUERY == pStmt->sql.type) {
    tscError("invalid operation to get query column fields");
    STMT_ERR_RET(TSDB_CODE_TSC_STMT_API_ERROR);
  }

  STableDataCxt** pDataBlock = NULL;

  if (pStmt->sql.stbInterlaceMode) {
    pDataBlock = &pStmt->sql.siInfo.pDataCtx;
  } else {
    pDataBlock =
        (STableDataCxt**)taosHashGet(pStmt->exec.pBlockHash, pStmt->bInfo.tbFName, strlen(pStmt->bInfo.tbFName));
    if (NULL == pDataBlock) {
      STMT2_ELOG("table %s not found in exec blockHash:%p", pStmt->bInfo.tbFName, pStmt->exec.pBlockHash);
      STMT_ERR_RET(TSDB_CODE_APP_ERROR);
    }
  }

  if (pStmt->sql.predicateCols) {
    STMT_ERR_RET(qBuildUpdateStmtColFields(*pDataBlock, fieldNum, fields, pStmt->sql.predicateCols));
  } else {
    STMT_ERR_RET(qBuildStmtColFields(*pDataBlock, fieldNum, fields));
  }

  return TSDB_CODE_SUCCESS;
}

static int stmtFetchStbColFields2(STscStmt2* pStmt, int32_t* fieldNum, TAOS_FIELD_ALL** fields) {
  int32_t code = 0;
  int32_t preCode = pStmt->errCode;

  if (pStmt->errCode != TSDB_CODE_SUCCESS) {
    return pStmt->errCode;
  }

  if (STMT_TYPE_QUERY == pStmt->sql.type) {
    STMT2_ELOG_E("stmtFetchStbColFields2 only for insert statement");
    STMT_ERRI_JRET(TSDB_CODE_TSC_STMT_API_ERROR);
  }

  STableDataCxt** pDataBlock = NULL;
  bool            cleanStb = false;

  if (pStmt->sql.stbInterlaceMode && pStmt->sql.siInfo.pDataCtx != NULL) {
    pDataBlock = &pStmt->sql.siInfo.pDataCtx;
  } else {
    cleanStb = true;
    pDataBlock =
        (STableDataCxt**)taosHashGet(pStmt->exec.pBlockHash, pStmt->bInfo.tbFName, strlen(pStmt->bInfo.tbFName));
  }

  if (NULL == pDataBlock || NULL == *pDataBlock) {
    STMT2_ELOG("table %s not found in exec blockHash:%p", pStmt->bInfo.tbFName, pStmt->exec.pBlockHash);
    STMT_ERRI_JRET(TSDB_CODE_APP_ERROR);
  }

  pStmt->sql.placeholderOfTags = 0;
  pStmt->sql.placeholderOfCols = 0;
  int32_t totalNum = 0;
  if (pStmt->sql.predicateCols) {
    STMT_ERRI_JRET(stmtBuildUpdateFieldsAll(pStmt, *pDataBlock, &totalNum, fields));
  } else {
    STMT_ERRI_JRET(qBuildStmtStbColFields(*pDataBlock, pStmt->bInfo.boundTags, pStmt->bInfo.fixedValueCols,
                                          pStmt->bInfo.tbNameFlag, &totalNum, fields, &pStmt->sql.placeholderOfTags,
                                          &pStmt->sql.placeholderOfCols));
  }

  if (pStmt->bInfo.tbType == TSDB_SUPER_TABLE && cleanStb && !pStmt->sql.predicateCols) {
    taosMemoryFreeClear((*pDataBlock)->boundColsInfo.pColIndex);
    qDestroyStmtDataBlock(*pDataBlock);
    *pDataBlock = NULL;
    if (taosHashRemove(pStmt->exec.pBlockHash, pStmt->bInfo.tbFName, strlen(pStmt->bInfo.tbFName)) != 0) {
      STMT2_ELOG("failed to remove stb:%s exec blockHash", pStmt->bInfo.tbFName);
      STMT_ERRI_JRET(TSDB_CODE_APP_ERROR);
    }
    pStmt->sql.autoCreateTbl = false;
    pStmt->bInfo.tagsCached = false;
    pStmt->bInfo.sname = (SName){0};
    STMT_ERR_RET(stmtCleanBindInfo(pStmt));
  }

  if (fieldNum != NULL) {
    *fieldNum = totalNum;
  }

  STMT2_DLOG("get insert fields totalNum:%d, tagsNum:%d, colsNum:%d", totalNum, pStmt->sql.placeholderOfTags,
             pStmt->sql.placeholderOfCols);

_return:

  pStmt->errCode = preCode;

  return code;
}
/*
SArray* stmtGetFreeCol(STscStmt2* pStmt, int32_t* idx) {
  while (true) {
    if (pStmt->exec.smInfo.pColIdx >= STMT_COL_BUF_SIZE) {
      pStmt->exec.smInfo.pColIdx = 0;
    }

    if ((pStmt->exec.smInfo.pColIdx + 1) == atomic_load_32(&pStmt->exec.smInfo.pColFreeIdx)) {
      taosUsleep(1);
      continue;
    }

    *idx = pStmt->exec.smInfo.pColIdx;
    return pStmt->exec.smInfo.pCols[pStmt->exec.smInfo.pColIdx++];
  }
}
*/
static int32_t stmtAppendTablePostHandle(STscStmt2* pStmt, SStmtQNode* param) {
  if (NULL == pStmt->sql.siInfo.pVgroupHash) {
    pStmt->sql.siInfo.pVgroupHash =
        taosHashInit(64, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), true, HASH_ENTRY_LOCK);
    if (NULL == pStmt->sql.siInfo.pVgroupHash) {
      return terrno;
    }
  }
  if (NULL == pStmt->sql.siInfo.pVgroupList) {
    pStmt->sql.siInfo.pVgroupList = taosArrayInit(64, POINTER_BYTES);
    if (NULL == pStmt->sql.siInfo.pVgroupList) {
      return terrno;
    }
  }

  if (NULL == pStmt->sql.siInfo.pRequest) {
    STMT_ERR_RET(buildStmtBindRequest(pStmt->taos->id, pStmt->sql.sqlStr, pStmt->sql.sqlLen,
                                      (SRequestObj**)&pStmt->sql.siInfo.pRequest, pStmt->reqid, 2));
    ((SRequestObj*)pStmt->sql.siInfo.pRequest)->sqlCharsetCxt = pStmt->sql.sqlCharsetCxt;
    // Internal packing request: never accepted as a statement execution.
    ((SRequestObj*)pStmt->sql.siInfo.pRequest)->stmtBindVersion = 2;

    if (pStmt->reqid != 0) {
      pStmt->reqid++;
    }
    pStmt->exec.pRequest->syncQuery = true;

    pStmt->sql.siInfo.requestId = ((SRequestObj*)pStmt->sql.siInfo.pRequest)->requestId;
    pStmt->sql.siInfo.requestSelf = ((SRequestObj*)pStmt->sql.siInfo.pRequest)->self;
  }

  if (!pStmt->sql.siInfo.tbFromHash && pStmt->sql.siInfo.firstName[0] &&
      0 == strcmp(pStmt->sql.siInfo.firstName, pStmt->bInfo.tbName)) {
    pStmt->sql.siInfo.tbFromHash = true;
  }

  if (0 == pStmt->sql.siInfo.firstName[0]) {
    tstrncpy(pStmt->sql.siInfo.firstName, pStmt->bInfo.tbName, TSDB_TABLE_NAME_LEN);
  }

  param->tblData.getFromHash = pStmt->sql.siInfo.tbFromHash;
  param->next = NULL;

  SArray** pSlot = (SArray**)TARRAY_GET_ELEM(pStmt->sql.siInfo.pTableCols, param->tableColsIdx);
  if (pSlot == NULL || *pSlot != param->tblData.aCol) {
    STMT2_ELOG("invalid table cols slot, idx:%d, slot:%p, cols:%p", param->tableColsIdx,
               pSlot != NULL ? *pSlot : NULL, param->tblData.aCol);
    return TSDB_CODE_TSC_STMT_CACHE_ERROR;
  }

  // Transfer ownership before enqueueing. Only the producer mutates pTableCols,
  // so the worker no longer needs to scan or access a possibly reallocating array.
  *pSlot = NULL;
  (void)atomic_add_fetch_64(&pStmt->sql.siInfo.tbRemainNum, 1);

  int32_t code = stmtEnqueue(pStmt, param);
  if (code != TSDB_CODE_SUCCESS) {
    (void)atomic_sub_fetch_64(&pStmt->sql.siInfo.tbRemainNum, 1);
    *pSlot = param->tblData.aCol;
    return code;
  }

  return TSDB_CODE_SUCCESS;
}

static FORCE_INLINE int32_t stmtGetTableColsFromCache(STscStmt2* pStmt, SArray** pTableCols, int32_t* pTableColsIdx) {
  while (true) {
    if (pStmt->sql.siInfo.pTableColsIdx < taosArrayGetSize(pStmt->sql.siInfo.pTableCols)) {
      *pTableColsIdx = pStmt->sql.siInfo.pTableColsIdx++;
      *pTableCols = (SArray*)taosArrayGetP(pStmt->sql.siInfo.pTableCols, *pTableColsIdx);
      break;
    } else {
      SArray* pTblCols = NULL;
      for (int32_t i = 0; i < 100; i++) {
        pTblCols = taosArrayInit(20, POINTER_BYTES);
        if (NULL == pTblCols) {
          return terrno;
        }

        if (taosArrayPush(pStmt->sql.siInfo.pTableCols, &pTblCols) == NULL) {
          taosArrayDestroy(pTblCols);
          return terrno;
        }
      }
    }
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t stmtCacheBlock(STscStmt2* pStmt) {
  if (pStmt->sql.type != STMT_TYPE_MULTI_INSERT) {
    return TSDB_CODE_SUCCESS;
  }

  uint64_t uid = pStmt->bInfo.tbUid;
  uint64_t cacheUid = (TSDB_CHILD_TABLE == pStmt->bInfo.tbType) ? pStmt->bInfo.tbSuid : uid;

  if (taosHashGet(pStmt->sql.pTableCache, &cacheUid, sizeof(cacheUid))) {
    STMT2_TLOG("table %s already cached, no need to cache again", pStmt->bInfo.tbFName);
    return TSDB_CODE_SUCCESS;
  }

  STableDataCxt** pSrc = taosHashGet(pStmt->exec.pBlockHash, pStmt->bInfo.tbFName, strlen(pStmt->bInfo.tbFName));
  if (!pSrc) {
    STMT2_ELOG("table %s not found in exec blockHash:%p", pStmt->bInfo.tbFName, pStmt->exec.pBlockHash);
    return terrno;
  }
  STableDataCxt* pDst = NULL;

  STMT_ERR_RET(qCloneStmtDataBlock(&pDst, *pSrc, true));

  SStmtTableCache cache = {
      .pDataCtx = pDst,
      .boundTags = pStmt->bInfo.boundTags,
  };

  if (taosHashPut(pStmt->sql.pTableCache, &cacheUid, sizeof(cacheUid), &cache, sizeof(cache))) {
    STMT2_ELOG("fail to put table cache:%s", tstrerror(terrno));
    return terrno;
  }

  if (pStmt->sql.autoCreateTbl) {
    pStmt->bInfo.tagsCached = true;
  } else {
    pStmt->bInfo.boundTags = NULL;
  }

  return TSDB_CODE_SUCCESS;
}

static int stmtAddBatch2(TAOS_STMT2* stmt) {
  STscStmt2* pStmt = (STscStmt2*)stmt;

  int64_t startUs = taosGetTimestampUs();

  // STMT2_TLOG_E("start to add batch");

  if (pStmt->errCode != TSDB_CODE_SUCCESS) {
    return pStmt->errCode;
  }

  STMT_ERR_RET(stmtSwitchStatus(pStmt, STMT_ADD_BATCH));

  if (pStmt->sql.stbInterlaceMode) {
    int64_t startUs2 = taosGetTimestampUs();
    pStmt->stat.addBatchUs += startUs2 - startUs;

    SStmtQNode* param = NULL;
    STMT_ERR_RET(stmtAllocQNodeFromBuf(&pStmt->sql.siInfo.tbBuf, (void**)&param));
    param->restoreTbCols = true;
    param->tableColsIdx = -1;
    param->next = NULL;

    if (pStmt->sql.autoCreateTbl) {
      pStmt->bInfo.tagsCached = true;
    }
    pStmt->bInfo.boundColsCached = true;

    STMT_ERR_RET(stmtEnqueue(pStmt, param));

    return TSDB_CODE_SUCCESS;
  }

  STMT_ERR_RET(stmtCacheBlock(pStmt));

  return TSDB_CODE_SUCCESS;
}
/*
static int32_t stmtBackupQueryFields(STscStmt2* pStmt) {
  SStmtQueryResInfo* pRes = &pStmt->sql.queryRes;
  pRes->numOfCols = pStmt->exec.pRequest->body.resInfo.numOfCols;
  pRes->precision = pStmt->exec.pRequest->body.resInfo.precision;

  int32_t size = pRes->numOfCols * sizeof(TAOS_FIELD);
  pRes->fields = taosMemoryMalloc(size);
  pRes->userFields = taosMemoryMalloc(size);
  if (NULL == pRes->fields || NULL == pRes->userFields) {
    STMT_ERR_RET(terrno);
  }
  (void)memcpy(pRes->fields, pStmt->exec.pRequest->body.resInfo.fields, size);
  (void)memcpy(pRes->userFields, pStmt->exec.pRequest->body.resInfo.userFields, size);

  return TSDB_CODE_SUCCESS;
}

static int32_t stmtRestoreQueryFields(STscStmt2* pStmt) {
  SStmtQueryResInfo* pRes = &pStmt->sql.queryRes;
  int32_t            size = pRes->numOfCols * sizeof(TAOS_FIELD);

  pStmt->exec.pRequest->body.resInfo.numOfCols = pRes->numOfCols;
  pStmt->exec.pRequest->body.resInfo.precision = pRes->precision;

  if (NULL == pStmt->exec.pRequest->body.resInfo.fields) {
    pStmt->exec.pRequest->body.resInfo.fields = taosMemoryMalloc(size);
    if (NULL == pStmt->exec.pRequest->body.resInfo.fields) {
      STMT_ERR_RET(terrno);
    }
    (void)memcpy(pStmt->exec.pRequest->body.resInfo.fields, pRes->fields, size);
  }

  if (NULL == pStmt->exec.pRequest->body.resInfo.userFields) {
    pStmt->exec.pRequest->body.resInfo.userFields = taosMemoryMalloc(size);
    if (NULL == pStmt->exec.pRequest->body.resInfo.userFields) {
      STMT_ERR_RET(terrno);
    }
    (void)memcpy(pStmt->exec.pRequest->body.resInfo.userFields, pRes->userFields, size);
  }

  return TSDB_CODE_SUCCESS;
}
*/

/**
 * Fetch metadata for query statement after parameter binding.
 * This function collects metadata requirements from the query (after binding),
 * fetches metadata synchronously from catalog, and returns it for parsing.
 *
 * Note: We fetch metadata on every bind because:
 * 1. Parameter values in WHERE conditions (e.g., dataname IN (?,?)) may change
 * 2. Different parameter values may require different vgroup lists for virtual tables
 * 3. Metadata requirements can only be determined after parameters are bound
 *
 * @param pStmt Statement handle
 * @param pCxt Parse context (must have catalog handle initialized)
 * @param pMetaData Output: Fetched metadata (caller responsible for cleanup)
 * @return TSDB_CODE_SUCCESS on success, error code otherwise
 */
// Callback parameter structure for synchronous catalog metadata fetch
typedef struct {
  SMetaData* pRsp;
  int32_t    code;
  tsem_t     sem;
} SCatalogSyncCbParam;

// Callback function for catalogAsyncGetAllMeta to make it synchronous
static void stmtCatalogSyncGetAllMetaCb(SMetaData* pResultMeta, void* param, int32_t code) {
  SCatalogSyncCbParam* pCbParam = (SCatalogSyncCbParam*)param;
  if (TSDB_CODE_SUCCESS == code && pResultMeta) {
    *pCbParam->pRsp = *pResultMeta;
    TAOS_MEMSET(pResultMeta, 0, sizeof(SMetaData));  // Clear to avoid double free
  }
  pCbParam->code = code;
  if (tsem_post(&pCbParam->sem) != 0) {
    tscError("failed to post semaphore");
  }
}

static int32_t stmtFetchMetadataForQuery(STscStmt2* pStmt, SParseContext* pCxt, SMetaData* pMetaData) {
  int32_t          code = 0;
  SParseMetaCache  metaCache = {0};
  SCatalogReq      catalogReq = {0};
  SRequestConnInfo conn = {.pTrans = pCxt->pTransporter,
                           .requestId = pCxt->requestId,
                           .requestObjRefId = pCxt->requestRid,
                           .mgmtEps = pCxt->mgmtEpSet};

  TAOS_MEMSET(pMetaData, 0, sizeof(SMetaData));

  code = collectMetaKey(pCxt, pStmt->sql.pQuery, &metaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = buildCatalogReq(&metaCache, &catalogReq);
  }
  if (TSDB_CODE_SUCCESS == code) {
    SCatalogSyncCbParam cbParam = {.pRsp = pMetaData, .code = TSDB_CODE_SUCCESS};
    if (tsem_init(&cbParam.sem, 0, 0) != 0) {
      code = TSDB_CODE_CTG_INTERNAL_ERROR;
    } else {
      code = catalogAsyncGetAllMeta(pCxt->pCatalog, &conn, &catalogReq, stmtCatalogSyncGetAllMetaCb, &cbParam, NULL);
      if (TSDB_CODE_SUCCESS == code) {
        code = tsem_wait(&cbParam.sem);
        if (code != TSDB_CODE_SUCCESS) {
          catalogFreeMetaData(pMetaData);
          TAOS_MEMSET(pMetaData, 0, sizeof(SMetaData));
        } else {
          code = cbParam.code;
        }
      }

      if (tsem_destroy(&cbParam.sem) != 0) {
        tscError("failed to destroy semaphore");
        code = TSDB_CODE_CTG_INTERNAL_ERROR;
        catalogFreeMetaData(pMetaData);
        TAOS_MEMSET(pMetaData, 0, sizeof(SMetaData));
      }
    }
  }

  // metaCache currently holds "reserved/request" structures built by collectMetaKey/buildCatalogReq.
  // It must be destroyed with request=true to release nested table-request hashes.
  destoryParseMetaCache(&metaCache, true);
  destoryCatalogReq(&catalogReq);

  if (TSDB_CODE_SUCCESS != code) {
    catalogFreeMetaData(pMetaData);
  }

  return code;
}

// Parameter binding and execution refresh clone the prepared AST. Some
// session-owned context pointers are intentionally not shared by node clone
// helpers, so restore them from the current connection before semantic
// translation injects timezone/charset/first-day parameters.
typedef struct {
  timezone_t timezone;
  char       timezoneName[TD_TIMEZONE_LEN];
  void*      charsetCxt;
  int8_t     firstDayOfWeek;
} SStmt2QueryContext;

static void stmt2RestoreQueryContext(SNode* pRoot, SStmt2QueryContext* pCxt);

static EDealRes stmt2RestoreNodeContext(SNode* pNode, void* pContext) {
  SStmt2QueryContext* pCxt = pContext;

  switch (nodeType(pNode)) {
    case QUERY_NODE_VALUE: {
      SValueNode* pValue = (SValueNode*)pNode;
      pValue->tz = pCxt->timezone;
      pValue->charsetCxt = pCxt->charsetCxt;
      break;
    }
    case QUERY_NODE_OPERATOR: {
      SOperatorNode* pOperator = (SOperatorNode*)pNode;
      if (pOperator->ownsTimezone && pOperator->tz != NULL) {
        tzfree(pOperator->tz);
      }
      pOperator->tz = pCxt->timezone;
      pOperator->ownsTimezone = false;
      tstrncpy(pOperator->timezoneName, pCxt->timezoneName, sizeof(pOperator->timezoneName));
      pOperator->charsetCxt = pCxt->charsetCxt;
      break;
    }
    case QUERY_NODE_FUNCTION: {
      SFunctionNode* pFunc = (SFunctionNode*)pNode;
      if (pFunc->tzAllocated && pFunc->tz != NULL) {
        tzfree(pFunc->tz);
      }
      pFunc->tz = pCxt->timezone;
      pFunc->tzAllocated = false;
      tstrncpy(pFunc->tzName, pCxt->timezoneName, sizeof(pFunc->tzName));
      pFunc->charsetCxt = pCxt->charsetCxt;
      pFunc->firstDayOfWeek = pCxt->firstDayOfWeek;
      break;
    }
    case QUERY_NODE_CASE_WHEN: {
      SCaseWhenNode* pCaseWhen = (SCaseWhenNode*)pNode;
      pCaseWhen->tz = pCxt->timezone;
      pCaseWhen->charsetCxt = pCxt->charsetCxt;
      break;
    }
    case QUERY_NODE_RANGE_AROUND: {
      // The generic expression walker does not descend into this wrapper.
      SRangeAroundNode* pRange = (SRangeAroundNode*)pNode;
      nodesWalkExpr(pRange->pRange, stmt2RestoreNodeContext, pCxt);
      nodesWalkExpr(pRange->pInterval, stmt2RestoreNodeContext, pCxt);
      return DEAL_RES_IGNORE_CHILD;
    }
    case QUERY_NODE_EXTERNAL_WINDOW:
      // The SELECT walker visits the subquery, but not its nested fill clause.
      nodesWalkExpr(((SExternalWindowNode*)pNode)->pFill, stmt2RestoreNodeContext, pCxt);
      break;
    case QUERY_NODE_TEXT_TABLE:
      // TEXT literals are materialized after the prepared tree is cloned.
      nodesWalkExprs(((STextTableNode*)pNode)->pRows, stmt2RestoreNodeContext, pCxt);
      return DEAL_RES_IGNORE_CHILD;
    case QUERY_NODE_TEMP_TABLE:
      stmt2RestoreQueryContext(((STempTableNode*)pNode)->pSubquery, pCxt);
      break;
    case QUERY_NODE_SELECT_STMT:
    case QUERY_NODE_SET_OPERATOR:
      stmt2RestoreQueryContext(pNode, pCxt);
      break;
    default:
      break;
  }

  return DEAL_RES_CONTINUE;
}

static void stmt2RestoreQueryContext(SNode* pRoot, SStmt2QueryContext* pCxt) {
  if (pRoot == NULL) {
    return;
  }

  switch (nodeType(pRoot)) {
    case QUERY_NODE_CREATE_TOPIC_STMT: {
      SCreateTopicStmt* pTopic = (SCreateTopicStmt*)pRoot;
      stmt2RestoreQueryContext(pTopic->pQuery, pCxt);
      nodesWalkExpr(pTopic->pWhere, stmt2RestoreNodeContext, pCxt);
      break;
    }
    case QUERY_NODE_INSERT_STMT:
      stmt2RestoreQueryContext(((SInsertStmt*)pRoot)->pQuery, pCxt);
      break;
    case QUERY_NODE_EXPLAIN_STMT:
      stmt2RestoreQueryContext(((SExplainStmt*)pRoot)->pQuery, pCxt);
      break;
    case QUERY_NODE_DELETE_STMT: {
      SDeleteStmt* pDelete = (SDeleteStmt*)pRoot;
      nodesWalkExpr(pDelete->pFromTable, stmt2RestoreNodeContext, pCxt);
      nodesWalkExpr(pDelete->pWhere, stmt2RestoreNodeContext, pCxt);
      break;
    }
    case QUERY_NODE_SELECT_STMT: {
      SSelectStmt* pSelect = (SSelectStmt*)pRoot;
      nodesWalkSelectStmt(pSelect, SQL_CLAUSE_FROM, stmt2RestoreNodeContext, pCxt);
      // Interpolation ranges are not included in nodesWalkSelectStmt().
      nodesWalkExpr(pSelect->pRange, stmt2RestoreNodeContext, pCxt);
      nodesWalkExpr(pSelect->pRangeAround, stmt2RestoreNodeContext, pCxt);
      break;
    }
    case QUERY_NODE_SET_OPERATOR: {
      SSetOperator* pSetOper = (SSetOperator*)pRoot;
      nodesWalkExprs(pSetOper->pProjectionList, stmt2RestoreNodeContext, pCxt);
      nodesWalkExprs(pSetOper->pOrderByList, stmt2RestoreNodeContext, pCxt);
      for (int32_t i = 0; i < setOperatorChildCount(pSetOper); ++i)
        stmt2RestoreQueryContext(setOperatorChildAt(pSetOper, i), pCxt);
      break;
    }
    default:
      break;
  }
}

static int32_t stmt2InitQueryParseContext(STscStmt2* pStmt, SParseContext* pCtx) {
  void* charsetCxt = taosResolveCharsetCxt(pStmt->taos->optionInfo.charsetCxt);
  *pCtx = (SParseContext){.requestId = pStmt->exec.pRequest->requestId,
                          .acctId = pStmt->taos->acctId,
                          .minSecLevel = pStmt->taos->minSecLevel,
                          .maxSecLevel = pStmt->taos->maxSecLevel,
                          .db = pStmt->exec.pRequest->pDb,
                          .topicQuery = false,
                          .pSql = pStmt->sql.sqlStr,
                          .sqlLen = pStmt->sql.sqlLen,
                          .pMsg = pStmt->exec.pRequest->msgBuf,
                          .msgLen = ERROR_MSG_BUF_DEFAULT_SIZE,
                          .pTransporter = pStmt->taos->pAppInfo->pTransporter,
                          .pStmtCb = NULL,
                          .pUser = pStmt->taos->user,
                          .timezone = pStmt->taos->optionInfo.timezone,
                          .charsetCxt = charsetCxt,
                          .firstDayOfWeek = pStmt->taos->optionInfo.firstDayOfWeek,
                          .stmtBindVersion = pStmt->exec.pRequest->stmtBindVersion};
  tstrncpy(pCtx->timezoneName, pStmt->taos->optionInfo.timezoneName, sizeof(pCtx->timezoneName));
  pCtx->mgmtEpSet = getEpSet_s(&pStmt->taos->pAppInfo->mgmtEp);
  return catalogGetHandle(pStmt->taos->pAppInfo->clusterId, &pCtx->pCatalog);
}

void stmtRestoreCurrentQueryContext(SQuery* pQuery, STscObj* pTscObj, SReqResultInfo* pResInfo) {
  SStmt2QueryContext queryCxt = {.timezone = pTscObj->optionInfo.timezone,
                                 .charsetCxt = taosResolveCharsetCxt(pTscObj->optionInfo.charsetCxt),
                                 .firstDayOfWeek = pTscObj->optionInfo.firstDayOfWeek};
  tstrncpy(queryCxt.timezoneName, pTscObj->optionInfo.timezoneName, sizeof(queryCxt.timezoneName));
  stmt2RestoreQueryContext(pQuery->pRoot, &queryCxt);
  // Keep result decoding on the same execution-time snapshot as the query tree.
  pResInfo->timezone = queryCxt.timezone;
  pResInfo->charsetCxt = queryCxt.charsetCxt;
}

int stmtBindBatch2(TAOS_STMT2* stmt, TAOS_STMT2_BIND* bind, int32_t colIdx, SVCreateTbReq* pCreateTbReq) {
  STscStmt2* pStmt = (STscStmt2*)stmt;
  int32_t    code = 0;

  int64_t startUs = taosGetTimestampUs();

  if (qDebugFlag & DEBUG_TRACE) {
    (void)stmtPrintBindv(stmt, bind, colIdx, false);
  }

  if (pStmt->errCode != TSDB_CODE_SUCCESS) {
    return pStmt->errCode;
  }

  STMT_ERR_RET(stmtSwitchStatus(pStmt, STMT_BIND));

  if (pStmt->bInfo.needParse && pStmt->sql.runTimes && !stmtHasFailedExecResult(pStmt) && pStmt->sql.type > 0 &&
      STMT_TYPE_MULTI_INSERT != pStmt->sql.type) {
    pStmt->bInfo.needParse = false;
  }

  // The prepare-time request predates binding. Every query execution needs a
  // fresh request so its result snapshots match the session used for binding.
  // Keep that request while subsequent columns complete the same batch.
  if (pStmt->exec.pRequest && STMT_TYPE_QUERY == pStmt->sql.type && pStmt->sql.queryBoundColCount == 0) {
    resetRequest(pStmt);
  }

  STMT_ERR_RET(stmtCreateRequest(pStmt));
  if (pStmt->bInfo.needParse) {
    code = stmtParseSql(pStmt);
    if (code != TSDB_CODE_SUCCESS) {
      goto cleanup_root;
    }
  }

  if (STMT_TYPE_QUERY == pStmt->sql.type) {
    int32_t numParams = pStmt->sql.pQuery->placeholderNum;
    if (colIdx >= numParams) {
      code = TSDB_CODE_TSC_STMT_API_ERROR;
      goto cleanup_root;
    }
    if (pStmt->sql.queryBoundCols == NULL && numParams > 0) {
      pStmt->sql.queryBoundCols = taosMemoryCalloc(numParams, sizeof(uint8_t));
      if (pStmt->sql.queryBoundCols == NULL) {
        code = terrno;
        goto cleanup_root;
      }
    }
    void* charsetCxt = taosResolveCharsetCxt(pStmt->taos->optionInfo.charsetCxt);
    code = qStmtBindParams2(pStmt->sql.pQuery, bind, colIdx, charsetCxt);
    if (code != TSDB_CODE_SUCCESS) {
      goto cleanup_root;
    }
    if (colIdx < 0) {
      if (numParams > 0) memset(pStmt->sql.queryBoundCols, 1, numParams);
      pStmt->sql.queryBoundColCount = numParams;
    } else if (!pStmt->sql.queryBoundCols[colIdx]) {
      pStmt->sql.queryBoundCols[colIdx] = 1;
      ++pStmt->sql.queryBoundColCount;
    }
    // Reaching the final column alone does not establish a fresh binding.
    if (pStmt->sql.queryBoundColCount != numParams) return TSDB_CODE_SUCCESS;
    code = qStmtRefreshQuery2(pStmt->sql.pQuery);
    if (code != TSDB_CODE_SUCCESS) goto cleanup_root;
    stmtRestoreCurrentQueryContext(pStmt->sql.pQuery, pStmt->taos, &pStmt->exec.pRequest->body.resInfo);

    SParseContext ctx = {0};
    code = stmt2InitQueryParseContext(pStmt, &ctx);
    if (code != TSDB_CODE_SUCCESS) {
      goto cleanup_root;
    }

    // Fetch metadata for query(vtable need)
    SMetaData metaData = {0};
    code = stmtFetchMetadataForQuery(pStmt, &ctx, &metaData);
    if (TSDB_CODE_SUCCESS != code) {
      goto cleanup_root;
    }

    code = qStmtParseQuerySql(&ctx, pStmt->sql.pQuery, &metaData);
    if (TSDB_CODE_SUCCESS == code) {
      // Copy metaData to pRequest->parseMeta for potential future use
      // Similar to doAsyncQueryFromAnalyse when parseOnly is true
      catalogFreeMetaData(&pStmt->exec.pRequest->parseMeta);
      (void)memcpy(&pStmt->exec.pRequest->parseMeta, &metaData, sizeof(SMetaData));
      (void)memset(&metaData, 0, sizeof(SMetaData));  // Clear to avoid double free
    } else {
      catalogFreeMetaData(&metaData);
      TAOS_MEMSET(&metaData, 0, sizeof(SMetaData));
      goto cleanup_root;
    }

    if (pStmt->sql.pQuery->haveResultSet) {
      STMT_ERR_RET(setResSchemaInfo(&pStmt->exec.pRequest->body.resInfo, pStmt->sql.pQuery->pResSchema,
                                    pStmt->sql.pQuery->numOfResCols, pStmt->sql.pQuery->pResExtSchema, true));
      taosMemoryFreeClear(pStmt->sql.pQuery->pResSchema);
      taosMemoryFreeClear(pStmt->sql.pQuery->pResExtSchema);
      setResPrecision(&pStmt->exec.pRequest->body.resInfo, pStmt->sql.pQuery->precision);
    }

    TSWAP(pStmt->exec.pRequest->dbList, pStmt->sql.pQuery->pDbList);
    TSWAP(pStmt->exec.pRequest->tableList, pStmt->sql.pQuery->pTableList);
    TSWAP(pStmt->exec.pRequest->targetTableList, pStmt->sql.pQuery->pTargetTableList);

    // if (STMT_TYPE_QUERY == pStmt->sql.queryRes) {
    //   STMT_ERR_RET(stmtRestoreQueryFields(pStmt));
    // }

    // STMT_ERR_RET(stmtBackupQueryFields(pStmt));

    pStmt->queryBound = true;
    return TSDB_CODE_SUCCESS;

  cleanup_root:
    STMT2_ELOG("failed to parse query statement, unexpected code:%d, need to clean node", code);
    if (pStmt->sql.pQuery && pStmt->sql.pQuery->pRoot) {
      nodesDestroyNode(pStmt->sql.pQuery->pRoot);
      pStmt->sql.pQuery->pRoot = NULL;
    }
    STMT_ERR_RET(code);
  }

  if (pStmt->sql.stbInterlaceMode && NULL == pStmt->sql.siInfo.pDataCtx) {
    STMT_ERR_RET(stmtInitStbInterlaceTableInfo(pStmt));
  }

  STableDataCxt** pDataBlock = NULL;

  if (pStmt->exec.pCurrBlock) {
    pDataBlock = &pStmt->exec.pCurrBlock;
  } else {
    pDataBlock =
        (STableDataCxt**)taosHashGet(pStmt->exec.pBlockHash, pStmt->bInfo.tbFName, strlen(pStmt->bInfo.tbFName));
    if (NULL == pDataBlock) {
      STMT2_ELOG("table %s not found in exec blockHash:%p", pStmt->bInfo.tbFName, pStmt->exec.pBlockHash);
      STMT_ERR_RET(TSDB_CODE_TSC_STMT_CACHE_ERROR);
    }
    pStmt->exec.pCurrBlock = *pDataBlock;
    if (pStmt->sql.stbInterlaceMode) {
      taosArrayDestroy(pStmt->exec.pCurrBlock->pData->aCol);
      (*pDataBlock)->pData->aCol = NULL;
    }
    if (colIdx < -1) {
      pStmt->sql.bindRowFormat = true;
      taosArrayDestroy((*pDataBlock)->pData->aCol);
      (*pDataBlock)->pData->aCol = taosArrayInit(20, POINTER_BYTES);
    }
  }

  int64_t startUs2 = taosGetTimestampUs();
  pStmt->stat.bindDataUs1 += startUs2 - startUs;

  SStmtQNode* param = NULL;
  if (pStmt->sql.stbInterlaceMode) {
    STMT_ERR_RET(stmtAllocQNodeFromBuf(&pStmt->sql.siInfo.tbBuf, (void**)&param));
    param->tableColsIdx = -1;
    STMT_ERR_RET(stmtGetTableColsFromCache(pStmt, &param->tblData.aCol, &param->tableColsIdx));
    taosArrayClear(param->tblData.aCol);

    // param->tblData.aCol = taosArrayInit(20, POINTER_BYTES);

    param->restoreTbCols = false;
    param->tblData.isOrdered = true;
    param->tblData.isDuplicateTs = false;
    tstrncpy(param->tblData.tbName, pStmt->bInfo.tbName, TSDB_TABLE_NAME_LEN);

    param->pCreateTbReq = pCreateTbReq;
  }

  int64_t startUs3 = taosGetTimestampUs();
  int64_t startUs4 = 0;
  pStmt->stat.bindDataUs2 += startUs3 - startUs2;

  SArray*   pCols = pStmt->sql.stbInterlaceMode ? param->tblData.aCol : (*pDataBlock)->pData->aCol;
  SBlobSet* pBlob = NULL;
  if (pStmt->sql.predicateCols) {
    if (colIdx >= 0 || pStmt->sql.bindRowFormat || pStmt->sql.stbInterlaceMode) {
      STMT2_ELOG_E("update statement only supports batch column bind");
      STMT_ERR_RET(TSDB_CODE_TSC_STMT_API_ERROR);
    }
    code = qBindUpdateStmtColsValue2(*pDataBlock, pCols, bind, pStmt->exec.pRequest->msgBuf,
                                     pStmt->exec.pRequest->msgBufLen, pStmt->taos->optionInfo.charsetCxt,
                                     pStmt->sql.predicateCols);
    if (code) {
      STMT2_ELOG("bind update cols failed, error:%s", tstrerror(code));
      STMT_ERR_RET(code);
    }
    startUs4 = taosGetTimestampUs();
    pStmt->stat.bindDataUs3 += startUs4 - startUs3;
    goto _update_return;
  }
  if (colIdx < 0) {
    if (pStmt->sql.stbInterlaceMode) {
      (*pDataBlock)->pData->flags &= ~SUBMIT_REQ_COLUMN_DATA_FORMAT;
      code = qBindStmtStbColsValue2(*pDataBlock, pCols, pStmt->bInfo.fixedValueCols, bind, pStmt->exec.pRequest->msgBuf,
                                    pStmt->exec.pRequest->msgBufLen, &pStmt->sql.siInfo.pTSchema, pStmt->sql.pBindInfo,
                                    pStmt->taos->optionInfo.charsetCxt, &pBlob);
      param->tblData.isOrdered = (*pDataBlock)->ordered;
      param->tblData.isDuplicateTs = (*pDataBlock)->duplicateTs;
    } else {
      if (colIdx == -1) {
        if (pStmt->sql.bindRowFormat) {
          STMT2_ELOG_E("can't mix bind row format and bind column format");
          STMT_ERR_RET(TSDB_CODE_TSC_STMT_API_ERROR);
        }
        code = qBindStmtColsValue2(*pDataBlock, pCols, pStmt->bInfo.fixedValueCols, bind, pStmt->exec.pRequest->msgBuf,
                                   pStmt->exec.pRequest->msgBufLen, pStmt->taos->optionInfo.charsetCxt);
      } else {
        code =
            qBindStmt2RowValue(*pDataBlock, (*pDataBlock)->pData->aRowP, pStmt->bInfo.fixedValueCols, bind,
                               pStmt->exec.pRequest->msgBuf, pStmt->exec.pRequest->msgBufLen,
                               &(*pDataBlock)->pSchema, pStmt->sql.pBindInfo, pStmt->taos->optionInfo.charsetCxt);
      }
    }

    if (code) {
      STMT2_ELOG("bind cols or rows failed, error:%s", tstrerror(code));
      STMT_ERR_RET(code);
    }
  } else {
    if (pStmt->sql.stbInterlaceMode) {
      STMT2_ELOG_E("bind single column not allowed in stb insert mode");
      STMT_ERR_RET(TSDB_CODE_TSC_STMT_API_ERROR);
    }

    if (pStmt->sql.bindRowFormat) {
      STMT2_ELOG_E("can't mix bind row format and bind column format");
      STMT_ERR_RET(TSDB_CODE_TSC_STMT_API_ERROR);
    }

    if (colIdx != (pStmt->bInfo.sBindLastIdx + 1) && colIdx != 0) {
      STMT2_ELOG_E("bind column index not in sequence");
      STMT_ERR_RET(TSDB_CODE_TSC_STMT_API_ERROR);
    }

    pStmt->bInfo.sBindLastIdx = colIdx;

    if (0 == colIdx) {
      pStmt->bInfo.sBindRowNum = bind->num;
    }

    code = qBindStmtSingleColValue2(*pDataBlock, pCols, bind, pStmt->exec.pRequest->msgBuf,
                                    pStmt->exec.pRequest->msgBufLen, colIdx, pStmt->bInfo.sBindRowNum,
                                    pStmt->taos->optionInfo.charsetCxt);
    if (code) {
      STMT2_ELOG("bind single col failed, error:%s", tstrerror(code));
      STMT_ERR_RET(code);
    }
  }

  startUs4 = taosGetTimestampUs();
  pStmt->stat.bindDataUs3 += startUs4 - startUs3;

  if (pStmt->stbInterlaceMode) {
    if (param) param->tblData.pBlobSet = pBlob;
  }

_update_return:
  if (pStmt->sql.stbInterlaceMode) {
    STMT_ERR_RET(stmtAppendTablePostHandle(pStmt, param));
  } else {
    STMT_ERR_RET(stmtAddBatch2(pStmt));
  }

  pStmt->stat.bindDataUs4 += taosGetTimestampUs() - startUs4;
  if (pStmt->sql.type == STMT_TYPE_INSERT || pStmt->sql.type == STMT_TYPE_MULTI_INSERT) {
    pStmt->insertBatchPending = true;
  }
  return TSDB_CODE_SUCCESS;
}

/*
int stmtUpdateTableUid(STscStmt2* pStmt, SSubmitRsp* pRsp) {
  tscDebug("stmt start to update tbUid, blockNum:%d", pRsp->nBlocks);

  int32_t code = 0;
  int32_t finalCode = 0;
  size_t  keyLen = 0;
  void*   pIter = taosHashIterate(pStmt->exec.pBlockHash, NULL);
  while (pIter) {
    STableDataCxt* pBlock = *(STableDataCxt**)pIter;
    char*          key = taosHashGetKey(pIter, &keyLen);

    STableMeta* pMeta = qGetTableMetaInDataBlock(pBlock);
    if (pMeta->uid) {
      pIter = taosHashIterate(pStmt->exec.pBlockHash, pIter);
      continue;
    }

    SSubmitBlkRsp* blkRsp = NULL;
    int32_t        i = 0;
    for (; i < pRsp->nBlocks; ++i) {
      blkRsp = pRsp->pBlocks + i;
      if (strlen(blkRsp->tblFName) != keyLen) {
        continue;
      }

      if (strncmp(blkRsp->tblFName, key, keyLen)) {
        continue;
      }

      break;
    }

    if (i < pRsp->nBlocks) {
      tscDebug("auto created table %s uid updated from %" PRIx64 " to %" PRIx64, blkRsp->tblFName, pMeta->uid,
               blkRsp->uid);

      pMeta->uid = blkRsp->uid;
      pStmt->bInfo.tbUid = blkRsp->uid;
    } else {
      tscDebug("table %s not found in submit rsp, will update from catalog", pStmt->bInfo.tbFName);
      if (NULL == pStmt->pCatalog) {
        code = catalogGetHandle(pStmt->taos->pAppInfo->clusterId, &pStmt->pCatalog);
        if (code) {
          pIter = taosHashIterate(pStmt->exec.pBlockHash, pIter);
          finalCode = code;
          continue;
        }
      }

      code = stmtCreateRequest(pStmt);
      if (code) {
        pIter = taosHashIterate(pStmt->exec.pBlockHash, pIter);
        finalCode = code;
        continue;
      }

      STableMeta*      pTableMeta = NULL;
      SRequestConnInfo conn = {.pTrans = pStmt->taos->pAppInfo->pTransporter,
                               .requestId = pStmt->exec.pRequest->requestId,
                               .requestObjRefId = pStmt->exec.pRequest->self,
                               .mgmtEps = getEpSet_s(&pStmt->taos->pAppInfo->mgmtEp)};
      code = catalogGetTableMeta(pStmt->pCatalog, &conn, &pStmt->bInfo.sname, &pTableMeta);

      pStmt->stat.ctgGetTbMetaNum++;

      taos_free_result(pStmt->exec.pRequest);
      pStmt->exec.pRequest = NULL;

      if (code || NULL == pTableMeta) {
        pIter = taosHashIterate(pStmt->exec.pBlockHash, pIter);
        finalCode = code;
        taosMemoryFree(pTableMeta);
        continue;
      }

      pMeta->uid = pTableMeta->uid;
      pStmt->bInfo.tbUid = pTableMeta->uid;
      taosMemoryFree(pTableMeta);
    }

    pIter = taosHashIterate(pStmt->exec.pBlockHash, pIter);
  }

  return finalCode;
}
*/
/*
int stmtStaticModeExec(TAOS_STMT* stmt) {
  STscStmt2*   pStmt = (STscStmt2*)stmt;
  int32_t     code = 0;
  SSubmitRsp* pRsp = NULL;
  if (pStmt->sql.staticMode) {
    return TSDB_CODE_TSC_STMT_API_ERROR;
  }

  STMT_DLOG_E("start to exec");

  STMT_ERR_RET(stmtSwitchStatus(pStmt, STMT_EXECUTE));

  STMT_ERR_RET(qBuildStmtOutputFromTbList(pStmt->sql.pQuery, pStmt->sql.pVgHash, pStmt->exec.pTbBlkList,
pStmt->exec.pCurrBlock, pStmt->exec.tbBlkNum));

  launchQueryImpl(pStmt->exec.pRequest, pStmt->sql.pQuery, true, NULL);

  if (pStmt->exec.pRequest->code && NEED_CLIENT_HANDLE_ERROR(pStmt->exec.pRequest->code)) {
    code = refreshMeta(pStmt->exec.pRequest->pTscObj, pStmt->exec.pRequest);
    if (code) {
      pStmt->exec.pRequest->code = code;
    } else {
      tFreeSSubmitRsp(pRsp);
      STMT_ERR_RET(stmtResetStmt(pStmt));
      STMT_ERR_RET(TSDB_CODE_NEED_RETRY);
    }
  }

  STMT_ERR_JRET(pStmt->exec.pRequest->code);

  pStmt->exec.affectedRows = taos_affected_rows(pStmt->exec.pRequest);
  pStmt->affectedRows += pStmt->exec.affectedRows;

_return:

  stmtCleanExecInfo(pStmt, (code ? false : true), false);

  tFreeSSubmitRsp(pRsp);

  ++pStmt->sql.runTimes;

  STMT_RET(code);
}
*/

static int32_t createParseContext(const SRequestObj* pRequest, SParseContext** pCxt, SSqlCallbackWrapper* pWrapper) {
  const STscObj* pTscObj = pRequest->pTscObj;

  *pCxt = taosMemoryCalloc(1, sizeof(SParseContext));
  if (*pCxt == NULL) {
    return terrno;
  }

  void* charsetCxt = taosResolveCharsetCxt(pTscObj->optionInfo.charsetCxt);

  **pCxt = (SParseContext){.requestId = pRequest->requestId,
                           .requestRid = pRequest->self,
                           .acctId = pTscObj->acctId,
                           .db = pRequest->pDb,
                           .topicQuery = false,
                           .pSql = pRequest->sqlstr,
                           .pOriginalSql = pRequest->pOriginalSql,
                           .sqlLen = pRequest->sqlLen,
                           .pMsg = pRequest->msgBuf,
                           .msgLen = ERROR_MSG_BUF_DEFAULT_SIZE,
                           .pTransporter = pTscObj->pAppInfo->pTransporter,
                           .pStmtCb = NULL,
                           .pUser = pTscObj->user,
                           .userId = pTscObj->userId,
                           .pEffectiveUser = pRequest->effectiveUser,
                           .isSuperUser = (0 == strcmp(pTscObj->user, TSDB_DEFAULT_USER)),
                           .enableSysInfo = pTscObj->sysInfo,
                           .sodInitial = pTscObj->pAppInfo->serverCfg.sodInitial,
                           .privInfo = pWrapper->pParseCtx ? pWrapper->pParseCtx->privInfo : 0,
                           .async = true,
                           .svrVer = pTscObj->sVer,
                           .streamTriggerSourceCols = pTscObj->streamTriggerSourceCols,
                           .nodeOffline = (pTscObj->pAppInfo->onlineDnodes < pTscObj->pAppInfo->totalDnodes),
                           .allocatorId = pRequest->allocatorRefId,
                           .parseSqlFp = clientParseSql,
                           .parseSqlParam = pWrapper,
                           .charsetCxt = charsetCxt};
  int8_t biMode = atomic_load_8(&((STscObj*)pTscObj)->biMode);
  (*pCxt)->biMode = biMode;
  return TSDB_CODE_SUCCESS;
}

static void asyncQueryCb(void* userdata, TAOS_RES* res, int code) {
  STscStmt2*        pStmt = userdata;
  __taos_async_fn_t fp = pStmt->options.asyncExecFn;
  SRequestObj*      pResult = (SRequestObj*)res;
  if (pResult != NULL && code == TSDB_CODE_SUCCESS && pResult->code != TSDB_CODE_SUCCESS) {
    code = pResult->code;
  } else if (pResult != NULL && code != TSDB_CODE_SUCCESS && pResult->code != code) {
    pResult->code = code;
    if (pResult->msgBuf != NULL) {
      pResult->msgBuf[0] = '\0';
    }
  }
  pStmt->asyncResultAvailable = true;
  pStmt->exec.pRequest->inCallback = true;
  pStmt->exec.affectedRows = 0;

  // NEED_CLIENT_HANDLE_ERROR: retry internally without notifying user; retry completion uses this same cb + fp once.
  if (code != TSDB_CODE_SUCCESS && NEED_CLIENT_HANDLE_ERROR(code) && pStmt->pVgDataBlocksForRetry != NULL) {
    int32_t origExecCode = code;
    STMT2_WLOG("async exec got NEED_CLIENT_HANDLE_ERROR (code:%s), retrying internally", tstrerror(code));

    // Try to retry internally; completion uses asyncQueryCb so user fp runs once with the final result.
    int32_t retryCode = refreshMeta(pStmt->exec.pRequest->pTscObj, pStmt->exec.pRequest, origExecCode);
    if (origExecCode == TSDB_CODE_TDB_TABLE_NOT_EXIST || origExecCode == TSDB_CODE_PAR_TABLE_NOT_EXIST) {
      if (stmtCanPatchTableMetaAfterRefresh(retryCode)) {
        retryCode = stmtUpdateVgDataBlocksTbMetaFromCatalog(pStmt, pStmt->exec.pRequest);
      }
    } else if (retryCode == TSDB_CODE_SUCCESS && stmtIsSchemaVersionRetryError(origExecCode)) {
      retryCode = stmtUpdateVgDataBlocksSchemaVer(pStmt, pStmt->exec.pRequest);
    }
    stmtInvalidateStbInterlaceTableUidCache(pStmt);
    if (retryCode == TSDB_CODE_SUCCESS) {
      retryCode = stmtRestoreVgDataBlocksForRetry(pStmt);
      // Reuse the same pRequest so its tableList/dbList (set during initial parse) survive for
      // any subsequent refreshMeta calls. Building a fresh request here would leave those arrays
      // empty and break all future internal retries (refreshMeta returns TSDB_CODE_APP_ERROR
      // when both lists are empty).
      if (retryCode == TSDB_CODE_SUCCESS) {
        stmtSoftResetRequestForRetry(pStmt);
        retryCode = stmtCreateRequest(pStmt);
      }
      if (retryCode == TSDB_CODE_SUCCESS) {
        SRequestObj*         pNewReq = pStmt->exec.pRequest;
        SSqlCallbackWrapper* pWrapper = taosMemoryCalloc(1, sizeof(SSqlCallbackWrapper));
        if (pWrapper == NULL) {
          retryCode = terrno;
        } else {
          pWrapper->pRequest = pNewReq;
          pNewReq->pWrapper = pWrapper;
          retryCode = createParseContext(pNewReq, &pWrapper->pParseCtx, pWrapper);
          if (retryCode == TSDB_CODE_SUCCESS) {
            pNewReq->wlrStmtExecCallId = pResult->wlrStmtExecCallId;
            pNewReq->wlrStmtExecBeginMonoNs = pResult->wlrStmtExecBeginMonoNs;
            pNewReq->wlrStmtExecApiType = pResult->wlrStmtExecApiType;
            pNewReq->syncQuery = false;
            // Same as first exec: asyncQueryCb invokes user asyncExecFn once with userdata (not raw pStmt as fp's 1st arg).
            pNewReq->body.queryFp = asyncQueryCb;
            ((SSyncQueryParam*)(pNewReq)->body.interParam)->userParam = pStmt;
            launchAsyncQuery(pNewReq, pStmt->sql.pQuery, NULL, pWrapper);
            // Retry asyncQueryCb will call fp, stmtCleanExecInfo, and tsem_post(asyncExecSem).
            return;
          }
          destorySqlCallbackWrapper(pWrapper);
          pNewReq->pWrapper = NULL;
        }
      }
      if (retryCode != TSDB_CODE_SUCCESS) {
        STMT2_ELOG("retry failed, code:%d, original exec error code:%d", retryCode, origExecCode);
      }
    }
    // Retry setup failed (did not return above): expose the final retry error consistently to the callback.
    code = retryCode;
    if (pResult->code != code) {
      pResult->code = code;
      if (pResult->msgBuf != NULL) {
        pResult->msgBuf[0] = '\0';
      }
    }
    stmtStoreExecOutcome(pStmt, code, pResult);
    uint64_t wlrParentCallId = stmt2WlrExecCallId(pStmt, res);
    stmt2WlrExecDone(pStmt, code, res);
    stmtReportInsertExec(pStmt, code);
    if (fp) {
      SWlrCallbackScope scope;
      wlrCallbackScopeBegin(wlrParentCallId, &scope);
      if (pResult != NULL && STMT_TYPE_QUERY == pStmt->sql.type) {
        pResult->metric.end = taosGetTimestampUs();
      }
      STscStmt2* previousCallback = stmtExecCallback;
      stmtExecCallback = pStmt;
      fp(pStmt->options.userdata, res, code);
      stmtExecCallback = previousCallback;
      wlrCallbackScopeEnd(&scope);
    }
  } else {
    if (code == TSDB_CODE_SUCCESS) {
      pStmt->exec.affectedRows = taos_affected_rows(res);
      pStmt->affectedRows += pStmt->exec.affectedRows;
    }

    stmtStoreExecOutcome(pStmt, code, (SRequestObj*)res);
    uint64_t wlrParentCallId = stmt2WlrExecCallId(pStmt, res);
    stmt2WlrExecDone(pStmt, code, res);
    stmtReportInsertExec(pStmt, code);
    if (fp) {
      SWlrCallbackScope scope;
      wlrCallbackScopeBegin(wlrParentCallId, &scope);
      if (pResult != NULL && STMT_TYPE_QUERY == pStmt->sql.type) {
        pResult->metric.end = taosGetTimestampUs();
      }
      STscStmt2* previousCallback = stmtExecCallback;
      stmtExecCallback = pStmt;
      fp(pStmt->options.userdata, res, code);
      stmtExecCallback = previousCallback;
      wlrCallbackScopeEnd(&scope);
    }
  }

  if (pStmt->exec.pRequest != NULL) {
    pStmt->exec.pRequest->inCallback = false;
  }
  // Release the concurrency slot reserved by launchAsyncQuery() before the
  // request is finalized (and possibly destroyed); this request may be reused
  // by the next STMT2 execution.
  clientRequestSessionRelease(pStmt->exec.pRequest);

  int32_t wlrDepth = wlrInternalBegin();
  int32_t finalCode = stmtFinalizeExecBatch(pStmt, code, true);
  wlrInternalEnd(wlrDepth);
  if (finalCode != code) {
    STMT2_ELOG("async exec cleanup failed, code:%d", finalCode);
  } else if (code != TSDB_CODE_SUCCESS) {
    STMT2_ELOG("async exec failed, code:%d", code);
  }

  if (tsem_post(&pStmt->asyncExecSem) != 0) {
    STMT2_ELOG_E("fail to post asyncExecSem");
  }
}

static int stmtExecLiteral2(TAOS_STMT2* stmt, int *affected_rows, const SWorkloadCallToken* wlrToken) {
  STscStmt2* pStmt = (STscStmt2*)stmt;
  int32_t    code = 0;

  if (pStmt->ctx.code) {
    return pStmt->ctx.code;
  }

  if (pStmt->ctx.prepared == 0) {
    SET_ERR("literal sql statement not fully prepared yet");
    STMT_ERR_RET(TSDB_CODE_TSC_STMT_API_ERROR);
  }

  if (pStmt->ctx.executing) {
    SET_ERR("previous execution of literal sql statement still in progress");
    STMT_ERR_RET(TSDB_CODE_TSC_STMT_API_ERROR);
  }

  if (pStmt->ctx.executed) {
    SET_ERR("multiple execution of a prepared literal sql statement "
        "not supported yet");
    STMT_ERR_RET(TSDB_CODE_TSC_STMT_API_ERROR);
  }

  pStmt->ctx.executing = 1;

  // Semantic analysis may rewrite SHOW into SELECT during execution.
  if (pStmt->exec.pRequest != NULL) {
    pStmt->exec.pRequest->stmtExecStarted = true;
    atomic_store_64(&pStmt->exec.pRequest->metric.start, taosGetTimestampUs());
    pStmt->exec.pRequest->metric.end = 0;
    pStmt->exec.pRequest->metric.fetchWaitUs = 0;
  }

  // The prepare round-trip consumed the one-shot query callback, so re-arm it for execute on the reused
  // request; otherwise the response only posts rspSem and this caller waits on ctx.sem forever.
  if (pStmt->exec.pRequest != NULL) {
    pStmt->exec.pRequest->body.queryFp = stmtLiteralCallback;
    ((SSyncQueryParam*)pStmt->exec.pRequest->body.interParam)->userParam = pStmt;
  }

  // NOTE: triggering execution logic of a prepared literal sql statement
  stmt2WlrInstallLiteralExecToken(pStmt, wlrToken);
  taosAsyncExecLiteral(stmt);

  if (pStmt->options.asyncExecFn == NULL) {
    // NOTE: waiting for execution process to finish
    tsem_wait(&pStmt->ctx.sem);

    // NOTE: `executing` and `executed` are mutualy exclusive
    pStmt->ctx.executing = 0;
    pStmt->ctx.executed = 1;

    if (pStmt->ctx.code == TSDB_CODE_SUCCESS) {
      pStmt->exec.affectedRows = pStmt->ctx.has_result_set ? 0 : taos_affected_rows(pStmt->exec.pRequest);
      if (affected_rows) *affected_rows = pStmt->exec.affectedRows;
    }
    return pStmt->ctx.code;
  }

  // NOTE: what if taosAsyncExecLiteral failed prematurelly?
  return TSDB_CODE_SUCCESS;
}

static int32_t stmt2RefreshMySqlQuery(STscStmt2* pStmt) {
  SQuery*      pQuery = pStmt->sql.pQuery;
  SRequestObj* pRequest = pStmt->exec.pRequest;
  int32_t     code = qStmtRefreshQuery2(pQuery);
  if (code != TSDB_CODE_SUCCESS) return code;

  stmtRestoreCurrentQueryContext(pQuery, pStmt->taos, &pRequest->body.resInfo);
  SParseContext ctx = {0};
  code = stmt2InitQueryParseContext(pStmt, &ctx);
  if (code != TSDB_CODE_SUCCESS) return code;
  code = qStmtParseQuerySql(&ctx, pQuery, &pRequest->parseMeta);
  if (code != TSDB_CODE_SUCCESS) return code;

  if (pQuery->haveResultSet) {
    code = setResSchemaInfo(&pRequest->body.resInfo, pQuery->pResSchema, pQuery->numOfResCols,
                            pQuery->pResExtSchema, true);
    if (code != TSDB_CODE_SUCCESS) return code;
    taosMemoryFreeClear(pQuery->pResSchema);
    taosMemoryFreeClear(pQuery->pResExtSchema);
    setResPrecision(&pRequest->body.resInfo, pQuery->precision);
  }

  TSWAP(pRequest->dbList, pQuery->pDbList);
  TSWAP(pRequest->tableList, pQuery->pTableList);
  TSWAP(pRequest->targetTableList, pQuery->pTargetTableList);
  taosArrayDestroy(pQuery->pDbList);
  taosArrayDestroy(pQuery->pTableList);
  taosArrayDestroy(pQuery->pTargetTableList);
  pQuery->pDbList = NULL;
  pQuery->pTableList = NULL;
  pQuery->pTargetTableList = NULL;
  return TSDB_CODE_SUCCESS;
}

// Cache entries may belong to the previous execution. Only tables with this batch's data
// participate in metadata refresh; a cached super-table template does not identify its child.
static int32_t stmtSetInsertTargets(STscStmt2* pStmt) {
  // Fixed SQL already has the parser's refresh dependencies, including USING.
  if ((pStmt->bInfo.tbNameFlag & IS_FIXED_VALUE) != 0 &&
      taosArrayGetSize(pStmt->exec.pRequest->tableList) > 0) {
    return TSDB_CODE_SUCCESS;
  }
  SArray* tables = taosArrayInit(8, sizeof(SName));
  SArray* dbs = taosArrayInit(8, TSDB_DB_FNAME_LEN);
  SHashObj* dbSet = taosHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_NO_LOCK);
  int32_t code = TSDB_CODE_SUCCESS;
  void* iter = NULL;
  if (tables == NULL || dbs == NULL || dbSet == NULL) {
    code = terrno;
    goto _exit;
  }
  while ((iter = taosHashIterate(pStmt->exec.pBlockHash, iter)) != NULL) {
    STableDataCxt* block = *(STableDataCxt**)iter;
    SSubmitTbData* data = block->pData;
    if (data == NULL) continue;
    if (data->flags & SUBMIT_REQ_COLUMN_DATA_FORMAT) {
      SColData* col = taosArrayGet(data->aCol, 0);
      if (col == NULL || col->nVal <= 0) continue;
    } else if (taosArrayGetSize(data->aRowP) == 0) {
      continue;
    }
    size_t keyLen = 0;
    const char* key = taosHashGetKey(iter, &keyLen);
    char fullName[TSDB_TABLE_FNAME_LEN] = {0};
    SName name = {0};
    char db[TSDB_DB_FNAME_LEN] = {0};
    tstrncpy(fullName, key, TMIN(sizeof(fullName), keyLen + 1));
    code = tNameFromString(&name, fullName, T_NAME_ACCT | T_NAME_DB | T_NAME_TABLE);
    if (code != TSDB_CODE_SUCCESS) goto _exit;
    bool refreshStable = data->pCreateTbReq != NULL && data->pCreateTbReq->type == TSDB_CHILD_TABLE;
    if (refreshStable) {
      const char* stable = data->pCreateTbReq->ctb.stbName;
      if (stable == NULL || stable[0] == '\0') {
        code = TSDB_CODE_TSC_STMT_API_ERROR;
        goto _exit;
      }
      // The child may not exist until this submit succeeds. Refresh its USING dependency.
      code = tNameAddTbName(&name, stable, strlen(stable));
      if (code != TSDB_CODE_SUCCESS) goto _exit;
    }
    code = tNameGetFullDbName(&name, db);
    if (code != TSDB_CODE_SUCCESS) goto _exit;
    bool found = false;
    for (int32_t i = 0; refreshStable && i < taosArrayGetSize(tables); ++i) {
      if (tNameTbNameEqual(taosArrayGet(tables, i), &name)) {
        found = true;
        break;
      }
    }
    if (!found && taosArrayPush(tables, &name) == NULL) {
      code = terrno;
      goto _exit;
    }
    if (taosHashGet(dbSet, db, strlen(db)) == NULL) {
      code = taosHashPut(dbSet, db, strlen(db), &name.acctId, sizeof(name.acctId));
      if (code != TSDB_CODE_SUCCESS) goto _exit;
      if (taosArrayPush(dbs, db) == NULL) {
        code = terrno;
        goto _exit;
      }
    }
  }
  TSWAP(pStmt->exec.pRequest->tableList, tables);
  TSWAP(pStmt->exec.pRequest->dbList, dbs);
_exit:
  if (iter != NULL) taosHashCancelIterate(pStmt->exec.pBlockHash, iter);
  taosArrayDestroy(tables);
  taosArrayDestroy(dbs);
  taosHashCleanup(dbSet);
  return code;
}

int stmtExec2(TAOS_STMT2* stmt, int* affected_rows, const SWorkloadCallToken* wlrToken) {
  STscStmt2* pStmt = (STscStmt2*)stmt;
  int32_t    code = 0;
  int64_t    startUs = taosGetTimestampUs();

  STMT2_DLOG_E("start to exec");

  pStmt->exec.affectedRows = 0;
  if (affected_rows != NULL) {
    *affected_rows = 0;
  }

  STMT_ERR_RET(stmtWaitAsyncBind(pStmt, false));
  if (pStmt->insertBatchPending && pStmt->exec.pRequest != NULL) {
    SRequestObj* request = pStmt->exec.pRequest;
    request->stmtExecStarted = true;
    request->stmtType = QUERY_NODE_VNODE_MODIFY_STMT;
    request->stmtMonitorSnapshotValid = false;
    request->stmtMetricsReported = false;
    request->insertReqCounted = false;
    atomic_store_64(&request->metric.start, startUs);
    request->metric.end = 0;
    request->metric.fetchWaitUs = 0;
  }
  code = atomic_load_32(&pStmt->errCode);
  if (code != TSDB_CODE_SUCCESS) {
    stmtReportInsertExec(pStmt, code);
    return code;
  }

  if (stmtIsLiteral(pStmt)) {
    return stmtExecLiteral2(stmt, affected_rows, wlrToken);
  }

  stmtClearExecResult2(pStmt);

  if (pStmt->sql.stbInterlaceMode) {
    code = stmtAddBatch2(pStmt);
    if (code != TSDB_CODE_SUCCESS) goto _exec_failed;
  }

  code = stmtSwitchStatus(pStmt, STMT_EXECUTE);
  if (code != TSDB_CODE_SUCCESS) goto _exec_failed;

  if (STMT_TYPE_QUERY == pStmt->sql.type) {
    // Fetching parameter metadata does not bind a query or create its executable root.
    if (!pStmt->queryBound || pStmt->exec.pRequest == NULL || pStmt->sql.pQuery == NULL ||
        pStmt->sql.pQuery->pRoot == NULL) {
      code = TSDB_CODE_TSC_STMT_API_ERROR;
      goto _return;
    }
    // A successful bind belongs to one execution, including failures before dispatch.
    pStmt->queryBound = false;
    if (pStmt->sql.queryBoundCols != NULL) {
      memset(pStmt->sql.queryBoundCols, 0, pStmt->sql.pQuery->placeholderNum);
    }
    pStmt->sql.queryBoundColCount = 0;
    SRequestObj* pRequest = pStmt->exec.pRequest;
    pRequest->stmtExecStarted = true;
    pRequest->stmtType = nodeType(pStmt->sql.pQuery->pRoot);
    atomic_store_64(&pRequest->metric.start, startUs);
    pRequest->metric.end = 0;
    pRequest->metric.fetchWaitUs = 0;
    if (pStmt->sql.pQuery->hasMySqlContextFunc) {
      code = stmt2RefreshMySqlQuery(pStmt);
      if (code != TSDB_CODE_SUCCESS) {
        pRequest->code = code;
        pRequest->metric.end = taosGetTimestampUs();
        goto _return;
      }
    }
  }

  if (STMT_TYPE_QUERY != pStmt->sql.type) {
    if (pStmt->sql.stbInterlaceMode) {
      int64_t startTs = taosGetTimestampUs();
      // wait for stmt bind thread to finish
      while (atomic_load_64(&pStmt->sql.siInfo.tbRemainNum)) {
        taosUsleep(1);
      }

      int32_t asyncCode = atomic_load_32(&pStmt->errCode);
      if (asyncCode != TSDB_CODE_SUCCESS) {
        code = asyncCode;
        goto _exec_failed;
      }

      pStmt->stat.execWaitUs += taosGetTimestampUs() - startTs;
      // qBuildStmtFinOutput consumes pVgroupList through the query's freeArrayFunc, including on failure.
      // Clear the pointer before propagating the error so stmt close cannot destroy the list again.
      int32_t vgCode = qBuildStmtFinOutput(pStmt->sql.pQuery, pStmt->sql.pVgHash, pStmt->sql.siInfo.pVgroupList);
      pStmt->sql.siInfo.pVgroupList = NULL;
      taosHashCleanup(pStmt->sql.siInfo.pVgroupHash);
      pStmt->sql.siInfo.pVgroupHash = NULL;
      if (vgCode != TSDB_CODE_SUCCESS) {
        code = vgCode;
        goto _exec_failed;
      }
    } else {
      tDestroySubmitTbData(pStmt->exec.pCurrTbData, TSDB_MSG_FLG_ENCODE);
      taosMemoryFreeClear(pStmt->exec.pCurrTbData);

      code = qCloneCurrentTbData(pStmt->exec.pCurrBlock, &pStmt->exec.pCurrTbData);
      if (code != TSDB_CODE_SUCCESS) goto _exec_failed;

      code = stmtSetInsertTargets(pStmt);
      if (code != TSDB_CODE_SUCCESS) goto _exec_failed;

      code = qBuildStmtOutput(pStmt->sql.pQuery, pStmt->sql.pVgHash, pStmt->exec.pBlockHash);
      if (code != TSDB_CODE_SUCCESS) goto _exec_failed;
    }
    // Save serialized data blocks for potential NEED_CLIENT_HANDLE_ERROR retry before the planner
    // takes ownership of pDataBlocks during createQueryPlan.
    code = stmtSaveVgDataBlocksForRetry(pStmt);
    if (code != TSDB_CODE_SUCCESS) goto _exec_failed;
  }

  pStmt->asyncResultAvailable = false;
  SRequestObj*      pRequest = pStmt->exec.pRequest;
  pRequest->execDispatched = false;
  __taos_async_fn_t fp = pStmt->options.asyncExecFn;
  STMT2_DLOG("EXEC INFO :req:0x%" PRIx64 ", QID:0x%" PRIx64 ", exec sql:%s,  conn:%" PRId64, pRequest->self,
             pRequest->requestId, pStmt->sql.sqlStr, pRequest->pTscObj->id);

  if (!fp) {
    launchQueryImpl(pStmt->exec.pRequest, pStmt->sql.pQuery, true, NULL);
    code = pStmt->exec.pRequest->code;

    if (code != TSDB_CODE_SUCCESS && NEED_CLIENT_HANDLE_ERROR(code)) {
      int32_t origExecCode = code;
      STMT2_WLOG_E("exec failed errorcode:NEED_CLIENT_HANDLE_ERROR, refresh meta and retry internally");
      code = refreshMeta(pStmt->exec.pRequest->pTscObj, pStmt->exec.pRequest, origExecCode);
      if (pStmt->pVgDataBlocksForRetry != NULL &&
          (origExecCode == TSDB_CODE_TDB_TABLE_NOT_EXIST || origExecCode == TSDB_CODE_PAR_TABLE_NOT_EXIST)) {
        if (stmtCanPatchTableMetaAfterRefresh(code)) {
          code = stmtUpdateVgDataBlocksTbMetaFromCatalog(pStmt, pStmt->exec.pRequest);
        }
      } else if (code == TSDB_CODE_SUCCESS && pStmt->pVgDataBlocksForRetry != NULL &&
                 stmtIsSchemaVersionRetryError(origExecCode)) {
        code = stmtUpdateVgDataBlocksSchemaVer(pStmt, pStmt->exec.pRequest);
      }
      stmtInvalidateStbInterlaceTableUidCache(pStmt);
      if (code == TSDB_CODE_SUCCESS && pStmt->pVgDataBlocksForRetry != NULL) {
        // Restore saved serialized data blocks and re-execute with refreshed meta.
        code = stmtRestoreVgDataBlocksForRetry(pStmt);
        if (code == TSDB_CODE_SUCCESS) {
          // Reuse the same pRequest so its tableList/dbList survive for any subsequent
          // refreshMeta calls; building a fresh request would leave them empty.
          stmtSoftResetRequestForRetry(pStmt);
          code = stmtCreateRequest(pStmt);
        }
        if (code == TSDB_CODE_SUCCESS) {
          launchQueryImpl(pStmt->exec.pRequest, pStmt->sql.pQuery, true, NULL);
          code = pStmt->exec.pRequest->code;
        } else {
          STMT2_ELOG("retry setup failed, code:%d, original exec error code:%d", code, origExecCode);
        }
      } else if (code == TSDB_CODE_SUCCESS) {
        code = pStmt->exec.pRequest->code;
      } else {
        STMT2_ELOG("refresh meta and retry internally failed, code:%d, original exec error code:%d", code,
                   origExecCode);
      }
    }

    // Metadata refresh can replace the execution error. Queries retain this
    // result object, so expose the same final code through both public APIs.
    if (pStmt->exec.pRequest->code != code) {
      pStmt->exec.pRequest->code = code;
      if (pStmt->exec.pRequest->msgBuf != NULL) {
        pStmt->exec.pRequest->msgBuf[0] = '\0';
      }
    }
    stmtStoreExecOutcome(pStmt, code, pStmt->exec.pRequest);
    if (STMT_TYPE_QUERY == pStmt->sql.type) {
      pStmt->exec.pRequest->metric.end = taosGetTimestampUs();
    }
    if (code == TSDB_CODE_SUCCESS) {
      pStmt->exec.affectedRows = taos_affected_rows(pStmt->exec.pRequest);
      if (affected_rows != NULL) {
        *affected_rows = pStmt->exec.affectedRows;
      }
      pStmt->affectedRows += pStmt->exec.affectedRows;
    }

    code = stmtFinalizeExecBatch(pStmt, code, false);

    if (code != TSDB_CODE_SUCCESS) {
      terrno = code;
      STMT2_ELOG("exec failed, error:%s", tstrerror(code));
    }
    pStmt->stat.execUseUs += taosGetTimestampUs() - startUs;
    return code;
  } else {
    SSqlCallbackWrapper* pWrapper = taosMemoryCalloc(1, sizeof(SSqlCallbackWrapper));
    if (pWrapper == NULL) {
      code = terrno;
    } else {
      pWrapper->pRequest = pRequest;
      pRequest->pWrapper = pWrapper;
    }
    if (TSDB_CODE_SUCCESS == code) {
      code = createParseContext(pRequest, &pWrapper->pParseCtx, pWrapper);
    }
    if (code != TSDB_CODE_SUCCESS) {
      pRequest->code = code;
      if (STMT_TYPE_QUERY == pStmt->sql.type) {
        pRequest->metric.end = taosGetTimestampUs();
      }
      stmtStoreExecOutcome(pStmt, code, pRequest);
      int32_t finalCode = stmtFinalizeExecBatch(pStmt, code, false);
      if (finalCode != code) {
        STMT2_ELOG("async exec setup cleanup failed, code:%d", finalCode);
      }
      code = finalCode;
      goto _return;
    }

    pRequest->syncQuery = false;
    pRequest->queryReqCounted = false;
    pRequest->body.queryFp = asyncQueryCb;
    ((SSyncQueryParam*)(pRequest)->body.interParam)->userParam = pStmt;

    stmt2WlrInstallRequestExecToken(pRequest, wlrToken);
    pStmt->execSemWaited = false;
    tscReqStartStatement(pRequest);  // the request may be reused from a previous execution: check it afresh
    launchAsyncQuery(pRequest, pStmt->sql.pQuery, NULL, pWrapper);
  }

_return:
  if (code) {
    stmtClearRetryTags(pStmt);
    STMT2_ELOG("exec failed, error:%s", tstrerror(code));
  }
  pStmt->stat.execUseUs += taosGetTimestampUs() - startUs;

  STMT_RET(code);

_exec_failed:
  stmtReportInsertExec(pStmt, code);
  goto _return;
}

int stmtClose2(TAOS_STMT2* stmt) {
  STscStmt2* pStmt = (STscStmt2*)stmt;

  STMT2_DLOG_E("start to close stmt");
  STMT_ERR_RET(stmtWaitAsyncBind(pStmt, true));
  if (pStmt->asyncExecSemInited && !pStmt->execSemWaited) {
    int32_t code = tsem_wait(&pStmt->asyncExecSem);
    if (code != 0) {
      STMT2_ELOG_E("fail to wait asyncExecSem");
      return code;
    }
    pStmt->execSemWaited = true;
  }
  stmtStopBindThread(pStmt);
  taosMemoryFreeClear(pStmt->db);

  if (pStmt->asyncBindParamInited) {
    (void)taosThreadCondDestroy(&pStmt->asyncBindParam.waitCond);
    (void)taosThreadMutexDestroy(&pStmt->asyncBindParam.mutex);
    pStmt->asyncBindParamInited = false;
  }

  /* On macOS dispatch_semaphore_dispose requires value >= orig (1). After tsem_wait above value is 0; post once before
   * destroy. */
  if (pStmt->asyncExecSemInited) {
    if (tsem_post(&pStmt->asyncExecSem) != 0) {
      STMT2_ELOG_E("fail to post asyncExecSem");
    }
  }

  // NOTE: do NOT release until asynchronous operations have completed
  stmt2LiteralCtxRelease(&pStmt->ctx);

  STMT2_DLOG("stbInterlaceMode:%d, statInfo: ctgGetTbMetaNum=>%" PRId64 ", getCacheTbInfo=>%" PRId64
             ", parseSqlNum=>%" PRId64 ", pStmt->stat.bindDataNum=>%" PRId64
             ", settbnameAPI:%u, bindAPI:%u, addbatchAPI:%u, execAPI:%u"
             ", setTbNameUs:%" PRId64 ", bindDataUs:%" PRId64 ",%" PRId64 ",%" PRId64 ",%" PRId64 " addBatchUs:%" PRId64
             ", execWaitUs:%" PRId64 ", execUseUs:%" PRId64 ", asyncQueueWaitUs:%" PRId64
             ", asyncBackpressureUs:%" PRId64 ", asyncAppendUs:%" PRId64 ", asyncTaskNum:%" PRId64
             ", asyncQueueHighWater:%" PRId64,
             pStmt->sql.stbInterlaceMode, pStmt->stat.ctgGetTbMetaNum, pStmt->stat.getCacheTbInfo,
             pStmt->stat.parseSqlNum, pStmt->stat.bindDataNum, pStmt->seqIds[STMT_SETTBNAME], pStmt->seqIds[STMT_BIND],
             pStmt->seqIds[STMT_ADD_BATCH], pStmt->seqIds[STMT_EXECUTE], pStmt->stat.setTbNameUs,
             pStmt->stat.bindDataUs1, pStmt->stat.bindDataUs2, pStmt->stat.bindDataUs3, pStmt->stat.bindDataUs4,
             pStmt->stat.addBatchUs, pStmt->stat.execWaitUs, pStmt->stat.execUseUs, pStmt->stat.asyncQueueWaitUs,
             pStmt->stat.asyncBackpressureUs, pStmt->stat.asyncAppendUs, pStmt->stat.asyncTaskNum,
             pStmt->stat.asyncQueueHighWater);
  if (pStmt->sql.stbInterlaceMode) {
    pStmt->bInfo.tagsCached = false;
  }
  pStmt->bInfo.boundColsCached = false;

  STMT_ERR_RET(stmtCleanSQLInfo(pStmt));

  if (pStmt->asyncExecSemInited) {
    if (tsem_destroy(&pStmt->asyncExecSem) != 0) {
      STMT2_ELOG_E("fail to destroy asyncExecSem");
    }
    pStmt->asyncExecSemInited = false;
  }
  taosMemoryFree(stmt);

  return TSDB_CODE_SUCCESS;
}

const char* stmt2Errstr(TAOS_STMT2* stmt) {
  if (stmt == NULL) {
    return (const char*)tstrerror(terrno);
  }

  STscStmt2* pStmt = (STscStmt2*)stmt;

  if (stmtIsLiteral(pStmt)) {
    if (NULL == pStmt->exec.pRequest) {
      // NOTE: since pStmt->exec.pRequest not fully prepared yet
      //       error msg is stored in pStmt->msgBuf via `SET_ERR`
      return pStmt->msgBuf;
    } else if (pStmt->exec.pRequest->msgBuf[0]) {
      // NOTE: reuse error msg stored in `msgBuf`
      return pStmt->exec.pRequest->msgBuf;
    }
    return pStmt->exec.pRequest->msgBuf;
  }

  if (pStmt->errCode != TSDB_CODE_SUCCESS) {
    SRequestObj* pRequest = pStmt->exec.pRequest;
    if (pRequest != NULL && pRequest->msgBuf != NULL && pRequest->msgBuf[0] != '\0') {
      return pRequest->msgBuf;
    }
    return (const char*)tstrerror(pStmt->errCode);
  }

  if (pStmt->lastExec.valid) {
    if (pStmt->lastExec.code != TSDB_CODE_SUCCESS) {
      if (pStmt->lastExec.msg[0] != '\0') {
        return pStmt->lastExec.msg;
      }
      return (const char*)tstrerror(pStmt->lastExec.code);
    }
    return (const char*)tstrerror(TSDB_CODE_SUCCESS);
  }

  SRequestObj* pRequest = pStmt->exec.pRequest;
  if (pRequest == NULL) {
    return (const char*)tstrerror(terrno);
  }
  if (pRequest->msgBuf != NULL && (pRequest->msgBuf[0] != '\0' || pRequest->code == TSDB_CODE_RPC_FQDN_ERROR)) {
    return pRequest->msgBuf;
  }
  return (const char*)tstrerror(pRequest->code == TSDB_CODE_SUCCESS ? terrno : pRequest->code);
}

// Alias kept for compatibility with object files compiled against older headers.
const char* stmtErrstr2(TAOS_STMT2* stmt) { return stmt2Errstr(stmt); }
/*
int stmtAffectedRows(TAOS_STMT* stmt) { return ((STscStmt2*)stmt)->affectedRows; }

int stmtAffectedRowsOnce(TAOS_STMT* stmt) { return ((STscStmt2*)stmt)->exec.affectedRows; }
*/

int stmtParseColFields2(TAOS_STMT2* stmt) {
  int32_t    code = 0;
  STscStmt2* pStmt = (STscStmt2*)stmt;
  int32_t    preCode = pStmt->errCode;

  if (pStmt->errCode != TSDB_CODE_SUCCESS) {
    return pStmt->errCode;
  }

  if (STMT_TYPE_QUERY == pStmt->sql.type) {
    STMT2_ELOG_E("stmtParseColFields2 only for insert");
    STMT_ERRI_JRET(TSDB_CODE_TSC_STMT_API_ERROR);
  }

  STMT_ERRI_JRET(stmtSwitchStatus(pStmt, STMT_FETCH_FIELDS));

  if (pStmt->bInfo.needParse && pStmt->sql.runTimes && !stmtHasFailedExecResult(pStmt) && pStmt->sql.type > 0 &&
      STMT_TYPE_MULTI_INSERT != pStmt->sql.type) {
    pStmt->bInfo.needParse = false;
  }
  if (pStmt->sql.stbInterlaceMode && pStmt->sql.siInfo.pDataCtx != NULL) {
    pStmt->bInfo.needParse = false;
  }

  STMT_ERRI_JRET(stmtCreateRequest(pStmt));

  if (pStmt->bInfo.needParse) {
    STMT_ERRI_JRET(stmtParseSql(pStmt));
  }

_return:
  // compatible with previous versions: "table name not set" stays the result for
  // the tbname-placeholder forms ("insert into ? ...", with or without USING),
  // where the table name simply has not been bound yet. Only a statement that
  // names a concrete table (and has no USING clause) can be reporting a real
  // missing table, so let TSDB_CODE_PAR_TABLE_NOT_EXIST through for it instead of
  // masking it as a binding error.
  if (code == TSDB_CODE_PAR_TABLE_NOT_EXIST && (pStmt->bInfo.tbNameFlag & NO_DATA_USING_CLAUSE) == 0x0 &&
      !(pStmt->exec.pRequest != NULL && (pStmt->exec.pRequest->stmtTbNameFlag & IS_FIXED_VALUE) != 0 &&
        (pStmt->exec.pRequest->stmtTbNameFlag & USING_CLAUSE) == 0)) {
    code = TSDB_CODE_TSC_STMT_TBNAME_ERROR;
  }

  pStmt->errCode = preCode;

  return code;
}

int stmtGetStbColFields2(TAOS_STMT2* stmt, int* nums, TAOS_FIELD_ALL** fields) {
  STscStmt2* pStmt = (STscStmt2*)stmt;
  int32_t code = stmtParseColFields2(stmt);
  if (code != TSDB_CODE_SUCCESS) {
    if (code == TSDB_CODE_TSC_STMT_TBNAME_ERROR) {
      SPureInsertParserCtx ctx = {0};
      const char *pStr   = pStmt->sql.sqlStr;
      code = qPureParseInsert(&ctx, pStr);
      if (code) {
        SET_ERR("%s", ctx.buf);
        return code;
      }
      if (nums) *nums = ctx.nr_params;
      return TSDB_CODE_SUCCESS;
    }
    return code;
  }

  return stmtFetchStbColFields2(stmt, nums, fields);
}

static void stmtClearColumnFieldCache2(STscStmt2* pStmt) {
  pStmt->sql.cachedFieldNum = 0;
  pStmt->sql.cachedIsInsert = false;
  pStmt->sql.cachedHasTbnameColumn = false;
  pStmt->sql.cachedTbnameColIdx = -1;
  if (pStmt->sql.cachedFields != NULL) {
    taos_stmt2_free_fields((TAOS_STMT2*)pStmt, pStmt->sql.cachedFields);
    pStmt->sql.cachedFields = NULL;
  }
}

int stmtEnsureColumnFieldCache2(TAOS_STMT2* stmt) {
  STscStmt2* pStmt = (STscStmt2*)stmt;
  int32_t    code = TSDB_CODE_SUCCESS;

  if (pStmt->sql.cachedFieldNum > 0 && pStmt->sql.cachedFields != NULL) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t savedStatus = pStmt->sql.status;
  int32_t savedErrCode = pStmt->errCode;
  STMT_TYPE savedType = pStmt->sql.type;
  bool savedStbInterlaceMode = pStmt->sql.stbInterlaceMode;
  bool savedAutoCreateTbl = pStmt->sql.autoCreateTbl;
  int32_t savedPlaceholderOfTags = pStmt->sql.placeholderOfTags;
  int32_t savedPlaceholderOfCols = pStmt->sql.placeholderOfCols;

  stmtClearColumnFieldCache2(pStmt);
  pStmt->sql.cachedIsInsert = stmt2IsInsert(stmt);

  if (pStmt->sql.cachedIsInsert) {
    code = stmtGetStbColFields2(stmt, &pStmt->sql.cachedFieldNum, &pStmt->sql.cachedFields);
    if (code == TSDB_CODE_SUCCESS) {
      for (int32_t i = 0; i < pStmt->sql.cachedFieldNum; ++i) {
        if (pStmt->sql.cachedFields[i].field_type == TAOS_FIELD_TBNAME) {
          pStmt->sql.cachedHasTbnameColumn = true;
          pStmt->sql.cachedTbnameColIdx = i;
          break;
        }
      }
    }

    if (pStmt->sql.siInfo.pDataCtx != NULL) {
      qDestroyStmtDataBlock(pStmt->sql.siInfo.pDataCtx);
      pStmt->sql.siInfo.pDataCtx = NULL;
    }
    pStmt->bInfo.tagsCached = false;
    pStmt->bInfo.boundColsCached = false;
    int32_t cleanCode = stmtCleanExecInfo(pStmt, false, true);
    if (code == TSDB_CODE_SUCCESS && cleanCode != TSDB_CODE_SUCCESS) {
      code = cleanCode;
    }
    qDestroyQuery(pStmt->sql.pQuery);
    pStmt->sql.pQuery = NULL;
    pStmt->sql.siInfo.pQuery = NULL;
    taosHashCleanup(pStmt->sql.pVgHash);
    pStmt->sql.pVgHash = NULL;
    taosMemoryFreeClear(pStmt->sql.pBindInfo);
  } else if (stmt2IsSelect(stmt)) {
    int32_t paramNum = 0;
    if (pStmt->sql.pQuery != NULL && pStmt->sql.pQuery->pPlaceholderValues != NULL) {
      paramNum = taosArrayGetSize(pStmt->sql.pQuery->pPlaceholderValues);
    }

    pStmt->sql.cachedFieldNum = paramNum;
    pStmt->sql.placeholderOfTags = 0;
    pStmt->sql.placeholderOfCols = paramNum;

    if (paramNum > 0) {
      pStmt->sql.cachedFields = (TAOS_FIELD_ALL*)taosMemoryCalloc(paramNum, sizeof(TAOS_FIELD_ALL));
      if (pStmt->sql.cachedFields == NULL) {
        code = terrno;
      } else {
        for (int32_t i = 0; i < paramNum; ++i) {
          SValueNode* pVal = (SValueNode*)taosArrayGetP(pStmt->sql.pQuery->pPlaceholderValues, i);
          TAOS_FIELD_ALL* pField = &pStmt->sql.cachedFields[i];
          snprintf(pField->name, sizeof(pField->name), "$%d", i + 1);
          pField->field_type = TAOS_FIELD_QUERY;
          if (pVal != NULL) {
            pField->type = pVal->node.resType.type;
            pField->precision = pVal->node.resType.precision;
            pField->scale = pVal->node.resType.scale;
            pField->bytes = pVal->node.resType.bytes;
          }
        }
      }
    }
  } else {
    code = TSDB_CODE_TSC_STMT_API_ERROR;
  }

  pStmt->sql.type = savedType;
  pStmt->sql.stbInterlaceMode = savedStbInterlaceMode;
  pStmt->sql.autoCreateTbl = savedAutoCreateTbl;
  pStmt->sql.placeholderOfTags = savedPlaceholderOfTags;
  pStmt->sql.placeholderOfCols = savedPlaceholderOfCols;
  pStmt->sql.status = savedStatus;
  pStmt->errCode = savedErrCode;

  if (code != TSDB_CODE_SUCCESS || pStmt->sql.cachedFieldNum <= 0 || pStmt->sql.cachedFields == NULL) {
    stmtClearColumnFieldCache2(pStmt);
    return code == TSDB_CODE_SUCCESS ? TSDB_CODE_INVALID_PARA : code;
  }

  STMT2_DLOG("cached column field info, fieldNum:%d, isInsert:%d, hasTbname:%d, tbnameColIdx:%d",
             pStmt->sql.cachedFieldNum, pStmt->sql.cachedIsInsert, pStmt->sql.cachedHasTbnameColumn,
             pStmt->sql.cachedTbnameColIdx);

  return TSDB_CODE_SUCCESS;
}

int stmtGetParamNum2(TAOS_STMT2* stmt, int* nums) {
  int32_t    code = 0;
  STscStmt2* pStmt = (STscStmt2*)stmt;
  int32_t    preCode = pStmt->errCode;

  if (pStmt->errCode != TSDB_CODE_SUCCESS) {
    return pStmt->errCode;
  }

  STMT_ERRI_JRET(stmtSwitchStatus(pStmt, STMT_FETCH_FIELDS));

  if (pStmt->bInfo.needParse && pStmt->sql.runTimes && !stmtHasFailedExecResult(pStmt) && pStmt->sql.type > 0 &&
      STMT_TYPE_MULTI_INSERT != pStmt->sql.type) {
    pStmt->bInfo.needParse = false;
  }

  if (pStmt->exec.pRequest && STMT_TYPE_QUERY == pStmt->sql.type && pStmt->sql.runTimes &&
      !pStmt->queryBound && pStmt->sql.queryBoundColCount == 0) {
    resetRequest(pStmt);
  }

  STMT_ERRI_JRET(stmtCreateRequest(pStmt));

  if (pStmt->bInfo.needParse) {
    STMT_ERRI_JRET(stmtParseSql(pStmt));
  }

  if (STMT_TYPE_QUERY == pStmt->sql.type) {
    *nums = taosArrayGetSize(pStmt->sql.pQuery->pPlaceholderValues);
  } else {
    STMT_ERRI_JRET(stmtFetchColFields2(stmt, nums, NULL));
  }

  STMT2_DLOG("get param num success, nums:%d", *nums);

_return:

  pStmt->errCode = preCode;

  return code;
}

TAOS_RES* stmtUseResult2(TAOS_STMT2* stmt) {
  STscStmt2* pStmt = (STscStmt2*)stmt;

  STMT2_TLOG_E("start to use result");

  if (stmtIsLiteral(pStmt)) {
    if (pStmt->ctx.executing) {
      SET_ERR("literal sql statement still in progress");
      pStmt->errCode = TSDB_CODE_TSC_STMT_API_ERROR;
      return NULL;
    }
    if (pStmt->ctx.executed == 0) {
      SET_ERR("literal sql statement not executed yet");
      pStmt->errCode = TSDB_CODE_TSC_STMT_API_ERROR;
      return NULL;
    }
    if (!pStmt->ctx.has_result_set) {
      STMT2_ELOG_E("useResult only for query statement");
      return NULL;
    }
    return pStmt->exec.pRequest;
  }

  if (STMT_TYPE_QUERY != pStmt->sql.type) {
    STMT2_ELOG_E("useResult only for query statement");
    return NULL;
  }

  if (pStmt->options.asyncExecFn != NULL && !pStmt->asyncResultAvailable) {
    STMT2_ELOG_E("use result after callBackFn return");
    return NULL;
  }

  if (tsUseAdapter) {
    TAOS_RES* res = (TAOS_RES*)pStmt->exec.pRequest;
    pStmt->exec.pRequest = NULL;
    pStmt->queryBound = false;
    return res;
  }

  return pStmt->exec.pRequest;
}

int32_t stmtAsyncBindThreadFunc(void* args) {
  qDebug("async stmt bind thread started");

  ThreadArgs* targs = (ThreadArgs*)args;
  STscStmt2*  pStmt = (STscStmt2*)targs->stmt;

  int code = stmt2WaitForExecCompletion(targs->stmt);
  int32_t wlrDepth = wlrInternalBegin();
  if (code == TSDB_CODE_SUCCESS) {
    if (targs->is_columnar) {
      code = stmt2BindParamColumnImpl(targs->stmt, targs->column_bindv);
    } else {
      code = stmt2BindParamImpl(targs->stmt, targs->bindv, targs->col_idx);
    }
  }
  wlrInternalEnd(wlrDepth);
  // Execution may start from the bind callback. Close still waits for its return.
  (void)taosThreadMutexLock(&pStmt->asyncBindParam.mutex);
  pStmt->asyncBindParam.bindInProgress = false;
  (void)taosThreadCondBroadcast(&pStmt->asyncBindParam.waitCond);
  (void)taosThreadMutexUnlock(&pStmt->asyncBindParam.mutex);
  if (targs->wlrCallId != 0) {
    (void)taosThreadMutexLock(&pStmt->asyncBindParam.mutex);
    while (!targs->wlrReturnReady) {
      (void)taosThreadCondWait(&pStmt->asyncBindParam.waitCond,
                               &pStmt->asyncBindParam.mutex);
    }
    (void)taosThreadMutexUnlock(&pStmt->asyncBindParam.mutex);
    SWorkloadCallToken token = {0};
    token.callId = targs->wlrCallId;
    token.beginMonoNs = targs->wlrBeginMonoNs;
    token.apiType = targs->wlrApiType;
    token.recorded = true;
    SWorkloadDoneArgs done = {.code = code, .logicalStmtId = targs->wlrStmtId};
    wlrAsyncDone(&token, &done);
  }
  if (targs->wlrCallId != 0) {
    SWlrCallbackScope scope;
    wlrCallbackScopeBegin(targs->wlrCallId, &scope);
    targs->fp(targs->param, NULL, code);
    wlrCallbackScopeEnd(&scope);
  } else {
    targs->fp(targs->param, NULL, code);
  }
  (void)taosThreadMutexLock(&(pStmt->asyncBindParam.mutex));
  (void)atomic_sub_fetch_32(&pStmt->asyncBindParam.asyncBindNum, 1);
  (void)taosThreadCondSignal(&(pStmt->asyncBindParam.waitCond));
  (void)taosThreadMutexUnlock(&(pStmt->asyncBindParam.mutex));
  taosMemoryFree(args);

  qDebug("async stmt bind thread stopped");

  return code;
}

void stmtBuildErrorMsg(STscStmt2* pStmt, const char* msg) {
  if (pStmt == NULL || msg == NULL) {
    return;
  }

  if (pStmt->exec.pRequest == NULL) {
    return;
  }

  if (pStmt->exec.pRequest->msgBuf == NULL) {
    return;
  }

  size_t msgLen = strlen(msg);
  size_t bufLen = pStmt->exec.pRequest->msgBufLen;

  if (msgLen >= bufLen) {
    tstrncpy(pStmt->exec.pRequest->msgBuf, msg, bufLen - 1);
    pStmt->exec.pRequest->msgBuf[bufLen - 1] = '\0';
    pStmt->exec.pRequest->msgBufLen = bufLen - 1;
  } else {
    tstrncpy(pStmt->exec.pRequest->msgBuf, msg, bufLen);
    pStmt->exec.pRequest->msgBufLen = msgLen;
  }

  return;
}

int32_t stmtBuildErrorMsgWithCode(STscStmt2* pStmt, const char* msg, int32_t errorCode) {
  stmtBuildErrorMsg(pStmt, msg);
  pStmt->errCode = errorCode;

  return errorCode;
}
