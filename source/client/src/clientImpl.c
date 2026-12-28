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
#include "clientInt.h"
#include "clientWlr.h"
#include "clientLog.h"
#include "clientMonitor.h"
#include "clientSession.h"
#include "cmdnodes.h"
#include "command.h"
#include "extConnector.h"
#include "extError.h"
#include "decimal.h"
#include "scheduler.h"
#include "tdatablock.h"
#include "tdataformat.h"
#include "tcq.h"

/* The depth of fetches the client keeps in flight; declared to the server when the job starts so
 * the result pipeline can be sized to it. */
static int32_t tscPrefetchWindowSize(void);
#include "tdef.h"
#include "tglobal.h"
#include "tmisce.h"
#include "tmsg.h"
#include "tmsgtype.h"
#include "ttimer.h"
#include "tuuid.h"
#include "tpagedbuf.h"
#include "tref.h"
#include "tsched.h"
#include "tversion.h"
#ifdef USE_LIBGSASL
#include <gsasl.h>
#endif

#include <ctype.h>
#include <stdlib.h>

static int32_t initEpSetFromCfg(const char* firstEp, const char* secondEp, SCorEpSet* pEpSet);
static int32_t buildConnectMsg(SRequestObj* pRequest, SMsgSendInfo** pMsgSendInfo, int32_t totpCode,
                               const char* saslToken);
static int32_t removeQueryDbMeta(STscObj* pTscObj, SArray* dbList);
static void    tscChargeTouchedObjects(SRequestObj* pRequest, const SExecResult* pRes);

void setQueryRequest(int64_t rId) {
  SRequestObj* pReq = acquireRequest(rId);
  if (pReq != NULL) {
    pReq->isQuery = true;
    (void)releaseRequest(rId);
  }
}

static bool stringLengthCheck(const char* str, size_t maxsize) {
  if (str == NULL) {
    return false;
  }

  size_t len = strlen(str);
  if (len <= 0 || len > maxsize) {
    return false;
  }

  return true;
}

static bool validateUserName(const char* user) { return stringLengthCheck(user, TSDB_USER_LEN - 1); }

static bool validatePassword(const char* passwd) { return stringLengthCheck(passwd, TSDB_PASSWORD_MAX_LEN); }

static bool validateDbName(const char* db) { return stringLengthCheck(db, TSDB_DB_NAME_LEN - 1); }

static char* getClusterKey(const char* user, const char* auth, const char* ip, int32_t port) {
  char key[512] = {0};
  if (user == NULL) {
    (void)snprintf(key, sizeof(key), "%s:%s:%d", auth, ip, port);
  } else {
    (void)snprintf(key, sizeof(key), "%s:%s:%s:%d", user, auth, ip, port);
  }
  return taosStrdup(key);
}

static int32_t escapeToPrinted(char* dst, size_t maxDstLength, const char* src, size_t srcLength) {
  if (dst == NULL || src == NULL || srcLength == 0) {
    return 0;
  }

  size_t escapeLength = 0;
  for (size_t i = 0; i < srcLength; ++i) {
    if (src[i] == '\"' || src[i] == '\\' || src[i] == '\b' || src[i] == '\f' || src[i] == '\n' || src[i] == '\r' ||
        src[i] == '\t') {
      escapeLength += 1;
    }
  }

  size_t dstLength = srcLength;
  if (escapeLength == 0) {
    if (srcLength > maxDstLength) {
      return -1;
    }
    (void)memcpy(dst, src, srcLength);
  } else {
    dstLength = 0;
    for (size_t i = 0; i < srcLength; i++) {
      bool escaped = (src[i] == '\"' || src[i] == '\\' || src[i] == '\b' || src[i] == '\f' || src[i] == '\n' ||
                      src[i] == '\r' || src[i] == '\t');
      size_t step = escaped ? 2 : 1;
      if (dstLength + step > maxDstLength) {
        return -1;
      }
      switch (src[i]) {
        case '\"':
          dst[dstLength++] = '\\';
          dst[dstLength++] = '\"';
          break;
        case '\\':
          dst[dstLength++] = '\\';
          dst[dstLength++] = '\\';
          break;
        case '\b':
          dst[dstLength++] = '\\';
          dst[dstLength++] = 'b';
          break;
        case '\f':
          dst[dstLength++] = '\\';
          dst[dstLength++] = 'f';
          break;
        case '\n':
          dst[dstLength++] = '\\';
          dst[dstLength++] = 'n';
          break;
        case '\r':
          dst[dstLength++] = '\\';
          dst[dstLength++] = 'r';
          break;
        case '\t':
          dst[dstLength++] = '\\';
          dst[dstLength++] = 't';
          break;
        default:
          dst[dstLength++] = src[i];
      }
    }
  }

  return dstLength;
}

bool chkRequestKilled(void* param) {
  int64_t      rid = (intptr_t)param;
  SRequestObj* pRequest = acquireRequest(rid);
  if (NULL == pRequest) {
    // A removed request may still be held by the heartbeat thread.
    return true;
  }

  bool killed = pRequest->killed;
  (void)releaseRequest(rid);
  return killed;
}

void cleanupAppInfo() {
  taosHashCleanup(appInfo.pInstMap);
  taosHashCleanup(appInfo.pInstMapByClusterId);
  tscInfo("cluster instance map cleaned");
}

static int32_t taosConnectImpl(const char* user, const char* auth, int32_t totpCode, const char* db,
                               __taos_async_fn_t fp, void* param, SAppInstInfo* pAppInfo, int connType,
                               STscObj** pTscObj);

int32_t taos_connect_by_auth(const char* ip, const char* user, const char* auth, const char* totp, const char* db,
                             uint16_t port, int connType, STscObj** pObj) {
  TSC_ERR_RET(taos_init());

  if (user == NULL) {
    if (auth == NULL || strlen(auth) != (TSDB_TOKEN_LEN - 1)) {
      TSC_ERR_RET(TSDB_CODE_TSC_INVALID_TOKEN);
    }
  } else if (!validateUserName(user)) {
    TSC_ERR_RET(TSDB_CODE_TSC_INVALID_USER_LENGTH);
  }
  int32_t code = 0;

  char localDb[TSDB_DB_NAME_LEN] = {0};
  if (db != NULL && strlen(db) > 0) {
    if (!validateDbName(db)) {
      TSC_ERR_RET(TSDB_CODE_TSC_INVALID_DB_LENGTH);
    }

    tstrncpy(localDb, db, sizeof(localDb));
    (void)strdequote(localDb);
  }

  int32_t totpCode = -1;
  if (totp != NULL) {
    char* endptr = NULL;
    totpCode = taosStr2Int32(totp, &endptr, 10);
    if (endptr == totp || *endptr != '\0' || totpCode < 0 || totpCode > 999999) {
      TSC_ERR_RET(TSDB_CODE_TSC_INVALID_TOTP_CODE);
    }
  }

  SCorEpSet epSet = {0};
  if (ip) {
    TSC_ERR_RET(initEpSetFromCfg(ip, NULL, &epSet));
  } else {
    TSC_ERR_RET(initEpSetFromCfg(tsFirst, tsSecond, &epSet));
  }

  if (port) {
    epSet.epSet.eps[0].port = port;
    epSet.epSet.eps[1].port = port;
  }

  char* key = getClusterKey(user, auth, ip, port);
  if (NULL == key) {
    TSC_ERR_RET(terrno);
  }
  tscInfo("connecting to server, numOfEps:%d inUse:%d user:%s db:%s key:%s", epSet.epSet.numOfEps, epSet.epSet.inUse,
          user ? user : "", db, key);
  for (int32_t i = 0; i < epSet.epSet.numOfEps; ++i) {
    tscInfo("ep:%d, %s:%u", i, epSet.epSet.eps[i].fqdn, epSet.epSet.eps[i].port);
  }

  SAppInstInfo** pInst = NULL;
  code = taosThreadMutexLock(&appInfo.mutex);
  if (TSDB_CODE_SUCCESS != code) {
    tscError("failed to lock app info, code:%s", tstrerror(TAOS_SYSTEM_ERROR(code)));
    TSC_ERR_RET(code);
  }

  pInst = taosHashGet(appInfo.pInstMap, key, strlen(key));
  SAppInstInfo* p = NULL;
  if (pInst == NULL) {
    p = taosMemoryCalloc(1, sizeof(struct SAppInstInfo));
    if (NULL == p) {
      TSC_ERR_JRET(terrno);
    }
    p->mgmtEp = epSet;
    code = taosThreadMutexInit(&p->qnodeMutex, NULL);
    if (TSDB_CODE_SUCCESS != code) {
      taosMemoryFree(p);
      TSC_ERR_JRET(code);
    }
    code = openTransporter(user, auth, tsNumOfCores / 2, &p->pTransporter);
    if (TSDB_CODE_SUCCESS != code) {
      taosMemoryFree(p);
      TSC_ERR_JRET(code);
    }
    code = appHbMgrInit(p, key, &p->pAppHbMgr);
    if (TSDB_CODE_SUCCESS != code) {
      destroyAppInst(&p);
      TSC_ERR_JRET(code);
    }
    code = taosHashPut(appInfo.pInstMap, key, strlen(key), &p, POINTER_BYTES);
    if (TSDB_CODE_SUCCESS != code) {
      destroyAppInst(&p);
      TSC_ERR_JRET(code);
    }
    p->instKey = key;
    key = NULL;
    tscInfo("new app inst mgr:%p, user:%s, ip:%s, port:%d", p, user ? user : "", epSet.epSet.eps[0].fqdn,
            epSet.epSet.eps[0].port);

    pInst = &p;
  } else {
    if (NULL == *pInst || NULL == (*pInst)->pAppHbMgr) {
      tscError("*pInst:%p, pAppHgMgr:%p", *pInst, (*pInst) ? (*pInst)->pAppHbMgr : NULL);
      TSC_ERR_JRET(TSDB_CODE_TSC_INTERNAL_ERROR);
    }
    // reset to 0 in case of conn with duplicated user key but its user has ever been dropped.
    atomic_store_8(&(*pInst)->pAppHbMgr->connHbFlag, 0);
  }

_return:

  if (TSDB_CODE_SUCCESS != code) {
    (void)taosThreadMutexUnlock(&appInfo.mutex);
    taosMemoryFreeClear(key);
    return code;
  } else {
    code = taosThreadMutexUnlock(&appInfo.mutex);
    taosMemoryFreeClear(key);
    if (TSDB_CODE_SUCCESS != code) {
      tscError("failed to unlock app info, code:%s", tstrerror(TAOS_SYSTEM_ERROR(code)));
      return code;
    }
    return taosConnectImpl(user, auth, totpCode, localDb, NULL, NULL, *pInst, connType, pObj);
  }
}

int32_t taos_connect_internal(const char* ip, const char* user, const char* pass, const char* totp, const char* db,
                              uint16_t port, int connType, STscObj** pObj) {
  char auth[TSDB_PASSWORD_LEN + 1] = {0};
  if (!validatePassword(pass)) {
    TSC_ERR_RET(TSDB_CODE_TSC_INVALID_PASS_LENGTH);
  }

  taosEncryptPass_c((uint8_t*)pass, strlen(pass), auth);
  return taos_connect_by_auth(ip, user, auth, totp, db, port, connType, pObj);
}

// SAppInstInfo* getAppInstInfo(const char* clusterKey) {
//   SAppInstInfo** ppAppInstInfo = taosHashGet(appInfo.pInstMap, clusterKey, strlen(clusterKey));
//   if (ppAppInstInfo != NULL && *ppAppInstInfo != NULL) {
//     return *ppAppInstInfo;
//   } else {
//     return NULL;
//   }
// }

void freeQueryParam(SSyncQueryParam* param) {
  if (param == NULL) return;
  if (TSDB_CODE_SUCCESS != tsem_destroy(&param->sem)) {
    tscError("failed to destroy semaphore in freeQueryParam");
  }
  taosMemoryFree(param);
}

static int32_t parseSeekIntegerLiteral(const char* literal, int64_t* value) {
  if (literal == NULL || value == NULL || !isdigit((unsigned char)literal[0])) {
    return TSDB_CODE_TMQ_CQ_INVALID_TIME;
  }
  int64_t result = 0;
  for (const char* cursor = literal; *cursor != '\0'; ++cursor) {
    if (!isdigit((unsigned char)*cursor)) return TSDB_CODE_TMQ_CQ_INVALID_TIME;
    int32_t digit = *cursor - '0';
    if (result > (INT64_MAX - digit) / 10) return TSDB_CODE_TMQ_CQ_TIME_OVERFLOW;
    result = result * 10 + digit;
  }
  *value = result;
  return TSDB_CODE_SUCCESS;
}

static int32_t parseCqSeekTime(const SSeekTopicStmt* stmt, const SParseContext* parseContext,
                               int32_t precision, int64_t* offset) {
  if (stmt == NULL || parseContext == NULL || offset == NULL || stmt->pTime == NULL ||
      nodeType(stmt->pTime) != QUERY_NODE_VALUE) {
    return TSDB_CODE_TMQ_CQ_INVALID_TIME;
  }
  const SValueNode* value = (const SValueNode*)stmt->pTime;
  SCqTimeInput input = {0};
  int32_t code = TSDB_CODE_SUCCESS;
  if (IS_VAR_DATA_TYPE(value->node.resType.type)) {
    input.type = CQ_TIME_INPUT_STRING;
    input.string = value->literal;
  } else {
    input.type = CQ_TIME_INPUT_MILLISECONDS;
    code = parseSeekIntegerLiteral(value->literal, &input.milliseconds);
    if (code != TSDB_CODE_SUCCESS) return code;
  }
  return cqParseTimeInput(&input, precision, parseContext->timezone, offset);
}

static int32_t fetchCqDefinitionForSeek(SParseContext* parseContext, const char* topic,
                                        SCqGetDefinitionRsp* response) {
  SCqGetDefinitionReq request = {
      .protocolVersion = CQ_PROTOCOL_VERSION,
      .purpose = CQ_DEFINITION_FOR_MANAGEMENT,
      .requiredCapabilities = CQ_CAPABILITY_DEFINITION | CQ_CAPABILITY_SEEK,
  };
  tstrncpy(request.topic, topic, sizeof(request.topic));
  int32_t length = tSerializeSCqGetDefinitionReq(NULL, 0, &request);
  if (length <= 0) return length < 0 ? length : TSDB_CODE_INVALID_MSG;
  void* payload = rpcMallocCont(length);
  if (payload == NULL) return TSDB_CODE_OUT_OF_MEMORY;
  if (tSerializeSCqGetDefinitionReq(payload, length, &request) != length) {
    rpcFreeCont(payload);
    return TSDB_CODE_INVALID_MSG;
  }

  SEpSet epSet = parseContext->mgmtEpSet;
  SRpcMsg rpc = {
      .msgType = TDMT_MND_CQ_GET_DEFINITION,
      .pCont = payload,
      .contLen = length,
  };
  SRpcMsg rsp = {0};
  int32_t code = rpcSendRecvWithTimeout(parseContext->pTransporter, &epSet, &rpc, &rsp, NULL, 10000);
  if (code == 0) code = rsp.code;
  if (code == 0) {
    code = tDeserializeSCqGetDefinitionRsp(rsp.pCont, rsp.contLen, response);
  }
  rpcFreeCont(rsp.pCont);
  return code;
}

int32_t buildCqSeekTopicCmd(SQuery* query, SParseContext* parseContext) {
  SSeekTopicStmt* stmt = (SSeekTopicStmt*)query->pRoot;
  char fullTopic[TSDB_TOPIC_FNAME_LEN] = {0};
  (void)snprintf(fullTopic, sizeof(fullTopic), "%d.%s", parseContext->acctId, stmt->topicName);

  SCqGetDefinitionRsp definition = {0};
  int32_t code = fetchCqDefinitionForSeek(parseContext, fullTopic, &definition);
  if (code != TSDB_CODE_SUCCESS) return code;
  if (definition.topicType != TOPIC_SUB_TYPE__CQ) {
    tFreeSCqGetDefinitionRsp(&definition);
    return TSDB_CODE_TMQ_CQ_NOT_SUPPORTED;
  }

  SCqSeekReq request = {
      .protocolVersion = CQ_PROTOCOL_VERSION,
      .instanceId = definition.instanceId,
      .precision = definition.definition.precision,
  };
  tstrncpy(request.topic, fullTopic, sizeof(request.topic));
  code = parseCqSeekTime(stmt, parseContext, request.precision, &request.offset);
  tFreeSCqGetDefinitionRsp(&definition);
  if (code != TSDB_CODE_SUCCESS) return code;

  SCmdMsgInfo* cmd = taosMemoryCalloc(1, sizeof(*cmd));
  if (cmd == NULL) return terrno;
  cmd->epSet = parseContext->mgmtEpSet;
  cmd->msgType = TDMT_MND_CQ_SEEK_TOPIC;
  int32_t messageLen = tSerializeSCqSeekReq(NULL, 0, &request);
  if (messageLen <= 0) {
    taosMemoryFree(cmd);
    return messageLen < 0 ? messageLen : TSDB_CODE_INVALID_MSG;
  }
  cmd->msgLen = messageLen;
  cmd->pMsg = taosMemoryMalloc(cmd->msgLen);
  if (cmd->pMsg == NULL) {
    taosMemoryFree(cmd);
    return terrno;
  }
  if (tSerializeSCqSeekReq(cmd->pMsg, cmd->msgLen, &request) != cmd->msgLen) {
    taosMemoryFree(cmd->pMsg);
    taosMemoryFree(cmd);
    return TSDB_CODE_INVALID_MSG;
  }
  query->pCmdMsg = cmd;
  query->execMode = QUERY_EXEC_MODE_RPC;
  query->haveResultSet = false;
  return TSDB_CODE_SUCCESS;
}

static int32_t buildRequestImpl(uint64_t connId, const char* sql, int sqlLen, void* param, bool validateSql,
                                SRequestObj** pRequest, int64_t reqid, int8_t stmtBindVersion,
                                const char* originalSql) {
  int32_t code = createRequest(connId, TSDB_SQL_SELECT, reqid, pRequest);
  if (TSDB_CODE_SUCCESS != code) {
    tscError("failed to malloc sqlObj, %s", sql);
    return code;
  }

  (*pRequest)->sqlstr = taosMemoryMalloc(sqlLen + 1);
  if ((*pRequest)->sqlstr == NULL) {
    tscError("req:0x%" PRIx64 ", failed to prepare sql string buffer, %s", (*pRequest)->self, sql);
    destroyRequest(*pRequest);
    *pRequest = NULL;
    return terrno;
  }

  (void)strntolower((*pRequest)->sqlstr, sql, (int32_t)sqlLen);
  (*pRequest)->sqlstr[sqlLen] = 0;
  if (qIsCreateTopicSql((*pRequest)->sqlstr)) {
    (*pRequest)->pOriginalSql = taosStrndup(sql, sqlLen);
    if (NULL == (*pRequest)->pOriginalSql) {
      code = terrno;
      tscError("req:0x%" PRIx64 ", failed to preserve original topic SQL, code:%s", (*pRequest)->self, tstrerror(code));
      destroyRequest(*pRequest);
      *pRequest = NULL;
      return code;
    }
    tscDebug("req:0x%" PRIx64 ", preserved original topic SQL, len:%d", (*pRequest)->self, sqlLen);
  }
  (*pRequest)->sqlLen = sqlLen;
  (*pRequest)->sqlCharsetCxt = (*pRequest)->body.resInfo.charsetCxt;
  (*pRequest)->validateOnly = validateSql;
  (*pRequest)->stmtBindVersion = stmtBindVersion;

  // Keep the original bytes for logging: byte-wise case folding can alter
  // multibyte encodings such as GBK, even inside a SQL comment.
  if (!validateSql && stmtBindVersion == 0) {
    size_t originalLen = originalSql != NULL ? strnlen(originalSql, TSDB_SLOW_LOG_MAX_LEN)
                                             : TMIN(sqlLen, TSDB_SLOW_LOG_MAX_LEN);
    (*pRequest)->sqlOriginal = taosMemoryMalloc(originalLen + 1);
    if ((*pRequest)->sqlOriginal == NULL) {
      code = terrno;
      destroyRequest(*pRequest);
      *pRequest = NULL;
      return code;
    }

    (void)memcpy((*pRequest)->sqlOriginal, originalSql != NULL ? originalSql : sql, originalLen);
    (*pRequest)->sqlOriginal[originalLen] = '\0';
  }

  code = sqlSecurityCheckStringLevel(*pRequest, (*pRequest)->sqlstr, (*pRequest)->sqlLen);
  if (code != TSDB_CODE_SUCCESS) {
    tscWarn("req:0x%" PRIx64 ", sql security string check failed, QID:0x%" PRIx64 ", code:%s", (*pRequest)->self,
            (*pRequest)->requestId, tstrerror(code));
    destroyRequest(*pRequest);
    *pRequest = NULL;
    return code;
  }

  ((SSyncQueryParam*)(*pRequest)->body.interParam)->userParam = param;

  STscObj* pTscObj = (*pRequest)->pTscObj;
  int32_t  err = taosHashPut(pTscObj->pRequests, &(*pRequest)->self, sizeof((*pRequest)->self), &(*pRequest)->self,
                             sizeof((*pRequest)->self));
  if (err) {
    tscError("req:0x%" PRId64 ", failed to add to request container, QID:0x%" PRIx64 ", conn:%" PRId64 ", %s",
             (*pRequest)->self, (*pRequest)->requestId, pTscObj->id, sql);
    destroyRequest(*pRequest);
    *pRequest = NULL;
    return terrno;
  }

  (*pRequest)->allocatorRefId = -1;
  if (tsQueryUseNodeAllocator && !qIsInsertValuesSql((*pRequest)->sqlstr, (*pRequest)->sqlLen)) {
    if (TSDB_CODE_SUCCESS !=
        nodesCreateAllocator((*pRequest)->requestId, tsQueryNodeChunkSize, &((*pRequest)->allocatorRefId))) {
      tscError("req:0x%" PRId64 ", failed to create node allocator, QID:0x%" PRIx64 ", conn:%" PRId64 ", %s",
               (*pRequest)->self, (*pRequest)->requestId, pTscObj->id, sql);
      destroyRequest(*pRequest);
      *pRequest = NULL;
      return terrno;
    }
  }

  tscDebug("req:0x%" PRIx64 ", build request, QID:0x%" PRIx64, (*pRequest)->self, (*pRequest)->requestId);
  return TSDB_CODE_SUCCESS;
}

int32_t buildRequest(uint64_t connId, const char* sql, int sqlLen, void* param, bool validateSql,
                     SRequestObj** pRequest, int64_t reqid) {
  return buildRequestImpl(connId, sql, sqlLen, param, validateSql, pRequest, reqid, 0, NULL);
}

int32_t buildStmtRequest(uint64_t connId, const char* sql, int sqlLen, const char* originalSql,
                         SRequestObj** pRequest, int64_t reqid) {
  return buildRequestImpl(connId, sql, sqlLen, NULL, false, pRequest, reqid, 0, originalSql);
}

int32_t buildStmtBindRequest(uint64_t connId, const char* sql, int sqlLen,
                             SRequestObj** pRequest, int64_t reqid, int8_t stmtBindVersion) {
  return buildRequestImpl(connId, sql, sqlLen, NULL, false, pRequest, reqid, stmtBindVersion, NULL);
}

int32_t buildPreviousRequest(SRequestObj* pRequest, const char* sql, SRequestObj** pNewRequest) {
  int32_t code =
      buildRequest(pRequest->pTscObj->id, sql, strlen(sql), pRequest, pRequest->validateOnly, pNewRequest, 0);
  if (TSDB_CODE_SUCCESS == code) {
    pRequest->relation.prevRefId = (*pNewRequest)->self;
    (*pNewRequest)->relation.nextRefId = pRequest->self;
    (*pNewRequest)->relation.userRefId = pRequest->self;
    (*pNewRequest)->isSubReq = true;
    // a sub-request is part of its user request's statement: same txn identity
    (*pNewRequest)->txnId = pRequest->txnId;
    (*pNewRequest)->txnIdFixed = pRequest->txnIdFixed;
  }
  return code;
}

// Inside a txn, make sure pTxnTableMeta / pTxnSuidMap exist. The parse context and the catalog borrow these
// pointers for the whole request, so a hash first created by a DDL of the very same statement (or by another
// thread) would be invisible to them and txn-touched tables would look untouched. Caller holds pTscObj->mutex.
int32_t tscTxnEnsureLocalMetaHashes(STscObj* pTscObj) {
  if (pTscObj->pTxnTableMeta == NULL) {
    pTscObj->pTxnTableMeta = taosHashInit(16, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_ENTRY_LOCK);
  }
  if (pTscObj->pTxnSuidMap == NULL) {
    pTscObj->pTxnSuidMap = taosHashInit(16, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), true, HASH_ENTRY_LOCK);
  }
  if (pTscObj->pTxnTableMeta == NULL || pTscObj->pTxnSuidMap == NULL) {
    return terrno != 0 ? terrno : TSDB_CODE_OUT_OF_MEMORY;
  }
  return TSDB_CODE_SUCCESS;
}

// The statements of a batch meta txn run one at a time on their connection. They all read and write the same
// txn-local state (pTxnTableMeta / pTxnSuidMap and the DDL budget), which the parser and the catalog borrow for the
// whole statement, and the order of the statements is what the txn means. A statement claims the connection's txn
// slot before it borrows that state and gives it back when its callback is delivered; a second statement arriving
// meanwhile is rejected with TSDB_CODE_TXN_CONCURRENT_STMT. A sub-request runs on behalf of its user request and a
// retry reuses the request object, so both pass with the owner's claim. Outside a txn nothing is claimed.
// txnId: the txn the statement belongs to (pRequest->txnId on the main path). Caller holds pTscObj->mutex.
// *pAcquired: this call took the slot (it was free).
int32_t tscTxnAcquireStmtSlot(SRequestObj* pRequest, txn_id_t txnId, bool* pAcquired) {
  STscObj* pTscObj = pRequest->pTscObj;
  *pAcquired = false;
  if (txnId <= 0) return TSDB_CODE_SUCCESS;
  if (pTscObj->txnId != txnId) {
    // The statement belongs to a txn that is no longer the connection's one. The slot keeps COMMIT / ROLLBACK
    // out while it runs, so this is defensive only: never run it against another txn's state.
    tscWarn("req:0x%" PRIx64 ", belongs to txn:%" PRId64 " but the connection's txn is %" PRId64 ", QID:0x%" PRIx64,
            pRequest->self, txnId, pTscObj->txnId, pRequest->requestId);
    return TSDB_CODE_TXN_NOT_IN_PROGRESS;
  }

  int64_t owner = (pRequest->isSubReq && pRequest->relation.userRefId != 0) ? pRequest->relation.userRefId
                                                                             : pRequest->self;
  if (atomic_load_64(&pTscObj->txnStmtOwner) == 0) {
    atomic_store_64(&pTscObj->txnStmtOwner, owner);
    *pAcquired = true;
    return TSDB_CODE_SUCCESS;
  }
  if (atomic_load_64(&pTscObj->txnStmtOwner) == owner) return TSDB_CODE_SUCCESS;

  tscWarn("req:0x%" PRIx64 ", txn:%" PRIu64 " statement rejected, req:0x%" PRIx64
          " of the same txn is still executing, QID:0x%" PRIx64,
          pRequest->self, pTscObj->txnId, atomic_load_64(&pTscObj->txnStmtOwner), pRequest->requestId);
  return TSDB_CODE_TXN_CONCURRENT_STMT;
}

// A request object reused for another execution (STMT / STMT2 keep it across executions) starts a new statement:
// its txn check and txn identity from the previous execution do not carry over.
void tscReqStartStatement(SRequestObj* pRequest) {
  pRequest->txnChecked = false;
  pRequest->txnIdFixed = false;
  pRequest->txnId = 0;
}

// Fix the txn a statement belongs to: the connection's txn when the statement starts, once (a retry keeps it).
void tscReqFixTxnId(SRequestObj* pRequest) {
  if (pRequest->txnIdFixed) return;
  pRequest->txnId = pRequest->pTscObj->txnId;
  pRequest->txnIdFixed = true;
}

// Give the txn slot back if pRequest holds it (no-op otherwise, so it is safe on every completion path).
void tscTxnReleaseStmtSlot(SRequestObj* pRequest) {
  STscObj* pTscObj = pRequest->pTscObj;
  if (pTscObj == NULL || atomic_load_64(&pTscObj->txnStmtOwner) != pRequest->self) return;
  (void)taosThreadMutexLock(&pTscObj->mutex);
  if (atomic_load_64(&pTscObj->txnStmtOwner) == pRequest->self) {
    atomic_store_64(&pTscObj->txnStmtOwner, 0);
  }
  (void)taosThreadMutexUnlock(&pTscObj->mutex);
}

int32_t parseSql(SRequestObj* pRequest, bool topicQuery, SQuery** pQuery, SStmtCallback* pStmtCb) {
  STscObj* pTscObj = pRequest->pTscObj;

  SParseContext cxt = {
      .requestId = pRequest->requestId,
      .requestRid = pRequest->self,
      .acctId = pTscObj->acctId,
      .db = pRequest->pDb,
      .topicQuery = topicQuery,
      .pSql = pRequest->sqlstr,
      .pOriginalSql = pRequest->pOriginalSql,
      .sqlLen = pRequest->sqlLen,
      .pMsg = pRequest->msgBuf,
      .msgLen = ERROR_MSG_BUF_DEFAULT_SIZE,
      .pTransporter = pTscObj->pAppInfo->pTransporter,
      .pStmtCb = pStmtCb,
      .pUser = pTscObj->user,
      .userId = pTscObj->userId,
      .isSuperUser = (0 == strcmp(pTscObj->user, TSDB_DEFAULT_USER)),
      .enableSysInfo = pTscObj->sysInfo,
      .minSecLevel = pTscObj->minSecLevel,
      .maxSecLevel = pTscObj->maxSecLevel,
      .macMode = pTscObj->pAppInfo->serverCfg.macActive,  // propagates cluster-level MAC state into parser/executor
      .sodInitial = pTscObj->pAppInfo->serverCfg.sodInitial,
      .svrVer = pTscObj->sVer,
      .streamTriggerSourceCols = pTscObj->streamTriggerSourceCols,
      .nodeOffline = (pTscObj->pAppInfo->onlineDnodes < pTscObj->pAppInfo->totalDnodes),
      .stmtBindVersion = pRequest->stmtBindVersion,
      .setQueryFp = setQueryRequest,
      .timezone = pTscObj->optionInfo.timezone,
      .charsetCxt = taosResolveCharsetCxt(pTscObj->optionInfo.charsetCxt),
      // .txnId / .txnDdlRemaining are filled in below, under pTscObj->mutex: they are the pair
      // that governs the txn DDL budget and are written (and zeroed together) by the txn
      // lifecycle under that lock.
      .pTxnVgSet = pTscObj->pTxnVgSet,
      // .pTxnTableMeta / .pTxnSuidMap are also filled in below, under pTscObj->mutex.
  };
  tstrncpy(cxt.timezoneName, pTscObj->optionInfo.timezoneName,
           sizeof(cxt.timezoneName));

  // Inject active external source context so 1-seg table refs can be resolved
  (void)taosThreadMutexLock(&pTscObj->mutex);
  // Snapshot the txn identity and the remaining budget under the same lock that the BEGIN
  // handler and tscResetTxnState use to write (and zero) them. txnDdlCount is also charged from
  // the scheduler completion callback, so deriving the per-vgroup quota from an unlocked read
  // could see a half-updated txnId/txnDdlCount pair.
  cxt.txnId = pTscObj->txnId;
  cxt.txnDdlRemaining = txnDdlRemainingOps(pTscObj);
  // This synchronous parse (statement / bypass paths) is not followed by a request callback, so a slot it takes
  // is given back when the parse is done, below.
  bool    txnSlotAcquired = false;
  int32_t txnHashCode = cxt.txnId > 0 ? tscTxnAcquireStmtSlot(pRequest, cxt.txnId, &txnSlotAcquired) : TSDB_CODE_SUCCESS;
  if (txnHashCode == TSDB_CODE_SUCCESS && cxt.txnId > 0) {
    txnHashCode = tscTxnEnsureLocalMetaHashes(pTscObj);
  }
  cxt.pTxnTableMeta = pTscObj->pTxnTableMeta;
  cxt.pTxnSuidMap = pTscObj->pTxnSuidMap;
  tstrncpy(cxt.currentExtSource, pTscObj->extSource, sizeof(cxt.currentExtSource));
  tstrncpy(cxt.currentExtNs1,    pTscObj->extNs1,    sizeof(cxt.currentExtNs1));
  tstrncpy(cxt.currentExtNs2,    pTscObj->extNs2,    sizeof(cxt.currentExtNs2));
  (void)taosThreadMutexUnlock(&pTscObj->mutex);

  int32_t code = txnHashCode;
  if (code == TSDB_CODE_SUCCESS) {
    cxt.mgmtEpSet = getEpSet_s(&pTscObj->pAppInfo->mgmtEp);
    code = catalogGetHandle(pTscObj->pAppInfo->clusterId, &cxt.pCatalog);
  }
  if (code != TSDB_CODE_SUCCESS) {
    if (txnSlotAcquired) tscTxnReleaseStmtSlot(pRequest);
    return code;
  }

  code = qParseSql(&cxt, pQuery);
  // Keep the insert tbname kind even when parsing failed: the statement layer uses
  // it to distinguish a real "table does not exist" from an unbound tbname.
  pRequest->stmtTbNameFlag = cxt.stmtTbNameFlag;
  if (TSDB_CODE_SUCCESS == code) {
    if ((*pQuery)->haveResultSet) {
      code = setResSchemaInfo(&pRequest->body.resInfo, (*pQuery)->pResSchema, (*pQuery)->numOfResCols,
                              (*pQuery)->pResExtSchema, pRequest->stmtBindVersion > 0);
      setResPrecision(&pRequest->body.resInfo, (*pQuery)->precision);
    }
  }

  if (TSDB_CODE_SUCCESS == code || NEED_CLIENT_HANDLE_ERROR(code)) {
    TSWAP(pRequest->dbList, (*pQuery)->pDbList);
    TSWAP(pRequest->tableList, (*pQuery)->pTableList);
    TSWAP(pRequest->targetTableList, (*pQuery)->pTargetTableList);
  }

  taosArrayDestroy(cxt.pTableMetaPos);
  taosArrayDestroy(cxt.pTableVgroupPos);
  if (txnSlotAcquired) tscTxnReleaseStmtSlot(pRequest);

  return code;
}
#ifdef TD_ENTERPRISE
static uint8_t getShowVarPrivMask(SRequestObj* pRequest) {
  SCatalog*        pCatalog = NULL;
  SGetUserAuthRsp  authRsp = {0};
  STscObj*         pTscObj = pRequest->pTscObj;
  SRequestConnInfo conn = {.pTrans = pTscObj->pAppInfo->pTransporter,
                           .requestId = pRequest->requestId,
                           .requestObjRefId = pRequest->self,
                           .mgmtEps = getEpSet_s(&pTscObj->pAppInfo->mgmtEp)};

  if (TSDB_CODE_SUCCESS != catalogGetHandle(pTscObj->pAppInfo->clusterId, &pCatalog)) {
    return 0;
  }
  if (TSDB_CODE_SUCCESS != catalogGetUserAuth(pCatalog, &conn, pTscObj->user, &authRsp)) {
    return 0;
  }

  uint8_t mask = 0;
  if (PRIV_HAS(&authRsp.sysPrivs, PRIV_VAR_SYSTEM_SHOW)) mask |= SHOW_VAR_PRIV_SYSTEM;
  if (PRIV_HAS(&authRsp.sysPrivs, PRIV_VAR_SECURITY_SHOW)) mask |= SHOW_VAR_PRIV_SECURITY;
  if (PRIV_HAS(&authRsp.sysPrivs, PRIV_VAR_AUDIT_SHOW)) mask |= SHOW_VAR_PRIV_AUDIT;
  if (PRIV_HAS(&authRsp.sysPrivs, PRIV_VAR_DEBUG_SHOW)) mask |= SHOW_VAR_PRIV_DEBUG;
  return mask;
}
#endif

static int32_t execResetQueryCacheForExtSource(SRequestObj* pRequest, const SResetQueryCacheStmt* pStmt) {
  if (NULL == pRequest || NULL == pStmt || !pStmt->forExtSource || pStmt->sourceName[0] == '\0') {
    return TSDB_CODE_INVALID_PARA;
  }

  SCatalog* pCatalog = NULL;
  int32_t   code = catalogGetHandle(pRequest->pTscObj->pAppInfo->clusterId, &pCatalog);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }

  code = catalogClearExtSourceDemotions(pCatalog, pStmt->sourceName);
  if (TSDB_CODE_SUCCESS == code) {
    tscDebug("RESET QUERY CACHE FOR EXTERNAL SOURCE `%s`: cleared demotion cache", pStmt->sourceName);
  }

  return code;
}

static void extCopyLowerString(const char* pIn, char* pOut, int32_t outLen) {
  if (NULL == pOut || outLen <= 0) {
    return;
  }

  pOut[0] = '\0';
  if (NULL == pIn) {
    return;
  }

  int32_t n = (int32_t)strlen(pIn);
  if (n > outLen - 1) {
    n = outLen - 1;
  }

  for (int32_t i = 0; i < n; ++i) {
    pOut[i] = (char)tolower((unsigned char)pIn[i]);
  }
  pOut[n] = '\0';
}

static bool extClauseNameToKind(const char* pName, EExtClauseKind* pKind) {
  if (NULL == pName || NULL == pKind || pName[0] == '\0') {
    return false;
  }

  const char* pNorm = pName;
  if (0 == strncasecmp(pNorm, "EXT_CLAUSE_", strlen("EXT_CLAUSE_"))) {
    pNorm += strlen("EXT_CLAUSE_");
  }

  static const struct {
    const char*    name;
    EExtClauseKind kind;
  } kClauseMap[] = {
      {"FILTER", EXT_CLAUSE_FILTER},
      {"PROJECTION", EXT_CLAUSE_PROJECTION},
      {"AGG", EXT_CLAUSE_AGG},
      {"ORDER", EXT_CLAUSE_ORDER},
      {"LIMIT", EXT_CLAUSE_LIMIT},
      {"JOIN", EXT_CLAUSE_JOIN},
      {"GROUP_ROLLUP", EXT_CLAUSE_GROUP_ROLLUP},
      {"HAVING", EXT_CLAUSE_HAVING},
      {"ORDER_NULLS_FIRST", EXT_CLAUSE_ORDER_NULLS_FIRST},
      {"ORDER_NULLS_LAST", EXT_CLAUSE_ORDER_NULLS_LAST},
      {"OFFSET", EXT_CLAUSE_OFFSET},
      {"DISTINCT", EXT_CLAUSE_DISTINCT},
      {"INNER_JOIN", EXT_CLAUSE_INNER_JOIN},
      {"LEFT_JOIN", EXT_CLAUSE_LEFT_JOIN},
      {"RIGHT_JOIN", EXT_CLAUSE_RIGHT_JOIN},
      {"FULL_OUTER_JOIN", EXT_CLAUSE_FULL_OUTER_JOIN},
      {"SEMI_JOIN", EXT_CLAUSE_SEMI_JOIN},
      {"ANTI_JOIN", EXT_CLAUSE_ANTI_JOIN},
      {"FROM_SUBQUERY", EXT_CLAUSE_FROM_SUBQUERY},
      {"SCALAR_SUBQUERY", EXT_CLAUSE_SCALAR_SUBQUERY},
      {"INTERVAL_TUMBLING", EXT_CLAUSE_INTERVAL_TUMBLING},
      {"INTERVAL_SLIDING", EXT_CLAUSE_INTERVAL_SLIDING},
      {"PARTITION_TBNAME", EXT_CLAUSE_PARTITION_TBNAME},
      {"PARTITION_COLUMN", EXT_CLAUSE_PARTITION_COLUMN},
      {"FEAT_CTE", EXT_CLAUSE_FEAT_CTE},
      {"FEAT_WINDOW_FUNCTIONS", EXT_CLAUSE_FEAT_WINDOW_FUNCTIONS},
      {"FEAT_LARGE_IN_LIST", EXT_CLAUSE_FEAT_LARGE_IN_LIST},
      {"IN_SUBQUERY", EXT_CLAUSE_IN_SUBQUERY},
      {"ALL_ANY_SUBQUERY", EXT_CLAUSE_ALL_ANY_SUBQUERY},
      {"ASOF_JOIN", EXT_CLAUSE_ASOF_JOIN},
      {"WINDOW_JOIN", EXT_CLAUSE_WINDOW_JOIN},
      {"STATE_WINDOW", EXT_CLAUSE_STATE_WINDOW},
      {"SESSION_WINDOW", EXT_CLAUSE_SESSION_WINDOW},
      {"EVENT_WINDOW", EXT_CLAUSE_EVENT_WINDOW},
      {"COUNT_WINDOW", EXT_CLAUSE_COUNT_WINDOW},
      {"FILL", EXT_CLAUSE_FILL},
      {"INTERP", EXT_CLAUSE_INTERP},
      {"SLIMIT", EXT_CLAUSE_SLIMIT},
  };

  for (size_t i = 0; i < sizeof(kClauseMap) / sizeof(kClauseMap[0]); ++i) {
    if (0 == strcasecmp(pNorm, kClauseMap[i].name)) {
      *pKind = kClauseMap[i].kind;
      return true;
    }
  }

  return false;
}

static bool extTypeNameToCode(const char* pName, int8_t* pTypeCode) {
  if (NULL == pName || NULL == pTypeCode || pName[0] == '\0') {
    return false;
  }

  static const struct {
    const char* name;
    int8_t      typeCode;
  } kTypeMap[] = {
      {"BOOL", TSDB_DATA_TYPE_BOOL},
      {"BOOLEAN", TSDB_DATA_TYPE_BOOL},
      {"TINYINT", TSDB_DATA_TYPE_TINYINT},
      {"SMALLINT", TSDB_DATA_TYPE_SMALLINT},
      {"INT", TSDB_DATA_TYPE_INT},
      {"INTEGER", TSDB_DATA_TYPE_INT},
      {"BIGINT", TSDB_DATA_TYPE_BIGINT},
      {"UTINYINT", TSDB_DATA_TYPE_UTINYINT},
      {"USMALLINT", TSDB_DATA_TYPE_USMALLINT},
      {"UINT", TSDB_DATA_TYPE_UINT},
      {"UBIGINT", TSDB_DATA_TYPE_UBIGINT},
      {"FLOAT", TSDB_DATA_TYPE_FLOAT},
      {"DOUBLE", TSDB_DATA_TYPE_DOUBLE},
      {"VARCHAR", TSDB_DATA_TYPE_VARCHAR},
      {"BINARY", TSDB_DATA_TYPE_VARCHAR},
      {"NCHAR", TSDB_DATA_TYPE_NCHAR},
      {"TIMESTAMP", TSDB_DATA_TYPE_TIMESTAMP},
      {"JSON", TSDB_DATA_TYPE_JSON},
      {"VARBINARY", TSDB_DATA_TYPE_VARBINARY},
      {"DECIMAL", TSDB_DATA_TYPE_DECIMAL},
      {"DECIMAL64", TSDB_DATA_TYPE_DECIMAL64},
      {"BLOB", TSDB_DATA_TYPE_BLOB},
      {"MEDIUMBLOB", TSDB_DATA_TYPE_MEDIUMBLOB},
      {"GEOMETRY", TSDB_DATA_TYPE_GEOMETRY},
  };

  for (size_t i = 0; i < sizeof(kTypeMap) / sizeof(kTypeMap[0]); ++i) {
    if (0 == strcasecmp(pName, kTypeMap[i].name)) {
      *pTypeCode = kTypeMap[i].typeCode;
      return true;
    }
  }

  return false;
}

static bool extOperatorNameToType(const char* pName, EOperatorType* pOpType) {
  if (NULL == pName || NULL == pOpType || pName[0] == '\0') {
    return false;
  }

  static const struct {
    const char*   name;
    EOperatorType opType;
  } kOpMap[] = {
      {"+", OP_TYPE_ADD},
      {"ADD", OP_TYPE_ADD},
      {"-", OP_TYPE_SUB},
      {"SUB", OP_TYPE_SUB},
      {"*", OP_TYPE_MULTI},
      {"MULTI", OP_TYPE_MULTI},
      {"MUL", OP_TYPE_MULTI},
      {"/", OP_TYPE_DIV},
      {"DIV", OP_TYPE_DIV},
      {"%", OP_TYPE_REM},
      {"REM", OP_TYPE_REM},
      {"&", OP_TYPE_BIT_AND},
      {"BIT_AND", OP_TYPE_BIT_AND},
      {"|", OP_TYPE_BIT_OR},
      {"BIT_OR", OP_TYPE_BIT_OR},
      {"^", OP_TYPE_BIT_XOR},
      {"BIT_XOR", OP_TYPE_BIT_XOR},
      {"<<", OP_TYPE_BIT_LSHIFT},
      {"BIT_LSHIFT", OP_TYPE_BIT_LSHIFT},
      {"LSHIFT", OP_TYPE_BIT_LSHIFT},
      {">>", OP_TYPE_BIT_RSHIFT},
      {"BIT_RSHIFT", OP_TYPE_BIT_RSHIFT},
      {"RSHIFT", OP_TYPE_BIT_RSHIFT},
      {"~", OP_TYPE_BIT_NOT},
      {"BIT_NOT", OP_TYPE_BIT_NOT},
      {">", OP_TYPE_GREATER_THAN},
      {"GT", OP_TYPE_GREATER_THAN},
      {"GREATER_THAN", OP_TYPE_GREATER_THAN},
      {">=", OP_TYPE_GREATER_EQUAL},
      {"GE", OP_TYPE_GREATER_EQUAL},
      {"GREATER_EQUAL", OP_TYPE_GREATER_EQUAL},
      {"<", OP_TYPE_LOWER_THAN},
      {"LT", OP_TYPE_LOWER_THAN},
      {"LOWER_THAN", OP_TYPE_LOWER_THAN},
      {"<=", OP_TYPE_LOWER_EQUAL},
      {"LE", OP_TYPE_LOWER_EQUAL},
      {"LOWER_EQUAL", OP_TYPE_LOWER_EQUAL},
      {"=", OP_TYPE_EQUAL},
      {"==", OP_TYPE_EQUAL},
      {"EQ", OP_TYPE_EQUAL},
      {"EQUAL", OP_TYPE_EQUAL},
      {"!=", OP_TYPE_NOT_EQUAL},
      {"<>", OP_TYPE_NOT_EQUAL},
      {"NE", OP_TYPE_NOT_EQUAL},
      {"NOT_EQUAL", OP_TYPE_NOT_EQUAL},
      {"IN", OP_TYPE_IN},
      {"NOT_IN", OP_TYPE_NOT_IN},
      {"LIKE", OP_TYPE_LIKE},
      {"NOT_LIKE", OP_TYPE_NOT_LIKE},
      {"MATCH", OP_TYPE_MATCH},
      {"NMATCH", OP_TYPE_NMATCH},
      {"IS_NULL", OP_TYPE_IS_NULL},
      {"IS_NOT_NULL", OP_TYPE_IS_NOT_NULL},
      {"IS_TRUE", OP_TYPE_IS_TRUE},
      {"IS_FALSE", OP_TYPE_IS_FALSE},
      {"IS_UNKNOWN", OP_TYPE_IS_UNKNOWN},
      {"IS_NOT_TRUE", OP_TYPE_IS_NOT_TRUE},
      {"IS_NOT_FALSE", OP_TYPE_IS_NOT_FALSE},
      {"IS_NOT_UNKNOWN", OP_TYPE_IS_NOT_UNKNOWN},
      {"EXISTS", OP_TYPE_EXISTS},
      {"NOT_EXISTS", OP_TYPE_NOT_EXISTS},
      {"->", OP_TYPE_JSON_GET_VALUE},
      {"JSON_GET_VALUE", OP_TYPE_JSON_GET_VALUE},
      {"JSON_CONTAINS", OP_TYPE_JSON_CONTAINS},
      {"MINUS", OP_TYPE_MINUS},
      {"ASSIGN", OP_TYPE_ASSIGN},
  };

  for (size_t i = 0; i < sizeof(kOpMap) / sizeof(kOpMap[0]); ++i) {
    if (0 == strcasecmp(pName, kOpMap[i].name)) {
      *pOpType = kOpMap[i].opType;
      return true;
    }
  }

  char* end = NULL;
  int64_t opVal = taosStr2Int64(pName, &end, 10);
  if (NULL != end && *end == '\0' && opVal > 0 && opVal < OP_TYPE_ASSIGN + 1) {
    *pOpType = (EOperatorType)opVal;
    return true;
  }

  return false;
}

static int32_t execAlterExtSourceCapability(SRequestObj* pRequest, const SAlterExtSourceStmt* pStmt) {
  if (NULL == pRequest || NULL == pStmt || pStmt->sourceName[0] == '\0' || pStmt->capValue[0] == '\0') {
    return TSDB_CODE_INVALID_PARA;
  }
  if (pStmt->capAction == EXT_CAP_ACTION_NONE) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (pStmt->capKind != EXT_DEMOTE_KIND_FUNC && pStmt->capKind != EXT_DEMOTE_KIND_CLAUSE &&
      pStmt->capKind != EXT_DEMOTE_KIND_TYPE && pStmt->capKind != EXT_DEMOTE_KIND_OP) {
    return TSDB_CODE_INVALID_PARA;
  }

  SCatalog* pCatalog = NULL;
  int32_t   code = catalogGetHandle(pRequest->pTscObj->pAppInfo->clusterId, &pCatalog);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }

  bool isExtSource = false;
  code = catalogIsExtSource(pCatalog, pStmt->sourceName, &isExtSource);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  if (!isExtSource) {
    return pStmt->ignoreNotExists ? TSDB_CODE_SUCCESS : TSDB_CODE_EXT_SOURCE_NOT_FOUND;
  }

  SExtCapDemoteSpec spec = {.kind = (EExtCapDemoteKind)pStmt->capKind, .reasonCode = EXT_DEMOTE_REASON_USER_FORCED};
  switch (spec.kind) {
    case EXT_DEMOTE_KIND_FUNC:
      extCopyLowerString(pStmt->capValue, spec.detail.funcName, sizeof(spec.detail.funcName));
      if (spec.detail.funcName[0] == '\0') {
        return TSDB_CODE_INVALID_PARA;
      }
      break;
    case EXT_DEMOTE_KIND_CLAUSE: {
      EExtClauseKind clauseKind = EXT_CLAUSE_FILTER;
      if (!extClauseNameToKind(pStmt->capValue, &clauseKind)) {
        return TSDB_CODE_INVALID_PARA;
      }
      spec.detail.clauseKind = clauseKind;
      break;
    }
    case EXT_DEMOTE_KIND_TYPE: {
      int8_t typeCode = TSDB_DATA_TYPE_NULL;
      if (!extTypeNameToCode(pStmt->capValue, &typeCode)) {
        return TSDB_CODE_INVALID_PARA;
      }
      spec.detail.tsdbTypeCode = typeCode;
      break;
    }
    case EXT_DEMOTE_KIND_OP: {
      EOperatorType opType = OP_TYPE_ADD;
      if (!extOperatorNameToType(pStmt->capValue, &opType)) {
        return TSDB_CODE_INVALID_PARA;
      }
      spec.detail.opType = opType;
      break;
    }
    default:
      return TSDB_CODE_INVALID_PARA;
  }

  if (pStmt->capAction == EXT_CAP_ACTION_DISABLE) {
    code = catalogDemoteExtSourceCapability(pCatalog, pStmt->sourceName, &spec);
  } else {
    code = catalogClearExtSourceDemoteEntry(pCatalog, pStmt->sourceName, &spec);
  }

  if (TSDB_CODE_SUCCESS == code) {
    const char* action = (pStmt->capAction == EXT_CAP_ACTION_DISABLE) ? "DISABLE" : "ENABLE";
    tscDebug("ALTER EXTERNAL SOURCE `%s` %s capability kind=%d value=%s applied", pStmt->sourceName, action,
             pStmt->capKind, pStmt->capValue);
  }

  return code;
}
static int32_t execSetTimezone(SRequestObj* pRequest, SSetTimezoneStmt* pStmt) {
  int64_t rid = pRequest->pTscObj->id;
  int32_t code = taos_options_connection((TAOS*)&rid, TSDB_OPTION_CONNECTION_TIMEZONE, pStmt->timezone);
  if (code == TSDB_CODE_PAR_INVALID_TIMEZONE && pRequest->msgBuf != NULL && pRequest->msgBufLen > 0) {
    (void)snprintf(pRequest->msgBuf, pRequest->msgBufLen,
                   "Invalid or unsupported timezone: '%s'", pStmt->timezone);
  }
  return code;
}

static int32_t execSetFirstDayOfWeek(SRequestObj* pRequest, SSetFirstDayOfWeekStmt* pStmt) {
  pRequest->pTscObj->optionInfo.firstDayOfWeek = pStmt->firstDayOfWeek;
  return TSDB_CODE_SUCCESS;
}

static bool execLocalSetCmd(SRequestObj* pRequest, SQuery* pQuery, int32_t* pCode) {
  if (pQuery->pRoot == NULL) {
    return false;
  }

  switch (nodeType(pQuery->pRoot)) {
    case QUERY_NODE_SET_TIMEZONE_STMT:
      *pCode = execSetTimezone(pRequest, (SSetTimezoneStmt*)pQuery->pRoot);
      return true;
    case QUERY_NODE_SET_FIRST_DAY_OF_WEEK_STMT:
      *pCode = execSetFirstDayOfWeek(pRequest, (SSetFirstDayOfWeekStmt*)pQuery->pRoot);
      return true;
    default:
      return false;
  }
}

static int32_t prepareAlterLocalTimezone(SRequestObj* pRequest, SNode* pRoot,
                                         SPreparedTimezone* pTimezone, bool* pPrepared) {
  if (pRequest == NULL || pTimezone == NULL || pPrepared == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  *pPrepared = false;
  if (pRoot == NULL || nodeType(pRoot) != QUERY_NODE_ALTER_LOCAL_STMT) {
    return TSDB_CODE_SUCCESS;
  }

  SAlterLocalStmt* pStmt = (SAlterLocalStmt*)pRoot;
  if (strcasecmp(pStmt->config, "timezone") == 0) {
    int32_t code = tscPrepareSessionTimezone(pStmt->value, true, pTimezone);
    if (code == TSDB_CODE_PAR_INVALID_TIMEZONE && pRequest->msgBuf != NULL &&
        pRequest->msgBufLen > 0) {
      (void)snprintf(pRequest->msgBuf, pRequest->msgBufLen,
                     "Invalid or unsupported timezone: '%s'", pStmt->value);
    }
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
    *pPrepared = true;
  }

  return TSDB_CODE_SUCCESS;
}

static void commitAlterLocalTimezone(SRequestObj* pRequest,
                                     const SPreparedTimezone* pTimezone, bool prepared) {
  if (!prepared) {
    return;
  }

  tscCommitSessionTimezone(pRequest->pTscObj, pTimezone);
  tscDebug("ALTER LOCAL timezone: updated connection timezoneName to '%s', explicit:%d",
           pRequest->pTscObj->optionInfo.timezoneName,
           (int)pRequest->pTscObj->optionInfo.timezoneExplicit);
}

int32_t execLocalCmd(SRequestObj* pRequest, SQuery* pQuery) {
  // Handle USE ext_source stmt: update session ext source context without mnode round-trip
  if (pQuery->pRoot && nodeType(pQuery->pRoot) == QUERY_NODE_USE_EXT_SOURCE_STMT) {
    SUseExtSourceStmt* pStmt = (SUseExtSourceStmt*)pQuery->pRoot;
    tscError("execLocalCmd: USE ext_source '%s' ns1='%s' ns2='%s', setting connection ext source",
             pStmt->sourceName, pStmt->ns1, pStmt->ns2);
    setConnectionExtSource(pRequest->pTscObj, pStmt->sourceName, pStmt->ns1, pStmt->ns2);
    return TSDB_CODE_SUCCESS;
  }

  if (pQuery->pRoot && nodeType(pQuery->pRoot) == QUERY_NODE_RESET_QUERY_CACHE_STMT) {
    SResetQueryCacheStmt* pStmt = (SResetQueryCacheStmt*)pQuery->pRoot;
    if (pStmt->forExtSource) {
      return execResetQueryCacheForExtSource(pRequest, pStmt);
    }
  }

  if (pQuery->pRoot && nodeType(pQuery->pRoot) == QUERY_NODE_ALTER_EXT_SOURCE_STMT) {
    SAlterExtSourceStmt* pStmt = (SAlterExtSourceStmt*)pQuery->pRoot;
    if (pStmt->capAction != EXT_CAP_ACTION_NONE) {
      return execAlterExtSourceCapability(pRequest, pStmt);
    }
  }
  SRetrieveTableRsp* pRsp = NULL;
  int8_t             biMode = atomic_load_8(&pRequest->pTscObj->biMode);
  int32_t            code = TSDB_CODE_SUCCESS;
  SPreparedTimezone preparedTimezone = {0};
  bool               timezonePrepared = false;

  if (execLocalSetCmd(pRequest, pQuery, &code)) {
    return code;
  }

  code = prepareAlterLocalTimezone(pRequest, pQuery->pRoot, &preparedTimezone,
                                   &timezonePrepared);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  uint8_t            showVarPrivMask = SHOW_VAR_PRIV_ALL;
#ifdef TD_ENTERPRISE
  if (pQuery->pRoot != NULL && nodeType(pQuery->pRoot) == QUERY_NODE_SHOW_LOCAL_VARIABLES_STMT) {
    showVarPrivMask = getShowVarPrivMask(pRequest);
  }
#endif
  code = qExecCommand(&pRequest->pTscObj->id, pRequest->pTscObj->sysInfo, showVarPrivMask, pQuery->pRoot, &pRsp,
                      biMode, pRequest->pTscObj->optionInfo.charsetCxt);
  if (code == TSDB_CODE_SUCCESS) {
    commitAlterLocalTimezone(pRequest, &preparedTimezone, timezonePrepared);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != pRsp) {
    code = setQueryResultFromRsp(&pRequest->body.resInfo, pRsp, pRequest->body.resInfo.convertUcs4,
                                 pRequest->stmtBindVersion > 0);
  }

#ifdef TD_ENTERPRISE
  if (TSDB_CODE_SUCCESS == code && pQuery->pRoot != NULL &&
      nodeType(pQuery->pRoot) == QUERY_NODE_ALTER_LOCAL_STMT) {
    SAlterLocalStmt* pAlterStmt = (SAlterLocalStmt*)pQuery->pRoot;
    // Propagate federatedQuery* pool/timeout changes to the client-side ext connector module.
    if (strncasecmp(pAlterStmt->config, "federatedQuery", 14) == 0) {
      SExtConnectorModuleCfg extConnCfg = {
        .max_pool_size_per_source = tsFederatedQueryMaxPoolSizePerSource,
        .conn_timeout_ms          = tsFederatedQueryConnectTimeoutMs,
        .query_timeout_ms         = tsFederatedQueryQueryTimeoutMs,
        .idle_conn_ttl_s          = tsFederatedQueryIdleConnTtlSec,
        .probe_timeout_ms         = tsFederatedQueryProbeTimeoutMs,
      };
      extConnectorUpdateModuleCfg(&extConnCfg);
    }
  }
#endif

  return code;
}

// Track vgId in txn's participant set (deduplicated, O(1))
static int32_t tscTxnTrackVgId(STscObj* pTscObj, int32_t vgId) {
  if (atomic_load_8(&pTscObj->txnState) != UTXN_STAGE_ACTIVE || pTscObj->pTxnVgSet == NULL || vgId <= 0)
    return TSDB_CODE_SUCCESS;

  (void)taosThreadMutexLock(&pTscObj->mutex);

  // Re-check after acquiring mutex: tscResetTxnState on callback thread may have freed pTxnVgSet
  if (pTscObj->pTxnVgSet == NULL || pTscObj->txnState != UTXN_STAGE_ACTIVE) {
    (void)taosThreadMutexUnlock(&pTscObj->mutex);
    return TSDB_CODE_SUCCESS;
  }

  if (tSimpleHashGet(pTscObj->pTxnVgSet, &vgId, sizeof(vgId)) != NULL) {
    (void)taosThreadMutexUnlock(&pTscObj->mutex);
    return TSDB_CODE_SUCCESS;
  }
  int8_t dummy = 0;
  if (tSimpleHashPut(pTscObj->pTxnVgSet, &vgId, sizeof(vgId), &dummy, sizeof(dummy)) != 0) {
    (void)taosThreadMutexUnlock(&pTscObj->mutex);
    return terrno != 0 ? terrno : TSDB_CODE_OUT_OF_MEMORY;
  }

  (void)taosThreadMutexUnlock(&pTscObj->mutex);
  return TSDB_CODE_SUCCESS;
}

static bool isExtSourceDdlReq(int32_t msgType) {
  return msgType == TDMT_MND_CREATE_EXT_SOURCE || msgType == TDMT_MND_ALTER_EXT_SOURCE ||
         msgType == TDMT_MND_DROP_EXT_SOURCE || msgType == TDMT_MND_REFRESH_EXT_SOURCE;
}

static void setRequestExtSourceNameFromDdl(SRequestObj* pRequest, const SQuery* pQuery) {
  if (pRequest == NULL || pQuery == NULL || pQuery->pRoot == NULL || !isExtSourceDdlReq(pRequest->type)) {
    return;
  }

  const char* sourceName = NULL;
  switch (nodeType(pQuery->pRoot)) {
    case QUERY_NODE_CREATE_EXT_SOURCE_STMT:
      sourceName = ((const SCreateExtSourceStmt*)pQuery->pRoot)->sourceName;
      break;
    case QUERY_NODE_ALTER_EXT_SOURCE_STMT:
      sourceName = ((const SAlterExtSourceStmt*)pQuery->pRoot)->sourceName;
      break;
    case QUERY_NODE_DROP_EXT_SOURCE_STMT:
      sourceName = ((const SDropExtSourceStmt*)pQuery->pRoot)->sourceName;
      break;
    case QUERY_NODE_REFRESH_EXT_SOURCE_STMT:
      sourceName = ((const SRefreshExtSourceStmt*)pQuery->pRoot)->sourceName;
      break;
    default:
      break;
  }

  if (sourceName != NULL && sourceName[0] != '\0') {
    tstrncpy(pRequest->extSourceName, sourceName, TSDB_EXT_SOURCE_NAME_LEN);
  }
}

static void invalidateExtSourceCacheAfterDdl(SRequestObj* pRequest, int32_t code) {
  (void)code;
  if (pRequest == NULL || !isExtSourceDdlReq(pRequest->type) || pRequest->extSourceName[0] == '\0') {
    return;
  }

  SCatalog*     pCtg  = NULL;
  SAppInstInfo* pInst = pRequest->pTscObj->pAppInfo;
  if (TSDB_CODE_SUCCESS == catalogGetHandle(pInst->clusterId, &pCtg)) {
    // Invalidate on completion even when the DDL failed: the server may have
    // committed while the client saw an error or lost the response.  Keeping the
    // entry out of the cache forces the next reader to fetch the authoritative
    // state, and the generation bump drops heartbeat pushes built before this
    // point.
    int32_t rmCode = catalogRemoveExtSource(pCtg, pRequest->extSourceName);
    if (rmCode != TSDB_CODE_SUCCESS) {
      tscWarn("req:0x%" PRIx64 ", catalogRemoveExtSource for %s after %s failed: %s, QID:0x%" PRIx64,
              pRequest->self, pRequest->extSourceName, TMSG_INFO(pRequest->type), tstrerror(rmCode),
              pRequest->requestId);
    }
  }
}

int32_t execDdlQuery(SRequestObj* pRequest, SQuery* pQuery) {
  // drop table if exists not_exists_table
  if (NULL == pQuery->pCmdMsg) {
    return TSDB_CODE_SUCCESS;
  }

  SCmdMsgInfo* pMsgInfo = pQuery->pCmdMsg;
  pRequest->type = pMsgInfo->msgType;
  setRequestExtSourceNameFromDdl(pRequest, pQuery);

  // Track VNode vgId for batch metadata transaction
  STscObj* pTscObj = pRequest->pTscObj;
  if (atomic_load_8(&pTscObj->txnState) == UTXN_STAGE_ACTIVE && pMsgInfo->msgType > TDMT_VND_MSG_MIN &&
      pMsgInfo->msgType < TDMT_VND_MSG_MAX && pMsgInfo->pMsg != NULL && pMsgInfo->msgLen >= (int32_t)sizeof(SMsgHead)) {
    SMsgHead* pHead = (SMsgHead*)pMsgInfo->pMsg;
    int32_t   vgId = ntohl(pHead->vgId);
    int32_t trackCode = tscTxnTrackVgId(pTscObj, vgId);
    TSC_ERR_RET(trackCode);
  }

  pRequest->body.requestMsg = (SDataBuf){.pData = pMsgInfo->pMsg, .len = pMsgInfo->msgLen, .handle = NULL};
  pMsgInfo->pMsg = NULL;  // pMsg transferred to SMsgSendInfo management

  SMsgSendInfo* pSendMsg = buildMsgInfoImpl(pRequest);

  // int64_t transporterId = 0;
  TSC_ERR_RET(asyncSendMsgToServer(pTscObj->pAppInfo->pTransporter, &pMsgInfo->epSet, NULL, pSendMsg));
  TSC_ERR_RET(tsem_wait(&pRequest->body.rspSem));
  return TSDB_CODE_SUCCESS;
}

static SAppInstInfo* getAppInfo(SRequestObj* pRequest) { return pRequest->pTscObj->pAppInfo; }

void asyncExecLocalCmd(SRequestObj* pRequest, SQuery* pQuery) {
  SRetrieveTableRsp* pRsp = NULL;
  int32_t            code = TSDB_CODE_SUCCESS;
  SPreparedTimezone preparedTimezone = {0};
  bool               timezonePrepared = false;
  if (pRequest->validateOnly) {
    doRequestCallback(pRequest, 0);
    return;
  }

  // Handle USE ext_source stmt: update session ext source context
  if (pQuery->pRoot && nodeType(pQuery->pRoot) == QUERY_NODE_USE_EXT_SOURCE_STMT) {
    SUseExtSourceStmt* pStmt = (SUseExtSourceStmt*)pQuery->pRoot;
    tscError("asyncExecLocalCmd: USE ext_source '%s' ns1='%s' ns2='%s'",
             pStmt->sourceName, pStmt->ns1, pStmt->ns2);
    setConnectionExtSource(pRequest->pTscObj, pStmt->sourceName, pStmt->ns1, pStmt->ns2);
    doRequestCallback(pRequest, 0);
    return;
  }

  if (pQuery->pRoot && nodeType(pQuery->pRoot) == QUERY_NODE_RESET_QUERY_CACHE_STMT) {
    SResetQueryCacheStmt* pStmt = (SResetQueryCacheStmt*)pQuery->pRoot;
    if (pStmt->forExtSource) {
      code = execResetQueryCacheForExtSource(pRequest, pStmt);
      pRequest->code = code;
      doRequestCallback(pRequest, code);
      return;
    }
  }

  if (pQuery->pRoot && nodeType(pQuery->pRoot) == QUERY_NODE_ALTER_EXT_SOURCE_STMT) {
    SAlterExtSourceStmt* pStmt = (SAlterExtSourceStmt*)pQuery->pRoot;
    if (pStmt->capAction != EXT_CAP_ACTION_NONE) {
      code = execAlterExtSourceCapability(pRequest, pStmt);
      pRequest->code = code;
      doRequestCallback(pRequest, code);
      return;
    }
  }

  if (execLocalSetCmd(pRequest, pQuery, &code)) {
    pRequest->code = code;
    doRequestCallback(pRequest, code);
    return;
  }

  code = prepareAlterLocalTimezone(pRequest, pQuery->pRoot, &preparedTimezone,
                                   &timezonePrepared);
  if (code != TSDB_CODE_SUCCESS) {
    pRequest->code = code;
    doRequestCallback(pRequest, code);
    return;
  }

  uint8_t showVarPrivMask = SHOW_VAR_PRIV_ALL;
#ifdef TD_ENTERPRISE
  if (pQuery->pRoot != NULL && nodeType(pQuery->pRoot) == QUERY_NODE_SHOW_LOCAL_VARIABLES_STMT) {
    showVarPrivMask = getShowVarPrivMask(pRequest);
  }
#endif
  code = qExecCommand(&pRequest->pTscObj->id, pRequest->pTscObj->sysInfo, showVarPrivMask, pQuery->pRoot, &pRsp,
                      atomic_load_8(&pRequest->pTscObj->biMode), pRequest->pTscObj->optionInfo.charsetCxt);
  if (code == TSDB_CODE_SUCCESS) {
    commitAlterLocalTimezone(pRequest, &preparedTimezone, timezonePrepared);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != pRsp) {
    code = setQueryResultFromRsp(&pRequest->body.resInfo, pRsp, pRequest->body.resInfo.convertUcs4,
                                 pRequest->stmtBindVersion > 0);
  }

#ifdef TD_ENTERPRISE
  if (TSDB_CODE_SUCCESS == code && pQuery->pRoot != NULL &&
      nodeType(pQuery->pRoot) == QUERY_NODE_ALTER_LOCAL_STMT) {
    SAlterLocalStmt* pAlterStmt = (SAlterLocalStmt*)pQuery->pRoot;
    // Propagate federatedQuery* pool/timeout changes to the client-side ext connector module.
    if (strncasecmp(pAlterStmt->config, "federatedQuery", 14) == 0) {
      SExtConnectorModuleCfg extConnCfg = {
        .max_pool_size_per_source = tsFederatedQueryMaxPoolSizePerSource,
        .conn_timeout_ms          = tsFederatedQueryConnectTimeoutMs,
        .query_timeout_ms         = tsFederatedQueryQueryTimeoutMs,
        .idle_conn_ttl_s          = tsFederatedQueryIdleConnTtlSec,
        .probe_timeout_ms         = tsFederatedQueryProbeTimeoutMs,
      };
      extConnectorUpdateModuleCfg(&extConnCfg);
    }
  }
#endif

  SReqResultInfo* pResultInfo = &pRequest->body.resInfo;
  pRequest->code = code;

  if (pRequest->code != TSDB_CODE_SUCCESS) {
    pResultInfo->numOfRows = 0;
    tscError("req:0x%" PRIx64 ", fetch results failed, code:%s, QID:0x%" PRIx64, pRequest->self, tstrerror(code),
             pRequest->requestId);
  } else {
    tscDebug(
        "req:0x%" PRIx64 ", fetch results, numOfRows:%" PRId64 " total Rows:%" PRId64 ", complete:%d, QID:0x%" PRIx64,
        pRequest->self, pResultInfo->numOfRows, pResultInfo->totalRows, pResultInfo->completed, pRequest->requestId);
  }

  doRequestCallback(pRequest, code);
}

int32_t asyncExecDdlQuery(SRequestObj* pRequest, SQuery* pQuery) {
  if (pRequest->validateOnly) {
    doRequestCallback(pRequest, 0);
    return TSDB_CODE_SUCCESS;
  }

  // drop table if exists not_exists_table
  if (NULL == pQuery->pCmdMsg) {
    doRequestCallback(pRequest, 0);
    return TSDB_CODE_SUCCESS;
  }

  SCmdMsgInfo* pMsgInfo = pQuery->pCmdMsg;
  // Clear pQuery->pCmdMsg before the async call so that nodesDestroyNode (which may be
  // triggered by the async response callback on another thread) will not double-free pCmdMsg.
  pQuery->pCmdMsg = NULL;
  pRequest->type = pMsgInfo->msgType;
  setRequestExtSourceNameFromDdl(pRequest, pQuery);

  // Track VNode vgId for batch metadata transaction
  STscObj* pTscObj = pRequest->pTscObj;
  if (atomic_load_8(&pTscObj->txnState) == UTXN_STAGE_ACTIVE && pMsgInfo->msgType > TDMT_VND_MSG_MIN &&
      pMsgInfo->msgType < TDMT_VND_MSG_MAX && pMsgInfo->pMsg != NULL && pMsgInfo->msgLen >= (int32_t)sizeof(SMsgHead)) {
    SMsgHead* pHead = (SMsgHead*)pMsgInfo->pMsg;
    int32_t   vgId = ntohl(pHead->vgId);
    int32_t   trackCode = tscTxnTrackVgId(pTscObj, vgId);
    if (trackCode != 0) {
      tscError("conn:0x%" PRIx64 ", txn:%" PRIu64 " failed to track vgId:%d: %s", pTscObj->id, pTscObj->txnId, vgId,
               tstrerror(trackCode));
      taosMemoryFree(pMsgInfo->pMsg);
      pMsgInfo->pMsg = NULL;
      taosMemoryFree(pMsgInfo);
      doRequestCallback(pRequest, trackCode);
      return trackCode;
    }
  }

  pRequest->body.requestMsg = (SDataBuf){.pData = pMsgInfo->pMsg, .len = pMsgInfo->msgLen, .handle = NULL};
  pMsgInfo->pMsg = NULL;  // pMsg transferred to SMsgSendInfo management

  SAppInstInfo* pAppInfo = getAppInfo(pRequest);
  SMsgSendInfo* pSendMsg = buildMsgInfoImpl(pRequest);

  int32_t code = asyncSendMsgToServer(pAppInfo->pTransporter, &pMsgInfo->epSet, NULL, pSendMsg);
  // pMsgInfo->pMsg has been transferred to pRequest->body.requestMsg and pMsgInfo->epSet has
  // been consumed by asyncSendMsgToServer; the SCmdMsgInfo struct itself is no longer needed.
  // Use the local pMsgInfo variable (not pQuery->pCmdMsg) to avoid a use-after-free: the async
  // response callback may have run on another thread and destroyed pQuery by this point.
  taosMemoryFree(pMsgInfo);
  if (code) {
    doRequestCallback(pRequest, code);
  }
  return code;
}

int compareQueryNodeLoad(const void* elem1, const void* elem2) {
  SQueryNodeLoad* node1 = (SQueryNodeLoad*)elem1;
  SQueryNodeLoad* node2 = (SQueryNodeLoad*)elem2;

  if (node1->load < node2->load) {
    return -1;
  }

  return node1->load > node2->load;
}

int32_t updateQnodeList(SAppInstInfo* pInfo, SArray* pNodeList) {
  int64_t qnodeNum = (NULL != pNodeList) ? taosArrayGetSize(pNodeList) : 0;

  TSC_ERR_RET(taosThreadMutexLock(&pInfo->qnodeMutex));
  if (pInfo->pQnodeList) {
    taosArrayDestroy(pInfo->pQnodeList);
    pInfo->pQnodeList = NULL;
    tscDebug("QnodeList cleared in cluster 0x%" PRIx64, pInfo->clusterId);
  }

  if (qnodeNum > 0) {
    pInfo->pQnodeList = taosArrayDup(pNodeList, NULL);
    taosArraySort(pInfo->pQnodeList, compareQueryNodeLoad);
    tscDebug("QnodeList updated in cluster 0x%" PRIx64 ", num:%ld", pInfo->clusterId,
             taosArrayGetSize(pInfo->pQnodeList));
  } else {
    tscDebug("QnodeList updated in cluster 0x%" PRIx64 ", num:0 (cache cleared)", pInfo->clusterId);
  }
  TSC_ERR_RET(taosThreadMutexUnlock(&pInfo->qnodeMutex));

  return TSDB_CODE_SUCCESS;
}

int32_t qnodeRequired(SRequestObj* pRequest, bool* required) {
  if (QUERY_POLICY_VNODE == tsQueryPolicy || QUERY_POLICY_CLIENT == tsQueryPolicy) {
    *required = false;
    return TSDB_CODE_SUCCESS;
  }

  int32_t       code = TSDB_CODE_SUCCESS;
  SAppInstInfo* pInfo = pRequest->pTscObj->pAppInfo;
  *required = false;

  TSC_ERR_RET(taosThreadMutexLock(&pInfo->qnodeMutex));
  *required = (NULL == pInfo->pQnodeList);
  TSC_ERR_RET(taosThreadMutexUnlock(&pInfo->qnodeMutex));
  return TSDB_CODE_SUCCESS;
}

int32_t getQnodeList(SRequestObj* pRequest, SArray** pNodeList) {
  SAppInstInfo* pInfo = pRequest->pTscObj->pAppInfo;
  int32_t       code = 0;

  TSC_ERR_RET(taosThreadMutexLock(&pInfo->qnodeMutex));
  if (pInfo->pQnodeList) {
    *pNodeList = taosArrayDup(pInfo->pQnodeList, NULL);
  }
  TSC_ERR_RET(taosThreadMutexUnlock(&pInfo->qnodeMutex));

  if (NULL == *pNodeList) {
    SCatalog* pCatalog = NULL;
    code = catalogGetHandle(pRequest->pTscObj->pAppInfo->clusterId, &pCatalog);
    if (TSDB_CODE_SUCCESS != code) {
      tscError("req:0x%" PRIx64 " getQnodeList catalogGetHandle failed, code:0x%x, cluster:0x%" PRIx64,
               pRequest->requestId, code, pInfo->clusterId);
    }

    if (TSDB_CODE_SUCCESS == code) {
      *pNodeList = taosArrayInit(5, sizeof(SQueryNodeLoad));
      if (NULL == *pNodeList) {
        TSC_ERR_RET(terrno);
      }
      SRequestConnInfo conn = {.pTrans = pRequest->pTscObj->pAppInfo->pTransporter,
                               .requestId = pRequest->requestId,
                               .requestObjRefId = pRequest->self,
                               .mgmtEps = getEpSet_s(&pRequest->pTscObj->pAppInfo->mgmtEp)};
      code = catalogGetQnodeList(pCatalog, &conn, *pNodeList);
    }

    if (TSDB_CODE_SUCCESS == code && *pNodeList) {
      code = updateQnodeList(pInfo, *pNodeList);
    }
  }

  return code;
}

static int32_t syncQnodeListIfEmpty(SRequestObj* pRequest, SArray** pQnodeList) {
  if (NULL != *pQnodeList && taosArrayGetSize(*pQnodeList) > 0) {
    return TSDB_CODE_SUCCESS;
  }

  SArray* pLatestQnodeList = NULL;
  int32_t code = getQnodeList(pRequest, &pLatestQnodeList);
  if (TSDB_CODE_SUCCESS != code) {
    taosArrayDestroy(pLatestQnodeList);
    return code;
  }

  if (NULL != pLatestQnodeList && taosArrayGetSize(pLatestQnodeList) > 0) {
    taosArrayDestroy(*pQnodeList);
    *pQnodeList = pLatestQnodeList;
    return TSDB_CODE_SUCCESS;
  }

  taosArrayDestroy(pLatestQnodeList);
  return TSDB_CODE_SUCCESS;
}

static int32_t getPlanDaysPerFile(SRequestObj* pRequest) {
  if (pRequest == NULL) return 0;
  if (pRequest->parseMeta.pDbCfg != NULL && taosArrayGetSize(pRequest->parseMeta.pDbCfg) > 0) {
    /* SMetaData arrays hold SMetaRes entries whose pRes points at the payload. */
    const SMetaRes* pDbRes = taosArrayGet(pRequest->parseMeta.pDbCfg, 0);
    if (pDbRes != NULL && pDbRes->pRes != NULL) {
      const SDbCfgInfo* pCfg = pDbRes->pRes;
      if (pCfg->daysPerFile > 0) return pCfg->daysPerFile;
    }
  }

  /*
   * Ordinary statements do not populate parseMeta. The database duration is a planner input only
   * for FILE_SET/DURATION parallelism, so look it up from the catalog -- cache-served after the
   * first query of a database -- only when the statement asks for one of those dimensions or
   * automatic parallel planning is enabled. daysPerFile is in minutes. The duration hint needs
   * the value as much as file_set: without it the planner cannot align shards to file windows
   * and silently falls back to a plain time split.
   */
  if (pRequest->sqlstr == NULL ||
      (taosStrCaseStr(pRequest->sqlstr, "file_set") == NULL &&
       taosStrCaseStr(pRequest->sqlstr, "duration") == NULL && 0 == tsQueryParaAutoEnable)) {
    return 0;
  }
  if (pRequest->dbList == NULL || taosArrayGetSize(pRequest->dbList) <= 0) {
    tscDebug("0x%" PRIx64 " file-set plan has no database name, sql:%s", pRequest->requestId,
             pRequest->sqlstr);
    return 0;
  }
  const char* dbFName = taosArrayGet(pRequest->dbList, 0);
  if (dbFName == NULL) return 0;
  SAppInstInfo* pAppInfo = getAppInfo(pRequest);
  if (pAppInfo == NULL) return 0;
  SCatalog* pCatalog = NULL;
  if (TSDB_CODE_SUCCESS != catalogGetHandle(pAppInfo->clusterId, &pCatalog)) return 0;

  SRequestConnInfo conn = {.pTrans = pAppInfo->pTransporter,
                           .requestId = pRequest->requestId,
                           .requestObjRefId = pRequest->self,
                           .mgmtEps = getEpSet_s(&pAppInfo->mgmtEp)};
  SDbCfgInfo       cfg = {0};
  int32_t          code = catalogGetDBCfg(pCatalog, &conn, dbFName, &cfg);
  taosArrayDestroy(cfg.pRetensions);
  if (code != TSDB_CODE_SUCCESS) {
    tscDebug("0x%" PRIx64 " failed to read db duration of %s, code:0x%x", pRequest->requestId, dbFName, code);
    return 0;
  }
  tscDebug("0x%" PRIx64 " file-set plan uses db duration of %s: %d minutes", pRequest->requestId, dbFName,
           cfg.daysPerFile);
  return cfg.daysPerFile;
}

// Batch meta txn: encode the super tables the statement's txn has altered or created, from the connection's
// txn-local meta. param is the request: the statement is judged by its own txn (pRequest->txnId), and the
// connection's txn-local state is used only while it still belongs to that txn. *ppBuf is NULL outside a txn or
// when the txn touched no super table. Caller frees with taosMemoryFree.
static int32_t tscTxnBuildStbSchemas(void* param, char** ppBuf, int32_t* pLen) {
  SRequestObj* pRequest = (SRequestObj*)param;
  STscObj*     pTscObj = pRequest->pTscObj;
  *ppBuf = NULL;
  *pLen = 0;
  if (pRequest->txnId <= 0) return TSDB_CODE_SUCCESS;

  SArray* pStbs = taosArrayInit(4, sizeof(STableMeta*));
  if (pStbs == NULL) return terrno;
  int32_t code = TSDB_CODE_SUCCESS;
  // The metas are encoded while the lock is held: another thread of this connection may replace (and free) them.
  (void)taosThreadMutexLock(&pTscObj->mutex);
  if (pTscObj->txnId != pRequest->txnId) {
    // the txn is over (defensive: the statement slot keeps COMMIT / ROLLBACK out while the statement runs)
    code = TSDB_CODE_TXN_NOT_IN_PROGRESS;
  } else if (pTscObj->pTxnTableMeta != NULL) {
    void* pIter = NULL;
    while ((pIter = taosHashIterate(pTscObj->pTxnTableMeta, pIter)) != NULL) {
      STableMeta* pMeta = *(STableMeta**)pIter;
      if (pMeta != NULL && pMeta->tableType == TSDB_SUPER_TABLE && pMeta->tableInfo.numOfColumns > 0 &&
          taosArrayPush(pStbs, &pMeta) == NULL) {
        code = terrno;
        taosHashCancelIterate(pTscObj->pTxnTableMeta, pIter);
        break;
      }
    }
  }
  if (code == TSDB_CODE_SUCCESS) {
    code = queryEncodeTxnStbSchemas(pStbs, ppBuf, pLen);
  }
  (void)taosThreadMutexUnlock(&pTscObj->mutex);
  taosArrayDestroy(pStbs);
  return code;
}

int32_t getPlan(SRequestObj* pRequest, SQuery* pQuery, SQueryPlan** pPlan, SArray* pNodeList) {
  pRequest->type = pQuery->msgType;
  SAppInstInfo* pAppInfo = getAppInfo(pRequest);
  void*         charsetCxt =
      taosResolveCharsetCxt(pRequest->pTscObj->optionInfo.charsetCxt);

  SPlanContext cxt = {.queryId = pRequest->requestId,
                      .acctId = pRequest->pTscObj->acctId,
                      .daysPerFile = getPlanDaysPerFile(pRequest),
                      .dataEpoch = 0,
                      .mgmtEpSet = getEpSet_s(&pAppInfo->mgmtEp),
                      .pAstRoot = pQuery->pRoot,
                      .showRewrite = pQuery->showRewrite,
                      .xnodeDsnOutputMode = pQuery->xnodeDsnOutputMode,
                      .pMsg = pRequest->msgBuf,
                      .msgLen = ERROR_MSG_BUF_DEFAULT_SIZE,
                      .pUser = pRequest->pTscObj->user,
                      .userId = pRequest->pTscObj->userId,
                      .pExtCapability = NULL,
                      .pExtSessionOverlay = &pRequest->extSessionOverlay,
                      .pExtPushdownAttempt = &pRequest->extPushdownAttemptCount,
                      .timezone = pRequest->pTscObj->optionInfo.timezone,
                      .timezoneExplicit =
                          pRequest->pTscObj->optionInfo.timezoneExplicit,
                      .charsetCxt = charsetCxt,
                      .sysInfo = pRequest->pTscObj->sysInfo,
                      .userAppId = pRequest->pTscObj->optionInfo.userAppId,
                      .firstDayOfWeek = pRequest->pTscObj->optionInfo.firstDayOfWeek,
                      .minSecLevel = pRequest->pTscObj->minSecLevel,
                      .maxSecLevel = pRequest->pTscObj->maxSecLevel,
                      .macMode = pAppInfo->serverCfg.macActive};
  tstrncpy(cxt.timezoneName, pRequest->pTscObj->optionInfo.timezoneName,
           sizeof(cxt.timezoneName));

  // encoded by the planner only if this plan scans a system table that needs it
  if (pRequest->txnId > 0) {
    cxt.getTxnStbSchemas = tscTxnBuildStbSchemas;
    cxt.getTxnStbSchemasParam = pRequest;
  }
  return qCreateQueryPlan(&cxt, pPlan, pNodeList);
}

int32_t setResSchemaInfo(SReqResultInfo* pResInfo, const SSchema* pSchema, int32_t numOfCols,
                         const SExtSchema* pExtSchema, bool isStmt) {
  if (pResInfo == NULL || pSchema == NULL || numOfCols <= 0) {
    tscError("invalid paras, pResInfo == NULL || pSchema == NULL || numOfCols <= 0");
    return TSDB_CODE_INVALID_PARA;
  }

  // Preserve the current schema until both replacement arrays are ready.
  TAOS_FIELD_E* pFields = taosMemoryCalloc(numOfCols, sizeof(TAOS_FIELD_E));
  if (NULL == pFields) return terrno;
  TAOS_FIELD* pUserFields = taosMemoryCalloc(numOfCols, sizeof(TAOS_FIELD));
  if (NULL == pUserFields) {
    int32_t code = terrno;
    taosMemoryFree(pFields);
    return code;
  }

  for (int32_t i = 0; i < numOfCols; ++i) {
    pFields[i].type = pSchema[i].type;

    pUserFields[i].type = pSchema[i].type;
    // userFields must convert to type bytes, no matter isStmt or not
    pUserFields[i].bytes = calcTypeBytesFromSchemaBytes(pSchema[i].type, pSchema[i].bytes, false);
    pFields[i].bytes = calcTypeBytesFromSchemaBytes(pSchema[i].type, pSchema[i].bytes, isStmt);
    if (pSchema[i].type == TSDB_DATA_TYPE_TIMESTAMP && pExtSchema && pExtSchema[i].typeMod != 0) {
      pFields[i].precision = (uint8_t)(pExtSchema[i].typeMod);
    } else if (IS_DECIMAL_TYPE(pSchema[i].type) && pExtSchema) {
      decimalFromTypeMod(pExtSchema[i].typeMod, &pFields[i].precision, &pFields[i].scale);
    }

    tstrncpy(pFields[i].name, pSchema[i].name, tListLen(pFields[i].name));
    tstrncpy(pUserFields[i].name, pSchema[i].name, tListLen(pUserFields[i].name));
  }
  taosMemoryFree(pResInfo->fields);
  taosMemoryFree(pResInfo->userFields);
  pResInfo->fields = pFields;
  pResInfo->userFields = pUserFields;
  pResInfo->numOfCols = numOfCols;
  pResInfo->hasExtSchema = pExtSchema != NULL;
  return TSDB_CODE_SUCCESS;
}

void setResPrecision(SReqResultInfo* pResInfo, int32_t precision) {
  if (precision != TSDB_TIME_PRECISION_MILLI && precision != TSDB_TIME_PRECISION_MICRO &&
      precision != TSDB_TIME_PRECISION_NANO) {
    return;
  }

  pResInfo->precision = precision;
  // Zero is a valid column precision when extended schema is present.
  if (!pResInfo->hasExtSchema) {
    for (uint32_t i = 0; i < pResInfo->numOfCols; ++i) {
      if (pResInfo->fields[i].type == TSDB_DATA_TYPE_TIMESTAMP) {
        pResInfo->fields[i].precision = (uint8_t)precision;
      }
    }
  }
}

int32_t buildVnodePolicyNodeList(SRequestObj* pRequest, SArray** pNodeList, SArray* pMnodeList, SArray* pDbVgList) {
  SArray* nodeList = taosArrayInit(4, sizeof(SQueryNodeLoad));
  if (NULL == nodeList) {
    return terrno;
  }
  char* policy = (tsQueryPolicy == QUERY_POLICY_VNODE) ? "vnode" : "client";

  int32_t dbNum = taosArrayGetSize(pDbVgList);
  for (int32_t i = 0; i < dbNum; ++i) {
    SArray* pVg = taosArrayGetP(pDbVgList, i);
    if (NULL == pVg) {
      continue;
    }
    int32_t vgNum = taosArrayGetSize(pVg);
    if (vgNum <= 0) {
      continue;
    }

    for (int32_t j = 0; j < vgNum; ++j) {
      SVgroupInfo* pInfo = taosArrayGet(pVg, j);
      if (NULL == pInfo) {
        taosArrayDestroy(nodeList);
        return TSDB_CODE_OUT_OF_RANGE;
      }
      SQueryNodeLoad load = {0};
      load.addr.nodeId = pInfo->vgId;
      load.addr.epSet = pInfo->epSet;

      if (NULL == taosArrayPush(nodeList, &load)) {
        taosArrayDestroy(nodeList);
        return terrno;
      }
    }
  }

  int32_t vnodeNum = taosArrayGetSize(nodeList);
  if (vnodeNum > 0) {
    tscDebug("0x%" PRIx64 " %s policy, use vnode list, num:%d", pRequest->requestId, policy, vnodeNum);
    goto _return;
  }

  int32_t mnodeNum = taosArrayGetSize(pMnodeList);
  if (mnodeNum <= 0) {
    tscDebug("0x%" PRIx64 " %s policy, empty node list", pRequest->requestId, policy);
    goto _return;
  }

  void* pData = taosArrayGet(pMnodeList, 0);
  if (NULL == pData) {
    taosArrayDestroy(nodeList);
    return TSDB_CODE_OUT_OF_RANGE;
  }
  if (NULL == taosArrayAddBatch(nodeList, pData, mnodeNum)) {
    taosArrayDestroy(nodeList);
    return terrno;
  }

  tscDebug("0x%" PRIx64 " %s policy, use mnode list, num:%d", pRequest->requestId, policy, mnodeNum);

_return:

  *pNodeList = nodeList;

  return TSDB_CODE_SUCCESS;
}

int32_t buildQnodePolicyNodeList(SRequestObj* pRequest, SArray** pNodeList, SArray* pMnodeList, SArray* pQnodeList) {
  SArray* nodeList = taosArrayInit(4, sizeof(SQueryNodeLoad));
  if (NULL == nodeList) {
    return terrno;
  }

  int32_t qNodeNum = taosArrayGetSize(pQnodeList);
  if (qNodeNum > 0) {
    void* pData = taosArrayGet(pQnodeList, 0);
    if (NULL == pData) {
      taosArrayDestroy(nodeList);
      return TSDB_CODE_OUT_OF_RANGE;
    }
    if (NULL == taosArrayAddBatch(nodeList, pData, qNodeNum)) {
      taosArrayDestroy(nodeList);
      return terrno;
    }
    tscDebug("0x%" PRIx64 " qnode policy, use qnode list, num:%d", pRequest->requestId, qNodeNum);
    goto _return;
  }

  int32_t mnodeNum = taosArrayGetSize(pMnodeList);
  if (mnodeNum <= 0) {
    tscDebug("0x%" PRIx64 " qnode policy, empty node list", pRequest->requestId);
    goto _return;
  }

  void* pData = taosArrayGet(pMnodeList, 0);
  if (NULL == pData) {
    taosArrayDestroy(nodeList);
    return TSDB_CODE_OUT_OF_RANGE;
  }
  if (NULL == taosArrayAddBatch(nodeList, pData, mnodeNum)) {
    taosArrayDestroy(nodeList);
    return terrno;
  }

  tscDebug("0x%" PRIx64 " qnode policy, use mnode list, num:%d", pRequest->requestId, mnodeNum);

_return:

  *pNodeList = nodeList;

  return TSDB_CODE_SUCCESS;
}

void freeVgList(void* list) {
  SArray* pList = *(SArray**)list;
  taosArrayDestroy(pList);
}

int32_t buildAsyncExecNodeList(SRequestObj* pRequest, SArray** pNodeList, SArray* pMnodeList, SMetaData* pResultMeta,
                               SQueryPlan* pDag) {
  SArray* pDbVgList = NULL;
  SArray* pQnodeList = NULL;
  FDelete fp = NULL;
  int32_t code = 0;

  // FH-11: For *pure* federated queries (hasFederatedScan && !hasScan), override VNODE/CLIENT
  // policy to HYBRID so that qnodes (External Connector hosts) are included in nodeList.
  // Mixed local+federated queries (hasScan=true) keep the original VNODE policy: both the
  // local TableScan and the FederatedScan sub-plan are routed to the same vnode.
  int32_t effectivePolicy = tsQueryPolicy;
  if (pDag != NULL && pDag->hasFederatedScan && !pDag->hasScan &&
      (tsQueryPolicy == QUERY_POLICY_VNODE || tsQueryPolicy == QUERY_POLICY_CLIENT)) {
    effectivePolicy = QUERY_POLICY_HYBRID;
    tscDebug("req:0x%" PRIx64 " pure-federated query detected, override async policy %d -> HYBRID, QID:0x%" PRIx64,
             pRequest->requestId, tsQueryPolicy, pRequest->requestId);
  }

  switch (effectivePolicy) {
    case QUERY_POLICY_VNODE:
    case QUERY_POLICY_CLIENT: {
      if (pResultMeta) {
        pDbVgList = taosArrayInit(4, POINTER_BYTES);
        if (NULL == pDbVgList) {
          code = terrno;
          goto _return;
        }
        int32_t dbNum = taosArrayGetSize(pResultMeta->pDbVgroup);
        for (int32_t i = 0; i < dbNum; ++i) {
          SMetaRes* pRes = taosArrayGet(pResultMeta->pDbVgroup, i);
          if (pRes->code || NULL == pRes->pRes) {
            continue;
          }

          if (NULL == taosArrayPush(pDbVgList, &pRes->pRes)) {
            code = terrno;
            goto _return;
          }
        }
      } else {
        fp = freeVgList;

        int32_t dbNum = taosArrayGetSize(pRequest->dbList);
        if (dbNum > 0) {
          SCatalog*     pCtg = NULL;
          SAppInstInfo* pInst = pRequest->pTscObj->pAppInfo;
          code = catalogGetHandle(pInst->clusterId, &pCtg);
          if (code != TSDB_CODE_SUCCESS) {
            goto _return;
          }

          pDbVgList = taosArrayInit(dbNum, POINTER_BYTES);
          if (NULL == pDbVgList) {
            code = terrno;
            goto _return;
          }
          SArray* pVgList = NULL;
          for (int32_t i = 0; i < dbNum; ++i) {
            char*            dbFName = taosArrayGet(pRequest->dbList, i);
            SRequestConnInfo conn = {.pTrans = pInst->pTransporter,
                                     .requestId = pRequest->requestId,
                                     .requestObjRefId = pRequest->self,
                                     .mgmtEps = getEpSet_s(&pInst->mgmtEp)};

            // catalogGetDBVgList will handle dbFName == null.
            code = catalogGetDBVgList(pCtg, &conn, dbFName, &pVgList);
            if (code) {
              goto _return;
            }

            if (NULL == taosArrayPush(pDbVgList, &pVgList)) {
              code = terrno;
              goto _return;
            }
          }
        }
      }

      code = buildVnodePolicyNodeList(pRequest, pNodeList, pMnodeList, pDbVgList);
      break;
    }
    case QUERY_POLICY_HYBRID:
    case QUERY_POLICY_QNODE: {
      if (pResultMeta && taosArrayGetSize(pResultMeta->pQnodeList) > 0) {
        SMetaRes* pRes = taosArrayGet(pResultMeta->pQnodeList, 0);
        if (pRes->code) {
          pQnodeList = NULL;
        } else {
          pQnodeList = taosArrayDup((SArray*)pRes->pRes, NULL);
          if (NULL == pQnodeList) {
            code = terrno ? terrno : TSDB_CODE_OUT_OF_MEMORY;
            goto _return;
          }
        }
      } else {
        SAppInstInfo* pInst = pRequest->pTscObj->pAppInfo;
        TSC_ERR_JRET(taosThreadMutexLock(&pInst->qnodeMutex));
        if (pInst->pQnodeList) {
          pQnodeList = taosArrayDup(pInst->pQnodeList, NULL);
          if (NULL == pQnodeList) {
            code = terrno ? terrno : TSDB_CODE_OUT_OF_MEMORY;
            goto _return;
          }
        }
        TSC_ERR_JRET(taosThreadMutexUnlock(&pInst->qnodeMutex));
      }

      // FH-11: Pure federated queries REQUIRE qnode  -  reject mnode fallback
      int64_t qnodeNum = (NULL != pQnodeList) ? taosArrayGetSize(pQnodeList) : 0;
      if (pDag != NULL && pDag->hasFederatedScan && !pDag->hasScan && qnodeNum == 0) {
        TSC_ERR_JRET(syncQnodeListIfEmpty(pRequest, &pQnodeList));
        qnodeNum = (NULL != pQnodeList) ? taosArrayGetSize(pQnodeList) : 0;
      }

      if (pDag != NULL && pDag->hasFederatedScan && !pDag->hasScan && qnodeNum == 0) {
        tscError("req:0x%" PRIx64 " pure-federated query requires qnode but none deployed, "
                 "run 'CREATE QNODE ON DNODE <id>' first, QID:0x%" PRIx64,
                 pRequest->requestId, pRequest->requestId);
        code = TSDB_CODE_QNODE_NOT_FOUND;
        goto _return;
      }

      code = buildQnodePolicyNodeList(pRequest, pNodeList, pMnodeList, pQnodeList);
      break;
    }
    default:
      tscError("unknown query policy: %d", tsQueryPolicy);
      return TSDB_CODE_APP_ERROR;
  }

_return:
  taosArrayDestroyEx(pDbVgList, fp);
  taosArrayDestroy(pQnodeList);

  return code;
}

int32_t buildSyncExecNodeList(SRequestObj* pRequest, SArray** pNodeList, SArray* pMnodeList, SQueryPlan* pDag) {
  SArray* pDbVgList = NULL;
  SArray* pQnodeList = NULL;
  int32_t code = 0;

  // FH-11: For *pure* federated queries (hasFederatedScan && !hasScan), override VNODE/CLIENT
  // policy to HYBRID so that qnodes (External Connector hosts) are included in nodeList.
  // Mixed local+federated queries (hasScan=true) keep the original VNODE policy: both the
  // local TableScan and the FederatedScan sub-plan are routed to the same vnode.
  int32_t effectivePolicy = tsQueryPolicy;
  if (pDag != NULL && pDag->hasFederatedScan && !pDag->hasScan &&
      (tsQueryPolicy == QUERY_POLICY_VNODE || tsQueryPolicy == QUERY_POLICY_CLIENT)) {
    effectivePolicy = QUERY_POLICY_HYBRID;
    tscDebug("req:0x%" PRIx64 " pure-federated query detected, override sync policy %d -> HYBRID, QID:0x%" PRIx64,
             pRequest->requestId, tsQueryPolicy, pRequest->requestId);
  }

  switch (effectivePolicy) {
    case QUERY_POLICY_VNODE:
    case QUERY_POLICY_CLIENT: {
      int32_t dbNum = taosArrayGetSize(pRequest->dbList);
      if (dbNum > 0) {
        SCatalog*     pCtg = NULL;
        SAppInstInfo* pInst = pRequest->pTscObj->pAppInfo;
        code = catalogGetHandle(pInst->clusterId, &pCtg);
        if (code != TSDB_CODE_SUCCESS) {
          goto _return;
        }

        pDbVgList = taosArrayInit(dbNum, POINTER_BYTES);
        if (NULL == pDbVgList) {
          code = terrno;
          goto _return;
        }
        SArray* pVgList = NULL;
        for (int32_t i = 0; i < dbNum; ++i) {
          char*            dbFName = taosArrayGet(pRequest->dbList, i);
          SRequestConnInfo conn = {.pTrans = pInst->pTransporter,
                                   .requestId = pRequest->requestId,
                                   .requestObjRefId = pRequest->self,
                                   .mgmtEps = getEpSet_s(&pInst->mgmtEp)};

          // catalogGetDBVgList will handle dbFName == null.
          code = catalogGetDBVgList(pCtg, &conn, dbFName, &pVgList);
          if (code) {
            goto _return;
          }

          if (NULL == taosArrayPush(pDbVgList, &pVgList)) {
            code = terrno;
            goto _return;
          }
        }
      }

      code = buildVnodePolicyNodeList(pRequest, pNodeList, pMnodeList, pDbVgList);
      break;
    }
    case QUERY_POLICY_HYBRID:
    case QUERY_POLICY_QNODE: {
      TSC_ERR_JRET(getQnodeList(pRequest, &pQnodeList));
      int64_t qnodeNum = (NULL != pQnodeList) ? taosArrayGetSize(pQnodeList) : 0;

      // FH-11: Pure federated queries REQUIRE qnode  -  reject mnode fallback
      if (pDag != NULL && pDag->hasFederatedScan && !pDag->hasScan && qnodeNum == 0) {
        TSC_ERR_JRET(syncQnodeListIfEmpty(pRequest, &pQnodeList));
        qnodeNum = (NULL != pQnodeList) ? taosArrayGetSize(pQnodeList) : 0;
      }

      if (pDag != NULL && pDag->hasFederatedScan && !pDag->hasScan && qnodeNum == 0) {
        tscError("req:0x%" PRIx64 " pure-federated query requires qnode but none deployed, "
                 "run 'CREATE QNODE ON DNODE <id>' first, QID:0x%" PRIx64,
                 pRequest->requestId, pRequest->requestId);
        code = TSDB_CODE_QNODE_NOT_FOUND;
        goto _return;
      }

      code = buildQnodePolicyNodeList(pRequest, pNodeList, pMnodeList, pQnodeList);
      break;
    }
    default:
      tscError("unknown query policy: %d", tsQueryPolicy);
      return TSDB_CODE_APP_ERROR;
  }

_return:

  taosArrayDestroyEx(pDbVgList, freeVgList);
  taosArrayDestroy(pQnodeList);

  return code;
}

static bool queryPlanHasCorrelationTemplates(const SQueryPlan* pPlan) {
  if (NULL == pPlan) {
    return false;
  }
  if (LIST_LENGTH(pPlan->pCorrelationTemplates) > 0) {
    return true;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pPlan->pChildren) {
    if (queryPlanHasCorrelationTemplates((const SQueryPlan*)pChild)) {
      return true;
    }
  }
  return false;
}

static SCorrelationExecution initCorrelationExecution(const SRequestObj* pRequest, const SQueryPlan* pDag) {
  SCorrelationExecution correlation = {0};
  if (!queryPlanHasCorrelationTemplates(pDag)) {
    return correlation;
  }

  correlation.rootExecutionId = (uint64_t)tGenIdPI64();
  correlation.rootQueryId = pRequest->requestId;
  correlation.rootClientId = pRequest->pTscObj->connId;
  correlation.executionGeneration = pRequest->retry + 1;
  correlation.cqMode = pRequest->cqExec != NULL ? CQ_QUERY_MODE_DISPATCH : CQ_QUERY_MODE_NONE;
  correlation.cqVersion = pRequest->cqExec != NULL ? CQ_PROTOCOL_VERSION : 0;

  const char* pUser = NULL != pRequest->effectiveUser ? pRequest->effectiveUser : pRequest->pTscObj->user;
  const char* pDb = NULL != pRequest->pDb ? pRequest->pDb : pRequest->pTscObj->db;
  const char* pCharset = taosConvCharset(pRequest->pTscObj->optionInfo.charsetCxt);
  tstrncpy(correlation.user, pUser, sizeof(correlation.user));
  tstrncpy(correlation.dbFName, pDb, sizeof(correlation.dbFName));
  tstrncpy(correlation.timezoneName, pRequest->pTscObj->optionInfo.timezoneName,
           sizeof(correlation.timezoneName));
  tstrncpy(correlation.charsetName, pCharset, sizeof(correlation.charsetName));
  return correlation;
}

int32_t scheduleQuery(SRequestObj* pRequest, SQueryPlan* pDag, SArray* pNodeList) {
  void* pTransporter = pRequest->pTscObj->pAppInfo->pTransporter;

  SExecResult      res = {0};
  SRequestConnInfo conn = {.pTrans = pRequest->pTscObj->pAppInfo->pTransporter,
                           .requestId = pRequest->requestId,
                           .requestObjRefId = pRequest->self};
  // FH-11: CLIENT policy + federated scan must execute on server (Connector runs server-side)
  bool localReq = (tsQueryPolicy == QUERY_POLICY_CLIENT) &&
                  !(pDag != NULL && pDag->hasFederatedScan);
  SSchedulerReq    req = {
         .syncReq = true,
         .localReq = localReq,
         .pConn = &conn,
         .pNodeList = pNodeList,
         .pDag = pDag,
         .sql = pRequest->sqlstr,
         .startTs = pRequest->metric.start,
         .execFp = NULL,
         .cbParam = NULL,
         .fetchWindow = tscPrefetchWindowSize(),
         .chkKillFp = chkRequestKilled,
         .chkKillParam = (void*)pRequest->self,
         .pExecRes = &res,
         .source = pRequest->source,
         .secureDelete = pRequest->secureDelete,
         .cqMode = pRequest->cqExec != NULL ? CQ_QUERY_MODE_DISPATCH : CQ_QUERY_MODE_NONE,
         .cqVersion = pRequest->cqExec != NULL ? CQ_PROTOCOL_VERSION : 0,
         .pWorkerCb = getTaskPoolWorkerCb(),
         .firstDayOfWeek = pRequest->pTscObj->optionInfo.firstDayOfWeek,
         .txnId = pRequest->txnId,
         .correlation = initCorrelationExecution(pRequest, pDag),
  };

  if (getenv("TSDB_FETCH_LAT") != NULL) {
    fprintf(stderr, "SEXEC0 ts=%lld\n", (long long)taosGetTimestampUs());
  }
  int32_t code = schedulerExecJob(&req, &pRequest->body.queryJob);
  if (getenv("TSDB_FETCH_LAT") != NULL) {
    fprintf(stderr, "SEXEC1 ts=%lld code=%d\n", (long long)taosGetTimestampUs(), code);
  }
  pRequest->execDispatched |= res.execDispatched;

  destroyQueryExecRes(&pRequest->body.resInfo.execRes);
  (void)memcpy(&pRequest->body.resInfo.execRes, &res, sizeof(res));

  if (code != TSDB_CODE_SUCCESS) {
    schedulerFreeJob(&pRequest->body.queryJob, 0);

    pRequest->code = code;
    terrno = code;
    return pRequest->code;
  }

  // Only reconcile the DDL budget when the statement itself succeeded, mirroring the
  // async path (schedulerExecCb): a failed statement's numTouchedObjects is not
  // trustworthy (the vnode may have assigned it before the lock/track loop failed),
  // so charging it here would diverge from the async behavior and skew txnDdlCount.
  if (res.code == TSDB_CODE_SUCCESS) {
    tscChargeTouchedObjects(pRequest, &res);
  }

  if (TDMT_VND_SUBMIT == pRequest->type || TDMT_VND_DELETE == pRequest->type ||
      TDMT_VND_CREATE_TABLE == pRequest->type) {
    pRequest->body.resInfo.numOfRows = res.numOfRows;
    if (TDMT_VND_SUBMIT == pRequest->type) {
      STscObj*            pTscObj = pRequest->pTscObj;
      SAppClusterSummary* pActivity = &pTscObj->pAppInfo->summary;
      (void)atomic_add_fetch_64((int64_t*)&pActivity->numOfInsertRows, res.numOfRows);
    }

    schedulerFreeJob(&pRequest->body.queryJob, 0);
  }

  pRequest->code = res.code;
  terrno = res.code;
  return pRequest->code;
}

int32_t handleSubmitExecRes(SRequestObj* pRequest, void* res, SCatalog* pCatalog, SEpSet* epset) {
  SArray*      pArray = NULL;
  SSubmitRsp2* pRsp = (SSubmitRsp2*)res;
  if (NULL == pRsp->aCreateTbRsp) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t tbNum = taosArrayGetSize(pRsp->aCreateTbRsp);
  for (int32_t i = 0; i < tbNum; ++i) {
    SVCreateTbRsp* pTbRsp = (SVCreateTbRsp*)taosArrayGet(pRsp->aCreateTbRsp, i);
    if (pTbRsp->pMeta) {
      TSC_ERR_RET(handleCreateTbExecRes(pTbRsp->pMeta, pCatalog));
    }
  }

  return TSDB_CODE_SUCCESS;
}

int32_t handleQueryExecRes(SRequestObj* pRequest, void* res, SCatalog* pCatalog, SEpSet* epset) {
  int32_t code = 0;
  SArray* pArray = NULL;
  SArray* pTbArray = (SArray*)res;
  int32_t tbNum = taosArrayGetSize(pTbArray);
  if (tbNum <= 0) {
    return TSDB_CODE_SUCCESS;
  }

  pArray = taosArrayInit(tbNum, sizeof(STbSVersion));
  if (NULL == pArray) {
    return terrno;
  }

  for (int32_t i = 0; i < tbNum; ++i) {
    STbVerInfo* tbInfo = taosArrayGet(pTbArray, i);
    if (NULL == tbInfo) {
      code = terrno;
      goto _return;
    }
    STbSVersion tbSver = {
        .tbFName = tbInfo->tbFName, .sver = tbInfo->sversion, .tver = tbInfo->tversion, .rver = tbInfo->rversion};
    if (NULL == taosArrayPush(pArray, &tbSver)) {
      code = terrno;
      goto _return;
    }
  }

  SRequestConnInfo conn = {.pTrans = pRequest->pTscObj->pAppInfo->pTransporter,
                           .requestId = pRequest->requestId,
                           .requestObjRefId = pRequest->self,
                           .mgmtEps = *epset};

  code = catalogChkTbMetaVersion(pCatalog, &conn, pArray);

_return:

  taosArrayDestroy(pArray);
  return code;
}

int32_t handleAlterTbExecRes(void* res, SCatalog* pCatalog) {
  return catalogUpdateTableMeta(pCatalog, (STableMetaRsp*)res);
}

int32_t handleCreateTbExecRes(void* res, SCatalog* pCatalog) {
  return catalogAsyncUpdateTableMeta(pCatalog, (STableMetaRsp*)res);
}

// Whether txn-local state may still be written on behalf of a statement of txn `txnId`. Caller holds
// pTscObj->mutex. A statement's response can arrive after its txn ended (COMMIT / ROLLBACK cleared the txn-local
// hashes, which live on for the connection) or even after the next txn began: writing then would leave an entry of
// a finished txn behind, which the next txn would take for its own. Such a late write is dropped.
static bool tscTxnLocalWritable(const STscObj* pTscObj, txn_id_t txnId, const char* what) {
  if (txnId > 0 && pTscObj->txnId == txnId) return true;
  tscWarn("conn:0x%" PRIx64 ", txn:%" PRId64 " is no longer the connection's txn (now %" PRId64 "), drop late %s",
          pTscObj->id, (int64_t)txnId, (int64_t)pTscObj->txnId, what);
  return false;
}

// Upsert a pre-built STableMeta into pTxnTableMeta on behalf of a statement of txn `txnId`.
// On success, ownership of pTableMeta is transferred to the hash; that includes a late write for a txn that is no
// longer the connection's one, which is dropped (pTableMeta freed here, see tscTxnLocalWritable).
// On failure, caller must free pTableMeta.
int32_t tscTxnUpsertTableMeta(STscObj* pTscObj, txn_id_t txnId, const char* fullName, STableMeta* pTableMeta,
                              const char* opName) {
  int32_t code = 0;
  (void)taosThreadMutexLock(&pTscObj->mutex);
  if (!tscTxnLocalWritable(pTscObj, txnId, opName)) {
    (void)taosThreadMutexUnlock(&pTscObj->mutex);
    taosMemoryFree(pTableMeta);
    return TSDB_CODE_SUCCESS;
  }
  if (pTscObj->pTxnTableMeta == NULL) {
    pTscObj->pTxnTableMeta = taosHashInit(16, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_ENTRY_LOCK);
  }
  if (pTscObj->pTxnTableMeta == NULL) {
    code = terrno != 0 ? terrno : TSDB_CODE_OUT_OF_MEMORY;
    (void)taosThreadMutexUnlock(&pTscObj->mutex);
    return code;
  }
  STableMeta** ppOld = (STableMeta**)taosHashGet(pTscObj->pTxnTableMeta, fullName, strlen(fullName));
  if (ppOld && *ppOld) {
    taosMemoryFreeClear(*ppOld);
  }
  code = taosHashPut(pTscObj->pTxnTableMeta, fullName, strlen(fullName), &pTableMeta, sizeof(STableMeta*));
  if (code == 0) {
    tscDebug("conn:0x%" PRIx64 ", txn:%" PRIu64 " %s meta for %s", pTscObj->id, pTscObj->txnId, opName, fullName);
  }
  (void)taosThreadMutexUnlock(&pTscObj->mutex);
  return code;
}

// Record stb suid -> full name in pTxnSuidMap (created on demand). Lets the txn tell which child tables follow
// a super table it touched: used to detect a dropped parent and to keep txn-modified meta out of the shared cache.
static int32_t tscTxnPutStbSuid(STscObj* pTscObj, txn_id_t txnId, uint64_t suid, const char* stbFullName) {
  int32_t code = TSDB_CODE_SUCCESS;
  char    value[TSDB_TABLE_FNAME_LEN] = {0};
  tstrncpy(value, stbFullName, sizeof(value));

  (void)taosThreadMutexLock(&pTscObj->mutex);
  if (!tscTxnLocalWritable(pTscObj, txnId, "stb suid")) {
    (void)taosThreadMutexUnlock(&pTscObj->mutex);
    return TSDB_CODE_SUCCESS;
  }
  if (pTscObj->pTxnSuidMap == NULL) {
    pTscObj->pTxnSuidMap = taosHashInit(16, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), true, HASH_ENTRY_LOCK);
  }
  if (pTscObj->pTxnSuidMap == NULL) {
    code = terrno != 0 ? terrno : TSDB_CODE_OUT_OF_MEMORY;
    tscError("txn: failed to alloc pTxnSuidMap, code:0x%x", code);
  } else {
    code = taosHashPut(pTscObj->pTxnSuidMap, &suid, sizeof(uint64_t), value, TSDB_TABLE_FNAME_LEN);
    if (code != 0) {
      tscError("txn: failed to track suid:%" PRIu64 " in pTxnSuidMap, code:0x%x", suid, code);
    }
  }
  (void)taosThreadMutexUnlock(&pTscObj->mutex);
  return code;
}

// Record STB's suid  ->  fullName in pTxnSuidMap so that subsequent queries against child
// tables can detect the parent STB was dropped in this txn.
int32_t tscTxnRecordDroppedStbSuid(STscObj* pTscObj, txn_id_t txnId, const SName* pStbName) {
  SCatalog* pCatalog = NULL;
  int32_t   code = catalogGetHandle(pTscObj->pAppInfo->clusterId, &pCatalog);
  if (code != 0) return code;

  STableMeta* pStbMeta = NULL;
  (void)catalogGetCachedSTableMeta(pCatalog, pStbName, &pStbMeta);
  if (pStbMeta == NULL) {
    // Might not be in cache; try non-STB cache path
    (void)catalogGetCachedTableMeta(pCatalog, pStbName, &pStbMeta);
  }
  if (pStbMeta == NULL) return TSDB_CODE_SUCCESS;  // not in cache, nothing to record

  uint64_t suid = (pStbMeta->tableType == TSDB_SUPER_TABLE) ? pStbMeta->uid : pStbMeta->suid;
  taosMemoryFree(pStbMeta);
  if (suid == 0) return TSDB_CODE_SUCCESS;

  char stbFullName[TSDB_TABLE_FNAME_LEN];
  int32_t nameCode = tNameExtractFullName(pStbName, stbFullName);
  if (nameCode != 0) return nameCode;

  return tscTxnPutStbSuid(pTscObj, txnId, suid, stbFullName);
}

// Decode STableMetaRsp into STableMeta and upsert into pTxnTableMeta.
// Handles the full lifecycle: decode  ->  fullName  ->  upsert  ->  log.
int32_t tscTxnCacheMetaFromRsp(STscObj* pTscObj, txn_id_t txnId, STableMetaRsp* pMetaRsp, const char* opName) {
  if (pMetaRsp == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  STableMeta* pTableMeta = NULL;
  bool        isStb = (pMetaRsp->tableType == TSDB_SUPER_TABLE);
  int32_t     code = queryCreateTableMetaFromMsg(pMetaRsp, isStb, &pTableMeta);
  if (code != 0 || pTableMeta == NULL) {
    return code;
  }
  char fullName[TSDB_TABLE_FNAME_LEN];
  snprintf(fullName, sizeof(fullName), "%s.%s", pMetaRsp->dbFName, pMetaRsp->tbName);
  uint64_t stbSuid = isStb ? (uint64_t)pTableMeta->uid : 0;
  code = tscTxnUpsertTableMeta(pTscObj, txnId, fullName, pTableMeta, opName);
  if (code != 0) {
    taosMemoryFree(pTableMeta);
    return code;
  }
  if (stbSuid != 0) {
    // A super table with txn-local meta (ALTER/CREATE in this txn): record suid -> fullName so that
    // child tables, whose schema follows the STB, can be resolved against this txn's version
    // instead of the shared (committed) catalog cache. pTableMeta is owned by the hash now.
    code = tscTxnPutStbSuid(pTscObj, txnId, stbSuid, fullName);
  }
  return code;
}

// Cache a VNode CREATE TABLE response into pTxnTableMeta.
// Handles CTB compact stubs (with pTxnSuidMap population) and normal/virtual tables.
int32_t tscTxnCacheCreateTbMeta(STscObj* pTscObj, txn_id_t txnId, STableMetaRsp* pMetaRsp) {
  int32_t     code = 0;
  STableMeta* pTableMeta = NULL;

  if(pMetaRsp == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  if (pMetaRsp->tableType == TSDB_CHILD_TABLE) {
    // Compact CTB stub: store only the SCTableMeta-sized header (no schema copy).
    // tableInfo.numOfColumns == 0 signals "compact stub" to the parser.
    // Full schema is assembled on demand in getTargetMetaImpl via pTxnSuidMap.
    pTableMeta = (STableMeta*)taosMemoryCalloc(1, sizeof(STableMeta));
    if (pTableMeta == NULL) {
      return terrno != 0 ? terrno : TSDB_CODE_OUT_OF_MEMORY;
    }
    pTableMeta->uid = pMetaRsp->tuid;
    pTableMeta->suid = pMetaRsp->suid;
    pTableMeta->vgId = pMetaRsp->vgId;
    pTableMeta->tableType = TSDB_CHILD_TABLE;

    // Populate suid  ->  stbFullName reverse map for on-demand schema assembly.
    // Multiple CTBs with the same suid overwrite with the same value  -  idempotent.
    char stbFullName[TSDB_TABLE_FNAME_LEN];
    (void)snprintf(stbFullName, sizeof(stbFullName), "%s.%s", pMetaRsp->dbFName, pMetaRsp->stbName);
    (void)taosThreadMutexLock(&pTscObj->mutex);
    if (!tscTxnLocalWritable(pTscObj, txnId, "child table meta")) {
      (void)taosThreadMutexUnlock(&pTscObj->mutex);
      taosMemoryFree(pTableMeta);
      return TSDB_CODE_SUCCESS;
    }
    if (pTscObj->pTxnSuidMap == NULL) {
      pTscObj->pTxnSuidMap =
          taosHashInit(16, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), true, HASH_ENTRY_LOCK);
    }
    if (pTscObj->pTxnSuidMap == NULL) {
      taosMemoryFree(pTableMeta);
      (void)taosThreadMutexUnlock(&pTscObj->mutex);
      return terrno != 0 ? terrno : TSDB_CODE_OUT_OF_MEMORY;
    }
    code = taosHashPut(pTscObj->pTxnSuidMap, &pMetaRsp->suid, sizeof(uint64_t), stbFullName, TSDB_TABLE_FNAME_LEN);
    if (code != 0) {
      taosMemoryFree(pTableMeta);
      (void)taosThreadMutexUnlock(&pTscObj->mutex);
      return code;
    }
    (void)taosThreadMutexUnlock(&pTscObj->mutex);
  } else {
    // For TSDB_NORMAL_TABLE, TSDB_VIRTUAL_CHILD_TABLE, TSDB_VIRTUAL_NORMAL_TABLE:
    // the VNode response carries full schema, so build directly from the message.
    bool isStb = (pMetaRsp->tableType == TSDB_SUPER_TABLE);
    code = queryCreateTableMetaFromMsg(pMetaRsp, isStb, &pTableMeta);
    if (code != 0) return code;
  }

  if (pTableMeta != NULL) {
    char fullName[TSDB_TABLE_FNAME_LEN];
    snprintf(fullName, sizeof(fullName), "%s.%s", pMetaRsp->dbFName, pMetaRsp->tbName);
    code = tscTxnUpsertTableMeta(pTscObj, txnId, fullName, pTableMeta, "cached");
    if (code != 0) {
      taosMemoryFree(pTableMeta);
      return code;
    }
  }
  return 0;
}

int32_t handleQueryExecRsp(SRequestObj* pRequest) {
  if (NULL == pRequest->body.resInfo.execRes.res) {
    return pRequest->code;
  }

  SCatalog*     pCatalog = NULL;
  SAppInstInfo* pAppInfo = getAppInfo(pRequest);

  int32_t code = catalogGetHandle(pAppInfo->clusterId, &pCatalog);
  if (code) {
    return code;
  }

  SEpSet       epset = getEpSet_s(&pAppInfo->mgmtEp);
  SExecResult* pRes = &pRequest->body.resInfo.execRes;
  STscObj*     pTscObj = pRequest->pTscObj;

  switch (pRes->msgType) {
    case TDMT_VND_ALTER_TABLE:
    case TDMT_MND_ALTER_STB: {
      // Batch meta txn: skip global catalog update during txn to prevent
      // cross-session pollution. Only populate per-connection pTxnTableMeta.
      if (pRequest->txnId == 0) {
        code = handleAlterTbExecRes(pRes->res, pCatalog);
        // ALTER ... ADD/DROP BASE ON flips the parents' hasInheritors. The create/alter response
        // carries the altered table's meta (so the generic RM_TBLMETA path is skipped), so invalidate
        // the recorded parent stables here explicitly. Best-effort: a failure only leaves a stale
        // parent meta entry that is re-fetched on next use, so log it rather than failing the alter.
        if (TSDB_CODE_SUCCESS == code && NULL != pRequest->targetTableList) {
          int32_t rmCode = removeMeta(pRequest->pTscObj, pRequest->targetTableList, false);
          if (rmCode != TSDB_CODE_SUCCESS) {
            tscWarn("QID:0x%" PRIx64 ", failed to invalidate target table meta after alter, error:%s",
                    pRequest->requestId, tstrerror(rmCode));
          }
        }
      } else if (pRequest->txnId > 0) {
        if (pRes->res != NULL) {
          STableMetaRsp* pMetaRsp = (STableMetaRsp*)pRes->res;
          if (pRes->msgType == TDMT_VND_ALTER_TABLE) {
            code = tscTxnTrackVgId(pTscObj, pMetaRsp->vgId);
          }
          if (code == 0) {
            code = tscTxnCacheMetaFromRsp(pTscObj, pRequest->txnId, pMetaRsp, "alter");
          }
        }
      } else {
        code = TSDB_CODE_APP_ERROR;
        tscError("conn:0x%" PRIx64 ", invalid txnId:%" PRIu64 " in ALTER TABLE response", pTscObj->id, pRequest->txnId);
      }
      break;
    }
    case TDMT_VND_CREATE_TABLE: {
      SArray* pList = (SArray*)pRes->res;
      int32_t num = taosArrayGetSize(pList);
      for (int32_t i = 0; i < num; ++i) {
        void* res = taosArrayGetP(pList, i);
        if (pRequest->txnId == 0) {
          code = handleCreateTbExecRes(res, pCatalog);
        } else if (pRequest->txnId > 0) {
          code = tscTxnCacheCreateTbMeta(pTscObj, pRequest->txnId, (STableMetaRsp*)res);
        } else {
          code = TSDB_CODE_APP_ERROR;
          tscError("conn:0x%" PRIx64 ", invalid txnId:%" PRIu64 " in CREATE TABLE response", pTscObj->id,
                   pRequest->txnId);
        }
      }
      break;
    }
    case TDMT_MND_CREATE_STB: {
      // Batch meta txn: skip global catalog cache update during txn to prevent
      // cross-session pollution. Only populate per-connection pTxnTableMeta.
      if (pRequest->txnId == 0) {
        code = handleCreateTbExecRes(pRes->res, pCatalog);
        // CREATE STABLE ... BASE ON sets hasInheritors on its parents. As above, the response carries
        // the new child's meta so the generic RM_TBLMETA path is skipped; invalidate parents here.
        // Best-effort: log on failure rather than failing the (succeeded) create.
        if (TSDB_CODE_SUCCESS == code && NULL != pRequest->targetTableList) {
          int32_t rmCode = removeMeta(pRequest->pTscObj, pRequest->targetTableList, false);
          if (rmCode != TSDB_CODE_SUCCESS) {
            tscWarn("QID:0x%" PRIx64 ", failed to invalidate target table meta after create, error:%s",
                    pRequest->requestId, tstrerror(rmCode));
          }
        }
      } else if (pRequest->txnId > 0) {
        code = tscTxnCacheMetaFromRsp(pTscObj, pRequest->txnId, (STableMetaRsp*)pRes->res, "cached STB");
      } else {
        code = TSDB_CODE_APP_ERROR;
        tscError("conn:0x%" PRIx64 ", invalid txnId:%" PRIu64 " in CREATE STABLE response", pTscObj->id,
                 pRequest->txnId);
      }
      break;
    }
    case TDMT_VND_SUBMIT: {
      (void)atomic_add_fetch_64((int64_t*)&pAppInfo->summary.insertBytes, pRes->numOfBytes);

      code = handleSubmitExecRes(pRequest, pRes->res, pCatalog, &epset);
      break;
    }
    case TDMT_SCH_QUERY:
    case TDMT_SCH_MERGE_QUERY: {
      code = handleQueryExecRes(pRequest, pRes->res, pCatalog, &epset);
      break;
    }
    default:
      tscError("req:0x%" PRIx64 ", invalid exec result for request type:%d, QID:0x%" PRIx64, pRequest->self,
               pRequest->type, pRequest->requestId);
      code = TSDB_CODE_APP_ERROR;
  }

  return code;
}

static bool incompletaFileParsing(SNode* pStmt) {
  return QUERY_NODE_VNODE_MODIFY_STMT != nodeType(pStmt) ? false : ((SVnodeModifyOpStmt*)pStmt)->fileProcessing;
}

void continuePostSubQuery(SRequestObj* pRequest, SSDataBlock* pBlock) {
  SSqlCallbackWrapper* pWrapper = pRequest->pWrapper;

  int32_t code = nodesAcquireAllocator(pWrapper->pParseCtx->allocatorId);
  if (TSDB_CODE_SUCCESS == code) {
    int64_t analyseStart = taosGetTimestampUs();
    code = qContinueParsePostQuery(pWrapper->pParseCtx, pRequest->pQuery, pBlock);
    pRequest->metric.analyseCostUs += taosGetTimestampUs() - analyseStart;
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = qContinuePlanPostQuery(pRequest->pPostPlan);
  }

  code = nodesReleaseAllocator(pWrapper->pParseCtx->allocatorId);
  handleQueryAnslyseRes(pWrapper, NULL, code);
}

void returnToUser(SRequestObj* pRequest) {
  if (pRequest->relation.userRefId == pRequest->self || 0 == pRequest->relation.userRefId) {
    // return to client
    doRequestCallback(pRequest, pRequest->code);
    return;
  }

  SRequestObj* pUserReq = acquireRequest(pRequest->relation.userRefId);
  if (pUserReq) {
    pUserReq->code = pRequest->code;
    if (pUserReq->msgBuf != NULL && pUserReq->msgBufLen > 0 && pRequest->msgBuf != NULL && pRequest->msgBuf[0] != '\0') {
      tstrncpy(pUserReq->msgBuf, pRequest->msgBuf, pUserReq->msgBufLen);
    }
    // return to client
    doRequestCallback(pUserReq, pUserReq->code);
    (void)releaseRequest(pRequest->relation.userRefId);
    return;
  } else {
    tscError("req:0x%" PRIx64 ", user ref 0x%" PRIx64 " is not there, QID:0x%" PRIx64, pRequest->self,
             pRequest->relation.userRefId, pRequest->requestId);
  }
}

static int32_t createResultBlock(TAOS_RES* pRes, int32_t numOfRows, SSDataBlock** pBlock) {
  int64_t       lastTs = 0;
  TAOS_FIELD_E* pResFields = taos_fetch_fields_e(pRes);
  int32_t       numOfFields = taos_num_fields(pRes);

  int32_t code = createDataBlock(pBlock);
  if (code) {
    return code;
  }

  for (int32_t i = 0; i < numOfFields; ++i) {
    SColumnInfoData colInfoData = createColumnInfoData(pResFields[i].type, pResFields[i].bytes, i + 1);
    colInfoData.info.precision = pResFields[i].precision;
    colInfoData.info.scale = pResFields[i].scale;
    code = blockDataAppendColInfo(*pBlock, &colInfoData);
    if (TSDB_CODE_SUCCESS != code) {
      blockDataDestroy(*pBlock);
      return code;
    }
  }

  code = blockDataEnsureCapacity(*pBlock, numOfRows);
  if (TSDB_CODE_SUCCESS != code) {
    blockDataDestroy(*pBlock);
    return code;
  }

  for (int32_t i = 0; i < numOfRows; ++i) {
    /* Driver completion thread: use the impl so this internal read does not appear
     * as a user fetch (TS RE014). */
    TAOS_ROW pRow = taos_fetch_row_impl(pRes);

    if (NULL == pRow[0] || NULL == pRow[1] || NULL == pRow[2]) {
      tscError("invalid data from vnode");
      blockDataDestroy(*pBlock);
      return TSDB_CODE_TSC_INTERNAL_ERROR;
    }
    int64_t ts = *(int64_t*)pRow[0];
    if (lastTs < ts) {
      lastTs = ts;
    }

    for (int32_t j = 0; j < numOfFields; ++j) {
      SColumnInfoData* pColInfoData = taosArrayGet((*pBlock)->pDataBlock, j);
      code = colDataSetVal(pColInfoData, i, pRow[j], false);
      if (TSDB_CODE_SUCCESS != code) {
        blockDataDestroy(*pBlock);
        return code;
      }
    }

    tscInfo("[create stream with histroy] lastKey:%" PRId64 " vgId:%d, vgVer:%" PRId64, ts, *(int32_t*)pRow[1],
            *(int64_t*)pRow[2]);
  }

  (*pBlock)->info.window.ekey = lastTs;
  (*pBlock)->info.rows = numOfRows;

  tscInfo("[create stream with histroy] lastKey:%" PRId64 " numOfRows:%d from all vgroups", lastTs, numOfRows);
  return TSDB_CODE_SUCCESS;
}

void postSubQueryFetchCb(void* param, TAOS_RES* res, int32_t rowNum) {
  SRequestObj* pRequest = (SRequestObj*)res;
  if (pRequest->code) {
    returnToUser(pRequest);
    return;
  }

  SSDataBlock* pBlock = NULL;
  pRequest->code = createResultBlock(res, rowNum, &pBlock);
  if (TSDB_CODE_SUCCESS != pRequest->code) {
    tscError("req:0x%" PRIx64 ", create result block failed, QID:0x%" PRIx64 " %s", pRequest->self, pRequest->requestId,
             tstrerror(pRequest->code));
    returnToUser(pRequest);
    return;
  }

  SRequestObj* pNextReq = acquireRequest(pRequest->relation.nextRefId);
  if (pNextReq) {
    continuePostSubQuery(pNextReq, pBlock);
    (void)releaseRequest(pRequest->relation.nextRefId);
  } else {
    tscError("req:0x%" PRIx64 ", next req ref 0x%" PRIx64 " is not there, QID:0x%" PRIx64, pRequest->self,
             pRequest->relation.nextRefId, pRequest->requestId);
  }

  blockDataDestroy(pBlock);
}

void handlePostSubQuery(SSqlCallbackWrapper* pWrapper) {
  SRequestObj* pRequest = pWrapper->pRequest;
  if (TD_RES_QUERY(pRequest)) {
    taosAsyncFetchImpl(pRequest, postSubQueryFetchCb, pWrapper);
    return;
  }

  SRequestObj* pNextReq = acquireRequest(pRequest->relation.nextRefId);
  if (pNextReq) {
    continuePostSubQuery(pNextReq, NULL);
    (void)releaseRequest(pRequest->relation.nextRefId);
  } else {
    tscError("req:0x%" PRIx64 ", next req ref 0x%" PRIx64 " is not there, QID:0x%" PRIx64, pRequest->self,
             pRequest->relation.nextRefId, pRequest->requestId);
  }
}

// Pool-exhaustion retry: async delayed re-execution via client timer.
// Timer handle is created once on first exhaustion; ref ID (not pointer) is
// passed as the timer parameter so the callback can safely acquire the request.
#define EXT_POOL_RETRY_MAX_TIMES 5
#define EXT_POOL_RETRY_DELAY_MS  1000
#define EXT_SOURCE_NOT_FOUND_RETRY_MAX_TIMES 1

static void*        tscExtPoolTimer     = NULL;
static TdThreadOnce tscExtPoolTimerOnce = PTHREAD_ONCE_INIT;

static void tscExtPoolTimerInit(void) {
  tscExtPoolTimer = taosTmrInit(128, 100, 60000, "EXT_POOL_RETRY");
}

static void extPoolRetryTimerCb(void* param, void* tmrId) {
  int64_t      refId    = (int64_t)(intptr_t)param;
  SRequestObj* pRequest = acquireRequest(refId);
  if (NULL == pRequest) {
    return;  // request already freed; nothing to do
  }
  // Reset the general metadata-refresh retry counter so doAsyncQuery does not
  // give up due to that unrelated limit; extPoolRetry guards pool retries.
  pRequest->retry = 0;
  restartAsyncQuery(pRequest, TSDB_CODE_EXT_RESOURCE_EXHAUSTED);
  (void)releaseRequest(refId);
}

static bool extIsPushdownDemoteCode(int32_t code) {
  return code == TSDB_CODE_EXT_PUSHDOWN_DEMOTE_FUNC || code == TSDB_CODE_EXT_PUSHDOWN_DEMOTE_OP ||
         code == TSDB_CODE_EXT_PUSHDOWN_DEMOTE_CLAUSE || code == TSDB_CODE_EXT_PUSHDOWN_DEMOTE_TYPE ||
         code == TSDB_CODE_EXT_PUSHDOWN_DEMOTE_OVERLAY;
}

static bool extExtractHintToken(const char* pMsg, const char* pToken, char* pBuf, int32_t bufLen) {
  if (NULL == pMsg || NULL == pToken || NULL == pBuf || bufLen <= 0) {
    return false;
  }

  pBuf[0] = '\0';
  const char* pPos = taosStrCaseStr(pMsg, pToken);
  if (NULL == pPos) {
    return false;
  }

  pPos += strlen(pToken);
  while (*pPos == ' ' || *pPos == '\'' || *pPos == '"') {
    ++pPos;
  }

  int32_t i = 0;
  while (*pPos != '\0' && *pPos != ',' && *pPos != ']' && !isspace((unsigned char)*pPos) && i < (bufLen - 1)) {
    pBuf[i++] = *pPos++;
  }

  while (i > 0 && (pBuf[i - 1] == '\'' || pBuf[i - 1] == '"')) {
    --i;
  }

  pBuf[i] = '\0';
  return i > 0;
}

static bool extInferClauseFromMsg(const char* pMsg, EExtClauseKind* pClause) {
  if (NULL == pClause) {
    return false;
  }

  *pClause = EXT_CLAUSE_FILTER;
  if (NULL == pMsg || '\0' == pMsg[0]) {
    return true;
  }

  if (NULL != taosStrCaseStr(pMsg, "order by") || NULL != taosStrCaseStr(pMsg, "clause=order")) {
    *pClause = EXT_CLAUSE_ORDER;
    return true;
  }
  if (NULL != taosStrCaseStr(pMsg, "group by") || NULL != taosStrCaseStr(pMsg, "having") ||
      NULL != taosStrCaseStr(pMsg, "clause=agg")) {
    *pClause = EXT_CLAUSE_AGG;
    return true;
  }
  if (NULL != taosStrCaseStr(pMsg, "limit") || NULL != taosStrCaseStr(pMsg, "clause=limit")) {
    *pClause = EXT_CLAUSE_LIMIT;
    return true;
  }
  if (NULL != taosStrCaseStr(pMsg, " join ") || NULL != taosStrCaseStr(pMsg, "clause=join")) {
    *pClause = EXT_CLAUSE_JOIN;
    return true;
  }
  if (NULL != taosStrCaseStr(pMsg, "select") || NULL != taosStrCaseStr(pMsg, "projection") ||
      NULL != taosStrCaseStr(pMsg, "clause=projection")) {
    *pClause = EXT_CLAUSE_PROJECTION;
    return true;
  }

  return true;
}

static bool extBuildDemoteSpecFromDiag(int32_t code, const char* pMsg, const SExtPushdownDiagnostic* pDiag,
                                       SExtCapDemoteSpec* pSpec) {
  if (NULL == pSpec || NULL == pDiag) {
    return false;
  }

  memset(pSpec, 0, sizeof(*pSpec));
  pSpec->reasonCode = (pDiag->reasonCode > 0) ? (uint8_t)pDiag->reasonCode : (uint8_t)EXT_DEMOTE_REASON_REMOTE_UNKNOWN;

  if (EXT_DEMOTE_KIND_NONE != pDiag->suggestedDemoteKind) {
    pSpec->kind = pDiag->suggestedDemoteKind;
  } else {
    return false;
  }

  switch (pSpec->kind) {
    case EXT_DEMOTE_KIND_FUNC: {
      if (pDiag->detail.funcName[0] != '\0') {
        tstrncpy(pSpec->detail.funcName, pDiag->detail.funcName, sizeof(pSpec->detail.funcName));
        return true;
      }
      char funcName[TSDB_FUNC_NAME_LEN] = {0};
      if (!extExtractHintToken(pMsg, "func=", funcName, sizeof(funcName))) {
        return false;
      }
      tstrncpy(pSpec->detail.funcName, funcName, sizeof(pSpec->detail.funcName));
      return true;
    }
    case EXT_DEMOTE_KIND_OP: {
      if (pDiag->detail.opType > 0 && pDiag->detail.opType <= OP_TYPE_ASSIGN) {
        pSpec->detail.opType = pDiag->detail.opType;
        return true;
      }
      char opBuf[32] = {0};
      if (!extExtractHintToken(pMsg, "op=", opBuf, sizeof(opBuf))) {
        return false;
      }
      char* end = NULL;
      int64_t opVal = taosStr2Int64(opBuf, &end, 10);
      if (NULL == end || *end != '\0') {
        return false;
      }
      pSpec->detail.opType = (EOperatorType)opVal;
      return true;
    }
    case EXT_DEMOTE_KIND_CLAUSE: {
      EExtClauseKind clauseKind;
      if (pDiag->detail.clauseKind >= EXT_CLAUSE_FILTER && pDiag->detail.clauseKind < EXT_CLAUSE_MAX) {
        clauseKind = pDiag->detail.clauseKind;
      } else if (!extInferClauseFromMsg(pMsg, &clauseKind)) {
        return false;
      }
      // Only GATE clause values participate in error-based dynamic demote.
      // STATIC values (dialect defaults / manual SQL only) must not be produced
      // by error classification; fall back to unclassified handling instead.
      if (!extClauseIsGate(clauseKind)) {
        return false;
      }
      pSpec->detail.clauseKind = clauseKind;
      return true;
    }
    case EXT_DEMOTE_KIND_TYPE: {
      if (pDiag->detail.tsdbTypeCode > 0) {
        pSpec->detail.tsdbTypeCode = pDiag->detail.tsdbTypeCode;
        return true;
      }
      char typeBuf[32] = {0};
      if (!extExtractHintToken(pMsg, "type=", typeBuf, sizeof(typeBuf))) {
        return false;
      }
      char* end = NULL;
      int64_t typeVal = taosStr2Int64(typeBuf, &end, 10);
      if (NULL == end || *end != '\0' || typeVal < INT8_MIN || typeVal > INT8_MAX) {
        return false;
      }
      pSpec->detail.tsdbTypeCode = (int8_t)typeVal;
      return true;
    }
    default:
      return false;
  }
}

// FILTER-clause runtime demote is too coarse to persist into catalog capability.
// A failed WHERE pushdown can be caused by a query-specific combination such as
// nested subquery SQL fragments, function composition, or connector-side rewrite
// shape; persisting it as "this source no longer supports FILTER" poisons later
// unrelated statements. Keep FILTER demote scoped to the request overlay so the
// current statement can fall back while later statements still re-evaluate full
// pushability from the capability matrix.
static bool extShouldPersistCatalogDemote(const SRequestObj* pRequest, const SExtCapDemoteSpec* pSpec) {
  if (NULL == pSpec || EXT_DEMOTE_KIND_NONE == pSpec->kind) {
    return false;
  }

  if (EXT_DEMOTE_KIND_CLAUSE == pSpec->kind && EXT_CLAUSE_FILTER == pSpec->detail.clauseKind) {
    tscDebug("req:0x%" PRIx64
             ", skip catalog demote for FILTER clause; keep overlay-only to avoid cross-query capability poisoning, "
             "QID:0x%" PRIx64,
             (NULL != pRequest) ? pRequest->self : 0, (NULL != pRequest) ? pRequest->requestId : 0);
    return false;
  }

  return true;
}
// FH-8/9/7: Handle ext source errors returned by Executor/FederatedScan.
// extErrMsg should already have been copied to pRequest->msgBuf before this call.
void handleExtSourceError(SRequestObj* pRequest, int32_t code) {
  // Pool exhaustion: retry even if sourceName not yet stashed (catalog phase).
  if (NEED_CLIENT_RETRY_EXT_POOL_ERROR(code)) {
    if (pRequest->extPoolRetry < EXT_POOL_RETRY_MAX_TIMES) {
      pRequest->extPoolRetry++;
      tscDebug("req:0x%" PRIx64 ", ext pool exhausted (src:'%s'), scheduling retry %u/%d after %dms, QID:0x%" PRIx64,
               pRequest->self, pRequest->extSourceName, pRequest->extPoolRetry, EXT_POOL_RETRY_MAX_TIMES,
               EXT_POOL_RETRY_DELAY_MS, pRequest->requestId);
      (void)taosThreadOnce(&tscExtPoolTimerOnce, tscExtPoolTimerInit);
      if (tscExtPoolTimer != NULL &&
          taosTmrStart(extPoolRetryTimerCb, EXT_POOL_RETRY_DELAY_MS,
                       (void*)(intptr_t)pRequest->self, tscExtPoolTimer) != NULL) {
        return;  // timer scheduled; request will be restarted by callback
      }
      tscWarn("req:0x%" PRIx64 ", taosTmrStart failed for pool retry, returning error to user", pRequest->self);
    } else {
      tscWarn("req:0x%" PRIx64 ", ext pool exhausted max retries (%d) reached, returning error, QID:0x%" PRIx64,
              pRequest->self, EXT_POOL_RETRY_MAX_TIMES, pRequest->requestId);
    }
    returnToUser(pRequest);
    return;
  }

  if (code == TSDB_CODE_EXT_PUSHDOWN_FAILED || code == TSDB_CODE_EXT_SYNTAX_UNSUPPORTED ||
      extIsPushdownDemoteCode(code)) {
    SExtPushdownDiagnostic diag = {0};
    if (pRequest->body.resInfo.execRes.extPushdownDiag != NULL) {
      diag = *pRequest->body.resInfo.execRes.extPushdownDiag;
    }
    if (diag.reasonCode == 0) {
      (void)extClassifyRemoteError(code, NULL, 0, 0, pRequest->msgBuf, &diag);
    }

    if (pRequest->extPushdownAttemptCount < INT32_MAX) {
      pRequest->extPushdownAttemptCount += 1;
    }
    pRequest->extSessionOverlay.attemptCount = pRequest->extPushdownAttemptCount;

    bool              demoted = false;
    SExtCapDemoteSpec spec = {0};
    bool              hasSpec = extBuildDemoteSpecFromDiag(code, pRequest->msgBuf, &diag, &spec);
    bool              preferOverlay = false;

    if (hasSpec) {
      SExtCapDemoteSpec escalated = {0};
      if (extCapOverlayTryEscalateOnRepeat(&pRequest->extSessionOverlay, &spec, &escalated)) {
        spec = escalated;
        preferOverlay = true;
        tscDebug("req:0x%" PRIx64 ", repeated precise demote escalated to clause:%d, attempt:%d, QID:0x%" PRIx64,
                 pRequest->self, spec.detail.clauseKind, pRequest->extPushdownAttemptCount, pRequest->requestId);
      }
    }

    const char* sourceName = pRequest->extSourceName;
    bool allowCatalogDemote = hasSpec && !preferOverlay && EXT_REASON_IS_PRECISE(spec.reasonCode) &&
                              '\0' != sourceName[0] && extShouldPersistCatalogDemote(pRequest, &spec);

    if (hasSpec && !preferOverlay && EXT_REASON_IS_PRECISE(spec.reasonCode) && '\0' != sourceName[0] &&
        !allowCatalogDemote) {
      tscDebug("req:0x%" PRIx64
               ", precise demote kept in overlay only for source:%s kind:%d clause:%d reason:%d, QID:0x%" PRIx64,
               pRequest->self, sourceName, (int32_t)spec.kind,
               (EXT_DEMOTE_KIND_CLAUSE == spec.kind) ? (int32_t)spec.detail.clauseKind : -1,
               (int32_t)spec.reasonCode, pRequest->requestId);
    }

    if (allowCatalogDemote) {
      SCatalog*     pCtg = NULL;
      SAppInstInfo* pInst = pRequest->pTscObj->pAppInfo;
      int32_t       ctgCode = catalogGetHandle(pInst->clusterId, &pCtg);
      if (TSDB_CODE_SUCCESS == ctgCode) {
        int32_t demoteCode = catalogDemoteExtSourceCapability(pCtg, sourceName, &spec);
        if (TSDB_CODE_SUCCESS == demoteCode) {
          demoted = true;
          tscDebug("req:0x%" PRIx64 ", catalog demote applied for source:%s kind:%d attempt:%d, QID:0x%" PRIx64,
                   pRequest->self, sourceName, spec.kind, pRequest->extPushdownAttemptCount, pRequest->requestId);
        } else {
          tscWarn("req:0x%" PRIx64 ", catalog demote failed for source:%s, error:%s, fallback to overlay, QID:0x%" PRIx64,
                  pRequest->self, sourceName, tstrerror(demoteCode), pRequest->requestId);
        }
      } else {
        tscWarn("req:0x%" PRIx64 ", catalogGetHandle failed:%s, fallback to overlay demote, QID:0x%" PRIx64,
                pRequest->self, tstrerror(ctgCode), pRequest->requestId);
      }
    }

    if (!demoted) {
      int32_t overlayCode = TSDB_CODE_SUCCESS;
      if (hasSpec) {
        overlayCode = extCapOverlayDemote(&pRequest->extSessionOverlay, &spec);
      } else {
        // Keep unclassified failures in overlay-only path without forcing a
        // synthetic clause demotion. Coarse baseline fallback is still ensured
        // by EXT_MAX_PUSHDOWN_ATTEMPTS below.
        tscDebug("req:0x%" PRIx64 ", unclassified pushdown diagnostic (reason:%d), no precise demote applied, QID:0x%" PRIx64,
                 pRequest->self, (int32_t)diag.reasonCode, pRequest->requestId);
      }

      if (TSDB_CODE_SUCCESS != overlayCode) {
        tscWarn("req:0x%" PRIx64 ", overlay demote failed:%s, mark coarse fallback, QID:0x%" PRIx64,
                pRequest->self, tstrerror(overlayCode), pRequest->requestId);
        extCapOverlayMarkAllCoarse(&pRequest->extSessionOverlay,
                                   (uint8_t)((diag.reasonCode > 0) ? diag.reasonCode
                                                                   : EXT_DEMOTE_REASON_REMOTE_UNKNOWN));
      }
    }

    if (pRequest->extPushdownAttemptCount >= EXT_MAX_PUSHDOWN_ATTEMPTS) {
      extCapOverlayMarkAllCoarse(&pRequest->extSessionOverlay, EXT_DEMOTE_REASON_RETRY_ESCALATION);

      // The budget is spent and the all-coarse baseline plan (no expression
      // pushdown) has already run once, yet the remote source keeps failing
      // with the same error: this failure sits inside the remote object itself
      // (e.g. a view whose CAST fails on a row value), so no further demote can
      // change the statement.  Restarting again would loop forever - surface
      // the error to the user instead (DS 5.3.10).
      if (pRequest->extPushdownAttemptCount > EXT_MAX_PUSHDOWN_ATTEMPTS) {
        tscWarn("req:0x%" PRIx64
                ", ext pushdown demote budget exhausted after %d attempts for source:'%s', "
                "surfacing remote error, QID:0x%" PRIx64,
                pRequest->self, pRequest->extPushdownAttemptCount, pRequest->extSourceName,
                pRequest->requestId);
        pRequest->code = TSDB_CODE_EXT_REMOTE_INTERNAL;
        returnToUser(pRequest);
        return;
      }
    }

    restartAsyncQuery(pRequest, code);
    return;
  }
  const char* sourceName = pRequest->extSourceName;
  if ('\0' == sourceName[0]) {
    // No ext source context stashed  -  just return to user.
    returnToUser(pRequest);
    return;
  }

  SCatalog*     pCtg    = NULL;
  SAppInstInfo* pInst   = pRequest->pTscObj->pAppInfo;
  int32_t       ctgCode = catalogGetHandle(pInst->clusterId, &pCtg);
  if (TSDB_CODE_SUCCESS != ctgCode) {
    tscWarn("req:0x%" PRIx64 ", handleExtSourceError: catalogGetHandle failed:%s, non-retrying, QID:0x%" PRIx64,
            pRequest->self, tstrerror(ctgCode), pRequest->requestId);
    returnToUser(pRequest);
    return;
  }

  if (NEED_CLIENT_RM_EXT_SOURCE_ERROR(code)) {
    // A CREATE EXTERNAL SOURCE commit can be followed immediately by a query on
    // the same connection. Give catalog one forced refresh before returning a
    // real not-found error to the user.
    tscDebug("req:0x%" PRIx64 ", ext source not found, removing cache for:%s, retry:%u, QID:0x%" PRIx64,
             pRequest->self, sourceName, pRequest->retry, pRequest->requestId);
    int32_t rmCode = catalogRemoveExtSource(pCtg, sourceName);
    if (rmCode != TSDB_CODE_SUCCESS) {
      tscWarn("req:0x%" PRIx64 ", catalogRemoveExtSource failed for:%s, error:%s, QID:0x%" PRIx64,
              pRequest->self, sourceName, tstrerror(rmCode), pRequest->requestId);
    }

    if (pRequest->retry <= EXT_SOURCE_NOT_FOUND_RETRY_MAX_TIMES) {
      restartAsyncQuery(pRequest, code);
      return;
    }
    returnToUser(pRequest);
    return;
  }

  if (NEED_CLIENT_REFRESH_EXT_SOURCE_ERROR(code)) {
    // EXT_SOURCE_CHANGED / EXT_SCHEMA_CHANGED / EXT_TABLE_NOT_EXIST:
    // remove cache and retry (re-resolve metadata)
    if (code == TSDB_CODE_EXT_COLUMN_NOT_EXIST && pRequest->retry > 1) {
      tscDebug("req:0x%" PRIx64
               ", ext column still missing after one forced refresh for:%s, returning error, QID:0x%" PRIx64,
               pRequest->self, sourceName, pRequest->requestId);
      returnToUser(pRequest);
      return;
    }

    tscDebug("req:0x%" PRIx64 ", ext source meta stale, removing cache for:%s, retrying, QID:0x%" PRIx64,
             pRequest->self, sourceName, pRequest->requestId);
    int32_t rmCode = catalogRemoveExtSource(pCtg, sourceName);
    if (rmCode != TSDB_CODE_SUCCESS) {
      tscWarn("req:0x%" PRIx64 ", catalogRemoveExtSource failed for:%s, error:%s (continuing retry), QID:0x%" PRIx64,
              pRequest->self, sourceName, tstrerror(rmCode), pRequest->requestId);
    }
    restartAsyncQuery(pRequest, code);
    return;
  }

  if (NEED_CLIENT_RETURN_EXT_SOURCE_ERROR(code)) {
    // Connection / auth / runtime errors  -  return details to user, no retry
    tscDebug("req:0x%" PRIx64 ", ext source runtime error %s for:%s, returning to user, QID:0x%" PRIx64,
             pRequest->self, tstrerror(code), sourceName, pRequest->requestId);
    returnToUser(pRequest);
    return;
  }

  if (code == TSDB_CODE_EXT_CAPABILITY_CHANGED) {
    // Executor probed new capabilities; update cache and re-plan
    tscDebug("req:0x%" PRIx64 ", ext capability changed for:%s, updating & retrying, QID:0x%" PRIx64,
             pRequest->self, sourceName, pRequest->requestId);
    // extErrMsg carried new capability info  -  update cache then retry
    restartAsyncQuery(pRequest, code);
    return;
  }

  // Catch-all: unknown ext error, return to user
  returnToUser(pRequest);
}

// todo refacto the error code  mgmt
void schedulerExecCb(SExecResult* pResult, void* param, int32_t code) {
  SSqlCallbackWrapper* pWrapper = param;
  SRequestObj*         pRequest = pWrapper->pRequest;
  STscObj*             pTscObj = pRequest->pTscObj;

  // Note: This is EXECUTE completion callback, not FETCH callback.
  // Scheduler job phase is authoritative. Client phase is only fallback.
  // Let heartbeat read scheduler job phase via schedulerGetJobPhase().

  pRequest->code = code;
  if (pResult) {
    pRequest->execDispatched |= pResult->execDispatched;
    destroyQueryExecRes(&pRequest->body.resInfo.execRes);
    (void)memcpy(&pRequest->body.resInfo.execRes, pResult, sizeof(*pResult));
    // Only reconcile on success, matching the sync path above.
    //
    // Exact for a single-vgroup statement. On a partial multi-vgroup failure it is not: the
    // vnodes that already applied did leave their children PRE_ALTER'd under this txn, yet the
    // provisional charge of 1 is kept, so txnDdlCount understates the real reach until the txn
    // ends. The per-vnode pre-scan quota is the backstop bounding that window. Charging the
    // partial count from here is not possible: a response carrying a non-zero code has no
    // trustworthy numTouched to add.
    if (code == TSDB_CODE_SUCCESS) {
      tscChargeTouchedObjects(pRequest, pResult);
    }
  }

  int32_t type = pRequest->type;
  if (TDMT_VND_SUBMIT == type || TDMT_VND_DELETE == type || TDMT_VND_CREATE_TABLE == type) {
    if (pResult) {
      pRequest->body.resInfo.numOfRows += pResult->numOfRows;

      // record the insert rows
      if (TDMT_VND_SUBMIT == type) {
        SAppClusterSummary* pActivity = &pTscObj->pAppInfo->summary;
        (void)atomic_add_fetch_64((int64_t*)&pActivity->numOfInsertRows, pResult->numOfRows);
      }
    }
    schedulerFreeJob(&pRequest->body.queryJob, 0);
  }

  taosMemoryFree(pResult);
  tscDebug("req:0x%" PRIx64 ", enter scheduler exec cb, code:%s, QID:0x%" PRIx64, pRequest->self, tstrerror(code),
           pRequest->requestId);

  // FH-8/9/10: Copy ext error message to msgBuf BEFORE any error dispatch.
  // This ensures taos_errstr() returns remote error details on any exit path.
  {
    SExecResult* pRes = &pRequest->body.resInfo.execRes;
    if (pRes->extErrMsg != NULL && pRequest->msgBuf != NULL) {
      tstrncpy(pRequest->msgBuf, pRes->extErrMsg, pRequest->msgBufLen > 0 ? pRequest->msgBufLen : 1);
      taosMemoryFreeClear(pRes->extErrMsg);
    }
  }

  if (code != TSDB_CODE_SUCCESS && NEED_CLIENT_HANDLE_ERROR(code) && pRequest->sqlstr != NULL &&
      pRequest->stmtBindVersion == 0) {
    tscDebug("req:0x%" PRIx64 ", client retry to handle the error, code:%s, tryCount:%d, QID:0x%" PRIx64,
             pRequest->self, tstrerror(code), pRequest->retry, pRequest->requestId);
    int32_t metaCode = TSDB_CODE_SUCCESS;
    bool    isViewQuery = (NULL != pWrapper && NULL != pWrapper->pParseCtx && pWrapper->pParseCtx->isView);
    if (code == TSDB_CODE_VTABLE_DATA_SRC_EP_MISS) {
      // Virtual table sources are discovered indirectly. Drop every referenced DB cache so table metadata and
      // vgroup routes are refreshed together before rebuilding the plan.
      metaCode = removeQueryDbMeta(pTscObj, pRequest->dbList);
    } else {
      metaCode = removeMeta(pTscObj, pRequest->targetTableList, IS_VIEW_REQUEST(pRequest->type));
      if (TSDB_CODE_SUCCESS == metaCode && isViewQuery && NULL != pRequest->tableList) {
        // Tables referenced by the view body are collected in pTableList during translation
        // but never appear in the outer statement's target list. Evict them explicitly so
        // the retry re-resolves them by name instead of reusing a stale UID.
        int32_t rmCode = removeMeta(pTscObj, pRequest->tableList, false);
        if (TSDB_CODE_SUCCESS != rmCode) {
          tscError("req:0x%" PRIx64 ", failed to remove view source table meta, code:%s, QID:0x%" PRIx64,
                   pRequest->self, tstrerror(rmCode), pRequest->requestId);
        }
      }
    }
    if (metaCode != TSDB_CODE_SUCCESS) {
      tscError("req:0x%" PRIx64 ", remove meta failed, code:%s, QID:0x%" PRIx64, pRequest->self,
               tstrerror(metaCode), pRequest->requestId);
    }
    restartAsyncQuery(pRequest, code);
    return;
  }

  // FH-8/9/7: ext source error dispatch (independent of NEED_CLIENT_HANDLE_ERROR)
  if (code != TSDB_CODE_SUCCESS && NEED_CLIENT_HANDLE_EXT_ERROR(code) && pRequest->sqlstr != NULL &&
      pRequest->stmtBindVersion == 0) {
    tscDebug("req:0x%" PRIx64 ", ext source error dispatch code:%s, tryCount:%d, QID:0x%" PRIx64,
             pRequest->self, tstrerror(code), pRequest->retry, pRequest->requestId);
    destorySqlCallbackWrapper(pWrapper);
    pRequest->pWrapper = NULL;
    handleExtSourceError(pRequest, code);
    return;
  }

  tscTrace("req:0x%" PRIx64 ", scheduler exec cb, request type:%s", pRequest->self, TMSG_INFO(pRequest->type));
  // A successful CREATE TABLE / CREATE STABLE returns the meta of everything it really created. No meta in the response
  // means nothing was created (IF NOT EXISTS on an existing object), the cached meta is still correct and must be kept:
  // removing it also drops the cached super table (a child entry holds no schema) and every later query of that stable
  // has to fetch it again. Only the failed create falls through to the removal below.
  // Condition, read as: the request type needs its cached meta removed, AND the response carries no meta, AND it is
  // not a successful create (the one case that is skipped).
  if (NEED_CLIENT_RM_TBLMETA_REQ(pRequest->type) && NULL == pRequest->body.resInfo.execRes.res &&
      !(IS_CREATE_TBL_REQUEST(pRequest->type) && TSDB_CODE_SUCCESS == code)) {
    // For DROP STB: save suid -> fullName before removeMeta clears the cache
    if (code == 0 && pRequest->txnId > 0 && pRequest->type == TDMT_MND_DROP_STB) {
      int32_t tbNum = taosArrayGetSize(pRequest->targetTableList);
      for (int32_t i = 0; i < tbNum; ++i) {
        SName* pTbName = TARRAY_GET_ELEM(pRequest->targetTableList, i);
        if (pTbName) {
          int32_t rc = tscTxnRecordDroppedStbSuid(pTscObj, pRequest->txnId, pTbName);
          if (rc != 0) {
            code = rc;
            break;
          }
        }
      }
    }
    if (TSDB_CODE_SUCCESS != removeMeta(pTscObj, pRequest->targetTableList, IS_VIEW_REQUEST(pRequest->type))) {
      tscError("req:0x%" PRIx64 ", remove meta failed, QID:0x%" PRIx64, pRequest->self, pRequest->requestId);
    }
  }

  // Batch meta txn: record NULL sentinel in pTxnTableMeta after DROP so that
  // subsequent queries in the same txn return TABLE_NOT_EXIST instead of stale meta.
  if (code == 0 && pRequest->txnId > 0 &&
      (pRequest->type == TDMT_MND_DROP_STB || pRequest->type == TDMT_VND_DROP_TABLE)) {
    int32_t tbNum = taosArrayGetSize(pRequest->targetTableList);
    for (int32_t i = 0; i < tbNum; ++i) {
      SName* pTbName = TARRAY_GET_ELEM(pRequest->targetTableList, i);
      if (pTbName) {
        char fullName[TSDB_TABLE_FNAME_LEN];
        if (tNameExtractFullName(pTbName, fullName) == 0) {
          (void)tscTxnUpsertTableMeta(pTscObj, pRequest->txnId, fullName, NULL, "drop");
        }
      }
    }
  }

  invalidateExtSourceCacheAfterDdl(pRequest, code);
  pRequest->metric.execCostUs = taosGetTimestampUs() - pRequest->metric.execStart;

  int32_t code1 = handleQueryExecRsp(pRequest);
  if (pRequest->code == TSDB_CODE_SUCCESS && pRequest->code != code1) {
    pRequest->code = code1;
  }

  if (pRequest->code == TSDB_CODE_SUCCESS && NULL != pRequest->pQuery &&
      incompletaFileParsing(pRequest->pQuery->pRoot)) {
    continueInsertFromCsv(pWrapper, pRequest);
    return;
  }

  if (pRequest->relation.nextRefId) {
    handlePostSubQuery(pWrapper);
  } else {
    destorySqlCallbackWrapper(pWrapper);
    pRequest->pWrapper = NULL;

    // return to client
    doRequestCallback(pRequest, code);
  }
}

static bool nodeIsShowStmt(int16_t type) {
  // SHOW statements defined in range [400, 573] (QUERY_NODE_SHOW_DNODES_STMT .. QUERY_NODE_SHOW_VALIDATE_VTABLE_STMT)
  if (type >= QUERY_NODE_SHOW_DNODES_STMT && type <= QUERY_NODE_SHOW_VALIDATE_VTABLE_STMT) {
    return true;
  }
  // SHOW statements in range [181, 188] (QUERY_NODE_SHOW_CREATE_VIEW_STMT .. QUERY_NODE_SHOW_TABLE_TAGS_STMT)
  if (type >= QUERY_NODE_SHOW_CREATE_VIEW_STMT && type <= QUERY_NODE_SHOW_TABLE_TAGS_STMT) {
    return true;
  }
  // Additional SHOW stmts
  if (type == QUERY_NODE_SHOW_DB_ALIVE_STMT || type == QUERY_NODE_SHOW_CLUSTER_ALIVE_STMT) {
    return true;
  }
  if (type == QUERY_NODE_SHOW_CREATE_TSMA_STMT || type == QUERY_NODE_SHOW_CREATE_VTABLE_STMT ||
      type == QUERY_NODE_SHOW_CREATE_RSMA_STMT) {
    return true;
  }
  return false;
}

// Return values for isTxnAllowedStmtType:
//   0  TXN_STMT_REJECTED   -  not allowed inside a transaction
//   1  TXN_STMT_NON_DDL    -  allowed, but does not count toward the DDL op limit
//   2  TXN_STMT_DDL        -  allowed DDL; counted against TSDB_TXN_MAX_DDL_OPS_PER_TXN
#define TXN_STMT_REJECTED  0
#define TXN_STMT_NON_DDL   1
#define TXN_STMT_DDL       2

// Number of metadata objects a single statement affects, for DDL-op accounting.
//
// Counting per object rather than per statement: a batch statement occupies vnode/mnode
// resources proportional to how many objects it touches (one shadow B+tree entry and one
// track record each), so charging it as a single op made TSDB_TXN_MAX_DDL_OPS_PER_TXN
// meaningless for batches - DROP TABLE with 5000 clauses used to cost the same as one.
//
// There is no per-statement cap: a batch may affect any number of objects as long as the
// transaction total stays within the limit. Statements whose object count is only known
// server-side (WHERE-based bulk tag update) are counted as 1 here; see the note below.
static int32_t txnStmtObjectCount(SNode* pRoot) {
  switch ((int32_t)pRoot->type) {
    case QUERY_NODE_DROP_TABLE_STMT:
      return TMAX(1, LIST_LENGTH(((SDropTableStmt*)pRoot)->pTables));
    case QUERY_NODE_DROP_VIRTUAL_TABLE_STMT:
      return TMAX(1, LIST_LENGTH(((SDropVirtualTableStmt*)pRoot)->pTables));
    case QUERY_NODE_CREATE_MULTI_TABLES_STMT:
      return TMAX(1, LIST_LENGTH(((SCreateMultiTablesStmt*)pRoot)->pSubTables));
    case QUERY_NODE_DROP_STREAM_STMT:
      return TMAX(1, LIST_LENGTH(((SDropStreamStmt*)pRoot)->pStreamList));
    case QUERY_NODE_ALTER_TABLE_STMT:
    case QUERY_NODE_ALTER_SUPER_TABLE_STMT:
    case QUERY_NODE_ALTER_VIRTUAL_TABLE_STMT: {
      SAlterTableStmt* pAlter = (SAlterTableStmt*)pRoot;
      // Multi-table SET TAG carries one clause per table in pList.
      if (pAlter->alterType == TSDB_ALTER_TABLE_UPDATE_MULTI_TABLE_TAG_VAL) {
        return TMAX(1, LIST_LENGTH(pAlter->pList));
      }
      // UPDATE_CHILD_TABLE_TAG_VAL (SET TAG ... WHERE) matches an arbitrary number of
      // children, resolved by the vnode pre-scan. The client cannot know the count here,
      // so it is charged as 1; the real resource bound for that statement is the vnode
      // pre-scan plus the async vacuum, not this counter.
      return 1;
    }
    case QUERY_NODE_VNODE_MODIFY_STMT: {
      // After translation, CREATE/DROP table statements are rewritten into per-vgroup
      // blocks; each block records how many tables it carries.
      SVnodeModifyOpStmt* pModify = (SVnodeModifyOpStmt*)pRoot;
      if (pModify->pDataBlocks == NULL) {
        return 1;
      }
      // Accumulate in int64_t: pVgData->numOfTables is int32_t and a batch spanning
      // many vgroups could overflow an int32 sum, which would then wrap negative and
      // make TMAX(1, total) return 1 - under-counting the batch and evading the limit.
      // Non-positive per-block counts are skipped for the same reason. The final
      // int32 cast is safe because the sum is clamped to the (50000) txn limit.
      int64_t total = 0;
      int32_t numBlocks = (int32_t)taosArrayGetSize(pModify->pDataBlocks);
      for (int32_t i = 0; i < numBlocks; ++i) {
        SVgDataBlocks* pVgData = *(SVgDataBlocks**)TARRAY_GET_ELEM(pModify->pDataBlocks, i);
        if (pVgData != NULL && pVgData->numOfTables > 0) {
          total += pVgData->numOfTables;
        }
      }
      if (total > TSDB_TXN_MAX_DDL_OPS_PER_TXN) {
        total = TSDB_TXN_MAX_DDL_OPS_PER_TXN;
      }
      return (int32_t)TMAX(1, total);
    }
    default:
      return 1;
  }
}

int32_t isTxnAllowedStmtType(SNode* pRoot) {
  // switch lets the compiler emit a jump table  -  O(1) dispatch instead of a linear if-chain.
  // SHOW ranges (spanning ~200 values) are still handled by nodeIsShowStmt() in the default branch.
  switch ((int32_t)pRoot->type) {
    // Table-level DDL  -  counted
    case QUERY_NODE_CREATE_TABLE_STMT:
    case QUERY_NODE_CREATE_MULTI_TABLES_STMT:
    case QUERY_NODE_DROP_TABLE_STMT:
    case QUERY_NODE_ALTER_TABLE_STMT:
    case QUERY_NODE_ALTER_SUPER_TABLE_STMT:
    case QUERY_NODE_DROP_SUPER_TABLE_STMT:
    case QUERY_NODE_CREATE_SUBTABLE_CLAUSE:
    case QUERY_NODE_CREATE_SUBTABLE_FROM_FILE_CLAUSE:
    case QUERY_NODE_CREATE_VIRTUAL_TABLE_STMT:
    case QUERY_NODE_CREATE_VIRTUAL_SUBTABLE_STMT:
    case QUERY_NODE_DROP_VIRTUAL_TABLE_STMT:
    case QUERY_NODE_ALTER_VIRTUAL_TABLE_STMT:
    // Stream DDL (phase 2). CREATE/DROP/START/STOP are in scope; ALTER/RECALCULATE
    // STREAM stay rejected via the default branch.
    case QUERY_NODE_CREATE_STREAM_STMT:
    case QUERY_NODE_DROP_STREAM_STMT:
    // START / STOP STREAM: persisted lifecycle flag, applied at COMMIT.
    case QUERY_NODE_PAUSE_STREAM_STMT:
    case QUERY_NODE_RESUME_STREAM_STMT:
      return TXN_STMT_DDL;
    // SELECT, read-only utilities, transaction control  -  not counted
    case QUERY_NODE_SELECT_STMT:
    case QUERY_NODE_USE_DATABASE_STMT:
    case QUERY_NODE_EXPLAIN_STMT:
    case QUERY_NODE_DESCRIBE_STREAM_STMT:
    case QUERY_NODE_DESCRIBE_STMT:
    case QUERY_NODE_ALTER_LOCAL_STMT:
    case QUERY_NODE_RESET_QUERY_CACHE_STMT:
    case QUERY_NODE_BEGIN_TRANS_STMT:
    case QUERY_NODE_COMMIT_TRANS_STMT:
    case QUERY_NODE_ROLLBACK_TRANS_STMT:
      return TXN_STMT_NON_DDL;

    // Tag-index DDL is rejected. The index is a separate mnode SDB object (SIdxObj) with
    // no txnId/txnStatus marker and no shadow-op type, so it cannot be committed or rolled
    // back together with the super table it belongs to. Listed explicitly rather than left
    // to the default branch to make the exclusion deliberate and greppable.
    // Note: the index updates that DROP TAG / RENAME TAG perform as a side effect are
    // unaffected - those ride along with the super-table change.
    case QUERY_NODE_CREATE_INDEX_STMT:
    case QUERY_NODE_DROP_INDEX_STMT:
      return TXN_STMT_REJECTED;

    case QUERY_NODE_VNODE_MODIFY_STMT: {
      // VNODE_MODIFY_STMT wraps both CREATE TABLE and INSERT after translation.
      // Allow only DDL variants; block INSERT / DELETE.
      switch ((int32_t)((SVnodeModifyOpStmt*)pRoot)->sqlNodeType) {
        case QUERY_NODE_CREATE_TABLE_STMT:
        case QUERY_NODE_CREATE_MULTI_TABLES_STMT:
        case QUERY_NODE_CREATE_VIRTUAL_TABLE_STMT:
        case QUERY_NODE_CREATE_VIRTUAL_SUBTABLE_STMT:
        case QUERY_NODE_DROP_TABLE_STMT:
        case QUERY_NODE_DROP_VIRTUAL_TABLE_STMT:
        case QUERY_NODE_ALTER_TABLE_STMT:
        case QUERY_NODE_ALTER_VIRTUAL_TABLE_STMT:
          return TXN_STMT_DDL;
        default:
          return TXN_STMT_REJECTED;
      }
    }

    default:
      // SHOW statements cover two discontiguous ranges; delegate to nodeIsShowStmt().
      return nodeIsShowStmt((int32_t)pRoot->type) ? TXN_STMT_NON_DDL : TXN_STMT_REJECTED;
  }
}

// Charge the objects a completed statement actually touched against the txn's DDL budget.
//
// Most statements' object count is known client-side and already charged in
// tscCheckTxnState. The exception is the WHERE-based bulk tag update, whose reach is
// resolved by the vnode pre-scan: it is provisionally charged as 1 there, and the real count
// arrives here via SExecResult::numTouchedObjects (summed across vgroups by the scheduler).
// Replace the provisional 1 with the real figure.
//
// The budget was already enforced per-vnode during the pre-scan, so a statement reaching
// this point is within its share; this only keeps the running total honest for the
// statements that follow. Clamped at the limit so the counter cannot be driven past it by
// the divide-across-vgroups approximation.
//
// Note on the vnode-side over-quota rejection: when the pre-scan finds more matching
// children than the txn's remaining budget allows, the vnode aborts the statement with
// TSDB_CODE_TXN_TOO_MANY_DDL_OPS and no result reaches this function. The provisional
// charge of 1 from tscCheckTxnState is therefore left in txnDdlCount - a statement that
// failed to execute still consumed its provisional unit. That is an over-count of at most
// one object per rejected statement, which only makes the limit marginally stricter;
// it never under-counts, so the budget can never be evaded through this path.
static void tscChargeTouchedObjects(SRequestObj* pRequest, const SExecResult* pRes) {
#ifdef TD_ENTERPRISE
  STscObj*      pTscObj = pRequest->pTscObj;
  const SQuery* pQuery = pRequest->pQuery;
  if (pTscObj == NULL || pRequest->txnId == 0 || pRes == NULL || pRes->numTouchedObjects <= 0) {
    return;
  }
  // Only the WHERE-based bulk tag update is charged provisionally as 1 in
  // txnStmtObjectCount; every other statement is already charged by its real object count.
  // Verify that is the statement we are reconciling rather than relying on numTouchedObjects
  // being populated by that path alone - otherwise the -1 below would silently discount a
  // correctly-charged statement.
  if (pQuery == NULL || pQuery->pRoot == NULL) {
    return;
  }
  int32_t nodeT = (int32_t)nodeType(pQuery->pRoot);
  if (nodeT != QUERY_NODE_ALTER_TABLE_STMT && nodeT != QUERY_NODE_ALTER_SUPER_TABLE_STMT &&
      nodeT != QUERY_NODE_ALTER_VIRTUAL_TABLE_STMT) {
    return;
  }
  if (((SAlterTableStmt*)pQuery->pRoot)->alterType != TSDB_ALTER_TABLE_UPDATE_CHILD_TABLE_TAG_VAL) {
    return;
  }
  // Undo the provisional charge of 1 before adding the measured count.
  //
  // This runs on the scheduler completion thread, while the next statement's budget slice is
  // computed on the parse thread and the txn lifecycle zeroes the counter - all under
  // pTscObj->mutex. Charge under the same lock so this read-modify-write cannot interleave with
  // those and lose an update. Only a completed WHERE-based bulk tag update inside a txn reaches
  // here, so the lock is not on a hot path.
  int32_t prev = 0;
  int32_t adjusted = 0;
  (void)taosThreadMutexLock(&pTscObj->mutex);
  prev = pTscObj->txnDdlCount;
  adjusted = prev - 1 + pRes->numTouchedObjects;
  if (adjusted > TSDB_TXN_MAX_DDL_OPS_PER_TXN) {
    adjusted = TSDB_TXN_MAX_DDL_OPS_PER_TXN;
  }
  if (adjusted < 0) {
    adjusted = 0;
  }
  pTscObj->txnDdlCount = adjusted;
  (void)taosThreadMutexUnlock(&pTscObj->mutex);
  tscDebug("txn:%" PRIu64 " bulk DDL touched %d objects, DDL count %d -> %d", pTscObj->txnId,
           pRes->numTouchedObjects, prev, adjusted);
#endif
}

// Claim the connection's txn statement slot for a statement of a txn (no-op outside a txn, and for the request that
// already holds it). The main path claims it when it builds the parse context; the bypass paths (SML / rawBlock /
// STMT / STMT2) only get here, so this is where they are serialised with the other statements of the txn, and with
// its COMMIT / ROLLBACK. Run before the txn check, which charges the DDL budget: a rejected statement costs nothing.
int32_t tscTxnClaimStmtSlot(SRequestObj* pRequest) {
  if (pRequest->txnId <= 0) return TSDB_CODE_SUCCESS;
  bool    acquired = false;
  STscObj* pTscObj = pRequest->pTscObj;
  (void)taosThreadMutexLock(&pTscObj->mutex);
  int32_t code = tscTxnAcquireStmtSlot(pRequest, pRequest->txnId, &acquired);
  (void)taosThreadMutexUnlock(&pTscObj->mutex);
  return code;
}

// Validate transaction state and statement type for the current request.
// Called from doAsyncQuery (main path) and, when txnChecked is false, from
// launchQueryImpl / launchAsyncQuery (SML / rawBlock / STMT2 bypass paths).
//
// pWrapper may be NULL (sync path). When non-NULL and the statement is a
// ROLLBACK during a timeout-killed txn, this function performs the local
// cleanup (frees pWrapper and pRequest->pQuery, calls doRequestCallback) and
// sets *pHandled = true so the caller returns immediately.
//
// Return value: TSDB_CODE_SUCCESS means the statement is allowed to proceed;
// any other code means it should be rejected. *pHandled is set to true only
// when this function has already dispatched the callback.
int32_t tscCheckTxnState(SRequestObj* pRequest, SSqlCallbackWrapper* pWrapper, bool* pHandled) {
  *pHandled = false;
  // The main path fixed the request's txn identity when it created the parse context; the bypass paths (SML /
  // rawBlock / STMT) fix it here. Everything after this point judges the statement by pRequest->txnId only.
  tscReqFixTxnId(pRequest);
#ifdef TD_ENTERPRISE
  // A retry of the statement checks it again but must not charge its DDL objects a second time.
  const bool firstCheck = !pRequest->txnChecked;
  pRequest->txnChecked = true;
  STscObj* pTscObj = pRequest->pTscObj;
  if (pRequest->txnId == 0) {
    return TSDB_CODE_SUCCESS;
  }

  // Txn was forcibly rolled back by MNode timeout.
  if (atomic_load_8(&pTscObj->txnState) == UTXN_STAGE_TIMEOUT_KILLED) {
    bool isRollback = (pRequest->pQuery != NULL && pRequest->pQuery->pRoot != NULL &&
                       nodeType(pRequest->pQuery->pRoot) == QUERY_NODE_ROLLBACK_TRANS_STMT);
    if (isRollback) {
      tscResetTxnState(pTscObj);
      pRequest->code = 0;
      if (pWrapper != NULL) {
        destorySqlCallbackWrapper(pWrapper);
        pRequest->pWrapper = NULL;
      }
      qDestroyQuery(pRequest->pQuery);
      pRequest->pQuery = NULL;
      doRequestCallback(pRequest, 0);
      *pHandled = true;
      return TSDB_CODE_SUCCESS;
    }
    return TSDB_CODE_TXN_TIMEOUT_KILLED;
  }

  // BEGIN ALLOW_NONTRANSACTIONAL: statements the txn cannot cover are let through (no AST either),
  // read under the mutex that BEGIN / reset use to write it. Txn-capable DDL still falls through to
  // the normal path below so it keeps being budgeted.
  (void)taosThreadMutexLock(&pTscObj->mutex);
  bool allowNonTxn = (pTscObj->txnFlags & TSC_TXN_FLAG_ALLOW_NONTXN) != 0;
  (void)taosThreadMutexUnlock(&pTscObj->mutex);

  // Validate stmt type and track DDL count.
  if (pRequest->pQuery == NULL || pRequest->pQuery->pRoot == NULL) {
    // No AST (e.g. rawBlock path): reject while a txn is active.
    if (allowNonTxn) return TSDB_CODE_SUCCESS;
    tscWarn("req:0x%" PRIx64 ", txn:%" PRIu64 " has no AST, reject in txn context, QID:0x%" PRIx64, pRequest->self,
            pTscObj->txnId, pRequest->requestId);
    return TSDB_CODE_TXN_INVALID_OPERATION;
  }
  int32_t stmtKind = isTxnAllowedStmtType(pRequest->pQuery->pRoot);
  if (stmtKind == TXN_STMT_REJECTED) {
    return allowNonTxn ? TSDB_CODE_SUCCESS : TSDB_CODE_TXN_INVALID_OPERATION;
  }
  if (stmtKind == TXN_STMT_DDL && firstCheck) {
    int32_t objCount = txnStmtObjectCount(pRequest->pQuery->pRoot);
    // Clamp the object count to [1, limit] before the budget arithmetic: a count that
    // is somehow out of range (e.g. an overflowing batch accumulator) must neither make
    // limit - objCount negative-and-then-always-true (rejecting everything) nor inflate
    // the remaining budget past the real limit.
    if (objCount < 1) {
      objCount = 1;
    } else if (objCount > TSDB_TXN_MAX_DDL_OPS_PER_TXN) {
      objCount = TSDB_TXN_MAX_DDL_OPS_PER_TXN;
    }
    // The check-and-add below must run under the same mutex that the scheduler
    // completion thread uses in tscChargeTouchedObjects to reconcile txnDdlCount
    // (prev - 1 + numTouchedObjects) and that the txn lifecycle uses to zero it.
    // An unlocked read-modify-write here could lose an add (under-charging and
    // evading the limit) or interleave with the -1 reconciliation of a WHERE-based
    // bulk update that is still in flight from an earlier statement.
    bool overLimit = false;
    (void)taosThreadMutexLock(&pTscObj->mutex);
    if (pTscObj->txnDdlCount > TSDB_TXN_MAX_DDL_OPS_PER_TXN - objCount) {
      overLimit = true;
    } else {
      pTscObj->txnDdlCount += objCount;
    }
    (void)taosThreadMutexUnlock(&pTscObj->mutex);
    if (overLimit) {
      tscError("req:0x%" PRIx64 ", txn:%" PRIu64 " DDL count %d + %d objects > limit %d, reject", pRequest->self,
               pTscObj->txnId, pTscObj->txnDdlCount, objCount, TSDB_TXN_MAX_DDL_OPS_PER_TXN);
      return TSDB_CODE_TXN_TOO_MANY_DDL_OPS;
    }
  }
#endif
  return TSDB_CODE_SUCCESS;
}

// Track all VNode vgIds referenced by a VNODE_MODIFY_STMT inside a batch txn.
// Called from both the sync (launchQueryImpl) and async (launchAsyncQuery) paths.
static int32_t tscTxnTrackVgIdsFromQuery(SRequestObj* pRequest, SQuery* pQuery) {
  STscObj* pTscObj = pRequest->pTscObj;
  if (pRequest->txnId == 0 || atomic_load_8(&pTscObj->txnState) != UTXN_STAGE_ACTIVE || pQuery->pRoot == NULL ||
      nodeType(pQuery->pRoot) != QUERY_NODE_VNODE_MODIFY_STMT) {
    return TSDB_CODE_SUCCESS;
  }
  // Non-txn statements let through by ALLOW_NONTRANSACTIONAL (e.g. INSERT) must not enlist their vgroups.
  // Only reached for VNODE_MODIFY_STMT while the txn is ACTIVE. Let-through DDL runs in local/RPC mode and never
  // gets here; a future let-through VNODE_MODIFY_STMT variant is filtered by this check.
  if (isTxnAllowedStmtType(pQuery->pRoot) == TXN_STMT_REJECTED) {
    return TSDB_CODE_SUCCESS;
  }
  SVnodeModifyOpStmt* pModStmt = (SVnodeModifyOpStmt*)pQuery->pRoot;
  if (pModStmt->pDataBlocks == NULL) {
    return TSDB_CODE_SUCCESS;
  }
  int32_t numBlocks = (int32_t)taosArrayGetSize(pModStmt->pDataBlocks);
  for (int32_t i = 0; i < numBlocks; ++i) {
    SVgDataBlocks* pVgData = *(SVgDataBlocks**)TARRAY_GET_ELEM(pModStmt->pDataBlocks, i);
    if (pVgData == NULL) continue;
    int32_t code = tscTxnTrackVgId(pTscObj, pVgData->vg.vgId);
    if (code != 0) return code;
  }
  return TSDB_CODE_SUCCESS;
}

void markPassAlterSelf(SRequestObj* pRequest, SQuery* pQuery) {
  if (pRequest == NULL || pQuery == NULL || pQuery->pRoot == NULL || pRequest->pTscObj == NULL) {
    return;
  }
  if (nodeType(pQuery->pRoot) != QUERY_NODE_ALTER_USER_STMT) {
    return;
  }
  SAlterUserStmt* pStmt = (SAlterUserStmt*)pQuery->pRoot;
  if (pStmt->pUserOptions == NULL || !pStmt->pUserOptions->hasPassword) {
    return;
  }
  if (0 == strncmp(pStmt->userName, pRequest->pTscObj->user, TSDB_USER_LEN)) {
    pRequest->passAlterSelf = true;
  }
}

int32_t clientVnodeModifyTargetCount(const SNode* pRoot) {
  if (pRoot == NULL || nodeType((SNode*)pRoot) != QUERY_NODE_VNODE_MODIFY_STMT) {
    return 0;
  }
  const SVnodeModifyOpStmt* pStmt = (const SVnodeModifyOpStmt*)pRoot;
  if (pStmt->pDataBlocks != NULL) {
    int32_t count = 0;
    int32_t num = (int32_t)taosArrayGetSize(pStmt->pDataBlocks);
    for (int32_t i = 0; i < num; ++i) {
      const SVgDataBlocks* const* ppVg = taosArrayGet(pStmt->pDataBlocks, i);
      if (ppVg != NULL && *ppVg != NULL) {
        ++count;
      }
    }
    return count;
  }
  if (pStmt->pVgroupsHashObj != NULL) {
    return (int32_t)taosHashGetSize(pStmt->pVgroupsHashObj);
  }
  return 0;
}

// Number of vnodes a scheduled statement may touch, used for the
// SESSION_MAX_CALL_VNODE_NUM check on both the sync and async paths.
// VNODE_MODIFY counts its actual data-block targets (captured before planning);
// every other statement counts the scheduled exec node list.
int32_t clientExecVnodeNum(bool isVnodeModify, int32_t vnodeModifyTargetNum, const SArray* pNodeList) {
  if (isVnodeModify) {
    return vnodeModifyTargetNum;
  }
  return pNodeList != NULL ? (int32_t)taosArrayGetSize((SArray*)pNodeList) : 0;
}

// Perform session preflight once per top-level request execution. Sub-requests
// belong to their user request and never reserve another concurrency slot.
int32_t clientRequestSessionPreflight(SRequestObj* pRequest) {
  if (pRequest == NULL) {
    return TSDB_CODE_SUCCESS;
  }
  if (pRequest->isSubReq || pRequest->sessPreflightDone) {
    return TSDB_CODE_SUCCESS;
  }
  if (pRequest->sessConcurrencyCounted) {
    pRequest->sessPreflightDone = true;
    return TSDB_CODE_SUCCESS;
  }
  if (pRequest->pTscObj == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  bool    counted = false;
  int32_t code = tscSessionPreflight(pRequest->pTscObj, &counted);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  pRequest->sessPreflightDone = true;
  if (counted) {
    pRequest->sessConcurrencyCounted = true;
  }
  return TSDB_CODE_SUCCESS;
}

void clientRequestSessionRelease(SRequestObj* pRequest) {
  if (pRequest == NULL) {
    return;
  }
  if (pRequest->sessConcurrencyCounted) {
    SSessParam para = {.type = SESSION_MAX_CONCURRENCY, .value = -1, .noCheck = 1};
    int32_t    code = tscUpdateSessMetric(pRequest->pTscObj, &para);
    if (code != TSDB_CODE_SUCCESS) {
      tscError("req:0x%" PRIx64 ", failed to release session concurrency, code:%s", pRequest->self, tstrerror(code));
    }
    pRequest->sessConcurrencyCounted = false;
  }
  pRequest->sessPreflightDone = false;
}

void launchQueryImpl(SRequestObj* pRequest, SQuery* pQuery, bool keepQuery, void** res) {
  int32_t code = 0;
  int32_t subplanNum = 0;
  bool    preflightDoneHere = false;

  if (pQuery->pRoot && isSubQueryNode(pQuery->pRoot)) {
    pRequest->stmtType = pQuery->pRoot->type;
  }

#ifdef TD_ENTERPRISE
  // SML / rawBlock / STMT / STMT2 bypass doAsyncQuery and land here without transaction validation. Only those
  // paths call this function, once per execution, and a statement object may run the same request again: every
  // call is a new statement, checked (and its txn identity fixed) afresh.
  tscReqStartStatement(pRequest);
  tscReqFixTxnId(pRequest);
  // This synchronous execution is not followed by a request callback: the slot it claims is given back below,
  // on every exit of this function.
  code = tscTxnClaimStmtSlot(pRequest);
  if (code == TSDB_CODE_SUCCESS && !pRequest->txnChecked) {
    bool handled = false;
    code = tscCheckTxnState(pRequest, NULL, &handled);
    // tscCheckTxnState does not call doRequestCallback on the sync path (pWrapper == NULL,
    // so handled is always false here). Just propagate the error code.
  }
  if (code != TSDB_CODE_SUCCESS) {
    tscTxnReleaseStmtSlot(pRequest);
    pRequest->code = code;
    if (res) *res = pRequest;
    return;
  }
#endif

  // SML / rawBlock / STMT / STMT2 enter here without the async preflight, so run
  // the session checks once for this synchronous execution and release the
  // concurrency slot before returning.
  if (!pRequest->isSubReq && !pRequest->sessPreflightDone) {
    code = clientRequestSessionPreflight(pRequest);
    if (code != TSDB_CODE_SUCCESS) {
      tscTxnReleaseStmtSlot(pRequest);
      terrno = code;
      pRequest->code = code;
      if (res) *res = pRequest;
      return;
    }
    preflightDoneHere = true;
  }

  if (pQuery->pRoot) {
    pRequest->stmtType = pQuery->pRoot->type;
    markPassAlterSelf(pRequest, pQuery);
    if (nodeType(pQuery->pRoot) == QUERY_NODE_DELETE_STMT) {
      pRequest->secureDelete = ((SDeleteStmt*)pQuery->pRoot)->secureDelete;
    }
  }

  if (pQuery->pRoot && !pRequest->inRetry && !pRequest->validateOnly && !pRequest->parseOnly) {
    STscObj*            pTscObj = pRequest->pTscObj;
    SAppClusterSummary* pActivity = &pTscObj->pAppInfo->summary;
    if ((QUERY_NODE_VNODE_MODIFY_STMT == pQuery->pRoot->type ||
         QUERY_NODE_INSERT_STMT == pQuery->pRoot->type) && !pRequest->insertReqCounted) {
      (void)atomic_add_fetch_64((int64_t*)&pActivity->numOfInsertsReq, 1);
      pRequest->insertReqCounted = true;
    } else if (isSubQueryNode(pQuery->pRoot)) {
      (void)atomic_add_fetch_64((int64_t*)&pActivity->numOfQueryReq, 1);
    }
  }

  pRequest->body.execMode = pQuery->execMode;
  switch (pQuery->execMode) {
    case QUERY_EXEC_MODE_LOCAL:
      if (!pRequest->validateOnly) {
        if (NULL == pQuery->pRoot) {
          terrno = TSDB_CODE_INVALID_PARA;
          code = terrno;
        } else {
          code = execLocalCmd(pRequest, pQuery);
        }
      }
      break;
    case QUERY_EXEC_MODE_RPC:
      if (!pRequest->validateOnly) {
        code = execDdlQuery(pRequest, pQuery);
      }
      break;
    case QUERY_EXEC_MODE_SCHEDULE: {
      const bool trackStmtPhase = pRequest->stmtBindVersion > 0;
      // Capture the VNODE_MODIFY target vgroup count before planning moves the
      // data blocks out of the statement node into the logical plan.
      const bool isVnodeModify =
          pQuery->pRoot != NULL && QUERY_NODE_VNODE_MODIFY_STMT == nodeType(pQuery->pRoot);
      int32_t vnodeModifyTargetNum = isVnodeModify ? clientVnodeModifyTargetCount(pQuery->pRoot) : 0;
      code = tscTxnTrackVgIdsFromQuery(pRequest, pQuery);
      if (code != 0) break;
      SArray* pMnodeList = taosArrayInit(4, sizeof(SQueryNodeLoad));
      if (NULL == pMnodeList) {
        code = terrno;
        break;
      }
      SQueryPlan* pDag = NULL;
      if (trackStmtPhase) {
        CLIENT_UPDATE_REQUEST_PHASE_IF_CHANGED(pRequest, QUERY_PHASE_PLAN);
      }
      code = getPlan(pRequest, pQuery, &pDag, pMnodeList);
      if (TSDB_CODE_SUCCESS == code) {
        pRequest->body.subplanNum = pDag->numOfSubplans;
        // Stash the plan's calibration identity before the scheduler takes the plan: the
        // EXPLAIN result is only available after execution, when the plan is gone.
        pRequest->planFingerprint = pDag->planFingerprint;
        pRequest->planDataEpoch = pDag->dataEpoch;
        if (!pRequest->validateOnly) {
          SArray* pNodeList = NULL;
          if (trackStmtPhase) {
            CLIENT_UPDATE_REQUEST_PHASE_IF_CHANGED(pRequest, QUERY_PHASE_SCHEDULE);
          }
          code = buildSyncExecNodeList(pRequest, &pNodeList, pMnodeList, pDag);

          if (TSDB_CODE_SUCCESS == code) {
            int32_t execVnodeNum = clientExecVnodeNum(isVnodeModify, vnodeModifyTargetNum, pNodeList);
            code = sessMetricCheckValue((SSessMetric*)atomic_load_ptr(&pRequest->pTscObj->pSessMetric),
                                        SESSION_MAX_CALL_VNODE_NUM, execVnodeNum);
          }

          if (TSDB_CODE_SUCCESS == code) {
            if (trackStmtPhase) {
              CLIENT_UPDATE_REQUEST_PHASE_IF_CHANGED(pRequest, QUERY_PHASE_EXECUTE);
            }
            if (getenv("TSDB_FETCH_LAT") != NULL) {
              fprintf(stderr, "QPLAN ts=%lld\n", (long long)taosGetTimestampUs());
            }
            code = scheduleQuery(pRequest, pDag, pNodeList);
            if (getenv("TSDB_FETCH_LAT") != NULL) {
              fprintf(stderr, "QEXEC ts=%lld code=%d\n", (long long)taosGetTimestampUs(), code);
            }
          }
          taosArrayDestroy(pNodeList);
        }
      }
      taosArrayDestroy(pMnodeList);
      break;
    }
    case QUERY_EXEC_MODE_EMPTY_RESULT:
      pRequest->type = TSDB_SQL_RETRIEVE_EMPTY_RESULT;
      break;
    default:
      break;
  }

  if (!keepQuery) {
    qDestroyQuery(pQuery);
  }

  // see schedulerExecCb: a successful CREATE TABLE / STABLE without a response meta created nothing, keep the cache
  if (NEED_CLIENT_RM_TBLMETA_REQ(pRequest->type) && NULL == pRequest->body.resInfo.execRes.res &&
      !(IS_CREATE_TBL_REQUEST(pRequest->type) && TSDB_CODE_SUCCESS == pRequest->code)) {
    // For DROP STB: save suid -> fullName before removeMeta clears the cache,
    // so child table queries can detect the parent was dropped.
    if (pRequest->code == 0 && pRequest->txnId > 0 && pRequest->type == TDMT_MND_DROP_STB) {
      int32_t tbNum = taosArrayGetSize(pRequest->targetTableList);
      for (int32_t i = 0; i < tbNum; ++i) {
        SName* pTbName = TARRAY_GET_ELEM(pRequest->targetTableList, i);
        if (pTbName) {
          int32_t rc = tscTxnRecordDroppedStbSuid(pRequest->pTscObj, pRequest->txnId, pTbName);
          if (rc != 0) {
            pRequest->code = rc;
            break;
          }
        }
      }
    }
    int ret = removeMeta(pRequest->pTscObj, pRequest->targetTableList, IS_VIEW_REQUEST(pRequest->type));
    if (TSDB_CODE_SUCCESS != ret) {
      tscError("req:0x%" PRIx64 ", remove meta failed,code:%d, QID:0x%" PRIx64, pRequest->self, ret,
               pRequest->requestId);
    }
  }

  // Batch meta txn: record NULL sentinel in pTxnTableMeta after DROP so that
  // subsequent queries in the same txn return TABLE_NOT_EXIST instead of stale meta.
  if (pRequest->code == 0 && pRequest->txnId > 0 &&
      (pRequest->type == TDMT_MND_DROP_STB || pRequest->type == TDMT_VND_DROP_TABLE)) {
    int32_t tbNum = taosArrayGetSize(pRequest->targetTableList);
    for (int32_t i = 0; i < tbNum; ++i) {
      SName* pTbName = TARRAY_GET_ELEM(pRequest->targetTableList, i);
      if (pTbName) {
        char fullName[TSDB_TABLE_FNAME_LEN];
        if (tNameExtractFullName(pTbName, fullName) == 0) {
          if ((code = tscTxnUpsertTableMeta(pRequest->pTscObj, pRequest->txnId, fullName, NULL, "drop"))) {
            pRequest->code = code;
            break;
          }
        }
      }
    }
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = handleQueryExecRsp(pRequest);
  }

  if (TSDB_CODE_SUCCESS != code) {
    pRequest->code = code;
  }

  if (res) {
    *res = pRequest->body.resInfo.execRes.res;
    pRequest->body.resInfo.execRes.res = NULL;
  }

  // the statement is done with the txn-local state (see tscTxnClaimStmtSlot)
  tscTxnReleaseStmtSlot(pRequest);

  if (preflightDoneHere) {
    clientRequestSessionRelease(pRequest);
  }
}

static int32_t asyncExecSchQuery(SRequestObj* pRequest, SQuery* pQuery, SMetaData* pResultMeta,
                                 SSqlCallbackWrapper* pWrapper) {
  int32_t code = TSDB_CODE_SUCCESS;
  pRequest->type = pQuery->msgType;
  SArray*     pMnodeList = NULL;
  SArray*     pNodeList = NULL;
  SQueryPlan* pDag = NULL;
  int64_t     st = taosGetTimestampUs();
  const bool  isVnodeModify =
      pQuery->pRoot != NULL && QUERY_NODE_VNODE_MODIFY_STMT == nodeType(pQuery->pRoot);
  // Capture the target vgroup count before planning moves pDataBlocks from the
  // statement node into the logical plan node.
  int32_t vnodeModifyTargetNum = isVnodeModify ? clientVnodeModifyTargetCount(pQuery->pRoot) : 0;

  if (!pRequest->parseOnly) {
    CLIENT_UPDATE_REQUEST_PHASE_IF_CHANGED(pRequest, QUERY_PHASE_PLAN);

    pMnodeList = taosArrayInit(4, sizeof(SQueryNodeLoad));
    if (NULL == pMnodeList) {
      code = terrno;
    }
    void* charsetCxt =
        taosResolveCharsetCxt(pRequest->pTscObj->optionInfo.charsetCxt);
    SSampleColumnRange       sampleRange = {0};
    const SSampleColumnRange* pSampleRange = NULL;
    if (pWrapper != NULL && pWrapper->pCatalogReq != NULL && pWrapper->pCatalogReq->pTableRanges != NULL &&
        taosArrayGetSize(pWrapper->pCatalogReq->pTableRanges) > 0) {
      STableRangeReq* pRangeReq = taosArrayGet(pWrapper->pCatalogReq->pTableRanges, 0);
      if (pRangeReq != NULL) {
        sampleRange.requested = true;
        tstrncpy(sampleRange.colName, pRangeReq->colName, sizeof(sampleRange.colName));
        SCatalogColumnRange cachedRange = {0};
        int32_t rangeCode = catalogGetCachedColumnRange(pWrapper->pParseCtx->pCatalog, &pRangeReq->name,
                                                       pRangeReq->colName, &cachedRange);
        if (rangeCode == TSDB_CODE_SUCCESS) {
          sampleRange.valid = cachedRange.have;
          sampleRange.type = cachedRange.type;
          sampleRange.lo = cachedRange.lo;
          sampleRange.hi = cachedRange.hi;
          sampleRange.rows = cachedRange.rows;
          sampleRange.distinct = cachedRange.distinct;
        }
        pSampleRange = &sampleRange;
      }
    }
    SPlanContext cxt = {.queryId = pRequest->requestId,
                        .pSql = pRequest->sqlstr,
                        .acctId = pRequest->pTscObj->acctId,
                        .daysPerFile = getPlanDaysPerFile(pRequest),
                        .dataEpoch = 0,
                        .mgmtEpSet = getEpSet_s(&pRequest->pTscObj->pAppInfo->mgmtEp),
                        .pAstRoot = pQuery->pRoot,
                        .showRewrite = pQuery->showRewrite,
                        .xnodeDsnOutputMode = pQuery->xnodeDsnOutputMode,
                        .isView = pWrapper->pParseCtx->isView,
                        .isAudit = pWrapper->pParseCtx->isAudit,
                        .privInfo = pWrapper->pParseCtx->privInfo,
                        .pMsg = pRequest->msgBuf,
                        .msgLen = ERROR_MSG_BUF_DEFAULT_SIZE,
                        .pUser = pRequest->pTscObj->user,
                        .userId = pRequest->pTscObj->userId,
                        .pExtCapability = NULL,
                        .pSampleRange = pSampleRange,
                        .pExtSessionOverlay = &pRequest->extSessionOverlay,
                        .pExtPushdownAttempt = &pRequest->extPushdownAttemptCount,
                        .sysInfo = pRequest->pTscObj->sysInfo,
                        .userAppId = pRequest->pTscObj->optionInfo.userAppId,
                        .timezone = pRequest->pTscObj->optionInfo.timezone,
                        .timezoneExplicit =
                            pRequest->pTscObj->optionInfo.timezoneExplicit,
                        .charsetCxt = charsetCxt,
                        .firstDayOfWeek = pRequest->pTscObj->optionInfo.firstDayOfWeek,
                        .allocatorId = pRequest->stmtBindVersion > 0 ? 0 : pRequest->allocatorRefId};
    tstrncpy(cxt.timezoneName, pRequest->pTscObj->optionInfo.timezoneName,
             sizeof(cxt.timezoneName));
    if (pRequest->txnId > 0) {
      cxt.getTxnStbSchemas = tscTxnBuildStbSchemas;
      cxt.getTxnStbSchemasParam = pRequest;
    }
    if (TSDB_CODE_SUCCESS == code) {
      code = qCreateQueryPlan(&cxt, &pDag, pMnodeList);
    }
    if (code) {
      tscError("req:0x%" PRIx64 " requestId:0x%" PRIx64 ", failed to create query plan, code:%s msg:%s", pRequest->self,
               pRequest->requestId, tstrerror(code), cxt.pMsg);
    } else {
      pRequest->body.subplanNum = pDag->numOfSubplans;
      TSWAP(pRequest->pPostPlan, pDag->pPostPlan);
    }
  }

  pRequest->metric.execStart = taosGetTimestampUs();
  pRequest->metric.planCostUs = pRequest->metric.execStart - st;

  if (TSDB_CODE_SUCCESS == code && !pRequest->validateOnly) {
    if (!isVnodeModify) {
      CLIENT_UPDATE_REQUEST_PHASE_IF_CHANGED(pRequest, QUERY_PHASE_SCHEDULE);
      code = buildAsyncExecNodeList(pRequest, &pNodeList, pMnodeList, pResultMeta, pDag);
    }

    if (code == TSDB_CODE_SUCCESS) {
      int32_t execVnodeNum = clientExecVnodeNum(isVnodeModify, vnodeModifyTargetNum, pNodeList);
      code = sessMetricCheckValue((SSessMetric*)atomic_load_ptr(&pRequest->pTscObj->pSessMetric),
                                  SESSION_MAX_CALL_VNODE_NUM, execVnodeNum);
    }

    if (code == TSDB_CODE_SUCCESS) {
      SRequestConnInfo conn = {.pTrans = getAppInfo(pRequest)->pTransporter,
                               .requestId = pRequest->requestId,
                               .requestObjRefId = pRequest->self};
      // FH-11: CLIENT policy + federated scan must execute on server (Connector runs server-side)
      bool localReq = (tsQueryPolicy == QUERY_POLICY_CLIENT) &&
                      !(pDag != NULL && pDag->hasFederatedScan);
      SSchedulerReq    req = {
             .syncReq = false,
             .localReq = localReq,
             .pConn = &conn,
             .pNodeList = pNodeList,
             .pDag = pDag,
             .allocatorRefId = pRequest->allocatorRefId,
             .sql = pRequest->sqlstr,
             .startTs = pRequest->metric.start,
             .execFp = schedulerExecCb,
             .cbParam = pWrapper,
             .fetchWindow = tscPrefetchWindowSize(),
             .chkKillFp = chkRequestKilled,
             .chkKillParam = (void*)pRequest->self,
             .pExecRes = NULL,
             .source = pRequest->source,
             .secureDelete = pRequest->secureDelete,
             .cqMode = pRequest->cqExec != NULL ? CQ_QUERY_MODE_DISPATCH : CQ_QUERY_MODE_NONE,
             .cqVersion = pRequest->cqExec != NULL ? CQ_PROTOCOL_VERSION : 0,
             .pWorkerCb = getTaskPoolWorkerCb(),
             .firstDayOfWeek = pRequest->pTscObj->optionInfo.firstDayOfWeek,
             .txnId = pRequest->txnId,
             .correlation = initCorrelationExecution(pRequest, pDag),
      };

      if (TSDB_CODE_SUCCESS == code) {
        CLIENT_UPDATE_REQUEST_PHASE_IF_CHANGED(pRequest, QUERY_PHASE_EXECUTE);
        code = schedulerExecJob(&req, &pRequest->body.queryJob);
      }
      taosArrayDestroy(pNodeList);
      taosArrayDestroy(pMnodeList);
      return code;
    }
  }

  qDestroyQueryPlan(pDag);
  tscDebug("req:0x%" PRIx64 ", plan not executed, code:%s 0x%" PRIx64, pRequest->self, tstrerror(code),
           pRequest->requestId);
  destorySqlCallbackWrapper(pWrapper);
  pRequest->pWrapper = NULL;
  if (TSDB_CODE_SUCCESS != code) {
    pRequest->code = code;
  }

  doRequestCallback(pRequest, code);

  // todo not to be released here
  taosArrayDestroy(pMnodeList);
  taosArrayDestroy(pNodeList);

  return code;
}

void launchAsyncQuery(SRequestObj* pRequest, SQuery* pQuery, SMetaData* pResultMeta, SSqlCallbackWrapper* pWrapper) {
  int32_t code = 0;

  if (pRequest->parseOnly) {
    doRequestCallback(pRequest, 0);
    return;
  }

  if (pQuery->pRoot && pRequest->stmtBindVersion == 2 &&
      (QUERY_NODE_VNODE_MODIFY_STMT == pQuery->pRoot->type || QUERY_NODE_INSERT_STMT == pQuery->pRoot->type)) {
    pRequest->stmtType = pQuery->pRoot->type;
  } else if (pQuery->pRoot && (QUERY_NODE_SELECT_STMT == pQuery->pRoot->type ||
                               QUERY_NODE_SET_OPERATOR == pQuery->pRoot->type)) {
    pRequest->stmtType = pQuery->pRoot->type;
  }

#ifdef TD_ENTERPRISE
  // SML / rawBlock / STMT2 bypass doAsyncQuery: claim the txn statement slot (a no-op for the main path, which holds
  // it already, and also taken again by an internal STMT2 retry, which runs after the first callback gave it back),
  // then run the full txn check when not yet done. The slot is given back by doRequestCallback.
  tscReqFixTxnId(pRequest);
  code = tscTxnClaimStmtSlot(pRequest);
  if (code != TSDB_CODE_SUCCESS) {
    // same unwinding as a failed txn check below
    pRequest->code = code;
    doRequestCallback(pRequest, code);
    return;
  }
  if (!pRequest->txnChecked) {
    bool handled = false;
    code = tscCheckTxnState(pRequest, pWrapper, &handled);
    if (handled) return;  // ROLLBACK early-exit: callback already dispatched
    if (code != TSDB_CODE_SUCCESS) {
      pRequest->code = code;
      doRequestCallback(pRequest, code);
      return;
    }
  }
#endif

  // STMT2 async enters here directly without the async API preflight. The main
  // SQL async path already performed it and set sessPreflightDone, so it is a
  // no-op there. The reserved slot is released on completion or destroy.
  if (!pRequest->isSubReq && !pRequest->sessPreflightDone) {
    code = clientRequestSessionPreflight(pRequest);
    if (code != TSDB_CODE_SUCCESS) {
      terrno = code;
      pRequest->code = code;
      doRequestCallback(pRequest, code);
      return;
    }
  }

  pRequest->body.execMode = pQuery->execMode;
  if (QUERY_EXEC_MODE_SCHEDULE != pRequest->body.execMode) {
    destorySqlCallbackWrapper(pWrapper);
    pRequest->pWrapper = NULL;
  }

  if (pQuery->pRoot && !pRequest->validateOnly && !pRequest->parseOnly) {
    STscObj*            pTscObj = pRequest->pTscObj;
    SAppClusterSummary* pActivity = &pTscObj->pAppInfo->summary;
    if (!pRequest->inRetry && !pRequest->insertReqCounted &&
        (QUERY_NODE_INSERT_STMT == pQuery->pRoot->type ||
         (QUERY_NODE_VNODE_MODIFY_STMT == pQuery->pRoot->type &&
          0 == ((SVnodeModifyOpStmt*)pQuery->pRoot)->sqlNodeType))) {
      (void)atomic_add_fetch_64((int64_t*)&pActivity->numOfInsertsReq, 1);
      pRequest->insertReqCounted = true;
    } else if (isSubQueryNode(pQuery->pRoot) && !pRequest->queryReqCounted) {
      (void)atomic_add_fetch_64((int64_t*)&pActivity->numOfQueryReq, 1);
      pRequest->queryReqCounted = true;
    }
  }

  switch (pQuery->execMode) {
    case QUERY_EXEC_MODE_LOCAL:
      asyncExecLocalCmd(pRequest, pQuery);
      break;
    case QUERY_EXEC_MODE_RPC:
      code = asyncExecDdlQuery(pRequest, pQuery);
      break;
    case QUERY_EXEC_MODE_SCHEDULE: {
      code = tscTxnTrackVgIdsFromQuery(pRequest, pQuery);
      if (code != 0) {
        doRequestCallback(pRequest, code);
        break;
      }
      code = asyncExecSchQuery(pRequest, pQuery, pResultMeta, pWrapper);
      break;
    }
    case QUERY_EXEC_MODE_EMPTY_RESULT:
      pRequest->type = TSDB_SQL_RETRIEVE_EMPTY_RESULT;
      doRequestCallback(pRequest, 0);
      break;
    default:
      tscError("req:0x%" PRIx64 ", invalid execMode %d", pRequest->self, pQuery->execMode);
      doRequestCallback(pRequest, -1);
      break;
  }
}

int32_t refreshMeta(STscObj* pTscObj, SRequestObj* pRequest, int32_t errorCode) {
  SCatalog*               pCatalog = NULL;
  int32_t                 code = 0;
  int32_t                 dbNum = taosArrayGetSize(pRequest->dbList);
  int32_t                 tblNum = taosArrayGetSize(pRequest->tableList);
  EClientMetaRefreshScope refreshScope = clientGetMetaRefreshScope(errorCode);
  bool                    refreshDbVgroup = (CLIENT_META_REFRESH_TABLE != refreshScope);
  // Keep the legacy full refresh for non-client-handled errors passed by specialized callers.

  if (dbNum <= 0 && tblNum <= 0) {
    return TSDB_CODE_APP_ERROR;
  }

  code = catalogGetHandle(pTscObj->pAppInfo->clusterId, &pCatalog);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  SRequestConnInfo conn = {.pTrans = pTscObj->pAppInfo->pTransporter,
                           .requestId = pRequest->requestId,
                           .requestObjRefId = pRequest->self,
                           .mgmtEps = getEpSet_s(&pTscObj->pAppInfo->mgmtEp)};

  if (refreshDbVgroup) {
    for (int32_t i = 0; i < dbNum; ++i) {
      char* dbFName = taosArrayGet(pRequest->dbList, i);

      // catalogRefreshDBVgInfo will handle dbFName == null.
      code = catalogRefreshDBVgInfo(pCatalog, &conn, dbFName);
      if (code != TSDB_CODE_SUCCESS) {
        return code;
      }
    }
  }

  for (int32_t i = 0; i < tblNum; ++i) {
    SName* tableName = taosArrayGet(pRequest->tableList, i);

    // catalogRefreshTableMeta will handle tableName == null.
    code = catalogRefreshTableMeta(pCatalog, &conn, tableName, -1);
    if (code != TSDB_CODE_SUCCESS) {
      // A table-only refresh can discover stale vnode routing. Escalate once;
      // CLIENT_META_REFRESH_FULL cannot enter this branch recursively.
      if (CLIENT_META_REFRESH_TABLE == refreshScope && CLIENT_META_REFRESH_FULL == clientGetMetaRefreshScope(code)) {
        return refreshMeta(pTscObj, pRequest, code);
      }
      return code;
    }
  }

  return code;
}

static int32_t removeQueryDbMeta(STscObj* pTscObj, SArray* dbList) {
  SCatalog* pCatalog = NULL;
  int32_t   code = catalogGetHandle(pTscObj->pAppInfo->clusterId, &pCatalog);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  int32_t firstCode = TSDB_CODE_SUCCESS;
  int32_t dbNum = taosArrayGetSize(dbList);
  for (int32_t i = 0; i < dbNum; ++i) {
    char* dbFName = taosArrayGet(dbList, i);
    if (dbFName == NULL) {
      continue;
    }

    code = catalogRemoveDB(pCatalog, dbFName, 0);
    if (code != TSDB_CODE_SUCCESS && firstCode == TSDB_CODE_SUCCESS) {
      firstCode = code;
    }
  }

  return firstCode;
}

int32_t removeMeta(STscObj* pTscObj, SArray* tbList, bool isView) {
  SCatalog* pCatalog = NULL;
  int32_t   tbNum = taosArrayGetSize(tbList);
  int32_t   code = catalogGetHandle(pTscObj->pAppInfo->clusterId, &pCatalog);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  if (isView) {
    for (int32_t i = 0; i < tbNum; ++i) {
      SName* pViewName = taosArrayGet(tbList, i);
      char   dbFName[TSDB_DB_FNAME_LEN];
      if (NULL == pViewName) {
        continue;
      }
      (void)tNameGetFullDbName(pViewName, dbFName);
      TSC_ERR_RET(catalogRemoveViewMeta(pCatalog, dbFName, 0, pViewName->tname, 0));
    }
  } else {
    for (int32_t i = 0; i < tbNum; ++i) {
      SName* pTbName = taosArrayGet(tbList, i);
      TSC_ERR_RET(catalogRemoveTableMeta(pCatalog, pTbName));
    }
  }

  return TSDB_CODE_SUCCESS;
}

int32_t initEpSetFromCfg(const char* firstEp, const char* secondEp, SCorEpSet* pEpSet) {
  pEpSet->version = 0;

  // init mnode ip set
  SEpSet* mgmtEpSet = &(pEpSet->epSet);
  mgmtEpSet->numOfEps = 0;
  mgmtEpSet->inUse = 0;

  if (firstEp && firstEp[0] != 0) {
    if (strlen(firstEp) >= TSDB_EP_LEN) {
      terrno = TSDB_CODE_TSC_INVALID_FQDN;
      return -1;
    }

    int32_t code = taosGetFqdnPortFromEp(firstEp, &mgmtEpSet->eps[mgmtEpSet->numOfEps]);
    if (code != TSDB_CODE_SUCCESS) {
      terrno = TSDB_CODE_TSC_INVALID_FQDN;
      return terrno;
    }
    // uint32_t addr = 0;
    SIpAddr addr = {0};
    code = taosGetIpFromFqdn(tsEnableIpv6, mgmtEpSet->eps[mgmtEpSet->numOfEps].fqdn, &addr);
    if (code) {
      tscError("failed to resolve firstEp fqdn: %s, code:%s", mgmtEpSet->eps[mgmtEpSet->numOfEps].fqdn,
               tstrerror(TSDB_CODE_TSC_INVALID_FQDN));
      (void)memset(&(mgmtEpSet->eps[mgmtEpSet->numOfEps]), 0, sizeof(mgmtEpSet->eps[mgmtEpSet->numOfEps]));
    } else {
      mgmtEpSet->numOfEps++;
    }
  }

  if (secondEp && secondEp[0] != 0) {
    if (strlen(secondEp) >= TSDB_EP_LEN) {
      terrno = TSDB_CODE_TSC_INVALID_FQDN;
      return terrno;
    }

    int32_t code = taosGetFqdnPortFromEp(secondEp, &mgmtEpSet->eps[mgmtEpSet->numOfEps]);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
    SIpAddr addr = {0};
    code = taosGetIpFromFqdn(tsEnableIpv6, mgmtEpSet->eps[mgmtEpSet->numOfEps].fqdn, &addr);
    if (code) {
      tscError("failed to resolve secondEp fqdn: %s, code:%s", mgmtEpSet->eps[mgmtEpSet->numOfEps].fqdn,
               tstrerror(TSDB_CODE_TSC_INVALID_FQDN));
      (void)memset(&(mgmtEpSet->eps[mgmtEpSet->numOfEps]), 0, sizeof(mgmtEpSet->eps[mgmtEpSet->numOfEps]));
    } else {
      mgmtEpSet->numOfEps++;
    }
  }

  if (mgmtEpSet->numOfEps == 0) {
    terrno = TSDB_CODE_RPC_NETWORK_UNAVAIL;
    return TSDB_CODE_RPC_NETWORK_UNAVAIL;
  }

  return 0;
}

#ifdef USE_LIBGSASL
// Async response handler for one SASL handshake round: stash the decoded SSaslStepRsp into the
// caller-owned struct referenced by `param`, then wake the synchronous loop.
typedef struct {
  int64_t       reqSelf;
  SSaslStepRsp* pRspOut;
} SScramRspParam;

static int32_t scramStepRspHandler(void* param, SDataBuf* pMsg, int32_t code) {
  SScramRspParam* p = (SScramRspParam*)param;
  SRequestObj*    pRequest = acquireRequest(p->reqSelf);
  if (pRequest != NULL) {
    if (code == TSDB_CODE_SUCCESS && pMsg != NULL && pMsg->pData != NULL) {
      if (tDeserializeSSaslStepRsp(pMsg->pData, pMsg->len, p->pRspOut) != 0) {
        code = TSDB_CODE_TSC_INVALID_VERSION;
      }
    }
    pRequest->code = code;
    if (tsem_post(&pRequest->body.rspSem) != 0) {
      tscError("scram: failed to post semaphore");
    }
    (void)releaseRequest(pRequest->self);
  }
  // `param` is freed by the transport via body->paramFreeFp (set in scramSendStep), which also
  // covers the asyncSendMsgToServer failure path where this callback never runs. Do not free here.
  if (pMsg != NULL) {
    taosMemoryFree(pMsg->pEpSet);
    taosMemoryFree(pMsg->pData);
  }
  return code;
}

// One synchronous SASL round-trip to the mnode.
static int32_t scramSendStep(STscObj* pObj, SSaslStepReq* pReq, SSaslStepRsp* pRsp) {
  SRequestObj* pRequest = NULL;
  int32_t      code = createRequest(pObj->id, TDMT_MND_AUTH_SASL, 0, &pRequest);
  if (code != TSDB_CODE_SUCCESS) return code;

  int32_t contLen = tSerializeSSaslStepReq(NULL, 0, pReq);
  if (contLen < 0) {
    destroyRequest(pRequest);
    return contLen;
  }
  void* pData = taosMemoryMalloc(contLen);
  if (pData == NULL) {
    destroyRequest(pRequest);
    return terrno;
  }
  if (tSerializeSSaslStepReq(pData, contLen, pReq) < 0) {
    taosMemoryFree(pData);
    destroyRequest(pRequest);
    return terrno;
  }

  SMsgSendInfo*   body = taosMemoryCalloc(1, sizeof(SMsgSendInfo));
  SScramRspParam* cbParam = taosMemoryCalloc(1, sizeof(SScramRspParam));
  if (body == NULL || cbParam == NULL) {
    taosMemoryFree(pData);
    taosMemoryFree(body);
    taosMemoryFree(cbParam);
    destroyRequest(pRequest);
    return terrno;
  }
  cbParam->reqSelf = pRequest->self;
  cbParam->pRspOut = pRsp;

  body->msgType = TDMT_MND_AUTH_SASL;
  body->requestObjRefId = pRequest->self;
  body->requestId = pRequest->requestId;
  body->fp = scramStepRspHandler;
  body->param = cbParam;
  body->paramFreeFp = taosAutoMemoryFree;  // transport frees cbParam, incl. the send-failure path
  body->target.type = TARGET_TYPE_MNODE;
  body->msgInfo.pData = pData;
  body->msgInfo.len = contLen;

  SEpSet epset = getEpSet_s(&pObj->pAppInfo->mgmtEp);
  code = asyncSendMsgToServer(pObj->pAppInfo->pTransporter, &epset, NULL, body);
  if (code != TSDB_CODE_SUCCESS) {
    destroyRequest(pRequest);
    return code;
  }
  if (tsem_wait(&pRequest->body.rspSem) != 0) {
    destroyRequest(pRequest);
    return terrno;
  }
  code = pRequest->code;
  destroyRequest(pRequest);
  return code;
}

// Drive the full SCRAM-SHA-256 handshake. On success, authTokenOut (size TSDB_TOKEN_LEN) receives the
// one-time token that the subsequent CONNECT presents. `auth` is the already-hashed password; it must
// be normalized to the SAME truncated form the server provisioned from (see tbase64/passwords[].pass).
static int32_t doScramHandshake(STscObj* pObj, const char* user, const char* auth, char* authTokenOut) {
  Gsasl*         ctx = NULL;
  Gsasl_session* sctx = NULL;
  int32_t        code = TSDB_CODE_SUCCESS;
  char*          in = NULL;  // server data carried into the next gsasl_step
  char           scramPass[TSDB_PASSWORD_LEN] = {0};

  authTokenOut[0] = 0;
  // match the server's SCRAM password: the hashed password truncated to a NUL-terminated string
  tstrncpy(scramPass, auth, sizeof(scramPass));

  if (gsasl_init(&ctx) != GSASL_OK) return TSDB_CODE_OUT_OF_MEMORY;
  if (gsasl_client_start(ctx, "SCRAM-SHA-256", &sctx) != GSASL_OK) {
    gsasl_done(ctx);
    return TSDB_CODE_FAILED;
  }
  (void)gsasl_property_set(sctx, GSASL_AUTHID, user);
  (void)gsasl_property_set(sctx, GSASL_PASSWORD, scramPass);

  char authId[TSDB_SASL_AUTH_ID_LEN] = {0};
  while (1) {
    char* out = NULL;
    int   rc = gsasl_step64(sctx, in != NULL ? in : "", &out);
    if (rc != GSASL_OK && rc != GSASL_NEEDS_MORE) {
      code = TSDB_CODE_MND_AUTH_FAILURE;
      gsasl_free(out);
      break;
    }

    SSaslStepReq req = {0};
    tstrncpy(req.mech, "SCRAM-SHA-256", sizeof(req.mech));
    tstrncpy(req.user, user, sizeof(req.user));
    tstrncpy(req.authId, authId, sizeof(req.authId));
    tstrncpy(req.sVer, td_version, sizeof(req.sVer));
    if (out != NULL) {
      req.data = (uint8_t*)out;
      req.dataLen = (int32_t)strlen(out) + 1;
    }

    SSaslStepRsp rsp = {0};
    code = scramSendStep(pObj, &req, &rsp);
    gsasl_free(out);
    if (code != TSDB_CODE_SUCCESS) {
      tFreeSSaslStepRsp(&rsp);
      break;
    }
    tstrncpy(authId, rsp.authId, sizeof(authId));

    if (rsp.done) {
      // SCRAM mutual auth: the server MUST send its final ServerSignature for us to authenticate it.
      // A done=1 with no server data cannot be verified, so reject it rather than blindly trusting the
      // token -- otherwise a rogue/MITM server could short-circuit the exchange.
      if (rsp.data != NULL) {
        char* o = NULL;
        int   vrc = gsasl_step64(sctx, (const char*)rsp.data, &o);
        gsasl_free(o);
        if (vrc != GSASL_OK) code = TSDB_CODE_MND_AUTH_FAILURE;
      } else {
        code = TSDB_CODE_MND_AUTH_FAILURE;
      }
      // A verified handshake must carry a usable one-time token; an empty token is a server-side error.
      if (code == TSDB_CODE_SUCCESS && rsp.authToken[0] == 0) {
        code = TSDB_CODE_MND_AUTH_FAILURE;
      }
      if (code == TSDB_CODE_SUCCESS) {
        tstrncpy(authTokenOut, rsp.authToken, TSDB_TOKEN_LEN);
      }
      tFreeSSaslStepRsp(&rsp);
      break;
    }

    // carry the server data into the next step
    taosMemoryFreeClear(in);
    if (rsp.data != NULL) in = taosStrdup((const char*)rsp.data);
    tFreeSSaslStepRsp(&rsp);
  }

  taosMemoryFree(in);
  gsasl_finish(sctx);
  gsasl_done(ctx);
  return code;
}
#endif  // USE_LIBGSASL

// Tear down a connection that failed while taosConnectImpl() was establishing it.
// Close first so the base reference is removed while the extra TMQ reference (if
// held) still keeps the object alive, then drop that extra reference.
static int32_t taosConnectFail(STscObj** pTscObj, bool tmqConnRefHeld, int32_t code) {
  STscObj* pObj = *pTscObj;
  *pTscObj = NULL;
  if (pObj != NULL) {
    int64_t id = pObj->id;
    taos_close_internal(pObj);
    if (tmqConnRefHeld) {
      releaseTscObj(id);
    }
  }
  return code;
}

int32_t taosConnectImpl(const char* user, const char* auth, int32_t totpCode, const char* db, __taos_async_fn_t fp,
                        void* param, SAppInstInfo* pAppInfo, int connType, STscObj** pTscObj) {
  *pTscObj = NULL;
  int32_t code = createTscObj(user, auth, db, connType, pAppInfo, pTscObj);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }

  // A TMQ connection must outlive the CONNECT response processing: processConnectRsp()
  // registers the connection with the heartbeat thread before taosConnectImpl() returns
  // to tmq_consumer_new(), and the heartbeat may kill and release the only (base) reference
  // before TMQ takes ownership. Acquire a second reference here, before the connection is
  // visible to the heartbeat; on success TMQ owns it (connRefHeld = 1), on failure
  // taosConnectFail() drops it together with the base reference.
  bool tmqConnRefHeld = false;
  if (connType == CONN_TYPE__TMQ) {
    if (taosAcquireRef(clientConnRefPool, (*pTscObj)->id) != (void*)(*pTscObj)) {
      int32_t refCode = terrno != 0 ? terrno : TSDB_CODE_TSC_DISCONNECTED;
      return taosConnectFail(pTscObj, false, refCode);
    }
    tmqConnRefHeld = true;
  }

  char         saslToken[TSDB_TOKEN_LEN] = {0};
  SRequestObj* pRequest = NULL;
  int32_t      saslConnAttempt = 0;

_scram_reconnect:
  saslToken[0] = 0;
#ifdef USE_LIBGSASL
  if (tsAuthMech != TSDB_AUTH_MECH_LEGACY) {
    for (int32_t attempt = 0; attempt < 2; ++attempt) {
      code = doScramHandshake(*pTscObj, user, auth, saslToken);
      if (TSDB_CODE_SUCCESS == code) break;
      if (code == TSDB_CODE_MND_SASL_SESSION_EXPIRED && attempt == 0) {
        tscDebug("SCRAM session expired for user:%s, retrying (possible leader change)", user);
        continue;
      }
      break;
    }
    if (TSDB_CODE_SUCCESS == code) {
      // authenticated via SCRAM; CONNECT will present saslToken
    } else if (tsAuthMech == TSDB_AUTH_MECH_SCRAM) {
      // SCRAM explicitly required: do not fall back
      tscError("SCRAM handshake failed for user:%s (SCRAM required), code:%s", user, tstrerror(code));
      // Destroy via the conn ref pool, not destroyTscObj() directly: an in-flight SASL request may
      // still hold a ref on this TscObj (its response callback runs on a transport worker thread and
      // calls doDestroyRequest, which dereferences pTscObj). Freeing pTscObj directly here races with
      // that release -> heap-use-after-free. taos_close_internal() defers the free until refcount hits 0.
      return taosConnectFail(pTscObj, tmqConnRefHeld, code);
    } else if (code == TSDB_CODE_MSG_NOT_PROCESSED || code == TSDB_CODE_OPS_NOT_SUPPORT ||
               code == TSDB_CODE_MND_SASL_SESSION_EXPIRED) {
      // auto mode: server too old, the user has no SCRAM credentials, or the SASL session kept
      // expiring across retries (persistent leader churn) -> fall back to legacy CONNECT. The latter
      // is a transient infrastructure condition, not a wrong password, so legacy auth (which still
      // verifies the stored hash) is the right graceful degradation here.
      tscDebug("SCRAM unavailable for user:%s (code:%s), falling back to legacy auth", user, tstrerror(code));
      saslToken[0] = 0;
      code = TSDB_CODE_SUCCESS;
    } else {
      // genuine authentication failure -> surface it, do not mask with a legacy retry
      tscError("SCRAM handshake failed for user:%s, code:%s", user, tstrerror(code));
      // See note above: free through the conn ref pool to avoid racing an in-flight SASL request's
      // response callback (this is the exact path ASAN caught at clientEnv.c:777 / clientImpl.c:3042).
      return taosConnectFail(pTscObj, tmqConnRefHeld, code);
    }
  }
#else
  if (tsAuthMech == TSDB_AUTH_MECH_SCRAM) {
    tscError("SCRAM auth required (authMech=1) but libgsasl is not built in");
    // No SASL request was sent on this branch, so no in-flight ref exists; but use the conn ref pool
    // path anyway for consistency with every other error exit (harmless when refcount is already 1).
    return taosConnectFail(pTscObj, tmqConnRefHeld, TSDB_CODE_OPS_NOT_SUPPORT);
  }
#endif

  pRequest = NULL;
  code = createRequest((*pTscObj)->id, TDMT_MND_CONNECT, 0, &pRequest);
  if (TSDB_CODE_SUCCESS != code) {
    // createRequest failed -> no request registered; still free the conn via the ref pool (not
    // destroyTscObj directly) so any prior in-flight SASL request ref is honored.
    return taosConnectFail(pTscObj, tmqConnRefHeld, code);
  }

  pRequest->sqlstr = taosStrdup("taos_connect");
  if (pRequest->sqlstr) {
    pRequest->sqlLen = strlen(pRequest->sqlstr);
  } else {
    // Same cleanup discipline as the other error exits: don't leak pRequest/pTscObj on strdup failure.
    code = terrno;
    destroyRequest(pRequest);
    return taosConnectFail(pTscObj, tmqConnRefHeld, code);
  }

  SMsgSendInfo* body = NULL;
  code = buildConnectMsg(pRequest, &body, totpCode, saslToken);
  if (TSDB_CODE_SUCCESS != code) {
    // pRequest is registered here: destroy it and free the conn via the ref pool (matches the
    // success-path error handling at the CONNECT-failed branch below). The old code both freed
    // pTscObj directly (use-after-free risk) and leaked pRequest.
    destroyRequest(pRequest);
    return taosConnectFail(pTscObj, tmqConnRefHeld, code);
  }

  // int64_t transporterId = 0;
  SEpSet epset = getEpSet_s(&(*pTscObj)->pAppInfo->mgmtEp);
  code = asyncSendMsgToServer((*pTscObj)->pAppInfo->pTransporter, &epset, NULL, body);
  if (TSDB_CODE_SUCCESS != code) {
    tscError("failed to send connect msg to server, code:%s", tstrerror(code));
    destroyRequest(pRequest);
    return taosConnectFail(pTscObj, tmqConnRefHeld, code);
  }
  if (TSDB_CODE_SUCCESS != tsem_wait(&pRequest->body.rspSem)) {
    tscError("failed to wait sem, code:%s", terrstr());
    // Most dangerous path: the CONNECT msg is already in-flight, so a transport worker will run its
    // response callback -> doDestroyRequest -> deref pTscObj. Freeing pTscObj directly here is the
    // very race ASAN reported. Destroy the request and free the conn through the ref pool instead.
    destroyRequest(pRequest);
    return taosConnectFail(pTscObj, tmqConnRefHeld, terrno);
  }
  // The one-time SASL token is leader-local; a leadership change in the gap between the handshake and
  // this CONNECT invalidates it (server returns SASL_SESSION_EXPIRED). Redo the whole handshake+CONNECT
  // once against the current leader before surfacing the failure.
  if (pRequest->code == TSDB_CODE_MND_SASL_SESSION_EXPIRED && saslToken[0] != 0 && saslConnAttempt++ == 0) {
    tscDebug("SCRAM token expired at CONNECT for user:%s, retrying handshake (possible leader change)", user);
    destroyRequest(pRequest);
    pRequest = NULL;
    goto _scram_reconnect;
  }
  if (pRequest->code != TSDB_CODE_SUCCESS) {
    const char* errorMsg = (code == TSDB_CODE_RPC_FQDN_ERROR) ? taos_errstr(pRequest) : tstrerror(pRequest->code);
    tscError("failed to connect to server, reason: %s", errorMsg);

    terrno = pRequest->code;
    int32_t err = terrno;
    destroyRequest(pRequest);
    return taosConnectFail(pTscObj, tmqConnRefHeld, err);
  }
  if (connType == CONN_TYPE__AUTH_TEST) {
    terrno = TSDB_CODE_SUCCESS;
    destroyRequest(pRequest);
    return taosConnectFail(pTscObj, tmqConnRefHeld, TSDB_CODE_SUCCESS);
  }

  tscInfo("conn:0x%" PRIx64 ", connection is opening, connId:%u, dnodeConn:%p, QID:0x%" PRIx64, (*pTscObj)->id,
          (*pTscObj)->connId, (*pTscObj)->pAppInfo->pTransporter, pRequest->requestId);
  destroyRequest(pRequest);
  return code;
}

static int32_t buildConnectMsg(SRequestObj* pRequest, SMsgSendInfo** pMsgSendInfo, int32_t totpCode,
                               const char* saslToken) {
  *pMsgSendInfo = taosMemoryCalloc(1, sizeof(SMsgSendInfo));
  if (*pMsgSendInfo == NULL) {
    return terrno;
  }

  (*pMsgSendInfo)->msgType = TDMT_MND_CONNECT;

  (*pMsgSendInfo)->requestObjRefId = pRequest->self;
  (*pMsgSendInfo)->requestId = pRequest->requestId;
  (*pMsgSendInfo)->fp = getMsgRspHandle((*pMsgSendInfo)->msgType);
  (*pMsgSendInfo)->param = taosMemoryCalloc(1, sizeof(pRequest->self));
  if (NULL == (*pMsgSendInfo)->param) {
    taosMemoryFree(*pMsgSendInfo);
    return terrno;
  }

  *(int64_t*)(*pMsgSendInfo)->param = pRequest->self;

  SConnectReq connectReq = {0};
  STscObj*    pObj = pRequest->pTscObj;

  char* db = getDbOfConnection(pObj);
  if (db != NULL) {
    tstrncpy(connectReq.db, db, sizeof(connectReq.db));
  } else if (terrno) {
    taosMemoryFree(*pMsgSendInfo);
    return terrno;
  }
  taosMemoryFreeClear(db);

  connectReq.connType = pObj->connType;
  connectReq.pid = appInfo.pid;
  connectReq.startTime = appInfo.startTime;
  connectReq.totpCode = totpCode;
  connectReq.connectTime = taosGetTimestampMs();

  tstrncpy(connectReq.app, appInfo.appName, sizeof(connectReq.app));
  tstrncpy(connectReq.user, pObj->user, sizeof(connectReq.user));
  if (saslToken != NULL && saslToken[0] != 0) {
    memset(connectReq.passwd, 0, sizeof(connectReq.passwd));
  } else {
    tstrncpy(connectReq.passwd, pObj->pass, sizeof(connectReq.passwd));
  }
  tstrncpy(connectReq.token, pObj->token, sizeof(connectReq.token));
  if (saslToken != NULL) {
    tstrncpy(connectReq.saslToken, saslToken, sizeof(connectReq.saslToken));
  }
  tstrncpy(connectReq.sVer, td_version, sizeof(connectReq.sVer));
  tSignConnectReq(&connectReq);

  int32_t contLen = tSerializeSConnectReq(NULL, 0, &connectReq);
  void*   pReq = taosMemoryMalloc(contLen);
  if (NULL == pReq) {
    taosMemoryFree(*pMsgSendInfo);
    return terrno;
  }

  if (-1 == tSerializeSConnectReq(pReq, contLen, &connectReq)) {
    taosMemoryFree(*pMsgSendInfo);
    taosMemoryFree(pReq);
    return terrno;
  }

  (*pMsgSendInfo)->msgInfo.len = contLen;
  (*pMsgSendInfo)->msgInfo.pData = pReq;
  return TSDB_CODE_SUCCESS;
}

void updateTargetEpSet(SMsgSendInfo* pSendInfo, STscObj* pTscObj, SRpcMsg* pMsg, SEpSet* pEpSet) {
  if (NULL == pEpSet) {
    return;
  }

  switch (pSendInfo->target.type) {
    case TARGET_TYPE_MNODE:
      if (NULL == pTscObj) {
        tscError("mnode epset changed but not able to update it, msg:%s, reqObjRefId:%" PRIx64,
                 TMSG_INFO(pMsg->msgType), pSendInfo->requestObjRefId);
        return;
      }

      SEpSet  originEpset = getEpSet_s(&pTscObj->pAppInfo->mgmtEp);
      SEpSet* pOrig = &originEpset;
      SEp*    pOrigEp = &pOrig->eps[pOrig->inUse];
      SEp*    pNewEp = &pEpSet->eps[pEpSet->inUse];
      tscDebug("mnode epset updated from %d/%d=>%s:%d to %d/%d=>%s:%d in client", pOrig->inUse, pOrig->numOfEps,
               pOrigEp->fqdn, pOrigEp->port, pEpSet->inUse, pEpSet->numOfEps, pNewEp->fqdn, pNewEp->port);
      updateEpSet_s(&pTscObj->pAppInfo->mgmtEp, pEpSet);
      break;
    case TARGET_TYPE_VNODE: {
      if (NULL == pTscObj) {
        tscError("vnode epset changed but not able to update it, msg:%s, reqObjRefId:%" PRIx64,
                 TMSG_INFO(pMsg->msgType), pSendInfo->requestObjRefId);
        return;
      }

      SCatalog* pCatalog = NULL;
      int32_t   code = catalogGetHandle(pTscObj->pAppInfo->clusterId, &pCatalog);
      if (code != TSDB_CODE_SUCCESS) {
        tscError("fail to get catalog handle, clusterId:0x%" PRIx64 ", error:%s", pTscObj->pAppInfo->clusterId,
                 tstrerror(code));
        return;
      }

      code = catalogUpdateVgEpSet(pCatalog, pSendInfo->target.dbFName, pSendInfo->target.vgId, pEpSet);
      if (code != TSDB_CODE_SUCCESS) {
        tscError("fail to update catalog vg epset, clusterId:0x%" PRIx64 ", error:%s", pTscObj->pAppInfo->clusterId,
                 tstrerror(code));
        return;
      }
      taosMemoryFreeClear(pSendInfo->target.dbFName);
      break;
    }
    default:
      tscDebug("epset changed, not updated, msgType %s", TMSG_INFO(pMsg->msgType));
      break;
  }
}

int32_t doProcessMsgFromServerImpl(SRpcMsg* pMsg, SEpSet* pEpSet) {
  SMsgSendInfo* pSendInfo = (SMsgSendInfo*)pMsg->info.ahandle;
  if (getenv("TSDB_FETCH_LAT") != NULL) {
    fprintf(stderr, "DPMS ts=%lld tid=%lld type=%d ahandle=%p msgId=%lld\n", (long long)taosGetTimestampUs(),
            (long long)taosGetSelfPthreadId(), (int32_t)pMsg->msgType, pMsg->info.ahandle,
            (long long)pMsg->info.traceId.msgId);
  }
  if (pMsg->info.ahandle == NULL) {
    tscError("doProcessMsgFromServer pMsg->info.ahandle == NULL");
    rpcFreeCont(pMsg->pCont);
    taosMemoryFree(pEpSet);
    return TSDB_CODE_TSC_INTERNAL_ERROR;
  }

  STscObj* pTscObj = NULL;

  STraceId* trace = &pMsg->info.traceId;
  char      tbuf[40] = {0};
  TRACE_TO_STR(trace, tbuf);

  tscDebug("QID:%s, process message from server, handle:%p, message:%s, size:%d, code:%s", tbuf, pMsg->info.handle,
           TMSG_INFO(pMsg->msgType), pMsg->contLen, tstrerror(pMsg->code));

  if (pSendInfo->requestObjRefId != 0) {
    SRequestObj* pRequest = (SRequestObj*)taosAcquireRef(clientReqRefPool, pSendInfo->requestObjRefId);
    if (pRequest) {
      if (pRequest->self != pSendInfo->requestObjRefId) {
        tscError("doProcessMsgFromServer req:0x%" PRId64 " != pSendInfo->requestObjRefId:0x%" PRId64, pRequest->self,
                 pSendInfo->requestObjRefId);

        if (TSDB_CODE_SUCCESS != taosReleaseRef(clientReqRefPool, pSendInfo->requestObjRefId)) {
          tscError("doProcessMsgFromServer taosReleaseRef failed");
        }
        rpcFreeCont(pMsg->pCont);
        taosMemoryFree(pEpSet);
        destroySendMsgInfo(pSendInfo);
        return TSDB_CODE_TSC_INTERNAL_ERROR;
      }
      pTscObj = pRequest->pTscObj;
    }
  }

  updateTargetEpSet(pSendInfo, pTscObj, pMsg, pEpSet);

  SDataBuf buf = {.msgType = pMsg->msgType,
                  .len = pMsg->contLen,
                  .pData = NULL,
                  .handle = pMsg->info.handle,
                  .handleRefId = pMsg->info.refId,
                  .pEpSet = pEpSet,
                  .reqId = pMsg->info.traceId.msgId,
                  .rpcOwned = 0};

  if (pMsg->contLen > 0) {
    /* A result block is handed on as it is: the receive buffer already holds exactly the bytes
     * the consumer needs, and copying it would double the memory traffic of every fetch. The
     * consumer releases it with rpcFreeCont. Other messages keep the copy; their handlers free
     * with taosMemoryFree. */
    bool transfer = (pMsg->msgType == TDMT_SCH_FETCH_RSP || pMsg->msgType == TDMT_SCH_MERGE_FETCH_RSP);
    if (transfer) {
      buf.pData = pMsg->pCont;
      buf.rpcOwned = 1;
      pMsg->pCont = NULL;
    } else {
      buf.pData = taosMemoryCalloc(1, pMsg->contLen);
      if (buf.pData == NULL) {
        pMsg->code = terrno;
      } else {
        (void)memcpy(buf.pData, pMsg->pCont, pMsg->contLen);
      }
    }
  }

  (void)pSendInfo->fp(pSendInfo->param, &buf, pMsg->code);

  if (pTscObj) {
    int32_t code = taosReleaseRef(clientReqRefPool, pSendInfo->requestObjRefId);
    if (TSDB_CODE_SUCCESS != code) {
      tscError("doProcessMsgFromServer taosReleaseRef failed");
      terrno = code;
      pMsg->code = code;
    }
  }

  rpcFreeCont(pMsg->pCont);
  destroySendMsgInfo(pSendInfo);
  return TSDB_CODE_SUCCESS;
}

int32_t doProcessMsgFromServer(void* param) {
  AsyncArg* arg = (AsyncArg*)param;
  int32_t   code = doProcessMsgFromServerImpl(&arg->msg, arg->pEpset);
  taosMemoryFree(arg);
  return code;
}

void processMsgFromServer(void* parent, SRpcMsg* pMsg, SEpSet* pEpSet) {
  int32_t code = 0;
  SEpSet* tEpSet = NULL;

  tscDebug("msg callback, ahandle %p", pMsg->info.ahandle);

  if (pEpSet != NULL) {
    tEpSet = taosMemoryCalloc(1, sizeof(SEpSet));
    if (NULL == tEpSet) {
      code = terrno;
      pMsg->code = terrno;
      goto _exit;
    }
    (void)memcpy((void*)tEpSet, (void*)pEpSet, sizeof(SEpSet));
  }

  // pMsg is response msg
  if (pMsg->msgType == TDMT_MND_CONNECT + 1) {
    // restore origin code
    if (pMsg->code == TSDB_CODE_RPC_SOMENODE_NOT_CONNECTED) {
      pMsg->code = TSDB_CODE_RPC_NETWORK_UNAVAIL;
    } else if (pMsg->code == TSDB_CODE_RPC_SOMENODE_BROKEN_LINK) {
      pMsg->code = TSDB_CODE_RPC_BROKEN_LINK;
    }
  } else {
    // uniform to one error code: TSDB_CODE_RPC_SOMENODE_NOT_CONNECTED
    if (pMsg->code == TSDB_CODE_RPC_SOMENODE_BROKEN_LINK) {
      pMsg->code = TSDB_CODE_RPC_SOMENODE_NOT_CONNECTED;
    }
  }

  AsyncArg* arg = taosMemoryCalloc(1, sizeof(AsyncArg));
  if (NULL == arg) {
    code = terrno;
    pMsg->code = code;
    goto _exit;
  }

  arg->msg = *pMsg;
  arg->pEpset = tEpSet;

  /*
   * Every response goes through the worker pool, so the copies and decodes of several FETCH
   * results run in parallel. Their stream order no longer depends on the order they are handled
   * here: the scheduler pairs each response with the fetch that asked for it (the request id is
   * echoed in the trace header) and hands blocks to the client strictly in request order.
   */
  code = taosAsyncExec(doProcessMsgFromServer, arg, NULL);
  if (code != 0) {
    pMsg->code = code;
    taosMemoryFree(arg);
    goto _exit;
  }
  return;

_exit:
  tscError("failed to sched msg to tsc since %s", tstrerror(code));
  code = doProcessMsgFromServerImpl(pMsg, tEpSet);
  if (code != 0) {
    tscError("failed to sched msg to tsc, tsc ready quit");
  }
}

/*
 * The three credential-bearing connect variants are recorded as diagnostic events
 * only: the secret (TOTP code, auth string, token) is never passed to the recorder,
 * so replay cannot reissue these calls and rejects such a session before dispatch
 * (DS 6.7.1). What IS recorded is endpoint/user/db/port and the API type, so the
 * trace shows which auth method the application actually used.
 *
 * The logical conn ID is minted here for the same reason taos_connect mints one.
 * A running recorder covers nested connects whose own BEGIN was skipped but whose
 * later queries are outermost. A recorded token covers the shutdown transition while
 * the real connect is in flight. Both paths require a non-zero CONN_ID (TS API007).
 */
TAOS* taos_connect_totp(const char* ip, const char* user, const char* pass, const char* totp, const char* db,
                        uint16_t port) {
  tscInfo("try to connect to %s:%u by totp, user:%s db:%s", ip, port, user, db);
  if (user == NULL) {
    user = TSDB_DEFAULT_USER;
  }

  if (pass == NULL) {
    pass = TSDB_DEFAULT_PASS;
  }

  (void)taos_init();
  SWorkloadCallToken wlrTok = {0};
  WLR_API_BEGIN_CONNECT_TYPED(&wlrTok, WLR_API_CONNECT_TOTP, ip, user, db, port);

  STscObj* pObj = NULL;
  int32_t  code = taos_connect_internal(ip, user, pass, totp, db, port, CONN_TYPE__QUERY, &pObj);
  if (TSDB_CODE_SUCCESS == code) {
    int64_t* rid = taosMemoryCalloc(1, sizeof(int64_t));
    if (NULL == rid) {
      tscError("out of memory when taos_connect_totp to %s:%u, user:%s db:%s", ip, port, user, db);
      /* Explicit rather than terrno: the connect above succeeded, so terrno holds
       * whatever that path last set. taosMemoryCalloc does set OOM, but naming the
       * code keeps the recorded value correct regardless of intervening calls. */
      WLR_API_END_CODE(&wlrTok, TSDB_CODE_OUT_OF_MEMORY);
      /* The connection succeeded, so it must be released before bailing out -- as the
       * taos_connect_auth path below already does. Pre-existing leak, fixed here
       * because this function is being touched anyway. */
      taos_close_internal(pObj);
      terrno = TSDB_CODE_OUT_OF_MEMORY;
      return NULL;
    }
    *rid = pObj->id;
    wlrConnectComplete(&wlrTok, &pObj->wlrConnId);
    return (TAOS*)rid;
  } else {
    terrno = code;
  }

  WLR_API_END_CODE(&wlrTok, code);
  return NULL;
}

int taos_connect_test(const char* ip, const char* user, const char* pass, const char* totp, const char* db,
                      uint16_t port) {
  tscInfo("try to test connect to %s:%u by totp, user:%s db:%s", ip, port, user, db);
  if (user == NULL) {
    user = TSDB_DEFAULT_USER;
  }

  if (pass == NULL) {
    pass = TSDB_DEFAULT_PASS;
  }

  STscObj* pObj = NULL;
  return taos_connect_internal(ip, user, pass, totp, db, port, CONN_TYPE__AUTH_TEST, &pObj);
}

TAOS* taos_connect_token(const char* ip, const char* token, const char* db, uint16_t port) {
  tscInfo("try to connect to %s:%u by token, db:%s", ip, port, db);

  (void)taos_init();
  /* No user is supplied by this API -- the token carries the identity. NULL is
   * recorded as-is rather than invented. */
  SWorkloadCallToken wlrTok = {0};
  WLR_API_BEGIN_CONNECT_TYPED(&wlrTok, WLR_API_CONNECT_TOKEN, ip, NULL, db, port);

  STscObj* pObj = NULL;
  int32_t  code = taos_connect_by_auth(ip, NULL, token, NULL, db, port, CONN_TYPE__QUERY, &pObj);
  if (TSDB_CODE_SUCCESS == code) {
    int64_t* rid = taosMemoryCalloc(1, sizeof(int64_t));
    if (NULL == rid) {
      tscError("out of memory when taos_connect_token to %s:%u db:%s", ip, port, db);
      /* Explicit rather than terrno: the connect above succeeded, so terrno holds
       * whatever that path last set. taosMemoryCalloc does set OOM, but naming the
       * code keeps the recorded value correct regardless of intervening calls. */
      WLR_API_END_CODE(&wlrTok, TSDB_CODE_OUT_OF_MEMORY);
      /* The connection succeeded, so it must be released before bailing out -- as the
       * taos_connect_auth path below already does. Pre-existing leak, fixed here
       * because this function is being touched anyway. */
      taos_close_internal(pObj);
      terrno = TSDB_CODE_OUT_OF_MEMORY;
      return NULL;
    }
    *rid = pObj->id;
    wlrConnectComplete(&wlrTok, &pObj->wlrConnId);
    return (TAOS*)rid;
  } else {
    terrno = code;
  }

  WLR_API_END_CODE(&wlrTok, code);
  return NULL;
}

TAOS* taos_connect_auth(const char* ip, const char* user, const char* auth, const char* db, uint16_t port) {
  tscInfo("try to connect to %s:%u by auth, user:%s db:%s", ip, port, user, db);
  if (user == NULL) {
    user = TSDB_DEFAULT_USER;
  }

  (void)taos_init();
  /* Recorded before the auth check, so a rejected attempt still appears in the
   * trace. taos_connect_totp and taos_connect_token have no such early return and
   * always open a token; leaving this one behind the validation meant an application
   * calling with no auth info produced an untraced connect, which is exactly the
   * failure an operator would come to the recording to explain. The secret is not an
   * argument here either way (FS 6.2) -- only endpoint/user/db/port are recorded. */
  SWorkloadCallToken wlrTok = {0};
  WLR_API_BEGIN_CONNECT_TYPED(&wlrTok, WLR_API_CONNECT_AUTH, ip, user, db, port);

  if (auth == NULL) {
    tscError("No auth info is given, failed to connect to server");
    terrno = TSDB_CODE_INVALID_PARA;
    WLR_API_END_CODE(&wlrTok, TSDB_CODE_INVALID_PARA);
    return NULL;
  }

  STscObj* pObj = NULL;
  int32_t  code = taos_connect_by_auth(ip, user, auth, NULL, db, port, CONN_TYPE__QUERY, &pObj);
  if (TSDB_CODE_SUCCESS == code) {
    int64_t* rid = taosMemoryCalloc(1, sizeof(int64_t));
    if (NULL == rid) {
      tscError("out of memory when taos connect to %s:%u, user:%s db:%s", ip, port, user, db);
      /* Explicit rather than terrno: see the note on the other connect OOM paths. */
      WLR_API_END_CODE(&wlrTok, TSDB_CODE_OUT_OF_MEMORY);
      taos_close_internal(pObj);
      terrno = TSDB_CODE_OUT_OF_MEMORY;
      return NULL;
    }
    *rid = pObj->id;
    wlrConnectComplete(&wlrTok, &pObj->wlrConnId);
    return (TAOS*)rid;
  } else {
    terrno = code;
  }

  WLR_API_END_CODE(&wlrTok, code);
  return NULL;
}

static int32_t getResultSchemaBytes(int8_t type, int32_t bytes, bool isStmt) {
  // BLOB field bytes already represent the maximum encoded value size,
  // including BLOBSTR_HEADER_SIZE.
  if (isStmt || IS_STR_DATA_BLOB(type)) return bytes;
  if (type == TSDB_DATA_TYPE_JSON) return tDataTypes[type].bytes;
  return calcSchemaBytesFromTypeBytes(type, bytes, false);
}

void doSetOneRowPtr(SReqResultInfo* pResultInfo) {
  for (int32_t i = 0; i < pResultInfo->numOfCols; ++i) {
    SResultColumn* pCol = &pResultInfo->pCol[i];

    int32_t type = pResultInfo->fields[i].type;
    int32_t schemaBytes = getResultSchemaBytes(type, pResultInfo->userFields[i].bytes, false);

    if (IS_VAR_DATA_TYPE(type)) {
      if (!IS_VAR_NULL_TYPE(type, schemaBytes) && pCol->offset[pResultInfo->current] != -1) {
        char* pStart = pResultInfo->pCol[i].offset[pResultInfo->current] + pResultInfo->pCol[i].pData;

        // setResultDataPtr already validated the cell against the encoded
        // column buffer. Virtual columns may contain complete source values
        // wider than the declared result field; preserve their actual length.
        int32_t cellLen = IS_STR_DATA_BLOB(type) ? blobDataLen(pStart) : varDataLen(pStart);
        pResultInfo->length[i] = cellLen;
        pResultInfo->row[i] = IS_STR_DATA_BLOB(type) ? blobDataVal(pStart) : varDataVal(pStart);
      } else {
        pResultInfo->row[i] = NULL;
        pResultInfo->length[i] = 0;
      }
    } else {
      if (!colDataIsNull_f(pCol, pResultInfo->current)) {
        pResultInfo->row[i] = pResultInfo->pCol[i].pData + schemaBytes * pResultInfo->current;
        pResultInfo->length[i] = schemaBytes;
      } else {
        pResultInfo->row[i] = NULL;
        pResultInfo->length[i] = 0;
      }
    }
  }
}

static bool tscPrefetchUsable(SRequestObj* pRequest);
static void tscPrefetchIssue(SRequestObj* pRequest);
static bool tscPrefetchBlockingTake(SRequestObj* pRequest, void** ppRsp, int32_t* pCode, int8_t* pOwned);
static void tscFreeRspBuf(void* p, int8_t rpcOwned);

void* doFetchRows(SRequestObj* pRequest, bool setupOneRowPtr, bool convertUcs4) {
  if (pRequest == NULL) {
    return NULL;
  }

  SReqResultInfo* pResultInfo = &pRequest->body.resInfo;
  if (pResultInfo->pData == NULL || pResultInfo->current >= pResultInfo->numOfRows) {
    // All data has returned to App already, no need to try again
    if (pResultInfo->completed) {
      pResultInfo->numOfRows = 0;
      return NULL;
    }

    SReqResultInfo* pResInfo = &pRequest->body.resInfo;
    SSchedulerReq   req = {.syncReq = true, .pFetchRes = (void**)&pResInfo->pData};

    pRequest->code = schedulerFetchRows(pRequest->body.queryJob, &req);
    if (pRequest->code != TSDB_CODE_SUCCESS) {
      pResultInfo->numOfRows = 0;
      return NULL;
    }

    pRequest->code = setQueryResultFromRsp(&pRequest->body.resInfo, (const SRetrieveTableRsp*)pResInfo->pData,
                                           convertUcs4, pRequest->stmtBindVersion > 0);
    if (pRequest->code != TSDB_CODE_SUCCESS) {
      pResultInfo->numOfRows = 0;
      return NULL;
    }

    tscDebug("req:0x%" PRIx64 ", fetch results, numOfRows:%" PRId64 " total Rows:%" PRId64
             ", complete:%d, QID:0x%" PRIx64,
             pRequest->self, pResInfo->numOfRows, pResInfo->totalRows, pResInfo->completed, pRequest->requestId);

    STscObj*            pTscObj = pRequest->pTscObj;
    SAppClusterSummary* pActivity = &pTscObj->pAppInfo->summary;
    (void)atomic_add_fetch_64((int64_t*)&pActivity->fetchBytes, pRequest->body.resInfo.payloadLen);

    if (pResultInfo->numOfRows == 0) {
      return NULL;
    }
  }

  if (setupOneRowPtr) {
    doSetOneRowPtr(pResultInfo);
    pResultInfo->current += 1;
  }

  return pResultInfo->row;
}

static void syncFetchFn(void* param, TAOS_RES* res, int32_t numOfRows) {
  tsem_t* sem = param;
  if (TSDB_CODE_SUCCESS != tsem_post(sem)) {
    tscError("failed to post sem, code:%s", terrstr());
  }
}

void* doAsyncFetchRows(SRequestObj* pRequest, bool setupOneRowPtr, bool convertUcs4) {
  if (pRequest == NULL) {
    return NULL;
  }

  SReqResultInfo* pResultInfo = &pRequest->body.resInfo;
  if (pResultInfo->pData == NULL || pResultInfo->current >= pResultInfo->numOfRows) {
    // All data has returned to App already, no need to try again
    if (pResultInfo->completed) {
      pResultInfo->numOfRows = 0;
      CLIENT_CLOSE_REQUEST_FETCH_IF_ENTERED(pRequest);
      return NULL;
    }

    pResultInfo->convertUcs4 = convertUcs4;
    if (tscPrefetchUsable(pRequest)) {
      void*   rsp = NULL;
      int32_t fetchCode = TSDB_CODE_SUCCESS;
      int8_t  rspOwned = 0;
      if (!tscPrefetchBlockingTake(pRequest, &rsp, &fetchCode, &rspOwned)) {
        pResultInfo->numOfRows = 0;
        return NULL;
      }
      if (fetchCode != TSDB_CODE_SUCCESS || rsp == NULL) {
        tscFreeRspBuf(rsp, rspOwned);
        pRequest->code = fetchCode != TSDB_CODE_SUCCESS ? fetchCode : TSDB_CODE_APP_ERROR;
        pResultInfo->numOfRows = 0;
        return NULL;
      }
      pRequest->code = setQueryResultFromRspOwned(pResultInfo, (const SRetrieveTableRsp*)rsp, convertUcs4,
                                                  pRequest->stmtBindVersion > 0, rspOwned);
      if (pRequest->code != TSDB_CODE_SUCCESS) {
        pResultInfo->numOfRows = 0;
        return NULL;
      }
      STscObj* pTscObj = pRequest->pTscObj;
      SAppClusterSummary* pActivity = &pTscObj->pAppInfo->summary;
      (void)atomic_add_fetch_64((int64_t*)&pActivity->fetchBytes, pRequest->body.resInfo.payloadLen);
      if (!pResultInfo->completed) tscPrefetchIssue(pRequest);
    } else {
      tsem_t sem;
      if (TSDB_CODE_SUCCESS != tsem_init(&sem, 0, 0)) {
        tscError("failed to init sem, code:%s", terrstr());
      }
      taos_fetch_rows_a(pRequest, syncFetchFn, &sem);
      if (TSDB_CODE_SUCCESS != tsem_wait(&sem)) {
        tscError("failed to wait sem, code:%s", terrstr());
      }
      if (TSDB_CODE_SUCCESS != tsem_destroy(&sem)) {
        tscError("failed to destroy sem, code:%s", terrstr());
      }
      pRequest->inCallback = false;
    }
  }

  if (pResultInfo->numOfRows == 0 || pRequest->code != TSDB_CODE_SUCCESS) {
    return NULL;
  } else {
    if (setupOneRowPtr) {
      doSetOneRowPtr(pResultInfo);
      pResultInfo->current += 1;
    }

    return pResultInfo->row;
  }
}

static int32_t doPrepareResPtr(SReqResultInfo* pResInfo) {
  if (pResInfo->row == NULL) {
    pResInfo->row = taosMemoryCalloc(pResInfo->numOfCols, POINTER_BYTES);
    pResInfo->pCol = taosMemoryCalloc(pResInfo->numOfCols, sizeof(SResultColumn));
    pResInfo->length = taosMemoryCalloc(pResInfo->numOfCols, sizeof(int32_t));
    pResInfo->convertBuf = taosMemoryCalloc(pResInfo->numOfCols, POINTER_BYTES);

    if (pResInfo->row == NULL || pResInfo->pCol == NULL || pResInfo->length == NULL || pResInfo->convertBuf == NULL) {
      taosMemoryFree(pResInfo->row);
      taosMemoryFree(pResInfo->pCol);
      taosMemoryFree(pResInfo->length);
      taosMemoryFree(pResInfo->convertBuf);
      return terrno;
    }
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t convertNcharColumn(SResultColumn* col, char** buffer,
                                  int32_t rows, int32_t capacity,
                                  iconv_t conv) {
  // Keep the wire offsets intact until the whole converted column fits.
  uint64_t offsetsSize = (uint64_t)rows * sizeof(int32_t);
  if (offsetsSize > SIZE_MAX) return TSDB_CODE_OUT_OF_MEMORY;
  int64_t maxCapacity = TMIN((uint64_t)INT32_MAX, SIZE_MAX - offsetsSize);
  if (capacity > maxCapacity) return TSDB_CODE_OUT_OF_MEMORY;
  for (;;) {
    char* result = taosMemoryRealloc(*buffer, (size_t)offsetsSize + capacity);
    if (result == NULL) return terrno;
    *buffer = result;
    int32_t* offsets = (int32_t*)result;
    char* data = result + offsetsSize;
    int32_t used = 0;
    int32_t row = 0;
    for (; row < rows; ++row) {
      if (col->offset[row] == -1) {
        offsets[row] = -1;
        continue;
      }
      int32_t available = capacity - used - (int32_t)VARSTR_HEADER_SIZE;
      if (available < 0) break;
      available = TMIN(available, UINT16_MAX);
      char* src = col->pData + col->offset[row];
      char* dst = data + used;
      int32_t len = taosUcs4ToMbsEx((TdUcs4*)varDataVal(src), varDataLen(src),
                                    varDataVal(dst), available, conv);
      if (len == TAOS_SYSTEM_ERROR(E2BIG) && available < UINT16_MAX) break;
      if (len < 0) return TSDB_CODE_TSC_INTERNAL_ERROR;
      offsets[row] = used;
      varDataSetLen(dst, len);
      used += (int32_t)VARSTR_HEADER_SIZE + len;
    }
    if (row == rows) {
      col->offset = offsets;
      col->pData = data;
      return TSDB_CODE_SUCCESS;
    }
    if (capacity == maxCapacity) return TSDB_CODE_TSC_INTERNAL_ERROR;
    capacity = (int32_t)TMIN((int64_t)capacity * 2, maxCapacity);
  }
}

static int32_t doConvertUCS4(SReqResultInfo* pResultInfo, int32_t* colLength) {
  SConvBorrow borrow;
  iconv_t conv = taosAcquireConv(&borrow, C2M, pResultInfo->charsetCxt);
  if (conv == (iconv_t)-1) return TSDB_CODE_TSC_INTERNAL_ERROR;

  int32_t code = TSDB_CODE_SUCCESS;
  for (int32_t i = 0; i < pResultInfo->numOfCols; ++i) {
    if (pResultInfo->fields[i].type != TSDB_DATA_TYPE_NCHAR ||
        colLength[i] <= 0) continue;
    SResultColumn* col = &pResultInfo->pCol[i];
    code = convertNcharColumn(col, &pResultInfo->convertBuf[i],
                              pResultInfo->numOfRows, colLength[i], conv);
    if (code != TSDB_CODE_SUCCESS) break;
    pResultInfo->row[i] = col->pData;
  }
  taosReleaseConv(borrow, conv, C2M);
  return code;
}

static int32_t convertDecimalType(SReqResultInfo* pResultInfo) {
  for (int32_t i = 0; i < pResultInfo->numOfCols; ++i) {
    TAOS_FIELD_E* pFieldE = pResultInfo->fields + i;
    TAOS_FIELD*   pField = pResultInfo->userFields + i;
    int32_t       type = pFieldE->type;
    int32_t       bufLen = 0;
    char*         p = NULL;
    if (!IS_DECIMAL_TYPE(type) || !pResultInfo->pCol[i].pData) {
      continue;
    } else {
      bufLen = 64;
      p = taosMemoryRealloc(pResultInfo->convertBuf[i], bufLen * pResultInfo->numOfRows);
      pFieldE->bytes = bufLen;
      pField->bytes = bufLen;
    }
    if (!p) return terrno;
    pResultInfo->convertBuf[i] = p;

    for (int32_t j = 0; j < pResultInfo->numOfRows; ++j) {
      int32_t code = decimalToStr((DecimalWord*)(pResultInfo->pCol[i].pData + j * tDataTypes[type].bytes), type,
                                  pFieldE->precision, pFieldE->scale, p, bufLen);
      p += bufLen;
      if (TSDB_CODE_SUCCESS != code) {
        return code;
      }
    }
    pResultInfo->pCol[i].pData = pResultInfo->convertBuf[i];
    pResultInfo->row[i] = pResultInfo->pCol[i].pData;
  }
  return 0;
}

int32_t getVersion1BlockMetaSize(const char* p, int32_t numOfCols) {
  return sizeof(int32_t) + sizeof(int32_t) + sizeof(int32_t) * 3 + sizeof(uint64_t) +
         numOfCols * (sizeof(int8_t) + sizeof(int32_t));
}

static int32_t validateResultBlockSchema(const SReqResultInfo* pResultInfo, bool isStmt) {
  const char* pData = pResultInfo->pData;
  int32_t     rows = 0;
  int32_t     cols = 0;
  memcpy(&rows, pData + sizeof(int32_t) * 2, sizeof(rows));
  memcpy(&cols, pData + sizeof(int32_t) * 3, sizeof(cols));
  if (rows != pResultInfo->numOfRows || cols != pResultInfo->numOfCols) {
    tscError("invalid result block dimensions, rows:%d/%" PRIu64 ", cols:%d/%u", rows,
             pResultInfo->numOfRows, cols, pResultInfo->numOfCols);
    return TSDB_CODE_INVALID_MSG;
  }

  size_t schemaOffset = sizeof(int32_t) * 5 + sizeof(uint64_t);
  for (int32_t i = 0; i < cols; ++i) {
    int8_t type = TSDB_DATA_TYPE_NULL;
    int32_t bytes = 0;
    memcpy(&type, pData + schemaOffset, sizeof(type));
    schemaOffset += sizeof(type);
    memcpy(&bytes, pData + schemaOffset, sizeof(bytes));
    schemaOffset += sizeof(bytes);

    const TAOS_FIELD_E* pField = &pResultInfo->fields[i];
    int32_t             schemaBytes = bytes;
    uint8_t             precision = 0;
    uint8_t             scale = 0;
    if (IS_DECIMAL_TYPE(type)) extractDecimalTypeInfoFromBytes(&schemaBytes, &precision, &scale);

    // Decimal conversion changes field bytes to the string buffer width.
    // Encoded blocks retain the physical decimal width across fetches.
    int32_t expectedBytes = IS_DECIMAL_TYPE(pField->type)
                                ? tDataTypes[pField->type].bytes
                                : getResultSchemaBytes(pField->type, pField->bytes, isStmt);
    // Variable-width block schemas describe storage chosen by the producer,
    // while result fields describe the SQL type. Constant folding may narrow
    // a block, and virtual columns may retain a wider source type. Validate
    // their offsets and value lengths against the payload, not field width.
    bool bytesMismatch = !IS_VAR_DATA_TYPE(type) && type != TSDB_DATA_TYPE_NULL && schemaBytes != expectedBytes;
    // Virtual-table sort blocks can omit decimal metadata (0/0). Conversion
    // uses the SQL result metadata in that case; reject explicit conflicts.
    bool decimalMismatch = IS_DECIMAL_TYPE(type) && pField->precision != 0 && (precision != 0 || scale != 0) &&
                           (precision != pField->precision || scale != pField->scale);
    if (type != pField->type || bytesMismatch || decimalMismatch) {
      tscError("result block schema mismatch at col:%d, type:%d/%d, bytes:%d/%d, precision:%u/%u, scale:%u/%u", i,
               type, pField->type, schemaBytes, expectedBytes, precision, pField->precision, scale, pField->scale);
      return TSDB_CODE_INVALID_MSG;
    }
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t addJsonBufferSize(size_t* pTotal, size_t bytes) {
  if (bytes > INT32_MAX || *pTotal > (size_t)INT32_MAX - bytes) return TSDB_CODE_INVALID_MSG;
  *pTotal += bytes;
  return TSDB_CODE_SUCCESS;
}

typedef struct {
  char*  value;
  size_t length;
} SJsonStringCacheEntry;

static void destroyJsonStringCache(SArray* cache) {
  if (cache == NULL) return;
  for (int32_t i = 0; i < taosArrayGetSize(cache); ++i) {
    SJsonStringCacheEntry* entry = taosArrayGet(cache, i);
    if (entry != NULL) taosMemoryFree(entry->value);
  }
  taosArrayDestroy(cache);
}

static int32_t estimateJsonLen(SReqResultInfo* pResultInfo, int32_t* pDataLen, SArray** jsonStringCache) {
  char*   p = (char*)pResultInfo->pData;
  int32_t blockVersion = *(int32_t*)p;
  int32_t numOfRows = pResultInfo->numOfRows;
  int32_t numOfCols = pResultInfo->numOfCols;
  int32_t cols = *(int32_t*)(p + sizeof(int32_t) * 3);
  if (numOfCols != cols) return TSDB_CODE_INVALID_MSG;

  size_t   len = (size_t)getVersion1BlockMetaSize(p, numOfCols);
  int32_t* colLength = (int32_t*)(p + len);
  int32_t  code = addJsonBufferSize(&len, (size_t)numOfCols * sizeof(int32_t));
  if (code != TSDB_CODE_SUCCESS) return code;

  char* pStart = p + len;
  for (int32_t i = 0; i < numOfCols; ++i) {
    int32_t colLen = blockVersion == BLOCK_VERSION_1 ? htonl(colLength[i]) : colLength[i];
    size_t  columnMetaLen = IS_VAR_DATA_TYPE(pResultInfo->fields[i].type)
                                ? (size_t)numOfRows * sizeof(int32_t)
                                : (size_t)BitmapLen(numOfRows);
    code = addJsonBufferSize(&len, columnMetaLen);
    if (code != TSDB_CODE_SUCCESS) return code;

    if (pResultInfo->fields[i].type == TSDB_DATA_TYPE_JSON) {
      int32_t* offset = (int32_t*)pStart;
      pStart += columnMetaLen;
      size_t estimateColLen = 0;
      for (int32_t j = 0; j < numOfRows; ++j) {
        if (offset[j] == -1 || (colLen == 0 && offset[j] == 0)) continue;
        if (offset[j] < 0 || offset[j] >= colLen) return TSDB_CODE_INVALID_MSG;

        char*  data = offset[j] + pStart;
        size_t jsonValueLen = 0;
        if (!blockDataValidateVariableValue(TSDB_DATA_TYPE_JSON, data, (size_t)(colLen - offset[j]),
                                            &jsonValueLen)) {
          return TSDB_CODE_INVALID_MSG;
        }

        int32_t jsonInnerType = *data;
        char*   jsonInnerData = data + CHAR_BYTES;
        size_t  convertedLen = 0;
        if (jsonInnerType == TSDB_DATA_TYPE_NULL) {
          convertedLen = VARSTR_HEADER_SIZE + strlen(TSDB_DATA_NULL_STR_L);
        } else if (tTagIsJson(data)) {
          char* jsonString = NULL;
          parseTagDatatoJson(data, &jsonString, pResultInfo->charsetCxt);
          if (jsonString == NULL) return terrno != 0 ? terrno : TSDB_CODE_TSC_INTERNAL_ERROR;
          size_t jsonStrLen = strlen(jsonString);
          if (jsonStrLen > TSDB_MAX_JSON_TAG_LEN - VARSTR_HEADER_SIZE) {
            taosMemoryFree(jsonString);
            return TSDB_CODE_INVALID_MSG;
          }
          SJsonStringCacheEntry entry = {.value = jsonString, .length = jsonStrLen};
          if (*jsonStringCache == NULL) {
            *jsonStringCache = taosArrayInit(0, sizeof(SJsonStringCacheEntry));
            if (*jsonStringCache == NULL) {
              taosMemoryFree(jsonString);
              return terrno;
            }
          }
          if (taosArrayPush(*jsonStringCache, &entry) == NULL) {
            taosMemoryFree(jsonString);
            return terrno != 0 ? terrno : TSDB_CODE_OUT_OF_MEMORY;
          }
          convertedLen = VARSTR_HEADER_SIZE + jsonStrLen;
        } else if (jsonInnerType == TSDB_DATA_TYPE_NCHAR) {
          convertedLen = varDataTLen(jsonInnerData) + CHAR_BYTES * 2;
        } else if (jsonInnerType == TSDB_DATA_TYPE_DOUBLE) {
          double value = 0;
          memcpy(&value, jsonInnerData, sizeof(value));
          int32_t printedLen = snprintf(NULL, 0, "%.9lf", value);
          if (printedLen < 0 || printedLen > TSDB_MAX_JSON_TAG_LEN - VARSTR_HEADER_SIZE) {
            return TSDB_CODE_INVALID_MSG;
          }
          convertedLen = VARSTR_HEADER_SIZE + (size_t)printedLen;
        } else if (jsonInnerType == TSDB_DATA_TYPE_BOOL) {
          convertedLen = VARSTR_HEADER_SIZE + 5;
        } else {
          return TSDB_CODE_INVALID_MSG;
        }
        code = addJsonBufferSize(&estimateColLen, convertedLen);
        if (code != TSDB_CODE_SUCCESS) return code;
      }
      code = addJsonBufferSize(&len, TMAX((size_t)colLen, estimateColLen));
    } else {
      pStart += columnMetaLen;
      code = addJsonBufferSize(&len, (size_t)colLen);
    }
    if (code != TSDB_CODE_SUCCESS) return code;
    pStart += colLen;
  }

  code = addJsonBufferSize(&len, sizeof(bool));
  if (code != TSDB_CODE_SUCCESS) return code;
  *pDataLen = (int32_t)len;
  return TSDB_CODE_SUCCESS;
}

static int32_t doConvertJson(SReqResultInfo* pResultInfo) {
  int32_t numOfRows = pResultInfo->numOfRows;
  int32_t numOfCols = pResultInfo->numOfCols;
  bool    needConvert = false;
  for (int32_t i = 0; i < numOfCols; ++i) {
    if (pResultInfo->fields[i].type == TSDB_DATA_TYPE_JSON) {
      needConvert = true;
      break;
    }
  }

  if (!needConvert) {
    return TSDB_CODE_SUCCESS;
  }

  tscDebug("start to convert form json format string");

  SArray* jsonStringCache = NULL;
  int32_t jsonStringCacheIndex = 0;
  char*   p = (char*)pResultInfo->pData;
  int32_t blockVersion = *(int32_t*)p;
  int32_t dataLen = 0;
  int32_t code = estimateJsonLen(pResultInfo, &dataLen, &jsonStringCache);
  if (code != TSDB_CODE_SUCCESS) goto _return;

  taosMemoryFreeClear(pResultInfo->convertJson);
  pResultInfo->convertJson = taosMemoryCalloc(1, dataLen);
  if (pResultInfo->convertJson == NULL) {
    code = terrno;
    goto _return;
  }
  char* p1 = pResultInfo->convertJson;

  size_t totalLen = 0;
  int32_t cols = *(int32_t*)(p + sizeof(int32_t) * 3);
  if (numOfCols != cols) {
    tscError("doConvertJson error: numOfCols:%d != cols:%d", numOfCols, cols);
    code = TSDB_CODE_TSC_INTERNAL_ERROR;
    goto _return;
  }

  int32_t len = getVersion1BlockMetaSize(p, numOfCols);
  (void)memcpy(p1, p, len);

  p += len;
  p1 += len;
  totalLen += len;

  len = sizeof(int32_t) * numOfCols;
  int32_t* colLength = (int32_t*)p;
  int32_t* colLength1 = (int32_t*)p1;
  (void)memcpy(p1, p, len);
  p += len;
  p1 += len;
  totalLen += len;

  char* pStart = p;
  char* pStart1 = p1;
  for (int32_t i = 0; i < numOfCols; ++i) {
    int32_t colLen = (blockVersion == BLOCK_VERSION_1) ? htonl(colLength[i]) : colLength[i];
    int32_t colLen1 = (blockVersion == BLOCK_VERSION_1) ? htonl(colLength1[i]) : colLength1[i];
    if (colLen >= dataLen) {
      tscError("doConvertJson error: colLen:%d >= dataLen:%d", colLen, dataLen);
      code = TSDB_CODE_TSC_INTERNAL_ERROR;
      goto _return;
    }
    if (pResultInfo->fields[i].type == TSDB_DATA_TYPE_JSON) {
      int32_t* offset = (int32_t*)pStart;
      int32_t* offset1 = (int32_t*)pStart1;
      len = numOfRows * sizeof(int32_t);
      (void)memcpy(pStart1, pStart, len);
      pStart += len;
      pStart1 += len;
      totalLen += len;

      len = 0;
      for (int32_t j = 0; j < numOfRows; ++j) {
        if (offset[j] == -1 || (colLen == 0 && offset[j] == 0)) {
          continue;
        }
        if (offset[j] < 0 || offset[j] >= colLen) {
          tscError("doConvertJson error: invalid offset:%d, colLen:%d", offset[j], colLen);
          code = TSDB_CODE_TSC_INTERNAL_ERROR;
          goto _return;
        }
        char*  data = offset[j] + pStart;
        size_t jsonValueLen = 0;
        if (!blockDataValidateVariableValue(TSDB_DATA_TYPE_JSON, data, (size_t)(colLen - offset[j]), &jsonValueLen)) {
          tscError("doConvertJson error: invalid json cell at offset:%d, colLen:%d", offset[j], colLen);
          code = TSDB_CODE_TSC_INTERNAL_ERROR;
          goto _return;
        }

        int32_t jsonInnerType = *data;
        char*   jsonInnerData = data + CHAR_BYTES;
        char    dst[TSDB_MAX_JSON_TAG_LEN] = {0};
        if (jsonInnerType == TSDB_DATA_TYPE_NULL) {
          (void)snprintf(varDataVal(dst), TSDB_MAX_JSON_TAG_LEN - VARSTR_HEADER_SIZE, "%s", TSDB_DATA_NULL_STR_L);
          varDataSetLen(dst, strlen(varDataVal(dst)));
        } else if (tTagIsJson(data)) {
          SJsonStringCacheEntry* entry = taosArrayGet(jsonStringCache, jsonStringCacheIndex++);
          if (entry == NULL || entry->value == NULL || entry->length > TSDB_MAX_JSON_TAG_LEN - VARSTR_HEADER_SIZE) {
            tscError("doConvertJson error: missing or invalid cached JSON string at index:%d",
                     jsonStringCacheIndex - 1);
            code = TSDB_CODE_TSC_INTERNAL_ERROR;
            goto _return;
          }
          varDataSetLen(dst, entry->length);
          memcpy(varDataVal(dst), entry->value, entry->length);
        } else if (jsonInnerType == TSDB_DATA_TYPE_NCHAR) {  // value -> "value"
          if (varDataLen(jsonInnerData) > TSDB_MAX_JSON_TAG_LEN - CHAR_BYTES * 2) {
            tscError("doConvertJson error: json nchar value too long:%u", varDataLen(jsonInnerData));
            code = TSDB_CODE_TSC_INTERNAL_ERROR;
            goto _return;
          }
          *(char*)varDataVal(dst) = '\"';
          char    tmp[TSDB_MAX_JSON_TAG_LEN] = {0};
          int32_t length = taosUcs4ToMbs((TdUcs4*)varDataVal(jsonInnerData), varDataLen(jsonInnerData), varDataVal(tmp),
                                         pResultInfo->charsetCxt);
          if (length <= 0) {
            length = 0;
          }
          int32_t escapeLength = escapeToPrinted(varDataVal(dst) + CHAR_BYTES, TSDB_MAX_JSON_TAG_LEN - CHAR_BYTES * 2,
                                                 varDataVal(tmp), length);
          if (escapeLength < 0) {
            tscError("doConvertJson error: escaped json value too long");
            code = TSDB_CODE_TSC_INTERNAL_ERROR;
            goto _return;
          }
          varDataSetLen(dst, escapeLength + CHAR_BYTES * 2);
          *(char*)POINTER_SHIFT(varDataVal(dst), escapeLength + CHAR_BYTES) = '\"';
        } else if (jsonInnerType == TSDB_DATA_TYPE_DOUBLE) {
          double jsonVd = 0;
          memcpy(&jsonVd, jsonInnerData, sizeof(jsonVd));
          (void)snprintf(varDataVal(dst), TSDB_MAX_JSON_TAG_LEN - VARSTR_HEADER_SIZE, "%.9lf", jsonVd);
          varDataSetLen(dst, strlen(varDataVal(dst)));
        } else if (jsonInnerType == TSDB_DATA_TYPE_BOOL) {
          (void)snprintf(varDataVal(dst), TSDB_MAX_JSON_TAG_LEN - VARSTR_HEADER_SIZE, "%s",
                         (*((char*)jsonInnerData) == 1) ? "true" : "false");
          varDataSetLen(dst, strlen(varDataVal(dst)));
        } else {
          tscError("doConvertJson error: invalid type:%d", jsonInnerType);
          code = TSDB_CODE_TSC_INTERNAL_ERROR;
          goto _return;
        }

        size_t convertedLen = varDataTLen(dst);
        if (totalLen + (size_t)len + convertedLen > (size_t)dataLen) {
          tscError("doConvertJson error: converted json exceeds estimate:%d", dataLen);
          code = TSDB_CODE_TSC_INTERNAL_ERROR;
          goto _return;
        }
        offset1[j] = len;
        (void)memcpy(pStart1 + len, dst, convertedLen);
        len += (int32_t)convertedLen;
      }
      colLen1 = len;
      totalLen += colLen1;
      colLength1[i] = (blockVersion == BLOCK_VERSION_1) ? htonl(len) : len;
    } else if (IS_VAR_DATA_TYPE(pResultInfo->fields[i].type)) {
      len = numOfRows * sizeof(int32_t);
      (void)memcpy(pStart1, pStart, len);
      pStart += len;
      pStart1 += len;
      totalLen += len;
      if (totalLen + (size_t)colLen > (size_t)dataLen) {
        tscError("doConvertJson error: column length:%d exceeds estimate:%d", colLen, dataLen);
        code = TSDB_CODE_TSC_INTERNAL_ERROR;
        goto _return;
      }
      totalLen += colLen;
      (void)memcpy(pStart1, pStart, colLen);
    } else {
      len = BitmapLen(pResultInfo->numOfRows);
      if (totalLen + (size_t)len + (size_t)colLen > (size_t)dataLen) {
        tscError("doConvertJson error: fixed column length:%d exceeds estimate:%d", colLen, dataLen);
        code = TSDB_CODE_TSC_INTERNAL_ERROR;
        goto _return;
      }
      (void)memcpy(pStart1, pStart, len);
      pStart += len;
      pStart1 += len;
      totalLen += len;
      totalLen += colLen;
      (void)memcpy(pStart1, pStart, colLen);
    }
    pStart += colLen;
    pStart1 += colLen1;
  }

  // Ensure the complete structure of the block, including the blankfill field,
  // even though it is not used on the client side.
  // (void)memcpy(pStart1, pStart, sizeof(bool));
  if (totalLen + sizeof(bool) > (size_t)dataLen) {
    tscError("doConvertJson error: total length:%zu exceeds estimate:%d", totalLen + sizeof(bool), dataLen);
    code = TSDB_CODE_TSC_INTERNAL_ERROR;
    goto _return;
  }
  totalLen += sizeof(bool);

  *(int32_t*)(pResultInfo->convertJson + 4) = (int32_t)totalLen;
  pResultInfo->pData = pResultInfo->convertJson;
  code = TSDB_CODE_SUCCESS;

_return:
  destroyJsonStringCache(jsonStringCache);
  return code;
}

int32_t setResultDataPtr(SReqResultInfo* pResultInfo, bool convertUcs4, bool isStmt) {
  bool convertForDecimal = convertUcs4;
  if (pResultInfo == NULL || pResultInfo->numOfCols <= 0 || pResultInfo->fields == NULL) {
    tscError("setResultDataPtr paras error");
    return TSDB_CODE_TSC_INTERNAL_ERROR;
  }

  if (pResultInfo->numOfRows == 0) {
    return TSDB_CODE_SUCCESS;
  }

  if (pResultInfo->pData == NULL) {
    tscError("setResultDataPtr error: pData is NULL");
    return TSDB_CODE_TSC_INTERNAL_ERROR;
  }

  if (pResultInfo->payloadLen <= 0) {
    tscError("setResultDataPtr error: invalid payloadLen:%d", pResultInfo->payloadLen);
    return TSDB_CODE_INVALID_MSG;
  }

  int32_t code = blockDataValidateEncoding(pResultInfo->pData, (size_t)pResultInfo->payloadLen);
  if (code != TSDB_CODE_SUCCESS) {
    tscError("setResultDataPtr error: invalid encoded result block");
    return code;
  }
  code = validateResultBlockSchema(pResultInfo, isStmt);
  if (code != TSDB_CODE_SUCCESS) return code;

  code = doPrepareResPtr(pResultInfo);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  code = doConvertJson(pResultInfo);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  char* p = (char*)pResultInfo->pData;

  // version:
  int32_t blockVersion = *(int32_t*)p;
  p += sizeof(int32_t);

  int32_t dataLen = *(int32_t*)p;
  p += sizeof(int32_t);

  int32_t rows = *(int32_t*)p;
  p += sizeof(int32_t);

  int32_t cols = *(int32_t*)p;
  p += sizeof(int32_t);

  if (rows != pResultInfo->numOfRows || cols != pResultInfo->numOfCols) {
    tscError("setResultDataPtr paras error:rows;%d numOfRows:%" PRId64 " cols:%d numOfCols:%d", rows,
             pResultInfo->numOfRows, cols, pResultInfo->numOfCols);
    return TSDB_CODE_TSC_INTERNAL_ERROR;
  }

  int32_t hasColumnSeg = *(int32_t*)p;
  p += sizeof(int32_t);

  uint64_t groupId = taosGetUInt64Aligned((uint64_t*)p);
  p += sizeof(uint64_t);

  // check fields
  for (int32_t i = 0; i < pResultInfo->numOfCols; ++i) {
    int8_t type = *(int8_t*)p;
    p += sizeof(int8_t);

    int32_t bytes = *(int32_t*)p;
    p += sizeof(int32_t);

    if (IS_DECIMAL_TYPE(type) && pResultInfo->fields[i].precision == 0) {
      extractDecimalTypeInfoFromBytes(&bytes, &pResultInfo->fields[i].precision, &pResultInfo->fields[i].scale);
    }
  }

  int32_t* colLength = (int32_t*)p;
  p += sizeof(int32_t) * pResultInfo->numOfCols;

  char* pStart = p;
  for (int32_t i = 0; i < pResultInfo->numOfCols; ++i) {
    if ((pStart - pResultInfo->pData) >= dataLen) {
      tscError("setResultDataPtr invalid offset over dataLen %d", dataLen);
      return TSDB_CODE_TSC_INTERNAL_ERROR;
    }
    if (blockVersion == BLOCK_VERSION_1) {
      colLength[i] = htonl(colLength[i]);
    }
    if (colLength[i] >= dataLen) {
      tscError("invalid colLength %d, dataLen %d", colLength[i], dataLen);
      return TSDB_CODE_TSC_INTERNAL_ERROR;
    }
    if (IS_INVALID_TYPE(pResultInfo->fields[i].type)) {
      tscError("invalid type %d", pResultInfo->fields[i].type);
      return TSDB_CODE_TSC_INTERNAL_ERROR;
    }
    if (IS_VAR_DATA_TYPE(pResultInfo->fields[i].type)) {
      pResultInfo->pCol[i].offset = (int32_t*)pStart;
      if (colLength[i] == 0) {
        // Older producers use zero offsets for an empty variable column.
        // Match blockDecode's NULL normalization before exposing row pointers.
        for (int32_t row = 0; row < pResultInfo->numOfRows; ++row) {
          pResultInfo->pCol[i].offset[row] = -1;
        }
      }
      pStart += pResultInfo->numOfRows * sizeof(int32_t);
    } else {
      pResultInfo->pCol[i].nullbitmap = pStart;
      pStart += BitmapLen(pResultInfo->numOfRows);
    }

    pResultInfo->pCol[i].pData = pStart;
    pResultInfo->length[i] =
        calcSchemaBytesFromTypeBytes(pResultInfo->fields[i].type, pResultInfo->fields[i].bytes, isStmt);
    pResultInfo->row[i] = pResultInfo->pCol[i].pData;

    pStart += colLength[i];
  }

  p = pStart;
  // bool blankFill = *(bool*)p;
  p += sizeof(bool);
  int32_t offset = p - pResultInfo->pData;
  if (offset > dataLen) {
    tscError("invalid offset %d, dataLen %d", offset, dataLen);
    return TSDB_CODE_TSC_INTERNAL_ERROR;
  }

#ifndef DISALLOW_NCHAR_WITHOUT_ICONV
  if (convertUcs4) {
    code = doConvertUCS4(pResultInfo, colLength);
  }
#endif
  if (TSDB_CODE_SUCCESS == code && convertForDecimal) {
    code = convertDecimalType(pResultInfo);
  }
  return code;
}

char* getDbOfConnection(STscObj* pObj) {
  terrno = TSDB_CODE_SUCCESS;
  char* p = NULL;
  (void)taosThreadMutexLock(&pObj->mutex);
  size_t len = strlen(pObj->db);
  if (len > 0) {
    p = taosStrndup(pObj->db, tListLen(pObj->db));
    if (p == NULL) {
      tscError("failed to taosStrndup db name");
    }
  }

  (void)taosThreadMutexUnlock(&pObj->mutex);
  return p;
}

void setConnectionDB(STscObj* pTscObj, const char* db) {
  if (db == NULL || pTscObj == NULL) {
    tscError("setConnectionDB para is NULL");
    return;
  }

  (void)taosThreadMutexLock(&pTscObj->mutex);
  tstrncpy(pTscObj->db, db, tListLen(pTscObj->db));
  // Switching to a local DB clears any active external source context
  pTscObj->extSource[0] = '\0';
  pTscObj->extNs1[0]    = '\0';
  pTscObj->extNs2[0]    = '\0';
  (void)taosThreadMutexUnlock(&pTscObj->mutex);
}

void setConnectionExtSource(STscObj* pTscObj, const char* srcName,
                            const char* ns1, const char* ns2) {
  if (pTscObj == NULL || srcName == NULL) return;
  (void)taosThreadMutexLock(&pTscObj->mutex);
  // Switching to an external source must drop the local DB context.
  // Otherwise subsequent 1-seg table refs are expanded to local_db.table
  // before parser-side external USE fallback gets a chance to run.
  pTscObj->db[0] = '\0';
  tstrncpy(pTscObj->extSource, srcName, sizeof(pTscObj->extSource));
  if (ns1 && ns1[0]) tstrncpy(pTscObj->extNs1, ns1, sizeof(pTscObj->extNs1));
  else pTscObj->extNs1[0] = '\0';
  if (ns2 && ns2[0]) tstrncpy(pTscObj->extNs2, ns2, sizeof(pTscObj->extNs2));
  else pTscObj->extNs2[0] = '\0';
  (void)taosThreadMutexUnlock(&pTscObj->mutex);
}

void resetConnectDB(STscObj* pTscObj) {
  if (pTscObj == NULL) {
    return;
  }

  (void)taosThreadMutexLock(&pTscObj->mutex);
  pTscObj->db[0] = 0;
  (void)taosThreadMutexUnlock(&pTscObj->mutex);
}

/* Release a fetch result by the allocator that produced it. */
static void tscFreeRspBuf(void* p, int8_t rpcOwned) {
  if (p == NULL) {
    return;
  }
  if (rpcOwned) {
    rpcFreeCont(p);
  } else {
    taosMemoryFree(p);
  }
}

int32_t setQueryResultFromRspOwned(SReqResultInfo* pResultInfo, const SRetrieveTableRsp* pRsp, bool convertUcs4,
                                   bool isStmt, int8_t rpcOwned) {
  if (pResultInfo == NULL || pRsp == NULL) {
    tscError("setQueryResultFromRsp paras is null");
    return TSDB_CODE_TSC_INTERNAL_ERROR;
  }

  tscFreeRspBuf((void*)pResultInfo->pRspMsg, pResultInfo->pRspRpcOwned);
  pResultInfo->pRspMsg = (const char*)pRsp;
  pResultInfo->pRspRpcOwned = rpcOwned;
  pResultInfo->numOfRows = htobe64(pRsp->numOfRows);
  pResultInfo->current = 0;
  pResultInfo->completed = (pRsp->completed == 1);
  pResultInfo->precision = pRsp->precision;

  // decompress data if needed
  int32_t payloadLen = htonl(pRsp->payloadLen);
  int32_t wirePayloadLen = htonl(pRsp->compLen);
  if (payloadLen < 0 || wirePayloadLen < 0) {
    tscError("setQueryResultFromRsp: invalid payloadLen:%d wirePayloadLen:%d", payloadLen, wirePayloadLen);
    return TSDB_CODE_TSC_INTERNAL_ERROR;
  }

  if (pRsp->compressed) {
    if (pResultInfo->decompBuf == NULL) {
      pResultInfo->decompBuf = taosMemoryMalloc(payloadLen);
      if (pResultInfo->decompBuf == NULL) {
        tscError("failed to prepare the decompress buffer, size:%d", payloadLen);
        return terrno;
      }
      pResultInfo->decompBufSize = payloadLen;
    } else {
      if (pResultInfo->decompBufSize < payloadLen) {
        char* p = taosMemoryRealloc(pResultInfo->decompBuf, payloadLen);
        if (p == NULL) {
          tscError("failed to prepare the decompress buffer, size:%d", payloadLen);
          return terrno;
        }

        pResultInfo->decompBuf = p;
        pResultInfo->decompBufSize = payloadLen;
      }
    }
  }

  if (payloadLen > 0) {
    if (payloadLen < PAYLOAD_PREFIX_LEN || wirePayloadLen < PAYLOAD_PREFIX_LEN) {
      tscError("setQueryResultFromRsp: invalid payloadLen:%d wirePayloadLen:%d", payloadLen, wirePayloadLen);
      return TSDB_CODE_TSC_INTERNAL_ERROR;
    }

    int32_t compLen = *(int32_t*)pRsp->data;
    int32_t rawLen = *(int32_t*)(pRsp->data + sizeof(int32_t));
    if (compLen < 0 || rawLen < 0 || compLen > rawLen) {
      tscError("setQueryResultFromRsp: invalid compLen:%d rawLen:%d", compLen, rawLen);
      return TSDB_CODE_TSC_INTERNAL_ERROR;
    }
    if (compLen > wirePayloadLen - PAYLOAD_PREFIX_LEN) {
      tscError("setQueryResultFromRsp: compLen:%d exceeds wire payload:%d", compLen, wirePayloadLen);
      return TSDB_CODE_TSC_INTERNAL_ERROR;
    }
    if (rawLen > payloadLen - PAYLOAD_PREFIX_LEN) {
      tscError("setQueryResultFromRsp: rawLen:%d exceeds payload:%d", rawLen, payloadLen);
      return TSDB_CODE_TSC_INTERNAL_ERROR;
    }

    char* pStart = (char*)pRsp->data + sizeof(int32_t) * 2;

    if (pRsp->compressed && compLen < rawLen) {
      if (rawLen > pResultInfo->decompBufSize) {
        tscError("setQueryResultFromRsp: rawLen:%d exceeds decompBuf size:%d", rawLen, pResultInfo->decompBufSize);
        return TSDB_CODE_TSC_INTERNAL_ERROR;
      }
      int32_t len = tsDecompressString(pStart, compLen, 1, pResultInfo->decompBuf, rawLen, ONE_STAGE_COMP, NULL, 0);
      if (len < 0) {
        tscError("tsDecompressString failed");
        return terrno ? terrno : TSDB_CODE_FAILED;
      }
      if (len != rawLen) {
        tscError("tsDecompressString failed, len:%d != rawLen:%d", len, rawLen);
        return TSDB_CODE_TSC_INTERNAL_ERROR;
      }
      pResultInfo->pData = pResultInfo->decompBuf;
      pResultInfo->payloadLen = rawLen;
    } else {
      pResultInfo->pData = pStart;
      pResultInfo->payloadLen = rawLen;
      if (wirePayloadLen != payloadLen) {
        tscError("pRsp->compLen:%d != pRsp->payloadLen:%d", pRsp->compLen, pRsp->payloadLen);
        return TSDB_CODE_TSC_INTERNAL_ERROR;
      }
    }
  }

  // TODO handle the compressed case
  pResultInfo->totalRows += pResultInfo->numOfRows;

  int32_t code = setResultDataPtr(pResultInfo, convertUcs4, isStmt);
  return code;
}

int32_t setQueryResultFromRsp(SReqResultInfo* pResultInfo, const SRetrieveTableRsp* pRsp, bool convertUcs4,
                              bool isStmt) {
  return setQueryResultFromRspOwned(pResultInfo, pRsp, convertUcs4, isStmt, 0);
}

TSDB_SERVER_STATUS taos_check_server_status(const char* fqdn, int port, char* details, int maxlen) {
  TSDB_SERVER_STATUS code = TSDB_SRV_STATUS_UNAVAILABLE;
  void*              clientRpc = NULL;
  SServerStatusRsp   statusRsp = {0};
  SEpSet             epSet = {.inUse = 0, .numOfEps = 1};
  SRpcMsg  rpcMsg = {.info.ahandle = (void*)0x9527, .info.notFreeAhandle = 1, .msgType = TDMT_DND_SERVER_STATUS};
  SRpcMsg  rpcRsp = {0};
  SRpcInit rpcInit = {0};
  char     pass[TSDB_PASSWORD_LEN + 1] = {0};

  rpcInit.label = "CHK";
  rpcInit.numOfThreads = 1;
  rpcInit.cfp = NULL;
  rpcInit.sessions = 16;
  rpcInit.connType = TAOS_CONN_CLIENT;
  rpcInit.idleTime = tsShellActivityTimer * 1000;
  rpcInit.compressSize = tsCompressMsgSize;
  rpcInit.user = "_dnd";

  int32_t connLimitNum = tsNumOfRpcSessions / (tsNumOfRpcThreads * 3);
  connLimitNum = TMAX(connLimitNum, 10);
  connLimitNum = TMIN(connLimitNum, 500);
  rpcInit.connLimitNum = connLimitNum;
  rpcInit.timeToGetConn = tsTimeToGetAvailableConn;
  rpcInit.readTimeout = tsReadTimeout;
  rpcInit.ipv6 = tsEnableIpv6;
  rpcInit.enableSSL = tsEnableTLS;

  memcpy(rpcInit.caPath, tsTLSCaPath, strlen(tsTLSCaPath));
  memcpy(rpcInit.certPath, tsTLSSvrCertPath, strlen(tsTLSSvrCertPath));
  memcpy(rpcInit.keyPath, tsTLSSvrKeyPath, strlen(tsTLSSvrKeyPath));
  memcpy(rpcInit.cliCertPath, tsTLSCliCertPath, strlen(tsTLSCliCertPath));
  memcpy(rpcInit.cliKeyPath, tsTLSCliKeyPath, strlen(tsTLSCliKeyPath));

  if (TSDB_CODE_SUCCESS != taosVersionStrToInt(td_version, &rpcInit.compatibilityVer)) {
    tscError("failed to convert taos version from str to int, errcode:%s", terrstr());
    goto _OVER;
  }

  clientRpc = rpcOpen(&rpcInit);
  if (clientRpc == NULL) {
    code = terrno;
    tscError("failed to init server status client since %s", tstrerror(code));
    goto _OVER;
  }

  if (fqdn == NULL) {
    fqdn = tsLocalFqdn;
  }

  if (port == 0) {
    port = tsServerPort;
  }

  tstrncpy(epSet.eps[0].fqdn, fqdn, TSDB_FQDN_LEN);
  epSet.eps[0].port = (uint16_t)port;
  int32_t ret = rpcSendRecv(clientRpc, &epSet, &rpcMsg, &rpcRsp);
  if (TSDB_CODE_SUCCESS != ret) {
    tscError("failed to send recv since %s", tstrerror(ret));
    goto _OVER;
  }

  if (rpcRsp.code != 0 || rpcRsp.contLen <= 0 || rpcRsp.pCont == NULL) {
    tscError("failed to send server status req since %s", terrstr());
    goto _OVER;
  }

  if (tDeserializeSServerStatusRsp(rpcRsp.pCont, rpcRsp.contLen, &statusRsp) != 0) {
    tscError("failed to parse server status rsp since %s", terrstr());
    goto _OVER;
  }

  code = statusRsp.statusCode;
  if (details != NULL) {
    tstrncpy(details, statusRsp.details, maxlen);
  }

_OVER:
  if (clientRpc != NULL) {
    rpcClose(clientRpc);
  }
  if (rpcRsp.pCont != NULL) {
    rpcFreeCont(rpcRsp.pCont);
  }
  return code;
}

int32_t appendTbToReq(SHashObj* pHash, int32_t pos1, int32_t len1, int32_t pos2, int32_t len2, const char* str,
                      int32_t acctId, char* db) {
  SName name = {0};

  if (len1 <= 0) {
    return -1;
  }

  const char* dbName = db;
  const char* tbName = NULL;
  int32_t     dbLen = 0;
  int32_t     tbLen = 0;
  if (len2 > 0) {
    dbName = str + pos1;
    dbLen = len1;
    tbName = str + pos2;
    tbLen = len2;
  } else {
    dbLen = strlen(db);
    tbName = str + pos1;
    tbLen = len1;
  }

  if (dbLen <= 0 || tbLen <= 0) {
    return -1;
  }

  if (tNameSetDbName(&name, acctId, dbName, dbLen)) {
    return -1;
  }

  if (tNameAddTbName(&name, tbName, tbLen)) {
    return -1;
  }

  char dbFName[TSDB_DB_FNAME_LEN] = {0};
  (void)snprintf(dbFName, TSDB_DB_FNAME_LEN, "%d.%.*s", acctId, dbLen, dbName);

  STablesReq* pDb = taosHashGet(pHash, dbFName, strlen(dbFName));
  if (pDb) {
    if (NULL == taosArrayPush(pDb->pTables, &name)) {
      return terrno ? terrno : TSDB_CODE_OUT_OF_MEMORY;
    }
  } else {
    STablesReq db;
    db.pTables = taosArrayInit(20, sizeof(SName));
    if (NULL == db.pTables) {
      return terrno;
    }
    tstrncpy(db.dbFName, dbFName, TSDB_DB_FNAME_LEN);
    if (NULL == taosArrayPush(db.pTables, &name)) {
      return terrno;
    }
    TSC_ERR_RET(taosHashPut(pHash, dbFName, strlen(dbFName), &db, sizeof(db)));
  }

  return TSDB_CODE_SUCCESS;
}

int32_t transferTableNameList(const char* tbList, int32_t acctId, char* dbName, SArray** pReq) {
  SHashObj* pHash = taosHashInit(3, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_NO_LOCK);
  if (NULL == pHash) {
    return terrno;
  }

  bool    inEscape = false;
  int32_t code = 0;
  void*   pIter = NULL;

  int32_t vIdx = 0;
  int32_t vPos[2];
  int32_t vLen[2];

  (void)memset(vPos, -1, sizeof(vPos));
  (void)memset(vLen, 0, sizeof(vLen));

  for (int32_t i = 0;; ++i) {
    if (0 == *(tbList + i)) {
      if (vPos[vIdx] >= 0 && vLen[vIdx] <= 0) {
        vLen[vIdx] = i - vPos[vIdx];
      }

      code = appendTbToReq(pHash, vPos[0], vLen[0], vPos[1], vLen[1], tbList, acctId, dbName);
      if (code) {
        goto _return;
      }

      break;
    }

    if ('`' == *(tbList + i)) {
      inEscape = !inEscape;
      if (!inEscape) {
        if (vPos[vIdx] >= 0) {
          vLen[vIdx] = i - vPos[vIdx];
        } else {
          goto _return;
        }
      }

      continue;
    }

    if (inEscape) {
      if (vPos[vIdx] < 0) {
        vPos[vIdx] = i;
      }
      continue;
    }

    if ('.' == *(tbList + i)) {
      if (vPos[vIdx] < 0) {
        goto _return;
      }
      if (vLen[vIdx] <= 0) {
        vLen[vIdx] = i - vPos[vIdx];
      }
      vIdx++;
      if (vIdx >= 2) {
        goto _return;
      }
      continue;
    }

    if (',' == *(tbList + i)) {
      if (vPos[vIdx] < 0) {
        goto _return;
      }
      if (vLen[vIdx] <= 0) {
        vLen[vIdx] = i - vPos[vIdx];
      }

      code = appendTbToReq(pHash, vPos[0], vLen[0], vPos[1], vLen[1], tbList, acctId, dbName);
      if (code) {
        goto _return;
      }

      (void)memset(vPos, -1, sizeof(vPos));
      (void)memset(vLen, 0, sizeof(vLen));
      vIdx = 0;
      continue;
    }

    if (' ' == *(tbList + i) || '\r' == *(tbList + i) || '\t' == *(tbList + i) || '\n' == *(tbList + i)) {
      if (vPos[vIdx] >= 0 && vLen[vIdx] <= 0) {
        vLen[vIdx] = i - vPos[vIdx];
      }
      continue;
    }

    if (('a' <= *(tbList + i) && 'z' >= *(tbList + i)) || ('A' <= *(tbList + i) && 'Z' >= *(tbList + i)) ||
        ('0' <= *(tbList + i) && '9' >= *(tbList + i)) || ('_' == *(tbList + i))) {
      if (vLen[vIdx] > 0) {
        goto _return;
      }
      if (vPos[vIdx] < 0) {
        vPos[vIdx] = i;
      }
      continue;
    }

    goto _return;
  }

  int32_t dbNum = taosHashGetSize(pHash);
  *pReq = taosArrayInit(dbNum, sizeof(STablesReq));
  if (NULL == pReq) {
    TSC_ERR_JRET(terrno);
  }
  pIter = taosHashIterate(pHash, NULL);
  while (pIter) {
    STablesReq* pDb = (STablesReq*)pIter;
    if (NULL == taosArrayPush(*pReq, pDb)) {
      TSC_ERR_JRET(terrno);
    }
    pIter = taosHashIterate(pHash, pIter);
  }

  taosHashCleanup(pHash);

  return TSDB_CODE_SUCCESS;

_return:

  terrno = TSDB_CODE_TSC_INVALID_OPERATION;

  pIter = taosHashIterate(pHash, NULL);
  while (pIter) {
    STablesReq* pDb = (STablesReq*)pIter;
    taosArrayDestroy(pDb->pTables);
    pIter = taosHashIterate(pHash, pIter);
  }

  taosHashCleanup(pHash);

  return terrno;
}

void syncCatalogFn(SMetaData* pResult, void* param, int32_t code) {
  SSyncQueryParam* pParam = param;
  pParam->pRequest->code = code;

  if (TSDB_CODE_SUCCESS != tsem_post(&pParam->sem)) {
    tscError("failed to post semaphore since %s", tstrerror(terrno));
  }
}

void syncQueryFn(void* param, void* res, int32_t code) {
  SSyncQueryParam* pParam = param;
  pParam->pRequest = res;

  if (pParam->pRequest) {
    pParam->pRequest->code = code;
    clientOperateReport(pParam->pRequest);
  }

  if (TSDB_CODE_SUCCESS != tsem_post(&pParam->sem)) {
    tscError("failed to post semaphore since %s", tstrerror(terrno));
  }
}

static uint64_t wlrCompletePendingAsyncFailure(int32_t code, bool fromAsyncWrapper) {
  if (!fromAsyncWrapper) return 0;
  SWorkloadCallToken token = {0};
  wlrTakePendingAsyncCall(&token.callId, &token.beginMonoNs, &token.apiType);
  if (token.callId == 0) return 0;
  token.recorded = true;
  SWorkloadDoneArgs done = {0};
  done.code = code;
  wlrAsyncDone(&token, &done);
  return token.callId;
}

static void wlrInvokeAsyncFailureCallback(__taos_async_fn_t fp, void *param, int32_t code,
                                          uint64_t parentCallId) {
  if (fp == NULL) return;
  SWlrCallbackScope scope;
  wlrCallbackScopeBegin(parentCallId, &scope);
  fp(param, NULL, code);
  wlrCallbackScopeEnd(&scope);
}

void taosAsyncQueryImpl(uint64_t connId, const char* sql, __taos_async_fn_t fp, void* param, bool validateOnly,
                        int8_t source, bool fromAsyncWrapper) {
  if (sql == NULL || NULL == fp) {
    terrno = TSDB_CODE_INVALID_PARA;
    uint64_t parentCallId = wlrCompletePendingAsyncFailure(terrno, fromAsyncWrapper);
    wlrInvokeAsyncFailureCallback(fp, param, terrno, parentCallId);

    return;
  }

  size_t sqlLen = strlen(sql);
  if (sqlLen > (size_t)tsMaxSQLLength) {
    tscError("conn:0x%" PRIx64 ", sql string exceeds max length:%d", connId, tsMaxSQLLength);
    terrno = TSDB_CODE_TSC_EXCEED_SQL_LIMIT;
    uint64_t parentCallId = wlrCompletePendingAsyncFailure(terrno, fromAsyncWrapper);
    wlrInvokeAsyncFailureCallback(fp, param, terrno, parentCallId);
    return;
  }

  tscDebug("conn:0x%" PRIx64 ", taos_query execute, sql:%s", connId, sql);

  SRequestObj* pRequest = NULL;
  int32_t      code = buildRequest(connId, sql, sqlLen, param, validateOnly, &pRequest, 0);
  if (code != TSDB_CODE_SUCCESS) {
    terrno = code;
    uint64_t parentCallId = wlrCompletePendingAsyncFailure(terrno, fromAsyncWrapper);
    wlrInvokeAsyncFailureCallback(fp, param, terrno, parentCallId);
    return;
  }

  bool metricIncremented = false;
  code = connCheckAndUpateMetric(connId, &metricIncremented);
  if (code != TSDB_CODE_SUCCESS) {
    int32_t err = code;
    // The request was registered by buildRequest(); tear it down so its request
    // reference, connection reference and counters are returned. The concurrency
    // metric was not incremented on this path, and sessConcurrencyCounted is
    // still false, so doDestroyRequest() will not decrement it.
    destroyRequest(pRequest);
    terrno = err;
    uint64_t parentCallId = wlrCompletePendingAsyncFailure(terrno, fromAsyncWrapper);
    wlrInvokeAsyncFailureCallback(fp, param, terrno, parentCallId);
    return;
  }
  pRequest->sessConcurrencyCounted = metricIncremented;
  pRequest->sessPreflightDone = true;

  pRequest->source = source;
  pRequest->body.queryFp = fp;

  /* Taken, not read: consuming it prevents a later request on this thread from
   * inheriting the ID if that path was not recorded (DS 6.8). All preflight checks
   * are complete here. Once attached to pRequest, every doAsyncQuery failure path
   * reaches doRequestCallback, which emits wlrAsyncDone before invoking the user. */
  if (fromAsyncWrapper) {
    wlrTakePendingAsyncCall(&pRequest->wlrAsyncCallId, &pRequest->wlrAsyncBeginMonoNs,
                            &pRequest->wlrAsyncApiType);
  }

  doAsyncQuery(pRequest, CLIENT_META_REFRESH_NONE);
}

void taosAsyncQueryImplWithReqid(TAOS_STMT2 *stmt, uint64_t connId, const char* sql, __taos_async_fn_t fp, void* param, bool validateOnly,
                                 int64_t reqid, bool fromAsyncWrapper) {
  if (sql == NULL || NULL == fp) {
    terrno = TSDB_CODE_INVALID_PARA;
    uint64_t parentCallId = wlrCompletePendingAsyncFailure(terrno, fromAsyncWrapper);
    wlrInvokeAsyncFailureCallback(fp, param, terrno, parentCallId);

    return;
  }

  size_t sqlLen = strlen(sql);
  if (sqlLen > (size_t)tsMaxSQLLength) {
    tscError("conn:0x%" PRIx64 ", QID:0x%" PRIx64 ", sql string exceeds max length:%d", connId, reqid, tsMaxSQLLength);
    terrno = TSDB_CODE_TSC_EXCEED_SQL_LIMIT;
    uint64_t parentCallId = wlrCompletePendingAsyncFailure(terrno, fromAsyncWrapper);
    wlrInvokeAsyncFailureCallback(fp, param, terrno, parentCallId);
    return;
  }

  tscDebug("conn:0x%" PRIx64 ", taos_query execute, QID:0x%" PRIx64 ", sql:%s", connId, reqid, sql);

  SRequestObj* pRequest = NULL;
  int32_t      code = buildRequest(connId, sql, sqlLen, param, validateOnly, &pRequest, reqid);
  if (code != TSDB_CODE_SUCCESS) {
    terrno = code;
    uint64_t parentCallId = wlrCompletePendingAsyncFailure(terrno, fromAsyncWrapper);
    wlrInvokeAsyncFailureCallback(fp, param, terrno, parentCallId);
    return;
  }

  pRequest->literal_by_stmt2 = stmt;

  bool metricIncremented = false;
  code = connCheckAndUpateMetric(connId, &metricIncremented);

  if (code != TSDB_CODE_SUCCESS) {
    int32_t err = code;
    // Same cleanup as the non-reqid path: release the registered request
    // without decrementing concurrency that was never incremented.
    destroyRequest(pRequest);
    terrno = err;
    uint64_t parentCallId = wlrCompletePendingAsyncFailure(terrno, fromAsyncWrapper);
    wlrInvokeAsyncFailureCallback(fp, param, terrno, parentCallId);
    return;
  }
  pRequest->sessConcurrencyCounted = metricIncremented;
  pRequest->sessPreflightDone = true;

  pRequest->body.queryFp = fp;

  /* Successful requests carry the token to doRequestCallback. Preflight failures
   * consume it earlier, emit DONE, and invoke the synchronous failure callback in
   * the original call's callback scope. */
  if (fromAsyncWrapper) {
    wlrTakePendingAsyncCall(&pRequest->wlrAsyncCallId, &pRequest->wlrAsyncBeginMonoNs,
                            &pRequest->wlrAsyncApiType);
  }

  doAsyncQuery(pRequest, CLIENT_META_REFRESH_NONE);
}

TAOS_RES* taosQueryImpl(TAOS* taos, const char* sql, bool validateOnly, int8_t source) {
  if (getenv("TSDB_FETCH_LAT") != NULL) {
    fprintf(stderr, "QENTRY ts=%lld\n", (long long)taosGetTimestampUs());
  }
  if (NULL == taos) {
    terrno = TSDB_CODE_TSC_DISCONNECTED;
    return NULL;
  }

  SSyncQueryParam* param = taosMemoryCalloc(1, sizeof(SSyncQueryParam));
  if (NULL == param) {
    return NULL;
  }

  int32_t code = tsem_init(&param->sem, 0, 0);
  if (TSDB_CODE_SUCCESS != code) {
    taosMemoryFree(param);
    return NULL;
  }

  taosAsyncQueryImpl(*(int64_t*)taos, sql, syncQueryFn, param, validateOnly, source, false);
  code = tsem_wait(&param->sem);
  if (TSDB_CODE_SUCCESS != code) {
    taosMemoryFree(param);
    return NULL;
  }
  code = tsem_destroy(&param->sem);
  if (TSDB_CODE_SUCCESS != code) {
    tscError("failed to destroy semaphore since %s", tstrerror(code));
  }

  SRequestObj* pRequest = NULL;
  if (param->pRequest != NULL) {
    param->pRequest->syncQuery = true;
    pRequest = param->pRequest;
    param->pRequest->inCallback = false;
  }
  taosMemoryFree(param);

  // tscDebug("QID:0x%" PRIx64 ", taos_query end, conn:0x%" PRIx64 ", res:%p", pRequest ? pRequest->requestId : 0,
  //          *(int64_t*)taos, pRequest);

  return pRequest;
}

TAOS_RES* taosQueryImplWithReqid(TAOS* taos, const char* sql, bool validateOnly, int64_t reqid) {
  if (NULL == taos) {
    terrno = TSDB_CODE_TSC_DISCONNECTED;
    return NULL;
  }

  SSyncQueryParam* param = taosMemoryCalloc(1, sizeof(SSyncQueryParam));
  if (param == NULL) {
    return NULL;
  }
  int32_t code = tsem_init(&param->sem, 0, 0);
  if (TSDB_CODE_SUCCESS != code) {
    taosMemoryFree(param);
    return NULL;
  }

  taosAsyncQueryImplWithReqid(NULL, *(int64_t*)taos, sql, syncQueryFn, param, validateOnly, reqid, false);
  code = tsem_wait(&param->sem);
  if (TSDB_CODE_SUCCESS != code) {
    taosMemoryFree(param);
    return NULL;
  }
  SRequestObj* pRequest = NULL;
  if (param->pRequest != NULL) {
    param->pRequest->syncQuery = true;
    pRequest = param->pRequest;
  }
  taosMemoryFree(param);

  // tscDebug("QID:0x%" PRIx64 ", taos_query end, conn:0x%" PRIx64 ", res:%p", pRequest ? pRequest->requestId : 0,
  //   *(int64_t*)taos, pRequest);

  return pRequest;
}

/*
 * The fetch-ahead window: several FETCH requests in flight, responses parked raw in arrival
 * order. Delivery follows the two public interfaces: the synchronous API takes one block per
 * call, the asynchronous API registers its own callback which is invoked for the head block and
 * again after it returns when another block is already parked. Consumer callbacks live in
 * dedicated slots (never the shared body.fetchFp/userParam).
 */
#define TSC_FETCH_WINDOW 4
static void tscPrefetchCb(void* pResult, void* param, int32_t code, int8_t rpcOwned);
static void tscPrefetchPump(SRequestObj* pRequest);

static bool tscPrefetchUsable(SRequestObj* pRequest) {
  /* Pipelined fetching belongs to parallel execution. A serial plan keeps the original
   * one-fetch-at-a-time path (taosAsyncFetchImpl's non-prefetch branch), including the block
   * order guarantee that path provides. */
  return pRequest->body.execMode == QUERY_EXEC_MODE_SCHEDULE && pRequest->body.queryJob != 0 &&
         pRequest->body.resInfo.execRes.paraExecution;
}

/* Several end markers can be in the queue at once: the server hands the completed flag to
 * whichever request it serves last, and every request issued before the end was seen also gets
 * one. The marker that carries data is the real end of the stream (the last block rides on it);
 * the rest are empty end signals. Keep the one with the most rows, not simply the first:
 * responses arrive on several connections, so the empty marker can be queued ahead of the real
 * one. Caller holds prefetchLock. */
static void tscPrefetchHoldEnd(SRequestObj* pRequest, void* rsp, int32_t code, int8_t owned) {
  int64_t newRows = (rsp != NULL && code == TSDB_CODE_SUCCESS)
                        ? (int64_t)be64toh(((SRetrieveTableRsp*)rsp)->numOfRows)
                        : (int64_t)-1;
  if (pRequest->prefetchEndRsp == NULL) {
    pRequest->prefetchEndRsp = rsp;
    pRequest->prefetchEndCode = code;
    pRequest->prefetchEndOwned = owned;
    return;
  }
  int64_t oldRows = (pRequest->prefetchEndCode == TSDB_CODE_SUCCESS)
                        ? (int64_t)be64toh(((SRetrieveTableRsp*)pRequest->prefetchEndRsp)->numOfRows)
                        : (int64_t)-1;
  if (getenv("TSDB_FETCH_LAT") != NULL) {
    fprintf(stderr, "PHOLD ts=%lld tid=%lld newRows=%lld oldRows=%lld keep=%s\n", (long long)taosGetTimestampUs(),
            (long long)taosGetSelfPthreadId(), (long long)newRows, (long long)oldRows,
            newRows > oldRows ? "new" : "old");
  }
  if (newRows > oldRows) {
    tscFreeRspBuf(pRequest->prefetchEndRsp, pRequest->prefetchEndOwned);
    pRequest->prefetchEndRsp = rsp;
    pRequest->prefetchEndCode = code;
    pRequest->prefetchEndOwned = owned;
  } else {
    tscFreeRspBuf(rsp, owned);
  }
}

static bool tscPrefetchTake(SRequestObj* pRequest, void** ppRsp, int32_t* pCode, int8_t* pOwned) {
  bool taken = false;
  (void)taosThreadMutexLock(&pRequest->prefetchLock);
  for (;;) {
    if (pRequest->prefetchEndRsp != NULL && pRequest->prefetchCount == 0 && pRequest->prefetchInFlight == 0) {
      *ppRsp = pRequest->prefetchEndRsp;
      *pCode = pRequest->prefetchEndCode;
      *pOwned = pRequest->prefetchEndOwned;
      pRequest->prefetchEndRsp = NULL;
      pRequest->prefetchEndCode = 0;
      pRequest->prefetchEndOwned = 0;
      taken = true;
      break;
    }
    if (pRequest->prefetchCount <= 0) {
      break;
    }
    *ppRsp = pRequest->prefetchRsp[0];
    *pCode = pRequest->prefetchCode[0];
    *pOwned = pRequest->prefetchOwned[0];
    for (int32_t i = 1; i < pRequest->prefetchCount; ++i) {
      pRequest->prefetchRsp[i - 1] = pRequest->prefetchRsp[i];
      pRequest->prefetchCode[i - 1] = pRequest->prefetchCode[i];
      pRequest->prefetchOwned[i - 1] = pRequest->prefetchOwned[i];
    }
    pRequest->prefetchCount--;
    pRequest->prefetchRsp[pRequest->prefetchCount] = NULL;
    pRequest->prefetchCode[pRequest->prefetchCount] = 0;
    pRequest->prefetchOwned[pRequest->prefetchCount] = 0;
    if (*ppRsp != NULL && *pCode == TSDB_CODE_SUCCESS) {
      SRetrieveTableRsp* pHead = (SRetrieveTableRsp*)*ppRsp;
      if (be64toh(pHead->numOfRows) == 0) {
        /* Empty answers carry no data. An unfinished one is a wakeup, not a result: the public
         * fetch API reports "no more rows" for an empty block, so handing it out would end the
         * application's loop while data responses are still on their way. A completed one is an
         * end marker; hold it for the true end of the stream instead of handing it out early. */
        if (pHead->completed == 1) {
          tscPrefetchHoldEnd(pRequest, *ppRsp, *pCode, *pOwned);
        } else {
          tscFreeRspBuf(*ppRsp, *pOwned);
        }
        *ppRsp = NULL;
        *pCode = 0;
        *pOwned = 0;
        continue;
      }
      if (pHead->completed == 1 && (pRequest->prefetchCount > 0 || pRequest->prefetchInFlight > 0)) {
        /* A completed answer that still has responses outstanding is not necessarily the end of
         * the stream: the server marks completion on more than one in-flight answer, and several
         * of them can carry data (the merged tail blocks). Deliver this block's rows now and defer
         * only the end-of-stream flag; the stream ends when the queue and the wire have drained.
         * Holding the completed answers instead and keeping just the largest one drops whole
         * blocks, because two completed answers can each carry different rows. */
        pHead->completed = 0;
      }
    }
    taken = true;
    break;
  }
  if (taken && getenv("TSDB_FETCH_LAT") != NULL && *ppRsp != NULL) {
    fprintf(stderr, "PTA ts=%lld tid=%lld rows=%lld completed=%d\n", (long long)taosGetTimestampUs(),
            (long long)taosGetSelfPthreadId(),
            (long long)be64toh(((SRetrieveTableRsp*)*ppRsp)->numOfRows), (int32_t)((SRetrieveTableRsp*)*ppRsp)->completed);
  }
  (void)taosThreadMutexUnlock(&pRequest->prefetchLock);
  return taken;
}

static int32_t tscPrefetchWindowSize(void) {
  static int32_t win = -1;
  if (win < 0) {
    const char* env = getenv("TSDB_FETCH_WINDOW");
    int32_t v = (env != NULL) ? atoi(env) : TSC_FETCH_WINDOW;
    if (v < 1) v = 1;
    if (v > TSDB_FETCH_WINDOW_MAX) v = TSDB_FETCH_WINDOW_MAX;
    win = v;
  }
  return win;
}

/* Set on the thread that is currently issuing a prefetch for this request. A local
 * fetch completes synchronously and may deliver a block and call back into
 * tscPrefetchIssue before schedulerFetchRows returns; re-entering schedulerFetchRows
 * on the same thread would deadlock on the fetch begin latch. Skip the nested call:
 * the outer issue loop refills the window as soon as schedulerFetchRows returns. */
static threadlocal SRequestObj* tscPrefetchIssuingReq = NULL;

static void tscPrefetchMaybeRelease(SRequestObj* pRequest) {
  bool release = false;
  (void)taosThreadMutexLock(&pRequest->prefetchLock);
  if (pRequest->prefetchRefHeld && pRequest->prefetchInFlight == 0 &&
      pRequest->prefetchActiveCallbacks == 0 && pRequest->prefetchCount == 0 &&
      pRequest->prefetchEndRsp == NULL && !pRequest->prefetchDelivering) {
    pRequest->prefetchRefHeld = false;
    release = true;
  }
  (void)taosThreadMutexUnlock(&pRequest->prefetchLock);
  if (release) {
    releaseRequest(pRequest->self);
  }
}

static void tscPrefetchIssue(SRequestObj* pRequest) {
  if (!tscPrefetchUsable(pRequest)) return;
  if (tscPrefetchIssuingReq == pRequest) return;
  for (;;) {
    (void)taosThreadMutexLock(&pRequest->prefetchLock);
    if (pRequest->prefetchStopped) {
      (void)taosThreadMutexUnlock(&pRequest->prefetchLock);
      return;
    }
    if (!pRequest->prefetchRefHeld) {
      if (acquireRequest(pRequest->self) == NULL) {
        (void)taosThreadMutexUnlock(&pRequest->prefetchLock);
        return;
      }
      pRequest->prefetchRefHeld = true;
    }
    int32_t limit = pRequest->prefetchStarted ? tscPrefetchWindowSize() : 1;
    if (pRequest->prefetchEndSeen ||
        pRequest->prefetchInFlight + pRequest->prefetchCount >= limit) {
      (void)taosThreadMutexUnlock(&pRequest->prefetchLock);
      return;
    }
    pRequest->prefetchInFlight++;
    (void)taosThreadMutexUnlock(&pRequest->prefetchLock);
    SSchedulerReq req = {.syncReq = false, .fetchFp = tscPrefetchCb, .cbParam = pRequest,
                         .fetchWindow = tscPrefetchWindowSize()};
    SRequestObj* prevIssuing = tscPrefetchIssuingReq;
    tscPrefetchIssuingReq = pRequest;
    int32_t schedCode = schedulerFetchRows(pRequest->body.queryJob, &req);
    tscPrefetchIssuingReq = prevIssuing;
    if (getenv("TSDB_FETCH_LAT") != NULL) {
      fprintf(stderr, "FISS ts=%lld tid=%lld inflight=%d count=%d code=%d\n", (long long)taosGetTimestampUs(),
              (long long)taosGetSelfPthreadId(), pRequest->prefetchInFlight, pRequest->prefetchCount, schedCode);
    }
    if (schedCode != TSDB_CODE_SUCCESS) {
      /* The scheduler answers a failed asynchronous begin through the callback it was given. If
       * it returned without doing so, close this slot here so a consumer does not wait forever. */
      (void)taosThreadMutexLock(&pRequest->prefetchLock);
      bool stillOpen = pRequest->prefetchInFlight > 0 && !pRequest->prefetchStopped;
      if (stillOpen) {
        pRequest->prefetchInFlight--;
        if (pRequest->prefetchCount < TSDB_FETCH_WINDOW_MAX) {
          pRequest->prefetchRsp[pRequest->prefetchCount] = NULL;
          pRequest->prefetchCode[pRequest->prefetchCount] = TSDB_CODE_APP_ERROR;
          pRequest->prefetchCount++;
        }
      }
      (void)taosThreadMutexUnlock(&pRequest->prefetchLock);
      if (stillOpen) {
        tscPrefetchPump(pRequest);
        tsem_post(&pRequest->prefetchSem);
      }
      return;
    }
  }
}

static void tscPrefetchDeliverTo(SRequestObj* pRequest, void* pRsp, int32_t code,
                                 __taos_async_fn_t fp, void* param, int8_t rpcOwned) {
  SReqResultInfo* pResultInfo = &pRequest->body.resInfo;
  if (code != TSDB_CODE_SUCCESS || pRsp == NULL) {
    tscFreeRspBuf(pRsp, rpcOwned);
    pRequest->code = code != TSDB_CODE_SUCCESS ? code : TSDB_CODE_APP_ERROR;
    pResultInfo->numOfRows = 0;
  } else {
    pRequest->code = setQueryResultFromRspOwned(pResultInfo, (const SRetrieveTableRsp*)pRsp, pResultInfo->convertUcs4,
                                                pRequest->stmtBindVersion > 0, rpcOwned);
    if (pRequest->code == TSDB_CODE_SUCCESS) {
      STscObj* pTscObj = pRequest->pTscObj;
      SAppClusterSummary* pActivity = &pTscObj->pAppInfo->summary;
      (void)atomic_add_fetch_64((int64_t*)&pActivity->fetchBytes, pRequest->body.resInfo.payloadLen);
    } else {
      pResultInfo->numOfRows = 0;
    }
  }
  if (pRequest->code == TSDB_CODE_SUCCESS && !pResultInfo->completed) {
    (void)taosThreadMutexLock(&pRequest->prefetchLock);
    pRequest->prefetchStarted = true;
    (void)taosThreadMutexUnlock(&pRequest->prefetchLock);
    tscPrefetchIssue(pRequest);
  }
  fp(param, pRequest, pRequest->code == TSDB_CODE_SUCCESS ? pResultInfo->numOfRows : pRequest->code);
}

/* Keep the request object alive across a callback/pump pass: the callback may call
 * taos_free_result on it before the pass has finished touching its prefetch fields. */
static bool tscPrefetchHoldRequest(SRequestObj* pRequest) {
  if (pRequest == NULL || pRequest->self <= 0) {
    return false;
  }
  int64_t      refId = pRequest->self;
  SRequestObj* pHeld = acquireRequest(refId);
  if (pHeld == pRequest) {
    return true;
  }
  if (pHeld != NULL) {
    (void)releaseRequest(refId);
  }
  return false;
}

static void tscPrefetchReleaseRequest(SRequestObj* pRequest, bool held) {
  if (held && pRequest != NULL) {
    (void)releaseRequest(pRequest->self);
  }
}

static void tscPrefetchPump(SRequestObj* pRequest) {
  bool reqHeld = tscPrefetchHoldRequest(pRequest);
  for (;;) {
    (void)taosThreadMutexLock(&pRequest->prefetchLock);
    if (pRequest->prefetchStopped || pRequest->prefetchDelivering) {
      (void)taosThreadMutexUnlock(&pRequest->prefetchLock);
      tscPrefetchReleaseRequest(pRequest, reqHeld);
      return;
    }
    pRequest->prefetchDelivering = true;
    (void)taosThreadMutexUnlock(&pRequest->prefetchLock);
    for (;;) {
      __taos_async_fn_t fp = NULL;
      void*             param = NULL;
      void*             rsp = NULL;
      int32_t           code = TSDB_CODE_SUCCESS;
      int8_t            rpcOwned = 0;
      bool              have = false;
      (void)taosThreadMutexLock(&pRequest->prefetchLock);
      fp = pRequest->prefetchUserFp;
      param = pRequest->prefetchUserParam;
      if (fp != NULL && pRequest->prefetchEndRsp != NULL && pRequest->prefetchCount == 0 &&
          pRequest->prefetchInFlight == 0) {
        rsp = pRequest->prefetchEndRsp;
        code = pRequest->prefetchEndCode;
        rpcOwned = pRequest->prefetchEndOwned;
        pRequest->prefetchEndRsp = NULL;
        pRequest->prefetchEndCode = 0;
        pRequest->prefetchEndOwned = 0;
        pRequest->prefetchUserFp = NULL;
        pRequest->prefetchUserParam = NULL;
        have = true;
      } else if (fp != NULL && pRequest->prefetchCount > 0) {
        SRetrieveTableRsp* head = (SRetrieveTableRsp*)pRequest->prefetchRsp[0];
        int32_t            headCode = pRequest->prefetchCode[0];
        int8_t             headOwned = pRequest->prefetchOwned[0];
        for (int32_t i = 1; i < pRequest->prefetchCount; ++i) {
          pRequest->prefetchRsp[i - 1] = pRequest->prefetchRsp[i];
          pRequest->prefetchCode[i - 1] = pRequest->prefetchCode[i];
          pRequest->prefetchOwned[i - 1] = pRequest->prefetchOwned[i];
        }
        pRequest->prefetchCount--;
        pRequest->prefetchRsp[pRequest->prefetchCount] = NULL;
        pRequest->prefetchCode[pRequest->prefetchCount] = 0;
        pRequest->prefetchOwned[pRequest->prefetchCount] = 0;
        if (head != NULL && headCode == TSDB_CODE_SUCCESS) {
          if (be64toh(head->numOfRows) == 0) {
            /* Same rule as the synchronous path: an unfinished empty answer is a wakeup and a
             * completed empty answer is an end marker to hold for the true end of the stream. */
            if (head->completed == 1) {
              tscPrefetchHoldEnd(pRequest, head, headCode, headOwned);
            } else {
              /* A wakeup, not the end of the stream: drop it and keep fetching. The synchronous
               * path re-issues from its take loop; the asynchronous one has no such loop, so the
               * fetch has to be re-armed here or the callback would never fire again. */
              tscFreeRspBuf(head, headOwned);
              (void)taosThreadMutexUnlock(&pRequest->prefetchLock);
              tscPrefetchIssue(pRequest);
              continue;
            }
            (void)taosThreadMutexUnlock(&pRequest->prefetchLock);
            continue;
          }
          if (head->completed == 1 && (pRequest->prefetchCount > 0 || pRequest->prefetchInFlight > 0)) {
            /* Deliver every block even when its answer carries the completed flag: the server
             * flags more than one in-flight answer, and the tail blocks arrive on several of
             * them. Only the end-of-stream flag is deferred until the queue and the wire drain. */
            head->completed = 0;
          }
        }
        rsp = head;
        code = headCode;
        rpcOwned = headOwned;
        pRequest->prefetchUserFp = NULL;
        pRequest->prefetchUserParam = NULL;
        have = true;
      }
      (void)taosThreadMutexUnlock(&pRequest->prefetchLock);
      if (!have) break;
      tscPrefetchDeliverTo(pRequest, rsp, code, fp, param, rpcOwned);
    }
    (void)taosThreadMutexLock(&pRequest->prefetchLock);
    pRequest->prefetchDelivering = false;
    bool redo = !pRequest->prefetchStopped && pRequest->prefetchUserFp != NULL && pRequest->prefetchCount > 0;
    (void)taosThreadMutexUnlock(&pRequest->prefetchLock);
    if (!redo) {
      tscPrefetchMaybeRelease(pRequest);
      tscPrefetchReleaseRequest(pRequest, reqHeld);
      return;
    }
  }
}

/*
 * A batched answer carries several [len][rawLen][block] frames in one payload (an ordered
 * result stream batches its contiguous blocks). Everything downstream -- including the
 * application callback -- expects exactly one block per answer, so split the batch here into
 * single-block answers. The payload is copied per additional frame; the first frame reuses the
 * original buffer in place.
 */

typedef struct {
  void*  rsp;
  int8_t owned;
} TscRspChunk;

static int32_t tscSplitBatchRsp(void* pResult, int8_t rpcOwned, TscRspChunk* chunks, int32_t maxChunks,
                               int32_t* pNumChunks) {
  if (pNumChunks != NULL) {
    *pNumChunks = 0;
  }
  SRetrieveTableRsp* pRsp = (SRetrieveTableRsp*)pResult;
  if (pRsp == NULL || pRsp->compressed != 0 || chunks == NULL || pNumChunks == NULL) {
    return TSDB_CODE_SUCCESS;
  }
  int32_t blocks = (int32_t)ntohl((uint32_t)pRsp->numOfBlocks);
  if (blocks <= 1) {
    return TSDB_CODE_SUCCESS;
  }
  int32_t totalRaw = (int32_t)ntohl((uint32_t)pRsp->payloadLen);
  int32_t totalWire = (int32_t)ntohl((uint32_t)pRsp->compLen);
  if (totalRaw <= PAYLOAD_PREFIX_LEN || totalRaw != totalWire) {
    return TSDB_CODE_SUCCESS;
  }

  const char* p = pRsp->data;
  const char* end = pRsp->data + totalWire;
  int32_t     numChunks = 0;
  while (p + PAYLOAD_PREFIX_LEN <= end) {
    if (numChunks >= maxChunks) {
      return TSDB_CODE_SUCCESS;
    }
    int32_t len = *(const int32_t*)p;
    int32_t rawLen = *(const int32_t*)(p + sizeof(int32_t));
    if (len < (int32_t)(4 * sizeof(int32_t)) || rawLen != len || p + PAYLOAD_PREFIX_LEN + len > end) {
      return TSDB_CODE_SUCCESS;
    }
    const char* blk = p + PAYLOAD_PREFIX_LEN;
    int32_t     version = *(const int32_t*)blk;
    int32_t     encLen = *(const int32_t*)(blk + sizeof(int32_t));
    if (version != 1 || encLen != len) {
      return TSDB_CODE_SUCCESS;
    }
    ++numChunks;
    p += PAYLOAD_PREFIX_LEN + len;
  }
  if (p != end || numChunks <= 1) {
    return TSDB_CODE_SUCCESS;
  }

  /*
   * Allocate every extra chunk before modifying the original response. On allocation failure the
   * caller still owns pResult unchanged, and no chunk array entry escapes.
   */
  SRetrieveTableRsp header = *pRsp;
  p = pRsp->data;
  for (int32_t i = 0; i < numChunks; ++i) {
    int32_t     len = *(const int32_t*)p;
    const char* blk = p + PAYLOAD_PREFIX_LEN;
    int32_t     rows = *(const int32_t*)(blk + 2 * sizeof(int32_t));
    int8_t      completed = (i == numChunks - 1) ? header.completed : 0;
    if (i > 0) {
      int32_t            size = (int32_t)sizeof(SRetrieveTableRsp) + PAYLOAD_PREFIX_LEN + len;
      SRetrieveTableRsp* c = taosMemoryMalloc(size);
      if (c == NULL) {
        for (int32_t j = 1; j < i; ++j) {
          tscFreeRspBuf(chunks[j].rsp, chunks[j].owned);
          chunks[j].rsp = NULL;
        }
        return terrno != 0 ? terrno : TSDB_CODE_OUT_OF_MEMORY;
      }
      TAOS_MEMCPY(c, &header, sizeof(SRetrieveTableRsp));
      c->numOfBlocks = htonl(1);
      c->numOfRows = htobe64(rows);
      c->payloadLen = htonl(len + PAYLOAD_PREFIX_LEN);
      c->compLen = htonl(len + PAYLOAD_PREFIX_LEN);
      c->completed = completed;
      TAOS_MEMCPY(c->data, p, PAYLOAD_PREFIX_LEN + len);
      chunks[i].rsp = c;
      chunks[i].owned = 0;
    }
    p += PAYLOAD_PREFIX_LEN + len;
  }

  int32_t     firstLen = *(const int32_t*)pRsp->data;
  const char* firstBlk = pRsp->data + PAYLOAD_PREFIX_LEN;
  int32_t     firstRows = *(const int32_t*)(firstBlk + 2 * sizeof(int32_t));
  pRsp->numOfBlocks = htonl(1);
  pRsp->numOfRows = htobe64(firstRows);
  pRsp->payloadLen = htonl(firstLen + PAYLOAD_PREFIX_LEN);
  pRsp->compLen = htonl(firstLen + PAYLOAD_PREFIX_LEN);
  pRsp->completed = 0;
  chunks[0].rsp = pRsp;
  chunks[0].owned = rpcOwned;
  *pNumChunks = numChunks;
  return TSDB_CODE_SUCCESS;
}

static void tscPrefetchCbDone(SRequestObj* pRequest) {
  (void)taosThreadMutexLock(&pRequest->prefetchLock);
  if (pRequest->prefetchActiveCallbacks > 0) pRequest->prefetchActiveCallbacks--;
  (void)taosThreadMutexUnlock(&pRequest->prefetchLock);
  tscPrefetchMaybeRelease(pRequest);
}

static void tscPrefetchCb(void* pResult, void* param, int32_t code, int8_t rpcOwned) {
  SRequestObj* pRequest = (SRequestObj*)param;
  bool         hasConsumer = false;
  bool         isEnd =
      (pResult != NULL && code == TSDB_CODE_SUCCESS && ((SRetrieveTableRsp*)pResult)->completed == 1 &&
       be64toh(((SRetrieveTableRsp*)pResult)->numOfRows) == 0);
  if (getenv("TSDB_FETCH_LAT") != NULL) {
    fprintf(stderr, "PCB ts=%lld tid=%lld rows=%lld end=%d inflight=%d count=%d\n", (long long)taosGetTimestampUs(),
            (long long)taosGetSelfPthreadId(),
            pResult != NULL ? (long long)be64toh(((SRetrieveTableRsp*)pResult)->numOfRows) : (long long)-1,
            (int32_t)isEnd, (int32_t)pRequest->prefetchInFlight, (int32_t)pRequest->prefetchCount);
  }
  TscRspChunk chunks[TSC_FETCH_CHUNK_MAX];
  int32_t     numChunks = 0;
  if (code == TSDB_CODE_SUCCESS && pResult != NULL) {
    int32_t splitCode = tscSplitBatchRsp(pResult, rpcOwned, chunks, TSC_FETCH_CHUNK_MAX, &numChunks);
    if (splitCode != TSDB_CODE_SUCCESS) {
      tscError("batched result answer could not be split into blocks, code:%s", tstrerror(splitCode));
      tscFreeRspBuf(pResult, rpcOwned);
      pResult = NULL;
      numChunks = 0;
      code = splitCode;
    } else if (numChunks == 0 && ntohl((uint32_t)((SRetrieveTableRsp*)pResult)->numOfBlocks) > 1) {
      /* A multi-block answer that cannot be split would be read as one block and silently
       * truncate the stream; fail the fetch instead of dropping rows. */
      tscError("batched result answer could not be split into blocks");
      tscFreeRspBuf(pResult, rpcOwned);
      pResult = NULL;
      code = TSDB_CODE_TSC_INTERNAL_ERROR;
    }
  }
  int32_t entries = numChunks > 1 ? numChunks : 1;
  (void)taosThreadMutexLock(&pRequest->prefetchLock);
  if (pRequest->prefetchInFlight > 0) pRequest->prefetchInFlight--;
  pRequest->prefetchActiveCallbacks++;
  if (isEnd) {
    pRequest->prefetchEndSeen = true;
  }
  bool overflow = pRequest->prefetchCount + entries > TSDB_FETCH_QUEUE_MAX;
  if (pRequest->prefetchStopped || overflow) {
    if (getenv("TSDB_FETCH_LAT") != NULL) {
      fprintf(stderr, "PFDROP ts=%lld tid=%lld rows=%lld stopped=%d count=%d\n", (long long)taosGetTimestampUs(),
              (long long)taosGetSelfPthreadId(),
              pResult != NULL ? (long long)be64toh(((SRetrieveTableRsp*)pResult)->numOfRows) : (long long)-1,
              (int32_t)pRequest->prefetchStopped, (int32_t)pRequest->prefetchCount);
    }
    (void)taosThreadMutexUnlock(&pRequest->prefetchLock);
    if (numChunks > 1) {
      for (int32_t i = 0; i < numChunks; ++i) {
        tscFreeRspBuf(chunks[i].rsp, chunks[i].owned);
      }
    } else {
      tscFreeRspBuf(pResult, rpcOwned);
    }
    if (overflow) {
      /* A data answer must never vanish silently. Surface the loss as a fetch error and wake the
       * consumer, or it would wait for rows that no longer exist. */
      tscError("fetch prefetch queue overflow, queued:%d, entries:%d", (int32_t)pRequest->prefetchCount, entries);
      (void)taosThreadMutexLock(&pRequest->prefetchLock);
      pRequest->prefetchRsp[pRequest->prefetchCount] = NULL;
      pRequest->prefetchCode[pRequest->prefetchCount] = TSDB_CODE_TSC_INTERNAL_ERROR;
      pRequest->prefetchOwned[pRequest->prefetchCount] = 0;
      pRequest->prefetchCount++;
      bool hasConsumer2 = (pRequest->prefetchUserFp != NULL);
      (void)taosThreadMutexUnlock(&pRequest->prefetchLock);
      if (hasConsumer2) {
        tscPrefetchPump(pRequest);
      } else {
        tsem_post(&pRequest->prefetchSem);
      }
    }
    tscPrefetchCbDone(pRequest);
    return;
  }
  if (numChunks > 1) {
    for (int32_t i = 0; i < numChunks; ++i) {
      pRequest->prefetchRsp[pRequest->prefetchCount] = chunks[i].rsp;
      pRequest->prefetchCode[pRequest->prefetchCount] = code;
      pRequest->prefetchOwned[pRequest->prefetchCount] = chunks[i].owned;
      pRequest->prefetchCount++;
    }
  } else {
    pRequest->prefetchRsp[pRequest->prefetchCount] = pResult;
    pRequest->prefetchCode[pRequest->prefetchCount] = code;
    pRequest->prefetchOwned[pRequest->prefetchCount] = rpcOwned;
    pRequest->prefetchCount++;
  }
  hasConsumer = (pRequest->prefetchUserFp != NULL);
  (void)taosThreadMutexUnlock(&pRequest->prefetchLock);
  if (hasConsumer) tscPrefetchPump(pRequest); else tsem_post(&pRequest->prefetchSem);
  tscPrefetchCbDone(pRequest);
}

static bool tscPrefetchBlockingTake(SRequestObj* pRequest, void** ppRsp, int32_t* pCode, int8_t* pOwned) {
  for (;;) {
    if (tscPrefetchTake(pRequest, ppRsp, pCode, pOwned)) {
      /* A block is in hand, so the stream is known to produce data: let the issues below keep the
       * window full. Only the delivery callback used to set this, which left the synchronous API
       * with a single fetch in flight for the whole query and serialized the server's delivery on
       * that fetch. */
      (void)taosThreadMutexLock(&pRequest->prefetchLock);
      pRequest->prefetchStarted = true;
      (void)taosThreadMutexUnlock(&pRequest->prefetchLock);
      tscPrefetchIssue(pRequest);
      return true;
    }
    (void)taosThreadMutexLock(&pRequest->prefetchLock);
    bool stopped = pRequest->prefetchStopped;
    (void)taosThreadMutexUnlock(&pRequest->prefetchLock);
    if (stopped) return false;
    tscPrefetchIssue(pRequest);
    (void)taosThreadMutexLock(&pRequest->prefetchLock);
    int32_t pending = pRequest->prefetchInFlight + pRequest->prefetchCount;
    (void)taosThreadMutexUnlock(&pRequest->prefetchLock);
    if (pending == 0) return false;
    if (tsem_wait(&pRequest->prefetchSem) != TSDB_CODE_SUCCESS) return false;
  }
}

void tscPrefetchStop(SRequestObj* pRequest) {
  if (pRequest == NULL) return;
  (void)taosThreadMutexLock(&pRequest->prefetchLock);
  pRequest->prefetchStopped = true;
  pRequest->prefetchUserFp = NULL;
  pRequest->prefetchUserParam = NULL;
  if (getenv("TSDB_FETCH_LAT") != NULL && pRequest->prefetchCount > 0) {
    long long qrows = 0;
    int32_t   qends = 0;
    for (int32_t i = 0; i < pRequest->prefetchCount; ++i) {
      if (pRequest->prefetchRsp[i] != NULL && pRequest->prefetchCode[i] == TSDB_CODE_SUCCESS) {
        qrows += (long long)be64toh(((SRetrieveTableRsp*)pRequest->prefetchRsp[i])->numOfRows);
        qends += ((SRetrieveTableRsp*)pRequest->prefetchRsp[i])->completed == 1;
      }
    }
    fprintf(stderr, "PSTOPQ ts=%lld tid=%lld n=%d rows=%lld ends=%d heldRows=%lld inflight=%d\n",
            (long long)taosGetTimestampUs(), (long long)taosGetSelfPthreadId(), pRequest->prefetchCount,
            qrows, qends,
            pRequest->prefetchEndRsp != NULL ? (long long)be64toh(((SRetrieveTableRsp*)pRequest->prefetchEndRsp)->numOfRows) : (long long)-1,
            pRequest->prefetchInFlight);
  }
  for (int32_t i = 0; i < pRequest->prefetchCount; ++i) {
    tscFreeRspBuf(pRequest->prefetchRsp[i], pRequest->prefetchOwned[i]);
    pRequest->prefetchRsp[i] = NULL;
    pRequest->prefetchCode[i] = 0;
    pRequest->prefetchOwned[i] = 0;
  }
  pRequest->prefetchCount = 0;
  if (pRequest->prefetchEndRsp != NULL) {
    tscFreeRspBuf(pRequest->prefetchEndRsp, pRequest->prefetchEndOwned);
    pRequest->prefetchEndRsp = NULL;
    pRequest->prefetchEndCode = 0;
    pRequest->prefetchEndOwned = 0;
  }
  (void)taosThreadMutexUnlock(&pRequest->prefetchLock);
  tsem_post(&pRequest->prefetchSem);
  tscPrefetchMaybeRelease(pRequest);
}

/*
 * One fetch answer of the serial path. This is the original (pre-parallel) implementation: the
 * scheduler hands over a single SRetrieveTableRsp, the result is parsed in place and the user's
 * completion callback is invoked. Kept for serial plans, where block order is the request order.
 */
static void fetchCallback(void* pResult, void* param, int32_t code, int8_t rpcOwned) {
  SRequestObj*    pRequest = (SRequestObj*)param;
  SReqResultInfo* pResultInfo = &pRequest->body.resInfo;
  void*           userParam = ((SSyncQueryParam*)pRequest->body.interParam)->userParam;

  tscDebug("req:0x%" PRIx64 ", enter scheduler fetch cb, code:%d - %s, QID:0x%" PRIx64, pRequest->self, code,
           tstrerror(code), pRequest->requestId);

  pResultInfo->numOfRows = 0;

  if (code != TSDB_CODE_SUCCESS || pResult == NULL) {
    tscFreeRspBuf(pResult, rpcOwned);
    pRequest->code = code != TSDB_CODE_SUCCESS ? code : TSDB_CODE_TSC_INTERNAL_ERROR;
    pResultInfo->numOfRows = 0;
    pRequest->body.fetchFp(userParam, pRequest, pRequest->code);
    return;
  }

  if (pRequest->code != TSDB_CODE_SUCCESS) {
    tscFreeRspBuf(pResult, rpcOwned);
    pRequest->body.fetchFp(userParam, pRequest, pRequest->code);
    return;
  }

  pRequest->code = setQueryResultFromRspOwned(pResultInfo, (const SRetrieveTableRsp*)pResult,
                                              pResultInfo->convertUcs4, pRequest->stmtBindVersion > 0, rpcOwned);
  if (pRequest->code != TSDB_CODE_SUCCESS) {
    pResultInfo->numOfRows = 0;
    tscError("req:0x%" PRIx64 ", fetch results failed, code:%s, QID:0x%" PRIx64, pRequest->self,
             tstrerror(pRequest->code), pRequest->requestId);
  } else {
    tscDebug(
        "req:0x%" PRIx64 ", fetch results, numOfRows:%" PRId64 " total Rows:%" PRId64 ", complete:%d, QID:0x%" PRIx64,
        pRequest->self, pResultInfo->numOfRows, pResultInfo->totalRows, pResultInfo->completed, pRequest->requestId);

    STscObj*            pTscObj = pRequest->pTscObj;
    SAppClusterSummary* pActivity = &pTscObj->pAppInfo->summary;
    (void)atomic_add_fetch_64((int64_t*)&pActivity->fetchBytes, pRequest->body.resInfo.payloadLen);
  }

  pRequest->body.fetchFp(userParam, pRequest,
                         pRequest->code == TSDB_CODE_SUCCESS ? pResultInfo->numOfRows : pRequest->code);
}

int32_t taosAsyncFetchImpl(SRequestObj* pRequest, __taos_async_fn_t fp, void* param) {
  bool reqHeld = tscPrefetchHoldRequest(pRequest);
  pRequest->body.fetchFp = fp;
  ((SSyncQueryParam*)pRequest->body.interParam)->userParam = param;

  SReqResultInfo* pResultInfo = &pRequest->body.resInfo;

  if (taos_num_fields(pRequest) == 0 || pRequest->code != TSDB_CODE_SUCCESS) {
    pResultInfo->numOfRows = 0;
    CLIENT_CLOSE_REQUEST_FETCH_IF_ENTERED(pRequest);
    pRequest->body.fetchFp(param, pRequest, pResultInfo->numOfRows);
    tscPrefetchReleaseRequest(pRequest, reqHeld);
    return TSDB_CODE_SUCCESS;
  }

  if (pResultInfo->completed) {
    CLIENT_CLOSE_REQUEST_FETCH_IF_ENTERED(pRequest);
    // it is a local executed query, no need to do async fetch
    if (QUERY_EXEC_MODE_SCHEDULE != pRequest->body.execMode) {
      if (pResultInfo->localResultFetched) {
        pResultInfo->numOfRows = 0;
        pResultInfo->current = 0;
      } else {
        pResultInfo->localResultFetched = true;
      }
    } else {
      pResultInfo->numOfRows = 0;
    }
    pRequest->body.fetchFp(param, pRequest, pResultInfo->numOfRows);
    tscPrefetchReleaseRequest(pRequest, reqHeld);
    return TSDB_CODE_SUCCESS;
  }

  if (!tscPrefetchUsable(pRequest)) {
    /* Serial plan: issue exactly one fetch and let the scheduler answer it through
     * fetchCallback. This is the original fetch implementation, including the property that
     * the application sees blocks in the order the stream produced them. */
    SSchedulerReq req = {
        .syncReq = false,
        .fetchFp = fetchCallback,
        .cbParam = pRequest,
    };

    int32_t code = schedulerFetchRows(pRequest->body.queryJob, &req);
    if (TSDB_CODE_SUCCESS != code) {
      tscError("0x%" PRIx64 " failed to schedule fetch rows, code:%s", pRequest->requestId, tstrerror(code));
    }
    tscPrefetchReleaseRequest(pRequest, reqHeld);
    return code;
  }

  (void)taosThreadMutexLock(&pRequest->prefetchLock);
  pRequest->prefetchUserFp = fp;
  pRequest->prefetchUserParam = param;
  (void)taosThreadMutexUnlock(&pRequest->prefetchLock);

  tscPrefetchIssue(pRequest);
  tscPrefetchPump(pRequest);

  (void)taosThreadMutexLock(&pRequest->prefetchLock);
  bool waiting = (pRequest->prefetchUserFp != NULL);
  bool pending = pRequest->prefetchCount > 0 || pRequest->prefetchInFlight > 0;
  if (waiting && !pending) {
    pRequest->prefetchUserFp = NULL;
    pRequest->prefetchUserParam = NULL;
  }
  (void)taosThreadMutexUnlock(&pRequest->prefetchLock);

  if (waiting && !pending) {
    pResultInfo->numOfRows = 0;
    if (pRequest->code == TSDB_CODE_SUCCESS) {
      /* Every response issued so far has been accounted for. When the stream's completion was
       * seen, this is its ordinary zero-row end: the last block may have ridden on an answer
       * whose completed flag was deferred, so no response is left to hand out. Only a drain with
       * no completion seen at all is a failure. */
      if (pRequest->prefetchEndSeen) {
        pResultInfo->completed = true;
      } else {
        pRequest->code = TSDB_CODE_APP_ERROR;
      }
    }
    pRequest->body.fetchFp(param, pRequest,
                           pRequest->code == TSDB_CODE_SUCCESS ? pResultInfo->numOfRows : pRequest->code);
  }
  tscPrefetchReleaseRequest(pRequest, reqHeld);
  return TSDB_CODE_SUCCESS;
}

static threadlocal const SRequestObj* tscRequestCallbackRequest = NULL;

bool tscIsInRequestCallback(const SRequestObj* pRequest) {
  return pRequest != NULL && tscRequestCallbackRequest == pRequest;
}

bool clientRequestHasQueryCallback(SRequestObj* pRequest) {
  return pRequest != NULL && atomic_load_ptr(&pRequest->body.queryFp) != NULL;
}

bool clientInvokeQueryCallbackOnce(SRequestObj* pRequest, int32_t code) {
  if (pRequest == NULL) return false;
  __taos_async_fn_t queryFp = (__taos_async_fn_t)atomic_exchange_ptr(&pRequest->body.queryFp, NULL);
  if (queryFp == NULL) return false;
  queryFp(((SSyncQueryParam*)pRequest->body.interParam)->userParam, pRequest, code);
  return true;
}

void doRequestCallback(SRequestObj* pRequest, int32_t code) {
  pRequest->inCallback = true;
  // The statement is done with the txn-local state: the next statement of the txn may run (before the user
  // callback, which may well issue it).
  tscTxnReleaseStmtSlot(pRequest);

  int64_t this = pRequest->self;
  SRequestObj* pThis = acquireRequest(this);
  if (pThis != pRequest) {
    if (pThis != NULL) {
      (void)releaseRequest(this);  // balance the (wrong-object) acquire above
    }

    if (pThis != NULL || !pRequest->killed) {
      // A different live object occupies this id, or the id vanished for a request that was
      // never killed -- genuine, unexplained corruption. Keep the hard stop.
      // NOTE: internal logic error, not recoverable!!!
      tscError("internal logic error: SRequestObj lifecycle management");
      abort();
    }

    // Expected shutdown race: the owning connection/app instance was torn down concurrently
    // (taos_close / process exit -> destroyAllRequests) and already reclaimed this request's id
    // from clientReqRefPool before this in-flight completion could run. pRequest is still the
    // exact object we were asked to complete (ref-counting guarantees it can't be freed out from
    // under us), so deliver the callback instead of leaving the original caller blocked forever.
    tscWarn("QID:0x%" PRIx64 ", req:0x%" PRIx64 ", request id reclaimed by a concurrent close "
            "while delivering its completion; request was killed, continuing safely",
            pRequest->requestId, pRequest->self);
  }

  if (tsQueryTbNotExistAsEmpty && TD_RES_QUERY(&pRequest->resType) && pRequest->isQuery &&
      (code == TSDB_CODE_PAR_TABLE_NOT_EXIST || code == TSDB_CODE_TDB_TABLE_NOT_EXIST)) {
    code = TSDB_CODE_SUCCESS;
    pRequest->type = TSDB_SQL_RETRIEVE_EMPTY_RESULT;
    if (pRequest->code == TSDB_CODE_PAR_TABLE_NOT_EXIST || pRequest->code == TSDB_CODE_TDB_TABLE_NOT_EXIST) {
      pRequest->code = TSDB_CODE_SUCCESS;
      if (pRequest->msgBuf != NULL && pRequest->msgBufLen > 0) {
        pRequest->msgBuf[0] = '\0';
      }
    }
  }

  if (!pRequest->parseOnly && !pRequest->validateOnly &&
      (pRequest->stmtType == QUERY_NODE_SELECT_STMT || pRequest->stmtType == QUERY_NODE_SET_OPERATOR ||
       pRequest->stmtType == QUERY_NODE_INSERT_STMT)) {
    pRequest->metric.end = taosGetTimestampUs();
  }

  tscDebug("QID:0x%" PRIx64 ", taos_query end, req:0x%" PRIx64 ", res:%p", pRequest->requestId, pRequest->self,
           pRequest);

  __taos_async_fn_t queryFp = (__taos_async_fn_t)atomic_exchange_ptr(&pRequest->body.queryFp, NULL);
  if (queryFp != NULL) {
    /*
     * Establish the callback context before handing control to user code, and clear
     * it after (DS 6.8). A public API the user calls from inside this callback then
     * records a parentCallId, which is how replay learns "not before that completed".
     *
     * Clearing is not optional: this thread is a driver completion thread and will
     * run other callbacks. A stale value would attach an unrelated parent to a later
     * call, and replay would wait on a dependency that has nothing to do with it
     * (TS API027b). wlrCallbackBegin also temporarily clears an outer synchronous
     * wrapper's depth, so callbacks reached on an error path can record their own
     * public calls as children rather than being mistaken for nested implementation calls.
     */
    /*
     * REQUEST_DONE, the third moment of an async call (DS 6.8). Emitted before the
     * user callback runs, so it is ordered ahead of any API the callback itself
     * records -- which will name this call as its parent via the context set below.
     *
     * The token is rebuilt from the fields carried on the request: the original was a
     * stack object in the public wrapper and returned to the user long ago. recorded
     * is set true because a non-zero Call ID can only have come from a recorded BEGIN.
     */
    if (pRequest->wlrAsyncCallId != 0 && pRequest->wlrResultId == 0 &&
        TD_RES_QUERY(&pRequest->resType)) {
      /* The asynchronous request first becomes a user-visible TAOS_RES here.
       * Mint its ID before DONE and before user code can fetch/free the result. */
      pRequest->wlrResultId = wlrNextResultId();
    }

    if (pRequest->wlrAsyncCallId != 0) {
      SWorkloadCallToken wlrTok = {0};
      wlrTok.callId = pRequest->wlrAsyncCallId;
      wlrTok.beginMonoNs = pRequest->wlrAsyncBeginMonoNs;
      wlrTok.apiType = pRequest->wlrAsyncApiType;
      wlrTok.recorded = true;
      /* depthOwner stays false: RETURN already unwound the depth on the originating
       * thread, and this is a driver thread. wlrAsyncDone must not touch depth. */

      SWorkloadDoneArgs wlrDone = {0};
      wlrDone.code = code;
      wlrDone.logicalResultId = pRequest->wlrResultId;
      wlrDone.affectedRows = taos_affected_rows64(pRequest);
      wlrAsyncDone(&wlrTok, &wlrDone);
    }

    /* User callbacks are C ABI callbacks and must return normally. A C++ exception or
     * longjmp escaping this frame is unsupported by the client callback contract; C
     * has no cleanup construct that can make the TLS and inCallback restoration safe
     * across such a non-local exit. Save/restore handles supported nested callbacks. */
    SWlrCallbackScope wlrScope;
    wlrCallbackScopeBegin(pRequest->wlrAsyncCallId, &wlrScope);
    const SRequestObj* prevCallbackRequest = tscRequestCallbackRequest;
    tscRequestCallbackRequest = pRequest;
    queryFp(((SSyncQueryParam*)pRequest->body.interParam)->userParam, pRequest, code);
    tscRequestCallbackRequest = prevCallbackRequest;
    wlrCallbackScopeEnd(&wlrScope);
  }

  pRequest->inCallback = false;
  if (pThis == pRequest) {
    (void)releaseRequest(this);  // NOTE: pairing `pThis = acquireRequest(this);`
  }
}

int32_t clientParseSql(void* param, const char* dbName, const char* sql, bool parseOnly, const char* effectiveUser,
                       SParseSqlRes* pRes) {
#ifndef TD_ENTERPRISE
  return TSDB_CODE_SUCCESS;
#else
  return clientParseSqlImpl(param, dbName, sql, parseOnly, effectiveUser, pRes);
#endif
}

// Record a connection access timestamp. lastAccessTime must never move backwards:
// concurrent threads may deliver an older timestamp after a newer one, and a stale
// value would make the next idle-time check fail spuriously.
void updateConnAccessTime(SConnAccessInfo* pInfo, int64_t ts) {
  if (pInfo == NULL) {
    return;
  }
  int64_t oldVal = atomic_load_64(&pInfo->lastAccessTime);
  while (oldVal < ts) {
    if (atomic_val_compare_exchange_64(&pInfo->lastAccessTime, oldVal, ts) == oldVal) {
      break;
    }
    oldVal = atomic_load_64(&pInfo->lastAccessTime);
  }
}

void updateConnAccessInfo(SConnAccessInfo* pInfo) {
  if (pInfo == NULL) {
    return;
  }
  int64_t ts = taosGetTimestampMs();
  if (atomic_load_64(&pInfo->startTime) == 0) {
    (void)atomic_val_compare_exchange_64(&pInfo->startTime, 0, ts);
  }
  updateConnAccessTime(pInfo, ts);
}
