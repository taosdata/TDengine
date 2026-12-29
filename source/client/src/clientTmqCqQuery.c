/*
 * Copyright (c) 2026 TAOS Data, Inc.
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 */

#include "clientTmqCqQuery.h"

#include "catalog.h"
#include "clientInt.h"
#include "parser.h"
#include "scheduler.h"
#include "tconv.h"

struct SCqQueryExecContext {
  SCqDefinition definition;
  SCqParseContext parseContext;
  timezone_t timezone;
  void* charsetCxt;
  int64_t windowStart;
  int64_t windowEnd;
  int64_t queryGeneration;
  int32_t accountId;
  char    user[TSDB_USER_LEN];
  int64_t userId;
  int8_t  isSuperUser;
  int8_t  enableSysInfo;
  int8_t execMode;
  SCatalog* pCatalog;
  void*     pTransporter;
  SEpSet    mgmtEpSet;
  uint64_t  requestId;
};

typedef struct {
  tsem_t       sem;
  TdThreadMutex stateLock;
  int8_t       semReady;
  int8_t       stateLockReady;
  int8_t       callbackPending;
  int8_t       timedOut;
  int8_t       cancelled;
  int32_t      refs;
  SRequestObj* request;
  SRequestObj* inFlight;
  int32_t      code;
} SCqSyncQueryParam;

struct SCqWindowExec {
  SCqSyncQueryParam* param;
  char               topic[TSDB_TOPIC_FNAME_LEN];
  int64_t            instanceId;
  int64_t            ownerEpoch;
  int64_t            windowStart;
  int64_t            windowEnd;
  int64_t            queryGeneration;
  int8_t             execMode;
  int8_t             precision;
  int32_t            numOfResCols;
  SRequestObj*       sourceRequest;
  tsem_t             fetchSem;
  int8_t             fetchSemReady;
  int8_t             fetchPending;
  int8_t             fetchDone;
  int8_t             detached;
  int32_t            fetchCode;
  int8_t             fetchRpcOwned;
  void*              fetchResult;
};

// The CQ operation lock is only initialised once an opened consumer finishes subscription setup. Synthetic
// consumers in the test seam and handles that failed early carry a zeroed lock, which must never be entered:
// on Windows an uninitialised CRITICAL_SECTION faults instead of degrading to the unlocked read pthread
// happens to tolerate.
static bool tmqCqOpLockUsable(const tmq_t* tmq, bool lockHeld) {
  return !lockHeld && tmq->cqOpLockReady != 0;
}

static int32_t tmqCqSnapshotTopic(tmq_t* tmq, const SCqClientTopic* topic, bool lockHeld,
                                  SCqClientTopic* snapshot) {
  if (tmq == NULL || topic == NULL || snapshot == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  const char* topicName = topic->topic;
  bool        locked = tmqCqOpLockUsable(tmq, lockHeld);
  if (locked) (void)taosThreadMutexLock(&tmq->cqOpLock);
  if (tmq->status == TMQ_CONSUMER_STATUS__CLOSED) {
    if (locked) (void)taosThreadMutexUnlock(&tmq->cqOpLock);
    return TSDB_CODE_TMQ_CONSUMER_CLOSED;
  }
  int32_t code = TSDB_CODE_TMQ_CQ_STALE_STATE;
  if (tmq->cqState != NULL && tmq->cqState->topics != NULL) {
    for (int32_t i = 0; i < taosArrayGetSize(tmq->cqState->topics); ++i) {
      const SCqClientTopic* current = taosArrayGet(tmq->cqState->topics, i);
      if (current != NULL && strcmp(current->topic, topicName) == 0) {
        *snapshot = *current;
        code = TSDB_CODE_SUCCESS;
        break;
      }
    }
  }
#ifdef BUILD_TEST_SEAM
  if (code != TSDB_CODE_SUCCESS && tmq->cqState == NULL) {
    *snapshot = *topic;
    code = TSDB_CODE_SUCCESS;
  }
#endif
  if (locked) (void)taosThreadMutexUnlock(&tmq->cqOpLock);
  return code;
}

static int32_t tmqCqValidateTopicGeneration(tmq_t* tmq, const SCqClientTopic* snapshot,
                                            int64_t queryGeneration, bool lockHeld) {
  if (tmq == NULL || snapshot == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  bool    locked = tmqCqOpLockUsable(tmq, lockHeld);
  if (locked) (void)taosThreadMutexLock(&tmq->cqOpLock);
  int32_t code = TSDB_CODE_TMQ_CQ_STALE_STATE;
  if (tmq->status == TMQ_CONSUMER_STATUS__CLOSED) {
    code = TSDB_CODE_TMQ_CONSUMER_CLOSED;
  } else if (tmq->cqState != NULL && tmq->cqState->topics != NULL) {
    for (int32_t i = 0; i < taosArrayGetSize(tmq->cqState->topics); ++i) {
      const SCqClientTopic* current = taosArrayGet(tmq->cqState->topics, i);
      if (current != NULL && strcmp(current->topic, snapshot->topic) == 0) {
        if (current->instanceId == snapshot->instanceId && current->ownerEpoch == snapshot->ownerEpoch &&
            current->queryGeneration == queryGeneration) {
          code = TSDB_CODE_SUCCESS;
        }
        break;
      }
    }
  }
#ifdef BUILD_TEST_SEAM
  if (tmq->cqState == NULL) {
    code = TSDB_CODE_SUCCESS;
  }
#endif
  if (locked) (void)taosThreadMutexUnlock(&tmq->cqOpLock);
  return code;
}

#ifdef BUILD_TEST_SEAM
static int8_t  cqSyncTestFailSemInit = 0;
static int8_t  cqSyncTestSkipDispatch = 0;
static int32_t cqSyncTestWaitMs = 30000;
static int32_t cqSyncTestCallbackDelayMs = 0;
static int32_t cqSyncTestCallbackCount = 0;

void tmqCqTestSetSyncSemInitFailure(int8_t enabled) { cqSyncTestFailSemInit = enabled; }
void tmqCqTestSetSyncSkipDispatch(int8_t enabled) { cqSyncTestSkipDispatch = enabled; }
void tmqCqTestSetSyncWaitMs(int32_t waitMs) { cqSyncTestWaitMs = waitMs > 0 ? waitMs : 1; }
void tmqCqTestSetSyncCallbackDelayMs(int32_t delayMs) {
  cqSyncTestCallbackDelayMs = delayMs > 0 ? delayMs : 0;
}
void tmqCqTestSetClosing(tmq_t* tmq, int8_t closing) {
  if (tmq != NULL) atomic_store_8(&tmq->cqClosing, closing);
}
int32_t tmqCqTestRequestCount(tmq_t* tmq) {
  return tmq != NULL && tmq->pTscObj != NULL ? taosHashGetSize(tmq->pTscObj->pRequests) : -1;
}
int32_t tmqCqTestSyncCallbackCount(void) { return atomic_load_32(&cqSyncTestCallbackCount); }
#endif

static void cqSyncQueryParamRelease(SCqSyncQueryParam* param) {
  if (param == NULL) return;
  if (atomic_sub_fetch_32(&param->refs, 1) != 0) return;
  if (param->semReady) {
    TAOS_UNUSED(tsem_destroy(&param->sem));
  }
  if (param->stateLockReady) {
    (void)taosThreadMutexDestroy(&param->stateLock);
  }
  taosMemoryFree(param);
}

static void cqSyncQueryFn(void* parameter, void* result, int32_t code) {
  SCqSyncQueryParam* param = parameter;
#ifdef BUILD_TEST_SEAM
  (void)atomic_add_fetch_32(&cqSyncTestCallbackCount, 1);
  if (cqSyncTestCallbackDelayMs > 0) taosMsleep(cqSyncTestCallbackDelayMs);
#endif
  (void)taosThreadMutexLock(&param->stateLock);
  atomic_store_8(&param->callbackPending, 0);
  bool discard = param->timedOut != 0 || param->cancelled != 0;
  param->inFlight = NULL;
  if (!discard) {
    param->request = result;
    param->code = code;
  }
  if (result != NULL && !discard) {
    ((SRequestObj*)result)->code = code;
  }
  (void)taosThreadMutexUnlock(&param->stateLock);
  if (discard && result != NULL) {
    destroyRequest((SRequestObj*)result);
  } else if (!discard && tsem_post(&param->sem) != TSDB_CODE_SUCCESS) {
    tscError("failed to post CQ sync query semaphore since %s", tstrerror(terrno));
  }
  cqSyncQueryParamRelease(param);
}

static bool cqSyncQueryShouldCancel(tmq_t* tmq) {
  return atomic_load_8(&tmq->cqClosing) != 0;
}

static int32_t cqCopyDefinitionForExecution(const SCqDefinition* source, SCqDefinition* destination) {
  if (source == NULL || destination == NULL) return TSDB_CODE_INVALID_PARA;
  if (source->sqlVersion != CQ_SQL_VERSION || source->querySql == NULL || source->querySql[0] == '\0') {
    return TSDB_CODE_TMQ_CQ_NOT_SUPPORTED;
  }
  return cqCloneDefinition(source, destination);
}

int32_t tmqCqCreateQueryContextFromDefinition(const SCqDefinition* definition, int32_t accountId,
                                              const char* user, int64_t userId, bool isSuperUser,
                                              bool enableSysInfo, int64_t windowStart, int64_t windowEnd,
                                              int64_t queryGeneration, SCqQueryExecContext** context) {
  if (definition == NULL || context == NULL || windowStart < 0 || windowEnd < windowStart ||
      queryGeneration < 0 || user == NULL || user[0] == '\0') {
    return TSDB_CODE_INVALID_PARA;
  }
  *context = NULL;

  SCqQueryExecContext* execution = taosMemoryCalloc(1, sizeof(*execution));
  if (execution == NULL) return terrno;

  int32_t code = cqCopyDefinitionForExecution(definition, &execution->definition);
  if (code != 0) goto _fail;

  execution->timezone = tzalloc(execution->definition.timezoneName);
  if (execution->timezone == NULL) {
    code = TSDB_CODE_TMQ_CQ_INVALID_TIME;
    goto _fail;
  }
  execution->charsetCxt = taosConvInit(execution->definition.charset[0] != '\0'
                                           ? execution->definition.charset
                                           : "UTF-8");
  if (execution->charsetCxt == NULL) {
    code = TSDB_CODE_TMQ_CQ_NOT_SUPPORTED;
    goto _fail;
  }

  execution->windowStart = windowStart;
  execution->windowEnd = windowEnd;
  execution->queryGeneration = queryGeneration;
  execution->accountId = accountId;
  execution->userId = userId;
  execution->isSuperUser = isSuperUser;
  execution->enableSysInfo = enableSysInfo;
  tstrncpy(execution->user, user, sizeof(execution->user));
  execution->parseContext = (SCqParseContext){
      .mode = CQ_QUERY_EXECUTE,
      .precision = execution->definition.precision,
      .fixedPrecision = true,
      .pDefinition = &execution->definition,
      .windowStart = windowStart,
      .windowEnd = windowEnd,
  };

  if (taosArrayGetSize(execution->definition.sourceBindings) > 0) {
    code = qValidateCqSourceBindings(&execution->definition, execution->definition.querySql,
                                     execution->definition.creationDb, accountId, 0, NULL, NULL);
    if (code != 0) goto _fail;
  }

  *context = execution;
  return 0;

_fail:
  tmqCqDestroyQueryContext(&execution);
  return code;
}

int32_t tmqCqCreateQueryContext(tmq_t* tmq, const SCqClientTopic* topic, int64_t windowStart,
                                int64_t windowEnd, int64_t queryGeneration,
                                SCqQueryExecContext** context) {
  if (tmq == NULL || topic == NULL || topic->definition == NULL || context == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (topic->precision != topic->definition->precision) {
    return TSDB_CODE_TMQ_CQ_PRECISION_CHANGED;
  }
  SCatalog* pCatalog = NULL;
  if (tmq->pTscObj != NULL && tmq->pTscObj->pAppInfo != NULL) {
    int32_t code = catalogGetHandle(tmq->pTscObj->pAppInfo->clusterId, &pCatalog);
    if (code != TSDB_CODE_SUCCESS || pCatalog == NULL) {
      tscError("failed to acquire catalog for CQ window query, code:%s", tstrerror(code));
      return code != TSDB_CODE_SUCCESS ? code : TSDB_CODE_TSC_INTERNAL_ERROR;
    }
  }
  int32_t code = tmqCqCreateQueryContextFromDefinition(
      topic->definition, tmq->pTscObj->acctId, tmq->pTscObj->user, tmq->pTscObj->userId,
      strcmp(tmq->pTscObj->user, TSDB_DEFAULT_USER) == 0, tmq->pTscObj->sysInfo, windowStart,
      windowEnd, queryGeneration, context);
  if (code != TSDB_CODE_SUCCESS) {
    tscError("failed to create CQ window query context, code:%s", tstrerror(code));
    return code;
  }
  (*context)->pCatalog = pCatalog;
  if (tmq->pTscObj->pAppInfo != NULL) {
    (*context)->pTransporter = tmq->pTscObj->pAppInfo->pTransporter;
    (*context)->mgmtEpSet = getEpSet_s(&tmq->pTscObj->pAppInfo->mgmtEp);
    (*context)->requestId = generateRequestId();
    tscDebug("created CQ window query context with catalog for cluster:%" PRId64,
             tmq->pTscObj->pAppInfo->clusterId);
  }
  return TSDB_CODE_SUCCESS;
}

void tmqCqDestroyQueryContext(SCqQueryExecContext** context) {
  if (context == NULL || *context == NULL) return;
  cqDestroyDefinition(&(*context)->definition);
  if ((*context)->timezone != NULL) tzfree((*context)->timezone);
  taosMemoryFree(*context);
  *context = NULL;
}

int32_t tmqCqApplyParseContext(SCqQueryExecContext* context, SParseContext* parseContext) {
  if (context == NULL || parseContext == NULL) return TSDB_CODE_INVALID_PARA;
  parseContext->db = context->definition.creationDb;
  parseContext->timezone = context->timezone;
  tstrncpy(parseContext->timezoneName, context->definition.timezoneName,
           sizeof(parseContext->timezoneName));
  parseContext->firstDayOfWeek = context->definition.firstDayOfWeek;
  parseContext->charsetCxt = context->charsetCxt;
  parseContext->pCqContext = &context->parseContext;
  parseContext->pCatalog = context->pCatalog;
  parseContext->pTransporter = context->pTransporter;
  parseContext->mgmtEpSet = context->mgmtEpSet;
  parseContext->requestId = context->requestId;
  parseContext->pUser = context->user;
  parseContext->userId = context->userId;
  parseContext->isSuperUser = context->isSuperUser;
  parseContext->enableSysInfo = context->enableSysInfo;
  tstrncpy(parseContext->currentExtSource, context->definition.externalSource,
           sizeof(parseContext->currentExtSource));
  tstrncpy(parseContext->currentExtNs1, context->definition.externalNs1,
           sizeof(parseContext->currentExtNs1));
  tstrncpy(parseContext->currentExtNs2, context->definition.externalNs2,
           sizeof(parseContext->currentExtNs2));
  return 0;
}

int32_t tmqCqPrepareQuery(SCqQueryExecContext* context, SQuery** query) {
  if (context == NULL || query == NULL) return TSDB_CODE_INVALID_PARA;
  *query = NULL;

  char* sql = taosStrdup(context->definition.querySql);
  if (sql == NULL) return terrno;
  char message[512] = {0};
  SParseContext parseContext = {
      .acctId = context->accountId,
      .db = context->definition.creationDb,
      .pSql = sql,
      .pOriginalSql = context->definition.querySql,
      .sqlLen = (int32_t)strlen(sql),
      .pMsg = message,
      .msgLen = sizeof(message),
      .async = false,
  };
  tmqCqApplyParseContext(context, &parseContext);
  int32_t code = qParseSql(&parseContext, query);
  if (code != TSDB_CODE_SUCCESS) {
    tscError("failed to prepare CQ window query, code:%s, message:%s", tstrerror(code), message);
    qDestroyQuery(*query);
    *query = NULL;
  }
  if (code == 0 && *query != NULL) {
    context->execMode = (*query)->execMode;
  }
  taosMemoryFree(sql);
  return code;
}

int8_t tmqCqGetExecutionMode(const SCqQueryExecContext* context) {
  return context == NULL ? 0 : context->execMode;
}

TAOS_RES* tmqCqExecuteWindow(tmq_t* tmq, const SCqClientTopic* topic, int64_t windowStart,
                             int64_t windowEnd, int64_t queryGeneration) {
  if (tmq == NULL || topic == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return NULL;
  }

  SCqQueryExecContext* execution = NULL;
  int32_t code = tmqCqCreateQueryContext(tmq, topic, windowStart, windowEnd, queryGeneration, &execution);
  if (code != 0) {
    terrno = code;
    return NULL;
  }
  if (cqSyncQueryShouldCancel(tmq)) {
    code = TSDB_CODE_TMQ_CONSUMER_CLOSED;
    tmqCqDestroyQueryContext(&execution);
    terrno = code;
    return NULL;
  }

  const char* sql = execution->definition.querySql;
  SRequestObj* request = NULL;
  SCqSyncQueryParam* param = taosMemoryCalloc(1, sizeof(*param));
  if (param == NULL) {
    code = terrno;
    goto _exit;
  }
  param->refs = 1;
  code = taosThreadMutexInit(&param->stateLock, NULL);
  if (code != TSDB_CODE_SUCCESS) goto _exit;
  param->stateLockReady = 1;
#ifdef BUILD_TEST_SEAM
  if (cqSyncTestFailSemInit) {
    code = TSDB_CODE_OUT_OF_MEMORY;
  } else
#endif
  {
    code = tsem_init(&param->sem, 0, 0);
  }
  if (code != TSDB_CODE_SUCCESS) goto _exit;
  param->semReady = 1;

  code = buildRequest(tmq->pTscObj->id, sql, strlen(sql), param, false, &request, 0);
  if (code != TSDB_CODE_SUCCESS) goto _exit;
  char* requestDb = taosStrdup(execution->definition.creationDb);
  if (requestDb == NULL) {
    code = terrno;
    goto _exit;
  }
  taosMemoryFree(request->pDb);
  request->pDb = requestDb;
  request->body.queryFp = cqSyncQueryFn;
  request->source = TD_REQ_FROM_APP;
  request->pOriginalSql = taosStrdup(sql);
  if (request->pOriginalSql == NULL) {
    code = terrno;
    goto _exit;
  }
  request->cqExec = execution;
  execution = NULL;

  (void)atomic_add_fetch_32(&param->refs, 1);
  atomic_store_8(&param->callbackPending, 1);
#ifdef BUILD_TEST_SEAM
  if (!cqSyncTestSkipDispatch)
#endif
  {
    doAsyncQuery(request, CLIENT_META_REFRESH_NONE);
  }
  int32_t waitMs = 30000;
#ifdef BUILD_TEST_SEAM
  waitMs = cqSyncTestWaitMs;
#endif
  int64_t deadline = taosGetMonoTimestampMs() + waitMs;
  do {
    code = tsem_timewait(&param->sem, 100);
    if (code == TSDB_CODE_SUCCESS) break;
    if (cqSyncQueryShouldCancel(tmq)) {
      code = TSDB_CODE_TMQ_CONSUMER_CLOSED;
      break;
    }
  } while (code == TSDB_CODE_TIMEOUT_ERROR && taosGetMonoTimestampMs() < deadline);

  if (code != TSDB_CODE_SUCCESS) {
    int32_t waitCode = code;
    tscError("CQ sync window query did not complete, QID:0x%" PRIx64 ", code:%s",
             request->requestId, tstrerror(waitCode));
    (void)taos_stop_query((TAOS_RES*)request);
    for (int32_t retry = 0; retry < 50 && atomic_load_8(&param->callbackPending) != 0; ++retry) {
      if (tsem_timewait(&param->sem, 100) == TSDB_CODE_SUCCESS) break;
    }
    (void)taosThreadMutexLock(&param->stateLock);
    SRequestObj* completed = param->request;
    bool callbackPending = param->callbackPending != 0;
    if (callbackPending && completed == NULL) {
      param->timedOut = 1;
    }
    (void)taosThreadMutexUnlock(&param->stateLock);
    __taos_async_fn_t callback =
        (__taos_async_fn_t)atomic_exchange_ptr(&request->body.queryFp, NULL);
    if (callback != NULL) {
      destroyRequest(request);
      request = NULL;
      cqSyncQueryParamRelease(param);
    } else if (completed != NULL) {
      destroyRequest(completed);
      request = NULL;
    } else {
      // The callback claimed the request and now owns final request cleanup.
      request = NULL;
    }
    code = waitCode;
    goto _exit;
  }
  request = param->request;
  if (request != NULL) {
    request->syncQuery = true;
    request->inCallback = false;
  }
  code = request == NULL ? TSDB_CODE_TMQ_CQ_STALE_STATE : request->code;

_exit:
  if (code != TSDB_CODE_SUCCESS && request != NULL) {
    destroyRequest(request);
    request = NULL;
  }
  cqSyncQueryParamRelease(param);
  if (execution != NULL) tmqCqDestroyQueryContext(&execution);
  if (code != TSDB_CODE_SUCCESS) terrno = code;
  return code == TSDB_CODE_SUCCESS ? (TAOS_RES*)request : NULL;
}

static bool cqFetchOutcomeTransient(int32_t code) {
  return code == TSDB_CODE_TIMEOUT_ERROR || code == TSDB_CODE_RPC_TIMEOUT ||
         code == TSDB_CODE_RPC_BROKEN_LINK || code == TSDB_CODE_RPC_NETWORK_UNAVAIL ||
         code == TSDB_CODE_RPC_NETWORK_ERROR || code == TSDB_CODE_RPC_MODULE_QUIT ||
         code == TSDB_CODE_RPC_ASYNC_MODULE_QUIT || code == TSDB_CODE_TSC_DISCONNECTED ||
         code == TSDB_CODE_MND_CONSUMER_NOT_READY;
}

void tmqCqFetchOutcomeReset(SCqFetchOutcome* outcome) {
  if (outcome == NULL) return;
  if (outcome->ownsResult && outcome->result != NULL) {
    taos_free_result(outcome->result);
  }
  memset(outcome, 0, sizeof(*outcome));
}

static void cqFetchOutcomeSetError(SCqFetchOutcome* outcome, int32_t code) {
  outcome->code = code;
  outcome->kind = code == TSDB_CODE_TMQ_CONSUMER_CLOSED || code == TSDB_CODE_TMQ_CQ_CONTEXT_LOST
                      ? CQ_FETCH_OUTCOME_CONTEXT_LOST
                      : cqFetchOutcomeTransient(code) ? CQ_FETCH_OUTCOME_WAIT
                                                      : CQ_FETCH_OUTCOME_ERROR;
}

int32_t tmqCqExecuteWindowOutcomeLocked(tmq_t* tmq, const SCqClientTopic* topic, int64_t windowStart,
                                        int64_t windowEnd, int64_t queryGeneration, bool lockHeld,
                                        SCqFetchOutcome* outcome) {
  if (tmq == NULL || topic == NULL || outcome == NULL) return TSDB_CODE_INVALID_PARA;
  tmqCqFetchOutcomeReset(outcome);
  outcome->windowStart = windowStart;
  outcome->windowEnd = windowEnd;
  outcome->queryGeneration = queryGeneration;
  if (tmq->status == TMQ_CONSUMER_STATUS__CLOSED) {
    cqFetchOutcomeSetError(outcome, TSDB_CODE_TMQ_CONSUMER_CLOSED);
    return outcome->code;
  }

  SCqClientTopic topicSnapshot = {0};
  int32_t code = tmqCqSnapshotTopic(tmq, topic, lockHeld, &topicSnapshot);
  if (code != TSDB_CODE_SUCCESS) {
    cqFetchOutcomeSetError(outcome, code);
    return code;
  }
  topicSnapshot.queryGeneration = queryGeneration;
  topic = &topicSnapshot;

  SCqQueryExecContext* execution = NULL;
  code = tmqCqCreateQueryContext(tmq, topic, windowStart, windowEnd, queryGeneration, &execution);
  if (code != TSDB_CODE_SUCCESS) {
    cqFetchOutcomeSetError(outcome, code);
    return code;
  }

  SQuery* query = NULL;
  code = tmqCqPrepareQuery(execution, &query);
  if (code != TSDB_CODE_SUCCESS || query == NULL) {
    qDestroyQuery(query);
    tmqCqDestroyQueryContext(&execution);
    cqFetchOutcomeSetError(outcome, code == TSDB_CODE_SUCCESS ? TSDB_CODE_TMQ_CQ_STALE_STATE : code);
    return outcome->code;
  }

  outcome->execMode = query->execMode;
  outcome->precision = query->precision;
  outcome->numOfResCols = query->numOfResCols;
  const bool emptyResult = query->execMode == QUERY_EXEC_MODE_EMPTY_RESULT;
  qDestroyQuery(query);
  tmqCqDestroyQueryContext(&execution);

  if (emptyResult) {
    outcome->kind = CQ_FETCH_OUTCOME_EMPTY_RESULT;
    outcome->hasSemanticProof = true;
    outcome->code = TSDB_CODE_SUCCESS;
    return TSDB_CODE_SUCCESS;
  }
  if (outcome->execMode != QUERY_EXEC_MODE_LOCAL &&
      outcome->execMode != QUERY_EXEC_MODE_SCHEDULE) {
    code = TSDB_CODE_TMQ_CQ_NOT_SUPPORTED;
    cqFetchOutcomeSetError(outcome, code);
    return code;
  }

  TAOS_RES* result = tmqCqExecuteWindow(tmq, topic, windowStart, windowEnd, queryGeneration);
  if (result == NULL) {
    code = terrno == TSDB_CODE_SUCCESS ? TSDB_CODE_TSC_DISCONNECTED : terrno;
    cqFetchOutcomeSetError(outcome, code);
    return code;
  }
  code = ((SRequestObj*)result)->code;
  if (code != TSDB_CODE_SUCCESS) {
    taos_free_result(result);
    cqFetchOutcomeSetError(outcome, code);
    return code;
  }

  code = tmqCqValidateTopicGeneration(tmq, &topicSnapshot, queryGeneration, lockHeld);
  if (code != TSDB_CODE_SUCCESS) {
    taos_free_result(result);
    cqFetchOutcomeSetError(outcome, code);
    return outcome->code;
  }

  SRequestObj* request = (SRequestObj*)result;
  if (request->body.execMode != outcome->execMode ||
      (int32_t)request->body.resInfo.numOfCols != outcome->numOfResCols ||
      request->body.resInfo.precision != outcome->precision) {
    taos_free_result(result);
    cqFetchOutcomeSetError(outcome, TSDB_CODE_TMQ_CQ_STALE_STATE);
    return outcome->code;
  }

  outcome->eof = request->body.resInfo.completed;
  if (!outcome->eof && request->body.resInfo.numOfRows == 0) {
    outcome->kind = CQ_FETCH_OUTCOME_WAIT;
    outcome->code = TSDB_CODE_SUCCESS;
    return TSDB_CODE_SUCCESS;
  }
  if (outcome->eof) {
    outcome->kind = request->body.resInfo.numOfRows == 0 ? CQ_FETCH_OUTCOME_EOF
                                                         : CQ_FETCH_OUTCOME_BATCH_WITH_EOF;
  } else {
    outcome->kind = CQ_FETCH_OUTCOME_BATCH;
  }
  outcome->code = TSDB_CODE_SUCCESS;
  outcome->result = result;
  outcome->ownsResult = true;
  return TSDB_CODE_SUCCESS;
}

int32_t tmqCqExecuteWindowOutcome(tmq_t* tmq, const SCqClientTopic* topic, int64_t windowStart,
                                  int64_t windowEnd, int64_t queryGeneration,
                                  SCqFetchOutcome* outcome) {
  return tmqCqExecuteWindowOutcomeLocked(tmq, topic, windowStart, windowEnd, queryGeneration, false,
                                         outcome);
}

static void cqFreeFetchResult(void* result, int8_t rpcOwned) {
  if (result == NULL) return;
  if (rpcOwned) {
    rpcFreeCont(result);
  } else {
    taosMemoryFree(result);
  }
}

static void cqWindowFetchFn(void* result, void* param, int32_t code, int8_t rpcOwned) {
  SCqWindowExec* task = param;
  if (task == NULL) return;

  // The execution context stays reachable until the last user releases it, so a callback that
  // arrives after the owner gave up on the wait still finds the state it has to finish.
  SCqSyncQueryParam* queryParam = task->param;
  if (queryParam == NULL) {
    cqFreeFetchResult(result, rpcOwned);
    return;
  }

  (void)taosThreadMutexLock(&queryParam->stateLock);
  task->fetchResult = result;
  task->fetchRpcOwned = rpcOwned;
  task->fetchCode = code;
  task->fetchPending = 0;
  task->fetchDone = 1;
  bool detached = task->detached != 0;
  (void)taosThreadMutexUnlock(&queryParam->stateLock);

  tqDebugC("CQ window fetch completed, code:%d, detached:%d", code, detached);
  if (task->fetchSemReady) {
    TAOS_UNUSED(tsem_post(&task->fetchSem));
  }
  if (detached) {
    cqFreeFetchResult(result, rpcOwned);
    task->fetchResult = NULL;
    if (task->sourceRequest != NULL) {
      destroyRequest(task->sourceRequest);
      task->sourceRequest = NULL;
    }
    if (task->fetchSemReady) {
      TAOS_UNUSED(tsem_destroy(&task->fetchSem));
    }
    SRequestObj* completed = NULL;
    (void)taosThreadMutexLock(&queryParam->stateLock);
    completed = queryParam->request;
    queryParam->request = NULL;
    (void)taosThreadMutexUnlock(&queryParam->stateLock);
    if (completed != NULL) {
      destroyRequest(completed);
    }
    task->param = NULL;
    cqSyncQueryParamRelease(queryParam);
    taosMemoryFree(task);
  }
}

static void cqWindowExecDestroy(SCqWindowExec** execPtr) {
  if (execPtr == NULL || *execPtr == NULL) return;

  SCqWindowExec* execution = *execPtr;
  *execPtr = NULL;
  SCqSyncQueryParam* param = execution->param;
  if (param != NULL) {
    (void)taosThreadMutexLock(&param->stateLock);
    param->cancelled = 1;
    SRequestObj* inFlight = param->inFlight;
    bool pending = param->callbackPending != 0;
    bool fetchPending = execution->fetchPending != 0;
    (void)taosThreadMutexUnlock(&param->stateLock);

    if (pending && inFlight != NULL) {
      tqDebugC("stopping cancelled CQ window query:%p", inFlight);
      (void)taos_stop_query((TAOS_RES*)inFlight);
    }
    if (fetchPending && execution->sourceRequest != NULL) {
      tqDebugC("stopping cancelled CQ window fetch:%p", execution->sourceRequest);
      (void)taos_stop_query((TAOS_RES*)execution->sourceRequest);
    }
    for (int32_t retry = 0; pending && retry < 50; ++retry) {
      if (tsem_timewait(&param->sem, 100) == TSDB_CODE_SUCCESS) {
        pending = false;
        break;
      }
      (void)taosThreadMutexLock(&param->stateLock);
      pending = param->callbackPending != 0;
      (void)taosThreadMutexUnlock(&param->stateLock);
    }
    for (int32_t retry = 0; fetchPending && retry < 50; ++retry) {
      if (tsem_timewait(&execution->fetchSem, 100) == TSDB_CODE_SUCCESS) {
        fetchPending = false;
        break;
      }
      (void)taosThreadMutexLock(&param->stateLock);
      fetchPending = execution->fetchPending != 0;
      (void)taosThreadMutexUnlock(&param->stateLock);
    }

    (void)taosThreadMutexLock(&param->stateLock);
    if (fetchPending) {
      execution->detached = 1;
      (void)taosThreadMutexUnlock(&param->stateLock);
      tqWarnC("CQ window query fetch is still pending during cancellation");
      return;
    }
    SRequestObj* completed = param->request;
    param->request = NULL;
    void* fetchResult = execution->fetchResult;
    int8_t fetchRpcOwned = execution->fetchRpcOwned;
    execution->fetchResult = NULL;
    execution->fetchRpcOwned = 0;
    (void)taosThreadMutexUnlock(&param->stateLock);
    cqFreeFetchResult(fetchResult, fetchRpcOwned);
    if (execution->sourceRequest != NULL) {
      destroyRequest(execution->sourceRequest);
      execution->sourceRequest = NULL;
    }
    if (completed != NULL) {
      destroyRequest(completed);
    }
    if (pending) {
      tqWarnC("CQ window query callback is still pending during cancellation");
    }
    if (execution->fetchSemReady) {
      TAOS_UNUSED(tsem_destroy(&execution->fetchSem));
    }
    cqSyncQueryParamRelease(param);
  }
  execution->param = NULL;
  taosMemoryFree(execution);
}

void tmqCqWindowOutcomeReset(SCqClientTopic* topic) {
  if (topic != NULL) {
    cqWindowExecDestroy((SCqWindowExec**)&topic->windowExec);
  }
}

static int32_t cqWindowExecStart(tmq_t* tmq, SCqClientTopic* topic, int64_t windowStart,
                                 int64_t windowEnd, int64_t queryGeneration,
                                 SCqWindowExec** execPtr, SCqFetchOutcome* outcome) {
  SCqQueryExecContext* execution = NULL;
  int32_t code = tmqCqCreateQueryContext(tmq, topic, windowStart, windowEnd, queryGeneration, &execution);
  if (code != TSDB_CODE_SUCCESS) {
    cqFetchOutcomeSetError(outcome, code);
    return code;
  }

  SQuery* query = NULL;
  code = tmqCqPrepareQuery(execution, &query);
  if (code != TSDB_CODE_SUCCESS || query == NULL) {
    qDestroyQuery(query);
    tmqCqDestroyQueryContext(&execution);
    code = code == TSDB_CODE_SUCCESS ? TSDB_CODE_TMQ_CQ_STALE_STATE : code;
    cqFetchOutcomeSetError(outcome, code);
    return code;
  }

  outcome->execMode = query->execMode;
  outcome->precision = query->precision;
  outcome->numOfResCols = query->numOfResCols;
  const bool emptyResult = query->execMode == QUERY_EXEC_MODE_EMPTY_RESULT;
  qDestroyQuery(query);
  if (emptyResult) {
    tmqCqDestroyQueryContext(&execution);
    outcome->kind = CQ_FETCH_OUTCOME_EMPTY_RESULT;
    outcome->hasSemanticProof = true;
    outcome->code = TSDB_CODE_SUCCESS;
    return TSDB_CODE_SUCCESS;
  }
  if (outcome->execMode != QUERY_EXEC_MODE_LOCAL &&
      outcome->execMode != QUERY_EXEC_MODE_SCHEDULE) {
    tmqCqDestroyQueryContext(&execution);
    code = TSDB_CODE_TMQ_CQ_NOT_SUPPORTED;
    cqFetchOutcomeSetError(outcome, code);
    return code;
  }

  SCqWindowExec* task = taosMemoryCalloc(1, sizeof(*task));
  SCqSyncQueryParam* param = taosMemoryCalloc(1, sizeof(*param));
  // Declared before the first goto: the start-failure cleanup must never read an uninitialized pointer.
  SRequestObj* request = NULL;
  if (task == NULL || param == NULL) {
    taosMemoryFree(task);
    taosMemoryFree(param);
    tmqCqDestroyQueryContext(&execution);
    code = TSDB_CODE_OUT_OF_MEMORY;
    cqFetchOutcomeSetError(outcome, code);
    return code;
  }

  param->refs = 1;
  code = taosThreadMutexInit(&param->stateLock, NULL);
  if (code != TSDB_CODE_SUCCESS) goto _start_failed;
  param->stateLockReady = 1;
#ifdef BUILD_TEST_SEAM
  if (cqSyncTestFailSemInit) {
    code = TSDB_CODE_OUT_OF_MEMORY;
  } else
#endif
  {
    code = tsem_init(&param->sem, 0, 0);
  }
  if (code != TSDB_CODE_SUCCESS) goto _start_failed;
  param->semReady = 1;
  code = tsem_init(&task->fetchSem, 0, 0);
  if (code != TSDB_CODE_SUCCESS) goto _start_failed;
  task->fetchSemReady = 1;

  const char* sql = execution->definition.querySql;
  code = buildRequest(tmq->pTscObj->id, sql, strlen(sql), param, false, &request, 0);
  if (code != TSDB_CODE_SUCCESS) goto _start_failed;
  char* requestDb = taosStrdup(execution->definition.creationDb);
  if (requestDb == NULL) {
    code = terrno;
    goto _start_failed;
  }
  taosMemoryFree(request->pDb);
  request->pDb = requestDb;
  request->body.queryFp = cqSyncQueryFn;
  request->source = TD_REQ_FROM_APP;
  request->pOriginalSql = taosStrdup(sql);
  if (request->pOriginalSql == NULL) {
    code = terrno;
    goto _start_failed;
  }
  request->cqExec = execution;
  execution = NULL;

  task->param = param;
  tstrncpy(task->topic, topic->topic, sizeof(task->topic));
  task->instanceId = topic->instanceId;
  task->ownerEpoch = topic->ownerEpoch;
  task->windowStart = windowStart;
  task->windowEnd = windowEnd;
  task->queryGeneration = queryGeneration;
  task->execMode = outcome->execMode;
  task->precision = outcome->precision;
  task->numOfResCols = outcome->numOfResCols;

  (void)atomic_add_fetch_32(&param->refs, 1);
  atomic_store_8(&param->callbackPending, 1);
  (void)taosThreadMutexLock(&param->stateLock);
  param->inFlight = request;
  (void)taosThreadMutexUnlock(&param->stateLock);
#ifdef BUILD_TEST_SEAM
  if (!cqSyncTestSkipDispatch)
#endif
  {
    doAsyncQuery(request, CLIENT_META_REFRESH_NONE);
  }
  *execPtr = task;
  return TSDB_CODE_SUCCESS;

_start_failed:
  if (request != NULL) destroyRequest(request);
  if (execution != NULL) tmqCqDestroyQueryContext(&execution);
  if (task != NULL && task->fetchSemReady) {
    TAOS_UNUSED(tsem_destroy(&task->fetchSem));
  }
  cqSyncQueryParamRelease(param);
  taosMemoryFree(task);
  cqFetchOutcomeSetError(outcome, code == TSDB_CODE_SUCCESS ? TSDB_CODE_TSC_INTERNAL_ERROR : code);
  return outcome->code;
}

static int32_t cqWindowFetchStart(SCqWindowExec* task) {
  if (task == NULL || task->sourceRequest == NULL || task->param == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  SCqSyncQueryParam* param = task->param;
  (void)taosThreadMutexLock(&param->stateLock);
  task->fetchPending = 1;
  task->fetchDone = 0;
  task->fetchCode = TSDB_CODE_SUCCESS;
  task->fetchResult = NULL;
  (void)taosThreadMutexUnlock(&param->stateLock);

  SSchedulerReq req = {
      .syncReq = false,
      .fetchFp = cqWindowFetchFn,
      .cbParam = task,
  };
  tqDebugC("starting CQ window fetch for topic:%s window:%" PRId64 "-%" PRId64, task->topic,
           task->windowStart, task->windowEnd);
  int32_t code = schedulerFetchRows(task->sourceRequest->body.queryJob, &req);
  if (code != TSDB_CODE_SUCCESS) {
    (void)taosThreadMutexLock(&param->stateLock);
    if (task->fetchPending) {
      task->fetchPending = 0;
      task->fetchDone = 1;
      task->fetchCode = code;
    }
    (void)taosThreadMutexUnlock(&param->stateLock);
  }
  return code;
}

int32_t tmqCqWindowOutcomeStep(tmq_t* tmq, SCqClientTopic* topic, int64_t windowStart,
                               int64_t windowEnd, int64_t queryGeneration, int64_t waitMs,
                               SCqFetchOutcome* outcome) {
  if (tmq == NULL || topic == NULL || outcome == NULL) return TSDB_CODE_INVALID_PARA;
  tmqCqFetchOutcomeReset(outcome);
  outcome->windowStart = windowStart;
  outcome->windowEnd = windowEnd;
  outcome->queryGeneration = queryGeneration;

  if (topic->windowExec == NULL) {
    int32_t code = cqWindowExecStart(tmq, topic, windowStart, windowEnd, queryGeneration,
                                     &topic->windowExec, outcome);
    if (topic->windowExec == NULL) return code;
  }

  SCqWindowExec* task = topic->windowExec;
  if (task->windowStart != windowStart || task->windowEnd != windowEnd ||
      task->queryGeneration != queryGeneration) {
    tmqCqWindowOutcomeReset(topic);
    cqFetchOutcomeSetError(outcome, TSDB_CODE_TMQ_CQ_CONTEXT_LOST);
    return outcome->code;
  }

  SCqSyncQueryParam* param = task->param;
  bool pending = false;
  (void)taosThreadMutexLock(&param->stateLock);
  pending = param->callbackPending != 0;
  (void)taosThreadMutexUnlock(&param->stateLock);

  if (!pending && task->sourceRequest != NULL) {
    SCqClientTopic snapshot = {0};
    tstrncpy(snapshot.topic, task->topic, sizeof(snapshot.topic));
    snapshot.instanceId = task->instanceId;
    snapshot.ownerEpoch = task->ownerEpoch;
    int32_t code = tmqCqValidateTopicGeneration(tmq, &snapshot, queryGeneration, true);
    if (code != TSDB_CODE_SUCCESS) {
      tmqCqWindowOutcomeReset(topic);
      cqFetchOutcomeSetError(outcome, code);
      return outcome->code;
    }

    SRequestObj* request = task->sourceRequest;
    (void)taosThreadMutexLock(&param->stateLock);
    bool fetchPending = task->fetchPending != 0;
    bool fetchDone = task->fetchDone != 0;
    (void)taosThreadMutexUnlock(&param->stateLock);
    if (!fetchPending && !fetchDone) {
      (void)cqWindowFetchStart(task);
      (void)taosThreadMutexLock(&param->stateLock);
      fetchPending = task->fetchPending != 0;
      fetchDone = task->fetchDone != 0;
      (void)taosThreadMutexUnlock(&param->stateLock);
    }
    if (fetchPending && waitMs != 0) {
      int64_t boundedWaitMs = waitMs < 0 ? EMPTY_BLOCK_POLL_IDLE_DURATION : waitMs;
      TAOS_UNUSED(tsem_timewait(&task->fetchSem, boundedWaitMs));
      (void)taosThreadMutexLock(&param->stateLock);
      fetchPending = task->fetchPending != 0;
      bool completedFetch = task->fetchDone != 0;
      (void)taosThreadMutexUnlock(&param->stateLock);
      if (fetchPending || !completedFetch) {
        outcome->kind = CQ_FETCH_OUTCOME_WAIT;
        outcome->code = TSDB_CODE_SUCCESS;
        return TSDB_CODE_SUCCESS;
      }
    } else if (fetchPending) {
      outcome->kind = CQ_FETCH_OUTCOME_WAIT;
      outcome->code = TSDB_CODE_SUCCESS;
      return TSDB_CODE_SUCCESS;
    }

    (void)taosThreadMutexLock(&param->stateLock);
    fetchPending = task->fetchPending != 0;
    fetchDone = task->fetchDone != 0;
    int32_t fetchCode = task->fetchCode;
    void* fetchResult = task->fetchResult;
    if (fetchDone) {
      task->fetchDone = 0;
      task->fetchResult = NULL;
    }
    (void)taosThreadMutexUnlock(&param->stateLock);
    if (fetchPending || !fetchDone) {
      outcome->kind = CQ_FETCH_OUTCOME_WAIT;
      outcome->code = TSDB_CODE_SUCCESS;
      return TSDB_CODE_SUCCESS;
    }
    if (fetchCode != TSDB_CODE_SUCCESS || fetchResult == NULL) {
      cqFreeFetchResult(fetchResult, task->fetchRpcOwned);
      int32_t errorCode = fetchCode == TSDB_CODE_SUCCESS ? TSDB_CODE_TSC_INTERNAL_ERROR : fetchCode;
      if (cqFetchOutcomeTransient(errorCode)) {
        outcome->kind = CQ_FETCH_OUTCOME_WAIT;
        outcome->code = errorCode;
        return TSDB_CODE_SUCCESS;
      }
      // A non-transient failure on a job that was already dispatched cannot be recovered by running the
      // window again: rows delivered before the failure would be duplicated. Latch the original error and
      // leave the topic parked until an explicit seek/restart.
      const bool dispatched = request->execDispatched != 0;
      tmqCqWindowOutcomeReset(topic);
      cqFetchOutcomeSetError(outcome, errorCode);
      if (dispatched) {
        outcome->kind = CQ_FETCH_OUTCOME_CONTEXT_LOST;
        outcome->code = errorCode;
      }
      return outcome->code;
    }

    request->body.resInfo.pData = fetchResult;
    request->body.resInfo.numOfRows = 0;
    request->code = setQueryResultFromRspOwned(&request->body.resInfo,
                                                (const SRetrieveTableRsp*)fetchResult,
                                                request->body.resInfo.convertUcs4,
                                                request->stmtBindVersion > 0, task->fetchRpcOwned);
    if (request->code != TSDB_CODE_SUCCESS) {
      tmqCqWindowOutcomeReset(topic);
      cqFetchOutcomeSetError(outcome, request->code);
      return outcome->code;
    }
    if (request->pTscObj != NULL && request->pTscObj->pAppInfo != NULL) {
      (void)atomic_add_fetch_64(
          (int64_t*)&request->pTscObj->pAppInfo->summary.fetchBytes,
          request->body.resInfo.payloadLen);
    }
    tqDebugC("CQ window fetch delivered topic:%s window:%" PRId64 "-%" PRId64
             " rows:%" PRIu64 " completed:%d",
             task->topic, task->windowStart, task->windowEnd, request->body.resInfo.numOfRows,
             request->body.resInfo.completed);
    if (request->body.resInfo.numOfRows == 0) {
      if (!request->body.resInfo.completed) {
        outcome->kind = CQ_FETCH_OUTCOME_WAIT;
        outcome->code = TSDB_CODE_SUCCESS;
        return TSDB_CODE_SUCCESS;
      }
      tmqCqWindowOutcomeReset(topic);
      outcome->kind = CQ_FETCH_OUTCOME_EOF;
      outcome->code = TSDB_CODE_SUCCESS;
      outcome->eof = true;
      return TSDB_CODE_SUCCESS;
    }
    if ((int32_t)request->body.resInfo.numOfCols != task->numOfResCols ||
        request->body.resInfo.precision != task->precision) {
      tmqCqWindowOutcomeReset(topic);
      cqFetchOutcomeSetError(outcome, TSDB_CODE_TMQ_CQ_STALE_STATE);
      return outcome->code;
    }

    request->body.resInfo.current = request->body.resInfo.numOfRows;
    outcome->code = TSDB_CODE_SUCCESS;
    outcome->result = (TAOS_RES*)request;
    if (request->body.resInfo.completed) {
      task->sourceRequest = NULL;
      cqWindowExecDestroy(&topic->windowExec);
      outcome->kind = CQ_FETCH_OUTCOME_BATCH_WITH_EOF;
      outcome->eof = true;
      outcome->ownsResult = true;
    } else {
      outcome->kind = CQ_FETCH_OUTCOME_BATCH;
      outcome->ownsResult = false;
    }
    return TSDB_CODE_SUCCESS;
  }

  if (pending && waitMs != 0) {
    int64_t boundedWaitMs = waitMs < 0 ? EMPTY_BLOCK_POLL_IDLE_DURATION : waitMs;
    int32_t waitCode = tsem_timewait(&param->sem, boundedWaitMs);
    if (waitCode != TSDB_CODE_SUCCESS) {
      (void)taosThreadMutexLock(&param->stateLock);
      pending = param->callbackPending != 0;
      (void)taosThreadMutexUnlock(&param->stateLock);
      if (pending) {
        outcome->kind = CQ_FETCH_OUTCOME_WAIT;
        outcome->code = TSDB_CODE_SUCCESS;
        return TSDB_CODE_SUCCESS;
      }
    }
  }

  (void)taosThreadMutexLock(&param->stateLock);
  pending = param->callbackPending != 0;
  SRequestObj* request = param->request;
  int32_t callbackCode = param->code;
  if (!pending) param->request = NULL;
  (void)taosThreadMutexUnlock(&param->stateLock);
  if (pending) {
    outcome->kind = CQ_FETCH_OUTCOME_WAIT;
    outcome->code = TSDB_CODE_SUCCESS;
    return TSDB_CODE_SUCCESS;
  }
  if (request == NULL) {
    tmqCqWindowOutcomeReset(topic);
    cqFetchOutcomeSetError(outcome, callbackCode != TSDB_CODE_SUCCESS ? callbackCode
                                                                     : TSDB_CODE_TSC_INTERNAL_ERROR);
    return outcome->code;
  }
  task->sourceRequest = request;

  SCqClientTopic snapshot = {0};
  tstrncpy(snapshot.topic, task->topic, sizeof(snapshot.topic));
  snapshot.instanceId = task->instanceId;
  snapshot.ownerEpoch = task->ownerEpoch;
  int32_t code = tmqCqValidateTopicGeneration(tmq, &snapshot, queryGeneration, true);
  if (code != TSDB_CODE_SUCCESS || callbackCode != TSDB_CODE_SUCCESS || request->code != TSDB_CODE_SUCCESS) {
    if (code == TSDB_CODE_SUCCESS) {
      code = callbackCode != TSDB_CODE_SUCCESS ? callbackCode : request->code;
    }
    // A start that never dispatched produced no rows anywhere, so a transient failure can still be retried by
    // the next poll. Once the request was dispatched its result is untraceable: re-running the window would
    // duplicate rows already delivered, so report the original error and stop instead of fetching from a job
    // that is no longer fetchable.
    const bool dispatched = request->execDispatched != 0;
    if (!dispatched && cqFetchOutcomeTransient(code)) {
      outcome->kind = CQ_FETCH_OUTCOME_WAIT;
      outcome->code = code;
      return TSDB_CODE_SUCCESS;
    }
    tmqCqWindowOutcomeReset(topic);
    cqFetchOutcomeSetError(outcome, code);
    if (dispatched) {
      outcome->kind = CQ_FETCH_OUTCOME_CONTEXT_LOST;
      outcome->code = code;
    }
    return outcome->code;
  }
  if (request->body.execMode != task->execMode ||
      (int32_t)request->body.resInfo.numOfCols != task->numOfResCols ||
      request->body.resInfo.precision != task->precision) {
    tmqCqWindowOutcomeReset(topic);
    cqFetchOutcomeSetError(outcome, TSDB_CODE_TMQ_CQ_STALE_STATE);
    return outcome->code;
  }

  outcome->eof = request->body.resInfo.completed;
  if (!outcome->eof && request->body.resInfo.numOfRows == 0) {
    outcome->kind = CQ_FETCH_OUTCOME_WAIT;
    outcome->code = TSDB_CODE_SUCCESS;
    return TSDB_CODE_SUCCESS;
  }
  if (outcome->eof) {
    task->sourceRequest = NULL;
    cqWindowExecDestroy(&topic->windowExec);
    outcome->kind = request->body.resInfo.numOfRows == 0 ? CQ_FETCH_OUTCOME_EOF
                                                         : CQ_FETCH_OUTCOME_BATCH_WITH_EOF;
    outcome->ownsResult = true;
  } else {
    request->body.resInfo.current = request->body.resInfo.numOfRows;
    outcome->kind = CQ_FETCH_OUTCOME_BATCH;
    outcome->ownsResult = false;
  }
  outcome->code = TSDB_CODE_SUCCESS;
  if (outcome->kind != CQ_FETCH_OUTCOME_EOF) {
    outcome->result = (TAOS_RES*)request;
  }
  return TSDB_CODE_SUCCESS;
}

#ifdef BUILD_TEST_SEAM
TAOS_RES* tmqCqTestExecuteWindow(tmq_t* tmq, const char* topicName, int64_t windowStart,
                                 int64_t windowEnd, int64_t queryGeneration) {
  if (tmq == NULL || topicName == NULL || tmq->cqState == NULL || tmq->cqState->topics == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return NULL;
  }
  TAOS_RES* result = NULL;
  bool      locked = tmqCqOpLockUsable(tmq, false);
  if (locked) (void)taosThreadMutexLock(&tmq->cqOpLock);
  for (int32_t i = 0; i < taosArrayGetSize(tmq->cqState->topics); ++i) {
    SCqClientTopic* topic = taosArrayGet(tmq->cqState->topics, i);
    if (topic != NULL && strcasecmp(topic->topic, topicName) == 0) {
      result = tmqCqExecuteWindow(tmq, topic, windowStart, windowEnd, queryGeneration);
      break;
    }
  }
  if (locked) (void)taosThreadMutexUnlock(&tmq->cqOpLock);
  if (result == NULL && terrno == TSDB_CODE_SUCCESS) terrno = TSDB_CODE_MND_TOPIC_NOT_EXIST;
  return result;
}

int32_t tmqCqTestExecuteWindowOutcome(tmq_t* tmq, const char* topicName, int64_t windowStart,
                                      int64_t windowEnd, int64_t queryGeneration,
                                      SCqFetchOutcome* outcome) {
  if (tmq == NULL || topicName == NULL || tmq->cqState == NULL || tmq->cqState->topics == NULL ||
      outcome == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  bool    locked = tmqCqOpLockUsable(tmq, false);
  if (locked) (void)taosThreadMutexLock(&tmq->cqOpLock);
  int32_t code = TSDB_CODE_MND_TOPIC_NOT_EXIST;
  for (int32_t i = 0; i < taosArrayGetSize(tmq->cqState->topics); ++i) {
    SCqClientTopic* topic = taosArrayGet(tmq->cqState->topics, i);
    if (topic != NULL && strcasecmp(topic->topic, topicName) == 0) {
      code = tmqCqExecuteWindowOutcomeLocked(tmq, topic, windowStart, windowEnd, queryGeneration,
                                             tmq->cqOpLockReady != 0, outcome);
      break;
    }
  }
  if (locked) (void)taosThreadMutexUnlock(&tmq->cqOpLock);
  return code;
}
#endif
