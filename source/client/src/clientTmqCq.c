/*
 * Copyright (c) 2026 TAOS Data, Inc.
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 */

#include "clientTmq.h"
#include "clientTmqCqQuery.h"
#include "clientTmqCqResult.h"

#define CQ_CLIENT_PREPARE_EXPIRY_MS (60 * 1000)
#define CQ_CLIENT_MAX_EXPIRY_MS     (24 * 60 * 60 * 1000LL)
#define CQ_CLIENT_RPC_TIMEOUT_MS    (30 * 1000)

#ifdef BUILD_TEST_SEAM
static FtmqCqTestRpc gCqTestRpcHook;
static void*         gCqTestRpcHookContext;
static FtmqCqTestResolveTopic gCqTestResolveHook;
static void*                  gCqTestResolveHookContext;
static FtmqCqTestOutcome      gCqTestOutcomeHook;
static void*                  gCqTestOutcomeHookContext;
static int64_t                gCqTestWallclockMs = INT64_MIN;
static int64_t                gCqTestMonoTimestampMs = INT64_MIN;
#endif

// mnode rejects a CQ operation whose requestSeq is not greater than the stored one, but generateRequestId()
// only keeps 24 bits of the millisecond clock and wraps about every 4.7 hours. Keep a process-wide sequence
// that never goes backwards, so a long running consumer can still change or cancel its subscriptions.
static int64_t cqNextRequestSeq(void) {
  static int64_t lastSeq = 0;
  for (;;) {
    int64_t previous = atomic_load_64(&lastSeq);
    int64_t candidate = (int64_t)generateRequestId();
    if (candidate <= previous) candidate = previous + 1;
    if (atomic_val_compare_exchange_64(&lastSeq, previous, candidate) == previous) return candidate;
  }
}

int64_t tmqCqWallclockMs(void) {
#ifdef BUILD_TEST_SEAM
  if (gCqTestWallclockMs != INT64_MIN) return gCqTestWallclockMs;
#endif
  return taosGetTimestampMs();
}

int64_t tmqCqMonoTimestampMs(void) {
#ifdef BUILD_TEST_SEAM
  if (gCqTestMonoTimestampMs != INT64_MIN) return gCqTestMonoTimestampMs;
#endif
  return taosGetMonoTimestampMs();
}

// Window arithmetic compares `now` with the read offset in query precision ticks, so the wall clock has to be
// converted first: a millisecond clock can never catch up with a microsecond or nanosecond topic.
static int64_t cqWallclockTicks(int32_t precision) {
  const int64_t ticksPerSecond = (int64_t)TSDB_TICK_PER_SECOND(precision);
  const int64_t ms = tmqCqWallclockMs();
  if (ticksPerSecond == MILLISECOND_PER_SECOND) return ms;
  return ms * (ticksPerSecond / MILLISECOND_PER_SECOND);
}

int64_t tmqCqRemainingBudgetMs(int64_t startMonoMs, int64_t timeoutMs, int64_t nowMonoMs) {
  if (timeoutMs < 0) return -1;
  if (nowMonoMs <= startMonoMs) return timeoutMs;
  uint64_t elapsed = (uint64_t)nowMonoMs - (uint64_t)startMonoMs;
  if (elapsed >= (uint64_t)timeoutMs) return 0;
  return timeoutMs - (int64_t)elapsed;
}

static void cqDropHeldResult(SCqClientTopic* topic) {
  if (topic == NULL) return;
  topic->heldWindowEnd = 0;
  if (topic->heldResult == NULL) return;
  SCqRspObj* held = (SCqRspObj*)topic->heldResult;
  topic->heldResult = NULL;
  tmqCqResultDestroy(held);
}

static void cqFreeTopicArray(SArray** topics) {
  if (topics != NULL && *topics != NULL) {
    for (int32_t i = 0; i < taosArrayGetSize(*topics); ++i) {
      SCqClientTopic* item = (SCqClientTopic*)taosArrayGet(*topics, i);
      if (item != NULL) cqDropHeldResult(item);
      if (item != NULL && item->definition != NULL) {
        cqDestroyDefinition(item->definition);
        taosMemoryFree(item->definition);
        item->definition = NULL;
      }
    }
    taosArrayDestroy(*topics);
    *topics = NULL;
  }
}

static bool cqIsTopicNotProcessed(int32_t code) {
  return code == TSDB_CODE_MSG_NOT_PROCESSED || code == TSDB_CODE_OPS_NOT_SUPPORT ||
         code == TSDB_CODE_TMQ_CQ_NOT_SUPPORTED;
}

static bool cqIsTransientCode(int32_t code) {
  return code == TSDB_CODE_TIMEOUT_ERROR || code == TSDB_CODE_RPC_TIMEOUT ||
         code == TSDB_CODE_RPC_BROKEN_LINK || code == TSDB_CODE_RPC_NETWORK_UNAVAIL ||
         code == TSDB_CODE_RPC_NETWORK_ERROR || code == TSDB_CODE_RPC_MODULE_QUIT ||
         code == TSDB_CODE_RPC_ASYNC_MODULE_QUIT || code == TSDB_CODE_TSC_DISCONNECTED ||
         code == TSDB_CODE_MND_CONSUMER_NOT_READY;
}

static int32_t cqSendSync(tmq_t* tmq, tmsg_t msgType, void* payload, int32_t len, void** response,
                          int32_t* responseLen, bool* serverResponded) {
  if (tmq == NULL || payload == NULL || len <= 0 || response == NULL || responseLen == NULL ||
      serverResponded == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  *response = NULL;
  *responseLen = 0;
  *serverResponded = false;

#ifdef BUILD_TEST_SEAM
  if (gCqTestRpcHook != NULL) {
    int32_t code = gCqTestRpcHook(tmq, msgType, payload, len, response, responseLen, serverResponded,
                                  gCqTestRpcHookContext);
    taosMemoryFree(payload);
    return code;
  }
#endif

  SEpSet epSet = getEpSet_s(&tmq->pTscObj->pAppInfo->mgmtEp);
  SRpcMsg request = {
      .msgType = msgType,
      .pCont = rpcMallocCont(len),
      .contLen = len,
  };
  if (request.pCont == NULL) {
    taosMemoryFree(payload);
    return terrno;
  }
  memcpy(request.pCont, payload, len);
  taosMemoryFree(payload);

  SRpcMsg rsp = {0};
  int32_t code = rpcSendRecvWithTimeout(tmq->pTscObj->pAppInfo->pTransporter, &epSet, &request, &rsp, NULL,
                                        CQ_CLIENT_RPC_TIMEOUT_MS);
  if (code == 0) {
    *serverResponded = true;
    code = rsp.code;
  }
  if (code != 0) {
    rpcFreeCont(rsp.pCont);
    return code;
  }
  *response = rsp.pCont;
  *responseLen = rsp.contLen;
  tqDebugC("consumer:0x%" PRIx64 " CQ RPC type:%d completed with response:%d bytes", tmq->consumerId, msgType,
           rsp.contLen);
  return 0;
}

static int32_t cqQueryCapability(tmq_t* tmq, uint64_t* capabilities) {
  SCqCapabilityReq request = {
      .protocolVersion = CQ_PROTOCOL_VERSION,
      .requiredCapabilities = CQ_CAPABILITY_SUBSCRIPTION_OPERATIONS | CQ_CAPABILITY_COMMIT,
  };
  int32_t len = tSerializeSCqCapabilityReq(NULL, 0, &request);
  if (len <= 0) return len < 0 ? len : TSDB_CODE_INVALID_MSG;
  void* payload = taosMemoryMalloc(len);
  if (payload == NULL) return terrno;
  if (tSerializeSCqCapabilityReq(payload, len, &request) != len) {
    taosMemoryFree(payload);
    return TSDB_CODE_INVALID_MSG;
  }

  void* response = NULL;
  int32_t responseLen = 0;
  bool serverResponded = false;
  int32_t code =
      cqSendSync(tmq, TDMT_MND_CQ_CAPABILITY, payload, len, &response, &responseLen, &serverResponded);
  if (code != 0) return code;

  SCqCapabilityRsp rsp = {0};
  code = tDeserializeSCqCapabilityRsp(response, responseLen, &rsp);
  rpcFreeCont(response);
  if (code == 0) {
    *capabilities = rsp.capabilities;
    if ((rsp.capabilities & (CQ_CAPABILITY_SUBSCRIPTION_OPERATIONS | CQ_CAPABILITY_COMMIT)) !=
        (CQ_CAPABILITY_SUBSCRIPTION_OPERATIONS | CQ_CAPABILITY_COMMIT)) {
      code = TSDB_CODE_TMQ_CQ_NOT_SUPPORTED;
    }
  }
  return code;
}

static int32_t cqNormalizeTopic(tmq_t* tmq, const char* topic, char* fullName) {
  SName name = {0};
  int32_t code = tNameSetDbName(&name, tmq->pTscObj->acctId, topic, strlen(topic));
  if (code != 0) return code;
  return tNameExtractFullName(&name, fullName);
}

static const SCqClientTopic* cqFindStateTopic(const SCqClientCqState* state, const char* topic) {
  if (state == NULL || state->topics == NULL) return NULL;
  for (int32_t i = 0; i < taosArrayGetSize(state->topics); ++i) {
    const SCqClientTopic* item = (const SCqClientTopic*)taosArrayGet(state->topics, i);
    if (item != NULL && strcmp(item->topic, topic) == 0) return item;
  }
  return NULL;
}

static SCqClientTopic* cqFindArrayTopic(SArray* topics, const char* topic) {
  if (topics == NULL || topic == NULL) return NULL;
  for (int32_t i = 0; i < taosArrayGetSize(topics); ++i) {
    SCqClientTopic* item = (SCqClientTopic*)taosArrayGet(topics, i);
    if (item != NULL && strcmp(item->topic, topic) == 0) return item;
  }
  return NULL;
}

static SCqClientTopic* cqFindMutableTopic(tmq_t* tmq, const char* topic) {
  if (tmq == NULL || tmq->cqState == NULL || tmq->cqState->topics == NULL) return NULL;
  return cqFindArrayTopic(tmq->cqState->topics, topic);
}

static void cqResetTopicInit(SCqClientTopic* topic) {
  if (topic == NULL) return;
  tmqCqWindowOutcomeReset(topic);
  cqDropHeldResult(topic);
  topic->initState = CQ_TOPIC_INIT__WAIT;
  topic->initRequestSeq = 0;
  topic->readOffset = 0;
  topic->knownCommitted = 0;
  topic->committedOffset = 0;
  topic->canCommit = 0;
  topic->commitOffset = 0;
  topic->commitAckSeq = 0;
  topic->lastCommitSeq = 0;
  topic->pollError = 0;
  topic->hasActiveWindow = 0;
  topic->activeWindow = (SCqWindow){0};
}

static void cqCopyTopicInit(SCqClientTopic* destination, const SCqClientTopic* source) {
  if (destination == NULL || source == NULL) return;
  destination->ownerEpoch = source->ownerEpoch;
  destination->initState = source->initState;
  destination->initSeq = source->initSeq;
  destination->initRequestSeq = source->initRequestSeq;
  destination->readOffset = source->readOffset;
  destination->knownCommitted = source->knownCommitted;
  destination->committedOffset = source->committedOffset;
  destination->canCommit = source->canCommit;
  destination->commitOffset = source->commitOffset;
  destination->commitAckSeq = source->commitAckSeq;
  destination->lastCommitSeq = source->lastCommitSeq;
  destination->hasActiveWindow = source->hasActiveWindow;
  destination->activeWindow = source->activeWindow;
}

// A retained topic keeps its in-flight window across a subscription switch: moving the execution
// object to the new definition prevents re-querying an already delivered window from its start and
// keeps the old execution object owned by somebody.
static void cqTransferRetainedRuntime(SCqClientTopic* destination, SCqClientTopic* source) {
  if (destination == NULL || source == NULL) return;
  if (source->windowExec != NULL && destination->windowExec == NULL) {
    destination->windowExec = source->windowExec;
    source->windowExec = NULL;
  }
  // The generation, the active window, the error state and the batch that was not handed over yet travel
  // with the topic even when the query already finished, so a retained topic keeps rejecting late responses
  // and does not lose its pending delivery.
  destination->queryGeneration = source->queryGeneration;
  destination->hasActiveWindow = source->hasActiveWindow;
  destination->activeWindow = source->activeWindow;
  destination->pollError = source->pollError;
  if (destination->heldResult == NULL && source->heldResult != NULL) {
    destination->heldResult = source->heldResult;
    source->heldResult = NULL;
    destination->heldWindowEnd = source->heldWindowEnd;
  }
  tqDebugC("CQ subscription switch keeps the in-flight window of topic:%s", destination->topic);
}

static int32_t cqResolveTopic(tmq_t* tmq, const char* topic, SCqClientTopic* item) {
#ifdef BUILD_TEST_SEAM
  if (gCqTestResolveHook != NULL) {
    return gCqTestResolveHook(topic, item, gCqTestResolveHookContext);
  }
#endif
  SCqGetDefinitionReq request = {
      .protocolVersion = CQ_PROTOCOL_VERSION,
      .purpose = CQ_DEFINITION_FOR_SUBSCRIBE,
      .requiredCapabilities =
          CQ_CAPABILITY_DEFINITION | CQ_CAPABILITY_SUBSCRIPTION_OPERATIONS | CQ_CAPABILITY_COMMIT,
  };
  tstrncpy(request.topic, topic, sizeof(request.topic));
  int32_t len = tSerializeSCqGetDefinitionReq(NULL, 0, &request);
  if (len <= 0) return len < 0 ? len : TSDB_CODE_INVALID_MSG;
  void* payload = taosMemoryMalloc(len);
  if (payload == NULL) return terrno;
  if (tSerializeSCqGetDefinitionReq(payload, len, &request) != len) {
    taosMemoryFree(payload);
    return TSDB_CODE_INVALID_MSG;
  }

  void* response = NULL;
  int32_t responseLen = 0;
  bool serverResponded = false;
  int32_t code =
      cqSendSync(tmq, TDMT_MND_CQ_GET_DEFINITION, payload, len, &response, &responseLen, &serverResponded);
  if (cqIsTopicNotProcessed(code)) {
    memset(item, 0, sizeof(*item));
    tstrncpy(item->topic, topic, sizeof(item->topic));
    return 0;
  }
  if (code != 0) return code;

  SCqGetDefinitionRsp rsp = {0};
  code = tDeserializeSCqGetDefinitionRsp(response, responseLen, &rsp);
  rpcFreeCont(response);
  if (code != 0) return code;

  memset(item, 0, sizeof(*item));
  tstrncpy(item->topic, topic, sizeof(item->topic));
  item->topicType = rsp.topicType;
  tqInfoC("consumer:0x%" PRIx64 " resolved subscription topic:%s type:%d instance:%" PRId64,
          tmq->consumerId, topic, rsp.topicType, rsp.instanceId);
  if (rsp.topicType == TOPIC_SUB_TYPE__CQ) {
    item->instanceId = rsp.instanceId;
    item->precision = rsp.definition.precision;
    item->startOffset = rsp.definition.start;
    item->hasEnd = rsp.definition.hasEnd;
    item->endOffset = rsp.definition.end;
    item->definition = taosMemoryCalloc(1, sizeof(SCqDefinition));
    if (item->definition == NULL) {
      tFreeSCqGetDefinitionRsp(&rsp);
      return terrno;
    }
    code = cqCloneDefinition(&rsp.definition, item->definition);
    if (code != 0) {
      taosMemoryFree(item->definition);
      item->definition = NULL;
      tFreeSCqGetDefinitionRsp(&rsp);
      return code;
    }
    const SCqClientTopic* current = cqFindStateTopic(tmq->cqState, topic);
    if (current != NULL && current->instanceId == rsp.instanceId) {
      cqCopyTopicInit(item, current);
    }
  }
  tFreeSCqGetDefinitionRsp(&rsp);
  return 0;
}

static int32_t cqResolveTopics(tmq_t* tmq, const tmq_list_t* topicList, SArray** resolved, bool* hasCq) {
  *resolved = NULL;
  *hasCq = false;
  bool hasOrdinary = false;
  int32_t count = taosArrayGetSize(&topicList->container);
  SArray* items = taosArrayInit(count == 0 ? 1 : count, sizeof(SCqClientTopic));
  if (items == NULL) return terrno;

  for (int32_t i = 0; i < count; ++i) {
    const char* topic = (const char*)taosArrayGetP(&topicList->container, i);
    if (topic == NULL || topic[0] == '\0') {
      cqFreeTopicArray(&items);
      return TSDB_CODE_INVALID_PARA;
    }
    char fullName[TSDB_TOPIC_FNAME_LEN] = {0};
    int32_t code = cqNormalizeTopic(tmq, topic, fullName);
    if (code != 0) {
      cqFreeTopicArray(&items);
      return code;
    }
    SCqClientTopic item = {0};
    code = cqResolveTopic(tmq, fullName, &item);
    if (code != 0) {
      cqFreeTopicArray(&items);
      return code;
    }
    if (item.topicType == TOPIC_SUB_TYPE__CQ) {
      *hasCq = true;
    } else {
      hasOrdinary = true;
    }
    if (taosArrayPush(items, &item) == NULL) {
      cqFreeTopicArray(&items);
      return terrno;
    }
  }
  // One consumer cannot hold CQ and ordinary topics in the same subscription set. Switching type
  // is only supported as a whole-set replacement, not by extending the current set.
  if (*hasCq && hasOrdinary) {
    tqErrorC("consumer:0x%" PRIx64 " rejected a subscription mixing CQ and ordinary topics",
             tmq->consumerId);
    cqFreeTopicArray(&items);
    return TSDB_CODE_TMQ_CQ_MIXED_SUBSCRIPTION;
  }
  *resolved = items;
  return 0;
}

static SArray* cqCloneTopics(const SArray* source) {
  if (source == NULL) return NULL;
  int32_t count = taosArrayGetSize(source);
  SArray* result = taosArrayInit(count == 0 ? 1 : count, sizeof(SCqClientTopic));
  if (result == NULL) return NULL;
  for (int32_t i = 0; i < count; ++i) {
    const SCqClientTopic* item = (const SCqClientTopic*)taosArrayGet(source, i);
    if (item == NULL) {
      cqFreeTopicArray(&result);
      return NULL;
    }
    SCqClientTopic copy = *item;
    copy.definition = NULL;
    // The operation keeps scalar snapshots only: execution objects and pending results stay owned by the
    // live subscription until the new set is installed and the retained runtime is transferred explicitly.
    copy.windowExec = NULL;
    copy.heldResult = NULL;
    copy.heldWindowEnd = 0;
    if (item->definition != NULL) {
      copy.definition = taosMemoryCalloc(1, sizeof(SCqDefinition));
      if (copy.definition == NULL) {
        cqFreeTopicArray(&result);
        return NULL;
      }
      if (cqCloneDefinition(item->definition, copy.definition) != 0) {
        taosMemoryFree(copy.definition);
        cqFreeTopicArray(&result);
        return NULL;
      }
    }
    if (taosArrayPush(result, &copy) == NULL) {
      if (copy.definition != NULL) {
        cqDestroyDefinition(copy.definition);
        taosMemoryFree(copy.definition);
      }
      cqFreeTopicArray(&result);
      return NULL;
    }
  }
  return result;
}

static bool cqTopicsEqual(const SArray* left, const SArray* right) {
  if (left == NULL || right == NULL) return left == right;
  int32_t leftCount = taosArrayGetSize(left);
  int32_t rightCount = taosArrayGetSize(right);
  if (leftCount != rightCount) return false;
  for (int32_t i = 0; i < leftCount; ++i) {
    const SCqClientTopic* leftItem = (const SCqClientTopic*)taosArrayGet(left, i);
    const SCqClientTopic* rightItem = (const SCqClientTopic*)taosArrayGet(right, i);
    if (leftItem == NULL || rightItem == NULL || strcmp(leftItem->topic, rightItem->topic) != 0 ||
        leftItem->topicType != rightItem->topicType || leftItem->instanceId != rightItem->instanceId) {
      return false;
    }
  }
  return true;
}

static int32_t cqApplySubscribeTopics(SArray* destination, const SArray* source) {
  if (destination == NULL || source == NULL ||
      taosArrayGetSize(destination) != taosArrayGetSize(source)) {
    return TSDB_CODE_INVALID_MSG;
  }
  for (int32_t i = 0; i < taosArrayGetSize(source); ++i) {
    const SCqSubscribeTopic* sourceItem = (const SCqSubscribeTopic*)taosArrayGet(source, i);
    if (sourceItem == NULL) return TSDB_CODE_INVALID_MSG;
    SCqClientTopic* destinationItem = NULL;
    for (int32_t j = 0; j < taosArrayGetSize(destination); ++j) {
      SCqClientTopic* candidate = (SCqClientTopic*)taosArrayGet(destination, j);
      if (candidate != NULL && strcmp(sourceItem->topic, candidate->topic) == 0) {
        destinationItem = candidate;
        break;
      }
    }
    if (destinationItem == NULL) return TSDB_CODE_INVALID_MSG;
    if (destinationItem->ownerEpoch != sourceItem->ownerEpoch) {
      cqResetTopicInit(destinationItem);
    }
    destinationItem->topicType = sourceItem->topicType == CQ_SUB_TOPIC_CQ ? TOPIC_SUB_TYPE__CQ : 0;
    destinationItem->instanceId = sourceItem->instanceId;
    destinationItem->ownerEpoch = sourceItem->ownerEpoch;
  }
  return 0;
}

static void cqDestroyOperation(SCqClientSubscribeOp** operation) {
  if (operation == NULL || *operation == NULL) return;
  cqFreeTopicArray(&(*operation)->newTopics);
  cqFreeTopicArray(&(*operation)->resultTopics);
  cqFreeTopicArray(&(*operation)->installTopics);
  taosMemoryFree(*operation);
  *operation = NULL;
}

static void cqClearPending(tmq_t* tmq) {
  if (tmq != NULL && tmq->cqState != NULL) {
    cqDestroyOperation(&tmq->cqState->pendingOp);
  }
}

static void cqReconcileRuntimeToActive(tmq_t* tmq) {
  if (tmq == NULL || tmq->cqState == NULL) return;
  if (!tmq->cqState->everUsed) {
    // No CQ set has been installed yet, so the active runtime still belongs to the ordinary subscription.
    tmqCqReconcileRuntimeToOrdinary(tmq);
    return;
  }
  tmqCqReconcileRuntime(tmq, tmq->cqState->topics);
}

static int32_t cqCreateOperation(tmq_t* tmq, SArray* topics, SCqClientSubscribeOp** output) {
  SCqClientSubscribeOp* operation = (SCqClientSubscribeOp*)taosMemoryCalloc(1, sizeof(*operation));
  if (operation == NULL) return terrno;

  SCqClientCqState* state = tmq->cqState;
  int64_t now = taosGetTimestampMs();
  int64_t expiryMs =
      tmq->sessionTimeoutMs > CQ_CLIENT_PREPARE_EXPIRY_MS ? tmq->sessionTimeoutMs : CQ_CLIENT_PREPARE_EXPIRY_MS;
  if (expiryMs > CQ_CLIENT_MAX_EXPIRY_MS) expiryMs = CQ_CLIENT_MAX_EXPIRY_MS;

  operation->requestSeq = cqNextRequestSeq();
  if (operation->requestSeq <= 0) operation->requestSeq = now;
  operation->oldSetVersion = state == NULL ? 0 : state->activeSetVersion;
  operation->newSetVersion = operation->oldSetVersion + 1;
  operation->expiresAtMs = now + expiryMs;
  operation->newTopics = cqCloneTopics(topics);
  operation->resultTopics = cqCloneTopics(topics);
  operation->installTopics = cqCloneTopics(topics);
  if (operation->newTopics == NULL || operation->resultTopics == NULL || operation->installTopics == NULL) {
    cqDestroyOperation(&operation);
    return terrno;
  }
  *output = operation;
  return 0;
}

static int32_t cqBuildSubscribeItems(tmq_t* tmq, SArray* source, SArray** output) {
  int32_t count = taosArrayGetSize(source);
  SArray* items = taosArrayInit(count == 0 ? 1 : count, sizeof(SCqSubscribeTopic));
  if (items == NULL) return terrno;
  for (int32_t i = 0; i < count; ++i) {
    const SCqClientTopic* sourceItem = (const SCqClientTopic*)taosArrayGet(source, i);
    SCqSubscribeTopic item = {
        .topicType = sourceItem->topicType == TOPIC_SUB_TYPE__CQ ? CQ_SUB_TOPIC_CQ : CQ_SUB_TOPIC_ORDINARY,
        .instanceId = sourceItem->instanceId,
        .ownerEpoch = sourceItem->ownerEpoch,
    };
    tstrncpy(item.topic, sourceItem->topic, sizeof(item.topic));
    if (taosArrayPush(items, &item) == NULL) {
      taosArrayDestroy(items);
      return terrno;
    }
  }
  *output = items;
  return 0;
}

static int32_t cqPrepare(tmq_t* tmq, SCqClientSubscribeOp* operation, bool* definitive) {
  SArray* requestItems = NULL;
  int32_t code = cqBuildSubscribeItems(tmq, operation->newTopics, &requestItems);
  if (code != 0) return code;

  SCqSubscribePrepareReq request = {
      .protocolVersion = CQ_PROTOCOL_VERSION,
      .consumerId = tmq->consumerId,
      .requestSeq = operation->requestSeq,
      .oldSetVersion = operation->oldSetVersion,
      .newSetVersion = operation->newSetVersion,
      .expiresAtMs = operation->expiresAtMs,
      .sessionTimeoutMs = tmq->sessionTimeoutMs,
      .maxPollIntervalMs = tmq->maxPollIntervalMs,
      .topics = requestItems,
  };
  tstrncpy(request.cgroup, tmq->groupId, sizeof(request.cgroup));

  int32_t len = tSerializeSCqSubscribePrepareReq(NULL, 0, &request);
  if (len <= 0) {
    taosArrayDestroy(requestItems);
    return len < 0 ? len : TSDB_CODE_INVALID_MSG;
  }
  void* payload = taosMemoryMalloc(len);
  if (payload == NULL) {
    taosArrayDestroy(requestItems);
    return terrno;
  }
  if (tSerializeSCqSubscribePrepareReq(payload, len, &request) != len) {
    taosMemoryFree(payload);
    taosArrayDestroy(requestItems);
    return TSDB_CODE_INVALID_MSG;
  }

  void* response = NULL;
  int32_t responseLen = 0;
  bool serverResponded = false;
  // The request is about to leave the client, so the server may create the LIVE CQ identity even if the
  // response is lost: from here on every control request of this consumer must use the CQ protocol.
  if (tmq->cqState != NULL) tmq->cqState->identityUsed = 1;
  code = cqSendSync(tmq, TDMT_MND_CQ_SUBSCRIBE_PREPARE, payload, len, &response, &responseLen,
                    &serverResponded);
  taosArrayDestroy(requestItems);
  *definitive = serverResponded && !cqIsTransientCode(code);
  if (code != 0) return code;

  SCqSubscribePrepareRsp rsp = {0};
  code = tDeserializeSCqSubscribePrepareRsp(response, responseLen, &rsp);
  rpcFreeCont(response);
  if (code != 0) {
    // The request reached the server; a local decode failure is not a definitive rejection.
    *definitive = false;
    return code;
  }

  operation->opId = rsp.opId;
  operation->stage = rsp.stage;
  if (rsp.stage != CQ_SUB_OP_ABORT && taosArrayGetSize(rsp.topics) > 0) {
    code = cqApplySubscribeTopics(operation->resultTopics, rsp.topics);
    if (code == 0) code = cqApplySubscribeTopics(operation->installTopics, rsp.topics);
    if (code != 0) {
      // A local failure does not prove the server rejected the request: keep the operation identity so the
      // next attempt can query its status instead of dropping the request sequence and op id.
      *definitive = false;
    }
  }
  tFreeSCqSubscribePrepareRsp(&rsp);
  return code;
}

static int32_t cqStatus(tmq_t* tmq, SCqClientSubscribeOp* operation, bool* definitive) {
  SCqSubscribeStatusReq request = {
      .protocolVersion = CQ_PROTOCOL_VERSION,
      .consumerId = tmq->consumerId,
      .requestSeq = operation->requestSeq,
      .opId = operation->opId,
  };
  int32_t len = tSerializeSCqSubscribeStatusReq(NULL, 0, &request);
  if (len <= 0) return len < 0 ? len : TSDB_CODE_INVALID_MSG;
  void* payload = taosMemoryMalloc(len);
  if (payload == NULL) return terrno;
  tSerializeSCqSubscribeStatusReq(payload, len, &request);
  void* response = NULL;
  int32_t responseLen = 0;
  bool serverResponded = false;
  int32_t code = cqSendSync(tmq, TDMT_MND_CQ_SUBSCRIBE_STATUS, payload, len, &response, &responseLen,
                            &serverResponded);
  *definitive = serverResponded && !cqIsTransientCode(code);
  if (code != 0) return code;

  SCqSubscribeStatusRsp rsp = {0};
  code = tDeserializeSCqSubscribeStatusRsp(response, responseLen, &rsp);
  rpcFreeCont(response);
  if (code != 0) {
    // The request reached the server; a local decode failure is not a definitive rejection.
    *definitive = false;
    return code;
  }
  operation->stage = rsp.stage;
  operation->lastPublishedOpId = rsp.lastPublishedOpId;
  if (rsp.stage == CQ_SUB_OP_ACTIVE && taosArrayGetSize(rsp.topics) > 0) {
    code = cqApplySubscribeTopics(operation->resultTopics, rsp.topics);
    if (code == 0) code = cqApplySubscribeTopics(operation->installTopics, rsp.topics);
    if (code != 0) {
      // The server may already have published this status response; a local failure is not a rejection.
      *definitive = false;
    }
  }
  tFreeSCqSubscribeConfirmRsp(&rsp);
  return code;
}

static int32_t cqConfirm(tmq_t* tmq, SCqClientSubscribeOp* operation, bool* definitive) {
  SCqSubscribeConfirmReq request = {
      .protocolVersion = CQ_PROTOCOL_VERSION,
      .consumerId = tmq->consumerId,
      .opId = operation->opId,
      .requestSeq = operation->requestSeq,
  };
  int32_t len = tSerializeSCqSubscribeConfirmReq(NULL, 0, &request);
  if (len <= 0) return len < 0 ? len : TSDB_CODE_INVALID_MSG;
  void* payload = taosMemoryMalloc(len);
  if (payload == NULL) return terrno;
  tSerializeSCqSubscribeConfirmReq(payload, len, &request);
  void* response = NULL;
  int32_t responseLen = 0;
  bool serverResponded = false;
  int32_t code = cqSendSync(tmq, TDMT_MND_CQ_SUBSCRIBE_CONFIRM, payload, len, &response, &responseLen,
                            &serverResponded);
  *definitive = serverResponded && !cqIsTransientCode(code);
  if (code != 0) return code;

  SCqSubscribeConfirmRsp rsp = {0};
  code = tDeserializeSCqSubscribeConfirmRsp(response, responseLen, &rsp);
  rpcFreeCont(response);
  if (code != 0) {
    // CONFIRM may have published before the response failed to decode; keep the operation identity.
    *definitive = false;
    return code;
  }
  operation->stage = rsp.stage;
  operation->lastPublishedOpId = rsp.lastPublishedOpId;
  if (rsp.stage == CQ_SUB_OP_ACTIVE && taosArrayGetSize(rsp.topics) > 0) {
    code = cqApplySubscribeTopics(operation->resultTopics, rsp.topics);
    if (code == 0) code = cqApplySubscribeTopics(operation->installTopics, rsp.topics);
    if (code != 0) {
      // CONFIRM may have published the new set before the response failed to decode locally. Keep the
      // operation so the client can query its real status instead of dropping the request identity.
      *definitive = false;
    }
  }
  tFreeSCqSubscribeConfirmRsp(&rsp);
  return code;
}

static int32_t cqAbort(tmq_t* tmq, SCqClientSubscribeOp* operation, bool* definitive) {
  SCqSubscribeAbortReq request = {
      .protocolVersion = CQ_PROTOCOL_VERSION,
      .consumerId = tmq->consumerId,
      .requestSeq = operation->requestSeq,
      .opId = operation->opId,
  };
  int32_t len = tSerializeSCqSubscribeAbortReq(NULL, 0, &request);
  if (len <= 0) return len < 0 ? len : TSDB_CODE_INVALID_MSG;
  void* payload = taosMemoryMalloc(len);
  if (payload == NULL) return terrno;
  tSerializeSCqSubscribeAbortReq(payload, len, &request);
  void* response = NULL;
  int32_t responseLen = 0;
  bool serverResponded = false;
  int32_t code =
      cqSendSync(tmq, TDMT_MND_CQ_SUBSCRIBE_ABORT, payload, len, &response, &responseLen, &serverResponded);
  *definitive = serverResponded && !cqIsTransientCode(code);
  if (code != 0) {
    rpcFreeCont(response);
    return code;
  }

  SCqSubscribeAbortRsp rsp = {0};
  code = tDeserializeSCqSubscribeAbortRsp(response, responseLen, &rsp);
  rpcFreeCont(response);
  if (code != 0) {
    // The request reached the server; a local decode failure is not a definitive rejection.
    *definitive = false;
    return code;
  }
  operation->stage = rsp.stage;
  operation->lastPublishedOpId = rsp.lastPublishedOpId;
  tFreeSCqSubscribeConfirmRsp(&rsp);
  return code;
}

static int32_t cqDriveOperation(tmq_t* tmq, SCqClientSubscribeOp* operation, bool* definitive) {
  *definitive = false;
  if (operation->opId == 0 || operation->stage == 0) {
    int32_t code = cqPrepare(tmq, operation, definitive);
    if (code != 0 || operation->stage != CQ_SUB_OP_PENDING) return code;
  }
  if (operation->stage == CQ_SUB_OP_ACTIVE || operation->stage == CQ_SUB_OP_ABORT) return 0;
  if (operation->stage != CQ_SUB_OP_PENDING) return TSDB_CODE_TMQ_INVALID_STATUS;

  if (!operation->confirmRequested) {
    int32_t code = tmqCqStartRuntime(tmq, operation->newTopics);
    if (code != 0) {
      int32_t abortCode = cqAbort(tmq, operation, definitive);
      if (abortCode == 0) *definitive = true;
      cqReconcileRuntimeToActive(tmq);
      return code;
    }
    operation->confirmRequested = 1;
    code = cqConfirm(tmq, operation, definitive);
    if (code != 0 && *definitive) cqReconcileRuntimeToActive(tmq);
    return code;
  }

  int32_t code = cqStatus(tmq, operation, definitive);
  if (code == TSDB_CODE_TMQ_CQ_STALE_STATE && *definitive) {
    operation->opId = 0;
    operation->stage = 0;
    operation->confirmRequested = 0;
    code = cqPrepare(tmq, operation, definitive);
    if (code != 0 || operation->stage != CQ_SUB_OP_PENDING) return code;

    code = tmqCqStartRuntime(tmq, operation->newTopics);
    if (code != 0) {
      int32_t abortCode = cqAbort(tmq, operation, definitive);
      if (abortCode == 0) *definitive = true;
      cqReconcileRuntimeToActive(tmq);
      return code;
    }
    operation->confirmRequested = 1;
    code = cqConfirm(tmq, operation, definitive);
    if (code != 0 && *definitive) cqReconcileRuntimeToActive(tmq);
    return code;
  }
  if (code != 0 || operation->stage != CQ_SUB_OP_PENDING) return code;

  code = tmqCqStartRuntime(tmq, operation->newTopics);
  if (code != 0) {
    int32_t abortCode = cqAbort(tmq, operation, definitive);
    if (abortCode == 0) *definitive = true;
    cqReconcileRuntimeToActive(tmq);
    return code;
  }
  operation->confirmRequested = 1;
  code = cqConfirm(tmq, operation, definitive);
  if (code != 0 && *definitive) cqReconcileRuntimeToActive(tmq);
  return code;
}

static int32_t cqApplyPosition(tmq_t* tmq, const SCqPositionRsp* response) {
  if (tmq == NULL || response == NULL) return TSDB_CODE_INVALID_PARA;
  SCqClientTopic* topic = cqFindMutableTopic(tmq, response->topic);
  if (topic == NULL || topic->topicType != TOPIC_SUB_TYPE__CQ) return TSDB_CODE_TMQ_CQ_STALE_STATE;
  if (topic->initState == CQ_TOPIC_INIT__READY || topic->initState == CQ_TOPIC_INIT__COMPLETE ||
      response->protocolVersion != CQ_PROTOCOL_VERSION || response->consumerId != tmq->consumerId ||
      response->requestSeq != topic->initRequestSeq || response->initSeq != topic->initSeq ||
      response->instanceId != topic->instanceId || response->ownerEpoch != topic->ownerEpoch ||
      response->purpose != CQ_POSITION_FOR_INITIALIZE ||
      response->precision != topic->precision || strcmp(response->cgroup, tmq->groupId) != 0 ||
      (!response->hasSaved && response->savedOffset != 0)) {
    tqWarnC("consumer:0x%" PRIx64 " rejected stale CQ position topic:%s state:%d request:%" PRId64
            "/%" PRId64 " init:%" PRId64 "/%" PRId64 " instance:%" PRId64 "/%" PRId64
            " owner:%" PRId64 "/%" PRId64 " precision:%d/%d",
            tmq->consumerId, response->topic, topic->initState, response->requestSeq,
            topic->initRequestSeq, response->initSeq, topic->initSeq, response->instanceId,
            topic->instanceId, response->ownerEpoch, topic->ownerEpoch, response->precision,
            topic->precision);
    return TSDB_CODE_TMQ_CQ_STALE_STATE;
  }

  int64_t readOffset = response->hasSaved ? response->savedOffset : topic->startOffset;
  topic->readOffset = readOffset;
  topic->knownCommitted = response->hasSaved;
  topic->committedOffset = response->hasSaved ? response->savedOffset : 0;
  topic->canCommit = 0;
  topic->commitOffset = 0;
  topic->initState =
      topic->hasEnd && readOffset >= topic->endOffset ? CQ_TOPIC_INIT__COMPLETE : CQ_TOPIC_INIT__READY;
  tqInfoC("consumer:0x%" PRIx64 " initialized CQ topic:%s owner:%" PRId64 " read:%" PRId64
          " known:%d complete:%d",
          tmq->consumerId, topic->topic, topic->ownerEpoch, topic->readOffset, topic->knownCommitted,
          topic->initState == CQ_TOPIC_INIT__COMPLETE);
  return 0;
}

static int32_t cqInitializeTopic(tmq_t* tmq, SCqClientTopic* topic) {
  if (tmq == NULL || topic == NULL || topic->topicType != TOPIC_SUB_TYPE__CQ) {
    return TSDB_CODE_INVALID_PARA;
  }
  ++topic->initSeq;
  if (topic->initSeq <= 0) topic->initSeq = 1;
  int64_t requestSeq = cqNextRequestSeq();
  if (requestSeq <= 0) return TSDB_CODE_TSC_INTERNAL_ERROR;
  topic->initRequestSeq = requestSeq;
  topic->initState = CQ_TOPIC_INIT__WAIT;

  SCqPositionReq request = {
      .protocolVersion = CQ_PROTOCOL_VERSION,
      .consumerId = tmq->consumerId,
      .requestSeq = requestSeq,
      .initSeq = topic->initSeq,
      .instanceId = topic->instanceId,
      .ownerEpoch = topic->ownerEpoch,
      .purpose = CQ_POSITION_FOR_INITIALIZE,
  };
  tstrncpy(request.cgroup, tmq->groupId, sizeof(request.cgroup));
  tstrncpy(request.topic, topic->topic, sizeof(request.topic));

  int32_t len = tSerializeSCqPositionReq(NULL, 0, &request);
  if (len <= 0) return len < 0 ? len : TSDB_CODE_INVALID_MSG;
  void* payload = taosMemoryMalloc(len);
  if (payload == NULL) return terrno;
  if (tSerializeSCqPositionReq(payload, len, &request) != len) {
    taosMemoryFree(payload);
    return TSDB_CODE_INVALID_MSG;
  }

  void* response = NULL;
  int32_t responseLen = 0;
  bool serverResponded = false;
  int32_t code =
      cqSendSync(tmq, TDMT_MND_CQ_POSITION, payload, len, &response, &responseLen, &serverResponded);
  if (code != 0) return code;

  SCqPositionRsp rsp = {0};
  code = tDeserializeSCqPositionRsp(response, responseLen, &rsp);
  rpcFreeCont(response);
  if (code != 0) return code;
  return cqApplyPosition(tmq, &rsp);
}

struct SCqClientCommitOp {
  struct SCqClientCommitOp* next;
  tmq_t*                    tmq;
  int64_t                   refId;
  SCqCommitReq              request;
  tmq_commit_cb*            cb;
  void*                     userParam;
  int8_t                    cqLockHeldForAck;
  int8_t                    queued;
};

typedef SCqClientCommitOp SCqCommitAsyncCtx;

static SCqClientTopic* cqFindLockedTopic(tmq_t* tmq, const char* topicName, char* fullName) {
  if (tmq == NULL || tmq->cqState == NULL || tmq->cqState->topics == NULL || topicName == NULL) {
    return NULL;
  }
  buildTopicFullName(tmq, topicName, fullName);
  return cqFindMutableTopic(tmq, fullName);
}

static int32_t cqBuildCommitRequest(SCqClientTopic* topic, const char* groupId, int64_t offset,
                                    SCqCommitReq* request) {
  if (topic == NULL || groupId == NULL || request == NULL || topic->topicType != TOPIC_SUB_TYPE__CQ ||
      topic->instanceId <= 0 || topic->ownerEpoch <= 0 || offset <= 0 ||
      (topic->hasEnd && offset > topic->endOffset)) {
    return offset <= 0 || (topic != NULL && topic->hasEnd && offset > topic->endOffset)
               ? TSDB_CODE_TMQ_CQ_INVALID_TIME
               : TSDB_CODE_TMQ_CQ_STALE_STATE;
  }
  if (topic->lastCommitSeq == INT64_MAX) return TSDB_CODE_OUT_OF_RANGE;
  ++topic->lastCommitSeq;
  *request = (SCqCommitReq){
      .protocolVersion = CQ_PROTOCOL_VERSION,
      .consumerId = 0,
      .requestSeq = topic->lastCommitSeq,
      .instanceId = topic->instanceId,
      .ownerEpoch = topic->ownerEpoch,
      .precision = topic->precision,
      .offset = offset,
  };
  tstrncpy(request->cgroup, groupId, sizeof(request->cgroup));
  tstrncpy(request->topic, topic->topic, sizeof(request->topic));
  return TSDB_CODE_SUCCESS;
}

static void cqApplyCommitAck(tmq_t* tmq, const SCqCommitReq* request, int32_t code) {
  if (tmq == NULL || request == NULL || code != TSDB_CODE_SUCCESS || !tmq->cqOpLockReady) return;
  (void)taosThreadMutexLock(&tmq->cqOpLock);
  SCqClientTopic* topic = cqFindMutableTopic(tmq, request->topic);
  if (topic != NULL && topic->topicType == TOPIC_SUB_TYPE__CQ &&
      topic->instanceId == request->instanceId && topic->ownerEpoch == request->ownerEpoch &&
      request->requestSeq > topic->commitAckSeq) {
    topic->knownCommitted = 1;
    topic->committedOffset = request->offset;
    topic->commitAckSeq = request->requestSeq;
  }
  (void)taosThreadMutexUnlock(&tmq->cqOpLock);
}

static int32_t cqCommitSyncRequest(tmq_t* tmq, SCqCommitReq* request) {
  request->consumerId = tmq->consumerId;
  int32_t len = tSerializeSCqCommitReq(NULL, 0, request);
  if (len <= 0) return len < 0 ? len : TSDB_CODE_INVALID_MSG;
  void* payload = taosMemoryMalloc(len);
  if (payload == NULL) return terrno;
  if (tSerializeSCqCommitReq(payload, len, request) != len) {
    taosMemoryFree(payload);
    return TSDB_CODE_INVALID_MSG;
  }

  void* response = NULL;
  int32_t responseLen = 0;
  bool serverResponded = false;
  int32_t code =
      cqSendSync(tmq, TDMT_MND_CQ_COMMIT, payload, len, &response, &responseLen, &serverResponded);
  if (response != NULL) rpcFreeCont(response);
  if (code == TSDB_CODE_SUCCESS) {
    cqApplyCommitAck(tmq, request, code);
  }
  tqDebugC("consumer:0x%" PRIx64 " CQ commit topic:%s offset:%" PRId64 " responded:%d result:%s",
           tmq->consumerId, request->topic, request->offset, serverResponded, tstrerror(code));
  return code;
}

static void cqCommitQueueAdvance(tmq_t* tmq);
static int32_t cqCommitAsyncCb(void* param, SDataBuf* pBuf, int32_t code);

static void cqCommitFinish(tmq_t* tmq, SCqCommitAsyncCtx* context, int32_t code) {
  bool queued = context->queued != 0;
  if (context->cb != NULL) {
    context->cb(tmq, code, context->userParam);
  }
  if (queued) {
    cqCommitQueueAdvance(tmq);
  }
  taosMemoryFree(context);
}

static void cqCommitSend(tmq_t* tmq, SCqCommitAsyncCtx* context) {
  if (tmq == NULL || context == NULL) return;
  SCqCommitReq snapshot = context->request;
  snapshot.consumerId = tmq->consumerId;
  int32_t len = tSerializeSCqCommitReq(NULL, 0, &snapshot);
  if (len <= 0) {
    cqCommitFinish(tmq, context, len < 0 ? len : TSDB_CODE_INVALID_MSG);
    return;
  }
  void* payload = taosMemoryMalloc(len);
  if (payload == NULL) {
    cqCommitFinish(tmq, context, terrno);
    return;
  }
  if (tSerializeSCqCommitReq(payload, len, &snapshot) != len) {
    taosMemoryFree(payload);
    cqCommitFinish(tmq, context, TSDB_CODE_INVALID_MSG);
    return;
  }

#ifdef BUILD_TEST_SEAM
  if (gCqTestRpcHook != NULL) {
    void* response = NULL;
    int32_t responseLen = 0;
    bool serverResponded = false;
    int32_t code = gCqTestRpcHook(tmq, TDMT_MND_CQ_COMMIT, payload, len, &response, &responseLen,
                                  &serverResponded, gCqTestRpcHookContext);
    taosMemoryFree(payload);
    if (response != NULL) rpcFreeCont(response);
    if (code == TSDB_CODE_SUCCESS && !context->cqLockHeldForAck) {
      cqApplyCommitAck(tmq, &snapshot, code);
    }
    cqCommitFinish(tmq, context, code);
    return;
  }
#endif

  SMsgSendInfo* sendInfo = taosMemoryCalloc(1, sizeof(*sendInfo));
  if (sendInfo == NULL) {
    taosMemoryFree(payload);
    cqCommitFinish(tmq, context, TSDB_CODE_OUT_OF_MEMORY);
    return;
  }
  context->tmq = tmq;
  context->refId = tmq->refId;
  context->request = snapshot;
  sendInfo->msgInfo = (SDataBuf){.pData = payload, .len = len, .handle = NULL};
  sendInfo->requestId = generateRequestId();
  sendInfo->param = context;
  sendInfo->fp = cqCommitAsyncCb;
  sendInfo->msgType = TDMT_MND_CQ_COMMIT;

  SEpSet epSet = getEpSet_s(&tmq->pTscObj->pAppInfo->mgmtEp);
  int32_t code = asyncSendMsgToServer(tmq->pTscObj->pAppInfo->pTransporter, &epSet, NULL, sendInfo);
  if (code != 0) {
    cqCommitFinish(tmq, context, code);
  }
}

static void cqCommitQueueAdvance(tmq_t* tmq) {
  if (tmq == NULL || tmq->cqState == NULL) return;
  bool locked = false;
  SCqCommitAsyncCtx* next = NULL;
  if (tmq->cqOpLockReady) {
    (void)taosThreadMutexLock(&tmq->cqOpLock);
    locked = true;
  }
  if (tmq->cqState != NULL && tmq->cqState->commitSending) {
    next = tmq->cqState->commitHead;
    if (next != NULL) {
      tmq->cqState->commitHead = next->next;
      if (tmq->cqState->commitHead == NULL) tmq->cqState->commitTail = NULL;
      next->next = NULL;
    } else {
      tmq->cqState->commitSending = 0;
    }
  }
  if (locked) {
    (void)taosThreadMutexUnlock(&tmq->cqOpLock);
  }
  if (next != NULL) {
    cqCommitSend(tmq, next);
  }
}

static int32_t cqCommitQueueEnqueueLocked(tmq_t* tmq, const SCqCommitReq* request, tmq_commit_cb* cb,
                                         void* userParam, SCqCommitAsyncCtx** immediate) {
  *immediate = NULL;
  SCqCommitAsyncCtx* context = taosMemoryCalloc(1, sizeof(*context));
  if (context == NULL) return terrno;
  context->request = *request;
  context->request.consumerId = tmq->consumerId;
  context->cb = cb;
  context->userParam = userParam;
  context->cqLockHeldForAck = 0;
  context->queued = 1;
  SCqClientCqState* state = tmq->cqState;
  if (state == NULL) {
    context->queued = 0;
    *immediate = context;
    return 0;
  }
  if (!state->commitSending) {
    state->commitSending = 1;
    *immediate = context;
    return 0;
  }
  if (state->commitTail != NULL) {
    state->commitTail->next = context;
  } else {
    state->commitHead = context;
  }
  state->commitTail = context;
  return 0;
}

static void cqCommitRequestDirect(tmq_t* tmq, const SCqCommitReq* request, tmq_commit_cb* cb,
                                  void* userParam, bool cqLockHeld) {
  SCqCommitAsyncCtx* context = taosMemoryCalloc(1, sizeof(*context));
  if (context == NULL) {
    if (cb != NULL) cb(tmq, terrno, userParam);
    return;
  }
  context->request = *request;
  context->request.consumerId = tmq->consumerId;
  context->cb = cb;
  context->userParam = userParam;
  context->cqLockHeldForAck = cqLockHeld ? 1 : 0;
  context->queued = 0;
  cqCommitSend(tmq, context);
}

static int32_t cqCommitAsyncCb(void* param, SDataBuf* pBuf, int32_t code) {
  SCqCommitAsyncCtx* context = param;
  if (pBuf != NULL) {
    taosMemoryFreeClear(pBuf->pData);
    taosMemoryFreeClear(pBuf->pEpSet);
  }
  if (context == NULL) return code;

  tmq_t* tmq = context->tmq;
  bool acquired = false;
  if (context->refId > 0) {
    tmq = taosAcquireRef(tmqMgmt.rsetId, context->refId);
    acquired = tmq != NULL;
  }
  if (code == TSDB_CODE_SUCCESS && tmq != NULL && !context->cqLockHeldForAck) {
    cqApplyCommitAck(tmq, &context->request, code);
  }
  bool queued = context->queued != 0;
  if (context->cb != NULL) {
    context->cb(tmq, code, context->userParam);
  }
  if (queued) {
    cqCommitQueueAdvance(tmq);
  }
  if (acquired) {
    TAOS_UNUSED(taosReleaseRef(tmqMgmt.rsetId, context->refId));
  }
  taosMemoryFree(context);
  return code;
}

void tmqCqCommitRequestAsync(tmq_t* tmq, const SCqCommitReq* request, tmq_commit_cb* cb,
                             void* userParam) {
  if (tmq == NULL || request == NULL) {
    if (cb != NULL) cb(tmq, TSDB_CODE_INVALID_PARA, userParam);
    return;
  }
  if (tmq->cqState == NULL || !tmq->cqOpLockReady) {
    cqCommitRequestDirect(tmq, request, cb, userParam, false);
    return;
  }
  SCqCommitAsyncCtx* immediate = NULL;
  (void)taosThreadMutexLock(&tmq->cqOpLock);
  int32_t code = cqCommitQueueEnqueueLocked(tmq, request, cb, userParam, &immediate);
  (void)taosThreadMutexUnlock(&tmq->cqOpLock);
  if (code != 0) {
    if (cb != NULL) cb(tmq, code, userParam);
    return;
  }
  if (immediate != NULL) cqCommitSend(tmq, immediate);
}

void tmqCqCommitRequestAsyncLocked(tmq_t* tmq, const SCqCommitReq* request, tmq_commit_cb* cb,
                                   void* userParam, bool cqLockHeld) {
  if (tmq == NULL || request == NULL) {
    if (cb != NULL) cb(tmq, TSDB_CODE_INVALID_PARA, userParam);
    return;
  }
  if (cqLockHeld) {
    cqCommitRequestDirect(tmq, request, cb, userParam, true);
    return;
  }
  tmqCqCommitRequestAsync(tmq, request, cb, userParam);
}

bool tmqCqIsTopic(tmq_t* tmq, const char* topic) {
  if (tmq == NULL || topic == NULL || tmq->cqState == NULL || tmq->cqState->topics == NULL ||
      !tmq->cqOpLockReady) {
    return false;
  }
  (void)taosThreadMutexLock(&tmq->cqOpLock);
  char fullName[TSDB_TOPIC_FNAME_LEN] = {0};
  SCqClientTopic* item = cqFindLockedTopic(tmq, topic, fullName);
  bool isCq = item != NULL && item->topicType == TOPIC_SUB_TYPE__CQ;
  (void)taosThreadMutexUnlock(&tmq->cqOpLock);
  return isCq;
}

int32_t tmqCqCommitOffsetSync(tmq_t* tmq, const char* topic, int32_t vgId, int64_t offset) {
  if (tmq == NULL || topic == NULL || vgId != 0 || !tmq->cqOpLockReady) return TSDB_CODE_INVALID_PARA;
  (void)taosThreadMutexLock(&tmq->cqOpLock);
  char fullName[TSDB_TOPIC_FNAME_LEN] = {0};
  SCqClientTopic* item = cqFindLockedTopic(tmq, topic, fullName);
  SCqCommitReq request = {0};
  int32_t code = item == NULL ? TSDB_CODE_TMQ_INVALID_TOPIC : cqBuildCommitRequest(item, tmq->groupId, offset, &request);
  (void)taosThreadMutexUnlock(&tmq->cqOpLock);
  if (code != TSDB_CODE_SUCCESS) return code;
  return cqCommitSyncRequest(tmq, &request);
}

void tmqCqCommitOffsetAsync(tmq_t* tmq, const char* topic, int32_t vgId, int64_t offset,
                            tmq_commit_cb* cb, void* userParam) {
  if (tmq == NULL || topic == NULL || vgId != 0 || !tmq->cqOpLockReady) {
    if (cb != NULL) cb(tmq, TSDB_CODE_INVALID_PARA, userParam);
    return;
  }
  SCqCommitAsyncCtx* immediate = NULL;
  (void)taosThreadMutexLock(&tmq->cqOpLock);
  char fullName[TSDB_TOPIC_FNAME_LEN] = {0};
  SCqClientTopic* item = cqFindLockedTopic(tmq, topic, fullName);
  SCqCommitReq request = {0};
  int32_t code = item == NULL ? TSDB_CODE_TMQ_INVALID_TOPIC : cqBuildCommitRequest(item, tmq->groupId, offset, &request);
  if (code == TSDB_CODE_SUCCESS) {
    code = cqCommitQueueEnqueueLocked(tmq, &request, cb, userParam, &immediate);
  }
  (void)taosThreadMutexUnlock(&tmq->cqOpLock);
  if (code != TSDB_CODE_SUCCESS) {
    if (cb != NULL) cb(tmq, code, userParam);
    return;
  }
  if (immediate != NULL) cqCommitSend(tmq, immediate);
}

void tmqCqCommitResultAsync(tmq_t* tmq, const TAOS_RES* result, tmq_commit_cb* cb, void* userParam) {
  if (tmq == NULL || result == NULL || !TD_RES_CQ(result) || !tmq->cqOpLockReady) {
    if (cb != NULL) cb(tmq, TSDB_CODE_TMQ_INVALID_MSG, userParam);
    return;
  }
  const SCqRspObj* cqResult = (const SCqRspObj*)result;
  // A batch without a commit position still belongs to some owner: ownership has to be checked first, otherwise
  // a result from a previous subscription is reported as a successful commit.
  const bool hasOffset = cqResult->hasResultCommitOffset && cqResult->resultCommitOffset > 0;

  SCqCommitAsyncCtx* immediate = NULL;
  (void)taosThreadMutexLock(&tmq->cqOpLock);
  SCqClientTopic* item = cqFindMutableTopic(tmq, cqResult->topic);
  int32_t code = TSDB_CODE_TMQ_CQ_STALE_STATE;
  SCqCommitReq request = {0};
  const bool owned = item != NULL && item->topicType == TOPIC_SUB_TYPE__CQ &&
                     item->instanceId == cqResult->instanceId && item->ownerEpoch == cqResult->ownerEpoch;
  if (owned) code = hasOffset ? cqBuildCommitRequest(item, tmq->groupId, cqResult->resultCommitOffset, &request)
                               : TSDB_CODE_SUCCESS;
  if (code == TSDB_CODE_SUCCESS && hasOffset) {
    code = cqCommitQueueEnqueueLocked(tmq, &request, cb, userParam, &immediate);
  }
  (void)taosThreadMutexUnlock(&tmq->cqOpLock);
  if (code != TSDB_CODE_SUCCESS) {
    if (cb != NULL) cb(tmq, code, userParam);
    return;
  }
  if (!hasOffset) {
    if (cb != NULL) cb(tmq, TSDB_CODE_SUCCESS, userParam);
    return;
  }
  if (immediate != NULL) cqCommitSend(tmq, immediate);
}

int32_t tmqCqCollectCommitRequestsLocked(tmq_t* tmq, SArray** requests, bool lockHeld) {
  if (tmq == NULL || requests == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  *requests = taosArrayInit(0, sizeof(SCqCommitReq));
  if (*requests == NULL) return terrno;
  if (tmq->cqState == NULL || tmq->cqState->topics == NULL) {
    return TSDB_CODE_SUCCESS;
  }
  if (!lockHeld) {
    if (!tmq->cqOpLockReady) return TSDB_CODE_SUCCESS;
    (void)taosThreadMutexLock(&tmq->cqOpLock);
  }
  for (int32_t i = 0; i < taosArrayGetSize(tmq->cqState->topics); ++i) {
    SCqClientTopic* item = taosArrayGet(tmq->cqState->topics, i);
    if (item == NULL || item->topicType != TOPIC_SUB_TYPE__CQ || !item->canCommit) continue;
    SCqCommitReq request = {0};
    int32_t code = cqBuildCommitRequest(item, tmq->groupId, item->commitOffset, &request);
    if (code != TSDB_CODE_SUCCESS || taosArrayPush(*requests, &request) == NULL) {
      if (!lockHeld) (void)taosThreadMutexUnlock(&tmq->cqOpLock);
      taosArrayDestroy(*requests);
      *requests = NULL;
      return code != TSDB_CODE_SUCCESS ? code : TSDB_CODE_OUT_OF_MEMORY;
    }
  }
  if (!lockHeld) (void)taosThreadMutexUnlock(&tmq->cqOpLock);
  return TSDB_CODE_SUCCESS;
}

int32_t tmqCqCollectCommitRequests(tmq_t* tmq, SArray** requests) {
  return tmqCqCollectCommitRequestsLocked(tmq, requests, false);
}

int32_t tmqCqSeek(tmq_t* tmq, const char* topic, int32_t vgId, int64_t offset) {
  if (tmq == NULL || topic == NULL || vgId != 0 || offset <= 0 || !tmq->cqOpLockReady) {
    return TSDB_CODE_INVALID_PARA;
  }
  (void)taosThreadMutexLock(&tmq->cqOpLock);
  char fullName[TSDB_TOPIC_FNAME_LEN] = {0};
  SCqClientTopic* item = cqFindLockedTopic(tmq, topic, fullName);
  if (item == NULL || item->topicType != TOPIC_SUB_TYPE__CQ) {
    (void)taosThreadMutexUnlock(&tmq->cqOpLock);
    return TSDB_CODE_TMQ_INVALID_TOPIC;
  }
  if (item->instanceId <= 0 || item->ownerEpoch <= 0) {
    (void)taosThreadMutexUnlock(&tmq->cqOpLock);
    return TSDB_CODE_MND_CONSUMER_NOT_READY;
  }
  if (item->hasEnd && offset > item->endOffset) {
    (void)taosThreadMutexUnlock(&tmq->cqOpLock);
    return TSDB_CODE_TMQ_CQ_INVALID_TIME;
  }
  if (item->queryGeneration == INT64_MAX) {
    (void)taosThreadMutexUnlock(&tmq->cqOpLock);
    return TSDB_CODE_OUT_OF_RANGE;
  }

  tmqCqWindowOutcomeReset(item);
  cqDropHeldResult(item);
  ++item->queryGeneration;
  item->readOffset = offset;
  // FS: the committable progress of a consumer is the last complete window's end or the target of a successful
  // seek. Keeping the target here lets a later explicit or automatic commit persist it instead of skipping the
  // topic and leaving the seek target unsaved.
  item->canCommit = 1;
  item->commitOffset = offset;
  item->pollError = 0;
  item->hasActiveWindow = 0;
  item->activeWindow = (SCqWindow){0};
  item->initState = item->hasEnd && offset >= item->endOffset ? CQ_TOPIC_INIT__COMPLETE
                                                              : CQ_TOPIC_INIT__READY;
  int64_t generation = item->queryGeneration;
  (void)taosThreadMutexUnlock(&tmq->cqOpLock);
  tqInfoC("consumer:0x%" PRIx64 " seek CQ topic:%s to:%" PRId64 " generation:%" PRId64,
          tmq->consumerId, fullName, offset, generation);
  return TSDB_CODE_SUCCESS;
}

int64_t tmqCqPosition(tmq_t* tmq, const char* topic, int32_t vgId) {
  if (tmq == NULL || topic == NULL || vgId != 0 || !tmq->cqOpLockReady) return TSDB_CODE_INVALID_PARA;
  (void)taosThreadMutexLock(&tmq->cqOpLock);
  char fullName[TSDB_TOPIC_FNAME_LEN] = {0};
  SCqClientTopic* item = cqFindLockedTopic(tmq, topic, fullName);
  int64_t position = 0;
  if (item == NULL || item->topicType != TOPIC_SUB_TYPE__CQ) {
    position = TSDB_CODE_TMQ_INVALID_TOPIC;
  } else if (item->pollError != 0) {
    position = item->pollError;
  } else if (item->initState != CQ_TOPIC_INIT__READY && item->initState != CQ_TOPIC_INIT__COMPLETE) {
    position = TSDB_CODE_MND_CONSUMER_NOT_READY;
  } else {
    position = item->readOffset;
  }
  (void)taosThreadMutexUnlock(&tmq->cqOpLock);
  return position;
}

int64_t tmqCqCommitted(tmq_t* tmq, const char* topic, int32_t vgId) {
  if (tmq == NULL || topic == NULL || vgId != 0 || !tmq->cqOpLockReady) return TSDB_CODE_INVALID_PARA;
  (void)taosThreadMutexLock(&tmq->cqOpLock);
  char fullName[TSDB_TOPIC_FNAME_LEN] = {0};
  SCqClientTopic* item = cqFindLockedTopic(tmq, topic, fullName);
  if (item == NULL || item->topicType != TOPIC_SUB_TYPE__CQ) {
    (void)taosThreadMutexUnlock(&tmq->cqOpLock);
    return TSDB_CODE_TMQ_INVALID_TOPIC;
  }
  if (item->pollError != 0) {
    int64_t error = item->pollError;
    (void)taosThreadMutexUnlock(&tmq->cqOpLock);
    return error;
  }
  if (item->initState != CQ_TOPIC_INIT__READY && item->initState != CQ_TOPIC_INIT__COMPLETE) {
    (void)taosThreadMutexUnlock(&tmq->cqOpLock);
    return TSDB_CODE_MND_CONSUMER_NOT_READY;
  }
  if (item->knownCommitted) {
    int64_t committed = item->committedOffset;
    (void)taosThreadMutexUnlock(&tmq->cqOpLock);
    return committed;
  }
  SCqPositionReq request = {
      .protocolVersion = CQ_PROTOCOL_VERSION,
      .consumerId = tmq->consumerId,
      .requestSeq = cqNextRequestSeq(),
      .initSeq = item->initSeq > 0 ? item->initSeq : 1,
      .instanceId = item->instanceId,
      .ownerEpoch = item->ownerEpoch,
      .purpose = CQ_POSITION_FOR_COMMITTED,
  };
  int32_t expectedPrecision = item->precision;
  if (request.requestSeq <= 0) {
    (void)taosThreadMutexUnlock(&tmq->cqOpLock);
    return TSDB_CODE_TSC_INTERNAL_ERROR;
  }
  tstrncpy(request.cgroup, tmq->groupId, sizeof(request.cgroup));
  tstrncpy(request.topic, item->topic, sizeof(request.topic));
  (void)taosThreadMutexUnlock(&tmq->cqOpLock);

  int32_t len = tSerializeSCqPositionReq(NULL, 0, &request);
  if (len <= 0) return len < 0 ? len : TSDB_CODE_INVALID_MSG;
  void* payload = taosMemoryMalloc(len);
  if (payload == NULL) return terrno;
  if (tSerializeSCqPositionReq(payload, len, &request) != len) {
    taosMemoryFree(payload);
    return TSDB_CODE_INVALID_MSG;
  }
  void* response = NULL;
  int32_t responseLen = 0;
  bool serverResponded = false;
  int32_t code =
      cqSendSync(tmq, TDMT_MND_CQ_POSITION, payload, len, &response, &responseLen, &serverResponded);
  if (code != TSDB_CODE_SUCCESS) return code;
  if (response == NULL) return TSDB_CODE_INVALID_MSG;
  SCqPositionRsp rsp = {0};
  code = tDeserializeSCqPositionRsp(response, responseLen, &rsp);
  if (response != NULL) rpcFreeCont(response);
  if (code != TSDB_CODE_SUCCESS) return code;
  if (rsp.consumerId != request.consumerId || rsp.requestSeq != request.requestSeq ||
      rsp.initSeq != request.initSeq ||
      rsp.instanceId != request.instanceId || rsp.ownerEpoch != request.ownerEpoch ||
      rsp.purpose != CQ_POSITION_FOR_COMMITTED || strcmp(rsp.topic, request.topic) != 0 ||
      strcmp(rsp.cgroup, request.cgroup) != 0 || rsp.precision != expectedPrecision) {
    return TSDB_CODE_TMQ_CQ_STALE_STATE;
  }
  return rsp.hasSaved ? rsp.savedOffset : TSDB_CODE_TMQ_NO_COMMITTED;
}

int32_t tmqCqGetAssignment(tmq_t* tmq, const char* topic, tmq_topic_assignment** assignment,
                           int32_t* numOfAssignment) {
  if (tmq == NULL || topic == NULL || assignment == NULL || numOfAssignment == NULL ||
      !tmq->cqOpLockReady) {
    return TSDB_CODE_INVALID_PARA;
  }
  *assignment = NULL;
  *numOfAssignment = 0;
  (void)taosThreadMutexLock(&tmq->cqOpLock);
  char fullName[TSDB_TOPIC_FNAME_LEN] = {0};
  SCqClientTopic* item = cqFindLockedTopic(tmq, topic, fullName);
  int32_t code = TSDB_CODE_SUCCESS;
  if (item == NULL || item->topicType != TOPIC_SUB_TYPE__CQ) {
    code = TSDB_CODE_TMQ_INVALID_TOPIC;
  } else if (item->initState != CQ_TOPIC_INIT__READY && item->initState != CQ_TOPIC_INIT__COMPLETE) {
    code = item->pollError != 0 ? item->pollError : TSDB_CODE_MND_CONSUMER_NOT_READY;
  }
  if (code == TSDB_CODE_SUCCESS) {
    *assignment = taosMemoryCalloc(1, sizeof(tmq_topic_assignment));
    if (*assignment == NULL) {
      code = terrno;
    } else {
      **assignment = (tmq_topic_assignment){
          .vgId = 0,
          .begin = 1,
          .end = item->hasEnd ? item->endOffset : INT64_MAX,
          .currentOffset = item->readOffset,
      };
      *numOfAssignment = 1;
    }
  }
  (void)taosThreadMutexUnlock(&tmq->cqOpLock);
  return code;
}

int32_t tmqCqInitializeAll(tmq_t* tmq) {
  if (tmq == NULL || tmq->cqState == NULL || tmq->cqState->topics == NULL) return 0;
  int32_t firstCode = 0;
  for (int32_t i = 0; i < taosArrayGetSize(tmq->cqState->topics); ++i) {
    SCqClientTopic* topic = (SCqClientTopic*)taosArrayGet(tmq->cqState->topics, i);
    if (topic == NULL || topic->topicType != TOPIC_SUB_TYPE__CQ ||
        topic->initState == CQ_TOPIC_INIT__READY || topic->initState == CQ_TOPIC_INIT__COMPLETE) {
      continue;
    }
    int32_t code = cqInitializeTopic(tmq, topic);
    if (code != 0) {
      topic->pollError = code;
      if (firstCode == 0) firstCode = code;
      continue;
    }
    if (topic->pollError != 0) topic->pollError = 0;
  }
  return firstCode;
}

bool tmqCqTopicReady(tmq_t* tmq, const char* topic) {
  if (tmq == NULL || topic == NULL || !tmq->cqOpLockReady) return false;
  (void)taosThreadMutexLock(&tmq->cqOpLock);
  const SCqClientTopic* item =
      tmq->cqState != NULL ? cqFindStateTopic(tmq->cqState, topic) : NULL;
  bool ready = item != NULL &&
               (item->initState == CQ_TOPIC_INIT__READY || item->initState == CQ_TOPIC_INIT__COMPLETE);
  (void)taosThreadMutexUnlock(&tmq->cqOpLock);
  return ready;
}

static int32_t cqInstallActive(tmq_t* tmq, SCqClientSubscribeOp* operation) {
  if (tmq->cqState == NULL) {
    tmq->cqState = (SCqClientCqState*)taosMemoryCalloc(1, sizeof(*tmq->cqState));
    if (tmq->cqState == NULL) return terrno;
  }
  if (operation->installTopics == NULL) return TSDB_CODE_INVALID_MSG;
  if (tmq->cqState->topics != NULL) {
    for (int32_t i = 0; i < taosArrayGetSize(tmq->cqState->topics); ++i) {
      SCqClientTopic* previous = (SCqClientTopic*)taosArrayGet(tmq->cqState->topics, i);
      if (previous == NULL) continue;
      SCqClientTopic* retained = cqFindArrayTopic(operation->installTopics, previous->topic);
      if (retained != NULL && retained->topicType == TOPIC_SUB_TYPE__CQ &&
          retained->instanceId == previous->instanceId &&
          retained->ownerEpoch == previous->ownerEpoch) {
        // The install copy was cloned when the operation started; refresh it from the live topic so a seek or
        // an acknowledged commit completed while the confirm was in flight is not overwritten by that snapshot.
        cqCopyTopicInit(retained, previous);
        cqTransferRetainedRuntime(retained, previous);
      } else {
        // The topic left the set, so its in-flight window can never be delivered by this consumer.
        tmqCqWindowOutcomeReset(previous);
      }
    }
  }
  cqFreeTopicArray(&tmq->cqState->topics);
  tmq->cqState->topics = operation->installTopics;
  operation->installTopics = NULL;
  tmq->cqState->everUsed = 1;
  tmq->cqState->activeSetVersion = operation->newSetVersion;
  atomic_store_8(&tmq->status, TMQ_CONSUMER_STATUS__READY);
  tmqCqReconcileRuntime(tmq, tmq->cqState->topics);
  tqInfoC("consumer:0x%" PRIx64 " installed CQ subscription with %zu topics and set version:%" PRId64,
          tmq->consumerId, taosArrayGetSize(tmq->cqState->topics), operation->newSetVersion);
  return 0;
}

static int32_t cqInstallAndInitializeActive(tmq_t* tmq, SCqClientSubscribeOp** operation) {
  if (tmq == NULL || operation == NULL || *operation == NULL) return TSDB_CODE_INVALID_PARA;
  int32_t code = cqInstallActive(tmq, *operation);
  if (code != 0) return code;
  if (tmq->cqState != NULL && tmq->cqState->pendingOp == *operation) {
    tmq->cqState->pendingOp = NULL;
  }
  cqDestroyOperation(operation);
  int32_t initCode = tmqCqInitializeAll(tmq);
  if (initCode != 0) {
    // The server already confirmed the subscription, so only the per-topic position probe failed.
    // Keep the confirmed set active, record the cause on the affected topics and let the next poll
    // retry the topics that are not ready yet instead of reporting the subscription as failed.
    tqWarnC("consumer:0x%" PRIx64
            " installed CQ subscription with %zu topics, positions not ready yet, code:%s",
            tmq->consumerId, taosArrayGetSize(tmq->cqState->topics), tstrerror(initCode));
  }
  return 0;
}

int32_t tmqCqCancelPending(tmq_t* tmq) {
  if (tmq == NULL || tmq->cqState == NULL || tmq->cqState->pendingOp == NULL) return 0;

  SCqClientSubscribeOp* operation = tmq->cqState->pendingOp;
  bool definitive = false;
  int32_t code = 0;

  if (operation->opId == 0 || operation->stage == 0) {
    code = cqPrepare(tmq, operation, &definitive);
    if (code != 0) {
      if (definitive) {
        cqClearPending(tmq);
        cqReconcileRuntimeToActive(tmq);
      }
      return code;
    }
  }

  if (operation->stage == CQ_SUB_OP_PENDING) {
    code = cqStatus(tmq, operation, &definitive);
    if (code != 0) {
      if (definitive) {
        cqClearPending(tmq);
        cqReconcileRuntimeToActive(tmq);
      }
      return code;
    }
  }

  if (operation->stage == CQ_SUB_OP_ACTIVE) {
    code = cqInstallActive(tmq, operation);
    if (code != 0) return code;
    if (tmq->cqState != NULL && tmq->cqState->pendingOp == operation) {
      tmq->cqState->pendingOp = NULL;
    }
    cqDestroyOperation(&operation);
    return 0;
  }
  if (operation->stage == CQ_SUB_OP_ABORT) {
    cqClearPending(tmq);
    cqReconcileRuntimeToActive(tmq);
    return 0;
  }
  if (operation->stage != CQ_SUB_OP_PENDING) return TSDB_CODE_TMQ_INVALID_STATUS;

  code = cqAbort(tmq, operation, &definitive);
  if (code != 0 && !definitive) return code;
  if (code != 0) {
    cqClearPending(tmq);
    cqReconcileRuntimeToActive(tmq);
    return code;
  }
  if (operation->stage != CQ_SUB_OP_ABORT && operation->stage != CQ_SUB_OP_ACTIVE) {
    return TSDB_CODE_TMQ_INVALID_STATUS;
  }
  cqClearPending(tmq);
  cqReconcileRuntimeToActive(tmq);
  return 0;
}

int32_t tmqCqTrySubscribe(tmq_t* tmq, const tmq_list_t* topicList, bool* handled) {
  if (tmq == NULL || topicList == NULL || handled == NULL) return TSDB_CODE_INVALID_PARA;
  *handled = false;
  bool oldCq = tmq->cqState != NULL &&
               (tmq->cqState->everUsed || tmq->cqState->identityUsed || tmq->cqState->pendingOp != NULL);

  SArray* resolved = NULL;
  bool hasCq = false;
  int32_t code = cqResolveTopics(tmq, topicList, &resolved, &hasCq);
  if (code != 0) {
    tqErrorC("consumer:0x%" PRIx64 " failed to resolve CQ subscription topics, code:%s", tmq->consumerId,
             tstrerror(code));
    *handled = true;
    return code;
  }
  tqDebugC("consumer:0x%" PRIx64 " resolved CQ subscription set, hasCq:%d, oldCq:%d, capabilities:0x%" PRIx64,
           tmq->consumerId, hasCq ? 1 : 0, oldCq ? 1 : 0,
           tmq->cqState == NULL ? 0 : tmq->cqState->capabilities);
  if (!hasCq && !oldCq) {
    cqFreeTopicArray(&resolved);
    return 0;
  }
  *handled = true;
  if (tmq->cqState == NULL) {
    tmq->cqState = (SCqClientCqState*)taosMemoryCalloc(1, sizeof(*tmq->cqState));
    if (tmq->cqState == NULL) {
      cqFreeTopicArray(&resolved);
      return terrno;
    }
  }
  if (!tmq->cqState->capabilityKnown) {
    uint64_t capabilities = 0;
    code = cqQueryCapability(tmq, &capabilities);
    if (code == 0) {
      tmq->cqState->capabilityKnown = 1;
      tmq->cqState->capabilities = capabilities;
    } else if (cqIsTopicNotProcessed(code)) {
      tqDebugC("consumer:0x%" PRIx64 " CQ capability is unavailable, code:%s", tmq->consumerId,
               tstrerror(code));
      cqFreeTopicArray(&resolved);
      return TSDB_CODE_TMQ_CQ_NOT_SUPPORTED;
    } else {
      cqFreeTopicArray(&resolved);
      return code;
    }
  }
  if ((tmq->cqState->capabilities &
       (CQ_CAPABILITY_SUBSCRIPTION_OPERATIONS | CQ_CAPABILITY_COMMIT)) !=
      (CQ_CAPABILITY_SUBSCRIPTION_OPERATIONS | CQ_CAPABILITY_COMMIT)) {
    cqFreeTopicArray(&resolved);
    return TSDB_CODE_TMQ_CQ_NOT_SUPPORTED;
  }

  SCqClientSubscribeOp* operation = tmq->cqState->pendingOp;
  if (operation == NULL && hasCq && cqTopicsEqual(tmq->cqState->topics, resolved)) {
    cqFreeTopicArray(&resolved);
    return tmqCqInitializeAll(tmq);
  }
  if (operation != NULL && !cqTopicsEqual(operation->newTopics, resolved)) {
    bool definitive = false;
    code = cqDriveOperation(tmq, operation, &definitive);
    if (code != 0) {
      if (definitive) cqClearPending(tmq);
      cqFreeTopicArray(&resolved);
      return code;
    }
    if (operation->stage == CQ_SUB_OP_ACTIVE) {
      code = cqInstallAndInitializeActive(tmq, &operation);
    } else if (operation->stage != CQ_SUB_OP_ABORT) {
      code = TSDB_CODE_TMQ_INVALID_STATUS;
    }
    if (code != 0) {
      cqFreeTopicArray(&resolved);
      return code;
    }
  }

  if (operation == NULL) {
    code = cqCreateOperation(tmq, resolved, &operation);
    if (code != 0) {
      cqFreeTopicArray(&resolved);
      return code;
    }
    tmq->cqState->pendingOp = operation;
  }
  cqFreeTopicArray(&resolved);

  bool definitive = false;
  code = cqDriveOperation(tmq, operation, &definitive);
  if (code != 0) {
    if (definitive) {
      cqClearPending(tmq);
      cqReconcileRuntimeToActive(tmq);
    }
    if (code == TSDB_CODE_TMQ_CONSUMER_CLOSED) {
      atomic_store_8(&tmq->status, TMQ_CONSUMER_STATUS__CLOSED);
      if (tmq->cqState->topics != NULL) {
        for (int32_t i = 0; i < taosArrayGetSize(tmq->cqState->topics); ++i) {
          SCqClientTopic* item = (SCqClientTopic*)taosArrayGet(tmq->cqState->topics, i);
          if (item != NULL) tmqCqWindowOutcomeReset(item);
        }
      }
      cqFreeTopicArray(&tmq->cqState->topics);
      cqReconcileRuntimeToActive(tmq);
    }
    return code;
  }
  if (operation->stage == CQ_SUB_OP_ACTIVE) {
    code = cqInstallAndInitializeActive(tmq, &operation);
  } else if (operation->stage == CQ_SUB_OP_ABORT) {
    tmq->cqState->pendingOp = NULL;
    cqDestroyOperation(&operation);
    cqReconcileRuntimeToActive(tmq);
    code = TSDB_CODE_TMQ_CQ_STALE_STATE;
  } else {
    code = TSDB_CODE_TMQ_INVALID_STATUS;
  }
  return code;
}

int32_t tmqCqUnsubscribe(tmq_t* tmq) {
  if (tmq == NULL || tmq->cqState == NULL) return 0;
  tmq_list_t* empty = tmq_list_new();
  if (empty == NULL) return terrno;
  bool handled = false;
  int32_t code = tmqCqTrySubscribe(tmq, empty, &handled);
  tmq_list_destroy(empty);
  return handled ? code : 0;
}

bool tmqCqIsEnabled(tmq_t* tmq) {
  return tmq != NULL && tmq->cqState != NULL && tmq->cqState->everUsed;
}

bool tmqCqHasOrdinaryActive(tmq_t* tmq) {
  if (tmq == NULL || tmq->cqState == NULL || tmq->cqState->topics == NULL) return false;
  for (int32_t i = 0; i < taosArrayGetSize(tmq->cqState->topics); ++i) {
    const SCqClientTopic* item = (const SCqClientTopic*)taosArrayGet(tmq->cqState->topics, i);
    if (item != NULL && item->topicType != TOPIC_SUB_TYPE__CQ) return true;
  }
  return false;
}

int32_t tmqCqAppendSubscription(tmq_t* tmq, tmq_list_t* topics) {
  if (tmq == NULL || topics == NULL || tmq->cqState == NULL || tmq->cqState->topics == NULL) return 0;
  for (int32_t i = 0; i < taosArrayGetSize(tmq->cqState->topics); ++i) {
    const SCqClientTopic* item = (const SCqClientTopic*)taosArrayGet(tmq->cqState->topics, i);
    if (item == NULL) return TSDB_CODE_INVALID_MSG;
    const char* name = strchr(item->topic, '.');
    name = name == NULL ? item->topic : name + 1;
    bool exists = false;
    for (int32_t j = 0; j < taosArrayGetSize(&topics->container); ++j) {
      const char* current = (const char*)taosArrayGetP(&topics->container, j);
      if (current != NULL && strcmp(current, name) == 0) {
        exists = true;
        break;
      }
    }
    if (!exists && tmq_list_append(topics, name) != 0) return terrno;
    tqInfoC("consumer:0x%" PRIx64 " subscription reports CQ topic:%s", tmq->consumerId, name);
  }
  return 0;
}

void tmqCqDestroy(tmq_t* tmq) {
  if (tmq == NULL || tmq->cqState == NULL) return;
  SCqCommitAsyncCtx* commitOp = tmq->cqState->commitHead;
  tmq->cqState->commitHead = NULL;
  tmq->cqState->commitTail = NULL;
  tmq->cqState->commitSending = 0;
  while (commitOp != NULL) {
    SCqCommitAsyncCtx* next = commitOp->next;
    if (commitOp->cb != NULL) {
      commitOp->cb(tmq, TSDB_CODE_TMQ_CONSUMER_CLOSED, commitOp->userParam);
    }
    taosMemoryFree(commitOp);
    commitOp = next;
  }
  cqDestroyOperation(&tmq->cqState->pendingOp);
  if (tmq->cqState->topics != NULL) {
    for (int32_t i = 0; i < taosArrayGetSize(tmq->cqState->topics); ++i) {
      SCqClientTopic* item = (SCqClientTopic*)taosArrayGet(tmq->cqState->topics, i);
      tmqCqWindowOutcomeReset(item);
    }
  }
  cqFreeTopicArray(&tmq->cqState->topics);
  taosMemoryFree(tmq->cqState);
  tmq->cqState = NULL;
}

#ifdef BUILD_TEST_SEAM
void tmqCqTestSetRpcHook(FtmqCqTestRpc hook, void* context) {
  gCqTestRpcHook = hook;
  gCqTestRpcHookContext = context;
}

void tmqCqTestClearRpcHook(void) {
  gCqTestRpcHook = NULL;
  gCqTestRpcHookContext = NULL;
}

void tmqCqTestSetResolveHook(FtmqCqTestResolveTopic hook, void* context) {
  gCqTestResolveHook = hook;
  gCqTestResolveHookContext = context;
}

void tmqCqTestClearResolveHook(void) {
  gCqTestResolveHook = NULL;
  gCqTestResolveHookContext = NULL;
}

void tmqCqTestSetOutcomeHook(FtmqCqTestOutcome hook, void* context) {
  gCqTestOutcomeHook = hook;
  gCqTestOutcomeHookContext = context;
}

void tmqCqTestClearOutcomeHook(void) {
  gCqTestOutcomeHook = NULL;
  gCqTestOutcomeHookContext = NULL;
}

void tmqCqTestSetWallclockMs(int64_t wallclockMs) { gCqTestWallclockMs = wallclockMs; }
void tmqCqTestSetMonoTimestampMs(int64_t monoMs) { gCqTestMonoTimestampMs = monoMs; }
void tmqCqTestClearClockOverrides(void) {
  gCqTestWallclockMs = INT64_MIN;
  gCqTestMonoTimestampMs = INT64_MIN;
}

int32_t tmqCqTestCreatePending(tmq_t* tmq, const SCqClientTopic* topics, int32_t count) {
  if (tmq == NULL || (count > 0 && topics == NULL)) return TSDB_CODE_INVALID_PARA;
  if (tmq->cqState == NULL) {
    tmq->cqState = (SCqClientCqState*)taosMemoryCalloc(1, sizeof(*tmq->cqState));
    if (tmq->cqState == NULL) return terrno;
  }
  if (tmq->cqState->pendingOp != NULL) return TSDB_CODE_MND_CONSUMER_NOT_READY;

  SArray* input = taosArrayInit(count == 0 ? 1 : count, sizeof(SCqClientTopic));
  if (input == NULL) return terrno;
  for (int32_t i = 0; i < count; ++i) {
    if (taosArrayPush(input, &topics[i]) == NULL) {
      taosArrayDestroy(input);
      return terrno;
    }
  }
  int32_t code = cqCreateOperation(tmq, input, &tmq->cqState->pendingOp);
  taosArrayDestroy(input);
  return code;
}

int32_t tmqCqTestDrive(tmq_t* tmq) {
  if (tmq == NULL || tmq->cqState == NULL || tmq->cqState->pendingOp == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  bool definitive = false;
  int32_t code = cqDriveOperation(tmq, tmq->cqState->pendingOp, &definitive);
  if (code != 0 && definitive) cqClearPending(tmq);
  return code;
}

int32_t tmqCqTestInstallActive(tmq_t* tmq) {
  if (tmq == NULL || tmq->cqState == NULL || tmq->cqState->pendingOp == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (tmq->cqOpLockReady) (void)taosThreadMutexLock(&tmq->cqOpLock);
  SCqClientSubscribeOp* operation = tmq->cqState->pendingOp;
  int32_t code = cqInstallAndInitializeActive(tmq, &operation);
  if (tmq->cqOpLockReady) (void)taosThreadMutexUnlock(&tmq->cqOpLock);
  return code;
}

int32_t tmqCqTestInitialize(tmq_t* tmq) {
  return tmqCqInitializeAll(tmq);
}

int32_t tmqCqTestApplyPosition(tmq_t* tmq, const SCqPositionRsp* response) {
  return cqApplyPosition(tmq, response);
}

SCqClientSubscribeOp* tmqCqTestGetPending(tmq_t* tmq) {
  return tmq != NULL && tmq->cqState != NULL ? tmq->cqState->pendingOp : NULL;
}

SCqClientTopic* tmqCqTestFindTopic(tmq_t* tmq, const char* topic) {
  return cqFindMutableTopic(tmq, topic);
}
#endif

static void cqPollAdvanceWindow(SCqClientTopic* topic, int64_t windowEnd, bool markCommittable) {
  topic->readOffset = windowEnd;
  // The commit position may only follow the read position once the batch that closes the window is actually
  // delivered; until then a commit must not save a position the application never received.
  if (markCommittable) {
    topic->canCommit = 1;
    topic->commitOffset = windowEnd;
  }
  topic->hasActiveWindow = 0;
  topic->activeWindow = (SCqWindow){0};
  if (topic->hasEnd && topic->readOffset >= topic->endOffset) {
    topic->initState = CQ_TOPIC_INIT__COMPLETE;
  } else {
    topic->initState = CQ_TOPIC_INIT__READY;
  }
}

static SCqRspObj* cqPollWrapOutcome(tmq_t* tmq, const SCqClientTopic* topic,
                                    SCqFetchOutcome* outcome, int64_t resultCommitOffset,
                                    bool hasResultCommitOffset, bool retainSource) {
  SCqRspObj* result =
      tmqCqResultCreate(tmq, topic, outcome, resultCommitOffset, hasResultCommitOffset, retainSource);
  if (result == NULL && outcome->result != NULL) {
    tqWarnC("consumer:0x%" PRIx64 " failed to wrap owned CQ result, retrying without re-execution, code:%s",
            tmq->consumerId, tstrerror(terrno));
    result =
        tmqCqResultCreate(tmq, topic, outcome, resultCommitOffset, hasResultCommitOffset, retainSource);
  }
  return result;
}

static int64_t cqResultDeliveredRows(const SCqRspObj* result) {
  if (result == NULL) return 0;
  if (result->result != NULL) {
    return (int64_t)((const SRequestObj*)result->result)->body.resInfo.numOfRows;
  }
  return (int64_t)result->resInfo.numOfRows;
}

int32_t tmqCqPollStep(tmq_t* tmq, int64_t remainingMs, bool* progressed, TAOS_RES** result) {
  if (progressed != NULL) *progressed = false;
  if (result == NULL) return TSDB_CODE_INVALID_PARA;
  *result = NULL;
  if (tmq == NULL || tmq->cqState == NULL || tmq->cqState->topics == NULL) return 0;

  if (tmq->cqOpLockReady) {
    (void)taosThreadMutexLock(&tmq->cqOpLock);
  }

  int32_t numOfTopics = taosArrayGetSize(tmq->cqState->topics);
  int32_t cursor = numOfTopics > 0 ? tmq->cqState->pollCursor % numOfTopics : 0;
  if (cursor < 0) cursor = 0;
  bool    anyEffective = false;
  bool    allComplete = true;
  int32_t firstError = 0;
  int32_t code = 0;
  bool    executed = false;
  // One budget for the whole poll: every topic only gets what is left of it, so two slow topics cannot each
  // spend the same positive timeout.
  const int64_t pollStartMonoMs = tmqCqMonoTimestampMs();

  for (int32_t offset = 0; offset < numOfTopics && !executed; ++offset) {
    int32_t index = (cursor + offset) % numOfTopics;
    SCqClientTopic* topic = (SCqClientTopic*)taosArrayGet(tmq->cqState->topics, index);
    if (topic == NULL || topic->topicType != TOPIC_SUB_TYPE__CQ) continue;
    anyEffective = true;

    // A batch held from a window that has already been closed is handed over before any other
    // check, because a finite CQ is flagged complete in the same step that closed its last window.
    if (topic->heldResult != NULL && !topic->hasActiveWindow) {
      SCqRspObj* deliver = (SCqRspObj*)topic->heldResult;
      topic->heldResult = NULL;
      // The window closed when this batch arrived, but its end only becomes committable now that the batch
      // is actually handed over, so a commit issued between the two polls cannot skip undelivered rows.
      topic->canCommit = 1;
      topic->commitOffset = topic->heldWindowEnd != 0 ? topic->heldWindowEnd : topic->readOffset;
      deliver->resultCommitOffset = topic->commitOffset;
      deliver->hasResultCommitOffset = 1;
      int64_t deliveredRows = cqResultDeliveredRows(deliver);
      topic->reportRows = deliveredRows > INT64_MAX - topic->reportRows ? INT64_MAX
                                                                       : topic->reportRows + deliveredRows;
      if (progressed != NULL) *progressed = true;
      executed = true;
      tmq->cqState->pollCursor = (index + 1) % numOfTopics;
      *result = (TAOS_RES*)deliver;
      code = TSDB_CODE_SUCCESS;
      break;
    }

    if (topic->initState == CQ_TOPIC_INIT__COMPLETE) continue;
    allComplete = false;

    if (topic->initState != CQ_TOPIC_INIT__READY && topic->pollError != 0 &&
        cqIsTransientCode(topic->pollError)) {
      int32_t initCode = cqInitializeTopic(tmq, topic);
      if (initCode != 0) {
        topic->pollError = initCode;
        if (firstError == 0) firstError = initCode;
        continue;
      }
      topic->pollError = 0;
    }
    if (topic->pollError != 0) {
      if (firstError == 0) firstError = topic->pollError;
      continue;
    }
    if (topic->initState != CQ_TOPIC_INIT__READY) {
      if (firstError == 0) firstError = TSDB_CODE_MND_CONSUMER_NOT_READY;
      continue;
    }
    if (topic->definition == NULL || topic->precision != topic->definition->precision) {
      topic->pollError = topic->definition == NULL ? TSDB_CODE_TMQ_CQ_STALE_STATE
                                                   : TSDB_CODE_TMQ_CQ_PRECISION_CHANGED;
      if (firstError == 0) firstError = topic->pollError;
      continue;
    }

    timezone_t timezone = tzalloc(topic->definition->timezoneName);
    if (timezone == NULL) {
      topic->pollError = TSDB_CODE_TMQ_CQ_INVALID_TIME;
      if (firstError == 0) firstError = topic->pollError;
      continue;
    }
    SCqTimeConfig config = {0};
    code = cqDefinitionToTimeConfig(topic->definition, timezone, &config);
    if (code != TSDB_CODE_SUCCESS) {
      tzfree(timezone);
      topic->pollError = code;
      if (firstError == 0) firstError = code;
      continue;
    }

    SCqWindow       window = topic->activeWindow;
    ECqWindowStatus status = CQ_WINDOW_WAIT;
    if (topic->hasActiveWindow) {
      status = CQ_WINDOW_READY;
      tzfree(timezone);
    } else {
      code = cqComputeNextWindow(&config, topic->readOffset, cqWallclockTicks(config.precision), &window, &status);
      // config.timezone is only needed for the calendar boundary above.
      tzfree(timezone);
      if (code != TSDB_CODE_SUCCESS) {
        topic->pollError = code;
        if (firstError == 0) firstError = code;
        continue;
      }
    }

    if (status == CQ_WINDOW_COMPLETE) {
      topic->initState = CQ_TOPIC_INIT__COMPLETE;
      topic->hasActiveWindow = 0;
      topic->activeWindow = (SCqWindow){0};
      if (progressed != NULL) *progressed = true;
      continue;
    }
    if (status == CQ_WINDOW_WAIT) {
      continue;
    }

    if (!topic->hasActiveWindow) {
      topic->activeWindow = window;
      topic->hasActiveWindow = 1;
    }

    SCqFetchOutcome outcome = {0};
    int64_t         remaining = tmqCqRemainingBudgetMs(pollStartMonoMs, remainingMs, tmqCqMonoTimestampMs());
    int64_t         queryWaitMs = 0;
    if (remaining < 0) {
      queryWaitMs = EMPTY_BLOCK_POLL_IDLE_DURATION;
    } else if (remaining > 0) {
      queryWaitMs = remaining < EMPTY_BLOCK_POLL_IDLE_DURATION ? remaining : EMPTY_BLOCK_POLL_IDLE_DURATION;
    }
#ifdef BUILD_TEST_SEAM
    if (gCqTestOutcomeHook != NULL) {
      code = gCqTestOutcomeHook(tmq, topic, window.start, window.end, topic->queryGeneration,
                                &outcome, gCqTestOutcomeHookContext);
    } else
#endif
    {
      code = tmqCqWindowOutcomeStep(tmq, topic, window.start, window.end, topic->queryGeneration,
                                    queryWaitMs, &outcome);
    }
    if (progressed != NULL) *progressed = true;
    if (code != TSDB_CODE_SUCCESS && outcome.kind == CQ_FETCH_OUTCOME_ERROR) {
      // A failure that never reached the reader (for example the task allocation before dispatch) must not
      // latch the topic as broken: report it for this poll and keep the window so the next poll retries it.
      // Only a lost context needs an explicit recovery.
      if (firstError == 0) firstError = outcome.code != 0 ? outcome.code : code;
      tmqCqFetchOutcomeReset(&outcome);
      continue;
    }
    if (code != TSDB_CODE_SUCCESS && outcome.kind == CQ_FETCH_OUTCOME_CONTEXT_LOST) {
      topic->pollError = outcome.code != 0 ? outcome.code : code;
      if (firstError == 0) firstError = topic->pollError;
      tmqCqFetchOutcomeReset(&outcome);
      continue;
    }
    if (outcome.kind == CQ_FETCH_OUTCOME_WAIT || code == TSDB_CODE_TIMEOUT_ERROR) {
      tmqCqFetchOutcomeReset(&outcome);
      continue;
    }
    if (code != TSDB_CODE_SUCCESS) {
      // Keep the active window and any held result so the next poll retries;
      // only an explicit context-lost outcome latches the topic above.
      if (firstError == 0) firstError = outcome.code != 0 ? outcome.code : code;
      tmqCqFetchOutcomeReset(&outcome);
      continue;
    }

    executed = true;
    tmq->cqState->pollCursor = (index + 1) % numOfTopics;
    // FS: a batch is only handed to the application once the next block or the end of the window
    // proves how far the consumer really got, so the result it carries a committable position
    // instead of the previous window boundary.
    const int64_t priorCommitOffset = topic->commitOffset;
    const bool    priorCanCommit = topic->canCommit != 0;
    if (outcome.kind == CQ_FETCH_OUTCOME_BATCH_WITH_EOF || outcome.kind == CQ_FETCH_OUTCOME_BATCH) {
      bool complete = outcome.kind == CQ_FETCH_OUTCOME_BATCH_WITH_EOF;
      SCqRspObj* wrapped = cqPollWrapOutcome(tmq, topic, &outcome, complete ? window.end : priorCommitOffset,
                                             complete ? true : priorCanCommit,
                                             !complete);
      if (wrapped == NULL) {
        code = TSDB_CODE_TMQ_CQ_CONTEXT_LOST;
        topic->pollError = code;
        if (firstError == 0) firstError = code;
        tmqCqFetchOutcomeReset(&outcome);
      } else {
        SCqRspObj* deliver = (SCqRspObj*)topic->heldResult;
        topic->heldResult = NULL;
        if (complete) {
          // Only a batch delivered here can prove the window end; a batch that stays held does so on the next
          // poll, and only then does the position become committable.
          cqPollAdvanceWindow(topic, window.end, deliver == NULL);
        }
        if (deliver != NULL) {
          // The held batch is confirmed by this block; it can only vouch for the position that was
          // committable before this window ended.
          deliver->resultCommitOffset = priorCommitOffset;
          deliver->hasResultCommitOffset = priorCanCommit ? 1 : 0;
        }
        if (deliver != NULL || !complete) {
          topic->heldResult = (struct SCqRspObj*)wrapped;
          topic->heldWindowEnd = window.end;
        } else {
          // A single complete block needs no confirmation: hand it over immediately.
          wrapped->resultCommitOffset = window.end;
          wrapped->hasResultCommitOffset = 1;
        }
        SCqRspObj* delivered = deliver != NULL ? deliver : (complete ? wrapped : NULL);
        if (delivered != NULL) {
          int64_t deliveredRows = cqResultDeliveredRows(delivered);
          topic->reportRows = deliveredRows > INT64_MAX - topic->reportRows ? INT64_MAX
                                                                           : topic->reportRows + deliveredRows;
          *result = (TAOS_RES*)delivered;
        }
        code = TSDB_CODE_SUCCESS;
      }
    } else if (outcome.kind == CQ_FETCH_OUTCOME_EOF || outcome.kind == CQ_FETCH_OUTCOME_EMPTY_RESULT) {
      cqPollAdvanceWindow(topic, window.end, true);
      SCqRspObj* deliver = (SCqRspObj*)topic->heldResult;
      topic->heldResult = NULL;
      if (deliver != NULL) {
        // The end of the window confirms the last held block, which may now commit the window end.
        deliver->resultCommitOffset = window.end;
        deliver->hasResultCommitOffset = 1;
        int64_t deliveredRows = cqResultDeliveredRows(deliver);
        topic->reportRows = deliveredRows > INT64_MAX - topic->reportRows ? INT64_MAX
                                                                         : topic->reportRows + deliveredRows;
        *result = (TAOS_RES*)deliver;
      }
      code = TSDB_CODE_SUCCESS;
    } else {
      code = TSDB_CODE_TMQ_CQ_STALE_STATE;
      topic->pollError = code;
      if (firstError == 0) firstError = code;
    }
    tmqCqFetchOutcomeReset(&outcome);
  }

  if (tmq->cqOpLockReady) {
    (void)taosThreadMutexUnlock(&tmq->cqOpLock);
  }
  if (*result != NULL) return TSDB_CODE_SUCCESS;
  if (firstError != 0) return firstError;
  if (code != TSDB_CODE_SUCCESS) return code;
  if (anyEffective && allComplete) return TSDB_CODE_TMQ_CQ_COMPLETE;
  return TSDB_CODE_SUCCESS;
}
