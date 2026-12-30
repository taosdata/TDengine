/*
 * Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 */

#include "mndCq.h"

#include "mndConsumer.h"
#include "mndPrivilege.h"
#include "mndTopic.h"
#include "mndTrans.h"
#include "mndTxnSeq.h"
#include "mndUser.h"

#ifdef BUILD_TEST_SEAM
static volatile int32_t sCqTestTopicMutationFailureAfter = -1;
static volatile int32_t sCqTestTopicMutationCount = 0;

void mndCqSubscribeTestSetTopicMutationFailure(int32_t after) {
  sCqTestTopicMutationFailureAfter = after;
  sCqTestTopicMutationCount = 0;
}
#endif

static int32_t mndCqSubscribeTopicMutationResult(void) {
#ifdef BUILD_TEST_SEAM
  ++sCqTestTopicMutationCount;
  if (sCqTestTopicMutationFailureAfter >= 0 &&
      sCqTestTopicMutationCount > sCqTestTopicMutationFailureAfter) {
    sCqTestTopicMutationFailureAfter = -1;
    return TSDB_CODE_OUT_OF_MEMORY;
  }
#endif
  return TSDB_CODE_SUCCESS;
}

static int32_t mndCqSubscribeAcquireUser(SRpcMsg *request, SUserObj **user) {
  SMnode *mnode = request->info.node;
  TAOS_CHECK_RETURN(mndAcquireUser(mnode, RPC_MSG_USER(request), user));
  if (!(*user)->enable) return TSDB_CODE_MND_USER_DISABLED;
#ifdef TD_ENTERPRISE
  return mndCheckDbPrivilege(mnode, RPC_MSG_USER(request), RPC_MSG_TOKEN(request), MND_OPER_USE_DB, NULL);
#else
  return 0;
#endif
}

static int32_t mndCqSubscribeCheckIdentity(SRpcMsg *request, int64_t consumerId, const char *cgroup) {
  SUserObj *user = NULL;
  int32_t code = mndCqSubscribeAcquireUser(request, &user);
  if (code == 0) {
    code = mndCqCheckConsumerIdentity(request->info.node, consumerId, user->acctId, user->user, cgroup);
  }
  if (user != NULL) mndReleaseUser(request->info.node, user);
  return code;
}

static int32_t mndCqSubscribeCheckConsumerOwner(SRpcMsg *request, int64_t consumerId) {
  SMnode *mnode = request->info.node;
  SUserObj *user = NULL;
  int32_t code = mndCqSubscribeAcquireUser(request, &user);
  if (code != 0) return code;
  SCqConsumerIdentity *identity = sdbAcquire(mnode->pSdb, SDB_CQ_CONSUMER_IDENTITY, &consumerId);
  if (identity == NULL) {
    int32_t retained = mndCqHasRetainedConsumerOp(mnode, consumerId);
    code = retained < 0 ? retained : retained > 0 ? TSDB_CODE_MND_CONSUMER_NOT_READY
                                                   : TSDB_CODE_MND_CONSUMER_NOT_EXIST;
  } else if (identity->retired) {
    code = TSDB_CODE_TMQ_CONSUMER_CLOSED;
  } else if (identity->accountId != user->acctId || strcmp(identity->user, user->user) != 0) {
    code = TSDB_CODE_MND_NO_RIGHTS;
  }
  if (identity != NULL) sdbRelease(mnode->pSdb, identity);
  mndReleaseUser(mnode, user);
  return code;
}

static int32_t mndCqSubscribeAppendRaw(STrans *transaction, SSdbRaw *raw, ESdbStatus status) {
  if (raw == NULL) return terrno;
  int32_t code = sdbSetRawStatus(raw, status);
  if (code == 0) code = mndTransAppendCommitlog(transaction, raw);
  if (code != 0) sdbFreeRaw(raw);
  return code;
}

static int32_t mndCqSubscribeMakeTopics(const SCqSubscribeOp *op, bool oldSet, SArray **topics) {
  const SArray *source = oldSet ? op->oldTopics : op->newTopics;
  int32_t count = taosArrayGetSize(source);
  if (count > 0) {
    *topics = taosArrayInit(count, sizeof(SCqSubscribeTopic));
    if (*topics == NULL) return TSDB_CODE_OUT_OF_MEMORY;
  }
  for (int32_t i = 0; i < count; ++i) {
    const SCqTopicInstanceRef *ref = taosArrayGet(source, i);
    SCqSubscribeTopic topic = {
        .topicType = ref->topicType, .instanceId = ref->instanceId, .ownerEpoch = ref->ownerEpoch};
    tstrncpy(topic.topic, ref->topic, sizeof(topic.topic));
    if (taosArrayPush(*topics, &topic) == NULL) return TSDB_CODE_OUT_OF_MEMORY;
  }
  return 0;
}

static int32_t mndCqSubscribeReplyStatus(SRpcMsg *request, const SCqSubscribeOp *op) {
  SCqSubscribeConfirmRsp response = {
      .protocolVersion = CQ_PROTOCOL_VERSION,
      .consumerId = op->consumerId,
      .opId = op->opId,
      .requestSeq = op->requestSeq,
      .stage = op->stage,
  };
  int32_t code = mndCqSubscribeMakeTopics(op, op->stage != CQ_SUB_OP_ACTIVE, &response.topics);
  if (code != 0) return code;
  int32_t length = tSerializeSCqSubscribeStatusRsp(NULL, 0, &response);
  if (length <= 0) {
    tFreeSCqSubscribeConfirmRsp(&response);
    return length < 0 ? length : TSDB_CODE_INVALID_MSG;
  }
  void *buffer = rpcMallocCont(length);
  if (buffer == NULL) {
    tFreeSCqSubscribeConfirmRsp(&response);
    return TSDB_CODE_OUT_OF_MEMORY;
  }
  code = tSerializeSCqSubscribeStatusRsp(buffer, length, &response);
  tFreeSCqSubscribeConfirmRsp(&response);
  if (code < 0) {
    rpcFreeCont(buffer);
    return code;
  }
  request->info.rsp = buffer;
  request->info.rspLen = length;
  return 0;
}

static int32_t mndCqSubscribeCopyOldView(SMnode *mnode, int64_t consumerId, SCqSubscribeOp *op) {
  SCqEffectiveView *view = NULL;
  int32_t code = mndCqBuildEffectiveView(mnode, consumerId, &view);
  if (code == TSDB_CODE_MND_CONSUMER_NOT_READY) return code;
  if (code != 0 && code != TSDB_CODE_MND_CONSUMER_NOT_EXIST) return code;
  code = 0;
  if (view != NULL) {
    for (int32_t i = 0; i < taosArrayGetSize(view->topics); ++i) {
      const SCqEffectiveTopic *topic = taosArrayGet(view->topics, i);
      SCqTopicInstanceRef ref = {
          .topicType = CQ_SUB_TOPIC_CQ,
          .instanceId = topic->instanceId,
          .ownerEpoch = topic->ownerEpoch,
      };
      tstrncpy(ref.topic, topic->topic, sizeof(ref.topic));
      code = mndCqSubscribeOpAddTopic(op, &ref, true);
      if (code != 0) break;
    }
    mndCqFreeEffectiveView(view);
  }
  if (code != 0) return code;

  SMqConsumerObj *consumer = NULL;
  code = mndAcquireConsumer(mnode, consumerId, &consumer);
  if (code != 0) return 0;
  taosRLockLatch(&consumer->lock);
  for (int32_t i = 0; i < taosArrayGetSize(consumer->currentTopics); ++i) {
    const char *name = taosArrayGetP(consumer->currentTopics, i);
    SCqTopicInstanceRef ref = {.topicType = CQ_SUB_TOPIC_ORDINARY};
    tstrncpy(ref.topic, name, sizeof(ref.topic));
    code = mndCqSubscribeOpAddTopic(op, &ref, true);
    if (code != 0) break;
  }
  taosRUnLockLatch(&consumer->lock);
  mndReleaseConsumer(mnode, consumer);
  return code;
}

static bool mndCqSubscribeRefEqual(const SCqTopicInstanceRef *left, const SCqTopicInstanceRef *right) {
  return left->topicType == right->topicType && left->instanceId == right->instanceId &&
         left->ownerEpoch == right->ownerEpoch && strcmp(left->topic, right->topic) == 0;
}

static bool mndCqSubscribeSetContains(const SArray *topics, const SCqTopicInstanceRef *target) {
  for (int32_t i = 0; i < taosArrayGetSize(topics); ++i) {
    if (mndCqSubscribeRefEqual(taosArrayGet(topics, i), target)) return true;
  }
  return false;
}

static int32_t mndCqSubscribeValidateCurrentSet(SMnode *mnode, const SCqSubscribeOp *op) {
  SArray *current = taosArrayInit(0, sizeof(SCqTopicInstanceRef));
  if (current == NULL) return TSDB_CODE_OUT_OF_MEMORY;
  SCqEffectiveView *view = NULL;
  SMqConsumerObj *consumer = NULL;
  int32_t code = mndCqBuildEffectiveView(mnode, op->consumerId, &view);
  if (code == TSDB_CODE_MND_CONSUMER_NOT_EXIST) {
    code = 0;
  } else if (code != 0) {
    goto _exit;
  }
  for (int32_t i = 0; view != NULL && i < taosArrayGetSize(view->topics); ++i) {
    const SCqEffectiveTopic *topic = taosArrayGet(view->topics, i);
    SCqTopicInstanceRef ref = {
        .topicType = CQ_SUB_TOPIC_CQ, .instanceId = topic->instanceId, .ownerEpoch = topic->ownerEpoch};
    tstrncpy(ref.topic, topic->topic, sizeof(ref.topic));
    if (taosArrayPush(current, &ref) == NULL) {
      code = TSDB_CODE_OUT_OF_MEMORY;
      goto _exit;
    }
  }

  code = mndAcquireConsumer(mnode, op->consumerId, &consumer);
  if (code == TSDB_CODE_MND_CONSUMER_NOT_EXIST) {
    code = 0;
  } else if (code != 0) {
    goto _exit;
  }
  if (consumer != NULL) {
    taosRLockLatch(&consumer->lock);
    for (int32_t i = 0; i < taosArrayGetSize(consumer->currentTopics); ++i) {
      const char *name = taosArrayGetP(consumer->currentTopics, i);
      SCqTopicInstanceRef ref = {.topicType = CQ_SUB_TOPIC_ORDINARY};
      tstrncpy(ref.topic, name, sizeof(ref.topic));
      if (taosArrayPush(current, &ref) == NULL) {
        code = TSDB_CODE_OUT_OF_MEMORY;
        break;
      }
    }
    taosRUnLockLatch(&consumer->lock);
    if (code != 0) goto _exit;
  }
  if (taosArrayGetSize(current) != taosArrayGetSize(op->oldTopics)) {
    code = TSDB_CODE_TMQ_CQ_STALE_STATE;
    goto _exit;
  }
  for (int32_t i = 0; i < taosArrayGetSize(op->oldTopics); ++i) {
    const SCqTopicInstanceRef *expected = taosArrayGet(op->oldTopics, i);
    if (!mndCqSubscribeSetContains(current, expected)) {
      code = TSDB_CODE_TMQ_CQ_STALE_STATE;
      goto _exit;
    }
  }
  for (int32_t i = 0; i < taosArrayGetSize(current); ++i) {
    const SCqTopicInstanceRef *actual = taosArrayGet(current, i);
    if (!mndCqSubscribeSetContains(op->oldTopics, actual)) {
      code = TSDB_CODE_TMQ_CQ_STALE_STATE;
      goto _exit;
    }
  }

_exit:
  if (consumer != NULL) mndReleaseConsumer(mnode, consumer);
  mndCqFreeEffectiveView(view);
  taosArrayDestroy(current);
  return code;
}

static SCqGroupState *mndCqSubscribeFindGroup(SCqTopicState *state, const char *group) {
  for (int32_t i = 0; i < taosArrayGetSize(state->groups); ++i) {
    SCqGroupState *candidate = taosArrayGet(state->groups, i);
    if (strcmp(candidate->group, group) == 0) return candidate;
  }
  return NULL;
}

static int32_t mndCqSubscribePrepareTopics(SRpcMsg *request, SCqSubscribeOp *op, STrans *transaction,
                                           SArray **reservedTopics) {
  SMnode *mnode = request->info.node;
  *reservedTopics = taosArrayInit(taosArrayGetSize(op->newTopics), sizeof(SCqSubscribeTopic));
  if (*reservedTopics == NULL) return TSDB_CODE_OUT_OF_MEMORY;

  for (int32_t i = 0; i < taosArrayGetSize(op->newTopics); ++i) {
    const SCqTopicInstanceRef *ref = taosArrayGet(op->newTopics, i);
    if (ref->topicType == CQ_SUB_TOPIC_ORDINARY) {
      SCqSubscribeTopic reserved = {.topicType = CQ_SUB_TOPIC_ORDINARY};
      tstrncpy(reserved.topic, ref->topic, sizeof(reserved.topic));
      if (taosArrayPush(*reservedTopics, &reserved) == NULL) return TSDB_CODE_OUT_OF_MEMORY;
      continue;
    }
    SMqTopicObj *topic = NULL;
    SCqTopicState *state = NULL;
    int32_t code = mndCqAcquirePair(mnode, ref->topic, &topic, &state);
    if (code == 0) code = topic->instanceId == ref->instanceId ? 0 : TSDB_CODE_TMQ_CQ_STALE_STATE;
    if (code == 0) code = mndCqCheckTopicPrivilege(request, topic, PRIV_CM_SUBSCRIBE);
    if (code != 0) {
      sdbRelease(mnode->pSdb, state);
      mndReleaseTopic(mnode, topic);
      return code;
    }

    SCqTopicState *next = NULL;
    SCqMutation mutation = {.type = CQ_MUTATION_STAGE_GROUP,
                            .instanceId = ref->instanceId,
                            .consumerId = op->consumerId,
                            .ownerEpoch = ref->ownerEpoch,
                            .opId = op->opId};
    tstrncpy(mutation.group, op->cgroup, sizeof(mutation.group));
    taosRLockLatch(&topic->lock);
    SCqTimeConfig config = {0};
    timezone_t timezone = tzalloc(topic->cqDefinition->timezoneName);
    code = timezone == NULL ? TSDB_CODE_TMQ_CQ_INVALID_TIME
                            : cqDefinitionToTimeConfig(topic->cqDefinition, timezone, &config);
    if (code == 0) {
      taosRLockLatch(&state->lock);
      SCqGroupState *group = mndCqSubscribeFindGroup(state, op->cgroup);
      if (group != NULL && group->active && group->consumerId == op->consumerId) {
        code = 0;
      } else {
        code = mndCqApplyMutation(state, &config, &mutation, &next);
      }
      taosRUnLockLatch(&state->lock);
    }
    if (timezone != NULL) tzfree(timezone);
    taosRUnLockLatch(&topic->lock);
    if (code == 0 && next != NULL) {
      code = mndCqSubscribeAppendRaw(transaction, mndCqStateActionEncode(next), SDB_STATUS_READY);
    }
    if (code == 0) code = mndCqSubscribeTopicMutationResult();
    mndCqDestroyState(next);
    taosMemoryFree(next);
    sdbRelease(mnode->pSdb, state);
    mndReleaseTopic(mnode, topic);
    if (code != 0) return code;

    SCqSubscribeTopic reserved = {.topicType = CQ_SUB_TOPIC_CQ,
                                  .instanceId = ref->instanceId,
                                  .ownerEpoch = ref->ownerEpoch};
    tstrncpy(reserved.topic, ref->topic, sizeof(reserved.topic));
    if (taosArrayPush(*reservedTopics, &reserved) == NULL) return TSDB_CODE_OUT_OF_MEMORY;
  }
  return 0;
}

static int32_t mndCqSubscribeEnsureIdentity(SRpcMsg *request, SCqSubscribeOp *op, STrans *transaction) {
  SMnode *mnode = request->info.node;
  SUserObj *user = NULL;
  int32_t code = mndCqSubscribeAcquireUser(request, &user);
  if (code != 0) return code;
  int32_t existing =
      mndCqCheckConsumerIdentity(mnode, op->consumerId, user->acctId, user->user, op->cgroup);
  if (existing == TSDB_CODE_TMQ_CONSUMER_CLOSED || existing == TSDB_CODE_MND_NO_RIGHTS ||
      existing == TSDB_CODE_TMQ_CONSUMER_MISMATCH || existing == TSDB_CODE_MND_CONSUMER_NOT_READY) {
    mndReleaseUser(mnode, user);
    return existing;
  }
  if (existing == TSDB_CODE_MND_CONSUMER_NOT_EXIST) {
    SCqConsumerIdentity identity = {0};
    code = mndCqInitConsumerIdentity(&identity, op->consumerId, user->acctId, user->user, op->cgroup);
    if (code == 0) {
      code = mndCqSubscribeAppendRaw(transaction, mndCqConsumerIdentityActionEncode(&identity), SDB_STATUS_READY);
    }
  }
  mndReleaseUser(mnode, user);
  return code;
}

static int32_t mndCqSubscribePopulateReceipt(SMqConsumerObj *current, SMqConsumerObj *next,
                                             const SCqSubscribeOp *op, int32_t stage) {
  if (current == NULL || next == NULL || op == NULL ||
      (stage != CQ_SUB_OP_PENDING && stage != CQ_SUB_OP_ACTIVE && stage != CQ_SUB_OP_ABORT)) {
    return TSDB_CODE_INVALID_PARA;
  }
  SMqConsumerObj incoming = {0};
  taosRLockLatch(&current->lock);
  incoming.cqOpHighWater = TMAX(current->cqOpHighWater, op->requestSeq);
  incoming.cqLatestOpId = op->opId;
  incoming.cqLatestRequestSeq = op->requestSeq;
  incoming.cqLatestStage = stage;
  incoming.cqLastPublishedOpId =
      stage == CQ_SUB_OP_ACTIVE ? op->opId : current->cqLastPublishedOpId;
  incoming.cqLastPublishedSeq =
      stage == CQ_SUB_OP_ACTIVE ? op->requestSeq : current->cqLastPublishedSeq;
  int32_t code = mndCqValidateConsumerReceiptTransition(current, &incoming);
  taosRUnLockLatch(&current->lock);
  if (code != 0) return code;
  next->cqOpHighWater = incoming.cqOpHighWater;
  next->cqLatestOpId = incoming.cqLatestOpId;
  next->cqLatestRequestSeq = incoming.cqLatestRequestSeq;
  next->cqLatestStage = incoming.cqLatestStage;
  next->cqLastPublishedOpId = incoming.cqLastPublishedOpId;
  next->cqLastPublishedSeq = incoming.cqLastPublishedSeq;
  next->sessionTimeoutMs = op->sessionTimeoutMs;
  next->maxPollIntervalMs = op->maxPollIntervalMs;
  return 0;
}

static int32_t mndCqSubscribeValidateConsumer(const SMqConsumerObj *consumer, const SCqSubscribeOp *op) {
  if (consumer == NULL || op == NULL) return TSDB_CODE_INVALID_PARA;
  if (strcmp(consumer->user, op->user) != 0 || strcmp(consumer->cgroup, op->cgroup) != 0) {
    return TSDB_CODE_MND_NO_RIGHTS;
  }
  if (consumer->accountId > 0) {
    return consumer->accountId == op->accountId ? 0 : TSDB_CODE_MND_NO_RIGHTS;
  }
  if (taosArrayGetSize(consumer->currentTopics) == 0) {
    return TSDB_CODE_MND_CONSUMER_NOT_READY;
  }
  for (int32_t i = 0; i < taosArrayGetSize(consumer->currentTopics); ++i) {
    const char *topic = taosArrayGetP(consumer->currentTopics, i);
    const char *separator = topic == NULL ? NULL : strchr(topic, '.');
    if (separator == NULL || separator == topic) return TSDB_CODE_MND_NO_RIGHTS;
    char *end = NULL;
    int64_t accountId = taosStr2Int64(topic, &end, 10);
    if (end != separator || accountId <= 0 || accountId != op->accountId) {
      return TSDB_CODE_MND_NO_RIGHTS;
    }
  }
  return 0;
}

static int32_t mndCqSubscribeEnsureConsumer(SRpcMsg *request, SCqSubscribeOp *op, STrans *transaction) {
  SMnode *mnode = request->info.node;
  SMqConsumerObj *consumer = NULL;
  int32_t code = mndAcquireConsumer(mnode, op->consumerId, &consumer);
  if (code == 0) {
    taosRLockLatch(&consumer->lock);
    code = mndCqSubscribeValidateConsumer(consumer, op);
    taosRUnLockLatch(&consumer->lock);
    if (code == 0) {
      SMqConsumerObj *consumerNext = NULL;
      code = tNewSMqConsumerObj(consumer->consumerId, consumer->cgroup, CONSUMER_CQ_RECEIPT, NULL, NULL,
                                &consumerNext);
      if (code == 0) code = mndCqSubscribePopulateReceipt(consumer, consumerNext, op, CQ_SUB_OP_PENDING);
      if (code == 0) code = mndSetConsumerCommitLogs(transaction, consumerNext);
      tDeleteSMqConsumerObj(consumerNext);
    }
    mndReleaseConsumer(mnode, consumer);
    return code;
  }

  SCMSubscribeReq subscribe = {0};
  subscribe.consumerId = op->consumerId;
  tstrncpy(subscribe.cgroup, op->cgroup, sizeof(subscribe.cgroup));
  tstrncpy(subscribe.user, op->user, sizeof(subscribe.user));
  subscribe.autoCommit = 1;
  subscribe.sessionTimeoutMs = op->sessionTimeoutMs;
  subscribe.maxPollIntervalMs = op->maxPollIntervalMs;
  subscribe.topicNames = taosArrayInit(0, sizeof(void *));
  if (subscribe.topicNames == NULL) return TSDB_CODE_OUT_OF_MEMORY;
  code = tNewSMqConsumerObj(op->consumerId, op->cgroup, CONSUMER_INSERT_SUB, NULL, &subscribe, &consumer);
  if (code == 0) consumer->accountId = op->accountId;
  if (code == 0) code = mndCqUpdateConsumerReceipt(consumer, op->opId, op->requestSeq, CQ_SUB_OP_PENDING, 0);
  if (code == 0) code = mndSetConsumerCommitLogs(transaction, consumer);
  tDeleteSMqConsumerObj(consumer);
  taosArrayDestroy(subscribe.topicNames);
  return code;
}

int32_t mndProcessCqSubscribePrepareReq(SRpcMsg *request) {
  SCqSubscribePrepareReq prepare = {0};
  int32_t code = tDeserializeSCqSubscribePrepareReq(request->pCont, request->contLen, &prepare);
  if (code != 0) return code;
  SMnode *mnode = request->info.node;
  SUserObj *user = NULL;
  STrans *transaction = NULL;
  SCqSubscribeOp op = {0};
  SArray *reservedTopics = NULL;
  const char *stage = "validate-user";
  code = mndCqSubscribeAcquireUser(request, &user);
  if (code != 0) goto _exit;
  stage = "check-identity";
  code = mndCqCheckConsumerIdentity(mnode, prepare.consumerId, user->acctId, user->user, prepare.cgroup);
  if (code == TSDB_CODE_TMQ_CONSUMER_CLOSED || code == TSDB_CODE_MND_NO_RIGHTS ||
      code == TSDB_CODE_TMQ_CONSUMER_MISMATCH || code == TSDB_CODE_MND_CONSUMER_NOT_READY) {
    goto _exit;
  }
  int64_t existingOpId = 0;
  stage = "lookup-request";
  code = mndCqLookupSubscribeOpIdByRequest(mnode, user->acctId, prepare.consumerId, prepare.requestSeq,
                                           &existingOpId);
  if (code == 0) {
    SCqSubscribeOp *existing = sdbAcquire(mnode->pSdb, SDB_CQ_SUBSCRIBE_OP, &existingOpId);
    if (existing == NULL) {
      code = TSDB_CODE_MND_CONSUMER_NOT_READY;
      goto _exit;
    }
    if (strcmp(existing->cgroup, prepare.cgroup) != 0 || existing->accountId != user->acctId ||
        strcmp(existing->user, user->user) != 0) {
      sdbRelease(mnode->pSdb, existing);
      code = TSDB_CODE_MND_NO_RIGHTS;
      goto _exit;
    }
    SCqSubscribePrepareRsp response = {.protocolVersion = CQ_PROTOCOL_VERSION,
                                       .opId = existing->opId,
                                       .stage = existing->stage};
    code = mndCqSubscribeMakeTopics(existing, false, &response.topics);
    sdbRelease(mnode->pSdb, existing);
    if (code == 0) {
      int32_t length = tSerializeSCqSubscribePrepareRsp(NULL, 0, &response);
      void *buffer = length > 0 ? rpcMallocCont(length) : NULL;
      code = length <= 0 ? length : buffer == NULL ? TSDB_CODE_OUT_OF_MEMORY : 0;
      if (code == 0) code = tSerializeSCqSubscribePrepareRsp(buffer, length, &response);
      if (code >= 0) {
        request->info.rsp = buffer;
        request->info.rspLen = length;
        code = 0;
      } else if (buffer != NULL) {
        rpcFreeCont(buffer);
      }
    }
    tFreeSCqSubscribePrepareRsp(&response);
    goto _exit;
  }
  if (code != TSDB_CODE_MND_CONSUMER_NOT_READY) goto _exit;
  int64_t nowMs = taosGetTimestampMs();
  if (prepare.expiresAtMs <= nowMs || prepare.expiresAtMs > nowMs + CQ_PENDING_MAX_MS) {
    code = TSDB_CODE_INVALID_MSG;
    goto _exit;
  }
  stage = "check-pending";
  int32_t pendingOps = mndCqHasPendingConsumerOp(mnode, prepare.consumerId);
  if (pendingOps < 0) {
    code = pendingOps;
    goto _exit;
  }
  if (pendingOps > 0) {
    code = TSDB_CODE_MND_CONSUMER_NOT_READY;
    goto _exit;
  }

  // A subscription set is homogeneous by design: CQ and ordinary topics cannot be mixed in one
  // request. Changing type is supported only as a whole-set replacement.
  stage = "validate-set";
  bool hasCqTopic = false;
  bool hasOrdinaryTopic = false;
  for (int32_t i = 0; i < taosArrayGetSize(prepare.topics); ++i) {
    const SCqSubscribeTopic *mixedTopic = taosArrayGet(prepare.topics, i);
    if (mixedTopic->topicType == CQ_SUB_TOPIC_CQ) {
      hasCqTopic = true;
    } else if (mixedTopic->topicType == CQ_SUB_TOPIC_ORDINARY) {
      hasOrdinaryTopic = true;
    }
  }
  if (hasCqTopic && hasOrdinaryTopic) {
    mError("cq subscribe rejected, CQ and ordinary topics cannot be mixed in one subscription, "
           "consumer:%" PRId64 ", cgroup:%s",
           prepare.consumerId, prepare.cgroup);
    code = TSDB_CODE_TMQ_CQ_MIXED_SUBSCRIPTION;
    goto _exit;
  }

  int64_t opId = 0;
  stage = "allocate-op";
  code = mndGenTxnId(mnode, &opId);
  if (code != 0) goto _exit;
  code = mndCqInitSubscribeOp(&op, opId, user->acctId, user->user, prepare.consumerId, prepare.cgroup,
                              prepare.requestSeq, CQ_SUB_OP_PENDING, prepare.expiresAtMs);
  if (code != 0) goto _exit;
  if (prepare.oldSetVersion < 0 || prepare.newSetVersion < prepare.oldSetVersion) {
    code = TSDB_CODE_INVALID_MSG;
    goto _exit;
  }
  op.oldSetVersion = prepare.oldSetVersion;
  op.newSetVersion = prepare.newSetVersion;
  op.sessionTimeoutMs = prepare.sessionTimeoutMs;
  op.maxPollIntervalMs = prepare.maxPollIntervalMs;
  stage = "copy-old-view";
  code = mndCqSubscribeCopyOldView(mnode, prepare.consumerId, &op);
  if (code != 0) goto _exit;
  SMqConsumerObj *ordinaryConsumer = NULL;
  if (mndAcquireConsumer(mnode, prepare.consumerId, &ordinaryConsumer) == 0) {
    taosRLockLatch(&ordinaryConsumer->lock);
    op.ordinaryEpoch = ordinaryConsumer->epoch;
    taosRUnLockLatch(&ordinaryConsumer->lock);
    mndReleaseConsumer(mnode, ordinaryConsumer);
  }

  stage = "create-transaction";
  transaction = mndTransCreate(mnode, TRN_POLICY_RETRY, TRN_CONFLICT_GLOBAL, request, "cq-subscribe-prepare");
  if (transaction == NULL) {
    code = terrno;
    goto _exit;
  }
  stage = "check-conflict";
  code = mndTransCheckConflict(mnode, transaction);
  if (code != 0) goto _exit;

  for (int32_t i = 0; i < taosArrayGetSize(prepare.topics); ++i) {
    stage = "validate-topic";
    const SCqSubscribeTopic *topic = taosArrayGet(prepare.topics, i);
    SCqTopicInstanceRef ref = {
        .topicType = topic->topicType, .instanceId = topic->instanceId, .ownerEpoch = 0};
    tstrncpy(ref.topic, topic->topic, sizeof(ref.topic));
    SMqTopicObj *topicObj = NULL;
    if (topic->topicType == CQ_SUB_TOPIC_ORDINARY) {
      code = mndAcquireTopic(mnode, ref.topic, &topicObj);
      if (code != 0) goto _exit;
      if (topicObj->subType == TOPIC_SUB_TYPE__CQ) code = TSDB_CODE_TMQ_CQ_STALE_STATE;
      if (code == 0) code = mndCqCheckTopicPrivilege(request, topicObj, PRIV_CM_SUBSCRIBE);
      mndReleaseTopic(mnode, topicObj);
      if (code == 0) code = mndCqSubscribeOpAddTopic(&op, &ref, false);
      if (code != 0) goto _exit;
      continue;
    }
    if (topic->topicType != CQ_SUB_TOPIC_CQ) {
      code = TSDB_CODE_INVALID_MSG;
      goto _exit;
    }
    SCqTopicState *state = NULL;
    code = mndCqAcquirePair(mnode, ref.topic, &topicObj, &state);
    if (code != 0) goto _exit;
    taosRLockLatch(&state->lock);
    SCqGroupState *group = mndCqSubscribeFindGroup(state, prepare.cgroup);
    if (group != NULL && group->active && group->consumerId != 0) {
      if (group->consumerId != prepare.consumerId) {
        // The common exit below releases the lock once; releasing it here as well would decrement the read
        // count twice and leave the topic lock unbalanced for later commits and seeks.
        code = TSDB_CODE_TMQ_CQ_GROUP_OCCUPIED;
      } else {
        ref.ownerEpoch = group->ownerEpoch;
      }
    } else {
      ref.ownerEpoch = state->nextOwnerEpoch;
    }
    mDebug("CQ subscribe prepare group:%s consumer:%" PRId64 ", group consumer:%" PRId64
           ", group epoch:%" PRId64 ", selected epoch:%" PRId64 ", next epoch:%" PRId64
           ", staged:%zu",
           prepare.cgroup, prepare.consumerId, group == NULL ? 0 : group->consumerId,
           group == NULL ? 0 : group->ownerEpoch, ref.ownerEpoch, state->nextOwnerEpoch,
           taosArrayGetSize(state->stagedGroups));
    taosRUnLockLatch(&state->lock);
    sdbRelease(mnode->pSdb, state);
    mndReleaseTopic(mnode, topicObj);
    if (code == 0) code = mndCqSubscribeOpAddTopic(&op, &ref, false);
    if (code != 0) goto _exit;
  }

  stage = "append-op";
  code = mndCqSubscribeAppendRaw(transaction, mndCqSubscribeOpActionEncode(&op), SDB_STATUS_READY);
  stage = "ensure-identity";
  if (code == 0) code = mndCqSubscribeEnsureIdentity(request, &op, transaction);
  stage = "ensure-consumer";
  if (code == 0) code = mndCqSubscribeEnsureConsumer(request, &op, transaction);
  stage = "prepare-topics";
  if (code == 0) code = mndCqSubscribePrepareTopics(request, &op, transaction, &reservedTopics);
  if (code != 0) goto _exit;
  SCqSubscribePrepareRsp response = {
      .protocolVersion = CQ_PROTOCOL_VERSION, .opId = op.opId, .stage = op.stage, .topics = reservedTopics};
  int32_t length = tSerializeSCqSubscribePrepareRsp(NULL, 0, &response);
  void *buffer = length > 0 ? taosMemoryMalloc(length) : NULL;
  code = length <= 0 ? length : buffer == NULL ? TSDB_CODE_OUT_OF_MEMORY : 0;
  if (code == 0) code = tSerializeSCqSubscribePrepareRsp(buffer, length, &response);
  if (code > 0) code = 0;
  if (code == 0) {
    mndTransSetRpcRsp(transaction, buffer, length);
    // The RPC response owns the serialized copy only; the topic array is still ours to release at _exit.
    code = mndTransPrepare(mnode, transaction);
    if (code == 0) code = TSDB_CODE_ACTION_IN_PROGRESS;
  } else if (buffer != NULL) {
    taosMemoryFree(buffer);
  }

_exit:
  if (code != 0) mWarn("CQ subscribe prepare failed at stage:%s, code:%s", stage, tstrerror(code));
  taosArrayDestroy(reservedTopics);
  if (user != NULL) mndReleaseUser(mnode, user);
  taosArrayDestroy(op.oldTopics);
  taosArrayDestroy(op.newTopics);
  tFreeSCqSubscribePrepareReq(&prepare);
  mndTransDrop(transaction);
  return code;
}

static int32_t mndCqSubscribeAcquireOp(SRpcMsg *request, int64_t opId, const char *cgroup,
                                       SCqSubscribeOp **op) {
  SMnode *mnode = request->info.node;
  *op = sdbAcquire(mnode->pSdb, SDB_CQ_SUBSCRIBE_OP, &opId);
  if (*op == NULL) return TSDB_CODE_MND_CONSUMER_NOT_READY;
  return 0;
}

static int32_t mndCqSubscribeReplyConfirm(SRpcMsg *request, STrans *transaction, int32_t type,
                                          const SCqSubscribeOp *op) {
  SCqSubscribeConfirmRsp response = {
      .protocolVersion = CQ_PROTOCOL_VERSION,
      .consumerId = op->consumerId,
      .opId = op->opId,
      .requestSeq = op->requestSeq,
      .stage = op->stage,
  };
  int32_t code = mndCqSubscribeMakeTopics(op, op->stage != CQ_SUB_OP_ACTIVE, &response.topics);
  if (code != 0) return code;
  int32_t length = type == TDMT_MND_CQ_SUBSCRIBE_ABORT_RSP
                       ? tSerializeSCqSubscribeAbortRsp(NULL, 0, &response)
                       : tSerializeSCqSubscribeConfirmRsp(NULL, 0, &response);
  void *buffer = length > 0 ? (transaction != NULL ? taosMemoryMalloc(length) : rpcMallocCont(length)) : NULL;
  code = length <= 0 ? length : buffer == NULL ? TSDB_CODE_OUT_OF_MEMORY : 0;
  if (code == 0) {
    code = type == TDMT_MND_CQ_SUBSCRIBE_ABORT_RSP
               ? tSerializeSCqSubscribeAbortRsp(buffer, length, &response)
               : tSerializeSCqSubscribeConfirmRsp(buffer, length, &response);
  }
  if (code >= 0) {
    tFreeSCqSubscribeConfirmRsp(&response);
    if (transaction != NULL) {
      mndTransSetRpcRsp(transaction, buffer, length);
    } else {
      request->info.rsp = buffer;
      request->info.rspLen = length;
    }
    return 0;
  }
  tFreeSCqSubscribeConfirmRsp(&response);
  if (buffer != NULL) {
    if (transaction != NULL) taosMemoryFree(buffer);
    else rpcFreeCont(buffer);
  }
  return code;
}

static int32_t mndCqSubscribeApplyTopics(SMnode *mnode, SCqSubscribeOp *op, STrans *transaction,
                                         bool aborting) {
  for (int32_t i = 0; i < taosArrayGetSize(op->newTopics); ++i) {
    const SCqTopicInstanceRef *ref = taosArrayGet(op->newTopics, i);
    if (ref->topicType == CQ_SUB_TOPIC_ORDINARY) continue;
    SMqTopicObj *topic = NULL;
    SCqTopicState *state = NULL;
    int32_t code = mndCqAcquirePair(mnode, ref->topic, &topic, &state);
    if (code != 0) return code;
    SCqMutation mutation = {
        .type = aborting ? CQ_MUTATION_CLEAR_STAGED : CQ_MUTATION_ACTIVATE_STAGED_GROUP,
        .instanceId = ref->instanceId,
        .consumerId = op->consumerId,
        .ownerEpoch = ref->ownerEpoch,
        .opId = op->opId,
    };
    tstrncpy(mutation.group, op->cgroup, sizeof(mutation.group));
    SCqTopicState *next = NULL;
    taosRLockLatch(&topic->lock);
    SCqTimeConfig config = {0};
    timezone_t timezone = tzalloc(topic->cqDefinition->timezoneName);
    code = timezone == NULL ? TSDB_CODE_TMQ_CQ_INVALID_TIME
                            : cqDefinitionToTimeConfig(topic->cqDefinition, timezone, &config);
    if (code == 0) {
      taosRLockLatch(&state->lock);
      code = mndCqApplyMutation(state, &config, &mutation, &next);
      taosRUnLockLatch(&state->lock);
    }
    if (timezone != NULL) tzfree(timezone);
    taosRUnLockLatch(&topic->lock);
    if (code == 0 && next != NULL) {
      code = mndCqSubscribeAppendRaw(transaction, mndCqStateActionEncode(next), SDB_STATUS_READY);
    }
    if (code == 0) code = mndCqSubscribeTopicMutationResult();
    mndCqDestroyState(next);
    taosMemoryFree(next);
    sdbRelease(mnode->pSdb, state);
    mndReleaseTopic(mnode, topic);
    if (code != 0) return code;
  }
  if (!aborting) {
    for (int32_t i = 0; i < taosArrayGetSize(op->oldTopics); ++i) {
      const SCqTopicInstanceRef *ref = taosArrayGet(op->oldTopics, i);
      if (ref->topicType != CQ_SUB_TOPIC_CQ) continue;
      bool retained = false;
      for (int32_t j = 0; j < taosArrayGetSize(op->newTopics); ++j) {
        const SCqTopicInstanceRef *next = taosArrayGet(op->newTopics, j);
        if (next->topicType == CQ_SUB_TOPIC_CQ && strcmp(next->topic, ref->topic) == 0) {
          retained = true;
          break;
        }
      }
      if (retained) continue;
      SMqTopicObj *topic = NULL;
      SCqTopicState *state = NULL;
      int32_t code = mndCqAcquirePair(mnode, ref->topic, &topic, &state);
      if (code != 0) return code;
      SCqMutation mutation = {
          .type = CQ_MUTATION_RELEASE_GROUP,
          .instanceId = ref->instanceId,
          .consumerId = op->consumerId,
          .ownerEpoch = ref->ownerEpoch,
      };
      tstrncpy(mutation.group, op->cgroup, sizeof(mutation.group));
      SCqTopicState *next = NULL;
      taosRLockLatch(&topic->lock);
      SCqTimeConfig config = {0};
      timezone_t timezone = tzalloc(topic->cqDefinition->timezoneName);
      code = timezone == NULL ? TSDB_CODE_TMQ_CQ_INVALID_TIME
                              : cqDefinitionToTimeConfig(topic->cqDefinition, timezone, &config);
      if (code == 0) {
        taosRLockLatch(&state->lock);
        code = mndCqApplyMutation(state, &config, &mutation, &next);
        taosRUnLockLatch(&state->lock);
      }
      if (timezone != NULL) tzfree(timezone);
      taosRUnLockLatch(&topic->lock);
      if (code == 0 && next != NULL) {
        code = mndCqSubscribeAppendRaw(transaction, mndCqStateActionEncode(next), SDB_STATUS_READY);
      }
      if (code == 0) code = mndCqSubscribeTopicMutationResult();
      mndCqDestroyState(next);
      taosMemoryFree(next);
      sdbRelease(mnode->pSdb, state);
      mndReleaseTopic(mnode, topic);
      if (code != 0) return code;
    }
  }
  return 0;
}

static int32_t mndCqSubscribeValidateOpTopics(SRpcMsg *request, const SCqSubscribeOp *op) {
  SMnode *mnode = request->info.node;
  int32_t setCode = mndCqSubscribeValidateCurrentSet(mnode, op);
  if (setCode != 0) {
    mError("CQ confirm current set validation failed, consumer:%" PRId64 ", op:%" PRId64 ", code:%s",
           op->consumerId, op->opId, tstrerror(setCode));
    return setCode;
  }
  for (int32_t i = 0; i < taosArrayGetSize(op->newTopics); ++i) {
    const SCqTopicInstanceRef *ref = taosArrayGet(op->newTopics, i);
    SMqTopicObj *topic = NULL;
    if (ref->topicType == CQ_SUB_TOPIC_ORDINARY) {
      int32_t code = mndAcquireTopic(mnode, ref->topic, &topic);
      if (code != 0) return code;
      if (topic->subType == TOPIC_SUB_TYPE__CQ) code = TSDB_CODE_TMQ_CQ_STALE_STATE;
      if (code == 0) code = mndCqCheckTopicPrivilege(request, topic, PRIV_CM_SUBSCRIBE);
      mndReleaseTopic(mnode, topic);
      if (code != 0) return code;
      continue;
    }
    if (ref->topicType != CQ_SUB_TOPIC_CQ) return TSDB_CODE_INVALID_MSG;
    SCqTopicState *state = NULL;
    int32_t code = mndCqAcquirePair(mnode, ref->topic, &topic, &state);
    if (code != 0) return code;
    if (topic->instanceId != ref->instanceId) code = TSDB_CODE_TMQ_CQ_STALE_STATE;
    if (code == 0) code = mndCqCheckTopicPrivilege(request, topic, PRIV_CM_SUBSCRIBE);
    sdbRelease(mnode->pSdb, state);
    mndReleaseTopic(mnode, topic);
    if (code != 0) return code;
  }
  return 0;
}

static int32_t mndCqSubscribePruneTerminalOps(SMnode *mnode, STrans *transaction, int64_t consumerId,
                                              int64_t keepLatest, int64_t keepPublished) {
  SArray *opIds = NULL;
  int32_t code = mndCqCopyConsumerOpIds(mnode, consumerId, &opIds);
  for (size_t pos = 0; code == 0 && pos < taosArrayGetSize(opIds); ++pos) {
    const int64_t *opId = taosArrayGet(opIds, pos);
    if (*opId == keepLatest || *opId == keepPublished) continue;
    SCqSubscribeOp *op = sdbAcquire(mnode->pSdb, SDB_CQ_SUBSCRIBE_OP, opId);
    if (op == NULL) continue;
    if (op->consumerId == consumerId && op->stage != CQ_SUB_OP_PENDING) {
      code = mndCqSubscribeAppendRaw(transaction, mndCqSubscribeOpActionEncode(op), SDB_STATUS_DROPPED);
    }
    sdbRelease(mnode->pSdb, op);
  }
  taosArrayDestroy(opIds);
  return code;
}

static int32_t mndCqSubscribeAppendTopicMutation(SMnode *mnode, STrans *transaction,
                                                 const SCqTopicInstanceRef *ref, const char *cgroup,
                                                 int64_t consumerId, int64_t opId, ECqMutationType type,
                                                 bool ignoreMissing) {
  SMqTopicObj *topic = NULL;
  SCqTopicState *state = NULL;
  int32_t code = mndCqAcquirePair(mnode, ref->topic, &topic, &state);
  if (code != 0) {
    return ignoreMissing && code == TSDB_CODE_MND_TOPIC_NOT_EXIST ? 0 : code;
  }
  SCqMutation mutation = {
      .type = type,
      .instanceId = ref->instanceId,
      .consumerId = consumerId,
      .ownerEpoch = ref->ownerEpoch,
      .opId = opId,
  };
  tstrncpy(mutation.group, cgroup, sizeof(mutation.group));
  SCqTopicState *next = NULL;
  taosRLockLatch(&topic->lock);
  SCqTimeConfig config = {0};
  timezone_t timezone = tzalloc(topic->cqDefinition->timezoneName);
  code = timezone == NULL ? TSDB_CODE_TMQ_CQ_INVALID_TIME
                          : cqDefinitionToTimeConfig(topic->cqDefinition, timezone, &config);
  if (code == 0) {
    taosRLockLatch(&state->lock);
    code = mndCqApplyMutation(state, &config, &mutation, &next);
    taosRUnLockLatch(&state->lock);
  }
  if (timezone != NULL) tzfree(timezone);
  taosRUnLockLatch(&topic->lock);
  if (code == 0 && next != NULL) {
    code = mndCqSubscribeAppendRaw(transaction, mndCqStateActionEncode(next), SDB_STATUS_READY);
  }
  if (code == 0) code = mndCqSubscribeTopicMutationResult();
  mndCqDestroyState(next);
  taosMemoryFree(next);
  sdbRelease(mnode->pSdb, state);
  mndReleaseTopic(mnode, topic);
  return code;
}

static int32_t mndCqSubscribeDropConsumerOps(SMnode *mnode, STrans *transaction, int64_t consumerId) {
  void *iter = NULL;
  SCqSubscribeOp *op = NULL;
  int32_t code = 0;
  while ((iter = sdbFetch(mnode->pSdb, SDB_CQ_SUBSCRIBE_OP, iter, (void **)&op)) != NULL) {
    if (op->consumerId == consumerId) {
      code = mndCqSubscribeAppendRaw(transaction, mndCqSubscribeOpActionEncode(op), SDB_STATUS_DROPPED);
    }
    sdbRelease(mnode->pSdb, op);
    if (code != 0) break;
  }
  return code;
}

static int32_t mndCqRetireConsumerImpl(SMnode *mnode, STrans *transaction, const SMqConsumerObj *consumer,
                                       const char *dropTopic, const char *dropGroup, const char *skipTopic) {
  if (mnode == NULL || transaction == NULL || consumer == NULL) return TSDB_CODE_INVALID_PARA;
  int64_t consumerId = consumer->consumerId;
  int32_t code = 0;
  SCqConsumerIdentity *identity = sdbAcquire(mnode->pSdb, SDB_CQ_CONSUMER_IDENTITY, &consumerId);
  if (identity != NULL && !identity->retired) {
    SCqConsumerIdentity updatedIdentity = *identity;
    code = mndCqRetireConsumerIdentity(&updatedIdentity);
    if (code == 0) {
      code = mndCqSubscribeAppendRaw(transaction, mndCqConsumerIdentityActionEncode(&updatedIdentity),
                                     SDB_STATUS_READY);
    }
  } else if (identity == NULL) {
    int32_t accountId = consumer->accountId;
    char user[TSDB_USER_LEN] = {0};
    char cgroup[TSDB_CGROUP_LEN] = {0};
    tstrncpy(user, consumer->user, sizeof(user));
    tstrncpy(cgroup, consumer->cgroup, sizeof(cgroup));
    int64_t opId = consumer->cqLatestOpId != 0 ? consumer->cqLatestOpId : consumer->cqLastPublishedOpId;
    if (accountId <= 0 && opId != 0) {
      SCqSubscribeOp *op = sdbAcquire(mnode->pSdb, SDB_CQ_SUBSCRIBE_OP, &opId);
      if (op != NULL && op->consumerId == consumerId) {
        accountId = op->accountId;
        tstrncpy(user, op->user, sizeof(user));
        tstrncpy(cgroup, op->cgroup, sizeof(cgroup));
      }
      if (op != NULL) sdbRelease(mnode->pSdb, op);
    }
    if (accountId > 0 && user[0] != '\0' && cgroup[0] != '\0') {
      SCqConsumerIdentity created = {0};
      code = mndCqInitConsumerIdentity(&created, consumerId, accountId, user, cgroup);
      if (code == 0) code = mndCqRetireConsumerIdentity(&created);
      if (code == 0) {
        code = mndCqSubscribeAppendRaw(transaction, mndCqConsumerIdentityActionEncode(&created),
                                       SDB_STATUS_READY);
      }
    }
  }
  if (identity != NULL) sdbRelease(mnode->pSdb, identity);
  if (code != 0) return code;

  int64_t publishedOpId = consumer->cqLastPublishedOpId;
  if (publishedOpId != 0) {
    SCqSubscribeOp *op = sdbAcquire(mnode->pSdb, SDB_CQ_SUBSCRIBE_OP, &publishedOpId);
    if (op != NULL && op->consumerId == consumerId && op->stage == CQ_SUB_OP_ACTIVE) {
      for (int32_t i = 0; code == 0 && i < taosArrayGetSize(op->newTopics); ++i) {
        const SCqTopicInstanceRef *ref = taosArrayGet(op->newTopics, i);
        if (ref->topicType != CQ_SUB_TOPIC_CQ ||
            (skipTopic != NULL && strcmp(ref->topic, skipTopic) == 0)) {
          continue;
        }
        ECqMutationType mutationType =
            dropTopic != NULL && dropGroup != NULL && strcmp(ref->topic, dropTopic) == 0 &&
                    strcmp(op->cgroup, dropGroup) == 0
                ? CQ_MUTATION_DROP_GROUP
                : CQ_MUTATION_RELEASE_GROUP;
        code = mndCqSubscribeAppendTopicMutation(mnode, transaction, ref, op->cgroup, op->consumerId,
                                                 op->opId, mutationType, true);
      }
    }
    if (op != NULL) sdbRelease(mnode->pSdb, op);
    if (code != 0) return code;
  }

  int64_t latestOpId = consumer->cqLatestOpId;
  if (latestOpId != 0 && latestOpId != publishedOpId) {
    SCqSubscribeOp *op = sdbAcquire(mnode->pSdb, SDB_CQ_SUBSCRIBE_OP, &latestOpId);
    if (op != NULL && op->consumerId == consumerId) {
      for (int32_t i = 0; code == 0 && i < taosArrayGetSize(op->newTopics); ++i) {
        const SCqTopicInstanceRef *ref = taosArrayGet(op->newTopics, i);
        if (ref->topicType != CQ_SUB_TOPIC_CQ ||
            (skipTopic != NULL && strcmp(ref->topic, skipTopic) == 0)) {
          continue;
        }
        code = mndCqSubscribeAppendTopicMutation(mnode, transaction, ref, op->cgroup, op->consumerId,
                                                 op->opId, CQ_MUTATION_CLEAR_STAGED, true);
      }
    }
    if (op != NULL) sdbRelease(mnode->pSdb, op);
    if (code != 0) return code;
  }
  return mndCqSubscribeDropConsumerOps(mnode, transaction, consumerId);
}

int32_t mndCqRetireConsumer(SMnode *mnode, STrans *transaction, const SMqConsumerObj *consumer) {
  return mndCqRetireConsumerImpl(mnode, transaction, consumer, NULL, NULL, NULL);
}

int32_t mndCqRetireConsumerForGroupDrop(SMnode *mnode, STrans *transaction, const SMqConsumerObj *consumer,
                                        const char *topic, const char *group) {
  if (topic == NULL || group == NULL) return TSDB_CODE_INVALID_PARA;
  return mndCqRetireConsumerImpl(mnode, transaction, consumer, topic, group, NULL);
}

int32_t mndCqRetireConsumerForTopicDrop(SMnode *mnode, STrans *transaction, const SMqConsumerObj *consumer,
                                        const char *topic) {
  if (topic == NULL) return TSDB_CODE_INVALID_PARA;
  return mndCqRetireConsumerImpl(mnode, transaction, consumer, NULL, NULL, topic);
}

static int32_t mndCqSubscribeFinishOp(SRpcMsg *request, SCqSubscribeConfirmReq *confirm, bool aborting) {
  SMnode *mnode = request->info.node;
  SCqSubscribeOp *op = NULL;
  STrans *transaction = NULL;
  SMqConsumerObj *consumer = NULL;
  SMqConsumerObj *consumerNext = NULL;
  SCMSubscribeReq subscribe = {0};
  int32_t code = mndCqSubscribeAcquireOp(request, confirm->opId, NULL, &op);
  if (code != 0) return code;
  if (op->consumerId != confirm->consumerId || op->requestSeq != confirm->requestSeq) {
    code = TSDB_CODE_TMQ_CQ_STALE_STATE;
    goto _exit;
  }
  code = mndCqSubscribeCheckIdentity(request, op->consumerId, op->cgroup);
  if (code != 0) goto _exit;
  if (op->stage == CQ_SUB_OP_ACTIVE) {
    code = mndCqSubscribeReplyConfirm(request, NULL,
                                      aborting ? TDMT_MND_CQ_SUBSCRIBE_ABORT_RSP
                                               : TDMT_MND_CQ_SUBSCRIBE_CONFIRM_RSP,
                                      op);
    goto _exit;
  }
  if (op->stage == CQ_SUB_OP_ABORT) {
    if (!aborting) {
      code = TSDB_CODE_TMQ_CQ_STALE_STATE;
      goto _exit;
    }
    code = mndCqSubscribeReplyConfirm(request, NULL, TDMT_MND_CQ_SUBSCRIBE_ABORT_RSP, op);
    goto _exit;
  }
  if (op->stage != CQ_SUB_OP_PENDING) {
    code = TSDB_CODE_TMQ_CQ_STALE_STATE;
    goto _exit;
  }
  if (op->expiresAtMs > 0 && op->expiresAtMs < taosGetTimestampMs()) {
    aborting = true;
  }
  transaction = mndTransCreate(mnode, TRN_POLICY_RETRY, TRN_CONFLICT_GLOBAL, request,
                               aborting ? "cq-subscribe-abort" : "cq-subscribe-confirm");
  if (transaction == NULL) {
    code = terrno;
    goto _exit;
  }
  code = mndTransCheckConflict(mnode, transaction);
  if (code == 0 && !aborting) code = mndCqSubscribeValidateOpTopics(request, op);
  if (code == 0) code = mndCqSubscribeApplyTopics(mnode, op, transaction, aborting);

  SCqSubscribeOp updated = *op;
  updated.stage = aborting ? CQ_SUB_OP_ABORT : CQ_SUB_OP_ACTIVE;
  if (code == 0) code = mndCqSubscribeAppendRaw(transaction, mndCqSubscribeOpActionEncode(&updated), SDB_STATUS_READY);
  if (code == 0) code = mndAcquireConsumer(mnode, op->consumerId, &consumer);
  if (code == 0 && !aborting) {
    taosRLockLatch(&consumer->lock);
    if (consumer->epoch != op->ordinaryEpoch) code = TSDB_CODE_TMQ_CQ_STALE_STATE;
    taosRUnLockLatch(&consumer->lock);
  }

  int32_t ordinaryNewCount = 0;
  int32_t ordinaryCurrentCount = 0;
  bool receiptOnly = false;
  if (code == 0 && !aborting) {
    subscribe.consumerId = op->consumerId;
    tstrncpy(subscribe.cgroup, op->cgroup, sizeof(subscribe.cgroup));
    tstrncpy(subscribe.user, op->user, sizeof(subscribe.user));
    subscribe.sessionTimeoutMs = op->sessionTimeoutMs;
    subscribe.maxPollIntervalMs = op->maxPollIntervalMs;
    subscribe.autoCommit = 1;
    subscribe.topicNames = taosArrayInit(0, sizeof(void *));
    code = subscribe.topicNames == NULL ? TSDB_CODE_OUT_OF_MEMORY : 0;
    for (int32_t i = 0; code == 0 && i < taosArrayGetSize(op->newTopics); ++i) {
      const SCqTopicInstanceRef *ref = taosArrayGet(op->newTopics, i);
      if (ref->topicType != CQ_SUB_TOPIC_ORDINARY) continue;
      char *name = taosStrdup(ref->topic);
      if (name == NULL || taosArrayPush(subscribe.topicNames, &name) == NULL) {
        taosMemoryFree(name);
        code = TSDB_CODE_OUT_OF_MEMORY;
        break;
      }
      ++ordinaryNewCount;
    }
    taosRLockLatch(&consumer->lock);
    ordinaryCurrentCount = taosArrayGetSize(consumer->assignedTopics);
    taosRUnLockLatch(&consumer->lock);
  }
  if (code == 0 && !aborting && (ordinaryNewCount > 0 || ordinaryCurrentCount > 0)) {
    code = mndBuildCqConsumerUpdate(request, consumer, &subscribe, &consumerNext);
    if (code == TSDB_CODE_TMQ_NO_NEED_REBALANCE) {
      consumerNext = NULL;
      code = tNewSMqConsumerObj(consumer->consumerId, consumer->cgroup, CONSUMER_CQ_RECEIPT, NULL, NULL,
                                &consumerNext);
      receiptOnly = true;
    }
    if (code == 0) {
      if (!receiptOnly) consumerNext->updateType = CONSUMER_CQ_UPDATE_SUB;
      code = mndCqSubscribePopulateReceipt(consumer, consumerNext, op, updated.stage);
    }
    if (code == 0) code = mndSetConsumerCommitLogs(transaction, consumerNext);
  } else if (code == 0) {
    code = tNewSMqConsumerObj(consumer->consumerId, consumer->cgroup, CONSUMER_CQ_RECEIPT, NULL, NULL,
                              &consumerNext);
    if (code == 0) code = mndCqSubscribePopulateReceipt(consumer, consumerNext, op, updated.stage);
    if (code == 0) code = mndSetConsumerCommitLogs(transaction, consumerNext);
  }
  if (code == 0) {
    code = mndCqSubscribePruneTerminalOps(mnode, transaction, op->consumerId,
                                          consumerNext->cqLatestOpId, consumerNext->cqLastPublishedOpId);
  }
  if (code == 0) {
    code = mndCqSubscribeReplyConfirm(request, transaction,
                                      aborting ? TDMT_MND_CQ_SUBSCRIBE_ABORT_RSP
                                               : TDMT_MND_CQ_SUBSCRIBE_CONFIRM_RSP,
                                      &updated);
  }
  if (code == 0) {
    code = mndTransPrepare(mnode, transaction);
    if (code == 0) code = TSDB_CODE_ACTION_IN_PROGRESS;
  }

_exit:
  taosArrayDestroyP(subscribe.topicNames, NULL);
  tDeleteSMqConsumerObj(consumerNext);
  if (consumer != NULL) mndReleaseConsumer(mnode, consumer);
  mndTransDrop(transaction);
  if (op != NULL) sdbRelease(mnode->pSdb, op);
  return code;
}

#define MND_CQ_EXPIRY_BATCH_SIZE 16

static bool mndCqOpExpired(const SCqSubscribeOp *op, int64_t now) {
  return op->stage == CQ_SUB_OP_PENDING && op->expiresAtMs > 0 && op->expiresAtMs <= now;
}

static bool mndCqCollectExpiredOp(SMnode *mnode, void *object, void *deadline, void *ids, void *result) {
  (void)mnode;
  const SCqSubscribeOp *op = object;
  if (!mndCqOpExpired(op, *(const int64_t *)deadline)) return true;
  if (taosArrayPush(ids, &op->opId) != NULL) return true;
  *(int32_t *)result = TSDB_CODE_OUT_OF_MEMORY;
  return false;
}

static int32_t mndCqPostExpirySweep(SMnode *mnode, void *sweep, int32_t length) {
  SRpcMsg msg = {.msgType = TDMT_MND_CQ_EXPIRE_TIMER, .pCont = sweep, .contLen = length, .info.notFreeAhandle = 1};
  return tmsgPutToQueue(&mnode->msgCb, WRITE_QUEUE, &msg);
}

void mndCqQueueExpiredOps(SMnode *mnode) {
  if (atomic_val_compare_exchange_8(&mnode->cqExpiryQueued, 0, 1) != 0) return;

  int32_t code = 0;
  int64_t now = taosGetTimestampMs();
  SArray *opIds = taosArrayInit(MND_CQ_EXPIRY_BATCH_SIZE, sizeof(int64_t));
  char *sweep = NULL;
  if (opIds == NULL) {
    code = TSDB_CODE_OUT_OF_MEMORY;
    goto _exit;
  }
  sdbTraverse(mnode->pSdb, SDB_CQ_SUBSCRIBE_OP, mndCqCollectExpiredOp, &now, opIds, &code);
  size_t count = taosArrayGetSize(opIds);
  if (code != 0 || count == 0) goto _exit;
  if (count > INT32_MAX / sizeof(int64_t) - 1) {
    code = TSDB_CODE_OUT_OF_MEMORY;
    goto _exit;
  }

  int64_t next = 0;
  int32_t length = (int32_t)(sizeof(next) + count * sizeof(int64_t));
  sweep = rpcMallocCont(length);
  if (sweep == NULL) {
    code = TSDB_CODE_OUT_OF_MEMORY;
    goto _exit;
  }
  memcpy(sweep, &next, sizeof(next));
  memcpy(sweep + sizeof(next), taosArrayGet(opIds, 0), count * sizeof(int64_t));
  mTrace("queuing %zu expired CQ subscription operations", count);
  if ((code = mndCqPostExpirySweep(mnode, sweep, length)) == 0) {
    taosArrayDestroy(opIds);
    return;
  }

_exit:
  atomic_store_8(&mnode->cqExpiryQueued, 0);
  taosArrayDestroy(opIds);
  if (code != 0) mWarn("failed to queue CQ subscription expiry sweep since %s", tstrerror(code));
}

static void mndCqExpirePendingOp(SMnode *mnode, SCqSubscribeOp *op) {
  STrans *transaction = mndTransCreate(mnode, TRN_POLICY_RETRY, TRN_CONFLICT_GLOBAL, NULL, "cq-subscribe-expire");
  int32_t code = transaction == NULL ? terrno : mndTransCheckConflict(mnode, transaction);
  if (code == 0) code = mndCqSubscribeApplyTopics(mnode, op, transaction, true);
  SCqSubscribeOp updated = *op;
  updated.stage = CQ_SUB_OP_ABORT;
  if (code == 0) code = mndCqSubscribeAppendRaw(transaction, mndCqSubscribeOpActionEncode(&updated), SDB_STATUS_READY);
  SMqConsumerObj *consumer = NULL;
  SMqConsumerObj *consumerNext = NULL;
  if (code == 0) code = mndAcquireConsumer(mnode, op->consumerId, &consumer);
  if (code == TSDB_CODE_MND_CONSUMER_NOT_EXIST) {
    code = 0;
    consumer = NULL;
  }
  if (code == 0 && consumer != NULL) {
    code = tNewSMqConsumerObj(consumer->consumerId, consumer->cgroup, CONSUMER_CQ_RECEIPT, NULL, NULL, &consumerNext);
    if (code == 0) code = mndCqSubscribePopulateReceipt(consumer, consumerNext, op, CQ_SUB_OP_ABORT);
  }
  if (code == 0 && consumerNext != NULL) code = mndSetConsumerCommitLogs(transaction, consumerNext);
  if (code == 0) {
    int64_t keepLatest = consumerNext == NULL ? op->opId : consumerNext->cqLatestOpId;
    int64_t keepPublished = consumerNext == NULL ? 0 : consumerNext->cqLastPublishedOpId;
    code = mndCqSubscribePruneTerminalOps(mnode, transaction, op->consumerId, keepLatest, keepPublished);
  }
  if (code == 0) code = mndTransPrepare(mnode, transaction);
  if (code != 0) {
    mError("CQ op:%" PRId64 " expiry failed, code:%s", op->opId, tstrerror(code));
  } else {
    mDebug("CQ op:%" PRId64 " expiry transaction submitted", op->opId);
  }
  if (consumer != NULL) mndReleaseConsumer(mnode, consumer);
  tDeleteSMqConsumerObj(consumerNext);
  mndTransDrop(transaction);
}

int32_t mndProcessCqExpireTimer(SRpcMsg *request) {
  SMnode *mnode = request->info.node;
  int32_t code = 0;
  char *sweep = request->pCont;
  int64_t next = 0;
  int64_t idBytes = (int64_t)request->contLen - (int64_t)sizeof(next);
  int64_t count = idBytes / (int64_t)sizeof(int64_t);
  if (!mndWriteContextActive()) {
    mError("CQ subscription expiry timer received outside mnode-write");
    code = TSDB_CODE_INTERNAL_ERROR;
    goto _exit;
  }
  if (sweep != NULL && idBytes > 0) memcpy(&next, sweep, sizeof(next));
  if (sweep == NULL || idBytes <= 0 || idBytes % (int64_t)sizeof(int64_t) != 0 || next < 0 || next >= count) {
    mError("invalid CQ subscription expiry sweep, length:%d", request->contLen);
    code = TSDB_CODE_INVALID_MSG;
    goto _exit;
  }

  int64_t end = TMIN(next + MND_CQ_EXPIRY_BATCH_SIZE, count);
  mTrace("processing CQ expiry candidates from %" PRId64 " to %" PRId64, next, end);
  for (; next < end; ++next) {
    int64_t opId;
    memcpy(&opId, sweep + sizeof(next) + next * sizeof(opId), sizeof(opId));
    SCqSubscribeOp *op = sdbAcquire(mnode->pSdb, SDB_CQ_SUBSCRIBE_OP, &opId);
    if (op == NULL) continue;
    if (mndCqOpExpired(op, taosGetTimestampMs())) mndCqExpirePendingOp(mnode, op);
    sdbRelease(mnode->pSdb, op);
  }
  if (next < count) {
    memcpy(sweep, &next, sizeof(next));
    request->pCont = NULL;
    code = mndCqPostExpirySweep(mnode, sweep, request->contLen);
    if (code == 0) return 0;
    mWarn("failed to requeue CQ subscription expiry sweep since %s", tstrerror(code));
  }

_exit:
  atomic_store_8(&mnode->cqExpiryQueued, 0);
  return code;
}

int32_t mndProcessCqSubscribeConfirmReq(SRpcMsg *request) {
  SCqSubscribeConfirmReq confirm = {0};
  int32_t code = tDeserializeSCqSubscribeConfirmReq(request->pCont, request->contLen, &confirm);
  if (code != 0) return code;
  return mndCqSubscribeFinishOp(request, &confirm, false);
}

int32_t mndProcessCqSubscribeAbortReq(SRpcMsg *request) {
  SCqSubscribeAbortReq abortReq = {0};
  int32_t code = tDeserializeSCqSubscribeAbortReq(request->pCont, request->contLen, &abortReq);
  if (code != 0) return code;
  SCqSubscribeConfirmReq confirm = {.protocolVersion = abortReq.protocolVersion,
                                    .consumerId = abortReq.consumerId,
                                    .requestSeq = abortReq.requestSeq,
                                    .opId = abortReq.opId};
  return mndCqSubscribeFinishOp(request, &confirm, true);
}

int32_t mndProcessCqSubscribeStatusReq(SRpcMsg *request) {
  SCqSubscribeStatusReq status = {0};
  int32_t code = tDeserializeSCqSubscribeStatusReq(request->pCont, request->contLen, &status);
  if (code != 0) return code;
  SMnode *mnode = request->info.node;
  code = mndCqSubscribeCheckConsumerOwner(request, status.consumerId);
  if (code != 0) return code;
  SCqSubscribeOp *op = sdbAcquire(mnode->pSdb, SDB_CQ_SUBSCRIBE_OP, &status.opId);
  if (op == NULL) return TSDB_CODE_MND_CONSUMER_NOT_READY;
  if (op->consumerId != status.consumerId || op->requestSeq != status.requestSeq) {
    sdbRelease(mnode->pSdb, op);
    return TSDB_CODE_TMQ_CQ_STALE_STATE;
  }
  code = mndCqSubscribeCheckIdentity(request, op->consumerId, op->cgroup);
  if (code == 0) code = mndCqSubscribeReplyStatus(request, op);
  sdbRelease(mnode->pSdb, op);
  return code;
}

int32_t mndProcessCqPositionReq(SRpcMsg *request) {
  SCqPositionReq position = {0};
  int32_t code = tDeserializeSCqPositionReq(request->pCont, request->contLen, &position);
  if (code != 0) return code;
  SMnode *mnode = request->info.node;
  if (position.instanceId <= 0 || position.ownerEpoch <= 0 ||
      (position.purpose != CQ_POSITION_FOR_INITIALIZE && position.purpose != CQ_POSITION_FOR_COMMITTED)) {
    return TSDB_CODE_INVALID_MSG;
  }
  SUserObj *user = NULL;
  code = mndCqSubscribeAcquireUser(request, &user);
  if (code != 0) return code;
  SCqConsumerIdentity *identity =
      sdbAcquire(mnode->pSdb, SDB_CQ_CONSUMER_IDENTITY, &position.consumerId);
  if (identity == NULL) {
    mndReleaseUser(mnode, user);
    return TSDB_CODE_MND_CONSUMER_NOT_READY;
  }
  if (identity->retired) {
    code = TSDB_CODE_TMQ_CONSUMER_CLOSED;
  } else if (identity->accountId != user->acctId || strcmp(identity->user, user->user) != 0 ||
             strcmp(identity->cgroup, position.cgroup) != 0) {
    code = TSDB_CODE_MND_NO_RIGHTS;
  }
  sdbRelease(mnode->pSdb, identity);
  mndReleaseUser(mnode, user);
  if (code != 0) return code;
  SCqEffectiveView *view = NULL;
  code = mndCqBuildEffectiveView(mnode, position.consumerId, &view);
  if (code != 0) return code;
  const SCqEffectiveTopic *found = NULL;
  for (int32_t i = 0; i < taosArrayGetSize(view->topics); ++i) {
    const SCqEffectiveTopic *topic = taosArrayGet(view->topics, i);
    if (strcmp(topic->topic, position.topic) == 0 && topic->instanceId == position.instanceId &&
        topic->ownerEpoch == position.ownerEpoch) {
      found = topic;
      break;
    }
  }
  if (found == NULL) {
    mndCqFreeEffectiveView(view);
    return TSDB_CODE_TMQ_CQ_STALE_STATE;
  }
  SCqPositionRsp response = {
      .protocolVersion = CQ_PROTOCOL_VERSION,
      .consumerId = position.consumerId,
      .requestSeq = position.requestSeq,
      .initSeq = position.initSeq,
      .instanceId = found->instanceId,
      .ownerEpoch = found->ownerEpoch,
      .purpose = position.purpose,
      .hasSaved = found->hasSaved,
      .savedOffset = found->savedOffset,
      .precision = found->precision,
      .stateVersion = found->stateVersion,
  };
  tstrncpy(response.topic, found->topic, sizeof(response.topic));
  tstrncpy(response.cgroup, view->cgroup, sizeof(response.cgroup));
  mndCqFreeEffectiveView(view);
  int32_t length = tSerializeSCqPositionRsp(NULL, 0, &response);
  if (length <= 0) return length < 0 ? length : TSDB_CODE_INVALID_MSG;
  void *buffer = rpcMallocCont(length);
  if (buffer == NULL) return TSDB_CODE_OUT_OF_MEMORY;
  code = tSerializeSCqPositionRsp(buffer, length, &response);
  if (code < 0) {
    rpcFreeCont(buffer);
    return code;
  }
  request->info.rsp = buffer;
  request->info.rspLen = length;
  return 0;
}
