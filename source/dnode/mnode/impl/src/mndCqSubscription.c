#include "mndCq.h"

#include <limits.h>
#include "mndConsumer.h"
#include "mndTopic.h"
#include "tcompare.h"

#ifdef BUILD_TEST_SEAM
static bool sCqTestAllowIdentityDeletion = false;

void mndCqSubscriptionTestAllowIdentityDeletion(bool allow) {
  sCqTestAllowIdentityDeletion = allow;
}
#endif

#define MND_CQ_SUB_OP_VERSION 1
#define MND_CQ_IDENTITY_VERSION 1
#define MND_CQ_MAX_SUB_TOPICS TSDB_MAX_COLUMNS

typedef struct {
  int64_t accountId;
  int64_t consumerId;
  int64_t requestSeq;
} SCqRequestIndexKey;

typedef struct {
  int64_t opId;
  int64_t consumerId;
  SCqRequestIndexKey request;
} SCqOperationIndexValue;

typedef struct SCqSubscriptionIndex {
  TdThreadMutex lock;
  SHashObj     *requestIndex;
  SHashObj     *operationIndex;
  SHashObj     *consumerIndex;
} SCqSubscriptionIndex;

static bool mndCqTextValid(const char *text, size_t capacity, bool required) {
  return text != NULL && (!required || text[0] != '\0') && memchr(text, '\0', capacity) != NULL;
}

static void mndCqFreeConsumerOpIds(void *value) { taosArrayDestroy(*(SArray **)value); }

static int32_t mndCqEnsureSubscriptionIndex(SMnode *mnode) {
  if (mnode == NULL) return TSDB_CODE_INVALID_PARA;
  if (mnode->cqSubscriptionIndex != NULL) return 0;
  SCqSubscriptionIndex *index = taosMemoryCalloc(1, sizeof(*index));
  if (index == NULL) return TSDB_CODE_OUT_OF_MEMORY;
  if (taosThreadMutexInit(&index->lock, NULL) != 0) {
    taosMemoryFree(index);
    return TSDB_CODE_OUT_OF_MEMORY;
  }
  index->requestIndex =
      taosHashInit(64, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_NO_LOCK);
  index->operationIndex =
      taosHashInit(64, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
  index->consumerIndex =
      taosHashInit(64, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), true, HASH_NO_LOCK);
  if (index->requestIndex == NULL || index->operationIndex == NULL || index->consumerIndex == NULL) {
    taosHashCleanup(index->requestIndex);
    taosHashCleanup(index->operationIndex);
    taosHashCleanup(index->consumerIndex);
    taosThreadMutexDestroy(&index->lock);
    taosMemoryFree(index);
    return TSDB_CODE_OUT_OF_MEMORY;
  }
  taosHashSetFreeFp(index->consumerIndex, mndCqFreeConsumerOpIds);
  mnode->cqSubscriptionIndex = index;
  return 0;
}

static SCqSubscriptionIndex *mndCqAcquireSubscriptionIndex(SMnode *mnode) {
  if (mndCqEnsureSubscriptionIndex(mnode) != 0) return NULL;
  return mnode->cqSubscriptionIndex;
}

static void mndCqClearIndexLocked(SCqSubscriptionIndex *index) {
  taosHashClear(index->requestIndex);
  taosHashClear(index->operationIndex);
  taosHashClear(index->consumerIndex);
}

void mndCqCleanupSubscriptions(SMnode *mnode) {
  if (mnode == NULL || mnode->cqSubscriptionIndex == NULL) return;
  SCqSubscriptionIndex *index = mnode->cqSubscriptionIndex;
  taosHashCleanup(index->requestIndex);
  taosHashCleanup(index->operationIndex);
  taosHashCleanup(index->consumerIndex);
  taosThreadMutexDestroy(&index->lock);
  taosMemoryFree(index);
  mnode->cqSubscriptionIndex = NULL;
}

static bool mndCqStageValid(int32_t stage) {
  return stage == CQ_SUB_OP_PENDING || stage == CQ_SUB_OP_ACTIVE || stage == CQ_SUB_OP_ABORT;
}

static int32_t mndCqValidateTopicRefs(const SArray *topics) {
  if (topics == NULL) return 0;
  if (topics->elemSize != sizeof(SCqTopicInstanceRef) || topics->size > topics->capacity ||
      topics->size > MND_CQ_MAX_SUB_TOPICS || (topics->size > 0 && topics->pData == NULL)) {
    return TSDB_CODE_INVALID_MSG;
  }
  for (int32_t i = 0; i < taosArrayGetSize(topics); ++i) {
    const SCqTopicInstanceRef *topic = taosArrayGet(topics, i);
    if (!mndCqTextValid(topic->topic, sizeof(topic->topic), true) ||
        (topic->topicType != CQ_SUB_TOPIC_CQ && topic->topicType != CQ_SUB_TOPIC_ORDINARY) ||
        (topic->topicType == CQ_SUB_TOPIC_CQ && (topic->instanceId <= 0 || topic->ownerEpoch <= 0)) ||
        (topic->topicType == CQ_SUB_TOPIC_ORDINARY && (topic->instanceId != 0 || topic->ownerEpoch != 0))) {
      return TSDB_CODE_INVALID_MSG;
    }
    for (int32_t j = 0; j < i; ++j) {
      const SCqTopicInstanceRef *other = taosArrayGet(topics, j);
      if (strcmp(topic->topic, other->topic) == 0) return TSDB_CODE_INVALID_MSG;
    }
  }
  return 0;
}

static int32_t mndCqValidateSubscribeOp(const SCqSubscribeOp *op) {
  if (op == NULL || op->opId <= 0 || op->accountId <= 0 || op->consumerId == 0 || op->requestSeq <= 0 ||
      op->expiresAtMs <= 0 || op->sessionTimeoutMs <= 0 || op->maxPollIntervalMs <= 0 ||
      op->ordinaryEpoch < 0 || !mndCqStageValid(op->stage) ||
      !mndCqTextValid(op->user, sizeof(op->user), true) ||
      !mndCqTextValid(op->cgroup, sizeof(op->cgroup), true)) {
    return TSDB_CODE_INVALID_MSG;
  }
  TAOS_CHECK_RETURN(mndCqValidateTopicRefs(op->oldTopics));
  return mndCqValidateTopicRefs(op->newTopics);
}

static int32_t mndCqValidateIdentity(const SCqConsumerIdentity *identity) {
  if (identity == NULL || identity->consumerId == 0 || identity->accountId <= 0 ||
      !mndCqTextValid(identity->user, sizeof(identity->user), true) ||
      !mndCqTextValid(identity->cgroup, sizeof(identity->cgroup), true)) {
    return TSDB_CODE_INVALID_MSG;
  }
  return 0;
}

int32_t mndCqInitSubscribeOp(SCqSubscribeOp *op, int64_t opId, int32_t accountId, const char *user,
                             int64_t consumerId, const char *cgroup, int64_t requestSeq,
                             ECqSubscribeStage stage, int64_t expiresAtMs) {
  if (op == NULL || user == NULL || cgroup == NULL) return TSDB_CODE_INVALID_PARA;
  memset(op, 0, sizeof(*op));
  op->opId = opId;
  op->accountId = accountId;
  op->consumerId = consumerId;
  op->requestSeq = requestSeq;
  op->stage = stage;
  op->expiresAtMs = expiresAtMs;
  op->sessionTimeoutMs = DEFAULT_SESSION_TIMEOUT;
  op->maxPollIntervalMs = DEFAULT_MAX_POLL_INTERVAL;
  tstrncpy(op->user, user, sizeof(op->user));
  tstrncpy(op->cgroup, cgroup, sizeof(op->cgroup));
  return mndCqValidateSubscribeOp(op);
}

int32_t mndCqSubscribeOpAddTopic(SCqSubscribeOp *op, const SCqTopicInstanceRef *topic, bool oldSet) {
  if (op == NULL || topic == NULL || !mndCqTextValid(topic->topic, sizeof(topic->topic), true) ||
      (topic->topicType != CQ_SUB_TOPIC_CQ && topic->topicType != CQ_SUB_TOPIC_ORDINARY) ||
      (topic->topicType == CQ_SUB_TOPIC_CQ && (topic->instanceId <= 0 || topic->ownerEpoch <= 0)) ||
      (topic->topicType == CQ_SUB_TOPIC_ORDINARY && (topic->instanceId != 0 || topic->ownerEpoch != 0))) {
    return TSDB_CODE_INVALID_PARA;
  }
  SArray **target = oldSet ? &op->oldTopics : &op->newTopics;
  if (*target == NULL) {
    *target = taosArrayInit(4, sizeof(SCqTopicInstanceRef));
    if (*target == NULL) return TSDB_CODE_OUT_OF_MEMORY;
  }
  for (int32_t i = 0; i < taosArrayGetSize(*target); ++i) {
    const SCqTopicInstanceRef *other = taosArrayGet(*target, i);
    if (strcmp(other->topic, topic->topic) == 0) {
      return other->topicType == topic->topicType && other->instanceId == topic->instanceId &&
                     other->ownerEpoch == topic->ownerEpoch
                 ? 0
                 : TSDB_CODE_INVALID_PARA;
    }
  }
  return taosArrayPush(*target, topic) == NULL ? TSDB_CODE_OUT_OF_MEMORY : 0;
}

void mndCqFreeSubscribeOp(SCqSubscribeOp *op) {
  if (op == NULL) return;
  taosArrayDestroy(op->oldTopics);
  taosArrayDestroy(op->newTopics);
  taosMemoryFree(op);
}

int32_t mndCqInitConsumerIdentity(SCqConsumerIdentity *identity, int64_t consumerId, int32_t accountId,
                                  const char *user, const char *cgroup) {
  if (identity == NULL || user == NULL || cgroup == NULL) return TSDB_CODE_INVALID_PARA;
  memset(identity, 0, sizeof(*identity));
  identity->consumerId = consumerId;
  identity->accountId = accountId;
  tstrncpy(identity->user, user, sizeof(identity->user));
  tstrncpy(identity->cgroup, cgroup, sizeof(identity->cgroup));
  return mndCqValidateIdentity(identity);
}

int32_t mndCqRetireConsumerIdentity(SCqConsumerIdentity *identity) {
  TAOS_CHECK_RETURN(mndCqValidateIdentity(identity));
  identity->retired = true;
  return 0;
}

void mndCqFreeConsumerIdentity(SCqConsumerIdentity *identity) { taosMemoryFree(identity); }

static int32_t mndCqEncodeTopicRefs(SEncoder *encoder, const SArray *topics) {
  int32_t count = taosArrayGetSize(topics);
  TAOS_CHECK_RETURN(tEncodeI32(encoder, count));
  for (int32_t i = 0; i < count; ++i) {
    const SCqTopicInstanceRef *topic = taosArrayGet(topics, i);
    TAOS_CHECK_RETURN(tEncodeI8(encoder, topic->topicType));
    TAOS_CHECK_RETURN(tEncodeCStr(encoder, topic->topic));
    TAOS_CHECK_RETURN(tEncodeI64(encoder, topic->instanceId));
    TAOS_CHECK_RETURN(tEncodeI64(encoder, topic->ownerEpoch));
  }
  return 0;
}

static int32_t mndCqDecodeTopicRefs(SDecoder *decoder, SArray **topics) {
  int32_t count = 0;
  TAOS_CHECK_RETURN(tDecodeI32(decoder, &count));
  if (count < 0 || count > MND_CQ_MAX_SUB_TOPICS) return TSDB_CODE_INVALID_MSG;
  if (count == 0) return 0;
  *topics = taosArrayInit(count, sizeof(SCqTopicInstanceRef));
  if (*topics == NULL) return TSDB_CODE_OUT_OF_MEMORY;
  for (int32_t i = 0; i < count; ++i) {
    SCqTopicInstanceRef topic = {0};
    TAOS_CHECK_RETURN(tDecodeI8(decoder, &topic.topicType));
    TAOS_CHECK_RETURN(tDecodeCStrToFixed(decoder, topic.topic, sizeof(topic.topic)));
    TAOS_CHECK_RETURN(tDecodeI64(decoder, &topic.instanceId));
    TAOS_CHECK_RETURN(tDecodeI64(decoder, &topic.ownerEpoch));
    if (taosArrayPush(*topics, &topic) == NULL) return TSDB_CODE_OUT_OF_MEMORY;
  }
  return 0;
}

static int32_t mndCqEncodeSubscribeOp(SEncoder *encoder, const SCqSubscribeOp *op) {
  TAOS_CHECK_RETURN(tStartEncode(encoder));
  TAOS_CHECK_RETURN(tEncodeI64(encoder, op->opId));
  TAOS_CHECK_RETURN(tEncodeI32(encoder, op->accountId));
  TAOS_CHECK_RETURN(tEncodeCStr(encoder, op->user));
  TAOS_CHECK_RETURN(tEncodeI64(encoder, op->consumerId));
  TAOS_CHECK_RETURN(tEncodeCStr(encoder, op->cgroup));
  TAOS_CHECK_RETURN(tEncodeI64(encoder, op->requestSeq));
  TAOS_CHECK_RETURN(tEncodeI64(encoder, op->oldSetVersion));
  TAOS_CHECK_RETURN(tEncodeI64(encoder, op->newSetVersion));
  TAOS_CHECK_RETURN(tEncodeI32(encoder, op->stage));
  TAOS_CHECK_RETURN(tEncodeI64(encoder, op->expiresAtMs));
  TAOS_CHECK_RETURN(tEncodeI32(encoder, op->sessionTimeoutMs));
  TAOS_CHECK_RETURN(tEncodeI32(encoder, op->maxPollIntervalMs));
  TAOS_CHECK_RETURN(tEncodeI32(encoder, op->ordinaryEpoch));
  TAOS_CHECK_RETURN(mndCqEncodeTopicRefs(encoder, op->oldTopics));
  TAOS_CHECK_RETURN(mndCqEncodeTopicRefs(encoder, op->newTopics));
  tEndEncode(encoder);
  return 0;
}

static int32_t mndCqDecodeSubscribeOp(SDecoder *decoder, SCqSubscribeOp *op) {
  memset(op, 0, sizeof(*op));
  TAOS_CHECK_RETURN(tStartDecode(decoder));
  TAOS_CHECK_RETURN(tDecodeI64(decoder, &op->opId));
  TAOS_CHECK_RETURN(tDecodeI32(decoder, &op->accountId));
  TAOS_CHECK_RETURN(tDecodeCStrToFixed(decoder, op->user, sizeof(op->user)));
  TAOS_CHECK_RETURN(tDecodeI64(decoder, &op->consumerId));
  TAOS_CHECK_RETURN(tDecodeCStrToFixed(decoder, op->cgroup, sizeof(op->cgroup)));
  TAOS_CHECK_RETURN(tDecodeI64(decoder, &op->requestSeq));
  TAOS_CHECK_RETURN(tDecodeI64(decoder, &op->oldSetVersion));
  TAOS_CHECK_RETURN(tDecodeI64(decoder, &op->newSetVersion));
  TAOS_CHECK_RETURN(tDecodeI32(decoder, &op->stage));
  TAOS_CHECK_RETURN(tDecodeI64(decoder, &op->expiresAtMs));
  TAOS_CHECK_RETURN(tDecodeI32(decoder, &op->sessionTimeoutMs));
  TAOS_CHECK_RETURN(tDecodeI32(decoder, &op->maxPollIntervalMs));
  TAOS_CHECK_RETURN(tDecodeI32(decoder, &op->ordinaryEpoch));
  TAOS_CHECK_RETURN(mndCqDecodeTopicRefs(decoder, &op->oldTopics));
  TAOS_CHECK_RETURN(mndCqDecodeTopicRefs(decoder, &op->newTopics));
  if (!tDecodeIsEnd(decoder)) return TSDB_CODE_INVALID_MSG;
  tEndDecode(decoder);
  return mndCqValidateSubscribeOp(op);
}

SSdbRaw *mndCqSubscribeOpActionEncode(SCqSubscribeOp *op) {
  if (mndCqValidateSubscribeOp(op) != 0) return NULL;
  SEncoder encoder = {0};
  tEncoderInit(&encoder, NULL, 0);
  int32_t code = mndCqEncodeSubscribeOp(&encoder, op);
  int32_t length = encoder.pos;
  tEncoderClear(&encoder);
  if (code != 0 || length <= 0 || length > SDB_CQ_MAX_RAW_BYTES) return NULL;
  SSdbRaw *raw = sdbAllocRaw(SDB_CQ_SUBSCRIBE_OP, MND_CQ_SUB_OP_VERSION, length);
  if (raw == NULL) return NULL;
  tEncoderInit(&encoder, raw->pData, length);
  code = mndCqEncodeSubscribeOp(&encoder, op);
  tEncoderClear(&encoder);
  if (code != 0) {
    sdbFreeRaw(raw);
    return NULL;
  }
  return raw;
}

SSdbRow *mndCqSubscribeOpActionDecode(SSdbRaw *raw) {
  if (raw == NULL || raw->type != SDB_CQ_SUBSCRIBE_OP || raw->sver != MND_CQ_SUB_OP_VERSION ||
      raw->dataLen <= 0 || raw->dataLen > SDB_CQ_MAX_RAW_BYTES) {
    terrno = TSDB_CODE_INVALID_MSG;
    return NULL;
  }
  SSdbRow *row = sdbAllocRow(sizeof(SCqSubscribeOp));
  if (row == NULL) return NULL;
  SCqSubscribeOp *op = sdbGetRowObj(row);
  SDecoder decoder = {0};
  tDecoderInit(&decoder, raw->pData, raw->dataLen);
  int32_t code = mndCqDecodeSubscribeOp(&decoder, op);
  tDecoderClear(&decoder);
  if (code != 0) {
    taosArrayDestroy(op->oldTopics);
    taosArrayDestroy(op->newTopics);
    taosMemoryFree(row);
    terrno = code;
    return NULL;
  }
  return row;
}

static int32_t mndCqSubscribeOpActionInsert(SSdb *sdb, SCqSubscribeOp *op) {
  TAOS_CHECK_RETURN(mndCqValidateSubscribeOp(op));
  int32_t code = mndCqCheckConsumerIdentity(sdb->pMnode, op->consumerId, op->accountId, op->user, op->cgroup);
  if (code != TSDB_CODE_MND_CONSUMER_NOT_EXIST) {
    TAOS_CHECK_RETURN(code);
  }
  return mndCqRetainSubscribeOpIndex(sdb->pMnode, op);
}

static int32_t mndCqSubscribeOpActionDelete(SSdb *sdb, SCqSubscribeOp *op, bool callFunc) {
  if (callFunc) (void)mndCqFoldSubscribeOpIndex(sdb->pMnode, op->opId);
  taosArrayDestroy(op->oldTopics);
  taosArrayDestroy(op->newTopics);
  return 0;
}

static bool mndCqTopicRefsEqual(const SArray *left, const SArray *right) {
  int32_t count = taosArrayGetSize(left);
  if (count != taosArrayGetSize(right)) return false;
  for (int32_t i = 0; i < count; ++i) {
    const SCqTopicInstanceRef *l = taosArrayGet(left, i);
    const SCqTopicInstanceRef *r = taosArrayGet(right, i);
    if (strcmp(l->topic, r->topic) != 0 || l->instanceId != r->instanceId ||
        l->ownerEpoch != r->ownerEpoch) {
      return false;
    }
  }
  return true;
}

static int32_t mndCqSubscribeOpActionUpdate(SSdb *sdb, SCqSubscribeOp *current, SCqSubscribeOp *next) {
  (void)sdb;
  TAOS_CHECK_RETURN(mndCqValidateSubscribeOp(next));
  if (current->opId != next->opId || current->consumerId != next->consumerId ||
      current->accountId != next->accountId || current->requestSeq != next->requestSeq ||
      strcmp(current->user, next->user) != 0 || strcmp(current->cgroup, next->cgroup) != 0 ||
      !mndCqTopicRefsEqual(current->oldTopics, next->oldTopics) ||
      !mndCqTopicRefsEqual(current->newTopics, next->newTopics)) {
    return TSDB_CODE_TMQ_CQ_STALE_STATE;
  }
  if (current->stage != CQ_SUB_OP_PENDING && current->stage != next->stage) {
    return TSDB_CODE_TMQ_CQ_STALE_STATE;
  }
  if (current->stage != next->stage && next->stage != CQ_SUB_OP_ACTIVE &&
      next->stage != CQ_SUB_OP_ABORT) {
    return TSDB_CODE_TMQ_CQ_STALE_STATE;
  }
  current->stage = next->stage;
  current->expiresAtMs = next->expiresAtMs;
  return 0;
}

static int32_t mndCqEncodeIdentity(SEncoder *encoder, const SCqConsumerIdentity *identity) {
  TAOS_CHECK_RETURN(tStartEncode(encoder));
  TAOS_CHECK_RETURN(tEncodeI64(encoder, identity->consumerId));
  TAOS_CHECK_RETURN(tEncodeI32(encoder, identity->accountId));
  TAOS_CHECK_RETURN(tEncodeCStr(encoder, identity->user));
  TAOS_CHECK_RETURN(tEncodeCStr(encoder, identity->cgroup));
  TAOS_CHECK_RETURN(tEncodeU8(encoder, identity->retired));
  tEndEncode(encoder);
  return 0;
}

static int32_t mndCqDecodeIdentity(SDecoder *decoder, SCqConsumerIdentity *identity) {
  uint8_t retired = 0;
  memset(identity, 0, sizeof(*identity));
  TAOS_CHECK_RETURN(tStartDecode(decoder));
  TAOS_CHECK_RETURN(tDecodeI64(decoder, &identity->consumerId));
  TAOS_CHECK_RETURN(tDecodeI32(decoder, &identity->accountId));
  TAOS_CHECK_RETURN(tDecodeCStrToFixed(decoder, identity->user, sizeof(identity->user)));
  TAOS_CHECK_RETURN(tDecodeCStrToFixed(decoder, identity->cgroup, sizeof(identity->cgroup)));
  TAOS_CHECK_RETURN(tDecodeU8(decoder, &retired));
  if (retired > 1 || !tDecodeIsEnd(decoder)) return TSDB_CODE_INVALID_MSG;
  identity->retired = retired != 0;
  tEndDecode(decoder);
  return mndCqValidateIdentity(identity);
}

SSdbRaw *mndCqConsumerIdentityActionEncode(SCqConsumerIdentity *identity) {
  if (mndCqValidateIdentity(identity) != 0) return NULL;
  SEncoder encoder = {0};
  tEncoderInit(&encoder, NULL, 0);
  int32_t code = mndCqEncodeIdentity(&encoder, identity);
  int32_t length = encoder.pos;
  tEncoderClear(&encoder);
  if (code != 0 || length <= 0 || length > SDB_CQ_MAX_RAW_BYTES) return NULL;
  SSdbRaw *raw = sdbAllocRaw(SDB_CQ_CONSUMER_IDENTITY, MND_CQ_IDENTITY_VERSION, length);
  if (raw == NULL) return NULL;
  tEncoderInit(&encoder, raw->pData, length);
  code = mndCqEncodeIdentity(&encoder, identity);
  tEncoderClear(&encoder);
  if (code != 0) {
    sdbFreeRaw(raw);
    return NULL;
  }
  return raw;
}

SSdbRow *mndCqConsumerIdentityActionDecode(SSdbRaw *raw) {
  if (raw == NULL || raw->type != SDB_CQ_CONSUMER_IDENTITY ||
      raw->sver != MND_CQ_IDENTITY_VERSION || raw->dataLen <= 0 ||
      raw->dataLen > SDB_CQ_MAX_RAW_BYTES) {
    terrno = TSDB_CODE_INVALID_MSG;
    return NULL;
  }
  SSdbRow *row = sdbAllocRow(sizeof(SCqConsumerIdentity));
  if (row == NULL) return NULL;
  SCqConsumerIdentity *identity = sdbGetRowObj(row);
  SDecoder decoder = {0};
  tDecoderInit(&decoder, raw->pData, raw->dataLen);
  int32_t code = mndCqDecodeIdentity(&decoder, identity);
  tDecoderClear(&decoder);
  if (code != 0) {
    taosMemoryFree(row);
    terrno = code;
    return NULL;
  }
  return row;
}

static int32_t mndCqIdentityActionInsert(SSdb *sdb, SCqConsumerIdentity *identity) {
  (void)sdb;
  return mndCqValidateIdentity(identity);
}

static int32_t mndCqIdentityActionUpdate(SSdb *sdb, SCqConsumerIdentity *current,
                                         SCqConsumerIdentity *next) {
  (void)sdb;
  TAOS_CHECK_RETURN(mndCqValidateIdentity(next));
  if (current->consumerId != next->consumerId || current->accountId != next->accountId ||
      strcmp(current->user, next->user) != 0 || strcmp(current->cgroup, next->cgroup) != 0 ||
      (current->retired && !next->retired)) {
    return TSDB_CODE_TMQ_CQ_STALE_STATE;
  }
  current->retired = next->retired;
  return 0;
}

static int32_t mndCqIdentityActionDelete(SSdb *sdb, SCqConsumerIdentity *identity, bool callFunc) {
  (void)sdb;
  if (identity == NULL) return TSDB_CODE_INVALID_PARA;
  if (!callFunc) return 0;
#ifdef BUILD_TEST_SEAM
  if (sCqTestAllowIdentityDeletion) return 0;
#endif
  mError("Reject deletion of CQ consumer identity:%" PRId64 " retired:%d", identity->consumerId,
         identity->retired);
  return TSDB_CODE_TMQ_CQ_STALE_STATE;
}

static int32_t mndCqSubscriptionClassify(const SSdb *sdb, const SSdbRaw *raw, int32_t *fileVersion) {
  (void)sdb;
  if (raw == NULL || fileVersion == NULL) return TSDB_CODE_INVALID_MSG;
  *fileVersion = SDB_FILE_VERSION_CURRENT;
  return 0;
}

static int32_t mndCqIndexConsumerLocked(SCqSubscriptionIndex *index, int64_t consumerId, int64_t opId) {
  SArray **stored = taosHashGet(index->consumerIndex, &consumerId, sizeof(consumerId));
  if (stored != NULL) return taosArrayPush(*stored, &opId) == NULL ? TSDB_CODE_OUT_OF_MEMORY : 0;

  SArray *opIds = taosArrayInit(2, sizeof(opId));
  if (opIds == NULL) return TSDB_CODE_OUT_OF_MEMORY;
  int32_t code = taosArrayPush(opIds, &opId) == NULL
                     ? TSDB_CODE_OUT_OF_MEMORY
                     : taosHashPut(index->consumerIndex, &consumerId, sizeof(consumerId), &opIds, sizeof(opIds));
  if (code != 0) taosArrayDestroy(opIds);
  return code;
}

int32_t mndCqRetainSubscribeOpIndex(SMnode *mnode, const SCqSubscribeOp *op) {
  TAOS_CHECK_RETURN(mndCqValidateSubscribeOp(op));
  SCqSubscriptionIndex *index = mndCqAcquireSubscriptionIndex(mnode);
  if (index == NULL) return TSDB_CODE_OUT_OF_MEMORY;
  SCqRequestIndexKey request = {.accountId = op->accountId,
                                .consumerId = op->consumerId,
                                .requestSeq = op->requestSeq};
  SCqOperationIndexValue value = {.opId = op->opId, .consumerId = op->consumerId, .request = request};
  taosThreadMutexLock(&index->lock);
  int64_t *existingOp = taosHashGet(index->requestIndex, &request, sizeof(request));
  if (existingOp != NULL && *existingOp != op->opId) {
    taosThreadMutexUnlock(&index->lock);
    return TSDB_CODE_TMQ_CQ_STALE_STATE;
  }
  if (existingOp != NULL) {
    taosThreadMutexUnlock(&index->lock);
    return 0;
  }
  if (taosHashPut(index->requestIndex, &request, sizeof(request), &op->opId, sizeof(op->opId)) != 0 ||
      taosHashPut(index->operationIndex, &op->opId, sizeof(op->opId), &value, sizeof(value)) != 0) {
    taosHashRemove(index->requestIndex, &request, sizeof(request));
    taosThreadMutexUnlock(&index->lock);
    mError("CQ operation:%" PRId64 " failed to retain request index, consumer:%" PRId64, op->opId, op->consumerId);
    return TSDB_CODE_OUT_OF_MEMORY;
  }
  if (mndCqIndexConsumerLocked(index, op->consumerId, op->opId) != 0) {
    taosHashRemove(index->operationIndex, &op->opId, sizeof(op->opId));
    taosHashRemove(index->requestIndex, &request, sizeof(request));
    taosThreadMutexUnlock(&index->lock);
    mError("CQ operation:%" PRId64 " failed to retain consumer index, consumer:%" PRId64, op->opId,
           op->consumerId);
    return TSDB_CODE_OUT_OF_MEMORY;
  }
  taosThreadMutexUnlock(&index->lock);
  return 0;
}

int32_t mndCqFoldSubscribeOpIndex(SMnode *mnode, int64_t opId) {
  if (mnode == NULL || opId <= 0) return TSDB_CODE_INVALID_PARA;
  SCqSubscriptionIndex *index = mnode->cqSubscriptionIndex;
  if (index == NULL) return 0;
  taosThreadMutexLock(&index->lock);
  SCqOperationIndexValue *value = taosHashGet(index->operationIndex, &opId, sizeof(opId));
  if (value == NULL) {
    taosThreadMutexUnlock(&index->lock);
    return TSDB_CODE_TMQ_CQ_STALE_STATE;
  }
  SCqOperationIndexValue copy = *value;
  taosHashRemove(index->operationIndex, &opId, sizeof(opId));
  taosHashRemove(index->requestIndex, &copy.request, sizeof(copy.request));
  SArray **stored = taosHashGet(index->consumerIndex, &copy.consumerId, sizeof(copy.consumerId));
  if (stored != NULL) {
    SArray *opIds = *stored;
    for (size_t pos = 0; pos < taosArrayGetSize(opIds); ++pos) {
      if (*(const int64_t *)taosArrayGet(opIds, pos) == opId) {
        taosArrayRemove(opIds, pos);
        break;
      }
    }
    if (taosArrayGetSize(opIds) == 0) {
      taosHashRemove(index->consumerIndex, &copy.consumerId, sizeof(copy.consumerId));
    }
  }
  taosThreadMutexUnlock(&index->lock);
  return 0;
}

int32_t mndCqHasRetainedConsumerOp(SMnode *mnode, int64_t consumerId) {
  if (mnode == NULL || consumerId == 0) return TSDB_CODE_INVALID_PARA;
  SCqSubscriptionIndex *index = mnode->cqSubscriptionIndex;
  if (index == NULL) return TSDB_CODE_MND_CONSUMER_NOT_READY;
  taosThreadMutexLock(&index->lock);
  bool retained = taosHashGet(index->consumerIndex, &consumerId, sizeof(consumerId)) != NULL;
  taosThreadMutexUnlock(&index->lock);
  return retained ? 1 : 0;
}

int32_t mndCqCopyConsumerOpIds(SMnode *mnode, int64_t consumerId, SArray **opIds) {
  SCqSubscriptionIndex *index = mnode->cqSubscriptionIndex;
  *opIds = NULL;
  if (index == NULL) return TSDB_CODE_MND_CONSUMER_NOT_READY;

  taosThreadMutexLock(&index->lock);
  SArray **stored = taosHashGet(index->consumerIndex, &consumerId, sizeof(consumerId));
  int32_t code = 0;
  if (stored != NULL) {
    *opIds = taosArrayDup(*stored, NULL);
    if (*opIds == NULL) code = TSDB_CODE_OUT_OF_MEMORY;
  }
  taosThreadMutexUnlock(&index->lock);
  return code;
}

int32_t mndCqHasPendingConsumerOp(SMnode *mnode, int64_t consumerId) {
  if (mnode == NULL || consumerId == 0) return TSDB_CODE_INVALID_PARA;
  if (mnode->cqSubscriptionIndex == NULL) return TSDB_CODE_MND_CONSUMER_NOT_READY;
  int32_t count = 0;
  void *iter = NULL;
  SCqSubscribeOp *op = NULL;
  while ((iter = sdbFetch(mnode->pSdb, SDB_CQ_SUBSCRIBE_OP, iter, (void **)&op)) != NULL) {
    if (op->consumerId == consumerId && op->stage == CQ_SUB_OP_PENDING) {
      ++count;
    }
    sdbRelease(mnode->pSdb, op);
  }
  return count;
}

int32_t mndCqLookupSubscribeOpIdByRequest(SMnode *mnode, int32_t accountId, int64_t consumerId,
                                          int64_t requestSeq, int64_t *opId) {
  if (mnode == NULL || opId == NULL || accountId <= 0 || consumerId == 0 || requestSeq <= 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  SCqSubscriptionIndex *index = mnode->cqSubscriptionIndex;
  if (index == NULL) return TSDB_CODE_MND_CONSUMER_NOT_READY;
  SCqRequestIndexKey request = {.accountId = accountId, .consumerId = consumerId, .requestSeq = requestSeq};
  taosThreadMutexLock(&index->lock);
  int64_t *found = taosHashGet(index->requestIndex, &request, sizeof(request));
  int32_t code = found == NULL ? TSDB_CODE_MND_CONSUMER_NOT_READY : 0;
  if (code == 0) *opId = *found;
  taosThreadMutexUnlock(&index->lock);
  return code;
}

int32_t mndCqCheckConsumerIdentity(SMnode *mnode, int64_t consumerId, int32_t accountId, const char *user,
                                   const char *cgroup) {
  if (mnode == NULL || user == NULL || user[0] == '\0' || cgroup == NULL || consumerId == 0 ||
      accountId <= 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  SCqConsumerIdentity *identity = sdbAcquire(mnode->pSdb, SDB_CQ_CONSUMER_IDENTITY, &consumerId);
  if (identity == NULL) {
    int32_t retained = mndCqHasRetainedConsumerOp(mnode, consumerId);
    if (retained < 0) return retained;
    return retained > 0 ? TSDB_CODE_MND_CONSUMER_NOT_READY : TSDB_CODE_MND_CONSUMER_NOT_EXIST;
  }
  int32_t code = 0;
  if (identity->retired) code = TSDB_CODE_TMQ_CONSUMER_CLOSED;
  else if (identity->accountId != accountId) code = TSDB_CODE_MND_NO_RIGHTS;
  else if (strcmp(identity->user, user) != 0) code = TSDB_CODE_MND_NO_RIGHTS;
  else if (strcmp(identity->cgroup, cgroup) != 0) code = TSDB_CODE_TMQ_CONSUMER_MISMATCH;
  sdbRelease(mnode->pSdb, identity);
  return code;
}

int32_t mndCqGetConsumerState(SMnode *mnode, int64_t consumerId, bool *live, bool *pending,
                              bool *hasActiveCq) {
  if (mnode == NULL || consumerId == 0 || live == NULL || pending == NULL || hasActiveCq == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  *live = false;
  *pending = false;
  *hasActiveCq = false;
  SCqConsumerIdentity *identity = sdbAcquire(mnode->pSdb, SDB_CQ_CONSUMER_IDENTITY, &consumerId);
  if (identity == NULL) {
    int32_t retained = mndCqHasRetainedConsumerOp(mnode, consumerId);
    return retained < 0 ? retained : 0;
  }
  *live = !identity->retired;
  bool retired = identity->retired;
  sdbRelease(mnode->pSdb, identity);
  if (retired) return 0;

  SCqEffectiveView *view = NULL;
  int32_t code = mndCqBuildEffectiveView(mnode, consumerId, &view);
  if (code != 0) return code;
  *pending = view->stage == CQ_SUB_OP_PENDING;
  for (int32_t i = 0; i < taosArrayGetSize(view->topics); ++i) {
    const SCqEffectiveTopic *topic = taosArrayGet(view->topics, i);
    if (topic != NULL) {
      *hasActiveCq = true;
      break;
    }
  }
  mndCqFreeEffectiveView(view);
  return 0;
}

int32_t mndCqValidateConsumerReceiptTransition(const SMqConsumerObj *current, const SMqConsumerObj *incoming) {
  if (current == NULL || incoming == NULL || incoming->cqLatestOpId <= 0 ||
      incoming->cqLatestRequestSeq <= 0 || !mndCqStageValid(incoming->cqLatestStage) ||
      incoming->cqOpHighWater < incoming->cqLatestRequestSeq) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (incoming->cqOpHighWater < current->cqOpHighWater ||
      incoming->cqLatestRequestSeq < current->cqLatestRequestSeq) {
    return TSDB_CODE_TMQ_CQ_STALE_STATE;
  }
  if (incoming->cqLatestRequestSeq == current->cqLatestRequestSeq && current->cqLatestOpId != 0 &&
      current->cqLatestOpId != incoming->cqLatestOpId) {
    return TSDB_CODE_TMQ_CQ_STALE_STATE;
  }
  if (current->cqLatestStage != 0 && current->cqLatestOpId == incoming->cqLatestOpId &&
      current->cqLatestStage != incoming->cqLatestStage && current->cqLatestStage != CQ_SUB_OP_PENDING) {
    return TSDB_CODE_TMQ_CQ_STALE_STATE;
  }
  return 0;
}

int32_t mndCqUpdateConsumerReceiptWithType(SMqConsumerObj *consumer, int64_t opId, int64_t requestSeq,
                                           ECqSubscribeStage stage, int64_t publishedOpId, int8_t updateType) {
  if (consumer == NULL || opId <= 0 || requestSeq <= 0 || !mndCqStageValid(stage)) {
    return TSDB_CODE_INVALID_PARA;
  }
  taosWLockLatch(&consumer->lock);
  SMqConsumerObj incoming = {0};
  incoming.cqOpHighWater = TMAX(consumer->cqOpHighWater, requestSeq);
  incoming.cqLatestOpId = opId;
  incoming.cqLatestRequestSeq = requestSeq;
  incoming.cqLatestStage = stage;
  incoming.cqLastPublishedOpId = publishedOpId != 0 ? publishedOpId : consumer->cqLastPublishedOpId;
  incoming.cqLastPublishedSeq = publishedOpId != 0 ? requestSeq : consumer->cqLastPublishedSeq;
  int32_t code = mndCqValidateConsumerReceiptTransition(consumer, &incoming);
  if (code != 0) {
    taosWUnLockLatch(&consumer->lock);
    return code;
  }
  consumer->cqOpHighWater = incoming.cqOpHighWater;
  consumer->cqLatestOpId = incoming.cqLatestOpId;
  consumer->cqLatestRequestSeq = incoming.cqLatestRequestSeq;
  consumer->cqLatestStage = incoming.cqLatestStage;
  consumer->cqLastPublishedOpId = incoming.cqLastPublishedOpId;
  consumer->cqLastPublishedSeq = incoming.cqLastPublishedSeq;
  consumer->updateType = updateType;
  taosWUnLockLatch(&consumer->lock);
  return 0;
}

int32_t mndCqUpdateConsumerReceipt(SMqConsumerObj *consumer, int64_t opId, int64_t requestSeq,
                                   ECqSubscribeStage stage, int64_t publishedOpId) {
  return mndCqUpdateConsumerReceiptWithType(consumer, opId, requestSeq, stage, publishedOpId,
                                            CONSUMER_CQ_RECEIPT);
}

int32_t mndCqRebuildSubscriptionIndex(SMnode *mnode) {
  if (mnode == NULL) return TSDB_CODE_INVALID_PARA;
  SCqSubscriptionIndex *index = mndCqAcquireSubscriptionIndex(mnode);
  if (index == NULL) return TSDB_CODE_OUT_OF_MEMORY;
  taosThreadMutexLock(&index->lock);
  mndCqClearIndexLocked(index);
  taosThreadMutexUnlock(&index->lock);
  void *iterator = NULL;
  void *object = NULL;
  ESdbStatus status = SDB_STATUS_INIT;
  while ((iterator = sdbFetchAll(mnode->pSdb, SDB_CQ_SUBSCRIBE_OP, iterator, &object, &status, false)) != NULL) {
    if (status == SDB_STATUS_READY) {
      int32_t code = mndCqRetainSubscribeOpIndex(mnode, object);
      if (code != 0) {
        sdbReleaseLock(mnode->pSdb, object, false);
        return code;
      }
    }
    sdbReleaseLock(mnode->pSdb, object, false);
    object = NULL;
  }
  return 0;
}

int32_t mndCqAfterRestored(SMnode *mnode) {
  int32_t code = mndCqRebuildSubscriptionIndex(mnode);
  mDebug("CQ subscription recovery index rebuild result:%s", tstrerror(code));
  return code;
}

int32_t mndCqRegisterSubscriptionTables(SMnode *mnode) {
  if (mnode == NULL || mnode->pSdb == NULL) return TSDB_CODE_INVALID_PARA;
  TAOS_CHECK_RETURN(mndCqEnsureSubscriptionIndex(mnode));
  SSdbTable opTable = {
      .sdbType = SDB_CQ_SUBSCRIBE_OP,
      .keyType = SDB_KEY_INT64,
      .encodeFp = (SdbEncodeFp)mndCqSubscribeOpActionEncode,
      .decodeFp = (SdbDecodeFp)mndCqSubscribeOpActionDecode,
      .insertFp = (SdbInsertFp)mndCqSubscribeOpActionInsert,
      .updateFp = (SdbUpdateFp)mndCqSubscribeOpActionUpdate,
      .deleteFp = (SdbDeleteFp)mndCqSubscribeOpActionDelete,
      .afterRestoredFp = mndCqAfterRestored,
      .classifyFileVersionFp = mndCqSubscriptionClassify,
  };
  SSdbTable identityTable = {
      .sdbType = SDB_CQ_CONSUMER_IDENTITY,
      .keyType = SDB_KEY_INT64,
      .encodeFp = (SdbEncodeFp)mndCqConsumerIdentityActionEncode,
      .decodeFp = (SdbDecodeFp)mndCqConsumerIdentityActionDecode,
      .insertFp = (SdbInsertFp)mndCqIdentityActionInsert,
      .updateFp = (SdbUpdateFp)mndCqIdentityActionUpdate,
      .deleteFp = (SdbDeleteFp)mndCqIdentityActionDelete,
      .deleteGuardFp = (SdbDeleteGuardFp)mndCqIdentityActionDelete,
      .classifyFileVersionFp = mndCqSubscriptionClassify,
  };
  TAOS_CHECK_RETURN(sdbSetTable(mnode->pSdb, identityTable));
  return sdbSetTable(mnode->pSdb, opTable);
}

static SCqGroupState *mndCqViewFindGroup(SCqTopicState *state, const char *group) {
  for (int32_t i = 0; i < taosArrayGetSize(state->groups); ++i) {
    SCqGroupState *candidate = taosArrayGet(state->groups, i);
    if (strcmp(candidate->group, group) == 0) return candidate;
  }
  return NULL;
}

static int32_t mndCqBuildEffectiveTopic(SMnode *mnode, const SCqTopicInstanceRef *ref,
                                        const char *group, SCqEffectiveTopic *result) {
  SMqTopicObj *topic = NULL;
  SCqTopicState *state = NULL;
  int32_t code = mndCqAcquirePair(mnode, ref->topic, &topic, &state);
  if (code != 0) return TSDB_CODE_MND_CONSUMER_NOT_READY;
  code = TSDB_CODE_TMQ_CQ_STALE_STATE;
  taosRLockLatch(&state->lock);
  SCqGroupState *groupState = mndCqViewFindGroup(state, group);
  if (!state->revoked && state->instanceId == ref->instanceId && topic->instanceId == ref->instanceId &&
      groupState != NULL && groupState->active && groupState->consumerId != 0 &&
      groupState->ownerEpoch == ref->ownerEpoch && topic->cqDefinition != NULL) {
    memset(result, 0, sizeof(*result));
    tstrncpy(result->topic, ref->topic, sizeof(result->topic));
    result->instanceId = ref->instanceId;
    result->ownerEpoch = ref->ownerEpoch;
    result->hasSaved = groupState->hasSaved;
    result->savedOffset = groupState->savedOffset;
    result->precision = topic->cqDefinition->precision;
    result->stateVersion = state->stateVersion;
    code = 0;
  }
  taosRUnLockLatch(&state->lock);
  mndReleaseTopic(mnode, topic);
  sdbRelease(mnode->pSdb, state);
  return code;
}

int32_t mndCqBuildEffectiveView(SMnode *mnode, int64_t consumerId, SCqEffectiveView **view) {
  if (mnode == NULL || view == NULL || consumerId == 0) return TSDB_CODE_INVALID_PARA;
  *view = NULL;
  SCqConsumerIdentity *identity = sdbAcquire(mnode->pSdb, SDB_CQ_CONSUMER_IDENTITY, &consumerId);
  if (identity == NULL) {
    int32_t retained = mndCqHasRetainedConsumerOp(mnode, consumerId);
    mError("CQ effective view missing identity, consumer:%" PRId64 ", retained:%d", consumerId, retained);
    if (retained < 0) return retained;
    return retained > 0 ? TSDB_CODE_MND_CONSUMER_NOT_READY : TSDB_CODE_MND_CONSUMER_NOT_EXIST;
  }
  if (identity->retired) {
    mError("CQ effective view rejected retired identity, consumer:%" PRId64, consumerId);
    sdbRelease(mnode->pSdb, identity);
    return TSDB_CODE_TMQ_CONSUMER_CLOSED;
  }
  SMqConsumerObj *consumer = NULL;
  int32_t code = mndAcquireConsumer(mnode, consumerId, &consumer);
  if (code != 0) {
    mError("CQ effective view missing consumer:%" PRId64 ", code:%s", consumerId, tstrerror(code));
    sdbRelease(mnode->pSdb, identity);
    return TSDB_CODE_MND_CONSUMER_NOT_READY;
  }
  taosRLockLatch(&consumer->lock);
  int64_t opId = consumer->cqLatestOpId;
  int32_t stage = consumer->cqLatestStage;
  int64_t requestSeq = consumer->cqLatestRequestSeq;
  char cgroup[TSDB_CGROUP_LEN] = {0};
  tstrncpy(cgroup, consumer->cgroup, sizeof(cgroup));
  taosRUnLockLatch(&consumer->lock);
  if (strcmp(cgroup, identity->cgroup) != 0 || !mndCqStageValid(stage)) {
    mError("CQ effective view invalid consumer state, consumer:%" PRId64 ", identity group:%s, "
           "consumer group:%s, stage:%d",
           consumerId, identity->cgroup, cgroup, stage);
    code = TSDB_CODE_MND_CONSUMER_NOT_READY;
    goto _exit;
  }
  SCqSubscribeOp *op = sdbAcquire(mnode->pSdb, SDB_CQ_SUBSCRIBE_OP, &opId);
  if (op == NULL || op->consumerId != consumerId || op->accountId != identity->accountId ||
      strcmp(op->user, identity->user) != 0 || strcmp(op->cgroup, cgroup) != 0 || op->stage != stage ||
      op->requestSeq != requestSeq) {
    mError("CQ effective view operation mismatch, consumer:%" PRId64 ", op:%" PRId64
           ", consumer stage:%d, requestSeq:%" PRId64 ", op present:%d, op stage:%d, op seq:%" PRId64,
           consumerId, opId, stage, requestSeq, op != NULL, op == NULL ? 0 : op->stage,
           op == NULL ? 0 : op->requestSeq);
    if (op != NULL) sdbRelease(mnode->pSdb, op);
    code = TSDB_CODE_MND_CONSUMER_NOT_READY;
    goto _exit;
  }
  const SArray *selected = stage == CQ_SUB_OP_ACTIVE ? op->newTopics : op->oldTopics;
  SCqEffectiveView *result = taosMemoryCalloc(1, sizeof(*result));
  if (result == NULL) {
    sdbRelease(mnode->pSdb, op);
    code = TSDB_CODE_OUT_OF_MEMORY;
    goto _exit;
  }
  result->consumerId = consumerId;
  result->accountId = identity->accountId;
  tstrncpy(result->user, identity->user, sizeof(result->user));
  tstrncpy(result->cgroup, identity->cgroup, sizeof(result->cgroup));
  result->stage = stage;
  result->opId = opId;
  result->requestSeq = requestSeq;
  result->topics = taosArrayInit(taosArrayGetSize(selected), sizeof(SCqEffectiveTopic));
  if (result->topics == NULL) {
    sdbRelease(mnode->pSdb, op);
    mndCqFreeEffectiveView(result);
    code = TSDB_CODE_OUT_OF_MEMORY;
    goto _exit;
  }
  code = 0;
  for (int32_t i = 0; i < taosArrayGetSize(selected); ++i) {
    const SCqTopicInstanceRef *ref = taosArrayGet(selected, i);
    if (ref->topicType == CQ_SUB_TOPIC_ORDINARY) continue;
    if (ref->topicType != CQ_SUB_TOPIC_CQ) {
      code = TSDB_CODE_INVALID_MSG;
      break;
    }
    SCqEffectiveTopic effective = {0};
    code = mndCqBuildEffectiveTopic(mnode, ref, cgroup, &effective);
    if (code != 0) break;
    if (taosArrayPush(result->topics, &effective) == NULL) {
      code = TSDB_CODE_OUT_OF_MEMORY;
      break;
    }
  }
  sdbRelease(mnode->pSdb, op);
  if (code != 0) {
    mndCqFreeEffectiveView(result);
    goto _exit;
  }
  *view = result;
_exit:
  mndReleaseConsumer(mnode, consumer);
  sdbRelease(mnode->pSdb, identity);
  return code;
}

void mndCqFreeEffectiveView(SCqEffectiveView *view) {
  if (view == NULL) return;
  taosArrayDestroy(view->topics);
  taosMemoryFree(view);
}
