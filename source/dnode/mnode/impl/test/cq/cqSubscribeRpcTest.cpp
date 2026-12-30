/*
 * Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 */

#include <thread>

#include "sut.h"
#include "stub.h"
#include "tcq.h"
#include "mndConsumer.h"
#include "mndCq.h"
#include "mndTopic.h"
#include "cqSubscribeRecovery.h"

#include <atomic>
#include <string>
#include <vector>

#ifdef CQ_TEST_TOPIC_CAPTURE
static std::atomic<SMnode *> subscribeTestMnode{nullptr};
static constexpr int64_t firstBatchOpId = INT64_MAX - 100;
static constexpr int32_t batchOpCount = 17;
static std::atomic<int32_t> firstExpiryBatch{0};
static std::atomic<bool> observeExpiryBatch{false};
extern "C" int32_t mndInitCq(SMnode *mnode);
extern "C" void mndDoTimerCheckStatus(SMnode *mnode, int64_t ms);

static int32_t countAbortedBatchOps(SMnode *mnode) {
  int32_t aborted = 0;
  for (int64_t opId = firstBatchOpId; opId < firstBatchOpId + batchOpCount; ++opId) {
    auto *op = static_cast<SCqSubscribeOp *>(sdbAcquire(mnode->pSdb, SDB_CQ_SUBSCRIBE_OP, &opId));
    if (op == nullptr) continue;
    sdbReadLock(mnode->pSdb, SDB_CQ_SUBSCRIBE_OP);
    aborted += op->stage == CQ_SUB_OP_ABORT;
    sdbUnLock(mnode->pSdb, SDB_CQ_SUBSCRIBE_OP);
    sdbRelease(mnode->pSdb, op);
  }
  return aborted;
}

static int32_t observeExpiryTimer(SRpcMsg *request) {
  int32_t code = mndProcessCqExpireTimer(request);
  if (observeExpiryBatch.load() && firstExpiryBatch.load() == 0) {
    firstExpiryBatch.store(countAbortedBatchOps(static_cast<SMnode *>(request->info.node)));
  }
  return code;
}

static Stub subscribeTestStub;
// cpp-stub patches the entry at run time, so the fixture works on every platform instead of
// depending on the Linux only --wrap link option.
static int32_t subscribeTestCaptureMndInit(SMnode *mnode) {
  subscribeTestStub.reset(mndInitCq);
  int32_t code = mndInitCq(mnode);
  subscribeTestStub.set(mndInitCq, subscribeTestCaptureMndInit);
  if (code == 0) {
    mndSetMsgHandle(mnode, TDMT_MND_CQ_EXPIRE_TIMER, observeExpiryTimer);
    subscribeTestMnode.store(mnode);
  }
  return code;
}
#endif

class CqSubscribeRpcTest : public testing::Test {
 protected:
  static Testbase server;
  static void SetUpTestSuite() {
#ifdef CQ_TEST_TOPIC_CAPTURE
    subscribeTestStub.set(mndInitCq, subscribeTestCaptureMndInit);
#endif
    server.RetainDataOnSuccess();
    server.Init(TD_TMP_DIR_PATH "mnode_test_cq_subscribe_rpc", 9143);
    tmqMaxTopicNum = TMAX(tmqMaxTopicNum, 128);
  }
  static void TearDownTestSuite() {
    writeRecoveryFixture();
    server.Cleanup();
  }

  static int32_t resultCode(SRpcMsg *response) {
    if (response == nullptr) return -1;
    int32_t code = response->code;
    rpcFreeCont(response->pCont);
    response->pCont = nullptr;
    return code;
  }

  template <typename Request, typename Serializer>
  static SRpcMsg *send(tmsg_t type, Request *request, Serializer serializer, TestClient *client = nullptr) {
    int32_t size = serializer(nullptr, 0, request);
    EXPECT_GT(size, 0);
    if (size <= 0) return nullptr;
    void *payload = rpcMallocCont(size);
    EXPECT_NE(payload, nullptr);
    if (payload == nullptr) return nullptr;
    EXPECT_EQ(serializer(payload, size, request), size);
    if (client == nullptr) return server.SendReq(type, payload, size);
    SRpcMsg message{};
    message.msgType = type;
    message.pCont = payload;
    message.contLen = size;
    return client->SendReq(&message);
  }

  static SCqCreateReq createRequest(const char *topic) {
    SCqCreateReq request{};
    request.protocolVersion = CQ_PROTOCOL_VERSION;
    tstrncpy(request.topic, topic, sizeof(request.topic));
    cqInitDefinition(&request.definition);
    request.definition.precision = TSDB_TIME_PRECISION_MILLI;
    request.definition.start = 1;
    request.definition.intervalValue = 60;
    request.definition.intervalUnit = 's';
    tstrncpy(request.definition.timezoneName, "UTC", sizeof(request.definition.timezoneName));
    tstrncpy(request.definition.charset, "UTF-8", sizeof(request.definition.charset));
    request.definition.querySql = const_cast<char *>("SELECT 1");
    request.auditSql = const_cast<char *>(
        "CREATE TOPIC cq_sub OPTIONS(type('cq'),start(1),interval(60s),delay(0)) AS SELECT 1");
    return request;
  }

  static int64_t createTopicFromRequest(SCqCreateReq *request) {
    EXPECT_EQ(resultCode(send(TDMT_MND_CQ_CREATE, request, tSerializeSCqCreateReq)), 0);

    SCqGetDefinitionReq query{};
    query.protocolVersion = CQ_PROTOCOL_VERSION;
    query.purpose = CQ_DEFINITION_FOR_MANAGEMENT;
    tstrncpy(query.topic, request->topic, sizeof(query.topic));
    auto *response = send(TDMT_MND_CQ_GET_DEFINITION, &query, tSerializeSCqGetDefinitionReq);
    EXPECT_NE(response, nullptr);
    if (response == nullptr || response->code != 0) return 0;
    SCqGetDefinitionRsp definition{};
    EXPECT_EQ(tDeserializeSCqGetDefinitionRsp(response->pCont, response->contLen, &definition), 0);
    int64_t instanceId = definition.instanceId;
    tFreeSCqGetDefinitionRsp(&definition);
    EXPECT_EQ(resultCode(response), 0);
    return instanceId;
  }

  static int64_t createTopic(const char *name) {
    auto request = createRequest(name);
    return createTopicFromRequest(&request);
  }

  static int64_t createTopicWithEnd(const char *name, int64_t end) {
    auto request = createRequest(name);
    request.definition.hasEnd = true;
    request.definition.end = end;
    return createTopicFromRequest(&request);
  }

  static int32_t dropTopic(const char *name) {
    SMDropTopicReq request{};
    tstrncpy(request.name, name, sizeof(request.name));
    request.force = 1;
    return resultCode(send(TDMT_MND_TMQ_DROP_TOPIC, &request, tSerializeSMDropTopicReq));
  }

  static bool createUser(const char *name, const char *password) {
    SCreateUserReq request{};
    tstrncpy(request.user, name, sizeof(request.user));
    tstrncpy(request.pass, password, sizeof(request.pass));
    request.passLen = strlen(request.pass);
    request.isComplexPass = 1;
    request.isSimplePass = 1;
    request.enable = 1;
    return resultCode(send(TDMT_MND_CREATE_USER, &request, tSerializeSCreateUserReq)) == 0;
  }

  static int32_t insertOrdinaryTopic(const char *name, int64_t uid) {
#ifdef CQ_TEST_TOPIC_CAPTURE
    SMnode *mnode = subscribeTestMnode.load();
    if (mnode == nullptr) return TSDB_CODE_INVALID_PARA;
    SMqTopicObj topic{};
    tstrncpy(topic.name, name, sizeof(topic.name));
    tstrncpy(topic.createUser, "root", sizeof(topic.createUser));
    topic.uid = uid;
    topic.ownerId = 1;
    topic.version = 1;
    topic.subType = TOPIC_SUB_TYPE__DB;
    topic.sql = taosStrdup("SELECT 1");
    if (topic.sql == nullptr) return TSDB_CODE_OUT_OF_MEMORY;
    topic.sqlLen = strlen(topic.sql) + 1;
    SSdbRaw *raw = mndTopicActionEncode(&topic);
    taosMemoryFree(topic.sql);
    if (raw == nullptr) return terrno;
    EXPECT_EQ(sdbSetRawStatus(raw, SDB_STATUS_READY), 0);
    taosThreadMutexLock(&mnode->pSdb->filelock);
    int32_t code = sdbWriteWithoutFree(mnode->pSdb, raw);
    taosThreadMutexUnlock(&mnode->pSdb->filelock);
    return code;
#else
    (void)name;
    (void)uid;
    return TSDB_CODE_OPS_NOT_SUPPORT;
#endif
  }

  static int32_t insertOrdinaryConsumer(int64_t consumerId, const char *cgroup, const char *user,
                                        int32_t accountId = 1) {
#ifdef CQ_TEST_TOPIC_CAPTURE
    SMnode *mnode = subscribeTestMnode.load();
    if (mnode == nullptr) return TSDB_CODE_INVALID_PARA;
    SCMSubscribeReq subscribe{};
    subscribe.consumerId = consumerId;
    tstrncpy(subscribe.cgroup, cgroup, sizeof(subscribe.cgroup));
    tstrncpy(subscribe.user, user, sizeof(subscribe.user));
    subscribe.sessionTimeoutMs = 10000;
    subscribe.maxPollIntervalMs = 20000;
    subscribe.topicNames = taosArrayInit(0, sizeof(void *));
    if (subscribe.topicNames == nullptr) return TSDB_CODE_OUT_OF_MEMORY;
    SMqConsumerObj *consumer = nullptr;
    int32_t code =
        tNewSMqConsumerObj(consumerId, subscribe.cgroup, CONSUMER_INSERT_SUB, nullptr, &subscribe, &consumer);
    taosArrayDestroy(subscribe.topicNames);
    if (code != 0) return code;
    consumer->accountId = accountId;
    SSdbRaw *raw = mndConsumerActionEncode(consumer);
    tDeleteSMqConsumerObj(consumer);
    if (raw == nullptr) return terrno;
    EXPECT_EQ(sdbSetRawStatus(raw, SDB_STATUS_READY), 0);
    taosThreadMutexLock(&mnode->pSdb->filelock);
    code = sdbWriteWithoutFree(mnode->pSdb, raw);
    taosThreadMutexUnlock(&mnode->pSdb->filelock);
    return code;
#else
    (void)consumerId;
    (void)cgroup;
    (void)user;
    return TSDB_CODE_OPS_NOT_SUPPORT;
#endif
  }

  static bool captureConsumerClear(int64_t consumerId, SMqConsumerClearMsg *clear) {
#ifdef CQ_TEST_TOPIC_CAPTURE
    SMnode *mnode = subscribeTestMnode.load();
    if (mnode == nullptr || clear == nullptr) return false;
    SMqConsumerObj *consumer = nullptr;
    if (mndAcquireConsumer(mnode, consumerId, &consumer) != 0) return false;
    taosRLockLatch(&consumer->lock);
    memset(clear, 0, sizeof(*clear));
    clear->consumerId = consumer->consumerId;
    clear->expectedCreateTime = consumer->createTime;
    clear->expectedSubscribeTime = consumer->subscribeTime;
    clear->expectedStatus = consumer->status;
    clear->expectedEpoch = consumer->epoch;
    clear->expectedHbStatus = atomic_load_32(&consumer->hbStatus);
    clear->expectedPollStatus = atomic_load_32(&consumer->pollStatus);
    clear->expectedCurrentTopicCount = taosArrayGetSize(consumer->currentTopics);
    clear->expectedCurrentTopicsHash = mndConsumerTopicsHash(consumer->currentTopics);
    clear->expectedCqOpHighWater = consumer->cqOpHighWater;
    clear->expectedCqLatestOpId = consumer->cqLatestOpId;
    clear->expectedCqLatestRequestSeq = consumer->cqLatestRequestSeq;
    clear->expectedCqLastPublishedOpId = consumer->cqLastPublishedOpId;
    clear->expectedCqLastPublishedSeq = consumer->cqLastPublishedSeq;
    clear->expectedCqLatestStage = consumer->cqLatestStage;
    taosRUnLockLatch(&consumer->lock);
    mndReleaseConsumer(mnode, consumer);
    return true;
#else
    (void)consumerId;
    (void)clear;
    return false;
#endif
  }

  static void appendRecoveryRecord(std::vector<uint8_t> &bytes, int32_t type, int32_t expectedCode,
                                   int32_t expectedStage, int64_t opId, const void *payload,
                                   uint32_t payloadLength) {
    SCqSubscribeRecoveryRecord record = {};
    record.type = type;
    record.expectedCode = expectedCode;
    record.expectedStage = expectedStage;
    record.opId = opId;
    record.payloadLength = payloadLength;
    const auto *recordBytes = reinterpret_cast<const uint8_t *>(&record);
    bytes.insert(bytes.end(), recordBytes, recordBytes + sizeof(record));
    const auto *payloadBytes = reinterpret_cast<const uint8_t *>(payload);
    bytes.insert(bytes.end(), payloadBytes, payloadBytes + payloadLength);
  }

  static bool serializeRequest(int32_t type, const void *request, int32_t (*serializer)(void *, int32_t, const void *),
                               std::vector<uint8_t> &payload) {
    int32_t length = serializer(nullptr, 0, request);
    if (length <= 0) return false;
    payload.resize(length);
    return serializer(payload.data(), length, request) == length;
  }

  static void writeRecoveryFixture() {
#ifdef CQ_TEST_TOPIC_CAPTURE
    static const int64_t pendingConsumerId = 0xc734;
    static const int64_t activeConsumerId = 0xc834;
    static const int64_t gapConsumerId = 0xc934;
    int64_t recoveryInstance = createTopic("1.cq_recovery_ops");
    if (recoveryInstance <= 0) return;

    std::vector<uint8_t> bytes;
    uint32_t magic = CQ_SUBSCRIBE_RECOVERY_MAGIC;
    uint32_t version = CQ_SUBSCRIBE_RECOVERY_VERSION;
    uint32_t count = 4;
    const auto *header = reinterpret_cast<const uint8_t *>(&magic);
    bytes.insert(bytes.end(), header, header + sizeof(magic));
    header = reinterpret_cast<const uint8_t *>(&version);
    bytes.insert(bytes.end(), header, header + sizeof(version));
    header = reinterpret_cast<const uint8_t *>(&count);
    bytes.insert(bytes.end(), header, header + sizeof(count));

    auto prepareTopic = [](const char *name, int64_t instanceId) {
      SArray *topics = taosArrayInit(1, sizeof(SCqSubscribeTopic));
      if (topics == nullptr) return static_cast<SArray *>(nullptr);
      SCqSubscribeTopic topic{};
      tstrncpy(topic.topic, name, sizeof(topic.topic));
      topic.instanceId = instanceId;
      if (taosArrayPush(topics, &topic) == nullptr) {
        taosArrayDestroy(topics);
        return static_cast<SArray *>(nullptr);
      }
      return topics;
    };

    SCqSubscribePrepareReq pending{};
    pending.protocolVersion = CQ_PROTOCOL_VERSION;
    pending.consumerId = pendingConsumerId;
    tstrncpy(pending.cgroup, "recovery_pending_group", sizeof(pending.cgroup));
    pending.requestSeq = 51;
    pending.newSetVersion = 1;
    pending.expiresAtMs = taosGetTimestampMs() + 60000;
    pending.sessionTimeoutMs = 10000;
    pending.maxPollIntervalMs = 20000;
    pending.topics = prepareTopic("1.cq_recovery_ops", recoveryInstance);
    if (pending.topics == nullptr) return;
    auto *response = send(TDMT_MND_CQ_SUBSCRIBE_PREPARE, &pending, tSerializeSCqSubscribePrepareReq);
    if (response == nullptr || response->code != 0) {
      taosArrayDestroy(pending.topics);
      return;
    }
    SCqSubscribePrepareRsp pendingRsp{};
    if (tDeserializeSCqSubscribePrepareRsp(response->pCont, response->contLen, &pendingRsp) != 0) {
      taosArrayDestroy(pending.topics);
      resultCode(response);
      return;
    }
    std::vector<uint8_t> pendingPayload;
    if (!serializeRequest(TDMT_MND_CQ_SUBSCRIBE_PREPARE, &pending,
                          reinterpret_cast<int32_t (*)(void *, int32_t, const void *)>(tSerializeSCqSubscribePrepareReq),
                          pendingPayload)) {
      tFreeSCqSubscribePrepareRsp(&pendingRsp);
      taosArrayDestroy(pending.topics);
      resultCode(response);
      return;
    }
    appendRecoveryRecord(bytes, TDMT_MND_CQ_SUBSCRIBE_PREPARE, 0, CQ_SUB_OP_PENDING, pendingRsp.opId,
                         pendingPayload.data(), pendingPayload.size());
    tFreeSCqSubscribePrepareRsp(&pendingRsp);
    taosArrayDestroy(pending.topics);
    resultCode(response);

    SCqSubscribePrepareReq active{};
    active.protocolVersion = CQ_PROTOCOL_VERSION;
    active.consumerId = activeConsumerId;
    tstrncpy(active.cgroup, "recovery_active_group", sizeof(active.cgroup));
    active.requestSeq = 52;
    active.newSetVersion = 1;
    active.expiresAtMs = taosGetTimestampMs() + 60000;
    active.sessionTimeoutMs = 10000;
    active.maxPollIntervalMs = 20000;
    active.topics = prepareTopic("1.cq_recovery_ops", recoveryInstance);
    if (active.topics == nullptr) return;
    response = send(TDMT_MND_CQ_SUBSCRIBE_PREPARE, &active, tSerializeSCqSubscribePrepareReq);
    if (response == nullptr || response->code != 0) {
      taosArrayDestroy(active.topics);
      return;
    }
    SCqSubscribePrepareRsp activePrepared{};
    if (tDeserializeSCqSubscribePrepareRsp(response->pCont, response->contLen, &activePrepared) != 0) {
      taosArrayDestroy(active.topics);
      resultCode(response);
      return;
    }
    resultCode(response);
    SCqSubscribeConfirmReq confirm{};
    confirm.protocolVersion = CQ_PROTOCOL_VERSION;
    confirm.consumerId = activeConsumerId;
    confirm.requestSeq = active.requestSeq;
    confirm.opId = activePrepared.opId;
    response = send(TDMT_MND_CQ_SUBSCRIBE_CONFIRM, &confirm, tSerializeSCqSubscribeConfirmReq);
    if (response == nullptr || response->code != 0) {
      tFreeSCqSubscribePrepareRsp(&activePrepared);
      taosArrayDestroy(active.topics);
      return;
    }
    resultCode(response);
    std::vector<uint8_t> confirmPayload;
    if (serializeRequest(TDMT_MND_CQ_SUBSCRIBE_CONFIRM, &confirm,
                         reinterpret_cast<int32_t (*)(void *, int32_t, const void *)>(tSerializeSCqSubscribeConfirmReq),
                         confirmPayload)) {
      appendRecoveryRecord(bytes, TDMT_MND_CQ_SUBSCRIBE_CONFIRM, 0, CQ_SUB_OP_ACTIVE,
                           activePrepared.opId, confirmPayload.data(), confirmPayload.size());
    }
    SCqSubscribeStatusReq status{};
    status.protocolVersion = CQ_PROTOCOL_VERSION;
    status.consumerId = activeConsumerId;
    status.requestSeq = active.requestSeq;
    status.opId = activePrepared.opId;
    std::vector<uint8_t> statusPayload;
    if (serializeRequest(TDMT_MND_CQ_SUBSCRIBE_STATUS, &status,
                         reinterpret_cast<int32_t (*)(void *, int32_t, const void *)>(tSerializeSCqSubscribeStatusReq),
                         statusPayload)) {
      appendRecoveryRecord(bytes, TDMT_MND_CQ_SUBSCRIBE_STATUS, 0, CQ_SUB_OP_ACTIVE,
                           activePrepared.opId, statusPayload.data(), statusPayload.size());
    }
    tFreeSCqSubscribePrepareRsp(&activePrepared);
    taosArrayDestroy(active.topics);

    SCqSubscribePrepareReq gap{};
    gap.protocolVersion = CQ_PROTOCOL_VERSION;
    gap.consumerId = gapConsumerId;
    tstrncpy(gap.cgroup, "recovery_gap_group", sizeof(gap.cgroup));
    gap.requestSeq = 53;
    gap.newSetVersion = 1;
    gap.expiresAtMs = taosGetTimestampMs() + 60000;
    gap.sessionTimeoutMs = 10000;
    gap.maxPollIntervalMs = 20000;
    gap.topics = prepareTopic("1.cq_recovery_ops", recoveryInstance);
    if (gap.topics == nullptr) return;
    response = send(TDMT_MND_CQ_SUBSCRIBE_PREPARE, &gap, tSerializeSCqSubscribePrepareReq);
    if (response == nullptr || response->code != 0) {
      taosArrayDestroy(gap.topics);
      return;
    }
    SCqSubscribePrepareRsp gapPrepared{};
    if (tDeserializeSCqSubscribePrepareRsp(response->pCont, response->contLen, &gapPrepared) != 0) {
      taosArrayDestroy(gap.topics);
      resultCode(response);
      return;
    }
    resultCode(response);

    SMnode *mnode = subscribeTestMnode.load();
    if (mnode != nullptr) {
      SCqConsumerIdentity *identity =
          static_cast<SCqConsumerIdentity *>(sdbAcquire(mnode->pSdb, SDB_CQ_CONSUMER_IDENTITY, &gapConsumerId));
      if (identity != nullptr) {
        SSdbRaw *identityRaw = mndCqConsumerIdentityActionEncode(identity);
        sdbRelease(mnode->pSdb, identity);
        if (identityRaw != nullptr && sdbSetRawStatus(identityRaw, SDB_STATUS_DROPPED) == 0) {
          mndCqSubscriptionTestAllowIdentityDeletion(true);
          taosThreadMutexLock(&mnode->pSdb->filelock);
          sdbWriteWithoutFree(mnode->pSdb, identityRaw);
          taosThreadMutexUnlock(&mnode->pSdb->filelock);
          mndCqSubscriptionTestAllowIdentityDeletion(false);
        }
      }
      SMqConsumerObj *consumer = nullptr;
      if (mndAcquireConsumer(mnode, gapConsumerId, &consumer) == 0) {
        SSdbRaw *consumerRaw = mndConsumerActionEncode(consumer);
        mndReleaseConsumer(mnode, consumer);
        if (consumerRaw != nullptr && sdbSetRawStatus(consumerRaw, SDB_STATUS_DROPPED) == 0) {
          taosThreadMutexLock(&mnode->pSdb->filelock);
          sdbWriteWithoutFree(mnode->pSdb, consumerRaw);
          taosThreadMutexUnlock(&mnode->pSdb->filelock);
        }
      }
    }
    gap.requestSeq = 54;
    std::vector<uint8_t> gapPayload;
    if (serializeRequest(TDMT_MND_CQ_SUBSCRIBE_PREPARE, &gap,
                         reinterpret_cast<int32_t (*)(void *, int32_t, const void *)>(tSerializeSCqSubscribePrepareReq),
                         gapPayload)) {
      appendRecoveryRecord(bytes, TDMT_MND_CQ_SUBSCRIBE_PREPARE, TSDB_CODE_MND_CONSUMER_NOT_READY,
                           -1, 0, gapPayload.data(), gapPayload.size());
    }
    tFreeSCqSubscribePrepareRsp(&gapPrepared);
    taosArrayDestroy(gap.topics);

    TdFilePtr file = taosOpenFile(CQ_SUBSCRIBE_RECOVERY_FILE,
                                  TD_FILE_CREATE | TD_FILE_TRUNC | TD_FILE_WRITE);
    if (file == nullptr) return;
    int64_t written = taosWriteFile(file, bytes.data(), bytes.size());
    taosFsyncFile(file);
    taosCloseFile(&file);
    if (written != static_cast<int64_t>(bytes.size())) {
      ADD_FAILURE() << "CQ subscribe recovery fixture write was truncated";
    }
#endif
  }
};

Testbase CqSubscribeRpcTest::server;

TEST_F(CqSubscribeRpcTest, CapabilityAdvertisesSubscriptionAndPositionOperations) {
  SCqCapabilityReq request{};
  request.protocolVersion = CQ_PROTOCOL_VERSION;
  auto *response = send(TDMT_MND_CQ_CAPABILITY, &request, tSerializeSCqCapabilityReq);
  ASSERT_NE(response, nullptr);
  ASSERT_EQ(response->code, 0);
  SCqCapabilityRsp capability{};
  ASSERT_EQ(tDeserializeSCqCapabilityRsp(response->pCont, response->contLen, &capability), 0);
  EXPECT_NE(capability.capabilities & CQ_CAPABILITY_SUBSCRIPTION_OPERATIONS, 0);
  EXPECT_NE(capability.capabilities & CQ_CAPABILITY_POSITION, 0);
  EXPECT_EQ(resultCode(response), 0);
}
TEST_F(CqSubscribeRpcTest, CodecRoundTripsPrepareConfirmStatusAbortAndPosition) {
  SArray *topics = taosArrayInit(1, sizeof(SCqSubscribeTopic));
  ASSERT_NE(topics, nullptr);
  SCqSubscribeTopic topic{};
  tstrncpy(topic.topic, "1.cq_wire", sizeof(topic.topic));
  topic.instanceId = 11;
  ASSERT_NE(taosArrayPush(topics, &topic), nullptr);

  SCqSubscribePrepareReq prepare{};
  prepare.protocolVersion = CQ_PROTOCOL_VERSION;
  prepare.consumerId = 22;
  tstrncpy(prepare.cgroup, "g1", sizeof(prepare.cgroup));
  prepare.requestSeq = 3;
  prepare.newSetVersion = 1;
  prepare.expiresAtMs = taosGetTimestampMs() + 60000;
  prepare.sessionTimeoutMs = 10000;
  prepare.maxPollIntervalMs = 20000;
  prepare.topics = topics;
  int32_t size = tSerializeSCqSubscribePrepareReq(nullptr, 0, &prepare);
  ASSERT_GT(size, 0);
  std::string buf(size, '\0');
  ASSERT_EQ(tSerializeSCqSubscribePrepareReq(const_cast<char *>(buf.data()), size, &prepare), size);
  SCqSubscribePrepareReq decoded{};
  ASSERT_EQ(tDeserializeSCqSubscribePrepareReq(const_cast<char *>(buf.data()), size, &decoded), 0);
  EXPECT_EQ(decoded.consumerId, prepare.consumerId);
  ASSERT_EQ(taosArrayGetSize(decoded.topics), 1);
  EXPECT_STREQ(((SCqSubscribeTopic *)taosArrayGet(decoded.topics, 0))->topic, "1.cq_wire");
  tFreeSCqSubscribePrepareReq(&decoded);
  taosArrayDestroy(topics);

  SCqSubscribeConfirmReq confirm{};
  confirm.protocolVersion = CQ_PROTOCOL_VERSION;
  confirm.consumerId = 22;
  confirm.opId = 33;
  confirm.requestSeq = 3;
  size = tSerializeSCqSubscribeConfirmReq(nullptr, 0, &confirm);
  ASSERT_GT(size, 0);
  buf.assign(size, '\0');
  ASSERT_EQ(tSerializeSCqSubscribeConfirmReq(const_cast<char *>(buf.data()), size, &confirm), size);
  SCqSubscribeConfirmReq confirmOut{};
  ASSERT_EQ(tDeserializeSCqSubscribeConfirmReq(const_cast<char *>(buf.data()), size, &confirmOut), 0);
  EXPECT_EQ(confirmOut.opId, confirm.opId);

  SCqPositionRsp position{};
  position.protocolVersion = CQ_PROTOCOL_VERSION;
  position.consumerId = 22;
  position.requestSeq = 3;
  position.initSeq = 1;
  tstrncpy(position.topic, "1.cq_wire", sizeof(position.topic));
  position.instanceId = 11;
  tstrncpy(position.cgroup, "g1", sizeof(position.cgroup));
  position.ownerEpoch = 1;
  position.purpose = CQ_POSITION_FOR_INITIALIZE;
  position.precision = TSDB_TIME_PRECISION_MILLI;
  position.stateVersion = 1;
  size = tSerializeSCqPositionRsp(nullptr, 0, &position);
  ASSERT_GT(size, 0);
  buf.assign(size, '\0');
  ASSERT_EQ(tSerializeSCqPositionRsp(const_cast<char *>(buf.data()), size, &position), size);
  SCqPositionRsp positionOut{};
  ASSERT_EQ(tDeserializeSCqPositionRsp(const_cast<char *>(buf.data()), size, &positionOut), 0);
  EXPECT_EQ(positionOut.instanceId, position.instanceId);
  EXPECT_EQ(positionOut.purpose, CQ_POSITION_FOR_INITIALIZE);
  EXPECT_FALSE(positionOut.hasSaved);
}

TEST_F(CqSubscribeRpcTest, PrepareConfirmStatusAndPositionUsePersistentOperation) {
  int64_t instanceId = createTopic("1.cq_sub");
  ASSERT_GT(instanceId, 0);

  SArray *topics = taosArrayInit(1, sizeof(SCqSubscribeTopic));
  ASSERT_NE(topics, nullptr);
  SCqSubscribeTopic topic{};
  tstrncpy(topic.topic, "1.cq_sub", sizeof(topic.topic));
  topic.instanceId = instanceId;
  ASSERT_NE(taosArrayPush(topics, &topic), nullptr);

  SCqSubscribePrepareReq prepare{};
  prepare.protocolVersion = CQ_PROTOCOL_VERSION;
  prepare.consumerId = 0x1234;
  tstrncpy(prepare.cgroup, "group1", sizeof(prepare.cgroup));
  prepare.requestSeq = 7;
  prepare.newSetVersion = 1;
  prepare.expiresAtMs = taosGetTimestampMs() + 60000;
  prepare.sessionTimeoutMs = 10000;
  prepare.maxPollIntervalMs = 20000;
  prepare.topics = topics;
  auto *response = send(TDMT_MND_CQ_SUBSCRIBE_PREPARE, &prepare, tSerializeSCqSubscribePrepareReq);
  ASSERT_NE(response, nullptr);
  ASSERT_EQ(response->code, 0) << tstrerror(response->code);
  SCqSubscribePrepareRsp prepared{};
  ASSERT_EQ(tDeserializeSCqSubscribePrepareRsp(response->pCont, response->contLen, &prepared), 0);
  ASSERT_GT(prepared.opId, 0);
  ASSERT_EQ(taosArrayGetSize(prepared.topics), 1);
  auto *reserved = (SCqSubscribeTopic *)taosArrayGet(prepared.topics, 0);
  ASSERT_GT(reserved->ownerEpoch, 0);
  int64_t opId = prepared.opId;
  int64_t ownerEpoch = reserved->ownerEpoch;
  tFreeSCqSubscribePrepareRsp(&prepared);
  EXPECT_EQ(resultCode(response), 0);
  taosArrayDestroy(topics);

  SCqSubscribeConfirmReq confirm{};
  confirm.protocolVersion = CQ_PROTOCOL_VERSION;
  confirm.consumerId = prepare.consumerId;
  confirm.opId = opId;
  confirm.requestSeq = prepare.requestSeq;
  response = send(TDMT_MND_CQ_SUBSCRIBE_CONFIRM, &confirm, tSerializeSCqSubscribeConfirmReq);
  ASSERT_NE(response, nullptr);
  ASSERT_EQ(response->code, 0) << tstrerror(response->code);
  SCqSubscribeConfirmRsp confirmed{};
  ASSERT_EQ(tDeserializeSCqSubscribeConfirmRsp(response->pCont, response->contLen, &confirmed), 0);
  EXPECT_EQ(confirmed.stage, CQ_SUB_OP_ACTIVE);
  EXPECT_EQ(resultCode(response), 0);

  SCqSubscribeStatusReq status{};
  status.protocolVersion = CQ_PROTOCOL_VERSION;
  status.consumerId = prepare.consumerId;
  status.requestSeq = prepare.requestSeq;
  status.opId = opId;
  response = send(TDMT_MND_CQ_SUBSCRIBE_STATUS, &status, tSerializeSCqSubscribeStatusReq);
  ASSERT_NE(response, nullptr);
  ASSERT_EQ(response->code, 0);
  SCqSubscribeStatusRsp statusRsp{};
  ASSERT_EQ(tDeserializeSCqSubscribeStatusRsp(response->pCont, response->contLen, &statusRsp), 0);
  EXPECT_EQ(statusRsp.stage, CQ_SUB_OP_ACTIVE);
  EXPECT_EQ(statusRsp.opId, opId);
  EXPECT_EQ(resultCode(response), 0);

  SCqPositionReq position{};
  position.protocolVersion = CQ_PROTOCOL_VERSION;
  position.consumerId = prepare.consumerId;
  position.requestSeq = prepare.requestSeq;
  position.initSeq = 1;
  position.instanceId = instanceId;
  position.ownerEpoch = ownerEpoch;
  position.purpose = CQ_POSITION_FOR_INITIALIZE;
  tstrncpy(position.cgroup, prepare.cgroup, sizeof(position.cgroup));
  tstrncpy(position.topic, "1.cq_sub", sizeof(position.topic));
  response = send(TDMT_MND_CQ_POSITION, &position, tSerializeSCqPositionReq);
  ASSERT_NE(response, nullptr);
  ASSERT_EQ(response->code, 0) << tstrerror(response->code);
  SCqPositionRsp positionRsp{};
  ASSERT_EQ(tDeserializeSCqPositionRsp(response->pCont, response->contLen, &positionRsp), 0);
  EXPECT_EQ(positionRsp.consumerId, prepare.consumerId);
  EXPECT_EQ(positionRsp.instanceId, instanceId);
  EXPECT_EQ(positionRsp.ownerEpoch, ownerEpoch);
  EXPECT_EQ(positionRsp.purpose, CQ_POSITION_FOR_INITIALIZE);
  EXPECT_FALSE(positionRsp.hasSaved);
  EXPECT_EQ(positionRsp.precision, TSDB_TIME_PRECISION_MILLI);
  EXPECT_EQ(resultCode(response), 0);
}

TEST_F(CqSubscribeRpcTest, ForceDropActiveTopicRetiresConsumer) {
  const char *topicName = "1.cq_force_drop";
  int64_t instanceId = createTopic(topicName);
  ASSERT_GT(instanceId, 0);

  SArray *topics = taosArrayInit(1, sizeof(SCqSubscribeTopic));
  ASSERT_NE(topics, nullptr);
  SCqSubscribeTopic topic{};
  tstrncpy(topic.topic, topicName, sizeof(topic.topic));
  topic.instanceId = instanceId;
  ASSERT_NE(taosArrayPush(topics, &topic), nullptr);

  SCqSubscribePrepareReq prepare{};
  prepare.protocolVersion = CQ_PROTOCOL_VERSION;
  prepare.consumerId = 0x1236;
  tstrncpy(prepare.cgroup, "force_drop_group", sizeof(prepare.cgroup));
  prepare.requestSeq = 13;
  prepare.newSetVersion = 1;
  prepare.expiresAtMs = taosGetTimestampMs() + 60000;
  prepare.sessionTimeoutMs = 10000;
  prepare.maxPollIntervalMs = 20000;
  prepare.topics = topics;
  auto *response = send(TDMT_MND_CQ_SUBSCRIBE_PREPARE, &prepare, tSerializeSCqSubscribePrepareReq);
  ASSERT_NE(response, nullptr);
  ASSERT_EQ(response->code, 0) << tstrerror(response->code);
  SCqSubscribePrepareRsp prepared{};
  ASSERT_EQ(tDeserializeSCqSubscribePrepareRsp(response->pCont, response->contLen, &prepared), 0);
  int64_t opId = prepared.opId;
  tFreeSCqSubscribePrepareRsp(&prepared);
  EXPECT_EQ(resultCode(response), 0);
  taosArrayDestroy(topics);

  SCqSubscribeConfirmReq confirm{};
  confirm.protocolVersion = CQ_PROTOCOL_VERSION;
  confirm.consumerId = prepare.consumerId;
  confirm.opId = opId;
  confirm.requestSeq = prepare.requestSeq;
  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_SUBSCRIBE_CONFIRM, &confirm, tSerializeSCqSubscribeConfirmReq)), 0);

  EXPECT_EQ(dropTopic(topicName), 0);

  SCqSubscribeStatusReq status{};
  status.protocolVersion = CQ_PROTOCOL_VERSION;
  status.consumerId = prepare.consumerId;
  status.requestSeq = prepare.requestSeq;
  status.opId = opId;
  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_SUBSCRIBE_STATUS, &status, tSerializeSCqSubscribeStatusReq)),
            TSDB_CODE_TMQ_CONSUMER_CLOSED);
#if defined(CQ_TEST_TOPIC_CAPTURE)
  SMnode *mnode = subscribeTestMnode.load();
  ASSERT_NE(mnode, nullptr);
  void *consumer = sdbAcquire(mnode->pSdb, SDB_CONSUMER, &prepare.consumerId);
  EXPECT_EQ(consumer, nullptr);
  if (consumer != nullptr) sdbRelease(mnode->pSdb, consumer);
#endif
}

TEST_F(CqSubscribeRpcTest, AbortTerminatesPendingWithoutPublishingOwnership) {
  int64_t instanceId = createTopic("1.cq_abort");
  ASSERT_GT(instanceId, 0);
  SArray *topics = taosArrayInit(1, sizeof(SCqSubscribeTopic));
  ASSERT_NE(topics, nullptr);
  SCqSubscribeTopic topic{};
  tstrncpy(topic.topic, "1.cq_abort", sizeof(topic.topic));
  topic.instanceId = instanceId;
  ASSERT_NE(taosArrayPush(topics, &topic), nullptr);

  SCqSubscribePrepareReq prepare{};
  prepare.protocolVersion = CQ_PROTOCOL_VERSION;
  prepare.consumerId = 0x2234;
  tstrncpy(prepare.cgroup, "group_abort", sizeof(prepare.cgroup));
  prepare.requestSeq = 9;
  prepare.newSetVersion = 1;
  prepare.expiresAtMs = taosGetTimestampMs() + 60000;
  prepare.sessionTimeoutMs = 10000;
  prepare.maxPollIntervalMs = 20000;
  prepare.topics = topics;
  auto *response = send(TDMT_MND_CQ_SUBSCRIBE_PREPARE, &prepare, tSerializeSCqSubscribePrepareReq);
  ASSERT_NE(response, nullptr);
  ASSERT_EQ(response->code, 0) << tstrerror(response->code);
  SCqSubscribePrepareRsp prepared{};
  ASSERT_EQ(tDeserializeSCqSubscribePrepareRsp(response->pCont, response->contLen, &prepared), 0);
  int64_t opId = prepared.opId;
  tFreeSCqSubscribePrepareRsp(&prepared);
  ASSERT_EQ(resultCode(response), 0);
  taosArrayDestroy(topics);

  SCqSubscribeAbortReq abortReq{};
  abortReq.protocolVersion = CQ_PROTOCOL_VERSION;
  abortReq.consumerId = prepare.consumerId;
  abortReq.requestSeq = prepare.requestSeq;
  abortReq.opId = opId;
  response = send(TDMT_MND_CQ_SUBSCRIBE_ABORT, &abortReq, tSerializeSCqSubscribeAbortReq);
  ASSERT_NE(response, nullptr);
  ASSERT_EQ(response->code, 0) << tstrerror(response->code);
  SCqSubscribeAbortRsp aborted{};
  ASSERT_EQ(tDeserializeSCqSubscribeAbortRsp(response->pCont, response->contLen, &aborted), 0);
  EXPECT_EQ(aborted.stage, CQ_SUB_OP_ABORT);
  EXPECT_EQ(resultCode(response), 0);

  SCqSubscribeStatusReq status{};
  status.protocolVersion = CQ_PROTOCOL_VERSION;
  status.consumerId = prepare.consumerId;
  status.requestSeq = prepare.requestSeq;
  status.opId = opId;
  response = send(TDMT_MND_CQ_SUBSCRIBE_STATUS, &status, tSerializeSCqSubscribeStatusReq);
  ASSERT_NE(response, nullptr);
  ASSERT_EQ(response->code, 0);
  SCqSubscribeStatusRsp statusRsp{};
  ASSERT_EQ(tDeserializeSCqSubscribeStatusRsp(response->pCont, response->contLen, &statusRsp), 0);
  EXPECT_EQ(statusRsp.stage, CQ_SUB_OP_ABORT);
  EXPECT_EQ(resultCode(response), 0);
}

TEST_F(CqSubscribeRpcTest, PositionRejectsOtherUsersAndMismatchedBinding) {
  int64_t instanceId = createTopic("1.cq_position_auth");
  ASSERT_GT(instanceId, 0);

  SArray *topics = taosArrayInit(1, sizeof(SCqSubscribeTopic));
  ASSERT_NE(topics, nullptr);
  SCqSubscribeTopic topic{};
  tstrncpy(topic.topic, "1.cq_position_auth", sizeof(topic.topic));
  topic.instanceId = instanceId;
  ASSERT_NE(taosArrayPush(topics, &topic), nullptr);

  SCqSubscribePrepareReq prepare{};
  prepare.protocolVersion = CQ_PROTOCOL_VERSION;
  prepare.consumerId = 0x3334;
  tstrncpy(prepare.cgroup, "group_auth", sizeof(prepare.cgroup));
  prepare.requestSeq = 11;
  prepare.newSetVersion = 1;
  prepare.expiresAtMs = taosGetTimestampMs() + 60000;
  prepare.sessionTimeoutMs = 10000;
  prepare.maxPollIntervalMs = 20000;
  prepare.topics = topics;
  auto *response = send(TDMT_MND_CQ_SUBSCRIBE_PREPARE, &prepare, tSerializeSCqSubscribePrepareReq);
  ASSERT_NE(response, nullptr);
  ASSERT_EQ(response->code, 0);
  SCqSubscribePrepareRsp prepared{};
  ASSERT_EQ(tDeserializeSCqSubscribePrepareRsp(response->pCont, response->contLen, &prepared), 0);
  int64_t ownerEpoch = ((SCqSubscribeTopic *)taosArrayGet(prepared.topics, 0))->ownerEpoch;
  int64_t opId = prepared.opId;
  tFreeSCqSubscribePrepareRsp(&prepared);
  EXPECT_EQ(resultCode(response), 0);

  SCqSubscribeConfirmReq confirm{};
  confirm.protocolVersion = CQ_PROTOCOL_VERSION;
  confirm.consumerId = prepare.consumerId;
  confirm.requestSeq = prepare.requestSeq;
  confirm.opId = opId;
  ASSERT_EQ(resultCode(send(TDMT_MND_CQ_SUBSCRIBE_CONFIRM, &confirm, tSerializeSCqSubscribeConfirmReq)), 0);

  ASSERT_TRUE(createUser("cq_position_intruder", "CqPosition_123"));
  TestClient intruder;
  ASSERT_TRUE(intruder.Init("cq_position_intruder", "CqPosition_123"));
  SCqPositionReq position{};
  position.protocolVersion = CQ_PROTOCOL_VERSION;
  position.consumerId = prepare.consumerId;
  position.requestSeq = prepare.requestSeq;
  position.initSeq = 1;
  position.instanceId = instanceId;
  position.ownerEpoch = ownerEpoch;
  position.purpose = CQ_POSITION_FOR_INITIALIZE;
  tstrncpy(position.cgroup, prepare.cgroup, sizeof(position.cgroup));
  tstrncpy(position.topic, "1.cq_position_auth", sizeof(position.topic));
  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_POSITION, &position, tSerializeSCqPositionReq, &intruder)),
            TSDB_CODE_MND_NO_RIGHTS);

  position.instanceId = instanceId + 1;
  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_POSITION, &position, tSerializeSCqPositionReq)),
            TSDB_CODE_TMQ_CQ_STALE_STATE);
  position.instanceId = instanceId;
  position.ownerEpoch = ownerEpoch + 1;
  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_POSITION, &position, tSerializeSCqPositionReq)),
            TSDB_CODE_TMQ_CQ_STALE_STATE);
  position.ownerEpoch = ownerEpoch;
  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_POSITION, &position, tSerializeSCqPositionReq)), 0);
  intruder.Cleanup();
}

TEST_F(CqSubscribeRpcTest, ActiveOperationRetriesAndAbortReturnTerminalResult) {
  int64_t instanceId = createTopic("1.cq_retry");
  ASSERT_GT(instanceId, 0);
  SArray *topics = taosArrayInit(1, sizeof(SCqSubscribeTopic));
  ASSERT_NE(topics, nullptr);
  SCqSubscribeTopic topic{};
  tstrncpy(topic.topic, "1.cq_retry", sizeof(topic.topic));
  topic.instanceId = instanceId;
  ASSERT_NE(taosArrayPush(topics, &topic), nullptr);

  SCqSubscribePrepareReq prepare{};
  prepare.protocolVersion = CQ_PROTOCOL_VERSION;
  prepare.consumerId = 0x4434;
  tstrncpy(prepare.cgroup, "group_retry", sizeof(prepare.cgroup));
  prepare.requestSeq = 12;
  prepare.newSetVersion = 1;
  prepare.expiresAtMs = taosGetTimestampMs() + 60000;
  prepare.sessionTimeoutMs = 10000;
  prepare.maxPollIntervalMs = 20000;
  prepare.topics = topics;
  auto *response = send(TDMT_MND_CQ_SUBSCRIBE_PREPARE, &prepare, tSerializeSCqSubscribePrepareReq);
  ASSERT_NE(response, nullptr);
  ASSERT_EQ(response->code, 0);
  SCqSubscribePrepareRsp prepared{};
  ASSERT_EQ(tDeserializeSCqSubscribePrepareRsp(response->pCont, response->contLen, &prepared), 0);
  int64_t opId = prepared.opId;
  tFreeSCqSubscribePrepareRsp(&prepared);
  EXPECT_EQ(resultCode(response), 0);

  SCqSubscribeConfirmReq confirm{};
  confirm.protocolVersion = CQ_PROTOCOL_VERSION;
  confirm.consumerId = prepare.consumerId;
  confirm.requestSeq = prepare.requestSeq;
  confirm.opId = opId;
  ASSERT_EQ(resultCode(send(TDMT_MND_CQ_SUBSCRIBE_CONFIRM, &confirm, tSerializeSCqSubscribeConfirmReq)), 0);

  ASSERT_TRUE(createUser("cq_retry_intruder", "CqRetry_123"));
  TestClient intruder;
  ASSERT_TRUE(intruder.Init("cq_retry_intruder", "CqRetry_123"));
  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_SUBSCRIBE_CONFIRM, &confirm, tSerializeSCqSubscribeConfirmReq, &intruder)),
            TSDB_CODE_MND_NO_RIGHTS);
  SCqSubscribeAbortReq intruderAbort{};
  intruderAbort.protocolVersion = CQ_PROTOCOL_VERSION;
  intruderAbort.consumerId = prepare.consumerId;
  intruderAbort.requestSeq = prepare.requestSeq;
  intruderAbort.opId = opId;
  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_SUBSCRIBE_ABORT, &intruderAbort, tSerializeSCqSubscribeAbortReq, &intruder)),
            TSDB_CODE_MND_NO_RIGHTS);
  intruder.Cleanup();

  response = send(TDMT_MND_CQ_SUBSCRIBE_PREPARE, &prepare, tSerializeSCqSubscribePrepareReq);
  ASSERT_NE(response, nullptr);
  ASSERT_EQ(response->code, 0);
  ASSERT_EQ(tDeserializeSCqSubscribePrepareRsp(response->pCont, response->contLen, &prepared), 0);
  EXPECT_EQ(prepared.opId, opId);
  EXPECT_EQ(prepared.stage, CQ_SUB_OP_ACTIVE);
  tFreeSCqSubscribePrepareRsp(&prepared);
  EXPECT_EQ(resultCode(response), 0);

  SCqSubscribeAbortReq abortReq{};
  abortReq.protocolVersion = CQ_PROTOCOL_VERSION;
  abortReq.consumerId = prepare.consumerId;
  abortReq.requestSeq = prepare.requestSeq;
  abortReq.opId = opId;
  response = send(TDMT_MND_CQ_SUBSCRIBE_ABORT, &abortReq, tSerializeSCqSubscribeAbortReq);
  ASSERT_NE(response, nullptr);
  ASSERT_EQ(response->code, 0);
  SCqSubscribeAbortRsp aborted{};
  ASSERT_EQ(tDeserializeSCqSubscribeAbortRsp(response->pCont, response->contLen, &aborted), 0);
  EXPECT_EQ(aborted.stage, CQ_SUB_OP_ACTIVE);
  ASSERT_GT(taosArrayGetSize(aborted.topics), 0);
  tFreeSCqSubscribeConfirmRsp(&aborted);
  EXPECT_EQ(resultCode(response), 0);

  response = send(TDMT_MND_CQ_SUBSCRIBE_CONFIRM, &confirm, tSerializeSCqSubscribeConfirmReq);
  ASSERT_NE(response, nullptr);
  ASSERT_EQ(response->code, 0);
  SCqSubscribeConfirmRsp confirmed{};
  ASSERT_EQ(tDeserializeSCqSubscribeConfirmRsp(response->pCont, response->contLen, &confirmed), 0);
  EXPECT_EQ(confirmed.stage, CQ_SUB_OP_ACTIVE);
  tFreeSCqSubscribeConfirmRsp(&confirmed);
  EXPECT_EQ(resultCode(response), 0);
  taosArrayDestroy(topics);
}

TEST_F(CqSubscribeRpcTest, AbortingPendingKeepsPreviousPositionQueryable) {
  int64_t firstInstance = createTopic("1.cq_position_first");
  int64_t secondInstance = createTopic("1.cq_position_second");
  ASSERT_GT(firstInstance, 0);
  ASSERT_GT(secondInstance, 0);
  const int64_t consumerId = 0x4a34;
  const char *cgroup = "position_fallback";

  SArray *firstTopics = taosArrayInit(1, sizeof(SCqSubscribeTopic));
  ASSERT_NE(firstTopics, nullptr);
  SCqSubscribeTopic firstTopic{};
  tstrncpy(firstTopic.topic, "1.cq_position_first", sizeof(firstTopic.topic));
  firstTopic.instanceId = firstInstance;
  ASSERT_NE(taosArrayPush(firstTopics, &firstTopic), nullptr);
  SCqSubscribePrepareReq prepare{};
  prepare.protocolVersion = CQ_PROTOCOL_VERSION;
  prepare.consumerId = consumerId;
  tstrncpy(prepare.cgroup, cgroup, sizeof(prepare.cgroup));
  prepare.requestSeq = 120;
  prepare.newSetVersion = 1;
  prepare.expiresAtMs = taosGetTimestampMs() + 60000;
  prepare.sessionTimeoutMs = 10000;
  prepare.maxPollIntervalMs = 20000;
  prepare.topics = firstTopics;
  auto *response = send(TDMT_MND_CQ_SUBSCRIBE_PREPARE, &prepare, tSerializeSCqSubscribePrepareReq);
  ASSERT_NE(response, nullptr);
  ASSERT_EQ(response->code, 0);
  SCqSubscribePrepareRsp prepared{};
  ASSERT_EQ(tDeserializeSCqSubscribePrepareRsp(response->pCont, response->contLen, &prepared), 0);
  int64_t firstOwner = static_cast<SCqSubscribeTopic *>(taosArrayGet(prepared.topics, 0))->ownerEpoch;
  int64_t firstOp = prepared.opId;
  tFreeSCqSubscribePrepareRsp(&prepared);
  EXPECT_EQ(resultCode(response), 0);
  taosArrayDestroy(firstTopics);

  SCqSubscribeConfirmReq confirm{};
  confirm.protocolVersion = CQ_PROTOCOL_VERSION;
  confirm.consumerId = consumerId;
  confirm.requestSeq = prepare.requestSeq;
  confirm.opId = firstOp;
  ASSERT_EQ(resultCode(send(TDMT_MND_CQ_SUBSCRIBE_CONFIRM, &confirm, tSerializeSCqSubscribeConfirmReq)), 0);

  SArray *secondTopics = taosArrayInit(1, sizeof(SCqSubscribeTopic));
  ASSERT_NE(secondTopics, nullptr);
  SCqSubscribeTopic secondTopic{};
  tstrncpy(secondTopic.topic, "1.cq_position_second", sizeof(secondTopic.topic));
  secondTopic.instanceId = secondInstance;
  ASSERT_NE(taosArrayPush(secondTopics, &secondTopic), nullptr);
  prepare.requestSeq = 121;
  prepare.oldSetVersion = 1;
  prepare.newSetVersion = 2;
  prepare.topics = secondTopics;
  response = send(TDMT_MND_CQ_SUBSCRIBE_PREPARE, &prepare, tSerializeSCqSubscribePrepareReq);
  ASSERT_NE(response, nullptr);
  ASSERT_EQ(response->code, 0);
  ASSERT_EQ(tDeserializeSCqSubscribePrepareRsp(response->pCont, response->contLen, &prepared), 0);
  int64_t secondOp = prepared.opId;
  tFreeSCqSubscribePrepareRsp(&prepared);
  EXPECT_EQ(resultCode(response), 0);
  taosArrayDestroy(secondTopics);
  SCqSubscribeAbortReq abortReq{};
  abortReq.protocolVersion = CQ_PROTOCOL_VERSION;
  abortReq.consumerId = consumerId;
  abortReq.requestSeq = prepare.requestSeq;
  abortReq.opId = secondOp;
  ASSERT_EQ(resultCode(send(TDMT_MND_CQ_SUBSCRIBE_ABORT, &abortReq, tSerializeSCqSubscribeAbortReq)), 0);

  SCqPositionReq position{};
  position.protocolVersion = CQ_PROTOCOL_VERSION;
  position.consumerId = consumerId;
  position.requestSeq = 120;
  position.initSeq = 1;
  position.instanceId = firstInstance;
  position.ownerEpoch = firstOwner;
  position.purpose = CQ_POSITION_FOR_INITIALIZE;
  tstrncpy(position.cgroup, cgroup, sizeof(position.cgroup));
  tstrncpy(position.topic, "1.cq_position_first", sizeof(position.topic));
  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_POSITION, &position, tSerializeSCqPositionReq)), 0);
}

TEST_F(CqSubscribeRpcTest, TerminalOperationsKeepOnlyLatestRetryAndPublishedState) {
  int64_t instanceId = createTopic("1.cq_prune_ops");
  ASSERT_GT(instanceId, 0);
  const int64_t consumerId = 0x4b34;
  const char *cgroup = "prune_ops_group";
  SArray *topics = taosArrayInit(1, sizeof(SCqSubscribeTopic));
  ASSERT_NE(topics, nullptr);
  SCqSubscribeTopic topic{};
  tstrncpy(topic.topic, "1.cq_prune_ops", sizeof(topic.topic));
  topic.instanceId = instanceId;
  ASSERT_NE(taosArrayPush(topics, &topic), nullptr);
  SCqSubscribePrepareReq prepare{};
  prepare.protocolVersion = CQ_PROTOCOL_VERSION;
  prepare.consumerId = consumerId;
  tstrncpy(prepare.cgroup, cgroup, sizeof(prepare.cgroup));
  prepare.requestSeq = 130;
  prepare.newSetVersion = 1;
  prepare.expiresAtMs = taosGetTimestampMs() + 60000;
  prepare.sessionTimeoutMs = 10000;
  prepare.maxPollIntervalMs = 20000;
  prepare.topics = topics;
  auto *response = send(TDMT_MND_CQ_SUBSCRIBE_PREPARE, &prepare, tSerializeSCqSubscribePrepareReq);
  ASSERT_NE(response, nullptr);
  ASSERT_EQ(response->code, 0);
  SCqSubscribePrepareRsp prepared{};
  ASSERT_EQ(tDeserializeSCqSubscribePrepareRsp(response->pCont, response->contLen, &prepared), 0);
  int64_t opId = prepared.opId;
  tFreeSCqSubscribePrepareRsp(&prepared);
  EXPECT_EQ(resultCode(response), 0);
  taosArrayDestroy(topics);
  SCqSubscribeConfirmReq confirm{};
  confirm.protocolVersion = CQ_PROTOCOL_VERSION;
  confirm.consumerId = consumerId;
  confirm.requestSeq = prepare.requestSeq;
  confirm.opId = opId;
  ASSERT_EQ(resultCode(send(TDMT_MND_CQ_SUBSCRIBE_CONFIRM, &confirm, tSerializeSCqSubscribeConfirmReq)), 0);

  SArray *empty = taosArrayInit(0, sizeof(SCqSubscribeTopic));
  ASSERT_NE(empty, nullptr);
  for (int32_t index = 0; index < 2; ++index) {
    prepare.requestSeq = 131 + index;
    prepare.oldSetVersion = 1 + index;
    prepare.newSetVersion = 2 + index;
    prepare.topics = empty;
    response = send(TDMT_MND_CQ_SUBSCRIBE_PREPARE, &prepare, tSerializeSCqSubscribePrepareReq);
    ASSERT_NE(response, nullptr);
    ASSERT_EQ(response->code, 0);
    ASSERT_EQ(tDeserializeSCqSubscribePrepareRsp(response->pCont, response->contLen, &prepared), 0);
    opId = prepared.opId;
    tFreeSCqSubscribePrepareRsp(&prepared);
    EXPECT_EQ(resultCode(response), 0);
    SCqSubscribeAbortReq abortReq{};
    abortReq.protocolVersion = CQ_PROTOCOL_VERSION;
    abortReq.consumerId = consumerId;
    abortReq.requestSeq = prepare.requestSeq;
    abortReq.opId = opId;
    ASSERT_EQ(resultCode(send(TDMT_MND_CQ_SUBSCRIBE_ABORT, &abortReq, tSerializeSCqSubscribeAbortReq)), 0);
  }
  taosArrayDestroy(empty);

#ifdef CQ_TEST_TOPIC_CAPTURE
  SMnode *mnode = subscribeTestMnode.load();
  ASSERT_NE(mnode, nullptr);
  int32_t retained = 0;
  void *iter = nullptr;
  SCqSubscribeOp *op = nullptr;
  while ((iter = sdbFetch(mnode->pSdb, SDB_CQ_SUBSCRIBE_OP, iter, (void **)&op)) != nullptr) {
    if (op->consumerId == consumerId) ++retained;
    sdbRelease(mnode->pSdb, op);
  }
  EXPECT_LE(retained, 2);
#endif
}

TEST_F(CqSubscribeRpcTest, CqPrepareCannotReuseExistingOrdinaryConsumer) {
  int64_t instanceId = createTopic("1.cq_hijack");
  ASSERT_GT(instanceId, 0);
  const int64_t consumerId = 0x5534;
  ASSERT_EQ(insertOrdinaryConsumer(consumerId, "ordinary_group", "root"), 0);
  ASSERT_TRUE(createUser("cq_hijacker", "CqHijacker_123"));
  TestClient intruder;
  ASSERT_TRUE(intruder.Init("cq_hijacker", "CqHijacker_123"));

  SArray *topics = taosArrayInit(1, sizeof(SCqSubscribeTopic));
  ASSERT_NE(topics, nullptr);
  SCqSubscribeTopic topic{};
  tstrncpy(topic.topic, "1.cq_hijack", sizeof(topic.topic));
  topic.instanceId = instanceId;
  ASSERT_NE(taosArrayPush(topics, &topic), nullptr);
  SCqSubscribePrepareReq prepare{};
  prepare.protocolVersion = CQ_PROTOCOL_VERSION;
  prepare.consumerId = consumerId;
  tstrncpy(prepare.cgroup, "hijack_group", sizeof(prepare.cgroup));
  prepare.requestSeq = 13;
  prepare.newSetVersion = 1;
  prepare.expiresAtMs = taosGetTimestampMs() + 60000;
  prepare.sessionTimeoutMs = 10000;
  prepare.maxPollIntervalMs = 20000;
  prepare.topics = topics;
  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_SUBSCRIBE_PREPARE, &prepare, tSerializeSCqSubscribePrepareReq, &intruder)),
            TSDB_CODE_MND_NO_RIGHTS);
  taosArrayDestroy(topics);
  intruder.Cleanup();
}

TEST_F(CqSubscribeRpcTest, PendingOperationRequiresBoundedExpiryAndExclusiveConsumer) {
  int64_t instanceId = createTopic("1.cq_pending_bounds");
  ASSERT_GT(instanceId, 0);
  const int64_t consumerId = 0x5634;
  const char *cgroup = "pending_bounds_group";

  auto makePrepare = [&](int64_t seq, int64_t expiresAtMs, int64_t id) {
    SCqSubscribePrepareReq request{};
    request.protocolVersion = CQ_PROTOCOL_VERSION;
    request.consumerId = id;
    tstrncpy(request.cgroup, cgroup, sizeof(request.cgroup));
    request.requestSeq = seq;
    request.newSetVersion = 1;
    request.expiresAtMs = expiresAtMs;
    request.sessionTimeoutMs = 10000;
    request.maxPollIntervalMs = 20000;
    request.topics = taosArrayInit(1, sizeof(SCqSubscribeTopic));
    EXPECT_NE(request.topics, nullptr);
    SCqSubscribeTopic topic{};
    tstrncpy(topic.topic, "1.cq_pending_bounds", sizeof(topic.topic));
    topic.instanceId = instanceId;
    EXPECT_NE(taosArrayPush(request.topics, &topic), nullptr);
    return request;
  };

  auto first = makePrepare(1, taosGetTimestampMs() + 60000, consumerId);
  auto *response = send(TDMT_MND_CQ_SUBSCRIBE_PREPARE, &first, tSerializeSCqSubscribePrepareReq);
  ASSERT_NE(response, nullptr);
  ASSERT_EQ(response->code, 0) << tstrerror(response->code);
  SCqSubscribePrepareRsp prepared{};
  ASSERT_EQ(tDeserializeSCqSubscribePrepareRsp(response->pCont, response->contLen, &prepared), 0);
  int64_t opId = prepared.opId;
  tFreeSCqSubscribePrepareRsp(&prepared);
  EXPECT_EQ(resultCode(response), 0);

  auto concurrent = makePrepare(2, taosGetTimestampMs() + 60000, consumerId);
  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_SUBSCRIBE_PREPARE, &concurrent, tSerializeSCqSubscribePrepareReq)),
            TSDB_CODE_MND_CONSUMER_NOT_READY);
  taosArrayDestroy(concurrent.topics);

  auto zeroExpiry = makePrepare(3, 0, consumerId + 1);
  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_SUBSCRIBE_PREPARE, &zeroExpiry, tSerializeSCqSubscribePrepareReq)),
            TSDB_CODE_INVALID_MSG);
  taosArrayDestroy(zeroExpiry.topics);

  auto excessive = makePrepare(4, taosGetTimestampMs() + 25LL * 60 * 60 * 1000, consumerId + 2);
  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_SUBSCRIBE_PREPARE, &excessive, tSerializeSCqSubscribePrepareReq)),
            TSDB_CODE_INVALID_MSG);
  taosArrayDestroy(excessive.topics);

  SCqSubscribeAbortReq abortReq{};
  abortReq.protocolVersion = CQ_PROTOCOL_VERSION;
  abortReq.consumerId = consumerId;
  abortReq.requestSeq = first.requestSeq;
  abortReq.opId = opId;
  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_SUBSCRIBE_ABORT, &abortReq, tSerializeSCqSubscribeAbortReq)), 0);
  taosArrayDestroy(first.topics);
  EXPECT_EQ(dropTopic("1.cq_pending_bounds"), 0);
}

TEST_F(CqSubscribeRpcTest, PendingOperationIsRetiredAfterSessionTimeout) {
  int64_t instanceId = createTopic("1.cq_pending_session");
  ASSERT_GT(instanceId, 0);
  const int64_t consumerId = 0x5638;
  SArray *topics = taosArrayInit(1, sizeof(SCqSubscribeTopic));
  ASSERT_NE(topics, nullptr);
  SCqSubscribeTopic topic{};
  tstrncpy(topic.topic, "1.cq_pending_session", sizeof(topic.topic));
  topic.instanceId = instanceId;
  ASSERT_NE(taosArrayPush(topics, &topic), nullptr);
  SCqSubscribePrepareReq prepare{};
  prepare.protocolVersion = CQ_PROTOCOL_VERSION;
  prepare.consumerId = consumerId;
  tstrncpy(prepare.cgroup, "pending_session_group", sizeof(prepare.cgroup));
  prepare.requestSeq = 20;
  prepare.newSetVersion = 1;
  prepare.expiresAtMs = taosGetTimestampMs() + 60000;
  prepare.sessionTimeoutMs = 1000;
  prepare.maxPollIntervalMs = 20000;
  prepare.topics = topics;
  auto *response = send(TDMT_MND_CQ_SUBSCRIBE_PREPARE, &prepare, tSerializeSCqSubscribePrepareReq);
  ASSERT_NE(response, nullptr);
  ASSERT_EQ(response->code, 0);
  SCqSubscribePrepareRsp prepared{};
  ASSERT_EQ(tDeserializeSCqSubscribePrepareRsp(response->pCont, response->contLen, &prepared), 0);
  tFreeSCqSubscribePrepareRsp(&prepared);
  EXPECT_EQ(resultCode(response), 0);
  taosArrayDestroy(topics);

#ifdef CQ_TEST_TOPIC_CAPTURE
  SMnode *mnode = subscribeTestMnode.load();
  ASSERT_NE(mnode, nullptr);
  SMqConsumerObj *consumer = nullptr;
  ASSERT_EQ(mndAcquireConsumer(mnode, consumerId, &consumer), 0);
  int32_t intervalMs = TMAX(1, tsMqRebalanceInterval * 1000);
  int32_t threshold = (prepare.sessionTimeoutMs + intervalMs - 1) / intervalMs;
  taosWLockLatch(&consumer->lock);
  atomic_store_32(&consumer->hbStatus, TMAX(0, threshold - 1));
  taosWUnLockLatch(&consumer->lock);
  mndReleaseConsumer(mnode, consumer);

  response = server.SendReq(TDMT_MND_TMQ_TIMER, nullptr, 0);
  for (int32_t attempt = 0; attempt < 50; ++attempt) {
    auto *identity =
        static_cast<SCqConsumerIdentity *>(sdbAcquire(mnode->pSdb, SDB_CQ_CONSUMER_IDENTITY, &consumerId));
    if (identity != nullptr && identity->retired) {
      sdbRelease(mnode->pSdb, identity);
      break;
    }
    if (identity != nullptr) sdbRelease(mnode->pSdb, identity);
    taosMsleep(100);
  }
  auto *identity =
      static_cast<SCqConsumerIdentity *>(sdbAcquire(mnode->pSdb, SDB_CQ_CONSUMER_IDENTITY, &consumerId));
  ASSERT_NE(identity, nullptr);
  EXPECT_TRUE(identity->retired);
  sdbRelease(mnode->pSdb, identity);
#endif
  EXPECT_TRUE(dropTopic("1.cq_pending_session") == 0 ||
              dropTopic("1.cq_pending_session") == TSDB_CODE_MND_TOPIC_NOT_EXIST);
}

TEST_F(CqSubscribeRpcTest, EmptyPendingOperationIgnoresMaxPollButHonorsSession) {
  int64_t instanceId = createTopic("1.cq_pending_poll");
  ASSERT_GT(instanceId, 0);
  const int64_t consumerId = 0x5639;
  SArray *topics = taosArrayInit(1, sizeof(SCqSubscribeTopic));
  ASSERT_NE(topics, nullptr);
  SCqSubscribeTopic topic{};
  tstrncpy(topic.topic, "1.cq_pending_poll", sizeof(topic.topic));
  topic.instanceId = instanceId;
  ASSERT_NE(taosArrayPush(topics, &topic), nullptr);
  SCqSubscribePrepareReq prepare{};
  prepare.protocolVersion = CQ_PROTOCOL_VERSION;
  prepare.consumerId = consumerId;
  tstrncpy(prepare.cgroup, "pending_poll_group", sizeof(prepare.cgroup));
  prepare.requestSeq = 21;
  prepare.newSetVersion = 1;
  prepare.expiresAtMs = taosGetTimestampMs() + 60000;
  prepare.sessionTimeoutMs = 60000;
  prepare.maxPollIntervalMs = 1000;
  prepare.topics = topics;
  auto *response = send(TDMT_MND_CQ_SUBSCRIBE_PREPARE, &prepare, tSerializeSCqSubscribePrepareReq);
  ASSERT_NE(response, nullptr);
  ASSERT_EQ(response->code, 0);
  SCqSubscribePrepareRsp prepared{};
  ASSERT_EQ(tDeserializeSCqSubscribePrepareRsp(response->pCont, response->contLen, &prepared), 0);
  tFreeSCqSubscribePrepareRsp(&prepared);
  EXPECT_EQ(resultCode(response), 0);
  taosArrayDestroy(topics);

#ifdef CQ_TEST_TOPIC_CAPTURE
  SMnode *mnode = subscribeTestMnode.load();
  ASSERT_NE(mnode, nullptr);
  SMqConsumerObj *consumer = nullptr;
  ASSERT_EQ(mndAcquireConsumer(mnode, consumerId, &consumer), 0);
  int32_t intervalMs = TMAX(1, tsMqRebalanceInterval * 1000);
  int32_t pollThreshold = (prepare.maxPollIntervalMs + intervalMs - 1) / intervalMs;
  taosWLockLatch(&consumer->lock);
  atomic_store_32(&consumer->hbStatus, 0);
  atomic_store_32(&consumer->pollStatus, TMAX(0, pollThreshold - 1));
  taosWUnLockLatch(&consumer->lock);
  mndReleaseConsumer(mnode, consumer);
  response = server.SendReq(TDMT_MND_TMQ_TIMER, nullptr, 0);
  taosMsleep(500);
  auto *identity =
      static_cast<SCqConsumerIdentity *>(sdbAcquire(mnode->pSdb, SDB_CQ_CONSUMER_IDENTITY, &consumerId));
  ASSERT_NE(identity, nullptr);
  EXPECT_FALSE(identity->retired);
  sdbRelease(mnode->pSdb, identity);

  ASSERT_EQ(mndAcquireConsumer(mnode, consumerId, &consumer), 0);
  int32_t sessionThreshold = (prepare.sessionTimeoutMs + intervalMs - 1) / intervalMs;
  taosWLockLatch(&consumer->lock);
  atomic_store_32(&consumer->hbStatus, TMAX(0, sessionThreshold - 1));
  taosWUnLockLatch(&consumer->lock);
  mndReleaseConsumer(mnode, consumer);
  response = server.SendReq(TDMT_MND_TMQ_TIMER, nullptr, 0);
  for (int32_t attempt = 0; attempt < 50; ++attempt) {
    identity = static_cast<SCqConsumerIdentity *>(
        sdbAcquire(mnode->pSdb, SDB_CQ_CONSUMER_IDENTITY, &consumerId));
    if (identity != nullptr && identity->retired) {
      sdbRelease(mnode->pSdb, identity);
      break;
    }
    if (identity != nullptr) sdbRelease(mnode->pSdb, identity);
    taosMsleep(100);
  }
  identity = static_cast<SCqConsumerIdentity *>(
      sdbAcquire(mnode->pSdb, SDB_CQ_CONSUMER_IDENTITY, &consumerId));
  ASSERT_NE(identity, nullptr);
  EXPECT_TRUE(identity->retired);
  sdbRelease(mnode->pSdb, identity);
#endif
  EXPECT_TRUE(dropTopic("1.cq_pending_poll") == 0 ||
              dropTopic("1.cq_pending_poll") == TSDB_CODE_MND_TOPIC_NOT_EXIST);
}

TEST_F(CqSubscribeRpcTest, AbortKeepsOldActiveCqForPollState) {
  int64_t firstInstance = createTopic("1.cq_poll_first");
  int64_t secondInstance = createTopic("1.cq_poll_second");
  ASSERT_GT(firstInstance, 0);
  ASSERT_GT(secondInstance, 0);
  const int64_t consumerId = 0x5635;
  const char *cgroup = "poll_group";

  auto prepare = [&](int64_t seq, const char *topicName, int64_t instanceId) {
    SCqSubscribePrepareReq request{};
    request.protocolVersion = CQ_PROTOCOL_VERSION;
    request.consumerId = consumerId;
    tstrncpy(request.cgroup, cgroup, sizeof(request.cgroup));
    request.requestSeq = seq;
    request.oldSetVersion = seq == 1 ? 0 : 1;
    request.newSetVersion = seq;
    request.expiresAtMs = taosGetTimestampMs() + 60000;
    request.sessionTimeoutMs = 10000;
    request.maxPollIntervalMs = 20000;
    request.topics = taosArrayInit(1, sizeof(SCqSubscribeTopic));
    EXPECT_NE(request.topics, nullptr);
    SCqSubscribeTopic topic{};
    tstrncpy(topic.topic, topicName, sizeof(topic.topic));
    topic.instanceId = instanceId;
    EXPECT_NE(taosArrayPush(request.topics, &topic), nullptr);
    return request;
  };

  auto first = prepare(1, "1.cq_poll_first", firstInstance);
  auto *response = send(TDMT_MND_CQ_SUBSCRIBE_PREPARE, &first, tSerializeSCqSubscribePrepareReq);
  ASSERT_NE(response, nullptr);
  ASSERT_EQ(response->code, 0);
  SCqSubscribePrepareRsp prepared{};
  ASSERT_EQ(tDeserializeSCqSubscribePrepareRsp(response->pCont, response->contLen, &prepared), 0);
  int64_t firstOp = prepared.opId;
  tFreeSCqSubscribePrepareRsp(&prepared);
  EXPECT_EQ(resultCode(response), 0);
  taosArrayDestroy(first.topics);
  SCqSubscribeConfirmReq confirm{};
  confirm.protocolVersion = CQ_PROTOCOL_VERSION;
  confirm.consumerId = consumerId;
  confirm.requestSeq = first.requestSeq;
  confirm.opId = firstOp;
  ASSERT_EQ(resultCode(send(TDMT_MND_CQ_SUBSCRIBE_CONFIRM, &confirm, tSerializeSCqSubscribeConfirmReq)), 0);

  auto second = prepare(2, "1.cq_poll_second", secondInstance);
  response = send(TDMT_MND_CQ_SUBSCRIBE_PREPARE, &second, tSerializeSCqSubscribePrepareReq);
  ASSERT_NE(response, nullptr);
  ASSERT_EQ(response->code, 0);
  ASSERT_EQ(tDeserializeSCqSubscribePrepareRsp(response->pCont, response->contLen, &prepared), 0);
  int64_t secondOp = prepared.opId;
  tFreeSCqSubscribePrepareRsp(&prepared);
  EXPECT_EQ(resultCode(response), 0);
  taosArrayDestroy(second.topics);

  SCqSubscribeAbortReq abortReq{};
  abortReq.protocolVersion = CQ_PROTOCOL_VERSION;
  abortReq.consumerId = consumerId;
  abortReq.requestSeq = second.requestSeq;
  abortReq.opId = secondOp;
  ASSERT_EQ(resultCode(send(TDMT_MND_CQ_SUBSCRIBE_ABORT, &abortReq, tSerializeSCqSubscribeAbortReq)), 0);

#ifdef CQ_TEST_TOPIC_CAPTURE
  SMnode *mnode = subscribeTestMnode.load();
  ASSERT_NE(mnode, nullptr);
  bool live = false;
  bool pending = true;
  bool hasActiveCq = false;
  ASSERT_EQ(mndCqGetConsumerState(mnode, consumerId, &live, &pending, &hasActiveCq), 0);
  EXPECT_TRUE(live);
  EXPECT_FALSE(pending);
  EXPECT_TRUE(hasActiveCq);
#endif
  EXPECT_EQ(dropTopic("1.cq_poll_first"), 0);
  EXPECT_EQ(dropTopic("1.cq_poll_second"), 0);
}

TEST_F(CqSubscribeRpcTest, ExpirePendingOperationWithoutConsumerRow) {
  int64_t instanceId = createTopic("1.cq_expire_op_only");
  ASSERT_GT(instanceId, 0);
  const int64_t consumerId = 0x5636;
  SArray *topics = taosArrayInit(1, sizeof(SCqSubscribeTopic));
  ASSERT_NE(topics, nullptr);
  SCqSubscribeTopic topic{};
  tstrncpy(topic.topic, "1.cq_expire_op_only", sizeof(topic.topic));
  topic.instanceId = instanceId;
  ASSERT_NE(taosArrayPush(topics, &topic), nullptr);
  SCqSubscribePrepareReq prepare{};
  prepare.protocolVersion = CQ_PROTOCOL_VERSION;
  prepare.consumerId = consumerId;
  tstrncpy(prepare.cgroup, "expire_op_only_group", sizeof(prepare.cgroup));
  prepare.requestSeq = 30;
  prepare.newSetVersion = 1;
  prepare.expiresAtMs = taosGetTimestampMs() + CQ_PENDING_MAX_MS;
  prepare.sessionTimeoutMs = 10000;
  prepare.maxPollIntervalMs = 20000;
  prepare.topics = topics;
  auto *response = send(TDMT_MND_CQ_SUBSCRIBE_PREPARE, &prepare, tSerializeSCqSubscribePrepareReq);
  ASSERT_NE(response, nullptr);
  ASSERT_EQ(response->code, 0);
  SCqSubscribePrepareRsp prepared{};
  ASSERT_EQ(tDeserializeSCqSubscribePrepareRsp(response->pCont, response->contLen, &prepared), 0);
  int64_t opId = prepared.opId;
  tFreeSCqSubscribePrepareRsp(&prepared);
  EXPECT_EQ(resultCode(response), 0);
  taosArrayDestroy(topics);

#ifdef CQ_TEST_TOPIC_CAPTURE
  SMnode *mnode = subscribeTestMnode.load();
  ASSERT_NE(mnode, nullptr);
  SMqConsumerObj *consumer = nullptr;
  ASSERT_EQ(mndAcquireConsumer(mnode, consumerId, &consumer), 0);
  SSdbRaw *raw = mndConsumerActionEncode(consumer);
  mndReleaseConsumer(mnode, consumer);
  ASSERT_NE(raw, nullptr);
  ASSERT_EQ(sdbSetRawStatus(raw, SDB_STATUS_DROPPED), 0);
  taosThreadMutexLock(&mnode->pSdb->filelock);
  ASSERT_EQ(sdbWriteWithoutFree(mnode->pSdb, raw), 0);
  taosThreadMutexUnlock(&mnode->pSdb->filelock);
  sdbFreeRaw(raw);
  auto expire = [](SMnode *node, void *arg) -> int32_t {
    const auto *id = static_cast<const int64_t *>(arg);
    auto *op = static_cast<SCqSubscribeOp *>(sdbAcquire(node->pSdb, SDB_CQ_SUBSCRIBE_OP, id));
    if (op == nullptr) return terrno;
    sdbWriteLock(node->pSdb, SDB_CQ_SUBSCRIBE_OP);
    op->expiresAtMs = taosGetTimestampMs() - 1;
    sdbUnLock(node->pSdb, SDB_CQ_SUBSCRIBE_OP);
    sdbRelease(node->pSdb, op);
    std::thread timer([node] { mndDoTimerCheckStatus(node, tsStatusTimeoutMs); });
    timer.join();
    return 0;
  };
  ASSERT_EQ(mnode->runXnodeWrite(mnode->msgCb.mgmt, expire, &opId), 0);
  for (int32_t attempt = 0; attempt < 50; ++attempt) {
    auto *op = static_cast<SCqSubscribeOp *>(sdbAcquire(mnode->pSdb, SDB_CQ_SUBSCRIBE_OP, &opId));
    if (op != nullptr && op->stage == CQ_SUB_OP_ABORT) {
      sdbRelease(mnode->pSdb, op);
      break;
    }
    if (op != nullptr) sdbRelease(mnode->pSdb, op);
    taosMsleep(100);
  }
  auto *op = static_cast<SCqSubscribeOp *>(sdbAcquire(mnode->pSdb, SDB_CQ_SUBSCRIBE_OP, &opId));
  ASSERT_NE(op, nullptr);
  EXPECT_EQ(op->stage, CQ_SUB_OP_ABORT);
  sdbRelease(mnode->pSdb, op);
#endif
  EXPECT_EQ(dropTopic("1.cq_expire_op_only"), 0);
}

TEST_F(CqSubscribeRpcTest, CqPrepareRejectsCrossAccountOrdinaryConsumer) {
  int64_t instanceId = createTopic("1.cq_cross_account");
  ASSERT_GT(instanceId, 0);
  const int64_t consumerId = 0x5637;
  ASSERT_EQ(insertOrdinaryConsumer(consumerId, "cross_account_group", "root", 2), 0);
  SArray *topics = taosArrayInit(1, sizeof(SCqSubscribeTopic));
  ASSERT_NE(topics, nullptr);
  SCqSubscribeTopic topic{};
  tstrncpy(topic.topic, "1.cq_cross_account", sizeof(topic.topic));
  topic.instanceId = instanceId;
  ASSERT_NE(taosArrayPush(topics, &topic), nullptr);
  SCqSubscribePrepareReq prepare{};
  prepare.protocolVersion = CQ_PROTOCOL_VERSION;
  prepare.consumerId = consumerId;
  tstrncpy(prepare.cgroup, "cross_account_group", sizeof(prepare.cgroup));
  prepare.requestSeq = 31;
  prepare.newSetVersion = 1;
  prepare.expiresAtMs = taosGetTimestampMs() + 60000;
  prepare.sessionTimeoutMs = 10000;
  prepare.maxPollIntervalMs = 20000;
  prepare.topics = topics;
  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_SUBSCRIBE_PREPARE, &prepare, tSerializeSCqSubscribePrepareReq)),
            TSDB_CODE_MND_NO_RIGHTS);
  taosArrayDestroy(topics);
  EXPECT_EQ(dropTopic("1.cq_cross_account"), 0);
}

TEST_F(CqSubscribeRpcTest, MixedSubscriptionIsRejected) {
  int64_t instanceId = createTopic("1.cq_mixed_reject");
  ASSERT_GT(instanceId, 0);
  ASSERT_EQ(insertOrdinaryTopic("1.ordinary_mixed_reject", 0x9001), 0);

  SArray *topics = taosArrayInit(2, sizeof(SCqSubscribeTopic));
  ASSERT_NE(topics, nullptr);
  SCqSubscribeTopic cqTopic{};
  tstrncpy(cqTopic.topic, "1.cq_mixed_reject", sizeof(cqTopic.topic));
  cqTopic.instanceId = instanceId;
  ASSERT_NE(taosArrayPush(topics, &cqTopic), nullptr);
  SCqSubscribeTopic ordinaryTopic{};
  ordinaryTopic.topicType = CQ_SUB_TOPIC_ORDINARY;
  tstrncpy(ordinaryTopic.topic, "1.ordinary_mixed_reject", sizeof(ordinaryTopic.topic));
  ASSERT_NE(taosArrayPush(topics, &ordinaryTopic), nullptr);

  SCqSubscribePrepareReq prepare{};
  prepare.protocolVersion = CQ_PROTOCOL_VERSION;
  prepare.consumerId = 0x6634;
  tstrncpy(prepare.cgroup, "mixed_reject_group", sizeof(prepare.cgroup));
  prepare.requestSeq = 14;
  prepare.newSetVersion = 1;
  prepare.expiresAtMs = taosGetTimestampMs() + 60000;
  prepare.sessionTimeoutMs = 10000;
  prepare.maxPollIntervalMs = 20000;
  prepare.topics = topics;
  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_SUBSCRIBE_PREPARE, &prepare, tSerializeSCqSubscribePrepareReq)),
            TSDB_CODE_TMQ_CQ_MIXED_SUBSCRIPTION);

#ifdef CQ_TEST_TOPIC_CAPTURE
  // A rejected request must not leave a pending operation behind for the next subscribe attempt.
  SMnode *mnode = subscribeTestMnode.load();
  ASSERT_NE(mnode, nullptr);
  EXPECT_EQ(mndCqHasPendingConsumerOp(mnode, prepare.consumerId), 0);
#endif

  taosArrayDestroy(topics);
  EXPECT_EQ(dropTopic("1.cq_mixed_reject"), 0);
}

TEST_F(CqSubscribeRpcTest, ConfirmRejectsChangedCurrentSet) {
  int64_t instanceId = createTopic("1.cq_set_version");
  ASSERT_GT(instanceId, 0);
  ASSERT_EQ(insertOrdinaryTopic("1.ordinary_set_version", 0x9101), 0);
  const int64_t consumerId = 0x6a34;
  const char *cgroup = "set_version_group";

  SArray *firstTopics = taosArrayInit(1, sizeof(SCqSubscribeTopic));
  ASSERT_NE(firstTopics, nullptr);
  SCqSubscribeTopic firstTopic{};
  tstrncpy(firstTopic.topic, "1.cq_set_version", sizeof(firstTopic.topic));
  firstTopic.instanceId = instanceId;
  ASSERT_NE(taosArrayPush(firstTopics, &firstTopic), nullptr);
  SCqSubscribePrepareReq prepare{};
  prepare.protocolVersion = CQ_PROTOCOL_VERSION;
  prepare.consumerId = consumerId;
  tstrncpy(prepare.cgroup, cgroup, sizeof(prepare.cgroup));
  prepare.requestSeq = 150;
  prepare.newSetVersion = 1;
  prepare.expiresAtMs = taosGetTimestampMs() + 60000;
  prepare.sessionTimeoutMs = 10000;
  prepare.maxPollIntervalMs = 20000;
  prepare.topics = firstTopics;
  auto *response = send(TDMT_MND_CQ_SUBSCRIBE_PREPARE, &prepare, tSerializeSCqSubscribePrepareReq);
  ASSERT_NE(response, nullptr);
  ASSERT_EQ(response->code, 0);
  SCqSubscribePrepareRsp prepared{};
  ASSERT_EQ(tDeserializeSCqSubscribePrepareRsp(response->pCont, response->contLen, &prepared), 0);
  int64_t firstOp = prepared.opId;
  tFreeSCqSubscribePrepareRsp(&prepared);
  EXPECT_EQ(resultCode(response), 0);
  taosArrayDestroy(firstTopics);
  SCqSubscribeConfirmReq confirm{};
  confirm.protocolVersion = CQ_PROTOCOL_VERSION;
  confirm.consumerId = consumerId;
  confirm.requestSeq = prepare.requestSeq;
  confirm.opId = firstOp;
  ASSERT_EQ(resultCode(send(TDMT_MND_CQ_SUBSCRIBE_CONFIRM, &confirm, tSerializeSCqSubscribeConfirmReq)), 0);

  SArray *secondTopics = taosArrayInit(1, sizeof(SCqSubscribeTopic));
  ASSERT_NE(secondTopics, nullptr);
  SCqSubscribeTopic ordinary{};
  ordinary.topicType = CQ_SUB_TOPIC_ORDINARY;
  tstrncpy(ordinary.topic, "1.ordinary_set_version", sizeof(ordinary.topic));
  ASSERT_NE(taosArrayPush(secondTopics, &ordinary), nullptr);
  prepare.requestSeq = 151;
  prepare.oldSetVersion = 1;
  prepare.newSetVersion = 2;
  prepare.topics = secondTopics;
  response = send(TDMT_MND_CQ_SUBSCRIBE_PREPARE, &prepare, tSerializeSCqSubscribePrepareReq);
  ASSERT_NE(response, nullptr);
  ASSERT_EQ(response->code, 0);
  ASSERT_EQ(tDeserializeSCqSubscribePrepareRsp(response->pCont, response->contLen, &prepared), 0);
  int64_t secondOp = prepared.opId;
  tFreeSCqSubscribePrepareRsp(&prepared);
  EXPECT_EQ(resultCode(response), 0);
  taosArrayDestroy(secondTopics);

#ifdef CQ_TEST_TOPIC_CAPTURE
  SMnode *mnode = subscribeTestMnode.load();
  ASSERT_NE(mnode, nullptr);
  SMqConsumerObj *consumer = nullptr;
  ASSERT_EQ(mndAcquireConsumer(mnode, consumerId, &consumer), 0);
  char *unexpected = taosStrdup("1.unexpected_current_topic");
  ASSERT_NE(unexpected, nullptr);
  taosWLockLatch(&consumer->lock);
  ASSERT_NE(taosArrayPush(consumer->currentTopics, &unexpected), nullptr);
  taosWUnLockLatch(&consumer->lock);
  unexpected = nullptr;
  mndReleaseConsumer(mnode, consumer);
#endif
  confirm.requestSeq = prepare.requestSeq;
  confirm.opId = secondOp;
  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_SUBSCRIBE_CONFIRM, &confirm, tSerializeSCqSubscribeConfirmReq)),
            TSDB_CODE_TMQ_CQ_STALE_STATE);
#ifdef CQ_TEST_TOPIC_CAPTURE
  ASSERT_EQ(mndAcquireConsumer(mnode, consumerId, &consumer), 0);
  taosRLockLatch(&consumer->lock);
  EXPECT_EQ(consumer->cqLatestOpId, secondOp);
  EXPECT_EQ(consumer->cqLatestStage, CQ_SUB_OP_PENDING);
  taosRUnLockLatch(&consumer->lock);
  taosWLockLatch(&consumer->lock);
  for (int32_t i = 0; i < taosArrayGetSize(consumer->currentTopics); ++i) {
    char *name = static_cast<char *>(taosArrayGetP(consumer->currentTopics, i));
    if (name != nullptr && strcmp(name, "1.unexpected_current_topic") == 0) {
      taosMemoryFree(name);
      taosArrayRemove(consumer->currentTopics, i);
      break;
    }
  }
  taosWUnLockLatch(&consumer->lock);
  mndReleaseConsumer(mnode, consumer);
#endif
}

TEST_F(CqSubscribeRpcTest, ExpiredPendingOperationIsPersistentlyAborted) {
  int64_t instanceId = createTopic("1.cq_expired");
  ASSERT_GT(instanceId, 0);
  SArray *topics = taosArrayInit(1, sizeof(SCqSubscribeTopic));
  ASSERT_NE(topics, nullptr);
  SCqSubscribeTopic topic{};
  tstrncpy(topic.topic, "1.cq_expired", sizeof(topic.topic));
  topic.instanceId = instanceId;
  ASSERT_NE(taosArrayPush(topics, &topic), nullptr);
  SCqSubscribePrepareReq prepare{};
  prepare.protocolVersion = CQ_PROTOCOL_VERSION;
  prepare.consumerId = 0x7734;
  tstrncpy(prepare.cgroup, "expired_group", sizeof(prepare.cgroup));
  prepare.requestSeq = 16;
  prepare.newSetVersion = 1;
  prepare.expiresAtMs = taosGetTimestampMs() + CQ_PENDING_MAX_MS;
  prepare.sessionTimeoutMs = 10000;
  prepare.maxPollIntervalMs = 20000;
  prepare.topics = topics;
  auto *response = send(TDMT_MND_CQ_SUBSCRIBE_PREPARE, &prepare, tSerializeSCqSubscribePrepareReq);
  ASSERT_NE(response, nullptr);
  ASSERT_EQ(response->code, 0);
  SCqSubscribePrepareRsp prepared{};
  ASSERT_EQ(tDeserializeSCqSubscribePrepareRsp(response->pCont, response->contLen, &prepared), 0);
  int64_t opId = prepared.opId;
  tFreeSCqSubscribePrepareRsp(&prepared);
  EXPECT_EQ(resultCode(response), 0);
  taosArrayDestroy(topics);

#ifdef CQ_TEST_TOPIC_CAPTURE
  SMnode *mnode = subscribeTestMnode.load();
  ASSERT_NE(mnode, nullptr);
  ASSERT_NE(mnode->runXnodeWrite, nullptr);
  auto checkTimer = [](SMnode *node, void *arg) -> int32_t {
    const auto *id = static_cast<const int64_t *>(arg);
    auto *op = static_cast<SCqSubscribeOp *>(sdbAcquire(node->pSdb, SDB_CQ_SUBSCRIBE_OP, id));
    if (op == nullptr) return terrno;
    sdbWriteLock(node->pSdb, SDB_CQ_SUBSCRIBE_OP);
    op->expiresAtMs = taosGetTimestampMs() - 1;
    sdbUnLock(node->pSdb, SDB_CQ_SUBSCRIBE_OP);

    std::thread timer([node] { mndDoTimerCheckStatus(node, tsStatusTimeoutMs); });
    timer.join();

    sdbReadLock(node->pSdb, SDB_CQ_SUBSCRIBE_OP);
    EXPECT_EQ(op->stage, CQ_SUB_OP_PENDING);
    sdbUnLock(node->pSdb, SDB_CQ_SUBSCRIBE_OP);
    sdbRelease(node->pSdb, op);
    return 0;
  };
  ASSERT_EQ(mnode->runXnodeWrite(mnode->msgCb.mgmt, checkTimer, &opId), 0);
#endif
  SCqSubscribeStatusReq status{};
  status.protocolVersion = CQ_PROTOCOL_VERSION;
  status.consumerId = prepare.consumerId;
  status.requestSeq = prepare.requestSeq;
  status.opId = opId;
  int32_t stage = CQ_SUB_OP_PENDING;
  for (int32_t attempt = 0; attempt < 60 && stage == CQ_SUB_OP_PENDING; ++attempt) {
    response = send(TDMT_MND_CQ_SUBSCRIBE_STATUS, &status, tSerializeSCqSubscribeStatusReq);
    ASSERT_NE(response, nullptr);
    ASSERT_EQ(response->code, 0);
    SCqSubscribeStatusRsp statusRsp{};
    ASSERT_EQ(tDeserializeSCqSubscribeStatusRsp(response->pCont, response->contLen, &statusRsp), 0);
    stage = statusRsp.stage;
    tFreeSCqSubscribeConfirmRsp(&statusRsp);
    EXPECT_EQ(resultCode(response), 0);
    if (stage == CQ_SUB_OP_PENDING) taosMsleep(100);
  }
  EXPECT_EQ(stage, CQ_SUB_OP_ABORT);

  SArray *retryTopics = taosArrayInit(1, sizeof(SCqSubscribeTopic));
  ASSERT_NE(retryTopics, nullptr);
  ASSERT_NE(taosArrayPush(retryTopics, &topic), nullptr);
  prepare.topics = retryTopics;
  response = send(TDMT_MND_CQ_SUBSCRIBE_PREPARE, &prepare, tSerializeSCqSubscribePrepareReq);
  ASSERT_NE(response, nullptr);
  ASSERT_EQ(response->code, 0) << tstrerror(response->code);
  ASSERT_EQ(tDeserializeSCqSubscribePrepareRsp(response->pCont, response->contLen, &prepared), 0);
  EXPECT_EQ(prepared.opId, opId);
  EXPECT_EQ(prepared.stage, CQ_SUB_OP_ABORT);
  tFreeSCqSubscribePrepareRsp(&prepared);
  EXPECT_EQ(resultCode(response), 0);
  taosArrayDestroy(retryTopics);
}

#ifdef CQ_TEST_TOPIC_CAPTURE
TEST_F(CqSubscribeRpcTest, ExpiryYieldsAfterOneBatch) {
  SMnode *mnode = subscribeTestMnode.load();
  ASSERT_NE(mnode, nullptr);
  auto seedAndQueue = [](SMnode *node, void *) -> int32_t {
    const int64_t future = taosGetTimestampMs() + CQ_PENDING_MAX_MS;
    for (int64_t opId = firstBatchOpId; opId < firstBatchOpId + batchOpCount; ++opId) {
      SCqSubscribeOp op{};
      int32_t code = mndCqInitSubscribeOp(&op, opId, 1, "root", opId, "expiry_batch", 1, CQ_SUB_OP_PENDING, future);
      if (code != 0) return code;
      SSdbRaw *raw = mndCqSubscribeOpActionEncode(&op);
      if (raw == nullptr) return TSDB_CODE_OUT_OF_MEMORY;
      code = sdbSetRawStatus(raw, SDB_STATUS_READY);
      if (code == 0) code = sdbWriteWithoutFree(node->pSdb, raw);
      sdbFreeRaw(raw);
      if (code != 0) return code;
    }

    const int64_t expired = taosGetTimestampMs() - 1;
    std::vector<SCqSubscribeOp *> ops;
    for (int64_t opId = firstBatchOpId; opId < firstBatchOpId + batchOpCount; ++opId) {
      auto *op = static_cast<SCqSubscribeOp *>(sdbAcquire(node->pSdb, SDB_CQ_SUBSCRIBE_OP, &opId));
      if (op == nullptr) {
        for (auto *held : ops) sdbRelease(node->pSdb, held);
        return terrno;
      }
      ops.push_back(op);
    }
    firstExpiryBatch.store(0);
    observeExpiryBatch.store(true);
    sdbWriteLock(node->pSdb, SDB_CQ_SUBSCRIBE_OP);
    for (auto *op : ops) op->expiresAtMs = expired;
    sdbUnLock(node->pSdb, SDB_CQ_SUBSCRIBE_OP);
    for (auto *op : ops) sdbRelease(node->pSdb, op);
    std::thread timer([node] { mndDoTimerCheckStatus(node, tsStatusTimeoutMs); });
    timer.join();
    return 0;
  };

  ASSERT_EQ(mnode->runXnodeWrite(mnode->msgCb.mgmt, seedAndQueue, nullptr), 0);
  int32_t aborted = 0;
  for (int32_t attempt = 0; attempt < 100; ++attempt) {
    aborted = countAbortedBatchOps(mnode);
    if (aborted == batchOpCount && firstExpiryBatch.load() != 0) break;
    taosMsleep(100);
  }
  observeExpiryBatch.store(false);
  EXPECT_GT(firstExpiryBatch.load(), 0);
  EXPECT_LT(firstExpiryBatch.load(), batchOpCount);
  EXPECT_EQ(aborted, batchOpCount);
}
#endif

TEST_F(CqSubscribeRpcTest, CqCommitPersistsOwnerScopedSavedOffset) {
  const char *topicName = "1.cq_commit_rpc";
  int64_t instanceId = createTopic(topicName);
  ASSERT_GT(instanceId, 0);
  const int64_t consumerId = 0x6c01;
  const char *cgroup = "commit_group";

  SArray *topics = taosArrayInit(1, sizeof(SCqSubscribeTopic));
  ASSERT_NE(topics, nullptr);
  SCqSubscribeTopic topic{};
  tstrncpy(topic.topic, topicName, sizeof(topic.topic));
  topic.instanceId = instanceId;
  ASSERT_NE(taosArrayPush(topics, &topic), nullptr);

  SCqSubscribePrepareReq prepare{};
  prepare.protocolVersion = CQ_PROTOCOL_VERSION;
  prepare.consumerId = consumerId;
  tstrncpy(prepare.cgroup, cgroup, sizeof(prepare.cgroup));
  prepare.requestSeq = 301;
  prepare.newSetVersion = 1;
  prepare.expiresAtMs = taosGetTimestampMs() + 60000;
  prepare.sessionTimeoutMs = 10000;
  prepare.maxPollIntervalMs = 20000;
  prepare.topics = topics;
  auto *response = send(TDMT_MND_CQ_SUBSCRIBE_PREPARE, &prepare, tSerializeSCqSubscribePrepareReq);
  ASSERT_NE(response, nullptr);
  ASSERT_EQ(response->code, 0);
  SCqSubscribePrepareRsp prepared{};
  ASSERT_EQ(tDeserializeSCqSubscribePrepareRsp(response->pCont, response->contLen, &prepared), 0);
  int64_t opId = prepared.opId;
  tFreeSCqSubscribePrepareRsp(&prepared);
  EXPECT_EQ(resultCode(response), 0);
  taosArrayDestroy(topics);

  SCqSubscribeConfirmReq confirm{};
  confirm.protocolVersion = CQ_PROTOCOL_VERSION;
  confirm.consumerId = consumerId;
  confirm.requestSeq = prepare.requestSeq;
  confirm.opId = opId;
  response = send(TDMT_MND_CQ_SUBSCRIBE_CONFIRM, &confirm, tSerializeSCqSubscribeConfirmReq);
  ASSERT_NE(response, nullptr);
  ASSERT_EQ(response->code, 0);
  SCqSubscribeConfirmRsp confirmed{};
  ASSERT_EQ(tDeserializeSCqSubscribeConfirmRsp(response->pCont, response->contLen, &confirmed), 0);
  ASSERT_EQ(taosArrayGetSize(confirmed.topics), 1);
  const auto *confirmedTopic = static_cast<const SCqSubscribeTopic *>(taosArrayGet(confirmed.topics, 0));
  ASSERT_NE(confirmedTopic, nullptr);
  int64_t ownerEpoch = confirmedTopic->ownerEpoch;
  ASSERT_GT(ownerEpoch, 0);
  tFreeSCqSubscribeConfirmRsp(&confirmed);
  EXPECT_EQ(resultCode(response), 0);

  auto readPosition = [&]() {
    SCqPositionReq position{};
    position.protocolVersion = CQ_PROTOCOL_VERSION;
    position.consumerId = consumerId;
    position.requestSeq = 302;
    position.initSeq = 1;
    position.instanceId = instanceId;
    position.ownerEpoch = ownerEpoch;
    position.purpose = CQ_POSITION_FOR_COMMITTED;
    tstrncpy(position.cgroup, cgroup, sizeof(position.cgroup));
    tstrncpy(position.topic, topicName, sizeof(position.topic));
    auto *rsp = send(TDMT_MND_CQ_POSITION, &position, tSerializeSCqPositionReq);
    EXPECT_NE(rsp, nullptr);
    if (rsp == nullptr) return SCqPositionRsp{};
    EXPECT_EQ(rsp->code, 0);
    SCqPositionRsp decoded{};
    EXPECT_EQ(tDeserializeSCqPositionRsp(rsp->pCont, rsp->contLen, &decoded), 0);
    EXPECT_EQ(resultCode(rsp), 0);
    return decoded;
  };

  SCqPositionRsp initial = readPosition();
  EXPECT_FALSE(initial.hasSaved);

  SCqCommitReq commit{};
  commit.protocolVersion = CQ_PROTOCOL_VERSION;
  commit.consumerId = consumerId;
  commit.requestSeq = 303;
  commit.instanceId = instanceId;
  commit.ownerEpoch = ownerEpoch;
  commit.precision = TSDB_TIME_PRECISION_MILLI;
  commit.offset = 100;
  tstrncpy(commit.cgroup, cgroup, sizeof(commit.cgroup));
  tstrncpy(commit.topic, topicName, sizeof(commit.topic));
#ifdef CQ_TEST_TOPIC_CAPTURE
  SMnode *mnode = subscribeTestMnode.load();
  ASSERT_NE(mnode, nullptr);
  ASSERT_NE(mnode->msgFp[TMSG_INDEX(TDMT_MND_CQ_COMMIT)], nullptr);
#endif
  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_COMMIT, &commit, tSerializeSCqCommitReq)), 0);

  SCqPositionRsp saved = readPosition();
  EXPECT_TRUE(saved.hasSaved);
  EXPECT_EQ(saved.savedOffset, 100);
  EXPECT_GT(saved.stateVersion, initial.stateVersion);

  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_COMMIT, &commit, tSerializeSCqCommitReq)), 0);
  SCqPositionRsp sameValue = readPosition();
  EXPECT_TRUE(sameValue.hasSaved);
  EXPECT_EQ(sameValue.savedOffset, 100);
  EXPECT_EQ(sameValue.stateVersion, saved.stateVersion);

  SCqCommitReq staleSeq = commit;
  staleSeq.requestSeq = 302;
  staleSeq.offset = 50;
  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_COMMIT, &staleSeq, tSerializeSCqCommitReq)),
            TSDB_CODE_TMQ_CQ_STALE_STATE);
  SCqPositionRsp afterStaleSeq = readPosition();
  EXPECT_TRUE(afterStaleSeq.hasSaved);
  EXPECT_EQ(afterStaleSeq.savedOffset, 100);
  EXPECT_EQ(afterStaleSeq.stateVersion, saved.stateVersion);

  SCqCommitReq stale = commit;
  stale.requestSeq = 304;
  stale.ownerEpoch += 1;
  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_COMMIT, &stale, tSerializeSCqCommitReq)),
            TSDB_CODE_TMQ_CQ_STALE_STATE);

  SCqCommitReq wrongPrecision = commit;
  wrongPrecision.requestSeq = 305;
  wrongPrecision.precision = TSDB_TIME_PRECISION_MICRO;
  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_COMMIT, &wrongPrecision, tSerializeSCqCommitReq)),
            TSDB_CODE_TMQ_CQ_PRECISION_CHANGED);
  SCqPositionRsp unchanged = readPosition();
  EXPECT_TRUE(unchanged.hasSaved);
  EXPECT_EQ(unchanged.savedOffset, 100);
  EXPECT_EQ(unchanged.stateVersion, saved.stateVersion);

  EXPECT_EQ(dropTopic(topicName), 0);
}

TEST_F(CqSubscribeRpcTest, CqSeekTopicPersistsEveryActiveGroupAtomically) {
  const char *topicName = "1.cq_seek_rpc";
  int64_t instanceId = createTopic(topicName);
  ASSERT_GT(instanceId, 0);

  auto subscribe = [&](int64_t consumerId, const char *cgroup, int64_t requestSeq,
                       const char *targetTopic = nullptr, int64_t targetInstance = 0) {
    const char *selectedTopic = targetTopic == nullptr ? topicName : targetTopic;
    int64_t selectedInstance = targetTopic == nullptr ? instanceId : targetInstance;
    SArray *topics = taosArrayInit(1, sizeof(SCqSubscribeTopic));
    EXPECT_NE(topics, nullptr);
    SCqSubscribeTopic topic{};
    tstrncpy(topic.topic, selectedTopic, sizeof(topic.topic));
    topic.instanceId = selectedInstance;
    EXPECT_NE(taosArrayPush(topics, &topic), nullptr);

    SCqSubscribePrepareReq prepare{};
    prepare.protocolVersion = CQ_PROTOCOL_VERSION;
    prepare.consumerId = consumerId;
    tstrncpy(prepare.cgroup, cgroup, sizeof(prepare.cgroup));
    prepare.requestSeq = requestSeq;
    prepare.newSetVersion = 1;
    prepare.expiresAtMs = taosGetTimestampMs() + 60000;
    prepare.sessionTimeoutMs = 10000;
    prepare.maxPollIntervalMs = 20000;
    prepare.topics = topics;
    auto *response = send(TDMT_MND_CQ_SUBSCRIBE_PREPARE, &prepare, tSerializeSCqSubscribePrepareReq);
    EXPECT_NE(response, nullptr);
    if (response == nullptr || response->code != 0) return int64_t{0};
    SCqSubscribePrepareRsp prepared{};
    EXPECT_EQ(tDeserializeSCqSubscribePrepareRsp(response->pCont, response->contLen, &prepared), 0);
    int64_t opId = prepared.opId;
    tFreeSCqSubscribePrepareRsp(&prepared);
    EXPECT_EQ(resultCode(response), 0);
    taosArrayDestroy(topics);

    SCqSubscribeConfirmReq confirm{};
    confirm.protocolVersion = CQ_PROTOCOL_VERSION;
    confirm.consumerId = consumerId;
    confirm.requestSeq = requestSeq;
    confirm.opId = opId;
    response = send(TDMT_MND_CQ_SUBSCRIBE_CONFIRM, &confirm, tSerializeSCqSubscribeConfirmReq);
    EXPECT_NE(response, nullptr);
    if (response == nullptr || response->code != 0) return int64_t{0};
    SCqSubscribeConfirmRsp confirmed{};
    EXPECT_EQ(tDeserializeSCqSubscribeConfirmRsp(response->pCont, response->contLen, &confirmed), 0);
    int64_t ownerEpoch = 0;
    if (taosArrayGetSize(confirmed.topics) == 1) {
      ownerEpoch =
          static_cast<const SCqSubscribeTopic *>(taosArrayGet(confirmed.topics, 0))->ownerEpoch;
    }
    tFreeSCqSubscribeConfirmRsp(&confirmed);
    EXPECT_EQ(resultCode(response), 0);
    return ownerEpoch;
  };

  const int64_t firstConsumer = 0x7101;
  const int64_t secondConsumer = 0x7102;
  int64_t firstOwner = subscribe(firstConsumer, "seek_group_a", 401);
  int64_t secondOwner = subscribe(secondConsumer, "seek_group_b", 402);
  ASSERT_GT(firstOwner, 0);
  ASSERT_GT(secondOwner, 0);

  auto readSaved = [&](int64_t consumerId, const char *cgroup, int64_t ownerEpoch, int64_t requestSeq) {
    SCqPositionReq position{};
    position.protocolVersion = CQ_PROTOCOL_VERSION;
    position.consumerId = consumerId;
    position.requestSeq = requestSeq;
    position.initSeq = 1;
    position.instanceId = instanceId;
    position.ownerEpoch = ownerEpoch;
    position.purpose = CQ_POSITION_FOR_COMMITTED;
    tstrncpy(position.cgroup, cgroup, sizeof(position.cgroup));
    tstrncpy(position.topic, topicName, sizeof(position.topic));
    auto *response = send(TDMT_MND_CQ_POSITION, &position, tSerializeSCqPositionReq);
    EXPECT_NE(response, nullptr);
    if (response == nullptr) return SCqPositionRsp{};
    EXPECT_EQ(response->code, 0);
    SCqPositionRsp decoded{};
    EXPECT_EQ(tDeserializeSCqPositionRsp(response->pCont, response->contLen, &decoded), 0);
    EXPECT_EQ(resultCode(response), 0);
    return decoded;
  };

  SCqPositionRsp initial = readSaved(firstConsumer, "seek_group_a", firstOwner, 403);
  EXPECT_FALSE(initial.hasSaved);

  SCqSeekReq seek{};
  seek.protocolVersion = CQ_PROTOCOL_VERSION;
  seek.instanceId = instanceId;
  seek.precision = TSDB_TIME_PRECISION_MILLI;
  seek.offset = 250;
  tstrncpy(seek.topic, topicName, sizeof(seek.topic));
  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_SEEK_TOPIC, &seek, tSerializeSCqSeekReq)), 0);

  SCqPositionRsp firstSaved = readSaved(firstConsumer, "seek_group_a", firstOwner, 404);
  SCqPositionRsp secondSaved = readSaved(secondConsumer, "seek_group_b", secondOwner, 405);
  EXPECT_TRUE(firstSaved.hasSaved);
  EXPECT_TRUE(secondSaved.hasSaved);
  EXPECT_EQ(firstSaved.savedOffset, 250);
  EXPECT_EQ(secondSaved.savedOffset, 250);

  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_SEEK_TOPIC, &seek, tSerializeSCqSeekReq)), 0);
  SCqPositionRsp firstRetried = readSaved(firstConsumer, "seek_group_a", firstOwner, 406);
  SCqPositionRsp secondRetried = readSaved(secondConsumer, "seek_group_b", secondOwner, 407);
  EXPECT_EQ(firstRetried.stateVersion, firstSaved.stateVersion);
  EXPECT_EQ(secondRetried.stateVersion, secondSaved.stateVersion);

  SCqSeekReq stale = seek;
  stale.instanceId += 1;
  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_SEEK_TOPIC, &stale, tSerializeSCqSeekReq)),
            TSDB_CODE_TMQ_CQ_STALE_STATE);

  SCqSeekReq wrongPrecision = seek;
  wrongPrecision.precision = TSDB_TIME_PRECISION_MICRO;
  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_SEEK_TOPIC, &wrongPrecision, tSerializeSCqSeekReq)),
            TSDB_CODE_TMQ_CQ_PRECISION_CHANGED);

  ASSERT_TRUE(createUser("cq_seek_intruder", "CqSeek_123"));
  TestClient intruder;
  ASSERT_TRUE(intruder.Init("cq_seek_intruder", "CqSeek_123"));
  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_SEEK_TOPIC, &seek, tSerializeSCqSeekReq, &intruder)),
            TSDB_CODE_MND_NO_RIGHTS);
  intruder.Cleanup();

  int64_t noGroupInstance = createTopic("1.cq_seek_no_group");
  ASSERT_GT(noGroupInstance, 0);
  SCqSeekReq noGroup = seek;
  noGroup.instanceId = noGroupInstance;
  tstrncpy(noGroup.topic, "1.cq_seek_no_group", sizeof(noGroup.topic));
  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_SEEK_TOPIC, &noGroup, tSerializeSCqSeekReq)),
            TSDB_CODE_TMQ_CQ_NO_GROUP);

  int64_t boundedInstance = createTopicWithEnd("1.cq_seek_bounded", 300);
  ASSERT_GT(boundedInstance, 0);
  int64_t boundedOwner =
      subscribe(0x7103, "seek_bounded_group", 408, "1.cq_seek_bounded", boundedInstance);
  ASSERT_GT(boundedOwner, 0);
  SCqSeekReq bounded = seek;
  bounded.instanceId = boundedInstance;
  bounded.offset = 350;
  tstrncpy(bounded.topic, "1.cq_seek_bounded", sizeof(bounded.topic));
  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_SEEK_TOPIC, &bounded, tSerializeSCqSeekReq)), 0);

  EXPECT_EQ(dropTopic(topicName), 0);
  EXPECT_EQ(dropTopic("1.cq_seek_no_group"), 0);
  EXPECT_EQ(dropTopic("1.cq_seek_bounded"), 0);
}

TEST(CqHeartbeatMessage, RoundTripsVersionedReports) {
  SMqHbReq request{};
  request.consumerId = 0x7104;
  request.epoch = 3;
  request.pollFlag = 1;
  request.cqVersion = CQ_HEARTBEAT_VERSION;
  request.topics = taosArrayInit(0, sizeof(TopicOffsetRows));
  request.cqReports = taosArrayInit(1, sizeof(SCqHbReport));
  ASSERT_NE(request.topics, nullptr);
  ASSERT_NE(request.cqReports, nullptr);
  SCqHbReport report{};
  tstrncpy(report.topic, "1.cq_hb_roundtrip", sizeof(report.topic));
  report.instanceId = 11;
  report.ownerEpoch = 12;
  report.consumerId = request.consumerId;
  report.precision = TSDB_TIME_PRECISION_MICRO;
  report.readOffset = 13;
  report.rows = 14;
  report.reportSeq = 15;
  ASSERT_NE(taosArrayPush(request.cqReports, &report), nullptr);

  int32_t length = tSerializeSMqHbReq(nullptr, 0, &request);
  ASSERT_GT(length, 0);
  std::vector<uint8_t> bytes(length);
  ASSERT_EQ(tSerializeSMqHbReq(bytes.data(), length, &request), length);

  SMqHbReq decoded{};
  ASSERT_EQ(tDeserializeSMqHbReq(bytes.data(), length, &decoded), 0);
  EXPECT_EQ(decoded.consumerId, request.consumerId);
  EXPECT_EQ(decoded.epoch, request.epoch);
  EXPECT_EQ(decoded.pollFlag, request.pollFlag);
  EXPECT_EQ(decoded.cqVersion, CQ_HEARTBEAT_VERSION);
  ASSERT_NE(decoded.cqReports, nullptr);
  ASSERT_EQ(taosArrayGetSize(decoded.cqReports), 1);
  const auto *decodedReport = static_cast<const SCqHbReport *>(taosArrayGet(decoded.cqReports, 0));
  ASSERT_NE(decodedReport, nullptr);
  EXPECT_STREQ(decodedReport->topic, report.topic);
  EXPECT_EQ(decodedReport->instanceId, report.instanceId);
  EXPECT_EQ(decodedReport->ownerEpoch, report.ownerEpoch);
  EXPECT_EQ(decodedReport->consumerId, report.consumerId);
  EXPECT_EQ(decodedReport->precision, report.precision);
  EXPECT_EQ(decodedReport->readOffset, report.readOffset);
  EXPECT_EQ(decodedReport->rows, report.rows);
  EXPECT_EQ(decodedReport->reportSeq, report.reportSeq);
  tDestroySMqHbReq(&decoded);
  tDestroySMqHbReq(&request);
}

TEST_F(CqSubscribeRpcTest, CqHeartbeatReportUsesCurrentOwnerAndIgnoresStaleSequence) {
  const char *topicName = "1.cq_heartbeat_report";
  int64_t instanceId = createTopic(topicName);
  ASSERT_GT(instanceId, 0);
  const int64_t consumerId = 0x7105;
  const char *cgroup = "heartbeat_report_group";

  SArray *topics = taosArrayInit(1, sizeof(SCqSubscribeTopic));
  ASSERT_NE(topics, nullptr);
  SCqSubscribeTopic topic{};
  tstrncpy(topic.topic, topicName, sizeof(topic.topic));
  topic.instanceId = instanceId;
  ASSERT_NE(taosArrayPush(topics, &topic), nullptr);

  SCqSubscribePrepareReq prepare{};
  prepare.protocolVersion = CQ_PROTOCOL_VERSION;
  prepare.consumerId = consumerId;
  tstrncpy(prepare.cgroup, cgroup, sizeof(prepare.cgroup));
  prepare.requestSeq = 501;
  prepare.newSetVersion = 1;
  prepare.expiresAtMs = taosGetTimestampMs() + 60000;
  prepare.sessionTimeoutMs = 10000;
  prepare.maxPollIntervalMs = 20000;
  prepare.topics = topics;
  auto *response = send(TDMT_MND_CQ_SUBSCRIBE_PREPARE, &prepare, tSerializeSCqSubscribePrepareReq);
  ASSERT_NE(response, nullptr);
  ASSERT_EQ(response->code, 0);
  SCqSubscribePrepareRsp prepared{};
  ASSERT_EQ(tDeserializeSCqSubscribePrepareRsp(response->pCont, response->contLen, &prepared), 0);
  int64_t opId = prepared.opId;
  tFreeSCqSubscribePrepareRsp(&prepared);
  EXPECT_EQ(resultCode(response), 0);
  taosArrayDestroy(topics);

  SCqSubscribeConfirmReq confirm{};
  confirm.protocolVersion = CQ_PROTOCOL_VERSION;
  confirm.consumerId = consumerId;
  confirm.requestSeq = prepare.requestSeq;
  confirm.opId = opId;
  response = send(TDMT_MND_CQ_SUBSCRIBE_CONFIRM, &confirm, tSerializeSCqSubscribeConfirmReq);
  ASSERT_NE(response, nullptr);
  ASSERT_EQ(response->code, 0);
  SCqSubscribeConfirmRsp confirmed{};
  ASSERT_EQ(tDeserializeSCqSubscribeConfirmRsp(response->pCont, response->contLen, &confirmed), 0);
  ASSERT_EQ(taosArrayGetSize(confirmed.topics), 1);
  const auto *confirmedTopic = static_cast<const SCqSubscribeTopic *>(taosArrayGet(confirmed.topics, 0));
  ASSERT_NE(confirmedTopic, nullptr);
  int64_t ownerEpoch = confirmedTopic->ownerEpoch;
  tFreeSCqSubscribeConfirmRsp(&confirmed);
  EXPECT_EQ(resultCode(response), 0);

  SMqHbReq heartbeat{};
  heartbeat.consumerId = consumerId;
  heartbeat.epoch = 1;
  heartbeat.pollFlag = 1;
  heartbeat.cqVersion = CQ_HEARTBEAT_VERSION;
  heartbeat.topics = taosArrayInit(0, sizeof(TopicOffsetRows));
  heartbeat.cqReports = taosArrayInit(1, sizeof(SCqHbReport));
  ASSERT_NE(heartbeat.topics, nullptr);
  ASSERT_NE(heartbeat.cqReports, nullptr);
  SCqHbReport report{};
  tstrncpy(report.topic, topicName, sizeof(report.topic));
  report.instanceId = instanceId;
  report.ownerEpoch = ownerEpoch;
  report.consumerId = consumerId;
  report.precision = TSDB_TIME_PRECISION_MILLI;
  report.readOffset = 70;
  report.rows = 9;
  report.reportSeq = 1;
  ASSERT_NE(taosArrayPush(heartbeat.cqReports, &report), nullptr);
  EXPECT_EQ(resultCode(send(TDMT_MND_TMQ_HB, &heartbeat, tSerializeSMqHbReq)), 0);

  SCqHbReport stale = report;
  stale.readOffset = 90;
  stale.rows = 10;
  stale.reportSeq = 1;
  taosArraySet(heartbeat.cqReports, 0, &stale);
  stale.ownerEpoch = ownerEpoch + 1;
  stale.reportSeq = 2;
  stale.readOffset = 100;
  stale.rows = 20;
  taosArraySet(heartbeat.cqReports, 0, &stale);

#ifdef CQ_TEST_TOPIC_CAPTURE
  SMnode *mnode = subscribeTestMnode.load();
  ASSERT_NE(mnode, nullptr);
  SMqConsumerObj *consumer = nullptr;
  ASSERT_EQ(mndAcquireConsumer(mnode, consumerId, &consumer), 0);
  taosArraySet(heartbeat.cqReports, 0, &report);
  stale = report;
  stale.reportSeq = 1;
  stale.readOffset = 80;
  stale.rows = 10;
  EXPECT_EQ(mndCqUpdateHeartbeatReports(mnode, consumer, heartbeat.cqReports), 0);
  taosArraySet(heartbeat.cqReports, 0, &stale);
  EXPECT_EQ(mndCqUpdateHeartbeatReports(mnode, consumer, heartbeat.cqReports), 0);
  stale.ownerEpoch = ownerEpoch + 1;
  stale.reportSeq = 2;
  stale.readOffset = 100;
  stale.rows = 20;
  taosArraySet(heartbeat.cqReports, 0, &stale);
  EXPECT_EQ(mndCqUpdateHeartbeatReports(mnode, consumer, heartbeat.cqReports), 0);
  mndReleaseConsumer(mnode, consumer);

  SCqHbReport runtimeReport{};
  ASSERT_EQ(mndCqGetHeartbeatReport(instanceId, cgroup, &runtimeReport), 0);
  EXPECT_STREQ(runtimeReport.topic, topicName);
  EXPECT_EQ(runtimeReport.reportSeq, 1);
  EXPECT_EQ(runtimeReport.readOffset, 70);
  EXPECT_EQ(runtimeReport.rows, 9);
  EXPECT_EQ(runtimeReport.precision, TSDB_TIME_PRECISION_MILLI);
#endif

  tDestroySMqHbReq(&heartbeat);
  SMDropCgroupReq forceDrop{};
  tstrncpy(forceDrop.topic, topicName, sizeof(forceDrop.topic));
  tstrncpy(forceDrop.cgroup, cgroup, sizeof(forceDrop.cgroup));
  forceDrop.force = 1;
  EXPECT_EQ(resultCode(send(TDMT_MND_TMQ_DROP_CGROUP, &forceDrop, tSerializeSMDropCgroupReq)), 0);
#ifdef CQ_TEST_TOPIC_CAPTURE
  SMqTopicObj *topicObj = nullptr;
  SCqTopicState *state = nullptr;
  ASSERT_EQ(mndCqAcquirePair(mnode, topicName, &topicObj, &state), 0);
  taosRLockLatch(&state->lock);
  const SCqGroupState *group = nullptr;
  for (int32_t i = 0; i < taosArrayGetSize(state->groups); ++i) {
    const auto *candidate = static_cast<const SCqGroupState *>(taosArrayGet(state->groups, i));
    if (strcmp(candidate->group, cgroup) == 0) {
      group = candidate;
      break;
    }
  }
  ASSERT_NE(group, nullptr);
  EXPECT_FALSE(group->active);
  EXPECT_FALSE(group->hasSaved);
  taosRUnLockLatch(&state->lock);
  sdbRelease(mnode->pSdb, state);
  mndReleaseTopic(mnode, topicObj);
  SCqHbReport clearedReport{};
  EXPECT_NE(mndCqGetHeartbeatReport(instanceId, cgroup, &clearedReport), 0);
#endif
  EXPECT_EQ(dropTopic(topicName), 0);
}

TEST_F(CqSubscribeRpcTest, LegacySubscribeRejectsCqTopicAndRetiredIdentity) {
  int64_t instanceId = createTopic("1.cq_legacy_subscribe");
  ASSERT_GT(instanceId, 0);
  SCMSubscribeReq subscribe{};
  subscribe.consumerId = 0x8834;
  tstrncpy(subscribe.cgroup, "legacy_group", sizeof(subscribe.cgroup));
  tstrncpy(subscribe.user, "root", sizeof(subscribe.user));
  subscribe.sessionTimeoutMs = 10000;
  subscribe.maxPollIntervalMs = 20000;
  subscribe.topicNames = taosArrayInit(1, sizeof(void *));
  ASSERT_NE(subscribe.topicNames, nullptr);
  char *name = taosStrdup("1.cq_legacy_subscribe");
  ASSERT_NE(name, nullptr);
  ASSERT_NE(taosArrayPush(subscribe.topicNames, &name), nullptr);
  int32_t length = tSerializeSCMSubscribeReq(nullptr, &subscribe);
  ASSERT_GT(length, 0);
  void *payload = rpcMallocCont(length);
  ASSERT_NE(payload, nullptr);
  void *cursor = payload;
  ASSERT_EQ(tSerializeSCMSubscribeReq(&cursor, &subscribe), length);
  auto *response = server.SendReq(TDMT_MND_TMQ_SUBSCRIBE, payload, length);
  ASSERT_NE(response, nullptr);
  EXPECT_EQ(response->code, TSDB_CODE_TMQ_CQ_NOT_SUPPORTED) << tstrerror(response->code);
  EXPECT_EQ(resultCode(response), TSDB_CODE_TMQ_CQ_NOT_SUPPORTED);
  taosArrayDestroyP(subscribe.topicNames, nullptr);
}

TEST_F(CqSubscribeRpcTest, EmptySubscriptionReleasesCqOwnerButKeepsLiveIdentity) {
  int64_t instanceId = createTopic("1.cq_to_empty");
  ASSERT_GT(instanceId, 0);
  SArray *topics = taosArrayInit(1, sizeof(SCqSubscribeTopic));
  ASSERT_NE(topics, nullptr);
  SCqSubscribeTopic topic{};
  tstrncpy(topic.topic, "1.cq_to_empty", sizeof(topic.topic));
  topic.instanceId = instanceId;
  ASSERT_NE(taosArrayPush(topics, &topic), nullptr);
  SCqSubscribePrepareReq prepare{};
  prepare.protocolVersion = CQ_PROTOCOL_VERSION;
  prepare.consumerId = 0x9934;
  tstrncpy(prepare.cgroup, "empty_group", sizeof(prepare.cgroup));
  prepare.requestSeq = 17;
  prepare.newSetVersion = 1;
  prepare.expiresAtMs = taosGetTimestampMs() + 60000;
  prepare.sessionTimeoutMs = 10000;
  prepare.maxPollIntervalMs = 20000;
  prepare.topics = topics;
  auto *response = send(TDMT_MND_CQ_SUBSCRIBE_PREPARE, &prepare, tSerializeSCqSubscribePrepareReq);
  ASSERT_NE(response, nullptr);
  ASSERT_EQ(response->code, 0);
  SCqSubscribePrepareRsp prepared{};
  ASSERT_EQ(tDeserializeSCqSubscribePrepareRsp(response->pCont, response->contLen, &prepared), 0);
  int64_t opId = prepared.opId;
  tFreeSCqSubscribePrepareRsp(&prepared);
  EXPECT_EQ(resultCode(response), 0);
  taosArrayDestroy(topics);
  SCqSubscribeConfirmReq confirm{};
  confirm.protocolVersion = CQ_PROTOCOL_VERSION;
  confirm.consumerId = prepare.consumerId;
  confirm.requestSeq = prepare.requestSeq;
  confirm.opId = opId;
  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_SUBSCRIBE_CONFIRM, &confirm, tSerializeSCqSubscribeConfirmReq)), 0);

  SMDropCgroupReq activeDrop{};
  tstrncpy(activeDrop.topic, "1.cq_to_empty", sizeof(activeDrop.topic));
  tstrncpy(activeDrop.cgroup, prepare.cgroup, sizeof(activeDrop.cgroup));
  EXPECT_EQ(resultCode(send(TDMT_MND_TMQ_DROP_CGROUP, &activeDrop, tSerializeSMDropCgroupReq)),
            TSDB_CODE_MND_CGROUP_USED);

  SArray *empty = taosArrayInit(0, sizeof(SCqSubscribeTopic));
  prepare.requestSeq = 18;
  prepare.oldSetVersion = 1;
  prepare.newSetVersion = 2;
  prepare.topics = empty;
  response = send(TDMT_MND_CQ_SUBSCRIBE_PREPARE, &prepare, tSerializeSCqSubscribePrepareReq);
  ASSERT_NE(response, nullptr);
  ASSERT_EQ(response->code, 0);
  ASSERT_EQ(tDeserializeSCqSubscribePrepareRsp(response->pCont, response->contLen, &prepared), 0);
  opId = prepared.opId;
  tFreeSCqSubscribePrepareRsp(&prepared);
  EXPECT_EQ(resultCode(response), 0);
  taosArrayDestroy(empty);
  confirm.requestSeq = prepare.requestSeq;
  confirm.opId = opId;
  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_SUBSCRIBE_CONFIRM, &confirm, tSerializeSCqSubscribeConfirmReq)), 0);

#ifdef CQ_TEST_TOPIC_CAPTURE
  SMnode *mnode = subscribeTestMnode.load();
  SMqTopicObj *topicObj = nullptr;
  SCqTopicState *state = nullptr;
  ASSERT_EQ(mndCqAcquirePair(mnode, "1.cq_to_empty", &topicObj, &state), 0);
  taosRLockLatch(&state->lock);
  bool released = true;
  for (int32_t i = 0; i < taosArrayGetSize(state->groups); ++i) {
    const SCqGroupState *group = static_cast<SCqGroupState *>(taosArrayGet(state->groups, i));
    if (strcmp(group->group, prepare.cgroup) == 0 &&
        (group->consumerId != 0 || group->ownerEpoch != 0)) {
      released = false;
    }
  }
  taosRUnLockLatch(&state->lock);
  EXPECT_TRUE(released);
  sdbRelease(mnode->pSdb, state);
  mndReleaseTopic(mnode, topicObj);
  SCqConsumerIdentity *identity =
      static_cast<SCqConsumerIdentity *>(sdbAcquire(mnode->pSdb, SDB_CQ_CONSUMER_IDENTITY, &prepare.consumerId));
  ASSERT_NE(identity, nullptr);
  EXPECT_FALSE(identity->retired);
  sdbRelease(mnode->pSdb, identity);
#endif

  EXPECT_EQ(resultCode(send(TDMT_MND_TMQ_DROP_CGROUP, &activeDrop, tSerializeSMDropCgroupReq)), 0);
#ifdef CQ_TEST_TOPIC_CAPTURE
  ASSERT_EQ(mndCqAcquirePair(mnode, "1.cq_to_empty", &topicObj, &state), 0);
  taosRLockLatch(&state->lock);
  const SCqGroupState *dropped = nullptr;
  for (int32_t i = 0; i < taosArrayGetSize(state->groups); ++i) {
    const auto *candidate = static_cast<const SCqGroupState *>(taosArrayGet(state->groups, i));
    if (strcmp(candidate->group, prepare.cgroup) == 0) {
      dropped = candidate;
      break;
    }
  }
  ASSERT_NE(dropped, nullptr);
  EXPECT_FALSE(dropped->active);
  EXPECT_FALSE(dropped->hasSaved);
  taosRUnLockLatch(&state->lock);
  sdbRelease(mnode->pSdb, state);
  mndReleaseTopic(mnode, topicObj);
#endif
}

TEST_F(CqSubscribeRpcTest, StaleClearPreservesLiveConsumerAndRetirementReleasesPublishedOwner) {
  int64_t publishedInstance = createTopic("1.cq_retire_published");
  int64_t pendingInstance = createTopic("1.cq_retire_pending");
  ASSERT_GT(publishedInstance, 0);
  ASSERT_GT(pendingInstance, 0);
  const int64_t consumerId = 0xa134;
  const char *cgroup = "retire_published_group";

  SArray *publishedTopics = taosArrayInit(1, sizeof(SCqSubscribeTopic));
  ASSERT_NE(publishedTopics, nullptr);
  SCqSubscribeTopic publishedTopic{};
  tstrncpy(publishedTopic.topic, "1.cq_retire_published", sizeof(publishedTopic.topic));
  publishedTopic.instanceId = publishedInstance;
  ASSERT_NE(taosArrayPush(publishedTopics, &publishedTopic), nullptr);
  SCqSubscribePrepareReq prepare{};
  prepare.protocolVersion = CQ_PROTOCOL_VERSION;
  prepare.consumerId = consumerId;
  tstrncpy(prepare.cgroup, cgroup, sizeof(prepare.cgroup));
  prepare.requestSeq = 190;
  prepare.newSetVersion = 1;
  prepare.expiresAtMs = taosGetTimestampMs() + 60000;
  prepare.sessionTimeoutMs = 10000;
  prepare.maxPollIntervalMs = 20000;
  prepare.topics = publishedTopics;
  auto *response = send(TDMT_MND_CQ_SUBSCRIBE_PREPARE, &prepare, tSerializeSCqSubscribePrepareReq);
  ASSERT_NE(response, nullptr);
  ASSERT_EQ(response->code, 0);
  SCqSubscribePrepareRsp prepared{};
  ASSERT_EQ(tDeserializeSCqSubscribePrepareRsp(response->pCont, response->contLen, &prepared), 0);
  int64_t publishedOp = prepared.opId;
  tFreeSCqSubscribePrepareRsp(&prepared);
  EXPECT_EQ(resultCode(response), 0);
  taosArrayDestroy(publishedTopics);
  SCqSubscribeConfirmReq confirm{};
  confirm.protocolVersion = CQ_PROTOCOL_VERSION;
  confirm.consumerId = consumerId;
  confirm.requestSeq = prepare.requestSeq;
  confirm.opId = publishedOp;
  ASSERT_EQ(resultCode(send(TDMT_MND_CQ_SUBSCRIBE_CONFIRM, &confirm, tSerializeSCqSubscribeConfirmReq)), 0);

  SArray *pendingTopics = taosArrayInit(1, sizeof(SCqSubscribeTopic));
  ASSERT_NE(pendingTopics, nullptr);
  SCqSubscribeTopic pendingTopic{};
  tstrncpy(pendingTopic.topic, "1.cq_retire_pending", sizeof(pendingTopic.topic));
  pendingTopic.instanceId = pendingInstance;
  ASSERT_NE(taosArrayPush(pendingTopics, &pendingTopic), nullptr);
  prepare.requestSeq = 191;
  prepare.oldSetVersion = 1;
  prepare.newSetVersion = 2;
  prepare.topics = pendingTopics;
  response = send(TDMT_MND_CQ_SUBSCRIBE_PREPARE, &prepare, tSerializeSCqSubscribePrepareReq);
  ASSERT_NE(response, nullptr);
  ASSERT_EQ(response->code, 0);
  ASSERT_EQ(tDeserializeSCqSubscribePrepareRsp(response->pCont, response->contLen, &prepared), 0);
  int64_t pendingOp = prepared.opId;
  tFreeSCqSubscribePrepareRsp(&prepared);
  EXPECT_EQ(resultCode(response), 0);
  taosArrayDestroy(pendingTopics);

#ifdef CQ_TEST_TOPIC_CAPTURE
  SMnode *mnode = subscribeTestMnode.load();
  ASSERT_NE(mnode, nullptr);
  SMqConsumerClearMsg stale{};
  ASSERT_TRUE(captureConsumerClear(consumerId, &stale));
  SMqConsumerObj *consumer = nullptr;
  ASSERT_EQ(mndAcquireConsumer(mnode, consumerId, &consumer), 0);
  taosRLockLatch(&consumer->lock);
  atomic_add_fetch_32(&consumer->hbStatus, 1);
  taosRUnLockLatch(&consumer->lock);
  mndReleaseConsumer(mnode, consumer);
  SRpcMsg staleMsg{};
  staleMsg.info.node = mnode;
  staleMsg.pCont = &stale;
  staleMsg.contLen = sizeof(stale);
  EXPECT_EQ(mndProcessConsumerClearMsg(&staleMsg), 0);
  SCqConsumerIdentity *identity =
      static_cast<SCqConsumerIdentity *>(sdbAcquire(mnode->pSdb, SDB_CQ_CONSUMER_IDENTITY, &consumerId));
  ASSERT_NE(identity, nullptr);
  EXPECT_FALSE(identity->retired);
  sdbRelease(mnode->pSdb, identity);

  SMqConsumerClearMsg fresh{};
  ASSERT_TRUE(captureConsumerClear(consumerId, &fresh));
  SRpcMsg freshMsg{};
  freshMsg.info.node = mnode;
  freshMsg.pCont = &fresh;
  freshMsg.contLen = sizeof(fresh);
  int32_t clearCode = mndProcessConsumerClearMsg(&freshMsg);
  EXPECT_TRUE(clearCode == 0 || clearCode == TSDB_CODE_ACTION_IN_PROGRESS) << tstrerror(clearCode);
  for (int32_t attempt = 0; attempt < 50; ++attempt) {
    identity =
        static_cast<SCqConsumerIdentity *>(sdbAcquire(mnode->pSdb, SDB_CQ_CONSUMER_IDENTITY, &consumerId));
    if (identity != nullptr && identity->retired) {
      sdbRelease(mnode->pSdb, identity);
      break;
    }
    if (identity != nullptr) sdbRelease(mnode->pSdb, identity);
    taosMsleep(100);
  }

  SMqTopicObj *topicObj = nullptr;
  SCqTopicState *topicState = nullptr;
  ASSERT_EQ(mndCqAcquirePair(mnode, "1.cq_retire_published", &topicObj, &topicState), 0);
  taosRLockLatch(&topicState->lock);
  bool publishedReleased = true;
  for (int32_t i = 0; i < taosArrayGetSize(topicState->groups); ++i) {
    const SCqGroupState *group = static_cast<SCqGroupState *>(taosArrayGet(topicState->groups, i));
    if (strcmp(group->group, cgroup) == 0 && (group->consumerId != 0 || group->ownerEpoch != 0)) {
      publishedReleased = false;
    }
  }
  taosRUnLockLatch(&topicState->lock);
  EXPECT_TRUE(publishedReleased);
  sdbRelease(mnode->pSdb, topicState);
  mndReleaseTopic(mnode, topicObj);

  ASSERT_EQ(mndCqAcquirePair(mnode, "1.cq_retire_pending", &topicObj, &topicState), 0);
  taosRLockLatch(&topicState->lock);
  bool pendingCleared = true;
  for (int32_t i = 0; i < taosArrayGetSize(topicState->stagedGroups); ++i) {
    const SCqStagedGroup *staged = static_cast<SCqStagedGroup *>(taosArrayGet(topicState->stagedGroups, i));
    if (staged->opId == pendingOp) pendingCleared = false;
  }
  taosRUnLockLatch(&topicState->lock);
  EXPECT_TRUE(pendingCleared);
  sdbRelease(mnode->pSdb, topicState);
  mndReleaseTopic(mnode, topicObj);

  SArray *newTopics = taosArrayInit(1, sizeof(SCqSubscribeTopic));
  ASSERT_NE(newTopics, nullptr);
  SCqSubscribeTopic newTopic{};
  tstrncpy(newTopic.topic, "1.cq_retire_published", sizeof(newTopic.topic));
  newTopic.instanceId = publishedInstance;
  ASSERT_NE(taosArrayPush(newTopics, &newTopic), nullptr);
  prepare.consumerId = 0xa13455;
  prepare.requestSeq = 192;
  prepare.oldSetVersion = 0;
  prepare.newSetVersion = 1;
  prepare.topics = newTopics;
  response = send(TDMT_MND_CQ_SUBSCRIBE_PREPARE, &prepare, tSerializeSCqSubscribePrepareReq);
  ASSERT_NE(response, nullptr);
  EXPECT_EQ(response->code, 0) << tstrerror(response->code);
  EXPECT_EQ(resultCode(response), 0);
  taosArrayDestroy(newTopics);
#endif
}

TEST_F(CqSubscribeRpcTest, LostConsumerClearPersistsRetirementAndRejectsOldIdentity) {
  int64_t instanceId = createTopic("1.cq_retire");
  ASSERT_GT(instanceId, 0);
  SArray *topics = taosArrayInit(1, sizeof(SCqSubscribeTopic));
  ASSERT_NE(topics, nullptr);
  SCqSubscribeTopic topic{};
  tstrncpy(topic.topic, "1.cq_retire", sizeof(topic.topic));
  topic.instanceId = instanceId;
  ASSERT_NE(taosArrayPush(topics, &topic), nullptr);
  SCqSubscribePrepareReq prepare{};
  prepare.protocolVersion = CQ_PROTOCOL_VERSION;
  prepare.consumerId = 0xa934;
  tstrncpy(prepare.cgroup, "retire_group", sizeof(prepare.cgroup));
  prepare.requestSeq = 19;
  prepare.newSetVersion = 1;
  prepare.expiresAtMs = taosGetTimestampMs() + 60000;
  prepare.sessionTimeoutMs = 10000;
  prepare.maxPollIntervalMs = 20000;
  prepare.topics = topics;
  auto *response = send(TDMT_MND_CQ_SUBSCRIBE_PREPARE, &prepare, tSerializeSCqSubscribePrepareReq);
  ASSERT_NE(response, nullptr);
  ASSERT_EQ(response->code, 0);
  SCqSubscribePrepareRsp prepared{};
  ASSERT_EQ(tDeserializeSCqSubscribePrepareRsp(response->pCont, response->contLen, &prepared), 0);
  int64_t opId = prepared.opId;
  tFreeSCqSubscribePrepareRsp(&prepared);
  EXPECT_EQ(resultCode(response), 0);
  taosArrayDestroy(topics);
  SCqSubscribeConfirmReq confirm{};
  confirm.protocolVersion = CQ_PROTOCOL_VERSION;
  confirm.consumerId = prepare.consumerId;
  confirm.requestSeq = prepare.requestSeq;
  confirm.opId = opId;
  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_SUBSCRIBE_CONFIRM, &confirm, tSerializeSCqSubscribeConfirmReq)), 0);

  SMqConsumerClearMsg clear{};
#ifdef CQ_TEST_TOPIC_CAPTURE
  SMnode *mnode = subscribeTestMnode.load();
  ASSERT_NE(mnode, nullptr);
  ASSERT_TRUE(captureConsumerClear(prepare.consumerId, &clear));
  SRpcMsg clearMsg{};
  clearMsg.info.node = mnode;
  clearMsg.pCont = &clear;
  clearMsg.contLen = sizeof(clear);
  int32_t clearCode = mndProcessConsumerClearMsg(&clearMsg);
  EXPECT_TRUE(clearCode == 0 || clearCode == TSDB_CODE_ACTION_IN_PROGRESS) << tstrerror(clearCode);
  for (int32_t attempt = 0; attempt < 50; ++attempt) {
    auto *identity =
        static_cast<SCqConsumerIdentity *>(sdbAcquire(mnode->pSdb, SDB_CQ_CONSUMER_IDENTITY, &prepare.consumerId));
    if (identity != nullptr && identity->retired) {
      sdbRelease(mnode->pSdb, identity);
      break;
    }
    if (identity != nullptr) sdbRelease(mnode->pSdb, identity);
    taosMsleep(100);
  }
  auto *retired =
      static_cast<SCqConsumerIdentity *>(sdbAcquire(mnode->pSdb, SDB_CQ_CONSUMER_IDENTITY, &prepare.consumerId));
  ASSERT_NE(retired, nullptr);
  EXPECT_TRUE(retired->retired);
  sdbRelease(mnode->pSdb, retired);
  SMqTopicObj *topicObj = nullptr;
  SCqTopicState *topicState = nullptr;
  ASSERT_EQ(mndCqAcquirePair(mnode, "1.cq_retire", &topicObj, &topicState), 0);
  taosRLockLatch(&topicState->lock);
  bool released = true;
  for (int32_t i = 0; i < taosArrayGetSize(topicState->groups); ++i) {
    const SCqGroupState *group = static_cast<SCqGroupState *>(taosArrayGet(topicState->groups, i));
    if (strcmp(group->group, prepare.cgroup) == 0 &&
        (group->consumerId != 0 || group->ownerEpoch != 0)) {
      released = false;
    }
  }
  taosRUnLockLatch(&topicState->lock);
  EXPECT_TRUE(released);
  sdbRelease(mnode->pSdb, topicState);
  mndReleaseTopic(mnode, topicObj);
#else
  (void)clear;
#endif
  SCqSubscribeStatusReq status{};
  status.protocolVersion = CQ_PROTOCOL_VERSION;
  status.consumerId = prepare.consumerId;
  status.requestSeq = prepare.requestSeq;
  status.opId = opId;
  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_SUBSCRIBE_STATUS, &status, tSerializeSCqSubscribeStatusReq)),
            TSDB_CODE_TMQ_CONSUMER_CLOSED);
  SCMSubscribeReq legacy{};
  legacy.consumerId = prepare.consumerId;
  tstrncpy(legacy.cgroup, prepare.cgroup, sizeof(legacy.cgroup));
  tstrncpy(legacy.user, "root", sizeof(legacy.user));
  legacy.sessionTimeoutMs = 10000;
  legacy.maxPollIntervalMs = 20000;
  legacy.topicNames = taosArrayInit(0, sizeof(void *));
  ASSERT_NE(legacy.topicNames, nullptr);
  int32_t length = tSerializeSCMSubscribeReq(nullptr, &legacy);
  ASSERT_GT(length, 0);
  void *payload = rpcMallocCont(length);
  ASSERT_NE(payload, nullptr);
  void *cursor = payload;
  ASSERT_EQ(tSerializeSCMSubscribeReq(&cursor, &legacy), length);
  response = server.SendReq(TDMT_MND_TMQ_SUBSCRIBE, payload, length);
  ASSERT_NE(response, nullptr);
  EXPECT_EQ(resultCode(response), TSDB_CODE_TMQ_CONSUMER_CLOSED);
#ifdef CQ_TEST_TOPIC_CAPTURE
  int32_t retainedOps = 0;
  void *opIter = nullptr;
  SCqSubscribeOp *remaining = nullptr;
  while ((opIter = sdbFetch(mnode->pSdb, SDB_CQ_SUBSCRIBE_OP, opIter, (void **)&remaining)) != nullptr) {
    if (remaining->consumerId == prepare.consumerId) ++retainedOps;
    sdbRelease(mnode->pSdb, remaining);
  }
  EXPECT_EQ(retainedOps, 0);
#endif
  taosArrayDestroy(legacy.topicNames);
}

TEST_F(CqSubscribeRpcTest, ClearTopicHashRejectsSameCountChange) {
  const int64_t consumerId = 0xb134;
  ASSERT_EQ(insertOrdinaryConsumer(consumerId, "clear_hash_group", "root"), 0);

#ifdef CQ_TEST_TOPIC_CAPTURE
  SMnode *mnode = subscribeTestMnode.load();
  ASSERT_NE(mnode, nullptr);
  SMqConsumerObj *consumer = nullptr;
  ASSERT_EQ(mndAcquireConsumer(mnode, consumerId, &consumer), 0);
  char *original = taosStrdup("1.clear_hash_original");
  ASSERT_NE(original, nullptr);
  taosWLockLatch(&consumer->lock);
  ASSERT_NE(taosArrayPush(consumer->currentTopics, &original), nullptr);
  taosWUnLockLatch(&consumer->lock);
  mndReleaseConsumer(mnode, consumer);

  SMqConsumerClearMsg clear{};
  ASSERT_TRUE(captureConsumerClear(consumerId, &clear));
  char *replacement = taosStrdup("1.clear_hash_other");
  ASSERT_NE(replacement, nullptr);
  ASSERT_EQ(mndAcquireConsumer(mnode, consumerId, &consumer), 0);
  taosWLockLatch(&consumer->lock);
  ASSERT_EQ(taosArrayGetSize(consumer->currentTopics), clear.expectedCurrentTopicCount);
  taosArraySet(consumer->currentTopics, 0, &replacement);
  taosWUnLockLatch(&consumer->lock);
  mndReleaseConsumer(mnode, consumer);

  SRpcMsg message{};
  message.info.node = mnode;
  message.pCont = &clear;
  message.contLen = sizeof(clear);
  EXPECT_EQ(mndProcessConsumerClearMsg(&message), 0);
  ASSERT_EQ(mndAcquireConsumer(mnode, consumerId, &consumer), 0);
  taosRLockLatch(&consumer->lock);
  EXPECT_STREQ(static_cast<const char *>(taosArrayGetP(consumer->currentTopics, 0)),
               "1.clear_hash_other");
  taosArraySet(consumer->currentTopics, 0, &original);
  taosRUnLockLatch(&consumer->lock);
  mndReleaseConsumer(mnode, consumer);
  taosMemoryFree(replacement);
#endif
}

TEST_F(CqSubscribeRpcTest, PrepareAndStatusRetriesReturnSameOperationWithoutSideEffects) {
  int64_t instanceId = createTopic("1.cq_prepare_retry");
  ASSERT_GT(instanceId, 0);
  SArray *topics = taosArrayInit(1, sizeof(SCqSubscribeTopic));
  ASSERT_NE(topics, nullptr);
  SCqSubscribeTopic topic{};
  tstrncpy(topic.topic, "1.cq_prepare_retry", sizeof(topic.topic));
  topic.instanceId = instanceId;
  ASSERT_NE(taosArrayPush(topics, &topic), nullptr);
  SCqSubscribePrepareReq prepare{};
  prepare.protocolVersion = CQ_PROTOCOL_VERSION;
  prepare.consumerId = 0xb234;
  tstrncpy(prepare.cgroup, "prepare_retry_group", sizeof(prepare.cgroup));
  prepare.requestSeq = 31;
  prepare.newSetVersion = 1;
  prepare.expiresAtMs = taosGetTimestampMs() + 60000;
  prepare.sessionTimeoutMs = 10000;
  prepare.maxPollIntervalMs = 20000;
  prepare.topics = topics;

  auto *response = send(TDMT_MND_CQ_SUBSCRIBE_PREPARE, &prepare, tSerializeSCqSubscribePrepareReq);
  ASSERT_NE(response, nullptr);
  ASSERT_EQ(response->code, 0);
  SCqSubscribePrepareRsp first{};
  ASSERT_EQ(tDeserializeSCqSubscribePrepareRsp(response->pCont, response->contLen, &first), 0);
  EXPECT_EQ(first.stage, CQ_SUB_OP_PENDING);
  EXPECT_EQ(resultCode(response), 0);

  prepare.topics = topics;
  response = send(TDMT_MND_CQ_SUBSCRIBE_PREPARE, &prepare, tSerializeSCqSubscribePrepareReq);
  ASSERT_NE(response, nullptr);
  ASSERT_EQ(response->code, 0);
  SCqSubscribePrepareRsp second{};
  ASSERT_EQ(tDeserializeSCqSubscribePrepareRsp(response->pCont, response->contLen, &second), 0);
  EXPECT_EQ(second.opId, first.opId);
  EXPECT_EQ(second.stage, first.stage);
  EXPECT_EQ(resultCode(response), 0);

  SCqSubscribeStatusReq status{};
  status.protocolVersion = CQ_PROTOCOL_VERSION;
  status.consumerId = prepare.consumerId;
  status.requestSeq = prepare.requestSeq;
  status.opId = first.opId;
  for (int32_t i = 0; i < 2; ++i) {
    response = send(TDMT_MND_CQ_SUBSCRIBE_STATUS, &status, tSerializeSCqSubscribeStatusReq);
    ASSERT_NE(response, nullptr);
    ASSERT_EQ(response->code, 0);
    SCqSubscribeStatusRsp statusRsp{};
    ASSERT_EQ(tDeserializeSCqSubscribeStatusRsp(response->pCont, response->contLen, &statusRsp), 0);
    EXPECT_EQ(statusRsp.opId, first.opId);
    EXPECT_EQ(statusRsp.stage, CQ_SUB_OP_PENDING);
    EXPECT_EQ(resultCode(response), 0);
  }

  SCqSubscribeAbortReq abortReq{};
  abortReq.protocolVersion = CQ_PROTOCOL_VERSION;
  abortReq.consumerId = prepare.consumerId;
  abortReq.requestSeq = prepare.requestSeq;
  abortReq.opId = first.opId;
  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_SUBSCRIBE_ABORT, &abortReq, tSerializeSCqSubscribeAbortReq)), 0);
  tFreeSCqSubscribePrepareRsp(&first);
  tFreeSCqSubscribePrepareRsp(&second);
  taosArrayDestroy(topics);
  EXPECT_EQ(dropTopic("1.cq_prepare_retry"), 0);
}

TEST_F(CqSubscribeRpcTest, TopicMutationFailureDoesNotPublishPartialOwnership) {
  int64_t firstInstance = createTopic("1.cq_fault_first");
  int64_t secondInstance = createTopic("1.cq_fault_second");
  ASSERT_GT(firstInstance, 0);
  ASSERT_GT(secondInstance, 0);
  SArray *topics = taosArrayInit(2, sizeof(SCqSubscribeTopic));
  ASSERT_NE(topics, nullptr);
  SCqSubscribeTopic firstTopic{};
  tstrncpy(firstTopic.topic, "1.cq_fault_first", sizeof(firstTopic.topic));
  firstTopic.instanceId = firstInstance;
  SCqSubscribeTopic secondTopic{};
  tstrncpy(secondTopic.topic, "1.cq_fault_second", sizeof(secondTopic.topic));
  secondTopic.instanceId = secondInstance;
  ASSERT_NE(taosArrayPush(topics, &firstTopic), nullptr);
  ASSERT_NE(taosArrayPush(topics, &secondTopic), nullptr);
  SCqSubscribePrepareReq prepare{};
  prepare.protocolVersion = CQ_PROTOCOL_VERSION;
  prepare.consumerId = 0xb434;
  tstrncpy(prepare.cgroup, "topic_fault_group", sizeof(prepare.cgroup));
  prepare.requestSeq = 41;
  prepare.newSetVersion = 1;
  prepare.expiresAtMs = taosGetTimestampMs() + 60000;
  prepare.sessionTimeoutMs = 10000;
  prepare.maxPollIntervalMs = 20000;
  prepare.topics = topics;

  mndCqSubscribeTestSetTopicMutationFailure(1);
  auto *response = send(TDMT_MND_CQ_SUBSCRIBE_PREPARE, &prepare, tSerializeSCqSubscribePrepareReq);
  ASSERT_NE(response, nullptr);
  EXPECT_EQ(resultCode(response), TSDB_CODE_OUT_OF_MEMORY);
#ifdef CQ_TEST_TOPIC_CAPTURE
  SMnode *mnode = subscribeTestMnode.load();
  ASSERT_NE(mnode, nullptr);
  EXPECT_EQ(mndCqHasRetainedConsumerOp(mnode, prepare.consumerId), 0);
  SMqConsumerObj *consumer = nullptr;
  EXPECT_EQ(mndAcquireConsumer(mnode, prepare.consumerId, &consumer), TSDB_CODE_MND_CONSUMER_NOT_EXIST);
#endif

  response = send(TDMT_MND_CQ_SUBSCRIBE_PREPARE, &prepare, tSerializeSCqSubscribePrepareReq);
  ASSERT_NE(response, nullptr);
  ASSERT_EQ(response->code, 0);
  SCqSubscribePrepareRsp prepared{};
  ASSERT_EQ(tDeserializeSCqSubscribePrepareRsp(response->pCont, response->contLen, &prepared), 0);
  EXPECT_EQ(resultCode(response), 0);

  mndCqSubscribeTestSetTopicMutationFailure(1);
  SCqSubscribeConfirmReq confirm{};
  confirm.protocolVersion = CQ_PROTOCOL_VERSION;
  confirm.consumerId = prepare.consumerId;
  confirm.requestSeq = prepare.requestSeq;
  confirm.opId = prepared.opId;
  response = send(TDMT_MND_CQ_SUBSCRIBE_CONFIRM, &confirm, tSerializeSCqSubscribeConfirmReq);
  ASSERT_NE(response, nullptr);
  EXPECT_EQ(resultCode(response), TSDB_CODE_OUT_OF_MEMORY);
#ifdef CQ_TEST_TOPIC_CAPTURE
  auto *op = static_cast<SCqSubscribeOp *>(
      sdbAcquire(mnode->pSdb, SDB_CQ_SUBSCRIBE_OP, &prepared.opId));
  ASSERT_NE(op, nullptr);
  EXPECT_EQ(op->stage, CQ_SUB_OP_PENDING);
  sdbRelease(mnode->pSdb, op);
  for (const char *name : {"1.cq_fault_first", "1.cq_fault_second"}) {
    SMqTopicObj *topic = nullptr;
    SCqTopicState *state = nullptr;
    ASSERT_EQ(mndCqAcquirePair(mnode, name, &topic, &state), 0);
    taosRLockLatch(&state->lock);
    for (int32_t i = 0; i < taosArrayGetSize(state->groups); ++i) {
      const SCqGroupState *group = static_cast<SCqGroupState *>(taosArrayGet(state->groups, i));
      if (strcmp(group->group, prepare.cgroup) == 0) {
        EXPECT_FALSE(group->active);
        EXPECT_EQ(group->consumerId, 0);
      }
    }
    taosRUnLockLatch(&state->lock);
    sdbRelease(mnode->pSdb, state);
    mndReleaseTopic(mnode, topic);
  }
#endif

  SCqSubscribeAbortReq abortReq{};
  abortReq.protocolVersion = CQ_PROTOCOL_VERSION;
  abortReq.consumerId = prepare.consumerId;
  abortReq.requestSeq = prepare.requestSeq;
  abortReq.opId = prepared.opId;
  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_SUBSCRIBE_ABORT, &abortReq, tSerializeSCqSubscribeAbortReq)), 0);
  tFreeSCqSubscribePrepareRsp(&prepared);
  taosArrayDestroy(topics);
  EXPECT_EQ(dropTopic("1.cq_fault_first"), 0);
  EXPECT_EQ(dropTopic("1.cq_fault_second"), 0);
}

TEST_F(CqSubscribeRpcTest, RetirementRebuildsMissingIdentityFromPersistentOperation) {
  int64_t instanceId = createTopic("1.cq_retire_missing_identity");
  ASSERT_GT(instanceId, 0);
  SArray *topics = taosArrayInit(1, sizeof(SCqSubscribeTopic));
  ASSERT_NE(topics, nullptr);
  SCqSubscribeTopic topic{};
  tstrncpy(topic.topic, "1.cq_retire_missing_identity", sizeof(topic.topic));
  topic.instanceId = instanceId;
  ASSERT_NE(taosArrayPush(topics, &topic), nullptr);
  SCqSubscribePrepareReq prepare{};
  prepare.protocolVersion = CQ_PROTOCOL_VERSION;
  prepare.consumerId = 0xb334;
  tstrncpy(prepare.cgroup, "retire_missing_identity_group", sizeof(prepare.cgroup));
  prepare.requestSeq = 32;
  prepare.newSetVersion = 1;
  prepare.expiresAtMs = taosGetTimestampMs() + 60000;
  prepare.sessionTimeoutMs = 10000;
  prepare.maxPollIntervalMs = 20000;
  prepare.topics = topics;
  auto *response = send(TDMT_MND_CQ_SUBSCRIBE_PREPARE, &prepare, tSerializeSCqSubscribePrepareReq);
  ASSERT_NE(response, nullptr);
  ASSERT_EQ(response->code, 0);
  SCqSubscribePrepareRsp prepared{};
  ASSERT_EQ(tDeserializeSCqSubscribePrepareRsp(response->pCont, response->contLen, &prepared), 0);
  EXPECT_EQ(resultCode(response), 0);
  SCqSubscribeConfirmReq confirm{};
  confirm.protocolVersion = CQ_PROTOCOL_VERSION;
  confirm.consumerId = prepare.consumerId;
  confirm.requestSeq = prepare.requestSeq;
  confirm.opId = prepared.opId;
  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_SUBSCRIBE_CONFIRM, &confirm, tSerializeSCqSubscribeConfirmReq)), 0);

#ifdef CQ_TEST_TOPIC_CAPTURE
  SMnode *mnode = subscribeTestMnode.load();
  ASSERT_NE(mnode, nullptr);
  SCqConsumerIdentity *identity =
      static_cast<SCqConsumerIdentity *>(sdbAcquire(mnode->pSdb, SDB_CQ_CONSUMER_IDENTITY, &prepare.consumerId));
  ASSERT_NE(identity, nullptr);
  SSdbRaw *identityRaw = mndCqConsumerIdentityActionEncode(identity);
  sdbRelease(mnode->pSdb, identity);
  ASSERT_NE(identityRaw, nullptr);
  ASSERT_EQ(sdbSetRawStatus(identityRaw, SDB_STATUS_DROPPED), 0);
  mndCqSubscriptionTestAllowIdentityDeletion(true);
  taosThreadMutexLock(&mnode->pSdb->filelock);
  ASSERT_EQ(sdbWriteWithoutFree(mnode->pSdb, identityRaw), 0);
  taosThreadMutexUnlock(&mnode->pSdb->filelock);
  mndCqSubscriptionTestAllowIdentityDeletion(false);
  ASSERT_EQ(sdbAcquire(mnode->pSdb, SDB_CQ_CONSUMER_IDENTITY, &prepare.consumerId), nullptr);

  SMqConsumerClearMsg clear{};
  ASSERT_TRUE(captureConsumerClear(prepare.consumerId, &clear));
  SRpcMsg clearMsg{};
  clearMsg.info.node = mnode;
  clearMsg.pCont = &clear;
  clearMsg.contLen = sizeof(clear);
  int32_t clearCode = mndProcessConsumerClearMsg(&clearMsg);
  EXPECT_TRUE(clearCode == 0 || clearCode == TSDB_CODE_ACTION_IN_PROGRESS) << tstrerror(clearCode);
  for (int32_t attempt = 0; attempt < 50; ++attempt) {
    identity =
        static_cast<SCqConsumerIdentity *>(sdbAcquire(mnode->pSdb, SDB_CQ_CONSUMER_IDENTITY, &prepare.consumerId));
    if (identity != nullptr && identity->retired) {
      sdbRelease(mnode->pSdb, identity);
      break;
    }
    if (identity != nullptr) sdbRelease(mnode->pSdb, identity);
    taosMsleep(100);
  }
  identity =
      static_cast<SCqConsumerIdentity *>(sdbAcquire(mnode->pSdb, SDB_CQ_CONSUMER_IDENTITY, &prepare.consumerId));
  ASSERT_NE(identity, nullptr);
  EXPECT_TRUE(identity->retired);
  EXPECT_EQ(identity->accountId, 1);
  EXPECT_STREQ(identity->user, "root");
  EXPECT_STREQ(identity->cgroup, prepare.cgroup);
  sdbRelease(mnode->pSdb, identity);

  SMqTopicObj *topicObj = nullptr;
  SCqTopicState *topicState = nullptr;
  ASSERT_EQ(mndCqAcquirePair(mnode, "1.cq_retire_missing_identity", &topicObj, &topicState), 0);
  taosRLockLatch(&topicState->lock);
  bool released = true;
  for (int32_t i = 0; i < taosArrayGetSize(topicState->groups); ++i) {
    const SCqGroupState *group = static_cast<SCqGroupState *>(taosArrayGet(topicState->groups, i));
    if (strcmp(group->group, prepare.cgroup) == 0 &&
        (group->consumerId != 0 || group->ownerEpoch != 0)) {
      released = false;
    }
  }
  taosRUnLockLatch(&topicState->lock);
  EXPECT_TRUE(released);
  EXPECT_EQ(mndCqHasRetainedConsumerOp(mnode, prepare.consumerId), 0);
  int32_t retainedOps = 0;
  void *opIter = nullptr;
  SCqSubscribeOp *remaining = nullptr;
  while ((opIter = sdbFetch(mnode->pSdb, SDB_CQ_SUBSCRIBE_OP, opIter, (void **)&remaining)) != nullptr) {
    if (remaining->consumerId == prepare.consumerId) ++retainedOps;
    sdbRelease(mnode->pSdb, remaining);
  }
  EXPECT_EQ(retainedOps, 0);
  sdbRelease(mnode->pSdb, topicState);
  mndReleaseTopic(mnode, topicObj);
#endif

  SCqSubscribeStatusReq status{};
  status.protocolVersion = CQ_PROTOCOL_VERSION;
  status.consumerId = prepare.consumerId;
  status.requestSeq = prepare.requestSeq;
  status.opId = prepared.opId;
  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_SUBSCRIBE_STATUS, &status, tSerializeSCqSubscribeStatusReq)),
            TSDB_CODE_TMQ_CONSUMER_CLOSED);

  tFreeSCqSubscribePrepareRsp(&prepared);
  taosArrayDestroy(topics);
  int32_t dropCode = dropTopic("1.cq_retire_missing_identity");
  EXPECT_TRUE(dropCode == 0 || dropCode == TSDB_CODE_MND_TOPIC_NOT_EXIST);
}

TEST_F(CqSubscribeRpcTest, AbortTopicMutationFailureDoesNotPartiallyClear) {
  int64_t firstInstance = createTopic("1.cq_abort_fault_first");
  int64_t secondInstance = createTopic("1.cq_abort_fault_second");
  ASSERT_GT(firstInstance, 0);
  ASSERT_GT(secondInstance, 0);
  SArray *topics = taosArrayInit(2, sizeof(SCqSubscribeTopic));
  ASSERT_NE(topics, nullptr);
  SCqSubscribeTopic firstTopic{};
  tstrncpy(firstTopic.topic, "1.cq_abort_fault_first", sizeof(firstTopic.topic));
  firstTopic.instanceId = firstInstance;
  SCqSubscribeTopic secondTopic{};
  tstrncpy(secondTopic.topic, "1.cq_abort_fault_second", sizeof(secondTopic.topic));
  secondTopic.instanceId = secondInstance;
  ASSERT_NE(taosArrayPush(topics, &firstTopic), nullptr);
  ASSERT_NE(taosArrayPush(topics, &secondTopic), nullptr);
  SCqSubscribePrepareReq prepare{};
  prepare.protocolVersion = CQ_PROTOCOL_VERSION;
  prepare.consumerId = 0xb534;
  tstrncpy(prepare.cgroup, "abort_fault_group", sizeof(prepare.cgroup));
  prepare.requestSeq = 42;
  prepare.newSetVersion = 1;
  prepare.expiresAtMs = taosGetTimestampMs() + 60000;
  prepare.sessionTimeoutMs = 10000;
  prepare.maxPollIntervalMs = 20000;
  prepare.topics = topics;
  auto *response = send(TDMT_MND_CQ_SUBSCRIBE_PREPARE, &prepare, tSerializeSCqSubscribePrepareReq);
  ASSERT_NE(response, nullptr);
  ASSERT_EQ(response->code, 0);
  SCqSubscribePrepareRsp prepared{};
  ASSERT_EQ(tDeserializeSCqSubscribePrepareRsp(response->pCont, response->contLen, &prepared), 0);
  EXPECT_EQ(resultCode(response), 0);

  SCqSubscribeAbortReq abortReq{};
  abortReq.protocolVersion = CQ_PROTOCOL_VERSION;
  abortReq.consumerId = prepare.consumerId;
  abortReq.requestSeq = prepare.requestSeq;
  abortReq.opId = prepared.opId;
  mndCqSubscribeTestSetTopicMutationFailure(1);
  response = send(TDMT_MND_CQ_SUBSCRIBE_ABORT, &abortReq, tSerializeSCqSubscribeAbortReq);
  ASSERT_NE(response, nullptr);
  EXPECT_EQ(resultCode(response), TSDB_CODE_OUT_OF_MEMORY);

#ifdef CQ_TEST_TOPIC_CAPTURE
  SMnode *mnode = subscribeTestMnode.load();
  ASSERT_NE(mnode, nullptr);
  auto *op = static_cast<SCqSubscribeOp *>(sdbAcquire(mnode->pSdb, SDB_CQ_SUBSCRIBE_OP, &prepared.opId));
  ASSERT_NE(op, nullptr);
  EXPECT_EQ(op->stage, CQ_SUB_OP_PENDING);
  sdbRelease(mnode->pSdb, op);
  for (const char *name : {"1.cq_abort_fault_first", "1.cq_abort_fault_second"}) {
    SMqTopicObj *topic = nullptr;
    SCqTopicState *state = nullptr;
    ASSERT_EQ(mndCqAcquirePair(mnode, name, &topic, &state), 0);
    taosRLockLatch(&state->lock);
    EXPECT_GT(taosArrayGetSize(state->stagedGroups), 0);
    taosRUnLockLatch(&state->lock);
    sdbRelease(mnode->pSdb, state);
    mndReleaseTopic(mnode, topic);
  }
#endif

  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_SUBSCRIBE_ABORT, &abortReq, tSerializeSCqSubscribeAbortReq)), 0);
#ifdef CQ_TEST_TOPIC_CAPTURE
  op = static_cast<SCqSubscribeOp *>(sdbAcquire(mnode->pSdb, SDB_CQ_SUBSCRIBE_OP, &prepared.opId));
  ASSERT_NE(op, nullptr);
  EXPECT_EQ(op->stage, CQ_SUB_OP_ABORT);
  sdbRelease(mnode->pSdb, op);
  for (const char *name : {"1.cq_abort_fault_first", "1.cq_abort_fault_second"}) {
    SMqTopicObj *topic = nullptr;
    SCqTopicState *state = nullptr;
    ASSERT_EQ(mndCqAcquirePair(mnode, name, &topic, &state), 0);
    taosRLockLatch(&state->lock);
    EXPECT_EQ(taosArrayGetSize(state->stagedGroups), 0);
    taosRUnLockLatch(&state->lock);
    sdbRelease(mnode->pSdb, state);
    mndReleaseTopic(mnode, topic);
  }
#endif
  tFreeSCqSubscribePrepareRsp(&prepared);
  taosArrayDestroy(topics);
  EXPECT_EQ(dropTopic("1.cq_abort_fault_first"), 0);
  EXPECT_EQ(dropTopic("1.cq_abort_fault_second"), 0);
}
