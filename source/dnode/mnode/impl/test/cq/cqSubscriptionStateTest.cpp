/*
 * Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 *
 * This program is free software: you can use, redistribute, and/or modify
 * it under the terms of the GNU Affero General Public License, version 3
 * or later ("AGPL"), as published by the Free Software Foundation.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program. If not, see <http://www.gnu.org/licenses/>.
 */

#include <gtest/gtest.h>

#include <cstring>
#include <memory>
#include <string>

#include "mndCq.h"
#include "mndConsumer.h"
#include "mndTopic.h"
#include "tencrypt.h"
#include "tglobal.h"

extern "C" {
SSdbRaw *mndTopicActionEncode(SMqTopicObj *topic);
}

namespace {

using RawOwner = std::unique_ptr<SSdbRaw, decltype(&sdbFreeRaw)>;

RawOwner encodeConsumerVersion(SMqConsumerObj *consumer, int8_t version) {
  int32_t encodedLen = tEncodeSMqConsumerObj(nullptr, consumer, version);
  if (encodedLen <= 0) return RawOwner(nullptr, sdbFreeRaw);
  int32_t dataLen = sizeof(int32_t) + encodedLen;
  SSdbRaw *raw = sdbAllocRaw(SDB_CONSUMER, version, dataLen + 64);
  if (raw == nullptr) return RawOwner(nullptr, sdbFreeRaw);
  void *buffer = taosMemoryMalloc(encodedLen);
  if (buffer == nullptr) {
    sdbFreeRaw(raw);
    return RawOwner(nullptr, sdbFreeRaw);
  }
  void *cursor = buffer;
  EXPECT_EQ(tEncodeSMqConsumerObj(&cursor, consumer, version), encodedLen);
  int32_t code = 0;
  int32_t lino = 0;
  int32_t pos = 0;
  SDB_SET_INT32(raw, pos, encodedLen, _exit);
  SDB_SET_BINARY(raw, pos, static_cast<const char *>(buffer), encodedLen, _exit);
  SDB_SET_RESERVE(raw, pos, 64, _exit);
  SDB_SET_DATALEN(raw, pos, _exit);
  taosMemoryFree(buffer);
  return RawOwner(raw, sdbFreeRaw);
_exit:
  taosMemoryFree(buffer);
  sdbFreeRaw(raw);
  return RawOwner(nullptr, sdbFreeRaw);
}

struct TopicOwner {
  SMqTopicObj value{};
  ~TopicOwner() { mndDestroyTopic(&value); }
};

struct StateOwner {
  explicit StateOwner(SCqTopicState *state) : value(state) {}
  SCqTopicState *value = nullptr;
  ~StateOwner() { mndCqFreeState(value); }
};

struct OpOwner {
  explicit OpOwner(SCqSubscribeOp *op) : value(op) {}
  SCqSubscribeOp *value = nullptr;
  ~OpOwner() { mndCqFreeSubscribeOp(value); }
};

struct IdentityOwner {
  explicit IdentityOwner(SCqConsumerIdentity *identity) : value(identity) {}
  SCqConsumerIdentity *value = nullptr;
  ~IdentityOwner() { mndCqFreeConsumerIdentity(value); }
};

struct EffectiveViewOwner {
  SCqEffectiveView *value = nullptr;
  ~EffectiveViewOwner() { mndCqFreeEffectiveView(value); }
};

struct ConsumerRowOwner {
  explicit ConsumerRowOwner(SSdbRow *decoded) : row(decoded) {}
  SSdbRow *row = nullptr;
  ~ConsumerRowOwner() {
    if (row != nullptr) tClearSMqConsumerObj(static_cast<SMqConsumerObj *>(sdbGetRowObj(row)));
    taosMemoryFree(row);
  }
};

struct OpRowOwner {
  explicit OpRowOwner(SSdbRow *decoded) : row(decoded) {}
  SSdbRow *row = nullptr;
  SSdbRow *get() const { return row; }
  ~OpRowOwner() {
    if (row != nullptr) {
      auto *op = static_cast<SCqSubscribeOp *>(sdbGetRowObj(row));
      taosArrayDestroy(op->oldTopics);
      taosArrayDestroy(op->newTopics);
    }
    taosMemoryFree(row);
  }
};

void fillTopic(TopicOwner &topic, int64_t instanceId = 7001, const char *name = "0.cq_topic") {
  strcpy(topic.value.name, name);
  strcpy(topic.value.createUser, "root");
  topic.value.uid = instanceId + 1;
  topic.value.instanceId = instanceId;
  topic.value.subType = TOPIC_SUB_TYPE__CQ;
  topic.value.version = 1;
  topic.value.sql = taosStrdup("CREATE TOPIC cq OPTIONS(type('cq'),start(10),interval(1s),delay(0)) AS SELECT 1");
  topic.value.sqlLen = strlen(topic.value.sql) + 1;
  topic.value.cqDefinition = static_cast<SCqDefinition *>(taosMemoryCalloc(1, sizeof(SCqDefinition)));
  cqInitDefinition(topic.value.cqDefinition);
  topic.value.cqDefinition->precision = TSDB_TIME_PRECISION_MILLI;
  topic.value.cqDefinition->start = 10;
  topic.value.cqDefinition->intervalValue = 1;
  topic.value.cqDefinition->intervalUnit = 's';
  strcpy(topic.value.cqDefinition->timezoneName, "UTC");
  strcpy(topic.value.cqDefinition->charset, "UTF-8");
  topic.value.cqDefinition->querySql = taosStrdup("SELECT 1");
}

SCqTopicState *makeState(int64_t instanceId, const char *topic, const char *group, int64_t consumerId,
                         int64_t ownerEpoch, bool hasSaved, int64_t savedOffset) {
  auto *state = static_cast<SCqTopicState *>(taosMemoryCalloc(1, sizeof(SCqTopicState)));
  EXPECT_EQ(mndCqInitState(state, instanceId, topic, instanceId + 1), 0);
  state->groups = taosArrayInit(1, sizeof(SCqGroupState));
  SCqGroupState value{};
  tstrncpy(value.group, group, sizeof(value.group));
  value.active = true;
  value.hasSaved = hasSaved;
  value.savedOffset = savedOffset;
  value.consumerId = consumerId;
  value.ownerEpoch = ownerEpoch;
  EXPECT_NE(taosArrayPush(state->groups, &value), nullptr);
  state->nextOwnerEpoch = ownerEpoch + 1;
  return state;
}

SCqTopicState *makeEmptyState(int64_t instanceId, const char *topic) {
  auto *state = static_cast<SCqTopicState *>(taosMemoryCalloc(1, sizeof(SCqTopicState)));
  EXPECT_EQ(mndCqInitState(state, instanceId, topic, instanceId + 1), 0);
  state->groups = taosArrayInit(2, sizeof(SCqGroupState));
  state->stagedGroups = taosArrayInit(2, sizeof(SCqStagedGroup));
  return state;
}

SCqSubscribeOp *makeOp(ECqSubscribeStage stage, int64_t consumerId, int64_t requestSeq, int64_t opId) {
  auto *op = static_cast<SCqSubscribeOp *>(taosMemoryCalloc(1, sizeof(SCqSubscribeOp)));
  EXPECT_EQ(mndCqInitSubscribeOp(op, opId, 1, "root", consumerId, "group_a", requestSeq, stage, 9000), 0);
  SCqTopicInstanceRef oldRef{};
  oldRef.instanceId = 7001;
  oldRef.ownerEpoch = 1;
  strcpy(oldRef.topic, "0.cq_topic");
  SCqTopicInstanceRef newRef = oldRef;
  newRef.ownerEpoch = 2;
  EXPECT_EQ(mndCqSubscribeOpAddTopic(op, &oldRef, true), 0);
  EXPECT_EQ(mndCqSubscribeOpAddTopic(op, &newRef, false), 0);
  return op;
}

SCqConsumerIdentity *makeIdentity(int64_t consumerId) {
  auto *identity = static_cast<SCqConsumerIdentity *>(taosMemoryCalloc(1, sizeof(SCqConsumerIdentity)));
  EXPECT_EQ(mndCqInitConsumerIdentity(identity, consumerId, 1, "root", "group_a"), 0);
  return identity;
}

struct ConsumerDeleter {
  void operator()(SMqConsumerObj *consumer) const {
    if (consumer != nullptr) tDeleteSMqConsumerObj(consumer);
  }
};
using ConsumerOwner = std::unique_ptr<SMqConsumerObj, ConsumerDeleter>;

ConsumerOwner makeConsumer(int64_t consumerId, int64_t latestOpId, int64_t requestSeq, ECqSubscribeStage stage) {
  ConsumerOwner consumer(static_cast<SMqConsumerObj *>(taosMemoryCalloc(1, sizeof(SMqConsumerObj))));
  consumer->consumerId = consumerId;
  strcpy(consumer->cgroup, "group_a");
  consumer->status = MQ_CONSUMER_STATUS_READY;
  EXPECT_EQ(mndCqUpdateConsumerReceipt(consumer.get(), latestOpId, requestSeq, stage, latestOpId), 0);
  return consumer;
}

class CqSubscriptionStateTest : public testing::Test {
 protected:
  std::unique_ptr<SMnode> mnode;
  std::string directory = TD_TMP_DIR_PATH "cq-subscription-p3a";
  int32_t savedEncryptionStatus{};
  int32_t savedEncryptionAlgorithm{};
  char savedMetaKey[sizeof(tsMetaKey)]{};

  void SetUp() override {
    savedEncryptionStatus = tsEncryptKeysStatus;
    savedEncryptionAlgorithm = tsEncryptAlgorithmType;
    memcpy(savedMetaKey, tsMetaKey, sizeof(tsMetaKey));
    memset(tsMetaKey, 0, sizeof(tsMetaKey));
    tsEncryptAlgorithmType = TSDB_ENCRYPT_ALGO_NONE;
    tsEncryptKeysStatus = TSDB_ENCRYPT_KEY_STAT_NOT_EXIST;
    taosRemoveDir(directory.c_str());
    ASSERT_EQ(taosMkDir(directory.c_str()), 0);
    openDatabase();
  }

  void TearDown() override {
    closeDatabase();
    tsEncryptKeysStatus = savedEncryptionStatus;
    tsEncryptAlgorithmType = savedEncryptionAlgorithm;
    memcpy(tsMetaKey, savedMetaKey, sizeof(tsMetaKey));
    taosRemoveDir(directory.c_str());
  }

  void openDatabase() {
    mnode.reset(new SMnode{});
    SSdbOpt options{};
    options.path = directory.c_str();
    options.pMnode = mnode.get();
    mnode->pSdb = sdbInit(&options);
    ASSERT_NE(mnode->pSdb, nullptr);
    ASSERT_EQ(mndInitTopic(mnode.get()), 0);
    ASSERT_EQ(mndInitConsumer(mnode.get()), 0);
    ASSERT_EQ(mndInitCq(mnode.get()), 0);
  }

  void closeDatabase() {
    if (mnode != nullptr) {
      sdbCleanup(mnode->pSdb);
      mnode->pSdb = nullptr;
      mnode.reset();
    }
  }

  void writeRaw(RawOwner raw, ESdbStatus status = SDB_STATUS_READY) {
    ASSERT_NE(raw, nullptr);
    ASSERT_EQ(sdbSetRawStatus(raw.get(), status), 0);
    ASSERT_EQ(sdbWrite(mnode->pSdb, raw.release()), 0);
  }

  void saveSnapshot() {
    sdbSetApplyInfo(mnode->pSdb, 1, 1, 1);
    ASSERT_EQ(sdbWriteFile(mnode->pSdb, 0), 0);
  }

  void reopenSnapshot() {
    closeDatabase();
    openDatabase();
    ASSERT_EQ(sdbReadFile(mnode->pSdb), 0);
    ASSERT_EQ(sdbAfterRestored(mnode->pSdb), 0);
  }
};

TEST(CqSubscriptionModel, operationAndIdentityRoundTripAndRejectMutatingActiveIdentity) {
  OpOwner op{makeOp(CQ_SUB_OP_PENDING, 91, 5, 801)};
  ASSERT_NE(op.value, nullptr);
  RawOwner opRaw(mndCqSubscribeOpActionEncode(op.value), sdbFreeRaw);
  ASSERT_NE(opRaw, nullptr);
  OpRowOwner opRow{mndCqSubscribeOpActionDecode(opRaw.get())};
  ASSERT_NE(opRow.get(), nullptr);
  auto *decoded = static_cast<SCqSubscribeOp *>(sdbGetRowObj(opRow.get()));
  EXPECT_EQ(decoded->opId, 801);
  EXPECT_EQ(decoded->stage, CQ_SUB_OP_PENDING);
  ASSERT_EQ(taosArrayGetSize(decoded->oldTopics), 1);
  ASSERT_EQ(taosArrayGetSize(decoded->newTopics), 1);
  EXPECT_EQ(static_cast<SCqTopicInstanceRef *>(taosArrayGet(decoded->newTopics, 0))->ownerEpoch, 2);

  IdentityOwner identity{makeIdentity(91)};
  RawOwner liveRaw(mndCqConsumerIdentityActionEncode(identity.value), sdbFreeRaw);
  ASSERT_NE(liveRaw, nullptr);
  ASSERT_EQ(mndCqRetireConsumerIdentity(identity.value), 0);
  EXPECT_TRUE(identity.value->retired);
  RawOwner retiredRaw(mndCqConsumerIdentityActionEncode(identity.value), sdbFreeRaw);
  ASSERT_NE(retiredRaw, nullptr);
  EXPECT_NE(mndCqConsumerIdentityActionDecode(retiredRaw.get()), nullptr);
}

TEST(CqSubscriptionModel, consumerVersionSixAccountAndLegacyVersionCompatibility) {
  ConsumerOwner consumer = makeConsumer(91, 801, 5, CQ_SUB_OP_ACTIVE);
  consumer->accountId = 7;
  RawOwner raw(mndConsumerActionEncode(consumer.get()), sdbFreeRaw);
  ASSERT_NE(raw, nullptr);
  EXPECT_EQ(raw->sver, 6);
  ConsumerRowOwner row{mndConsumerActionDecode(raw.get())};
  ASSERT_NE(row.row, nullptr);
  auto *decoded = static_cast<SMqConsumerObj *>(sdbGetRowObj(row.row));
  EXPECT_EQ(decoded->accountId, 7);
  EXPECT_EQ(decoded->cqLatestOpId, 801);
  EXPECT_EQ(decoded->cqLatestRequestSeq, 5);
  EXPECT_EQ(decoded->cqLatestStage, CQ_SUB_OP_ACTIVE);

  SMqConsumerObj legacy{};
  legacy.consumerId = 92;
  strcpy(legacy.cgroup, "legacy_group");
  legacy.status = MQ_CONSUMER_STATUS_READY;
  RawOwner legacyRaw = encodeConsumerVersion(&legacy, 4);
  ASSERT_NE(legacyRaw, nullptr);
  EXPECT_EQ(legacyRaw->sver, 4);
  ConsumerRowOwner legacyRow{mndConsumerActionDecode(legacyRaw.get())};
  ASSERT_NE(legacyRow.row, nullptr);
  auto *legacyDecoded = static_cast<SMqConsumerObj *>(sdbGetRowObj(legacyRow.row));
  EXPECT_EQ(legacyDecoded->cqOpHighWater, 0);
  EXPECT_EQ(legacyDecoded->cqLatestOpId, 0);
  EXPECT_EQ(legacyDecoded->cqLatestStage, 0);

  RawOwner versionFive = encodeConsumerVersion(consumer.get(), 5);
  ASSERT_NE(versionFive, nullptr);
  EXPECT_EQ(versionFive->sver, 5);
  ConsumerRowOwner versionFiveRow{mndConsumerActionDecode(versionFive.get())};
  ASSERT_NE(versionFiveRow.row, nullptr);
  auto *versionFiveDecoded = static_cast<SMqConsumerObj *>(sdbGetRowObj(versionFiveRow.row));
  EXPECT_EQ(versionFiveDecoded->accountId, 0);
  EXPECT_EQ(versionFiveDecoded->cqLatestOpId, 801);
}

TEST_F(CqSubscriptionStateTest, restoresOperationIdentityAndConsumerIndexes) {
  TopicOwner topic;
  fillTopic(topic);
  writeRaw(RawOwner(mndTopicActionEncode(&topic.value), sdbFreeRaw));

  StateOwner state{makeState(7001, "0.cq_topic", "group_a", 91, 1, true, 40)};
  state.value->stateVersion = 2;
  state.value->stagedGroups = taosArrayInit(1, sizeof(SCqStagedGroup));
  ASSERT_NE(state.value->stagedGroups, nullptr);
  SCqStagedGroup staged{};
  strcpy(staged.group, "group_b");
  staged.consumerId = 92;
  staged.ownerEpoch = 2;
  staged.opId = 801;
  ASSERT_NE(taosArrayPush(state.value->stagedGroups, &staged), nullptr);
  state.value->nextOwnerEpoch = 3;
  writeRaw(RawOwner(mndCqStateActionEncode(state.value), sdbFreeRaw));

  OpOwner op{makeOp(CQ_SUB_OP_PENDING, 91, 5, 801)};
  writeRaw(RawOwner(mndCqSubscribeOpActionEncode(op.value), sdbFreeRaw));
  int64_t immediateOpId = 0;
  ASSERT_EQ(mndCqLookupSubscribeOpIdByRequest(mnode.get(), 1, 91, 5, &immediateOpId), 0);
  EXPECT_EQ(immediateOpId, 801);
  EXPECT_TRUE(mndCqHasRetainedConsumerOp(mnode.get(), 91));
  IdentityOwner identity{makeIdentity(91)};
  writeRaw(RawOwner(mndCqConsumerIdentityActionEncode(identity.value), sdbFreeRaw));
  EXPECT_EQ(mndCqCheckConsumerIdentity(mnode.get(), 91, 1, "root", "group_a"), 0);

  ConsumerOwner consumer = makeConsumer(91, 801, 5, CQ_SUB_OP_PENDING);
  writeRaw(RawOwner(mndConsumerActionEncode(consumer.get()), sdbFreeRaw));
  saveSnapshot();
  EXPECT_EQ(sdbGetWrittenFileVersion(mnode->pSdb), SDB_FILE_VERSION_CURRENT);
  reopenSnapshot();

  int64_t opId = 0;
  EXPECT_EQ(mndCqLookupSubscribeOpIdByRequest(mnode.get(), 1, 91, 5, &opId), 0);
  EXPECT_EQ(opId, 801);
  EXPECT_TRUE(mndCqHasRetainedConsumerOp(mnode.get(), 91));
  EXPECT_EQ(mndCqCheckConsumerIdentity(mnode.get(), 91, 1, "root", "group_a"), 0);
  int64_t instanceId = 7001;
  auto *restoredState = static_cast<SCqTopicState *>(sdbAcquire(mnode->pSdb, SDB_CQ_TOPIC_STATE, &instanceId));
  ASSERT_NE(restoredState, nullptr);
  EXPECT_EQ(restoredState->nextOwnerEpoch, 3);
  ASSERT_EQ(taosArrayGetSize(restoredState->stagedGroups), 1);
  EXPECT_EQ(static_cast<SCqStagedGroup *>(taosArrayGet(restoredState->stagedGroups, 0))->opId, 801);
  sdbRelease(mnode->pSdb, restoredState);

  ASSERT_EQ(mndCqFoldSubscribeOpIndex(mnode.get(), 801), 0);
  EXPECT_FALSE(mndCqHasRetainedConsumerOp(mnode.get(), 91));
}

TEST_F(CqSubscriptionStateTest, retainedRequestIndexRejectsSecondOperationUntilFold) {
  OpOwner first{makeOp(CQ_SUB_OP_PENDING, 91, 5, 801)};
  ASSERT_EQ(mndCqRetainSubscribeOpIndex(mnode.get(), first.value), 0);
  ASSERT_EQ(mndCqRetainSubscribeOpIndex(mnode.get(), first.value), 0);

  int64_t opId = 0;
  ASSERT_EQ(mndCqLookupSubscribeOpIdByRequest(mnode.get(), 1, 91, 5, &opId), 0);
  EXPECT_EQ(opId, 801);
  EXPECT_TRUE(mndCqHasRetainedConsumerOp(mnode.get(), 91));

  OpOwner conflict{makeOp(CQ_SUB_OP_PENDING, 91, 5, 802)};
  EXPECT_EQ(mndCqRetainSubscribeOpIndex(mnode.get(), conflict.value), TSDB_CODE_TMQ_CQ_STALE_STATE);
  ASSERT_EQ(mndCqFoldSubscribeOpIndex(mnode.get(), 801), 0);
  EXPECT_FALSE(mndCqHasRetainedConsumerOp(mnode.get(), 91));
  EXPECT_EQ(mndCqRetainSubscribeOpIndex(mnode.get(), conflict.value), 0);
  EXPECT_EQ(mndCqLookupSubscribeOpIdByRequest(mnode.get(), 1, 91, 5, &opId), 0);
  EXPECT_EQ(opId, 802);
}

TEST_F(CqSubscriptionStateTest, operationAndIdentityTerminalStatesAreMonotonic) {
  OpOwner pending{makeOp(CQ_SUB_OP_PENDING, 91, 9, 805)};
  writeRaw(RawOwner(mndCqSubscribeOpActionEncode(pending.value), sdbFreeRaw));
  OpOwner active{makeOp(CQ_SUB_OP_ACTIVE, 91, 9, 805)};
  writeRaw(RawOwner(mndCqSubscribeOpActionEncode(active.value), sdbFreeRaw));
  int64_t queryId = 805;
  auto *storedOp = static_cast<SCqSubscribeOp *>(sdbAcquire(mnode->pSdb, SDB_CQ_SUBSCRIBE_OP, &queryId));
  ASSERT_NE(storedOp, nullptr);
  EXPECT_EQ(storedOp->stage, CQ_SUB_OP_ACTIVE);
  sdbRelease(mnode->pSdb, storedOp);
  OpOwner abort{makeOp(CQ_SUB_OP_ABORT, 91, 9, 805)};
  auto *abortRaw = mndCqSubscribeOpActionEncode(abort.value);
  ASSERT_NE(abortRaw, nullptr);
  ASSERT_EQ(sdbSetRawStatus(abortRaw, SDB_STATUS_READY), 0);
  EXPECT_EQ(sdbWrite(mnode->pSdb, abortRaw), TSDB_CODE_TMQ_CQ_STALE_STATE);
  int64_t retainedId = 0;
  EXPECT_EQ(mndCqLookupSubscribeOpIdByRequest(mnode.get(), 1, 91, 9, &retainedId), 0);
  EXPECT_EQ(retainedId, 805);

  ConsumerOwner activeConsumer = makeConsumer(91, 805, 9, CQ_SUB_OP_ACTIVE);
  writeRaw(RawOwner(mndConsumerActionEncode(activeConsumer.get()), sdbFreeRaw));
  ConsumerOwner abortConsumer = makeConsumer(91, 805, 9, CQ_SUB_OP_ABORT);
  auto *abortConsumerRaw = mndConsumerActionEncode(abortConsumer.get());
  ASSERT_NE(abortConsumerRaw, nullptr);
  ASSERT_EQ(sdbSetRawStatus(abortConsumerRaw, SDB_STATUS_READY), 0);
  EXPECT_EQ(sdbWrite(mnode->pSdb, abortConsumerRaw), TSDB_CODE_TMQ_CQ_STALE_STATE);
  ConsumerOwner changedOp = makeConsumer(91, 806, 9, CQ_SUB_OP_PENDING);
  auto *changedOpRaw = mndConsumerActionEncode(changedOp.get());
  ASSERT_NE(changedOpRaw, nullptr);
  ASSERT_EQ(sdbSetRawStatus(changedOpRaw, SDB_STATUS_READY), 0);
  EXPECT_EQ(sdbWrite(mnode->pSdb, changedOpRaw), TSDB_CODE_TMQ_CQ_STALE_STATE);

  IdentityOwner live{makeIdentity(91)};
  writeRaw(RawOwner(mndCqConsumerIdentityActionEncode(live.value), sdbFreeRaw));
  IdentityOwner retired{makeIdentity(91)};
  ASSERT_EQ(mndCqRetireConsumerIdentity(retired.value), 0);
  writeRaw(RawOwner(mndCqConsumerIdentityActionEncode(retired.value), sdbFreeRaw));
  EXPECT_EQ(mndCqCheckConsumerIdentity(mnode.get(), 91, 1, "root", "group_a"),
            TSDB_CODE_TMQ_CONSUMER_CLOSED);
  IdentityOwner revived{makeIdentity(91)};
  auto *reviveRaw = mndCqConsumerIdentityActionEncode(revived.value);
  ASSERT_NE(reviveRaw, nullptr);
  ASSERT_EQ(sdbSetRawStatus(reviveRaw, SDB_STATUS_READY), 0);
  EXPECT_EQ(sdbWrite(mnode->pSdb, reviveRaw), TSDB_CODE_TMQ_CQ_STALE_STATE);
}

TEST_F(CqSubscriptionStateTest, fixedEffectiveViewUsesOldForPendingAndNewForActive) {
  TopicOwner topic;
  fillTopic(topic);
  writeRaw(RawOwner(mndTopicActionEncode(&topic.value), sdbFreeRaw));
  IdentityOwner identity{makeIdentity(91)};
  writeRaw(RawOwner(mndCqConsumerIdentityActionEncode(identity.value), sdbFreeRaw));

  StateOwner oldState{makeState(7001, "0.cq_topic", "group_a", 91, 1, true, 40)};
  writeRaw(RawOwner(mndCqStateActionEncode(oldState.value), sdbFreeRaw));
  OpOwner pending{makeOp(CQ_SUB_OP_PENDING, 91, 5, 801)};
  writeRaw(RawOwner(mndCqSubscribeOpActionEncode(pending.value), sdbFreeRaw));
  ConsumerOwner consumer = makeConsumer(91, 801, 5, CQ_SUB_OP_PENDING);
  writeRaw(RawOwner(mndConsumerActionEncode(consumer.get()), sdbFreeRaw));

  EffectiveViewOwner pendingView{};
  ASSERT_EQ(mndCqBuildEffectiveView(mnode.get(), 91, &pendingView.value), 0);
  ASSERT_EQ(taosArrayGetSize(pendingView.value->topics), 1);
  auto *pendingTopic = static_cast<SCqEffectiveTopic *>(taosArrayGet(pendingView.value->topics, 0));
  EXPECT_EQ(pendingTopic->ownerEpoch, 1);
  EXPECT_TRUE(pendingTopic->hasSaved);
  EXPECT_EQ(pendingTopic->savedOffset, 40);
  EXPECT_EQ(pendingTopic->precision, TSDB_TIME_PRECISION_MILLI);

  StateOwner activeState{makeState(7001, "0.cq_topic", "group_a", 91, 2, true, 50)};
  activeState.value->stateVersion = 2;
  writeRaw(RawOwner(mndCqStateActionEncode(activeState.value), sdbFreeRaw));
  OpOwner active{makeOp(CQ_SUB_OP_ACTIVE, 91, 6, 802)};
  writeRaw(RawOwner(mndCqSubscribeOpActionEncode(active.value), sdbFreeRaw));
  ASSERT_EQ(mndCqUpdateConsumerReceipt(consumer.get(), 802, 6, CQ_SUB_OP_ACTIVE, 802), 0);
  writeRaw(RawOwner(mndConsumerActionEncode(consumer.get()), sdbFreeRaw));

  EffectiveViewOwner activeView{};
  ASSERT_EQ(mndCqBuildEffectiveView(mnode.get(), 91, &activeView.value), 0);
  auto *activeTopic = static_cast<SCqEffectiveTopic *>(taosArrayGet(activeView.value->topics, 0));
  EXPECT_EQ(activeTopic->ownerEpoch, 2);
  EXPECT_EQ(activeTopic->savedOffset, 50);
}

TEST_F(CqSubscriptionStateTest, abortedOperationKeepsCurrentOwnerSet) {
  TopicOwner topic;
  fillTopic(topic);
  writeRaw(RawOwner(mndTopicActionEncode(&topic.value), sdbFreeRaw));
  IdentityOwner identity{makeIdentity(91)};
  writeRaw(RawOwner(mndCqConsumerIdentityActionEncode(identity.value), sdbFreeRaw));

  StateOwner state{makeState(7001, "0.cq_topic", "group_a", 91, 2, true, 60)};
  state.value->stateVersion = 2;
  writeRaw(RawOwner(mndCqStateActionEncode(state.value), sdbFreeRaw));
  OpOwner aborted{makeOp(CQ_SUB_OP_ABORT, 91, 7, 803)};
  auto *oldRef = static_cast<SCqTopicInstanceRef *>(taosArrayGet(aborted.value->oldTopics, 0));
  oldRef->ownerEpoch = 2;
  auto *newRef = static_cast<SCqTopicInstanceRef *>(taosArrayGet(aborted.value->newTopics, 0));
  newRef->ownerEpoch = 3;
  writeRaw(RawOwner(mndCqSubscribeOpActionEncode(aborted.value), sdbFreeRaw));
  ConsumerOwner consumer = makeConsumer(91, 803, 7, CQ_SUB_OP_ABORT);
  writeRaw(RawOwner(mndConsumerActionEncode(consumer.get()), sdbFreeRaw));

  EffectiveViewOwner view{};
  ASSERT_EQ(mndCqBuildEffectiveView(mnode.get(), 91, &view.value), 0);
  auto *effective = static_cast<SCqEffectiveTopic *>(taosArrayGet(view.value->topics, 0));
  EXPECT_EQ(effective->ownerEpoch, 2);
  EXPECT_EQ(effective->savedOffset, 60);
}

TEST_F(CqSubscriptionStateTest, effectiveViewFailsClosedWhenAnySelectedTopicIsUnavailable) {
  TopicOwner topic;
  fillTopic(topic);
  writeRaw(RawOwner(mndTopicActionEncode(&topic.value), sdbFreeRaw));
  IdentityOwner identity{makeIdentity(91)};
  writeRaw(RawOwner(mndCqConsumerIdentityActionEncode(identity.value), sdbFreeRaw));
  StateOwner state{makeState(7001, "0.cq_topic", "group_a", 91, 1, true, 40)};
  writeRaw(RawOwner(mndCqStateActionEncode(state.value), sdbFreeRaw));

  OpOwner op{makeOp(CQ_SUB_OP_ACTIVE, 91, 8, 804)};
  SCqTopicInstanceRef missing{};
  strcpy(missing.topic, "0.cq_missing");
  missing.instanceId = 9001;
  missing.ownerEpoch = 1;
  ASSERT_EQ(mndCqSubscribeOpAddTopic(op.value, &missing, false), 0);
  writeRaw(RawOwner(mndCqSubscribeOpActionEncode(op.value), sdbFreeRaw));
  ConsumerOwner consumer = makeConsumer(91, 804, 8, CQ_SUB_OP_ACTIVE);
  writeRaw(RawOwner(mndConsumerActionEncode(consumer.get()), sdbFreeRaw));

  EffectiveViewOwner view{};
  EXPECT_NE(mndCqBuildEffectiveView(mnode.get(), 91, &view.value), 0);
  EXPECT_EQ(view.value, nullptr);
}

TEST_F(CqSubscriptionStateTest, retainedOperationWithoutIdentityOrConsumerIsNotReady) {
  OpOwner op{makeOp(CQ_SUB_OP_PENDING, 91, 10, 806)};
  auto *raw = mndCqSubscribeOpActionEncode(op.value);
  ASSERT_NE(raw, nullptr);
  ASSERT_EQ(sdbSetRawStatus(raw, SDB_STATUS_READY), 0);
  ASSERT_EQ(sdbWrite(mnode->pSdb, raw), 0);

  EffectiveViewOwner view{};
  EXPECT_EQ(mndCqBuildEffectiveView(mnode.get(), 91, &view.value), TSDB_CODE_MND_CONSUMER_NOT_READY);
  EXPECT_EQ(view.value, nullptr);

  IdentityOwner identity{makeIdentity(91)};
  writeRaw(RawOwner(mndCqConsumerIdentityActionEncode(identity.value), sdbFreeRaw));
  EXPECT_EQ(mndCqBuildEffectiveView(mnode.get(), 91, &view.value), TSDB_CODE_MND_CONSUMER_NOT_READY);
  EXPECT_EQ(view.value, nullptr);
}

TEST_F(CqSubscriptionStateTest, operationOnlySurvivesRestartAndGatesIdentityCreation) {
  OpOwner op{makeOp(CQ_SUB_OP_PENDING, 91, 12, 808)};
  writeRaw(RawOwner(mndCqSubscribeOpActionEncode(op.value), sdbFreeRaw));
  saveSnapshot();
  reopenSnapshot();

  int64_t opId = 0;
  EXPECT_EQ(mndCqLookupSubscribeOpIdByRequest(mnode.get(), 1, 91, 12, &opId), 0);
  EXPECT_EQ(opId, 808);
  EXPECT_EQ(mndCqHasRetainedConsumerOp(mnode.get(), 91), 1);
  EXPECT_EQ(mndCqCheckConsumerIdentity(mnode.get(), 91, 1, "root", "group_a"),
            TSDB_CODE_MND_CONSUMER_NOT_READY);
}

TEST_F(CqSubscriptionStateTest, identityAndOperationRequireSameAuthenticatedUser) {
  IdentityOwner identity{makeIdentity(91)};
  writeRaw(RawOwner(mndCqConsumerIdentityActionEncode(identity.value), sdbFreeRaw));
  EXPECT_EQ(mndCqCheckConsumerIdentity(mnode.get(), 91, 1, "other", "group_a"),
            TSDB_CODE_MND_NO_RIGHTS);

  OpOwner op{makeOp(CQ_SUB_OP_PENDING, 91, 13, 809)};
  strcpy(op.value->user, "other");
  auto *raw = mndCqSubscribeOpActionEncode(op.value);
  ASSERT_NE(raw, nullptr);
  ASSERT_EQ(sdbSetRawStatus(raw, SDB_STATUS_READY), 0);
  EXPECT_EQ(sdbWrite(mnode->pSdb, raw), TSDB_CODE_MND_NO_RIGHTS);
  int64_t opId = 0;
  EXPECT_NE(mndCqLookupSubscribeOpIdByRequest(mnode.get(), 1, 91, 13, &opId), 0);
  EXPECT_EQ(opId, 0);

  ConsumerOwner consumer = makeConsumer(91, 809, 13, CQ_SUB_OP_PENDING);
  writeRaw(RawOwner(mndConsumerActionEncode(consumer.get()), sdbFreeRaw));

  EffectiveViewOwner view{};
  EXPECT_EQ(mndCqBuildEffectiveView(mnode.get(), 91, &view.value), TSDB_CODE_MND_CONSUMER_NOT_READY);
  EXPECT_EQ(view.value, nullptr);
}

TEST_F(CqSubscriptionStateTest, operationInsertRejectsExistingIdentityGroupMismatch) {
  IdentityOwner identity{makeIdentity(91)};
  writeRaw(RawOwner(mndCqConsumerIdentityActionEncode(identity.value), sdbFreeRaw));
  OpOwner op{makeOp(CQ_SUB_OP_PENDING, 91, 15, 811)};
  strcpy(op.value->cgroup, "group_b");
  auto *raw = mndCqSubscribeOpActionEncode(op.value);
  ASSERT_NE(raw, nullptr);
  ASSERT_EQ(sdbSetRawStatus(raw, SDB_STATUS_READY), 0);
  EXPECT_EQ(sdbWrite(mnode->pSdb, raw), TSDB_CODE_TMQ_CONSUMER_MISMATCH);
  EXPECT_EQ(mndCqHasRetainedConsumerOp(mnode.get(), 91), 0);
}

TEST_F(CqSubscriptionStateTest, retiredIdentityCannotBeDeletedOrRevivedAfterRestart) {
  IdentityOwner identity{makeIdentity(91)};
  ASSERT_EQ(mndCqRetireConsumerIdentity(identity.value), 0);
  writeRaw(RawOwner(mndCqConsumerIdentityActionEncode(identity.value), sdbFreeRaw));

  auto *deleted = mndCqConsumerIdentityActionEncode(identity.value);
  ASSERT_NE(deleted, nullptr);
  ASSERT_EQ(sdbSetRawStatus(deleted, SDB_STATUS_DROPPED), 0);
  EXPECT_NE(sdbWrite(mnode->pSdb, deleted), 0);
  EXPECT_EQ(mndCqCheckConsumerIdentity(mnode.get(), 91, 1, "root", "group_a"),
            TSDB_CODE_TMQ_CONSUMER_CLOSED);

  saveSnapshot();
  reopenSnapshot();
  EXPECT_EQ(mndCqCheckConsumerIdentity(mnode.get(), 91, 1, "root", "group_a"),
            TSDB_CODE_TMQ_CONSUMER_CLOSED);
}

TEST_F(CqSubscriptionStateTest, activeViewFailsClosedUntilEveryTopicOwnerIsActivated) {
  TopicOwner firstTopic;
  fillTopic(firstTopic, 7101, "0.cq_topic_a");
  writeRaw(RawOwner(mndTopicActionEncode(&firstTopic.value), sdbFreeRaw));
  TopicOwner secondTopic;
  fillTopic(secondTopic, 7102, "0.cq_topic_b");
  writeRaw(RawOwner(mndTopicActionEncode(&secondTopic.value), sdbFreeRaw));
  IdentityOwner identity{makeIdentity(91)};
  writeRaw(RawOwner(mndCqConsumerIdentityActionEncode(identity.value), sdbFreeRaw));

  StateOwner activeState{makeState(7101, "0.cq_topic_a", "group_a", 91, 1, true, 10)};
  writeRaw(RawOwner(mndCqStateActionEncode(activeState.value), sdbFreeRaw));
  StateOwner stagedState{makeEmptyState(7102, "0.cq_topic_b")};
  SCqStagedGroup staged{};
  strcpy(staged.group, "group_a");
  staged.consumerId = 91;
  staged.ownerEpoch = 1;
  staged.opId = 810;
  ASSERT_NE(taosArrayPush(stagedState.value->stagedGroups, &staged), nullptr);
  stagedState.value->nextOwnerEpoch = 2;
  writeRaw(RawOwner(mndCqStateActionEncode(stagedState.value), sdbFreeRaw));

  auto *op = static_cast<SCqSubscribeOp *>(taosMemoryCalloc(1, sizeof(SCqSubscribeOp)));
  ASSERT_EQ(mndCqInitSubscribeOp(op, 810, 1, "root", 91, "group_a", 14, CQ_SUB_OP_ACTIVE, 9000), 0);
  SCqTopicInstanceRef firstRef{};
  firstRef.instanceId = 7101;
  firstRef.ownerEpoch = 1;
  strcpy(firstRef.topic, "0.cq_topic_a");
  SCqTopicInstanceRef secondRef = firstRef;
  secondRef.instanceId = 7102;
  strcpy(secondRef.topic, "0.cq_topic_b");
  ASSERT_EQ(mndCqSubscribeOpAddTopic(op, &firstRef, false), 0);
  ASSERT_EQ(mndCqSubscribeOpAddTopic(op, &secondRef, false), 0);
  OpOwner opOwner{op};
  writeRaw(RawOwner(mndCqSubscribeOpActionEncode(opOwner.value), sdbFreeRaw));
  ConsumerOwner consumer = makeConsumer(91, 810, 14, CQ_SUB_OP_ACTIVE);
  writeRaw(RawOwner(mndConsumerActionEncode(consumer.get()), sdbFreeRaw));

  EffectiveViewOwner partialView{};
  EXPECT_EQ(mndCqBuildEffectiveView(mnode.get(), 91, &partialView.value),
            TSDB_CODE_TMQ_CQ_STALE_STATE);
  EXPECT_EQ(partialView.value, nullptr);

  SCqGroupState activated{};
  strcpy(activated.group, "group_a");
  activated.active = true;
  activated.consumerId = 91;
  activated.ownerEpoch = 1;
  ASSERT_NE(taosArrayPush(stagedState.value->groups, &activated), nullptr);
  taosArrayDestroy(stagedState.value->stagedGroups);
  stagedState.value->stagedGroups = taosArrayInit(1, sizeof(SCqStagedGroup));
  ++stagedState.value->stateVersion;
  writeRaw(RawOwner(mndCqStateActionEncode(stagedState.value), sdbFreeRaw));

  EffectiveViewOwner completeView{};
  ASSERT_EQ(mndCqBuildEffectiveView(mnode.get(), 91, &completeView.value), 0);
  EXPECT_EQ(taosArrayGetSize(completeView.value->topics), 2);
}

TEST_F(CqSubscriptionStateTest, pendingAndAbortViewsFailClosedWithPartiallyPublishedOwners) {
  TopicOwner topic;
  fillTopic(topic);
  writeRaw(RawOwner(mndTopicActionEncode(&topic.value), sdbFreeRaw));
  IdentityOwner identity{makeIdentity(91)};
  writeRaw(RawOwner(mndCqConsumerIdentityActionEncode(identity.value), sdbFreeRaw));

  StateOwner pendingState{makeState(7001, "0.cq_topic", "group_a", 91, 2, true, 50)};
  pendingState.value->stateVersion = 2;
  writeRaw(RawOwner(mndCqStateActionEncode(pendingState.value), sdbFreeRaw));
  OpOwner pending{makeOp(CQ_SUB_OP_PENDING, 91, 16, 812)};
  static_cast<SCqTopicInstanceRef *>(taosArrayGet(pending.value->oldTopics, 0))->ownerEpoch = 1;
  static_cast<SCqTopicInstanceRef *>(taosArrayGet(pending.value->newTopics, 0))->ownerEpoch = 2;
  writeRaw(RawOwner(mndCqSubscribeOpActionEncode(pending.value), sdbFreeRaw));
  ConsumerOwner pendingConsumer = makeConsumer(91, 812, 16, CQ_SUB_OP_PENDING);
  writeRaw(RawOwner(mndConsumerActionEncode(pendingConsumer.get()), sdbFreeRaw));

  EffectiveViewOwner pendingView{};
  EXPECT_EQ(mndCqBuildEffectiveView(mnode.get(), 91, &pendingView.value), TSDB_CODE_TMQ_CQ_STALE_STATE);
  EXPECT_EQ(pendingView.value, nullptr);

  StateOwner abortState{makeState(7001, "0.cq_topic", "group_a", 91, 3, true, 60)};
  abortState.value->stateVersion = 3;
  writeRaw(RawOwner(mndCqStateActionEncode(abortState.value), sdbFreeRaw));
  OpOwner aborted{makeOp(CQ_SUB_OP_ABORT, 91, 17, 813)};
  static_cast<SCqTopicInstanceRef *>(taosArrayGet(aborted.value->oldTopics, 0))->ownerEpoch = 2;
  static_cast<SCqTopicInstanceRef *>(taosArrayGet(aborted.value->newTopics, 0))->ownerEpoch = 3;
  writeRaw(RawOwner(mndCqSubscribeOpActionEncode(aborted.value), sdbFreeRaw));
  ASSERT_EQ(mndCqUpdateConsumerReceipt(pendingConsumer.get(), 813, 17, CQ_SUB_OP_ABORT, 0), 0);
  writeRaw(RawOwner(mndConsumerActionEncode(pendingConsumer.get()), sdbFreeRaw));

  EffectiveViewOwner abortView{};
  EXPECT_EQ(mndCqBuildEffectiveView(mnode.get(), 91, &abortView.value), TSDB_CODE_TMQ_CQ_STALE_STATE);
  EXPECT_EQ(abortView.value, nullptr);
}

TEST_F(CqSubscriptionStateTest, retiredIdentityHidesOwnersAndRejectsView) {
  IdentityOwner identity{makeIdentity(91)};
  ASSERT_EQ(mndCqRetireConsumerIdentity(identity.value), 0);
  writeRaw(RawOwner(mndCqConsumerIdentityActionEncode(identity.value), sdbFreeRaw));
  OpOwner op{makeOp(CQ_SUB_OP_ACTIVE, 91, 5, 801)};
  auto *raw = mndCqSubscribeOpActionEncode(op.value);
  ASSERT_NE(raw, nullptr);
  ASSERT_EQ(sdbSetRawStatus(raw, SDB_STATUS_READY), 0);
  EXPECT_EQ(sdbWrite(mnode->pSdb, raw), TSDB_CODE_TMQ_CONSUMER_CLOSED);

  EffectiveViewOwner view{};
  EXPECT_EQ(mndCqBuildEffectiveView(mnode.get(), 91, &view.value), TSDB_CODE_TMQ_CONSUMER_CLOSED);
  EXPECT_EQ(view.value, nullptr);
  EXPECT_EQ(mndCqCheckConsumerIdentity(mnode.get(), 91, 1, "root", "group_a"),
            TSDB_CODE_TMQ_CONSUMER_CLOSED);
}

TEST_F(CqSubscriptionStateTest, absentSubscriptionIndexIsNotReadyRatherThanNoIdentity) {
  mndCqCleanupSubscriptions(mnode.get());
  EXPECT_EQ(mndCqHasRetainedConsumerOp(mnode.get(), 91), TSDB_CODE_MND_CONSUMER_NOT_READY);
  EXPECT_EQ(mndCqCheckConsumerIdentity(mnode.get(), 91, 1, "root", "group_a"),
            TSDB_CODE_MND_CONSUMER_NOT_READY);
}

}  // namespace
