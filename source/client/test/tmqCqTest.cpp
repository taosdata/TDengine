/*
 * Copyright (c) 2026 TAOS Data, Inc.
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 */

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <thread>
#include <vector>

#include "clientTmq.h"
#include "taos.h"
#include "clientTmqCqQuery.h"
#include "clientTmqCqResult.h"
#include "parser.h"
#include "querynodes.h"
#include "tdatablock.h"

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  const char* testConfigDir = std::getenv("TAOS_TEST_CONFIG_DIR");
  if (testConfigDir != nullptr && testConfigDir[0] != '\0') {
    (void)taos_options(TSDB_OPTION_CONFIGDIR, testConfigDir);
  }
  return RUN_ALL_TESTS();
}

namespace {

struct CqRpcScenario {
  int32_t prepareResult = TSDB_CODE_SUCCESS;
  int32_t confirmResult = TSDB_CODE_TIMEOUT_ERROR;
  int32_t statusResult = TSDB_CODE_TIMEOUT_ERROR;
  bool prepareResponded = true;
  bool confirmResponded = true;
  bool statusResponded = true;
  int32_t prepareStage = CQ_SUB_OP_PENDING;
  int32_t confirmStage = CQ_SUB_OP_ACTIVE;
  int32_t abortStage = CQ_SUB_OP_ABORT;
  int32_t statusStage = CQ_SUB_OP_ACTIVE;
  const char *statusTopic = nullptr;
  int32_t positionResult = 0;
  bool positionResponded = true;
  int32_t positionCount = 0;
  bool positionHasSaved = false;
  int64_t positionSavedOffset = 0;
  int32_t positionPrecision = TSDB_TIME_PRECISION_MILLI;
  int8_t positionPurpose = 0;
  int64_t positionInstanceId = 0;
  int64_t positionOwnerEpoch = 0;
  int64_t positionInitSeq = 0;
  int64_t positionRequestSeq = 0;
  int32_t commitResult = 0;
  int32_t commitCount = 0;
  int64_t commitOffset = 0;
  int64_t commitInstanceId = 0;
  int64_t commitOwnerEpoch = 0;
  int32_t commitPrecision = 0;
  const char *positionTopic = nullptr;
  int64_t statusOwnerEpoch = 7;
  int64_t expectedSeq = 0;
  int64_t observedSeq = 0;
  int32_t abortCount = 0;
  int32_t confirmCount = 0;
  int32_t statusCount = 0;
};

template <typename Response>
int32_t makeResponse(const Response &response, int32_t (*serializer)(void *, int32_t, const Response *),
                     void **output) {
  int32_t length = serializer(nullptr, 0, &response);
  if (length <= 0) return length;
  void *buffer = rpcMallocCont(length);
  if (buffer == nullptr) return TSDB_CODE_OUT_OF_MEMORY;
  if (serializer(buffer, length, &response) != length) {
    rpcFreeCont(buffer);
    return TSDB_CODE_INVALID_MSG;
  }
  *output = buffer;
  return length;
}

int32_t cqScenarioRpc(tmq_t *tmq, tmsg_t msgType, const void *payload, int32_t len, void **response,
                      int32_t *responseLen, bool *serverResponded, void *context) {
  (void)tmq;
  auto *scenario = static_cast<CqRpcScenario *>(context);
  *response = nullptr;
  *responseLen = 0;

  if (msgType == TDMT_MND_CQ_SUBSCRIBE_PREPARE) {
    SCqSubscribePrepareReq request{};
    int32_t decodeCode = tDeserializeSCqSubscribePrepareReq(const_cast<void *>(payload), len, &request);
    if (decodeCode != 0) {
      return decodeCode;
    }
    scenario->observedSeq = request.requestSeq;
    if (scenario->expectedSeq != 0 && request.requestSeq != scenario->expectedSeq) {
      return TSDB_CODE_TMQ_CQ_STALE_STATE;
    }
    if (scenario->prepareResult != 0) {
      *serverResponded = scenario->prepareResponded;
      return scenario->prepareResult;
    }

    SCqSubscribePrepareRsp rsp{};
    rsp.protocolVersion = CQ_PROTOCOL_VERSION;
    rsp.opId = 9;
    rsp.stage = scenario->prepareStage;
    *responseLen = makeResponse(rsp, tSerializeSCqSubscribePrepareRsp, response);
    *serverResponded = *responseLen > 0;
    return *responseLen > 0 ? 0 : *responseLen;
  }
  if (msgType == TDMT_MND_CQ_SUBSCRIBE_CONFIRM) {
    ++scenario->confirmCount;
    if (scenario->confirmResult != 0) {
      *serverResponded = scenario->confirmResponded;
      return scenario->confirmResult;
    }
    SCqSubscribeConfirmRsp rsp{};
    rsp.protocolVersion = CQ_PROTOCOL_VERSION;
    rsp.consumerId = 1;
    rsp.opId = 9;
    rsp.requestSeq = scenario->observedSeq;
    rsp.stage = scenario->confirmStage;
    SArray *topics = nullptr;
    if (scenario->statusTopic != nullptr) {
      topics = taosArrayInit(1, sizeof(SCqSubscribeTopic));
      SCqSubscribeTopic topic{};
      topic.topicType = CQ_SUB_TOPIC_CQ;
      tstrncpy(topic.topic, scenario->statusTopic, sizeof(topic.topic));
      topic.instanceId = 42;
      topic.ownerEpoch = scenario->statusOwnerEpoch;
      taosArrayPush(topics, &topic);
      rsp.topics = topics;
    }
    *responseLen = makeResponse(rsp, tSerializeSCqSubscribeConfirmRsp, response);
    taosArrayDestroy(topics);
    *serverResponded = *responseLen > 0;
    return *responseLen > 0 ? 0 : *responseLen;
  }
  if (msgType == TDMT_MND_CQ_SUBSCRIBE_STATUS) {
    ++scenario->statusCount;
    if (scenario->statusResult != 0) {
      *serverResponded = scenario->statusResponded;
      return scenario->statusResult;
    }
    SCqSubscribeStatusRsp rsp{};
    rsp.protocolVersion = CQ_PROTOCOL_VERSION;
    rsp.consumerId = 1;
    rsp.opId = 9;
    rsp.requestSeq = scenario->observedSeq;
    rsp.stage = scenario->statusStage;
    SArray *topics = nullptr;
    if (scenario->statusTopic != nullptr) {
      topics = taosArrayInit(1, sizeof(SCqSubscribeTopic));
      SCqSubscribeTopic topic{};
      topic.topicType = CQ_SUB_TOPIC_CQ;
      tstrncpy(topic.topic, scenario->statusTopic, sizeof(topic.topic));
      topic.instanceId = 42;
      topic.ownerEpoch = scenario->statusOwnerEpoch;
      taosArrayPush(topics, &topic);
      rsp.topics = topics;
    }
    *responseLen = makeResponse(rsp, tSerializeSCqSubscribeStatusRsp, response);
    taosArrayDestroy(topics);
    *serverResponded = *responseLen > 0;
    return *responseLen > 0 ? 0 : *responseLen;
  }
  if (msgType == TDMT_MND_CQ_SUBSCRIBE_ABORT) {
    ++scenario->abortCount;
    SCqSubscribeAbortRsp rsp{};
    rsp.protocolVersion = CQ_PROTOCOL_VERSION;
    rsp.consumerId = 1;
    rsp.opId = 9;
    rsp.requestSeq = scenario->observedSeq;
    rsp.stage = scenario->abortStage;
    *responseLen = makeResponse(rsp, tSerializeSCqSubscribeAbortRsp, response);
    *serverResponded = *responseLen > 0;
    return *responseLen > 0 ? 0 : *responseLen;
  }
  if (msgType == TDMT_MND_CQ_POSITION) {
    ++scenario->positionCount;
    SCqPositionReq request{};
    int32_t decodeCode = tDeserializeSCqPositionReq(const_cast<void *>(payload), len, &request);
    if (decodeCode != 0) return decodeCode;
    scenario->positionRequestSeq = request.requestSeq;
    if (scenario->positionResult != 0) {
      *serverResponded = scenario->positionResponded;
      return scenario->positionResult;
    }
    SCqPositionRsp rsp{};
    rsp.protocolVersion = CQ_PROTOCOL_VERSION;
    rsp.consumerId = request.consumerId;
    rsp.requestSeq =
        scenario->positionRequestSeq == 0 ? request.requestSeq : scenario->positionRequestSeq;
    rsp.initSeq = scenario->positionInitSeq == 0 ? request.initSeq : scenario->positionInitSeq;
    rsp.instanceId =
        scenario->positionInstanceId == 0 ? request.instanceId : scenario->positionInstanceId;
    rsp.ownerEpoch =
        scenario->positionOwnerEpoch == 0 ? request.ownerEpoch : scenario->positionOwnerEpoch;
    rsp.purpose = scenario->positionPurpose == 0 ? request.purpose : scenario->positionPurpose;
    tstrncpy(rsp.topic, scenario->positionTopic == nullptr ? request.topic : scenario->positionTopic,
             sizeof(rsp.topic));
    tstrncpy(rsp.cgroup, request.cgroup, sizeof(rsp.cgroup));
    rsp.hasSaved = scenario->positionHasSaved;
    rsp.savedOffset = scenario->positionSavedOffset;
    rsp.precision = scenario->positionPrecision;
    *responseLen = makeResponse(rsp, tSerializeSCqPositionRsp, response);
    *serverResponded = *responseLen > 0;
    return *responseLen > 0 ? 0 : *responseLen;
  }
  if (msgType == TDMT_MND_CQ_COMMIT) {
    ++scenario->commitCount;
    SCqCommitReq request{};
    int32_t decodeCode = tDeserializeSCqCommitReq(const_cast<void *>(payload), len, &request);
    if (decodeCode != 0) return decodeCode;
    scenario->commitOffset = request.offset;
    scenario->commitInstanceId = request.instanceId;
    scenario->commitOwnerEpoch = request.ownerEpoch;
    scenario->commitPrecision = request.precision;
    *serverResponded = true;
    return scenario->commitResult;
  }
  return TSDB_CODE_INVALID_PARA;
}

SCqClientTopic cqTopic(const char *name) {
  SCqClientTopic topic{};
  tstrncpy(topic.topic, name, sizeof(topic.topic));
  topic.topicType = TOPIC_SUB_TYPE__CQ;
  topic.instanceId = 42;
  topic.ownerEpoch = 7;
  topic.precision = TSDB_TIME_PRECISION_MILLI;
  return topic;
}

int32_t resolveOrdinary(const char *topic, SCqClientTopic *output, void *) {
  tstrncpy(output->topic, topic, sizeof(output->topic));
  output->topicType = 0;
  return 0;
}

int32_t resolveCq(const char *topic, SCqClientTopic *output, void *) {
  *output = cqTopic(topic);
  output->startOffset = 100;
  return 0;
}

int32_t resolveMixed(const char *topic, SCqClientTopic *output, void *param) {
  if (strstr(topic, "ordinary") != nullptr) {
    return resolveOrdinary(topic, output, param);
  }
  return resolveCq(topic, output, param);
}

}  // namespace

TEST(TmqCqTest, InitializesNoSavedAtDefinitionStartWithoutCanCommit) {
  tmq_t tmq{};
  tmq.consumerId = 1;
  tstrncpy(tmq.groupId, "cq_test_group", sizeof(tmq.groupId));
  tmq.cqState = (SCqClientCqState *)taosMemoryCalloc(1, sizeof(SCqClientCqState));
  ASSERT_NE(tmq.cqState, nullptr);
  tmq.cqState->topics = taosArrayInit(1, sizeof(SCqClientTopic));
  ASSERT_NE(tmq.cqState->topics, nullptr);
  SCqClientTopic topic = cqTopic("1.cq_start");
  topic.startOffset = 100;
  ASSERT_NE(taosArrayPush(tmq.cqState->topics, &topic), nullptr);

  CqRpcScenario scenario;
  tmqCqTestSetRpcHook(cqScenarioRpc, &scenario);
  EXPECT_EQ(tmqCqTestInitialize(&tmq), 0);
  SCqClientTopic *state = tmqCqTestFindTopic(&tmq, topic.topic);
  ASSERT_NE(state, nullptr);
  EXPECT_EQ(state->initSeq, 1);
  EXPECT_EQ(state->initState, CQ_TOPIC_INIT__READY);
  EXPECT_EQ(state->readOffset, 100);
  EXPECT_EQ(state->knownCommitted, 0);
  EXPECT_EQ(state->canCommit, 0);

  tmqCqTestClearRpcHook();
  tmqCqDestroy(&tmq);
}

TEST(TmqCqTest, UsesSavedPositionAndCompletesAtEnd) {
  tmq_t tmq{};
  tmq.consumerId = 1;
  tstrncpy(tmq.groupId, "cq_test_group", sizeof(tmq.groupId));
  tmq.cqState = (SCqClientCqState *)taosMemoryCalloc(1, sizeof(SCqClientCqState));
  ASSERT_NE(tmq.cqState, nullptr);
  tmq.cqState->topics = taosArrayInit(1, sizeof(SCqClientTopic));
  ASSERT_NE(tmq.cqState->topics, nullptr);
  SCqClientTopic topic = cqTopic("1.cq_saved");
  topic.startOffset = 100;
  topic.hasEnd = 1;
  topic.endOffset = 200;
  ASSERT_NE(taosArrayPush(tmq.cqState->topics, &topic), nullptr);

  CqRpcScenario scenario;
  scenario.positionHasSaved = true;
  scenario.positionSavedOffset = 250;
  tmqCqTestSetRpcHook(cqScenarioRpc, &scenario);
  EXPECT_EQ(tmqCqTestInitialize(&tmq), 0);
  SCqClientTopic *state = tmqCqTestFindTopic(&tmq, topic.topic);
  ASSERT_NE(state, nullptr);
  EXPECT_EQ(state->initState, CQ_TOPIC_INIT__COMPLETE);
  EXPECT_EQ(state->readOffset, 250);
  EXPECT_EQ(state->knownCommitted, 1);
  EXPECT_EQ(state->committedOffset, 250);
  EXPECT_EQ(state->canCommit, 0);

  tmqCqTestClearRpcHook();
  tmqCqDestroy(&tmq);
}

TEST(TmqCqTest, RetryIncrementsInitSeqAndRejectsLateOldResponse) {
  tmq_t tmq{};
  tmq.consumerId = 1;
  tstrncpy(tmq.groupId, "cq_test_group", sizeof(tmq.groupId));
  tmq.cqState = (SCqClientCqState *)taosMemoryCalloc(1, sizeof(SCqClientCqState));
  ASSERT_NE(tmq.cqState, nullptr);
  tmq.cqState->topics = taosArrayInit(1, sizeof(SCqClientTopic));
  ASSERT_NE(tmq.cqState->topics, nullptr);
  SCqClientTopic topic = cqTopic("1.cq_retry_init");
  topic.startOffset = 100;
  ASSERT_NE(taosArrayPush(tmq.cqState->topics, &topic), nullptr);

  CqRpcScenario scenario;
  scenario.positionResult = TSDB_CODE_TIMEOUT_ERROR;
  scenario.positionResponded = false;
  tmqCqTestSetRpcHook(cqScenarioRpc, &scenario);
  EXPECT_EQ(tmqCqTestInitialize(&tmq), TSDB_CODE_TIMEOUT_ERROR);
  SCqClientTopic *state = tmqCqTestFindTopic(&tmq, topic.topic);
  ASSERT_NE(state, nullptr);
  EXPECT_EQ(state->initSeq, 1);
  EXPECT_NE(state->initState, CQ_TOPIC_INIT__READY);

  SCqPositionRsp stale{};
  stale.protocolVersion = CQ_PROTOCOL_VERSION;
  stale.consumerId = tmq.consumerId;
  stale.requestSeq = state->initRequestSeq;
  stale.initSeq = 1;
  stale.instanceId = state->instanceId;
  stale.ownerEpoch = state->ownerEpoch;
  stale.purpose = CQ_POSITION_FOR_INITIALIZE;
  stale.hasSaved = true;
  stale.savedOffset = 150;
  stale.precision = state->precision;
  tstrncpy(stale.topic, state->topic, sizeof(stale.topic));
  tstrncpy(stale.cgroup, tmq.groupId, sizeof(stale.cgroup));

  scenario.positionResult = 0;
  scenario.positionResponded = true;
  EXPECT_EQ(tmqCqTestInitialize(&tmq), 0);
  EXPECT_EQ(state->initSeq, 2);
  EXPECT_EQ(state->readOffset, 100);
  EXPECT_EQ(tmqCqTestApplyPosition(&tmq, &stale), TSDB_CODE_TMQ_CQ_STALE_STATE);
  EXPECT_EQ(state->readOffset, 100);

  tmqCqTestClearRpcHook();
  tmqCqDestroy(&tmq);
}

TEST(TmqCqTest, RejectsPositionForWrongOwnerAndDuplicateCompletion) {
  tmq_t tmq{};
  tmq.consumerId = 1;
  tstrncpy(tmq.groupId, "cq_test_group", sizeof(tmq.groupId));
  tmq.cqState = (SCqClientCqState *)taosMemoryCalloc(1, sizeof(SCqClientCqState));
  ASSERT_NE(tmq.cqState, nullptr);
  tmq.cqState->topics = taosArrayInit(1, sizeof(SCqClientTopic));
  ASSERT_NE(tmq.cqState->topics, nullptr);
  SCqClientTopic topic = cqTopic("1.cq_owner");
  topic.startOffset = 100;
  ASSERT_NE(taosArrayPush(tmq.cqState->topics, &topic), nullptr);

  CqRpcScenario scenario;
  tmqCqTestSetRpcHook(cqScenarioRpc, &scenario);
  EXPECT_EQ(tmqCqTestInitialize(&tmq), 0);
  SCqClientTopic *state = tmqCqTestFindTopic(&tmq, topic.topic);
  ASSERT_NE(state, nullptr);
  int64_t read = state->readOffset;
  int64_t initSeq = state->initSeq;

  SCqPositionRsp response{};
  response.protocolVersion = CQ_PROTOCOL_VERSION;
  response.consumerId = tmq.consumerId;
  response.requestSeq = state->initRequestSeq;
  response.initSeq = initSeq;
  response.instanceId = state->instanceId;
  response.ownerEpoch = state->ownerEpoch + 1;
  response.purpose = CQ_POSITION_FOR_INITIALIZE;
  response.hasSaved = true;
  response.savedOffset = 500;
  response.precision = state->precision;
  tstrncpy(response.topic, state->topic, sizeof(response.topic));
  tstrncpy(response.cgroup, tmq.groupId, sizeof(response.cgroup));
  EXPECT_EQ(tmqCqTestApplyPosition(&tmq, &response), TSDB_CODE_TMQ_CQ_STALE_STATE);
  EXPECT_EQ(state->readOffset, read);

  response.ownerEpoch = state->ownerEpoch;
  EXPECT_EQ(tmqCqTestApplyPosition(&tmq, &response), TSDB_CODE_TMQ_CQ_STALE_STATE);
  EXPECT_EQ(state->readOffset, read);

  tmqCqTestClearRpcHook();
  tmqCqDestroy(&tmq);
}

TEST(TmqCqTest, RejectsPositionWithWrongInstanceOrPrecisionAndKeepsTopicNotReady) {
  tmq_t tmq{};
  tmq.consumerId = 1;
  tstrncpy(tmq.groupId, "cq_test_group", sizeof(tmq.groupId));
  tmq.cqState = (SCqClientCqState *)taosMemoryCalloc(1, sizeof(SCqClientCqState));
  ASSERT_NE(tmq.cqState, nullptr);
  tmq.cqState->topics = taosArrayInit(1, sizeof(SCqClientTopic));
  ASSERT_NE(tmq.cqState->topics, nullptr);
  SCqClientTopic topic = cqTopic("1.cq_precision");
  topic.startOffset = 100;
  ASSERT_NE(taosArrayPush(tmq.cqState->topics, &topic), nullptr);

  CqRpcScenario scenario;
  scenario.positionInstanceId = 43;
  tmqCqTestSetRpcHook(cqScenarioRpc, &scenario);
  EXPECT_EQ(tmqCqTestInitialize(&tmq), TSDB_CODE_TMQ_CQ_STALE_STATE);
  SCqClientTopic *state = tmqCqTestFindTopic(&tmq, topic.topic);
  ASSERT_NE(state, nullptr);
  EXPECT_EQ(state->initState, CQ_TOPIC_INIT__WAIT);
  EXPECT_EQ(state->readOffset, 0);

  scenario.positionInstanceId = 0;
  scenario.positionPrecision = TSDB_TIME_PRECISION_MICRO;
  EXPECT_EQ(tmqCqTestInitialize(&tmq), TSDB_CODE_TMQ_CQ_STALE_STATE);
  EXPECT_EQ(state->initState, CQ_TOPIC_INIT__WAIT);
  EXPECT_EQ(state->readOffset, 0);
  EXPECT_EQ(state->initSeq, 2);

  scenario.positionPrecision = TSDB_TIME_PRECISION_MILLI;
  scenario.positionPurpose = CQ_POSITION_FOR_COMMITTED;
  EXPECT_EQ(tmqCqTestInitialize(&tmq), TSDB_CODE_TMQ_CQ_STALE_STATE);
  EXPECT_EQ(state->initState, CQ_TOPIC_INIT__WAIT);
  EXPECT_EQ(state->readOffset, 0);
  EXPECT_EQ(state->initSeq, 3);

  tmqCqTestClearRpcHook();
  tmqCqDestroy(&tmq);
}

TEST(TmqCqTest, InitializesOnlyPendingTopics) {
  tmq_t tmq{};
  tmq.consumerId = 1;
  tstrncpy(tmq.groupId, "cq_test_group", sizeof(tmq.groupId));
  tmq.cqState = (SCqClientCqState *)taosMemoryCalloc(1, sizeof(SCqClientCqState));
  ASSERT_NE(tmq.cqState, nullptr);
  tmq.cqState->topics = taosArrayInit(2, sizeof(SCqClientTopic));
  ASSERT_NE(tmq.cqState->topics, nullptr);
  SCqClientTopic ready = cqTopic("1.cq_ready");
  ready.startOffset = 10;
  ready.initState = CQ_TOPIC_INIT__READY;
  ready.readOffset = 20;
  ready.initSeq = 4;
  ASSERT_NE(taosArrayPush(tmq.cqState->topics, &ready), nullptr);
  SCqClientTopic pending = cqTopic("1.cq_pending");
  pending.startOffset = 30;
  ASSERT_NE(taosArrayPush(tmq.cqState->topics, &pending), nullptr);

  CqRpcScenario scenario;
  tmqCqTestSetRpcHook(cqScenarioRpc, &scenario);
  EXPECT_EQ(tmqCqTestInitialize(&tmq), 0);
  EXPECT_EQ(scenario.positionCount, 1);
  SCqClientTopic *readyState = tmqCqTestFindTopic(&tmq, ready.topic);
  SCqClientTopic *pendingState = tmqCqTestFindTopic(&tmq, pending.topic);
  ASSERT_NE(readyState, nullptr);
  ASSERT_NE(pendingState, nullptr);
  EXPECT_EQ(readyState->readOffset, 20);
  EXPECT_EQ(readyState->initSeq, 4);
  EXPECT_EQ(pendingState->readOffset, 30);
  EXPECT_EQ(pendingState->initSeq, 1);

  tmqCqTestClearRpcHook();
  tmqCqDestroy(&tmq);
}

TEST(TmqCqTest, NewOwnerEpochReinitializesFromDefinitionStart) {
  tmq_t tmq{};
  tmq.consumerId = 1;
  tstrncpy(tmq.groupId, "cq_test_group", sizeof(tmq.groupId));
  tmq.sessionTimeoutMs = 30000;
  tmq.maxPollIntervalMs = 300000;
  tmq.cqTimerTestMode = 1;
  tmq.cqState = (SCqClientCqState *)taosMemoryCalloc(1, sizeof(SCqClientCqState));
  ASSERT_NE(tmq.cqState, nullptr);
  tmq.cqState->topics = taosArrayInit(1, sizeof(SCqClientTopic));
  ASSERT_NE(tmq.cqState->topics, nullptr);
  SCqClientTopic active = cqTopic("1.cq_reowner");
  active.startOffset = 100;
  active.initState = CQ_TOPIC_INIT__READY;
  active.readOffset = 150;
  active.initSeq = 3;
  ASSERT_NE(taosArrayPush(tmq.cqState->topics, &active), nullptr);

  CqRpcScenario scenario;
  scenario.confirmResult = 0;
  scenario.statusOwnerEpoch = 8;
  scenario.statusTopic = active.topic;
  tmqCqTestSetRpcHook(cqScenarioRpc, &scenario);
  SCqClientTopic requested = active;
  ASSERT_EQ(tmqCqTestCreatePending(&tmq, &requested, 1), 0);
  ASSERT_EQ(tmqCqTestDrive(&tmq), 0);
  ASSERT_EQ(tmqCqTestInstallActive(&tmq), 0);

  SCqClientTopic *state = tmqCqTestFindTopic(&tmq, active.topic);
  ASSERT_NE(state, nullptr);
  EXPECT_EQ(state->ownerEpoch, 8);
  EXPECT_EQ(state->readOffset, active.startOffset);
  EXPECT_EQ(state->initSeq, 4);

  SCqPositionRsp oldOwner{};
  oldOwner.protocolVersion = CQ_PROTOCOL_VERSION;
  oldOwner.consumerId = tmq.consumerId;
  oldOwner.requestSeq = state->initRequestSeq;
  oldOwner.initSeq = state->initSeq;
  oldOwner.instanceId = state->instanceId;
  oldOwner.ownerEpoch = 7;
  oldOwner.purpose = CQ_POSITION_FOR_INITIALIZE;
  oldOwner.precision = state->precision;
  tstrncpy(oldOwner.topic, state->topic, sizeof(oldOwner.topic));
  tstrncpy(oldOwner.cgroup, tmq.groupId, sizeof(oldOwner.cgroup));
  EXPECT_EQ(tmqCqTestApplyPosition(&tmq, &oldOwner), TSDB_CODE_TMQ_CQ_STALE_STATE);

  tmqCqTestClearRpcHook();
  tmqCqDestroy(&tmq);
}

TEST(TmqCqTest, ActiveInitializationFailureClearsPendingAndAllowsNextSet) {
  STscObj tsc{};
  tsc.acctId = 1;
  tmq_t tmq{};
  tmq.pTscObj = &tsc;
  tmq.consumerId = 1;
  tstrncpy(tmq.groupId, "cq_test_group", sizeof(tmq.groupId));
  tmq.sessionTimeoutMs = 30000;
  tmq.maxPollIntervalMs = 300000;
  tmq.cqTimerTestMode = 1;
  tmq.cqState = (SCqClientCqState *)taosMemoryCalloc(1, sizeof(SCqClientCqState));
  ASSERT_NE(tmq.cqState, nullptr);
  tmq.cqState->everUsed = 1;
  tmq.cqState->capabilityKnown = 1;
  tmq.cqState->capabilities = CQ_CAPABILITY_SUBSCRIPTION_OPERATIONS | CQ_CAPABILITY_COMMIT;

  CqRpcScenario scenario;
  scenario.prepareResult = 0;
  scenario.confirmResult = 0;
  scenario.positionResult = TSDB_CODE_TIMEOUT_ERROR;
  scenario.positionResponded = false;
  tmqCqTestSetRpcHook(cqScenarioRpc, &scenario);
  tmqCqTestSetResolveHook(resolveCq, nullptr);

  SCqClientTopic first = cqTopic("1.cq_first");
  ASSERT_EQ(tmqCqTestCreatePending(&tmq, &first, 1), 0);
  ASSERT_EQ(tmqCqTestDrive(&tmq), 0);
  // The server confirmed the subscription, so a failed position probe must not fail the subscribe
  // call; the topic stays in the active set with the cause recorded for the next poll to retry.
  EXPECT_EQ(tmqCqTestInstallActive(&tmq), 0);
  EXPECT_EQ(tmqCqTestGetPending(&tmq), nullptr);
  SCqClientTopic *unready = tmqCqTestFindTopic(&tmq, "1.cq_first");
  ASSERT_NE(unready, nullptr);
  EXPECT_NE(unready->initState, CQ_TOPIC_INIT__READY);
  EXPECT_EQ(unready->pollError, TSDB_CODE_TIMEOUT_ERROR);

  scenario.positionResult = 0;
  scenario.positionResponded = true;
  tmq_list_t *topics = tmq_list_new();
  ASSERT_NE(topics, nullptr);
  ASSERT_EQ(tmq_list_append(topics, "cq_second"), 0);
  bool handled = false;
  EXPECT_EQ(tmqCqTrySubscribe(&tmq, topics, &handled), 0);
  EXPECT_TRUE(handled);
  ASSERT_NE(tmq.cqState->topics, nullptr);
  ASSERT_EQ(taosArrayGetSize(tmq.cqState->topics), 1);
  EXPECT_STREQ(((SCqClientTopic *)taosArrayGet(tmq.cqState->topics, 0))->topic, "1.cq_second");
  SCqClientTopic *installed = tmqCqTestFindTopic(&tmq, "1.cq_second");
  ASSERT_NE(installed, nullptr);
  EXPECT_EQ(installed->initState, CQ_TOPIC_INIT__READY);

  tmq_list_destroy(topics);
  tmqCqTestClearResolveHook();
  tmqCqTestClearRpcHook();
  tmqCqDestroy(&tmq);
}

TEST(TmqCqTest, ReportsActiveOrdinaryAndCqTopicsWithoutDuplicates) {
  tmq_t tmq{};
  tmq.cqState = (SCqClientCqState *)taosMemoryCalloc(1, sizeof(SCqClientCqState));
  ASSERT_NE(tmq.cqState, nullptr);
  tmq.cqState->everUsed = 1;
  tmq.cqState->topics = taosArrayInit(2, sizeof(SCqClientTopic));
  ASSERT_NE(tmq.cqState->topics, nullptr);

  SCqClientTopic ordinary{};
  tstrncpy(ordinary.topic, "1.cq_ordinary", sizeof(ordinary.topic));
  ASSERT_NE(taosArrayPush(tmq.cqState->topics, &ordinary), nullptr);
  SCqClientTopic cq{};
  tstrncpy(cq.topic, "1.cq_query", sizeof(cq.topic));
  cq.topicType = TOPIC_SUB_TYPE__CQ;
  ASSERT_NE(taosArrayPush(tmq.cqState->topics, &cq), nullptr);

  tmq_list_t *subscription = tmq_list_new();
  ASSERT_NE(subscription, nullptr);
  ASSERT_EQ(tmq_list_append(subscription, "cq_ordinary"), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tmqCqAppendSubscription(&tmq, subscription), TSDB_CODE_SUCCESS);
  EXPECT_EQ(tmq_list_get_size(subscription), 2);
  EXPECT_TRUE(tmqCqHasOrdinaryActive(&tmq));
  tmq_list_destroy(subscription);
  tmqCqDestroy(&tmq);
}

TEST(TmqCqTest, CqIsNotEnabledWithoutActiveTopics) {
  tmq_t tmq{};
  EXPECT_FALSE(tmqCqIsEnabled(&tmq));
  tmq.cqState = (SCqClientCqState *)taosMemoryCalloc(1, sizeof(SCqClientCqState));
  ASSERT_NE(tmq.cqState, nullptr);
  tmq.cqState->everUsed = 1;
  EXPECT_TRUE(tmqCqIsEnabled(&tmq));
  EXPECT_FALSE(tmqCqHasOrdinaryActive(&tmq));
  tmqCqDestroy(&tmq);
}

TEST(TmqCqTest, DestroyReleasesPendingOperationStorage) {
  tmq_t tmq{};
  tmq.cqState = (SCqClientCqState *)taosMemoryCalloc(1, sizeof(SCqClientCqState));
  ASSERT_NE(tmq.cqState, nullptr);
  tmq.cqState->pendingOp = (SCqClientSubscribeOp *)taosMemoryCalloc(1, sizeof(SCqClientSubscribeOp));
  ASSERT_NE(tmq.cqState->pendingOp, nullptr);
  tmq.cqState->pendingOp->newTopics = taosArrayInit(1, sizeof(SCqClientTopic));
  tmq.cqState->pendingOp->resultTopics = taosArrayInit(1, sizeof(SCqClientTopic));
  ASSERT_NE(tmq.cqState->pendingOp->newTopics, nullptr);
  ASSERT_NE(tmq.cqState->pendingOp->resultTopics, nullptr);

  tmqCqDestroy(&tmq);
  EXPECT_EQ(tmq.cqState, nullptr);
}

TEST(TmqCqTest, RetainsRequestSequenceWhenPrepareResponseIsLost) {
  tmq_t tmq{};
  tmq.consumerId = 1;
  tstrncpy(tmq.groupId, "cq_test_group", sizeof(tmq.groupId));
  tmq.sessionTimeoutMs = 30000;
  tmq.maxPollIntervalMs = 300000;
  tmq.cqTimerTestMode = 1;
  CqRpcScenario scenario;
  scenario.prepareResult = TSDB_CODE_TIMEOUT_ERROR;
  scenario.prepareResponded = false;
  tmqCqTestSetRpcHook(cqScenarioRpc, &scenario);

  SCqClientTopic topic = cqTopic("1.cq_retry");
  ASSERT_EQ(tmqCqTestCreatePending(&tmq, &topic, 1), 0);
  SCqClientSubscribeOp *operation = tmqCqTestGetPending(&tmq);
  ASSERT_NE(operation, nullptr);
  int64_t originalSeq = operation->requestSeq;

  EXPECT_EQ(tmqCqTestDrive(&tmq), TSDB_CODE_TIMEOUT_ERROR);
  ASSERT_EQ(tmqCqTestGetPending(&tmq), operation);
  EXPECT_EQ(operation->requestSeq, originalSeq);

  scenario.prepareResult = 0;
  scenario.confirmResult = 0;
  scenario.expectedSeq = originalSeq;
  EXPECT_EQ(tmqCqTestDrive(&tmq), 0);
  EXPECT_EQ(scenario.observedSeq, originalSeq);
  EXPECT_EQ(operation->stage, CQ_SUB_OP_ACTIVE);

  tmqCqTestClearRpcHook();
  tmqCqDestroy(&tmq);
}

TEST(TmqCqTest, KeepsUnknownConfirmPendingUntilStatusResolves) {
  tmq_t tmq{};
  tmq.consumerId = 1;
  tstrncpy(tmq.groupId, "cq_test_group", sizeof(tmq.groupId));
  tmq.sessionTimeoutMs = 30000;
  tmq.maxPollIntervalMs = 300000;
  tmq.cqTimerTestMode = 1;
  CqRpcScenario scenario;
  scenario.prepareResult = 0;
  scenario.confirmResult = TSDB_CODE_TIMEOUT_ERROR;
  scenario.statusResult = TSDB_CODE_TIMEOUT_ERROR;
  scenario.confirmResponded = false;
  scenario.statusResponded = false;
  tmqCqTestSetRpcHook(cqScenarioRpc, &scenario);

  SCqClientTopic topic = cqTopic("1.cq_confirm");
  ASSERT_EQ(tmqCqTestCreatePending(&tmq, &topic, 1), 0);
  SCqClientSubscribeOp *operation = tmqCqTestGetPending(&tmq);
  ASSERT_NE(operation, nullptr);

  EXPECT_EQ(tmqCqTestDrive(&tmq), TSDB_CODE_TIMEOUT_ERROR);
  ASSERT_EQ(tmqCqTestGetPending(&tmq), operation);
  EXPECT_EQ(operation->stage, CQ_SUB_OP_PENDING);
  EXPECT_EQ(operation->confirmRequested, 1);

  EXPECT_EQ(tmqCqTestDrive(&tmq), TSDB_CODE_TIMEOUT_ERROR);
  ASSERT_EQ(tmqCqTestGetPending(&tmq), operation);
  EXPECT_EQ(scenario.statusCount, 1);

  scenario.statusResult = 0;
  scenario.statusStage = CQ_SUB_OP_ACTIVE;
  EXPECT_EQ(tmqCqTestDrive(&tmq), 0);
  EXPECT_EQ(operation->stage, CQ_SUB_OP_ACTIVE);
  EXPECT_EQ(scenario.abortCount, 0);
  EXPECT_EQ(scenario.statusCount, 2);

  tmqCqTestClearRpcHook();
  tmqCqDestroy(&tmq);
}

TEST(TmqCqTest, DropsPendingOperationAfterDefinitiveConsumerClosed) {
  tmq_t tmq{};
  tmq.consumerId = 1;
  tstrncpy(tmq.groupId, "cq_test_group", sizeof(tmq.groupId));
  tmq.sessionTimeoutMs = 30000;
  tmq.maxPollIntervalMs = 300000;
  tmq.cqTimerTestMode = 1;
  CqRpcScenario scenario;
  scenario.prepareResult = TSDB_CODE_TMQ_CONSUMER_CLOSED;
  tmqCqTestSetRpcHook(cqScenarioRpc, &scenario);

  SCqClientTopic topic = cqTopic("1.cq_closed");
  ASSERT_EQ(tmqCqTestCreatePending(&tmq, &topic, 1), 0);
  ASSERT_NE(tmqCqTestGetPending(&tmq), nullptr);

  EXPECT_EQ(tmqCqTestDrive(&tmq), TSDB_CODE_TMQ_CONSUMER_CLOSED);
  EXPECT_EQ(tmqCqTestGetPending(&tmq), nullptr);

  tmqCqTestClearRpcHook();
  tmqCqDestroy(&tmq);
}

TEST(TmqCqTest, PendingStatusKeepsPreparedInstallSet) {
  tmq_t tmq{};
  tmq.consumerId = 1;
  tstrncpy(tmq.groupId, "cq_test_group", sizeof(tmq.groupId));
  tmq.sessionTimeoutMs = 30000;
  tmq.maxPollIntervalMs = 300000;
  tmq.cqTimerTestMode = 1;
  CqRpcScenario scenario;
  scenario.prepareResult = 0;
  scenario.confirmResult = TSDB_CODE_TIMEOUT_ERROR;
  scenario.confirmResponded = false;
  tmqCqTestSetRpcHook(cqScenarioRpc, &scenario);

  SCqClientTopic topic = cqTopic("1.cq_requested");
  ASSERT_EQ(tmqCqTestCreatePending(&tmq, &topic, 1), 0);
  SCqClientSubscribeOp *operation = tmqCqTestGetPending(&tmq);
  ASSERT_NE(operation, nullptr);
  EXPECT_EQ(tmqCqTestDrive(&tmq), TSDB_CODE_TIMEOUT_ERROR);

  scenario.statusResult = 0;
  scenario.statusStage = CQ_SUB_OP_PENDING;
  scenario.statusTopic = "1.cq_previous";
  EXPECT_EQ(tmqCqTestDrive(&tmq), TSDB_CODE_TIMEOUT_ERROR);
  ASSERT_EQ(tmqCqTestGetPending(&tmq), operation);
  ASSERT_NE(operation->installTopics, nullptr);
  const SCqClientTopic *install = (const SCqClientTopic *)taosArrayGet(operation->installTopics, 0);
  EXPECT_STREQ(install->topic, "1.cq_requested");

  scenario.statusStage = CQ_SUB_OP_ACTIVE;
  scenario.statusTopic = "1.cq_requested";
  EXPECT_EQ(tmqCqTestDrive(&tmq), 0);
  EXPECT_EQ(operation->stage, CQ_SUB_OP_ACTIVE);
  EXPECT_EQ(tmqCqTestInstallActive(&tmq), 0);
  ASSERT_NE(tmq.cqState->topics, nullptr);
  const SCqClientTopic *active = (const SCqClientTopic *)taosArrayGet(tmq.cqState->topics, 0);
  EXPECT_STREQ(active->topic, "1.cq_requested");
  EXPECT_EQ(active->ownerEpoch, 7);

  tmqCqTestClearRpcHook();
  tmqCqDestroy(&tmq);
}

TEST(TmqCqTest, RejectsSubscriptionMixingCqAndOrdinaryTopics) {
  STscObj tsc{};
  tsc.acctId = 1;
  tmq_t tmq{};
  tmq.pTscObj = &tsc;
  tmq.consumerId = 7;
  CqRpcScenario scenario;
  tmqCqTestSetResolveHook(resolveMixed, nullptr);
  tmqCqTestSetRpcHook(cqScenarioRpc, &scenario);

  tmq_list_t *topics = tmq_list_new();
  ASSERT_NE(topics, nullptr);
  ASSERT_EQ(tmq_list_append(topics, "cq_one"), 0);
  ASSERT_EQ(tmq_list_append(topics, "ordinary_one"), 0);
  bool handled = false;
  EXPECT_EQ(tmqCqTrySubscribe(&tmq, topics, &handled), TSDB_CODE_TMQ_CQ_MIXED_SUBSCRIPTION);
  EXPECT_TRUE(handled);
  EXPECT_EQ(scenario.observedSeq, 0);
  EXPECT_EQ(tmq.cqState, nullptr);

  tmq_list_destroy(topics);
  tmqCqTestClearResolveHook();
  tmqCqTestClearRpcHook();
  tmqCqDestroy(&tmq);
}

TEST(TmqCqTest, OrdinaryOnlySetDoesNotRequireCqCapability) {
  STscObj tsc{};
  tsc.acctId = 1;
  tmq_t tmq{};
  tmq.pTscObj = &tsc;
  CqRpcScenario scenario;
  scenario.prepareResult = TSDB_CODE_TMQ_CQ_NOT_SUPPORTED;
  tmqCqTestSetResolveHook(resolveOrdinary, nullptr);
  tmqCqTestSetRpcHook(cqScenarioRpc, &scenario);

  tmq_list_t *topics = tmq_list_new();
  ASSERT_NE(topics, nullptr);
  ASSERT_EQ(tmq_list_append(topics, "ordinary_topic"), 0);
  bool handled = true;
  EXPECT_EQ(tmqCqTrySubscribe(&tmq, topics, &handled), 0);
  EXPECT_FALSE(handled);
  EXPECT_EQ(scenario.observedSeq, 0);

  tmq_list_destroy(topics);
  tmqCqTestClearResolveHook();
  tmqCqTestClearRpcHook();
  tmqCqDestroy(&tmq);
}

TEST(TmqCqTest, SubscriptionWaitsForCqOperationLock) {
  tmq_t tmq{};
  taosInitRWLatch(&tmq.lock);
  ASSERT_EQ(taosThreadMutexInit(&tmq.cqOpLock, nullptr), 0);
  tmq.cqOpLockReady = 1;
  tmq.clientTopics = taosArrayInit(0, sizeof(SMqClientTopic));
  ASSERT_NE(tmq.clientTopics, nullptr);
  tmq.cqState = (SCqClientCqState *)taosMemoryCalloc(1, sizeof(SCqClientCqState));
  ASSERT_NE(tmq.cqState, nullptr);
  tmq.cqState->everUsed = 1;
  tmq.cqState->topics = taosArrayInit(1, sizeof(SCqClientTopic));
  ASSERT_NE(tmq.cqState->topics, nullptr);
  SCqClientTopic topic = cqTopic("1.cq_locked");
  ASSERT_NE(taosArrayPush(tmq.cqState->topics, &topic), nullptr);

  std::atomic<bool> held{false};
  std::thread holder([&tmq, &held]() {
    (void)taosThreadMutexLock(&tmq.cqOpLock);
    held.store(true);
    std::this_thread::sleep_for(std::chrono::milliseconds(120));
    (void)taosThreadMutexUnlock(&tmq.cqOpLock);
  });
  while (!held.load()) std::this_thread::yield();

  tmq_list_t *subscription = nullptr;
  auto start = std::chrono::steady_clock::now();
  EXPECT_EQ(tmq_subscription(&tmq, &subscription), 0);
  auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::steady_clock::now() - start);
  EXPECT_GE(elapsed.count(), 80);
  holder.join();

  EXPECT_EQ(tmq_list_get_size(subscription), 1);
  tmq_list_destroy(subscription);
  taosArrayDestroy(tmq.clientTopics);
  tmqCqDestroy(&tmq);
  EXPECT_EQ(taosThreadMutexDestroy(&tmq.cqOpLock), 0);
}

TEST(TmqCqTest, TopicReadyWaitsForCqOperationLock) {
  tmq_t tmq{};
  ASSERT_EQ(taosThreadMutexInit(&tmq.cqOpLock, nullptr), 0);
  tmq.cqOpLockReady = 1;
  tmq.cqState = (SCqClientCqState *)taosMemoryCalloc(1, sizeof(SCqClientCqState));
  ASSERT_NE(tmq.cqState, nullptr);
  tmq.cqState->topics = taosArrayInit(1, sizeof(SCqClientTopic));
  ASSERT_NE(tmq.cqState->topics, nullptr);
  SCqClientTopic topic = cqTopic("1.cq_ready");
  topic.initState = CQ_TOPIC_INIT__READY;
  ASSERT_NE(taosArrayPush(tmq.cqState->topics, &topic), nullptr);

  std::atomic<bool> held{false};
  std::thread holder([&tmq, &held]() {
    (void)taosThreadMutexLock(&tmq.cqOpLock);
    held.store(true);
    std::this_thread::sleep_for(std::chrono::milliseconds(120));
    (void)taosThreadMutexUnlock(&tmq.cqOpLock);
  });
  while (!held.load()) std::this_thread::yield();

  auto start = std::chrono::steady_clock::now();
  EXPECT_TRUE(tmqCqTopicReady(&tmq, topic.topic));
  auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::steady_clock::now() - start);
  EXPECT_GE(elapsed.count(), 80);
  holder.join();

  tmqCqDestroy(&tmq);
  EXPECT_EQ(taosThreadMutexDestroy(&tmq.cqOpLock), 0);
}

TEST(TmqCqTest, CancelPendingUsesStatusAndAbortWithoutConfirm) {
  tmq_t tmq{};
  tmq.consumerId = 1;
  tstrncpy(tmq.groupId, "cq_test_group", sizeof(tmq.groupId));
  tmq.sessionTimeoutMs = 30000;
  tmq.maxPollIntervalMs = 300000;
  tmq.cqTimerTestMode = 1;
  CqRpcScenario scenario;
  scenario.prepareResult = 0;
  scenario.statusResult = 0;
  scenario.statusStage = CQ_SUB_OP_PENDING;
  scenario.abortStage = CQ_SUB_OP_ABORT;
  tmqCqTestSetRpcHook(cqScenarioRpc, &scenario);

  SCqClientTopic topic = cqTopic("1.cq_cancel");
  ASSERT_EQ(tmqCqTestCreatePending(&tmq, &topic, 1), 0);
  ASSERT_NE(tmqCqTestGetPending(&tmq), nullptr);
  EXPECT_EQ(tmqCqCancelPending(&tmq), 0);
  EXPECT_EQ(scenario.confirmCount, 0);
  EXPECT_EQ(scenario.statusCount, 1);
  EXPECT_EQ(scenario.abortCount, 1);
  EXPECT_EQ(tmqCqTestGetPending(&tmq), nullptr);

  tmqCqTestClearRpcHook();
  tmqCqDestroy(&tmq);
}

TEST(TmqCqTest, CancelPendingInstallsPublishedActiveSet) {
  tmq_t tmq{};
  tmq.consumerId = 1;
  tstrncpy(tmq.groupId, "cq_test_group", sizeof(tmq.groupId));
  tmq.sessionTimeoutMs = 30000;
  tmq.maxPollIntervalMs = 300000;
  tmq.cqTimerTestMode = 1;
  tmq.cqState = (SCqClientCqState *)taosMemoryCalloc(1, sizeof(SCqClientCqState));
  ASSERT_NE(tmq.cqState, nullptr);
  tmq.cqState->everUsed = 1;
  tmq.cqState->topics = taosArrayInit(1, sizeof(SCqClientTopic));
  ASSERT_NE(tmq.cqState->topics, nullptr);
  SCqClientTopic oldTopic = cqTopic("1.cq_old");
  ASSERT_NE(taosArrayPush(tmq.cqState->topics, &oldTopic), nullptr);

  CqRpcScenario scenario;
  scenario.prepareResult = 0;
  scenario.statusResult = 0;
  scenario.statusStage = CQ_SUB_OP_ACTIVE;
  scenario.statusTopic = "1.cq_new";
  tmqCqTestSetRpcHook(cqScenarioRpc, &scenario);

  SCqClientTopic requested = cqTopic("1.cq_new");
  ASSERT_EQ(tmqCqTestCreatePending(&tmq, &requested, 1), 0);
  ASSERT_NE(tmqCqTestGetPending(&tmq), nullptr);
  EXPECT_EQ(tmqCqCancelPending(&tmq), 0);
  EXPECT_EQ(scenario.confirmCount, 0);
  EXPECT_EQ(scenario.abortCount, 0);
  EXPECT_EQ(tmqCqTestGetPending(&tmq), nullptr);
  ASSERT_EQ(taosArrayGetSize(tmq.cqState->topics), 1);
  SCqClientTopic *installed = (SCqClientTopic *)taosArrayGet(tmq.cqState->topics, 0);
  ASSERT_NE(installed, nullptr);
  EXPECT_STREQ(installed->topic, "1.cq_new");
  EXPECT_EQ(installed->ownerEpoch, scenario.statusOwnerEpoch);
  EXPECT_EQ(tmq.cqState->activeSetVersion, 1);
  EXPECT_EQ(tmqCqTestFindTopic(&tmq, "1.cq_old"), nullptr);

  tmqCqTestClearRpcHook();
  tmqCqDestroy(&tmq);
}

TEST(TmqCqTest, PureCqStartsCommitTimerWithoutEndpointTimer) {
  tmq_t tmq{};
  tmq.consumerId = 1;
  tstrncpy(tmq.groupId, "cq_test_group", sizeof(tmq.groupId));
  tmq.sessionTimeoutMs = 30000;
  tmq.maxPollIntervalMs = 300000;
  tmq.autoCommit = 1;
  tmq.autoCommitInterval = 1000;
  tmq.cqTimerTestMode = 1;
  CqRpcScenario scenario;
  scenario.prepareResult = 0;
  scenario.confirmResult = 0;
  tmqCqTestSetRpcHook(cqScenarioRpc, &scenario);

  SCqClientTopic topic = cqTopic("1.cq_timer");
  ASSERT_EQ(tmqCqTestCreatePending(&tmq, &topic, 1), 0);
  EXPECT_EQ(tmqCqTestDrive(&tmq), 0);
  EXPECT_EQ(tmq.cqEpTimerStartCount, 0);
  EXPECT_EQ(tmq.cqCommitTimerStartCount, 1);
  EXPECT_EQ(tmq.epTimer, nullptr);
  EXPECT_NE(tmq.commitTimer, nullptr);
  EXPECT_EQ(tmqCqTestInstallActive(&tmq), 0);
  EXPECT_EQ(tmq.epTimer, nullptr);
  EXPECT_NE(tmq.commitTimer, nullptr);

  tmqCqTestClearRpcHook();
  tmqCqDestroy(&tmq);
}

TEST(TmqCqTest, PartialTimerStartRollsBackAndAbortsPending) {
  tmq_t tmq{};
  tmq.consumerId = 1;
  tstrncpy(tmq.groupId, "cq_test_group", sizeof(tmq.groupId));
  tmq.sessionTimeoutMs = 30000;
  tmq.maxPollIntervalMs = 300000;
  tmq.autoCommit = 1;
  tmq.autoCommitInterval = 1000;
  tmq.cqTimerTestMode = 1;
  tmq.cqTimerFailMask = TMQ_CQ_TIMER__COMMIT;
  CqRpcScenario scenario;
  scenario.prepareResult = 0;
  tmqCqTestSetRpcHook(cqScenarioRpc, &scenario);

  SCqClientTopic topics[2] = {cqTopic("1.cq_timer_mixed"),
                              {}};
  tstrncpy(topics[1].topic, "1.cq_timer_ordinary", sizeof(topics[1].topic));
  ASSERT_EQ(tmqCqTestCreatePending(&tmq, topics, 2), 0);
  EXPECT_EQ(tmqCqTestDrive(&tmq), TSDB_CODE_TSC_INTERNAL_ERROR);
  EXPECT_EQ(tmq.cqEpTimerStartCount, 1);
  EXPECT_EQ(tmq.cqEpTimerStopCount, 1);
  EXPECT_EQ(tmq.cqCommitTimerStartCount, 0);
  EXPECT_EQ(tmq.epTimer, nullptr);
  EXPECT_EQ(tmq.commitTimer, nullptr);
  EXPECT_EQ(scenario.abortCount, 1);
  EXPECT_EQ(scenario.confirmCount, 0);
  EXPECT_EQ(tmqCqTestGetPending(&tmq), nullptr);

  tmqCqTestClearRpcHook();
  tmqCqDestroy(&tmq);
}

TEST(TmqCqTest, DefinitiveConfirmFailureStopsPreparedTimers) {
  tmq_t tmq{};
  tmq.consumerId = 1;
  tstrncpy(tmq.groupId, "cq_test_group", sizeof(tmq.groupId));
  tmq.sessionTimeoutMs = 30000;
  tmq.maxPollIntervalMs = 300000;
  tmq.autoCommit = 1;
  tmq.autoCommitInterval = 1000;
  tmq.cqTimerTestMode = 1;
  CqRpcScenario scenario;
  scenario.prepareResult = 0;
  scenario.confirmResult = TSDB_CODE_INVALID_MSG;
  scenario.confirmResponded = true;
  tmqCqTestSetRpcHook(cqScenarioRpc, &scenario);

  SCqClientTopic topic = cqTopic("1.cq_timer_fail");
  ASSERT_EQ(tmqCqTestCreatePending(&tmq, &topic, 1), 0);
  EXPECT_EQ(tmqCqTestDrive(&tmq), TSDB_CODE_INVALID_MSG);
  EXPECT_EQ(tmq.cqCommitTimerStartCount, 1);
  EXPECT_EQ(tmq.cqCommitTimerStopCount, 1);
  EXPECT_EQ(tmq.commitTimer, nullptr);
  EXPECT_EQ(tmqCqTestGetPending(&tmq), nullptr);

  tmqCqTestClearRpcHook();
  tmqCqDestroy(&tmq);
}

namespace {

SCqDefinition cqQueryDefinition(const char *sql) {
  SCqDefinition definition{};
  cqInitDefinition(&definition);
  definition.precision = TSDB_TIME_PRECISION_MILLI;
  definition.start = 1000;
  definition.hasEnd = true;
  definition.end = 9000;
  definition.delayTicks = 0;
  definition.intervalValue = 1000;
  definition.intervalUnit = 'a';
  tstrncpy(definition.creationDb, "1.test", sizeof(definition.creationDb));
  tstrncpy(definition.timezoneName, "UTC", sizeof(definition.timezoneName));
  tstrncpy(definition.charset, "UTF-8", sizeof(definition.charset));
  definition.firstDayOfWeek = 0;
  definition.querySql = taosStrdup(sql);
  definition.sourceBindings = taosArrayInit(1, sizeof(SCqSourceBinding));
  definition.databaseDependencies = taosArrayInit(1, sizeof(SCqDatabaseDependency));
  return definition;
}

void expectMaterializedWindowValue(const SNode *node, int64_t expected) {
  ASSERT_NE(node, nullptr);
  ASSERT_EQ(nodeType(node), QUERY_NODE_VALUE);
  const auto *value = reinterpret_cast<const SValueNode *>(node);
  EXPECT_NE(value->flag & VALUE_FLAG_CQ_WINDOW_TIME, 0);
  EXPECT_EQ(value->datum.i, expected);
  EXPECT_EQ(value->node.resType.type, TSDB_DATA_TYPE_TIMESTAMP);
  EXPECT_EQ(value->node.resType.precision, TSDB_TIME_PRECISION_MILLI);
}

int64_t materializedValue(const SNode *node) {
  EXPECT_NE(node, nullptr);
  if (node == nullptr) return 0;
  EXPECT_EQ(nodeType(node), QUERY_NODE_VALUE);
  if (nodeType(node) != QUERY_NODE_VALUE) return 0;
  const auto *value = reinterpret_cast<const SValueNode *>(node);
  return value->datum.i;
}

}  // namespace

TEST(TmqCqTest, MaterializesWindowParamsFromDurableSql) {
  taos_init();
  SCqDefinition definition = cqQueryDefinition("SELECT _cqstart, _cqend");
  ASSERT_EQ(cqValidateDefinitionStructure(&definition), 0);
  SCqQueryExecContext *context = nullptr;
  ASSERT_EQ(tmqCqCreateQueryContextFromDefinition(&definition, 1, TSDB_DEFAULT_USER, 1, true, true,
                                                  2000, 3000, 7, &context), 0);

  SQuery *query = nullptr;
  ASSERT_EQ(tmqCqPrepareQuery(context, &query), 0);
  ASSERT_NE(query, nullptr);
  EXPECT_EQ(tmqCqGetExecutionMode(context), QUERY_EXEC_MODE_LOCAL);
  ASSERT_EQ(nodeType(query->pRoot), QUERY_NODE_SELECT_STMT);
  const auto *select = reinterpret_cast<const SSelectStmt *>(query->pRoot);
  ASSERT_EQ(LIST_LENGTH(select->pProjectionList), 2);
  expectMaterializedWindowValue(nodesListGetNode(select->pProjectionList, 0), 2000);
  expectMaterializedWindowValue(nodesListGetNode(select->pProjectionList, 1), 3000);
  EXPECT_STREQ(definition.querySql, "SELECT _cqstart, _cqend");

  qDestroyQuery(query);
  tmqCqDestroyQueryContext(&context);
  cqDestroyDefinition(&definition);
}

TEST(TmqCqTest, RejectsExecutionContextVersionAndInvalidWindow) {
  SCqDefinition definition = cqQueryDefinition("SELECT _cqstart");
  definition.sqlVersion = CQ_SQL_VERSION + 1;
  SCqQueryExecContext *context = nullptr;
  EXPECT_EQ(tmqCqCreateQueryContextFromDefinition(&definition, 1, TSDB_DEFAULT_USER, 1, true, true,
                                                  0, 1, 0, &context),
            TSDB_CODE_TMQ_CQ_NOT_SUPPORTED);
  EXPECT_EQ(context, nullptr);
  definition.sqlVersion = CQ_SQL_VERSION;
  EXPECT_EQ(tmqCqCreateQueryContextFromDefinition(&definition, 1, TSDB_DEFAULT_USER, 1, true, true,
                                                  10, 9, 0, &context),
            TSDB_CODE_INVALID_PARA);
  EXPECT_EQ(context, nullptr);
  cqDestroyDefinition(&definition);
}

TEST(TmqCqTest, PreparesIndependentWindowsWithoutMutatingDurableSql) {
  taos_init();
  SCqDefinition definition = cqQueryDefinition("SELECT _cqstart, now(), today()");
  char* durableSql = taosStrdup(definition.querySql);
  ASSERT_NE(durableSql, nullptr);

  SCqQueryExecContext* first = nullptr;
  SCqQueryExecContext* second = nullptr;
  ASSERT_EQ(tmqCqCreateQueryContextFromDefinition(&definition, 1, TSDB_DEFAULT_USER, 1, true, true,
                                                  1000, 2000, 1, &first), 0);
  ASSERT_EQ(tmqCqCreateQueryContextFromDefinition(&definition, 1, TSDB_DEFAULT_USER, 1, true, true,
                                                  2000, 3000, 2, &second), 0);

  SQuery* firstQuery = nullptr;
  SQuery* secondQuery = nullptr;
  int64_t before = taosGetTimestampMs();
  ASSERT_EQ(tmqCqPrepareQuery(first, &firstQuery), 0);
  taosMsleep(1100);
  ASSERT_EQ(tmqCqPrepareQuery(second, &secondQuery), 0);
  int64_t after = taosGetTimestampMs();
  ASSERT_EQ(nodeType(firstQuery->pRoot), QUERY_NODE_SELECT_STMT);
  ASSERT_EQ(nodeType(secondQuery->pRoot), QUERY_NODE_SELECT_STMT);
  const auto* firstSelect = reinterpret_cast<const SSelectStmt*>(firstQuery->pRoot);
  const auto* secondSelect = reinterpret_cast<const SSelectStmt*>(secondQuery->pRoot);
  expectMaterializedWindowValue(nodesListGetNode(firstSelect->pProjectionList, 0), 1000);
  expectMaterializedWindowValue(nodesListGetNode(secondSelect->pProjectionList, 0), 2000);
  EXPECT_EQ(nodeType(nodesListGetNode(firstSelect->pProjectionList, 1)), QUERY_NODE_VALUE);
  EXPECT_EQ(nodeType(nodesListGetNode(firstSelect->pProjectionList, 2)), QUERY_NODE_VALUE);
  EXPECT_EQ(nodeType(nodesListGetNode(secondSelect->pProjectionList, 1)), QUERY_NODE_VALUE);
  EXPECT_EQ(nodeType(nodesListGetNode(secondSelect->pProjectionList, 2)), QUERY_NODE_VALUE);
  int64_t firstNow = materializedValue(nodesListGetNode(firstSelect->pProjectionList, 1));
  int64_t secondNow = materializedValue(nodesListGetNode(secondSelect->pProjectionList, 1));
  int64_t firstToday = materializedValue(nodesListGetNode(firstSelect->pProjectionList, 2));
  int64_t secondToday = materializedValue(nodesListGetNode(secondSelect->pProjectionList, 2));
  EXPECT_GE(firstNow, before);
  EXPECT_LE(firstNow, after);
  EXPECT_GE(secondNow, before);
  EXPECT_LE(secondNow, after);
  EXPECT_GE(secondNow - firstNow, 900);
  EXPECT_EQ(firstToday, secondToday);
  EXPECT_EQ(firstToday % (24 * 60 * 60 * 1000), 0);
  EXPECT_LE(firstToday, after);
  EXPECT_STREQ(definition.querySql, durableSql);

  qDestroyQuery(firstQuery);
  qDestroyQuery(secondQuery);
  tmqCqDestroyQueryContext(&first);
  tmqCqDestroyQueryContext(&second);
  taosMemoryFree(durableSql);
  cqDestroyDefinition(&definition);
}

TEST(TmqCqTest, PreservesExplicitEmptyResultExecutionMode) {
  taos_init();
  SCqDefinition definition = cqQueryDefinition("SELECT 1 LIMIT 0");
  SCqQueryExecContext* context = nullptr;
  ASSERT_EQ(tmqCqCreateQueryContextFromDefinition(&definition, 1, TSDB_DEFAULT_USER, 1, true, true,
                                                  0, 1, 0, &context), 0);
  SQuery* query = nullptr;
  ASSERT_EQ(tmqCqPrepareQuery(context, &query), 0);
  ASSERT_NE(query, nullptr);
  EXPECT_EQ(tmqCqGetExecutionMode(context), QUERY_EXEC_MODE_EMPTY_RESULT);
  ASSERT_EQ(nodeType(query->pRoot), QUERY_NODE_SELECT_STMT);
  qDestroyQuery(query);
  tmqCqDestroyQueryContext(&context);
  SCqDefinition invalidDefinition = cqQueryDefinition("SELECT FROM");
  SCqQueryExecContext *invalid = nullptr;
  ASSERT_EQ(tmqCqCreateQueryContextFromDefinition(&invalidDefinition, 1, TSDB_DEFAULT_USER, 1, true, true,
                                                  0, 1, 0, &invalid), 0);
  SQuery *invalidQuery = nullptr;
  EXPECT_NE(tmqCqPrepareQuery(invalid, &invalidQuery), 0);
  EXPECT_EQ(invalidQuery, nullptr);
  EXPECT_EQ(tmqCqGetExecutionMode(invalid), 0);
  tmqCqDestroyQueryContext(&invalid);
  cqDestroyDefinition(&invalidDefinition);
  cqDestroyDefinition(&definition);
}

TEST(TmqCqTest, EmptyResultOutcomeRequiresSuccessfulSemanticProof) {
  taos_init();
  STscObj tsc{};
  tsc.acctId = 1;
  tsc.userId = 1;
  tsc.sysInfo = 1;
  tstrncpy(tsc.user, TSDB_DEFAULT_USER, sizeof(tsc.user));
  tmq_t tmq{};
  tmq.pTscObj = &tsc;

  SCqDefinition definition = cqQueryDefinition("SELECT 1 LIMIT 0");
  SCqClientTopic topic = cqTopic("1.cq_empty_outcome");
  topic.definition = &definition;
  topic.precision = definition.precision;
  SCqFetchOutcome outcome{};
  ASSERT_EQ(tmqCqExecuteWindowOutcome(&tmq, &topic, 0, 1, 3, &outcome), 0);
  EXPECT_EQ(CQ_FETCH_OUTCOME_EMPTY_RESULT, outcome.kind);
  EXPECT_EQ(QUERY_EXEC_MODE_EMPTY_RESULT, outcome.execMode);
  EXPECT_TRUE(outcome.hasSemanticProof);
  EXPECT_EQ(nullptr, outcome.result);
  EXPECT_FALSE(outcome.ownsResult);
  EXPECT_GT(outcome.numOfResCols, 0);
  EXPECT_EQ(0, outcome.windowStart);
  EXPECT_EQ(1, outcome.windowEnd);
  EXPECT_EQ(3, outcome.queryGeneration);
  tmqCqFetchOutcomeReset(&outcome);

  SCqDefinition invalid = cqQueryDefinition("SELECT FROM");
  topic.definition = &invalid;
  topic.precision = invalid.precision;
  ASSERT_NE(tmqCqExecuteWindowOutcome(&tmq, &topic, 0, 1, 4, &outcome), 0);
  EXPECT_EQ(CQ_FETCH_OUTCOME_ERROR, outcome.kind);
  EXPECT_EQ(nullptr, outcome.result);
  EXPECT_FALSE(outcome.hasSemanticProof);
  tmqCqFetchOutcomeReset(&outcome);
  cqDestroyDefinition(&invalid);
  cqDestroyDefinition(&definition);
}

TEST(TmqCqTest, FileSourceIsOpenedOnlyDuringWindowExecution) {
  taos_init();
  const char *path = "/tmp/tdengine-cq-p4-file.csv";
  std::remove(path);
  SCqDefinition definition =
      cqQueryDefinition("SELECT * FROM FILE('/tmp/tdengine-cq-p4-file.csv', 'ts timestamp,c1 int') f");
  ASSERT_EQ(cqValidateDefinitionStructure(&definition), 0);
  SCqQueryExecContext* context = nullptr;
  ASSERT_EQ(tmqCqCreateQueryContextFromDefinition(&definition, 1, TSDB_DEFAULT_USER, 1, true, true,
                                                  0, 1, 0, &context), 0);
  SQuery* query = nullptr;
  EXPECT_NE(tmqCqPrepareQuery(context, &query), 0);
  EXPECT_EQ(query, nullptr);
  qDestroyQuery(query);
  tmqCqDestroyQueryContext(&context);
  TdFilePtr file = taosOpenFile(path, TD_FILE_CREATE | TD_FILE_WRITE | TD_FILE_TRUNC);
  ASSERT_NE(file, nullptr);
  static const char csv[] = "1000,1\n2000,2\n";
  ASSERT_EQ(taosWriteFile(file, csv, sizeof(csv) - 1), (int64_t)(sizeof(csv) - 1));
  ASSERT_EQ(taosCloseFile(&file), 0);
  ASSERT_EQ(tmqCqCreateQueryContextFromDefinition(&definition, 1, TSDB_DEFAULT_USER, 1, true, true,
                                                  0, 1, 0, &context), 0);
  ASSERT_EQ(tmqCqPrepareQuery(context, &query), 0);
  ASSERT_NE(query, nullptr);
  qDestroyQuery(query);
  tmqCqDestroyQueryContext(&context);
  ASSERT_EQ(taosRemoveFile(path), 0);
  ASSERT_EQ(tmqCqCreateQueryContextFromDefinition(&definition, 1, TSDB_DEFAULT_USER, 1, true, true,
                                                  0, 1, 0, &context), 0);
  EXPECT_NE(tmqCqPrepareQuery(context, &query), 0);
  EXPECT_EQ(query, nullptr);
  tmqCqDestroyQueryContext(&context);
  cqDestroyDefinition(&definition);
}

TEST(TmqCqTest, TextSourceIsMaterializedIndependentlyPerWindow) {
  taos_init();
  SCqDefinition definition = cqQueryDefinition(
      "SELECT * FROM TEXT(ts timestamp,c1 int) VALUES(_cqstart,1) (_cqend,2) inline_data");
  SCqQueryExecContext *first = nullptr;
  SCqQueryExecContext *second = nullptr;
  ASSERT_EQ(tmqCqCreateQueryContextFromDefinition(&definition, 1, TSDB_DEFAULT_USER, 1, true, true,
                                                  1000, 2000, 1, &first), 0);
  ASSERT_EQ(tmqCqCreateQueryContextFromDefinition(&definition, 1, TSDB_DEFAULT_USER, 1, true, true,
                                                  2000, 3000, 2, &second), 0);
  SQuery *firstQuery = nullptr;
  SQuery *secondQuery = nullptr;
  ASSERT_EQ(tmqCqPrepareQuery(first, &firstQuery), 0);
  ASSERT_EQ(tmqCqPrepareQuery(second, &secondQuery), 0);
  auto *firstSelect = reinterpret_cast<SSelectStmt *>(firstQuery->pRoot);
  auto *secondSelect = reinterpret_cast<SSelectStmt *>(secondQuery->pRoot);
  STextTableNode *firstText =
      nodeType(firstSelect->pFromTable) == QUERY_NODE_TEXT_TABLE
          ? reinterpret_cast<STextTableNode *>(firstSelect->pFromTable)
          : nullptr;
  STextTableNode *secondText =
      nodeType(secondSelect->pFromTable) == QUERY_NODE_TEXT_TABLE
          ? reinterpret_cast<STextTableNode *>(secondSelect->pFromTable)
          : nullptr;
  ASSERT_NE(firstText, nullptr);
  ASSERT_NE(secondText, nullptr);
  ASSERT_GT(firstText->blockBufLen, 0);
  ASSERT_EQ(firstText->blockBufLen, secondText->blockBufLen);
  EXPECT_NE(std::memcmp(firstText->pBlockBuf, secondText->pBlockBuf, firstText->blockBufLen), 0);
  qDestroyQuery(firstQuery);
  qDestroyQuery(secondQuery);
  tmqCqDestroyQueryContext(&first);
  tmqCqDestroyQueryContext(&second);
  cqDestroyDefinition(&definition);
}

TEST(TmqCqTest, TodayIsReevaluatedAcrossDayBoundary) {
  taos_init();
  SCqDefinition definition = cqQueryDefinition("SELECT now(), today()");
  SCqQueryExecContext *first = nullptr;
  SCqQueryExecContext *second = nullptr;
  qCqTestSetStatementTimeNs(1640995199500000000LL);
  ASSERT_EQ(tmqCqCreateQueryContextFromDefinition(&definition, 1, TSDB_DEFAULT_USER, 1, true, true,
                                                  0, 1, 1, &first), 0);
  SQuery *firstQuery = nullptr;
  ASSERT_EQ(tmqCqPrepareQuery(first, &firstQuery), 0);
  qCqTestSetStatementTimeNs(1640995200500000000LL);
  ASSERT_EQ(tmqCqCreateQueryContextFromDefinition(&definition, 1, TSDB_DEFAULT_USER, 1, true, true,
                                                  0, 1, 2, &second), 0);
  SQuery *secondQuery = nullptr;
  ASSERT_EQ(tmqCqPrepareQuery(second, &secondQuery), 0);
  const auto *firstSelect = reinterpret_cast<const SSelectStmt *>(firstQuery->pRoot);
  const auto *secondSelect = reinterpret_cast<const SSelectStmt *>(secondQuery->pRoot);
  int64_t firstNow = materializedValue(nodesListGetNode(firstSelect->pProjectionList, 0));
  int64_t secondNow = materializedValue(nodesListGetNode(secondSelect->pProjectionList, 0));
  int64_t firstToday = materializedValue(nodesListGetNode(firstSelect->pProjectionList, 1));
  int64_t secondToday = materializedValue(nodesListGetNode(secondSelect->pProjectionList, 1));
  EXPECT_EQ(secondNow - firstNow, 1000);
  EXPECT_EQ(secondToday - firstToday, 86400000);
  qDestroyQuery(firstQuery);
  qDestroyQuery(secondQuery);
  tmqCqDestroyQueryContext(&first);
  tmqCqDestroyQueryContext(&second);
  cqDestroyDefinition(&definition);
  qCqTestSetStatementTimeNs(0);
}

namespace {

tmq_t cqPollConsumer(SCqClientTopic* topic, STscObj* tsc) {
  tmq_t tmq{};
  tmq.pTscObj = tsc;
  tmq.consumerId = 99;
  tmq.cqState = static_cast<SCqClientCqState*>(taosMemoryCalloc(1, sizeof(SCqClientCqState)));
  if (tmq.cqState != nullptr) {
    tmq.cqState->topics = taosArrayInit(1, sizeof(SCqClientTopic));
    if (tmq.cqState->topics != nullptr) {
      (void)taosArrayPush(tmq.cqState->topics, topic);
    }
  }
  return tmq;
}

void destroyCqPollConsumer(tmq_t* tmq) {
  if (tmq->cqState != nullptr) {
    taosArrayDestroy(tmq->cqState->topics);
    taosMemoryFree(tmq->cqState);
  }
}

struct CqFakeResult {
  SRequestObj     request;
  TAOS_FIELD      field;
  TAOS_FIELD_E    fieldExt;
  SResultColumn   column;
  int32_t         length;
  void*           row[2];
  int32_t         value;
  char            nullBitmap[1];
};

TAOS_RES* makeCqFakeResult(int32_t value) {
  auto* fake = static_cast<CqFakeResult*>(taosMemoryCalloc(1, sizeof(CqFakeResult)));
  if (fake == nullptr) return nullptr;
  // The client entries reached through a delegated CQ result (taos_stop_query, taos_free_result) take
  // prefetchLock. Real requests initialise it in doCreateRequest, so the synthetic request created here has
  // to do the same: a zeroed lock faults on Windows instead of behaving like a fresh pthread mutex.
  if (taosThreadMutexInit(&fake->request.prefetchLock, nullptr) != 0) {
    taosMemoryFree(fake);
    return nullptr;
  }
  fake->request.resType = RES_TYPE__QUERY;
  fake->request.code = TSDB_CODE_SUCCESS;
  fake->request.body.resInfo.fields = &fake->fieldExt;
  fake->request.body.resInfo.userFields = &fake->field;
  fake->request.body.resInfo.pData = reinterpret_cast<const char*>(&fake->value);
  fake->request.body.resInfo.numOfCols = 1;
  fake->request.body.resInfo.length = &fake->length;
  fake->request.body.resInfo.row = fake->row;
  fake->request.body.resInfo.pCol = &fake->column;
  fake->request.body.resInfo.numOfRows = 1;
  fake->request.body.resInfo.totalRows = 1;
  fake->request.body.resInfo.completed = true;
  fake->request.body.resInfo.precision = TSDB_TIME_PRECISION_MILLI;
  fake->field.type = TSDB_DATA_TYPE_INT;
  fake->field.bytes = sizeof(int32_t);
  tstrncpy(fake->field.name, "value", sizeof(fake->field.name));
  fake->fieldExt.type = TSDB_DATA_TYPE_INT;
  fake->fieldExt.bytes = sizeof(int32_t);
  tstrncpy(fake->fieldExt.name, "value", sizeof(fake->fieldExt.name));
  fake->column.nullbitmap = fake->nullBitmap;
  fake->column.pData = reinterpret_cast<char*>(&fake->value);
  fake->value = value;
  fake->row[0] = &fake->value;
  return reinterpret_cast<TAOS_RES*>(&fake->request);
}

struct CqOutcomeScenario {
  ECqFetchOutcomeKind kind = CQ_FETCH_OUTCOME_BATCH_WITH_EOF;
  int32_t             errorCode = 0;
  int32_t             calls = 0;
  int32_t             resultCount = 0;
  int64_t             lastWindowStart = 0;
  int64_t             lastWindowEnd = 0;
  int64_t             monoStepMs = 0;
  int64_t             wallclockStepMs = 0;
  TAOS_RES*           results[8] = {};
};

int32_t cqOutcomeScenario(tmq_t* tmq, const SCqClientTopic* topic, int64_t windowStart,
                          int64_t windowEnd, int64_t queryGeneration, SCqFetchOutcome* outcome,
                          void* context) {
  (void)tmq;
  (void)topic;
  auto* scenario = static_cast<CqOutcomeScenario*>(context);
  ++scenario->calls;
  if (scenario->monoStepMs != 0) {
    tmqCqTestSetMonoTimestampMs(tmqCqMonoTimestampMs() + scenario->monoStepMs);
  }
  if (scenario->wallclockStepMs != 0) {
    tmqCqTestSetWallclockMs(tmqCqWallclockMs() + scenario->wallclockStepMs);
  }
  tmqCqFetchOutcomeReset(outcome);
  outcome->windowStart = windowStart;
  outcome->windowEnd = windowEnd;
  outcome->queryGeneration = queryGeneration;
  outcome->code = TSDB_CODE_SUCCESS;
  outcome->precision = TSDB_TIME_PRECISION_MILLI;
  outcome->numOfResCols = 1;
  scenario->lastWindowStart = windowStart;
  scenario->lastWindowEnd = windowEnd;
  if (scenario->kind == CQ_FETCH_OUTCOME_ERROR) {
    outcome->kind = CQ_FETCH_OUTCOME_ERROR;
    outcome->code = scenario->errorCode;
    return scenario->errorCode;
  }
  if (scenario->kind == CQ_FETCH_OUTCOME_WAIT) {
    outcome->kind = CQ_FETCH_OUTCOME_WAIT;
    return TSDB_CODE_SUCCESS;
  }
  if (scenario->kind == CQ_FETCH_OUTCOME_EMPTY_RESULT || scenario->kind == CQ_FETCH_OUTCOME_EOF) {
    outcome->kind = scenario->kind;
    outcome->hasSemanticProof = scenario->kind == CQ_FETCH_OUTCOME_EMPTY_RESULT;
    outcome->eof = true;
    return TSDB_CODE_SUCCESS;
  }
  TAOS_RES* result = makeCqFakeResult(static_cast<int32_t>(windowStart));
  if (result == nullptr) return TSDB_CODE_OUT_OF_MEMORY;
  scenario->results[scenario->resultCount++] = result;
  outcome->kind = scenario->kind;
  outcome->result = result;
  outcome->ownsResult = true;
  outcome->eof = true;
  return TSDB_CODE_SUCCESS;
}

void clearCqPollOutcome(CqOutcomeScenario* scenario) {
  tmqCqTestClearOutcomeHook();
  for (int32_t i = 0; i < scenario->resultCount; ++i) {
    auto* fake = reinterpret_cast<CqFakeResult*>(scenario->results[i]);
    (void)taosThreadMutexDestroy(&fake->request.prefetchLock);
    taosMemoryFree(scenario->results[i]);
  }
}

struct CqAsyncCapture {
  int32_t         calls = 0;
  TAOS_RES*       result = nullptr;
  int32_t         code = TSDB_CODE_INTERNAL_ERROR;
  std::thread::id thread;
};

struct CqCommitCapture {
  int32_t calls = 0;
  int32_t code = TSDB_CODE_INTERNAL_ERROR;
};

void cqCommitCaptureCallback(tmq_t* tmq, int32_t code, void* param) {
  (void)tmq;
  auto* capture = static_cast<CqCommitCapture*>(param);
  ++capture->calls;
  capture->code = code;
}

void cqAsyncCaptureCallback(void* param, TAOS_RES* result, int32_t code) {
  auto* capture = static_cast<CqAsyncCapture*>(param);
  ++capture->calls;
  capture->result = result;
  capture->code = code;
  capture->thread = std::this_thread::get_id();
}

}  // namespace

TEST(TmqCqTest, PollDeliversIndependentWindowsAndKeepsOldResultsReadable) {
  taos_init();
  STscObj tsc{};
  tsc.acctId = 1;
  tsc.userId = 1;
  tsc.sysInfo = 1;
  tstrncpy(tsc.user, TSDB_DEFAULT_USER, sizeof(tsc.user));

  SCqDefinition definition = cqQueryDefinition("SELECT 1 AS value");
  tstrncpy(definition.creationDb, "power", sizeof(definition.creationDb));
  definition.hasEnd = false;
  definition.end = 0;
  SCqClientTopic topic = cqTopic("1.cq_poll");
  topic.definition = &definition;
  topic.precision = definition.precision;
  topic.initState = CQ_TOPIC_INIT__READY;
  topic.readOffset = 1000;
  tmq_t tmq = cqPollConsumer(&topic, &tsc);
  ASSERT_NE(tmq.cqState, nullptr);
  ASSERT_NE(tmq.cqState->topics, nullptr);
  CqOutcomeScenario scenario{};
  tmqCqTestSetOutcomeHook(cqOutcomeScenario, &scenario);

  TAOS_RES* first = nullptr;
  ASSERT_EQ(tmqCqPollStep(&tmq, 0, nullptr, &first), 0);
  ASSERT_NE(first, nullptr);
  SCqClientTopic* state = static_cast<SCqClientTopic*>(taosArrayGet(tmq.cqState->topics, 0));
  EXPECT_EQ(state->readOffset, 2000);
  EXPECT_EQ(state->canCommit, 1);
  EXPECT_EQ(state->commitOffset, 2000);
  EXPECT_EQ(state->reportRows, 1);
  EXPECT_EQ(tmq_get_res_type(first), TMQ_RES_DATA);
  EXPECT_STREQ(tmq_get_topic_name(first), "cq_poll");
  EXPECT_STREQ(tmq_get_db_name(first), "power");
  EXPECT_EQ(tmq_get_vgroup_id(first), 0);
  EXPECT_EQ(tmq_get_vgroup_offset(first), 1000);
  EXPECT_EQ(taos_num_fields(first), 1);
  EXPECT_STREQ(taos_fetch_fields(first)[0].name, "value");
  EXPECT_EQ(taos_result_precision(first), TSDB_TIME_PRECISION_MILLI);
  EXPECT_EQ(taos_errno(first), TSDB_CODE_SUCCESS);
  EXPECT_STREQ(taos_errstr(first), "success");
  TAOS_ROW row = taos_fetch_row(first);
  ASSERT_NE(row, nullptr);
  EXPECT_EQ(*static_cast<int32_t*>(row[0]), 1000);
  EXPECT_EQ(taos_fetch_row(first), nullptr);

  TAOS_RES* second = nullptr;
  ASSERT_EQ(tmqCqPollStep(&tmq, 0, nullptr, &second), 0);
  ASSERT_NE(second, nullptr);
  EXPECT_EQ(state->readOffset, 3000);
  EXPECT_EQ(state->reportRows, 2);
  EXPECT_EQ(tmq_get_vgroup_offset(second), 2000);
  row = taos_fetch_row(second);
  ASSERT_NE(row, nullptr);
  EXPECT_EQ(*static_cast<int32_t*>(row[0]), 2000);
  EXPECT_EQ(scenario.calls, 2);

  SMqHbReq heartbeat{};
  heartbeat.topics = taosArrayInit(0, sizeof(TopicOffsetRows));
  ASSERT_NE(heartbeat.topics, nullptr);
  tmqCqTestBuildHeartbeat(&tmq, &heartbeat);
  EXPECT_EQ(heartbeat.cqVersion, CQ_HEARTBEAT_VERSION);
  ASSERT_NE(heartbeat.cqReports, nullptr);
  ASSERT_EQ(taosArrayGetSize(heartbeat.cqReports), 1);
  const auto* report = static_cast<const SCqHbReport*>(taosArrayGet(heartbeat.cqReports, 0));
  ASSERT_NE(report, nullptr);
  EXPECT_STREQ(report->topic, "1.cq_poll");
  EXPECT_EQ(report->instanceId, topic.instanceId);
  EXPECT_EQ(report->ownerEpoch, topic.ownerEpoch);
  EXPECT_EQ(report->consumerId, tmq.consumerId);
  EXPECT_EQ(report->precision, topic.precision);
  EXPECT_EQ(report->readOffset, 3000);
  EXPECT_EQ(report->rows, 2);
  EXPECT_EQ(report->reportSeq, 1);
  tDestroySMqHbReq(&heartbeat);

  taos_free_result(second);
  taos_free_result(first);
  clearCqPollOutcome(&scenario);
  destroyCqPollConsumer(&tmq);
  cqDestroyDefinition(&definition);
}

TEST(TmqCqTest, PollAdvancesEmptyWindowWithoutManufacturingResult) {
  taos_init();
  STscObj tsc{};
  tsc.acctId = 1;
  tsc.userId = 1;
  tsc.sysInfo = 1;
  tstrncpy(tsc.user, TSDB_DEFAULT_USER, sizeof(tsc.user));

  SCqDefinition definition = cqQueryDefinition("SELECT 1 LIMIT 0");
  definition.hasEnd = false;
  definition.end = 0;
  SCqClientTopic topic = cqTopic("1.cq_poll_empty");
  topic.definition = &definition;
  topic.precision = definition.precision;
  topic.initState = CQ_TOPIC_INIT__READY;
  topic.readOffset = 1000;
  tmq_t tmq = cqPollConsumer(&topic, &tsc);
  CqOutcomeScenario scenario{};
  scenario.kind = CQ_FETCH_OUTCOME_EMPTY_RESULT;
  tmqCqTestSetOutcomeHook(cqOutcomeScenario, &scenario);

  TAOS_RES* result = reinterpret_cast<TAOS_RES*>(1);
  EXPECT_EQ(tmqCqPollStep(&tmq, 0, nullptr, &result), 0);
  EXPECT_EQ(result, nullptr);
  SCqClientTopic* state = static_cast<SCqClientTopic*>(taosArrayGet(tmq.cqState->topics, 0));
  EXPECT_EQ(state->readOffset, 2000);
  EXPECT_EQ(state->canCommit, 1);
  EXPECT_EQ(state->commitOffset, 2000);
  EXPECT_EQ(state->initState, CQ_TOPIC_INIT__READY);

  clearCqPollOutcome(&scenario);
  destroyCqPollConsumer(&tmq);
  cqDestroyDefinition(&definition);
}

TEST(TmqCqTest, PollReportsCompleteOnlyAfterFiniteCqIsDone) {
  taos_init();
  STscObj tsc{};
  tsc.acctId = 1;
  tsc.userId = 1;
  tsc.sysInfo = 1;
  tstrncpy(tsc.user, TSDB_DEFAULT_USER, sizeof(tsc.user));

  SCqDefinition definition = cqQueryDefinition("SELECT 1 AS value");
  definition.start = 9000;
  definition.hasEnd = true;
  definition.end = 10000;
  SCqClientTopic topic = cqTopic("1.cq_poll_complete");
  topic.definition = &definition;
  topic.precision = definition.precision;
  topic.hasEnd = 1;
  topic.endOffset = definition.end;
  topic.initState = CQ_TOPIC_INIT__READY;
  topic.readOffset = 9000;
  tmq_t tmq = cqPollConsumer(&topic, &tsc);
  CqOutcomeScenario scenario{};
  tmqCqTestSetOutcomeHook(cqOutcomeScenario, &scenario);

  TAOS_RES* result = nullptr;
  ASSERT_EQ(tmqCqPollStep(&tmq, 0, nullptr, &result), 0);
  ASSERT_NE(result, nullptr);
  SCqClientTopic* state = static_cast<SCqClientTopic*>(taosArrayGet(tmq.cqState->topics, 0));
  EXPECT_EQ(state->readOffset, 10000);
  EXPECT_EQ(state->initState, CQ_TOPIC_INIT__COMPLETE);

  TAOS_RES* completed = reinterpret_cast<TAOS_RES*>(1);
  EXPECT_EQ(tmqCqPollStep(&tmq, 0, nullptr, &completed), TSDB_CODE_TMQ_CQ_COMPLETE);
  EXPECT_EQ(completed, nullptr);

  taos_free_result(result);
  clearCqPollOutcome(&scenario);
  destroyCqPollConsumer(&tmq);
  cqDestroyDefinition(&definition);
}

TEST(TmqCqTest, PollWaitsForMaturityAndKeepsActiveBoundaryOnWallclockRollback) {
  taos_init();
  STscObj tsc{};
  tsc.acctId = 1;
  tsc.userId = 1;
  tsc.sysInfo = 1;
  tstrncpy(tsc.user, TSDB_DEFAULT_USER, sizeof(tsc.user));

  SCqDefinition definition = cqQueryDefinition("SELECT 1");
  definition.hasEnd = false;
  definition.end = 0;
  SCqClientTopic topic = cqTopic("1.cq_poll_clock");
  topic.definition = &definition;
  topic.precision = definition.precision;
  topic.initState = CQ_TOPIC_INIT__READY;
  topic.readOffset = 1000;
  tmq_t tmq = cqPollConsumer(&topic, &tsc);
  CqOutcomeScenario scenario{};
  scenario.kind = CQ_FETCH_OUTCOME_WAIT;
  tmqCqTestSetOutcomeHook(cqOutcomeScenario, &scenario);

  tmqCqTestSetWallclockMs(1000);
  TAOS_RES* result = reinterpret_cast<TAOS_RES*>(1);
  ASSERT_EQ(tmqCqPollStep(&tmq, 0, nullptr, &result), 0);
  EXPECT_EQ(result, nullptr);
  EXPECT_EQ(scenario.calls, 0);
  EXPECT_EQ(static_cast<SCqClientTopic*>(taosArrayGet(tmq.cqState->topics, 0))->readOffset, 1000);

  tmqCqTestSetWallclockMs(2500);
  EXPECT_EQ(tmqCqPollStep(&tmq, 0, nullptr, &result), 0);
  EXPECT_EQ(scenario.calls, 1);
  EXPECT_EQ(scenario.lastWindowStart, 1000);
  EXPECT_EQ(scenario.lastWindowEnd, 2000);

  tmqCqTestSetWallclockMs(1500);
  EXPECT_EQ(tmqCqPollStep(&tmq, 0, nullptr, &result), 0);
  EXPECT_EQ(scenario.calls, 2);
  EXPECT_EQ(scenario.lastWindowStart, 1000);
  EXPECT_EQ(scenario.lastWindowEnd, 2000);

  scenario.kind = CQ_FETCH_OUTCOME_BATCH_WITH_EOF;
  tmqCqTestSetWallclockMs(3500);
  EXPECT_EQ(tmqCqPollStep(&tmq, 0, nullptr, &result), 0);
  ASSERT_NE(result, nullptr);
  EXPECT_EQ(scenario.calls, 3);
  EXPECT_EQ(scenario.lastWindowEnd, 2000);
  SCqClientTopic* state = static_cast<SCqClientTopic*>(taosArrayGet(tmq.cqState->topics, 0));
  EXPECT_EQ(state->readOffset, 2000);

  taos_free_result(result);
  clearCqPollOutcome(&scenario);
  tmqCqTestClearClockOverrides();
  destroyCqPollConsumer(&tmq);
  cqDestroyDefinition(&definition);
}

TEST(TmqCqTest, PollBudgetUsesMonotonicTimeAndSeparatesEofFromLastBatch) {
  EXPECT_EQ(tmqCqRemainingBudgetMs(100, 500, 100), 500);
  EXPECT_EQ(tmqCqRemainingBudgetMs(100, 500, 250), 350);
  EXPECT_EQ(tmqCqRemainingBudgetMs(100, 500, 800), 0);
  EXPECT_EQ(tmqCqRemainingBudgetMs(100, -1, 800), -1);
  tmqCqTestSetMonoTimestampMs(700);
  EXPECT_EQ(tmqCqMonoTimestampMs(), 700);
  tmqCqTestClearClockOverrides();

  taos_init();
  STscObj tsc{};
  tsc.acctId = 1;
  tsc.userId = 1;
  tsc.sysInfo = 1;
  tstrncpy(tsc.user, TSDB_DEFAULT_USER, sizeof(tsc.user));

  SCqDefinition definition = cqQueryDefinition("SELECT 1");
  definition.hasEnd = false;
  definition.end = 0;
  SCqClientTopic topic = cqTopic("1.cq_poll_batch");
  topic.definition = &definition;
  topic.precision = definition.precision;
  topic.initState = CQ_TOPIC_INIT__READY;
  topic.readOffset = 1000;
  tmq_t tmq = cqPollConsumer(&topic, &tsc);
  CqOutcomeScenario scenario{};
  scenario.kind = CQ_FETCH_OUTCOME_BATCH;
  tmqCqTestSetOutcomeHook(cqOutcomeScenario, &scenario);
  tmqCqTestSetWallclockMs(2500);

  TAOS_RES* firstBatch = nullptr;
  ASSERT_EQ(tmqCqPollStep(&tmq, 0, nullptr, &firstBatch), 0);
  // A partial window keeps its block until the next block or the end of the window confirms how far
  // the consumer really got, so nothing is delivered yet and no position is committable.
  EXPECT_EQ(firstBatch, nullptr);
  SCqClientTopic* state = static_cast<SCqClientTopic*>(taosArrayGet(tmq.cqState->topics, 0));
  ASSERT_NE(state->heldResult, nullptr);
  EXPECT_EQ(state->readOffset, 1000);
  EXPECT_EQ(state->canCommit, 0);
  EXPECT_EQ(state->hasActiveWindow, 1);

  scenario.kind = CQ_FETCH_OUTCOME_BATCH_WITH_EOF;
  TAOS_RES* heldBatch = nullptr;
  ASSERT_EQ(tmqCqPollStep(&tmq, 0, nullptr, &heldBatch), 0);
  ASSERT_NE(heldBatch, nullptr);
  EXPECT_EQ(scenario.calls, 2);
  EXPECT_EQ(scenario.lastWindowStart, 1000);
  EXPECT_EQ(scenario.lastWindowEnd, 2000);
  // The confirmed block still only vouches for the position that was committable before this window.
  EXPECT_EQ(((SCqRspObj*)heldBatch)->hasResultCommitOffset, 0);
  EXPECT_EQ(state->readOffset, 2000);
  // The last batch of the window is still held, so the window end is not committable yet.
  EXPECT_EQ(state->canCommit, 0);
  EXPECT_EQ(state->commitOffset, 0);
  EXPECT_EQ(((SCqRspObj*)heldBatch)->windowEnd, 2000);

  // Committing between the two polls must not save the window end the consumer has not received.
  CqRpcScenario commitScenario{};
  tmqCqTestSetRpcHook(cqScenarioRpc, &commitScenario);
  ASSERT_EQ(tmq_commit_sync(&tmq, nullptr), 0);
  EXPECT_EQ(commitScenario.commitCount, 0);
  tmqCqTestClearRpcHook();

  TAOS_RES* lastBatch = nullptr;
  ASSERT_EQ(tmqCqPollStep(&tmq, 0, nullptr, &lastBatch), 0);
  ASSERT_NE(lastBatch, nullptr);
  EXPECT_EQ(((SCqRspObj*)lastBatch)->hasResultCommitOffset, 1);
  EXPECT_EQ(((SCqRspObj*)lastBatch)->resultCommitOffset, 2000);
  // Handing over the final batch is what makes the closed window committable.
  EXPECT_EQ(state->canCommit, 1);
  EXPECT_EQ(state->commitOffset, 2000);

  taos_free_result(lastBatch);
  taos_free_result(heldBatch);
  clearCqPollOutcome(&scenario);
  tmqCqTestClearClockOverrides();
  destroyCqPollConsumer(&tmq);
  cqDestroyDefinition(&definition);
}

TEST(TmqCqTest, SeekDropsHeldBatchOfSameTopic) {
  taos_init();
  STscObj tsc{};
  tsc.acctId = 1;
  tsc.userId = 1;
  tsc.sysInfo = 1;
  tstrncpy(tsc.user, TSDB_DEFAULT_USER, sizeof(tsc.user));

  SCqDefinition definition = cqQueryDefinition("SELECT 1");
  definition.hasEnd = false;
  definition.end = 0;
  SCqClientTopic topic = cqTopic("1.cq_poll_seek");
  topic.definition = &definition;
  topic.precision = definition.precision;
  topic.initState = CQ_TOPIC_INIT__READY;
  topic.readOffset = 1000;
  tmq_t tmq = cqPollConsumer(&topic, &tsc);
  ASSERT_NE(tmq.cqState, nullptr);
  tmq.cqState->everUsed = 1;
  ASSERT_EQ(taosThreadMutexInit(&tmq.cqOpLock, nullptr), 0);
  tmq.cqOpLockReady = 1;
  CqOutcomeScenario scenario{};
  scenario.kind = CQ_FETCH_OUTCOME_BATCH;
  tmqCqTestSetOutcomeHook(cqOutcomeScenario, &scenario);
  tmqCqTestSetWallclockMs(10000);
  TAOS_RES* firstPoll = nullptr;
  ASSERT_EQ(tmqCqPollStep(&tmq, 0, nullptr, &firstPoll), 0);
  EXPECT_EQ(firstPoll, nullptr);
  SCqClientTopic* state = static_cast<SCqClientTopic*>(taosArrayGet(tmq.cqState->topics, 0));
  ASSERT_NE(state, nullptr);
  ASSERT_NE(state->heldResult, nullptr);
  EXPECT_EQ(state->heldWindowEnd, 2000);
  int64_t oldGeneration = state->queryGeneration;

  CqRpcScenario rpc{};
  tmqCqTestSetRpcHook(cqScenarioRpc, &rpc);
  ASSERT_EQ(tmq_offset_seek(&tmq, "cq_poll_seek", 0, 1500), 0);
  tmqCqTestClearRpcHook();
  // The held batch belongs to the window before the seek target and must not be delivered.
  EXPECT_EQ(state->heldResult, nullptr);
  EXPECT_EQ(state->heldWindowEnd, 0);
  EXPECT_EQ(state->hasActiveWindow, 0);
  EXPECT_EQ(state->readOffset, 1500);
  EXPECT_EQ(state->queryGeneration, oldGeneration + 1);

  int32_t callsBefore = scenario.calls;
  TAOS_RES* afterSeek = nullptr;
  ASSERT_EQ(tmqCqPollStep(&tmq, 0, nullptr, &afterSeek), 0);
  EXPECT_EQ(afterSeek, nullptr);
  EXPECT_EQ(scenario.calls, callsBefore + 1);
  EXPECT_EQ(scenario.lastWindowStart, 1500);
  ASSERT_NE(state->heldResult, nullptr);
  EXPECT_EQ(state->heldWindowEnd, 2500);
  taos_free_result(state->heldResult);
  state->heldResult = nullptr;
  state->heldWindowEnd = 0;
  tmqCqTestClearOutcomeHook();
  tmqCqTestClearClockOverrides();
  destroyCqPollConsumer(&tmq);
  ASSERT_EQ(taosThreadMutexDestroy(&tmq.cqOpLock), 0);
  cqDestroyDefinition(&definition);
}

TEST(TmqCqTest, LastBatchConfirmedBySeparateEofKeepsWindowEndCommittable) {
  taos_init();
  STscObj tsc{};
  tsc.acctId = 1;
  tsc.userId = 1;
  tsc.sysInfo = 1;
  tstrncpy(tsc.user, TSDB_DEFAULT_USER, sizeof(tsc.user));

  SCqDefinition definition = cqQueryDefinition("SELECT 1");
  definition.hasEnd = false;
  definition.end = 0;
  SCqClientTopic topic = cqTopic("1.cq_poll_eof_commit");
  topic.definition = &definition;
  topic.precision = definition.precision;
  topic.initState = CQ_TOPIC_INIT__READY;
  topic.readOffset = 1000;
  tmq_t tmq = cqPollConsumer(&topic, &tsc);
  CqOutcomeScenario scenario{};
  scenario.kind = CQ_FETCH_OUTCOME_BATCH;
  tmqCqTestSetOutcomeHook(cqOutcomeScenario, &scenario);
  tmqCqTestSetWallclockMs(2500);

  TAOS_RES* partial = nullptr;
  ASSERT_EQ(tmqCqPollStep(&tmq, 0, nullptr, &partial), 0);
  EXPECT_EQ(partial, nullptr);

  // qworker confirms the end of the window with a separate zero row EOF instead of a last block.
  CqOutcomeScenario eofScenario{};
  eofScenario.kind = CQ_FETCH_OUTCOME_EOF;
  tmqCqTestSetOutcomeHook(cqOutcomeScenario, &eofScenario);
  TAOS_RES* confirmed = nullptr;
  ASSERT_EQ(tmqCqPollStep(&tmq, 0, nullptr, &confirmed), 0);
  ASSERT_NE(confirmed, nullptr);
  SCqClientTopic* state = static_cast<SCqClientTopic*>(taosArrayGet(tmq.cqState->topics, 0));
  EXPECT_EQ(state->heldResult, nullptr);
  EXPECT_EQ(state->readOffset, 2000);
  EXPECT_EQ(state->commitOffset, 2000);
  // The application now owns a result that can persist the window end, so a restart does not
  // re-read an already delivered window.
  EXPECT_EQ(((SCqRspObj*)confirmed)->hasResultCommitOffset, 1);
  EXPECT_EQ(((SCqRspObj*)confirmed)->resultCommitOffset, 2000);
  EXPECT_EQ(((SCqRspObj*)confirmed)->windowEnd, 2000);

  taos_free_result(confirmed);
  clearCqPollOutcome(&scenario);
  clearCqPollOutcome(&eofScenario);
  tmqCqTestClearClockOverrides();
  destroyCqPollConsumer(&tmq);
  cqDestroyDefinition(&definition);
}

TEST(TmqCqTest, ConsumerPollConsumesMultipleEmptyWindowsWithinOneBudget) {
  taos_init();
  STscObj tsc{};
  tsc.acctId = 1;
  tsc.userId = 1;
  tsc.sysInfo = 1;
  tstrncpy(tsc.user, TSDB_DEFAULT_USER, sizeof(tsc.user));

  SCqDefinition definition = cqQueryDefinition("SELECT 1");
  definition.hasEnd = false;
  definition.end = 0;
  SCqClientTopic topic = cqTopic("1.cq_poll_budget");
  topic.definition = &definition;
  topic.precision = definition.precision;
  topic.initState = CQ_TOPIC_INIT__READY;
  topic.readOffset = 1000;
  tmq_t tmq = cqPollConsumer(&topic, &tsc);
  tmq.status = TMQ_CONSUMER_STATUS__READY;
  tmq.clientTopics = taosArrayInit(0, sizeof(SMqClientTopic));
  ASSERT_NE(tmq.clientTopics, nullptr);
  ASSERT_EQ(taosOpenQueue(&tmq.mqueue), 0);
  ASSERT_EQ(taosOpenQueue(&tmq.delayedTask), 0);
  ASSERT_EQ(tsem2_init(&tmq.rspSem, 0, 0), 0);

  CqOutcomeScenario scenario{};
  scenario.kind = CQ_FETCH_OUTCOME_EMPTY_RESULT;
  scenario.monoStepMs = 3;
  scenario.wallclockStepMs = 1000;
  tmqCqTestSetOutcomeHook(cqOutcomeScenario, &scenario);
  tmqCqTestSetMonoTimestampMs(1000);
  tmqCqTestSetWallclockMs(2500);

  TAOS_RES* result = tmq_consumer_poll(&tmq, 10);
  EXPECT_EQ(result, nullptr);
  EXPECT_EQ(terrno, TSDB_CODE_SUCCESS);
  EXPECT_GE(scenario.calls, 3);
  SCqClientTopic* state = static_cast<SCqClientTopic*>(taosArrayGet(tmq.cqState->topics, 0));
  EXPECT_GE(state->readOffset, 4000);

  clearCqPollOutcome(&scenario);
  tmqCqTestClearClockOverrides();
  taosCloseQueue(tmq.delayedTask);
  taosCloseQueue(tmq.mqueue);
  tsem2_destroy(&tmq.rspSem);
  taosArrayDestroy(tmq.clientTopics);
  destroyCqPollConsumer(&tmq);
  cqDestroyDefinition(&definition);
}

TEST(TmqCqTest, ConsumerPollZeroTimeoutDoesNotChaseEmptyWindows) {
  taos_init();
  STscObj tsc{};
  tsc.acctId = 1;
  tsc.userId = 1;
  tsc.sysInfo = 1;
  tstrncpy(tsc.user, TSDB_DEFAULT_USER, sizeof(tsc.user));

  SCqDefinition definition = cqQueryDefinition("SELECT 1");
  definition.hasEnd = false;
  definition.end = 0;
  SCqClientTopic topic = cqTopic("1.cq_poll_zero");
  topic.definition = &definition;
  topic.precision = definition.precision;
  topic.initState = CQ_TOPIC_INIT__READY;
  topic.readOffset = 1000;
  tmq_t tmq = cqPollConsumer(&topic, &tsc);
  tmq.status = TMQ_CONSUMER_STATUS__READY;
  tmq.clientTopics = taosArrayInit(0, sizeof(SMqClientTopic));
  ASSERT_NE(tmq.clientTopics, nullptr);
  ASSERT_EQ(taosOpenQueue(&tmq.mqueue), 0);
  ASSERT_EQ(taosOpenQueue(&tmq.delayedTask), 0);
  ASSERT_EQ(tsem2_init(&tmq.rspSem, 0, 0), 0);

  CqOutcomeScenario scenario{};
  scenario.kind = CQ_FETCH_OUTCOME_EMPTY_RESULT;
  scenario.monoStepMs = 3;
  scenario.wallclockStepMs = 1000;
  tmqCqTestSetOutcomeHook(cqOutcomeScenario, &scenario);
  tmqCqTestSetMonoTimestampMs(1000);
  tmqCqTestSetWallclockMs(2500);

  EXPECT_EQ(tmq_consumer_poll(&tmq, 0), nullptr);
  EXPECT_EQ(terrno, TSDB_CODE_SUCCESS);
  EXPECT_EQ(scenario.calls, 1);
  SCqClientTopic* state = static_cast<SCqClientTopic*>(taosArrayGet(tmq.cqState->topics, 0));
  EXPECT_EQ(state->readOffset, 2000);

  clearCqPollOutcome(&scenario);
  tmqCqTestClearClockOverrides();
  taosCloseQueue(tmq.delayedTask);
  taosCloseQueue(tmq.mqueue);
  tsem2_destroy(&tmq.rspSem);
  taosArrayDestroy(tmq.clientTopics);
  destroyCqPollConsumer(&tmq);
  cqDestroyDefinition(&definition);
}

TEST(TmqCqTest, PollDoesNotCommitOnError) {
  taos_init();
  STscObj tsc{};
  tsc.acctId = 1;
  tsc.userId = 1;
  tsc.sysInfo = 1;
  tstrncpy(tsc.user, TSDB_DEFAULT_USER, sizeof(tsc.user));

  SCqDefinition definition = cqQueryDefinition("SELECT 1");
  definition.hasEnd = false;
  definition.end = 0;
  SCqClientTopic topic = cqTopic("1.cq_poll_error");
  topic.definition = &definition;
  topic.precision = definition.precision;
  topic.initState = CQ_TOPIC_INIT__READY;
  topic.readOffset = 1000;
  tmq_t tmq = cqPollConsumer(&topic, &tsc);
  CqOutcomeScenario scenario{};
  scenario.kind = CQ_FETCH_OUTCOME_ERROR;
  scenario.errorCode = TSDB_CODE_TMQ_CQ_STALE_STATE;
  tmqCqTestSetOutcomeHook(cqOutcomeScenario, &scenario);
  tmqCqTestSetWallclockMs(2500);

  TAOS_RES* result = nullptr;
  EXPECT_EQ(tmqCqPollStep(&tmq, 0, nullptr, &result), TSDB_CODE_TMQ_CQ_STALE_STATE);
  EXPECT_EQ(result, nullptr);
  SCqClientTopic* state = static_cast<SCqClientTopic*>(taosArrayGet(tmq.cqState->topics, 0));
  EXPECT_EQ(state->readOffset, 1000);
  EXPECT_EQ(state->canCommit, 0);
  EXPECT_EQ(state->commitOffset, 0);
  EXPECT_EQ(scenario.calls, 1);

  clearCqPollOutcome(&scenario);
  tmqCqTestClearClockOverrides();
  destroyCqPollConsumer(&tmq);
  cqDestroyDefinition(&definition);
}

TEST(TmqCqTest, PollRetriesResultWrapWithoutReevaluatingAndReportsContextLost) {
  taos_init();
  STscObj tsc{};
  tsc.acctId = 1;
  tsc.userId = 1;
  tsc.sysInfo = 1;
  tstrncpy(tsc.user, TSDB_DEFAULT_USER, sizeof(tsc.user));

  SCqDefinition definition = cqQueryDefinition("SELECT 1");
  definition.hasEnd = false;
  definition.end = 0;
  SCqClientTopic topic = cqTopic("1.cq_poll_oom");
  topic.definition = &definition;
  topic.precision = definition.precision;
  topic.initState = CQ_TOPIC_INIT__READY;
  topic.readOffset = 1000;
  tmq_t tmq = cqPollConsumer(&topic, &tsc);
  CqOutcomeScenario scenario{};
  tmqCqTestSetOutcomeHook(cqOutcomeScenario, &scenario);
  tmqCqTestSetWallclockMs(10000);

  tmqCqTestSetResultWrapFailures(1);
  TAOS_RES* result = nullptr;
  ASSERT_EQ(tmqCqPollStep(&tmq, 0, nullptr, &result), 0);
  ASSERT_NE(result, nullptr);
  EXPECT_EQ(scenario.calls, 1);
  EXPECT_EQ(static_cast<SCqClientTopic*>(taosArrayGet(tmq.cqState->topics, 0))->readOffset, 2000);
  taos_free_result(result);

  SCqClientTopic secondTopic = cqTopic("1.cq_poll_lost");
  secondTopic.definition = &definition;
  secondTopic.precision = definition.precision;
  secondTopic.initState = CQ_TOPIC_INIT__READY;
  secondTopic.readOffset = 1000;
  tmq_t secondConsumer = cqPollConsumer(&secondTopic, &tsc);
  CqOutcomeScenario secondScenario{};
  tmqCqTestSetOutcomeHook(cqOutcomeScenario, &secondScenario);
  tmqCqTestSetResultWrapFailures(2);
  result = reinterpret_cast<TAOS_RES*>(1);
  EXPECT_EQ(tmqCqPollStep(&secondConsumer, 0, nullptr, &result), TSDB_CODE_TMQ_CQ_CONTEXT_LOST);
  EXPECT_EQ(result, nullptr);
  EXPECT_EQ(secondScenario.calls, 1);
  EXPECT_EQ(static_cast<SCqClientTopic*>(taosArrayGet(secondConsumer.cqState->topics, 0))->readOffset, 1000);

  clearCqPollOutcome(&scenario);
  clearCqPollOutcome(&secondScenario);
  tmqCqTestClearClockOverrides();
  destroyCqPollConsumer(&tmq);
  destroyCqPollConsumer(&secondConsumer);
  cqDestroyDefinition(&definition);
}

TEST(TmqCqTest, CqResultSupportsBlockRawAsyncAndStopPaths) {
  taos_init();
  STscObj tsc{};
  tsc.acctId = 1;
  tsc.userId = 1;
  tsc.sysInfo = 1;
  tstrncpy(tsc.user, TSDB_DEFAULT_USER, sizeof(tsc.user));

  SCqDefinition definition = cqQueryDefinition("SELECT 1");
  definition.hasEnd = false;
  definition.end = 0;
  SCqClientTopic topic = cqTopic("1.cq_poll_api");
  topic.definition = &definition;
  topic.precision = definition.precision;
  topic.initState = CQ_TOPIC_INIT__READY;
  topic.readOffset = 1000;
  tmq_t tmq = cqPollConsumer(&topic, &tsc);
  CqOutcomeScenario scenario{};
  tmqCqTestSetOutcomeHook(cqOutcomeScenario, &scenario);
  tmqCqTestSetWallclockMs(10000);

  TAOS_RES* blockResult = nullptr;
  TAOS_RES* rawResult = nullptr;
  TAOS_RES* asyncResult = nullptr;
  TAOS_RES* stoppedResult = nullptr;
  ASSERT_EQ(tmqCqPollStep(&tmq, 0, nullptr, &blockResult), 0);
  ASSERT_EQ(tmqCqPollStep(&tmq, 0, nullptr, &rawResult), 0);
  ASSERT_EQ(tmqCqPollStep(&tmq, 0, nullptr, &asyncResult), 0);
  ASSERT_EQ(tmqCqPollStep(&tmq, 0, nullptr, &stoppedResult), 0);
  ASSERT_NE(blockResult, nullptr);
  ASSERT_NE(rawResult, nullptr);
  ASSERT_NE(asyncResult, nullptr);
  ASSERT_NE(stoppedResult, nullptr);

  EXPECT_EQ(taos_affected_rows(blockResult), 1);
  EXPECT_FALSE(taos_is_null(blockResult, 0, 0));
  EXPECT_EQ(taos_get_column_data_offset(blockResult, 0), nullptr);
  int rows = 1;
  bool nulls[1] = {true};
  EXPECT_EQ(taos_is_null_by_column(blockResult, 0, nulls, &rows), 0);
  EXPECT_FALSE(nulls[0]);
  int blockRows = 0;
  TAOS_ROW rowBlock = nullptr;
  ASSERT_EQ(taos_fetch_block_s(blockResult, &blockRows, &rowBlock), 0);
  EXPECT_EQ(blockRows, 1);
  ASSERT_NE(rowBlock, nullptr);
  EXPECT_EQ(*static_cast<int32_t*>(rowBlock[0]), 1000);

  int rawRows = 0;
  void* rawData = nullptr;
  ASSERT_EQ(taos_fetch_raw_block(rawResult, &rawRows, &rawData), 0);
  EXPECT_EQ(rawRows, 1);
  EXPECT_NE(rawData, nullptr);

  CqAsyncCapture capture{};
  taos_fetch_rows_a(asyncResult, cqAsyncCaptureCallback, &capture);
  EXPECT_EQ(capture.calls, 1);
  EXPECT_EQ(capture.result, asyncResult);
  // The async callback carries the readable row count, so a non-empty CQ batch reports one row.
  EXPECT_EQ(capture.code, 1);
  EXPECT_EQ(capture.thread, std::this_thread::get_id());
  // A second fetch reports no more rows, matching the local-result convention.
  CqAsyncCapture secondCapture{};
  taos_fetch_rows_a(asyncResult, cqAsyncCaptureCallback, &secondCapture);
  EXPECT_EQ(secondCapture.calls, 1);
  EXPECT_EQ(secondCapture.code, 0);

  taos_stop_query(stoppedResult);
  terrno = TSDB_CODE_SUCCESS;
  EXPECT_EQ(taos_fetch_row(stoppedResult), nullptr);
  EXPECT_EQ(terrno, TSDB_CODE_TSC_QUERY_KILLED);

  taos_free_result(stoppedResult);
  taos_free_result(asyncResult);
  taos_free_result(rawResult);
  taos_free_result(blockResult);
  clearCqPollOutcome(&scenario);
  tmqCqTestClearClockOverrides();
  destroyCqPollConsumer(&tmq);
  cqDestroyDefinition(&definition);
}

TEST(TmqCqTest, UnknownResultTypeDoesNotCastToRequestOrOrdinaryTmq) {
  struct {
    int8_t type = 127;
    char   storage[sizeof(SMqRspObj)] = {};
  } unknown{};
  TAOS_RES* result = reinterpret_cast<TAOS_RES*>(&unknown);
  terrno = TSDB_CODE_TMQ_CQ_NOT_SUPPORTED;

  EXPECT_EQ(taos_num_fields(result), 0);
  EXPECT_EQ(taos_fetch_fields(result), nullptr);
  EXPECT_EQ(taos_fetch_fields_e(result), nullptr);
  EXPECT_EQ(taos_result_precision(result), TSDB_TIME_PRECISION_MILLI);
  EXPECT_EQ(taos_affected_rows(result), 0);
  EXPECT_EQ(taos_affected_rows64(result), 0);
  EXPECT_EQ(taos_errno(result), TSDB_CODE_TMQ_CQ_NOT_SUPPORTED);
  EXPECT_STREQ(taos_errstr(result), tstrerror(TSDB_CODE_TMQ_CQ_NOT_SUPPORTED));
  int rawRows = 7;
  void* rawData = reinterpret_cast<void*>(1);
  EXPECT_EQ(taos_fetch_raw_block(result, &rawRows, &rawData), TSDB_CODE_TMQ_INVALID_DATA);
  EXPECT_EQ(rawRows, 0);
  EXPECT_EQ(rawData, nullptr);
  taos_stop_query(result);
  taos_free_result(result);
  EXPECT_EQ(unknown.type, 127);
}

TEST(TmqCqTest, PollEmptyEofAdvancesAndReportsFiniteCompletion) {
  taos_init();
  STscObj tsc{};
  tsc.acctId = 1;
  tsc.userId = 1;
  tsc.sysInfo = 1;
  tstrncpy(tsc.user, TSDB_DEFAULT_USER, sizeof(tsc.user));

  SCqDefinition definition = cqQueryDefinition("SELECT 1");
  definition.start = 9000;
  definition.hasEnd = true;
  definition.end = 10000;
  SCqClientTopic topic = cqTopic("1.cq_poll_eof");
  topic.definition = &definition;
  topic.precision = definition.precision;
  topic.hasEnd = 1;
  topic.endOffset = definition.end;
  topic.initState = CQ_TOPIC_INIT__READY;
  topic.readOffset = 9000;
  tmq_t tmq = cqPollConsumer(&topic, &tsc);
  CqOutcomeScenario scenario{};
  scenario.kind = CQ_FETCH_OUTCOME_EOF;
  tmqCqTestSetOutcomeHook(cqOutcomeScenario, &scenario);
  tmqCqTestSetWallclockMs(20000);

  TAOS_RES* result = reinterpret_cast<TAOS_RES*>(1);
  EXPECT_EQ(tmqCqPollStep(&tmq, 0, nullptr, &result), 0);
  EXPECT_EQ(result, nullptr);
  SCqClientTopic* state = static_cast<SCqClientTopic*>(taosArrayGet(tmq.cqState->topics, 0));
  EXPECT_EQ(state->readOffset, 10000);
  EXPECT_EQ(state->canCommit, 1);
  EXPECT_EQ(state->commitOffset, 10000);
  EXPECT_EQ(state->initState, CQ_TOPIC_INIT__COMPLETE);
  EXPECT_EQ(tmqCqPollStep(&tmq, 0, nullptr, &result), TSDB_CODE_TMQ_CQ_COMPLETE);

  clearCqPollOutcome(&scenario);
  tmqCqTestClearClockOverrides();
  destroyCqPollConsumer(&tmq);
  cqDestroyDefinition(&definition);
}

TEST(TmqCqTest, PollRoundRobinsResultsAndEmptySetIsNotComplete) {
  taos_init();
  STscObj tsc{};
  tsc.acctId = 1;
  tsc.userId = 1;
  tsc.sysInfo = 1;
  tstrncpy(tsc.user, TSDB_DEFAULT_USER, sizeof(tsc.user));

  SCqDefinition definition = cqQueryDefinition("SELECT 1");
  definition.hasEnd = false;
  definition.end = 0;
  SCqClientTopic topics[3] = {cqTopic("1.cq_round_a"), cqTopic("1.cq_round_b"), {}};
  for (int32_t i = 0; i < 2; ++i) {
    topics[i].definition = &definition;
    topics[i].precision = definition.precision;
    topics[i].initState = CQ_TOPIC_INIT__READY;
    topics[i].readOffset = 1000;
  }
  topics[2].topicType = TOPIC_SUB_TYPE__DB;
  tstrncpy(topics[2].topic, "1.normal", sizeof(topics[2].topic));

  tmq_t tmq{};
  tmq.pTscObj = &tsc;
  tmq.consumerId = 101;
  tmq.cqState = static_cast<SCqClientCqState*>(taosMemoryCalloc(1, sizeof(SCqClientCqState)));
  ASSERT_NE(tmq.cqState, nullptr);
  tmq.cqState->topics = taosArrayInit(3, sizeof(SCqClientTopic));
  ASSERT_NE(tmq.cqState->topics, nullptr);
  for (int32_t i = 0; i < 3; ++i) {
    ASSERT_NE(taosArrayPush(tmq.cqState->topics, &topics[i]), nullptr);
  }
  EXPECT_TRUE(tmqCqHasOrdinaryActive(&tmq));

  CqOutcomeScenario scenario{};
  tmqCqTestSetOutcomeHook(cqOutcomeScenario, &scenario);
  tmqCqTestSetWallclockMs(10000);
  TAOS_RES* first = nullptr;
  TAOS_RES* second = nullptr;
  ASSERT_EQ(tmqCqPollStep(&tmq, 0, nullptr, &first), 0);
  ASSERT_EQ(tmqCqPollStep(&tmq, 0, nullptr, &second), 0);
  ASSERT_NE(first, nullptr);
  ASSERT_NE(second, nullptr);
  EXPECT_STREQ(tmq_get_topic_name(first), "cq_round_a");
  EXPECT_STREQ(tmq_get_topic_name(second), "cq_round_b");
  EXPECT_EQ(scenario.calls, 2);

  taos_free_result(first);
  taos_free_result(second);
  clearCqPollOutcome(&scenario);
  tmqCqTestClearClockOverrides();
  destroyCqPollConsumer(&tmq);
  cqDestroyDefinition(&definition);

  tmq_t empty{};
  TAOS_RES* none = reinterpret_cast<TAOS_RES*>(1);
  EXPECT_EQ(tmqCqPollStep(&empty, 0, nullptr, &none), 0);
  EXPECT_EQ(none, nullptr);
}

TEST(TmqCqTest, PolledResultSurvivesConsumerStateDestructionAndReportsFetchErrors) {
  taos_init();
  STscObj tsc{};
  tsc.acctId = 1;
  tsc.userId = 1;
  tsc.sysInfo = 1;
  tstrncpy(tsc.user, TSDB_DEFAULT_USER, sizeof(tsc.user));

  SCqDefinition definition = cqQueryDefinition("SELECT 1");
  definition.hasEnd = false;
  definition.end = 0;
  SCqClientTopic topic = cqTopic("1.cq_poll_detached");
  topic.definition = &definition;
  topic.precision = definition.precision;
  topic.initState = CQ_TOPIC_INIT__READY;
  topic.readOffset = 1000;
  tmq_t tmq = cqPollConsumer(&topic, &tsc);
  CqOutcomeScenario scenario{};
  tmqCqTestSetOutcomeHook(cqOutcomeScenario, &scenario);
  tmqCqTestSetWallclockMs(2500);

  TAOS_RES* result = nullptr;
  ASSERT_EQ(tmqCqPollStep(&tmq, 0, nullptr, &result), 0);
  ASSERT_NE(result, nullptr);
  destroyCqPollConsumer(&tmq);
  TAOS_ROW row = taos_fetch_row(result);
  ASSERT_NE(row, nullptr);
  EXPECT_EQ(*static_cast<int32_t*>(row[0]), 1000);

  SRequestObj* delegate = static_cast<SRequestObj*>(((SCqRspObj*)result)->result);
  delegate->code = TSDB_CODE_TMQ_CQ_STALE_STATE;
  EXPECT_EQ(taos_errno(result), TSDB_CODE_TMQ_CQ_STALE_STATE);
  EXPECT_STREQ(taos_errstr(result), tstrerror(TSDB_CODE_TMQ_CQ_STALE_STATE));

  taos_free_result(result);
  clearCqPollOutcome(&scenario);
  tmqCqTestClearClockOverrides();
  cqDestroyDefinition(&definition);
}

TEST(TmqCqTest, PolledResultRetainsConsumerRefUntilRelease) {
  taos_init();
  STscObj tsc{};
  tsc.acctId = 1;
  tsc.userId = 1;
  tsc.sysInfo = 1;
  tstrncpy(tsc.user, TSDB_DEFAULT_USER, sizeof(tsc.user));

  int32_t previousRsetId = tmqMgmt.rsetId;
  tmqMgmt.rsetId = taosOpenRef(1, [](void*) {});
  ASSERT_GT(tmqMgmt.rsetId, 0);

  SCqDefinition definition = cqQueryDefinition("SELECT 1");
  definition.hasEnd = false;
  definition.end = 0;
  SCqClientTopic topic = cqTopic("1.cq_poll_ref");
  topic.definition = &definition;
  topic.precision = definition.precision;
  topic.initState = CQ_TOPIC_INIT__READY;
  topic.readOffset = 1000;
  tmq_t tmq = cqPollConsumer(&topic, &tsc);
  tmq.refId = taosAddRef(tmqMgmt.rsetId, &tmq);
  ASSERT_GT(tmq.refId, 0);

  CqOutcomeScenario scenario{};
  tmqCqTestSetOutcomeHook(cqOutcomeScenario, &scenario);
  tmqCqTestSetWallclockMs(2500);
  TAOS_RES* result = nullptr;
  ASSERT_EQ(tmqCqPollStep(&tmq, 0, nullptr, &result), 0);
  ASSERT_NE(result, nullptr);

  ASSERT_EQ(taosRemoveRef(tmqMgmt.rsetId, tmq.refId), 0);
  EXPECT_EQ(taosAcquireRef(tmqMgmt.rsetId, tmq.refId), nullptr);
  ASSERT_EQ(taosReleaseRef(tmqMgmt.rsetId, tmq.refId), 0);

  TAOS_ROW row = taos_fetch_row(result);
  ASSERT_NE(row, nullptr);
  EXPECT_EQ(*static_cast<int32_t*>(row[0]), 1000);
  taos_free_result(result);

  taosCloseRef(tmqMgmt.rsetId);
  tmqMgmt.rsetId = previousRsetId;
  clearCqPollOutcome(&scenario);
  tmqCqTestClearClockOverrides();
  destroyCqPollConsumer(&tmq);
  cqDestroyDefinition(&definition);
}

TEST(TmqCqTest, MaterializedCqBatchOwnsDataIndependentFromSourceQuery) {
  SCqDefinition definition = cqQueryDefinition("SELECT value FROM test");
  SCqClientTopic topic = cqTopic("1.cq_materialized");
  topic.definition = &definition;

  SReqResultInfo source{};
  SSchema schema{};
  schema.type = TSDB_DATA_TYPE_INT;
  schema.bytes = sizeof(int32_t);
  tstrncpy(schema.name, "value", sizeof(schema.name));
  ASSERT_EQ(setResSchemaInfo(&source, &schema, 1, nullptr, false), 0);

  SSDataBlock* block = nullptr;
  ASSERT_EQ(createDataBlock(&block), 0);
  SColumnInfoData column = createColumnInfoData(TSDB_DATA_TYPE_INT, sizeof(int32_t), 1);
  ASSERT_EQ(blockDataAppendColInfo(block, &column), 0);
  ASSERT_EQ(blockDataEnsureCapacity(block, 1), 0);
  int32_t value = 7;
  ASSERT_EQ(colDataSetVal(static_cast<SColumnInfoData*>(taosArrayGet(block->pDataBlock, 0)), 0,
                          reinterpret_cast<const char*>(&value), false), 0);
  block->info.rows = 1;

  size_t encodedSize = blockGetEncodeSize(block);
  std::vector<char> encoded(encodedSize);
  int32_t encodedLen = blockEncode(block, encoded.data(), encoded.size(), 1);
  ASSERT_GT(encodedLen, 0);
  blockDataDestroy(block);

  int32_t payloadLen = PAYLOAD_PREFIX_LEN + encodedLen;
  auto* rsp = static_cast<SRetrieveTableRsp*>(
      taosMemoryCalloc(1, sizeof(SRetrieveTableRsp) + payloadLen));
  ASSERT_NE(rsp, nullptr);
  rsp->completed = 0;
  rsp->precision = TSDB_TIME_PRECISION_MILLI;
  rsp->payloadLen = htonl(payloadLen);
  rsp->compLen = htonl(payloadLen);
  rsp->numOfBlocks = htonl(1);
  rsp->numOfRows = htobe64(1);
  rsp->numOfCols = htobe64(1);
  SET_PAYLOAD_LEN(rsp->data, encodedLen, encodedLen);
  memcpy(rsp->data + PAYLOAD_PREFIX_LEN, encoded.data(), encodedLen);
  ASSERT_EQ(setQueryResultFromRsp(&source, rsp, false, false), 0);

  SRequestObj request{};
  request.resType = RES_TYPE__QUERY;
  request.body.resInfo = source;
  memset(&source, 0, sizeof(source));

  SCqFetchOutcome outcome{};
  outcome.kind = CQ_FETCH_OUTCOME_BATCH;
  outcome.code = TSDB_CODE_SUCCESS;
  outcome.result = reinterpret_cast<TAOS_RES*>(&request);
  outcome.windowStart = 1000;
  outcome.windowEnd = 2000;
  outcome.queryGeneration = 3;
  outcome.precision = TSDB_TIME_PRECISION_MILLI;
  outcome.numOfResCols = 1;

  tmq_t tmq{};
  SCqRspObj* result =
      tmqCqResultCreate(&tmq, &topic, &outcome, 1000, true, true);
  ASSERT_NE(result, nullptr);
  EXPECT_EQ(result->ownsResInfo, 1);
  EXPECT_EQ(result->result, nullptr);
  EXPECT_EQ(taos_field_count((TAOS_RES*)result), 1);
  ASSERT_NE(taos_fetch_fields((TAOS_RES*)result), nullptr);
  EXPECT_STREQ(taos_fetch_fields((TAOS_RES*)result)[0].name, "value");

  int32_t* sourceValue = static_cast<int32_t*>(request.body.resInfo.row[0]);
  *sourceValue = 99;
  TAOS_ROW row = taos_fetch_row((TAOS_RES*)result);
  ASSERT_NE(row, nullptr);
  EXPECT_EQ(*static_cast<int32_t*>(row[0]), 7);
  ASSERT_NE(taos_fetch_lengths((TAOS_RES*)result), nullptr);
  EXPECT_EQ(taos_fetch_lengths((TAOS_RES*)result)[0], (int)sizeof(int32_t));
  EXPECT_FALSE(taos_is_null((TAOS_RES*)result, 0, 0));
  EXPECT_EQ(taos_fetch_row((TAOS_RES*)result), nullptr);

  SCqRspObj* blockResult =
      tmqCqResultCreate(&tmq, &topic, &outcome, 1000, true, true);
  ASSERT_NE(blockResult, nullptr);
  SCqRspObj* rawResult =
      tmqCqResultCreate(&tmq, &topic, &outcome, 1000, true, true);
  ASSERT_NE(rawResult, nullptr);
  doFreeReqResultInfo(&request.body.resInfo);

  int blockRows = 0;
  TAOS_ROW blockData = nullptr;
  ASSERT_EQ(taos_fetch_block_s((TAOS_RES*)blockResult, &blockRows, &blockData), 0);
  EXPECT_EQ(blockRows, 1);
  ASSERT_NE(blockData, nullptr);
  EXPECT_EQ(*static_cast<int32_t*>(blockData[0]), 99);

  int rawRows = 0;
  void* rawData = nullptr;
  ASSERT_EQ(taos_fetch_raw_block((TAOS_RES*)rawResult, &rawRows, &rawData), 0);
  EXPECT_EQ(rawRows, 1);
  EXPECT_NE(rawData, nullptr);

  taos_free_result((TAOS_RES*)rawResult);
  taos_free_result((TAOS_RES*)blockResult);
  taos_free_result((TAOS_RES*)result);
  cqDestroyDefinition(&definition);
}

TEST(TmqCqTest, MaterializedCqBatchOwnsConvertedColumns) {
  SCqClientTopic topic = cqTopic("1.cq_converted");
  tmq_t tmq{};
  SRequestObj request{};
  request.resType = RES_TYPE__QUERY;
  request.requestId = 1;
  auto& source = request.body.resInfo;
  source.numOfCols = 2;
  source.numOfRows = 2;
  source.payloadLen = 32;
  source.pRspMsg = static_cast<char*>(taosMemoryCalloc(1, source.payloadLen));
  source.pData = source.pRspMsg;
  source.fields = static_cast<TAOS_FIELD_E*>(taosMemoryCalloc(2, sizeof(*source.fields)));
  source.userFields = static_cast<TAOS_FIELD*>(taosMemoryCalloc(2, sizeof(*source.userFields)));
  source.length = static_cast<int32_t*>(taosMemoryCalloc(2, sizeof(*source.length)));
  source.row = static_cast<TAOS_ROW>(taosMemoryCalloc(2, sizeof(*source.row)));
  source.pCol = static_cast<SResultColumn*>(taosMemoryCalloc(2, sizeof(*source.pCol)));
  source.convertBuf = static_cast<char**>(taosMemoryCalloc(2, sizeof(*source.convertBuf)));
  source.fields[0].type = TSDB_DATA_TYPE_NCHAR;
  source.fields[1].type = TSDB_DATA_TYPE_DECIMAL;
  source.fields[1].bytes = 64;
  source.convertBuf[0] = static_cast<char*>(taosMemoryCalloc(1, 16));
  source.convertBuf[1] = static_cast<char*>(taosMemoryCalloc(2, 64));
  varDataSetLen(source.convertBuf[0], 3);
  memcpy(varDataVal(source.convertBuf[0]), "abc", 3);
  memcpy(source.convertBuf[1], "1.25", 5);
  memcpy(source.convertBuf[1] + 64, "2.50", 5);
  for (int32_t col = 0; col < 2; ++col) {
    source.pCol[col].pData = source.convertBuf[col];
    source.row[col] = source.convertBuf[col];
  }
  source.pCol[0].offset = reinterpret_cast<int32_t*>(const_cast<char*>(source.pRspMsg));
  source.pCol[0].offset[1] = -1;
  source.pCol[1].nullbitmap = const_cast<char*>(source.pRspMsg) + 2 * sizeof(int32_t);

  SCqFetchOutcome outcome{};
  outcome.kind = CQ_FETCH_OUTCOME_BATCH;
  outcome.result = reinterpret_cast<TAOS_RES*>(&request);
  SCqRspObj* result = tmqCqResultCreate(&tmq, &topic, &outcome, 1000, true, true);
  doFreeReqResultInfo(&source);
  ASSERT_NE(nullptr, result);
  EXPECT_EQ(1, result->ownsResInfo);
  EXPECT_EQ(nullptr, result->result);
  EXPECT_EQ(-1, result->resInfo.pCol[0].offset[1]);
  EXPECT_EQ(3, varDataLen(result->resInfo.pCol[0].pData));
  EXPECT_EQ(0, memcmp(varDataVal(result->resInfo.pCol[0].pData), "abc", 3));
  EXPECT_STREQ("1.25", result->resInfo.pCol[1].pData);
  EXPECT_STREQ("2.50", result->resInfo.pCol[1].pData + 64);
  taos_free_result(reinterpret_cast<TAOS_RES*>(result));
}

TEST(TmqCqTest, CqCommitSeekCommittedAndAssignmentUseIndependentState) {
  taos_init();
  STscObj tsc{};
  tsc.acctId = 1;
  tsc.userId = 1;
  tsc.sysInfo = 1;
  tstrncpy(tsc.user, TSDB_DEFAULT_USER, sizeof(tsc.user));

  tmq_t tmq{};
  tmq.pTscObj = &tsc;
  tmq.consumerId = 300;
  tstrncpy(tmq.groupId, "cq_p6_group", sizeof(tmq.groupId));
  tmq.clientTopics = taosArrayInit(1, sizeof(SMqClientTopic));
  ASSERT_NE(tmq.clientTopics, nullptr);
  SMqClientTopic ordinary{};
  tstrncpy(ordinary.topicName, "1.ordinary_p6", sizeof(ordinary.topicName));
  tstrncpy(ordinary.db, "1.test", sizeof(ordinary.db));
  ordinary.vgs = taosArrayInit(0, sizeof(SMqClientVg));
  ASSERT_NE(ordinary.vgs, nullptr);
  ASSERT_NE(taosArrayPush(tmq.clientTopics, &ordinary), nullptr);
  tmq.cqState = static_cast<SCqClientCqState*>(taosMemoryCalloc(1, sizeof(SCqClientCqState)));
  ASSERT_NE(tmq.cqState, nullptr);
  tmq.cqState->everUsed = 1;
  tmq.cqState->topics = taosArrayInit(2, sizeof(SCqClientTopic));
  ASSERT_NE(tmq.cqState->topics, nullptr);
  ASSERT_EQ(taosThreadMutexInit(&tmq.cqOpLock, nullptr), 0);
  tmq.cqOpLockReady = 1;

  SCqClientTopic first = cqTopic("1.cq_p6_a");
  first.initState = CQ_TOPIC_INIT__READY;
  first.readOffset = 3000;
  first.hasEnd = 1;
  first.endOffset = 10000;
  first.canCommit = 1;
  first.commitOffset = 2000;
  first.queryGeneration = 4;
  SCqClientTopic second = cqTopic("1.cq_p6_b");
  second.initState = CQ_TOPIC_INIT__READY;
  second.readOffset = 4000;
  second.hasEnd = 1;
  second.endOffset = 10000;
  second.canCommit = 1;
  second.commitOffset = 3500;
  ASSERT_NE(taosArrayPush(tmq.cqState->topics, &first), nullptr);
  ASSERT_NE(taosArrayPush(tmq.cqState->topics, &second), nullptr);

  CqRpcScenario scenario{};
  tmqCqTestSetRpcHook(cqScenarioRpc, &scenario);
  ASSERT_EQ(tmq_commit_offset_sync(&tmq, "cq_p6_a", 0, 2500), 0);
  EXPECT_EQ(scenario.commitCount, 1);
  EXPECT_EQ(scenario.commitOffset, 2500);
  SCqClientTopic* state = tmqCqTestFindTopic(&tmq, "1.cq_p6_a");
  ASSERT_NE(state, nullptr);
  EXPECT_EQ(state->knownCommitted, 1);
  EXPECT_EQ(state->committedOffset, 2500);
  EXPECT_EQ(state->readOffset, 3000);
  EXPECT_EQ(state->canCommit, 1);

  CqCommitCapture asyncCapture{};
  int32_t commitBefore = scenario.commitCount;
  tmq_commit_offset_async(&tmq, "cq_p6_a", 0, 2600, cqCommitCaptureCallback, &asyncCapture);
  EXPECT_EQ(asyncCapture.calls, 1);
  EXPECT_EQ(asyncCapture.code, TSDB_CODE_SUCCESS);
  EXPECT_EQ(scenario.commitCount, commitBefore + 1);
  EXPECT_EQ(state->committedOffset, 2600);

  scenario.commitResult = TSDB_CODE_RPC_TIMEOUT;
  CqCommitCapture failedCapture{};
  tmq_commit_offset_async(&tmq, "cq_p6_a", 0, 2700, cqCommitCaptureCallback, &failedCapture);
  EXPECT_EQ(failedCapture.calls, 1);
  EXPECT_EQ(failedCapture.code, TSDB_CODE_RPC_TIMEOUT);
  EXPECT_EQ(state->committedOffset, 2600);
  scenario.commitResult = TSDB_CODE_SUCCESS;
  ASSERT_EQ(tmq_commit_offset_sync(&tmq, "cq_p6_a", 0, 2700), 0);
  EXPECT_EQ(state->committedOffset, 2700);

  ASSERT_EQ(tmq_commit_offset_sync(&tmq, "cq_p6_a", 0, 2500), 0);
  EXPECT_EQ(scenario.commitCount, 5);
  EXPECT_EQ(tmq_committed(&tmq, "cq_p6_a", 0), 2500);
  EXPECT_EQ(scenario.positionCount, 0);
  state->knownCommitted = 0;
  EXPECT_TRUE(tmqCqIsTopic(&tmq, "cq_p6_a"));
  scenario.positionHasSaved = true;
  scenario.positionSavedOffset = 5000;
  EXPECT_EQ(tmq_committed(&tmq, "cq_p6_a", 0), 5000);
  EXPECT_EQ(scenario.positionCount, 1);
  EXPECT_EQ(state->readOffset, 3000);
  EXPECT_EQ(state->canCommit, 1);
  scenario.positionHasSaved = false;
  scenario.positionSavedOffset = 0;
  EXPECT_EQ(tmq_committed(&tmq, "cq_p6_a", 0), TSDB_CODE_TMQ_NO_COMMITTED);
  scenario.positionResult = TSDB_CODE_RPC_TIMEOUT;
  EXPECT_EQ(tmq_committed(&tmq, "cq_p6_a", 0), TSDB_CODE_RPC_TIMEOUT);
  scenario.positionResult = TSDB_CODE_SUCCESS;
  EXPECT_EQ(state->readOffset, 3000);
  EXPECT_EQ(state->canCommit, 1);

  EXPECT_EQ(tmq_position(&tmq, "cq_p6_a", 0), 3000);
  tmq_topic_assignment* assignment = nullptr;
  int32_t numOfAssignment = 0;
  ASSERT_EQ(tmq_get_topic_assignment(&tmq, "cq_p6_a", &assignment, &numOfAssignment), 0);
  ASSERT_EQ(numOfAssignment, 1);
  EXPECT_EQ(assignment[0].vgId, 0);
  EXPECT_EQ(assignment[0].begin, 1);
  EXPECT_EQ(assignment[0].end, 10000);
  EXPECT_EQ(assignment[0].currentOffset, 3000);
  tmq_free_assignment(assignment);

  int64_t oldGeneration = state->queryGeneration;
  ASSERT_EQ(tmq_offset_seek(&tmq, "cq_p6_a", 0, 4500), 0);
  EXPECT_EQ(state->readOffset, 4500);
  // FS: a successful seek sets the committable progress to its target.
  EXPECT_EQ(state->canCommit, 1);
  EXPECT_EQ(state->commitOffset, 4500);
  EXPECT_EQ(state->queryGeneration, oldGeneration + 1);
  EXPECT_EQ(tmq_position(&tmq, "cq_p6_a", 0), 4500);
  int64_t generationAfterSeek = state->queryGeneration;
  EXPECT_EQ(tmq_offset_seek(&tmq, "cq_p6_a", 0, 10001), TSDB_CODE_TMQ_CQ_INVALID_TIME);
  EXPECT_EQ(state->readOffset, 4500);
  EXPECT_EQ(state->queryGeneration, generationAfterSeek);
  ASSERT_EQ(tmq_commit_offset_sync(&tmq, "cq_p6_a", 0, 4600), 0);
  EXPECT_EQ(state->knownCommitted, 1);
  EXPECT_EQ(state->committedOffset, 4600);
  EXPECT_EQ(state->readOffset, 4500);
  // An explicit numeric commit is independent of the pending position, which stays at the seek target.
  EXPECT_EQ(state->canCommit, 1);
  EXPECT_EQ(state->commitOffset, 4500);

  SCqRspObj oldResult{};
  oldResult.resType = RES_TYPE__CQ;
  tstrncpy(oldResult.topic, "1.cq_p6_a", sizeof(oldResult.topic));
  oldResult.instanceId = state->instanceId;
  oldResult.ownerEpoch = state->ownerEpoch;
  oldResult.hasResultCommitOffset = 1;
  oldResult.resultCommitOffset = 2500;
  int32_t before = scenario.commitCount;
  ASSERT_EQ(tmq_commit_sync(&tmq, reinterpret_cast<TAOS_RES*>(&oldResult)), 0);
  EXPECT_EQ(scenario.commitCount, before + 1);
  EXPECT_EQ(scenario.commitOffset, 2500);
  oldResult.ownerEpoch = state->ownerEpoch + 1;
  EXPECT_EQ(tmq_commit_sync(&tmq, reinterpret_cast<TAOS_RES*>(&oldResult)),
            TSDB_CODE_TMQ_CQ_STALE_STATE);
  EXPECT_EQ(scenario.commitCount, before + 1);

  before = scenario.commitCount;
  ASSERT_EQ(tmq_commit_sync(&tmq, nullptr), 0);
  // Both topics now carry a pending position: the seek target of cq_p6_a and cq_p6_b's window end.
  EXPECT_EQ(scenario.commitCount, before + 2);
  EXPECT_EQ(scenario.commitOffset, 3500);

  scenario.commitResult = TSDB_CODE_RPC_BROKEN_LINK;
  EXPECT_EQ(tmq_commit_sync(&tmq, nullptr), TSDB_CODE_RPC_BROKEN_LINK);
  scenario.commitResult = TSDB_CODE_SUCCESS;
  state->canCommit = 0;
  SCqClientTopic* secondState = tmqCqTestFindTopic(&tmq, "1.cq_p6_b");
  ASSERT_NE(secondState, nullptr);
  secondState->canCommit = 0;
  before = scenario.commitCount;
  EXPECT_EQ(tmq_commit_sync(&tmq, nullptr), TSDB_CODE_SUCCESS);
  EXPECT_EQ(scenario.commitCount, before);

  tmqCqTestClearRpcHook();
  tmqCqDestroy(&tmq);
  ASSERT_EQ(taosThreadMutexDestroy(&tmq.cqOpLock), 0);
  taosArrayDestroy(ordinary.vgs);
  taosArrayDestroy(tmq.clientTopics);
}

TEST(TmqCqTest, PollLockedEmptyExecutionDoesNotRelockConsumer) {
  taos_init();
  STscObj tsc{};
  tsc.acctId = 1;
  tsc.userId = 1;
  tsc.sysInfo = 1;
  tstrncpy(tsc.user, TSDB_DEFAULT_USER, sizeof(tsc.user));

  SCqDefinition definition = cqQueryDefinition("SELECT 1 LIMIT 0");
  definition.hasEnd = false;
  definition.end = 0;
  SCqClientTopic topic = cqTopic("1.cq_poll_locked");
  topic.definition = &definition;
  topic.precision = definition.precision;
  topic.initState = CQ_TOPIC_INIT__READY;
  topic.readOffset = 1000;
  tmq_t tmq = cqPollConsumer(&topic, &tsc);
  ASSERT_EQ(taosThreadMutexInit(&tmq.cqOpLock, nullptr), 0);
  tmq.cqOpLockReady = 1;
  tmqCqTestSetWallclockMs(2500);

  TAOS_RES* result = reinterpret_cast<TAOS_RES*>(1);
  EXPECT_EQ(tmqCqPollStep(&tmq, 0, nullptr, &result), 0);
  EXPECT_EQ(result, nullptr);
  SCqClientTopic* state = static_cast<SCqClientTopic*>(taosArrayGet(tmq.cqState->topics, 0));
  EXPECT_EQ(state->readOffset, 2000);
  EXPECT_EQ(state->canCommit, 1);
  EXPECT_EQ(state->commitOffset, 2000);

  tmqCqTestClearClockOverrides();
  destroyCqPollConsumer(&tmq);
  ASSERT_EQ(taosThreadMutexDestroy(&tmq.cqOpLock), 0);
  cqDestroyDefinition(&definition);
}
