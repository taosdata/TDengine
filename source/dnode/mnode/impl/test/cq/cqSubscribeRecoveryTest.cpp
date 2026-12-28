/*
 * Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 */

#include "cqSubscribeRecovery.h"
#include "sut.h"
#include "tcq.h"

#include <cstdio>
#include <cstdlib>
#include <vector>

namespace {

class CqSubscribeRecoveryTest : public ::testing::Test {
 protected:
  static void SetUpTestSuite() {
    osDefaultInit();
    tsServerPort = 9143;
    tstrncpy(tsLocalFqdn, "localhost", TSDB_FQDN_LEN);
    snprintf(tsLocalEp, TSDB_EP_LEN, "%s:%u", tsLocalFqdn, tsServerPort);
    tstrncpy(tsFirst, tsLocalEp, TSDB_EP_LEN);
    tstrncpy(tsDataDir, TD_TMP_DIR_PATH "mnode_test_cq_subscribe_rpc", PATH_MAX);
    (void)snprintf(tsTempDir, PATH_MAX, "%s/tmp", tsDataDir);
    ASSERT_EQ(0, taosEnsurePrivateDir(tsTempDir));
    tsDisableStream = true;
    Testbase logging;
    logging.InitLog(TD_TMP_DIR_PATH "cq_subscribe_recovery_log");
    ASSERT_TRUE(server.Start());
    ASSERT_TRUE(client.Init("root", "taosdata"));
    clientReady = true;
  }

  static void TearDownTestSuite() {
    if (clientReady) {
      SMDropTopicReq drop{};
      tstrncpy(drop.name, "1.cq_recovery_ops", sizeof(drop.name));
      drop.force = 1;
      int32_t length = tSerializeSMDropTopicReq(nullptr, 0, &drop);
      if (length > 0) {
        void *payload = rpcMallocCont(length);
        if (payload != nullptr &&
            tSerializeSMDropTopicReq(payload, length, &drop) == length) {
          SRpcMsg *response = send(TDMT_MND_TMQ_DROP_TOPIC, payload, length);
          if (response != nullptr) {
            rpcFreeCont(response->pCont);
            response->pCont = nullptr;
          }
          rpcFreeCont(payload);
          payload = nullptr;
        }
      }
      client.Cleanup();
      clientReady = false;
    }
    server.Stop();
  }

  static SRpcMsg *send(int32_t type, const void *payload, int32_t payloadLength) {
    void *copy = rpcMallocCont(payloadLength);
    if (copy == nullptr) return nullptr;
    memcpy(copy, payload, payloadLength);
    SRpcMsg message{};
    message.msgType = type;
    message.pCont = copy;
    message.contLen = payloadLength;
    return client.SendReq(&message);
  }

  static TestServer server;
  static TestClient client;
  static bool       clientReady;

  void TearDown() override {
    // This process-level fixture verifies durable recovery. The shared test
    // server shutdown path waits on recovered CQ runtime state, so exercising
    // the second fresh process ends it directly with the gtest verdict.
    bool failed = HasFailure();
    fflush(nullptr);
    std::_Exit(failed ? 1 : 0);
  }
};

TestServer CqSubscribeRecoveryTest::server;
TestClient CqSubscribeRecoveryTest::client;
bool CqSubscribeRecoveryTest::clientReady = false;

TEST_F(CqSubscribeRecoveryTest, FreshProcessRecoversPendingActiveStatusAndGapGate) {
  TdFilePtr file = taosOpenFile(CQ_SUBSCRIBE_RECOVERY_FILE, TD_FILE_READ);
  ASSERT_NE(file, nullptr);
  uint32_t magic = 0;
  uint32_t version = 0;
  uint32_t count = 0;
  ASSERT_EQ(taosReadFile(file, &magic, sizeof(magic)), sizeof(magic));
  ASSERT_EQ(taosReadFile(file, &version, sizeof(version)), sizeof(version));
  ASSERT_EQ(taosReadFile(file, &count, sizeof(count)), sizeof(count));
  ASSERT_EQ(magic, CQ_SUBSCRIBE_RECOVERY_MAGIC);
  ASSERT_EQ(version, CQ_SUBSCRIBE_RECOVERY_VERSION);
  ASSERT_EQ(count, 4U);

  for (uint32_t index = 0; index < count; ++index) {
    SCqSubscribeRecoveryRecord record{};
    ASSERT_EQ(taosReadFile(file, &record, sizeof(record)), sizeof(record));
    ASSERT_GT(record.payloadLength, 0U);
    ASSERT_LT(record.payloadLength, 1024U * 1024U);
    std::vector<uint8_t> payload(record.payloadLength);
    ASSERT_EQ(taosReadFile(file, payload.data(), payload.size()), payload.size());

    SRpcMsg *response = send(record.type, payload.data(), payload.size());
    ASSERT_NE(response, nullptr);
    EXPECT_EQ(response->code, record.expectedCode) << "record:" << index;
    if (response->code == 0) {
      int64_t opId = 0;
      int32_t stage = -1;
      if (record.type == TDMT_MND_CQ_SUBSCRIBE_PREPARE) {
        SCqSubscribePrepareRsp result{};
        ASSERT_EQ(tDeserializeSCqSubscribePrepareRsp(response->pCont, response->contLen, &result), 0);
        opId = result.opId;
        stage = result.stage;
        EXPECT_GT(taosArrayGetSize(result.topics), 0);
        tFreeSCqSubscribePrepareRsp(&result);
      } else if (record.type == TDMT_MND_CQ_SUBSCRIBE_CONFIRM) {
        SCqSubscribeConfirmRsp result{};
        ASSERT_EQ(tDeserializeSCqSubscribeConfirmRsp(response->pCont, response->contLen, &result), 0);
        opId = result.opId;
        stage = result.stage;
        EXPECT_GT(taosArrayGetSize(result.topics), 0);
        tFreeSCqSubscribeConfirmRsp(&result);
      } else if (record.type == TDMT_MND_CQ_SUBSCRIBE_STATUS) {
        SCqSubscribeStatusRsp result{};
        ASSERT_EQ(tDeserializeSCqSubscribeStatusRsp(response->pCont, response->contLen, &result), 0);
        opId = result.opId;
        stage = result.stage;
        EXPECT_GT(taosArrayGetSize(result.topics), 0);
        tFreeSCqSubscribeConfirmRsp(&result);
      } else {
        ADD_FAILURE() << "Unexpected recovery message type:" << record.type;
      }
      EXPECT_EQ(opId, record.opId);
      EXPECT_EQ(stage, record.expectedStage);
    }
    rpcFreeCont(response->pCont);
    response->pCont = nullptr;

    if (record.type == TDMT_MND_CQ_SUBSCRIBE_CONFIRM && response->code == 0) {
      response = send(record.type, payload.data(), payload.size());
      ASSERT_NE(response, nullptr);
      EXPECT_EQ(response->code, 0);
      SCqSubscribeConfirmRsp result{};
      ASSERT_EQ(tDeserializeSCqSubscribeConfirmRsp(response->pCont, response->contLen, &result), 0);
      EXPECT_EQ(result.opId, record.opId);
      EXPECT_EQ(result.stage, CQ_SUB_OP_ACTIVE);
      tFreeSCqSubscribeConfirmRsp(&result);
      rpcFreeCont(response->pCont);
      response->pCont = nullptr;
    }
  }
  EXPECT_EQ(taosCloseFile(&file), 0);
}

}
