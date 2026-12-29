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

#include <vector>

#include "sut.h"
#include "tcq.h"

namespace {

class CqTopicRecoveryTest : public ::testing::Test {
 protected:
  void SetUp() override {
#ifdef WINDOWS
    // This suite re-reads the sdb files produced by the forked server of cqTopicClientTest, which is
    // skipped on Windows because it requires fork(). Skip each test instead of asserting on the missing
    // fixture file.
    GTEST_SKIP() << "This fixture depends on the fork based cqTopicClientTest server";
#endif
  }

  static void SetUpTestSuite() {
#ifndef WINDOWS
    osDefaultInit();
    tsServerPort = 9138;
    tstrncpy(tsLocalFqdn, "localhost", TSDB_FQDN_LEN);
    snprintf(tsLocalEp, TSDB_EP_LEN, "%s:%u", tsLocalFqdn, tsServerPort);
    tstrncpy(tsFirst, tsLocalEp, TSDB_EP_LEN);
    tstrncpy(tsDataDir, TD_TMP_DIR_PATH "mnode_test_cq_topic_client", PATH_MAX);
    (void)snprintf(tsTempDir, PATH_MAX, "%s/tmp", tsDataDir);
    ASSERT_EQ(0, taosEnsurePrivateDir(tsTempDir));
    Testbase logging;
    logging.InitLog(TD_TMP_DIR_PATH "cq_topic_recovery_log");
    ASSERT_TRUE(server.Start());
    ASSERT_TRUE(client.Init("root", "taosdata"));
    clientReady = true;
#endif
  }
  static void TearDownTestSuite() {
#ifndef WINDOWS
    if (clientReady) {
      client.Cleanup();
      clientReady = false;
    }
    server.Stop();
#endif
  }
  static TestServer server;
  static TestClient client;
  static bool       clientReady;
};

TestServer CqTopicRecoveryTest::server;
TestClient CqTopicRecoveryTest::client;
bool CqTopicRecoveryTest::clientReady = false;

TEST_F(CqTopicRecoveryTest, FreshProcessRecoversExactPublishedDefinitionsAndInstances) {
  TdFilePtr file = taosOpenFile(TD_TMP_DIR_PATH "mnode_test_cq_topic_client/expected-definitions.bin", TD_FILE_READ);
  ASSERT_NE(file, nullptr);
  int32_t recovered = 0;
  for (;;) {
    uint32_t nameLength = 0;
    int64_t read = taosReadFile(file, &nameLength, sizeof(nameLength));
    if (read == 0) break;
    if (read != sizeof(nameLength) || nameLength < 2 || nameLength > TSDB_TOPIC_FNAME_LEN) {
      ADD_FAILURE() << "Invalid topic name fixture";
      break;
    }
    char name[TSDB_TOPIC_FNAME_LEN]{};
    if (taosReadFile(file, name, nameLength) != nameLength || name[nameLength - 1] != '\0') {
      ADD_FAILURE() << "Truncated topic name fixture";
      break;
    }
    uint32_t length = 0;
    if (taosReadFile(file, &length, sizeof(length)) != sizeof(length) || length == 0 || length > 1024 * 1024) {
      ADD_FAILURE() << "Invalid definition fixture length";
      break;
    }
    std::vector<uint8_t> expected(length);
    if (taosReadFile(file, expected.data(), length) != length) {
      ADD_FAILURE() << "Truncated definition fixture";
      break;
    }
    SCqGetDefinitionReq request{};
    request.protocolVersion = CQ_PROTOCOL_VERSION;
    request.purpose = CQ_DEFINITION_FOR_MANAGEMENT;
    request.requiredCapabilities = CQ_CAPABILITY_DEFINITION | CQ_CAPABILITY_PERSISTENT_CREATE;
    snprintf(request.topic, sizeof(request.topic), "1.%s", name);
    SRpcMsg message{};
    message.msgType = TDMT_MND_CQ_GET_DEFINITION;
    message.contLen = tSerializeSCqGetDefinitionReq(nullptr, 0, &request);
    if (message.contLen <= 0) {
      ADD_FAILURE() << "Definition request encoding failed";
      break;
    }
    message.pCont = rpcMallocCont(message.contLen);
    if (message.pCont == nullptr) {
      ADD_FAILURE() << "Definition request allocation failed";
      break;
    }
    EXPECT_EQ(tSerializeSCqGetDefinitionReq(message.pCont, message.contLen, &request), message.contLen);
    SRpcMsg *response = client.SendReq(&message);
    if (response == nullptr) {
      ADD_FAILURE() << "No definition response";
      break;
    }
    EXPECT_EQ(response->code, 0) << tstrerror(response->code);
    if (response->code == 0 && response->pCont != nullptr) {
      auto *bytes = static_cast<uint8_t *>(response->pCont);
      std::vector<uint8_t> actual(bytes, bytes + response->contLen);
      EXPECT_EQ(actual, expected) << name;
      ++recovered;
      uDebug("cq topic recovery test, topic:%s, bytes:%d", request.topic, response->contLen);
    }
    rpcFreeCont(response->pCont);
    response->pCont = nullptr;
  }
  EXPECT_EQ(taosCloseFile(&file), 0);
  EXPECT_EQ(recovered, 5);
}

}
