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

#include <memory>
#include <string>
#include <thread>
#include <vector>
#ifndef WINDOWS
#include <sys/wait.h>
#include <unistd.h>
#endif

#include "sut.h"
#include "taos.h"
#include "tcq.h"
#include "clientTmqCqQuery.h"
#include "tglobal.h"

#undef close

namespace {

struct DefinitionOwner {
  SCqGetDefinitionRsp value{};
  ~DefinitionOwner() { tFreeSCqGetDefinitionRsp(&value); }
};

class CqTopicClientTest : public ::testing::Test {
 protected:
  void SetUp() override {
#ifdef WINDOWS
    // GTEST_SKIP() in SetUpTestSuite() only records a suite level skip on googletest 1.12, every test body
    // still runs. Without the forked server the connection is never created, so skip each test here.
    GTEST_SKIP() << "This fixture requires process isolation with fork";
#endif
  }

  static void SetUpTestSuite() {
#ifndef WINDOWS
    int ready[2];
    int stop[2];
    ASSERT_EQ(pipe(ready), 0);
    ASSERT_EQ(pipe(stop), 0);
    serverPid = fork();
    ASSERT_GE(serverPid, 0);
    if (serverPid == 0) {
      close(ready[0]);
      close(stop[1]);
      Testbase child;
      child.RetainDataOnSuccess();
      child.Init(TD_TMP_DIR_PATH "mnode_test_cq_topic_client", 9138);
      char signal = 1;
      if (write(ready[1], &signal, sizeof(signal)) != sizeof(signal)) _exit(1);
      close(ready[1]);
      ssize_t received;
      do {
        received = read(stop[0], &signal, sizeof(signal));
      } while (received < 0 && errno == EINTR);
      close(stop[0]);
      child.Cleanup();
      _exit(received == sizeof(signal) ? 0 : 1);
    }
    close(ready[1]);
    close(stop[0]);
    stopFd = stop[1];
    char signal = 0;
    ssize_t received;
    do {
      received = read(ready[0], &signal, sizeof(signal));
    } while (received < 0 && errno == EINTR);
    close(ready[0]);
    ASSERT_EQ(received, sizeof(signal));
    ASSERT_EQ(signal, 1);
    const char* testConfigDir = getenv("TAOS_TEST_CONFIG_DIR");
    if (testConfigDir != nullptr && testConfigDir[0] != '\0') {
      ASSERT_EQ(taos_options(TSDB_OPTION_CONFIGDIR, testConfigDir), 0);
    }
    ASSERT_EQ(taos_init(), 0) << taos_errstr(nullptr);
    tsServerPort = 9138;
    tstrncpy(tsLocalFqdn, "localhost", TSDB_FQDN_LEN);
    ASSERT_TRUE(rpcClient.Init("root", "taosdata"));
    rpcClientInitialized = true;
    uDebug("cq topic client test, connecting to isolated server, pid:%d, port:%d", serverPid, 9138);
    connection = taos_connect("localhost", "root", "taosdata", nullptr, 9138);
    ASSERT_NE(connection, nullptr) << taos_errstr(nullptr);
#endif
  }
  static void TearDownTestSuite() {
#ifndef WINDOWS
    taos_close(connection);
    if (rpcClientInitialized) rpcClient.Cleanup();
    if (stopFd >= 0) {
      char signal = 1;
      EXPECT_EQ(write(stopFd, &signal, sizeof(signal)), sizeof(signal));
      close(stopFd);
    }
    if (serverPid > 0) {
      int status = 0;
      pid_t stopped;
      do {
        stopped = waitpid(serverPid, &status, 0);
      } while (stopped < 0 && errno == EINTR);
      EXPECT_EQ(stopped, serverPid);
      EXPECT_TRUE(WIFEXITED(status));
      EXPECT_EQ(WEXITSTATUS(status), 0);
    }
#endif
  }

  static SRpcMsg *sendRequest(tmsg_t type, void *payload, int32_t length) {
    SRpcMsg message{};
    message.msgType = type;
    message.pCont = payload;
    message.contLen = length;
    return rpcClient.SendReq(&message);
  }

  static ::testing::AssertionResult sql(const char *statement, int32_t expected = 0) {
    int32_t code = 0;
    std::string error;
    for (int32_t attempt = 0; attempt < 100; ++attempt) {
      TAOS_RES *result = taos_query(connection, statement);
      code = taos_errno(result);
      error = taos_errstr(result);
      taos_free_result(result);
      uDebug("cq topic client test, attempt:%d, code:0x%x", attempt, code);
      if (code == expected && (expected != 0 || result != nullptr)) {
        return ::testing::AssertionSuccess();
      }
      if (result == nullptr && code == 0) code = TSDB_CODE_TSC_INTERNAL_ERROR;
      if (code != TSDB_CODE_MND_TRANS_CONFLICT && code != TSDB_CODE_MND_TXN_SEQ_IN_CREATING) break;
      taosMsleep(50);
    }
    return ::testing::AssertionFailure() << statement << ": " << error << ", code:" << code;
  }

  static ::testing::AssertionResult definition(const char *name, DefinitionOwner *owner,
                                              std::vector<uint8_t> *encoded = nullptr,
                                              TestClient *client = nullptr,
                                              ECqDefinitionPurpose purpose = CQ_DEFINITION_FOR_MANAGEMENT,
                                              int32_t expectedCode = 0) {
    SCqGetDefinitionReq request{};
    request.protocolVersion = CQ_PROTOCOL_VERSION;
    request.purpose = purpose;
    request.requiredCapabilities = CQ_CAPABILITY_DEFINITION | CQ_CAPABILITY_PERSISTENT_CREATE;
    snprintf(request.topic, sizeof(request.topic), "1.%s", name);
    int32_t length = tSerializeSCqGetDefinitionReq(nullptr, 0, &request);
    if (length <= 0) return ::testing::AssertionFailure() << "Definition request encoding failed";
    void *payload = rpcMallocCont(length);
    if (payload == nullptr) return ::testing::AssertionFailure() << "Definition request allocation failed";
    tSerializeSCqGetDefinitionReq(payload, length, &request);
    SRpcMsg message{};
    message.msgType = TDMT_MND_CQ_GET_DEFINITION;
    message.pCont = payload;
    message.contLen = length;
    SRpcMsg *response = client == nullptr ? sendRequest(TDMT_MND_CQ_GET_DEFINITION, payload, length)
                                         : client->SendReq(&message);
    if (response == nullptr) return ::testing::AssertionFailure() << "No definition response";
    int32_t code = response->code;
    if (code == 0) {
      code = tDeserializeSCqGetDefinitionRsp(response->pCont, response->contLen, &owner->value);
      if (code == 0 && encoded != nullptr) {
        auto *bytes = static_cast<uint8_t *>(response->pCont);
        encoded->assign(bytes, bytes + response->contLen);
      }
    }
    rpcFreeCont(response->pCont);
    response->pCont = nullptr;
    if (code != expectedCode) {
      return ::testing::AssertionFailure() << tstrerror(code) << ", expected:" << expectedCode << ", actual:" << code;
    }
    return ::testing::AssertionSuccess();
  }

  static TestClient rpcClient;
  static bool rpcClientInitialized;
  static int serverPid;
  static int stopFd;
  static TAOS *connection;
};

TestClient CqTopicClientTest::rpcClient;
bool CqTopicClientTest::rpcClientInitialized = false;
int CqTopicClientTest::serverPid = -1;
int CqTopicClientTest::stopFd = -1;
TAOS *CqTopicClientTest::connection = nullptr;

TEST_F(CqTopicClientTest, NoFromDefinitionPreservesOriginalSqlAndRecreationChangesInstance) {
  const char *body = "/*CQ Keep CASE*/ SELECT _cqstart, _cqend, now()";
  std::string create = "CREATE TOPIC cq_no_from OPTIONS(type('cq'),start(1),end(20001),interval(10s),delay(2)) AS ";
  create += body;
  ASSERT_TRUE(sql(create.c_str()));
  DefinitionOwner first;
  ASSERT_TRUE(definition("cq_no_from", &first));
  EXPECT_EQ(first.value.topicType, TOPIC_SUB_TYPE__CQ);
  ASSERT_NE(first.value.instanceId, 0);
  EXPECT_STREQ(first.value.definition.querySql, body);
  EXPECT_EQ(first.value.definition.start, 1);
  EXPECT_EQ(first.value.definition.end, 20001);
  EXPECT_EQ(first.value.definition.delayTicks, 2000);
  EXPECT_EQ(first.value.definition.precision, TSDB_TIME_PRECISION_MILLI);
  EXPECT_EQ(taosArrayGetSize(first.value.definition.sourceBindings), 0);
  EXPECT_STREQ(first.value.definition.ownerDb, "");
  ASSERT_TRUE(sql("CREATE TOPIC IF NOT EXISTS cq_no_from OPTIONS(type('cq'),start(10),interval(1s),delay(0)) AS SELECT 2"));
  DefinitionOwner existing;
  ASSERT_TRUE(definition("cq_no_from", &existing));
  EXPECT_EQ(existing.value.instanceId, first.value.instanceId);
  EXPECT_STREQ(existing.value.definition.querySql, body);
  ASSERT_TRUE(sql("DROP TOPIC cq_no_from"));
  ASSERT_TRUE(sql(create.c_str()));
  DefinitionOwner recreated;
  ASSERT_TRUE(definition("cq_no_from", &recreated));
  EXPECT_NE(recreated.value.instanceId, first.value.instanceId);
  EXPECT_STREQ(recreated.value.definition.querySql, body);
}

TEST_F(CqTopicClientTest, TmqSubscribeSeparatesOrdinaryAndCqTopics) {
  ASSERT_TRUE(sql("CREATE DATABASE cq_client_sub VGROUPS 1 WAL_LEVEL 1 WAL_RETENTION_PERIOD 86400"));
  ASSERT_TRUE(sql("CREATE TABLE cq_client_sub.events(ts TIMESTAMP, value INT)"));
  constexpr int64_t eventTs = 1640966400000;
  std::string insert = "INSERT INTO cq_client_sub.events VALUES(" + std::to_string(eventTs) + ", 42)";
  ASSERT_TRUE(sql(insert.c_str()));
  ASSERT_TRUE(sql("CREATE TOPIC cq_client_ordinary AS SELECT ts, value FROM cq_client_sub.events"));
  ASSERT_TRUE(sql("CREATE TOPIC cq_client_cq OPTIONS(type('cq'),start(1),interval(1s),delay(0)) "
                  "AS SELECT ts, value FROM cq_client_sub.events WHERE ts>=_cqstart AND ts<_cqend"));

  tmq_conf_t *conf = tmq_conf_new();
  ASSERT_NE(conf, nullptr);
  ASSERT_EQ(tmq_conf_set(conf, "group.id", "cq_client_group"), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tmq_conf_set(conf, "client.id", "cq_client_mixed"), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tmq_conf_set(conf, "td.connect.ip", "localhost"), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tmq_conf_set(conf, "td.connect.port", "9138"), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tmq_conf_set(conf, "td.connect.user", "root"), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tmq_conf_set(conf, "td.connect.pass", "taosdata"), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tmq_conf_set(conf, "enable.auto.commit", "false"), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tmq_conf_set(conf, "session.timeout.ms", "6000"), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tmq_conf_set(conf, "max.poll.interval.ms", "60000"), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tmq_conf_set(conf, "heartbeat.interval.ms", "5000"), TSDB_CODE_SUCCESS);
  char error[256] = {0};
  tmq_t *consumer = tmq_consumer_new(conf, error, sizeof(error));
  tmq_conf_destroy(conf);
  ASSERT_NE(consumer, nullptr) << error;

  // A consumer cannot hold CQ and ordinary topics in the same subscription set.
  tmq_list_t *mixedTopics = tmq_list_new();
  ASSERT_NE(mixedTopics, nullptr);
  ASSERT_EQ(tmq_list_append(mixedTopics, "cq_client_ordinary"), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tmq_list_append(mixedTopics, "cq_client_cq"), TSDB_CODE_SUCCESS);
  EXPECT_EQ(tmq_subscribe(consumer, mixedTopics), TSDB_CODE_TMQ_CQ_MIXED_SUBSCRIPTION);
  tmq_list_destroy(mixedTopics);

  tmq_list_t *rejectedSubscription = tmq_list_new();
  ASSERT_NE(rejectedSubscription, nullptr);
  ASSERT_EQ(tmq_subscription(consumer, &rejectedSubscription), TSDB_CODE_SUCCESS);
  EXPECT_EQ(tmq_list_get_size(rejectedSubscription), 0);
  tmq_list_destroy(rejectedSubscription);

  // Whole-set replacement still allows a CQ-only subscription.
  tmq_list_t *initialCqTopics = tmq_list_new();
  ASSERT_NE(initialCqTopics, nullptr);
  ASSERT_EQ(tmq_list_append(initialCqTopics, "cq_client_cq"), TSDB_CODE_SUCCESS);
  EXPECT_EQ(tmq_subscribe(consumer, initialCqTopics), TSDB_CODE_SUCCESS);
  tmq_list_destroy(initialCqTopics);

  tmq_list_t *initialSubscribed = tmq_list_new();
  ASSERT_NE(initialSubscribed, nullptr);
  ASSERT_EQ(tmq_subscription(consumer, &initialSubscribed), TSDB_CODE_SUCCESS);
  EXPECT_EQ(tmq_list_get_size(initialSubscribed), 1);
  tmq_list_destroy(initialSubscribed);

  TAOS_RES *ordinarySeek =
      taos_query(connection, "SEEK TOPIC cq_client_ordinary OFFSET 1640966400000");
  EXPECT_EQ(taos_errno(ordinarySeek), TSDB_CODE_TMQ_CQ_NOT_SUPPORTED);
  taos_free_result(ordinarySeek);

  TAOS_RES *windowResult = tmqCqTestExecuteWindow(consumer, "1.cq_client_cq", eventTs, eventTs + 1, 1);
  ASSERT_NE(windowResult, nullptr) << tstrerror(taos_errno(nullptr));
  EXPECT_EQ(taos_errno(windowResult), 0);
  EXPECT_EQ(taos_num_fields(windowResult), 2);
  TAOS_ROW row = taos_fetch_row(windowResult);
  ASSERT_NE(row, nullptr);
  ASSERT_NE(row[0], nullptr);
  ASSERT_NE(row[1], nullptr);
  EXPECT_EQ(*static_cast<int64_t *>(row[0]), eventTs);
  EXPECT_EQ(*static_cast<int32_t *>(row[1]), 42);
  taos_free_result(windowResult);

  int32_t savedQueryPolicy = tsQueryPolicy;
  tsQueryPolicy = QUERY_POLICY_CLIENT;
  windowResult = tmqCqTestExecuteWindow(consumer, "1.cq_client_cq", eventTs, eventTs + 1, 2);
  tsQueryPolicy = savedQueryPolicy;
  ASSERT_NE(windowResult, nullptr) << tstrerror(taos_errno(nullptr));
  EXPECT_EQ(taos_errno(windowResult), 0);
  EXPECT_EQ(taos_num_fields(windowResult), 2);
  row = taos_fetch_row(windowResult);
  ASSERT_NE(row, nullptr);
  ASSERT_NE(row[0], nullptr);
  ASSERT_NE(row[1], nullptr);
  EXPECT_EQ(*static_cast<int64_t *>(row[0]), eventTs);
  EXPECT_EQ(*static_cast<int32_t *>(row[1]), 42);
  taos_free_result(windowResult);

  tsQueryPolicy = QUERY_POLICY_QNODE;
  windowResult = tmqCqTestExecuteWindow(consumer, "1.cq_client_cq", eventTs, eventTs + 1, 3);
  tsQueryPolicy = savedQueryPolicy;
  ASSERT_NE(windowResult, nullptr) << tstrerror(taos_errno(nullptr));
  EXPECT_EQ(taos_errno(windowResult), 0);
  EXPECT_EQ(taos_num_fields(windowResult), 2);
  row = taos_fetch_row(windowResult);
  ASSERT_NE(row, nullptr);
  ASSERT_NE(row[0], nullptr);
  ASSERT_NE(row[1], nullptr);
  EXPECT_EQ(*static_cast<int64_t *>(row[0]), eventTs);
  EXPECT_EQ(*static_cast<int32_t *>(row[1]), 42);
  taos_free_result(windowResult);

  EXPECT_EQ(tmq_unsubscribe(consumer), TSDB_CODE_SUCCESS);
  tmq_list_t *emptySubscription = tmq_list_new();
  ASSERT_NE(emptySubscription, nullptr);
  ASSERT_EQ(tmq_subscription(consumer, &emptySubscription), TSDB_CODE_SUCCESS);
  EXPECT_EQ(tmq_list_get_size(emptySubscription), 0);
  tmq_list_destroy(emptySubscription);

  tmq_list_t *cqOnly = tmq_list_new();
  ASSERT_NE(cqOnly, nullptr);
  ASSERT_EQ(tmq_list_append(cqOnly, "cq_client_cq"), TSDB_CODE_SUCCESS);
  EXPECT_EQ(tmq_subscribe(consumer, cqOnly), TSDB_CODE_SUCCESS);
  tmq_list_destroy(cqOnly);

  tmq_list_t *resubscribed = tmq_list_new();
  ASSERT_NE(resubscribed, nullptr);
  ASSERT_EQ(tmq_subscription(consumer, &resubscribed), TSDB_CODE_SUCCESS);
  EXPECT_EQ(tmq_list_get_size(resubscribed), 1);
  tmq_list_destroy(resubscribed);
  EXPECT_EQ(tmq_unsubscribe(consumer), TSDB_CODE_SUCCESS);

  tmq_list_t *ordinaryOnly = tmq_list_new();
  ASSERT_NE(ordinaryOnly, nullptr);
  ASSERT_EQ(tmq_list_append(ordinaryOnly, "cq_client_ordinary"), TSDB_CODE_SUCCESS);
  EXPECT_EQ(tmq_subscribe(consumer, ordinaryOnly), TSDB_CODE_SUCCESS);
  tmq_list_destroy(ordinaryOnly);

  tmq_list_t *ordinarySubscribed = tmq_list_new();
  ASSERT_NE(ordinarySubscribed, nullptr);
  ASSERT_EQ(tmq_subscription(consumer, &ordinarySubscribed), TSDB_CODE_SUCCESS);
  EXPECT_EQ(tmq_list_get_size(ordinarySubscribed), 1);
  tmq_list_destroy(ordinarySubscribed);
  EXPECT_EQ(tmq_unsubscribe(consumer), TSDB_CODE_SUCCESS);
  tmq_consumer_close(consumer);
}

TEST_F(CqTopicClientTest, CqQueryLifecycleCleansRequestsAcrossFailureAndClose) {
  ASSERT_TRUE(sql("CREATE DATABASE cq_query_lifecycle VGROUPS 1 WAL_LEVEL 0 WAL_RETENTION_PERIOD 0"));
  ASSERT_TRUE(sql("CREATE TABLE cq_query_lifecycle.events(ts TIMESTAMP, value INT)"));
  constexpr int64_t eventTs = 1640966400000;
  std::string insert = "INSERT INTO cq_query_lifecycle.events VALUES(" + std::to_string(eventTs) + ", 42)";
  ASSERT_TRUE(sql(insert.c_str()));
  ASSERT_TRUE(sql("CREATE TOPIC cq_query_lifecycle_topic OPTIONS(type('cq'),start(1),interval(1s),delay(0)) "
                  "AS SELECT ts,value FROM cq_query_lifecycle.events WHERE ts>=_cqstart AND ts<_cqend"));

  tmq_conf_t *conf = tmq_conf_new();
  ASSERT_NE(conf, nullptr);
  ASSERT_EQ(tmq_conf_set(conf, "group.id", "cq_query_lifecycle_group"), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tmq_conf_set(conf, "client.id", "cq_query_lifecycle_client"), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tmq_conf_set(conf, "td.connect.ip", "localhost"), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tmq_conf_set(conf, "td.connect.port", "9138"), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tmq_conf_set(conf, "td.connect.user", "root"), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tmq_conf_set(conf, "td.connect.pass", "taosdata"), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tmq_conf_set(conf, "session.timeout.ms", "6000"), TSDB_CODE_SUCCESS);
  char error[256] = {0};
  tmq_t *consumer = tmq_consumer_new(conf, error, sizeof(error));
  tmq_conf_destroy(conf);
  ASSERT_NE(consumer, nullptr) << error;
  tmq_list_t *topics = tmq_list_new();
  ASSERT_NE(topics, nullptr);
  ASSERT_EQ(tmq_list_append(topics, "cq_query_lifecycle_topic"), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tmq_subscribe(consumer, topics), TSDB_CODE_SUCCESS);
  tmq_list_destroy(topics);

  TAOS_RES *result =
      tmqCqTestExecuteWindow(consumer, "1.cq_query_lifecycle_topic", eventTs, eventTs + 1, 1);
  ASSERT_NE(result, nullptr) << tstrerror(taos_errno(nullptr));
  taos_free_result(result);
  int32_t requestCount = tmqCqTestRequestCount(consumer);
  ASSERT_GE(requestCount, 0);

  tmqCqTestSetSyncSemInitFailure(1);
  EXPECT_EQ(tmqCqTestExecuteWindow(consumer, "1.cq_query_lifecycle_topic", eventTs, eventTs + 1, 2), nullptr);
  EXPECT_EQ(tmqCqTestRequestCount(consumer), requestCount);
  tmqCqTestSetSyncSemInitFailure(0);

  tmqCqTestSetSyncSkipDispatch(1);
  tmqCqTestSetSyncWaitMs(20);
  EXPECT_EQ(tmqCqTestExecuteWindow(consumer, "1.cq_query_lifecycle_topic", eventTs, eventTs + 1, 3), nullptr);
  EXPECT_EQ(tmqCqTestRequestCount(consumer), requestCount);
  tmqCqTestSetSyncSkipDispatch(0);

  tmqCqTestSetSyncWaitMs(20);
  tmqCqTestSetSyncCallbackDelayMs(300);
  int32_t callbacksBefore = tmqCqTestSyncCallbackCount();
  EXPECT_EQ(tmqCqTestExecuteWindow(consumer, "1.cq_query_lifecycle_topic", eventTs, eventTs + 1, 4), nullptr);
  taosMsleep(400);
  EXPECT_GT(tmqCqTestSyncCallbackCount(), callbacksBefore);
  EXPECT_EQ(tmqCqTestRequestCount(consumer), requestCount);
  tmqCqTestSetSyncCallbackDelayMs(0);

  tmqCqTestSetSyncWaitMs(5000);
  tmqCqTestSetSyncCallbackDelayMs(1000);
  TAOS_RES *cancelled = nullptr;
  std::thread cancelThread([&]() {
    cancelled = tmqCqTestExecuteWindow(consumer, "1.cq_query_lifecycle_topic", eventTs, eventTs + 1, 5);
  });
  taosMsleep(100);
  tmqCqTestSetClosing(consumer, 1);
  cancelThread.join();
  EXPECT_EQ(cancelled, nullptr);
  taosMsleep(1100);
  EXPECT_EQ(tmqCqTestRequestCount(consumer), requestCount);
  tmqCqTestSetClosing(consumer, 0);
  tmqCqTestSetSyncCallbackDelayMs(0);
  tmqCqTestSetSyncWaitMs(30000);

  EXPECT_EQ(tmq_unsubscribe(consumer), TSDB_CODE_SUCCESS);
  EXPECT_EQ(tmq_consumer_close(consumer), TSDB_CODE_SUCCESS);
}

TEST_F(CqTopicClientTest, SeekTopicSqlPersistsAndAppliesOnReinitialization) {
  ASSERT_TRUE(sql("CREATE DATABASE cq_seek_sql VGROUPS 1 WAL_LEVEL 0 WAL_RETENTION_PERIOD 0"));
  ASSERT_TRUE(sql("CREATE TABLE cq_seek_sql.events(ts TIMESTAMP, value INT)"));
  ASSERT_TRUE(sql("CREATE TOPIC cq_seek_sql_topic OPTIONS(type('cq'),start(1),interval(1s),delay(0)) "
                  "AS SELECT ts,value FROM cq_seek_sql.events WHERE ts>=_cqstart AND ts<_cqend"));

  tmq_conf_t *conf = tmq_conf_new();
  ASSERT_NE(conf, nullptr);
  ASSERT_EQ(tmq_conf_set(conf, "group.id", "cq_seek_sql_group"), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tmq_conf_set(conf, "client.id", "cq_seek_sql_client"), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tmq_conf_set(conf, "td.connect.ip", "localhost"), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tmq_conf_set(conf, "td.connect.port", "9138"), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tmq_conf_set(conf, "td.connect.user", "root"), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tmq_conf_set(conf, "td.connect.pass", "taosdata"), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tmq_conf_set(conf, "enable.auto.commit", "false"), TSDB_CODE_SUCCESS);
  char error[256] = {0};
  tmq_t *consumer = tmq_consumer_new(conf, error, sizeof(error));
  tmq_conf_destroy(conf);
  ASSERT_NE(consumer, nullptr) << error;

  tmq_list_t *topics = tmq_list_new();
  ASSERT_NE(topics, nullptr);
  ASSERT_EQ(tmq_list_append(topics, "cq_seek_sql_topic"), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tmq_subscribe(consumer, topics), TSDB_CODE_SUCCESS);

  constexpr int64_t target = 1640966405000;
  EXPECT_EQ(tmq_position(consumer, "cq_seek_sql_topic", 0), 1);
  TAOS_RES *seekResult = taos_query(connection, "SEEK TOPIC cq_seek_sql_topic OFFSET 1640966405000");
  ASSERT_NE(seekResult, nullptr) << taos_errstr(nullptr);
  EXPECT_EQ(taos_errno(seekResult), TSDB_CODE_SUCCESS);
  ASSERT_NE(((SRequestObj *)seekResult)->pQuery, nullptr);
  EXPECT_EQ(nodeType(((SRequestObj *)seekResult)->pQuery->pRoot), QUERY_NODE_SEEK_TOPIC_STMT);
  EXPECT_EQ(((SRequestObj *)seekResult)->pQuery->execMode, QUERY_EXEC_MODE_RPC);
  EXPECT_EQ(((SRequestObj *)seekResult)->type, TDMT_MND_CQ_SEEK_TOPIC);
  taos_free_result(seekResult);

  ASSERT_TRUE(sql("SET TIMEZONE 'Asia/Shanghai'"));
  ASSERT_TRUE(sql("SEEK TOPIC cq_seek_sql_topic OFFSET '2022-01-01 00:00:05'"));
  const char *invalidSeeks[] = {
      "SEEK TOPIC cq_seek_sql_topic OFFSET 0",
      "SEEK TOPIC cq_seek_sql_topic OFFSET -1",
      "SEEK TOPIC cq_seek_sql_topic OFFSET 1.5",
      "SEEK TOPIC cq_seek_sql_topic OFFSET 'invalid-time'",
      "SEEK TOPIC cq_seek_sql_topic OFFSET '1970-01-01T00:00:00+00:00'",
      "SEEK TOPIC cq_seek_sql_topic OFFSET 9223372036854775808",
  };
  for (const char *statement : invalidSeeks) {
    TAOS_RES *invalid = taos_query(connection, statement);
    EXPECT_NE(taos_errno(invalid), TSDB_CODE_SUCCESS) << statement;
    taos_free_result(invalid);
  }
  EXPECT_EQ(tmq_position(consumer, "cq_seek_sql_topic", 0), 1);
  EXPECT_EQ(tmq_committed(consumer, "cq_seek_sql_topic", 0), target);

  ASSERT_EQ(tmq_unsubscribe(consumer), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tmq_subscribe(consumer, topics), TSDB_CODE_SUCCESS);
  EXPECT_EQ(tmq_position(consumer, "cq_seek_sql_topic", 0), target);
  EXPECT_EQ(tmq_committed(consumer, "cq_seek_sql_topic", 0), target);
  ASSERT_EQ(tmq_consumer_close(consumer), TSDB_CODE_SUCCESS);
  tmq_list_destroy(topics);
}

TEST_F(CqTopicClientTest, WalDisabledTableVirtualTableAndViewSupportCqDefinitions) {
  ASSERT_TRUE(sql("CREATE DATABASE cq_wal_zero VGROUPS 1 WAL_LEVEL 0 WAL_RETENTION_PERIOD 0"));
  ASSERT_TRUE(sql("CREATE TABLE cq_wal_zero.source_table(ts TIMESTAMP, value INT)"));
  ASSERT_TRUE(sql("CREATE TOPIC cq_table OPTIONS(type('cq'),start(1),interval(1s),delay(0)) "
                  "AS SELECT ts,value FROM cq_wal_zero.source_table WHERE ts>=_cqstart AND ts<_cqend"));
  DefinitionOwner table;
  ASSERT_TRUE(definition("cq_table", &table));
  EXPECT_STREQ(table.value.definition.ownerDb, "1.cq_wal_zero");
  ASSERT_EQ(taosArrayGetSize(table.value.definition.sourceBindings), 1);
  const auto *source = static_cast<const SCqSourceBinding *>(taosArrayGet(table.value.definition.sourceBindings, 0));
  ASSERT_NE(source, nullptr);
  EXPECT_EQ(source->sourceKind, CQ_SOURCE_LOCAL_TABLE);
  EXPECT_NE(source->tableUid, 0);
  EXPECT_NE(source->dbUid, 0);
  ASSERT_TRUE(sql("ALTER DATABASE cq_wal_zero WAL_RETENTION_PERIOD 1"));
  ASSERT_TRUE(sql("ALTER DATABASE cq_wal_zero WAL_RETENTION_PERIOD 0"));
  ASSERT_TRUE(sql("CREATE TOPIC ordinary_wal_control AS SELECT ts,value FROM cq_wal_zero.source_table",
                  TSDB_CODE_MND_DB_RETENTION_PERIOD_ZERO));

  ASSERT_TRUE(sql("CREATE VTABLE cq_wal_zero.virtual_table(ts TIMESTAMP, value INT FROM cq_wal_zero.source_table.value)"));
  ASSERT_TRUE(sql("CREATE TOPIC cq_virtual OPTIONS(type('cq'),start(1),interval(1s),delay(0)) "
                  "AS SELECT * FROM cq_wal_zero.virtual_table WHERE ts>=_cqstart AND ts<_cqend"));
  DefinitionOwner virtualTable;
  ASSERT_TRUE(definition("cq_virtual", &virtualTable));
  EXPECT_GE(taosArrayGetSize(virtualTable.value.definition.sourceBindings), 1);
  ASSERT_TRUE(sql("CREATE VIEW cq_wal_zero.source_view AS SELECT ts,value FROM cq_wal_zero.source_table"));
  ASSERT_TRUE(sql("CREATE TOPIC cq_view OPTIONS(type('cq'),start(1),interval(1s),delay(0)) "
                  "AS SELECT * FROM cq_wal_zero.source_view WHERE ts>=_cqstart AND ts<_cqend"));
  DefinitionOwner view;
  ASSERT_TRUE(definition("cq_view", &view));
  EXPECT_GE(taosArrayGetSize(view.value.definition.sourceBindings), 2);
}

TEST_F(CqTopicClientTest, CrossDatabaseDependenciesPreserveBothSourceIdentities) {
  ASSERT_TRUE(sql("CREATE DATABASE cq_other VGROUPS 1 WAL_LEVEL 0 WAL_RETENTION_PERIOD 0"));
  ASSERT_TRUE(sql("CREATE TABLE cq_other.source_table(ts TIMESTAMP, value INT)"));
  ASSERT_TRUE(sql("CREATE TOPIC cq_cross OPTIONS(type('cq'),start(1),interval(1s),delay(0)) "
                  "AS SELECT ts,value FROM cq_wal_zero.source_table WHERE ts>=_cqstart AND ts<_cqend "
                  "UNION ALL SELECT ts,value FROM cq_other.source_table WHERE ts>=_cqstart AND ts<_cqend"));
  DefinitionOwner result;
  ASSERT_TRUE(definition("cq_cross", &result));
  EXPECT_EQ(taosArrayGetSize(result.value.definition.databaseDependencies), 2);
  ASSERT_EQ(taosArrayGetSize(result.value.definition.sourceBindings), 2);
  const auto *first = static_cast<const SCqSourceBinding *>(taosArrayGet(result.value.definition.sourceBindings, 0));
  const auto *second = static_cast<const SCqSourceBinding *>(taosArrayGet(result.value.definition.sourceBindings, 1));
  EXPECT_NE(first->dbUid, second->dbUid);
  EXPECT_NE(first->tableUid, second->tableUid);
  ASSERT_TRUE(sql("DROP DATABASE cq_other", TSDB_CODE_MND_TOPIC_MUST_BE_DELETED));
}

TEST_F(CqTopicClientTest, SavePublishedDefinitionsForIndependentRecovery) {
  const char *topics[] = {"cq_no_from", "cq_table", "cq_virtual", "cq_view", "cq_cross"};
  std::vector<uint8_t> bytes;
  for (const char *topic : topics) {
    DefinitionOwner result;
    std::vector<uint8_t> encoded;
    ASSERT_TRUE(definition(topic, &result, &encoded));
    uint32_t nameLength = strlen(topic) + 1;
    uint32_t length = encoded.size();
    const auto *nameSize = reinterpret_cast<const uint8_t *>(&nameLength);
    bytes.insert(bytes.end(), nameSize, nameSize + sizeof(nameLength));
    bytes.insert(bytes.end(), topic, topic + nameLength);
    const auto *size = reinterpret_cast<const uint8_t *>(&length);
    bytes.insert(bytes.end(), size, size + sizeof(length));
    bytes.insert(bytes.end(), encoded.begin(), encoded.end());
  }
  TdFilePtr file = taosOpenFile(TD_TMP_DIR_PATH "mnode_test_cq_topic_client/expected-definitions.bin",
                               TD_FILE_CREATE | TD_FILE_TRUNC | TD_FILE_WRITE);
  ASSERT_NE(file, nullptr);
  int64_t written = taosWriteFile(file, bytes.data(), bytes.size());
  int32_t synced = taosFsyncFile(file);
  int32_t closed = taosCloseFile(&file);
  EXPECT_EQ(written, bytes.size());
  EXPECT_EQ(synced, 0);
  EXPECT_EQ(closed, 0);
}

TEST_F(CqTopicClientTest, LegacySubscribeMessageRejectsCqBeforeCreatingConsumer) {
  SCMSubscribeReq request{};
  request.consumerId = 7173299187;
  request.sessionTimeoutMs = 10000;
  request.maxPollIntervalMs = 30000;
  tstrncpy(request.cgroup, "cq_legacy_reject", sizeof(request.cgroup));
  tstrncpy(request.clientId, "cq_legacy_test", sizeof(request.clientId));
  tstrncpy(request.user, "root", sizeof(request.user));
  tstrncpy(request.fqdn, "localhost", sizeof(request.fqdn));
  request.topicNames = taosArrayInit(1, sizeof(char *));
  ASSERT_NE(request.topicNames, nullptr);
  char *topic = taosStrdup("1.cq_no_from");
  ASSERT_NE(topic, nullptr);
  ASSERT_NE(taosArrayPush(request.topicNames, &topic), nullptr);
  int32_t length = tSerializeSCMSubscribeReq(nullptr, &request);
  void *payload = rpcMallocCont(length);
  ASSERT_NE(payload, nullptr);
  void *cursor = payload;
  EXPECT_EQ(tSerializeSCMSubscribeReq(&cursor, &request), length);
  taosArrayDestroyP(request.topicNames, nullptr);
  SRpcMsg *response = sendRequest(TDMT_MND_TMQ_SUBSCRIBE, payload, length);
  ASSERT_NE(response, nullptr);
  EXPECT_EQ(response->code, TSDB_CODE_TMQ_CQ_NOT_SUPPORTED) << tstrerror(response->code);
  rpcFreeCont(response->pCont);
  response->pCont = nullptr;
}

TEST_F(CqTopicClientTest, TopicGrantRevokeSeparatesSubscribeAndManagementDefinitions) {
  ASSERT_TRUE(sql("CREATE USER cq_topic_reader PASS 'CqTopicReader_123'"));
  ASSERT_TRUE(sql("GRANT SUBSCRIBE ON cq_no_from TO cq_topic_reader"));
  TestClient reader;
  ASSERT_TRUE(reader.Init("cq_topic_reader", "CqTopicReader_123"));
  DefinitionOwner subscribed;
  auto subscribeAllowed = definition("cq_no_from", &subscribed, nullptr, &reader,
                                      CQ_DEFINITION_FOR_SUBSCRIBE);
  DefinitionOwner management;
  auto managementDenied = definition("cq_no_from", &management, nullptr, &reader,
                                      CQ_DEFINITION_FOR_MANAGEMENT, TSDB_CODE_MND_NO_RIGHTS);
  EXPECT_TRUE(subscribeAllowed);
  EXPECT_TRUE(managementDenied);
  auto revoked = sql("REVOKE SUBSCRIBE ON cq_no_from FROM cq_topic_reader");
  DefinitionOwner afterRevoke;
  auto subscribeDenied = definition("cq_no_from", &afterRevoke, nullptr, &reader,
                                     CQ_DEFINITION_FOR_SUBSCRIBE, TSDB_CODE_MND_NO_RIGHTS);
  reader.Cleanup();
  EXPECT_TRUE(revoked);
  EXPECT_TRUE(subscribeDenied);
}

}
