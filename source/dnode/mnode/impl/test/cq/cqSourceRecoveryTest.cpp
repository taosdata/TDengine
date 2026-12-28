#include "sut.h"
#include "tcq.h"

namespace {

class CqSourceRecoveryTest : public ::testing::Test {
 protected:
  static void SetUpTestSuite() {
    osDefaultInit();
    tsServerPort = 9137;
    tstrncpy(tsLocalFqdn, "localhost", TSDB_FQDN_LEN);
    snprintf(tsLocalEp, TSDB_EP_LEN, "%s:%u", tsLocalFqdn, tsServerPort);
    tstrncpy(tsFirst, tsLocalEp, TSDB_EP_LEN);
    tstrncpy(tsDataDir, TD_TMP_DIR_PATH "mnode_test_cq_source", PATH_MAX);
    (void)snprintf(tsTempDir, PATH_MAX, "%s/tmp", tsDataDir);
    ASSERT_EQ(0, taosEnsurePrivateDir(tsTempDir));
    Testbase logging;
    logging.InitLog(TD_TMP_DIR_PATH "cq_source_recovery_log");
    ASSERT_TRUE(server.Start());
    ASSERT_TRUE(client.Init("root", "taosdata"));
    clientReady = true;
  }

  static void TearDownTestSuite() {
    if (clientReady) {
      client.Cleanup();
      clientReady = false;
    }
    server.Stop();
  }

  static TestServer server;
  static TestClient client;
  static bool       clientReady;
};

TestServer CqSourceRecoveryTest::server;
TestClient CqSourceRecoveryTest::client;
bool CqSourceRecoveryTest::clientReady = false;

TEST_F(CqSourceRecoveryTest, FreshProcessRecoversAllPublishedSourceIdentities) {
  TdFilePtr file = taosOpenFile(TD_TMP_DIR_PATH "mnode_test_cq_source/expected-identities.bin", TD_FILE_READ);
  ASSERT_NE(file, nullptr);
  int32_t recovered = 0;
  for (;;) {
    SGetExtSourceRsp expected{};
    int64_t read = taosReadFile(file, &expected, sizeof(expected));
    if (read == 0) break;
    if (read != sizeof(expected)) {
      ADD_FAILURE() << "Truncated source identity fixture";
      break;
    }
    SCqGetSourceBindingReq request{};
    request.protocolVersion = CQ_PROTOCOL_VERSION;
    tstrncpy(request.sourceName, expected.source_name, sizeof(request.sourceName));
    SRpcMsg message{};
    message.msgType = TDMT_MND_CQ_GET_SOURCE_BINDING;
    message.contLen = tSerializeSCqGetSourceBindingReq(nullptr, 0, &request);
    EXPECT_GT(message.contLen, 0);
    if (message.contLen <= 0) break;
    message.pCont = rpcMallocCont(message.contLen);
    EXPECT_NE(message.pCont, nullptr);
    if (message.pCont == nullptr) break;
    EXPECT_EQ(tSerializeSCqGetSourceBindingReq(message.pCont, message.contLen, &request), message.contLen);
    SRpcMsg *response = client.SendReq(&message);
    EXPECT_NE(response, nullptr);
    if (response == nullptr) break;
    EXPECT_EQ(response->code, 0) << tstrerror(response->code);
    if (response->code == 0) {
      SCqGetSourceBindingRsp actual{};
      int32_t decoded = tDeserializeSCqGetSourceBindingRsp(response->pCont, response->contLen, &actual);
      EXPECT_EQ(decoded, 0);
      if (decoded == 0) {
        EXPECT_EQ(actual.source.sourceInstanceId, expected.sourceInstanceId);
        EXPECT_EQ(actual.source.meta_version, expected.meta_version);
        EXPECT_EQ(actual.source.create_time, expected.create_time);
        EXPECT_STREQ(actual.source.host, expected.host);
        EXPECT_STREQ(actual.source.database, expected.database);
        ++recovered;
        uDebug("cq source recovery test, source:%s, instance:%" PRId64, request.sourceName,
               actual.source.sourceInstanceId);
      }
    }
    rpcFreeCont(response->pCont);
    response->pCont = nullptr;
  }
  EXPECT_EQ(taosCloseFile(&file), 0);
#ifdef CQ_TEST_SOURCE_CAPTURE
  EXPECT_EQ(recovered, 4);
#else
  EXPECT_EQ(recovered, 3);
#endif
}

}
