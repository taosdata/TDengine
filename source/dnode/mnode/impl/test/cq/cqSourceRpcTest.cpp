#include <cstring>
#include <atomic>
#include <memory>
#include <thread>
#include <vector>

#include "sut.h"
#include "tcq.h"
#ifdef CQ_TEST_SOURCE_CAPTURE
#include "mndExtSource.h"
#include "mndTrans.h"
#include "stub.h"

static std::atomic<SMnode *> sourceTestMnode{nullptr};

extern "C" int32_t mndInitExtSource(SMnode *mnode);
extern "C" bool extConnectorIsSourceTypeAvailable(EExtSourceType sourceType);

static bool sourceTestSourceAvailable(EExtSourceType sourceType) {
  (void)sourceType;
  return true;
}

static Stub sourceTestStub;
// cpp-stub patches the entry at run time, so the fixture works on every platform instead of
// depending on the Linux only --wrap link option.
static int32_t sourceTestCaptureMndInitExtSource(SMnode *mnode) {
  sourceTestStub.reset(mndInitExtSource);
  int32_t code = mndInitExtSource(mnode);
  sourceTestStub.set(mndInitExtSource, sourceTestCaptureMndInitExtSource);
  if (code == 0) sourceTestMnode.store(mnode);
  return code;
}
#endif

namespace {

struct SourceRpcResponse {
  int32_t code = TSDB_CODE_FAILED;
  std::vector<uint8_t> payload;
};

class CqSourceRpcTest : public ::testing::Test {
 protected:
  static void SetUpTestSuite() {
#ifdef CQ_TEST_SOURCE_CAPTURE
    sourceTestStub.set(mndInitExtSource, sourceTestCaptureMndInitExtSource);
    sourceTestStub.set(extConnectorIsSourceTypeAvailable, sourceTestSourceAvailable);
#endif
    server.RetainDataOnSuccess();
    server.Init(TD_TMP_DIR_PATH "mnode_test_cq_source", 9137);
  }
  static void TearDownTestSuite() { server.Cleanup(); }

  template <typename Request, typename Serializer>
  static SourceRpcResponse send(tmsg_t messageType, Request *request, Serializer serializer,
                                TestClient *client = nullptr, bool retryConflict = true) {
    SourceRpcResponse result;
    for (int32_t attempt = 0; attempt < 100; ++attempt) {
      int32_t length = serializer(nullptr, 0, request);
      if (length <= 0) {
        ADD_FAILURE() << "Request serialization failed: " << length;
        return result;
      }
      void *payload = rpcMallocCont(length);
      if (payload == nullptr) {
        ADD_FAILURE() << "Request allocation failed";
        return result;
      }
      if (serializer(payload, length, request) != length) {
        rpcFreeCont(payload);
        ADD_FAILURE() << "Request size changed during serialization";
        return result;
      }
      SRpcMsg message{};
      message.msgType = messageType;
      message.pCont = payload;
      message.contLen = length;
      SRpcMsg *response = client == nullptr ? server.SendReq(messageType, payload, length)
                                           : client->SendReq(&message);
      if (response == nullptr) {
        ADD_FAILURE() << "No RPC response";
        return result;
      }
      result.code = response->code;
      result.payload.clear();
      if (response->pCont != nullptr && response->contLen > 0) {
        auto *bytes = static_cast<uint8_t *>(response->pCont);
        result.payload.assign(bytes, bytes + response->contLen);
      }
      rpcFreeCont(response->pCont);
      response->pCont = nullptr;
      uDebug("cq source RPC test, message:%d, attempt:%d, code:0x%x", messageType, attempt, result.code);
      if (!retryConflict ||
          (result.code != TSDB_CODE_MND_TXN_SEQ_IN_CREATING && result.code != TSDB_CODE_MND_TRANS_CONFLICT)) {
        return result;
      }
      taosMsleep(50);
    }
    return result;
  }

  static SourceRpcResponse create(const char *name) {
    SCreateExtSourceReq request{};
    tstrncpy(request.source_name, name, sizeof(request.source_name));
    request.type = EXT_SOURCE_MYSQL;
    tstrncpy(request.host, "127.0.0.1", sizeof(request.host));
    request.port = 3306;
    tstrncpy(request.user, "cq_fixture", sizeof(request.user));
    tstrncpy(request.password, "cq_fixture_password", sizeof(request.password));
    tstrncpy(request.database, "cq_fixture_db", sizeof(request.database));
    tstrncpy(request.options, "{}", sizeof(request.options));
    return send(TDMT_MND_CREATE_EXT_SOURCE, &request, tSerializeSCreateExtSourceReq);
  }

  static ::testing::AssertionResult get(const char *name, SGetExtSourceRsp *source) {
    SGetExtSourceReq request{};
    tstrncpy(request.source_name, name, sizeof(request.source_name));
    auto response = send(TDMT_MND_GET_EXT_SOURCE, &request, tSerializeSGetExtSourceReq);
    if (response.code != 0) return ::testing::AssertionFailure() << tstrerror(response.code);
    int32_t code = tDeserializeSGetExtSourceRsp(response.payload.data(), response.payload.size(), source);
    if (code != 0) return ::testing::AssertionFailure() << tstrerror(code);
    return ::testing::AssertionSuccess();
  }

  static SourceRpcResponse bind(const char *name, TestClient *client = nullptr) {
    SCqGetSourceBindingReq request{};
    request.protocolVersion = CQ_PROTOCOL_VERSION;
    tstrncpy(request.sourceName, name, sizeof(request.sourceName));
    return send(TDMT_MND_CQ_GET_SOURCE_BINDING, &request, tSerializeSCqGetSourceBindingReq, client);
  }

  static ::testing::AssertionResult binding(const char *name, SCqGetSourceBindingRsp *binding,
                                           TestClient *client = nullptr) {
    auto response = bind(name, client);
    if (response.code != 0) return ::testing::AssertionFailure() << tstrerror(response.code);
    int32_t code = tDeserializeSCqGetSourceBindingRsp(response.payload.data(), response.payload.size(), binding);
    if (code != 0) return ::testing::AssertionFailure() << tstrerror(code);
    return ::testing::AssertionSuccess();
  }

  static Testbase server;
};

Testbase CqSourceRpcTest::server;

TEST_F(CqSourceRpcTest, DedicatedBindingRouteRejectsMissingSource) {
  auto response = bind("cq_missing_source");
  EXPECT_EQ(response.code, TSDB_CODE_EXT_SOURCE_NOT_FOUND) << tstrerror(response.code);
  EXPECT_TRUE(response.payload.empty());
}

TEST_F(CqSourceRpcTest, PersistentIdentitySurvivesAlterRefreshAndChangesAfterRecreation) {
  const char *name = "cq_source_lifecycle";
  auto created = create(name);
  ASSERT_EQ(created.code, 0) << tstrerror(created.code);

  SGetExtSourceRsp original{};
  ASSERT_TRUE(get(name, &original));
  ASSERT_NE(original.sourceInstanceId, 0);
  EXPECT_EQ(original.meta_version, 1);

  SCqGetSourceBindingRsp first{};
  ASSERT_TRUE(binding(name, &first));
  EXPECT_EQ(first.protocolVersion, CQ_PROTOCOL_VERSION);
  EXPECT_EQ(first.source.sourceInstanceId, original.sourceInstanceId);
  EXPECT_STREQ(first.source.database, "cq_fixture_db");
  EXPECT_STREQ(first.source.host, "127.0.0.1");

  SAlterExtSourceReq alter{};
  tstrncpy(alter.source_name, name, sizeof(alter.source_name));
  alter.alterMask = EXT_SOURCE_ALTER_HOST | EXT_SOURCE_ALTER_DATABASE;
  tstrncpy(alter.host, "localhost", sizeof(alter.host));
  tstrncpy(alter.database, "cq_fixture_altered", sizeof(alter.database));
  auto altered = send(TDMT_MND_ALTER_EXT_SOURCE, &alter, tSerializeSAlterExtSourceReq);
  ASSERT_EQ(altered.code, 0) << tstrerror(altered.code);

  SCqGetSourceBindingRsp current{};
  ASSERT_TRUE(binding(name, &current));
  EXPECT_EQ(current.source.sourceInstanceId, original.sourceInstanceId);
  EXPECT_EQ(current.source.meta_version, original.meta_version + 1);
  EXPECT_STREQ(current.source.host, "localhost");
  EXPECT_STREQ(current.source.database, "cq_fixture_altered");

  SRefreshExtSourceReq refresh{};
  tstrncpy(refresh.source_name, name, sizeof(refresh.source_name));
  auto refreshed = send(TDMT_MND_REFRESH_EXT_SOURCE, &refresh, tSerializeSRefreshExtSourceReq);
  ASSERT_EQ(refreshed.code, 0) << tstrerror(refreshed.code);
  ASSERT_TRUE(binding(name, &current));
  EXPECT_EQ(current.source.sourceInstanceId, original.sourceInstanceId);
  EXPECT_EQ(current.source.meta_version, original.meta_version + 2);

  SGetExtSourceRsp restored{};
  ASSERT_TRUE(get(name, &restored));
  EXPECT_EQ(restored.sourceInstanceId, original.sourceInstanceId);
  EXPECT_EQ(restored.meta_version, current.source.meta_version);
  EXPECT_STREQ(restored.host, "localhost");
  EXPECT_STREQ(restored.database, "cq_fixture_altered");
  ASSERT_TRUE(binding(name, &current));
  EXPECT_EQ(current.source.sourceInstanceId, original.sourceInstanceId);

  SDropExtSourceReq drop{};
  tstrncpy(drop.source_name, name, sizeof(drop.source_name));
  auto dropped = send(TDMT_MND_DROP_EXT_SOURCE, &drop, tSerializeSDropExtSourceReq);
  ASSERT_EQ(dropped.code, 0) << tstrerror(dropped.code);
  EXPECT_EQ(bind(name).code, TSDB_CODE_EXT_SOURCE_NOT_FOUND);
  auto recreated = create(name);
  ASSERT_EQ(recreated.code, 0) << tstrerror(recreated.code);
  ASSERT_TRUE(binding(name, &current));
  EXPECT_NE(current.source.sourceInstanceId, 0);
  EXPECT_NE(current.source.sourceInstanceId, original.sourceInstanceId);
  EXPECT_EQ(current.source.meta_version, 1);
}

TEST_F(CqSourceRpcTest, BindingAndOrdinaryGetDoNotChangeExistingIdentityOrDefinition) {
  const char *name = "cq_source_read_only";
  auto created = create(name);
  ASSERT_EQ(created.code, 0) << tstrerror(created.code);
  SGetExtSourceRsp before{};
  ASSERT_TRUE(get(name, &before));
  ASSERT_NE(before.sourceInstanceId, 0);
  for (int32_t attempt = 0; attempt < 3; ++attempt) {
    SCqGetSourceBindingRsp current{};
    ASSERT_TRUE(binding(name, &current));
    EXPECT_EQ(current.source.sourceInstanceId, before.sourceInstanceId);
    EXPECT_EQ(current.source.meta_version, before.meta_version);
    SGetExtSourceRsp ordinary{};
    ASSERT_TRUE(get(name, &ordinary));
    EXPECT_EQ(ordinary.sourceInstanceId, before.sourceInstanceId);
    EXPECT_EQ(ordinary.meta_version, before.meta_version);
    EXPECT_EQ(ordinary.create_time, before.create_time);
  }
}

TEST_F(CqSourceRpcTest, EnabledReaderDoesNotNeedTopicCreationPrivilege) {
  const char *name = "cq_source_reader";
  auto created = create(name);
  ASSERT_EQ(created.code, 0) << tstrerror(created.code);
  SCreateUserReq user{};
  user.enable = 1;
  tstrncpy(user.user, "cq_reader", sizeof(user.user));
  tstrncpy(user.pass, "CqReader_123", sizeof(user.pass));
  user.passLen = strlen(user.pass);
  user.isComplexPass = 1;
  user.isSimplePass = 1;
  auto userCreated = send(TDMT_MND_CREATE_USER, &user, tSerializeSCreateUserReq);
  ASSERT_EQ(userCreated.code, 0) << tstrerror(userCreated.code);

  TestClient reader;
  ASSERT_TRUE(reader.Init(user.user, user.pass));
  SCqGetSourceBindingRsp result{};
  auto bound = binding(name, &result, &reader);
  reader.Cleanup();
  ASSERT_TRUE(bound);
  EXPECT_NE(result.source.sourceInstanceId, 0);
  EXPECT_STREQ(result.source.source_name, name);
}

#ifdef CQ_TEST_SOURCE_CAPTURE
TEST_F(CqSourceRpcTest, ActiveGlobalTransactionBlocksSourceAndViewWriteEntrypoints) {
  SMnode *mnode = sourceTestMnode.load();
  ASSERT_NE(mnode, nullptr);
  const char *name = "cq_source_conflict";
  ASSERT_EQ(create(name).code, 0);
  SGetExtSourceRsp before{};
  ASSERT_TRUE(get(name, &before));
  auto *transaction = mndTransCreate(mnode, TRN_POLICY_ROLLBACK, TRN_CONFLICT_GLOBAL, nullptr, "cq-test-hold");
  ASSERT_NE(transaction, nullptr);
  transaction->stage = TRN_STAGE_FINISH;
  auto cleanup = [mnode](STrans *held) {
    SSdbRaw *raw = mndTransEncode(held);
    if (raw != nullptr) {
      EXPECT_EQ(sdbSetRawStatus(raw, SDB_STATUS_DROPPED), 0);
      taosThreadMutexLock(&mnode->pSdb->filelock);
      EXPECT_EQ(sdbWriteWithoutFree(mnode->pSdb, raw), 0);
      taosThreadMutexUnlock(&mnode->pSdb->filelock);
      sdbFreeRaw(raw);
    }
    mndTransDrop(held);
  };
  std::unique_ptr<STrans, decltype(cleanup)> held(transaction, cleanup);
  SSdbRaw *raw = mndTransEncode(transaction);
  ASSERT_NE(raw, nullptr);
  ASSERT_EQ(sdbSetRawStatus(raw, SDB_STATUS_READY), 0);
  taosThreadMutexLock(&mnode->pSdb->filelock);
  int32_t inserted = sdbWriteWithoutFree(mnode->pSdb, raw);
  taosThreadMutexUnlock(&mnode->pSdb->filelock);
  sdbFreeRaw(raw);
  ASSERT_EQ(inserted, 0);

  SCreateExtSourceReq createRequest{};
  tstrncpy(createRequest.source_name, "cq_blocked_create", sizeof(createRequest.source_name));
  createRequest.type = EXT_SOURCE_MYSQL;
  auto createResponse = send(TDMT_MND_CREATE_EXT_SOURCE, &createRequest, tSerializeSCreateExtSourceReq,
                             nullptr, false);
  EXPECT_EQ(createResponse.code, TSDB_CODE_MND_TRANS_CONFLICT);
  SAlterExtSourceReq alter{};
  tstrncpy(alter.source_name, name, sizeof(alter.source_name));
  alter.alterMask = EXT_SOURCE_ALTER_HOST;
  tstrncpy(alter.host, "blocked-change", sizeof(alter.host));
  EXPECT_EQ(send(TDMT_MND_ALTER_EXT_SOURCE, &alter, tSerializeSAlterExtSourceReq, nullptr, false).code,
            TSDB_CODE_MND_TRANS_CONFLICT);
  SRefreshExtSourceReq refresh{};
  tstrncpy(refresh.source_name, name, sizeof(refresh.source_name));
  EXPECT_EQ(send(TDMT_MND_REFRESH_EXT_SOURCE, &refresh, tSerializeSRefreshExtSourceReq, nullptr, false).code,
            TSDB_CODE_MND_TRANS_CONFLICT);
  SDropExtSourceReq drop{};
  tstrncpy(drop.source_name, name, sizeof(drop.source_name));
  EXPECT_EQ(send(TDMT_MND_DROP_EXT_SOURCE, &drop, tSerializeSDropExtSourceReq, nullptr, false).code,
            TSDB_CODE_MND_TRANS_CONFLICT);
  SCqGetSourceBindingReq bindRequest{};
  bindRequest.protocolVersion = CQ_PROTOCOL_VERSION;
  tstrncpy(bindRequest.sourceName, name, sizeof(bindRequest.sourceName));
  EXPECT_EQ(send(TDMT_MND_CQ_GET_SOURCE_BINDING, &bindRequest, tSerializeSCqGetSourceBindingReq,
                 nullptr, false).code, TSDB_CODE_MND_TRANS_CONFLICT);

  SCMCreateViewReq viewCreate{};
  tstrncpy(viewCreate.fullname, "1.cq_conflict.view", sizeof(viewCreate.fullname));
  tstrncpy(viewCreate.name, "view", sizeof(viewCreate.name));
  tstrncpy(viewCreate.dbFName, "1.cq_conflict", sizeof(viewCreate.dbFName));
  viewCreate.sql = const_cast<char *>("create view cq_conflict.view as select 1");
  viewCreate.querySql = const_cast<char *>("select 1");
  EXPECT_EQ(send(TDMT_MND_CREATE_VIEW, &viewCreate, tSerializeSCMCreateViewReq, nullptr, false).code,
            TSDB_CODE_MND_TRANS_CONFLICT);
  SCMDropViewReq viewDrop{};
  tstrncpy(viewDrop.fullname, viewCreate.fullname, sizeof(viewDrop.fullname));
  tstrncpy(viewDrop.name, viewCreate.name, sizeof(viewDrop.name));
  tstrncpy(viewDrop.dbFName, viewCreate.dbFName, sizeof(viewDrop.dbFName));
  viewDrop.sql = const_cast<char *>("drop view cq_conflict.view");
  EXPECT_EQ(send(TDMT_MND_DROP_VIEW, &viewDrop, tSerializeSCMDropViewReq, nullptr, false).code,
            TSDB_CODE_MND_TRANS_CONFLICT);
  SGetExtSourceRsp unchanged{};
  ASSERT_TRUE(get(name, &unchanged));
  EXPECT_EQ(unchanged.sourceInstanceId, before.sourceInstanceId);
  EXPECT_EQ(unchanged.meta_version, before.meta_version);
  EXPECT_STREQ(unchanged.host, before.host);
  held.reset();
  ASSERT_EQ(send(TDMT_MND_ALTER_EXT_SOURCE, &alter, tSerializeSAlterExtSourceReq).code, 0);
  SCqGetSourceBindingRsp after{};
  ASSERT_TRUE(binding(name, &after));
  EXPECT_EQ(after.source.sourceInstanceId, before.sourceInstanceId);
  EXPECT_STREQ(after.source.host, "blocked-change");
}

TEST_F(CqSourceRpcTest, LegacySourceMigratesOnlyThroughBindingAndKeepsPublishedIdentity) {
  SMnode *mnode = sourceTestMnode.load();
  ASSERT_NE(mnode, nullptr);
  const char *name = "cq_legacy_source";
  std::vector<uint8_t> bytes;
  auto append = [&bytes](const void *value, size_t size) {
    const auto *start = static_cast<const uint8_t *>(value);
    bytes.insert(bytes.end(), start, start + size);
  };
  auto appendString = [&bytes](const char *value, size_t size) {
    size_t start = bytes.size();
    bytes.resize(start + size, 0);
    memcpy(bytes.data() + start, value, strlen(value));
  };
  int8_t sourceType = EXT_SOURCE_MYSQL;
  int32_t port = 3306;
  int64_t created = 1000;
  int64_t updated = 2000;
  int64_t version = 7;
  appendString(name, TSDB_EXT_SOURCE_NAME_LEN);
  append(&sourceType, sizeof(sourceType));
  appendString("127.0.0.1", TSDB_EXT_SOURCE_HOST_LEN);
  append(&port, sizeof(port));
  appendString("legacy_user", TSDB_EXT_SOURCE_USER_LEN);
  appendString("", TSDB_EXT_SOURCE_ENC_PASSWORD_LEN);
  appendString("legacy_database", TSDB_EXT_SOURCE_DATABASE_LEN);
  appendString("", TSDB_EXT_SOURCE_SCHEMA_LEN);
  appendString("{}", TSDB_EXT_SOURCE_OPTIONS_LEN);
  append(&created, sizeof(created));
  append(&updated, sizeof(updated));
  append(&version, sizeof(version));
  bytes.resize(bytes.size() + 64, 0);

  SSdbRaw *legacy = sdbAllocRaw(SDB_EXT_SOURCE, 1, bytes.size());
  ASSERT_NE(legacy, nullptr);
  ASSERT_EQ(sdbSetRawBinary(legacy, 0, reinterpret_cast<const char *>(bytes.data()), bytes.size()), 0);
  ASSERT_EQ(sdbSetRawStatus(legacy, SDB_STATUS_READY), 0);
  taosThreadMutexLock(&mnode->pSdb->filelock);
  int32_t installed = sdbWriteWithoutFree(mnode->pSdb, legacy);
  taosThreadMutexUnlock(&mnode->pSdb->filelock);
  sdbFreeRaw(legacy);
  ASSERT_EQ(installed, 0);

  SGetExtSourceRsp ordinary{};
  ASSERT_TRUE(get(name, &ordinary));
  EXPECT_EQ(ordinary.sourceInstanceId, 0);
  EXPECT_EQ(ordinary.meta_version, version);
  ASSERT_TRUE(get(name, &ordinary));
  EXPECT_EQ(ordinary.sourceInstanceId, 0);

  SCreateUserReq disabled{};
  tstrncpy(disabled.user, "cq_disabled", sizeof(disabled.user));
  tstrncpy(disabled.pass, "CqDisabled_123", sizeof(disabled.pass));
  disabled.passLen = strlen(disabled.pass);
  disabled.isComplexPass = 1;
  disabled.isSimplePass = 1;
  auto disabledCreated = send(TDMT_MND_CREATE_USER, &disabled, tSerializeSCreateUserReq);
  ASSERT_EQ(disabledCreated.code, 0) << tstrerror(disabledCreated.code);
  TestClient disabledClient;
  ASSERT_TRUE(disabledClient.Init(disabled.user, disabled.pass));
  auto denied = bind(name, &disabledClient);
  disabledClient.Cleanup();
  EXPECT_EQ(denied.code, TSDB_CODE_MND_USER_DISABLED) << tstrerror(denied.code);
  ASSERT_TRUE(get(name, &ordinary));
  EXPECT_EQ(ordinary.sourceInstanceId, 0);

  TestClient firstClient;
  TestClient secondClient;
  ASSERT_TRUE(firstClient.Init("root", "taosdata"));
  ASSERT_TRUE(secondClient.Init("root", "taosdata"));
  SourceRpcResponse firstResponse;
  SourceRpcResponse secondResponse;
  std::thread firstBinding([&] { firstResponse = bind(name, &firstClient); });
  std::thread secondBinding([&] { secondResponse = bind(name, &secondClient); });
  firstBinding.join();
  secondBinding.join();
  firstClient.Cleanup();
  secondClient.Cleanup();
  ASSERT_EQ(firstResponse.code, 0) << tstrerror(firstResponse.code);
  ASSERT_EQ(secondResponse.code, 0) << tstrerror(secondResponse.code);
  SCqGetSourceBindingRsp migrated{};
  ASSERT_EQ(tDeserializeSCqGetSourceBindingRsp(firstResponse.payload.data(), firstResponse.payload.size(),
                                              &migrated), 0);
  SCqGetSourceBindingRsp concurrent{};
  ASSERT_EQ(tDeserializeSCqGetSourceBindingRsp(secondResponse.payload.data(), secondResponse.payload.size(),
                                              &concurrent), 0);
  EXPECT_EQ(concurrent.source.sourceInstanceId, migrated.source.sourceInstanceId);
  ASSERT_NE(migrated.source.sourceInstanceId, 0);
  EXPECT_STREQ(migrated.source.database, "legacy_database");
  EXPECT_EQ(migrated.source.create_time, created);
  SCqGetSourceBindingRsp repeated{};
  ASSERT_TRUE(binding(name, &repeated));
  EXPECT_EQ(repeated.source.sourceInstanceId, migrated.source.sourceInstanceId);
  ASSERT_TRUE(get(name, &ordinary));
  EXPECT_EQ(ordinary.sourceInstanceId, migrated.source.sourceInstanceId);

  ASSERT_TRUE(binding(name, &repeated));
  EXPECT_EQ(repeated.source.sourceInstanceId, migrated.source.sourceInstanceId);
  EXPECT_STREQ(repeated.source.database, "legacy_database");
  EXPECT_EQ(repeated.source.create_time, created);
}
#endif

TEST_F(CqSourceRpcTest, SavePublishedIdentitiesForIndependentRecoveryProcess) {
  const char *names[] = {"cq_source_lifecycle", "cq_source_read_only", "cq_source_reader"
#ifdef CQ_TEST_SOURCE_CAPTURE
                       , "cq_legacy_source"
#endif
  };
  std::vector<SGetExtSourceRsp> expected;
  for (const char *name : names) {
    SGetExtSourceRsp source{};
    ASSERT_TRUE(get(name, &source));
    ASSERT_NE(source.sourceInstanceId, 0);
    memset(source.password, 0, sizeof(source.password));
    expected.push_back(source);
  }
  TdFilePtr file = taosOpenFile(TD_TMP_DIR_PATH "mnode_test_cq_source/expected-identities.bin",
                               TD_FILE_CREATE | TD_FILE_TRUNC | TD_FILE_WRITE);
  ASSERT_NE(file, nullptr);
  int64_t size = expected.size() * sizeof(SGetExtSourceRsp);
  int64_t written = taosWriteFile(file, expected.data(), size);
  int32_t synced = taosFsyncFile(file);
  int32_t closed = taosCloseFile(&file);
  ASSERT_EQ(written, size);
  ASSERT_EQ(synced, 0);
  ASSERT_EQ(closed, 0);
}

}
