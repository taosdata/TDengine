#include "sut.h"
#include "stub.h"
#include "tcq.h"
#include "mndCq.h"
#include "mndDb.h"
#include "mndStream.h"
#include "mndTopic.h"
#include "mndVgroup.h"
#include "sdb.h"
#include <atomic>
#include <string>

#ifdef CQ_TEST_TOPIC_CAPTURE
static std::atomic<SMnode *> topicTestMnode{nullptr};
extern "C" int32_t mndInitCq(SMnode *mnode);
extern "C" bool extConnectorIsSourceTypeAvailable(EExtSourceType sourceType);

static Stub   topicTestStub;
static bool   topicTestSourceAvailable(EExtSourceType sourceType) {
  (void)sourceType;
  return true;
}

struct CqLocalTableMetaStub {
  int64_t dbUid;
  int64_t tableUid;
  int64_t suid;
  int8_t  tableType;
  int32_t transportCode;
  int32_t calls;
};

static int cqLocalTableDummyVgroups;
// cpp-stub patches the entry at run time, so the fixture works on every platform instead of
// depending on the Linux only --wrap link option.
static int32_t topicTestCaptureMndInit(SMnode *mnode) {
  topicTestStub.reset(mndInitCq);
  int32_t code = mndInitCq(mnode);
  topicTestStub.set(mndInitCq, topicTestCaptureMndInit);
  if (code == 0) topicTestMnode.store(mnode);
  return code;
}
#endif

class CqTopicTest : public testing::Test {
 protected:
  static Testbase server;
  static void SetUpTestSuite() {
#ifdef CQ_TEST_TOPIC_CAPTURE
    topicTestStub.set(mndInitCq, topicTestCaptureMndInit);
    topicTestStub.set(extConnectorIsSourceTypeAvailable, topicTestSourceAvailable);
#endif
    server.Init(TD_TMP_DIR_PATH "mnode_test_cq_topic", 9140);
  }
  static void TearDownTestSuite() { server.Cleanup(); }

  static SCqCreateReq requestFor(const char *name, const char *query = "SELECT 1") {
    SCqCreateReq request{};
    request.protocolVersion = CQ_PROTOCOL_VERSION;
    tstrncpy(request.topic, name, sizeof(request.topic));
    cqInitDefinition(&request.definition);
    request.definition.precision = TSDB_TIME_PRECISION_MILLI;
    request.definition.start = 1;
    request.definition.intervalValue = 1;
    request.definition.intervalUnit = 's';
    tstrncpy(request.definition.timezoneName, "UTC", sizeof(request.definition.timezoneName));
    tstrncpy(request.definition.charset, "UTF-8", sizeof(request.definition.charset));
    request.definition.querySql = const_cast<char *>(query);
    request.auditSql = const_cast<char *>("CREATE TOPIC cq OPTIONS(type('cq'),start(1),interval(1s),delay(0)) AS SELECT 1");
    return request;
  }

  static int32_t resultCode(SRpcMsg *response) {
    if (response == nullptr) return TSDB_CODE_FAILED;
    int32_t code = response->code;
    rpcFreeCont(response->pCont);
    response->pCont = nullptr;
    return code;
  }

#ifdef TD_ENTERPRISE
  static void checkExternalNamespace(const char *sourceName, EExtSourceType type, const char *suffix,
                                     const char *database, const char *schema, int32_t expected = 0) {
    SCOPED_TRACE(sourceName);
    SCreateExtSourceReq source{};
    tstrncpy(source.source_name, sourceName, sizeof(source.source_name));
    source.type = type;
    tstrncpy(source.host, "127.0.0.1", sizeof(source.host));
    source.port = 3306;
    tstrncpy(source.user, "cq_fixture", sizeof(source.user));
    tstrncpy(source.password, "cq_fixture_password", sizeof(source.password));
    tstrncpy(source.database, "default_db", sizeof(source.database));
    if (type == EXT_SOURCE_POSTGRESQL || type == EXT_SOURCE_SQLSERVER || type == EXT_SOURCE_ORACLE) {
      tstrncpy(source.schema_name, "default_schema", sizeof(source.schema_name));
    }
    tstrncpy(source.options, "{}", sizeof(source.options));
    ASSERT_EQ(resultCode(send(TDMT_MND_CREATE_EXT_SOURCE, &source, tSerializeSCreateExtSourceReq)), 0);
    SCqGetSourceBindingReq lookup{};
    lookup.protocolVersion = CQ_PROTOCOL_VERSION;
    tstrncpy(lookup.sourceName, sourceName, sizeof(lookup.sourceName));
    auto *response = send(TDMT_MND_CQ_GET_SOURCE_BINDING, &lookup, tSerializeSCqGetSourceBindingReq);
    ASSERT_NE(response, nullptr);
    ASSERT_EQ(response->code, 0);
    SCqGetSourceBindingRsp bound{};
    ASSERT_EQ(tDeserializeSCqGetSourceBindingRsp(response->pCont, response->contLen, &bound), 0);
    ASSERT_EQ(resultCode(response), 0);

    std::string path = "`" + std::string(sourceName) + "`." + suffix;
    std::string query = "SELECT * FROM " + path;
    std::string topic = "1." + std::string(sourceName);
    auto request = requestFor(topic.c_str(), query.c_str());
    SCqSourceBinding binding{};
    binding.bindingId = 1;
    binding.sourceKind = CQ_SOURCE_EXTERNAL_TABLE;
    binding.sourceInstanceId = bound.source.sourceInstanceId;
    tstrncpy(binding.syntaxPath, "q/1", sizeof(binding.syntaxPath));
    tstrncpy(binding.originalName, path.c_str(), sizeof(binding.originalName));
    tstrncpy(binding.sourceName, sourceName, sizeof(binding.sourceName));
    tstrncpy(binding.database, database, sizeof(binding.database));
    tstrncpy(binding.schema, schema, sizeof(binding.schema));
    tstrncpy(binding.table, "metrics", sizeof(binding.table));
    request.definition.sourceBindings = taosArrayInit(1, sizeof(binding));
    ASSERT_NE(request.definition.sourceBindings, nullptr);
    ASSERT_NE(taosArrayPush(request.definition.sourceBindings, &binding), nullptr);
    EXPECT_EQ(resultCode(send(TDMT_MND_CQ_CREATE, &request, tSerializeSCqCreateReq)), expected);
    if (expected == 0) {
      auto *forged = static_cast<SCqSourceBinding *>(taosArrayGet(request.definition.sourceBindings, 0));
      tstrncpy(forged->database, "forged_db", sizeof(forged->database));
      tstrncpy(request.topic, (topic + "_db").c_str(), sizeof(request.topic));
      EXPECT_EQ(resultCode(send(TDMT_MND_CQ_CREATE, &request, tSerializeSCqCreateReq)), TSDB_CODE_TMQ_CQ_STALE_STATE);
      *forged = binding;
      tstrncpy(forged->schema, "forged_schema", sizeof(forged->schema));
      tstrncpy(request.topic, (topic + "_schema").c_str(), sizeof(request.topic));
      EXPECT_EQ(resultCode(send(TDMT_MND_CQ_CREATE, &request, tSerializeSCqCreateReq)), TSDB_CODE_TMQ_CQ_STALE_STATE);
    }
    taosArrayDestroy(request.definition.sourceBindings);
  }
#endif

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
};

Testbase CqTopicTest::server;

TEST_F(CqTopicTest, DedicatedCreatePersistsNoFromDefinition) {
  SCqCreateReq request{};
  request.protocolVersion = CQ_PROTOCOL_VERSION;
  tstrncpy(request.topic, "1.cq_raw_topic", sizeof(request.topic));
  cqInitDefinition(&request.definition);
  request.definition.precision = TSDB_TIME_PRECISION_MILLI;
  request.definition.start = 1;
  request.definition.intervalValue = 1;
  request.definition.intervalUnit = 's';
  tstrncpy(request.definition.timezoneName, "UTC", sizeof(request.definition.timezoneName));
  tstrncpy(request.definition.charset, "UTF-8", sizeof(request.definition.charset));
  request.definition.querySql = const_cast<char *>("SELECT 1");
  request.auditSql = const_cast<char *>("CREATE TOPIC cq_raw_topic OPTIONS(type('cq'),start(1),interval(1s),delay(0)) AS SELECT 1");
  auto *response = send(TDMT_MND_CQ_CREATE, &request, tSerializeSCqCreateReq);
  ASSERT_NE(response, nullptr);
  EXPECT_EQ(response->code, 0) << tstrerror(response->code);
  rpcFreeCont(response->pCont);
  response->pCont = nullptr;
}

TEST_F(CqTopicTest, DedicatedCapabilityReportsDefinitionAndPersistentCreateOnly) {
  SCqCapabilityReq request{};
  request.protocolVersion = CQ_PROTOCOL_VERSION;
  auto *response = send(TDMT_MND_CQ_CAPABILITY, &request, tSerializeSCqCapabilityReq);
  ASSERT_NE(response, nullptr);
  ASSERT_EQ(response->code, 0) << tstrerror(response->code);
  SCqCapabilityRsp result{};
  ASSERT_EQ(tDeserializeSCqCapabilityRsp(response->pCont, response->contLen, &result), 0);
  EXPECT_NE(result.capabilities & CQ_CAPABILITY_DEFINITION, 0);
  EXPECT_NE(result.capabilities & CQ_CAPABILITY_PERSISTENT_CREATE, 0);
  EXPECT_EQ(result.capabilities & CQ_CAPABILITY_RELIABLE_FETCH, 0);
  rpcFreeCont(response->pCont);
  response->pCont = nullptr;
}

TEST_F(CqTopicTest, CreateWithoutOptionalAuditSqlPreservesDefinition) {
  auto request = requestFor("1.cq_no_audit");
  request.auditSql = nullptr;
  ASSERT_EQ(resultCode(send(TDMT_MND_CQ_CREATE, &request, tSerializeSCqCreateReq)), 0);
  SCqGetDefinitionReq query{};
  query.protocolVersion = CQ_PROTOCOL_VERSION;
  query.purpose = CQ_DEFINITION_FOR_MANAGEMENT;
  tstrncpy(query.topic, request.topic, sizeof(query.topic));
  auto *response = send(TDMT_MND_CQ_GET_DEFINITION, &query, tSerializeSCqGetDefinitionReq);
  ASSERT_NE(response, nullptr);
  ASSERT_EQ(response->code, 0);
  SCqGetDefinitionRsp definition{};
  ASSERT_EQ(tDeserializeSCqGetDefinitionRsp(response->pCont, response->contLen, &definition), 0);
  EXPECT_STREQ(definition.definition.querySql, request.definition.querySql);
  EXPECT_NE(definition.instanceId, 0);
  tFreeSCqGetDefinitionRsp(&definition);
  EXPECT_EQ(resultCode(response), 0);
}

TEST_F(CqTopicTest, DedicatedDefinitionRouteRejectsMissingTopic) {
  SCqGetDefinitionReq request{};
  request.protocolVersion = CQ_PROTOCOL_VERSION;
  tstrncpy(request.topic, "1.cq_missing", sizeof(request.topic));
  request.purpose = CQ_DEFINITION_FOR_SUBSCRIBE;
  auto *response = send(TDMT_MND_CQ_GET_DEFINITION, &request, tSerializeSCqGetDefinitionReq);
  ASSERT_NE(response, nullptr);
  EXPECT_EQ(response->code, TSDB_CODE_MND_TOPIC_NOT_EXIST) << tstrerror(response->code);
  rpcFreeCont(response->pCont);
  response->pCont = nullptr;
}

TEST_F(CqTopicTest, CreateRejectsUnreportedSqlSource) {
  SCqCreateReq request{};
  request.protocolVersion = CQ_PROTOCOL_VERSION;
  tstrncpy(request.topic, "1.cq_forged_source", sizeof(request.topic));
  cqInitDefinition(&request.definition);
  request.definition.precision = TSDB_TIME_PRECISION_MILLI;
  request.definition.start = 1;
  request.definition.intervalValue = 1;
  request.definition.intervalUnit = 's';
  tstrncpy(request.definition.timezoneName, "UTC", sizeof(request.definition.timezoneName));
  tstrncpy(request.definition.charset, "UTF-8", sizeof(request.definition.charset));
  request.definition.querySql = const_cast<char *>("SELECT * FROM information_schema.ins_users");
  request.auditSql = const_cast<char *>("CREATE TOPIC cq_forged_source OPTIONS(type('cq'),start(1),interval(1s),delay(0)) AS SELECT * FROM information_schema.ins_users");
  auto *response = send(TDMT_MND_CQ_CREATE, &request, tSerializeSCqCreateReq);
  ASSERT_NE(response, nullptr);
  EXPECT_EQ(response->code, TSDB_CODE_TMQ_CQ_STALE_STATE) << tstrerror(response->code);
  rpcFreeCont(response->pCont);
  response->pCont = nullptr;
}

TEST_F(CqTopicTest, LongTopicNameUsesAccountPrivilegeDomain) {
  std::string name = "1.cq_" + std::string(180, 'a');
  auto request = requestFor(name.c_str());
  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_CREATE, &request, tSerializeSCqCreateReq)), 0);
  SMqTopicObj topic{};
  topic.subType = TOPIC_SUB_TYPE__CQ;
  topic.cqDefinition = &request.definition;
  tstrncpy(topic.name, name.c_str(), sizeof(topic.name));
  SCqTopicPrivilegeScope scope{};
  ASSERT_EQ(mndCqGetTopicPrivilegeScope(&topic, &scope), 0);
  EXPECT_STREQ(scope.database, "1.*");
  EXPECT_STREQ(scope.topic, name.c_str() + 2);
}

TEST_F(CqTopicTest, LegacyCreateCannotPublishCqType) {
  SCMCreateTopicReq request{};
  tstrncpy(request.name, "1.cq_legacy_forged", sizeof(request.name));
  request.subType = TOPIC_SUB_TYPE__CQ;
  request.sql = const_cast<char *>("SELECT 1");
  EXPECT_EQ(resultCode(send(TDMT_MND_TMQ_CREATE_TOPIC, &request, tSerializeSCMCreateTopicReq)),
            TSDB_CODE_TMQ_CQ_NOT_SUPPORTED);
}

TEST_F(CqTopicTest, DisabledUserCannotCreateOrReadDefinitions) {
  SCreateUserReq user{};
  tstrncpy(user.user, "cq_disabled_topic", sizeof(user.user));
  tstrncpy(user.pass, "CqDisabled_123", sizeof(user.pass));
  user.passLen = strlen(user.pass);
  user.isComplexPass = 1;
  user.isSimplePass = 1;
  ASSERT_EQ(resultCode(send(TDMT_MND_CREATE_USER, &user, tSerializeSCreateUserReq)), 0);
  TestClient client;
  ASSERT_TRUE(client.Init(user.user, user.pass));
  auto request = requestFor("1.cq_disabled_create");
  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_CREATE, &request, tSerializeSCqCreateReq, &client)), TSDB_CODE_MND_USER_DISABLED);
  SCqGetDefinitionReq query{};
  query.protocolVersion = CQ_PROTOCOL_VERSION;
  query.purpose = CQ_DEFINITION_FOR_SUBSCRIBE;
  tstrncpy(query.topic, "1.cq_raw_topic", sizeof(query.topic));
  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_GET_DEFINITION, &query, tSerializeSCqGetDefinitionReq, &client)),
            TSDB_CODE_MND_USER_DISABLED);
  client.Cleanup();
}

TEST_F(CqTopicTest, SystemTableBindingMustMatchQueryAndNeedsNoUserDatabase) {
  auto request = requestFor("1.cq_system", "SELECT * FROM information_schema.ins_users");
  SCqSourceBinding binding{};
  binding.bindingId = 1;
  binding.sourceKind = CQ_SOURCE_SYSTEM_TABLE;
  binding.tableType = TSDB_SYSTEM_TABLE;
  tstrncpy(binding.syntaxPath, "q/1", sizeof(binding.syntaxPath));
  tstrncpy(binding.originalName, "`information_schema`.`ins_users`", sizeof(binding.originalName));
  tstrncpy(binding.database, "1.information_schema", sizeof(binding.database));
  tstrncpy(binding.table, "ins_users", sizeof(binding.table));
  request.definition.sourceBindings = taosArrayInit(1, sizeof(binding));
  ASSERT_NE(request.definition.sourceBindings, nullptr);
  ASSERT_NE(taosArrayPush(request.definition.sourceBindings, &binding), nullptr);
  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_CREATE, &request, tSerializeSCqCreateReq)), 0);
  auto *forged = static_cast<SCqSourceBinding *>(taosArrayGet(request.definition.sourceBindings, 0));
  tstrncpy(forged->table, "ins_databases", sizeof(forged->table));
  tstrncpy(request.topic, "1.cq_system_forged", sizeof(request.topic));
  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_CREATE, &request, tSerializeSCqCreateReq)), TSDB_CODE_TMQ_CQ_STALE_STATE);
  taosArrayDestroy(request.definition.sourceBindings);
}

#ifdef CQ_TEST_TOPIC_CAPTURE
TEST_F(CqTopicTest, CqCreateForcesVersionedSnapshot) {
  auto request = requestFor("1.cq_versioned_snapshot");
  ASSERT_EQ(resultCode(send(TDMT_MND_CQ_CREATE, &request, tSerializeSCqCreateReq)), 0);
  SMnode *mnode = topicTestMnode.load();
  ASSERT_NE(mnode, nullptr);
  ASSERT_EQ(sdbWriteFile(mnode->pSdb, 0), 0);

  char path[PATH_MAX] = {0};
  snprintf(path, sizeof(path), "%s%ssdb.data", mnode->pSdb->currDir, TD_DIRSEP);
  TdFilePtr file = taosOpenFile(path, TD_FILE_READ);
  ASSERT_NE(file, nullptr);
  uint8_t buffer[SDB_FILE_MAX_HEADER_SIZE] = {0};
  int64_t length = taosReadFile(file, buffer, sizeof(buffer));
  ASSERT_GT(length, 0);
  ASSERT_EQ(taosCloseFile(&file), 0);
  SSdbFileHeader header{};
  ASSERT_EQ(sdbParseFileHeader(buffer, length, &header), 0);
  EXPECT_EQ(header.fileVersion, 2);
}

TEST_F(CqTopicTest, DropRevokesStateAndRejectsOldRowsBeforeAndAfterRecreation) {
  SMnode *mnode = topicTestMnode.load();
  ASSERT_NE(mnode, nullptr);
  auto request = requestFor("1.cq_revoke");
  ASSERT_EQ(resultCode(send(TDMT_MND_CQ_CREATE, &request, tSerializeSCqCreateReq)), 0);
  SMqTopicObj *topic = nullptr;
  SCqTopicState *state = nullptr;
  ASSERT_EQ(mndCqAcquirePair(mnode, request.topic, &topic, &state), 0);
  int64_t oldInstance = topic->instanceId;
  SSdbRaw *oldTopic = mndTopicActionEncode(topic);
  SSdbRaw *oldState = mndCqStateActionEncode(state);
  ASSERT_NE(oldTopic, nullptr);
  ASSERT_NE(oldState, nullptr);
  ASSERT_EQ(sdbSetRawStatus(oldTopic, SDB_STATUS_READY), 0);
  ASSERT_EQ(sdbSetRawStatus(oldState, SDB_STATUS_READY), 0);
  sdbRelease(mnode->pSdb, state);
  mndReleaseTopic(mnode, topic);
  SMDropTopicReq drop{};
  tstrncpy(drop.name, request.topic, sizeof(drop.name));
  ASSERT_EQ(resultCode(send(TDMT_MND_TMQ_DROP_TOPIC, &drop, tSerializeSMDropTopicReq)), 0);
  auto *tombstone = static_cast<SCqTopicState *>(sdbAcquire(mnode->pSdb, SDB_CQ_TOPIC_STATE, &oldInstance));
  ASSERT_NE(tombstone, nullptr);
  EXPECT_TRUE(tombstone->revoked);
  SSdbRaw *encoded = mndCqStateActionEncode(tombstone);
  ASSERT_NE(encoded, nullptr);
  SSdbRow *decoded = mndCqStateActionDecode(encoded);
  ASSERT_NE(decoded, nullptr);
  auto *restored = static_cast<SCqTopicState *>(sdbGetRowObj(decoded));
  EXPECT_TRUE(restored->revoked);
  mndCqDestroyState(restored);
  taosMemoryFree(decoded);
  sdbFreeRaw(encoded);
  sdbRelease(mnode->pSdb, tombstone);
  taosThreadMutexLock(&mnode->pSdb->filelock);
  EXPECT_EQ(sdbWriteWithoutFree(mnode->pSdb, oldState), TSDB_CODE_TMQ_CQ_STALE_STATE);
  EXPECT_EQ(sdbWriteWithoutFree(mnode->pSdb, oldTopic), TSDB_CODE_TMQ_CQ_STALE_STATE);
  taosThreadMutexUnlock(&mnode->pSdb->filelock);
  ASSERT_EQ(resultCode(send(TDMT_MND_CQ_CREATE, &request, tSerializeSCqCreateReq)), 0);
  taosThreadMutexLock(&mnode->pSdb->filelock);
  EXPECT_EQ(sdbWriteWithoutFree(mnode->pSdb, oldTopic), TSDB_CODE_TMQ_CQ_STALE_STATE);
  taosThreadMutexUnlock(&mnode->pSdb->filelock);
  ASSERT_EQ(mndCqAcquirePair(mnode, request.topic, &topic, &state), 0);
  EXPECT_NE(topic->instanceId, oldInstance);
  EXPECT_FALSE(state->revoked);
  sdbRelease(mnode->pSdb, state);
  mndReleaseTopic(mnode, topic);
  sdbFreeRaw(oldTopic);
  sdbFreeRaw(oldState);
}
#endif

TEST_F(CqTopicTest, StateVersionOneDecodesWithoutRevocation) {
  SSdbRaw *raw = sdbAllocRaw(SDB_CQ_TOPIC_STATE, 1, 256);
  ASSERT_NE(raw, nullptr);
  SEncoder encoder{};
  tEncoderInit(&encoder, reinterpret_cast<uint8_t *>(raw->pData), 256);
  ASSERT_EQ(tStartEncode(&encoder), 0);
  ASSERT_EQ(tEncodeI64(&encoder, 1234), 0);
  ASSERT_EQ(tEncodeCStr(&encoder, "1.cq_legacy_state"), 0);
  ASSERT_EQ(tEncodeI64(&encoder, 1234), 0);
  ASSERT_EQ(tEncodeI64(&encoder, 1), 0);
  ASSERT_EQ(tEncodeI64(&encoder, 1), 0);
  ASSERT_EQ(tEncodeI32(&encoder, 0), 0);
  tEndEncode(&encoder);
  ASSERT_EQ(sdbSetRawDataLen(raw, encoder.pos), 0);
  tEncoderClear(&encoder);
  SSdbRow *row = mndCqStateActionDecode(raw);
  ASSERT_NE(row, nullptr);
  auto *state = static_cast<SCqTopicState *>(sdbGetRowObj(row));
  EXPECT_EQ(state->instanceId, 1234);
  EXPECT_FALSE(state->revoked);
  mndCqDestroyState(state);
  taosMemoryFree(row);
  sdbFreeRaw(raw);
}

#ifdef TD_ENTERPRISE
TEST_F(CqTopicTest, RecreatedExternalSourceRejectsPreviouslyBoundIdentity) {
  const char *name = "cq_topic_source";
  SCreateExtSourceReq create{};
  tstrncpy(create.source_name, name, sizeof(create.source_name));
  create.type = EXT_SOURCE_MYSQL;
  tstrncpy(create.host, "127.0.0.1", sizeof(create.host));
  create.port = 3306;
  tstrncpy(create.user, "cq_fixture", sizeof(create.user));
  tstrncpy(create.password, "cq_fixture_password", sizeof(create.password));
  tstrncpy(create.database, "cq_fixture_db", sizeof(create.database));
  tstrncpy(create.options, "{}", sizeof(create.options));
  ASSERT_EQ(resultCode(send(TDMT_MND_CREATE_EXT_SOURCE, &create, tSerializeSCreateExtSourceReq)), 0);
  SCqGetSourceBindingReq bindingQuery{};
  bindingQuery.protocolVersion = CQ_PROTOCOL_VERSION;
  tstrncpy(bindingQuery.sourceName, name, sizeof(bindingQuery.sourceName));
  auto *response = send(TDMT_MND_CQ_GET_SOURCE_BINDING, &bindingQuery, tSerializeSCqGetSourceBindingReq);
  ASSERT_NE(response, nullptr);
  ASSERT_EQ(response->code, 0);
  SCqGetSourceBindingRsp bound{};
  ASSERT_EQ(tDeserializeSCqGetSourceBindingRsp(response->pCont, response->contLen, &bound), 0);
  ASSERT_EQ(resultCode(response), 0);
  auto request = requestFor("1.cq_external_before", "SELECT * FROM cq_topic_source.cq_fixture_db.metrics");
  SCqSourceBinding binding{};
  binding.bindingId = 1;
  binding.sourceKind = CQ_SOURCE_EXTERNAL_TABLE;
  binding.sourceInstanceId = bound.source.sourceInstanceId;
  tstrncpy(binding.syntaxPath, "q/1", sizeof(binding.syntaxPath));
  tstrncpy(binding.originalName, "`cq_topic_source`.`cq_fixture_db`.`metrics`", sizeof(binding.originalName));
  tstrncpy(binding.sourceName, name, sizeof(binding.sourceName));
  tstrncpy(binding.database, "cq_fixture_db", sizeof(binding.database));
  tstrncpy(binding.table, "metrics", sizeof(binding.table));
  request.definition.sourceBindings = taosArrayInit(1, sizeof(binding));
  ASSERT_NE(request.definition.sourceBindings, nullptr);
  ASSERT_NE(taosArrayPush(request.definition.sourceBindings, &binding), nullptr);
  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_CREATE, &request, tSerializeSCqCreateReq)), 0);
  SDropExtSourceReq drop{};
  tstrncpy(drop.source_name, name, sizeof(drop.source_name));
  ASSERT_EQ(resultCode(send(TDMT_MND_DROP_EXT_SOURCE, &drop, tSerializeSDropExtSourceReq)), 0);
  ASSERT_EQ(resultCode(send(TDMT_MND_CREATE_EXT_SOURCE, &create, tSerializeSCreateExtSourceReq)), 0);
  tstrncpy(request.topic, "1.cq_external_stale", sizeof(request.topic));
  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_CREATE, &request, tSerializeSCqCreateReq)), TSDB_CODE_TMQ_CQ_STALE_STATE);
  taosArrayDestroy(request.definition.sourceBindings);
}

TEST_F(CqTopicTest, MysqlNamespaceMustMatchExplicitDatabaseAndDefaultDatabase) {
  checkExternalNamespace("cq_mysql_explicit", EXT_SOURCE_MYSQL, "`path_db`.`metrics`", "path_db", "");
  checkExternalNamespace("cq_mysql_default", EXT_SOURCE_MYSQL, "`metrics`", "default_db", "");
}

TEST_F(CqTopicTest, PostgresNamespaceUsesExplicitSchemaAndSourceDatabase) {
  checkExternalNamespace("cq_pg_explicit", EXT_SOURCE_POSTGRESQL, "`path_schema`.`metrics`", "default_db", "path_schema");
  checkExternalNamespace("cq_pg_default", EXT_SOURCE_POSTGRESQL, "`metrics`", "default_db", "default_schema");
}

TEST_F(CqTopicTest, SqlServerNamespaceValidatesDatabaseAndSchemaByPathArity) {
  checkExternalNamespace("cq_sqlserver_four", EXT_SOURCE_SQLSERVER, "`path_db`.`path_schema`.`metrics`", "path_db", "path_schema");
  checkExternalNamespace("cq_sqlserver_three", EXT_SOURCE_SQLSERVER, "`path_schema`.`metrics`", "default_db", "path_schema");
  checkExternalNamespace("cq_sqlserver_two", EXT_SOURCE_SQLSERVER, "`metrics`", "default_db", "default_schema");
}

TEST_F(CqTopicTest, OracleNamespaceUsesDefaultOrExplicitSchemaWithoutDatabase) {
  checkExternalNamespace("cq_oracle_default", EXT_SOURCE_ORACLE, "`metrics`", "", "default_schema");
  checkExternalNamespace("cq_oracle_explicit", EXT_SOURCE_ORACLE, "`path_schema`.`metrics`", "", "path_schema");
}

TEST_F(CqTopicTest, ExternalUseContextOverridesDefaultsAndRejectsForgery) {
  const char *sourceName = "cq_use_context";
  SCreateExtSourceReq source{};
  tstrncpy(source.source_name, sourceName, sizeof(source.source_name));
  source.type = EXT_SOURCE_SQLSERVER;
  tstrncpy(source.host, "127.0.0.1", sizeof(source.host));
  source.port = 1433;
  tstrncpy(source.user, "cq_fixture", sizeof(source.user));
  tstrncpy(source.password, "cq_fixture_password", sizeof(source.password));
  tstrncpy(source.database, "default_db", sizeof(source.database));
  tstrncpy(source.schema_name, "default_schema", sizeof(source.schema_name));
  tstrncpy(source.options, "{}", sizeof(source.options));
  ASSERT_EQ(resultCode(send(TDMT_MND_CREATE_EXT_SOURCE, &source, tSerializeSCreateExtSourceReq)), 0);

  SCqGetSourceBindingReq lookup{};
  lookup.protocolVersion = CQ_PROTOCOL_VERSION;
  tstrncpy(lookup.sourceName, sourceName, sizeof(lookup.sourceName));
  auto *response = send(TDMT_MND_CQ_GET_SOURCE_BINDING, &lookup, tSerializeSCqGetSourceBindingReq);
  ASSERT_NE(response, nullptr);
  ASSERT_EQ(response->code, 0);
  SCqGetSourceBindingRsp bound{};
  ASSERT_EQ(tDeserializeSCqGetSourceBindingRsp(response->pCont, response->contLen, &bound), 0);
  ASSERT_EQ(resultCode(response), 0);

  auto request = requestFor("1.cq_use_context", "SELECT * FROM cq_use_context.records");
  tstrncpy(request.definition.externalSource, sourceName, sizeof(request.definition.externalSource));
  tstrncpy(request.definition.externalNs1, "use_db", sizeof(request.definition.externalNs1));
  tstrncpy(request.definition.externalNs2, "use_schema", sizeof(request.definition.externalNs2));
  SCqSourceBinding binding{};
  binding.bindingId = 1;
  binding.sourceKind = CQ_SOURCE_EXTERNAL_TABLE;
  binding.sourceInstanceId = bound.source.sourceInstanceId;
  tstrncpy(binding.syntaxPath, "q/1", sizeof(binding.syntaxPath));
  tstrncpy(binding.originalName, "`cq_use_context`.`records`", sizeof(binding.originalName));
  tstrncpy(binding.sourceName, sourceName, sizeof(binding.sourceName));
  tstrncpy(binding.database, "use_db", sizeof(binding.database));
  tstrncpy(binding.schema, "use_schema", sizeof(binding.schema));
  tstrncpy(binding.table, "records", sizeof(binding.table));
  request.definition.sourceBindings = taosArrayInit(1, sizeof(binding));
  ASSERT_NE(request.definition.sourceBindings, nullptr);
  ASSERT_NE(taosArrayPush(request.definition.sourceBindings, &binding), nullptr);
  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_CREATE, &request, tSerializeSCqCreateReq)), 0);

  auto *forged = static_cast<SCqSourceBinding *>(taosArrayGet(request.definition.sourceBindings, 0));
  tstrncpy(forged->database, "forged_db", sizeof(forged->database));
  tstrncpy(request.topic, "1.cq_use_context_db", sizeof(request.topic));
  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_CREATE, &request, tSerializeSCqCreateReq)), TSDB_CODE_TMQ_CQ_STALE_STATE);
  *forged = binding;
  tstrncpy(forged->schema, "forged_schema", sizeof(forged->schema));
  tstrncpy(request.topic, "1.cq_use_context_schema", sizeof(request.topic));
  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_CREATE, &request, tSerializeSCqCreateReq)), TSDB_CODE_TMQ_CQ_STALE_STATE);
  taosArrayDestroy(request.definition.sourceBindings);

  auto bare = requestFor("1.cq_use_context_bare", "SELECT * FROM records");
  tstrncpy(bare.definition.externalSource, sourceName, sizeof(bare.definition.externalSource));
  tstrncpy(bare.definition.externalNs1, "use_db", sizeof(bare.definition.externalNs1));
  tstrncpy(bare.definition.externalNs2, "use_schema", sizeof(bare.definition.externalNs2));
  SCqSourceBinding bareBinding{};
  bareBinding.bindingId = 1;
  bareBinding.sourceKind = CQ_SOURCE_EXTERNAL_TABLE;
  bareBinding.sourceInstanceId = bound.source.sourceInstanceId;
  tstrncpy(bareBinding.syntaxPath, "q/1", sizeof(bareBinding.syntaxPath));
  tstrncpy(bareBinding.originalName, "`records`", sizeof(bareBinding.originalName));
  tstrncpy(bareBinding.sourceName, sourceName, sizeof(bareBinding.sourceName));
  tstrncpy(bareBinding.database, "use_db", sizeof(bareBinding.database));
  tstrncpy(bareBinding.schema, "use_schema", sizeof(bareBinding.schema));
  tstrncpy(bareBinding.table, "records", sizeof(bareBinding.table));
  bare.definition.sourceBindings = taosArrayInit(1, sizeof(bareBinding));
  ASSERT_NE(bare.definition.sourceBindings, nullptr);
  ASSERT_NE(taosArrayPush(bare.definition.sourceBindings, &bareBinding), nullptr);
  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_CREATE, &bare, tSerializeSCqCreateReq)), 0);
  auto *forgedBare = static_cast<SCqSourceBinding *>(taosArrayGet(bare.definition.sourceBindings, 0));
  tstrncpy(forgedBare->schema, "forged_schema", sizeof(forgedBare->schema));
  tstrncpy(bare.topic, "1.cq_use_context_bare_forged", sizeof(bare.topic));
  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_CREATE, &bare, tSerializeSCqCreateReq)), TSDB_CODE_TMQ_CQ_STALE_STATE);
  taosArrayDestroy(bare.definition.sourceBindings);
}

TEST_F(CqTopicTest, FourSegmentPathsRemainInvalidForMysqlAndPostgres) {
  checkExternalNamespace("cq_mysql_four", EXT_SOURCE_MYSQL, "`path_db`.`path_schema`.`metrics`", "path_db", "path_schema",
                         TSDB_CODE_PAR_SYNTAX_ERROR);
  checkExternalNamespace("cq_pg_four", EXT_SOURCE_POSTGRESQL, "`path_db`.`path_schema`.`metrics`", "path_db", "path_schema",
                         TSDB_CODE_PAR_SYNTAX_ERROR);
}
#endif

#ifdef CQ_TEST_TOPIC_CAPTURE
TEST_F(CqTopicTest, LocalTableBindingMustMatchAuthoritativeMetadata) {
  SMnode *mnode = topicTestMnode.load();
  ASSERT_NE(mnode, nullptr);

  const char *dbName = "1.cq_local_db";
  SCreateDbReq createDb{};
  tstrncpy(createDb.db, dbName, sizeof(createDb.db));
  createDb.numOfVgroups = 2;
  createDb.buffer = -1;
  createDb.pageSize = -1;
  createDb.pages = -1;
  createDb.daysPerFile = 1000;
  createDb.daysToKeep0 = 3650;
  createDb.daysToKeep1 = 3650;
  createDb.daysToKeep2 = 3650;
  createDb.minRows = 100;
  createDb.maxRows = 4096;
  createDb.walFsyncPeriod = 3000;
  createDb.walLevel = 1;
  createDb.precision = 0;
  createDb.compression = 2;
  createDb.replications = 1;
  createDb.strict = 1;
  createDb.cacheLast = 0;
  createDb.ignoreExist = 1;
  ASSERT_EQ(resultCode(send(TDMT_MND_CREATE_DB, &createDb, tSerializeSCreateDbReq)), 0);

  SDbObj *db = mndAcquireDb(mnode, dbName);
  ASSERT_NE(db, nullptr);
  const int64_t dbUid = db->uid;
  mndReleaseDb(mnode, db);

  CqLocalTableMetaStub metaState{};
  metaState.dbUid = dbUid;
  metaState.tableUid = 200;
  metaState.tableType = TSDB_NORMAL_TABLE;
  void *savedClientRpc = mnode->msgCb.clientRpc;
  mnode->msgCb.clientRpc = &metaState;
  struct RestoreClientRpc {
    SMnode *mnode;
    void   *saved;
    ~RestoreClientRpc() { mnode->msgCb.clientRpc = saved; }
  } restore{mnode, savedClientRpc};

  Stub stub;
  stub.set(mstBuildDBVgroupsMap, +[](SMnode *, SSHashObj **pp) -> int32_t {
    *pp = reinterpret_cast<SSHashObj *>(&cqLocalTableDummyVgroups);
    return 0;
  });
  stub.set(mstDestroyDbVgroupsHash, +[](SSHashObj *) {});
  stub.set(mstGetTableVgId, +[](SSHashObj *, char *, char *, int32_t *vgId) -> int32_t {
    *vgId = 7;
    return 0;
  });
  stub.set(mndGetVgroupEpsetById, +[](SMnode *, int32_t) -> SEpSet {
    SEpSet eps{};
    eps.numOfEps = 1;
    eps.inUse = 0;
    eps.eps[0].port = 6030;
    return eps;
  });
  stub.set(rpcSendRecvWithTimeout, +[](void *arg, SEpSet *, SRpcMsg *req, SRpcMsg *rsp, int8_t *,
                                      int32_t) -> int32_t {
    auto *state = static_cast<CqLocalTableMetaStub *>(arg);
    ++state->calls;
    EXPECT_EQ(req->msgType, TDMT_VND_TABLE_META);
    if (state->transportCode != 0) return state->transportCode;

    SSchema schema{};
    schema.type = TSDB_DATA_TYPE_TIMESTAMP;
    schema.bytes = 8;
    schema.colId = 1;
    tstrncpy(schema.name, "ts", sizeof(schema.name));
    SSchemaExt schemaExt{};

    STableMetaRsp meta{};
    tstrncpy(meta.tbName, "t1", sizeof(meta.tbName));
    tstrncpy(meta.dbFName, "1.cq_local_db", sizeof(meta.dbFName));
    meta.dbId = state->dbUid;
    meta.numOfColumns = 1;
    meta.precision = TSDB_TIME_PRECISION_MILLI;
    meta.tableType = state->tableType;
    meta.tuid = state->tableUid;
    meta.suid = state->suid;
    meta.ownerId = 1;
    meta.pSchemas = &schema;
    meta.pSchemaExt = &schemaExt;
    int32_t len = tSerializeSTableMetaRsp(nullptr, 0, &meta);
    EXPECT_GT(len, 0);
    if (len <= 0) return TSDB_CODE_INVALID_MSG;
    void *cont = rpcMallocCont(len);
    EXPECT_NE(cont, nullptr);
    if (cont == nullptr) return TSDB_CODE_OUT_OF_MEMORY;
    EXPECT_EQ(tSerializeSTableMetaRsp(cont, len, &meta), len);
    rsp->code = 0;
    rsp->pCont = cont;
    rsp->contLen = len;
    rsp->msgType = TDMT_VND_TABLE_META_RSP;
    return 0;
  });

  auto request = requestFor("1.cq_local_valid", "SELECT * FROM cq_local_db.t1");
  request.definition.sourceBindings = taosArrayInit(1, sizeof(SCqSourceBinding));
  request.definition.databaseDependencies = taosArrayInit(1, sizeof(SCqDatabaseDependency));
  ASSERT_NE(request.definition.sourceBindings, nullptr);
  ASSERT_NE(request.definition.databaseDependencies, nullptr);
  SCqDatabaseDependency dependency{};
  tstrncpy(dependency.database, dbName, sizeof(dependency.database));
  dependency.dbUid = dbUid;
  ASSERT_NE(taosArrayPush(request.definition.databaseDependencies, &dependency), nullptr);
  tstrncpy(request.definition.ownerDb, dbName, sizeof(request.definition.ownerDb));
  request.definition.ownerDbUid = dbUid;
  SCqSourceBinding binding{};
  binding.bindingId = 1;
  binding.sourceKind = CQ_SOURCE_LOCAL_TABLE;
  binding.tableType = TSDB_NORMAL_TABLE;
  binding.dbUid = dbUid;
  binding.tableUid = 200;
  tstrncpy(binding.syntaxPath, "q/1", sizeof(binding.syntaxPath));
  tstrncpy(binding.originalName, "`cq_local_db`.`t1`", sizeof(binding.originalName));
  tstrncpy(binding.database, dbName, sizeof(binding.database));
  tstrncpy(binding.table, "t1", sizeof(binding.table));
  ASSERT_NE(taosArrayPush(request.definition.sourceBindings, &binding), nullptr);

  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_CREATE, &request, tSerializeSCqCreateReq)), 0);
  EXPECT_EQ(metaState.calls, 1);

  auto *forged = static_cast<SCqSourceBinding *>(taosArrayGet(request.definition.sourceBindings, 0));
  forged->tableUid = 201;
  tstrncpy(request.topic, "1.cq_local_stale", sizeof(request.topic));
  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_CREATE, &request, tSerializeSCqCreateReq)), TSDB_CODE_TMQ_CQ_STALE_STATE);
  EXPECT_EQ(metaState.calls, 2);

  forged->tableUid = 200;
  metaState.transportCode = TSDB_CODE_RPC_TIMEOUT;
  tstrncpy(request.topic, "1.cq_local_rpc_timeout", sizeof(request.topic));
  EXPECT_EQ(resultCode(send(TDMT_MND_CQ_CREATE, &request, tSerializeSCqCreateReq)), TSDB_CODE_RPC_TIMEOUT);
  EXPECT_EQ(metaState.calls, 3);

  taosArrayDestroy(request.definition.sourceBindings);
  taosArrayDestroy(request.definition.databaseDependencies);
}
#endif
