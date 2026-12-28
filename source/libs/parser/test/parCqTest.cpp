#ifdef _WIN32
#include "osWindows.h"
#endif

#include <array>
#include <cstring>
#include <memory>

#include "parTestUtil.h"
#include "catalog.h"
#include "parInt.h"
#include "mockCatalogService.h"
#include "stub.h"
#include "extConnector.h"

namespace ParserTest {

namespace {

using QueryGuard = std::unique_ptr<SQuery, decltype(&qDestroyQuery)>;
using NodeGuard = std::unique_ptr<SNode, decltype(&nodesDestroyNode)>;

struct FederatedGuard {
  bool saved = tsFederatedQueryEnable;
  FederatedGuard() { tsFederatedQueryEnable = true; }
  ~FederatedGuard() { tsFederatedQueryEnable = saved; }
};

int32_t leafFetchCount;

int32_t cqMockVstRefLookup(SCatalog*, SRequestConnInfo*, const SCatalogReq* request, catalogCallback callback,
                           void* param, int64_t*) {
  auto* metadata = new SMetaData();
  int32_t code = g_mockCatalogService->catalogGetAllMeta(request, metadata);
  callback(metadata, param, code);
  MockCatalogService::destoryMetaData(metadata);
  return TSDB_CODE_SUCCESS;
}

int32_t cqMockSource(SCatalog*, SRequestConnInfo*, const char* sourceName, SExtSourceInfo** output) {
  SCatalogReq request = {};
  request.cqSourceBinding = true;
  request.pExtSourceCheck = taosArrayInit(1, TSDB_EXT_SOURCE_NAME_LEN);
  char name[TSDB_EXT_SOURCE_NAME_LEN] = {};
  tstrncpy(name, sourceName, sizeof(name));
  taosArrayPush(request.pExtSourceCheck, name);
  auto* metadata = new SMetaData();
  int32_t code = g_mockCatalogService->catalogGetAllMeta(&request, metadata);
  if (code == 0) {
    auto* result = (SMetaRes*)taosArrayGet(metadata->pExtSourceInfo, 0);
    code = result->code;
    *output = (SExtSourceInfo*)result->pRes;
    result->pRes = nullptr;
  }
  destoryCatalogReq(&request);
  MockCatalogService::destoryMetaData(metadata);
  return code;
}

int32_t cqMockConnectorOpen(const SExtSourceCfg*, SExtConnectorHandle** output) {
  *output = reinterpret_cast<SExtConnectorHandle*>(uintptr_t(1));
  return 0;
}

void cqMockConnectorClose(SExtConnectorHandle*) {}

int32_t cqMockSchema(SExtConnectorHandle*, const SExtTableNode* table, SExtTableMeta** output) {
  SCatalogReq request = {};
  request.cqSourceBinding = true;
  request.pExtTableMeta = taosArrayInit(1, sizeof(SExtTableMetaReq));
  SExtTableMetaReq entry = {};
  tstrncpy(entry.sourceName, table->sourceName, sizeof(entry.sourceName));
  tstrncpy(entry.rawMidSegs[0], table->table.dbName, sizeof(entry.rawMidSegs[0]));
  tstrncpy(entry.tableName, table->table.tableName, sizeof(entry.tableName));
  taosArrayPush(request.pExtTableMeta, &entry);
  auto* metadata = new SMetaData();
  int32_t code = g_mockCatalogService->catalogGetAllMeta(&request, metadata);
  if (code == 0) {
    auto* result = (SMetaRes*)taosArrayGet(metadata->pExtTableMetaRsp, 0);
    code = result->code;
    *output = (SExtTableMeta*)result->pRes;
    result->pRes = nullptr;
  }
  destoryCatalogReq(&request);
  MockCatalogService::destoryMetaData(metadata);
  return code;
}

void mockCqConnector(Stub& stub) {
  stub.set(catalogSyncGetCqSourceBinding, cqMockSource);
  stub.set(extConnectorOpen, cqMockConnectorOpen);
  stub.set(extConnectorClose, cqMockConnectorClose);
  stub.set(extConnectorGetTableSchema, cqMockSchema);
}

void createCqExternalVirtual(const char* source, const char* table) {
  std::vector<MockCatalogService::MockExtColDef> columns = {
      {"ts", TSDB_DATA_TYPE_TIMESTAMP, true, false}, {"c1", TSDB_DATA_TYPE_INT, false, false}};
  g_mockCatalogService->createExtSource(source, EXT_SOURCE_POSTGRESQL, "host", 5432,
                                      "test_user", "remote_db", "public");
  g_mockCatalogService->createExtTable(source, "", "", "records", columns, TSDB_TIME_PRECISION_MICRO);
  g_mockCatalogService->createExtTable(source, "remote_db", "", "records", columns, TSDB_TIME_PRECISION_MICRO);
  g_mockCatalogService->createTableBuilder("test", table, TSDB_VIRTUAL_NORMAL_TABLE, 2)
      .setVgid(2).setPrecision(TSDB_TIME_PRECISION_MICRO)
      .addColumn("ts", TSDB_DATA_TYPE_TIMESTAMP).addColumn("c1", TSDB_DATA_TYPE_BIGINT).done();
  SColRef timestamp = {};
  timestamp.id = 1;
  SColRef reference = {};
  reference.id = 2;
  reference.hasRef = true;
  reference.refType = 1;
  tstrncpy(reference.refSourceName, source, sizeof(reference.refSourceName));
  strcpy(reference.refDbName, "remote_db");
  strcpy(reference.refSchemaName, "public");
  strcpy(reference.refTableName, "records");
  strcpy(reference.refColName, "c1");
  g_mockCatalogService->setTableRefs("test", table, {timestamp, reference}, {});
}

int32_t snapshotFaultCount;
Stub* snapshotHashStub;
int32_t snapshotCloneCallCount;
int32_t snapshotCloneFailAt;

SExtTableMeta* failCqSchemaClone(const SExtTableMeta* metadata) {
  if (++snapshotCloneCallCount != snapshotCloneFailAt) {
    snapshotHashStub->reset(extConnectorCloneTableSchema);
    SExtTableMeta* copy = extConnectorCloneTableSchema(metadata);
    snapshotHashStub->set(extConnectorCloneTableSchema, failCqSchemaClone);
    return copy;
  }
  ++snapshotFaultCount;
  terrno = TSDB_CODE_OUT_OF_MEMORY;
  return nullptr;
}

int32_t failCqSchemaHash(SHashObj* hash, const void* key, size_t keyLength, const void* data, size_t size) {
  if (std::string((const char*)key, keyLength).find(":cq_snapshot") != std::string::npos) {
    ++snapshotFaultCount;
    return TSDB_CODE_OUT_OF_MEMORY;
  }
  snapshotHashStub->reset(taosHashPut);
  int32_t code = taosHashPut(hash, key, keyLength, data, size);
  snapshotHashStub->set(taosHashPut, failCqSchemaHash);
  return code;
}

int32_t changingCqLeaves(SCatalog*, SRequestConnInfo*, const char*, int64_t, SVstLeavesRsp* response) {
  response->numLeaves = 1;
  response->pLeaves = (SVstLeafInfo*)taosMemoryCalloc(1, sizeof(SVstLeafInfo));
  strcpy(response->pLeaves[0].dbFName, "0.test");
  strcpy(response->pLeaves[0].stbName, leafFetchCount++ == 0 ? "cq_local_first" : "cq_local_second");
  return 0;
}

int32_t changingCqExternalLeaves(SCatalog*, SRequestConnInfo*, const char*, int64_t, SVstLeavesRsp* response) {
  response->numLeaves = 1;
  response->pLeaves = (SVstLeafInfo*)taosMemoryCalloc(1, sizeof(SVstLeafInfo));
  strcpy(response->pLeaves[0].dbFName, "0.test");
  strcpy(response->pLeaves[0].stbName, leafFetchCount++ == 0 ? "cq_dynamic_first" : "cq_dynamic_second");
  return 0;
}

SParseContext makeParseContext(const char* sql, std::array<char, 1024>& message) {
  SParseContext context = {};
  context.acctId = 0;
  context.db = "test";
  context.pUser = "root";
  context.isSuperUser = true;
  context.enableSysInfo = true;
  context.privInfo = UINT16_MAX;
  context.pSql = sql;
  context.sqlLen = strlen(sql);
  context.pMsg = message.data();
  context.msgLen = message.size();
  context.svrVer = "3.0.0.0";
  strcpy(context.timezoneName, "UTC");
  return context;
}

QueryGuard parseCqSql(const char* sql, int32_t expected = TSDB_CODE_SUCCESS) {
  std::array<char, 1024> message = {};
  SParseContext context = makeParseContext(sql, message);
  SQuery* query = nullptr;
  EXPECT_EQ(parse(&context, &query), expected) << message.data();
  return QueryGuard(query, qDestroyQuery);
}

int32_t parseCqView(void*, const char* database, const char* sql, bool parseOnly, const char* user, SParseSqlRes* result) {
  EXPECT_TRUE(parseOnly);
  EXPECT_TRUE(result->cqSourceBinding);
  EXPECT_STREQ(user, "view_owner");
  std::array<char, 1024> message = {};
  SParseContext context = makeParseContext(sql, message);
  context.db = database;
  context.pEffectiveUser = user;
  context.parseOnly = true;
  context.async = false;
  context.cqSourceBinding = result->cqSourceBinding;
  auto& output = result->queryRes;
  output.pCatalogReq = (SCatalogReq*)taosMemoryCalloc(1, sizeof(SCatalogReq));
  SQuery* raw = nullptr;
  int32_t code = qParseSqlSyntax(&context, &raw, output.pCatalogReq);
  QueryGuard query(raw, qDestroyQuery);
  if (code == 0) code = g_mockCatalogService->catalogGetAllMeta(output.pCatalogReq, &output.meta);
  if (code == 0) code = qAnalyseSqlSemantic(&context, output.pCatalogReq, &output.meta, raw);
  if (code == 0) {
    output.pQuery = raw->pRoot;
    raw->pRoot = nullptr;
  }
  return code;
}

QueryGuard analyseCqSql(const char* sql, bool async, int32_t expected = TSDB_CODE_SUCCESS, bool superUser = true,
                       bool systemPrivileges = true, const char* externalSource = nullptr,
                       const char* externalNs1 = nullptr, const char* externalNs2 = nullptr) {
  std::array<char, 1024> message = {};
  std::string normalized(strlen(sql) + 1, '\0');
  strntolower(&normalized[0], sql, strlen(sql));
  SParseContext context = makeParseContext(normalized.c_str(), message);
  context.pOriginalSql = sql;
  context.async = async;
  context.isSuperUser = superUser;
  if (!systemPrivileges) context.privInfo = 0;
  if (!superUser) context.userId = 9001;
  if (externalSource != nullptr) {
    tstrncpy(context.currentExtSource, externalSource, sizeof(context.currentExtSource));
  }
  if (externalNs1 != nullptr) {
    tstrncpy(context.currentExtNs1, externalNs1, sizeof(context.currentExtNs1));
  }
  if (externalNs2 != nullptr) {
    tstrncpy(context.currentExtNs2, externalNs2, sizeof(context.currentExtNs2));
  }
  context.parseSqlFp = parseCqView;
  SQuery* query = nullptr;
  int32_t code = TSDB_CODE_SUCCESS;
  if (async) {
    SCatalogReq request = {};
    auto* metadata = new SMetaData();
    code = qParseSqlSyntax(&context, &query, &request);
    if (code == TSDB_CODE_SUCCESS) code = g_mockCatalogService->catalogGetAllMeta(&request, metadata);
    if (code == TSDB_CODE_SUCCESS) code = qAnalyseSqlSemantic(&context, &request, metadata, query);
    MockCatalogService::destoryMetaData(metadata);
    destoryCatalogReq(&request);
  } else {
    code = qParseSql(&context, &query);
  }
  EXPECT_EQ(code, expected) << message.data() << " SQL:" << sql;
  taosArrayDestroyEx(context.pSubMetaList, tfreeSParseQueryRes);
  return QueryGuard(query, qDestroyQuery);
}

int32_t prepareCqExecution(SCqDefinition* definition, const char* sql, SQuery** output, bool superUser = true,
                           bool systemPrivileges = true) {
  *output = nullptr;
  std::array<char, 1024> message = {};
  std::string normalized(strlen(sql) + 1, '\0');
  strntolower(&normalized[0], sql, strlen(sql));
  SParseContext context = makeParseContext(normalized.c_str(), message);
  context.pOriginalSql = sql;
  context.async = true;
  context.isSuperUser = superUser;
  if (!systemPrivileges) context.privInfo = 0;
  if (!superUser) context.userId = 9001;
  SCqParseContext cqContext = {};
  cqContext.mode = CQ_QUERY_EXECUTE;
  cqContext.precision = (int8_t)definition->precision;
  cqContext.fixedPrecision = true;
  cqContext.pDefinition = definition;
  cqContext.windowStart = 1000;
  cqContext.windowEnd = 2000;
  context.pCqContext = &cqContext;
  tstrncpy(context.currentExtSource, definition->externalSource, sizeof(context.currentExtSource));
  tstrncpy(context.currentExtNs1, definition->externalNs1, sizeof(context.currentExtNs1));
  tstrncpy(context.currentExtNs2, definition->externalNs2, sizeof(context.currentExtNs2));

  SCatalogReq request = {};
  auto* metadata = new SMetaData();
  SQuery* query = nullptr;
  int32_t code = qParseSqlSyntax(&context, &query, &request);
  if (code == TSDB_CODE_SUCCESS) code = g_mockCatalogService->catalogGetAllMeta(&request, metadata);
  if (code == TSDB_CODE_SUCCESS) code = qAnalyseSqlSemantic(&context, &request, metadata, query);
  MockCatalogService::destoryMetaData(metadata);
  destoryCatalogReq(&request);
  if (code != TSDB_CODE_SUCCESS) {
    qDestroyQuery(query);
    return code;
  }
  *output = query;
  return TSDB_CODE_SUCCESS;
}

void expectValue(const SNode* value, int8_t type, const char* literal) {
  ASSERT_NE(value, nullptr);
  ASSERT_EQ(nodeType(value), QUERY_NODE_VALUE);
  const auto* node = (const SValueNode*)value;
  EXPECT_EQ(node->node.resType.type, type);
  EXPECT_STREQ(node->literal, literal);
  EXPECT_FALSE(node->translate);
}

void expectWindowParam(const SNode* expr, ECqWindowParamKind kind) {
  ASSERT_NE(expr, nullptr);
  ASSERT_EQ(nodeType(expr), QUERY_NODE_CQ_WINDOW_PARAM);
  EXPECT_TRUE(nodesIsExprNode(expr));
  EXPECT_EQ(((const SCqWindowParamNode*)expr)->kind, kind);
}

NodeGuard cloneNode(const SNode* node) {
  SNode* copy = nullptr;
  EXPECT_EQ(nodesCloneNode(node, &copy), TSDB_CODE_SUCCESS);
  return NodeGuard(copy, nodesDestroyNode);
}

NodeGuard roundTripNode(const SNode* node) {
  char* json = nullptr;
  int32_t length = 0;
  EXPECT_EQ(nodesNodeToString(node, false, &json, &length), TSDB_CODE_SUCCESS);
  std::unique_ptr<char, void (*)(char*)> jsonGuard(json, [](char* text) { taosMemoryFree(text); });
  SNode* restored = nullptr;
  if (nullptr != json) {
    EXPECT_EQ(nodesStringToNode(json, &restored), TSDB_CODE_SUCCESS) << json;
  }
  return NodeGuard(restored, nodesDestroyNode);
}

}  // namespace

class ParserCqTest : public ParserDdlTest {};

TEST_F(ParserCqTest, createsDedicatedCommandWithoutExecutingQuery) {
  const char* sql =
      "CREATE TOPIC mycq OPTIONS (type('cq'), start(1640966400000), interval(10m), delay(0)) "
      "AS SELECT _cqstart, now()";
  std::array<char, 1024> message = {};
  SParseContext context = makeParseContext(sql, message);
  SQuery* rawQuery = nullptr;
  ASSERT_EQ(qParseSql(&context, &rawQuery), TSDB_CODE_SUCCESS) << message.data();
  QueryGuard query(rawQuery, qDestroyQuery);
  ASSERT_NE(query, nullptr);
  ASSERT_NE(query->pCmdMsg, nullptr);
  EXPECT_EQ(query->msgType, TDMT_MND_CQ_CREATE);
  EXPECT_EQ(query->execMode, QUERY_EXEC_MODE_RPC);
  EXPECT_FALSE(query->haveResultSet);
  EXPECT_EQ(query->pPrevRoot, nullptr);
  EXPECT_EQ(query->pPostRoot, nullptr);
  SCqCreateReq request = {};
  ASSERT_EQ(tDeserializeSCqCreateReq(query->pCmdMsg->pMsg, query->pCmdMsg->msgLen, &request), TSDB_CODE_SUCCESS);
  EXPECT_STREQ(request.definition.querySql, "SELECT _cqstart, now()");
  EXPECT_EQ(request.definition.start, 1640966400000);
  EXPECT_EQ(request.definition.precision, TSDB_TIME_PRECISION_MILLI);
  EXPECT_EQ(taosArrayGetSize(request.definition.sourceBindings), 0);
  const auto* statement = (const SCreateTopicStmt*)query->pRoot;
  const auto* select = (const SSelectStmt*)statement->pQuery;
  expectWindowParam(nodesListGetNode(select->pProjectionList, 0), CQ_WINDOW_PARAM_START);
  EXPECT_EQ(nodeType(nodesListGetNode(select->pProjectionList, 1)), QUERY_NODE_FUNCTION);
  tFreeSCqCreateReq(&request);
}

TEST_F(ParserCqTest, preservesLongQueryAndAuditSql) {
  std::string body = "/*" + std::string(TSDB_MAX_SAVED_SQL_LEN + 32, 'x') + "*/ SELECT _cqstart";
  std::string sql = "CREATE TOPIC mycq OPTIONS (type('cq'), start(1), interval(1s), delay(0)) AS " + body;
  std::array<char, 1024> message = {};
  SParseContext context = makeParseContext(sql.c_str(), message);
  SQuery* rawQuery = nullptr;
  int32_t code = qParseSql(&context, &rawQuery);
  QueryGuard query(rawQuery, qDestroyQuery);
  ASSERT_EQ(code, TSDB_CODE_SUCCESS) << message.data();
  ASSERT_NE(query->pCmdMsg, nullptr);
  SCqCreateReq request = {};
  ASSERT_EQ(tDeserializeSCqCreateReq(query->pCmdMsg->pMsg, query->pCmdMsg->msgLen, &request), TSDB_CODE_SUCCESS);
  EXPECT_EQ(std::string(request.definition.querySql), body);
  EXPECT_EQ(std::string(request.auditSql), sql);
  tFreeSCqCreateReq(&request);
}

TEST_F(ParserCqTest, registersDedicatedSourceBindingProtocol) {
  initQueryModuleMsgHandle();
  ASSERT_NE(queryBuildMsg[TMSG_INDEX(TDMT_MND_CQ_GET_SOURCE_BINDING)], nullptr);
  ASSERT_NE(queryProcessMsgRsp[TMSG_INDEX(TDMT_MND_CQ_GET_SOURCE_BINDING)], nullptr);
  char* message = nullptr;
  int32_t length = 0;
  ASSERT_EQ(queryBuildMsg[TMSG_INDEX(TDMT_MND_CQ_GET_SOURCE_BINDING)](
      (void*)"mysql_source", &message, 0, &length, taosMemMalloc, taosMemFree), TSDB_CODE_SUCCESS);
  SCqGetSourceBindingReq request = {};
  EXPECT_EQ(tDeserializeSCqGetSourceBindingReq(message, length, &request), TSDB_CODE_SUCCESS);
  EXPECT_STREQ(request.sourceName, "mysql_source");
  EXPECT_EQ(request.protocolVersion, CQ_PROTOCOL_VERSION);
  taosMemoryFree(message);
}

TEST_F(ParserCqTest, createTopicAst) {
  auto query = parseCqSql(
      "CREATE TOPIC IF NOT EXISTS mycq "
      "OPTIONS (type(\"cq\"), start(1640966400000), end(1640976400000), interval(10m), delay(0)) "
      "AS SELECT _cqstart, _cqend FROM t1");
  ASSERT_NE(query, nullptr);
  ASSERT_EQ(nodeType(query->pRoot), QUERY_NODE_CREATE_TOPIC_STMT);
  const auto* stmt = (const SCreateTopicStmt*)query->pRoot;
  EXPECT_TRUE(stmt->ignoreExists);
  EXPECT_STREQ(stmt->topicName, "mycq");
  ASSERT_NE(stmt->pCqOptions, nullptr);
  expectValue(stmt->pCqOptions->pType, TSDB_DATA_TYPE_BINARY, "cq");
  expectValue(stmt->pCqOptions->pStart, TSDB_DATA_TYPE_UBIGINT, "1640966400000");
  expectValue(stmt->pCqOptions->pEnd, TSDB_DATA_TYPE_UBIGINT, "1640976400000");
  expectValue(stmt->pCqOptions->pInterval, TSDB_DATA_TYPE_BIGINT, "10m");
  expectValue(stmt->pCqOptions->pDelay, TSDB_DATA_TYPE_BIGINT, "0");
  EXPECT_STREQ(stmt->pQuerySql, "SELECT _cqstart, _cqend FROM t1");
  ASSERT_EQ(nodeType(stmt->pQuery), QUERY_NODE_SELECT_STMT);
  const auto* select = (const SSelectStmt*)stmt->pQuery;
  EXPECT_EQ(LIST_LENGTH(select->pProjectionList), 2);
  expectWindowParam(nodesListGetNode(select->pProjectionList, 0), CQ_WINDOW_PARAM_START);
  expectWindowParam(nodesListGetNode(select->pProjectionList, 1), CQ_WINDOW_PARAM_END);
}

TEST_F(ParserCqTest, unorderedOptionsAndSingleOrNoMarker) {
  auto query = parseCqSql(
      "CREATE TOPIC mycq OPTIONS (DeLaY(2), interval('5s'), start('2022-01-01 00:00:00'), type('CQ')) "
      "AS SELECT c1 FROM t1 WHERE ts >= _CQSTART");
  ASSERT_NE(query, nullptr);
  const auto* stmt = (const SCreateTopicStmt*)query->pRoot;
  ASSERT_NE(stmt->pCqOptions, nullptr);
  expectValue(stmt->pCqOptions->pType, TSDB_DATA_TYPE_BINARY, "CQ");
  expectValue(stmt->pCqOptions->pStart, TSDB_DATA_TYPE_BINARY, "2022-01-01 00:00:00");
  expectValue(stmt->pCqOptions->pInterval, TSDB_DATA_TYPE_BIGINT, "5s");
  expectValue(stmt->pCqOptions->pDelay, TSDB_DATA_TYPE_BIGINT, "2");
  EXPECT_EQ(stmt->pCqOptions->pEnd, nullptr);
  const auto* select = (const SSelectStmt*)stmt->pQuery;
  ASSERT_EQ(nodeType(select), QUERY_NODE_SELECT_STMT);
  EXPECT_EQ(nodeType(nodesListGetNode(select->pProjectionList, 0)), QUERY_NODE_COLUMN);
  ASSERT_EQ(nodeType(select->pWhere), QUERY_NODE_OPERATOR);
  const auto* op = (const SOperatorNode*)select->pWhere;
  EXPECT_EQ(nodeType(op->pLeft), QUERY_NODE_COLUMN);
  expectWindowParam(op->pRight, CQ_WINDOW_PARAM_START);

  query = parseCqSql("CREATE TOPIC mycq OPTIONS (start(-1), delay(10), type('cq'), interval(1000)) AS SELECT c1 FROM t1");
  ASSERT_NE(query, nullptr);
  stmt = (const SCreateTopicStmt*)query->pRoot;
  ASSERT_NE(stmt->pCqOptions, nullptr);
  expectValue(stmt->pCqOptions->pStart, TSDB_DATA_TYPE_BIGINT, "-1");
  expectValue(stmt->pCqOptions->pInterval, TSDB_DATA_TYPE_BIGINT, "1000");
  expectValue(stmt->pCqOptions->pDelay, TSDB_DATA_TYPE_BIGINT, "10");
  select = (const SSelectStmt*)stmt->pQuery;
  ASSERT_EQ(nodeType(select), QUERY_NODE_SELECT_STMT);
  EXPECT_EQ(nodeType(nodesListGetNode(select->pProjectionList, 0)), QUERY_NODE_COLUMN);
  EXPECT_EQ(select->pWhere, nullptr);
}

TEST_F(ParserCqTest, invalidOptions) {
  const char* options[] = {
      "start(1), interval(10m), delay(0)",
      "type('cq'), interval(10m), delay(0)",
      "type('cq'), start(1), delay(0)",
      "type('cq'), start(1), interval(10m)",
      "type('wal'), start(1), interval(10m), delay(0)",
      "type(cq), start(1), interval(10m), delay(0)",
      "type('cq'), start(1), interval(10m), delay(0), delay(2)",
      "type('cq'), start(1), interval(10m), delay(0), type('CQ')",
      "type('cq'), start(1), interval(10m), delay(0), start(3)",
      "type('cq'), start(1), interval(10m), delay(0), end(2), end(3)",
      "type('cq'), start(1), interval(10m), delay(0), interval(20m)",
      "type('cq'), start(1), interval(10m), delay(0), extra(1)",
      "type('cq'), start(1), interval(?), delay(0)",
      "type('cq'), start(1), interval(10m), delay(-1)",
      "type('cq'), start(1), interval(10m), delay(1.5)",
      "type('cq'), start(1.5), interval(10m), delay(0)",
      "type('cq'), start(1), interval('10z'), delay(0)",
  };
  for (const char* option : options) {
    SCOPED_TRACE(option);
    std::string sql = std::string("CREATE TOPIC mycq OPTIONS (") + option + ") AS SELECT c1 FROM t1";
    EXPECT_EQ(parseCqSql(sql.c_str(), TSDB_CODE_PAR_SYNTAX_ERROR), nullptr);
  }
  EXPECT_EQ(parseCqSql("CREATE TOPIC mycq WITH OPTIONS (type('cq'), start(1), interval(10m), delay(0)) AS SELECT c1 FROM t1",
                       TSDB_CODE_PAR_SYNTAX_ERROR), nullptr);
  EXPECT_EQ(parseCqSql("CREATE TOPIC mycq OPTIONS (type('cq'), start(1), interval(10m), delay(0)) "
                       "AS (SELECT c1 FROM t1) DELETE", TSDB_CODE_PAR_SYNTAX_ERROR), nullptr);

  std::array<char, 1024> message = {};
  SParseContext context = makeParseContext(
      "CREATE TOPIC mycq OPTIONS (type('cq'), start(1), interval(?), delay(0)) AS SELECT c1 FROM t1", message);
  SStmtCallback callback = {};
  context.pStmtCb = &callback;
  SQuery* prepared = nullptr;
  EXPECT_EQ(parse(&context, &prepared), TSDB_CODE_PAR_SYNTAX_ERROR);
  QueryGuard preparedGuard(prepared, qDestroyQuery);
  EXPECT_EQ(preparedGuard, nullptr);
}

TEST_F(ParserCqTest, cloneAndJsonPreserveOriginalQueryAndMarkerKinds) {
  char sql[] =
      "CREATE TOPIC IF NOT EXISTS mycq OPTIONS (type('cq'), start(1), end('2022-01-01'), interval(10m), delay(0)) "
      "AS /* _cqstart */ (SELECT _cqstart AS window_start, '_cqend', `_cqstart`, t1._cqend, `a``b` "
      "FROM (SELECT * FROM t1 LIMIT 2) t1 WHERE ts < _CQEND UNION ALL SELECT ts, ts, ts, ts, ts FROM t2 LIMIT 10) "
      "/* trailing _cqend */; SELECT 1";
  const char* body =
      "/* _cqstart */ (SELECT _cqstart AS window_start, '_cqend', `_cqstart`, t1._cqend, `a``b` "
      "FROM (SELECT * FROM t1 LIMIT 2) t1 WHERE ts < _CQEND UNION ALL SELECT ts, ts, ts, ts, ts FROM t2 LIMIT 10) "
      "/* trailing _cqend */";
  auto query = parseCqSql(sql);
  ASSERT_NE(query, nullptr);
  const auto* original = (const SCreateTopicStmt*)query->pRoot;
  std::memset(sql, 0, sizeof(sql));
  EXPECT_STREQ(original->pQuerySql, body);
  auto clone = cloneNode(query->pRoot);
  ASSERT_NE(clone, nullptr);
  EXPECT_NE(((const SCreateTopicStmt*)clone.get())->pQuerySql, original->pQuerySql);
  EXPECT_NE(((const SCreateTopicStmt*)clone.get())->pCqOptions, original->pCqOptions);
  EXPECT_NE(((const SCreateTopicStmt*)clone.get())->pQuery, original->pQuery);
  query.reset();
  auto restored = roundTripNode(clone.get());
  ASSERT_NE(restored, nullptr);

  for (const SNode* root : {clone.get(), restored.get()}) {
    ASSERT_EQ(nodeType(root), QUERY_NODE_CREATE_TOPIC_STMT);
    const auto* stmt = (const SCreateTopicStmt*)root;
    ASSERT_NE(stmt->pCqOptions, nullptr);
    EXPECT_TRUE(stmt->ignoreExists);
    EXPECT_STREQ(stmt->topicName, "mycq");
    expectValue(stmt->pCqOptions->pType, TSDB_DATA_TYPE_BINARY, "cq");
    expectValue(stmt->pCqOptions->pStart, TSDB_DATA_TYPE_UBIGINT, "1");
    expectValue(stmt->pCqOptions->pEnd, TSDB_DATA_TYPE_BINARY, "2022-01-01");
    expectValue(stmt->pCqOptions->pInterval, TSDB_DATA_TYPE_BIGINT, "10m");
    expectValue(stmt->pCqOptions->pDelay, TSDB_DATA_TYPE_BIGINT, "0");
    EXPECT_STREQ(stmt->pQuerySql, body);
    ASSERT_EQ(nodeType(stmt->pQuery), QUERY_NODE_SET_OPERATOR);
    const auto* set = (const SSetOperator*)stmt->pQuery;
    EXPECT_EQ(set->opType, SET_OP_TYPE_UNION_ALL);
    ASSERT_EQ(nodeType(set->pLimit), QUERY_NODE_LIMIT);
    EXPECT_STREQ(((const SLimitNode*)set->pLimit)->limit->literal, "10");
    const SNode* first = set->pOperands == nullptr ? set->pLeft : nodesListGetNode(set->pOperands, 0);
    ASSERT_EQ(nodeType(first), QUERY_NODE_SELECT_STMT);
    const auto* select = (const SSelectStmt*)first;
    ASSERT_EQ(LIST_LENGTH(select->pProjectionList), 5);
    const SNode* marker = nodesListGetNode(select->pProjectionList, 0);
    expectWindowParam(marker, CQ_WINDOW_PARAM_START);
    ASSERT_EQ(nodeType(marker), QUERY_NODE_CQ_WINDOW_PARAM);
    EXPECT_TRUE(((const SExprNode*)marker)->asAlias);
    EXPECT_STREQ(((const SExprNode*)marker)->userAlias, "window_start");
    expectValue(nodesListGetNode(select->pProjectionList, 1), TSDB_DATA_TYPE_BINARY, "_cqend");
    for (int32_t index = 2; index < 5; ++index) {
      EXPECT_EQ(nodeType(nodesListGetNode(select->pProjectionList, index)), QUERY_NODE_COLUMN);
    }
    ASSERT_EQ(nodeType(select->pWhere), QUERY_NODE_OPERATOR);
    expectWindowParam(((const SOperatorNode*)select->pWhere)->pRight, CQ_WINDOW_PARAM_END);
    ASSERT_EQ(nodeType(select->pFromTable), QUERY_NODE_TEMP_TABLE);
    const SNode* inner = ((const STempTableNode*)select->pFromTable)->pSubquery;
    ASSERT_EQ(nodeType(inner), QUERY_NODE_SELECT_STMT);
    ASSERT_NE(((const SSelectStmt*)inner)->pLimit, nullptr);
    EXPECT_STREQ(((const SSelectStmt*)inner)->pLimit->limit->literal, "2");
  }
}

TEST_F(ParserCqTest, ordinaryColumnNamesAndTopicCodec) {
  auto query = parseCqSql("SELECT delay, _cqstart, _cqend, t1._cqstart, `_cqend` FROM t1");
  ASSERT_NE(query, nullptr);
  ASSERT_EQ(nodeType(query->pRoot), QUERY_NODE_SELECT_STMT);
  const auto* select = (const SSelectStmt*)query->pRoot;
  ASSERT_EQ(LIST_LENGTH(select->pProjectionList), 5);
  for (int32_t index = 0; index < 5; ++index) {
    EXPECT_EQ(nodeType(nodesListGetNode(select->pProjectionList, index)), QUERY_NODE_COLUMN);
  }

  query = parseCqSql("CREATE TOPIC IF NOT EXISTS plain WITH META AS STABLE test.st1 WHERE tag1 > 0");
  ASSERT_NE(query, nullptr);
  auto copy = cloneNode(query->pRoot);
  auto restored = roundTripNode(query->pRoot);
  query.reset();
  for (const SNode* root : {copy.get(), restored.get()}) {
    ASSERT_NE(root, nullptr);
    ASSERT_EQ(nodeType(root), QUERY_NODE_CREATE_TOPIC_STMT);
    const auto* stmt = (const SCreateTopicStmt*)root;
    EXPECT_TRUE(stmt->ignoreExists);
    EXPECT_STREQ(stmt->topicName, "plain");
    EXPECT_STREQ(stmt->subDbName, "test");
    EXPECT_STREQ(stmt->subSTbName, "st1");
    EXPECT_EQ(stmt->withMeta, 1);
    EXPECT_EQ(nodeType(stmt->pWhere), QUERY_NODE_OPERATOR);
    EXPECT_EQ(stmt->pCqOptions, nullptr);
    EXPECT_EQ(stmt->pQuerySql, nullptr);
  }

  const std::string legacy = "{\"NodeType\":\"" + std::to_string(QUERY_NODE_CREATE_TOPIC_STMT) +
      "\",\"Name\":\"CreateTopicStmt\",\"CreateTopicStmt\":{\"TopicName\":\"legacy\",\"SubscribeDbName\":\"test\","
      "\"IgnoreExists\":true}}";
  SNode* legacyRoot = nullptr;
  ASSERT_EQ(nodesStringToNode(legacy.c_str(), &legacyRoot), TSDB_CODE_SUCCESS);
  NodeGuard legacyGuard(legacyRoot, nodesDestroyNode);
  ASSERT_NE(legacyGuard, nullptr);
  ASSERT_EQ(nodeType(legacyRoot), QUERY_NODE_CREATE_TOPIC_STMT);
  const auto* legacyTopic = (const SCreateTopicStmt*)legacyRoot;
  EXPECT_STREQ(legacyTopic->topicName, "legacy");
  EXPECT_STREQ(legacyTopic->subDbName, "test");
  EXPECT_TRUE(legacyTopic->ignoreExists);
  EXPECT_EQ(legacyTopic->pCqOptions, nullptr);
  EXPECT_EQ(legacyTopic->pQuerySql, nullptr);
}

TEST_F(ParserCqTest, createsLocalSourceThroughBothEntrypoints) {
  const char* sql =
      "CREATE TOPIC mycq OPTIONS (type('cq'), start(1), interval(10m), delay(0)) "
      "AS SELECT _cqstart, T1.C1 FROM T1 WHERE ts >= _cqstart OR ts < _cqend";
  for (bool async : {false, true}) {
    auto query = analyseCqSql(sql, async);
    ASSERT_NE(query, nullptr);
    ASSERT_NE(query->pCmdMsg, nullptr);
    EXPECT_EQ(query->msgType, TDMT_MND_CQ_CREATE);
    SCqCreateReq request = {};
    ASSERT_EQ(tDeserializeSCqCreateReq(query->pCmdMsg->pMsg, query->pCmdMsg->msgLen, &request), TSDB_CODE_SUCCESS);
    EXPECT_STREQ(request.definition.querySql, strstr(sql, "SELECT"));
    ASSERT_EQ(taosArrayGetSize(request.definition.sourceBindings), 1);
    const auto* binding = (const SCqSourceBinding*)taosArrayGet(request.definition.sourceBindings, 0);
    EXPECT_EQ(binding->bindingId, 1);
    EXPECT_STREQ(binding->database, "0.test");
    EXPECT_STREQ(binding->originalName, "`t1`");
    EXPECT_GT(binding->dbUid, 0);
    EXPECT_GT(binding->tableUid, 0);
    EXPECT_EQ(binding->dbUid, request.definition.ownerDbUid);
    const auto* rawTable = (SRealTableNode*)((SSelectStmt*)((SCreateTopicStmt*)query->pRoot)->pQuery)->pFromTable;
    auto clonedTable = cloneNode((const SNode*)rawTable);
    auto restoredTable = roundTripNode((const SNode*)rawTable);
    EXPECT_EQ(((SRealTableNode*)clonedTable.get())->cqBindingId, binding->bindingId);
    EXPECT_EQ(((SRealTableNode*)restoredTable.get())->cqBindingId, binding->bindingId);
    tFreeSCqCreateReq(&request);
  }
}

TEST_F(ParserCqTest, preservesEscapedOriginalIdentifiers) {
  g_mockCatalogService->createTableBuilder("test", "a`b", TSDB_NORMAL_TABLE, 2)
      .setVgid(2).addColumn("ts", TSDB_DATA_TYPE_TIMESTAMP).addColumn("c1", TSDB_DATA_TYPE_INT).done();
  const char* sql = "CREATE TOPIC mycq OPTIONS(type('cq'),start(1),interval(1s),delay(0)) "
                    "AS /*Keep CASE*/ SELECT C1 AS `A``B`, _cqstart FROM `a``b`";
  for (bool async : {false, true}) {
    auto query = analyseCqSql(sql, async);
    ASSERT_NE(query, nullptr);
    ASSERT_NE(query->pCmdMsg, nullptr);
    SCqCreateReq request = {};
    ASSERT_EQ(tDeserializeSCqCreateReq(query->pCmdMsg->pMsg, query->pCmdMsg->msgLen, &request), TSDB_CODE_SUCCESS);
    EXPECT_STREQ(request.definition.querySql, strstr(sql, "/*Keep"));
    EXPECT_STREQ(request.auditSql, sql);
    ASSERT_EQ(taosArrayGetSize(request.definition.sourceBindings), 1);
    EXPECT_STREQ(((SCqSourceBinding*)taosArrayGet(request.definition.sourceBindings, 0))->originalName, "`a``b`");
    tFreeSCqCreateReq(&request);
  }
}

TEST_F(ParserCqTest, acceptsGeneralQueriesWithoutMaterialization) {
  const char* bodies[] = {
      "SELECT count(*), max(c1) FROM t1",
      "SELECT * FROM (SELECT * FROM t1 LIMIT 2) derived LIMIT 1",
      "SELECT ts FROM t1 UNION ALL SELECT ts FROM t1",
      "SELECT CASE WHEN ts >= _cqstart THEN _cqend ELSE now() END FROM t1",
      "SELECT now(), today(), curdate(), curtime(), current_timestamp(), unix_timestamp()",
      "SELECT ts FROM t1 WHERE ts IN (_cqstart, _cqend)",
      "SELECT ts FROM t1 WHERE EXISTS (SELECT ts FROM t3 WHERE c1 > 0)",
      "SELECT * FROM TEXT (ts timestamp, c1 int) VALUES (_cqstart, 1) (_cqend, 2) inline_data",
      "SELECT * FROM FILE('/cq-does-not-exist.csv', 'ts timestamp,c1 int') file_data",
      "SELECT interp(c1) FROM t1 RANGE(_cqstart, _cqend) EVERY(1s) FILL(NULL)",
      "SELECT _wstart, first(ts) FROM t1 WHERE ts >= _cqstart AND ts < _cqend INTERVAL(1s) FILL(VALUE,_cqstart)",
      "SELECT * FROM TABLE(time_align(TABLE t1))",
  };
  for (bool async : {false, true}) {
    for (const char* body : bodies) {
      SCOPED_TRACE(body);
      std::string sql = "CREATE TOPIC mycq OPTIONS(type('cq'),start(1),interval(1s),delay(0)) AS ";
      sql += body;
      auto query = analyseCqSql(sql.c_str(), async);
      ASSERT_NE(query, nullptr);
      EXPECT_NE(query->pCmdMsg, nullptr);
      EXPECT_EQ(query->pPrevRoot, nullptr);
      EXPECT_EQ(query->pPostRoot, nullptr);
    }
  }
}

TEST_F(ParserCqTest, derivesInnerQueryPrecision) {
  for (int8_t precision : {TSDB_TIME_PRECISION_MILLI, TSDB_TIME_PRECISION_MICRO, TSDB_TIME_PRECISION_NANO}) {
    std::string table = "cq_precision_" + std::to_string(precision);
    g_mockCatalogService->createTableBuilder("test", table, TSDB_NORMAL_TABLE, 2)
        .setVgid(2).setPrecision(precision).addColumn("ts", TSDB_DATA_TYPE_TIMESTAMP)
        .addColumn("c1", TSDB_DATA_TYPE_INT).done();
    for (bool async : {false, true}) {
      std::string sql = "CREATE TOPIC mycq OPTIONS(type('cq'),start(1),interval(1s),delay(1)) AS SELECT ts FROM " + table;
      auto query = analyseCqSql(sql.c_str(), async);
      ASSERT_NE(query, nullptr);
      ASSERT_NE(query->pCmdMsg, nullptr);
      SCqCreateReq request = {};
      ASSERT_EQ(tDeserializeSCqCreateReq(query->pCmdMsg->pMsg, query->pCmdMsg->msgLen, &request), TSDB_CODE_SUCCESS);
      EXPECT_EQ(request.definition.precision, precision);
      EXPECT_EQ(request.definition.start, precision == 0 ? 1 : precision == 1 ? 1000 : 1000000);
      EXPECT_EQ(request.definition.delayTicks, request.definition.start * 1000);
      tFreeSCqCreateReq(&request);
    }
  }
}

TEST_F(ParserCqTest, checksEverySourceAndCreatePrivilege) {
  const char* bodies[] = {
      "SELECT ts FROM t1 UNION ALL SELECT ts FROM t3",
      "SELECT (SELECT max(c1) FROM t3) FROM t1",
      "SELECT ts FROM t1 WHERE EXISTS (SELECT ts FROM t3)",
  };
  for (bool async : {false, true}) {
    for (const char* body : bodies) {
      std::string sql = "CREATE TOPIC mycq OPTIONS(type('cq'),start(1),interval(1s),delay(0)) AS ";
      sql += body;
      g_mockCatalogService->denyPrivilege(PRIV_TBL_SELECT, "t3");
      auto denied = analyseCqSql(sql.c_str(), async, TSDB_CODE_PAR_PERMISSION_DENIED, false);
      EXPECT_TRUE(denied == nullptr || denied->pCmdMsg == nullptr);
      g_mockCatalogService->clearDeniedPrivilege();
    }
    g_mockCatalogService->denyPrivilege(PRIV_TOPIC_CREATE);
    auto denied = analyseCqSql(
        "CREATE TOPIC mycq OPTIONS(type('cq'),start(1),interval(1s),delay(0)) AS SELECT ts FROM t1", async,
        TSDB_CODE_PAR_PERMISSION_DENIED, false);
    EXPECT_TRUE(denied == nullptr || denied->pCmdMsg == nullptr);
    g_mockCatalogService->clearDeniedPrivilege();
  }
}

TEST_F(ParserCqTest, authenticatesCopiesWithoutPersistingRowConditions) {
  for (bool async : {false, true}) {
    auto filter = parseCqSql("SELECT ts FROM t1 WHERE c1 > 2");
    ASSERT_NE(filter, nullptr);
    SNode* condition = ((SSelectStmt*)filter->pRoot)->pWhere;
    g_mockCatalogService->setAuthCondition(condition);
    auto query = analyseCqSql(
        "CREATE TOPIC mycq OPTIONS(type('cq'),start(1),interval(1s),delay(0)) AS SELECT * FROM t1", async, 0, false);
    g_mockCatalogService->setAuthCondition(nullptr);
    ASSERT_NE(query, nullptr);
    ASSERT_NE(query->pCmdMsg, nullptr);
    auto* select = (SSelectStmt*)((SCreateTopicStmt*)query->pRoot)->pQuery;
    EXPECT_EQ(select->pWhere, nullptr);
    EXPECT_EQ(LIST_LENGTH(select->pProjectionList), 1);
    EXPECT_STREQ(((SColumnNode*)nodesListGetNode(select->pProjectionList, 0))->colName, "*");
    SCqCreateReq request = {};
    ASSERT_EQ(tDeserializeSCqCreateReq(query->pCmdMsg->pMsg, query->pCmdMsg->msgLen, &request), 0);
    EXPECT_STREQ(request.definition.querySql, "SELECT * FROM t1");
    tFreeSCqCreateReq(&request);
  }
}

TEST_F(ParserCqTest, bindsCanonicalExternalNamespaces) {
  FederatedGuard federated;
  std::vector<MockCatalogService::MockExtColDef> columns = {
      {"ts", TSDB_DATA_TYPE_TIMESTAMP, true, false}, {"id", TSDB_DATA_TYPE_BIGINT, false, true}};
  g_mockCatalogService->createExtSource("cq_pg", EXT_SOURCE_POSTGRESQL, "host", 5432, "test_user", "remote_db", "public");
  g_mockCatalogService->createExtTable("cq_pg", "", "", "records", columns, TSDB_TIME_PRECISION_MICRO);
  g_mockCatalogService->createExtTable("cq_pg", "custom", "", "records", columns, TSDB_TIME_PRECISION_MICRO);
  g_mockCatalogService->createExtSource("cq_sqlserver", EXT_SOURCE_SQLSERVER, "host", 1433, "test_user", "remote_db", "public");
  g_mockCatalogService->createExtTable("cq_sqlserver", "remote_db", "custom", "records", columns, TSDB_TIME_PRECISION_MICRO);
  for (const char* path : {"cq_pg.records", "cq_pg.custom.records", "cq_sqlserver.remote_db.custom.records"}) {
    std::string sql = "CREATE TOPIC mycq OPTIONS(type('cq'),start(1),interval(1s),delay(0)) AS SELECT ts FROM ";
    sql += path;
    auto query = analyseCqSql(sql.c_str(), true);
    ASSERT_NE(query, nullptr);
    ASSERT_NE(query->pCmdMsg, nullptr);
    SCqCreateReq request = {};
    ASSERT_EQ(tDeserializeSCqCreateReq(query->pCmdMsg->pMsg, query->pCmdMsg->msgLen, &request), TSDB_CODE_SUCCESS);
    ASSERT_EQ(taosArrayGetSize(request.definition.sourceBindings), 1);
    const auto* binding = (SCqSourceBinding*)taosArrayGet(request.definition.sourceBindings, 0);
    EXPECT_EQ(binding->sourceKind, CQ_SOURCE_EXTERNAL_TABLE);
    EXPECT_GT(binding->sourceInstanceId, 0);
    EXPECT_STREQ(binding->database, "remote_db");
    EXPECT_STREQ(binding->schema, strstr(path, "custom") ? "custom" : "public");
    EXPECT_STREQ(binding->table, "records");
    EXPECT_EQ(request.definition.ownerDbUid, 0);
    EXPECT_EQ(request.definition.precision, TSDB_TIME_PRECISION_MICRO);
    tFreeSCqCreateReq(&request);
  }
}

TEST_F(ParserCqTest, persistsExternalUseContextForServerRevalidation) {
  FederatedGuard federated;
  std::vector<MockCatalogService::MockExtColDef> columns = {
      {"ts", TSDB_DATA_TYPE_TIMESTAMP, true, false}, {"id", TSDB_DATA_TYPE_BIGINT, false, true}};
  g_mockCatalogService->createExtSource("cq_use", EXT_SOURCE_SQLSERVER, "host", 1433, "test_user", "use_db",
                                        "use_schema");
  g_mockCatalogService->createExtTable("cq_use", "", "", "records", columns, TSDB_TIME_PRECISION_MICRO);
  auto query = analyseCqSql(
      "CREATE TOPIC mycq OPTIONS(type('cq'),start(1),interval(1s),delay(0)) AS SELECT ts FROM cq_use.records", true,
      TSDB_CODE_SUCCESS, true, true, "cq_use", "use_db", "use_schema");
  ASSERT_NE(query, nullptr);
  ASSERT_NE(query->pCmdMsg, nullptr);
  SCqCreateReq request = {};
  ASSERT_EQ(tDeserializeSCqCreateReq(query->pCmdMsg->pMsg, query->pCmdMsg->msgLen, &request), 0);
  EXPECT_STREQ(request.definition.externalSource, "cq_use");
  EXPECT_STREQ(request.definition.externalNs1, "use_db");
  EXPECT_STREQ(request.definition.externalNs2, "use_schema");
  ASSERT_EQ(taosArrayGetSize(request.definition.sourceBindings), 1);
  const auto* binding = (SCqSourceBinding*)taosArrayGet(request.definition.sourceBindings, 0);
  EXPECT_STREQ(binding->database, "use_db");
  EXPECT_STREQ(binding->schema, "use_schema");
  tFreeSCqCreateReq(&request);
}

TEST_F(ParserCqTest, executionRejectsRecreatedLocalSourceIdentity) {
  SCqSourceBinding binding = {};
  binding.sourceKind = CQ_SOURCE_LOCAL_TABLE;
  binding.dbUid = 10;
  binding.tableUid = 20;
  binding.suid = 0;
  binding.tableType = TSDB_NORMAL_TABLE;
  tstrncpy(binding.database, "1.test", sizeof(binding.database));
  tstrncpy(binding.table, "t1", sizeof(binding.table));
  EXPECT_EQ(qValidateCqExecutionLocalBinding(&binding, CQ_SOURCE_LOCAL_TABLE, 10, 20, 0,
                                             TSDB_NORMAL_TABLE, "1.test", "t1"),
            TSDB_CODE_SUCCESS);
  EXPECT_EQ(qValidateCqExecutionLocalBinding(&binding, CQ_SOURCE_LOCAL_TABLE, 10, 21, 0,
                                             TSDB_NORMAL_TABLE, "1.test", "t1"),
            TSDB_CODE_TMQ_CQ_STALE_STATE);

  SCqSourceBinding external = {};
  external.sourceKind = CQ_SOURCE_EXTERNAL_TABLE;
  external.sourceInstanceId = 30;
  tstrncpy(external.sourceName, "src", sizeof(external.sourceName));
  tstrncpy(external.database, "db", sizeof(external.database));
  tstrncpy(external.schema, "schema", sizeof(external.schema));
  tstrncpy(external.table, "metrics", sizeof(external.table));
  EXPECT_EQ(qValidateCqExecutionExternalBinding(&external, 30, "src", "db", "schema", "metrics"),
            TSDB_CODE_SUCCESS);
  EXPECT_EQ(qValidateCqExecutionExternalBinding(&external, 31, "src", "db", "schema", "metrics"),
            TSDB_CODE_TMQ_CQ_STALE_STATE);
  EXPECT_EQ(qValidateCqExecutionExternalBinding(&external, 30, "src", "db", "other", "metrics"),
            TSDB_CODE_TMQ_CQ_STALE_STATE);
}

TEST_F(ParserCqTest, executionRejectsSameNameTableReplacement) {
  g_mockCatalogService->createTableBuilder("test", "cq_exec_rebind", TSDB_NORMAL_TABLE, 2)
      .setVgid(2)
      .addColumn("ts", TSDB_DATA_TYPE_TIMESTAMP)
      .addColumn("c1", TSDB_DATA_TYPE_INT)
      .done();
  auto created = analyseCqSql(
      "CREATE TOPIC cq_exec_rebind OPTIONS(type('cq'),start(1),interval(1s),delay(0)) "
      "AS SELECT ts FROM cq_exec_rebind",
      true);
  ASSERT_NE(created, nullptr);
  ASSERT_NE(created->pCmdMsg, nullptr);
  SCqCreateReq request = {};
  ASSERT_EQ(tDeserializeSCqCreateReq(created->pCmdMsg->pMsg, created->pCmdMsg->msgLen, &request), 0);
  SQuery* first = nullptr;
  ASSERT_EQ(prepareCqExecution(&request.definition, "SELECT ts FROM cq_exec_rebind", &first), 0);
  qDestroyQuery(first);

  g_mockCatalogService->createTableBuilder("test", "cq_exec_rebind", TSDB_NORMAL_TABLE, 2)
      .setVgid(2)
      .addColumn("ts", TSDB_DATA_TYPE_TIMESTAMP)
      .addColumn("c1", TSDB_DATA_TYPE_INT)
      .done();
  SQuery* second = nullptr;
  EXPECT_EQ(prepareCqExecution(&request.definition, "SELECT ts FROM cq_exec_rebind", &second),
            TSDB_CODE_TMQ_CQ_STALE_STATE);
  EXPECT_EQ(second, nullptr);
  tFreeSCqCreateReq(&request);
}

TEST_F(ParserCqTest, executionExternalBindingRecorderRejectsIdentityAndNamespaceChanges) {
  SCqDefinition definition{};
  cqInitDefinition(&definition);
  SCqSourceBinding binding{};
  binding.bindingId = 1;
  binding.sourceKind = CQ_SOURCE_EXTERNAL_TABLE;
  binding.sourceInstanceId = 30;
  tstrncpy(binding.sourceName, "src", sizeof(binding.sourceName));
  tstrncpy(binding.database, "db", sizeof(binding.database));
  tstrncpy(binding.schema, "schema", sizeof(binding.schema));
  tstrncpy(binding.table, "metrics", sizeof(binding.table));
  definition.sourceBindings = taosArrayInit(1, sizeof(binding));
  ASSERT_NE(definition.sourceBindings, nullptr);
  ASSERT_NE(taosArrayPush(definition.sourceBindings, &binding), nullptr);

  SCqParseContext cqContext = {};
  cqContext.mode = CQ_QUERY_EXECUTE;
  cqContext.pDefinition = &definition;
  SParseContext parseContext{};
  parseContext.pCqContext = &cqContext;
  SRealTableNode table{};
  table.cqBindingId = 1;
  tstrncpy(table.table.tableName, "metrics", sizeof(table.table.tableName));
  SExtSourceInfo source{};
  source.sourceInstanceId = 30;
  tstrncpy(source.source_name, "src", sizeof(source.source_name));
  SExtTableNode external{};
  tstrncpy(external.sourceName, "src", sizeof(external.sourceName));
  tstrncpy(external.table.dbName, "db", sizeof(external.table.dbName));
  tstrncpy(external.schemaName, "schema", sizeof(external.schemaName));
  tstrncpy(external.remoteTableName, "metrics", sizeof(external.remoteTableName));
  tstrncpy(external.table.tableName, "metrics", sizeof(external.table.tableName));

  EXPECT_EQ(cqRecordExternalSource(&parseContext, &table, &source, &external), TSDB_CODE_SUCCESS);
  source.sourceInstanceId = 31;
  EXPECT_EQ(cqRecordExternalSource(&parseContext, &table, &source, &external),
            TSDB_CODE_TMQ_CQ_STALE_STATE);
  source.sourceInstanceId = 30;
  tstrncpy(external.schemaName, "other_schema", sizeof(external.schemaName));
  EXPECT_EQ(cqRecordExternalSource(&parseContext, &table, &source, &external),
            TSDB_CODE_TMQ_CQ_STALE_STATE);
  cqDestroyDefinition(&definition);
}

TEST_F(ParserCqTest, persistsBareExternalTableUseContext) {
  FederatedGuard federated;
  std::vector<MockCatalogService::MockExtColDef> columns = {
      {"ts", TSDB_DATA_TYPE_TIMESTAMP, true, false}, {"id", TSDB_DATA_TYPE_BIGINT, false, true}};
  g_mockCatalogService->createExtSource("cq_bare", EXT_SOURCE_SQLSERVER, "host", 1433, "test_user", "use_db",
                                        "use_schema");
  g_mockCatalogService->createExtTable("cq_bare", "", "", "records", columns, TSDB_TIME_PRECISION_MICRO);
  g_mockCatalogService->createExtTable("cq_bare", "use_db", "use_schema", "records", columns,
                                      TSDB_TIME_PRECISION_MICRO);
  auto query = analyseCqSql(
      "CREATE TOPIC mycq OPTIONS(type('cq'),start(1),interval(1s),delay(0)) AS SELECT ts FROM records", true,
      TSDB_CODE_SUCCESS, true, true, "cq_bare", "use_db", "use_schema");
  ASSERT_NE(query, nullptr);
  ASSERT_NE(query->pCmdMsg, nullptr);
  SCqCreateReq request = {};
  ASSERT_EQ(tDeserializeSCqCreateReq(query->pCmdMsg->pMsg, query->pCmdMsg->msgLen, &request), 0);
  EXPECT_STREQ(request.definition.externalSource, "cq_bare");
  EXPECT_STREQ(request.definition.externalNs1, "use_db");
  EXPECT_STREQ(request.definition.externalNs2, "use_schema");
  ASSERT_EQ(taosArrayGetSize(request.definition.sourceBindings), 1);
  const auto* binding = (SCqSourceBinding*)taosArrayGet(request.definition.sourceBindings, 0);
  EXPECT_STREQ(binding->sourceName, "cq_bare");
  EXPECT_STREQ(binding->database, "use_db");
  EXPECT_STREQ(binding->schema, "use_schema");
  tFreeSCqCreateReq(&request);
}

TEST_F(ParserCqTest, bindsStaticVirtualDependencies) {
  g_mockCatalogService->createTableBuilder("test", "cq_virtual", TSDB_VIRTUAL_NORMAL_TABLE, 2)
      .setVgid(2).addColumn("ts", TSDB_DATA_TYPE_TIMESTAMP).addColumn("c1", TSDB_DATA_TYPE_INT).done();
  SColRef reference = {};
  reference.hasRef = true;
  reference.id = 2;
  strcpy(reference.refDbName, "test");
  strcpy(reference.refTableName, "t1");
  strcpy(reference.refColName, "c1");
  SColRef timestamp = {};
  timestamp.id = 1;
  g_mockCatalogService->setTableRefs("test", "cq_virtual", {timestamp, reference}, {});
  for (bool async : {false, true}) {
    auto query = analyseCqSql(
        "CREATE TOPIC mycq OPTIONS(type('cq'),start(1),interval(1s),delay(0)) AS SELECT * FROM cq_virtual", async);
    ASSERT_NE(query, nullptr);
    ASSERT_NE(query->pCmdMsg, nullptr);
    SCqCreateReq request = {};
    ASSERT_EQ(tDeserializeSCqCreateReq(query->pCmdMsg->pMsg, query->pCmdMsg->msgLen, &request), TSDB_CODE_SUCCESS);
    ASSERT_EQ(taosArrayGetSize(request.definition.sourceBindings), 2);
    const auto* dependency = (SCqSourceBinding*)taosArrayGet(request.definition.sourceBindings, 1);
    EXPECT_EQ(dependency->parentBindingId, 1);
    EXPECT_STREQ(dependency->table, "t1");
    EXPECT_GT(dependency->tableUid, 0);
    tFreeSCqCreateReq(&request);
  }
}

TEST_F(ParserCqTest, bindsViewDependenciesWithOwnerContext) {
  g_mockCatalogService->createView("test", "cq_view", "select ts, c1 from t1");
  auto query = analyseCqSql(
      "CREATE TOPIC mycq OPTIONS(type('cq'),start(1),interval(1s),delay(0)) AS SELECT * FROM cq_view", true);
  ASSERT_NE(query, nullptr);
  ASSERT_NE(query->pCmdMsg, nullptr);
  SCqCreateReq request = {};
  ASSERT_EQ(tDeserializeSCqCreateReq(query->pCmdMsg->pMsg, query->pCmdMsg->msgLen, &request), TSDB_CODE_SUCCESS);
  ASSERT_EQ(taosArrayGetSize(request.definition.sourceBindings), 2);
  const auto* view = (SCqSourceBinding*)taosArrayGet(request.definition.sourceBindings, 0);
  const auto* source = (SCqSourceBinding*)taosArrayGet(request.definition.sourceBindings, 1);
  EXPECT_EQ(view->sourceKind, CQ_SOURCE_LOCAL_VIEW);
  EXPECT_GT(view->tableUid, 0);
  EXPECT_EQ(source->parentBindingId, view->bindingId);
  EXPECT_STREQ(source->table, "t1");
  tFreeSCqCreateReq(&request);
}

TEST_F(ParserCqTest, bindsDelayedExternalDependenciesToEachVirtualOccurrence) {
  FederatedGuard federated;
  Stub stub;
  mockCqConnector(stub);
  createCqExternalVirtual("cq_vpg", "cq_vfirst");
  createCqExternalVirtual("cq_vpg", "cq_vsecond");
  for (bool async : {false, true}) {
    for (const char* body : {"SELECT * FROM cq_vfirst",
                            "SELECT c1 FROM cq_vfirst UNION ALL SELECT c1 FROM cq_vsecond",
                            "SELECT c1 FROM cq_vfirst UNION ALL SELECT c1 FROM cq_vfirst"}) {
      SCOPED_TRACE(body);
      std::string sql = "CREATE TOPIC mycq OPTIONS(type('cq'),start(1),interval(1s),delay(0)) AS ";
      auto query = analyseCqSql((sql + body).c_str(), async);
      ASSERT_NE(query, nullptr);
      ASSERT_NE(query->pCmdMsg, nullptr);
      SCqCreateReq request = {};
      ASSERT_EQ(tDeserializeSCqCreateReq(query->pCmdMsg->pMsg, query->pCmdMsg->msgLen, &request), 0);
      int32_t roots = strstr(body, "UNION") ? 2 : 1;
      ASSERT_EQ(taosArrayGetSize(request.definition.sourceBindings), roots * 2);
      for (int32_t index = 0; index < roots; ++index) {
        const auto* root = (SCqSourceBinding*)taosArrayGet(request.definition.sourceBindings, index);
        const auto* dependency = (SCqSourceBinding*)taosArrayGet(request.definition.sourceBindings, roots + index);
        EXPECT_EQ(dependency->sourceKind, CQ_SOURCE_EXTERNAL_TABLE);
        EXPECT_EQ(dependency->parentBindingId, root->bindingId);
        EXPECT_EQ(std::string(dependency->syntaxPath).find(std::string(root->syntaxPath) + "/d/"), 0);
        EXPECT_GT(dependency->sourceInstanceId, 0);
      }
      tFreeSCqCreateReq(&request);
    }
  }
}

TEST_F(ParserCqTest, rejectsExternalSnapshotCloneAndHashFailures) {
  FederatedGuard federated;
  Stub connector;
  mockCqConnector(connector);
  createCqExternalVirtual("cq_snapshot", "cq_snapshot_virtual");
  for (bool async : {false, true}) {
    for (bool failHash : {false, true}) {
      for (const char* table : {"cq_snapshot.records", "cq_snapshot_virtual"}) {
        SCOPED_TRACE(table);
        SCOPED_TRACE(async);
        SCOPED_TRACE(failHash);
        Stub failure;
        snapshotFaultCount = 0;
        snapshotHashStub = &failure;
        if (failHash) {
          failure.set(taosHashPut, failCqSchemaHash);
        } else {
          snapshotCloneCallCount = 0;
          snapshotCloneFailAt = async && strcmp(table, "cq_snapshot.records") == 0 ? 2 : 1;
          failure.set(extConnectorCloneTableSchema, failCqSchemaClone);
        }
        std::string sql = "CREATE TOPIC mycq OPTIONS(type('cq'),start(1),interval(1s),delay(0)) AS SELECT * FROM ";
        auto query = analyseCqSql((sql + table).c_str(), async, TSDB_CODE_OUT_OF_MEMORY);
        EXPECT_GT(snapshotFaultCount, 0);
        EXPECT_TRUE(query == nullptr || query->pCmdMsg == nullptr);
      }
    }
  }
}

TEST_F(ParserCqTest, preservesSystemTableSupportAndUserDatabaseOwnership) {
  for (bool async : {false, true}) {
    for (const char* table : {"information_schema.ins_databases", "performance_schema.perf_trans"}) {
      std::string body = std::string("SELECT * FROM ") + table;
      auto ordinary = analyseCqSql(body.c_str(), async);
      ASSERT_NE(ordinary, nullptr);
      std::string sql = "CREATE TOPIC mycq OPTIONS(type('cq'),start(1),interval(1s),delay(0)) AS ";
      auto query = analyseCqSql((sql + body).c_str(), async);
      ASSERT_NE(query, nullptr);
      ASSERT_NE(query->pCmdMsg, nullptr);
      SCqCreateReq request = {};
      ASSERT_EQ(tDeserializeSCqCreateReq(query->pCmdMsg->pMsg, query->pCmdMsg->msgLen, &request), 0);
      ASSERT_EQ(taosArrayGetSize(request.definition.sourceBindings), 1);
      const auto* binding = (SCqSourceBinding*)taosArrayGet(request.definition.sourceBindings, 0);
      EXPECT_EQ(binding->sourceKind, CQ_SOURCE_SYSTEM_TABLE);
      EXPECT_EQ(binding->tableType, TSDB_SYSTEM_TABLE);
      EXPECT_EQ(binding->dbUid, 0);
      EXPECT_EQ(binding->tableUid, 0);
      EXPECT_EQ(binding->suid, 0);
      EXPECT_EQ(binding->sourceInstanceId, 0);
      EXPECT_STREQ(binding->schema, "");
      EXPECT_STREQ(binding->sourceName, "");
      EXPECT_STREQ(request.definition.ownerDb, "");
      EXPECT_EQ(taosArrayGetSize(request.definition.databaseDependencies), 0);
      tFreeSCqCreateReq(&request);
      g_mockCatalogService->denyPrivilege(PRIV_TOPIC_CREATE);
      auto denied = analyseCqSql((sql + body).c_str(), async, TSDB_CODE_PAR_PERMISSION_DENIED, false);
      EXPECT_TRUE(denied == nullptr || denied->pCmdMsg == nullptr);
      g_mockCatalogService->clearDeniedPrivilege();
      auto deniedRead = analyseCqSql((sql + body).c_str(), async, TSDB_CODE_PAR_PERMISSION_DENIED, false, false);
      EXPECT_TRUE(deniedRead == nullptr || deniedRead->pCmdMsg == nullptr);
      auto ordinaryDenied = analyseCqSql(body.c_str(), async, TSDB_CODE_PAR_PERMISSION_DENIED, false, false);
      EXPECT_TRUE(ordinaryDenied == nullptr || ordinaryDenied->pCmdMsg == nullptr);
    }
    auto query = analyseCqSql("CREATE TOPIC mycq OPTIONS(type('cq'),start(1),interval(1s),delay(0)) AS "
                             "SELECT name FROM information_schema.ins_databases "
                             "WHERE EXISTS (SELECT ts FROM t1)", async);
    ASSERT_NE(query, nullptr);
    ASSERT_NE(query->pCmdMsg, nullptr);
    SCqCreateReq request = {};
    ASSERT_EQ(tDeserializeSCqCreateReq(query->pCmdMsg->pMsg, query->pCmdMsg->msgLen, &request), 0);
    EXPECT_STREQ(request.definition.ownerDb, "0.test");
    EXPECT_GT(request.definition.ownerDbUid, 0);
    EXPECT_EQ(taosArrayGetSize(request.definition.databaseDependencies), 1);
    tFreeSCqCreateReq(&request);
  }
}

TEST_F(ParserCqTest, preservesVirtualBindingAcrossCloneAndJson) {
  SNode* raw = nullptr;
  ASSERT_EQ(nodesMakeNode(QUERY_NODE_VIRTUAL_TABLE, &raw), 0);
  NodeGuard node(raw, nodesDestroyNode);
  auto* virtualTable = (SVirtualTableNode*)raw;
  virtualTable->cqBindingId = 23;
  SName name = {};
  name.type = TSDB_TABLE_NAME_T;
  strcpy(name.dbname, "test");
  strcpy(name.tname, "t1");
  ASSERT_EQ(g_mockCatalogService->catalogGetTableMeta(&name, &virtualTable->pMeta), 0);
  ASSERT_NE(virtualTable->pMeta, nullptr);
  auto copy = cloneNode(raw);
  ASSERT_NE(copy, nullptr);
  EXPECT_EQ(((SVirtualTableNode*)copy.get())->cqBindingId, 23);
  auto restored = roundTripNode(raw);
  ASSERT_NE(restored, nullptr);
  EXPECT_EQ(((SVirtualTableNode*)restored.get())->cqBindingId, 23);
}

TEST_F(ParserCqTest, doesNotPersistChangingExternalDynamicLeafSets) {
  FederatedGuard federated;
  Stub stub;
  mockCqConnector(stub);
  stub.set(catalogGetVstLeaves, changingCqExternalLeaves);
  stub.set(catalogAsyncGetAllMeta, cqMockVstRefLookup);
  createCqExternalVirtual("cq_dynamic_source_first", "cq_dynamic_first");
  createCqExternalVirtual("cq_dynamic_source_second", "cq_dynamic_second");
  g_mockCatalogService->createTableBuilder("test", "cq_dynamic_parent", TSDB_SUPER_TABLE, 2)
      .setVgid(2).setPrecision(TSDB_TIME_PRECISION_MICRO).setVirtualSuperTable(true, true)
      .addColumn("ts", TSDB_DATA_TYPE_TIMESTAMP).addColumn("c1", TSDB_DATA_TYPE_BIGINT).done();
  for (bool async : {false, true}) {
    leafFetchCount = 0;
    auto query = analyseCqSql("CREATE TOPIC mycq OPTIONS(type('cq'),start(1),interval(1s),delay(0)) "
                             "AS SELECT * FROM cq_dynamic_parent", async);
    ASSERT_NE(query, nullptr);
    ASSERT_NE(query->pCmdMsg, nullptr);
    EXPECT_EQ(leafFetchCount, 2);
    SCqCreateReq request = {};
    ASSERT_EQ(tDeserializeSCqCreateReq(query->pCmdMsg->pMsg, query->pCmdMsg->msgLen, &request), 0);
    ASSERT_EQ(taosArrayGetSize(request.definition.sourceBindings), 1);
    EXPECT_STREQ(((SCqSourceBinding*)taosArrayGet(request.definition.sourceBindings, 0))->table, "cq_dynamic_parent");
    tFreeSCqCreateReq(&request);
  }
}

TEST_F(ParserCqTest, doesNotPersistChangingDynamicLeafSets) {
  for (const char* table : {"cq_local_first", "cq_local_second"}) {
    g_mockCatalogService->createTableBuilder("test", table, TSDB_VIRTUAL_NORMAL_TABLE, 2)
        .setVgid(2).setPrecision(TSDB_TIME_PRECISION_MILLI)
        .addColumn("ts", TSDB_DATA_TYPE_TIMESTAMP).addColumn("c1", TSDB_DATA_TYPE_INT).done();
    SColRef timestamp = {};
    timestamp.id = 1;
    SColRef reference = {};
    reference.id = 2;
    reference.hasRef = true;
    strcpy(reference.refDbName, "test");
    strcpy(reference.refTableName, strcmp(table, "cq_local_first") == 0 ? "t1" : "t3");
    strcpy(reference.refColName, "c1");
    g_mockCatalogService->setTableRefs("test", table, {timestamp, reference}, {});
  }
  g_mockCatalogService->createTableBuilder("test", "cq_parent", TSDB_SUPER_TABLE, 2)
      .setVgid(2).setVirtualSuperTable(true, true).addColumn("ts", TSDB_DATA_TYPE_TIMESTAMP)
      .addColumn("c1", TSDB_DATA_TYPE_INT).done();
  Stub stub;
  stub.set(catalogGetVstLeaves, changingCqLeaves);
  stub.set(catalogAsyncGetAllMeta, cqMockVstRefLookup);
  for (bool async : {false, true}) {
    leafFetchCount = 0;
    auto query = analyseCqSql(
        "CREATE TOPIC mycq OPTIONS(type('cq'),start(1),interval(1s),delay(0)) AS SELECT * FROM cq_parent", async);
    ASSERT_NE(query, nullptr);
    ASSERT_NE(query->pCmdMsg, nullptr);
    EXPECT_EQ(leafFetchCount, 2);
    SCqCreateReq request = {};
    ASSERT_EQ(tDeserializeSCqCreateReq(query->pCmdMsg->pMsg, query->pCmdMsg->msgLen, &request), TSDB_CODE_SUCCESS);
    ASSERT_EQ(taosArrayGetSize(request.definition.sourceBindings), 1);
    EXPECT_STREQ(((SCqSourceBinding*)taosArrayGet(request.definition.sourceBindings, 0))->table, "cq_parent");
    tFreeSCqCreateReq(&request);
  }
}

TEST_F(ParserCqTest, validatesStaticTimesAndTextTypes) {
  const std::pair<const char*, int32_t> cases[] = {
      {"start(1),end(1),interval(1s),delay(0)", TSDB_CODE_TMQ_CQ_INVALID_TIME},
      {"start(1),interval(0s),delay(0)", TSDB_CODE_TMQ_CQ_INVALID_TIME},
      {"start(9223372036854775808),interval(1s),delay(0)", TSDB_CODE_TMQ_CQ_TIME_OVERFLOW},
      {"start(1),interval(1s),delay(9223372036854775807)", TSDB_CODE_TMQ_CQ_TIME_OVERFLOW},
  };
  for (bool async : {false, true}) {
    for (const auto& entry : cases) {
      std::string sql = "CREATE TOPIC mycq OPTIONS(type('cq'),";
      sql += entry.first;
      sql += ") AS SELECT _cqstart";
      auto query = analyseCqSql(sql.c_str(), async, entry.second);
      EXPECT_TRUE(query == nullptr || query->pCmdMsg == nullptr);
    }
    auto invalidText = analyseCqSql(
        "CREATE TOPIC mycq OPTIONS(type('cq'),start(1),interval(1s),delay(0)) AS "
        "SELECT * FROM TEXT(ts timestamp,c1 int) VALUES(_cqstart) data", async, TSDB_CODE_PAR_INVALID_COLUMNS_NUM);
    EXPECT_TRUE(invalidText == nullptr || invalidText->pCmdMsg == nullptr);
  }
}

TEST_F(ParserCqTest, rejectsPreparedParameters) {
  for (bool async : {false, true}) {
    std::array<char, 1024> message = {};
    SParseContext context = makeParseContext(
        "CREATE TOPIC mycq OPTIONS (type('cq'), start(1), interval(10m), delay(0)) AS SELECT ? FROM t1", message);
    context.async = async;
    SStmtCallback callback = {};
    context.pStmtCb = &callback;
    SQuery* syncQuery = nullptr;
    EXPECT_EQ(qParseSql(&context, &syncQuery), TSDB_CODE_TMQ_CQ_NOT_SUPPORTED) << message.data();
    QueryGuard query(syncQuery, qDestroyQuery);
    ASSERT_NE(query, nullptr);
    EXPECT_EQ(query->pCmdMsg, nullptr);
    EXPECT_EQ(query->pPrepareRoot, nullptr);
    EXPECT_EQ(query->execStage, QUERY_EXEC_STAGE_ANALYSE);
    EXPECT_EQ(query->placeholderNum, 1);
  }
}

TEST_F(ParserCqTest, parsesSeekTopicTimeLiteralsAndClonesAst) {
  auto integerQuery = parseCqSql("SEEK TOPIC cq_meter OFFSET 1640966420000");
  ASSERT_NE(integerQuery, nullptr);
  ASSERT_EQ(nodeType(integerQuery->pRoot), QUERY_NODE_SEEK_TOPIC_STMT);
  const auto* integerStmt = (const SSeekTopicStmt*)integerQuery->pRoot;
  EXPECT_STREQ(integerStmt->topicName, "cq_meter");
  ASSERT_EQ(nodeType(integerStmt->pTime), QUERY_NODE_VALUE);
  EXPECT_STREQ(((const SValueNode*)integerStmt->pTime)->literal, "1640966420000");

  std::array<char, 1024> message = {};
  SParseContext parsedContext = makeParseContext("SEEK TOPIC cq_meter OFFSET 1640966420000", message);
  SQuery* semanticQuery = nullptr;
  ASSERT_EQ(qParseSql(&parsedContext, &semanticQuery), 0) << message.data();
  QueryGuard semanticGuard(semanticQuery, qDestroyQuery);
  ASSERT_NE(semanticQuery, nullptr);
  EXPECT_EQ(nodeType(semanticQuery->pRoot), QUERY_NODE_SEEK_TOPIC_STMT);

  SNode* cloned = nullptr;
  ASSERT_EQ(nodesCloneNode(integerQuery->pRoot, &cloned), 0);
  NodeGuard cloneGuard(cloned, nodesDestroyNode);
  const auto* clonedStmt = (const SSeekTopicStmt*)cloned;
  EXPECT_STREQ(clonedStmt->topicName, integerStmt->topicName);
  ASSERT_NE(clonedStmt->pTime, integerStmt->pTime);
  EXPECT_STREQ(((const SValueNode*)clonedStmt->pTime)->literal,
               ((const SValueNode*)integerStmt->pTime)->literal);

  char* encoded = nullptr;
  ASSERT_EQ(nodesNodeToString(integerQuery->pRoot, false, &encoded, nullptr), 0);
  ASSERT_NE(encoded, nullptr);
  SNode* decodedRaw = nullptr;
  int32_t decodeCode = nodesStringToNode(encoded, &decodedRaw);
  taosMemoryFree(encoded);
  ASSERT_EQ(decodeCode, 0);
  NodeGuard decodedGuard(decodedRaw, nodesDestroyNode);
  ASSERT_NE(decodedRaw, nullptr);
  EXPECT_EQ(nodeType(decodedRaw), QUERY_NODE_SEEK_TOPIC_STMT);
  const auto* decodedStmt = (const SSeekTopicStmt*)decodedRaw;
  EXPECT_STREQ(decodedStmt->topicName, integerStmt->topicName);
  ASSERT_EQ(nodeType(decodedStmt->pTime), QUERY_NODE_VALUE);
  EXPECT_STREQ(((const SValueNode*)decodedStmt->pTime)->literal,
               ((const SValueNode*)integerStmt->pTime)->literal);

  auto stringQuery = parseCqSql("SEEK TOPIC cq_meter OFFSET '2022-01-01T00:00:20+08:00'");
  ASSERT_NE(stringQuery, nullptr);
  const auto* stringStmt = (const SSeekTopicStmt*)stringQuery->pRoot;
  ASSERT_EQ(nodeType(stringStmt->pTime), QUERY_NODE_VALUE);
  EXPECT_STREQ(((const SValueNode*)stringStmt->pTime)->literal, "2022-01-01T00:00:20+08:00");

  EXPECT_NE(parseCqSql("SEEK TOPIC cq_meter OFFSET 1.5"), nullptr);
  EXPECT_NE(parseCqSql("SEEK TOPIC cq_meter OFFSET -1"), nullptr);
}

}  // namespace ParserTest
