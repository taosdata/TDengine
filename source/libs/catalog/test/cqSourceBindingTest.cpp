#include <gtest/gtest.h>

#include "catalogInt.h"
#include "extConnector.h"
#include "stub.h"
#include "tglobal.h"
#include "tcq.h"
#include "trpc.h"

namespace {

SCqGetSourceBindingRsp sourceReply;
bool oldProtocol;
int32_t remoteCalls;
int32_t schemaCalls;

int32_t cqResponse(void** output) {
  int32_t length = oldProtocol ? tSerializeSGetExtSourceRsp(nullptr, 0, &sourceReply.source)
                              : tSerializeSCqGetSourceBindingRsp(nullptr, 0, &sourceReply);
  *output = rpcMallocCont(length);
  if (oldProtocol) tSerializeSGetExtSourceRsp(*output, length, &sourceReply.source);
  else tSerializeSCqGetSourceBindingRsp(*output, length, &sourceReply);
  return length;
}

void checkCqRequest(int32_t type, void* message, int32_t length) {
  EXPECT_EQ(type, TDMT_MND_CQ_GET_SOURCE_BINDING);
  SCqGetSourceBindingReq request = {};
  EXPECT_EQ(tDeserializeSCqGetSourceBindingReq(message, length, &request), TSDB_CODE_SUCCESS);
  EXPECT_STREQ(request.sourceName, "cq_source");
  ++remoteCalls;
}

int32_t cqRpc(void*, SEpSet*, SRpcMsg* request, SRpcMsg* response) {
  checkCqRequest(request->msgType, request->pCont, request->contLen);
  response->contLen = cqResponse(&response->pCont);
  response->code = 0;
  rpcFreeCont(request->pCont);
  return 0;
}

int32_t cqBatch(SCatalog*, int32_t, SRequestConnInfo*, SCtgTaskReq*, int32_t type, void* message, uint32_t length) {
  checkCqRequest(type, message, length);
  taosMemoryFree(message);
  return 0;
}

int32_t skipSourceCacheWrite(SCatalog*, const char*, SGetExtSourceRsp*, bool) { return 0; }
int32_t skipCapabilityCacheWrite(SCatalog*, const char*, const SExtSourceCapability*, int64_t, bool) { return 0; }
int32_t skipSchemaCacheWrite(SCatalog*, const char*, const char*, const char*, SExtTableMeta* schema, bool) {
  extConnectorFreeTableSchema(schema);
  return 0;
}

int32_t openCurrentSource(const SExtSourceCfg* config, SExtConnectorHandle** handle) {
  EXPECT_STREQ(config->host, "new-host");
  EXPECT_STREQ(config->default_database, "new_database");
  *handle = reinterpret_cast<SExtConnectorHandle*>(&sourceReply);
  return 0;
}

void closeCurrentSource(SExtConnectorHandle*) {}

int32_t fetchCurrentSchema(SExtConnectorHandle*, const SExtTableNode*, SExtTableMeta** output) {
  ++schemaCalls;
  *output = (SExtTableMeta*)taosMemoryCalloc(1, sizeof(SExtTableMeta));
  (*output)->tsPrecision = TSDB_TIME_PRECISION_NANO;
  strcpy((*output)->remoteTableName, "new_table");
  return 0;
}

class CatalogCqBindingTest : public testing::Test {
 protected:
  SCatalog catalog = {};
  SExtSourceCacheEntry cachedSource = {};
  SExtDbCache cachedDatabase = {};
  SExtTableCacheEntry cachedTable = {};
  SExtTableMeta oldSchema = {};
  bool savedFederated = false;
  bool savedExit = false;
  Stub stub;

  void SetUp() override {
    initQueryModuleMsgHandle();
    savedFederated = tsFederatedQueryEnable;
    savedExit = gCtgMgmt.exit;
    tsFederatedQueryEnable = true;
    gCtgMgmt.exit = false;
    remoteCalls = 0;
    schemaCalls = 0;
    oldProtocol = false;
    sourceReply = {};
    sourceReply.protocolVersion = CQ_PROTOCOL_VERSION;
    sourceReply.source.sourceInstanceId = 2002;
    sourceReply.source.type = EXT_SOURCE_MYSQL;
    strcpy(sourceReply.source.source_name, "cq_source");
    strcpy(sourceReply.source.host, "new-host");
    strcpy(sourceReply.source.database, "new_database");
    cachedSource.source = sourceReply.source;
    cachedSource.source.sourceInstanceId = 1001;
    strcpy(cachedSource.source.host, "old-host");
    strcpy(cachedSource.source.database, "old_database");
    catalog.pExtSourceHash = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_ENTRY_LOCK);
    cachedSource.pDbHash = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_ENTRY_LOCK);
    cachedDatabase.pTableHash = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_ENTRY_LOCK);
    auto* sourcePointer = &cachedSource;
    auto* databasePointer = &cachedDatabase;
    auto* tablePointer = &cachedTable;
    oldSchema.tsPrecision = TSDB_TIME_PRECISION_MILLI;
    strcpy(oldSchema.remoteTableName, "old_table");
    cachedTable.pMeta = &oldSchema;
    char databaseKey[TSDB_DB_NAME_LEN * 2 + 2] = {};
    ASSERT_EQ(taosHashPut(catalog.pExtSourceHash, "cq_source", strlen("cq_source"), &sourcePointer, sizeof(sourcePointer)), 0);
    ASSERT_EQ(taosHashPut(cachedSource.pDbHash, databaseKey, sizeof(databaseKey), &databasePointer, sizeof(databasePointer)), 0);
    ASSERT_EQ(taosHashPut(cachedDatabase.pTableHash, "records", strlen("records"), &tablePointer, sizeof(tablePointer)), 0);
    stub.set(rpcSendRecv, cqRpc);
    stub.set(ctgAddBatch, cqBatch);
    stub.set(ctgUpdateExtSourceEnqueue, skipSourceCacheWrite);
    stub.set(ctgUpdateExtCapEnqueue, skipCapabilityCacheWrite);
    stub.set(ctgUpdateExtTableMetaEnqueue, skipSchemaCacheWrite);
    stub.set(extConnectorOpen, openCurrentSource);
    stub.set(extConnectorClose, closeCurrentSource);
    stub.set(extConnectorGetTableSchema, fetchCurrentSchema);
  }

  void TearDown() override {
    taosHashCleanup(cachedDatabase.pTableHash);
    taosHashCleanup(cachedSource.pDbHash);
    taosHashCleanup(catalog.pExtSourceHash);
    tsFederatedQueryEnable = savedFederated;
    gCtgMgmt.exit = savedExit;
  }

  void freeSource(SExtSourceInfo* source) {
    if (source) extCapDestroy(&source->capability);
    taosMemoryFree(source);
  }
};

TEST_F(CatalogCqBindingTest, syncBypassesOldSourceAndRejectsOldProtocol) {
  SRequestConnInfo connection = {};
  SExtSourceInfo* source = nullptr;
  ASSERT_EQ(catalogSyncGetExtSourceInfo(&catalog, &connection, "cq_source", &source), 0);
  ASSERT_NE(source, nullptr);
  EXPECT_EQ(source->sourceInstanceId, 1001);
  EXPECT_EQ(remoteCalls, 0);
  freeSource(source);
  source = nullptr;
  ASSERT_EQ(catalogSyncGetCqSourceBinding(&catalog, &connection, "cq_source", &source), 0);
  ASSERT_NE(source, nullptr);
  EXPECT_EQ(source->sourceInstanceId, 2002);
  EXPECT_STREQ(source->host, "new-host");
  EXPECT_EQ(remoteCalls, 1);
  freeSource(source);
  source = nullptr;
  oldProtocol = true;
  EXPECT_NE(catalogSyncGetCqSourceBinding(&catalog, &connection, "cq_source", &source), 0);
  EXPECT_EQ(source, nullptr);
}

TEST_F(CatalogCqBindingTest, asyncPhasesUseCurrentDefinitionAndSchema) {
  SCtgJob job = {};
  job.pCtg = &catalog;
  job.cqSourceBinding = true;
  job.pTasks = taosArrayInit_s(sizeof(SCtgTask), 2);
  auto* task = (SCtgTask*)taosArrayGet(job.pTasks, 0);
  SCtgExtSourceCtx context = {};
  context.sourceName = (char*)"cq_source";
  task->pJob = &job;
  task->type = CTG_TASK_GET_EXT_SOURCE;
  task->taskCtx = &context;
  ASSERT_EQ(gCtgAsyncFps[CTG_TASK_GET_EXT_SOURCE].launchFp(task), 0);
  EXPECT_EQ(remoteCalls, 1);
  SDataBuf message = {};
  message.len = cqResponse(&message.pData);
  SCtgTaskReq request = {};
  request.pTask = task;
  request.msgIdx = -1;
  ASSERT_EQ(gCtgAsyncFps[CTG_TASK_GET_EXT_SOURCE].handleRspFp(
      &request, TDMT_MND_CQ_GET_SOURCE_BINDING, &message, 0), 0);
  rpcFreeCont(message.pData);
  auto* source = (SExtSourceInfo*)task->res;
  ASSERT_NE(source, nullptr);
  EXPECT_EQ(source->sourceInstanceId, 2002);
  SExtTableMetaReq tableRequest = {};
  strcpy(tableRequest.sourceName, "cq_source");
  strcpy(tableRequest.tableName, "records");
  job.pExtTableMetaReqs = taosArrayInit(1, sizeof(tableRequest));
  ASSERT_NE(taosArrayPush(job.pExtTableMetaReqs, &tableRequest), nullptr);
  for (bool cq : {false, true}) {
    job.cqSourceBinding = cq;
    ASSERT_EQ(ctgFetchExtTableMetas(&job), 0);
    auto* result = (SMetaRes*)taosArrayGet(job.jobRes.pExtTableMetaRsp, 0);
    ASSERT_NE(result, nullptr);
    ASSERT_EQ(result->code, 0);
    auto* schema = (SExtTableMeta*)result->pRes;
    ASSERT_NE(schema, nullptr);
    EXPECT_STREQ(schema->remoteTableName, cq ? "new_table" : "old_table");
    EXPECT_EQ(schemaCalls, cq ? 1 : 0);
    extConnectorFreeTableSchema(schema);
    taosArrayDestroy(job.jobRes.pExtTableMetaRsp);
    job.jobRes.pExtTableMetaRsp = nullptr;
  }
  freeSource(source);
  tFreeSGetExtSourceRsp((SGetExtSourceRsp*)task->msgCtx.out);
  taosMemoryFree(task->msgCtx.out);
  taosMemoryFree(task->msgCtx.target);
  taosArrayDestroy(job.pExtTableMetaReqs);
  taosArrayDestroy(job.pTasks);
}

}
