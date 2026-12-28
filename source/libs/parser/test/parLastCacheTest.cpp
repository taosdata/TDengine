/*
 * Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 *
 * This program is free software: you can use, redistribute, and/or modify
 * it under the terms of the GNU Affero General Public License, version 3
 * or later ("AGPL-3.0-or-later"), as published by the Free Software Foundation.
 */

#include "mockCatalogService.h"
#include "parTestUtil.h"
#include "systable.h"

#include <string>

using namespace std;

namespace ParserTest {

class ParserLastCacheTest : public ParserDdlTest {
 protected:
  void SetUp() override { login("root"); }
};

static void registerShowRebuildTable(const char* table) {
  const SSysTableMeta* meta = getSysTableMeta(TSDB_INFORMATION_SCHEMA_DB, table);
  ASSERT_NE(meta, nullptr);
  auto& builder = g_mockCatalogService->createTableBuilder(TSDB_INFORMATION_SCHEMA_DB, table, TSDB_SYSTEM_TABLE,
                                                           meta->colNum);
  for (int32_t i = 0; i < meta->colNum; ++i) {
    builder.addColumn(meta->schema[i].name, meta->schema[i].type, meta->schema[i].bytes);
  }
  builder.done();
}

static void expectRebuild(ParserDdlTest* test, const char* sql, const char* db, int8_t source) {
  test->setCheckDdlFunc([=](const SQuery* pQuery, ParserStage stage) {
    (void)stage;
    ASSERT_EQ(nodeType(pQuery->pRoot), QUERY_NODE_REBUILD_LAST_CACHE_STMT) << sql;
    ASSERT_NE(pQuery->pCmdMsg, nullptr) << sql;
    EXPECT_EQ(pQuery->pCmdMsg->msgType, TDMT_MND_REBUILD_LAST_CACHE) << sql;
    SRebuildLastCacheReq req = {0};
    ASSERT_EQ(tDeserializeSRebuildLastCacheReq(pQuery->pCmdMsg->pMsg, pQuery->pCmdMsg->msgLen, &req),
              TSDB_CODE_SUCCESS) << sql;
    EXPECT_EQ(string(req.db), string("0.") + db) << sql;
    EXPECT_EQ(req.source, source) << sql;
    tFreeSRebuildLastCacheReq(&req);
  });
  test->run(sql);
}

TEST_F(ParserLastCacheTest, rebuildLastCacheDefaultSource) {
  useDb("root", "test");
  expectRebuild(this, "REBUILD DATABASE test LAST CACHE", "test", LAST_CACHE_BUILD_SOURCE_AUTO);
}

TEST_F(ParserLastCacheTest, rebuildLastCacheCaseInsensitiveAndQuotedDb) {
  useDb("root", "test");
  expectRebuild(this, "rebuild database test last cache", "test", LAST_CACHE_BUILD_SOURCE_AUTO);
  expectRebuild(this, "ReBuIlD DaTaBaSe `test` LaSt CaChE", "test", LAST_CACHE_BUILD_SOURCE_AUTO);
}

TEST_F(ParserLastCacheTest, killRebuild) {
  useDb("root", "test");
  setCheckDdlFunc([&](const SQuery* pQuery, ParserStage stage) {
    (void)stage;
    ASSERT_EQ(nodeType(pQuery->pRoot), QUERY_NODE_KILL_REBUILD_STMT);
    ASSERT_NE(pQuery->pCmdMsg, nullptr);
    EXPECT_EQ(pQuery->pCmdMsg->msgType, TDMT_MND_KILL_LAST_CACHE);
    SKillLastCacheReq req = {0};
    ASSERT_EQ(tDeserializeSKillLastCacheReq(pQuery->pCmdMsg->pMsg, pQuery->pCmdMsg->msgLen, &req),
              TSDB_CODE_SUCCESS);
    EXPECT_EQ(req.jobId, 123456);
  });
  run("KILL REBUILD 123456");
}

TEST_F(ParserLastCacheTest, killRebuildBoundaryIds) {
  useDb("root", "test");
  setCheckDdlFunc([&](const SQuery* pQuery, ParserStage stage) {
    (void)stage;
    ASSERT_EQ(nodeType(pQuery->pRoot), QUERY_NODE_KILL_REBUILD_STMT);
    SKillLastCacheReq req = {0};
    ASSERT_EQ(tDeserializeSKillLastCacheReq(pQuery->pCmdMsg->pMsg, pQuery->pCmdMsg->msgLen, &req),
              TSDB_CODE_SUCCESS);
    EXPECT_EQ(req.jobId, 0);
  });
  run("KILL REBUILD 0");

  setCheckDdlFunc([&](const SQuery* pQuery, ParserStage stage) {
    (void)stage;
    ASSERT_EQ(nodeType(pQuery->pRoot), QUERY_NODE_KILL_REBUILD_STMT);
    SKillLastCacheReq req = {0};
    ASSERT_EQ(tDeserializeSKillLastCacheReq(pQuery->pCmdMsg->pMsg, pQuery->pCmdMsg->msgLen, &req),
              TSDB_CODE_SUCCESS);
    EXPECT_EQ(req.jobId, 2147483647);
  });
  run("KILL REBUILD 2147483647");
}

TEST_F(ParserLastCacheTest, showRebuilds) {
  useDb("root", "test");
  registerShowRebuildTable(TSDB_INS_TABLE_LAST_CACHE_BUILDS);
  setCheckDdlFunc([&](const SQuery* pQuery, ParserStage stage) {
    (void)stage;
    ASSERT_EQ(nodeType(pQuery->pRoot), QUERY_NODE_SELECT_STMT);
    EXPECT_TRUE(pQuery->showRewrite);
  });
  run("SHOW REBUILDS");
  run("show rebuilds");
}

TEST_F(ParserLastCacheTest, showRebuildDetails) {
  useDb("root", "test");
  registerShowRebuildTable(TSDB_INS_TABLE_LAST_CACHE_BUILD_DETAILS);
  setCheckDdlFunc([&](const SQuery* pQuery, ParserStage stage) {
    (void)stage;
    ASSERT_EQ(nodeType(pQuery->pRoot), QUERY_NODE_SELECT_STMT);
    EXPECT_TRUE(pQuery->showRewrite);
  });
  run("SHOW REBUILD 42");
  run("show rebuild 0");
}

TEST_F(ParserLastCacheTest, invalidRebuildStatements) {
  useDb("root", "test");
  run("REBUILD DATABASE", TSDB_CODE_PAR_INCOMPLETE_SQL);
  run("REBUILD DATABASE test LAST", TSDB_CODE_PAR_INCOMPLETE_SQL);
  run("REBUILD DATABASE test LAST CACHE FROM", TSDB_CODE_PAR_SYNTAX_ERROR);
  run("REBUILD DATABASE test LAST CACHE FROM RAW", TSDB_CODE_PAR_SYNTAX_ERROR);
  run("REBUILD DATABASE test LAST CACHE FROM ROCKSDB", TSDB_CODE_PAR_SYNTAX_ERROR);
  run("REBUILD DATABASE test LAST CACHE extra", TSDB_CODE_PAR_SYNTAX_ERROR);
  run("REBUILD test LAST CACHE", TSDB_CODE_PAR_SYNTAX_ERROR);
}

TEST_F(ParserLastCacheTest, invalidShowAndKillRebuildStatements) {
  useDb("root", "test");
  run("SHOW REBUILD", TSDB_CODE_PAR_INCOMPLETE_SQL);
  run("SHOW REBUILD abc", TSDB_CODE_PAR_SYNTAX_ERROR);
  run("SHOW REBUILD 1 extra", TSDB_CODE_PAR_SYNTAX_ERROR);
  run("KILL REBUILD", TSDB_CODE_PAR_INCOMPLETE_SQL);
  run("KILL REBUILD abc", TSDB_CODE_PAR_SYNTAX_ERROR);
  run("KILL REBUILD 1 extra", TSDB_CODE_PAR_SYNTAX_ERROR);
}

}  // namespace ParserTest
