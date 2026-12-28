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

#include "parTestUtil.h"

using namespace std;

namespace ParserTest {

class ParserInitialDTest : public ParserDdlTest {};

TEST_F(ParserInitialDTest, setFirstDayOfWeek) {
  useDb("root", "test");

  setCheckDdlFunc([&](const SQuery* pQuery, ParserStage stage) {
    ASSERT_EQ(nodeType(pQuery->pRoot), QUERY_NODE_SET_FIRST_DAY_OF_WEEK_STMT);
    SSetFirstDayOfWeekStmt* pStmt = (SSetFirstDayOfWeekStmt*)pQuery->pRoot;
    ASSERT_EQ(pStmt->firstDayOfWeek, 0);
  });

  run("SET FIRST_DAY_OF_WEEK 0", TSDB_CODE_SUCCESS, PARSER_STAGE_PARSE);

  run("SET FIRST_DAY_OF_WEEK -1", TSDB_CODE_PAR_INVALID_FIRST_DAY_OF_WEEK, PARSER_STAGE_PARSE);
}

// DELETE FROM table_name [WHERE condition]
TEST_F(ParserInitialDTest, delete) {
  useDb("root", "test");

  run("DELETE FROM t1");

  run("DELETE FROM t1 WHERE ts > now - 2d and ts < now - 1d");

  run("DELETE FROM st1");

  run("DELETE FROM st1 WHERE ts > now - 2d and ts < now - 1d AND tag1 = 10");
}

// ordinary(non-pk, non-tag) column filters in the WHERE clause
TEST_F(ParserInitialDTest, deleteColumnFilter) {
  useDb("root", "test");

  run("DELETE FROM t1 WHERE c1 > 10");

  run("DELETE FROM t1 WHERE ts > now - 2d AND ts < now - 1d AND c1 > 10");

  run("DELETE FROM st1 WHERE tag1 = 10 AND c1 > 10");

  run("DELETE FROM st1 WHERE ts > now - 2d AND tag1 = 10 AND c1 > 10");

  run("DELETE FROM t1 WHERE c1 IS NULL");

  run("DELETE FROM t1 WHERE c1 IN (1, 2, 3)");

  run("DELETE FROM t1 WHERE c1 BETWEEN 1 AND 10");

  // OR between ordinary columns only is allowed
  run("DELETE FROM t1 WHERE c1 > 10 OR c1 < 0");
}

// The index-eligible part of a tag condition has to reach SDeleteStmt::pTagIndexCond, otherwise the
// vnode has no way to narrow the child table list through the tag index and falls back to reading
// every child table's tags. pTagCond must keep carrying the exact condition either way, since the
// index filter is only ever a pre-filter.
TEST_F(ParserInitialDTest, deleteTagIndexCond) {
  useDb("root", "test");

  bool expectTagIndexCond = false;
  bool expectTagCond = false;
  setCheckDdlFunc([&](const SQuery* pQuery, ParserStage stage) {
    ASSERT_EQ(nodeType(pQuery->pRoot), QUERY_NODE_DELETE_STMT);
    SDeleteStmt* pStmt = (SDeleteStmt*)pQuery->pRoot;
    ASSERT_EQ(nullptr != pStmt->pTagIndexCond, expectTagIndexCond);
    ASSERT_EQ(nullptr != pStmt->pTagCond, expectTagCond);
    // The two must stay independent nodes: both are cloned on into the scan, and the statement
    // destructor frees each of them.
    if (nullptr != pStmt->pTagIndexCond) {
      ASSERT_NE(pStmt->pTagIndexCond, pStmt->pTagCond);
    }
  });

  // an indexed tag yields both the index pre-filter and the exact condition
  expectTagIndexCond = true;
  expectTagCond = true;
  run("DELETE FROM st3 WHERE idxtag = 10");

  // ... and still does when combined with a time range, which is the shape this change targets
  expectTagIndexCond = true;
  expectTagCond = true;
  run("DELETE FROM st3 WHERE ts > now - 2d AND ts < now - 1d AND idxtag = 10");

  // a tag without an index classifies as COND_TYPE_TAG, so only the exact condition is produced
  expectTagIndexCond = false;
  expectTagCond = true;
  run("DELETE FROM st3 WHERE tag2 = 'foo'");

  // a mixed AND of an indexed and an unindexed tag keeps both outputs: the exact condition
  // carries both tags while the index pre-filter only carries the index-eligible one
  expectTagIndexCond = true;
  expectTagCond = true;
  run("DELETE FROM st3 WHERE idxtag = 10 AND tag2 = 'foo'");

  // an OR mixing an indexed and an unindexed tag is classified as a whole; the exact condition
  // must still be present so the index result (NOT_INDEX) falls back to the per-table check
  expectTagIndexCond = true;
  expectTagCond = true;
  run("DELETE FROM st3 WHERE idxtag = 10 OR tag2 = 'foo'");

  expectTagIndexCond = false;
  expectTagCond = true;
  run("DELETE FROM st1 WHERE ts > now - 2d AND tag1 = 10");

  // no tag condition at all
  expectTagIndexCond = false;
  expectTagCond = false;
  run("DELETE FROM st3 WHERE ts > now - 2d AND ts < now - 1d");

  expectTagIndexCond = false;
  expectTagCond = false;
  run("DELETE FROM t1 WHERE ts > now - 2d");
}

// An indexed tag combined with an ordinary column filter has to keep all three outputs separate:
// the column filter switches the plan into deleteRangeMode, and the tag index must still be usable
// to narrow the scan that feeds it.
TEST_F(ParserInitialDTest, deleteTagIndexCondWithColumnFilter) {
  useDb("root", "test");

  bool expectTagIndexCond = true;
  bool expectTagCond = true;
  setCheckDdlFunc([&](const SQuery* pQuery, ParserStage stage) {
    ASSERT_EQ(nodeType(pQuery->pRoot), QUERY_NODE_DELETE_STMT);
    SDeleteStmt* pStmt = (SDeleteStmt*)pQuery->pRoot;
    ASSERT_EQ(pStmt->pTagIndexCond != nullptr, expectTagIndexCond);
    ASSERT_EQ(pStmt->pTagCond != nullptr, expectTagCond);
    ASSERT_NE(pStmt->pColumnFilter, nullptr);
    if (pStmt->pTagIndexCond != nullptr) {
      ASSERT_NE(pStmt->pTagIndexCond, pStmt->pTagCond);
    }
  });

  run("DELETE FROM st3 WHERE idxtag = 10 AND c1 > 10");

  // several ordinary column predicates merge into a top-level AND column filter while the tag
  // conditions remain independent of it
  run("DELETE FROM st3 WHERE idxtag = 10 AND c1 > 10 AND c1 < 20");

  // the same shape with an explicit time window
  run("DELETE FROM st3 WHERE ts > now - 2d AND ts < now - 1d AND idxtag = 10 AND c1 > 10 AND c1 < 20");

  run("DELETE FROM st3 WHERE idxtag = 10 AND (c1 > 10 OR c1 < 0)");

  // several tag conditions stay independent of the column filter
  run("DELETE FROM st3 WHERE idxtag = 10 AND tag2 = 'foo' AND c1 > 10 AND c1 < 20");

  // an unindexed tag yields the exact condition only, still paired with the column filter
  expectTagIndexCond = false;
  expectTagCond = true;
  run("DELETE FROM st3 WHERE tag2 = 'foo' AND c1 > 10 AND c1 < 20");
}

TEST_F(ParserInitialDTest, deleteSemanticCheck) {
  useDb("root", "test");

  // a ts condition that cannot be reduced to a definite window is still rejected
  run("DELETE FROM t1 WHERE ts != now", TSDB_CODE_PAR_INVALID_DELETE_WHERE, PARSER_STAGE_TRANSLATE);

  // cross-category OR between the time range and an ordinary column
  run("DELETE FROM t1 WHERE ts > now - 1d OR c1 > 10", TSDB_CODE_PAR_DELETE_WHERE_OR_NOT_SUPPORT,
      PARSER_STAGE_TRANSLATE);

  // functions, cross-column comparison and non-constant operands are not supported
  run("DELETE FROM t1 WHERE abs(c1) > 10", TSDB_CODE_PAR_DELETE_FILTER_INVALID_EXPR, PARSER_STAGE_TRANSLATE);

  run("DELETE FROM t1 WHERE c1 > c2", TSDB_CODE_PAR_DELETE_FILTER_INVALID_EXPR, PARSER_STAGE_TRANSLATE);

  run("DELETE FROM t1 WHERE c1 + 1 > 10", TSDB_CODE_PAR_DELETE_FILTER_INVALID_EXPR, PARSER_STAGE_TRANSLATE);
}

TEST_F(ParserInitialDTest, deleteRejectsExprSubquery) {
  useDb("root", "test");

  run("DELETE FROM t1 WHERE ts > (SELECT MAX(ts) FROM st1s1 WHERE c1 = t1.c1)",
      TSDB_CODE_PAR_INVALID_EXPR_SUBQ, PARSER_STAGE_TRANSLATE);
}

TEST_F(ParserInitialDTest, deleteSecureDelete) {
  useDb("root", "test");

  int8_t expectSecureDelete = 0;
  setCheckDdlFunc([&](const SQuery* pQuery, ParserStage stage) {
    ASSERT_EQ(nodeType(pQuery->pRoot), QUERY_NODE_DELETE_STMT);
    SDeleteStmt* pStmt = (SDeleteStmt*)pQuery->pRoot;
    ASSERT_EQ(pStmt->secureDelete, expectSecureDelete);
  });

  expectSecureDelete = 0;
  run("DELETE FROM t1");

  expectSecureDelete = 1;
  run("DELETE FROM t1 SECURE_DELETE");

  expectSecureDelete = 1;
  run("DELETE FROM t1 WHERE ts > now - 2d and ts < now - 1d SECURE_DELETE");
}

// DESC table_name
TEST_F(ParserInitialDTest, describe) {
  useDb("root", "test");

  run("DESC t1");

  run("DESCRIBE st1");
}

// todo describe
// todo DROP account

// DROP CONSUMER GROUP [ IF EXISTS ] cgroup_name ON topic_name
TEST_F(ParserInitialDTest, dropConsumerGroup) {
  useDb("root", "test");

  SMDropCgroupReq expect = {0};

  auto clearDropCgroupReq = [&]() { memset(&expect, 0, sizeof(SMDropCgroupReq)); };

  auto setDropCgroupReq = [&](const char* pTopicName, const char* pCGroupName, int8_t igNotExists = 0) {
    snprintf(expect.topic, sizeof(expect.topic), "0.%s", pTopicName);
    strcpy(expect.cgroup, pCGroupName);
    expect.igNotExists = igNotExists;
  };

  setCheckDdlFunc([&](const SQuery* pQuery, ParserStage stage) {
    ASSERT_EQ(nodeType(pQuery->pRoot), QUERY_NODE_DROP_CGROUP_STMT);
    SMDropCgroupReq req = {0};
    ASSERT_TRUE(TSDB_CODE_SUCCESS == tDeserializeSMDropCgroupReq(pQuery->pCmdMsg->pMsg, pQuery->pCmdMsg->msgLen, &req));

    ASSERT_EQ(std::string(req.topic), std::string(expect.topic));
    ASSERT_EQ(std::string(req.cgroup), std::string(expect.cgroup));
    ASSERT_EQ(req.igNotExists, expect.igNotExists);
  });

  setDropCgroupReq("tp1", "cg1");
  run("DROP CONSUMER GROUP cg1 ON tp1");
  clearDropCgroupReq();

  setDropCgroupReq("tp1", "cg1", 1);
  run("DROP CONSUMER GROUP IF EXISTS cg1 ON tp1");
  clearDropCgroupReq();
}

// todo DROP database

TEST_F(ParserInitialDTest, dropDnode) {
  useDb("root", "test");

  SDropDnodeReq expect = {0};

  auto clearDropDnodeReq = [&]() { memset(&expect, 0, sizeof(SDropDnodeReq)); };

  auto setDropDnodeReqById = [&](int32_t dnodeId, bool force = false, bool unsafe = false) {
    expect.dnodeId = dnodeId;
    expect.force = force;
    expect.unsafe = unsafe;
  };

  auto setDropDnodeReqByEndpoint = [&](const char* pFqdn, int32_t port = tsServerPort, bool force = false, bool unsafe = false) {
    strcpy(expect.fqdn, pFqdn);
    expect.port = port;
    expect.force = force;
    expect.unsafe = unsafe;
  };

  setCheckDdlFunc([&](const SQuery* pQuery, ParserStage stage) {
    ASSERT_EQ(nodeType(pQuery->pRoot), QUERY_NODE_DROP_DNODE_STMT);
    SDropDnodeReq req = {0};
    ASSERT_TRUE(TSDB_CODE_SUCCESS == tDeserializeSDropDnodeReq(pQuery->pCmdMsg->pMsg, pQuery->pCmdMsg->msgLen, &req));

    ASSERT_EQ(req.dnodeId, expect.dnodeId);
    ASSERT_EQ(std::string(req.fqdn), std::string(expect.fqdn));
    ASSERT_EQ(req.port, expect.port);
    ASSERT_EQ(req.force, expect.force);
    ASSERT_EQ(req.unsafe, expect.unsafe);
    tFreeSDropDnodeReq(&req);
  });

  setDropDnodeReqById(1);
  run("DROP DNODE 1");
  clearDropDnodeReq();

  setDropDnodeReqById(2, true);
  run("DROP DNODE 2 FORCE");
  clearDropDnodeReq();

  setDropDnodeReqById(2, false, true);
  run("DROP DNODE 2 UNSAFE");
  clearDropDnodeReq();

  setDropDnodeReqByEndpoint("host1", 7030);
  run("DROP DNODE 'host1:7030'");
  clearDropDnodeReq();

  setDropDnodeReqByEndpoint("host2", 8030, true);
  run("DROP DNODE 'host2:8030' FORCE");
  clearDropDnodeReq();

  setDropDnodeReqByEndpoint("host2", 8030, false, true);
  run("DROP DNODE 'host2:8030' UNSAFE");
  clearDropDnodeReq();

  setDropDnodeReqByEndpoint("host1");
  run("DROP DNODE host1");
  clearDropDnodeReq();

  setDropDnodeReqByEndpoint("host2", tsServerPort, true);
  run("DROP DNODE host2 FORCE");
  clearDropDnodeReq();

  setDropDnodeReqByEndpoint("host2", tsServerPort, false, true);
  run("DROP DNODE host2 UNSAFE");
  clearDropDnodeReq();
}

// todo DROP function

TEST_F(ParserInitialDTest, dropIndex) {
  useDb("root", "test");

  SMDropSmaReq expect = {0};

  auto clearDropSmaReq = [&]() { memset(&expect, 0, sizeof(SMDropSmaReq)); };

  auto setDropSmaReq = [&](const char* pName, int8_t igNotExists = 0) {
    sprintf(expect.name, "0.test.%s", pName);
    expect.igNotExists = igNotExists;
  };

  setCheckDdlFunc([&](const SQuery* pQuery, ParserStage stage) {
    ASSERT_EQ(nodeType(pQuery->pRoot), QUERY_NODE_DROP_INDEX_STMT);
    SMDropSmaReq req = {0};
    ASSERT_TRUE(TSDB_CODE_SUCCESS == tDeserializeSMDropSmaReq(pQuery->pCmdMsg->pMsg, pQuery->pCmdMsg->msgLen, &req));

    ASSERT_EQ(std::string(req.name), std::string(expect.name));
    ASSERT_EQ(req.igNotExists, expect.igNotExists);
  });

  setDropSmaReq("index1");
  run("DROP INDEX index1");
  clearDropSmaReq();

  setDropSmaReq("index2", 1);
  run("DROP INDEX IF EXISTS index2");
  clearDropSmaReq();
}

TEST_F(ParserInitialDTest, dropMnode) {
  useDb("root", "test");

  run("DROP mnode on dnode 1");
}

TEST_F(ParserInitialDTest, dropQnode) {
  useDb("root", "test");

  SMDropQnodeReq expect = {0};

  auto setDropQnodeReq = [&](int32_t dnodeId) { expect.dnodeId = dnodeId; };

  setCheckDdlFunc([&](const SQuery* pQuery, ParserStage stage) {
    ASSERT_EQ(nodeType(pQuery->pRoot), QUERY_NODE_DROP_QNODE_STMT);
    SMDropQnodeReq req = {0};
    ASSERT_TRUE(TSDB_CODE_SUCCESS ==
                tDeserializeSCreateDropMQSNodeReq(pQuery->pCmdMsg->pMsg, pQuery->pCmdMsg->msgLen, &req));

    ASSERT_EQ(req.dnodeId, expect.dnodeId);
    tFreeSDDropQnodeReq(&req);
  });

  setDropQnodeReq(1);
  run("DROP QNODE ON DNODE 1");
}

TEST_F(ParserInitialDTest, dropSnode) {
  useDb("root", "test");

  run("DROP snode on dnode 1");
}

TEST_F(ParserInitialDTest, dropSTable) {
  useDb("root", "test");

  run("DROP STABLE st1");
}

TEST_F(ParserInitialDTest, dropTable) {
  useDb("root", "test");

  run("DROP TABLE t1");
  run("DROP TABLE t1, st1s1, st1s2");
}

TEST_F(ParserInitialDTest, dropVTable) {
  useDb("root", "test");

  // single-table DROP VTABLE parses today
  runParseOnly("DROP VTABLE vt1");
  // batch DROP VTABLE (multiple tables) must parse after the grammar change
  runParseOnly("DROP VTABLE vt1, vt2");
  runParseOnly("DROP VTABLE IF EXISTS vt1, vt2, vt3");
  // database-qualified names, backticks, and case-insensitive keyword
  runParseOnly("DROP VTABLE test.vt1, `vt2`, db2.`vt3`");
  runParseOnly("drop vtable if exists vt1, vt2");
  // single-table IF EXISTS keeps working
  runParseOnly("DROP VTABLE IF EXISTS vt1");
  // WITH (uid-based replay) form, single and batch
  runParseOnly("DROP VTABLE WITH `123`");
  runParseOnly("DROP VTABLE WITH `123`, `456`");
  // malformed statements must be rejected at parse level
  runParseOnly("DROP VTABLE vt1,", TSDB_CODE_PAR_INCOMPLETE_SQL);   // trailing comma
  runParseOnly("DROP VTABLE", TSDB_CODE_PAR_INCOMPLETE_SQL);        // empty table list
  runParseOnly("DROP VTABLE vt1 vt2", TSDB_CODE_PAR_SYNTAX_ERROR);  // missing comma
  runParseOnly("DROP VTABLES vt1, vt2", TSDB_CODE_PAR_SYNTAX_ERROR);
}

TEST_F(ParserInitialDTest, dropTopic) {
  useDb("root", "test");

  run("DROP topic tp1");

  run("DROP topic if exists tp1");
}

TEST_F(ParserInitialDTest, dropUser) {
  login("root");
  useDb("root", "test");

  SDropUserReq expect = {0};

  auto setDropUserReq = [&](const char* pUser) { sprintf(expect.user, "%s", pUser); };

  setCheckDdlFunc([&](const SQuery* pQuery, ParserStage stage) {
    ASSERT_EQ(nodeType(pQuery->pRoot), QUERY_NODE_DROP_USER_STMT);
    SDropUserReq req = {0};
    ASSERT_TRUE(TSDB_CODE_SUCCESS == tDeserializeSDropUserReq(pQuery->pCmdMsg->pMsg, pQuery->pCmdMsg->msgLen, &req));

    ASSERT_EQ(std::string(req.user), std::string(expect.user));
    tFreeSDropUserReq(&req);
  });

  setDropUserReq("wxy");
  run("DROP USER wxy");
}

TEST_F(ParserInitialDTest, IntervalOnSysTable) {
  login("root");
  run("SELECT  count('reboot_time') FROM information_schema.ins_dnodes interval(14m) sliding(9m)",
      TSDB_CODE_PAR_SYSTABLE_NOT_ALLOWED, PARSER_STAGE_TRANSLATE);

  run("SELECT  count('create_time') FROM information_schema.ins_qnodes interval(14m) sliding(9m)",
      TSDB_CODE_PAR_SYSTABLE_NOT_ALLOWED, PARSER_STAGE_TRANSLATE);
}

}  // namespace ParserTest
