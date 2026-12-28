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

#include "mockCatalogService.h"
#include "parAst.h"
#include "parTestUtil.h"
#include "mockCatalogService.h"
#include "stub.h"
#include "tglobal.h"
#include "tversion.h"

using namespace std;

namespace ParserTest {

class ParserSelectTest : public ParserTestBase {};
class ParserSelectDdlTest : public ParserDdlTest {};

namespace {

class FederatedFlagGuard {
 public:
  FederatedFlagGuard() : previous_(tsFederatedQueryEnable) { tsFederatedQueryEnable = true; }
  ~FederatedFlagGuard() { tsFederatedQueryEnable = previous_; }

 private:
  bool previous_;
};

class QueryPolicyGuard {
 public:
  explicit QueryPolicyGuard(int32_t policy) : previous_(tsQueryPolicy) { tsQueryPolicy = policy; }
  ~QueryPolicyGuard() { tsQueryPolicy = previous_; }

 private:
  int32_t previous_;
};

class ServerVersionGuard {
 public:
  ServerVersionGuard() : previous_(tsServerVerInt) {}
  ~ServerVersionGuard() { tsServerVerInt = previous_; }

 private:
  int32_t previous_;
};

enum class ColsAppendFailure {
  None,
  BoundFunction,
  ExpandedColumn,
};

ColsAppendFailure g_colsAppendFailure = ColsAppendFailure::None;

int32_t appendColsForTest(SNodeList** pList, SNode* pNode) {
  bool failBoundFunction = NULL != pNode && ColsAppendFailure::BoundFunction == g_colsAppendFailure &&
                           QUERY_NODE_FUNCTION == nodeType(pNode) && ((SExprNode*)pNode)->bindExprID > 0;
  bool failExpandedColumn = NULL != pNode && ColsAppendFailure::ExpandedColumn == g_colsAppendFailure &&
                            QUERY_NODE_COLUMN == nodeType(pNode) && ((SExprNode*)pNode)->relatedTo > 0;
  if (failBoundFunction || failExpandedColumn) {
    g_colsAppendFailure = ColsAppendFailure::None;
    nodesDestroyNode(pNode);  // Strict append consumes its node even on failure.
    return TSDB_CODE_OUT_OF_MEMORY;
  }
  if (NULL == *pList) {
    int32_t code = nodesMakeList(pList);
    if (TSDB_CODE_SUCCESS != code) {
      nodesDestroyNode(pNode);
      return code;
    }
  }
  return nodesListStrictAppend(*pList, pNode);
}

class ColsAppendFailureGuard {
 public:
  explicit ColsAppendFailureGuard(ColsAppendFailure failure) {
    g_colsAppendFailure = failure;
    stub_.set(nodesListMakeStrictAppend, appendColsForTest);
  }

  ~ColsAppendFailureGuard() {
    stub_.reset(nodesListMakeStrictAppend);
    g_colsAppendFailure = ColsAppendFailure::None;
  }

 private:
  Stub stub_;
};

struct OuterRefSummary {
  int32_t count = 0;
  int64_t bindingId = 0;
  int64_t tableRefId = 0;
  int32_t scopeId = 0;
};

EDealRes collectOuterRefs(SNode* pNode, void* pContext) {
  if (QUERY_NODE_OUTER_REF == nodeType(pNode)) {
    OuterRefSummary* summary = static_cast<OuterRefSummary*>(pContext);
    SOuterRefNode*   ref = reinterpret_cast<SOuterRefNode*>(pNode);
    ++summary->count;
    summary->bindingId = ref->bindingId;
    summary->tableRefId = ref->tableRefId;
    summary->scopeId = ref->scopeId;
  }
  return DEAL_RES_CONTINUE;
}

void registerUnknownExternalColumn(const std::string& sourceName, int8_t sourceType,
                                   const std::string& timestampType, const std::string& integerType) {
  std::vector<MockCatalogService::MockExtColDef> columns;
  columns.push_back({"ts", TSDB_DATA_TYPE_TIMESTAMP, true, false, false, timestampType});
  columns.push_back({"id", TSDB_DATA_TYPE_BIGINT, false, true, false, integerType});
  columns.push_back({"unknown_value", TSDB_DATA_TYPE_NCHAR, false, true, false,
                     "UnknownExternalBoundaryType"});

  g_mockCatalogService->createExtSource(sourceName, sourceType, "127.0.0.1", 1, "fake_user", "fake_db", "public");
  g_mockCatalogService->createExtTable(sourceName, "", "", "metrics", columns, TSDB_TIME_PRECISION_MILLI);
}

void registerExternalTimelineTable(const std::string& sourceName) {
  std::vector<MockCatalogService::MockExtColDef> columns;
  columns.push_back({"ts", TSDB_DATA_TYPE_TIMESTAMP, true, false, false,
                     "timestamp"});
  columns.push_back({"id", TSDB_DATA_TYPE_BIGINT, false, true, false,
                     "bigint"});

  g_mockCatalogService->createExtSource(
      sourceName, EXT_SOURCE_POSTGRESQL, "127.0.0.1", 1, "fake_user",
      "fake_db", "public");
  g_mockCatalogService->createExtTable(
      sourceName, "", "", "metrics", columns, TSDB_TIME_PRECISION_MILLI);
}

}  // namespace

TEST_F(ParserSelectTest, colsBoundAppendFailureReleasesNode) {
#ifdef WINDOWS
  GTEST_SKIP() << "cppstub patching of nodesListMakeStrictAppend is unreliable in Windows release builds";
#endif
  useDb("root", "test");
  {
    ColsAppendFailureGuard guard(ColsAppendFailure::BoundFunction);
    runClonedAst("SELECT cols(first(c1), c2, c3) FROM t1", TSDB_CODE_OUT_OF_MEMORY);
    EXPECT_EQ(ColsAppendFailure::None, g_colsAppendFailure);
  }
  runClonedAst("SELECT cols(first(c1), c2, c3) FROM t1");
}

TEST_F(ParserSelectTest, colsExpandedColumnAppendFailureRollsBackSelectFunction) {
#ifdef WINDOWS
  GTEST_SKIP() << "cppstub patching of nodesListMakeStrictAppend is unreliable in Windows release builds";
#endif
  useDb("root", "test");
  {
    ColsAppendFailureGuard guard(ColsAppendFailure::ExpandedColumn);
    runClonedAst("SELECT cols(first(c1), c2, c3) FROM t1", TSDB_CODE_OUT_OF_MEMORY);
    EXPECT_EQ(ColsAppendFailure::None, g_colsAppendFailure);
  }
  runClonedAst("SELECT cols(first(c1), c2, c3) FROM t1");
}

TEST_F(ParserSelectDdlTest, correlatedScalarBindsOuterColumn) {
  useDb("root", "test");
  setCheckDdlFunc([](const SQuery* pQuery, ParserStage stage) {
    if (PARSER_STAGE_TRANSLATE != stage) {
      return;
    }
    const SSelectStmt* outer = reinterpret_cast<const SSelectStmt*>(pQuery->pRoot);
    ASSERT_EQ(QUERY_NODE_SELECT_STMT, nodeType((SNode*)outer));
    ASSERT_EQ(1, LIST_LENGTH(outer->pProjectionList));
    const SCorrelatedSubqueryNode* correlated = reinterpret_cast<const SCorrelatedSubqueryNode*>(
        nodesListGetNode(outer->pProjectionList, 0));
    ASSERT_EQ(QUERY_NODE_CORRELATED_SUBQUERY, nodeType((SNode*)correlated));
    ASSERT_EQ(1, LIST_LENGTH(correlated->pParamBindings));
    const SCorrelationParamBindingNode* binding = reinterpret_cast<const SCorrelationParamBindingNode*>(
        nodesListGetNode(correlated->pParamBindings, 0));
    EXPECT_EQ(0, binding->paramId);
    EXPECT_EQ(CORRELATION_SOURCE_LOGICAL, binding->sourceKind);
    ASSERT_EQ(QUERY_NODE_COLUMN, nodeType(binding->pSource));
    EXPECT_STREQ("r", reinterpret_cast<const SColumnNode*>(binding->pSource)->tableAlias);
    EXPECT_STREQ("c2", reinterpret_cast<const SColumnNode*>(binding->pSource)->colName);

    ASSERT_NE(nullptr, outer->pSubQueries);
    const SNode* inner = nodesListGetNode(outer->pSubQueries, correlated->templateId);
    ASSERT_NE(nullptr, inner);
    OuterRefSummary refs;
    nodesWalkSelectStmt((SSelectStmt*)inner, SQL_CLAUSE_FROM, collectOuterRefs, &refs);
    EXPECT_EQ(1, refs.count);
    EXPECT_EQ(binding->bindingId, refs.bindingId);
    EXPECT_EQ(binding->tableRefId, refs.tableRefId);
    EXPECT_EQ(binding->scopeId, refs.scopeId);
  });
  run("SELECT (SELECT AVG(h.c1) FROM st1s1 h WHERE h.c2 = r.c2) FROM t1 r");
}

TEST_F(ParserSelectDdlTest, correlatedTimeRangeKeepsQueryStartDeferred) {
  useDb("root", "test");
  setCheckDdlFunc([](const SQuery* pQuery, ParserStage stage) {
    if (PARSER_STAGE_TRANSLATE != stage) {
      return;
    }
    const SSelectStmt* outer = reinterpret_cast<const SSelectStmt*>(pQuery->pRoot);
    ASSERT_EQ(QUERY_NODE_CORRELATED_SUBQUERY, nodeType(nodesListGetNode(outer->pProjectionList, 0)));
    ASSERT_NE(nullptr, outer->pSubQueries);
    ASSERT_EQ(QUERY_NODE_SELECT_STMT, nodeType(nodesListGetNode(outer->pSubQueries, 0)));
    const SSelectStmt* inner = reinterpret_cast<const SSelectStmt*>(nodesListGetNode(outer->pSubQueries, 0));
    ASSERT_NE(nullptr, inner);
    EXPECT_TRUE(inner->timeRangeParamDependent);
    const SNode* pProjection = nodesListGetNode(inner->pProjectionList, 0);
    ASSERT_EQ(QUERY_NODE_VALUE, nodeType(pProjection));
    EXPECT_NE(0, reinterpret_cast<const SValueNode*>(pProjection)->flag & VALUE_FLAG_DEFERRED_QSTART);
  });
  run("SELECT (SELECT _qstart FROM st1s1 h WHERE h.ts >= r.ts LIMIT 1) FROM t1 r");
}

TEST_F(ParserSelectDdlTest, constantTimeRangeDurationReference) {
  useDb("root", "test");
  setCheckDdlFunc([](const SQuery* pQuery, ParserStage stage) {
    if (PARSER_STAGE_TRANSLATE != stage) {
      return;
    }
    const SSelectStmt* select = reinterpret_cast<const SSelectStmt*>(pQuery->pRoot);
    EXPECT_EQ(1000, select->timeRange.skey);
    EXPECT_EQ(100999, select->timeRange.ekey);
    const SValueNode* duration = reinterpret_cast<const SValueNode*>(nodesListGetNode(select->pProjectionList, 0));
    ASSERT_NE(nullptr, duration);
    ASSERT_EQ(QUERY_NODE_VALUE, nodeType((const SNode*)duration));
    EXPECT_EQ(100000, duration->datum.i);
  });
  run("SELECT _qduration FROM st1s1 h WHERE h.ts >= 1000 AND h.ts < 101000 LIMIT 1");
}

TEST_F(ParserSelectDdlTest, timezoneFuncRefreshesStaleDisplay) {
  struct TimezoneStringGuard {
    char saved[TD_TIMEZONE_LEN] = {0};
    TimezoneStringGuard() { tstrncpy(saved, tsTimezoneStr, sizeof(saved)); }
    ~TimezoneStringGuard() { tstrncpy(tsTimezoneStr, saved, sizeof(saved)); }
  } guard;
  // Only the rule name of the display is reused; the abbreviation and offset
  // are a snapshot, so plant one no zone produces and expect it re-rendered.
  const char* stale = "America/New_York (XXX, +1234)";
  tstrncpy(tsTimezoneStr, stale, TD_TIMEZONE_LEN);

  char expected[TD_TIMEZONE_LEN] = {0};
  ASSERT_EQ(TSDB_CODE_SUCCESS, taosRefreshTimezoneStr(stale, nullptr, expected));
  ASSERT_STRNE(stale, expected);

  useDb("root", "test");
  setCheckDdlFunc([&](const SQuery* pQuery, ParserStage stage) {
    if (PARSER_STAGE_TRANSLATE != stage) {
      return;
    }
    const SSelectStmt* select = reinterpret_cast<const SSelectStmt*>(pQuery->pRoot);
    const SValueNode*  value = reinterpret_cast<const SValueNode*>(nodesListGetNode(select->pProjectionList, 0));
    ASSERT_NE(nullptr, value);
    ASSERT_EQ(QUERY_NODE_VALUE, nodeType((const SNode*)value));
    EXPECT_STREQ(expected, value->literal);
  });
  run("SELECT timezone()");
}

TEST_F(ParserSelectDdlTest, emptyTimeRangeDurationReference) {
  useDb("root", "test");
  setCheckDdlFunc([](const SQuery* pQuery, ParserStage stage) {
    if (PARSER_STAGE_TRANSLATE != stage) {
      return;
    }
    const SSelectStmt* select = reinterpret_cast<const SSelectStmt*>(pQuery->pRoot);
    const SValueNode* duration = reinterpret_cast<const SValueNode*>(nodesListGetNode(select->pProjectionList, 0));
    ASSERT_EQ(QUERY_NODE_VALUE, nodeType((const SNode*)duration));
    EXPECT_EQ(INT64_MAX, select->timeRange.skey);
    EXPECT_EQ(INT64_MIN, select->timeRange.ekey);
    // Unsigned subtraction wraps once: INT64_MIN - INT64_MAX + 1 == 2.
    EXPECT_EQ(2, duration->datum.i);
    EXPECT_FALSE(duration->isNull);
  });
  run("SELECT _qduration FROM st1s1 h WHERE h.ts >= 2000 AND h.ts < 1000 LIMIT 1");
}

TEST_F(ParserSelectDdlTest, correlatedIntervalKeepsAutoAndDefersFillRange) {
  useDb("root", "test");
  setCheckDdlFunc([](const SQuery* pQuery, ParserStage stage) {
    if (PARSER_STAGE_TRANSLATE != stage) {
      return;
    }
    const SSelectStmt* outer = reinterpret_cast<const SSelectStmt*>(pQuery->pRoot);
    const SSelectStmt* inner = reinterpret_cast<const SSelectStmt*>(nodesListGetNode(outer->pSubQueries, 0));
    ASSERT_NE(nullptr, inner);
    ASSERT_TRUE(inner->timeRangeParamDependent);
    ASSERT_EQ(QUERY_NODE_INTERVAL_WINDOW, nodeType(inner->pWindow));
    const SIntervalWindowNode* interval = reinterpret_cast<const SIntervalWindowNode*>(inner->pWindow);
    ASSERT_NE(nullptr, interval->pOffset);
    EXPECT_EQ(AUTO_DURATION_VALUE, reinterpret_cast<const SValueNode*>(interval->pOffset)->datum.i);
    ASSERT_NE(nullptr, interval->pFill);
  });
  run("SELECT (SELECT COUNT(*) FROM st1s1 h WHERE h.ts >= r.ts AND h.ts < r.ts + 100000 "
      "INTERVAL(10s, AUTO) FILL(PREV) LIMIT 1) FROM t1 r");
}

TEST_F(ParserSelectDdlTest, correlatedInterpDefersRangeFill) {
  useDb("root", "test");
  setCheckDdlFunc([](const SQuery* pQuery, ParserStage stage) {
    if (PARSER_STAGE_TRANSLATE != stage) {
      return;
    }
    const SSelectStmt* outer = reinterpret_cast<const SSelectStmt*>(pQuery->pRoot);
    ASSERT_EQ(QUERY_NODE_CORRELATED_SUBQUERY, nodeType(nodesListGetNode(outer->pProjectionList, 0)));
    const SSelectStmt* inner = reinterpret_cast<const SSelectStmt*>(nodesListGetNode(outer->pSubQueries, 0));
    ASSERT_NE(nullptr, inner);
    EXPECT_TRUE(inner->interpRangeParamDependent);
    ASSERT_NE(nullptr, inner->pRange);
    ASSERT_NE(nullptr, inner->pFill);
  });
  run("SELECT (SELECT INTERP(h.c1) FROM st1s1 h RANGE(r.ts, r.ts + 100000) "
      "EVERY(10s) FILL(LINEAR) LIMIT 1) FROM t1 r");
}

TEST_F(ParserSelectDdlTest, correlatedScalarPropagatesAncestorBinding) {
  useDb("root", "test");
  setCheckDdlFunc([](const SQuery* pQuery, ParserStage stage) {
    if (PARSER_STAGE_TRANSLATE != stage) {
      return;
    }
    const SSelectStmt* outer = reinterpret_cast<const SSelectStmt*>(pQuery->pRoot);
    const SCorrelatedSubqueryNode* first = reinterpret_cast<const SCorrelatedSubqueryNode*>(
        nodesListGetNode(outer->pProjectionList, 0));
    ASSERT_EQ(QUERY_NODE_CORRELATED_SUBQUERY, nodeType((SNode*)first));
    const SCorrelationParamBindingNode* firstBinding = reinterpret_cast<const SCorrelationParamBindingNode*>(
        nodesListGetNode(first->pParamBindings, 0));
    ASSERT_EQ(QUERY_NODE_COLUMN, nodeType(firstBinding->pSource));

    const SSelectStmt* middle = reinterpret_cast<const SSelectStmt*>(
        nodesListGetNode(outer->pSubQueries, first->templateId));
    const SCorrelatedSubqueryNode* second = reinterpret_cast<const SCorrelatedSubqueryNode*>(
        nodesListGetNode(middle->pProjectionList, 0));
    ASSERT_EQ(QUERY_NODE_CORRELATED_SUBQUERY, nodeType((SNode*)second));
    const SCorrelationParamBindingNode* secondBinding = reinterpret_cast<const SCorrelationParamBindingNode*>(
        nodesListGetNode(second->pParamBindings, 0));
    ASSERT_EQ(QUERY_NODE_OUTER_REF, nodeType(secondBinding->pSource));
    EXPECT_EQ(firstBinding->bindingId, secondBinding->bindingId);
    EXPECT_EQ(firstBinding->scopeId, secondBinding->scopeId);
  });
  run("SELECT (SELECT (SELECT r.c1 + 1)) FROM t1 r");
}

TEST_F(ParserSelectDdlTest, correlatedSetOperatorMergesBranchBindings) {
  useDb("root", "test");
  setCheckDdlFunc([](const SQuery* pQuery, ParserStage stage) {
    if (PARSER_STAGE_TRANSLATE != stage) {
      return;
    }
    const SSelectStmt* outer = reinterpret_cast<const SSelectStmt*>(pQuery->pRoot);
    const SCorrelatedSubqueryNode* correlated = reinterpret_cast<const SCorrelatedSubqueryNode*>(
        nodesListGetNode(outer->pProjectionList, 0));
    ASSERT_EQ(QUERY_NODE_CORRELATED_SUBQUERY, nodeType((SNode*)correlated));
    ASSERT_EQ(1, LIST_LENGTH(correlated->pParamBindings));
    const SCorrelationParamBindingNode* binding = reinterpret_cast<const SCorrelationParamBindingNode*>(
        nodesListGetNode(correlated->pParamBindings, 0));
    ASSERT_EQ(QUERY_NODE_COLUMN, nodeType(binding->pSource));
    EXPECT_STREQ("r", reinterpret_cast<const SColumnNode*>(binding->pSource)->tableAlias);
    EXPECT_STREQ("c2", reinterpret_cast<const SColumnNode*>(binding->pSource)->colName);
  });
  run("SELECT (SELECT h.c1 FROM st1s1 h WHERE h.c2 = r.c2 "
      "UNION ALL SELECT x.c1 FROM st1s2 x WHERE x.c2 = r.c2 LIMIT 1) FROM t1 r");
}

TEST_F(ParserSelectDdlTest, correlatedAggregateUsesOwningScope) {
  useDb("root", "test");
  setCheckDdlFunc([](const SQuery* pQuery, ParserStage stage) {
    if (PARSER_STAGE_TRANSLATE != stage) {
      return;
    }
    const SSelectStmt* outer = reinterpret_cast<const SSelectStmt*>(pQuery->pRoot);
    ASSERT_TRUE(outer->hasAggFuncs);
    ASSERT_EQ(1, LIST_LENGTH(outer->pProjectionBindList));
    const SNode* aggregate = nodesListGetNode(outer->pProjectionBindList, 0);
    ASSERT_EQ(QUERY_NODE_FUNCTION, nodeType(aggregate));
    EXPECT_STREQ("sum", reinterpret_cast<const SFunctionNode*>(aggregate)->functionName);

    const SCorrelatedSubqueryNode* correlated = reinterpret_cast<const SCorrelatedSubqueryNode*>(
        nodesListGetNode(outer->pProjectionList, LIST_LENGTH(outer->pProjectionList) - 1));
    ASSERT_EQ(QUERY_NODE_CORRELATED_SUBQUERY, nodeType((SNode*)correlated));
    const SCorrelationParamBindingNode* binding = reinterpret_cast<const SCorrelationParamBindingNode*>(
        nodesListGetNode(correlated->pParamBindings, 0));
    ASSERT_EQ(QUERY_NODE_OUTER_REF, nodeType(binding->pSource));
    EXPECT_EQ(0, binding->tableRefId);

    const SSelectStmt* inner = reinterpret_cast<const SSelectStmt*>(
        nodesListGetNode(outer->pSubQueries, correlated->templateId));
    ASSERT_NE(nullptr, inner->pLimit);
    ASSERT_EQ(QUERY_NODE_OUTER_REF, nodeType(nodesListGetNode(inner->pProjectionList, 0)));
  });
  run("SELECT (SELECT SUM(r.c1) FROM st1s1 h LIMIT 1) FROM t1 r");
  run("SELECT r.c2, (SELECT SUM(r.c1) FROM st1s1 h LIMIT 1) FROM t1 r GROUP BY r.c2");
  run("SELECT (SELECT SUM(r.c1) FROM st1s1 h WHERE h.c1 > 100 LIMIT 1) "
      "FROM t1 r WHERE r.c1 > 100");
}

TEST_F(ParserSelectDdlTest, correlatedAggregateOwnershipErrors) {
  useDb("root", "test");
  run("SELECT r.c1 FROM t1 r WHERE (SELECT COUNT(r.c1) FROM st1s1 h) > 2",
      TSDB_CODE_PAR_ILLEGAL_USE_AGG_FUNCTION);
  run("SELECT SUM((SELECT COUNT(r.c1) FROM st1s1 h LIMIT 1)) FROM t1 r",
      TSDB_CODE_PAR_AGG_FUNC_NESTING);
  run("SELECT (SELECT SAMPLE_M4(r.c1, 'first') FROM st1s1 h LIMIT 1) "
      "FROM t1 r", TSDB_CODE_PAR_NOT_ALLOWED_FUNC);
  run("SELECT (SELECT SAMPLE_M4(r.c1, 'first', r.c2 > 0) "
      "FROM st1s1 h LIMIT 1) FROM t1 r", TSDB_CODE_PAR_NOT_ALLOWED_FUNC);
  run("SELECT r.c2, (SELECT r.c1 FROM st1s1 h LIMIT 1) FROM t1 r GROUP BY r.c2",
      TSDB_CODE_PAR_GROUPBY_LACK_EXPRESSION);
}

TEST_F(ParserSelectDdlTest, sampleFoldedPredicate) {
  useDb("root", "test");
  run("SELECT SAMPLE_M4(c1, 'last'), SAMPLE_M4(c, 'last', keep_row) "
      "FROM (SELECT ts, c1, 1 + 1 AS c, CAST(1 AS BOOL) AS keep_row "
      "FROM t1) q");
  run("SELECT SAMPLE_M4(c1, 'last'), "
      "SAMPLE_M4(c, 'last', keep_row = TRUE AND c1 > 0) "
      "FROM (SELECT ts, c1, 1 + 1 AS c, CAST(1 AS BOOL) AS keep_row "
      "FROM t1) q");
}

TEST_F(ParserSelectDdlTest, mixedAggregateRemainsInInnerScope) {
  useDb("root", "test");
  setCheckDdlFunc([](const SQuery* pQuery, ParserStage stage) {
    if (PARSER_STAGE_TRANSLATE != stage) {
      return;
    }
    const SSelectStmt* outer = reinterpret_cast<const SSelectStmt*>(pQuery->pRoot);
    EXPECT_EQ(0, LIST_LENGTH(outer->pProjectionBindList));
    const SCorrelatedSubqueryNode* correlated = reinterpret_cast<const SCorrelatedSubqueryNode*>(
        nodesListGetNode(outer->pProjectionList, 0));
    ASSERT_EQ(QUERY_NODE_CORRELATED_SUBQUERY, nodeType((SNode*)correlated));
    const SSelectStmt* inner = reinterpret_cast<const SSelectStmt*>(
        nodesListGetNode(outer->pSubQueries, correlated->templateId));
    const SNode* projection = nodesListGetNode(inner->pProjectionList, 0);
    ASSERT_EQ(QUERY_NODE_FUNCTION, nodeType(projection));
    EXPECT_STREQ("avg", reinterpret_cast<const SFunctionNode*>(projection)->functionName);
  });
  run("SELECT (SELECT AVG(ABS(h.c1 - r.c1)) FROM st1s1 h) FROM t1 r");
}

TEST_F(ParserSelectDdlTest, correlatedLocalAggregatesStayInInnerScope) {
  useDb("root", "test");
  setCheckDdlFunc([](const SQuery* pQuery, ParserStage stage) {
    if (PARSER_STAGE_TRANSLATE != stage) {
      return;
    }
    const SSelectStmt* outer = reinterpret_cast<const SSelectStmt*>(pQuery->pRoot);
    EXPECT_EQ(0, LIST_LENGTH(outer->pProjectionBindList));
    const SCorrelatedSubqueryNode* correlated = reinterpret_cast<const SCorrelatedSubqueryNode*>(
        nodesListGetNode(outer->pProjectionList, 0));
    ASSERT_EQ(QUERY_NODE_CORRELATED_SUBQUERY, nodeType((SNode*)correlated));
    const SSelectStmt* inner = reinterpret_cast<const SSelectStmt*>(
        nodesListGetNode(outer->pSubQueries, correlated->templateId));
    ASSERT_EQ(QUERY_NODE_FUNCTION, nodeType(nodesListGetNode(inner->pProjectionList, 0)));
    EXPECT_TRUE(inner->hasAggFuncs);
  });
  run("SELECT (SELECT COUNT(*) FROM st1s1 h WHERE h.c2 = r.c2) FROM t1 r");
  run("SELECT (SELECT SUM(1) FROM st1s1 h WHERE h.c2 = r.c2) FROM t1 r");
}

TEST_F(ParserSelectDdlTest, correlatedAggregateUsesNearestReferencedScope) {
  useDb("root", "test");
  setCheckDdlFunc([](const SQuery* pQuery, ParserStage stage) {
    if (PARSER_STAGE_TRANSLATE != stage) {
      return;
    }
    const SSelectStmt* outer = reinterpret_cast<const SSelectStmt*>(pQuery->pRoot);
    ASSERT_EQ(QUERY_NODE_REMOTE_VALUE, nodeType(nodesListGetNode(outer->pProjectionList, 0)));
    EXPECT_EQ(0, LIST_LENGTH(outer->pProjectionBindList));
    const SRemoteValueNode* remote = reinterpret_cast<const SRemoteValueNode*>(
        nodesListGetNode(outer->pProjectionList, 0));
    const SSelectStmt* middle = reinterpret_cast<const SSelectStmt*>(
        nodesListGetNode(outer->pSubQueries, remote->subQIdx));
    ASSERT_EQ(1, LIST_LENGTH(middle->pProjectionBindList));
    const SFunctionNode* aggregate = reinterpret_cast<const SFunctionNode*>(
        nodesListGetNode(middle->pProjectionBindList, 0));
    ASSERT_EQ(QUERY_NODE_FUNCTION, nodeType((SNode*)aggregate));
    ASSERT_EQ(QUERY_NODE_COLUMN, nodeType(nodesListGetNode(aggregate->pParameterList, 0)));
    EXPECT_STREQ("m", reinterpret_cast<const SColumnNode*>(
                          nodesListGetNode(aggregate->pParameterList, 0))->tableAlias);
    ASSERT_EQ(QUERY_NODE_CORRELATED_SUBQUERY, nodeType(nodesListGetNode(middle->pProjectionList, 0)));
  });
  run("SELECT (SELECT (SELECT SUM(m.c1) FROM st1s2 h LIMIT 1) "
      "FROM st1s1 m LIMIT 1) FROM t1 r");
}

TEST_F(ParserSelectTest, correlatedNameResolutionStopsAtNearestScope) {
  useDb("root", "test");
  run("SELECT (SELECT r.c3 FROM st1s1 r) FROM t1 r", TSDB_CODE_PAR_INVALID_COLUMN);
  run("SELECT (SELECT c3 FROM st1s1 h) FROM t1 r");
  run("SELECT (SELECT c1 FROM st1s1 h JOIN st1s2 x ON h.ts = x.ts LIMIT 1) FROM t1 r",
      TSDB_CODE_PAR_AMBIGUOUS_COLUMN);
  run("SELECT (SELECT missing.c1 FROM st1s1 h) FROM t1 r", TSDB_CODE_PAR_TABLE_NOT_EXIST);
}

TEST_F(ParserSelectTest, correlatedStaticChecksRunBeforePlanning) {
  useDb("root", "test");
  run("SELECT (SELECT r.c1, h.c1 FROM st1s1 h LIMIT 1) FROM t1 r",
      TSDB_CODE_PAR_INVALID_SCALAR_SUBQ_RES_COLS);
  run("SELECT r.c1 FROM t1 r WHERE r.c1 IN (SELECT h.c1 FROM st1s1 h WHERE h.c1 = r.c1)",
      TSDB_CODE_PAR_INVALID_EXPR_SUBQ);
  QueryPolicyGuard policy(QUERY_POLICY_CLIENT);
  run("SELECT (SELECT h.c1 FROM st1s1 h WHERE h.c1 = r.c1 LIMIT 1) FROM t1 r",
      TSDB_CODE_PAR_INVALID_SCALAR_SUBQ_POLICY);
}

TEST_F(ParserSelectTest, correlatedExternalSourceIsRejected) {
#ifndef TD_ENTERPRISE
  GTEST_SKIP() << "Federated query parse path is gated by TD_ENTERPRISE";
#else
  useDb("root", "test");
  FederatedFlagGuard guard;
  registerExternalTimelineTable("ext_correlated");

  runAsyncOnly("SELECT (SELECT e.id FROM ext_correlated.metrics e WHERE e.id = r.c1) FROM t1 r",
               TSDB_CODE_PAR_INVALID_EXPR_SUBQ);
#endif
}

// TDengine removes the outer backticks while building the AST, so the quoted
// reference below carries two literal double quotes.  MySQL permits both `v`
// and `"v"` as distinct column names; binding must preserve those bytes rather
// than stripping them as representation quotes.
TEST_F(ParserSelectDdlTest, mysqlColumnNameWithLiteralQuotesBindsExactColumn) {
#ifndef TD_ENTERPRISE
  GTEST_SKIP() << "Federated query parse path is gated by TD_ENTERPRISE";
#else
  useDb("root", "test");
  FederatedFlagGuard guard;
  std::vector<MockCatalogService::MockExtColDef> columns = {
      {"ts", TSDB_DATA_TYPE_TIMESTAMP, true, false, false, "timestamp"},
      {"v", TSDB_DATA_TYPE_BIGINT, false, true, false, "bigint"},
      {"\"v\"", TSDB_DATA_TYPE_BIGINT, false, true, false, "bigint"},
  };
  g_mockCatalogService->createExtSource("ext_mysql_quoted", EXT_SOURCE_MYSQL, "127.0.0.1", 3306,
                                        "fake_user", "fake_db");
  g_mockCatalogService->createExtTable("ext_mysql_quoted", "fake_db", "", "metrics", columns,
                                       TSDB_TIME_PRECISION_MILLI);

  setCheckDdlFunc([](const SQuery* pQuery, ParserStage stage) {
    if (PARSER_STAGE_TRANSLATE != stage) return;
    const SSelectStmt* select = reinterpret_cast<const SSelectStmt*>(pQuery->pRoot);
    ASSERT_EQ(QUERY_NODE_SELECT_STMT, nodeType((const SNode*)select));
    ASSERT_EQ(1, LIST_LENGTH(select->pProjectionList));
    const SNode* expr = nodesListGetNode(select->pProjectionList, 0);
    ASSERT_EQ(QUERY_NODE_COLUMN, nodeType(expr));
    const SColumnNode* col = reinterpret_cast<const SColumnNode*>(expr);
    EXPECT_STREQ("\"v\"", col->colName);
    EXPECT_EQ(4, col->colId);
  });
  runAsyncOnly("SELECT `\"v\"` FROM ext_mysql_quoted.fake_db.metrics");
#endif
}

// Column binding for a federated query follows TDengine's identifier grammar:
// the harness (like the client) lower-cases an unquoted reference, and Oracle
// metadata is then compared exactly - extColumnNameEqual() applies strcmp for
// Oracle, exactly as it does for PostgreSQL and InfluxDB.  Catalog order does
// not matter: only the byte-identical spelling binds, so an upper-case column is
// a different object that a backticked reference would address.
//
// The harness lower-cases the whole statement outside double-quoted spans
// (setParseContext()), so a mixed-case backticked reference cannot be expressed
// here; test_fq_18 oid-14 covers that spelling end to end.
TEST_F(ParserSelectDdlTest, oracleQueryBindingKeepsExactRules) {
#ifndef TD_ENTERPRISE
  GTEST_SKIP() << "Federated query parse path is gated by TD_ENTERPRISE";
#else
  useDb("root", "test");
  FederatedFlagGuard guard;
  std::vector<MockCatalogService::MockExtColDef> columns = {
      {"ts", TSDB_DATA_TYPE_TIMESTAMP, true, false, false, "TIMESTAMP(6)"},
      {"val", TSDB_DATA_TYPE_VARCHAR, false, true, false, "VARCHAR2(32)"},
      {"VAL", TSDB_DATA_TYPE_BIGINT, false, true, false, "NUMBER(10,0)"},
  };
  g_mockCatalogService->createExtSource("ext_oracle_case", EXT_SOURCE_ORACLE, "127.0.0.1", 1521,
                                        "fake_user", "ORCL", "TAOSDATA");
  g_mockCatalogService->createExtTable("ext_oracle_case", "", "", "metrics_case", columns,
                                       TSDB_TIME_PRECISION_MICRO);

  int8_t expectedType = TSDB_DATA_TYPE_VARCHAR;
  setCheckDdlFunc([&expectedType](const SQuery* pQuery, ParserStage stage) {
    if (PARSER_STAGE_TRANSLATE != stage) return;
    const SSelectStmt* select = reinterpret_cast<const SSelectStmt*>(pQuery->pRoot);
    ASSERT_EQ(QUERY_NODE_SELECT_STMT, nodeType((const SNode*)select));
    ASSERT_EQ(1, LIST_LENGTH(select->pProjectionList));
    const SNode* expr = nodesListGetNode(select->pProjectionList, 0);
    ASSERT_EQ(QUERY_NODE_COLUMN, nodeType(expr));
    const SColumnNode* col = reinterpret_cast<const SColumnNode*>(expr);
    EXPECT_EQ(expectedType, col->node.resType.type);
  });
  // The lower-case column is listed first, so it wins the exact comparison.
  runAsyncOnly("SELECT val FROM ext_oracle_case.metrics_case");
  // A reference that keeps its Oracle quotes is not resolved, as on main.
  runAsyncOnly("SELECT `\"val\"` FROM ext_oracle_case.metrics_case",
               TSDB_CODE_PAR_INVALID_COLUMN);

  // Catalog order does not matter: the exactly-named lower-case column binds
  // even when the upper-case VAL is listed first.
  std::vector<MockCatalogService::MockExtColDef> upperFirst = {
      {"ts", TSDB_DATA_TYPE_TIMESTAMP, true, false, false, "TIMESTAMP(6)"},
      {"VAL", TSDB_DATA_TYPE_BIGINT, false, true, false, "NUMBER(10,0)"},
      {"val", TSDB_DATA_TYPE_VARCHAR, false, true, false, "VARCHAR2(32)"},
  };
  g_mockCatalogService->createExtTable("ext_oracle_case", "", "", "metrics_upper_first", upperFirst,
                                       TSDB_TIME_PRECISION_MICRO);
  expectedType = TSDB_DATA_TYPE_VARCHAR;
  runAsyncOnly("SELECT val FROM ext_oracle_case.metrics_upper_first");

  // An upper-case remote column needs a backticked reference; the plain spelling
  // is lower-cased and resolves nothing.
  std::vector<MockCatalogService::MockExtColDef> upperOnly = {
      {"ts", TSDB_DATA_TYPE_TIMESTAMP, true, false, false, "TIMESTAMP(6)"},
      {"UPPER", TSDB_DATA_TYPE_BIGINT, false, true, false, "NUMBER(10,0)"},
  };
  g_mockCatalogService->createExtTable("ext_oracle_case", "", "", "metrics_upper", upperOnly,
                                       TSDB_TIME_PRECISION_MICRO);
  runAsyncOnly("SELECT upper FROM ext_oracle_case.metrics_upper",
               TSDB_CODE_PAR_INVALID_COLUMN);
#endif
}

// Vtable column references resolve exactly like a query column: TDengine
// lower-cases the unquoted reference and Oracle metadata is compared exactly,
// with no folding and no interpretation of quote characters.  A reference whose
// literal name keeps quotes therefore resolves nothing, while the plain spelling
// binds the exactly-named lower-case column.
TEST_F(ParserSelectDdlTest, oracleVtableBindingKeepsExactRules) {
#ifndef TD_ENTERPRISE
  GTEST_SKIP() << "Federated query parse path is gated by TD_ENTERPRISE";
#else
  login("root");
  g_mockCatalogService->createDatabase("vcase", false, 0, TSDB_TIME_PRECISION_MICRO);
  useDb("root", "vcase");
  FederatedFlagGuard guard;
  std::vector<MockCatalogService::MockExtColDef> columns = {
      {"ts", TSDB_DATA_TYPE_TIMESTAMP, true, false, false, "TIMESTAMP(6)"},
      {"VAL", TSDB_DATA_TYPE_TINYINT, false, true, false, "NUMBER(1,0)"},
      {"val", TSDB_DATA_TYPE_BIGINT, false, true, false, "NUMBER(18,0)"},
  };
  g_mockCatalogService->createExtSource("ext_oracle_case", EXT_SOURCE_ORACLE, "127.0.0.1", 1521,
                                        "fake_user", "ORCL", "TAOSDATA");
  g_mockCatalogService->createExtTable("ext_oracle_case", "", "", "metrics_vcase", columns,
                                       TSDB_TIME_PRECISION_MICRO);

  // A reference that keeps its Oracle quotes is not resolved.
  runAsyncOnly("create vtable v_case_quoted (ts timestamp, value bigint from "
               "ext_oracle_case.metrics_vcase.`\"val\"`)",
               TSDB_CODE_EXT_COLUMN_NOT_EXIST);
  // The plain spelling wins the exact comparison, so it binds the lower-case
  // BIGINT column rather than folding onto the TINYINT VAL above it.
  runAsyncOnly("create vtable v_case_plain (ts timestamp, value bigint from "
               "ext_oracle_case.metrics_vcase.val)");
  // Declaring the folded column's type against the exact column is a mismatch.
  runAsyncOnly("create vtable v_case_plain_wrong_type (ts timestamp, value tinyint from "
               "ext_oracle_case.metrics_vcase.val)",
               TSDB_CODE_PAR_INVALID_REF_COLUMN_TYPE);

  // The precision gate covers the source time axis only, as on the main branch:
  // a TIMESTAMP(9) side column is bound into this microsecond virtual table
  // without an error.  That gap is inherited from main and tracked separately.
  std::vector<MockCatalogService::MockExtColDef> sideColumns = {
      {"ts", TSDB_DATA_TYPE_TIMESTAMP, true, false, false, "TIMESTAMP(6)"},
      {"event_ts", TSDB_DATA_TYPE_TIMESTAMP, false, true, false, "TIMESTAMP(9)"},
  };
  g_mockCatalogService->createExtTable("ext_oracle_case", "", "", "metrics_side", sideColumns,
                                       TSDB_TIME_PRECISION_NANO);
  runAsyncOnly("create vtable v_case_side_ts (ts timestamp, event_ts timestamp from "
               "ext_oracle_case.metrics_side.EVENT_TS)");
#endif
}

TEST_F(ParserSelectDdlTest, virtualDataReferencesRequireLosslessTime) {
  useDb("root", "test");
  g_mockCatalogService->createTableBuilder("testus", "vt_ns",
                                           TSDB_NORMAL_TABLE, 2, 1)
      .setPrecision(TSDB_TIME_PRECISION_NANO)
      .setVgid(2)
      .addColumn("ts", TSDB_DATA_TYPE_TIMESTAMP)
      .addColumn("v", TSDB_DATA_TYPE_INT)
      .addTag("site", TSDB_DATA_TYPE_INT)
      .done();
  g_mockCatalogService->createTableBuilder("test", "vt_old",
                                           TSDB_VIRTUAL_NORMAL_TABLE, 2)
      .setPrecision(TSDB_TIME_PRECISION_MILLI)
      .setVgid(2)
      .addColumn("ts", TSDB_DATA_TYPE_TIMESTAMP)
      .addColumn("v", TSDB_DATA_TYPE_INT)
      .done();
  g_mockCatalogService->createTableBuilder("test", "vt_parent",
                                           TSDB_SUPER_TABLE, 2, 1)
      .setVirtualSuperTable(true)
      .setPrecision(TSDB_TIME_PRECISION_MILLI)
      .addColumn("ts", TSDB_DATA_TYPE_TIMESTAMP)
      .addColumn("v", TSDB_DATA_TYPE_INT)
      .addTag("site", TSDB_DATA_TYPE_INT)
      .done();

  runAsyncOnly("create vtable testus.vt_up (ts timestamp, "
               "v int from test.t1.c1)");
  runAsyncOnly("create vtable vt_tags (ts timestamp, v int from test.t1.c1) "
               "tags (site int from testus.vt_ns.site)");
  runAsyncOnly("create vtable vt_mixed (ts timestamp, v int from test.t1.c1, "
               "bad int from testus.vt_ns.v)",
               TSDB_CODE_PAR_INVALID_REF_COLUMN_TYPE);
  runAsyncOnly("create vtable vt_child (v from testus.vt_ns.v) "
               "using test.vt_parent tags(1)",
               TSDB_CODE_PAR_INVALID_REF_COLUMN_TYPE);
  runAsyncOnly("alter vtable vt_old add column bad int from testus.vt_ns.v",
               TSDB_CODE_PAR_INVALID_REF_COLUMN_TYPE);
  runAsyncOnly("alter vtable vt_old alter column v set testus.vt_ns.v",
               TSDB_CODE_PAR_INVALID_REF_COLUMN_TYPE);

  SColRef ref{};
  ref.hasRef = true;
  ref.id = 2;
  tstrncpy(ref.refDbName, "testus", sizeof(ref.refDbName));
  tstrncpy(ref.refTableName, "vt_ns", sizeof(ref.refTableName));
  tstrncpy(ref.refColName, "v", sizeof(ref.refColName));
  g_mockCatalogService->setTableRefs("test", "vt_old", {ref}, {});
  runAsyncOnly("create vtable testus.vt_nested (ts timestamp, "
               "v int from test.vt_old.v)",
               TSDB_CODE_PAR_INVALID_REF_COLUMN_TYPE);
  runAsyncOnly("select ts from vt_old", TSDB_CODE_PAR_INVALID_REF_COLUMN_TYPE);
  runAsyncOnly("alter vtable vt_old alter column v set test.t1.c1");
  runAsyncOnly("alter vtable vt_old alter column v set null");
}

TEST_F(ParserSelectDdlTest, nonCorrelatedAggregateKeepsRemoteValue) {
  useDb("root", "test");
  setCheckDdlFunc([](const SQuery* pQuery, ParserStage stage) {
    if (PARSER_STAGE_TRANSLATE != stage) {
      return;
    }
    const SSelectStmt* outer = reinterpret_cast<const SSelectStmt*>(pQuery->pRoot);
    EXPECT_EQ(QUERY_NODE_REMOTE_VALUE, nodeType(nodesListGetNode(outer->pProjectionList, 0)));
    EXPECT_FALSE(outer->hasAggFuncs);
  });
  run("SELECT (SELECT SUM(1) FROM st1s1 h) FROM t1 r");
}

TEST_F(ParserSelectDdlTest, constantChecksRequireExplicitStage) {
  useDb("root", "test");
  bool translated = false;
  bool folded = false;
  setCheckDdlFunc([&](const SQuery*, ParserStage stage) {
    if (PARSER_STAGE_TRANSLATE == stage) {
      translated = true;
    } else if (PARSER_STAGE_CALC_CONST == stage) {
      folded = true;
    }
  });

  run("CREATE DATABASE constant_check_stage");
  EXPECT_TRUE(translated);
  EXPECT_FALSE(folded);

  translated = false;
  run("SELECT c1 FROM t1");
  EXPECT_TRUE(translated);
  EXPECT_FALSE(folded);

  translated = false;
  run("SELECT c1 FROM t1", TSDB_CODE_SUCCESS, PARSER_STAGE_CALC_CONST);
  EXPECT_TRUE(translated);
  EXPECT_TRUE(folded);
}

TEST_F(ParserSelectDdlTest, positiveWhereMembershipAndFiniteDomains) {
  useDb("root", "test");
  for (const std::string type : {"bool", "tinyint", "tinyint unsigned"}) {
    std::string left = "cast(c1 as " + type + ")";
    std::string rhs = "(select " + left + " from t1)";
    for (const auto& item : std::vector<std::pair<std::string, ESubQueryType>>{
             {"select " + left + " in " + rhs + " from t1", E_SUB_QUERY_COLUMN_DEDUP_SAT},
             {"select ts from t1 where " + left + " in " + rhs, E_SUB_QUERY_COLUMN_IN_SAT_TRUE_ONLY},
             {"select ts from t1 where " + left + " not in " + rhs, E_SUB_QUERY_COLUMN_NOT_IN_SAT_TRUE_ONLY},
             {"select ts from t1 where Not (" + left + " in " + rhs + ")", E_SUB_QUERY_COLUMN_DEDUP_SAT},
             {"select ts from t1 where c1 in " + rhs, E_SUB_QUERY_COLUMN_IN_TRUE_ONLY}}) {
      SCOPED_TRACE(item.first);
      bool checked = false;
      setCheckDdlFunc([&](const SQuery* query, ParserStage stage) {
        if (stage != PARSER_STAGE_CALC_CONST) return;
        checked = true;
        const auto* outer = (const SSelectStmt*)query->pRoot;
        ASSERT_EQ(1, LIST_LENGTH(outer->pSubQueries));
        const auto* inner = (const SSelectStmt*)nodesListGetNode(outer->pSubQueries, 0);
        EXPECT_EQ(item.second, inner->subQType);
      });
      run(item.first, TSDB_CODE_SUCCESS, PARSER_STAGE_CALC_CONST);
      ASSERT_TRUE(checked);
    }
  }
}

TEST_F(ParserSelectDdlTest, emptyScalarSubqueryKeepsTypeAndAlias) {
  useDb("root", "test");
  bool checked = false;
  int8_t expectedType = TSDB_DATA_TYPE_BIGINT;
  setCheckDdlFunc([&](const SQuery* pQuery, ParserStage stage) {
    if (PARSER_STAGE_CALC_CONST != stage) return;
    checked = true;
    const auto* pSelect = (const SSelectStmt*)pQuery->pRoot;
    ASSERT_EQ(1, LIST_LENGTH(pSelect->pProjectionList));
    EXPECT_EQ(0, LIST_LENGTH(pSelect->pSubQueries));
    const SNode* pProjection = nodesListGetNode(pSelect->pProjectionList, 0);
    ASSERT_EQ(QUERY_NODE_VALUE, nodeType(pProjection));
    const auto* pValue = (const SValueNode*)pProjection;
    EXPECT_TRUE(pValue->isNull);
    EXPECT_TRUE(pValue->translate);
    EXPECT_EQ(expectedType, pValue->node.resType.type);
    EXPECT_GT(pValue->node.resType.bytes, 0);
    EXPECT_STREQ("empty_value", pValue->node.userAlias);
    EXPECT_FALSE(pSelect->isEmptyResult);
    EXPECT_EQ(QUERY_EXEC_MODE_SCHEDULE, pQuery->execMode);
  });
  run("SELECT (SELECT CAST(c1 AS BIGINT) FROM t1 WHERE 1 = 0) empty_value FROM t1",
      TSDB_CODE_SUCCESS, PARSER_STAGE_CALC_CONST);
  ASSERT_TRUE(checked);
  checked = false;
  expectedType = TSDB_DATA_TYPE_NCHAR;
  run("SELECT (SELECT CAST(c1 AS NCHAR(8)) FROM t1 LIMIT 0) empty_value FROM t1",
      TSDB_CODE_SUCCESS, PARSER_STAGE_CALC_CONST);
  ASSERT_TRUE(checked);
}

TEST_F(ParserSelectDdlTest, emptySubqueryPredicatesBecomeBooleanValues) {
  useDb("root", "test");
  bool checked = false;
  const bool expected[] = {false, true, false, true, false, true, false, false, true, true, false, true};
  setCheckDdlFunc([&](const SQuery* pQuery, ParserStage stage) {
    if (PARSER_STAGE_CALC_CONST != stage) return;
    checked = true;
    const auto* pSelect = (const SSelectStmt*)pQuery->pRoot;
    ASSERT_EQ(12, LIST_LENGTH(pSelect->pProjectionList));
    EXPECT_EQ(0, LIST_LENGTH(pSelect->pSubQueries));
    for (int32_t i = 0; i < 12; ++i) {
      const SNode* pProjection = nodesListGetNode(pSelect->pProjectionList, i);
      ASSERT_EQ(QUERY_NODE_VALUE, nodeType(pProjection)) << i;
      const auto* pValue = (const SValueNode*)pProjection;
      EXPECT_EQ(TSDB_DATA_TYPE_BOOL, pValue->node.resType.type) << i;
      EXPECT_FALSE(pValue->isNull) << i;
      EXPECT_EQ(expected[i], pValue->datum.b) << i;
    }
  });
  run("SELECT c1 IN (SELECT c1 FROM t1 WHERE 1 = 0), "
      "c1 NOT IN (SELECT c1 FROM t1 WHERE 1 = 0), "
      "EXISTS (SELECT c1 FROM t1 WHERE 1 = 0), "
      "NOT EXISTS (SELECT c1 FROM t1 WHERE 1 = 0), "
      "NULL IN (SELECT c1 FROM t1 WHERE 1 = 0), "
      "NULL NOT IN (SELECT c1 FROM t1 WHERE 1 = 0), "
      "c1 = ANY (SELECT c1 FROM t1 WHERE 1 = 0), "
      "c1 != ANY (SELECT c1 FROM t1 WHERE 1 = 0), "
      "c1 = ALL (SELECT c1 FROM t1 WHERE 1 = 0), "
      "c1 != ALL (SELECT c1 FROM t1 WHERE 1 = 0), "
      "NULL < SOME (SELECT c1 FROM t1 WHERE 1 = 0), "
      "NULL > ALL (SELECT c1 FROM t1 WHERE 1 = 0) FROM t1",
      TSDB_CODE_SUCCESS, PARSER_STAGE_CALC_CONST);
  ASSERT_TRUE(checked);
}

TEST_F(ParserSelectDdlTest, emptyCountInputKeepsAggregateOutput) {
  useDb("root", "test");
  bool checked = false;
  bool expectedEmpty = false;
  setCheckDdlFunc([&](const SQuery* pQuery, ParserStage stage) {
    if (PARSER_STAGE_CALC_CONST != stage) return;
    checked = true;
    const auto* pSelect = (const SSelectStmt*)pQuery->pRoot;
    EXPECT_EQ(expectedEmpty ? 0 : 1, LIST_LENGTH(pSelect->pSubQueries));
    const SNode* pProjection = nodesListGetNode(pSelect->pProjectionList, 0);
    if (expectedEmpty) {
      ASSERT_EQ(QUERY_NODE_VALUE, nodeType(pProjection));
      EXPECT_TRUE(((const SValueNode*)pProjection)->isNull);
    } else {
      ASSERT_EQ(QUERY_NODE_REMOTE_VALUE, nodeType(pProjection));
      EXPECT_EQ(0, ((const SRemoteValueNode*)pProjection)->subQIdx);
    }
    EXPECT_FALSE(pSelect->isEmptyResult);
  });
  for (const std::string sql : {
           "SELECT (SELECT COUNT(*) FROM t1 WHERE 1 = 0) FROM t1",
           "SELECT (SELECT c FROM (SELECT COUNT(*) c FROM t1 WHERE 1 = 0)) FROM t1"}) {
    checked = false;
    run(sql, TSDB_CODE_SUCCESS, PARSER_STAGE_CALC_CONST);
    ASSERT_TRUE(checked);
  }
  expectedEmpty = true;
  for (const std::string sql : {
           "SELECT (SELECT COUNT(*) FROM t1 HAVING 1 = 0) FROM t1",
           "SELECT (SELECT COUNT(*) FROM t1 LIMIT 0) FROM t1"}) {
    checked = false;
    run(sql, TSDB_CODE_SUCCESS, PARSER_STAGE_CALC_CONST);
    ASSERT_TRUE(checked);
  }
}

TEST_F(ParserSelectDdlTest, emptySubqueryConditionsPropagate) {
  useDb("root", "test");
  bool checked = false;
  bool expectedEmpty = true;
  setCheckDdlFunc([&](const SQuery* pQuery, ParserStage stage) {
    if (PARSER_STAGE_CALC_CONST != stage) return;
    checked = true;
    const auto* pSelect = (const SSelectStmt*)pQuery->pRoot;
    EXPECT_EQ(expectedEmpty, pSelect->isEmptyResult);
    EXPECT_EQ(expectedEmpty ? QUERY_EXEC_MODE_EMPTY_RESULT : QUERY_EXEC_MODE_SCHEDULE, pQuery->execMode);
    EXPECT_EQ(0, LIST_LENGTH(pSelect->pSubQueries));
    if (!expectedEmpty) EXPECT_EQ(nullptr, pSelect->pWhere);
  });
  for (const std::string sql : {
           "SELECT c1 FROM t1 WHERE EXISTS (SELECT c1 FROM t1 WHERE 1 = 0)",
           "SELECT COUNT(*) FROM t1 HAVING EXISTS (SELECT c1 FROM t1 WHERE 1 = 0)",
           "SELECT c1 FROM t1 WHERE c1 > (SELECT c1 FROM t1 WHERE 1 = 0)"}) {
    checked = false;
    run(sql, TSDB_CODE_SUCCESS, PARSER_STAGE_CALC_CONST);
    ASSERT_TRUE(checked);
  }
  checked = false;
  expectedEmpty = false;
  run("SELECT c1 FROM t1 WHERE NOT EXISTS (SELECT c1 FROM t1 WHERE 1 = 0)",
      TSDB_CODE_SUCCESS, PARSER_STAGE_CALC_CONST);
  ASSERT_TRUE(checked);
}

TEST_F(ParserSelectDdlTest, emptyAndLiveSubqueriesRemapRemoteIndex) {
  useDb("root", "test");
  bool checked = false;
  setCheckDdlFunc([&](const SQuery* pQuery, ParserStage stage) {
    if (PARSER_STAGE_CALC_CONST != stage) return;
    checked = true;
    const auto* pSelect = (const SSelectStmt*)pQuery->pRoot;
    ASSERT_EQ(1, LIST_LENGTH(pSelect->pSubQueries));
    ASSERT_EQ(2, LIST_LENGTH(pSelect->pProjectionList));
    const SNode* pEmpty = nodesListGetNode(pSelect->pProjectionList, 0);
    ASSERT_EQ(QUERY_NODE_VALUE, nodeType(pEmpty));
    EXPECT_TRUE(((const SValueNode*)pEmpty)->isNull);
    const SNode* pLive = nodesListGetNode(pSelect->pProjectionList, 1);
    ASSERT_EQ(QUERY_NODE_REMOTE_VALUE, nodeType(pLive));
    EXPECT_EQ(0, ((const SRemoteValueNode*)pLive)->subQIdx);
    const auto* pInner = (const SSelectStmt*)nodesListGetNode(pSelect->pSubQueries, 0);
    ASSERT_EQ(QUERY_NODE_SELECT_STMT, nodeType((const SNode*)pInner));
    EXPECT_FALSE(pInner->isEmptyResult);
  });
  run("SELECT (SELECT c1 FROM t1 WHERE 1 = 0), (SELECT MAX(c1) FROM t1) FROM t1",
      TSDB_CODE_SUCCESS, PARSER_STAGE_CALC_CONST);
  ASSERT_TRUE(checked);
}

TEST_F(ParserSelectDdlTest, nestedEmptySubqueryPropagatesToParent) {
  useDb("root", "test");
  bool checked = false;
  setCheckDdlFunc([&](const SQuery* pQuery, ParserStage stage) {
    if (PARSER_STAGE_CALC_CONST != stage) return;
    checked = true;
    const auto* pSelect = (const SSelectStmt*)pQuery->pRoot;
    EXPECT_EQ(0, LIST_LENGTH(pSelect->pSubQueries));
    const SNode* pProjection = nodesListGetNode(pSelect->pProjectionList, 0);
    ASSERT_EQ(QUERY_NODE_VALUE, nodeType(pProjection));
    EXPECT_TRUE(((const SValueNode*)pProjection)->isNull);
    EXPECT_FALSE(pSelect->isEmptyResult);
  });
  run("SELECT (SELECT c1 FROM t1 WHERE c1 IN "
      "(SELECT c1 FROM t1 WHERE 1 = 0)) FROM t1",
      TSDB_CODE_SUCCESS, PARSER_STAGE_CALC_CONST);
  ASSERT_TRUE(checked);
}

TEST_F(ParserSelectDdlTest, nestedEmptyDependencyKeepsLiveSubqueries) {
  useDb("root", "test");
  bool checked = false;
  setCheckDdlFunc([&](const SQuery* pQuery, ParserStage stage) {
    if (PARSER_STAGE_CALC_CONST != stage) return;
    checked = true;
    const auto* pSelect = (const SSelectStmt*)pQuery->pRoot;
    ASSERT_EQ(2, LIST_LENGTH(pSelect->pSubQueries));
    for (int32_t i = 0; i < 2; ++i) {
      const SNode* pProjection = nodesListGetNode(pSelect->pProjectionList, i);
      ASSERT_EQ(QUERY_NODE_REMOTE_VALUE, nodeType(pProjection));
      EXPECT_EQ(i, ((const SRemoteValueNode*)pProjection)->subQIdx);
    }
    const auto* pInner = (const SSelectStmt*)nodesListGetNode(pSelect->pSubQueries, 0);
    EXPECT_FALSE(pInner->isEmptyResult);
    int32_t remoteRefs = 0;
    nodesWalkExpr(pInner->pWhere, [](SNode* pNode, void* pContext) {
      if (QUERY_NODE_REMOTE_VALUE == nodeType(pNode)) ++*(int32_t*)pContext;
      return DEAL_RES_CONTINUE;
    }, &remoteRefs);
    EXPECT_EQ(0, remoteRefs);
  });
  run("SELECT (SELECT c1 FROM t1 WHERE "
      "c1 > (SELECT c1 FROM t1 WHERE 1 = 0) OR c1 > 0 LIMIT 1), "
      "(SELECT MAX(c1) FROM t1) FROM t1",
      TSDB_CODE_SUCCESS, PARSER_STAGE_CALC_CONST);
  ASSERT_TRUE(checked);
}

TEST_F(ParserSelectDdlTest, emptySubqueriesRemapCorrelatedTemplate) {
  useDb("root", "test");
  bool checked = false;
  setCheckDdlFunc([&](const SQuery* pQuery, ParserStage stage) {
    if (PARSER_STAGE_CALC_CONST != stage) return;
    checked = true;
    const auto* pSelect = (const SSelectStmt*)pQuery->pRoot;
    ASSERT_EQ(2, LIST_LENGTH(pSelect->pSubQueries));
    const SNode* pCall = nodesListGetNode(pSelect->pProjectionList, 1);
    ASSERT_EQ(QUERY_NODE_CORRELATED_SUBQUERY, nodeType(pCall));
    const auto* pCorrelated = (const SCorrelatedSubqueryNode*)pCall;
    EXPECT_EQ(0, pCorrelated->templateId);
    EXPECT_EQ(1, LIST_LENGTH(pCorrelated->pParamBindings));
    const SNode* pLive = nodesListGetNode(pSelect->pProjectionList, 2);
    ASSERT_EQ(QUERY_NODE_REMOTE_VALUE, nodeType(pLive));
    EXPECT_EQ(1, ((const SRemoteValueNode*)pLive)->subQIdx);
  });
  run("SELECT (SELECT c1 FROM t1 WHERE 1 = 0), "
      "(SELECT h.c1 FROM st1s1 h WHERE h.c1 = r.c1 LIMIT 1), "
      "(SELECT MAX(c1) FROM t1) FROM t1 r",
      TSDB_CODE_SUCCESS, PARSER_STAGE_CALC_CONST);
  ASSERT_TRUE(checked);
}

TEST_F(ParserSelectDdlTest, emptyUnionBranchKeepsLiveScalarSubquery) {
  useDb("root", "test");
  bool checked = false;
  setCheckDdlFunc([&](const SQuery* pQuery, ParserStage stage) {
    if (PARSER_STAGE_CALC_CONST != stage) return;
    checked = true;
    ASSERT_EQ(QUERY_NODE_SELECT_STMT, nodeType(pQuery->pRoot));
    const auto* pSelect = (const SSelectStmt*)pQuery->pRoot;
    ASSERT_EQ(1, LIST_LENGTH(pSelect->pSubQueries));
    ASSERT_EQ(2, LIST_LENGTH(pSelect->pProjectionList));
    const SNode* pEmpty = nodesListGetNode(pSelect->pProjectionList, 0);
    ASSERT_EQ(QUERY_NODE_VALUE, nodeType(pEmpty));
    EXPECT_TRUE(((const SValueNode*)pEmpty)->isNull);
    const SNode* pLive = nodesListGetNode(pSelect->pProjectionList, 1);
    ASSERT_EQ(QUERY_NODE_REMOTE_VALUE, nodeType(pLive));
    EXPECT_EQ(0, ((const SRemoteValueNode*)pLive)->subQIdx);
    EXPECT_FALSE(pSelect->isEmptyResult);
  });
  for (const std::string sql : {
           "SELECT (SELECT MIN(c1) FROM t1), c1 FROM t1 WHERE 1 = 0 UNION ALL "
           "SELECT (SELECT c1 FROM t1 WHERE 1 = 0), (SELECT MAX(c1) FROM t1) FROM t1",
           "SELECT (SELECT c1 FROM t1 WHERE 1 = 0), (SELECT MAX(c1) FROM t1) FROM t1 "
           "UNION ALL SELECT c1, (SELECT MIN(c1) FROM t1) FROM t1 WHERE 1 = 0"}) {
    checked = false;
    run(sql, TSDB_CODE_SUCCESS, PARSER_STAGE_CALC_CONST);
    ASSERT_TRUE(checked);
  }
}

TEST_F(ParserSelectDdlTest, emptyUnionBranchKeepsInSubqueryType) {
  useDb("root", "test");
  bool checked = false;
  std::string originalSql[2];
  setCheckDdlFunc([&](const SQuery* pQuery, ParserStage stage) {
    if (PARSER_STAGE_TRANSLATE == stage) {
      const auto* pSelect = (const SSelectStmt*)pQuery->pRoot;
      ASSERT_EQ(2, LIST_LENGTH(pSelect->pSubQueries));
      for (int32_t i = 0; i < 2; ++i) {
        const SNode* pSubquery = nodesListGetNode(pSelect->pSubQueries, i);
        ASSERT_EQ(QUERY_NODE_SET_OPERATOR, nodeType(pSubquery));
        const auto* pSet = (const SSetOperator*)pSubquery;
        EXPECT_EQ(E_SUB_QUERY_COLUMN_DEDUP, pSet->subQType);
        ASSERT_NE(nullptr, pSet->pOrigSubquerySql);
        originalSql[i] = pSet->pOrigSubquerySql;
      }
      return;
    }
    if (PARSER_STAGE_CALC_CONST != stage) return;
    checked = true;
    const auto* pSelect = (const SSelectStmt*)pQuery->pRoot;
    ASSERT_EQ(2, LIST_LENGTH(pSelect->pSubQueries));
    ASSERT_EQ(2, LIST_LENGTH(pSelect->pProjectionList));
    for (int32_t i = 0; i < 2; ++i) {
      const SNode* pProjection = nodesListGetNode(pSelect->pProjectionList, i);
      ASSERT_EQ(QUERY_NODE_OPERATOR, nodeType(pProjection));
      const auto* pOp = (const SOperatorNode*)pProjection;
      EXPECT_EQ(i == 0 ? OP_TYPE_IN : OP_TYPE_NOT_IN, pOp->opType);
      ASSERT_EQ(QUERY_NODE_REMOTE_VALUE_LIST, nodeType(pOp->pRight));
      EXPECT_EQ(i, ((const SRemoteValueListNode*)pOp->pRight)->subQIdx);
      const SNode* pSubquery = nodesListGetNode(pSelect->pSubQueries, i);
      ASSERT_EQ(QUERY_NODE_SELECT_STMT, nodeType(pSubquery));
      const auto* pInner = (const SSelectStmt*)pSubquery;
      EXPECT_EQ(E_SUB_QUERY_COLUMN_DEDUP, pInner->subQType);
      EXPECT_FALSE(pInner->isEmptyResult);
      ASSERT_NE(nullptr, pInner->pOrigSubquerySql);
      EXPECT_EQ(originalSql[i], pInner->pOrigSubquerySql);
    }
  });
  run("SELECT c1 IN (SELECT c1 FROM t1 WHERE 1 = 0 UNION ALL SELECT c1 FROM t1), "
      "c1 NOT IN (SELECT c1 FROM t1 UNION ALL SELECT c1 FROM t1 WHERE 1 = 0) FROM t1",
      TSDB_CODE_SUCCESS, PARSER_STAGE_CALC_CONST);
  ASSERT_TRUE(checked);
}

TEST_F(ParserSelectDdlTest, emptySubqueriesRemapFlattenedUnionOperands) {
  useDb("root", "test");
  bool checked = false;
  setCheckDdlFunc([&](const SQuery* pQuery, ParserStage stage) {
    if (PARSER_STAGE_CALC_CONST != stage) return;
    checked = true;
    ASSERT_EQ(QUERY_NODE_SET_OPERATOR, nodeType(pQuery->pRoot));
    const auto* pSet = (const SSetOperator*)pQuery->pRoot;
    ASSERT_EQ(3, setOperatorChildCount(pSet));
    ASSERT_EQ(2, LIST_LENGTH(pSet->pSubQueries));
    for (int32_t i = 0; i < 3; ++i) {
      const auto* pOperand = (const SSelectStmt*)setOperatorChildAt(pSet, i);
      const SNode* pProjection = nodesListGetNode(pOperand->pProjectionList, 0);
      if (0 == i) {
        ASSERT_EQ(QUERY_NODE_VALUE, nodeType(pProjection));
        EXPECT_TRUE(((const SValueNode*)pProjection)->isNull);
      } else {
        ASSERT_EQ(QUERY_NODE_REMOTE_VALUE, nodeType(pProjection));
        EXPECT_EQ(i - 1, ((const SRemoteValueNode*)pProjection)->subQIdx);
      }
    }
  });
  run("SELECT (SELECT c1 FROM t1 WHERE 1 = 0), c1 FROM t1 UNION ALL "
      "SELECT (SELECT MAX(c1) FROM t1), c1 FROM t1 UNION ALL "
      "SELECT (SELECT MIN(c1) FROM t1), c1 FROM t1",
      TSDB_CODE_SUCCESS, PARSER_STAGE_CALC_CONST);
  ASSERT_TRUE(checked);
}

TEST_F(ParserSelectDdlTest, emptyExternalWindowSubqueryPropagates) {
  useDb("root", "test");
  bool checked = false;
  bool expectedEmpty = true;
  setCheckDdlFunc([&](const SQuery* pQuery, ParserStage stage) {
    if (PARSER_STAGE_CALC_CONST != stage) return;
    checked = true;
    const auto* pSelect = (const SSelectStmt*)pQuery->pRoot;
    EXPECT_EQ(expectedEmpty, pSelect->isEmptyResult);
    EXPECT_EQ(expectedEmpty ? QUERY_EXEC_MODE_EMPTY_RESULT : QUERY_EXEC_MODE_SCHEDULE, pQuery->execMode);
    if (!expectedEmpty) {
      EXPECT_EQ(0, LIST_LENGTH(pSelect->pSubQueries));
      const SNode* pProjection = nodesListGetNode(pSelect->pProjectionList, 0);
      ASSERT_EQ(QUERY_NODE_VALUE, nodeType(pProjection));
      EXPECT_TRUE(((const SValueNode*)pProjection)->isNull);
    }
  });
  run("SELECT SUM(c1) FROM t1 EXTERNAL_WINDOW"
      "((SELECT ts, ts + 1000 AS endtime FROM t1 WHERE 1 = 0) w)",
      TSDB_CODE_SUCCESS, PARSER_STAGE_CALC_CONST);
  ASSERT_TRUE(checked);
  checked = false;
  expectedEmpty = false;
  run("SELECT (SELECT SUM(c1) FROM t1 EXTERNAL_WINDOW"
      "((SELECT ts, ts + 1000 AS endtime FROM t1 WHERE 1 = 0) w)) FROM t1",
      TSDB_CODE_SUCCESS, PARSER_STAGE_CALC_CONST);
  ASSERT_TRUE(checked);
}

TEST_F(ParserSelectDdlTest, externalColumnFilterValidation) {
#ifndef TD_ENTERPRISE
  GTEST_SKIP() << "Federated query parse path is gated by TD_ENTERPRISE";
#else
  FederatedFlagGuard guard;
  login("root");
  g_mockCatalogService->createDatabase("vfilter", false, 0, TSDB_TIME_PRECISION_MICRO);
  useDb("root", "vfilter");

  std::vector<MockCatalogService::MockExtColDef> columns = {
      {"ts", TSDB_DATA_TYPE_TIMESTAMP, true, false, false, "timestamp"},
      {"device", TSDB_DATA_TYPE_BIGINT, true, false, false, "bigint"},
      {"value", TSDB_DATA_TYPE_DOUBLE, false, true, false, "double precision"},
      {"active", TSDB_DATA_TYPE_BOOL, false, true, false, "boolean"},
      {"created_at", TSDB_DATA_TYPE_TIMESTAMP, false, true, false, "timestamp"},
      {"time_of_day", TSDB_DATA_TYPE_BIGINT, false, true, false, "time"},
  };
  g_mockCatalogService->createExtSource("ext_filter_pg", EXT_SOURCE_POSTGRESQL, "127.0.0.1", 5432,
                                        "fake_user", "fake_db", "public");
  g_mockCatalogService->createExtTable("ext_filter_pg", "fake_db", "", "metrics", columns,
                                       TSDB_TIME_PRECISION_MICRO);

  runAsyncOnly("create vtable v_filter_ok (ts timestamp, value double from "
               "ext_filter_pg.fake_db.metrics.value where (device = 7) and value >= 1.5 and active = true and "
               "created_at < '2026-01-01' and time_of_day >= 45000000000)");
  runAsyncOnly("create vtable v_filter_binary (ts timestamp, value double from "
               "ext_filter_pg.fake_db.metrics.value where device = X'07')",
               TSDB_CODE_VTABLE_INVALID_EXT_FILTER);
  runAsyncOnly("create vtable test.v_filter_low_precision (ts timestamp, value double from "
               "ext_filter_pg.fake_db.metrics.value where device = 7)",
               TSDB_CODE_PAR_INVALID_REF_COLUMN_TYPE);
  runAsyncOnly("create vtable v_filter_bad_time (ts timestamp, value double from "
               "ext_filter_pg.fake_db.metrics.value where device = 7 and time_of_day >= '12:30:00')",
               TSDB_CODE_PAR_WRONG_VALUE_TYPE);
  runAsyncOnly("create vtable v_filter_missing_pk (ts timestamp, value double from "
               "ext_filter_pg.fake_db.metrics.value)",
               TSDB_CODE_VTABLE_INCOMPLETE_EXT_PK_FILTER);
  runAsyncOnly("create vtable v_filter_pk_non_eq (ts timestamp, value double from "
               "ext_filter_pg.fake_db.metrics.value where device > 7)",
               TSDB_CODE_VTABLE_INCOMPLETE_EXT_PK_FILTER);
  runAsyncOnly("create vtable v_filter_duplicate (ts timestamp, value double from "
               "ext_filter_pg.fake_db.metrics.value where device = 7 and device = 8)",
               TSDB_CODE_VTABLE_DUPLICATE_EXT_FILTER_COLUMN);
  runAsyncOnly("create vtable v_filter_or (ts timestamp, value double from "
               "ext_filter_pg.fake_db.metrics.value where device = 7 or active = true)",
               TSDB_CODE_VTABLE_INVALID_EXT_FILTER);
  runAsyncOnly("create vtable v_filter_rhs_col (ts timestamp, value double from "
               "ext_filter_pg.fake_db.metrics.value where device = value)",
               TSDB_CODE_VTABLE_INVALID_EXT_FILTER);
  runAsyncOnly("create vtable v_filter_qualified (ts timestamp, value double from "
               "ext_filter_pg.fake_db.metrics.value where metrics.device = 7)",
               TSDB_CODE_VTABLE_INVALID_EXT_FILTER);
  runAsyncOnly("create vtable v_filter_bad_timestamp (ts timestamp, value double from "
               "ext_filter_pg.fake_db.metrics.value where device = 7 and created_at = 1)",
               TSDB_CODE_VTABLE_INVALID_EXT_FILTER);
  runAsyncOnly("create vtable v_filter_bad_value (ts timestamp, value double from "
               "ext_filter_pg.fake_db.metrics.value where device = 'abc')",
               TSDB_CODE_PAR_WRONG_VALUE_TYPE);
  runAsyncOnly("create vtable v_filter_bad_float (ts timestamp, value double from "
               "ext_filter_pg.fake_db.metrics.value where device = 7 and value = 'abc')",
               TSDB_CODE_PAR_WRONG_VALUE_TYPE);
  runAsyncOnly("create vtable v_filter_bad_bool (ts timestamp, value double from "
               "ext_filter_pg.fake_db.metrics.value where device = 7 and active = 'not_bool')",
               TSDB_CODE_PAR_WRONG_VALUE_TYPE);
  runAsyncOnly("create vtable v_filter_local (ts timestamp, value int from test.t1.c1 where c2 = 1)",
               TSDB_CODE_VTABLE_EXT_FILTER_NOT_SUPPORTED);

  std::vector<MockCatalogService::MockExtColDef> influxColumns = {
      {"ts", TSDB_DATA_TYPE_TIMESTAMP, true, false, false, "Timestamp"},
      {"device", TSDB_DATA_TYPE_NCHAR, false, true, true, "Utf8"},
      {"value", TSDB_DATA_TYPE_DOUBLE, false, true, false, "Float64"},
  };
  g_mockCatalogService->createExtSource("ext_filter_influx", EXT_SOURCE_INFLUXDB, "127.0.0.1", 8086,
                                        "fake_user", "fake_db", "");
  g_mockCatalogService->createExtTable("ext_filter_influx", "fake_db", "", "metrics", influxColumns,
                                       TSDB_TIME_PRECISION_NANO);
  runAsyncOnly("create vtable v_influx_ns (ts timestamp, value double from "
               "ext_filter_influx.fake_db.metrics.value)",
               TSDB_CODE_PAR_INVALID_REF_COLUMN_TYPE);
  runAsyncOnly("create vtable v_filter_influx (ts timestamp, value double from "
               "ext_filter_influx.fake_db.metrics.value where device = 'd1')",
               TSDB_CODE_VTABLE_EXT_FILTER_NOT_SUPPORTED);

  ITableBuilder& alterTable =
      g_mockCatalogService->createTableBuilder("vfilter", "v_filter_alter", TSDB_VIRTUAL_NORMAL_TABLE, 2)
          .setPrecision(TSDB_TIME_PRECISION_MICRO)
          .setVgid(2)
          .addColumn("ts", TSDB_DATA_TYPE_TIMESTAMP)
          .addColumn("value", TSDB_DATA_TYPE_DOUBLE);
  alterTable.done();
  runAsyncOnly("alter vtable v_filter_alter add column value2 double from "
               "ext_filter_pg.fake_db.metrics.value where device = 8");
  runAsyncOnly("alter vtable v_filter_alter add column value2 double from "
               "ext_filter_pg.fake_db.metrics.value where device = 0b1000",
               TSDB_CODE_VTABLE_INVALID_EXT_FILTER);
  runAsyncOnly("alter vtable v_filter_alter alter column value set "
               "ext_filter_pg.fake_db.metrics.value where device = 9");
  runAsyncOnly("alter vtable v_filter_alter alter column value set null");

  std::vector<MockCatalogService::MockExtColDef> timestampOnlyColumns = {
      {"ts", TSDB_DATA_TYPE_TIMESTAMP, true, false, false, "timestamp"},
      {"value", TSDB_DATA_TYPE_DOUBLE, false, true, false, "double precision"},
  };
  g_mockCatalogService->createExtSource("ext_filter_single_pk", EXT_SOURCE_POSTGRESQL, "127.0.0.1", 5432,
                                        "fake_user", "fake_db", "public");
  g_mockCatalogService->createExtTable("ext_filter_single_pk", "fake_db", "", "metrics", timestampOnlyColumns,
                                       TSDB_TIME_PRECISION_MICRO);
  runAsyncOnly("create vtable v_filter_no_cond (ts timestamp, value double from "
               "ext_filter_single_pk.fake_db.metrics.value)");

  std::vector<MockCatalogService::MockExtColDef> noPrimaryKeyColumns = {
      {"ts", TSDB_DATA_TYPE_TIMESTAMP, false, false, false, "timestamp"},
      {"value", TSDB_DATA_TYPE_DOUBLE, false, true, false, "double precision"},
  };
  g_mockCatalogService->createExtSource("ext_filter_no_pk", EXT_SOURCE_POSTGRESQL, "127.0.0.1", 5432,
                                        "fake_user", "fake_db", "public");
  g_mockCatalogService->createExtTable("ext_filter_no_pk", "fake_db", "", "metrics", noPrimaryKeyColumns,
                                       TSDB_TIME_PRECISION_MICRO);
  runAsyncOnly("create vtable v_filter_no_pk (ts timestamp, value double from "
               "ext_filter_no_pk.fake_db.metrics.value)",
               TSDB_CODE_EXT_NO_TS_PRIMARY_KEY);

  std::vector<MockCatalogService::MockExtColDef> twoTimestampPrimaryKeys = {
      {"ts", TSDB_DATA_TYPE_TIMESTAMP, true, false, false, "timestamp"},
      {"ts2", TSDB_DATA_TYPE_TIMESTAMP, true, false, false, "timestamp"},
      {"value", TSDB_DATA_TYPE_DOUBLE, false, true, false, "double precision"},
  };
  g_mockCatalogService->createExtSource("ext_filter_two_ts", EXT_SOURCE_POSTGRESQL, "127.0.0.1", 5432,
                                        "fake_user", "fake_db", "public");
  g_mockCatalogService->createExtTable("ext_filter_two_ts", "fake_db", "", "metrics", twoTimestampPrimaryKeys,
                                       TSDB_TIME_PRECISION_MICRO);
  runAsyncOnly("create vtable v_filter_two_ts (ts timestamp, value double from "
               "ext_filter_two_ts.fake_db.metrics.value)",
               TSDB_CODE_EXT_NO_TS_PRIMARY_KEY);
#endif
}

TEST_F(ParserSelectTest, binaryLiteralExternalExpressions) {
  useDb("root", "test");
  run("SELECT c1 FROM v_stream_t2 WHERE c1 = 1");
  run("SELECT c1 FROM v_stream_t2 WHERE c1 = X'01'");
  run("SELECT c1 FROM v_stream_t2 WHERE c1 = X'01' + 0");
  run("SELECT c1 FROM v_stream_t2 WHERE c1 = CAST(X'01' AS INT)");
  run("SELECT c1 FROM v_stream_t2 WHERE c1 = LENGTH(X'01')");
  run("SELECT c1 + X'01' FROM v_stream_t2");
#ifndef TD_ENTERPRISE
  GTEST_SKIP() << "Federated query parse path is gated by TD_ENTERPRISE";
#else
  FederatedFlagGuard guard;
  registerExternalTimelineTable("ext_binary_guard");

  runAsyncOnly("SELECT id FROM ext_binary_guard.metrics WHERE id = 1");
  runAsyncOnly("SELECT id FROM ext_binary_guard.metrics WHERE id = X'01'");
  runAsyncOnly("SELECT id FROM ext_binary_guard.metrics WHERE id = X'01' + 0");
  runAsyncOnly("SELECT id FROM ext_binary_guard.metrics WHERE id = CAST(X'01' AS INT)");
  runAsyncOnly("SELECT id FROM ext_binary_guard.metrics WHERE id = LENGTH(X'01')");
  runAsyncOnly("SELECT id + X'01' FROM ext_binary_guard.metrics");
  runAsyncOnly("SELECT id FROM (SELECT id + X'01' AS id FROM ext_binary_guard.metrics) a");
  runAsyncOnly("SELECT t.c1 FROM t1 t JOIN ext_binary_guard.metrics e ON t.ts = e.ts AND e.id = X'01'");
#endif
}

TEST_F(ParserSelectTest, binaryLiteralCastKeepsVarbinaryColumnRestriction) {
  useDb("root", "test");
  g_mockCatalogService->createTableBuilder("test", "cast_binary_input", TSDB_NORMAL_TABLE, 2)
      .setVgid(1)
      .addColumn("ts", TSDB_DATA_TYPE_TIMESTAMP)
      .addColumn("payload", TSDB_DATA_TYPE_VARBINARY, 10 + VARSTR_HEADER_SIZE)
      .done();
  run("SELECT CAST(payload AS INT) FROM cast_binary_input", TSDB_CODE_FUNC_FUNTION_PARA_TYPE);
  run("SELECT CAST(X'01' AS INT) FROM cast_binary_input");
}

namespace {

SNodeList* createHint(SAstCreateContext* pCxt, std::string& hint) {
  SToken literal = {0};
  literal.z = &hint[0];
  literal.n = static_cast<uint32_t>(hint.size());
  return createHintNodeList(pCxt, &literal);
}

SNodeList* createHintWithParams(SAstCreateContext* pCxt, int32_t paramCount) {
  std::string hint = "/*+ BATCH_SCAN(";
  for (int32_t i = 0; i < paramCount; ++i) {
    if (0 != i) {
      hint += ',';
    }
    hint += "PARAM" + std::to_string(i);
  }
  hint += ") */";

  return createHint(pCxt, hint);
}

void checkHintParams(const SHintNode* pHint, int32_t paramCount) {
  ASSERT_NE(pHint->pParams, nullptr);
  ASSERT_EQ(taosArrayGetSize(pHint->pParams), paramCount);
  for (int32_t i = 0; i < paramCount; ++i) {
    const auto* param = static_cast<const SHintParam*>(taosArrayGet(pHint->pParams, i));
    ASSERT_NE(param, nullptr);
    EXPECT_EQ(param->type, TK_NK_ID);
    EXPECT_STREQ(param->value, ("PARAM" + std::to_string(i)).c_str());
  }
}

}  // namespace

TEST_F(ParserSelectTest, basic) {
  useDb("root", "test");

  run("SELECT * FROM t1");

  run("SELECT * FROM test.t1");

  run("SELECT ts, c1 FROM t1");

  run("SELECT ts, t.c1 FROM (SELECT * FROM t1) t");

  run("SELECT * FROM t1 tt1, t1 tt2 WHERE tt1.c1 = tt2.c1");

  run("SELECT * FROM st1");
}

TEST_F(ParserSelectTest, constant) {
  useDb("root", "test");

  run("SELECT 123, 20.4, 'abc', \"wxy\", timestamp '2022-02-09 17:30:20', true, false, 10s FROM t1");

  run("SELECT 1234567890123456789012345678901234567890, 20.1234567890123456789012345678901234567890, 'abc', \"wxy\", "
      "timestamp '2022-02-09 17:30:20', true, false, 15s FROM t1");

  run("SELECT 123 + 45 FROM t1 WHERE 2 - 1");

  run("SELECT * FROM t1 WHERE -2");
}

TEST_F(ParserSelectTest, timestampFunctionCoexistsWithKeyword) {
  useDb("root", "test");

  // Function calls with one, two and invalid argument counts must parse as function nodes.
  run("SELECT TIMESTAMP('2003-12-31'), TIMESTAMP('2003-12-31 12:00:00', '12:00:00') FROM t1");
  run("SELECT TIMESTAMP(), TIMESTAMP('2003-12-31', '12:00:00', 1) FROM t1",
      TSDB_CODE_FUNC_FUNTION_PARA_NUM, PARSER_STAGE_TRANSLATE);

  // Existing TIMESTAMP keyword positions must remain intact.
  run("SELECT 123, timestamp '2022-02-09 17:30:20', TIMESTAMP(ts) FROM t1");
}

TEST_F(ParserSelectTest, expression) {
  useDb("root", "test");

  run("SELECT ts + 10s, c1 + 10, concat(c2, 'abc') FROM t1");

  run("SELECT ts > 0, c1 < 20 and c2 = 'qaz' FROM t1");

  run("SELECT ts > 0, c1 between 10 and 20 and c2 = 'qaz' FROM t1");

  run("SELECT c1 | 10, c2 & 20, c4 | c5 FROM t1");

  run("SELECT CASE WHEN ts > '2020-1-1 10:10:10' THEN c1 + 10 ELSE c1 - 10 END FROM t1 "
      "WHERE CASE c1 WHEN c3 + 20 THEN c3 - 1 WHEN c3 + 10 THEN c3 - 2 ELSE 10 END > 0");
}

TEST_F(ParserSelectTest, condition) {
  useDb("root", "test");

  run("SELECT c1 FROM t1 WHERE ts in (true, false)");

  run("SELECT c1 FROM t1 WHERE NOT ts in (true, false)");

  run("SELECT * FROM t1 WHERE c1 > 10 and c1 is not null");

  run("SELECT * FROM t1 WHERE TBNAME like 'fda%' or TS > '2021-05-05 18:19:01.000'");
}

TEST_F(ParserSelectDdlTest, isBooleanTestSyntaxAndPrecedence) {
  useDb("root", "test");

  const char* sqls[] = {
      "SELECT c1 FROM t1 WHERE c1 IS TRUE",
      "SELECT c1 FROM t1 WHERE c1 IS FALSE",
      "SELECT c1 FROM t1 WHERE c1 IS UNKNOWN",
      "SELECT c1 FROM t1 WHERE c1 IS NOT TRUE",
      "SELECT c1 FROM t1 WHERE c1 IS NOT FALSE",
      "SELECT c1 FROM t1 WHERE c1 IS NOT UNKNOWN",
  };
  const EOperatorType expected[] = {
      OP_TYPE_IS_TRUE, OP_TYPE_IS_FALSE, OP_TYPE_IS_UNKNOWN,
      OP_TYPE_IS_NOT_TRUE, OP_TYPE_IS_NOT_FALSE, OP_TYPE_IS_NOT_UNKNOWN,
  };
  for (int32_t i = 0; i < 6; ++i) {
    setCheckDdlFunc([&expected, i](const SQuery* pQuery, ParserStage stage) {
      if (PARSER_STAGE_TRANSLATE != stage) return;
      const auto* pSelect = (const SSelectStmt*)pQuery->pRoot;
      ASSERT_NE(nullptr, pSelect->pWhere);
      ASSERT_EQ(QUERY_NODE_OPERATOR, nodeType(pSelect->pWhere));
      EXPECT_EQ(expected[i], ((const SOperatorNode*)pSelect->pWhere)->opType);
    });
    run(sqls[i]);
  }

  // IS shares the same precedence tier as IS NULL, so AND binds looser than IS.
  setCheckDdlFunc([](const SQuery* pQuery, ParserStage stage) {
    if (PARSER_STAGE_TRANSLATE != stage) return;
    const auto* pSelect = (const SSelectStmt*)pQuery->pRoot;
    ASSERT_EQ(QUERY_NODE_LOGIC_CONDITION, nodeType(pSelect->pWhere));
    const auto* pAnd = (const SLogicConditionNode*)pSelect->pWhere;
    ASSERT_EQ(LOGIC_COND_TYPE_AND, pAnd->condType);
    const SNode* pLeft = nodesListGetNode(pAnd->pParameterList, 0);
    const SNode* pRight = nodesListGetNode(pAnd->pParameterList, 1);
    ASSERT_EQ(QUERY_NODE_OPERATOR, nodeType(pLeft));
    EXPECT_EQ(OP_TYPE_IS_TRUE, ((const SOperatorNode*)pLeft)->opType);
    ASSERT_EQ(QUERY_NODE_OPERATOR, nodeType(pRight));
    EXPECT_EQ(OP_TYPE_IS_NOT_NULL, ((const SOperatorNode*)pRight)->opType);
  });
  run("SELECT c1 FROM t1 WHERE c1 IS TRUE AND c2 IS NOT NULL");
}

TEST_F(ParserSelectDdlTest, isBooleanTestUnknownRemainsNonReserved) {
  useDb("root", "test");
  run("SELECT c1 AS unknown FROM t1");
  run("SELECT true, false FROM t1");
}

// Verify that NOT accepts arbitrary scalar expressions (not only predicates) in
// SELECT projections, and that its precedence is looser than comparison/arithmetic
// but tighter than AND/OR, matching MySQL semantics.
TEST_F(ParserSelectDdlTest, notOperatorScalarAndPrecedence) {
  useDb("root", "test");

  // NOT on a bare column: projection must be a LOGIC_CONDITION(NOT) node whose
  // single parameter is the column reference.
  setCheckDdlFunc([](const SQuery* pQuery, ParserStage stage) {
    if (PARSER_STAGE_TRANSLATE != stage) return;
    const auto* pSelect = (const SSelectStmt*)pQuery->pRoot;
    ASSERT_EQ(1, LIST_LENGTH(pSelect->pProjectionList));
    const SNode* pProj = nodesListGetNode(pSelect->pProjectionList, 0);
    ASSERT_EQ(QUERY_NODE_LOGIC_CONDITION, nodeType(pProj));
    const auto* pNot = (const SLogicConditionNode*)pProj;
    EXPECT_EQ(LOGIC_COND_TYPE_NOT, pNot->condType);
    ASSERT_EQ(1, LIST_LENGTH(pNot->pParameterList));
    EXPECT_EQ(QUERY_NODE_COLUMN, nodeType(nodesListGetNode(pNot->pParameterList, 0)));
  });
  run("SELECT NOT c1 FROM t1");

  // Nested NOT: NOT NOT c1 produces two nested LOGIC_CONDITION(NOT) nodes.
  setCheckDdlFunc([](const SQuery* pQuery, ParserStage stage) {
    if (PARSER_STAGE_TRANSLATE != stage) return;
    const auto* pSelect = (const SSelectStmt*)pQuery->pRoot;
    const SNode* pProj = nodesListGetNode(pSelect->pProjectionList, 0);
    ASSERT_EQ(QUERY_NODE_LOGIC_CONDITION, nodeType(pProj));
    const auto* pOuter = (const SLogicConditionNode*)pProj;
    EXPECT_EQ(LOGIC_COND_TYPE_NOT, pOuter->condType);
    const SNode* pInner = nodesListGetNode(pOuter->pParameterList, 0);
    ASSERT_EQ(QUERY_NODE_LOGIC_CONDITION, nodeType(pInner));
    const auto* pNot = (const SLogicConditionNode*)pInner;
    EXPECT_EQ(LOGIC_COND_TYPE_NOT, pNot->condType);
    EXPECT_EQ(QUERY_NODE_COLUMN, nodeType(nodesListGetNode(pNot->pParameterList, 0)));
  });
  run("SELECT NOT NOT c1 FROM t1");

  // Precedence: NOT binds looser than +, so NOT 1+1 is NOT(1+1).
  // At TRANSLATE stage the addition is still an OPERATOR node (constant folding
  // happens later in CALC_CONST), so assert the ADD node under NOT.
  setCheckDdlFunc([](const SQuery* pQuery, ParserStage stage) {
    if (PARSER_STAGE_TRANSLATE != stage) return;
    const auto* pSelect = (const SSelectStmt*)pQuery->pRoot;
    const SNode* pProj = nodesListGetNode(pSelect->pProjectionList, 0);
    ASSERT_EQ(QUERY_NODE_LOGIC_CONDITION, nodeType(pProj));
    const auto* pNot = (const SLogicConditionNode*)pProj;
    EXPECT_EQ(LOGIC_COND_TYPE_NOT, pNot->condType);
    const SNode* pOperand = nodesListGetNode(pNot->pParameterList, 0);
    ASSERT_EQ(QUERY_NODE_OPERATOR, nodeType(pOperand));
    EXPECT_EQ(OP_TYPE_ADD, ((const SOperatorNode*)pOperand)->opType);
  });
  run("SELECT NOT 1+1");

  // Precedence: NOT binds looser than comparison, so NOT c1 > 1 is NOT(c1 > 1).
  setCheckDdlFunc([](const SQuery* pQuery, ParserStage stage) {
    if (PARSER_STAGE_TRANSLATE != stage) return;
    const auto* pSelect = (const SSelectStmt*)pQuery->pRoot;
    const SNode* pProj = nodesListGetNode(pSelect->pProjectionList, 0);
    ASSERT_EQ(QUERY_NODE_LOGIC_CONDITION, nodeType(pProj));
    const auto* pNot = (const SLogicConditionNode*)pProj;
    EXPECT_EQ(LOGIC_COND_TYPE_NOT, pNot->condType);
    const SNode* pOperand = nodesListGetNode(pNot->pParameterList, 0);
    ASSERT_EQ(QUERY_NODE_OPERATOR, nodeType(pOperand));
    EXPECT_EQ(OP_TYPE_GREATER_THAN, ((const SOperatorNode*)pOperand)->opType);
  });
  run("SELECT NOT c1 > 1 FROM t1");

  // Scalar NOT in WHERE: NOT c1 builds a LOGIC_CONDITION(NOT) condition.
  setCheckDdlFunc([](const SQuery* pQuery, ParserStage stage) {
    if (PARSER_STAGE_TRANSLATE != stage) return;
    const auto* pSelect = (const SSelectStmt*)pQuery->pRoot;
    ASSERT_NE(nullptr, pSelect->pWhere);
    ASSERT_EQ(QUERY_NODE_LOGIC_CONDITION, nodeType(pSelect->pWhere));
    const auto* pNot = (const SLogicConditionNode*)pSelect->pWhere;
    EXPECT_EQ(LOGIC_COND_TYPE_NOT, pNot->condType);
  });
  run("SELECT c1 FROM t1 WHERE NOT c1");

  // Existing predicate NOT remains valid. setCheckDdlFunc persists across run()
  // calls within a test case, so clear the WHERE-specific assertion before this
  // projection-only query (which has no WHERE clause).
  setCheckDdlFunc({});
  run("SELECT NOT (c1 > 1) FROM t1");
}

TEST_F(ParserSelectDdlTest, unaryBangNotSyntaxAndPrecedence) {
  useDb("root", "test");

  // `!c1` builds the same LOGIC_COND_TYPE_NOT node as keyword NOT.
  setCheckDdlFunc([](const SQuery* pQuery, ParserStage stage) {
    if (PARSER_STAGE_TRANSLATE != stage) return;
    const auto* pSelect = (const SSelectStmt*)pQuery->pRoot;
    ASSERT_EQ(1, LIST_LENGTH(pSelect->pProjectionList));
    const SNode* pExpr = nodesListGetNode(pSelect->pProjectionList, 0);
    ASSERT_EQ(QUERY_NODE_LOGIC_CONDITION, nodeType(pExpr));
    const auto* pNot = (const SLogicConditionNode*)pExpr;
    ASSERT_EQ(LOGIC_COND_TYPE_NOT, pNot->condType);
    ASSERT_EQ(1, LIST_LENGTH(pNot->pParameterList));
    EXPECT_EQ(QUERY_NODE_COLUMN, nodeType(nodesListGetNode(pNot->pParameterList, 0)));
  });
  run("SELECT !c1 FROM t1");

  // NULL operand is accepted and still produces a NOT node.
  setCheckDdlFunc([](const SQuery* pQuery, ParserStage stage) {
    if (PARSER_STAGE_TRANSLATE != stage) return;
    const auto* pSelect = (const SSelectStmt*)pQuery->pRoot;
    const SNode* pExpr = nodesListGetNode(pSelect->pProjectionList, 0);
    ASSERT_EQ(QUERY_NODE_LOGIC_CONDITION, nodeType(pExpr));
    EXPECT_EQ(LOGIC_COND_TYPE_NOT, ((const SLogicConditionNode*)pExpr)->condType);
  });
  run("SELECT !NULL FROM t1");

  // `!!c1` nests two NOT nodes.
  setCheckDdlFunc([](const SQuery* pQuery, ParserStage stage) {
    if (PARSER_STAGE_TRANSLATE != stage) return;
    const auto* pSelect = (const SSelectStmt*)pQuery->pRoot;
    const SNode* pExpr = nodesListGetNode(pSelect->pProjectionList, 0);
    ASSERT_EQ(QUERY_NODE_LOGIC_CONDITION, nodeType(pExpr));
    const auto* pOuter = (const SLogicConditionNode*)pExpr;
    ASSERT_EQ(LOGIC_COND_TYPE_NOT, pOuter->condType);
    const SNode* pInnerNode = nodesListGetNode(pOuter->pParameterList, 0);
    ASSERT_EQ(QUERY_NODE_LOGIC_CONDITION, nodeType(pInnerNode));
    EXPECT_EQ(LOGIC_COND_TYPE_NOT, ((const SLogicConditionNode*)pInnerNode)->condType);
  });
  run("SELECT !!c1 FROM t1");

  // `!=` stays one token: `!c1 != c2` is NOT_EQUAL with a NOT left operand.
  setCheckDdlFunc([](const SQuery* pQuery, ParserStage stage) {
    if (PARSER_STAGE_TRANSLATE != stage) return;
    const auto* pSelect = (const SSelectStmt*)pQuery->pRoot;
    const SNode* pExpr = nodesListGetNode(pSelect->pProjectionList, 0);
    ASSERT_EQ(QUERY_NODE_OPERATOR, nodeType(pExpr));
    const auto* pOp = (const SOperatorNode*)pExpr;
    EXPECT_EQ(OP_TYPE_NOT_EQUAL, pOp->opType);
    EXPECT_NE(0, pOp->flag & OPERATOR_FLAG_BANG_NE);
    ASSERT_EQ(QUERY_NODE_LOGIC_CONDITION, nodeType(pOp->pLeft));
    EXPECT_EQ(LOGIC_COND_TYPE_NOT, ((const SLogicConditionNode*)pOp->pLeft)->condType);
  });
  run("SELECT !c1 != c2 FROM t1");

  // Parenthesized comparisons are boolean primaries, so `!` must accept them
  // as operands without changing the `!c1 != c2` binding above.
  setCheckDdlFunc([](const SQuery* pQuery, ParserStage stage) {
    if (PARSER_STAGE_TRANSLATE != stage) return;
    const auto* pSelect = (const SSelectStmt*)pQuery->pRoot;
    const SNode* pExpr = nodesListGetNode(pSelect->pProjectionList, 0);
    ASSERT_EQ(QUERY_NODE_LOGIC_CONDITION, nodeType(pExpr));
    const auto* pNot = (const SLogicConditionNode*)pExpr;
    ASSERT_EQ(LOGIC_COND_TYPE_NOT, pNot->condType);
    ASSERT_EQ(1, LIST_LENGTH(pNot->pParameterList));
    const SNode* pInnerNode = nodesListGetNode(pNot->pParameterList, 0);
    ASSERT_EQ(QUERY_NODE_OPERATOR, nodeType(pInnerNode));
    const auto* pOp = (const SOperatorNode*)pInnerNode;
    EXPECT_EQ(OP_TYPE_NOT_EQUAL, pOp->opType);
    EXPECT_NE(0, pOp->flag & OPERATOR_FLAG_BANG_NE);
  });
  run("SELECT !(c1 != c2) FROM t1");

  // `!` binds tighter than `=`; keyword NOT binds looser.
  setCheckDdlFunc([](const SQuery* pQuery, ParserStage stage) {
    if (PARSER_STAGE_TRANSLATE != stage) return;
    const auto* pSelect = (const SSelectStmt*)pQuery->pRoot;
    const SNode* pExpr = nodesListGetNode(pSelect->pProjectionList, 0);
    ASSERT_EQ(QUERY_NODE_OPERATOR, nodeType(pExpr));
    const auto* pOp = (const SOperatorNode*)pExpr;
    EXPECT_EQ(OP_TYPE_EQUAL, pOp->opType);
    ASSERT_EQ(QUERY_NODE_LOGIC_CONDITION, nodeType(pOp->pLeft));
    EXPECT_EQ(LOGIC_COND_TYPE_NOT, ((const SLogicConditionNode*)pOp->pLeft)->condType);
  });
  run("SELECT !2 = 1 FROM t1");

  setCheckDdlFunc([](const SQuery* pQuery, ParserStage stage) {
    if (PARSER_STAGE_TRANSLATE != stage) return;
    const auto* pSelect = (const SSelectStmt*)pQuery->pRoot;
    const SNode* pExpr = nodesListGetNode(pSelect->pProjectionList, 0);
    ASSERT_EQ(QUERY_NODE_LOGIC_CONDITION, nodeType(pExpr));
    const auto* pNot = (const SLogicConditionNode*)pExpr;
    ASSERT_EQ(LOGIC_COND_TYPE_NOT, pNot->condType);
    const SNode* pInnerNode = nodesListGetNode(pNot->pParameterList, 0);
    ASSERT_EQ(QUERY_NODE_OPERATOR, nodeType(pInnerNode));
    EXPECT_EQ(OP_TYPE_EQUAL, ((const SOperatorNode*)pInnerNode)->opType);
  });
  run("SELECT NOT 2 = 1 FROM t1");

  // `!1+1` is `(!1)+1`.
  setCheckDdlFunc([](const SQuery* pQuery, ParserStage stage) {
    if (PARSER_STAGE_TRANSLATE != stage) return;
    const auto* pSelect = (const SSelectStmt*)pQuery->pRoot;
    const SNode* pExpr = nodesListGetNode(pSelect->pProjectionList, 0);
    ASSERT_EQ(QUERY_NODE_OPERATOR, nodeType(pExpr));
    const auto* pOp = (const SOperatorNode*)pExpr;
    EXPECT_EQ(OP_TYPE_ADD, pOp->opType);
    ASSERT_EQ(QUERY_NODE_LOGIC_CONDITION, nodeType(pOp->pLeft));
    EXPECT_EQ(LOGIC_COND_TYPE_NOT, ((const SLogicConditionNode*)pOp->pLeft)->condType);
  });
  run("SELECT !1+1 FROM t1");
}

TEST_F(ParserSelectTest, pseudoColumn) {
  useDb("root", "test");

  run("SELECT _WSTART, _WEND, COUNT(*) FROM t1 INTERVAL(10s)");
}

TEST_F(ParserSelectTest, intervalNaturalOffsetOverflow) {
  useDb("root", "testus");

  g_mockCatalogService->createTableBuilder("testus", "t_nano_interval", TSDB_NORMAL_TABLE, 2)
      .setPrecision(TSDB_TIME_PRECISION_NANO)
      .setVgid(1)
      .addColumn("ts", TSDB_DATA_TYPE_TIMESTAMP)
      .addColumn("c1", TSDB_DATA_TYPE_INT)
      .done();

  run("SELECT COUNT(*) FROM t_nano_interval INTERVAL(3504n, 3503n)", TSDB_CODE_PAR_INTER_VALUE_TOO_BIG);
}

TEST_F(ParserSelectTest, pseudoColumnSemanticCheck) {
  useDb("root", "test");

  run("SELECT TBNAME FROM (SELECT * FROM st1s1)", TSDB_CODE_PAR_INVALID_TBNAME, PARSER_STAGE_TRANSLATE);
  run("SELECT x.tbname FROM st1", TSDB_CODE_PAR_INVALID_TBNAME, PARSER_STAGE_TRANSLATE);
  run("SELECT * FROM (SELECT tbname, avg(c1) FROM st1 PARTITION BY tbname) a PARTITION BY a.tbname ORDER BY a.tbname");
}

TEST_F(ParserSelectTest, aggFunc) {
  useDb("root", "test");

  run("SELECT LEASTSQUARES(c1, -1, 1) FROM t1");
}

TEST_F(ParserSelectTest, multiResFunc) {
  useDb("root", "test");

  run("SELECT LAST(*), FIRST(*), LAST_ROW(*) FROM t1");

  run("SELECT LAST(c1, c2), FIRST(t1.*), LAST_ROW(c3) FROM t1");

  run("SELECT LAST(t2.*), FIRST(t1.c1, t2.*), LAST_ROW(t1.*, t2.*) FROM st1s1 t1, st1s2 t2 WHERE t1.ts = t2.ts");
}

TEST_F(ParserSelectTest, timelineFunc) {
  useDb("root", "test");

  run("SELECT LAST(*), FIRST(*) FROM t1");

  run("SELECT FIRST(ts), FIRST(c1), FIRST(c2), FIRST(c3) FROM t1");

  run("SELECT LAST(*), FIRST(*) FROM t1 GROUP BY c1");

  run("SELECT LAST(*), FIRST(*) FROM t1 INTERVAL(10s)");

  run("SELECT diff(c1) FROM t1");

  run("SELECT diff(c1) FROM t1 INTERVAL(10s)");

  run("SELECT derivative(c1, 1s, 0) FROM t1 INTERVAL(10s)");

  // timeline fallback: the subquery projects a TIMESTAMP column (ts), which diff uses as a degraded timeline
  run("select diff(ts) from (select _wstart as ts, count(*) from st1 partition by tbname interval(1d))");

  run("select diff(ts) from (select _wstart as ts, count(*) from st1 partition by tbname interval(1d) order by ts)");

  run("select t1.* from st1s1 t1, (select _wstart as ts, count(*) from st1s2 partition by tbname interval(1d)) t2 WHERE t1.ts = t2.ts");

  run("select t1.* from st1s1 t1, (select _wstart as ts, count(*) from st1s2 partition by tbname interval(1d) order by ts) t2 WHERE t1.ts = t2.ts");

}

TEST_F(ParserSelectTest, implicitHavingMatchesExplicitPartitionTimeline) {
  useDb("root", "test");

  run("SELECT IRATE(c1) FROM "
      "(SELECT ts, c1 FROM st1 PARTITION BY TRUE)",
      TSDB_CODE_PAR_NOT_ALLOWED_FUNC);
  run("SELECT IRATE(c1) FROM "
      "(SELECT ts, c1 FROM st1 HAVING c1 > 0)",
      TSDB_CODE_PAR_NOT_ALLOWED_FUNC);
  run("SELECT IRATE(c1) FROM "
      "(SELECT ts, c1 FROM st1 HAVING TRUE)",
      TSDB_CODE_PAR_NOT_ALLOWED_FUNC);
  run("SELECT IRATE(c1) FROM "
      "(SELECT ts, c1 FROM t1 PARTITION BY TRUE)",
      TSDB_CODE_PAR_NOT_ALLOWED_FUNC);
  run("SELECT IRATE(c1) FROM "
      "(SELECT ts, c1 FROM t1 HAVING c1 > 0)",
      TSDB_CODE_PAR_NOT_ALLOWED_FUNC);
  run("SELECT IRATE(c1) FROM "
      "(SELECT ts, c1 FROM st1s1 PARTITION BY TRUE)",
      TSDB_CODE_PAR_NOT_ALLOWED_FUNC);
  run("SELECT IRATE(c1) FROM "
      "(SELECT ts, c1 FROM st1s1 HAVING c1 > 0)",
      TSDB_CODE_PAR_NOT_ALLOWED_FUNC);
}

TEST_F(ParserSelectDdlTest,
       implicitHavingMatchesExplicitPartitionTimelineMode) {
  useDb("root", "test");

  ETimeLineMode expected = TIME_LINE_MULTI;
  setCheckDdlFunc([&](const SQuery* pQuery, ParserStage stage) {
    if (PARSER_STAGE_TRANSLATE != stage) {
      return;
    }
    ASSERT_EQ(QUERY_NODE_SELECT_STMT, nodeType(pQuery->pRoot));
    const SSelectStmt* pSelect = (const SSelectStmt*)pQuery->pRoot;
    EXPECT_EQ(expected, pSelect->timeLineResMode);
  });

  run("SELECT ts, c1 FROM t1 PARTITION BY TRUE");
  run("SELECT ts, c1 FROM t1 HAVING c1 > 0");
  run("SELECT ts, c1 FROM (SELECT ts, c1 FROM t1) PARTITION BY TRUE");
  run("SELECT ts, c1 FROM (SELECT ts, c1 FROM t1) HAVING c1 > 0");
  run("SELECT a.ts, a.c1 FROM t1 a JOIN st1s1 b ON a.ts = b.ts "
      "PARTITION BY TRUE");
  run("SELECT a.ts, a.c1 FROM t1 a JOIN st1s1 b ON a.ts = b.ts "
      "HAVING a.c1 > 0");

  expected = TIME_LINE_GLOBAL;
  run("SELECT 1 PARTITION BY TRUE");
  run("SELECT 1 HAVING TRUE");
}

TEST_F(ParserSelectDdlTest, implicitHavingSurvivesCloneAndJsonRoundTrip) {
  useDb("root", "test");

  setCheckDdlFunc([&](const SQuery* pQuery, ParserStage stage) {
    if (PARSER_STAGE_TRANSLATE != stage) {
      return;
    }

    SNode* pClone = nullptr;
    ASSERT_EQ(TSDB_CODE_SUCCESS,
              nodesCloneNode(pQuery->pRoot, &pClone));
    unique_ptr<SNode, decltype(&nodesDestroyNode)> cloneGuard(
        pClone, nodesDestroyNode);
    ASSERT_EQ(QUERY_NODE_SELECT_STMT, nodeType(pClone));
    EXPECT_TRUE(((SSelectStmt*)pClone)->implicitPartitionHaving);

    char*   pJson = nullptr;
    int32_t len = 0;
    ASSERT_EQ(TSDB_CODE_SUCCESS,
              nodesNodeToString(pQuery->pRoot, false, &pJson, &len));
    SNode* pRoundTrip = nullptr;
    int32_t code = nodesStringToNode(pJson, &pRoundTrip);
    taosMemoryFreeClear(pJson);
    ASSERT_EQ(TSDB_CODE_SUCCESS, code);
    unique_ptr<SNode, decltype(&nodesDestroyNode)> roundTripGuard(
        pRoundTrip, nodesDestroyNode);
    ASSERT_EQ(QUERY_NODE_SELECT_STMT, nodeType(pRoundTrip));
    EXPECT_TRUE(((SSelectStmt*)pRoundTrip)->implicitPartitionHaving);
  });

  run("SELECT c1 FROM t1 HAVING c1 > 0");
}

TEST_F(ParserSelectTest, implicitHavingDoesNotPreserveExternalTimeline) {
#ifndef TD_ENTERPRISE
  GTEST_SKIP() << "Federated query parse path is gated by TD_ENTERPRISE";
#else
  useDb("root", "test");
  FederatedFlagGuard guard;
  registerExternalTimelineTable("ext_timeline");

  runAsyncOnly("SELECT IRATE(id) FROM "
               "(SELECT ts, id FROM ext_timeline.metrics HAVING id > 0)",
               TSDB_CODE_PAR_NOT_ALLOWED_FUNC);
#endif
}

TEST_F(ParserSelectTest, selectFunc) {
  useDb("root", "test");

  // select function
  run("SELECT MAX(c1), MIN(c1) FROM t1");
  // select function for GROUP BY clause
  run("SELECT MAX(c1), MIN(c1) FROM t1 GROUP BY c1");
  // select function for INTERVAL clause
  run("SELECT MAX(c1), MIN(c1) FROM t1 INTERVAL(10s)");
  // select function along with the columns of select row
  run("SELECT MAX(c1), c2 FROM t1");
  run("SELECT MAX(c1), t1.* FROM t1");
  // select function along with the columns of select row, and with GROUP BY clause
  run("SELECT MAX(c1), c2 FROM t1 GROUP BY c3");
  run("SELECT MAX(c1), t1.* FROM t1 GROUP BY c3");
  // select function along with the columns of select row, and with window clause
  run("SELECT MAX(c1), c2 FROM t1 INTERVAL(10s)");
  run("SELECT MAX(c1), c2 FROM t1 SESSION(ts, 10s)");
  run("SELECT MAX(c1), c2 FROM t1 STATE_WINDOW(c3)");
  run("SELECT MAX(c1), c2 FROM t1 STATE_WINDOW(c3, 1)");
  run("SELECT MAX(c1), c2 FROM t1 STATE_WINDOW(c3, 1, 0)");
  run("SELECT MAX(c1), c2 FROM t1 STATE_WINDOW(c3, 1, NULL)",
      TSDB_CODE_PAR_SYNTAX_ERROR, PARSER_STAGE_PARSE);
  run("SELECT MAX(c1), c2 FROM t1 STATE_WINDOW(c3) EXTEND(1)");
  run("SELECT MAX(c1), c2 FROM t1 STATE_WINDOW(c3) EXTEND(1) ZEROTH_STATE(0)");
  run("SELECT MAX(c1), c2 FROM t1 STATE_WINDOW(c3) ZEROTH_STATE(NO_ZEROTH)");
  run("SELECT COUNT(*) FROM t1 STATE_WINDOW(CAST(c1 AS INT))");
  run("SELECT COUNT(*) FROM t1 STATE_WINDOW(CAST(1 AS INT))");
  run("SELECT COUNT(*) FROM t1 STATE_WINDOW(1)",
      TSDB_CODE_PAR_SYNTAX_ERROR, PARSER_STAGE_PARSE);
  run("SELECT COUNT(*) FROM t1 STATE_WINDOW(true)",
      TSDB_CODE_PAR_SYNTAX_ERROR, PARSER_STAGE_PARSE);
  run("SELECT COUNT(*) FROM t1 STATE_WINDOW('aaa')",
      TSDB_CODE_PAR_SYNTAX_ERROR, PARSER_STAGE_PARSE);
  run("SELECT COUNT(*) FROM st1 STATE_WINDOW(tag1)");
  run("SELECT COUNT(*) FROM st1 "
      "STATE_WINDOW(CASE WHEN tag1 > 1 THEN 1 ELSE 0 END)");
  run("SELECT COUNT(*) FROM t1 STATE_WINDOW(CASE WHEN c1 > 10 THEN 1 ELSE 0 END, c2)");
  run("SELECT COUNT(*) FROM st1 PARTITION BY tbname "
      "STATE_WINDOW(CASE WHEN tbname = 'st1s1' THEN 1 ELSE 0 END)");
  run("SELECT COUNT(*) FROM t1 STATE_WINDOW(c1, CASE WHEN c2 = 'abc' THEN 1 ELSE 0 END)");
    run("SELECT COUNT(*) FROM t1 STATE_WINDOW(c1, c1)",
      TSDB_CODE_PAR_INVALID_STATE_WIN_COL);
    run("SELECT COUNT(*) FROM t1 tt STATE_WINDOW(tt.c1, c1)",
      TSDB_CODE_PAR_INVALID_STATE_WIN_COL);
  run("SELECT COUNT(*) FROM t1 STATE_WINDOW(c1, c2, 1)",
      TSDB_CODE_PAR_SYNTAX_ERROR, PARSER_STAGE_PARSE);

  // Logic expressions as state key
  run("SELECT COUNT(*) FROM t1 STATE_WINDOW(c1 > 5)");
  run("SELECT COUNT(*) FROM t1 STATE_WINDOW(c1 = 0)");
  run("SELECT COUNT(*) FROM t1 STATE_WINDOW(c1 >= 10)");
  run("SELECT COUNT(*) FROM t1 STATE_WINDOW(c1 <> 0)");
  run("SELECT COUNT(*) FROM t1 STATE_WINDOW(c2 = 'abc')");
  run("SELECT COUNT(*) FROM t1 STATE_WINDOW(c1 IS NULL)");
  run("SELECT COUNT(*) FROM t1 STATE_WINDOW(c1 IS NOT NULL)");
  run("SELECT COUNT(*) FROM t1 STATE_WINDOW(c1 IN (1, 2, 3))");
  run("SELECT COUNT(*) FROM t1 STATE_WINDOW(c1 BETWEEN 1 AND 10)");
  run("SELECT COUNT(*) FROM t1 STATE_WINDOW(c1 > 5 AND c3 < 100)");
  run("SELECT COUNT(*) FROM t1 STATE_WINDOW(c1 > 5 OR c3 < 100)");
  run("SELECT COUNT(*) FROM t1 STATE_WINDOW(NOT c1 > 5)");
  run("SELECT COUNT(*) FROM t1 STATE_WINDOW((c1 > 5 AND c3 < 100) OR c1 = 0)");
  run("SELECT COUNT(*) FROM t1 STATE_WINDOW(c1 > 5, c3)");
  run("SELECT COUNT(*) FROM t1 STATE_WINDOW(c3, c1 > 5 AND c1 < 100)");
  run("SELECT COUNT(*) FROM t1 STATE_WINDOW(c1 > 5) EXTEND(1)");
  run("SELECT COUNT(*) FROM t1 STATE_WINDOW(c1 > 5) ZEROTH_STATE(true)");
  run("SELECT COUNT(*) FROM t1 STATE_WINDOW(c1 > 5) EXTEND(1) ZEROTH_STATE(false)");
  run("SELECT COUNT(*) FROM st1 STATE_WINDOW(tag1 > 1)");
  run("SELECT COUNT(*) FROM st1 PARTITION BY tbname STATE_WINDOW(tag1 > 1)");
  // Constant logic expressions → now allowed
  run("SELECT COUNT(*) FROM t1 STATE_WINDOW(1 > 0)");
  run("SELECT COUNT(*) FROM t1 STATE_WINDOW(1 = 1)");
  // Semi-constant logic expressions → now allowed
  run("SELECT COUNT(*) FROM t1 STATE_WINDOW(c1 > 5 AND 1 > 2)");
  run("SELECT COUNT(*) FROM t1 STATE_WINDOW(c1 > 5 OR 1 < 2)");
  run("SELECT COUNT(*) FROM t1 STATE_WINDOW(NOT 1 > 0)");
  // Duplicate logic expressions → reject
  run("SELECT COUNT(*) FROM t1 STATE_WINDOW(c1 > 5, c1 > 5)",
      TSDB_CODE_PAR_INVALID_STATE_WIN_COL);
}

TEST_F(ParserSelectTest, StateWindowStartEndDoesNotGateConnectedServerVersion) {
  useDb("root", "test");
  // State START/END is deployed by a full-cluster upgrade; mixed-version nodes are unsupported.
  ServerVersionGuard versionGuard;
  int32_t oldVersion = 0;
  int32_t currentVersion = 0;
  ASSERT_EQ(0, taosVersionStrToInt("3.0.0.0", &oldVersion));
  ASSERT_EQ(0, taosVersionStrToInt(td_version, &currentVersion));
  tsServerVerInt = oldVersion;
  run("SELECT COUNT(*) FROM t1 STATE_WINDOW(c1)");
  run("SELECT COUNT(*) FROM t1 STATE_WINDOW(c1) TRUE_FOR(END(COUNT 2))");
  tsServerVerInt = currentVersion;
  run("SELECT COUNT(*) FROM t1 STATE_WINDOW(c1) TRUE_FOR(END(COUNT 2))");
}

TEST_F(ParserSelectTest, StateWindowStartEndRequiresReplayableState) {
  useDb("root", "test");
  run("SELECT COUNT(*) FROM t1 STATE_WINDOW(c1 > 0) TRUE_FOR(END(COUNT 2))");
  run("SELECT COUNT(*) FROM t1 STATE_WINDOW(rand(c1) > 0.5) TRUE_FOR(END(COUNT 2))",
      TSDB_CODE_PAR_NOT_ALLOWED_FUNC);
  run("SELECT COUNT(*) FROM t1 STATE_WINDOW(c1 > 0, rand(c1) > 0.5) TRUE_FOR(START(COUNT 2))",
      TSDB_CODE_PAR_NOT_ALLOWED_FUNC);
  run("SELECT COUNT(*) FROM t1 STATE_WINDOW(rand(c1) > 0.5)");
  run("SELECT COUNT(*) FROM t1 STATE_WINDOW(rand(c1) > 0.5) TRUE_FOR(END(COUNT 0))");
  run("SELECT COUNT(*) FROM t1 STATE_WINDOW(rand(c1) > 0.5) TRUE_FOR(START(COUNT 0))");
  run("SELECT COUNT(*) FROM t1 STATE_WINDOW(generate_totp_code('JBSWY3DPEHPK3PXP')) "
      "TRUE_FOR(END(COUNT 2))", TSDB_CODE_PAR_NOT_ALLOWED_FUNC);
}

TEST_F(ParserSelectTest, StateWindowStartEndRejectsDurationColumnBeforeReadingValue) {
  useDb("root", "test");
  run("SELECT COUNT(*) FROM st1 STATE_WINDOW(c1) TRUE_FOR(START(tag1))",
      TSDB_CODE_STREAM_INVALID_TRIGGER);
  run("SELECT COUNT(*) FROM st1 STATE_WINDOW(c1) TRUE_FOR(END(tag1))",
      TSDB_CODE_STREAM_INVALID_TRIGGER);
}

TEST_F(ParserSelectTest, StateWindowStartEndAcceptsStatementTimeConstants) {
  useDb("root", "test");
  run("SELECT COUNT(*) FROM t1 STATE_WINDOW(ts < NOW()) TRUE_FOR(END(COUNT 2))");
  run("SELECT COUNT(*) FROM t1 STATE_WINDOW(ts < TODAY()) TRUE_FOR(END(COUNT 2))");
}

TEST_F(ParserSelectTest, IndefiniteRowsFunc) {
  useDb("root", "test");

  run("SELECT DIFF(c1) FROM t1");
}

TEST_F(ParserSelectTest, IndefiniteRowsFuncSemanticCheck) {
  useDb("root", "test");

  run("SELECT DIFF(c1), c2 FROM t1");

  run("SELECT DIFF(c1), tbname FROM t1");

  run("SELECT DIFF(c1), count(*) FROM t1", TSDB_CODE_PAR_NOT_ALLOWED_FUNC);

  run("SELECT DIFF(c1), CSUM(c1) FROM t1", TSDB_CODE_PAR_NOT_ALLOWED_FUNC);
}

TEST_F(ParserSelectTest, useDefinedFunc) {
  useDb("root", "test");

  run("SELECT udf1(c1) FROM t1");

  run("SELECT udf2(c1) FROM t1 GROUP BY c2");
}

TEST_F(ParserSelectTest, uniqueFunc) {
  useDb("root", "test");

  run("SELECT UNIQUE(c1) FROM t1");

  run("SELECT UNIQUE(c2 + 10) FROM t1 WHERE c1 > 10");

  run("SELECT UNIQUE(c2 + 10), ts, c2 FROM t1 WHERE c1 > 10");
}

TEST_F(ParserSelectTest, uniqueFuncSemanticCheck) {
  useDb("root", "test");

  run("SELECT UNIQUE(c1) FROM t1 INTERVAL(10S)", TSDB_CODE_PAR_NOT_ALLOWED_FUNC);

  run("SELECT UNIQUE(c1) FROM t1 GROUP BY c2", TSDB_CODE_PAR_NOT_ALLOWED_FUNC);
}

TEST_F(ParserSelectTest, tailFunc) {
  useDb("root", "test");

  run("SELECT TAIL(c1, 10) FROM t1");

  run("SELECT TAIL(c2 + 10, 10, 80) FROM t1 WHERE c1 > 10");
}

TEST_F(ParserSelectTest, tailFuncSemanticCheck) {
  useDb("root", "test");

  run("SELECT TAIL(c1, 10) FROM t1 INTERVAL(10S)", TSDB_CODE_PAR_NOT_ALLOWED_FUNC);

  run("SELECT TAIL(c1, 10) FROM t1 GROUP BY c2", TSDB_CODE_PAR_NOT_ALLOWED_FUNC);
}

TEST_F(ParserSelectTest, partitionBy) {
  useDb("root", "test");

  run("SELECT c1, c2 FROM t1 PARTITION BY c2");

  run("SELECT SUM(c1), c2 FROM t1 PARTITION BY c2");

  run("SELECT SUM(c1), c1 + 10 cc1 FROM t1 PARTITION BY cc1");

  run("SELECT c1 AS new_c1, COUNT(c1) AS c1 FROM t1 PARTITION BY c1");
}

TEST_F(ParserSelectTest, partitionBySemanticCheck) {
  useDb("root", "test");

  run("SELECT SUM(c1), c2, c3 FROM t1 PARTITION BY c2", TSDB_CODE_PAR_NOT_SINGLE_GROUP);
}

TEST_F(ParserSelectTest, groupBy) {
  useDb("root", "test");

  run("SELECT COUNT(*) cnt FROM t1 WHERE c1 > 0");

  run("SELECT COUNT(*), c2 cnt FROM t1 WHERE c1 > 0 GROUP BY c2");

  run("SELECT COUNT(*) cnt FROM t1 WHERE c1 > 0 GROUP BY c2 having COUNT(c1) > 10");

  run("SELECT COUNT(*), c1, c2 + 10, c1 + c2 cnt FROM t1 WHERE c1 > 0 GROUP BY c2, c1");

  run("SELECT COUNT(*), c1 + 10, c2 cnt FROM t1 WHERE c1 > 0 GROUP BY c1 + 10, c2");

  run("SELECT COUNT(*), c1 + 10 cc1 FROM t1 GROUP BY cc1");

  run("SELECT c1 AS new_c1, COUNT(c1) AS c1 FROM t1 GROUP BY c1");
  run("SELECT c1 new_id, COUNT(c1) c1 FROM t1 GROUP BY c1 ORDER BY new_id");
}

TEST_F(ParserSelectTest, groupBySemanticCheck) {
  useDb("root", "test");

  run("SELECT COUNT(*) cnt, c1 FROM t1 WHERE c1 > 0", TSDB_CODE_PAR_NOT_SINGLE_GROUP);
  run("SELECT COUNT(*) cnt, c2 FROM t1 WHERE c1 > 0 GROUP BY c1", TSDB_CODE_PAR_GROUPBY_LACK_EXPRESSION);
}

TEST_F(ParserSelectTest, havingCheck) {
  useDb("root", "test");

  run("select tbname,count(*) from st1 partition by tbname having c1>0", TSDB_CODE_PAR_INVALID_OPTR_USAGE);

  run("select tbname,count(*) from st1 group by tbname having c1>0", TSDB_CODE_PAR_GROUPBY_LACK_EXPRESSION);

  run("select max(c1) from st1 group by tbname having c1>0");

  run("select max(c1) from st1 partition by tbname having c1>0");
}


TEST_F(ParserSelectTest, orderBy) {
  useDb("root", "test");

  run("SELECT COUNT(*) cnt FROM t1 WHERE c1 > 0 GROUP BY c2 order by cnt");

  run("SELECT COUNT(*) cnt FROM t1 WHERE c1 > 0 GROUP BY c2 order by 1");
}

TEST_F(ParserSelectTest, distinct) {
  useDb("root", "test");

  run("SELECT distinct c1, c2 FROM t1 WHERE c1 > 0 order by c1");

  run("SELECT distinct c1 + 10, c2 FROM t1 WHERE c1 > 0 order by c1 + 10, c2");

  run("SELECT distinct c1 + 10 cc1, c2 cc2 FROM t1 WHERE c1 > 0 order by cc1, c2");

  run("SELECT distinct COUNT(c2) FROM t1 WHERE c1 > 0 GROUP BY c1 order by COUNT(c2)");
}

TEST_F(ParserSelectTest, limit) {
  useDb("root", "test");

  run("SELECT c1, c2 FROM t1 LIMIT 10");

  run("(SELECT c1, c2 FROM t1 LIMIT 10)");
}

TEST_F(ParserSelectTest, limitZeroUsesEmptyResult) {
  useDb("root", "test");

  run("SELECT c1, c2 FROM t1 LIMIT 0");
  ASSERT_EQ(QUERY_EXEC_MODE_EMPTY_RESULT, getLastExecMode());

  run("SELECT c1, c2 FROM t1 LIMIT 0 OFFSET 5");
  ASSERT_EQ(QUERY_EXEC_MODE_EMPTY_RESULT, getLastExecMode());

  run("SELECT c1, c2 FROM t1 LIMIT 5, 0");
  ASSERT_EQ(QUERY_EXEC_MODE_EMPTY_RESULT, getLastExecMode());

  run("SELECT c1, c2 FROM t1 LIMIT 1");
  ASSERT_EQ(QUERY_EXEC_MODE_SCHEDULE, getLastExecMode());

  run("SELECT c1 FROM t1 UNION ALL SELECT c1 FROM t1 LIMIT 0");
  ASSERT_EQ(QUERY_EXEC_MODE_EMPTY_RESULT, getLastExecMode());

  run("SELECT COUNT(*) FROM t1 LIMIT 0");
  ASSERT_EQ(QUERY_EXEC_MODE_EMPTY_RESULT, getLastExecMode());

  // LIMIT 0 narrows the inner statement's own result.  An aggregate over that
  // empty input still owes the client its single row of 0, so the outer COUNT
  // must run; the same applies to a constant-false predicate in the same
  // position.
  run("SELECT COUNT(*) FROM (SELECT c1 FROM t1 LIMIT 0)");
  ASSERT_EQ(QUERY_EXEC_MODE_SCHEDULE, getLastExecMode());

  run("SELECT COUNT(*) FROM (SELECT c1 FROM t1 WHERE 0=1)");
  ASSERT_EQ(QUERY_EXEC_MODE_SCHEDULE, getLastExecMode());

  // A non-aggregate outer statement has no row to preserve and can inherit
  // the empty result from its derived table.
  run("SELECT c1 FROM (SELECT c1 FROM t1 LIMIT 0)");
  ASSERT_EQ(QUERY_EXEC_MODE_EMPTY_RESULT, getLastExecMode());

  // EXPLAIN must keep planning a LIMIT 0 query, while the existing empty-plan
  // behavior for a constant-false predicate remains unchanged.
  run("EXPLAIN SELECT c1, c2 FROM t1 LIMIT 0");
  ASSERT_EQ(QUERY_EXEC_MODE_SCHEDULE, getLastExecMode());

  run("EXPLAIN SELECT c1, c2 FROM t1 WHERE 0=1");
  ASSERT_EQ(QUERY_EXEC_MODE_EMPTY_RESULT, getLastExecMode());
}

TEST_F(ParserSelectTest, slimitWithoutFromMatchesLegacyBehavior) {
  useDb("root", "test");

  run("SELECT 1 SLIMIT 1");
  run("SELECT 1 WHERE TRUE SLIMIT 1 SOFFSET 1 LIMIT 1");
  run("SELECT 1 HAVING TRUE SLIMIT 1");
  run("SELECT c1 FROM t1 SLIMIT 1",
      TSDB_CODE_PAR_SLIMIT_LEAK_PARTITION_GROUP_BY);
}

TEST_F(ParserSelectTest, orderByWithoutFromMatchesLegacyBehavior) {
  useDb("root", "test");

  run("SELECT COUNT(1) ORDER BY c1");
  run("SELECT COUNT(1) HAVING COUNT(1) = 1 ORDER BY c1");
}

TEST_F(ParserSelectTest, implicitHavingWithOrdinaryColumns) {
  useDb("root", "test");

  run("SELECT c1, c2 FROM t1 HAVING c1 > 2 ORDER BY c1, c2");
}

TEST_F(ParserSelectTest, sqlWindowInlineRowsParse) {
  useDb("root", "test");
  run("SELECT avg(c1) OVER (PARTITION BY c2 ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t1",
      TSDB_CODE_SUCCESS, PARSER_STAGE_PARSE);
}

TEST_F(ParserSelectTest, sqlWindowNamedParse) {
  useDb("root", "test");
  run("SELECT max(c1) OVER win FROM t1 WINDOW win AS (ORDER BY ts ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)",
      TSDB_CODE_SUCCESS, PARSER_STAGE_PARSE);
}

TEST_F(ParserSelectTest, sqlWindowRangeDurationParse) {
  useDb("root", "test");
  run("SELECT avg(c1) OVER (ORDER BY ts RANGE BETWEEN 10m PRECEDING AND CURRENT ROW) FROM t1", TSDB_CODE_SUCCESS,
      PARSER_STAGE_PARSE);
  run("SELECT count(c1) OVER (ORDER BY c1 RANGE BETWEEN 10 PRECEDING AND CURRENT ROW) FROM t1");
  run("SELECT count(c1) OVER (ORDER BY c4 RANGE BETWEEN 10 PRECEDING AND CURRENT ROW) FROM t1");
  run("SELECT count(c1) OVER (ORDER BY ts RANGE BETWEEN 10 PRECEDING AND CURRENT ROW) FROM t1",
      TSDB_CODE_PAR_WINDOW_INVALID_BOUND, PARSER_STAGE_TRANSLATE);
  run("SELECT count(c1) OVER (ORDER BY c1 RANGE BETWEEN 10s PRECEDING AND CURRENT ROW) FROM t1",
      TSDB_CODE_PAR_WINDOW_INVALID_BOUND, PARSER_STAGE_TRANSLATE);
  run("SELECT count(c1) OVER (ORDER BY c2 RANGE BETWEEN 10 PRECEDING AND CURRENT ROW) FROM t1",
      TSDB_CODE_PAR_WINDOW_INVALID_BOUND, PARSER_STAGE_TRANSLATE);
}

TEST_F(ParserSelectTest, offsetWithoutLimitParse) {
  useDb("root", "test");
  run("SELECT ts, c1 FROM t1 OFFSET 10");
}

TEST_F(ParserSelectTest, sqlWindowKeywordsFallbackToIdentifiers) {
  useDb("root", "test");
  run("SELECT c1 current, c1 over, c1 rows, c1 preceding, c1 following, c1 unbounded FROM t1");
}

TEST_F(ParserSelectTest, sqlWindowFunctionAliasCompatibility) {
  useDb("root", "test");
  run("SELECT avg(c1) AS over FROM t1");
  run("SELECT avg(c1) over FROM t1", TSDB_CODE_PAR_SYNTAX_ERROR, PARSER_STAGE_PARSE);
}

TEST_F(ParserSelectTest, sqlWindowDedicatedFunctionsRequireOver) {
  useDb("root", "test");
  run("SELECT first_value(c1) FROM t1", TSDB_CODE_PAR_NOT_ALLOWED_FUNC, PARSER_STAGE_TRANSLATE);
  run("SELECT nth_value(c1, 1) FROM t1", TSDB_CODE_PAR_NOT_ALLOWED_FUNC, PARSER_STAGE_TRANSLATE);
}

TEST_F(ParserSelectTest, sqlWindowLagLeadKeepsLegacyParamRules) {
  useDb("root", "test");
  run("SELECT lag(c1) FROM t1");
  run("SELECT lead(c1) FROM t1");
  run("SELECT lag(c1, 0) FROM t1");
  run("SELECT lead(c1, 0) FROM t1");
  run("SELECT lag(c1, -1) FROM t1", TSDB_CODE_FUNC_FUNTION_PARA_VALUE, PARSER_STAGE_TRANSLATE);
  run("SELECT lead(c1, -1) FROM t1", TSDB_CODE_FUNC_FUNTION_PARA_VALUE, PARSER_STAGE_TRANSLATE);
  run("SELECT lag(c1) OVER (ORDER BY ts) FROM t1");
  run("SELECT lead(c1, 0) OVER (ORDER BY ts) FROM t1");
}

TEST_F(ParserSelectTest, sqlWindowRejectsIllegalLocations) {
  useDb("root", "test");
  run("SELECT c1 FROM t1 WHERE row_number() OVER (ORDER BY ts) > 1", TSDB_CODE_PAR_INVALID_WINDOW_FUNC,
      PARSER_STAGE_TRANSLATE);
  run("SELECT c1 FROM t1 GROUP BY row_number() OVER (ORDER BY ts)", TSDB_CODE_PAR_INVALID_WINDOW_FUNC,
      PARSER_STAGE_TRANSLATE);
  run("SELECT c1 FROM t1 HAVING rank() OVER (ORDER BY ts) > 1", TSDB_CODE_PAR_INVALID_WINDOW_FUNC,
      PARSER_STAGE_TRANSLATE);
  run("SELECT row_number() OVER (PARTITION BY row_number() OVER (ORDER BY ts) ORDER BY ts) FROM t1",
      TSDB_CODE_PAR_INVALID_WINDOW_FUNC, PARSER_STAGE_TRANSLATE);
  run("SELECT row_number() OVER (PARTITION BY sum(c1) ORDER BY ts) FROM t1", TSDB_CODE_PAR_INVALID_WINDOW_FUNC,
      PARSER_STAGE_TRANSLATE);
}

TEST_F(ParserSelectTest, sqlWindowAllowsPercentileAggregate) {
  useDb("root", "test");
  run("SELECT percentile(c1, 50) OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM t1");
}

TEST_F(ParserSelectTest, sqlWindowOrderByAggregate) {
  useDb("root", "test");
  run("SELECT c2, sum(c1), rank() OVER (ORDER BY sum(c1) DESC) FROM t1 GROUP BY c2");
  run("SELECT c2, rank() OVER (ORDER BY sum(c1) DESC) FROM t1 GROUP BY c2");
  run("SELECT c2, rank() OVER (ORDER BY abs(sum(c1)) + 1 DESC) FROM t1 GROUP BY c2");
  run("SELECT c2, rank() OVER (ORDER BY avg(c1), count(*), min(c1), max(c1), first(c1), last(c1)) "
      "FROM t1 GROUP BY c2");
  run("SELECT rank() OVER (ORDER BY sum(c1)) FROM t1");
  run("SELECT c2, count(c2) OVER (ORDER BY sum(c1) DESC) FROM t1 GROUP BY c2");
}

TEST_F(ParserSelectTest, sqlWindowOrderByAggregateRejectsUngroupedColumns) {
  useDb("root", "test");
  run("SELECT rank() OVER (ORDER BY sum(c1) + c1) FROM t1 GROUP BY c2", TSDB_CODE_PAR_GROUPBY_LACK_EXPRESSION,
      PARSER_STAGE_TRANSLATE);
  run("SELECT count(c2) OVER (ORDER BY sum(c1) + c1) FROM t1 GROUP BY c2", TSDB_CODE_PAR_GROUPBY_LACK_EXPRESSION,
      PARSER_STAGE_TRANSLATE);
  run("SELECT rank() OVER (ORDER BY sum(c1) + c1) FROM t1", TSDB_CODE_PAR_NOT_SINGLE_GROUP, PARSER_STAGE_TRANSLATE);
}

TEST_F(ParserSelectTest, sqlWindowCountGroupedRows) {
  useDb("root", "test");
  run("SELECT c2, count(*) OVER (ORDER BY sum(c1)) FROM t1 GROUP BY c2");
  run("SELECT c2, count(1) OVER (ORDER BY sum(c1)) FROM t1 GROUP BY c2");
  run("SELECT count(*) OVER (ORDER BY sum(c1)) FROM t1");
  run("SELECT count(1) OVER (ORDER BY sum(c1)) FROM t1");
}

TEST_F(ParserSelectTest, sqlWindowNamedValidation) {
  useDb("root", "test");
  run("SELECT avg(c1) OVER missing FROM t1", TSDB_CODE_PAR_WINDOW_NOT_DEFINED, PARSER_STAGE_TRANSLATE);
  run("SELECT avg(c1) OVER win FROM t1 WINDOW win AS (ORDER BY ts), win AS (ORDER BY c1)",
      TSDB_CODE_PAR_WINDOW_DUP_NAME, PARSER_STAGE_TRANSLATE);
}

TEST_F(ParserSelectTest, sqlWindowOrderAndFrameValidation) {
  useDb("root", "test");
  run("SELECT row_number() OVER (PARTITION BY c1) FROM t1", TSDB_CODE_PAR_WINDOW_ORDER_REQUIRED,
      PARSER_STAGE_TRANSLATE);
  run("SELECT avg(c1) OVER (ORDER BY ts, c2 RANGE BETWEEN 10m PRECEDING AND CURRENT ROW) FROM t1",
      TSDB_CODE_PAR_WINDOW_RANGE_MULTI_ORDER, PARSER_STAGE_TRANSLATE);
  run("SELECT avg(c1) OVER (ORDER BY ts, c2 RANGE BETWEEN CURRENT ROW AND CURRENT ROW) FROM t1");
  run("SELECT count(c1) OVER (ORDER BY c2 RANGE BETWEEN CURRENT ROW AND CURRENT ROW) FROM t1");
  run("SELECT avg(c1) OVER (ORDER BY ts DESC RANGE BETWEEN 10m PRECEDING AND CURRENT ROW) FROM t1");
  run("SELECT sum(c1) OVER (ORDER BY ts DESC) FROM t1");
  run("SELECT nth_value(c1, 0) OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM t1",
      TSDB_CODE_PAR_WINDOW_INVALID_ARGUMENT, PARSER_STAGE_TRANSLATE);
}

// INTERVAL(interval_val [, interval_offset]) [SLIDING (sliding_val)] [FILL(fill_mod_and_val)]
// fill_mod_and_val = { NONE | PREV | NULL | LINEAR | NEXT | value_mod }
// value_mod = VALUE , val ...
TEST_F(ParserSelectTest, interval) {
  useDb("root", "test");
  // INTERVAL(interval_val)
  run("SELECT COUNT(*) FROM t1 INTERVAL(10s)");
  // INTERVAL(interval_val, interval_offset)
  run("SELECT COUNT(*) FROM t1 INTERVAL(10s, 5s)");
  // INTERVAL(interval_val, interval_offset) SLIDING (sliding_val)
  run("SELECT COUNT(*) FROM t1 INTERVAL(10s, 5s) SLIDING(7s)");
  // INTERVAL(interval_val) FILL(NONE)
  run("SELECT COUNT(*) FROM t1 WHERE ts > TIMESTAMP '2022-04-01 00:00:00' and ts < TIMESTAMP '2022-04-30 23:59:59' "
      "INTERVAL(10s) FILL(NONE)");
}

TEST_F(ParserSelectTest, intervalHints) {
  useDb("root", "test");
  run("SELECT /*+ INTERVAL_LIMIT() */ _WSTART, MAX(c1) FROM st1 INTERVAL(10s) LIMIT 5");
  run("SELECT /*+ FAST_INTERVAL() INTERVAL_LIMIT() */ _WSTART, COUNT(*) FROM st1 INTERVAL(10s) LIMIT 5");
  run("SELECT /*+ FAST_INTERVAL() */ _WSTART, COUNT(*), AVG(c1) FROM st1 "
      "WHERE ts >= '2022-04-01 00:00:00' AND ts < '2022-04-01 01:00:00' INTERVAL(10s)");
  run("SELECT /*+ EX_INTERVAL() */ _WSTART, _WEND, _WDURATION, COUNT(*), SUM(c1), AVG(c1) FROM st1 "
      "WHERE ts >= '2022-04-01 00:00:00' AND ts < '2022-04-01 01:00:00' INTERVAL(10s)");
  run("SELECT /*+ SPLIT_SCAN() */ _WSTART, COUNT(*) FROM st1 "
      "WHERE ts >= '2022-04-01 00:00:00' AND ts < '2022-04-01 01:00:00' PARTITION BY TBNAME INTERVAL(10s)");
}

TEST_F(ParserSelectTest, noConcurrentLastScanHint) {
  initKeywordsTableOnce();
  for (std::string hint : {"/*+ NO_CONCURRENT_LAST_SCAN() */",
                           "/*+ no_concurrent_last_scan() */",
                           "/*+ NO_CONCURRENT_LAST_SCAN ( ) */",
                           "/*+ NO_CONCURRENT_LAST_SCAN() "
                           "NO_CONCURRENT_LAST_SCAN() */"}) {
    SCOPED_TRACE(hint);
    SParseContext query = {};
    SAstCreateContext context;
    initAstCreateContext(&query, &context);
    SNodeList* result = createHint(&context, hint);
    ASSERT_NE(result, nullptr);
    ASSERT_EQ(LIST_LENGTH(result), 1);
    EXPECT_EQ(((const SHintNode*)nodesListGetNode(result, 0))->option,
              HINT_NO_CONCURRENT_LAST_SCAN);
    EXPECT_EQ(context.errCode, TSDB_CODE_SUCCESS);
    nodesDestroyList(result);
  }

  for (std::string hint : {"/*+ NO_CONCURRENT_LAST_SCAN */",
                           "/*+ NO_CONCURRENT_LAST_SCAN(1) */",
                           "/*+ CONCURRENT_LAST_SCAN() */"}) {
    SCOPED_TRACE(hint);
    SParseContext query = {};
    SAstCreateContext context;
    initAstCreateContext(&query, &context);
    SNodeList* result = createHint(&context, hint);
    EXPECT_EQ(result, nullptr);
    EXPECT_EQ(context.errCode, TSDB_CODE_SUCCESS);
    nodesDestroyList(result);
  }

  useDb("root", "test");
  run("SELECT /*+ NO_CONCURRENT_LAST_SCAN() */ COUNT(*), LAST(c1) "
      "FROM st1 PARTITION BY tbname");
}

TEST_F(ParserSelectTest, noConcurrentLastScanCombinesWithOtherHints) {
  initKeywordsTableOnce();
  for (std::string hint : {
           "/*+ NO_CONCURRENT_LAST_SCAN() SKIP_TSMA() */",
           "/*+ SKIP_TSMA() NO_CONCURRENT_LAST_SCAN() */"}) {
    SCOPED_TRACE(hint);
    SParseContext query = {};
    SAstCreateContext context;
    initAstCreateContext(&query, &context);
    SNodeList* result = createHint(&context, hint);
    ASSERT_NE(result, nullptr);
    EXPECT_EQ(LIST_LENGTH(result), 2);
    EXPECT_EQ(context.errCode, TSDB_CODE_SUCCESS);
    nodesDestroyList(result);
  }
}

TEST_F(ParserSelectTest, hintParameterListDoesNotHaveFixedCapacity) {
  constexpr int32_t kLargeHintParamCount = 64;
  char          message[TSDB_ERROR_MSG_LEN] = {0};
  SParseContext query = {0};
  query.pMsg = message;
  query.msgLen = sizeof(message);

  SAstCreateContext context = {0};
  initAstCreateContext(&query, &context);

  SNodeList* result = createHintWithParams(&context, 0);
  ASSERT_NE(result, nullptr);
  ASSERT_EQ(LIST_LENGTH(result), 1);
  SNode* pNode = nodesListGetNode(result, 0);
  ASSERT_NE(pNode, nullptr);
  EXPECT_EQ(((SHintNode*)pNode)->option, HINT_BATCH_SCAN);
  EXPECT_EQ(((SHintNode*)pNode)->pParams, nullptr);
  EXPECT_EQ(context.errCode, TSDB_CODE_SUCCESS);
  nodesDestroyList(result);

  context = {0};
  initAstCreateContext(&query, &context);
  result = createHintWithParams(&context, kLargeHintParamCount);
  ASSERT_NE(result, nullptr);
  ASSERT_EQ(LIST_LENGTH(result), 1);
  pNode = nodesListGetNode(result, 0);
  ASSERT_NE(pNode, nullptr);
  const auto* pHint = (const SHintNode*)pNode;
  EXPECT_EQ(pHint->option, HINT_BATCH_SCAN);
  checkHintParams(pHint, kLargeHintParamCount);
  EXPECT_EQ(context.errCode, TSDB_CODE_SUCCESS);

  SNode* pClone = nullptr;
  ASSERT_EQ(nodesCloneNode(pNode, &pClone), TSDB_CODE_SUCCESS);
  ASSERT_NE(pClone, nullptr);
  const auto* pHintClone = (const SHintNode*)pClone;
  checkHintParams(pHintClone, kLargeHintParamCount);
  ASSERT_NE(pHintClone->pParams, pHint->pParams);
  for (int32_t i = 0; i < kLargeHintParamCount; ++i) {
    const auto* pSrcParam = static_cast<const SHintParam*>(taosArrayGet(pHint->pParams, i));
    const auto* pDstParam = static_cast<const SHintParam*>(taosArrayGet(pHintClone->pParams, i));
    ASSERT_NE(pSrcParam, nullptr);
    ASSERT_NE(pDstParam, nullptr);
    EXPECT_NE(pSrcParam->value, pDstParam->value);
  }
  nodesDestroyNode(pClone);
  nodesDestroyList(result);
}

TEST_F(ParserSelectTest, hintParametersPreserveTokenData) {
  char          message[TSDB_ERROR_MSG_LEN] = {0};
  SParseContext query = {0};
  query.pMsg = message;
  query.msgLen = sizeof(message);

  SAstCreateContext context = {0};
  initAstCreateContext(&query, &context);

  std::string hint = "/*+ BATCH_SCAN(PARAM,123,'value',1.5,true) */";
  SNodeList* result = createHint(&context, hint);
  ASSERT_NE(result, nullptr);
  ASSERT_EQ(LIST_LENGTH(result), 1);
  const auto* pHint = (const SHintNode*)nodesListGetNode(result, 0);
  ASSERT_NE(pHint, nullptr);
  ASSERT_NE(pHint->pParams, nullptr);
  ASSERT_EQ(taosArrayGetSize(pHint->pParams), 5);

  const uint32_t expectedTypes[] = {TK_NK_ID, TK_NK_INTEGER, TK_NK_STRING, TK_NK_FLOAT, TK_NK_BOOL};
  const char*    expectedValues[] = {"PARAM", "123", "'value'", "1.5", "true"};
  for (int32_t i = 0; i < 5; ++i) {
    const auto* param = static_cast<const SHintParam*>(taosArrayGet(pHint->pParams, i));
    ASSERT_NE(param, nullptr);
    EXPECT_EQ(param->type, expectedTypes[i]);
    EXPECT_STREQ(param->value, expectedValues[i]);
  }
  EXPECT_EQ(context.errCode, TSDB_CODE_SUCCESS);
  nodesDestroyList(result);
}

TEST_F(ParserSelectTest, intervalSemanticCheck) {
  useDb("root", "test");

  run("SELECT COUNT(*) FROM t1 INTERVAL(100s) SLIDING(1s)");
  run("SELECT COUNT(*) FROM t1 INTERVAL(100001a) SLIDING(1s)", TSDB_CODE_PAR_INTER_SLIDING_TOO_SMALL);

  // "SELECT c1 FROM t1 INTERVAL(10s)" is now valid in window projection (SCALAR) mode, negative test removed.
  run("SELECT DISTINCT c1, c2 FROM t1 WHERE c1 > 3 INTERVAL(1d) FILL(NEXT)",
      TSDB_CODE_PAR_FILL_NOT_ALLOWED_FUNC);
  run("SELECT HISTOGRAM(c1, 'log_bin', '{\"start\": -33,\"factor\": 55,\"count\": 5,\"infinity\": false}', 1) FROM t1 "
      "WHERE ts > TIMESTAMP '2022-04-01 00:00:00' and ts < TIMESTAMP '2022-04-30 23:59:59' INTERVAL(10s) FILL(NULL)",
      TSDB_CODE_PAR_FILL_NOT_ALLOWED_FUNC);
  run("SELECT _WSTART, _WEND, _WDURATION, sum(c1) FROM t1", TSDB_CODE_PAR_INVALID_WINDOW_PC);
  // SCALAR/AGG keyword without a window clause is invalid
  run("SELECT SCALAR c1 FROM t1", TSDB_CODE_PAR_INVALID_OPTR_USAGE);
  run("SELECT AGG count(*) FROM t1", TSDB_CODE_PAR_INVALID_OPTR_USAGE);
}

TEST_F(ParserSelectTest, interp) {
  useDb("root", "test");

  run("SELECT INTERP(c1) FROM t1 RANGE('2017-7-14 18:00:00', '2017-7-14 19:00:00') EVERY(5s) FILL(LINEAR)");
}

// A statement reaching translate through a clone of its parsed AST must be
// accepted exactly like the statement itself. Views (clientView.c) and bound
// prepared statements (qStmtBindParams) only ever translate such a clone, so
// a clone losing RANGE/EVERY/FILL rejects a valid INTERP query there with
// "Missing RANGE clause, EVERY clause or FILL clause".
TEST_F(ParserSelectTest, clonedAstInterp) {
  useDb("root", "test");

  runClonedAst("SELECT INTERP(c1) FROM t1 RANGE('2017-7-14 18:00:00', '2017-7-14 19:00:00') EVERY(5s) FILL(LINEAR)");
}

TEST_F(ParserSelectTest, clonedAstIndefiniteRowsFunc) {
  useDb("root", "test");

  runClonedAst("SELECT CSUM(c1) FROM t1");
}

TEST_F(ParserSelectTest, subquery) {
  useDb("root", "test");

  run("SELECT SUM(a) FROM (SELECT MAX(c1) a, ts FROM st1s1 INTERVAL(1m)) INTERVAL(1n)");

  run("SELECT SUM(a) FROM (SELECT MAX(c1) a, _wstart FROM st1s1 INTERVAL(1m)) INTERVAL(1n)");

  run("SELECT SUM(a) FROM (SELECT MAX(c1) a, ts FROM st1s1 PARTITION BY TBNAME INTERVAL(1m)) INTERVAL(1n)");

  run("SELECT SUM(a) FROM (SELECT MAX(c1) a, _wstart FROM st1s1 PARTITION BY TBNAME INTERVAL(1m) ORDER BY _WSTART) "
      "INTERVAL(1n)");

  run("SELECT diff(a) FROM (SELECT _wstart, tag1, tag2, MAX(c1) a FROM st1 PARTITION BY tag1 INTERVAL(1m)) PARTITION BY tag1");

  // timeline fallback: the subquery projects a TIMESTAMP column (_wstart), which diff uses as a degraded timeline
  run("SELECT diff(a) FROM (SELECT _wstart, tag1, tag2, MAX(c1) a FROM st1 PARTITION BY tag1 INTERVAL(1m)) PARTITION BY tag2");

  run("SELECT _C0 FROM (SELECT _ROWTS, ts FROM st1s1)");

  run("SELECT ts FROM (SELECT t1.ts FROM st1s1 t1)");

  run("(((SELECT t1.ts FROM st1s1 t1)))");
}

TEST_F(ParserSelectTest, subquerySemanticCheck) {
  useDb("root", "test");

  run("SELECT SUM(a) FROM (SELECT MAX(c1) a FROM st1s1 INTERVAL(1m)) INTERVAL(1n)",
      TSDB_CODE_PAR_NOT_ALLOWED_WIN_QUERY);

  run("SELECT ts FROM (SELECT t1.ts AS ts, t2.ts FROM st1s1 t1, st1s2 t2 WHERE t1.ts = t2.ts)",
      TSDB_CODE_PAR_AMBIGUOUS_COLUMN);

  run("SELECT ts FROM (SELECT ts AS c1 FROM st1s1 t1)", TSDB_CODE_PAR_INVALID_COLUMN);
}

TEST_F(ParserSelectTest, semanticCheck) {
  useDb("root", "test");

  // TSDB_CODE_PAR_INVALID_COLUMN
  run("SELECT c1, cc1 FROM t1", TSDB_CODE_PAR_INVALID_COLUMN);

  run("SELECT t1.c1, t1.cc1 FROM t1", TSDB_CODE_PAR_INVALID_COLUMN);

  // TSDB_CODE_PAR_GET_META_ERROR
  run("SELECT * FROM t10", TSDB_CODE_PAR_TABLE_NOT_EXIST);

  run("SELECT * FROM test.t10", TSDB_CODE_PAR_TABLE_NOT_EXIST);

  // TSDB_CODE_PAR_TABLE_NOT_EXIST
  run("SELECT t2.c1 FROM t1", TSDB_CODE_PAR_TABLE_NOT_EXIST);

  // TSDB_CODE_PAR_AMBIGUOUS_COLUMN
  run("SELECT c2 FROM t1 tt1, t1 tt2 WHERE tt1.c1 = tt2.c1", TSDB_CODE_PAR_AMBIGUOUS_COLUMN);

  run("SELECT c2 FROM (SELECT c1 c2, c2 FROM t1)", TSDB_CODE_PAR_AMBIGUOUS_COLUMN);

  bool keepColumnName = tsKeepColumnName;
  tsKeepColumnName = true;
  run("SELECT c1 FROM (SELECT COUNT(c1) c1, FIRST(c1) FROM t1)");
  run("SELECT LAST(c1) c1, FIRST(c1) FROM t1 ORDER BY c1");
  tsKeepColumnName = keepColumnName;

  // TSDB_CODE_PAR_WRONG_VALUE_TYPE
  run("SELECT timestamp '2010a' FROM t1", TSDB_CODE_PAR_WRONG_VALUE_TYPE);

  run("SELECT LAST(*) + SUM(c1) FROM t1", TSDB_CODE_PAR_NOT_SUPPORT_MULTI_RESULT);

  run("SELECT CEIL(LAST(ts, c1)) FROM t1", TSDB_CODE_FUNC_FUNTION_PARA_NUM);

  // TSDB_CODE_PAR_ILLEGAL_USE_AGG_FUNCTION
  run("SELECT c2 FROM t1 tt1 join t1 tt2 on COUNT(*) > 0", TSDB_CODE_PAR_ILLEGAL_USE_AGG_FUNCTION);

  run("SELECT c2 FROM t1 WHERE COUNT(*) > 0", TSDB_CODE_PAR_ILLEGAL_USE_AGG_FUNCTION);

  run("SELECT c2 FROM t1 GROUP BY COUNT(*)", TSDB_CODE_PAR_ILLEGAL_USE_AGG_FUNCTION);

  // TSDB_CODE_PAR_WRONG_NUMBER_OF_SELECT
  run("SELECT c2 FROM t1 order by 0", TSDB_CODE_PAR_WRONG_NUMBER_OF_SELECT);

  run("SELECT c2 FROM t1 order by 2", TSDB_CODE_PAR_WRONG_NUMBER_OF_SELECT);

  // TSDB_CODE_PAR_GROUPBY_LACK_EXPRESSION
  run("SELECT COUNT(*) cnt FROM t1 having c1 > 0",
      TSDB_CODE_PAR_INVALID_OPTR_USAGE);

  run("SELECT COUNT(*) cnt FROM t1 GROUP BY c2 having c1 > 0", TSDB_CODE_PAR_GROUPBY_LACK_EXPRESSION);

  run("SELECT COUNT(*), c1 cnt FROM t1 GROUP BY c2 having c2 > 0", TSDB_CODE_PAR_GROUPBY_LACK_EXPRESSION);

  run("SELECT COUNT(*) cnt FROM t1 GROUP BY c2 having c2 > 0 order by c1", TSDB_CODE_PAR_GROUPBY_LACK_EXPRESSION);

  // TSDB_CODE_PAR_NOT_SINGLE_GROUP
  run("SELECT COUNT(*), c1 FROM t1", TSDB_CODE_PAR_NOT_SINGLE_GROUP);

  run("SELECT COUNT(*) FROM t1 order by c1", TSDB_CODE_PAR_NOT_SINGLE_GROUP);

  run("SELECT c1 FROM t1 order by COUNT(*)", TSDB_CODE_PAR_ORDERBY_INVALID_EXPR);

  run("SELECT COUNT(*) FROM t1 order by COUNT(*)");

  run("SELECT COUNT(*) FROM t1 order by last(c2)");

  run("SELECT c1 FROM t1 order by last(ts)", TSDB_CODE_PAR_ORDERBY_INVALID_EXPR);

  run("SELECT ts FROM t1 order by last(ts)", TSDB_CODE_PAR_ORDERBY_INVALID_EXPR);

  run("SELECT c2 FROM t1 order by last(ts)", TSDB_CODE_PAR_ORDERBY_INVALID_EXPR);

  run("SELECT * FROM t1 order by last(ts)", TSDB_CODE_PAR_ORDERBY_INVALID_EXPR);

  run("SELECT last(ts) FROM t1 order by last(ts)");

  run("SELECT last(ts), ts, c1 FROM t1 order by last(ts)");

  run("SELECT ts, last(ts) FROM t1 order by last(ts)");

  run("SELECT first(ts), c2 FROM t1 order by last(c1)", TSDB_CODE_PAR_NOT_SINGLE_GROUP);

  run("SELECT c1 FROM t1 order by concat(c2, 'abc')");

  // TSDB_CODE_PAR_NOT_SELECT_EXPRESSION
  run("SELECT distinct c1, c2 FROM t1 WHERE c1 > 0 order by ts", TSDB_CODE_PAR_NOT_SELECT_EXPRESSION);

  run("SELECT distinct c1 FROM t1 WHERE c1 > 0 order by COUNT(c2)", TSDB_CODE_PAR_ORDERBY_INVALID_EXPR);

  run("SELECT distinct c2 FROM t1 WHERE c1 > 0 order by COUNT(c2)", TSDB_CODE_PAR_ORDERBY_INVALID_EXPR);
}

TEST_F(ParserSelectTest, syntaxError) {
  useDb("root", "test");

  run("SELECT CAST(? AS BINARY(10)) FROM t1", TSDB_CODE_PAR_SYNTAX_ERROR, PARSER_STAGE_PARSE);
}

TEST_F(ParserSelectTest, setOperator) {
  useDb("root", "test");

  run("SELECT * FROM t1 UNION ALL SELECT * FROM t1");

  run("(SELECT * FROM t1) UNION ALL (SELECT * FROM t1)");

  run("SELECT c1 FROM (SELECT c1 FROM t1 UNION ALL SELECT c1 FROM t1)");

  run("SELECT c1, c2 FROM t1 UNION ALL SELECT c1 as a, c2 as b FROM t1 ORDER BY c1");
}

TEST_F(ParserSelectTest, setOperatorSemanticCheck) {
  useDb("root", "test");

  run("SELECT c1, c2 FROM t1 UNION ALL SELECT c1, c2 FROM t1 ORDER BY ts", TSDB_CODE_PAR_ORDERBY_UNKNOWN_EXPR);
}

TEST_F(ParserSelectTest, informationSchema) {
  useDb("root", "information_schema");

  run("SELECT * FROM ins_databases WHERE name = 'information_schema'");

  run("SELECT * FROM ins_tags WHERE db_name = 'test' and table_name = 'st1'");

  run("SELECT * FROM (SELECT table_name FROM ins_tables) t WHERE table_name = 'a'");
}

TEST_F(ParserSelectTest, withoutFrom) {
  useDb("root", "test");

  run("SELECT 1");

  run("SELECT DATABASE()");

  run("SELECT CLIENT_VERSION()");

  run("SELECT SERVER_VERSION()");

  run("SELECT SERVER_STATUS()");

  run("SELECT CURRENT_USER()");

  run("SELECT USER()");
}

TEST_F(ParserSelectTest, withoutFromSemanticCheck) {
  useDb("root", "test");

  run("SELECT c1", TSDB_CODE_PAR_INVALID_COLUMN);
  run("SELECT TBNAME", TSDB_CODE_PAR_INVALID_TBNAME);
}

TEST_F(ParserSelectTest, joinSemanticCheck) {
  useDb("root", "test");

  run("SELECT * FROM (SELECT tag1, SUM(c1) s FROM st1 GROUP BY tag1) t1, st1 t2 where t1.tag1 = t2.tag1");

  run("SELECT count(*) FROM t1 a join t1 b on a.ts=b.ts where a.ts=b.ts");
}

TEST_F(ParserSelectTest, nestedJoinDirectInputs) {
  useDb("root", "test");

  const std::string nested =
      "(stream_t2 a JOIN stream_t2 b ON a.ts = b.ts) ";
  for (const std::string type : {"", "LEFT ", "FULL ", "LEFT SEMI ",
                                 "LEFT ANTI "}) {
    run("SELECT a.c1 FROM " + nested + type +
        "JOIN stream_t2 c ON b.ts = c.ts");
  }
  for (const std::string type : {"RIGHT ", "RIGHT SEMI ", "RIGHT ANTI "}) {
    run("SELECT a.c1 FROM stream_t2 c " + type + "JOIN " + nested +
        "ON c.ts = a.ts");
  }
  run("SELECT a.c1 FROM " + nested +
      "LEFT ASOF JOIN stream_t2 c ON a.ts >= c.ts");
  run("SELECT c.c1 FROM stream_t2 c RIGHT ASOF JOIN " + nested +
      "ON c.ts <= a.ts");
  run("SELECT a.c1 FROM " + nested +
      "LEFT WINDOW JOIN stream_t2 c WINDOW_OFFSET(-1s, 1s)");
  run("SELECT c.c1 FROM stream_t2 c RIGHT WINDOW JOIN " + nested +
      "WINDOW_OFFSET(-1s, 1s)");
}

TEST_F(ParserSelectDdlTest, explainUsesColumnTimestampPrecision) {
  useDb("root", "test");
  g_mockCatalogService
      ->createTableBuilder("testus", "t_nano_explain", TSDB_NORMAL_TABLE, 2)
      .setPrecision(TSDB_TIME_PRECISION_NANO)
      .setVgid(1)
      .addColumn("ts", TSDB_DATA_TYPE_TIMESTAMP)
      .done();
  const std::string sql =
      "SELECT a.ts, b.ts FROM t1 a LEFT WINDOW JOIN testus.t_nano_explain b "
      "WINDOW_OFFSET(-1s, 1s)";
  setCheckDdlFunc([](const SQuery* query, ParserStage stage) {
    if (stage != PARSER_STAGE_TRANSLATE) return;
    const SNode* root = query->pRoot;
    if (nodeType(root) == QUERY_NODE_EXPLAIN_STMT) {
      root = reinterpret_cast<const SExplainStmt*>(root)->pQuery;
    }
    ASSERT_EQ(nodeType(root), QUERY_NODE_SELECT_STMT);
    const auto* select = reinterpret_cast<const SSelectStmt*>(root);
    const SNode* field = nodesListGetNode(select->pProjectionList, 1);
    ASSERT_NE(field, nullptr);
    const auto* expr = reinterpret_cast<const SExprNode*>(field);
    EXPECT_EQ(expr->resType.precision, TSDB_TIME_PRECISION_NANO);
  });
  run(sql);
  run("EXPLAIN " + sql);
  run("EXPLAIN ANALYZE " + sql);
}

TEST_F(ParserSelectDdlTest, timestampSetMembershipSortUsesEncodedColumn) {
  useDb("root", "test");
  g_mockCatalogService
      ->createTableBuilder("testus", "t_nano_membership", TSDB_NORMAL_TABLE, 2)
      .setPrecision(TSDB_TIME_PRECISION_NANO)
      .setVgid(1)
      .addColumn("ts", TSDB_DATA_TYPE_TIMESTAMP)
      .done();
  setCheckDdlFunc([](const SQuery* query, ParserStage stage) {
    if (stage != PARSER_STAGE_TRANSLATE) return;
    ASSERT_EQ(nodeType(query->pRoot), QUERY_NODE_SELECT_STMT);
    const auto* select = reinterpret_cast<const SSelectStmt*>(query->pRoot);
    const SNode* inner = nodesListGetNode(select->pSubQueries, 0);
    ASSERT_NE(inner, nullptr);
    ASSERT_EQ(nodeType(inner), QUERY_NODE_SET_OPERATOR);
    const auto* set = reinterpret_cast<const SSetOperator*>(inner);
    const auto* order = reinterpret_cast<const SOrderByExprNode*>(
        nodesListGetNode(set->pOrderByList, 0));
    ASSERT_NE(order, nullptr);
    ASSERT_NE(order->pExpr, nullptr);
    ASSERT_EQ(nodeType(order->pExpr), QUERY_NODE_COLUMN);
    const auto* key = reinterpret_cast<const SColumnNode*>(order->pExpr);
    EXPECT_EQ(key->node.resType.type, TSDB_DATA_TYPE_VARBINARY);
    EXPECT_FALSE(key->isPrimTs);
    EXPECT_EQ(set->timeLineResMode, TIME_LINE_NONE);
  });
  run("SELECT ts IN (SELECT ts FROM t1 UNION ALL "
      "SELECT ts FROM testus.t_nano_membership ORDER BY ts DESC LIMIT 1) "
      "FROM t1");
}

// The planner checks precision and offset units after choosing the JOIN
// input's effective time column, which can differ from subtree precision.
TEST_F(ParserSelectTest, windowJoinOverJoinInputDefersTimeChecks) {
  useDb("root", "test");

  g_mockCatalogService
      ->createTableBuilder("testus", "t_nano_win", TSDB_NORMAL_TABLE, 2)
      .setPrecision(TSDB_TIME_PRECISION_NANO)
      .setVgid(1)
      .addColumn("ts", TSDB_DATA_TYPE_TIMESTAMP)
      .addColumn("c1", TSDB_DATA_TYPE_INT)
      .done();

  // Nanosecond JOIN input against a millisecond input.
  run("SELECT a.c1 FROM st1s1 a LEFT WINDOW JOIN "
      "(testus.t_nano_win b JOIN testus.t_nano_win c ON b.ts = c.ts) "
      "WINDOW_OFFSET(-1s, 1s)");

  // Both sides milliseconds, but the offset is finer than that.
  run("SELECT a.c1 FROM st1s1 a LEFT WINDOW JOIN "
      "(st1s2 b JOIN st1s3 c ON b.ts = c.ts) WINDOW_OFFSET(-1u, 1u)");

  // Same, with the JOIN input on the left and a nanosecond offset.
  run("SELECT a.c1 FROM (st1s1 a JOIN st1s2 b ON a.ts = b.ts) "
      "RIGHT WINDOW JOIN st1s3 c WINDOW_OFFSET(-1b, 1b)");

  // A legal second-level offset over the same JOIN input still passes.
  run("SELECT a.c1 FROM st1s1 a LEFT WINDOW JOIN "
      "(st1s2 b JOIN st1s3 c ON b.ts = c.ts) WINDOW_OFFSET(-1s, 1s)");
}

TEST_F(ParserSelectTest, nestedJoinTreeShapes) {
  useDb("root", "test");

  run("SELECT a.c1 FROM "
      "(((stream_t2 a JOIN stream_t2 b ON a.ts = b.ts) "
      "LEFT JOIN stream_t2 c ON b.ts = c.ts) "
      "RIGHT JOIN stream_t2 d ON c.ts = d.ts) "
      "FULL JOIN stream_t2 e ON d.ts = e.ts");
  run("SELECT a.c1 FROM "
      "(((stream_t2 a JOIN stream_t2 b ON a.ts = b.ts) "
      "JOIN (stream_t2 c JOIN stream_t2 d ON c.ts = d.ts) "
      "ON b.ts = c.ts) JOIN "
      "(stream_t2 e JOIN stream_t2 f ON e.ts = f.ts) "
      "ON d.ts = e.ts) JOIN "
      "(stream_t2 g JOIN stream_t2 h ON g.ts = h.ts) "
      "ON f.ts = g.ts");
  run("SELECT q.event_ts FROM "
      "(SELECT a.ts event_ts FROM stream_t2 a "
      "JOIN stream_t2 b ON a.ts = b.ts) q "
      "LEFT ASOF JOIN stream_t2 c ON q.event_ts >= c.ts");
  run("SELECT v.c1 FROM "
      "(v_stream_t2 v JOIN stream_t2 b ON v.ts = b.ts) "
      "LEFT ASOF JOIN stream_t2 c ON v.ts >= c.ts");
}

TEST_F(ParserSelectTest, nestedJoinKeepsInputScope) {
  useDb("root", "test");

  run("SELECT q.event_ts FROM "
      "(SELECT a.ts event_ts FROM stream_t2 a "
      "JOIN stream_t2 b ON a.ts = b.ts) q "
      "JOIN stream_t2 c ON b.ts = c.ts",
      TSDB_CODE_PAR_TABLE_NOT_EXIST);
}

TEST_F(ParserSelectTest, semiAntiPublishesBothInputs) {
  useDb("root", "test");
  for (const string kind : {"SEMI", "ANTI"}) {
    for (const string side : {"LEFT", "RIGHT"}) {
      const string input = "stream_t2 a " + side + " " + kind +
          " JOIN stream_t2 b ON a.ts = b.ts";
      SCOPED_TRACE(input);
      run("SELECT a.c1, b.c1 FROM " + input);
      run("SELECT * FROM " + input);
      run("SELECT a.*, b.* FROM " + input);
      run("SELECT a.c1, b.c1 FROM " + input +
          " WHERE a.c1 IS NULL OR b.c1 IS NULL ORDER BY a.c1, b.c1");
      run("SELECT a.c1, b.c1 FROM (" + input +
          ") JOIN stream_t2 c ON a.ts = c.ts");
      run("SELECT a.c1, b.c1 FROM (" + input +
          ") JOIN stream_t2 c ON b.ts = c.ts");
      for (const string time : {"a.c3", "b.c3"}) {
        run("SELECT a.c1, b.c1 FROM (" + input +
            ") LEFT WINDOW JOIN stream_t2 c WINDOW_TIME(" + time +
            ", c.ts) WINDOW_OFFSET(-1s, 1s)");
      }
      run("SELECT c1 FROM " + input, TSDB_CODE_PAR_AMBIGUOUS_COLUMN);
      run("SELECT b.c1 FROM (SELECT a.c1 FROM " + input + ") q",
          TSDB_CODE_PAR_TABLE_NOT_EXIST);
    }
  }
}

TEST_F(ParserSelectTest, nestedTemporalProjectedTimeConditions) {
  useDb("root", "test");

  const std::string input =
      "SELECT q.event_ts FROM (SELECT COALESCE(a.ts, b.ts) event_ts, "
      "a.c1 FROM stream_t2 a FULL JOIN stream_t2 b ON a.ts = b.ts) q "
      "LEFT ASOF JOIN stream_t2 c ON ";
  run(input + "q.event_ts >= c.ts");
  run(input + "c.ts <= q.event_ts AND q.c1 = c.c1");
  run(input + "q.event_ts >= c.c3");
  run(input + "q.event_ts >= c.c3 AND c.ts = q.event_ts",
      TSDB_CODE_QRY_INVALID_JOIN_CONDITION);
  run(input + "q.c1 >= c.c1",
      TSDB_CODE_QRY_INVALID_JOIN_CONDITION);
  run(input + "q.event_ts >= c.ts OR q.c1 = c.c1",
      TSDB_CODE_QRY_INVALID_JOIN_CONDITION);
  run(input + "q.event_ts >= c.ts AND q.c1 = 1",
      TSDB_CODE_QRY_INVALID_JOIN_CONDITION);
  run("SELECT q.event_ts FROM (SELECT c3 event_ts FROM stream_t2) q "
      "LEFT ASOF JOIN stream_t2 c ON q.event_ts >= c.ts");
  run("SELECT a.c1 FROM (stream_t2 a JOIN stream_t2 b ON a.ts = b.ts) "
      "LEFT ASOF JOIN stream_t2 c ON b.c3 >= c.ts");
}

TEST_F(ParserSelectTest, nestedWindowExplicitTimeScope) {
  useDb("root", "test");

  const std::string input =
      "SELECT a.c1 FROM (stream_t2 a JOIN stream_t2 b ON a.ts = b.ts) "
      "LEFT WINDOW JOIN stream_t2 c WINDOW_TIME(";
  const std::string offset = ") WINDOW_OFFSET(-1s, 1s)";
  run(input + "b.c3, c.ts" + offset);
  run(input + "c.ts, c.ts" + offset, TSDB_CODE_PAR_INVALID_COLUMN);
  run(input + "b.ts, b.ts" + offset, TSDB_CODE_PAR_INVALID_COLUMN);
  run(input + "b.missing, c.ts" + offset, TSDB_CODE_PAR_INVALID_COLUMN);
  run(input + "b.c1, c.ts" + offset,
      TSDB_CODE_PAR_INVALID_TIMELINE_QUERY);
  run(input + "ts, c.ts" + offset, TSDB_CODE_PAR_AMBIGUOUS_COLUMN);
  run("SELECT q.event_ts FROM "
      "((SELECT c3 event_ts FROM stream_t2) q "
      "JOIN stream_t2 b ON q.event_ts = b.ts) "
      "LEFT WINDOW JOIN stream_t2 c WINDOW_TIME(event_ts, c.ts) "
      "WINDOW_OFFSET(-1s, 1s)");
  run("SELECT q.event_ts FROM (SELECT COALESCE(a.ts, b.ts) event_ts "
      "FROM stream_t2 a FULL JOIN stream_t2 b ON a.ts = b.ts) q "
      "LEFT WINDOW JOIN stream_t2 c WINDOW_TIME(a.ts, c.ts) "
      "WINDOW_OFFSET(-1s, 1s)", TSDB_CODE_PAR_INVALID_COLUMN);
}

class ParserNestedTemporalTest : public ParserDdlTest {};

TEST_F(ParserNestedTemporalTest, windowTimeStatementClock) {
  useDb("root", "test");
  setCheckDdlFunc([](const SQuery* pQuery, ParserStage stage) {
    if (PARSER_STAGE_TRANSLATE != stage) return;
    const auto* pSelect = (const SSelectStmt*)pQuery->pRoot;
    const auto* pJoin = (const SJoinTableNode*)pSelect->pFromTable;
    const SNode* pLeft = nodesListGetNode(pJoin->pWindowTime, 0);
    const SNode* pRight = nodesListGetNode(pJoin->pWindowTime, 1);
    ASSERT_EQ(QUERY_NODE_VALUE, nodeType(pLeft));
    ASSERT_EQ(QUERY_NODE_VALUE, nodeType(pRight));
    EXPECT_EQ(((const SValueNode*)pLeft)->datum.i,
              ((const SValueNode*)pRight)->datum.i);
  });
  run("SELECT * FROM stream_t2 l LEFT WINDOW JOIN stream_t2 r "
      "WINDOW_TIME(NOW(), NOW()) WINDOW_OFFSET(0s, 0s)");
}

TEST_F(ParserNestedTemporalTest, deferredDefaultTime) {
  useDb("root", "test");
  setCheckDdlFunc([](const SQuery* pQuery, ParserStage stage) {
    if (PARSER_STAGE_TRANSLATE != stage) return;
    const auto* pSelect = (const SSelectStmt*)pQuery->pRoot;
    const auto* pJoin = (const SJoinTableNode*)pSelect->pFromTable;
    ASSERT_EQ(pJoin->addPrimCond, nullptr);
  });
  run("SELECT q.event_ts FROM (SELECT a.ts first_ts, "
      "COALESCE(a.ts, b.ts) event_ts FROM stream_t2 a "
      "FULL JOIN stream_t2 b ON a.ts = b.ts) q "
      "LEFT WINDOW JOIN stream_t2 c WINDOW_OFFSET(-1s, 1s)");
}

TEST_F(ParserNestedTemporalTest, explicitTimeBinding) {
  useDb("root", "test");
  setCheckDdlFunc([](const SQuery* pQuery, ParserStage stage) {
    if (PARSER_STAGE_TRANSLATE != stage) return;
    const auto* pSelect = (const SSelectStmt*)pQuery->pRoot;
    const auto* pJoin = (const SJoinTableNode*)pSelect->pFromTable;
    ASSERT_NE(pJoin->addPrimCond, nullptr);
    const auto* pCond = (const SOperatorNode*)pJoin->addPrimCond;
    const auto* pLeft = (const SColumnNode*)pCond->pLeft;
    const auto* pRight = (const SColumnNode*)pCond->pRight;
    EXPECT_STREQ(pLeft->tableAlias, "b");
    EXPECT_STREQ(pLeft->colName, "c3");
    EXPECT_STREQ(pRight->tableAlias, "c");
    EXPECT_STREQ(pRight->colName, "ts");
    EXPECT_EQ(pLeft->node.resType.type, TSDB_DATA_TYPE_TIMESTAMP);
    EXPECT_EQ(pLeft->colId, 4);
  });
  run("SELECT a.c1 FROM (stream_t2 a JOIN stream_t2 b ON a.ts = b.ts) "
      "LEFT WINDOW JOIN stream_t2 c WINDOW_TIME(b.c3, c.ts) "
      "WINDOW_OFFSET(-1s, 1s)");
}

TEST_F(ParserNestedTemporalTest, semiJoinPreservesNestedTimeSemantics) {
  useDb("root", "test");
  setCheckDdlFunc([](const SQuery* pQuery, ParserStage stage) {
    if (PARSER_STAGE_TRANSLATE != stage) return;
    const auto* pSelect = (const SSelectStmt*)pQuery->pRoot;
    const auto* pNullable = (const SColumnNode*)nodesListGetNode(
        pSelect->pProjectionList, 0);
    const auto* pPreserved = (const SColumnNode*)nodesListGetNode(
        pSelect->pProjectionList, 1);
    ASSERT_EQ(nodeType(pNullable), QUERY_NODE_COLUMN);
    ASSERT_EQ(nodeType(pPreserved), QUERY_NODE_COLUMN);
    EXPECT_FALSE(pNullable->isPrimTs);
    EXPECT_TRUE(pPreserved->isPrimTs);
  });
  const string input =
      "(stream_t2 a RIGHT JOIN stream_t2 b ON a.ts = b.ts)";
  for (const string kind : {"SEMI", "ANTI"}) {
    for (bool right : {false, true}) {
      const string sql = "SELECT a.ts, b.ts FROM " +
          (right ? "stream_t2 c RIGHT " + kind + " JOIN " + input :
                   input + " LEFT " + kind + " JOIN stream_t2 c") +
          " ON b.ts = c.ts";
      SCOPED_TRACE(sql);
      run(sql);
    }
  }
}

TEST_F(ParserNestedTemporalTest, semiAntiTimeIdentity) {
  useDb("root", "test");
  for (const string kind : {"SEMI", "ANTI"}) {
    for (bool right : {false, true}) {
      setCheckDdlFunc([&](const SQuery* pQuery, ParserStage stage) {
        if (PARSER_STAGE_TRANSLATE != stage) return;
        const auto* pSelect = (const SSelectStmt*)pQuery->pRoot;
        const auto* pLeft = (const SColumnNode*)nodesListGetNode(
            pSelect->pProjectionList, 0);
        const auto* pRight = (const SColumnNode*)nodesListGetNode(
            pSelect->pProjectionList, 1);
        EXPECT_EQ(pLeft->isPrimTs, kind == "SEMI" || !right);
        EXPECT_EQ(pRight->isPrimTs, kind == "SEMI" || right);
      });
      run("SELECT a.ts, b.ts FROM stream_t2 a " +
          string(right ? "RIGHT " : "LEFT ") + kind +
          " JOIN stream_t2 b ON a.c1 = b.c1");
    }
  }
}

TEST_F(ParserNestedTemporalTest, semiAntiNestedPeerTimeIdentity) {
  useDb("root", "test");
  for (const string kind : {"SEMI", "ANTI"}) {
    setCheckDdlFunc([&](const SQuery* pQuery, ParserStage stage) {
      if (PARSER_STAGE_TRANSLATE != stage) return;
      const auto* pSelect = (const SSelectStmt*)pQuery->pRoot;
      const auto* pNullable = (const SColumnNode*)nodesListGetNode(
          pSelect->pProjectionList, 0);
      const auto* pTime = (const SColumnNode*)nodesListGetNode(
          pSelect->pProjectionList, 1);
      EXPECT_FALSE(pNullable->isPrimTs);
      EXPECT_EQ(pTime->isPrimTs, kind == "SEMI");
    });
    const string input =
        "(stream_t2 a RIGHT JOIN stream_t2 b ON a.ts = b.ts)";
    for (bool right : {false, true}) {
      const string source = right ?
          input + " RIGHT " + kind + " JOIN stream_t2 c" :
          "stream_t2 c LEFT " + kind + " JOIN " + input;
      run("SELECT q.null_time, q.valid_time FROM "
          "(SELECT a.ts null_time, b.ts valid_time FROM " + source +
          " ON b.ts = c.ts) q");
    }
  }
}

TEST_F(ParserNestedTemporalTest, keepsTemporalCandidatesThroughCalcConst) {
  useDb("root", "test");
  bool temporal = true;
  setCheckDdlFunc([&](const SQuery* pQuery, ParserStage stage) {
    if (PARSER_STAGE_CALC_CONST != stage) return;
    const auto* pSelect = (const SSelectStmt*)pQuery->pRoot;
    const auto* pJoin = (const SJoinTableNode*)pSelect->pFromTable;
    const auto* pTemp = (const STempTableNode*)pJoin->pLeft;
    const auto* pSubquery = (const SSelectStmt*)pTemp->pSubquery;
    ASSERT_EQ(LIST_LENGTH(pSubquery->pProjectionList), temporal ? 3 : 1);
    const auto* pFirst = (const SExprNode*)nodesListGetNode(
        pSubquery->pProjectionList, 0);
    EXPECT_STREQ(pFirst->aliasName, temporal ? "first_time" : "k");
    if (temporal) {
      const auto* pSecond = (const SExprNode*)nodesListGetNode(
          pSubquery->pProjectionList, 1);
      EXPECT_STREQ(pSecond->aliasName, "second_time");
    }
  });
  const std::string input =
      "SELECT q.k, c.c1 FROM (SELECT a.c3 first_time, "
      "b.c3 second_time, a.c1 k FROM stream_t2 a "
      "JOIN stream_t2 b ON a.ts = b.ts ORDER BY second_time DESC) q ";
  run(input + "LEFT WINDOW JOIN stream_t2 c WINDOW_OFFSET(-1s, 1s)");
  temporal = false;
  run(input + "JOIN stream_t2 c ON q.k = c.c1");
}

TEST_F(ParserSelectTest, temporalJoinWithFromSubquery) {
  useDb("root", "test");

  run("SELECT l.c1, r.c1 FROM stream_t2 l LEFT ASOF JOIN "
      "(SELECT ts, c1 FROM stream_t2) r");
  run("SELECT l.c1, r.c1 FROM stream_t2 l LEFT WINDOW JOIN "
      "(SELECT c1, c3 event_ts FROM stream_t2 ORDER BY event_ts) r "
      "WINDOW_OFFSET(-1s, 1s)");
  run("SELECT l.event_ts, r.event_ts FROM "
      "(SELECT ts event_ts FROM stream_t2 ORDER BY event_ts DESC) l "
      "RIGHT ASOF JOIN "
      "(SELECT ts event_ts FROM stream_t2 ORDER BY event_ts DESC) r");
}

TEST_F(ParserSelectTest, temporalJoinWithVirtualTable) {
  useDb("root", "test");

  run("SELECT v.c1, r.c1 FROM v_stream_t2 v LEFT ASOF JOIN "
      "stream_t2 r");
}

TEST_F(ParserSelectTest, temporalJoinInputOrderAlignment) {
  useDb("root", "test");
  for (const auto& left : {"ORDER BY c1", "ORDER BY ts",
                           "ORDER BY ts DESC"}) {
    for (const auto& right : {"ORDER BY c1", "ORDER BY ts",
                              "ORDER BY ts DESC"}) {
      std::string inputs =
          "(SELECT ts, c1 FROM stream_t2 " + std::string(left) +
          ") l LEFT WINDOW JOIN (SELECT ts, c1 FROM stream_t2 " + right +
          ") r WINDOW_OFFSET(-1s, 1s)";
      run("SELECT l.c1, r.c1 FROM " + inputs);
    }
  }
  run("SELECT l.c1, r.c1 FROM stream_t2 l LEFT WINDOW JOIN "
      "stream_t2 r WINDOW_TIME(l.c3, r.c3) WINDOW_OFFSET(-1s, 1s)");
  run("SELECT v.c1, r.c1 FROM v_stream_t2 v LEFT WINDOW JOIN "
      "stream_t2 r WINDOW_TIME(v.c3, r.c3) WINDOW_OFFSET(-1s, 1s)");
}

TEST_F(ParserSelectTest, asofAdditionalConditions) {
  useDb("root", "test");
  for (const std::string side : {"LEFT", "RIGHT"}) {
    const std::string input =
        "SELECT l.c1, r.c1 FROM "
        "(SELECT c3, ts, c1 FROM stream_t2) l " + side +
        " ASOF JOIN stream_t2 r ON ";
    run(input + "l.ts >= r.ts AND l.c1 = r.c1");
    run(input + "l.c1 = r.c1 AND r.ts <= l.ts");
    run(input + "l.ts >= r.ts AND l.c1 >= r.c1",
        TSDB_CODE_QRY_INVALID_JOIN_CONDITION);
    run(input + "l.c1 >= r.c1 AND l.ts >= r.ts",
        TSDB_CODE_QRY_INVALID_JOIN_CONDITION);
  }
}

TEST_F(ParserSelectTest, windowJoinWithExplicitTimeColumns) {
  useDb("root", "test");

  run("SELECT l.c1, r.c1 FROM stream_t2 l LEFT WINDOW JOIN "
      "stream_t2 r WINDOW_TIME(l.ts, r.ts) "
      "WINDOW_OFFSET(-1s, 1s)");
  run("SELECT l.c1, r.c1 FROM stream_t2 l RIGHT WINDOW JOIN "
      "stream_t2 r WINDOW_TIME(l.ts, r.ts) WINDOW_OFFSET(-1s, 1s)");
  run("SELECT l.c1, r.c1 FROM stream_t2 l LEFT WINDOW JOIN "
      "stream_t2 r ON l.c1 = r.c1 WINDOW_TIME(l.ts, r.ts) "
      "WINDOW_OFFSET(-1s, 1s) JLIMIT 3");
  run("SELECT v.c1, r.c1 FROM v_stream_t2 v LEFT WINDOW JOIN "
      "stream_t2 r WINDOW_TIME(v.ts, r.ts) "
      "WINDOW_OFFSET(-1s, 1s)");
  run("SELECT l.c1, r.c1 FROM stream_t2 l LEFT WINDOW JOIN "
      "(SELECT ts source_ts, c3 event_ts, c1 FROM stream_t2 "
      "ORDER BY event_ts) r WINDOW_TIME(l.ts, r.event_ts) "
      "WINDOW_OFFSET(-1s, 1s)");
  run("SELECT l.c1, r.c1 FROM stream_t2 l LEFT WINDOW JOIN "
      "(SELECT ts source_ts, c3 event_ts, c1 FROM stream_t2 "
      "ORDER BY event_ts) r WINDOW_OFFSET(-1s, 1s)");

  run("SELECT * FROM stream_t2 l LEFT WINDOW JOIN stream_t2 r "
      "WINDOW_TIME(r.ts, r.ts) WINDOW_OFFSET(-1s, 1s)",
      TSDB_CODE_PAR_INVALID_COLUMN);
  run("SELECT * FROM stream_t2 l LEFT WINDOW JOIN stream_t2 r "
      "WINDOW_TIME(l.ts, l.ts) WINDOW_OFFSET(-1s, 1s)",
      TSDB_CODE_PAR_INVALID_COLUMN);
  run("SELECT * FROM stream_t2 l LEFT WINDOW JOIN stream_t2 r "
      "WINDOW_TIME(l.missing, r.ts) WINDOW_OFFSET(-1s, 1s)",
      TSDB_CODE_PAR_INVALID_COLUMN);
  run("SELECT * FROM stream_t2 l LEFT WINDOW JOIN stream_t2 r "
      "WINDOW_TIME(l.c1, r.ts) WINDOW_OFFSET(-1s, 1s)",
      TSDB_CODE_PAR_INVALID_TIMELINE_QUERY);
  run("SELECT * FROM stream_t2 l LEFT WINDOW JOIN stream_t2 r "
      "WINDOW_TIME(l.c3, r.ts) WINDOW_OFFSET(-1s, 1s)");
  run("SELECT * FROM stream_t2 l LEFT WINDOW JOIN stream_t2 r "
      "WINDOW_TIME(1, r.ts) WINDOW_OFFSET(-1s, 1s)",
      TSDB_CODE_PAR_INVALID_TIMELINE_QUERY);
  run("SELECT * FROM stream_t2 l LEFT WINDOW JOIN stream_t2 r "
      "WINDOW_TIME('2026-09-30 00:00:00', r.ts) "
      "WINDOW_OFFSET(-1s, 1s)", TSDB_CODE_PAR_INVALID_TIMELINE_QUERY);
  run("SELECT * FROM stream_t2 l LEFT WINDOW JOIN stream_t2 r "
      "WINDOW_TIME(TIMESTAMP '2026-09-30 00:00:00', "
      "TIMESTAMP '2026-09-30 00:00:00') WINDOW_OFFSET(-1s, 1s)");
  run("SELECT * FROM stream_t2 l LEFT WINDOW JOIN stream_t2 r "
      "WINDOW_TIME(NOW(), r.ts) WINDOW_OFFSET(-1s, 1s)");
  run("SELECT * FROM stream_t2 l LEFT WINDOW JOIN stream_t2 r "
      "WINDOW_TIME(TODAY(), r.ts) WINDOW_OFFSET(-1s, 1s)");
  run("SELECT * FROM stream_t2 l LEFT WINDOW JOIN stream_t2 r "
      "WINDOW_TIME(l.ts + 1s, r.ts) WINDOW_OFFSET(-1s, 1s)");
  run("SELECT * FROM stream_t2 l RIGHT WINDOW JOIN stream_t2 r "
      "WINDOW_TIME(TIMETRUNCATE(l.ts, 1h), r.ts) "
      "WINDOW_OFFSET(-1s, 1s)");
  run("SELECT * FROM stream_t2 l LEFT WINDOW JOIN stream_t2 r "
      "WINDOW_TIME(COALESCE(r.ts, l.ts), r.ts) "
      "WINDOW_OFFSET(-1s, 1s)", TSDB_CODE_PAR_INVALID_COLUMN);
  run("SELECT * FROM stream_t2 l LEFT WINDOW JOIN stream_t2 r "
      "WINDOW_TIME(l.ts, COALESCE(l.ts, r.ts)) "
      "WINDOW_OFFSET(-1s, 1s)", TSDB_CODE_PAR_INVALID_COLUMN);
  run("SELECT * FROM stream_t2 l LEFT WINDOW JOIN stream_t2 r "
      "WINDOW_TIME(MAX(l.ts), r.ts) WINDOW_OFFSET(-1s, 1s)",
      TSDB_CODE_PAR_ILLEGAL_USE_AGG_FUNCTION);
  run("SELECT * FROM stream_t2 l LEFT WINDOW JOIN stream_t2 r "
      "WINDOW_TIME(CAST(RAND() AS TIMESTAMP), r.ts) "
      "WINDOW_OFFSET(-1s, 1s)", TSDB_CODE_PAR_NOT_ALLOWED_FUNC);
  run("SELECT * FROM stream_t2 l LEFT WINDOW JOIN stream_t2 r "
      "WINDOW_TIME(CAST(GENERATE_TOTP_CODE('JBSWY3DPEHPK3PXP') "
      "AS TIMESTAMP), r.ts) WINDOW_OFFSET(-1s, 1s)",
      TSDB_CODE_PAR_NOT_ALLOWED_FUNC);
  run("SELECT * FROM stream_t2 l LEFT WINDOW JOIN stream_t2 r "
      "WINDOW_TIME(CAST(CSUM(l.c1) AS TIMESTAMP), r.ts) "
      "WINDOW_OFFSET(-1s, 1s)", TSDB_CODE_PAR_NOT_ALLOWED_FUNC);
  run("SELECT * FROM stream_t2 l LEFT WINDOW JOIN stream_t2 r "
      "WINDOW_TIME(_wstart, r.ts) WINDOW_OFFSET(-1s, 1s)",
      TSDB_CODE_PAR_INVALID_WINDOW_PC);
  run("SELECT * FROM stream_t2 l LEFT WINDOW JOIN stream_t2 r "
      "WINDOW_TIME((SELECT MAX(ts) FROM stream_t2), r.ts) "
      "WINDOW_OFFSET(-1s, 1s)", TSDB_CODE_PAR_SYNTAX_ERROR,
      PARSER_STAGE_PARSE);
  run("SELECT * FROM stream_t2 l LEFT WINDOW JOIN stream_t2 r "
      "WINDOW_TIME(l.ts + (SELECT MAX(ts) FROM stream_t2), r.ts) "
      "WINDOW_OFFSET(-1s, 1s)",
      TSDB_CODE_PAR_INVALID_TIMELINE_QUERY);
  run("SELECT * FROM stream_t2 l LEFT ASOF JOIN stream_t2 r "
      "WINDOW_TIME(l.ts, r.ts)", TSDB_CODE_PAR_SYNTAX_ERROR,
      PARSER_STAGE_PARSE);
}

/*
 * Regression test for GHSA-v8cj-fw82-9jjf: createSimpleSubQStmt used pCxt->errCode instead
 * of the local `code` variable when checking initTranslateContext / setCurrLevelNsFromParent,
 * causing UAF/double-free when pCxt->errCode was stale and the local call succeeded (or failed).
 * Fix: replace pCxt->errCode with code in those two checks.
 *
 * Exercise the fixed code path via quantified-subquery expressions (ANY / ALL),
 * which are the only callers of createSimpleSubQStmt.
 */
TEST_F(ParserSelectTest, createSimpleSubQStmtNoUafOnInitError) {
  useDb("root", "test");

  // > ANY  => rewriteExprSubQResToMinMax(isMin=true) => createSimpleSubQStmt
  run("SELECT c1 FROM t1 WHERE c1 > ANY (SELECT MAX(c1) FROM st1)");

  // < ANY  => rewriteExprSubQResToMinMax(isMin=false) => createSimpleSubQStmt
  run("SELECT c1 FROM t1 WHERE c1 < ANY (SELECT MAX(c1) FROM st1)");

  // > ALL  => rewriteExprSubQResToMinMax(isMin=false) => createSimpleSubQStmt
  run("SELECT c1 FROM t1 WHERE c1 > ALL (SELECT MAX(c1) FROM st1)");

  // < ALL  => rewriteExprSubQResToMinMax(isMin=true) => createSimpleSubQStmt
  run("SELECT c1 FROM t1 WHERE c1 < ALL (SELECT MAX(c1) FROM st1)");
}

TEST_F(ParserSelectTest, FederatedUnknownColumnFailsAtEveryReferencedExpressionPosition) {
#ifndef TD_ENTERPRISE
  GTEST_SKIP() << "Federated query parse path is gated by TD_ENTERPRISE";
#else
  useDb("root", "test");
  FederatedFlagGuard guard;

  struct SourceCase {
    const char* source;
    int8_t      type;
    const char* timestampType;
    const char* integerType;
  };
  const SourceCase sources[] = {
      {"ext_unknown_mysql", EXT_SOURCE_MYSQL, "datetime", "bigint"},
      {"ext_unknown_pg", EXT_SOURCE_POSTGRESQL, "timestamp", "bigint"},
      {"ext_unknown_influx", EXT_SOURCE_INFLUXDB, "Timestamp", "Int64"},
  };
  const char* queries[] = {
      "select unknown_value from %s.metrics",
      "select * from %s.metrics",
      "select id from %s.metrics where unknown_value is not null",
      "select id from %s.metrics order by unknown_value",
      "select case when unknown_value is null then 0 else 1 end from %s.metrics",
      "select cast(unknown_value as varchar(16)) from %s.metrics",
      "select id from (select id, unknown_value from %s.metrics) q",
      "select id from %s.metrics union all select id from %s.metrics where unknown_value is null",
  };

  for (const SourceCase& source : sources) {
    registerUnknownExternalColumn(source.source, source.type, source.timestampType, source.integerType);
    for (const char* query : queries) {
      char sql[512] = {0};
      if (strstr(query, "%s.metrics where") != NULL) {
        snprintf(sql, sizeof(sql), query, source.source, source.source);
      } else {
        snprintf(sql, sizeof(sql), query, source.source);
      }
      runAsyncOnly(sql, TSDB_CODE_EXT_TYPE_NOT_MAPPABLE);
    }
  }
#endif
}

TEST_F(ParserSelectDdlTest, nullSafeEqualLexerBoundaries) {
  useDb("root", "test");
  // Column operands keep the projection an operator node, so the AST check
  // really verifies that every '<' prefixed token is still intact.
  struct Case {
    const char*  sql;
    EOperatorType opType;
  };
  const Case cases[] = {
      {"SELECT c1 <= c2 FROM t1", OP_TYPE_LOWER_EQUAL},
      {"SELECT c1 <> c2 FROM t1", OP_TYPE_NOT_EQUAL},
      {"SELECT c1 << c2 FROM t1", OP_TYPE_BIT_LSHIFT},
      {"SELECT c1 < c2 FROM t1", OP_TYPE_LOWER_THAN},
      {"SELECT c1 <=> c2 FROM t1", OP_TYPE_NULL_SAFE_EQUAL},
  };
  for (const auto& item : cases) {
    bool checked = false;
    setCheckDdlFunc([&](const SQuery* pQuery, ParserStage stage) {
      if (PARSER_STAGE_TRANSLATE != stage) {
        return;
      }
      const SSelectStmt* select = reinterpret_cast<const SSelectStmt*>(pQuery->pRoot);
      const SNode* proj = nodesListGetNode(select->pProjectionList, 0);
      ASSERT_NE(nullptr, proj);
      ASSERT_EQ(QUERY_NODE_OPERATOR, nodeType(proj));
      EXPECT_EQ(item.opType, ((const SOperatorNode*)proj)->opType);
      checked = true;
    });
    run(item.sql, TSDB_CODE_SUCCESS, PARSER_STAGE_TRANSLATE);
    EXPECT_TRUE(checked);
    setCheckDdlFunc({});
  }
}

TEST_F(ParserSelectDdlTest, nullSafeEqualBuildsOperatorNode) {
  useDb("root", "test");
  bool checked = false;
  setCheckDdlFunc([&](const SQuery* pQuery, ParserStage stage) {
    if (PARSER_STAGE_TRANSLATE != stage) {
      return;
    }
    const SSelectStmt* select = reinterpret_cast<const SSelectStmt*>(pQuery->pRoot);
    const SNode* proj = nodesListGetNode(select->pProjectionList, 0);
    ASSERT_NE(nullptr, proj);
    ASSERT_EQ(QUERY_NODE_OPERATOR, nodeType(proj));
    EXPECT_EQ(OP_TYPE_NULL_SAFE_EQUAL, ((const SOperatorNode*)proj)->opType);
    checked = true;
  });
  run("SELECT c1 <=> c2 FROM t1", TSDB_CODE_SUCCESS, PARSER_STAGE_TRANSLATE);
  EXPECT_TRUE(checked);
  setCheckDdlFunc({});
}

// RLIKE / NOT RLIKE map to the MATCH / NMATCH operators; the four regexp functions are ordinary builtins.
TEST_F(ParserSelectTest, rlikeOperator) {
  useDb("root", "test");

  run("SELECT c2 RLIKE '^a' FROM t1");
  run("SELECT c2 NOT RLIKE '^a' FROM t1");
  run("SELECT * FROM t1 WHERE c2 RLIKE '[0-9]+'");
  run("SELECT * FROM t1 WHERE c2 NOT RLIKE '[0-9]+'");
  run("SELECT * FROM t1 WHERE c2 rlike '^a' AND c1 > 1");
  run("SELECT CASE WHEN c2 RLIKE '^a' THEN 1 ELSE 0 END FROM t1");
  run("SELECT c2, COUNT(*) FROM t1 GROUP BY c2 HAVING c2 RLIKE '^a'");
  run("SELECT tbname FROM st1 WHERE tag2 RLIKE '^d' GROUP BY tbname");

  // RLIKE is only an operator where an operator can appear: a bare alias is a syntax error,
  // AS and backquotes keep the old spelling usable.
  run("SELECT c1 AS rlike FROM t1");
  run("SELECT c1 `rlike` FROM t1");
  runParseOnly("SELECT c1 rlike FROM t1", TSDB_CODE_PAR_SYNTAX_ERROR);
}

TEST_F(ParserSelectTest, rlikeKeywordAsIdentifier) {
  useDb("root", "test");

  // %fallback NK_ID: rlike remains a legal identifier wherever an identifier is expected.
  run("CREATE TABLE rlike (ts TIMESTAMP, rlike INT)", TSDB_CODE_SUCCESS, PARSER_STAGE_PARSE);
  run("CREATE DATABASE rlike", TSDB_CODE_SUCCESS, PARSER_STAGE_PARSE);
  run("DROP DATABASE rlike", TSDB_CODE_SUCCESS, PARSER_STAGE_PARSE);
  run("CREATE STABLE rlike_st (ts TIMESTAMP, v INT) TAGS (rlike INT)", TSDB_CODE_SUCCESS, PARSER_STAGE_PARSE);
}

TEST_F(ParserSelectTest, regexpFunctions) {
  useDb("root", "test");

  run("SELECT REGEXP_LIKE(c2, 'a') FROM t1");
  run("SELECT REGEXP_LIKE(c2, 'a', 'i') FROM t1");
  run("SELECT REGEXP_SUBSTR(c2, '[0-9]+') FROM t1");
  run("SELECT REGEXP_SUBSTR(c2, '[0-9]+', 2, 1, 'i') FROM t1");
  run("SELECT REGEXP_INSTR(c2, '[0-9]+', 1, 1, 1, 'i') FROM t1");
  run("SELECT REGEXP_REPLACE(c2, '[0-9]+', '#') FROM t1");
  run("SELECT REGEXP_REPLACE(c2, '[0-9]+', '#', 1, 0, 'i') FROM t1");
  run("SELECT regexp_replace(c2, '[0-9]+', c2) FROM t1");
  run("SELECT * FROM t1 WHERE REGEXP_LIKE(c2, '^a')");

  // argument count and type
  run("SELECT REGEXP_LIKE(c2) FROM t1", TSDB_CODE_FUNC_FUNTION_PARA_NUM);
  run("SELECT REGEXP_LIKE(c2, 'a', 'i', 'i') FROM t1", TSDB_CODE_FUNC_FUNTION_PARA_NUM);
  run("SELECT REGEXP_REPLACE(c2, 'a') FROM t1", TSDB_CODE_FUNC_FUNTION_PARA_NUM);
  run("SELECT REGEXP_LIKE(c1, 'a') FROM t1", TSDB_CODE_FUNC_FUNTION_PARA_TYPE);
  run("SELECT REGEXP_SUBSTR(c2, 'a', 1.5) FROM t1", TSDB_CODE_FUNC_FUNTION_PARA_TYPE);
  run("SELECT REGEXP_INSTR(c2, 'a', 1, 1, 0.0) FROM t1", TSDB_CODE_FUNC_FUNTION_PARA_TYPE);

  // match_type: lower case c i m n u only
  run("SELECT REGEXP_LIKE(c2, 'a', 'cimnu') FROM t1");
  run("SELECT REGEXP_LIKE(c2, 'a', 'I') FROM t1", TSDB_CODE_FUNC_FUNTION_PARA_VALUE);
  run("SELECT REGEXP_LIKE(c2, 'a', 'x') FROM t1", TSDB_CODE_FUNC_FUNTION_PARA_VALUE);

  // the pattern of the three non-boolean functions must be a constant, REGEXP_LIKE accepts a column
  run("SELECT REGEXP_LIKE(c2, c2) FROM t1");
  run("SELECT REGEXP_SUBSTR(c2, c2) FROM t1", TSDB_CODE_FUNC_FUNTION_PARA_TYPE);
  run("SELECT REGEXP_INSTR(c2, c2) FROM t1", TSDB_CODE_FUNC_FUNTION_PARA_TYPE);
  run("SELECT REGEXP_REPLACE(c2, c2, 'x') FROM t1", TSDB_CODE_FUNC_FUNTION_PARA_TYPE);

  // a malformed constant ASCII pattern is rejected at translate time
  run("SELECT REGEXP_LIKE(c2, '(') FROM t1", TSDB_CODE_PAR_REGULAR_EXPRESSION_ERROR);
  run("SELECT REGEXP_REPLACE(c2, '[a', 'x') FROM t1", TSDB_CODE_PAR_REGULAR_EXPRESSION_ERROR);
}

TEST_F(ParserSelectTest, FederatedMissingDatabaseOrSourceMessage) {
#ifndef TD_ENTERPRISE
  GTEST_SKIP() << "Federated query parse path is gated by TD_ENTERPRISE";
#else
  useDb("root", "test");
  {
    FederatedFlagGuard guard;

    // 2-segment reference whose first segment is neither a local database nor
    // an external source reports both possibilities.
    runAsyncOnly("SELECT * FROM information.ins_databases", TSDB_CODE_EXT_SOURCE_NOT_FOUND);
    EXPECT_EQ(getLastMsg(),
              "Database 'information' does not exist, and external source 'information' was not found");

    runAsyncOnly("DESCRIBE nonexist_src.some_ns.path_t", TSDB_CODE_EXT_SOURCE_NOT_FOUND);
    EXPECT_EQ(getLastMsg(), "External source 'nonexist_src' not found");

    runAsyncOnly("SELECT * FROM nonexist_src.some_ns.path_t", TSDB_CODE_EXT_SOURCE_NOT_FOUND);
    EXPECT_EQ(getLastMsg(), "External source 'nonexist_src' not found");
  }

  // Federated query disabled: the original local table/database error path is unchanged
  // and no federated-query message is written.
  runAsyncOnly("SELECT * FROM information.ins_databases", TSDB_CODE_PAR_TABLE_NOT_EXIST);
  EXPECT_EQ(getLastMsg(), "");
#endif
}

TEST_F(ParserSelectTest, joinDuplicateTableAliasRejected) {
  useDb("root", "test");
  g_mockCatalogService
      ->createTableBuilder("dup_db", "t1", TSDB_NORMAL_TABLE, 2)
      .setVgid(1)
      .addColumn("ts", TSDB_DATA_TYPE_TIMESTAMP)
      .addColumn("c1", TSDB_DATA_TYPE_INT)
      .done();

  // Feishu 6544157146 / TD-36054: table 2 and table 3 share alias d1_spd.
  run("SELECT d1_pres.ts, d1_pres.c1, d1_spd.c1, d1_spd.c1 "
      "FROM t1 d1_pres "
      "JOIN st1s1 d1_spd ON d1_pres.ts = d1_spd.ts "
      "JOIN st1s2 d1_spd ON d1_pres.ts = d1_spd.ts "
      "ORDER BY d1_pres.ts DESC LIMIT 50000",
      TSDB_CODE_PAR_NOT_UNIQUE_TABLE_ALIAS);
  EXPECT_EQ(getLastMsg(), "Not unique table/alias: 'd1_spd'");

  const char* rejectedQueries[] = {
      // 2-table, 3-table (1st vs 3rd), and 4-table (2nd/3rd vs 4th) collisions
      "SELECT a.ts FROM t1 a JOIN st1s1 a ON a.ts = a.ts",
      "SELECT a.ts FROM t1 a JOIN st1s1 b ON a.ts = b.ts "
      "JOIN st1s2 a ON a.ts = a.ts",
      "SELECT a.ts FROM t1 a JOIN st1s1 b ON a.ts = b.ts "
      "JOIN st1s2 c ON a.ts = c.ts JOIN t1 b ON a.ts = b.ts",
      "SELECT a.ts FROM t1 a JOIN st1s1 b ON a.ts = b.ts "
      "JOIN st1s2 c ON a.ts = c.ts JOIN t1 c ON a.ts = c.ts",
      // Unaliased and cross-database same table name
      "SELECT ts FROM t1 JOIN t1 ON t1.ts = t1.ts",
      "SELECT t1.ts FROM t1 JOIN st1s1 ON t1.ts = st1s1.ts "
      "JOIN st1s1 ON t1.ts = st1s1.ts",
      "SELECT t1.ts FROM test.t1 JOIN dup_db.t1 ON t1.ts = t1.ts",
      "SELECT a.ts FROM st1s1 a JOIN test.t1 ON a.ts = t1.ts "
      "JOIN dup_db.t1 ON a.ts = t1.ts",
      // Parenthesized nested join, comma join, and derived table conflict
      "SELECT a.ts FROM t1 a "
      "JOIN (st1s1 b JOIN st1s2 b ON b.ts = b.ts) ON a.ts = b.ts",
      "SELECT a.ts FROM t1 a, st1s1 b, st1s2 b",
      "SELECT a.ts FROM t1 a JOIN st1s1 b ON a.ts = b.ts "
      "JOIN (SELECT ts, c1 FROM st1s2) b ON a.ts = b.ts",
  };
  for (const char* sql : rejectedQueries) {
    run(sql, TSDB_CODE_PAR_NOT_UNIQUE_TABLE_ALIAS);
  }

  // Allowed: distinct aliases, cross-scope reuse, unaliased derived tables.
  run("SELECT a.c1, b.c1, c.c1 FROM t1 a JOIN t1 b ON a.ts = b.ts "
      "JOIN t1 c ON a.ts = c.ts");
  run("SELECT a.c1, b.c1 FROM test.t1 a JOIN dup_db.t1 b ON a.ts = b.ts");
  run("SELECT a.c1, b.c1 FROM t1 a "
      "JOIN (SELECT ts, c1 FROM st1s1 a) b ON a.ts = b.ts");
  run("SELECT a.c1, b.c1 FROM (SELECT ts, c1 FROM t1 x) a "
      "JOIN (SELECT ts, c1 FROM st1s1 x) b ON a.ts = b.ts");
  run("SELECT a.c1, (SELECT MAX(b.c1) FROM st1s2 b WHERE b.ts = a.ts) "
      "FROM t1 a JOIN st1s1 b ON a.ts = b.ts");
  run("SELECT COUNT(*) FROM (SELECT ts FROM t1) "
      "CROSS JOIN (SELECT ts FROM st1s1)");
}

TEST_F(ParserSelectTest, LogicalXorSyntaxAndPrecedence) {
  useDb("root", "test");

  // Without XOR, bare scalar expressions as AND/OR operands must still be
  // rejected at the operator, preserving the legacy syntax error.
  run("SELECT 1 + 1 AND 1 FROM t1", TSDB_CODE_PAR_SYNTAX_ERROR, PARSER_STAGE_PARSE);
  run("SELECT 1 OR 2 FROM t1", TSDB_CODE_PAR_SYNTAX_ERROR, PARSER_STAGE_PARSE);

  // With XOR, MySQL-style truthy boolean operands are accepted.
  run("SELECT 1 XOR 0 FROM t1");
  run("SELECT c1 XOR 1 FROM t1 WHERE c1 XOR 2");
  run("SELECT c1 FROM t1 WHERE 1 + 1 XOR 1");

  // Parentheses and precedence: AND > XOR > OR.
  run("SELECT 1 OR 1 XOR 0 AND 1 FROM t1");
  run("SELECT (1 OR 1) XOR (0 OR 0) FROM t1");
  run("SELECT 1 XOR (1 OR 0) FROM t1");

  // XOR in a later statement must not relax the grammar for the first one.
  run("SELECT 1 OR 2 FROM t1; SELECT 1 XOR 0", TSDB_CODE_PAR_SYNTAX_ERROR, PARSER_STAGE_PARSE);
}

}  // namespace ParserTest
