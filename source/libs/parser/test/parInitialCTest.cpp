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

#ifdef _WIN32
#include "osWindows.h"
#endif

#include <array>
#include <cstring>
#include <fstream>
#include <memory>
#include <string>
#include <vector>

#include "stub.h"

#include "parTestUtil.h"
#include "parAst.h"
#include "parInt.h"
#include "parUtil.h"

#include "nodes.h"
#include "decimal.h"

using namespace std;

namespace ParserTest {

namespace {

enum class StrictAppendFailure {
  None,
  TagColumn,
  TbnameFunction,
};

StrictAppendFailure g_strictAppendFailure = StrictAppendFailure::None;

bool shouldFailStrictAppend(SNode* pNode) {
  if (nullptr == pNode) {
    return false;
  }

  if (StrictAppendFailure::TagColumn == g_strictAppendFailure && QUERY_NODE_COLUMN == nodeType(pNode)) {
    SColumnNode* pCol = (SColumnNode*)pNode;
    return 0 == strcmp(pCol->colName, "tag1");
  }

  if (StrictAppendFailure::TbnameFunction == g_strictAppendFailure && QUERY_NODE_FUNCTION == nodeType(pNode)) {
    SFunctionNode* pFunc = (SFunctionNode*)pNode;
    return 0 == strcmp(pFunc->functionName, "tbname");
  }

  return false;
}

int32_t strictAppendForTsmaTest(SNodeList** pList, SNode* pNode) {
  if (shouldFailStrictAppend(pNode)) {
    nodesDestroyNode(pNode);
    return TSDB_CODE_OUT_OF_MEMORY;
  }

  if (NULL == *pList) {
    int32_t code = nodesMakeList(pList);
    if (NULL == *pList) {
      nodesDestroyNode(pNode);
      return code;
    }
  }

  return nodesListStrictAppend(*pList, pNode);
}

class StrictAppendStubGuard {
 public:
  explicit StrictAppendStubGuard(StrictAppendFailure failure) {
    g_strictAppendFailure = failure;
    stub_.set(nodesListMakeStrictAppend, strictAppendForTsmaTest);
  }

  ~StrictAppendStubGuard() {
    stub_.reset(nodesListMakeStrictAppend);
    g_strictAppendFailure = StrictAppendFailure::None;
  }

 private:
  Stub stub_;
};

using QueryGuard = unique_ptr<SQuery, decltype(&qDestroyQuery)>;

QueryGuard parseInitialSql(const char* pSql) {
  array<char, 1024> msgBuf = {0};
  SParseContext     cxt = {0};
  cxt.acctId = 0;
  cxt.db = "test";
  cxt.pUser = "root";
  cxt.isSuperUser = true;
  cxt.enableSysInfo = true;
  cxt.privInfo = UINT16_MAX;
  cxt.pSql = pSql;
  cxt.sqlLen = strlen(pSql);
  cxt.pMsg = msgBuf.data();
  cxt.msgLen = msgBuf.max_size();
  cxt.svrVer = "3.0.0.0";

  SQuery* pQuery = nullptr;
  EXPECT_EQ(TSDB_CODE_SUCCESS, parse(&cxt, &pQuery)) << msgBuf.data();
  return QueryGuard(pQuery, qDestroyQuery);
}

}  // namespace

class ParserInitialCTest : public ParserDdlTest {};

TEST(ParserLiteralDecodeTest, validLiterals) {
  struct LiteralCase {
    const char*          literal;
    std::vector<uint8_t> expected;
  };
  const std::vector<LiteralCase> cases = {
      {"b''", {}},
      {"B''", {}},
      {"X''", {}},
      {"x''", {}},
      {"b'1'", {0x01}},
      {"B'01'", {0x01}},
      {"0b101", {0x05}},
      {"b'1111111'", {0x7F}},
      {"0B100000000", {0x01, 0x00}},
      {"0b111111111111111", {0x7F, 0xFF}},
      {"b'000000001'", {0x00, 0x01}},
      {"b'00000000000000010000000011111111'", {0x00, 0x01, 0x00, 0xFF}},
      {"X'01AF'", {0x01, 0xAF}},
      {"x'01af'", {0x01, 0xAF}},
      {"0x1AF", {0x01, 0xAF}},
      {"0X000100FF", {0x00, 0x01, 0x00, 0xFF}},
      {"0x0", {0x00}},
      {"0x000", {0x00, 0x00}},
  };

  for (const auto& test : cases) {
    SCOPED_TRACE(test.literal);
    uint8_t* bytes = nullptr;
    uint32_t length = 0;
    ASSERT_EQ(TSDB_CODE_SUCCESS, decodeBinaryLiteral(test.literal, strlen(test.literal), &bytes, &length));
    const auto freeBytes = [](uint8_t* p) { taosMemoryFree(p); };
    std::unique_ptr<uint8_t, decltype(freeBytes)> result(bytes, freeBytes);
    ASSERT_NE(result, nullptr);
    ASSERT_EQ(test.expected.size(), length);
    if (!test.expected.empty()) {
      EXPECT_EQ(0, memcmp(result.get(), test.expected.data(), test.expected.size()));
    }
  }
}

TEST(ParserLiteralDecodeTest, unsignedNumericValue) {
  struct NumericCase {
    const char* literal;
    uint64_t    value;
  };
  const NumericCase cases[] = {
      {"b''", 0}, {"X''", 0}, {"b'1'", 1}, {"0x1af", 431},
      {"X'000000000000000001'", 1}, {"0xffffffffffffffff", UINT64_MAX},
  };
  for (const auto& test : cases) {
    SCOPED_TRACE(test.literal);
    uint64_t value = UINT64_MAX;
    EXPECT_EQ(TSDB_CODE_SUCCESS, binaryLiteralToUInt64(test.literal, strlen(test.literal), &value));
    EXPECT_EQ(test.value, value);
  }

  const std::string leadingZeros = "0x" + std::string(2 * 65518, '0') + "01";
  uint64_t value = UINT64_MAX;
  EXPECT_EQ(TSDB_CODE_SUCCESS, binaryLiteralToUInt64(leadingZeros.data(), leadingZeros.size(), &value));
  EXPECT_EQ(1, value);
  EXPECT_EQ(TSDB_CODE_TSC_VALUE_OUT_OF_RANGE,
            binaryLiteralToUInt64("0x10000000000000000", strlen("0x10000000000000000"), &value));
  EXPECT_EQ(0, value);
  EXPECT_EQ(TSDB_CODE_PAR_SYNTAX_ERROR, binaryLiteralToUInt64("x'0'", 4, &value));
  EXPECT_EQ(0, value);
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, binaryLiteralToUInt64("0x01", 4, nullptr));
}

TEST(ParserLiteralDecodeTest, invalidLiterals) {
  const char* cases[] = {
      "",      "0",       "0b",     "0X",     "b'1",  "X'01",  "b'2'", "b'10 01'", "0b102",
      "x'ABC'", "X'0G'",  "0x0G",   "q'01'",  "ab'01'", "x '01'", "0x 01", "b'1''",
  };
  for (const char* literal : cases) {
    SCOPED_TRACE(literal);
    uint8_t* bytes = reinterpret_cast<uint8_t*>(1);
    uint32_t length = 42;
    EXPECT_EQ(TSDB_CODE_PAR_SYNTAX_ERROR, decodeBinaryLiteral(literal, strlen(literal), &bytes, &length));
    EXPECT_EQ(bytes, nullptr);
    EXPECT_EQ(length, 0);
  }

  const char embeddedNul[] = {'b', '\'', '1', '\0', '0', '\''};
  uint8_t* bytes = nullptr;
  uint32_t length = 0;
  EXPECT_EQ(TSDB_CODE_PAR_SYNTAX_ERROR, decodeBinaryLiteral(embeddedNul, sizeof(embeddedNul), &bytes, &length));
  EXPECT_EQ(bytes, nullptr);
  EXPECT_EQ(length, 0);
}

TEST(ParserLiteralDecodeTest, lengthBoundedAndLargeLiterals) {
  const char input[] = {'X', '\'', '0', '1', '\'', 'F'};
  uint8_t* bytes = nullptr;
  uint32_t length = 0;
  ASSERT_EQ(TSDB_CODE_SUCCESS, decodeBinaryLiteral(input, 5, &bytes, &length));
  {
    const auto freeBytes = [](uint8_t* p) { taosMemoryFree(p); };
    std::unique_ptr<uint8_t, decltype(freeBytes)> result(bytes, freeBytes);
    ASSERT_NE(result, nullptr);
    ASSERT_EQ(length, 1);
    EXPECT_EQ(result.get()[0], 0x01);
  }
  EXPECT_EQ(TSDB_CODE_PAR_SYNTAX_ERROR, decodeBinaryLiteral(input, 4, &bytes, &length));
  EXPECT_EQ(bytes, nullptr);
  EXPECT_EQ(length, 0);

  const uint32_t payloadLen = 65518;
  for (const auto& prefix : {std::string("0x"), std::string("0B")}) {
    std::string literal = prefix;
    literal.append(payloadLen * (prefix == "0x" ? 2 : 8), '0');
    literal.back() = '1';
    SCOPED_TRACE(prefix);
    bytes = nullptr;
    length = 0;
    ASSERT_EQ(TSDB_CODE_SUCCESS, decodeBinaryLiteral(literal.data(), literal.size(), &bytes, &length));
    const auto freeBytes = [](uint8_t* p) { taosMemoryFree(p); };
    std::unique_ptr<uint8_t, decltype(freeBytes)> result(bytes, freeBytes);
    ASSERT_NE(result, nullptr);
    ASSERT_EQ(length, payloadLen);
    std::vector<uint8_t> expected(payloadLen, 0);
    expected.back() = 1;
    EXPECT_EQ(0, memcmp(result.get(), expected.data(), payloadLen));
  }
}

TEST(ParserLiteralDecodeTest, invalidArguments) {
  uint8_t* bytes = reinterpret_cast<uint8_t*>(1);
  uint32_t length = 42;
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, decodeBinaryLiteral(nullptr, 0, &bytes, &length));
  EXPECT_EQ(bytes, nullptr);
  EXPECT_EQ(length, 0);
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, decodeBinaryLiteral("0x01", 4, nullptr, &length));
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, decodeBinaryLiteral("0x01", 4, &bytes, nullptr));
}

TEST(ParserLiteralDecodeTest, allocationFailure) {
  uint8_t* bytes = reinterpret_cast<uint8_t*>(1);
  uint32_t length = 42;
  int32_t code = TSDB_CODE_SUCCESS;
  {
    Stub stub;
    stub.set(taosMemCalloc, +[](int64_t, int64_t) -> void* {
      terrno = TSDB_CODE_OUT_OF_MEMORY;
      return nullptr;
    });
    code = decodeBinaryLiteral("0x01", 4, &bytes, &length);
  }
  EXPECT_EQ(code, TSDB_CODE_OUT_OF_MEMORY);
  EXPECT_EQ(bytes, nullptr);
  EXPECT_EQ(length, 0);
  if (code == TSDB_CODE_SUCCESS) taosMemoryFree(bytes);
}

class ParserBinaryLiteralSyntaxTest : public testing::Test {
 protected:
  void SetUp() override { initKeywordsTableOnce(); }
};

TEST_F(ParserBinaryLiteralSyntaxTest, tokenizer) {
  struct TokenCase {
    const char* text;
    uint32_t    type;
  };
  const TokenCase valid[] = {
      {"b''", TK_NK_BIT_LITERAL},   {"B'101'", TK_NK_BIT_LITERAL}, {"x''", TK_NK_HEX_LITERAL},
      {"X'01aF'", TK_NK_HEX_LITERAL}, {"0b1", TK_NK_BIN},         {"0B01", TK_NK_BIN},
      {"0x1af", TK_NK_HEX},        {"0X00FF", TK_NK_HEX},
  };
  for (const auto& test : valid) {
    SCOPED_TRACE(test.text);
    uint32_t type = 0;
    EXPECT_EQ(strlen(test.text), tGetToken(test.text, &type, nullptr));
    EXPECT_EQ(type, test.type);
  }

  const char* invalid[] = {"b'2'", "B'1 0'", "b'1\n0'", "b'01", "x'0'", "X'0G'",
                           "X'01", "0b",     "0x",       "0b102", "0x1G", "0b1\xc3\xa9"};
  for (const char* text : invalid) {
    SCOPED_TRACE(text);
    uint32_t type = 0;
    EXPECT_EQ(0, tGetToken(text, &type, nullptr));
    EXPECT_EQ(TK_NK_ILLEGAL, type);
  }

  for (const char* text : {"ab'01'", "vx'01'", "b '01'", "X '01'"}) {
    SCOPED_TRACE(text);
    uint32_t type = 0;
    uint32_t length = tGetToken(text, &type, nullptr);
    ASSERT_EQ(TK_NK_ID, type);
    if (text[length] == ' ') ++length;
    EXPECT_EQ(4, tGetToken(text + length, &type, nullptr));
    EXPECT_EQ(TK_NK_STRING, type);
  }
}

TEST_F(ParserBinaryLiteralSyntaxTest, expressionAst) {
  const char* literals[] = {"b'1'", "B''", "0b01", "0B1", "x'01'", "X''", "0x1af", "0X00ff"};
  QueryGuard query = parseInitialSql(
      "SELECT b'1', B'', 0b01, 0B1, x'01', X'', 0x1af, 0X00ff, +X'FF', +(0x01), -b'11', 1");
  ASSERT_NE(query, nullptr);
  ASSERT_EQ(QUERY_NODE_SELECT_STMT, nodeType(query->pRoot));
  const SSelectStmt* select = (const SSelectStmt*)query->pRoot;
  ASSERT_EQ(12, LIST_LENGTH(select->pProjectionList));
  for (int32_t i = 0; i < 10; ++i) {
    const SNode* node = nodesListGetNode(select->pProjectionList, i);
    ASSERT_EQ(QUERY_NODE_VALUE, nodeType(node));
    const SValueNode* value = (const SValueNode*)node;
    EXPECT_TRUE(value->flag & VALUE_FLAG_BINARY_LITERAL);
    EXPECT_EQ(i >= 8, (value->flag & VALUE_FLAG_BINARY_LITERAL_NUMERIC) != 0);
    EXPECT_EQ(TSDB_DATA_TYPE_VARBINARY, value->node.resType.type);
    EXPECT_FALSE(value->translate);
    if (i < 8) EXPECT_STREQ(literals[i], value->literal);
  }
  const SNode* negative = nodesListGetNode(select->pProjectionList, 10);
  ASSERT_EQ(QUERY_NODE_OPERATOR, nodeType(negative));
  const SOperatorNode* op = (const SOperatorNode*)negative;
  EXPECT_EQ(OP_TYPE_MINUS, op->opType);
  ASSERT_EQ(QUERY_NODE_VALUE, nodeType(op->pLeft));
  EXPECT_TRUE(((const SValueNode*)op->pLeft)->flag & VALUE_FLAG_BINARY_LITERAL);
  EXPECT_STREQ("b'11'", ((const SValueNode*)op->pLeft)->literal);
  const SNode* ordinary = nodesListGetNode(select->pProjectionList, 11);
  ASSERT_EQ(QUERY_NODE_VALUE, nodeType(ordinary));
  EXPECT_FALSE(((const SValueNode*)ordinary)->flag & VALUE_FLAG_BINARY_LITERAL);

  SNode* clone = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesCloneNode(nodesListGetNode(select->pProjectionList, 8), &clone));
  ASSERT_NE(clone, nullptr);
  EXPECT_TRUE(((SValueNode*)clone)->flag & VALUE_FLAG_BINARY_LITERAL_NUMERIC);
  nodesDestroyNode(clone);
}

TEST_F(ParserBinaryLiteralSyntaxTest, tagAndInListAst) {
  QueryGuard tags = parseInitialSql("CREATE TABLE t USING stb TAGS (0x01, +0b1, -0X02, X'00', +b'1', -x'FF')");
  ASSERT_NE(tags, nullptr);
  ASSERT_EQ(QUERY_NODE_CREATE_MULTI_TABLES_STMT, nodeType(tags->pRoot));
  const SCreateMultiTablesStmt* multi = (const SCreateMultiTablesStmt*)tags->pRoot;
  ASSERT_EQ(1, LIST_LENGTH(multi->pSubTables));
  const SCreateSubTableClause* sub = (const SCreateSubTableClause*)nodesListGetNode(multi->pSubTables, 0);
  ASSERT_EQ(6, LIST_LENGTH(sub->pValsOfTags));
  for (int32_t i = 0; i < 6; ++i) {
    const SNode* node = nodesListGetNode(sub->pValsOfTags, i);
    ASSERT_EQ(QUERY_NODE_VALUE, nodeType(node));
    const SValueNode* value = (const SValueNode*)node;
    EXPECT_TRUE(value->flag & VALUE_FLAG_BINARY_LITERAL);
    EXPECT_EQ(i == 1 || i == 2 || i == 4 || i == 5,
              (value->flag & VALUE_FLAG_BINARY_LITERAL_NUMERIC) != 0);
    EXPECT_EQ(i == 2 || i == 5, (value->flag & VALUE_FLAG_BINARY_LITERAL_NEGATIVE) != 0);
  }

  QueryGuard query = parseInitialSql("SELECT 1 IN (b'1', +0x1, -X'FF')");
  ASSERT_NE(query, nullptr);
  ASSERT_EQ(QUERY_NODE_SELECT_STMT, nodeType(query->pRoot));
  const SSelectStmt* select = (const SSelectStmt*)query->pRoot;
  const SNode* node = nodesListGetNode(select->pProjectionList, 0);
  ASSERT_EQ(QUERY_NODE_OPERATOR, nodeType(node));
  const SOperatorNode* op = (const SOperatorNode*)node;
  ASSERT_EQ(QUERY_NODE_NODE_LIST, nodeType(op->pRight));
  SNodeList* list = ((const SNodeListNode*)op->pRight)->pNodeList;
  ASSERT_EQ(3, LIST_LENGTH(list));
  for (int32_t i = 0; i < 3; ++i) {
    node = nodesListGetNode(list, i);
    ASSERT_EQ(QUERY_NODE_VALUE, nodeType(node));
    const SValueNode* value = (const SValueNode*)node;
    EXPECT_TRUE(value->flag & VALUE_FLAG_BINARY_LITERAL);
    EXPECT_EQ(i > 0, (value->flag & VALUE_FLAG_BINARY_LITERAL_NUMERIC) != 0);
    EXPECT_EQ(i == 2, (value->flag & VALUE_FLAG_BINARY_LITERAL_NEGATIVE) != 0);
  }
}

TEST_F(ParserBinaryLiteralSyntaxTest, decimalOnlyClausesAndInvalidTokens) {
  const char* sqls[] = {"SELECT 1 LIMIT 0x01", "SELECT 1 LIMIT b'1'", "SELECT X'123'",
                        "SELECT 0b102", "SELECT 0x1G", "SELECT B'1 0'", "SELECT x'01"};
  for (const char* sql : sqls) {
    SCOPED_TRACE(sql);
    std::array<char, 1024> msg = {};
    SParseContext ctx = {};
    ctx.pSql = sql;
    ctx.sqlLen = strlen(sql);
    ctx.pMsg = msg.data();
    ctx.msgLen = msg.size();
    SQuery* raw = nullptr;
    int32_t code = parse(&ctx, &raw);
    QueryGuard query(raw, qDestroyQuery);
    EXPECT_NE(TSDB_CODE_SUCCESS, code);
  }
  EXPECT_NE(parseInitialSql("SELECT 1 LIMIT 1"), nullptr);
}

TEST_F(ParserInitialCTest, binaryLiteralEvaluationRequiresSemanticSupport) {
  run("SELECT CONCAT(X'01', X'02')", TSDB_CODE_OPS_NOT_SUPPORT);
  run("SELECT X'01' LIKE 'x'", TSDB_CODE_OPS_NOT_SUPPORT);
  run("SELECT 'x' LIKE X'01'", TSDB_CODE_OPS_NOT_SUPPORT);
}

TEST_F(ParserInitialCTest, binaryLiteralProjection) {
  bool checked = false;
  setCheckDdlFunc([&](const SQuery* query, ParserStage stage) {
    if (stage != PARSER_STAGE_TRANSLATE) return;
    checked = true;
    const auto* select = (const SSelectStmt*)query->pRoot;
    const std::string expected[] = {std::string("\0\x01\0\xff", 4), std::string(), std::string("\x01", 1)};
    for (int32_t i = 0; i < 3; ++i) {
      auto* value = (SValueNode*)nodesListGetNode(select->pProjectionList, i);
      ASSERT_EQ(QUERY_NODE_VALUE, nodeType((SNode*)value));
      ASSERT_EQ(TSDB_DATA_TYPE_VARBINARY, value->node.resType.type);
      ASSERT_TRUE(value->translate);
      ASSERT_NE(nullptr, value->datum.p);
      ASSERT_EQ(expected[i].size(), varDataLen(value->datum.p));
      EXPECT_EQ(0, memcmp(expected[i].data(), varDataVal(value->datum.p), expected[i].size()));
    }
  });
  run("SELECT X'000100FF', X'', 0x1");
  ASSERT_TRUE(checked);
}

TEST_F(ParserInitialCTest, binaryLiteralNumericArithmetic) {
  const uint64_t expected[] = {1, 431, 431, 11, UINT64_MAX, 1, 2, 3840, 256, UINT64_MAX, 0};
  bool checked = false;
  setCheckDdlFunc([&](const SQuery* query, ParserStage stage) {
    if (stage != PARSER_STAGE_CALC_CONST) return;
    checked = true;
    const auto* select = (const SSelectStmt*)query->pRoot;
    ASSERT_EQ(13, LIST_LENGTH(select->pProjectionList));
    for (int32_t i = 0; i < 11; ++i) {
      const SNode* node = nodesListGetNode(select->pProjectionList, i);
      ASSERT_EQ(QUERY_NODE_VALUE, nodeType(node)) << i;
      const auto* value = (const SValueNode*)node;
      EXPECT_EQ(TSDB_DATA_TYPE_UBIGINT, value->node.resType.type) << i;
      EXPECT_EQ(expected[i], value->datum.u) << i;
    }
    const auto* remainder = (const SValueNode*)nodesListGetNode(select->pProjectionList, 11);
    ASSERT_EQ(QUERY_NODE_VALUE, nodeType((const SNode*)remainder));
    EXPECT_EQ(TSDB_DATA_TYPE_BIGINT, remainder->node.resType.type);
    EXPECT_EQ(2, remainder->datum.i);
    const auto* minus = (const SValueNode*)nodesListGetNode(select->pProjectionList, 12);
    ASSERT_EQ(QUERY_NODE_VALUE, nodeType((const SNode*)minus));
    EXPECT_EQ(TSDB_DATA_TYPE_BIGINT, minus->node.resType.type);
    EXPECT_EQ(-1, minus->datum.i);
  });
  run("SELECT +b'1', X'01AF' + 0, 0x1AF * 1, b'1011' - 0, "
      "X'FFFFFFFFFFFFFFFF' + 0, X'000000000000000001' + 0, X'05' % 3, "
      "0x0F0F & 0xFF00, X'01' << 8, ~X'00', b'' + 0, 5 % X'03', -X'01'",
      TSDB_CODE_SUCCESS, PARSER_STAGE_CALC_CONST);
  ASSERT_TRUE(checked);
}

TEST_F(ParserInitialCTest, binaryLiteralNumericContexts) {
  bool checked = false;
  setCheckDdlFunc([&](const SQuery* query, ParserStage stage) {
    if (stage != PARSER_STAGE_CALC_CONST) return;
    checked = true;
    const auto* select = (const SSelectStmt*)query->pRoot;
    ASSERT_EQ(5, LIST_LENGTH(select->pProjectionList));
    for (int32_t i = 0; i < 2; ++i) {
      const SNode* node = nodesListGetNode(select->pProjectionList, i);
      ASSERT_EQ(QUERY_NODE_VALUE, nodeType(node));
      const auto* value = (const SValueNode*)node;
      EXPECT_EQ(TSDB_DATA_TYPE_BOOL, value->node.resType.type);
      EXPECT_TRUE(value->datum.b);
    }
    const auto* absValue = (const SValueNode*)nodesListGetNode(select->pProjectionList, 2);
    ASSERT_EQ(QUERY_NODE_VALUE, nodeType((const SNode*)absValue));
    EXPECT_EQ(TSDB_DATA_TYPE_UBIGINT, absValue->node.resType.type);
    EXPECT_EQ(5, absValue->datum.u);
    const auto* powerValue = (const SValueNode*)nodesListGetNode(select->pProjectionList, 3);
    ASSERT_EQ(QUERY_NODE_VALUE, nodeType((const SNode*)powerValue));
    EXPECT_EQ(TSDB_DATA_TYPE_DOUBLE, powerValue->node.resType.type);
    EXPECT_EQ(8, powerValue->datum.d);
    const auto* caseValue = (const SValueNode*)nodesListGetNode(select->pProjectionList, 4);
    ASSERT_EQ(QUERY_NODE_VALUE, nodeType((const SNode*)caseValue));
    EXPECT_EQ(7, caseValue->datum.i);
  });
  run("SELECT 1 = X'01', 1 IN (b'1', +0x1, -X'01'), ABS(X'05'), "
      "POWER(X'02', X'03'), CASE WHEN X'01' THEN 7 ELSE 8 END",
      TSDB_CODE_SUCCESS, PARSER_STAGE_CALC_CONST);
  ASSERT_TRUE(checked);
  setCheckDdlFunc(nullptr);
  run("SELECT 1 WHERE X'01'");
  run("SELECT CASE 1 WHEN X'01' THEN 7 ELSE 8 END");
  run("SELECT CASE X'01' WHEN 1 THEN 7 ELSE 8 END");
  run("SELECT 1 WHERE X'01' IS TRUE AND 1 = b'1'");
  run("SELECT +0x" + std::string(2 * 65518, '0') + "01");
  useDb("root", "test");
  bool checkedColumn = false;
  bool checkedAfterFold = false;
  setCheckDdlFunc([&](const SQuery* query, ParserStage stage) {
    if (stage == PARSER_STAGE_TRANSLATE) checkedColumn = true;
    if (stage == PARSER_STAGE_CALC_CONST) checkedAfterFold = true;
    const auto* select = (const SSelectStmt*)query->pRoot;
    const auto* op = (const SOperatorNode*)nodesListGetNode(select->pProjectionList, 0);
    ASSERT_EQ(QUERY_NODE_OPERATOR, nodeType((const SNode*)op));
    ASSERT_EQ(QUERY_NODE_VALUE, nodeType(op->pRight));
    const auto* value = (const SValueNode*)op->pRight;
    EXPECT_EQ(TSDB_DATA_TYPE_UBIGINT, value->node.resType.type);
    EXPECT_EQ(1, value->datum.u);
    EXPECT_EQ(TSDB_DATA_TYPE_UBIGINT, op->node.resType.type);
    ASSERT_NE(nullptr, select->pWhere);
    ASSERT_EQ(QUERY_NODE_OPERATOR, nodeType(select->pWhere));
    const auto* where = (const SOperatorNode*)select->pWhere;
    ASSERT_EQ(QUERY_NODE_VALUE, nodeType(where->pRight));
    const auto* compare = (const SValueNode*)where->pRight;
    EXPECT_EQ(TSDB_DATA_TYPE_UBIGINT, compare->node.resType.type);
    EXPECT_EQ(1, compare->datum.u);
    EXPECT_NE(0, compare->flag & VALUE_FLAG_BINARY_LITERAL);
  });
  run("SELECT c1 + X'01' FROM st1 WHERE c1 = X'01'", TSDB_CODE_SUCCESS, PARSER_STAGE_CALC_CONST);
  ASSERT_TRUE(checkedColumn);
  ASSERT_TRUE(checkedAfterFold);
  checkedAfterFold = false;
  setCheckDdlFunc([&](const SQuery* query, ParserStage stage) {
    if (stage != PARSER_STAGE_CALC_CONST) return;
    checkedAfterFold = true;
    const auto* select = (const SSelectStmt*)query->pRoot;
    ASSERT_EQ(QUERY_NODE_OPERATOR, nodeType(select->pWhere));
    const auto* where = (const SOperatorNode*)select->pWhere;
    ASSERT_EQ(QUERY_NODE_VALUE, nodeType(where->pRight));
    const auto* compare = (const SValueNode*)where->pRight;
    EXPECT_EQ(TSDB_DATA_TYPE_UBIGINT, compare->node.resType.type);
    EXPECT_EQ(1, compare->datum.u);
    EXPECT_NE(0, compare->flag & VALUE_FLAG_BINARY_LITERAL_RESULT);
  });
  for (const char* sql : {"SELECT c1 FROM st1 WHERE c1 = X'01' + 0",
                          "SELECT c1 FROM st1 WHERE c1 = ABS(X'01')",
                          "SELECT c1 FROM st1 WHERE c1 = (X'01' + 0) * 1",
                          "SELECT c1 FROM st1 WHERE c1 = CASE WHEN 1 THEN +X'01' ELSE +X'02' END"}) {
    SCOPED_TRACE(sql);
    checkedAfterFold = false;
    run(sql, TSDB_CODE_SUCCESS, PARSER_STAGE_CALC_CONST);
    ASSERT_TRUE(checkedAfterFold) << sql;
  }
}

TEST_F(ParserInitialCTest, binaryLiteralNumericOverflow) {
  run("SELECT X'010000000000000000' + 0", TSDB_CODE_TSC_VALUE_OUT_OF_RANGE);
  run("SELECT +0x10000000000000000", TSDB_CODE_TSC_VALUE_OUT_OF_RANGE);
  run("SELECT -X'FFFFFFFFFFFFFFFF'", TSDB_CODE_TSC_VALUE_OUT_OF_RANGE, PARSER_STAGE_CALC_CONST);
  run("SELECT 1 IN (-X'FFFFFFFFFFFFFFFF')", TSDB_CODE_TSC_VALUE_OUT_OF_RANGE);
}

TEST_F(ParserInitialCTest, binaryLiteralNumericCast) {
  bool checked = false;
  setCheckDdlFunc([&](const SQuery* query, ParserStage stage) {
    if (stage != PARSER_STAGE_TRANSLATE) return;
    checked = true;
    const auto* select = (const SSelectStmt*)query->pRoot;
    ASSERT_EQ(6, LIST_LENGTH(select->pProjectionList));
    const int32_t types[] = {TSDB_DATA_TYPE_TINYINT, TSDB_DATA_TYPE_UBIGINT, TSDB_DATA_TYPE_DOUBLE,
                             TSDB_DATA_TYPE_BOOL, TSDB_DATA_TYPE_BIGINT, TSDB_DATA_TYPE_UBIGINT};
    for (int32_t i = 0; i < 6; ++i) {
      const SNode* node = nodesListGetNode(select->pProjectionList, i);
      ASSERT_EQ(QUERY_NODE_VALUE, nodeType(node)) << i;
      const auto* value = (const SValueNode*)node;
      EXPECT_EQ(types[i], value->node.resType.type) << i;
      EXPECT_NE(0, value->flag & VALUE_FLAG_BINARY_LITERAL_RESULT) << i;
      char* json = nullptr;
      ASSERT_EQ(TSDB_CODE_SUCCESS, nodesNodeToString(node, false, &json, nullptr));
      SNode* restored = nullptr;
      int32_t code = nodesStringToNode(json, &restored);
      taosMemoryFree(json);
      ASSERT_EQ(TSDB_CODE_SUCCESS, code);
      ASSERT_NE(nullptr, restored);
      const auto* restoredValue = (const SValueNode*)restored;
      EXPECT_EQ(value->node.resType.type, restoredValue->node.resType.type) << i;
      EXPECT_EQ(value->datum.u, restoredValue->datum.u) << i;
      EXPECT_NE(0, restoredValue->flag & VALUE_FLAG_BINARY_LITERAL_RESULT) << i;
      nodesDestroyNode(restored);
    }
    EXPECT_STREQ("narrow_value", ((const SValueNode*)nodesListGetNode(select->pProjectionList, 0))->node.userAlias);
    EXPECT_EQ(-81, ((const SValueNode*)nodesListGetNode(select->pProjectionList, 0))->datum.i);
    EXPECT_EQ(UINT64_MAX, ((const SValueNode*)nodesListGetNode(select->pProjectionList, 1))->datum.u);
    EXPECT_EQ(431.0, ((const SValueNode*)nodesListGetNode(select->pProjectionList, 2))->datum.d);
    EXPECT_TRUE(((const SValueNode*)nodesListGetNode(select->pProjectionList, 3))->datum.b);
    EXPECT_EQ(0, ((const SValueNode*)nodesListGetNode(select->pProjectionList, 4))->datum.i);
    EXPECT_EQ(1, ((const SValueNode*)nodesListGetNode(select->pProjectionList, 5))->datum.u);
  });
  run("SELECT CAST(X'01AF' AS TINYINT) AS narrow_value, CAST(X'FFFFFFFFFFFFFFFF' AS BIGINT UNSIGNED), "
      "CAST(0x1AF AS DOUBLE), CAST(b'1' AS BOOL), CAST(X'' AS BIGINT), "
      "CAST(X'000000000000000001' AS BIGINT UNSIGNED)");
  ASSERT_TRUE(checked);
  setCheckDdlFunc(nullptr);
  run("SELECT CAST(X'010000000000000000' AS BIGINT)", TSDB_CODE_TSC_VALUE_OUT_OF_RANGE);
  run("SELECT CAST(X'010000000000000000' AS DOUBLE)", TSDB_CODE_TSC_VALUE_OUT_OF_RANGE);
  run("SELECT CAST(0x" + std::string(2 * 65518, '0') + "01 AS BIGINT)");
  run("SELECT CAST('10' AS INT), CAST(10 AS DOUBLE)");
}

TEST_F(ParserInitialCTest, binaryLiteralStringCasts) {
  bool checked = false;
  setCheckDdlFunc([&](const SQuery* query, ParserStage stage) {
    if (stage != PARSER_STAGE_TRANSLATE) return;
    checked = true;
    const auto* select = (const SSelectStmt*)query->pRoot;
    const int8_t types[] = {TSDB_DATA_TYPE_VARCHAR, TSDB_DATA_TYPE_NCHAR, TSDB_DATA_TYPE_VARBINARY,
                            TSDB_DATA_TYPE_BLOB, TSDB_DATA_TYPE_VARCHAR, TSDB_DATA_TYPE_NCHAR};
    const std::string expected[] = {std::string("A\0B", 3), std::string("A\0\0\0\0\0\0\0", 8),
                                    std::string("\0\xff", 2), std::string("\0\xff", 2),
                                    std::string("A", 1), std::string()};
    ASSERT_EQ(6, LIST_LENGTH(select->pProjectionList));
    for (int i = 0; i < 6; ++i) {
      const auto* value = (const SValueNode*)nodesListGetNode(select->pProjectionList, i);
      ASSERT_EQ(QUERY_NODE_VALUE, nodeType(value)) << i;
      ASSERT_EQ(types[i], value->node.resType.type) << i;
      ASSERT_NE(nullptr, value->datum.p);
      EXPECT_NE(0, value->flag & VALUE_FLAG_BINARY_LITERAL_RESULT);
      const bool blob = types[i] == TSDB_DATA_TYPE_BLOB;
      const size_t length = blob ? blobDataLen(value->datum.p) : varDataLen(value->datum.p);
      const char* data = blob ? blobDataVal(value->datum.p) : varDataVal(value->datum.p);
      ASSERT_EQ(expected[i].size(), length) << i;
      EXPECT_EQ(0, memcmp(expected[i].data(), data, length)) << i;
    }
    EXPECT_STREQ("text_value", ((const SValueNode*)nodesListGetNode(select->pProjectionList, 0))->node.userAlias);
  });
  run("SELECT CAST(X'410042' AS VARCHAR(3)) AS text_value, CAST(X'410042' AS NCHAR(2)), "
      "CAST(X'00FF' AS VARBINARY(2)), CAST(X'00FF' AS BLOB), "
      "CAST(X'41E4B8AD' AS VARCHAR(3)), CAST(X'' AS NCHAR(1))");
  ASSERT_TRUE(checked);
  setCheckDdlFunc(nullptr);
  run("SELECT CAST(X'0102' AS VARBINARY(1))", TSDB_CODE_PAR_VALUE_TOO_LONG);
  run("SELECT CAST(X'FF' AS VARCHAR(1))", TSDB_CODE_CHARSET_CONVERT_ERROR);
  run("SELECT CAST(X'FF' AS NCHAR(1))", TSDB_CODE_SCALAR_CONVERT_NCHAR_ERROR);
  run("SELECT CAST(X'41FF' AS VARCHAR(1))", TSDB_CODE_CHARSET_CONVERT_ERROR);
  run("SELECT CAST(X'41FF' AS NCHAR(1))", TSDB_CODE_SCALAR_CONVERT_NCHAR_ERROR);
  run("SELECT CAST(X'01' AS VARBINARY(0))", TSDB_CODE_FUNC_FUNTION_ERROR);
}

TEST_F(ParserInitialCTest, binaryLiteralDecimalCast) {
  bool checked = false;
  setCheckDdlFunc([&](const SQuery* query, ParserStage stage) {
    if (stage != PARSER_STAGE_TRANSLATE) return;
    checked = true;
    const auto* select = (const SSelectStmt*)query->pRoot;
    for (int32_t i = 0; i < 2; ++i) {
      const SNode* node = nodesListGetNode(select->pProjectionList, i);
      ASSERT_EQ(QUERY_NODE_VALUE, nodeType(node));
      const auto* value = (const SValueNode*)node;
      EXPECT_EQ(i == 0 ? TSDB_DATA_TYPE_DECIMAL64 : TSDB_DATA_TYPE_DECIMAL, value->node.resType.type);
      EXPECT_NE(0, value->flag & VALUE_FLAG_BINARY_LITERAL_RESULT);
      for (int mode : {0, 1}) {
        SNode* restored = nullptr;
        if (mode == 0) {
          char* json = nullptr;
          ASSERT_EQ(TSDB_CODE_SUCCESS, nodesNodeToString(node, false, &json, nullptr));
          int32_t code = nodesStringToNode(json, &restored);
          taosMemoryFree(json);
          ASSERT_EQ(TSDB_CODE_SUCCESS, code);
        } else {
          char* msg = nullptr;
          int32_t len = 0;
          ASSERT_EQ(TSDB_CODE_SUCCESS, nodesNodeToMsg(node, &msg, &len));
          int32_t code = nodesMsgToNode(msg, len, &restored);
          taosMemoryFree(msg);
          ASSERT_EQ(TSDB_CODE_SUCCESS, code);
        }
        ASSERT_NE(nullptr, restored);
        auto* result = (SValueNode*)restored;
        char text[128] = {0};
        ASSERT_EQ(TSDB_CODE_SUCCESS, decimalToStr(nodesGetValueFromNode(result), result->node.resType.type,
                                                   result->node.resType.precision, result->node.resType.scale,
                                                   text, sizeof(text)));
        EXPECT_STREQ("431.00", text);
        nodesDestroyNode(restored);
      }
    }
  });
  run("SELECT CAST(X'01AF' AS DECIMAL(10,2)), CAST(X'01AF' AS DECIMAL(20,2))");
  ASSERT_TRUE(checked);
  setCheckDdlFunc(nullptr);
  run("SELECT CAST(X'010000000000000000' AS DECIMAL(20,0))", TSDB_CODE_TSC_VALUE_OUT_OF_RANGE);
}

TEST_F(ParserInitialCTest, binaryLiteralCastNestedExpressions) {
  useDb("root", "test");
  bool checked = false;
  setCheckDdlFunc([&](const SQuery* query, ParserStage stage) {
    if (stage != PARSER_STAGE_TRANSLATE) return;
    checked = true;
    const auto* select = (const SSelectStmt*)query->pRoot;
    const auto* op = (const SOperatorNode*)nodesListGetNode(select->pProjectionList, 0);
    ASSERT_EQ(QUERY_NODE_OPERATOR, nodeType((const SNode*)op));
    ASSERT_EQ(QUERY_NODE_VALUE, nodeType(op->pRight));
    const auto* cast = (const SValueNode*)op->pRight;
    EXPECT_EQ(TSDB_DATA_TYPE_INT, cast->node.resType.type);
    EXPECT_EQ(5, cast->datum.i);
    EXPECT_NE(0, cast->flag & VALUE_FLAG_BINARY_LITERAL_RESULT);
    const auto* timestamp = (const SValueNode*)nodesListGetNode(select->pProjectionList, 1);
    ASSERT_EQ(QUERY_NODE_VALUE, nodeType((const SNode*)timestamp));
    EXPECT_EQ(TSDB_DATA_TYPE_TIMESTAMP, timestamp->node.resType.type);
    EXPECT_EQ(256, timestamp->datum.i);
  });
  run("SELECT c1 + CAST(X'05' AS INT), CAST(X'0100' AS TIMESTAMP) FROM st1");
  ASSERT_TRUE(checked);
}

TEST_F(ParserInitialCTest, binaryLiteralConstantByteComparison) {
  const bool expected[] = {true, false, true, true, true, false, true, true, false};
  bool checked = false;
  setCheckDdlFunc([&](const SQuery* query, ParserStage stage) {
    if (stage != PARSER_STAGE_TRANSLATE) return;
    checked = true;
    const auto* select = (const SSelectStmt*)query->pRoot;
    ASSERT_EQ(9, LIST_LENGTH(select->pProjectionList));
    for (int32_t i = 0; i < 9; ++i) {
      const SNode* node = nodesListGetNode(select->pProjectionList, i);
      ASSERT_EQ(QUERY_NODE_VALUE, nodeType(node)) << i;
      const auto* value = (const SValueNode*)node;
      EXPECT_EQ(TSDB_DATA_TYPE_BOOL, value->node.resType.type) << i;
      EXPECT_EQ(expected[i], value->datum.b) << i;
      EXPECT_NE(0, value->flag & VALUE_FLAG_BINARY_LITERAL_RESULT) << i;
    }
    EXPECT_STREQ("same_bytes", ((const SValueNode*)nodesListGetNode(select->pProjectionList, 0))->node.userAlias);
  });
  run("SELECT X'000100FF' = 0x000100FF AS same_bytes, X'0001' = X'01', "
      "X'' < X'00', X'00FF' < X'0100', X'FF' > X'7F', X'FF' <= X'7F', "
      "X'01' >= b'1', X'00' != X'', X'0100' < X'01'");
  ASSERT_TRUE(checked);
}

TEST_F(ParserInitialCTest, binaryLiteralMixedByteComparison) {
  const bool expected[] = {true, true, true, true, true, true, false};
  bool checked = false;
  setCheckDdlFunc([&](const SQuery* query, ParserStage stage) {
    if (stage != PARSER_STAGE_CALC_CONST) return;
    checked = true;
    const auto* select = (const SSelectStmt*)query->pRoot;
    for (int32_t i = 0; i < 7; ++i) {
      const SNode* node = nodesListGetNode(select->pProjectionList, i);
      ASSERT_EQ(QUERY_NODE_VALUE, nodeType(node)) << i;
      const auto* value = (const SValueNode*)node;
      EXPECT_EQ(TSDB_DATA_TYPE_BOOL, value->node.resType.type) << i;
      EXPECT_EQ(expected[i], value->datum.b) << i;
    }
  });
  run("SELECT X'41' = 'A', 'A' = X'41', "
      "X'41000000' = CAST('A' AS NCHAR(1)), X'41' != CAST('A' AS NCHAR(1)), "
      "X'' < 'A', X'FF' > 'A', X'41' = CAST('A' AS NCHAR(1))",
      TSDB_CODE_SUCCESS, PARSER_STAGE_CALC_CONST);
  ASSERT_TRUE(checked);
}

TEST_F(ParserInitialCTest, binaryLiteralMembershipAndCase) {
  const bool expected[] = {true, false, true, true};
  bool checked = false;
  setCheckDdlFunc([&](const SQuery* query, ParserStage stage) {
    if (stage != PARSER_STAGE_CALC_CONST) return;
    checked = true;
    const auto* select = (const SSelectStmt*)query->pRoot;
    for (int32_t i = 0; i < 4; ++i) {
      const auto* value = (const SValueNode*)nodesListGetNode(select->pProjectionList, i);
      ASSERT_EQ(QUERY_NODE_VALUE, nodeType(value)) << i;
      EXPECT_EQ(expected[i], value->datum.b) << i;
    }
    const auto* nullValue = (const SValueNode*)nodesListGetNode(select->pProjectionList, 4);
    ASSERT_EQ(QUERY_NODE_VALUE, nodeType(nullValue));
    EXPECT_TRUE(nullValue->isNull);
  });
  run("SELECT X'41' IN ('A', X'42'), X'41' NOT IN ('A', X'42'), "
      "CAST('A' AS NCHAR(1)) IN (X'41000000'), "
      "(CASE 'A' WHEN X'41' THEN 1 ELSE 0 END) = 1, "
      "X'42' IN ('A', NULL)", TSDB_CODE_SUCCESS, PARSER_STAGE_CALC_CONST);
  ASSERT_TRUE(checked);
}

TEST_F(ParserInitialCTest, binaryLiteralConstantByteFunctions) {
  const int64_t expected[] = {0, 4, 2, 1, 16, 8};
  bool checked = false;
  setCheckDdlFunc([&](const SQuery* query, ParserStage stage) {
    if (stage != PARSER_STAGE_TRANSLATE) return;
    checked = true;
    const auto* select = (const SSelectStmt*)query->pRoot;
    ASSERT_EQ(6, LIST_LENGTH(select->pProjectionList));
    for (int32_t i = 0; i < 6; ++i) {
      const SNode* node = nodesListGetNode(select->pProjectionList, i);
      ASSERT_EQ(QUERY_NODE_VALUE, nodeType(node)) << i;
      const auto* value = (const SValueNode*)node;
      EXPECT_EQ(TSDB_DATA_TYPE_BIGINT, value->node.resType.type) << i;
      EXPECT_EQ(expected[i], value->datum.i) << i;
      EXPECT_NE(0, value->flag & VALUE_FLAG_BINARY_LITERAL_RESULT) << i;
      char* json = nullptr;
      ASSERT_EQ(TSDB_CODE_SUCCESS, nodesNodeToString(node, false, &json, nullptr));
      SNode* restored = nullptr;
      int32_t code = nodesStringToNode(json, &restored);
      taosMemoryFree(json);
      ASSERT_EQ(TSDB_CODE_SUCCESS, code);
      ASSERT_NE(nullptr, restored);
      const auto* restoredValue = (const SValueNode*)restored;
      EXPECT_EQ(expected[i], restoredValue->datum.i) << i;
      EXPECT_NE(0, restoredValue->flag & VALUE_FLAG_BINARY_LITERAL_RESULT) << i;
      nodesDestroyNode(restored);
    }
  });
  run("SELECT LENGTH(X''), LENGTH(X'000100FF'), OCTET_LENGTH(X'00FF'), "
      "CHAR_LENGTH(b'1'), BIT_LENGTH(X'0001'), BIT_COUNT(X'FF00')");
  ASSERT_TRUE(checked);
  setCheckDdlFunc(nullptr);
  run("SELECT LENGTH(0x" + std::string(2 * 65517, '0') + ")");
  run("SELECT LENGTH(0x" + std::string(2 * 65518, '0') + ")", TSDB_CODE_PAR_VALUE_TOO_LONG);
  useDb("root", "test");
  run("SELECT c1 + LENGTH(X'00FF') FROM st1");
}

TEST_F(ParserInitialCTest, binaryLiteralStringFunctionResults) {
  bool checked = false;
  setCheckDdlFunc([&](const SQuery* query, ParserStage stage) {
    if (stage != PARSER_STAGE_TRANSLATE) return;
    checked = true;
    const auto* select = (const SSelectStmt*)query->pRoot;
    const int8_t types[] = {TSDB_DATA_TYPE_VARBINARY, TSDB_DATA_TYPE_VARCHAR, TSDB_DATA_TYPE_VARBINARY};
    const std::string expected[] = {std::string("\0\xff", 2), "0001FF", ""};
    ASSERT_EQ(4, LIST_LENGTH(select->pProjectionList));
    for (int32_t i = 0; i < 3; ++i) {
      const SNode* node = nodesListGetNode(select->pProjectionList, i);
      ASSERT_EQ(QUERY_NODE_VALUE, nodeType(node)) << i;
      const auto* value = (const SValueNode*)node;
      ASSERT_EQ(types[i], value->node.resType.type) << i;
      ASSERT_NE(nullptr, value->datum.p);
      EXPECT_NE(0, value->flag & VALUE_FLAG_BINARY_LITERAL_RESULT);
      for (int mode : {0, 1, 2}) {
        SNode* restored = nullptr;
        if (mode == 0) {
          ASSERT_EQ(TSDB_CODE_SUCCESS, nodesCloneNode(node, &restored));
        } else if (mode == 1) {
          char* json = nullptr;
          ASSERT_EQ(TSDB_CODE_SUCCESS, nodesNodeToString(node, false, &json, nullptr));
          int32_t code = nodesStringToNode(json, &restored);
          taosMemoryFree(json);
          ASSERT_EQ(TSDB_CODE_SUCCESS, code);
        } else {
          char* msg = nullptr;
          int32_t len = 0;
          ASSERT_EQ(TSDB_CODE_SUCCESS, nodesNodeToMsg(node, &msg, &len));
          int32_t code = nodesMsgToNode(msg, len, &restored);
          taosMemoryFree(msg);
          ASSERT_EQ(TSDB_CODE_SUCCESS, code);
        }
        ASSERT_NE(nullptr, restored);
        const auto* result = (const SValueNode*)restored;
        EXPECT_EQ(types[i], result->node.resType.type);
        ASSERT_NE(nullptr, result->datum.p);
        ASSERT_EQ(expected[i].size(), varDataLen(result->datum.p));
        EXPECT_EQ(0, memcmp(expected[i].data(), varDataVal(result->datum.p), expected[i].size()));
        nodesDestroyNode(restored);
      }
    }
    const auto* nullValue = (const SValueNode*)nodesListGetNode(select->pProjectionList, 3);
    ASSERT_EQ(QUERY_NODE_VALUE, nodeType(nullValue));
    EXPECT_TRUE(nullValue->isNull);
    EXPECT_STREQ("decoded", ((const SValueNode*)nodesListGetNode(select->pProjectionList, 0))->node.userAlias);
  });
  run("SELECT UNHEX(X'30304646') AS decoded, HEX(X'0001FF'), UNHEX(X''), UNHEX(X'475A')");
  ASSERT_TRUE(checked);
}

TEST_F(ParserInitialCTest, binaryLiteralStringFunctionExpressions) {
  bool checked = false;
  setCheckDdlFunc([&](const SQuery* query, ParserStage stage) {
    if (stage != PARSER_STAGE_CALC_CONST) return;
    checked = true;
    const auto* select = (const SSelectStmt*)query->pRoot;
    const auto* value = (const SValueNode*)nodesListGetNode(select->pProjectionList, 0);
    ASSERT_EQ(QUERY_NODE_VALUE, nodeType(value));
    ASSERT_EQ(TSDB_DATA_TYPE_VARCHAR, value->node.resType.type);
    ASSERT_NE(nullptr, value->datum.p);
    ASSERT_EQ(4, varDataLen(value->datum.p));
    EXPECT_EQ(0, memcmp("00FF", varDataVal(value->datum.p), 4));
  });
  run("SELECT HEX(UNHEX(X'30304646'))", TSDB_CODE_SUCCESS, PARSER_STAGE_CALC_CONST);
  ASSERT_TRUE(checked);
  setCheckDdlFunc(nullptr);
  useDb("root", "test");
  run("SELECT SHA2(X'410042', c1) FROM st1");
  run("SELECT SHA2(X'410042', X'0100')");
  run("SELECT SHA2(X'410042', X'0100' + c1) FROM st1");
  run("SELECT CONCAT(X'01', X'02')", TSDB_CODE_OPS_NOT_SUPPORT);
}

TEST_F(ParserInitialCTest, binaryLiteralHexFunctionBoundaries) {
  bool checked = false;
  setCheckDdlFunc([&](const SQuery* query, ParserStage stage) {
    if (stage != PARSER_STAGE_TRANSLATE) return;
    checked = true;
    const auto* select = (const SSelectStmt*)query->pRoot;
    const SNode* node = nodesListGetNode(select->pProjectionList, 0);
    ASSERT_EQ(QUERY_NODE_VALUE, nodeType(node));
    const auto* value = (const SValueNode*)node;
    ASSERT_FALSE(value->isNull);
    ASSERT_EQ(65516, varDataLen(value->datum.p));
    char* msg = nullptr;
    int32_t len = 0;
    ASSERT_EQ(TSDB_CODE_SUCCESS, nodesNodeToMsg(node, &msg, &len));
    SNode* restored = nullptr;
    int32_t code = nodesMsgToNode(msg, len, &restored);
    taosMemoryFree(msg);
    ASSERT_EQ(TSDB_CODE_SUCCESS, code);
    ASSERT_NE(nullptr, restored);
    const auto* result = (const SValueNode*)restored;
    ASSERT_NE(nullptr, result->datum.p);
    EXPECT_EQ(65516, varDataLen(result->datum.p));
    EXPECT_EQ(0, memcmp(varDataVal(value->datum.p), varDataVal(result->datum.p), 65516));
    nodesDestroyNode(restored);
  });
  run("SELECT HEX(0x" + std::string(2 * 32758, 'f') + ")");
  ASSERT_TRUE(checked);
}

TEST_F(ParserInitialCTest, binaryLiteralNumericPlanRoundTrip) {
  useDb("root", "test");
  uint64_t expected = 0;
  bool checked = false;
  setCheckDdlFunc([&](const SQuery* query, ParserStage stage) {
    if (stage != PARSER_STAGE_TRANSLATE) return;
    checked = true;
    const auto* select = (const SSelectStmt*)query->pRoot;
    const auto* op = (const SOperatorNode*)nodesListGetNode(select->pProjectionList, 0);
    ASSERT_EQ(QUERY_NODE_VALUE, nodeType(op->pRight));
    char* json = nullptr;
    int32_t length = 0;
    ASSERT_EQ(TSDB_CODE_SUCCESS, nodesNodeToString(op->pRight, false, &json, &length));
    SNode* restored = nullptr;
    int32_t code = nodesStringToNode(json, &restored);
    taosMemoryFree(json);
    ASSERT_EQ(TSDB_CODE_SUCCESS, code);
    ASSERT_NE(nullptr, restored);
    const auto* value = (const SValueNode*)restored;
    EXPECT_EQ(TSDB_DATA_TYPE_UBIGINT, value->node.resType.type);
    EXPECT_EQ(expected, value->datum.u);
    EXPECT_NE(0, value->flag & VALUE_FLAG_BINARY_LITERAL);
    nodesDestroyNode(restored);
  });
  for (const auto& test : {std::make_pair("SELECT c1 + X'00' FROM st1", uint64_t{0}),
                           std::make_pair("SELECT c1 + X'8000000000000000' FROM st1", uint64_t{1} << 63),
                           std::make_pair("SELECT c1 + X'FFFFFFFFFFFFFFFF' FROM st1", UINT64_MAX)}) {
    checked = false;
    expected = test.second;
    run(test.first);
    ASSERT_TRUE(checked) << test.first;
  }
}

TEST_F(ParserInitialCTest, legacyHexAndBinaryTagParsing) {
  useDb("root", "test");
  run("CREATE TABLE IF NOT EXISTS t1 USING st1 TAGS(0x01, 'wxy', NOW)");
  run("CREATE TABLE IF NOT EXISTS t1 USING st1 TAGS(+0b01, 'wxy', NOW)");
}

TEST(ParseMetaCacheTest, scopedVstRefsPreserveOuterResultsAndErrors) {
  SParseMetaCache outer = {};
  SParseMetaCache inner = {};
  inner.pVStbRefParent = &outer;
  SName name = {};
  const char key[] = "0.db.leaf";
  ASSERT_EQ(0, tNameFromString(&name, key, T_NAME_ACCT | T_NAME_DB | T_NAME_TABLE));
  SArray* refs = nullptr;
  EXPECT_EQ(TSDB_CODE_PAR_TABLE_NOT_EXIST, getVStbRefDbsFromCache(&inner, &name, &refs));

  ASSERT_EQ(0, reserveVStbRefDbsInCache(0, "db", "leaf", &outer));
  unique_ptr<SHashObj, decltype(&taosHashCleanup)> outerHash(outer.pVStbRefDbs, taosHashCleanup);
  ASSERT_EQ(0, reserveVStbRefDbsInCache(0, "db", "leaf", &inner));
  unique_ptr<SHashObj, decltype(&taosHashCleanup)> innerHash(inner.pVStbRefDbs, taosHashCleanup);
  SArray outerRefs = {};
  SMetaRes outerResult = {};
  outerResult.pRes = &outerRefs;
  SMetaRes* entry = &outerResult;
  ASSERT_EQ(0, taosHashPut(outerHash.get(), key, sizeof(key) - 1, &entry, sizeof(entry)));
  ASSERT_EQ(0, getVStbRefDbsFromCache(&inner, &name, &refs));
  EXPECT_EQ(&outerRefs, refs);

  SMetaRes innerResult = {};
  innerResult.code = TSDB_CODE_PAR_INTERNAL_ERROR;
  entry = &innerResult;
  ASSERT_EQ(0, taosHashPut(innerHash.get(), key, sizeof(key) - 1, &entry, sizeof(entry)));
  EXPECT_EQ(TSDB_CODE_PAR_INTERNAL_ERROR, getVStbRefDbsFromCache(&inner, &name, &refs));
  EXPECT_EQ(0, getVStbRefDbsFromCache(&outer, &name, &refs));
  EXPECT_EQ(&outerRefs, refs);
}

TEST_F(ParserInitialCTest, referenceMetadataDupOwnsExtension) {
  using MetaGuard = unique_ptr<STableMeta, decltype(&queryFreeTableMeta)>;
  MetaGuard source((STableMeta*)taosMemoryCalloc(1, sizeof(STableMeta) + 2 * sizeof(SSchema)), queryFreeTableMeta);
  ASSERT_NE(source, nullptr);
  source->tableType = TSDB_VIRTUAL_NORMAL_TABLE;
  source->tableInfo.numOfColumns = 2;
  SVtableReferenceExt* pExt = &source->referenceExt;
  pExt->pReferences = (SReferenceEntry*)taosMemoryCalloc(1, sizeof(SReferenceEntry));
  pExt->pBindings = (SVtableBindingLink*)taosMemoryCalloc(1, sizeof(SVtableBindingLink));
  pExt->pDeclarations = (SVtableDeclOrder*)taosMemoryCalloc(1, sizeof(SVtableDeclOrder));
  ASSERT_NE(pExt->pReferences, nullptr);
  ASSERT_NE(pExt->pBindings, nullptr);
  ASSERT_NE(pExt->pDeclarations, nullptr);
  pExt->nReferences = pExt->nBindings = pExt->nDeclarations = 1;
  tstrncpy(pExt->pReferences[0].alias, "r", TSDB_COL_NAME_LEN);
  tstrncpy(pExt->pReferences[0].sourceName, "src", sizeof(pExt->pReferences[0].sourceName));
  tstrncpy(pExt->pReferences[0].objectName, "samples", TSDB_TABLE_NAME_LEN);
  tstrncpy(pExt->pReferences[0].timeColumn, "event_time", TSDB_COL_NAME_LEN);
  pExt->pBindings[0].colId = 2;
  pExt->pBindings[0].bindingKind = VTABLE_BINDING_REFERENCE;
  tstrncpy(pExt->pBindings[0].alias, "r", TSDB_COL_NAME_LEN);
  pExt->pDeclarations[0].bindingKind = VTABLE_BINDING_REFERENCE;
  tstrncpy(pExt->pDeclarations[0].alias, "r", TSDB_COL_NAME_LEN);

  MetaGuard copy(tableMetaDup(source.get()), queryFreeTableMeta);
  ASSERT_NE(copy, nullptr);
  EXPECT_NE(copy->referenceExt.pReferences, pExt->pReferences);
  EXPECT_NE(copy->referenceExt.pBindings, pExt->pBindings);
  EXPECT_NE(copy->referenceExt.pDeclarations, pExt->pDeclarations);
  EXPECT_STREQ(copy->referenceExt.pReferences[0].timeColumn, "event_time");
  copy.reset();
  EXPECT_STREQ(pExt->pReferences[0].timeColumn, "event_time");
  EXPECT_STREQ(pExt->pBindings[0].alias, "r");
}

TEST_F(ParserInitialCTest, referenceDeclarationAst) {
  QueryGuard query = parseInitialSql(
      "CREATE VTABLE v_reference (ts TIMESTAMP, value DOUBLE FROM r.value, "
      "local_value DOUBLE FROM test.r.value) "
      "REFERENCE r AS sqlsrc.telemetry.dbo.samples TIMESTAMP EventTime "
      "SERIES s AS influx.db.cpu (site='beijing')");
  ASSERT_NE(query, nullptr);
  const SCreateVTableStmt* pStmt = (const SCreateVTableStmt*)query->pRoot;
  ASSERT_EQ(nodeType(pStmt), QUERY_NODE_CREATE_VIRTUAL_TABLE_STMT);
  ASSERT_EQ(LIST_LENGTH(pStmt->pSeriesList), 2);
  const SReferenceDeclNode* pDecl = (const SReferenceDeclNode*)nodesListGetNode(pStmt->pSeriesList, 0);
  ASSERT_EQ(nodeType(pDecl), QUERY_NODE_REFERENCE_DECL);
  EXPECT_STREQ(pDecl->entry.alias, "r");
  EXPECT_STREQ(pDecl->entry.sourceName, "sqlsrc");
  EXPECT_STREQ(pDecl->entry.dbName, "telemetry");
  EXPECT_STREQ(pDecl->entry.schemaName, "dbo");
  EXPECT_STREQ(pDecl->entry.objectName, "samples");
  EXPECT_STREQ(pDecl->entry.timeColumn, "EventTime");
  const SColumnOptions* pAlias = (const SColumnOptions*)((SColumnDefNode*)nodesListGetNode(pStmt->pCols, 1))->pOptions;
  const SColumnOptions* pLocal = (const SColumnOptions*)((SColumnDefNode*)nodesListGetNode(pStmt->pCols, 2))->pOptions;
  EXPECT_EQ(pAlias->refPathParts, 2);
  EXPECT_EQ(pLocal->refPathParts, 3);
  SNode* pClone = nullptr;
  ASSERT_EQ(nodesCloneNode((const SNode*)pDecl, &pClone), TSDB_CODE_SUCCESS);
  EXPECT_TRUE(nodesEqualNode((const SNode*)pDecl, pClone));
  nodesDestroyNode(pClone);
  char* json = nullptr;
  int32_t length = 0;
  ASSERT_EQ(nodesNodeToString((const SNode*)pDecl, false, &json, &length), TSDB_CODE_SUCCESS);
  SNode* pRestored = nullptr;
  ASSERT_EQ(nodesStringToNode(json, &pRestored), TSDB_CODE_SUCCESS);
  EXPECT_TRUE(nodesEqualNode((const SNode*)pDecl, pRestored));
  nodesDestroyNode(pRestored);
  taosMemoryFree(json);
  char* message = nullptr;
  int32_t messageLength = 0;
  ASSERT_EQ(nodesNodeToMsg((const SNode*)pDecl, &message, &messageLength), TSDB_CODE_SUCCESS);
  pRestored = nullptr;
  ASSERT_EQ(nodesMsgToNode(message, messageLength, &pRestored), TSDB_CODE_SUCCESS);
  EXPECT_TRUE(nodesEqualNode((const SNode*)pDecl, pRestored));
  nodesDestroyNode(pRestored);
  taosMemoryFree(message);
}

TEST_F(ParserInitialCTest, referenceMixedQuotedSeriesIdentifiers) {
  char sql[] =
      "CREATE VTABLE v_mixed (ts TIMESTAMP, value DOUBLE FROM r.value) "
      "SERIES `S1` AS `influx``source`.`Metrics`.`cpu.load` (site='beijing') "
      "REFERENCE r AS sqlsrc.telemetry.samples TIMESTAMP event_time";
  QueryGuard query = parseInitialSql(sql);
  ASSERT_NE(query, nullptr);
  const auto* statement = reinterpret_cast<const SCreateVTableStmt*>(query->pRoot);
  ASSERT_EQ(LIST_LENGTH(statement->pSeriesList), 2);
  const auto* series = reinterpret_cast<const SSeriesDeclNode*>(nodesListGetNode(statement->pSeriesList, 0));
  ASSERT_EQ(nodeType(series), QUERY_NODE_SERIES_DECL);
  EXPECT_STREQ(series->alias, "S1");
  EXPECT_STREQ(series->sourceName, "influx`source");
  EXPECT_STREQ(series->dbName, "Metrics");
  EXPECT_STREQ(series->measurementName, "cpu.load");
}

TEST_F(ParserInitialCTest, referenceAlterSyntax) {
  const char* statements[] = {
      "ALTER VTABLE v ADD REFERENCE r AS sqlsrc.telemetry.dbo.samples TIMESTAMP `EventTime`",
      "ALTER VTABLE v MODIFY REFERENCE r AS sqlsrc.telemetry.dbo.samples TIMESTAMP `CollectedAt`",
      "ALTER VTABLE v REMOVE REFERENCE r"};
  const int8_t actions[] = {TSDB_ALTER_TABLE_ADD_REFERENCE, TSDB_ALTER_TABLE_MODIFY_REFERENCE,
                            TSDB_ALTER_TABLE_REMOVE_REFERENCE};
  for (size_t i = 0; i < sizeof(actions) / sizeof(actions[0]); ++i) {
    QueryGuard query = parseInitialSql(statements[i]);
    ASSERT_NE(query, nullptr);
    const SAlterTableStmt* pStmt = (const SAlterTableStmt*)query->pRoot;
    EXPECT_EQ(pStmt->alterType, actions[i]);
  }
  {
    QueryGuard query = parseInitialSql(
        "CREATE VTABLE v (ts TIMESTAMP) REFERENCE `RefA` AS `src`.`db`.`schema`.`T` TIMESTAMP `EventTime`");
    ASSERT_NE(query, nullptr);
    const SCreateVTableStmt* pStmt = (const SCreateVTableStmt*)query->pRoot;
    const SReferenceDeclNode* pDecl = (const SReferenceDeclNode*)nodesListGetNode(pStmt->pSeriesList, 0);
    EXPECT_STREQ(pDecl->entry.alias, "RefA");
    EXPECT_STREQ(pDecl->entry.objectName, "T");
    EXPECT_STREQ(pDecl->entry.timeColumn, "EventTime");
  }
  runParseOnly("CREATE VTABLE v (ts TIMESTAMP) REFERENCE r AS src.db.t", TSDB_CODE_PAR_INCOMPLETE_SQL);
  runParseOnly("CREATE VTABLE v (ts TIMESTAMP) REFERENCE r AS src.db.t TIMESTAMP now()", TSDB_CODE_PAR_SYNTAX_ERROR);
  runParseOnly("CREATE VTABLE v (ts TIMESTAMP) REFERENCE r AS src.db.schema.t.extra.column TIMESTAMP ts",
               TSDB_CODE_PAR_SYNTAX_ERROR);
}

TEST_F(ParserInitialCTest, createVSubTableBatchAst) {
  {
    QueryGuard query = parseInitialSql(
        "CREATE VTABLE IF NOT EXISTS v_explicit "
        "(value FROM src1.value) USING vst (location) TAGS ('beijing')");
    ASSERT_NE(query, nullptr);
    ASSERT_EQ(nodeType(query->pRoot), QUERY_NODE_CREATE_VIRTUAL_SUBTABLE_STMT);

    const SCreateVSubTableStmt* pStmt = (const SCreateVSubTableStmt*)query->pRoot;
    EXPECT_STREQ(pStmt->dbName, "test");
    EXPECT_STREQ(pStmt->tableName, "v_explicit");
    EXPECT_STREQ(pStmt->useDbName, "test");
    EXPECT_STREQ(pStmt->useTableName, "vst");
    EXPECT_TRUE(pStmt->ignoreExists);
    ASSERT_NE(pStmt->pSpecificColRefs, nullptr);
    EXPECT_EQ(LIST_LENGTH(pStmt->pSpecificColRefs), 1);
    EXPECT_EQ(pStmt->pColRefs, nullptr);
  }

  {
    QueryGuard query = parseInitialSql("CREATE VTABLE v_positional (src2.value) USING vst TAGS (2)");
    ASSERT_NE(query, nullptr);
    ASSERT_EQ(nodeType(query->pRoot), QUERY_NODE_CREATE_VIRTUAL_SUBTABLE_STMT);

    const SCreateVSubTableStmt* pStmt = (const SCreateVSubTableStmt*)query->pRoot;
    EXPECT_STREQ(pStmt->tableName, "v_positional");
    EXPECT_FALSE(pStmt->ignoreExists);
    EXPECT_EQ(pStmt->pSpecificColRefs, nullptr);
    ASSERT_NE(pStmt->pColRefs, nullptr);
    EXPECT_EQ(LIST_LENGTH(pStmt->pColRefs), 1);
  }

  {
    QueryGuard query = parseInitialSql(
        "CREATE VTABLE v_no_refs USING vst TAGS (3) "
        "SERIES influx AS ext0.db0.measurement0 (site='beijing')");
    ASSERT_NE(query, nullptr);
    ASSERT_EQ(nodeType(query->pRoot), QUERY_NODE_CREATE_VIRTUAL_SUBTABLE_STMT);

    const SCreateVSubTableStmt* pStmt = (const SCreateVSubTableStmt*)query->pRoot;
    EXPECT_STREQ(pStmt->tableName, "v_no_refs");
    EXPECT_EQ(pStmt->pSpecificColRefs, nullptr);
    EXPECT_EQ(pStmt->pColRefs, nullptr);
    ASSERT_NE(pStmt->pSeriesList, nullptr);
    EXPECT_EQ(LIST_LENGTH(pStmt->pSeriesList), 1);
  }

  {
    QueryGuard query = parseInitialSql(
        "CREATE VTABLE "
        "IF NOT EXISTS v1 (value FROM src1.value) USING vst1 (location) TAGS ('beijing') "
        "v2 (src2.value) USING vst2 TAGS (2) "
        "SERIES influx AS ext0.db0.measurement0 (site='shanghai') "
        "v3 USING vst3 TAGS (3)");
    ASSERT_NE(query, nullptr);
    ASSERT_EQ(nodeType(query->pRoot), QUERY_NODE_CREATE_MULTI_TABLES_STMT);

    const SCreateMultiTablesStmt* pMulti = (const SCreateMultiTablesStmt*)query->pRoot;
    ASSERT_NE(pMulti->pSubTables, nullptr);
    ASSERT_EQ(LIST_LENGTH(pMulti->pSubTables), 3);

    const SCreateVSubTableStmt* pFirst = (const SCreateVSubTableStmt*)nodesListGetNode(pMulti->pSubTables, 0);
    const SCreateVSubTableStmt* pSecond = (const SCreateVSubTableStmt*)nodesListGetNode(pMulti->pSubTables, 1);
    const SCreateVSubTableStmt* pThird = (const SCreateVSubTableStmt*)nodesListGetNode(pMulti->pSubTables, 2);
    ASSERT_NE(pFirst, nullptr);
    ASSERT_NE(pSecond, nullptr);
    ASSERT_NE(pThird, nullptr);
    EXPECT_EQ(nodeType(pFirst), QUERY_NODE_CREATE_VIRTUAL_SUBTABLE_STMT);
    EXPECT_EQ(nodeType(pSecond), QUERY_NODE_CREATE_VIRTUAL_SUBTABLE_STMT);
    EXPECT_EQ(nodeType(pThird), QUERY_NODE_CREATE_VIRTUAL_SUBTABLE_STMT);

    EXPECT_STREQ(pFirst->tableName, "v1");
    EXPECT_TRUE(pFirst->ignoreExists);
    ASSERT_NE(pFirst->pSpecificColRefs, nullptr);
    EXPECT_EQ(pFirst->pColRefs, nullptr);
    EXPECT_STREQ(pSecond->tableName, "v2");
    EXPECT_FALSE(pSecond->ignoreExists);
    EXPECT_EQ(pSecond->pSpecificColRefs, nullptr);
    ASSERT_NE(pSecond->pColRefs, nullptr);
    ASSERT_NE(pSecond->pSeriesList, nullptr);
    EXPECT_EQ(LIST_LENGTH(pSecond->pSeriesList), 1);
    EXPECT_STREQ(pThird->tableName, "v3");
    EXPECT_EQ(pThird->pSpecificColRefs, nullptr);
    EXPECT_EQ(pThird->pColRefs, nullptr);
  }
}

TEST_F(ParserInitialCTest, paraControlHintBuildsTypedOperatorRules) {
  QueryGuard query = parseInitialSql(
      "SELECT /*+ PARA_CONTROL(true, true, 4, table, range, false, keep, concurrent, false, "
      "'interval((1, 2, 2), 3, time, range, static_route, ordered, true), scan(all, 2, table, metadata)') */ "
      "v FROM meters");
  ASSERT_NE(query, nullptr);
  ASSERT_EQ(QUERY_NODE_SELECT_STMT, nodeType(query->pRoot));
  const SSelectStmt* pSelect = (const SSelectStmt*)query->pRoot;
  ASSERT_NE(nullptr, pSelect->pHint);
  ASSERT_EQ(1, LIST_LENGTH(pSelect->pHint));
  const SHintNode* pHintNode = (const SHintNode*)nodesListGetNode(pSelect->pHint, 0);
  ASSERT_EQ(HINT_PARA_CONTROL, pHintNode->option);
  const SParaControlHint* pHint = (const SParaControlHint*)pHintNode->value;
  ASSERT_NE(nullptr, pHint);
  EXPECT_TRUE(pHint->forceDownstreamSameNode);
  ASSERT_NE(nullptr, pHint->pOperatorRules);
  ASSERT_EQ(2, (int32_t)taosArrayGetSize(pHint->pOperatorRules));

  const SParaOperatorRuleHint* intervalRule =
      (const SParaOperatorRuleHint*)taosArrayGet(pHint->pOperatorRules, 0);
  ASSERT_NE(nullptr, intervalRule);
  EXPECT_EQ(PARA_HINT_OPERATOR_INTERVAL, intervalRule->operatorType);
  ASSERT_NE(nullptr, intervalRule->pOrdinals);
  EXPECT_EQ(2, (int32_t)taosArrayGetSize(intervalRule->pOrdinals));
  EXPECT_TRUE(intervalRule->control.hasMaxParaCount);
  EXPECT_EQ(3, intervalRule->control.maxParaCount);
  EXPECT_TRUE(intervalRule->control.hasDimension);
  EXPECT_EQ(PARA_INPUT_TIME, intervalRule->control.dimension);
  EXPECT_TRUE(intervalRule->control.hasOutputMode);
  EXPECT_EQ(OUTPUT_SHARD_STATIC_ROUTE, intervalRule->control.outputMode);
  EXPECT_TRUE(intervalRule->control.hasFetchMode);
  EXPECT_EQ(PARA_FETCH_ORDERED, intervalRule->control.fetchMode);
  EXPECT_TRUE(intervalRule->control.hasAllowAdjust);
  EXPECT_TRUE(intervalRule->control.allowAdjust);

  SNode* pClone = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesCloneNode((SNode*)pHintNode, &pClone));
  ASSERT_NE(nullptr, pClone);
  const SParaControlHint* pClonedHint = (const SParaControlHint*)((SHintNode*)pClone)->value;
  ASSERT_NE(nullptr, pClonedHint->pOperatorRules);
  ASSERT_NE(pHint->pOperatorRules, pClonedHint->pOperatorRules);
  const SParaOperatorRuleHint* clonedIntervalRule =
      (const SParaOperatorRuleHint*)taosArrayGet(pClonedHint->pOperatorRules, 0);
  ASSERT_NE(nullptr, clonedIntervalRule);
  ASSERT_NE(intervalRule->pOrdinals, clonedIntervalRule->pOrdinals);
  EXPECT_EQ(3, clonedIntervalRule->control.maxParaCount);
  nodesDestroyNode(pClone);
}

TEST_F(ParserInitialCTest, paraControlAcceptsFileSetAndFullTreeDimensionNames) {
  struct Case {
    const char*       name;
    EParaInputDimension expected;
  } cases[] = {
      {"file_set", PARA_INPUT_FILESET},   {"fileset", PARA_INPUT_FILESET},
      {"key_hash", PARA_INPUT_KEY_HASH},  {"partition_output", PARA_INPUT_PARTITION_OUTPUT},
      {"block_range", PARA_INPUT_BLOCK_RANGE},
      {"storage", PARA_INPUT_STORAGE},    {"data_source", PARA_INPUT_STORAGE},
      {"datasource", PARA_INPUT_STORAGE},
  };
  for (const Case& item : cases) {
    std::string sql = std::string("SELECT /*+ PARA_CONTROL(true, 4, ") + item.name +
                      ", range, false, keep, concurrent, false, '') */ v FROM meters";
    QueryGuard query = parseInitialSql(sql.c_str());
    ASSERT_NE(query, nullptr) << item.name;
    const SSelectStmt* pSelect = (const SSelectStmt*)query->pRoot;
    ASSERT_NE(nullptr, pSelect->pHint) << item.name;
    const SHintNode* pHintNode = (const SHintNode*)nodesListGetNode(pSelect->pHint, 0);
    ASSERT_EQ(HINT_PARA_CONTROL, pHintNode->option) << item.name;
    const SParaControlHint* pHint = (const SParaControlHint*)pHintNode->value;
    ASSERT_NE(nullptr, pHint) << item.name;
    EXPECT_TRUE(pHint->specified) << item.name;
    EXPECT_EQ(item.expected, pHint->dimension) << item.name;
  }
}

TEST_F(ParserInitialCTest, disabledParaControlIgnoresInactiveArguments) {
  QueryGuard query = parseInitialSql(
      "SELECT /*+ PARA_CONTROL(false, 0, invalid, invalid, invalid, invalid, invalid, invalid, invalid) */ v FROM meters");
  ASSERT_NE(query, nullptr);
  const SSelectStmt* pSelect = (const SSelectStmt*)query->pRoot;
  ASSERT_NE(nullptr, pSelect->pHint);
  ASSERT_EQ(1, LIST_LENGTH(pSelect->pHint));
  const SHintNode* pHintNode = (const SHintNode*)nodesListGetNode(pSelect->pHint, 0);
  ASSERT_EQ(HINT_PARA_CONTROL, pHintNode->option);
  const SParaControlHint* pHint = (const SParaControlHint*)pHintNode->value;
  ASSERT_NE(nullptr, pHint);
  EXPECT_TRUE(pHint->specified);
  EXPECT_FALSE(pHint->enabled);
  EXPECT_FALSE(pHint->forceDownstreamSameNode);
  EXPECT_EQ(nullptr, pHint->pOperatorRules);
}

TEST_F(ParserInitialCTest, createVSubTableBatchSyntaxError) {
  runParseOnly("CREATE VTABLE v1 USING vst TAGS (1), v2 USING vst TAGS (2)", TSDB_CODE_PAR_SYNTAX_ERROR);
  runParseOnly("CREATE VTABLE v1 (ts TIMESTAMP) v2 (ts TIMESTAMP)", TSDB_CODE_PAR_SYNTAX_ERROR);
  runParseOnly("CREATE VTABLE v1 (ts TIMESTAMP) v2 USING vst TAGS (2)", TSDB_CODE_PAR_SYNTAX_ERROR);
  // `v2 (ts TIMESTAMP` is the start of another subtable clause whose column
  // list is unclosed, so the parser reports an incomplete statement rather
  // than a syntax error. `v2 (ts TIMESTAMP) USING vst TAGS (2)` completes it.
  runParseOnly("CREATE VTABLE v1 USING vst TAGS (1) v2 (ts TIMESTAMP)", TSDB_CODE_PAR_INCOMPLETE_SQL);
  // Include standalone-table tags so mixed batch syntax is rejected before EOF.
  runParseOnly("CREATE VTABLE v1 USING vst TAGS (1) v2 (ts TIMESTAMP) TAGS (location INT)",
               TSDB_CODE_PAR_SYNTAX_ERROR);
}

TEST_F(ParserInitialCTest, xnodeTaskParserPresence) {
  login("root");

  ENodeType expectedType = QUERY_NODE_CREATE_XNODE_TASK_STMT;
  bool        hasExpectedParser = false;
  std::string expectedParser;
  auto checkParser = [&](const CowStr& parser) {
    if (!hasExpectedParser) {
      ASSERT_EQ(parser.ptr, nullptr);
    } else {
      ASSERT_NE(parser.ptr, nullptr);
      ASSERT_EQ(parser.len, expectedParser.size());
      ASSERT_EQ(std::string(parser.ptr, parser.len), expectedParser);
    }
  };

  setCheckDdlFunc([&](const SQuery* pQuery, ParserStage stage) {
    ASSERT_EQ(nodeType(pQuery->pRoot), expectedType);
    if (QUERY_NODE_CREATE_XNODE_TASK_STMT == expectedType) {
      ASSERT_EQ(pQuery->pCmdMsg->msgType, TDMT_MND_CREATE_XNODE_TASK);
      SMCreateXnodeTaskReq req = {0};
      ASSERT_EQ(tDeserializeSMCreateXnodeTaskReq(pQuery->pCmdMsg->pMsg, pQuery->pCmdMsg->msgLen, &req),
                TSDB_CODE_SUCCESS);
      checkParser(req.options.parser);
      tFreeSMCreateXnodeTaskReq(&req);
    } else {
      ASSERT_EQ(pQuery->pCmdMsg->msgType, TDMT_MND_UPDATE_XNODE_TASK);
      SMUpdateXnodeTaskReq req = {0};
      ASSERT_EQ(tDeserializeSMUpdateXnodeTaskReq(pQuery->pCmdMsg->pMsg, pQuery->pCmdMsg->msgLen, &req),
                TSDB_CODE_SUCCESS);
      checkParser(req.parser);
      tFreeSMUpdateXnodeTaskReq(&req);
    }
  });

  run("CREATE XNODE TASK 'task' FROM 'f1' TO 't1' WITH status 'created'");

  hasExpectedParser = true;
  expectedParser = "";
  run("CREATE XNODE TASK 'task' FROM 'f1' TO 't1' WITH parser ''");

  expectedParser = "json";
  run("CREATE XNODE TASK 'task' FROM 'f1' TO 't1' WITH parser 'json'");

  expectedParser = R"({"parser":{"value":"{\"x\":\"y\"}"}})";
  run(R"(CREATE XNODE TASK 'task' FROM 'f1' TO 't1' WITH parser '{\"parser\":{\"value\":\"{\\\"x\\\":\\\"y\\\"}\"}}')");

  expectedType = QUERY_NODE_UPDATE_XNODE_TASK_STMT;

  hasExpectedParser = false;
  run("ALTER XNODE TASK 'task' WITH status 'running'");

  hasExpectedParser = true;
  expectedParser = "";
  run("ALTER XNODE TASK 'task' WITH parser ''");

  expectedParser = "json";
  run("ALTER XNODE TASK 'task' WITH parser 'json'");

  expectedParser = R"({"parser":{"value":"{\"x\":\"y\"}"}})";
  run(R"(ALTER XNODE TASK 'task' WITH parser '{\"parser\":{\"value\":\"{\\\"x\\\":\\\"y\\\"}\"}}')");
}

TEST_F(ParserInitialCTest, xnodeTaskParserBinaryLength) {
  SAstCreateContext context = {0};
  char              parserKey[] = "parser";
  char              parserLiteral[] = {'\'', 'a', 'b', '\0', 'c', 'd', '\''};
  SToken            key = {0};
  key.n = 6;
  key.type = TK_NK_ID;
  key.z = parserKey;
  SToken value = {0};
  value.n = sizeof(parserLiteral);
  value.type = TK_NK_STRING;
  value.z = parserLiteral;

  SNode* options = createDefaultXnodeTaskOptions(&context);
  ASSERT_NE(options, nullptr);
  options = setXnodeTaskOption(&context, options, &key, &value);
  ASSERT_NE(options, nullptr);

  const auto* xnodeOptions = reinterpret_cast<const SXnodeTaskOptions*>(options);
  ASSERT_NE(xnodeOptions->parser, nullptr);
  ASSERT_EQ(xnodeOptions->parserLen, 5);
  ASSERT_EQ(std::string(xnodeOptions->parser, xnodeOptions->parserLen), std::string("ab\0cd", 5));

  nodesDestroyNode(options);
}

/*
 * COMPACT DATABASE db_name [START WITH start_time] [END WITH END_time]
 */
TEST_F(ParserInitialCTest, compact) {
#ifndef TD_ENTERPRISE
  run("COMPACT DATABASE test", TSDB_CODE_OSS_NOT_SUPPORT);
  run("COMPACT DATABASE test START WITH '2023-03-07 14:01:23' END WITH '2023-03-08 14:01:23'",
      TSDB_CODE_OSS_NOT_SUPPORT);
  run("COMPACT DATABASE testus START WITH TIMESTAMP '2023-01-07 14:01:23'", TSDB_CODE_OSS_NOT_SUPPORT);
  run("COMPACT DATABASE testus END WITH 1675749683000000000", TSDB_CODE_OSS_NOT_SUPPORT);
#else
  SCompactDbReq expect = {0};

  auto setCompactDbReq = [&](const char* pDb, int64_t start = INT64_MIN, int64_t end = INT64_MAX) {
    snprintf(expect.db, sizeof(expect.db), "0.%s", pDb);
    expect.timeRange.skey = start;
    expect.timeRange.ekey = end;
  };

  setCheckDdlFunc([&](const SQuery* pQuery, ParserStage stage) {
    ASSERT_EQ(nodeType(pQuery->pRoot), QUERY_NODE_COMPACT_DATABASE_STMT);
    ASSERT_EQ(pQuery->pCmdMsg->msgType, TDMT_MND_COMPACT_DB);
    SCompactDbReq req = {0};
    ASSERT_EQ(tDeserializeSCompactDbReq(pQuery->pCmdMsg->pMsg, pQuery->pCmdMsg->msgLen, &req), TSDB_CODE_SUCCESS);
    ASSERT_EQ(std::string(req.db), std::string(expect.db));
    ASSERT_EQ(req.timeRange.skey, expect.timeRange.skey);
    ASSERT_EQ(req.timeRange.ekey, expect.timeRange.ekey);
    tFreeSCompactDbReq(&req);
  });

  setCompactDbReq("test");
  run("COMPACT DATABASE test");

  setCompactDbReq("test", 1678168883000, 1678255283000);
  run("COMPACT DATABASE test START WITH '2023-03-07 14:01:23' END WITH '2023-03-08 14:01:23'");

  setCompactDbReq("testus", 1673071283000000000);
  run("COMPACT DATABASE testus START WITH TIMESTAMP '2023-01-07 14:01:23'");

  setCompactDbReq("testus", INT64_MIN, 1675749683000000000);
  run("COMPACT DATABASE testus END WITH 1675749683000000000");
#endif
}

/*
 * CREATE ACCOUNT account_name PASS value [create_account_options]
 *
 * create_account_options:
 *     create_account_option ...
 *
 * create_account_option: {
 *     PPS value
 *   | TSERIES value
 *   | STORAGE value
 *   | STREAMS value
 *   | QTIME value
 *   | DBS value
 *   | USERS value
 *   | CONNS value
 *   | STATE value
 * }
 */
TEST_F(ParserInitialCTest, createAccount) {
  useDb("root", "test");

  run("CREATE ACCOUNT ac_wxy PASS '123456'", TSDB_CODE_PAR_EXPRIE_STATEMENT, PARSER_STAGE_PARSE);
}

/*
 * CREATE BNODE ON DNODE dnode_id
 * the server does not support it temporarily
 */

/*
 * CREATE DATABASE [IF NOT EXISTS] db_name [database_options]
 *
 * database_options:
 *     database_option ...
 *
 * database_option: {
 *     BUFFER value
 *   | CACHEMODEL {'none' | 'last_row' | 'last_value' | 'both'}
 *   | CACHESIZE value
 *   | COMP {0 | 1 | 2}
 *   | DURATION value
 *   | WAL_FSYNC_PERIOD value
 *   | MAXROWS value
 *   | MINROWS value
 *   | KEEP value
 *   | PAGES value
 *   | PAGESIZE  value
 *   | PRECISION {'ms' | 'us' | 'ns'}
 *   | REPLICA value
 *   | RETENTIONS ingestion_duration:keep_duration ...
 *   | STRICT {'off' | 'on'}  // not support
 *   | WAL_LEVEL value
 *   | VGROUPS value
 *   | SINGLE_STABLE {0 | 1}
 *   | WAL_RETENTION_PERIOD value
 *   | WAL_ROLL_PERIOD value
 *   | WAL_RETENTION_SIZE value
 *   | WAL_SEGMENT_SIZE value
 * }
 */
TEST_F(ParserInitialCTest, createDatabase) {
  useDb("root", "test");

  SCreateDbReq expect = {0};

  auto clearCreateDbReq = [&]() {
    tFreeSCreateDbReq(&expect);
    memset(&expect, 0, sizeof(SCreateDbReq));
  };

  auto setCreateDbReq = [&](const char* pDbname, int8_t igExists = 0) {
    int32_t len = snprintf(expect.db, sizeof(expect.db), "0.%s", pDbname);
    expect.db[len] = '\0';
    expect.ignoreExist = igExists;
    expect.buffer = TSDB_DEFAULT_BUFFER_PER_VNODE;
    expect.cacheLast = TSDB_DEFAULT_CACHE_MODEL;
    expect.cacheLastSize = TSDB_DEFAULT_CACHE_SIZE;
    expect.compression = TSDB_DEFAULT_COMP_LEVEL;
    expect.daysPerFile = TSDB_DEFAULT_DAYS_PER_FILE;
    expect.walFsyncPeriod = TSDB_DEFAULT_FSYNC_PERIOD;
    expect.maxRows = TSDB_DEFAULT_MAXROWS_FBLOCK;
    expect.minRows = TSDB_DEFAULT_MINROWS_FBLOCK;
    expect.daysToKeep0 = TSDB_DEFAULT_KEEP;
    expect.daysToKeep1 = TSDB_DEFAULT_KEEP;
    expect.daysToKeep2 = TSDB_DEFAULT_KEEP;
    expect.pages = TSDB_DEFAULT_PAGES_PER_VNODE;
    expect.pageSize = TSDB_DEFAULT_PAGESIZE_PER_VNODE;
    expect.precision = TSDB_DEFAULT_PRECISION;
    expect.replications = TSDB_DEFAULT_DB_REPLICA;
    expect.strict = TSDB_DEFAULT_DB_STRICT;
    expect.walLevel = TSDB_DEFAULT_WAL_LEVEL;
    expect.numOfVgroups = TSDB_DEFAULT_VN_PER_DB;
    expect.numOfStables = TSDB_DEFAULT_DB_SINGLE_STABLE;
    expect.schemaless = TSDB_DEFAULT_DB_SCHEMALESS;
    expect.walRetentionPeriod = TSDB_REP_DEF_DB_WAL_RET_PERIOD;
    expect.walRetentionSize = TSDB_REP_DEF_DB_WAL_RET_SIZE;
    expect.walRollPeriod = TSDB_REP_DEF_DB_WAL_ROLL_PERIOD;
    expect.walSegmentSize = TSDB_DEFAULT_DB_WAL_SEGMENT_SIZE;
    expect.sstTrigger = TSDB_DEFAULT_SST_TRIGGER;
    expect.hashPrefix = TSDB_DEFAULT_HASH_PREFIX;
    expect.hashSuffix = TSDB_DEFAULT_HASH_SUFFIX;
    expect.tsdbPageSize = TSDB_DEFAULT_TSDB_PAGESIZE;
  };

  auto setDbBuffer = [&](int32_t buffer) { expect.buffer = buffer; };
  auto setDbCachelast = [&](int8_t cachelast) { expect.cacheLast = cachelast; };
  auto setDbCachelastSize = [&](int8_t cachelastSize) { expect.cacheLastSize = cachelastSize; };
  auto setDbCompression = [&](int8_t compressionLevel) { expect.compression = compressionLevel; };
  auto setDbDays = [&](int32_t daysPerFile) { expect.daysPerFile = daysPerFile; };
  auto setDbFsync = [&](int32_t fsyncPeriod) { expect.walFsyncPeriod = fsyncPeriod; };
  auto setDbMaxRows = [&](int32_t maxRowsPerBlock) { expect.maxRows = maxRowsPerBlock; };
  auto setDbMinRows = [&](int32_t minRowsPerBlock) { expect.minRows = minRowsPerBlock; };
  auto setDbKeep = [&](int32_t keep0, int32_t keep1 = 0, int32_t keep2 = 0) {
    expect.daysToKeep0 = keep0;
    expect.daysToKeep1 = 0 == keep1 ? expect.daysToKeep0 : keep1;
    expect.daysToKeep2 = 0 == keep2 ? expect.daysToKeep1 : keep2;
  };
  auto setDbPages = [&](int32_t pages) { expect.pages = pages; };
  auto setDbPageSize = [&](int32_t pagesize) { expect.pageSize = pagesize; };
  auto setDbPrecision = [&](int8_t precision) { expect.precision = precision; };
  auto setDbReplica = [&](int8_t replica) { expect.replications = replica; };
  auto setDbStricta = [&](int8_t strict) { expect.strict = strict; };
  auto setDbWalLevel = [&](int8_t walLevel) { expect.walLevel = walLevel; };
  auto setDbVgroups = [&](int32_t numOfVgroups) { expect.numOfVgroups = numOfVgroups; };
  auto setDbSingleStable = [&](int8_t singleStable) { expect.numOfStables = singleStable; };
  auto addDbRetention = [&](int64_t freq, int64_t keep, int8_t freqUnit, int8_t keepUnit) {
    SRetention retention = {0};
    retention.freq = freq;
    retention.keep = keep;
    retention.freqUnit = freqUnit;
    retention.keepUnit = keepUnit;
    if (NULL == expect.pRetensions) {
      expect.pRetensions = taosArrayInit(TARRAY_MIN_SIZE, sizeof(SRetention));
      ASSERT_TRUE(expect.pRetensions);
    }
    ASSERT_TRUE(taosArrayPush(expect.pRetensions, &retention) != nullptr);
    ++expect.numOfRetensions;
  };
  auto setDbSchemaless = [&](int8_t schemaless) { expect.schemaless = schemaless; };
  auto setDbWalRetentionPeriod = [&](int32_t walRetentionPeriod) { expect.walRetentionPeriod = walRetentionPeriod; };
  auto setDbWalRetentionSize = [&](int32_t walRetentionSize) { expect.walRetentionSize = walRetentionSize; };
  auto setDbWalRollPeriod = [&](int32_t walRollPeriod) { expect.walRollPeriod = walRollPeriod; };
  auto setDbWalSegmentSize = [&](int32_t walSegmentSize) { expect.walSegmentSize = walSegmentSize; };
  auto setDbSstTrigger = [&](int32_t sstTrigger) { expect.sstTrigger = sstTrigger; };
  auto setDbHashPrefix = [&](int32_t hashPrefix) { expect.hashPrefix = hashPrefix; };
  auto setDbHashSuffix = [&](int32_t hashSuffix) { expect.hashSuffix = hashSuffix; };
  auto setDbTsdbPageSize = [&](int32_t tsdbPageSize) { expect.tsdbPageSize = tsdbPageSize; };

  setCheckDdlFunc([&](const SQuery* pQuery, ParserStage stage) {
    ASSERT_EQ(nodeType(pQuery->pRoot), QUERY_NODE_CREATE_DATABASE_STMT);
    ASSERT_EQ(pQuery->pCmdMsg->msgType, TDMT_MND_CREATE_DB);
    SCreateDbReq req = {0};
    ASSERT_TRUE(TSDB_CODE_SUCCESS == tDeserializeSCreateDbReq(pQuery->pCmdMsg->pMsg, pQuery->pCmdMsg->msgLen, &req));

    ASSERT_EQ(std::string(req.db), std::string(expect.db));
    ASSERT_EQ(req.numOfVgroups, expect.numOfVgroups);
    ASSERT_EQ(req.numOfStables, expect.numOfStables);
    ASSERT_EQ(req.buffer, expect.buffer);
    ASSERT_EQ(req.pageSize, expect.pageSize);
    ASSERT_EQ(req.pages, expect.pages);
    ASSERT_EQ(req.daysPerFile, expect.daysPerFile);
    ASSERT_EQ(req.daysToKeep0, expect.daysToKeep0);
    ASSERT_EQ(req.daysToKeep1, expect.daysToKeep1);
    ASSERT_EQ(req.daysToKeep2, expect.daysToKeep2);
    ASSERT_EQ(req.minRows, expect.minRows);
    ASSERT_EQ(req.maxRows, expect.maxRows);
    ASSERT_EQ(req.walFsyncPeriod, expect.walFsyncPeriod);
    ASSERT_EQ(req.walLevel, expect.walLevel);
    ASSERT_EQ(req.precision, expect.precision);
    ASSERT_EQ(req.compression, expect.compression);
    ASSERT_EQ(req.replications, expect.replications);
    ASSERT_EQ(req.strict, expect.strict);
    ASSERT_EQ(req.cacheLast, expect.cacheLast);
    ASSERT_EQ(req.cacheLastSize, expect.cacheLastSize);
    ASSERT_EQ(req.walRetentionPeriod, expect.walRetentionPeriod);
    ASSERT_EQ(req.walRetentionSize, expect.walRetentionSize);
    ASSERT_EQ(req.walRollPeriod, expect.walRollPeriod);
    ASSERT_EQ(req.walSegmentSize, expect.walSegmentSize);
    ASSERT_EQ(req.sstTrigger, expect.sstTrigger);
    ASSERT_EQ(req.hashPrefix, expect.hashPrefix);
    ASSERT_EQ(req.hashSuffix, expect.hashSuffix);
    ASSERT_EQ(req.tsdbPageSize, expect.tsdbPageSize);
    ASSERT_EQ(req.ignoreExist, expect.ignoreExist);
    ASSERT_EQ(req.numOfRetensions, expect.numOfRetensions);
    if (expect.numOfRetensions > 0) {
      ASSERT_EQ(taosArrayGetSize(req.pRetensions), expect.numOfRetensions);
      ASSERT_EQ(taosArrayGetSize(req.pRetensions), taosArrayGetSize(expect.pRetensions));
      for (int32_t i = 0; i < expect.numOfRetensions; ++i) {
        SRetention* pReten = (SRetention*)taosArrayGet(req.pRetensions, i);
        SRetention* pExpectReten = (SRetention*)taosArrayGet(expect.pRetensions, i);
        if (i == 0) {
          ASSERT_EQ(pReten->freq, 0);
        } else {
          ASSERT_EQ(pReten->freq, pExpectReten->freq);
        }
        ASSERT_EQ(pReten->keep, pExpectReten->keep);
        ASSERT_EQ(pReten->freqUnit, pExpectReten->freqUnit);
        ASSERT_EQ(pReten->keepUnit, pExpectReten->keepUnit);
      }
    }
    tFreeSCreateDbReq(&req);
  });

  setCreateDbReq("wxy_db");
  run("CREATE DATABASE wxy_db");
  clearCreateDbReq();

  setCreateDbReq("wxy_db", 1);
  setDbBuffer(64);
  setDbCachelast(2);
  setDbCachelastSize(20);
  setDbCompression(1);
  setDbDays(100 * 1440);
  setDbFsync(100);
  setDbMaxRows(1000);
  setDbMinRows(100);
  setDbKeep(1440 * 1440);
  setDbPages(96);
  setDbPageSize(8);
  setDbPrecision(TSDB_TIME_PRECISION_NANO);
  setDbReplica(3);
  addDbRetention(15 * MILLISECOND_PER_SECOND, 7 * MILLISECOND_PER_DAY, TIME_UNIT_SECOND, TIME_UNIT_DAY);
  addDbRetention(1 * MILLISECOND_PER_MINUTE, 21 * MILLISECOND_PER_DAY, TIME_UNIT_MINUTE, TIME_UNIT_DAY);
  addDbRetention(15 * MILLISECOND_PER_MINUTE, 500 * MILLISECOND_PER_DAY, TIME_UNIT_MINUTE, TIME_UNIT_DAY);
  // setDbStricta(1);
  setDbWalLevel(2);
  setDbVgroups(100);
  setDbSingleStable(1);
  setDbSchemaless(1);
  setDbWalRetentionPeriod(-1);
  setDbWalRetentionSize(-1);
  setDbWalRollPeriod(10);
  setDbWalSegmentSize(20);
  setDbSstTrigger(1);
  setDbHashPrefix(3);
  setDbHashSuffix(4);
  setDbTsdbPageSize(32);
#ifndef _STORAGE
  run("CREATE DATABASE IF NOT EXISTS wxy_db "
      "BUFFER 64 "
      "CACHEMODEL 'last_value' "
      "CACHESIZE 20 "
      "COMP 1 "
      "DURATION 100 "
      "WAL_FSYNC_PERIOD 100 "
      "MAXROWS 1000 "
      "MINROWS 100 "
      "KEEP 1440 "
      "PAGES 96 "
      "PAGESIZE 8 "
      "PRECISION 'ns' "
      "REPLICA 3 "
      "RETENTIONS -:7d,1m:21d,15m:500d "
      //      "STRICT 'on' "
      "WAL_LEVEL 2 "
      "VGROUPS 100 "
      "SINGLE_STABLE 1 "
      "SCHEMALESS 1 "
      "WAL_RETENTION_PERIOD -1 "
      "WAL_RETENTION_SIZE -1 "
      "WAL_ROLL_PERIOD 10 "
      "WAL_SEGMENT_SIZE 20 "
      "STT_TRIGGER 1 "
      "TABLE_PREFIX 3 "
      "TABLE_SUFFIX 4 "
      "TSDB_PAGESIZE 32");
#else
  run("CREATE DATABASE IF NOT EXISTS wxy_db "
      "BUFFER 64 "
      "CACHEMODEL 'last_value' "
      "CACHESIZE 20 "
      "COMP 1 "
      "DURATION 100 "
      "WAL_FSYNC_PERIOD 100 "
      "MAXROWS 1000 "
      "MINROWS 100 "
      "KEEP 1440 "
      "PAGES 96 "
      "PAGESIZE 8 "
      "PRECISION 'ns' "
      "REPLICA 3 "
      "RETENTIONS -:7d,1m:21d,15m:500d "
      //      "STRICT 'on' "
      "WAL_LEVEL 2 "
      "VGROUPS 100 "
      "SINGLE_STABLE 1 "
      "SCHEMALESS 1 "
      "WAL_RETENTION_PERIOD -1 "
      "WAL_RETENTION_SIZE -1 "
      "WAL_ROLL_PERIOD 10 "
      "WAL_SEGMENT_SIZE 20 "
      "STT_TRIGGER 1 "
      "TABLE_PREFIX 3 "
      "TABLE_SUFFIX 4 "
      "TSDB_PAGESIZE 32");

#endif
  clearCreateDbReq();

  setCreateDbReq("wxy_db", 1);
  setDbDays(100);
  setDbKeep(1440, 300 * 60, 400 * 1440);
  run("CREATE DATABASE IF NOT EXISTS wxy_db "
      "DURATION 100m "
      "KEEP 1440m,300h,400d ");
  clearCreateDbReq();

  setCreateDbReq("wxy_db", 1);
  setDbReplica(3);
  setDbWalRetentionPeriod(TSDB_REPS_DEF_DB_WAL_RET_PERIOD);
  setDbWalRetentionSize(TSDB_REPS_DEF_DB_WAL_RET_SIZE);
  setDbWalRollPeriod(TSDB_REPS_DEF_DB_WAL_ROLL_PERIOD);
  run("CREATE DATABASE IF NOT EXISTS wxy_db REPLICA 3");
  clearCreateDbReq();
}

TEST_F(ParserInitialCTest, createDatabaseSemanticCheck) {
  useDb("root", "test");

  run("create database db2 retentions -:1d,0s:1d", TSDB_CODE_PAR_INVALID_DB_OPTION);
  run("create database db2 retentions -:0d", TSDB_CODE_PAR_INVALID_DB_OPTION);
  run("create database db2 retentions -:1d,1w:1d", TSDB_CODE_PAR_INVALID_DB_OPTION);
  run("create database db2 retentions -:1n,1w:1d", TSDB_CODE_PAR_INVALID_DB_OPTION);
  run("create database db2 retentions -:7d,15m:21d,10m:500d", TSDB_CODE_PAR_INVALID_DB_OPTION);
  run("create database db2 retentions -:7d,5m:21d,10m:10d", TSDB_CODE_PAR_INVALID_DB_OPTION);
}

/*
 * CREATE DNODE {dnode_endpoint | dnode_host_name PORT port_val}
 */
TEST_F(ParserInitialCTest, createDnode) {
  useDb("root", "test");

  SCreateDnodeReq expect = {0};

  auto clearCreateDnodeReq = [&]() { memset(&expect, 0, sizeof(SCreateDnodeReq)); };

  auto setCreateDnodeReq = [&](const char* pFqdn, int32_t port = tsServerPort) {
    strcpy(expect.fqdn, pFqdn);
    expect.port = port;
  };

  setCheckDdlFunc([&](const SQuery* pQuery, ParserStage stage) {
    ASSERT_EQ(nodeType(pQuery->pRoot), QUERY_NODE_CREATE_DNODE_STMT);
    SCreateDnodeReq req = {0};
    ASSERT_TRUE(TSDB_CODE_SUCCESS == tDeserializeSCreateDnodeReq(pQuery->pCmdMsg->pMsg, pQuery->pCmdMsg->msgLen, &req));

    ASSERT_EQ(std::string(req.fqdn), std::string(expect.fqdn));
    ASSERT_EQ(req.port, expect.port);
    tFreeSCreateDnodeReq(&req);
  });

  setCreateDnodeReq("abc1", 7030);
  run("CREATE DNODE 'abc1' PORT 7030");
  clearCreateDnodeReq();

  setCreateDnodeReq("1.1.1.1", 8030);
  run("CREATE DNODE 1.1.1.1 PORT 8030");
  clearCreateDnodeReq();

  setCreateDnodeReq("host1", 9030);
  run("CREATE DNODE host1 PORT 9030");
  clearCreateDnodeReq();

  setCreateDnodeReq("abc2", 7040);
  run("CREATE DNODE 'abc2:7040'");
  clearCreateDnodeReq();

  setCreateDnodeReq("1.1.1.2");
  run("CREATE DNODE 1.1.1.2");
  clearCreateDnodeReq();

  setCreateDnodeReq("host2");
  run("CREATE DNODE host2");
  clearCreateDnodeReq();
}

/*
 * CREATE [OR REPLACE] [AGGREGATE] FUNCTION [IF NOT EXISTS] func_name
 *   AS library_path OUTPUTTYPE type_name [BUFSIZE value] [LANGUAGE value]
 */
TEST_F(ParserInitialCTest, createFunction) {
  useDb("root", "test");

  SCreateFuncReq expect = {0};

  auto setCreateFuncReq = [&](const char* pUdfName, int8_t outputType, int32_t outputBytes = 0,
                              int8_t funcType = TSDB_FUNC_TYPE_SCALAR, int8_t igExists = 0, int32_t bufSize = 0,
                              int8_t language = TSDB_FUNC_SCRIPT_BIN_LIB, int8_t orReplace = 0) {
    memset(&expect, 0, sizeof(SCreateFuncReq));
    strcpy(expect.name, pUdfName);
    expect.orReplace = orReplace;
    expect.igExists = igExists;
    expect.funcType = funcType;
    expect.scriptType = language;
    expect.outputType = outputType;
    expect.outputLen = outputBytes > 0 ? outputBytes : tDataTypes[outputType].bytes;
    expect.bufSize = bufSize;
  };

  setCheckDdlFunc([&](const SQuery* pQuery, ParserStage stage) {
    ASSERT_EQ(nodeType(pQuery->pRoot), QUERY_NODE_CREATE_FUNCTION_STMT);
    SCreateFuncReq req = {0};
    ASSERT_TRUE(TSDB_CODE_SUCCESS == tDeserializeSCreateFuncReq(pQuery->pCmdMsg->pMsg, pQuery->pCmdMsg->msgLen, &req));

    ASSERT_EQ(std::string(req.name), std::string(expect.name));
    ASSERT_EQ(req.orReplace, expect.orReplace);
    ASSERT_EQ(req.igExists, expect.igExists);
    ASSERT_EQ(req.funcType, expect.funcType);
    ASSERT_EQ(req.scriptType, expect.scriptType);
    ASSERT_EQ(req.outputType, expect.outputType);
    ASSERT_EQ(req.outputLen, expect.outputLen);
    ASSERT_EQ(req.bufSize, expect.bufSize);

    tFreeSCreateFuncReq(&req);
  });

  // validateUdfLibraryPath (added for CVE-2023-38502) requires:
  //   - binary UDFs: platform-native extension + library magic header
  //   - python UDFs: no strict enforcement, any file works
  struct udfFile {
    udfFile(const std::string& filename, bool nativeLib) : path_(filename) {
      std::ofstream file(filename, std::ios::binary);
      if (nativeLib) {
#ifdef WINDOWS
        // Minimal PE header magic: 'M' 'Z'
        const unsigned char peMagic[16] = {'M', 'Z', 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0};
        file.write(reinterpret_cast<const char*>(peMagic), sizeof(peMagic));
#else
        // Minimal ELF magic: 0x7f 'E' 'L' 'F' + 12 padding bytes
        const unsigned char elfMagic[16] = {0x7f, 'E', 'L', 'F', 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0};
        file.write(reinterpret_cast<const char*>(elfMagic), sizeof(elfMagic));
#endif
      } else {
        file << "# python udf\n";
      }
      file.close();
    }
    ~udfFile() { TD_ALWAYS_ASSERT(0 == remove(path_.c_str())); }
    std::string path_;
  }
#ifdef WINDOWS
      udfLib("udf.dll", true),
#else
      udfLib("udf.so", true),
#endif
      udfPy("udf.py", false);

  setCreateFuncReq("udf1", TSDB_DATA_TYPE_INT);
#ifdef WINDOWS
  run("CREATE FUNCTION udf1 AS 'udf.dll' OUTPUTTYPE INT");
#else
  run("CREATE FUNCTION udf1 AS 'udf.so' OUTPUTTYPE INT");
#endif

  setCreateFuncReq("udf2", TSDB_DATA_TYPE_DOUBLE, 0, TSDB_FUNC_TYPE_AGGREGATE, 1, 8, TSDB_FUNC_SCRIPT_PYTHON, 1);
  run("CREATE OR REPLACE AGGREGATE FUNCTION IF NOT EXISTS udf2 AS 'udf.py' OUTPUTTYPE DOUBLE BUFSIZE 8 LANGUAGE 'python'");
}

/*
 * CREATE [ OR REPLACE ] VIEW name [ ( column_name [, ...] ) ] AS query
 *
 */
TEST_F(ParserInitialCTest, createView) {
  useDb("root", "test");
}

/*
 * CREATE MNODE ON DNODE dnode_id
 */
TEST_F(ParserInitialCTest, createMnode) {
  useDb("root", "test");

  SMCreateMnodeReq expect = {0};

  auto setCreateMnodeReq = [&](int32_t dnodeId) { expect.dnodeId = dnodeId; };

  setCheckDdlFunc([&](const SQuery* pQuery, ParserStage stage) {
    ASSERT_EQ(nodeType(pQuery->pRoot), QUERY_NODE_CREATE_MNODE_STMT);
    SMCreateMnodeReq req = {0};
    ASSERT_TRUE(TSDB_CODE_SUCCESS ==
                tDeserializeSCreateDropMQSNodeReq(pQuery->pCmdMsg->pMsg, pQuery->pCmdMsg->msgLen, &req));

    ASSERT_EQ(req.dnodeId, expect.dnodeId);
    tFreeSMCreateQnodeReq(&req);
  });

  setCreateMnodeReq(1);
  run("CREATE MNODE ON DNODE 1");
}

/*
 * CREATE QNODE ON DNODE dnode_id
 */
TEST_F(ParserInitialCTest, createQnode) {
  useDb("root", "test");

  SMCreateQnodeReq expect = {0};

  auto setCreateQnodeReq = [&](int32_t dnodeId) { expect.dnodeId = dnodeId; };

  setCheckDdlFunc([&](const SQuery* pQuery, ParserStage stage) {
    ASSERT_EQ(nodeType(pQuery->pRoot), QUERY_NODE_CREATE_QNODE_STMT);
    SMCreateQnodeReq req = {0};
    ASSERT_TRUE(TSDB_CODE_SUCCESS ==
                tDeserializeSCreateDropMQSNodeReq(pQuery->pCmdMsg->pMsg, pQuery->pCmdMsg->msgLen, &req));

    ASSERT_EQ(req.dnodeId, expect.dnodeId);
    tFreeSMCreateQnodeReq(&req);
  });

  setCreateQnodeReq(1);
  run("CREATE QNODE ON DNODE 1");
}

/*
 * CREATE SMA INDEX index_name ON tb_name index_option
 *
 * index_option:
 *     FUNCTION(functions) INTERVAL(interval_val [, interval_offset]) [SLIDING(sliding_val)]
 *         [WATERMARK(watermark_val)] [MAX_DELAY(max_delay_val)]
 *
 * functions:
 *     function [, function] ...
 */
//TEST_F(ParserInitialCTest, createSmaIndex) {
//  useDb("root", "test");
//
//  SMCreateSmaReq expect = {0};
//
//  auto setCreateSmacReq = [&](const char* pIndexName, const char* pStbName, int64_t interval, int8_t intervalUnit,
//                              int64_t offset = 0, int64_t sliding = -1, int8_t slidingUnit = -1, int8_t igExists = 0) {
//    memset(&expect, 0, sizeof(SMCreateSmaReq));
//    strcpy(expect.name, pIndexName);
//    strcpy(expect.stb, pStbName);
//    expect.igExists = igExists;
//    expect.intervalUnit = intervalUnit;
//    expect.slidingUnit = slidingUnit < 0 ? intervalUnit : slidingUnit;
//    expect.timezone = 0;
//    expect.dstVgId = 1;
//    expect.interval = interval;
//    expect.offset = offset;
//    expect.sliding = sliding < 0 ? interval : sliding;
//    expect.maxDelay = -1;
//    expect.watermark = TSDB_DEFAULT_ROLLUP_WATERMARK;
//    expect.deleteMark = TSDB_DEFAULT_ROLLUP_DELETE_MARK;
//  };
//
//  auto setOptionsForCreateSmacReq = [&](int64_t maxDelay, int64_t watermark, int64_t deleteMark) {
//    expect.maxDelay = maxDelay;
//    expect.watermark = watermark;
//    expect.deleteMark = deleteMark;
//  };
//
//  setCheckDdlFunc([&](const SQuery* pQuery, ParserStage stage) {
//    ASSERT_EQ(nodeType(pQuery->pRoot), QUERY_NODE_CREATE_INDEX_STMT);
//    SMCreateSmaReq req = {0};
//    ASSERT_TRUE(pQuery->pPrevRoot);
//    ASSERT_EQ(QUERY_NODE_SELECT_STMT, nodeType(pQuery->pPrevRoot));
//
//    SCreateIndexStmt* pStmt = (SCreateIndexStmt*)pQuery->pRoot;
//    SCmdMsgInfo*      pCmdMsg = (SCmdMsgInfo*)taosMemoryMalloc(sizeof(SCmdMsgInfo));
//    if (NULL == pCmdMsg) FAIL();
//    //pCmdMsg->msgType = TDMT_MND_CREATE_SMA;
//    //pCmdMsg->msgLen = tSerializeSMCreateSmaReq(NULL, 0, pStmt->pReq);
//    pCmdMsg->pMsg = taosMemoryMalloc(pCmdMsg->msgLen);
//    if (!pCmdMsg->pMsg) FAIL();
//    //ASSERT_TRUE(0 < tSerializeSMCreateSmaReq(pCmdMsg->pMsg, pCmdMsg->msgLen, pStmt->pReq));
//    ((SQuery*)pQuery)->pCmdMsg = pCmdMsg;
//    ASSERT_TRUE(TSDB_CODE_SUCCESS == tDeserializeSMCreateSmaReq(pQuery->pCmdMsg->pMsg, pQuery->pCmdMsg->msgLen, &req));
//
//    ASSERT_EQ(std::string(req.name), std::string(expect.name));
//    ASSERT_EQ(std::string(req.stb), std::string(expect.stb));
//    ASSERT_EQ(req.igExists, expect.igExists);
//    ASSERT_EQ(req.intervalUnit, expect.intervalUnit);
//    ASSERT_EQ(req.slidingUnit, expect.slidingUnit);
//    ASSERT_EQ(req.timezone, expect.timezone);
//    ASSERT_EQ(req.dstVgId, expect.dstVgId);
//    ASSERT_EQ(req.interval, expect.interval);
//    ASSERT_EQ(req.offset, expect.offset);
//    ASSERT_EQ(req.sliding, expect.sliding);
//    ASSERT_EQ(req.maxDelay, expect.maxDelay);
//    ASSERT_EQ(req.watermark, expect.watermark);
//    ASSERT_EQ(req.deleteMark, expect.deleteMark);
//    ASSERT_GT(req.exprLen, 0);
//    ASSERT_EQ(req.tagsFilterLen, 0);
//    ASSERT_GT(req.sqlLen, 0);
//    ASSERT_GT(req.astLen, 0);
//    ASSERT_NE(req.expr, nullptr);
//    ASSERT_EQ(req.tagsFilter, nullptr);
//    ASSERT_NE(req.sql, nullptr);
//    ASSERT_NE(req.ast, nullptr);
//    tFreeSMCreateSmaReq(&req);
//  });
//
//  setCreateSmacReq("0.test.index1", "0.test.t1", 10 * MILLISECOND_PER_SECOND, 's');
//  run("CREATE SMA INDEX index1 ON t1 FUNCTION(MAX(c1), MIN(c3 + 10), SUM(c4)) INTERVAL(10s)");
//
//  setCreateSmacReq("0.test.index2", "0.test.st1", 5 * MILLISECOND_PER_SECOND, 's');
//  setOptionsForCreateSmacReq(10 * MILLISECOND_PER_SECOND, 20 * MILLISECOND_PER_SECOND, 1000 * MILLISECOND_PER_SECOND);
//  run("CREATE SMA INDEX index2 ON st1 FUNCTION(MAX(c1), MIN(tag1)) INTERVAL(5s) WATERMARK 20s MAX_DELAY 10s "
//      "DELETE_MARK 1000s");
//}

TEST_F(ParserInitialCTest, createTsmaClearsTagColumnAfterStrictAppendFailure) {
#ifdef WINDOWS
  GTEST_SKIP() << "cppstub patching of nodesListMakeStrictAppend is unreliable in Windows release builds";
#endif
  useDb("root", "test");
  setAsyncFlag("-1");
  StrictAppendStubGuard stub(StrictAppendFailure::TagColumn);

  run("CREATE TSMA tsma1 ON st1 FUNCTION(AVG(c1)) INTERVAL(1m)", TSDB_CODE_OUT_OF_MEMORY, PARSER_STAGE_TRANSLATE);
}

TEST_F(ParserInitialCTest, createTsmaClearsTbnameFunctionAfterStrictAppendFailure) {
#ifdef WINDOWS
  GTEST_SKIP() << "cppstub patching of nodesListMakeStrictAppend is unreliable in Windows release builds";
#endif
  useDb("root", "test");
  setAsyncFlag("-1");
  StrictAppendStubGuard stub(StrictAppendFailure::TbnameFunction);

  run("CREATE TSMA tsma1 ON st1 FUNCTION(AVG(c1)) INTERVAL(1m)", TSDB_CODE_OUT_OF_MEMORY, PARSER_STAGE_TRANSLATE);
}

/*
 * CREATE SNODE ON DNODE dnode_id
 */
TEST_F(ParserInitialCTest, createSnode) {
  useDb("root", "test");

  SMCreateSnodeReq expect = {0};

  auto setCreateSnodeReq = [&](int32_t dnodeId) { expect.dnodeId = dnodeId; };

  setCheckDdlFunc([&](const SQuery* pQuery, ParserStage stage) {
    ASSERT_EQ(nodeType(pQuery->pRoot), QUERY_NODE_CREATE_SNODE_STMT);
    SMCreateSnodeReq req = {0};
    ASSERT_TRUE(TSDB_CODE_SUCCESS ==
                tDeserializeSCreateDropMQSNodeReq(pQuery->pCmdMsg->pMsg, pQuery->pCmdMsg->msgLen, &req));

    ASSERT_EQ(req.dnodeId, expect.dnodeId);
  });

  setCreateSnodeReq(1);
  run("CREATE SNODE ON DNODE 1");
}

/*
 * CREATE STABLE [IF NOT EXISTS] stb_name (create_definition [, create_definitionn] ...)
 *     TAGS (create_definition [, create_definition] ...) [table_options]
 *
 * create_definition:
 *     col_name column_definition
 *
 * column_definition:
 *     type_name [COMMENT 'string_value']
 */
TEST_F(ParserInitialCTest, createStable) {
  useDb("root", "test");

  SMCreateStbReq expect = {0};

  auto clearCreateStbReq = [&]() {
    tFreeSMCreateStbReq(&expect);
    memset(&expect, 0, sizeof(SMCreateStbReq));
  };

  auto setCreateStbReq =
      [&](const char* pDbName, const char* pTbName, int8_t igExists = 0, int64_t delay1 = -1, int64_t delay2 = -1,
          int64_t watermark1 = TSDB_DEFAULT_ROLLUP_WATERMARK, int64_t watermark2 = TSDB_DEFAULT_ROLLUP_WATERMARK,
          int64_t deleteMark1 = TSDB_DEFAULT_ROLLUP_DELETE_MARK, int64_t deleteMark2 = TSDB_DEFAULT_ROLLUP_DELETE_MARK,
          int32_t ttl = TSDB_DEFAULT_TABLE_TTL, const char* pComment = nullptr) {
        int32_t len = snprintf(expect.name, sizeof(expect.name), "0.%s.%s", pDbName, pTbName);
        expect.name[len] = '\0';
        expect.igExists = igExists;
        expect.delay1 = delay1;
        expect.delay2 = delay2;
        expect.watermark1 = watermark1;
        expect.watermark2 = watermark2;
        expect.deleteMark1 = deleteMark1;
        expect.deleteMark2 = deleteMark2;
        // expect.ttl = ttl;
        if (nullptr != pComment) {
          expect.pComment = taosStrdup(pComment);
          expect.commentLen = strlen(pComment);
        }
      };

  auto addFieldToCreateStbReq = [&](bool col, const char* pFieldName, uint8_t type, int32_t bytes = 0,
                                    int8_t flags = COL_SMA_ON) {
    SField field = {0};
    strcpy(field.name, pFieldName);
    field.type = type;
    field.bytes = bytes > 0 ? bytes : tDataTypes[type].bytes;
    field.flags = flags;

    if (col) {
      if (NULL == expect.pColumns) {
        expect.pColumns = taosArrayInit(TARRAY_MIN_SIZE, sizeof(SField));
      }
      ASSERT_TRUE(nullptr != taosArrayPush(expect.pColumns, &field));
      expect.numOfColumns += 1;
    } else {
      if (NULL == expect.pTags) {
        expect.pTags = taosArrayInit(TARRAY_MIN_SIZE, sizeof(SField));
      }
      ASSERT_TRUE(taosArrayPush(expect.pTags, &field) != nullptr);
      expect.numOfTags += 1;
    }
  };

  setCheckDdlFunc([&](const SQuery* pQuery, ParserStage stage) {
    ASSERT_EQ(nodeType(pQuery->pRoot), QUERY_NODE_CREATE_TABLE_STMT);
    SMCreateStbReq req = {0};
    ASSERT_TRUE(TSDB_CODE_SUCCESS == tDeserializeSMCreateStbReq(pQuery->pCmdMsg->pMsg, pQuery->pCmdMsg->msgLen, &req));

    ASSERT_EQ(std::string(req.name), std::string(expect.name));
    ASSERT_EQ(req.igExists, expect.igExists);
    ASSERT_EQ(req.delay1, expect.delay1);
    ASSERT_EQ(req.delay2, expect.delay2);
    ASSERT_EQ(req.watermark1, expect.watermark1);
    ASSERT_EQ(req.watermark2, expect.watermark2);
    ASSERT_EQ(req.ttl, expect.ttl);
    ASSERT_EQ(req.numOfColumns, expect.numOfColumns);
    ASSERT_EQ(req.numOfTags, expect.numOfTags);
    //    ASSERT_EQ(req.commentLen, expect.commentLen);
    ASSERT_EQ(req.ast1Len, expect.ast1Len);
    ASSERT_EQ(req.ast2Len, expect.ast2Len);

    if (expect.numOfColumns > 0) {
      ASSERT_EQ(taosArrayGetSize(req.pColumns), expect.numOfColumns);
      ASSERT_EQ(taosArrayGetSize(req.pColumns), taosArrayGetSize(expect.pColumns));
      for (int32_t i = 0; i < expect.numOfColumns; ++i) {
        SField* pField = (SField*)taosArrayGet(req.pColumns, i);
        SField* pExpectField = (SField*)taosArrayGet(expect.pColumns, i);
        ASSERT_EQ(std::string(pField->name), std::string(pExpectField->name));
        ASSERT_EQ(pField->type, pExpectField->type);
        ASSERT_EQ(pField->bytes, pExpectField->bytes);
        ASSERT_EQ(pField->flags, pExpectField->flags);
      }
    }
    if (expect.numOfTags > 0) {
      ASSERT_EQ(taosArrayGetSize(req.pTags), expect.numOfTags);
      ASSERT_EQ(taosArrayGetSize(req.pTags), taosArrayGetSize(expect.pTags));
      for (int32_t i = 0; i < expect.numOfTags; ++i) {
        SField* pField = (SField*)taosArrayGet(req.pTags, i);
        SField* pExpectField = (SField*)taosArrayGet(expect.pTags, i);
        ASSERT_EQ(std::string(pField->name), std::string(pExpectField->name));
        ASSERT_EQ(pField->type, pExpectField->type);
        ASSERT_EQ(pField->bytes, pExpectField->bytes);
        ASSERT_EQ(pField->flags, pExpectField->flags);
      }
    }
    if (expect.commentLen > 0) {
      ASSERT_EQ(std::string(req.pComment), std::string(expect.pComment));
    }
    if (expect.ast1Len > 0) {
      ASSERT_EQ(std::string(req.pAst1), std::string(expect.pAst1));
    }
    if (expect.ast2Len > 0) {
      ASSERT_EQ(std::string(req.pAst2), std::string(expect.pAst2));
    }
    tFreeSMCreateStbReq(&req);
  });

  setCreateStbReq("test", "t1");
  addFieldToCreateStbReq(true, "ts", TSDB_DATA_TYPE_TIMESTAMP);
  addFieldToCreateStbReq(true, "c1", TSDB_DATA_TYPE_INT);
  addFieldToCreateStbReq(false, "id", TSDB_DATA_TYPE_INT);
  run("CREATE STABLE t1(ts TIMESTAMP, c1 INT) TAGS(id INT)");
  clearCreateStbReq();

  setCreateStbReq("test", "ohlcv_1m");
  addFieldToCreateStbReq(true, "ts", TSDB_DATA_TYPE_TIMESTAMP);
  addFieldToCreateStbReq(true, "open", TSDB_DATA_TYPE_UBIGINT);
  addFieldToCreateStbReq(true, "high", TSDB_DATA_TYPE_UBIGINT);
  addFieldToCreateStbReq(true, "low", TSDB_DATA_TYPE_UBIGINT);
  addFieldToCreateStbReq(true, "close", TSDB_DATA_TYPE_UBIGINT);
  addFieldToCreateStbReq(true, "volume", TSDB_DATA_TYPE_UBIGINT);
  addFieldToCreateStbReq(false, "symbol", TSDB_DATA_TYPE_VARCHAR, 10 + VARSTR_HEADER_SIZE);
  run("CREATE STABLE ohlcv_1m(ts TIMESTAMP, open BIGINT UNSIGNED, high BIGINT UNSIGNED, low BIGINT UNSIGNED, "
      "close BIGINT UNSIGNED, volume BIGINT UNSIGNED) TAGS(symbol VARCHAR(10))");
  clearCreateStbReq();

  setCreateStbReq("rollup_db", "t1", 1, 100 * MILLISECOND_PER_SECOND, 10 * MILLISECOND_PER_MINUTE, 10,
                  1 * MILLISECOND_PER_MINUTE, 1000 * MILLISECOND_PER_SECOND, 200 * MILLISECOND_PER_MINUTE, 100,
                  "test create table");
  addFieldToCreateStbReq(true, "ts", TSDB_DATA_TYPE_TIMESTAMP, 0, 0);
  addFieldToCreateStbReq(true, "c1", TSDB_DATA_TYPE_INT);
  addFieldToCreateStbReq(true, "c2", TSDB_DATA_TYPE_UINT);
  addFieldToCreateStbReq(true, "c3", TSDB_DATA_TYPE_BIGINT);
  addFieldToCreateStbReq(true, "c4", TSDB_DATA_TYPE_UBIGINT, 0, 0);
  addFieldToCreateStbReq(true, "c5", TSDB_DATA_TYPE_FLOAT, 0, 0);
  addFieldToCreateStbReq(true, "c6", TSDB_DATA_TYPE_DOUBLE, 0, 0);
  addFieldToCreateStbReq(true, "c7", TSDB_DATA_TYPE_BINARY, 20 + VARSTR_HEADER_SIZE, 0);
  addFieldToCreateStbReq(true, "c8", TSDB_DATA_TYPE_SMALLINT, 0, 0);
  addFieldToCreateStbReq(true, "c9", TSDB_DATA_TYPE_USMALLINT, 0, 0);
  addFieldToCreateStbReq(true, "c10", TSDB_DATA_TYPE_TINYINT, 0, 0);
  addFieldToCreateStbReq(true, "c11", TSDB_DATA_TYPE_UTINYINT, 0, 0);
  addFieldToCreateStbReq(true, "c12", TSDB_DATA_TYPE_BOOL, 0, 0);
  addFieldToCreateStbReq(true, "c13", TSDB_DATA_TYPE_NCHAR, 30 * TSDB_NCHAR_SIZE + VARSTR_HEADER_SIZE, 0);
  addFieldToCreateStbReq(true, "c14", TSDB_DATA_TYPE_VARCHAR, 50 + VARSTR_HEADER_SIZE, 0);
  addFieldToCreateStbReq(false, "a1", TSDB_DATA_TYPE_TIMESTAMP);
  addFieldToCreateStbReq(false, "a2", TSDB_DATA_TYPE_INT);
  addFieldToCreateStbReq(false, "a3", TSDB_DATA_TYPE_UINT);
  addFieldToCreateStbReq(false, "a4", TSDB_DATA_TYPE_BIGINT);
  addFieldToCreateStbReq(false, "a5", TSDB_DATA_TYPE_UBIGINT);
  addFieldToCreateStbReq(false, "a6", TSDB_DATA_TYPE_FLOAT);
  addFieldToCreateStbReq(false, "a7", TSDB_DATA_TYPE_DOUBLE);
  addFieldToCreateStbReq(false, "a8", TSDB_DATA_TYPE_BINARY, 20 + VARSTR_HEADER_SIZE);
  addFieldToCreateStbReq(false, "a9", TSDB_DATA_TYPE_SMALLINT);
  addFieldToCreateStbReq(false, "a10", TSDB_DATA_TYPE_USMALLINT);
  addFieldToCreateStbReq(false, "a11", TSDB_DATA_TYPE_TINYINT);
  addFieldToCreateStbReq(false, "a12", TSDB_DATA_TYPE_UTINYINT);
  addFieldToCreateStbReq(false, "a13", TSDB_DATA_TYPE_BOOL);
  addFieldToCreateStbReq(false, "a14", TSDB_DATA_TYPE_NCHAR, 30 * TSDB_NCHAR_SIZE + VARSTR_HEADER_SIZE);
  addFieldToCreateStbReq(false, "a15", TSDB_DATA_TYPE_VARCHAR, 50 + VARSTR_HEADER_SIZE);
  run("CREATE STABLE IF NOT EXISTS rollup_db.t1("
      "ts TIMESTAMP, c1 INT, c2 INT UNSIGNED, c3 BIGINT, c4 BIGINT UNSIGNED, c5 FLOAT, c6 DOUBLE, c7 BINARY(20), "
      "c8 SMALLINT, c9 SMALLINT UNSIGNED, c10 TINYINT, c11 TINYINT UNSIGNED, c12 BOOL, "
      "c13 NCHAR(30), c14 VARCHAR(50)) "
      "TAGS (a1 TIMESTAMP, a2 INT, a3 INT UNSIGNED, a4 BIGINT, a5 BIGINT UNSIGNED, a6 FLOAT, a7 DOUBLE, "
      "a8 BINARY(20), a9 SMALLINT, a10 SMALLINT UNSIGNED, a11 TINYINT, "
      "a12 TINYINT UNSIGNED, a13 BOOL, a14 NCHAR(30), a15 VARCHAR(50)) "
      "COMMENT 'test create table' SMA(c1, c2, c3) ROLLUP (MIN) MAX_DELAY 100s,10m WATERMARK 10a,1m "
      "DELETE_MARK 1000s,200m");
  clearCreateStbReq();
}

TEST_F(ParserInitialCTest, createStableSemanticCheck) {
  useDb("root", "test");

  run("CREATE STABLE rollup_db.stb2 (ts TIMESTAMP, c1 INT) TAGS (tag1 INT) ROLLUP(CEIL)",
      TSDB_CODE_PAR_INVALID_TABLE_OPTION);

  run("CREATE STABLE rollup_db.stb2 (ts TIMESTAMP, c1 INT) TAGS (tag1 INT) ROLLUP(MAX) MAX_DELAY 0s WATERMARK 1m",
      TSDB_CODE_PAR_INVALID_TABLE_OPTION);

  run("CREATE STABLE rollup_db.stb2 (ts TIMESTAMP, c1 INT) TAGS (tag1 INT) ROLLUP(MAX) MAX_DELAY 10s WATERMARK 18m",
      TSDB_CODE_PAR_INVALID_TABLE_OPTION);
}

/*
 * CREATE TABLE [IF NOT EXISTS] [db_name.]tb_name (create_definition [, create_definitionn] ...) [table_options]
 *
 * CREATE TABLE create_subtable_clause
 *
 * CREATE TABLE [IF NOT EXISTS] [db_name.]tb_name (create_definition [, create_definitionn] ...)
 *     [TAGS (create_definition [, create_definitionn] ...)]
 *     [table_options]
 *
 * create_subtable_clause: {
 *     create_subtable_clause [create_subtable_clause] ...
 *   | [IF NOT EXISTS] [db_name.]tb_name USING [db_name.]stb_name [(tag_name [, tag_name] ...)]
 *         TAGS (tag_value [, tag_value] ...)
 * }
 *
 * create_definition:
 *     col_name column_definition
 *
 * column_definition:
 *     type_name [comment 'string_value']
 *
 * table_options:
 *     table_option ...
 *
 * table_option: {
 *     COMMENT 'string_value'
 *   | WATERMARK duration[,duration]
 *   | MAX_DELAY duration[,duration]
 *   | ROLLUP(func_name [, func_name] ...)
 *   | SMA(col_name [, col_name] ...)
 *   | TTL value
 * }
 */
TEST_F(ParserInitialCTest, createTable) {
  useDb("root", "test");

  SVCreateTbBatchReq expect = {0};

  auto addCreateTbReq = [&](const char* pName, bool ignoreExists = false, int32_t ttl = TSDB_DEFAULT_TABLE_TTL,
                            const char* pComment = nullptr) {
    SVCreateTbReq req = {0};
    req.name = taosStrdup(pName);
    if (ignoreExists) {
      req.flags |= TD_CREATE_IF_NOT_EXISTS;
    }
    req.ttl = ttl;
    if (nullptr != pComment) {
      req.comment = taosStrdup(pComment);
      req.commentLen = strlen(pComment);
    }
    ++expect.nReqs;
    if (nullptr == expect.pArray) {
      expect.pArray = taosArrayInit(TARRAY_MIN_SIZE, sizeof(SVCreateTbReq));
      ASSERT_TRUE(expect.pArray != nullptr);
    }
    ASSERT_TRUE(taosArrayPush(expect.pArray, &req) != nullptr);
  };

  setCheckDdlFunc([&](const SQuery* pQuery, ParserStage stage) {
    return;  // todo
    ASSERT_EQ(nodeType(pQuery->pRoot), QUERY_NODE_VNODE_MODIFY_STMT);
    SVnodeModifyOpStmt* pStmt = (SVnodeModifyOpStmt*)pQuery->pRoot;

    ASSERT_EQ(pStmt->sqlNodeType, QUERY_NODE_CREATE_TABLE_STMT);
    ASSERT_NE(pStmt->pDataBlocks, nullptr);
    int32_t numOfBlocks = taosArrayGetSize(pStmt->pDataBlocks);
    for (int32_t i = 0; i < numOfBlocks; ++i) {
      SVgDataBlocks*     pVgData = (SVgDataBlocks*)taosArrayGetP(pStmt->pDataBlocks, i);
      void*              pBuf = POINTER_SHIFT(pVgData->pData, sizeof(SMsgHead));
      SVCreateTbBatchReq req = {0};
      SDecoder           coder = {0};
      tDecoderInit(&coder, (uint8_t*)pBuf, pVgData->size);
      ASSERT_EQ(tDecodeSVCreateTbBatchReq(&coder, &req), TSDB_CODE_SUCCESS);
      ASSERT_EQ(req.nReqs, expect.nReqs);
      for (int32_t j = 0; j < req.nReqs; ++j) {
        SVCreateTbReq* pReq = req.pReqs + j;
        SVCreateTbReq* pExpect = (SVCreateTbReq*)taosArrayGet(expect.pArray, j);
        ASSERT_EQ(pReq->flags, pExpect->flags);
        ASSERT_EQ(std::string(pReq->name), std::string(pExpect->name));
        ASSERT_EQ(pReq->uid, pExpect->uid);
        ASSERT_EQ(pReq->btime, pExpect->btime);
        ASSERT_EQ(pReq->ttl, pExpect->ttl);
        ASSERT_EQ(pReq->commentLen, pExpect->commentLen);
        ASSERT_EQ(std::string(pReq->comment), std::string(pExpect->comment));
        ASSERT_EQ(pReq->type, pExpect->type);
        if (TD_NORMAL_TABLE == pExpect->type) {
          ASSERT_EQ(pReq->ntb.schemaRow.version, pExpect->ntb.schemaRow.version);
          ASSERT_EQ(pReq->ntb.schemaRow.nCols, pExpect->ntb.schemaRow.nCols);
        } else if (TD_CHILD_TABLE == pExpect->type) {
          ASSERT_EQ(std::string(pReq->ctb.stbName), std::string(pExpect->ctb.stbName));
          ASSERT_EQ(pReq->ctb.tagNum, pExpect->ctb.tagNum);
          ASSERT_EQ(pReq->ctb.suid, pExpect->ctb.suid);
        }
      }
      tDecoderClear(&coder);
    }
  });

  run("CREATE TABLE t1(ts TIMESTAMP, c1 INT)");

  run("CREATE TABLE IF NOT EXISTS test.t1("
      "ts TIMESTAMP, c1 INT, c2 INT UNSIGNED, c3 BIGINT, c4 BIGINT UNSIGNED, c5 FLOAT, c6 DOUBLE, c7 BINARY(20), "
      "c8 SMALLINT, c9 SMALLINT UNSIGNED, c10 TINYINT, c11 TINYINT UNSIGNED, c12 BOOL, "
      "c13 NCHAR(30), c15 VARCHAR(50)) "
      "TTL 100 COMMENT 'test create table' SMA(c1, c2, c3)");

  run("CREATE TABLE IF NOT EXISTS rollup_db.t1("
      "ts TIMESTAMP, c1 INT, c2 INT UNSIGNED, c3 BIGINT, c4 BIGINT UNSIGNED, c5 FLOAT, c6 DOUBLE, c7 BINARY(20), "
      "c8 SMALLINT, c9 SMALLINT UNSIGNED, c10 TINYINT, c11 TINYINT UNSIGNED, c12 BOOL, "
      "c13 NCHAR(30), c14 VARCHAR(50)) "
      "TAGS (a1 TIMESTAMP, a2 INT, a3 INT UNSIGNED, a4 BIGINT, a5 BIGINT UNSIGNED, a6 FLOAT, a7 DOUBLE, a8 BINARY(20), "
      "a9 SMALLINT, a10 SMALLINT UNSIGNED, a11 TINYINT, a12 TINYINT UNSIGNED, a13 BOOL, "
      "a14 NCHAR(30), a15 VARCHAR(50)) "
      "COMMENT 'test create table' SMA(c1, c2, c3) ROLLUP (MIN)");

  run("CREATE TABLE IF NOT EXISTS t1 USING st1 TAGS(1, 'wxy', NOW)");

  run("CREATE TABLE "
      "IF NOT EXISTS test.t1 USING test.st1 (tag1, tag2) TAGS(1, 'abc') "
      "IF NOT EXISTS test.t2 USING test.st1 (tag1, tag2) TAGS(2, 'abc') "
      "IF NOT EXISTS test.t3 USING test.st1 (tag1, tag2) TAGS(3, 'abc') ");

  run("CREATE TABLE IF NOT EXISTS t1 USING st1 TAGS(1, 'wxy', NOW + 1S)");
}

TEST_F(ParserInitialCTest, createTableSemanticCheck) {
  useDb("root", "test");

  string sql = "CREATE TABLE st1(ts TIMESTAMP, ";
  for (int32_t i = 1; i < 4096; ++i) {
    if (i > 1) {
      (void)sql.append(", ");
    }
    (void)sql.append("c" + to_string(i) + " INT");
  }
  (void)sql.append(") TAGS (t1 int)");

  run(sql, TSDB_CODE_PAR_TOO_MANY_COLUMNS);
}

/*
 * CREATE TOPIC [IF NOT EXISTS] topic_name AS subquery
 *
 * CREATE TOPIC [IF NOT EXISTS] topic_name [WITH META] AS {DATABASE db_name | STABLE stb_name }
 */
TEST_F(ParserInitialCTest, createTopic) {
  useDb("root", "test");

  SCMCreateTopicReq expect = {0};

  auto clearCreateTopicReq = [&]() { memset(&expect, 0, sizeof(SCMCreateTopicReq)); };

  auto setCreateTopicReq = [&](const char* pTopicName, int8_t igExists, const char* pSql, const char* pAst,
                               const char* pDbName = nullptr, const char* pTbname = nullptr, int8_t withMeta = 0) {
    snprintf(expect.name, sizeof(expect.name), "0.%s", pTopicName);
    expect.igExists = igExists;
    expect.sql = (char*)pSql;
    expect.withMeta = withMeta;
    if (nullptr != pTbname) {
      expect.subType = TOPIC_SUB_TYPE__TABLE;
      snprintf(expect.subStbName, sizeof(expect.subStbName), "0.%s.%s", pDbName, pTbname);
    } else if (nullptr != pAst) {
      expect.subType = TOPIC_SUB_TYPE__COLUMN;
      expect.ast = (char*)pAst;
    } else {
      expect.subType = TOPIC_SUB_TYPE__DB;
      snprintf(expect.subDbName, sizeof(expect.subDbName), "0.%s", pDbName);
    }
  };

  setCheckDdlFunc([&](const SQuery* pQuery, ParserStage stage) {
    ASSERT_EQ(nodeType(pQuery->pRoot), QUERY_NODE_CREATE_TOPIC_STMT);
    SCMCreateTopicReq req = {0};
    ASSERT_TRUE(TSDB_CODE_SUCCESS ==
                tDeserializeSCMCreateTopicReq(pQuery->pCmdMsg->pMsg, pQuery->pCmdMsg->msgLen, &req));

    ASSERT_EQ(std::string(req.name), std::string(expect.name));
    ASSERT_EQ(req.igExists, expect.igExists);
    ASSERT_EQ(req.subType, expect.subType);
    ASSERT_EQ(std::string(req.sql), std::string(expect.sql));
    ASSERT_EQ(req.withMeta, expect.withMeta);
    switch (expect.subType) {
      case TOPIC_SUB_TYPE__DB:
        ASSERT_EQ(std::string(req.subDbName), std::string(expect.subDbName));
        break;
      case TOPIC_SUB_TYPE__TABLE:
        ASSERT_EQ(std::string(req.subStbName), std::string(expect.subStbName));
        break;
      case TOPIC_SUB_TYPE__COLUMN:
        ASSERT_NE(req.ast, nullptr);
        break;
      default:
        ASSERT_TRUE(false);
    }
    tFreeSCMCreateTopicReq(&req);
  });

  setCreateTopicReq("tp1", 0, "create topic tp1 as select * from t1", "ast");
  run("CREATE TOPIC tp1 AS SELECT * FROM t1");
  clearCreateTopicReq();

  setCreateTopicReq("tp1", 1, "create topic if not exists tp1 as select ts, ceil(c1) from t1", "ast");
  run("CREATE TOPIC IF NOT EXISTS tp1 AS SELECT ts, CEIL(c1) FROM t1");
  clearCreateTopicReq();

  setCreateTopicReq("tp1", 0, "create topic tp1 as database test", nullptr, "test");
  run("CREATE TOPIC tp1 AS DATABASE test");
  clearCreateTopicReq();

  setCreateTopicReq("tp1", 0, "create topic tp1 with meta as database test", nullptr, "test", nullptr, 1);
  run("CREATE TOPIC tp1 WITH META AS DATABASE test");
  clearCreateTopicReq();

  setCreateTopicReq("tp1", 1, "create topic if not exists tp1 as stable st1", nullptr, "test", "st1");
  run("CREATE TOPIC IF NOT EXISTS tp1 AS STABLE st1");
  clearCreateTopicReq();

  setCreateTopicReq("tp1", 1, "create topic if not exists tp1 with meta as stable st1", nullptr, "test", "st1", 1);
  run("CREATE TOPIC IF NOT EXISTS tp1 WITH META AS STABLE st1");
  clearCreateTopicReq();

  setCreateTopicReq("tp1", 1, "create topic if not exists tp1 as stable st1 where tag1 > 0", nullptr, "test", "st1");
  run("CREATE TOPIC IF NOT EXISTS tp1 AS STABLE st1 WHERE tag1 > 0");
  clearCreateTopicReq();

  setCreateTopicReq("tp1", 1, "create topic if not exists tp1 with meta as stable st1 where tag1 > 0", nullptr, "test",
                    "st1", 1);
  run("CREATE TOPIC IF NOT EXISTS tp1 WITH META AS STABLE st1 WHERE tag1 > 0");
  clearCreateTopicReq();

  run("CREATE TOPIC tp1 AS SELECT ts, c1 FROM t1 HAVING c1 > 0",
      TSDB_CODE_PAR_INVALID_TOPIC_QUERY);
  run("CREATE TOPIC tp1 AS SELECT ts, c1 FROM t1 "
      "PARTITION BY c1 HAVING c1 > 0",
      TSDB_CODE_PAR_INVALID_TOPIC_QUERY);
}

/*
 * CREATE USER use_name PASS password [SYSINFO value]
 */
TEST_F(ParserInitialCTest, createUser) {
  useDb("root", "test");

  SCreateUserReq expect = {0};

  auto clearCreateUserReq = [&]() { memset(&expect, 0, sizeof(SCreateUserReq)); };

  auto setCreateUserReq = [&](const char* pUser, const char* pPass, int8_t sysInfo = 1) {
    strcpy(expect.user, pUser);
    expect.createType = 0;
    expect.superUser = 0;
    expect.sysInfo = sysInfo;
    expect.enable = 1;
  };

  setCheckDdlFunc([&](const SQuery* pQuery, ParserStage stage) {
    ASSERT_EQ(nodeType(pQuery->pRoot), QUERY_NODE_CREATE_USER_STMT);
    SCreateUserReq req = {0};
    ASSERT_TRUE(TSDB_CODE_SUCCESS == tDeserializeSCreateUserReq(pQuery->pCmdMsg->pMsg, pQuery->pCmdMsg->msgLen, &req));

    ASSERT_EQ(req.createType, expect.createType);
    ASSERT_EQ(req.superUser, expect.superUser);
    ASSERT_EQ(req.sysInfo, expect.sysInfo);
    ASSERT_EQ(req.enable, expect.enable);
    ASSERT_EQ(std::string(req.user), std::string(expect.user));
    tFreeSCreateUserReq(&req);
  });

  setCreateUserReq("wxy", "12345678@Abc");
  run("CREATE USER wxy PASS '12345678@Abc'");
  clearCreateUserReq();

  setCreateUserReq("wxy1", "12345678@Abc", 1);
  run("CREATE USER wxy1 PASS '12345678@Abc' SYSINFO 1");
  clearCreateUserReq();
}

}  // namespace ParserTest

// ---------------------------------------------------------------------------
// Direct unit tests for createRawValueNodeExt (GHSA-vxcq-cqrc-f8j3)
//
// The bug: when the function jumps to _exit (e.g. pLiteral==NULL or
// nodesMakeNode fails), it destroys pLeft/pRight then CHECK_PARSER_STATUS
// jumps to _err which destroys pLeft/pRight a second time.
//
// The fix: null pLeft and pRight immediately after destroying them at _exit,
// so the second nodesDestroyNode call at _err is a safe no-op.
//
// Running under AddressSanitizer will catch a double-free regression.
// ---------------------------------------------------------------------------
namespace {

// Build a minimal SAstCreateContext without a live SParseContext.
static void initMinimalAstCxt(SAstCreateContext* pCxt, int32_t errCode, char* msgBuf, int32_t msgLen) {
  memset(pCxt, 0, sizeof(*pCxt));
  pCxt->msgBuf.buf = msgBuf;
  pCxt->msgBuf.len = msgLen;
  pCxt->errCode    = errCode;
}

// Build a trivial non-null SNode* (a raw SValueNode) to use as pLeft/pRight.
static SNode* makeSimpleNode() {
  SNode* pNode = nullptr;
  int32_t code = nodesMakeNode(QUERY_NODE_VALUE, &pNode);
  return (code == TSDB_CODE_SUCCESS) ? pNode : nullptr;
}

}  // namespace

// Test 1: success path — valid pLiteral, non-null pRight.
// pRight must be freed exactly once (inside _exit normal flow).
TEST(createRawValueNodeExtTest, successPathFreesRightOnce) {
  char            msgBuf[256] = {0};
  SAstCreateContext cxt;
  initMinimalAstCxt(&cxt, TSDB_CODE_SUCCESS, msgBuf, sizeof(msgBuf));

  SNode* pRight = makeSimpleNode();
  ASSERT_NE(pRight, nullptr);

  char    lit[]   = "100";
  SToken  token;
  token.n = (uint32_t)strlen(lit);
  token.type = 0;
  token.z = lit;

  SNode* result = createRawValueNodeExt(&cxt, TSDB_DATA_TYPE_BINARY, &token, nullptr, pRight);
  // pRight is consumed (freed) by the function regardless of success/failure.
  EXPECT_EQ(cxt.errCode, TSDB_CODE_SUCCESS);
  EXPECT_NE(result, nullptr);
  nodesDestroyNode(result);
}

// Test 2: error path via pLiteral==NULL with non-null pRight.
// Before the fix, this triggered a double-free of pRight:
//   _exit frees pRight → CHECK_PARSER_STATUS → _err frees pRight again.
// After the fix, _exit nulls pRight so _err's nodesDestroyNode(NULL) is safe.
TEST(createRawValueNodeExtTest, nullLiteralErrorPathNoDoubleFree) {
  char            msgBuf[256] = {0};
  SAstCreateContext cxt;
  initMinimalAstCxt(&cxt, TSDB_CODE_SUCCESS, msgBuf, sizeof(msgBuf));

  SNode* pRight = makeSimpleNode();
  ASSERT_NE(pRight, nullptr);

  // pLiteral = nullptr triggers the "Invalid parameters" goto _exit path.
  SNode* result = createRawValueNodeExt(&cxt, TSDB_DATA_TYPE_BINARY, nullptr, nullptr, pRight);
  // pRight is consumed (freed) by the function; result must be NULL on error.
  EXPECT_NE(cxt.errCode, TSDB_CODE_SUCCESS);
  EXPECT_EQ(result, nullptr);
}

// Test 3: error path via pLiteral==NULL with both pLeft and pRight non-null.
// Both nodes must be freed exactly once.
TEST(createRawValueNodeExtTest, nullLiteralBothNodesNoDoubleFree) {
  char            msgBuf[256] = {0};
  SAstCreateContext cxt;
  initMinimalAstCxt(&cxt, TSDB_CODE_SUCCESS, msgBuf, sizeof(msgBuf));

  SNode* pLeft  = makeSimpleNode();
  SNode* pRight = makeSimpleNode();
  ASSERT_NE(pLeft, nullptr);
  ASSERT_NE(pRight, nullptr);

  SNode* result = createRawValueNodeExt(&cxt, TSDB_DATA_TYPE_BINARY, nullptr, pLeft, pRight);
  EXPECT_NE(cxt.errCode, TSDB_CODE_SUCCESS);
  EXPECT_EQ(result, nullptr);
}

// Test 4: pre-existing error (pCxt->errCode != 0) — CHECK_PARSER_STATUS at
// the top jumps directly to _err, which frees pLeft/pRight exactly once.
TEST(createRawValueNodeExtTest, preExistingErrorFreesNodesOnce) {
  char            msgBuf[256] = {0};
  SAstCreateContext cxt;
  initMinimalAstCxt(&cxt, TSDB_CODE_FAILED, msgBuf, sizeof(msgBuf));

  SNode* pLeft  = makeSimpleNode();
  SNode* pRight = makeSimpleNode();
  ASSERT_NE(pLeft, nullptr);
  ASSERT_NE(pRight, nullptr);

  SNode* result = createRawValueNodeExt(&cxt, TSDB_DATA_TYPE_BINARY, nullptr, pLeft, pRight);
  EXPECT_EQ(result, nullptr);
}

// Test 5: SQL-level regression — CREATE TABLE USING TAGS with an
// INTEGER + duration tag value exercises the createRawValueNodeExt
// success path end-to-end through the parser.
namespace ParserTest {
TEST_F(ParserInitialCTest, createRawValueNodeExtViaTagsLiteralExpr) {
  useDb("root", "test");
  // tag3 is TIMESTAMP; "1000 + 1s" exercises tags_literal ::= NK_INTEGER NK_PLUS duration_literal
  // which calls createRawValueNodeExt(pCxt, TSDB_DATA_TYPE_BINARY, &l, NULL, C).
  run("CREATE TABLE IF NOT EXISTS t1 USING st1 TAGS(1, 'wxy', 1000 + 1s)");
  run("CREATE TABLE IF NOT EXISTS t1 USING st1 TAGS(1, 'wxy', 1000 - 1s)");
}
}  // namespace ParserTest
