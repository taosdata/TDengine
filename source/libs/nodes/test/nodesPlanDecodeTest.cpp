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

#include <gtest/gtest.h>

#include <memory>
#include <string>

#include "nodes.h"
#include "plannodes.h"
#include "querynodes.h"

extern "C" void nodesTestSetSubplanAppendFailAfter(int32_t count);

namespace {

using NodePtr = std::unique_ptr<SNode, decltype(&nodesDestroyNode)>;

NodePtr makeJoin(ENodeType type, int32_t joinType, int32_t subType) {
  SNode* pNode = nullptr;
  EXPECT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(type, &pNode));
  if (type == QUERY_NODE_PHYSICAL_PLAN_MERGE_JOIN) {
    auto* pJoin = reinterpret_cast<SSortMergeJoinPhysiNode*>(pNode);
    pJoin->joinType = static_cast<EJoinType>(joinType);
    pJoin->subType = static_cast<EJoinSubType>(subType);
  } else {
    auto* pJoin = reinterpret_cast<SHashJoinPhysiNode*>(pNode);
    pJoin->joinType = static_cast<EJoinType>(joinType);
    pJoin->subType = static_cast<EJoinSubType>(subType);
  }
  return NodePtr(pNode, nodesDestroyNode);
}

std::string saveJson(const SNode* pNode) {
  char* pJson = nullptr;
  EXPECT_EQ(TSDB_CODE_SUCCESS, nodesNodeToString(pNode, false, &pJson, nullptr));
  std::string json = pJson ? pJson : "";
  taosMemoryFree(pJson);
  return json;
}

NodePtr makeBinaryValue(int8_t type, const std::string& bytes, int32_t flag) {
  SNode* raw = nullptr;
  EXPECT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_VALUE, &raw));
  auto* value = reinterpret_cast<SValueNode*>(raw);
  bool blob = IS_STR_DATA_BLOB(type);
  size_t header = blob ? BLOBSTR_HEADER_SIZE : VARSTR_HEADER_SIZE;
  value->node.resType.type = type;
  value->node.resType.bytes = header + bytes.size();
  value->flag = flag;
  value->translate = true;
  value->datum.p = static_cast<char*>(taosMemoryCalloc(1, header + bytes.size() + 1));
  EXPECT_NE(nullptr, value->datum.p);
  if (value->datum.p != nullptr) {
    if (blob) {
      blobDataSetLen(value->datum.p, bytes.size());
      memcpy(blobDataVal(value->datum.p), bytes.data(), bytes.size());
    } else {
      varDataSetLen(value->datum.p, bytes.size());
      memcpy(varDataVal(value->datum.p), bytes.data(), bytes.size());
    }
  }
  return NodePtr(raw, nodesDestroyNode);
}

TEST(PlanDecodeTest, BinaryLiteralSqlPreservesBytesAndType) {
  for (int32_t flag : {VALUE_FLAG_BINARY_LITERAL, VALUE_FLAG_BINARY_LITERAL_RESULT}) {
    for (const std::string& bytes : {std::string(), std::string("\0\x01\0\xff", 4)}) {
      for (int8_t type : {TSDB_DATA_TYPE_VARBINARY, TSDB_DATA_TYPE_BLOB, TSDB_DATA_TYPE_MEDIUMBLOB}) {
        SCOPED_TRACE(::testing::Message() << "type=" << static_cast<int>(type) << " flag=" << flag);
        NodePtr value = makeBinaryValue(type, bytes, flag);
        char sql[128] = {};
        int32_t len = 0;
        ASSERT_EQ(TSDB_CODE_SUCCESS, nodesNodeToSQL(value.get(), sql, sizeof(sql), &len));
        std::string literal = bytes.empty() ? "X''" : "X'000100ff'";
        if (type == TSDB_DATA_TYPE_BLOB) literal = "CAST(" + literal + " AS BLOB)";
        if (type == TSDB_DATA_TYPE_MEDIUMBLOB) literal = "CAST(" + literal + " AS MEDIUMBLOB)";
        EXPECT_EQ(literal, sql);
      }
    }
  }
  NodePtr text = makeBinaryValue(TSDB_DATA_TYPE_VARCHAR, std::string("A\0B", 3),
                                 VALUE_FLAG_BINARY_LITERAL_RESULT);
  char sql[128] = {};
  int32_t len = 0;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesNodeToSQL(text.get(), sql, sizeof(sql), &len));
  EXPECT_STREQ("CAST(X'410042' AS VARCHAR(3))", sql);
}

TEST(PlanDecodeTest, BinaryLiteralExplainTruncationDoesNotChangeSql) {
  NodePtr value = makeBinaryValue(TSDB_DATA_TYPE_VARBINARY, std::string(3000, '\xff'),
                                 VALUE_FLAG_BINARY_LITERAL_RESULT);
  std::string sql(7000, '\0');
  int32_t len = 0;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesNodeToSQL(value.get(), &sql[0], sql.size(), &len));
  EXPECT_EQ(6003, len);
  EXPECT_EQ("X'" + std::string(6000, 'f') + "'", std::string(sql.data(), len));

  len = 0;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesNodeToExplainSQL(value.get(), &sql[0], sql.size(), &len));
  EXPECT_NE(std::string::npos, std::string(sql.data(), len).find("[binary literal truncated]"));

  len = 0;
  EXPECT_EQ(TSDB_CODE_OUT_OF_BUFFER, nodesNodeToSQL(value.get(), &sql[0], 128, &len));

  SNode* raw = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_OPERATOR, &raw));
  NodePtr expression(raw, nodesDestroyNode);
  auto* op = reinterpret_cast<SOperatorNode*>(raw);
  op->opType = OP_TYPE_EQUAL;
  op->pLeft = makeBinaryValue(TSDB_DATA_TYPE_VARBINARY, std::string("\0", 1),
                              VALUE_FLAG_BINARY_LITERAL).release();
  op->pRight = value.release();
  len = 0;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesNodeToSQL(expression.get(), &sql[0], sql.size(), &len));
  EXPECT_EQ("(X'00' = X'" + std::string(6000, 'f') + "')", std::string(sql.data(), len));
  len = 0;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesNodeToExplainSQL(expression.get(), &sql[0], sql.size(), &len));
  EXPECT_NE(std::string::npos, std::string(sql.data(), len).find("[binary literal truncated]"));

  auto* node = reinterpret_cast<SValueNode*>(op->pRight);
  node->node.resType.bytes = VARSTR_HEADER_SIZE + 1;
  len = 0;
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, nodesNodeToSQL(op->pRight, &sql[0], sql.size(), &len));
}

TEST(PlanDecodeTest, BinaryLiteralDatumSurvivesCloneAndWireFormats) {
  for (int8_t type : {TSDB_DATA_TYPE_VARBINARY, TSDB_DATA_TYPE_BLOB, TSDB_DATA_TYPE_MEDIUMBLOB}) {
    for (const std::string& bytes : {std::string(), std::string("\0\x01\0\xff", 4)}) {
      for (int32_t flag : {VALUE_FLAG_BINARY_LITERAL, VALUE_FLAG_BINARY_LITERAL_RESULT}) {
        SCOPED_TRACE(::testing::Message() << "type=" << static_cast<int>(type) << " length=" << bytes.size()
                                          << " flag=" << flag);
        NodePtr source = makeBinaryValue(type, bytes, flag);
        for (int mode : {0, 1, 2}) {
          SNode* raw = nullptr;
          if (mode == 0) {
            ASSERT_EQ(TSDB_CODE_SUCCESS, nodesCloneNode(source.get(), &raw));
          } else if (mode == 1) {
            std::string json = saveJson(source.get());
            EXPECT_NE(std::string::npos, json.find("\"Name\":\"BinaryLiteralValue\""));
            ASSERT_EQ(TSDB_CODE_SUCCESS, nodesStringToNode(json.c_str(), &raw));
          } else {
            char* msg = nullptr;
            int32_t len = 0;
            ASSERT_EQ(TSDB_CODE_SUCCESS, nodesNodeToMsg(source.get(), &msg, &len));
            int16_t wireType = 0;
            ASSERT_GE(len, static_cast<int32_t>(sizeof(wireType)));
            memcpy(&wireType, msg, sizeof(wireType));
            EXPECT_EQ(QUERY_NODE_BINARY_LITERAL_VALUE_WIRE, ntohs(wireType));
            int32_t code = nodesMsgToNode(msg, len, &raw);
            taosMemoryFree(msg);
            ASSERT_EQ(TSDB_CODE_SUCCESS, code);
          }
          NodePtr copy(raw, nodesDestroyNode);
          auto* value = reinterpret_cast<SValueNode*>(copy.get());
          ASSERT_NE(nullptr, value);
          EXPECT_EQ(flag, value->flag);
          EXPECT_EQ(type, value->node.resType.type);
          ASSERT_NE(nullptr, value->datum.p);
          bool blob = IS_STR_DATA_BLOB(type);
          EXPECT_EQ(bytes.size(), blob ? blobDataLen(value->datum.p) : varDataLen(value->datum.p));
          EXPECT_EQ(0, memcmp(blob ? blobDataVal(value->datum.p) : varDataVal(value->datum.p),
                              bytes.data(), bytes.size()));
        }
      }
    }
  }
}

TEST(PlanDecodeTest, BinaryLiteralTextSurvivesCloneAndWireFormats) {
  for (int8_t type : {TSDB_DATA_TYPE_VARCHAR, TSDB_DATA_TYPE_NCHAR}) {
    const std::string bytes = type == TSDB_DATA_TYPE_VARCHAR ? std::string("A\0B", 3)
                                                             : std::string("A\0\0\0\0\0\0\0", 8);
    NodePtr source = makeBinaryValue(type, bytes, VALUE_FLAG_BINARY_LITERAL_RESULT);
    for (int mode : {0, 1, 2}) {
      SNode* raw = nullptr;
      if (mode == 0) {
        ASSERT_EQ(TSDB_CODE_SUCCESS, nodesCloneNode(source.get(), &raw));
      } else if (mode == 1) {
        std::string json = saveJson(source.get());
        EXPECT_NE(std::string::npos, json.find("\"Name\":\"BinaryLiteralValue\""));
        ASSERT_EQ(TSDB_CODE_SUCCESS, nodesStringToNode(json.c_str(), &raw));
      } else {
        char* msg = nullptr;
        int32_t len = 0;
        ASSERT_EQ(TSDB_CODE_SUCCESS, nodesNodeToMsg(source.get(), &msg, &len));
        uint16_t wireType = 0;
        ASSERT_GE(len, static_cast<int32_t>(sizeof(wireType)));
        memcpy(&wireType, msg, sizeof(wireType));
        EXPECT_EQ(QUERY_NODE_BINARY_LITERAL_VALUE_WIRE, ntohs(wireType));
        int32_t code = nodesMsgToNode(msg, len, &raw);
        taosMemoryFree(msg);
        ASSERT_EQ(TSDB_CODE_SUCCESS, code);
      }
      NodePtr copy(raw, nodesDestroyNode);
      auto* value = reinterpret_cast<SValueNode*>(copy.get());
      ASSERT_NE(nullptr, value);
      EXPECT_EQ(type, value->node.resType.type);
      ASSERT_NE(nullptr, value->datum.p);
      ASSERT_EQ(bytes.size(), varDataLen(value->datum.p));
      EXPECT_EQ(0, memcmp(varDataVal(value->datum.p), bytes.data(), bytes.size()));
    }
  }
}

TEST(PlanDecodeTest, BinaryLiteralNcharRejectsIncompleteCodePoint) {
  NodePtr source = makeBinaryValue(TSDB_DATA_TYPE_NCHAR, std::string("A\0\0\0", 4),
                                  VALUE_FLAG_BINARY_LITERAL_RESULT);
  std::string json = saveJson(source.get());
  const std::string datum = "\"Datum\":\"41000000\"";
  size_t pos = json.find(datum);
  ASSERT_NE(std::string::npos, pos);
  json.replace(pos, datum.size(), "\"Datum\":\"4100\"");
  SNode* raw = nullptr;
  EXPECT_NE(TSDB_CODE_SUCCESS, nodesStringToNode(json.c_str(), &raw));
  EXPECT_EQ(nullptr, raw);

  auto* value = reinterpret_cast<SValueNode*>(source.get());
  varDataSetLen(value->datum.p, 2);
  char* data = nullptr;
  int32_t len = 0;
  EXPECT_NE(TSDB_CODE_SUCCESS, nodesNodeToString(source.get(), false, &data, nullptr));
  EXPECT_EQ(nullptr, data);
  EXPECT_NE(TSDB_CODE_SUCCESS, nodesNodeToMsg(source.get(), &data, &len));
  EXPECT_EQ(nullptr, data);
}

TEST(PlanDecodeTest, BinaryLiteralJsonRejectsInvalidPayloadAndLegacyReaderType) {
  NodePtr source = makeBinaryValue(TSDB_DATA_TYPE_VARBINARY, std::string("\0\xff", 2),
                                  VALUE_FLAG_BINARY_LITERAL);
  std::string json = saveJson(source.get());
  SNode* raw = nullptr;
  EXPECT_NE(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_BINARY_LITERAL_VALUE_WIRE, &raw));
  EXPECT_EQ(nullptr, raw);

  const std::string datum = "\"Datum\":\"00ff\"";
  size_t pos = json.find(datum);
  ASSERT_NE(std::string::npos, pos);
  for (const std::string& replacement : {"\"Datum\":\"0\"", "\"Datum\":\"00fg\"",
                                          "\"Datum\":\"001122\"", "\"Datum\":1"}) {
    std::string bad = json;
    bad.replace(pos, datum.size(), replacement);
    raw = nullptr;
    EXPECT_NE(TSDB_CODE_SUCCESS, nodesStringToNode(bad.c_str(), &raw));
    EXPECT_EQ(nullptr, raw);
  }

  NodePtr legacy = makeBinaryValue(TSDB_DATA_TYPE_VARBINARY, "abc", 0);
  std::string oldJson = saveJson(legacy.get());
  EXPECT_EQ(std::string::npos, oldJson.find("BinaryLiteralValue"));
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesStringToNode(oldJson.c_str(), &raw));
  NodePtr decoded(raw, nodesDestroyNode);
  auto* value = reinterpret_cast<SValueNode*>(decoded.get());
  EXPECT_EQ(3, varDataLen(value->datum.p));
  EXPECT_EQ(0, memcmp(varDataVal(value->datum.p), "abc", 3));

  for (int8_t type : {TSDB_DATA_TYPE_VARCHAR, TSDB_DATA_TYPE_NCHAR}) {
    std::string bytes = type == TSDB_DATA_TYPE_VARCHAR ? "abc" : std::string("A\0\0\0", 4);
    NodePtr text = makeBinaryValue(type, bytes, 0);
    std::string legacyJson = saveJson(text.get());
    EXPECT_EQ(std::string::npos, legacyJson.find("BinaryLiteralValue"));
    raw = nullptr;
    ASSERT_EQ(TSDB_CODE_SUCCESS, nodesStringToNode(legacyJson.c_str(), &raw));
    NodePtr copy(raw, nodesDestroyNode);
    auto* restored = reinterpret_cast<SValueNode*>(copy.get());
    ASSERT_EQ(bytes.size(), varDataLen(restored->datum.p));
    EXPECT_EQ(0, memcmp(bytes.data(), varDataVal(restored->datum.p), bytes.size()));
  }
}

TEST(PlanDecodeTest, BinaryLiteralWireBoundsNullAndNestedValues) {
  const std::string bytes(TSDB_MAX_BINARY_LEN - VARSTR_HEADER_SIZE, '\xff');
  NodePtr source = makeBinaryValue(TSDB_DATA_TYPE_VARBINARY, bytes, VALUE_FLAG_BINARY_LITERAL);
  SNode* raw = nullptr;
  std::string json = saveJson(source.get());
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesStringToNode(json.c_str(), &raw));
  NodePtr decoded(raw, nodesDestroyNode);
  auto* value = reinterpret_cast<SValueNode*>(decoded.get());
  ASSERT_EQ(bytes.size(), varDataLen(value->datum.p));
  EXPECT_EQ(0, memcmp(varDataVal(value->datum.p), bytes.data(), bytes.size()));

  auto* original = reinterpret_cast<SValueNode*>(source.get());
  original->node.resType.bytes--;
  char* text = nullptr;
  EXPECT_NE(TSDB_CODE_SUCCESS, nodesNodeToString(source.get(), false, &text, nullptr));
  EXPECT_EQ(nullptr, text);
  char* msg = nullptr;
  int32_t len = 0;
  EXPECT_NE(TSDB_CODE_SUCCESS, nodesNodeToMsg(source.get(), &msg, &len));
  EXPECT_EQ(nullptr, msg);

  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_VALUE, &raw));
  NodePtr nullValue(raw, nodesDestroyNode);
  value = reinterpret_cast<SValueNode*>(raw);
  value->node.resType.type = TSDB_DATA_TYPE_VARBINARY;
  value->flag = VALUE_FLAG_BINARY_LITERAL;
  value->translate = true;
  value->isNull = true;
  json = saveJson(nullValue.get());
  EXPECT_EQ(std::string::npos, json.find("BinaryLiteralValue"));
  raw = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesStringToNode(json.c_str(), &raw));
  decoded.reset(raw);
  EXPECT_TRUE(reinterpret_cast<SValueNode*>(raw)->isNull);

  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_OPERATOR, &raw));
  NodePtr op(raw, nodesDestroyNode);
  auto* expr = reinterpret_cast<SOperatorNode*>(raw);
  expr->pLeft = makeBinaryValue(TSDB_DATA_TYPE_VARBINARY, std::string("\0\xff", 2),
                                VALUE_FLAG_BINARY_LITERAL_RESULT).release();
  for (int mode : {0, 1}) {
    raw = nullptr;
    if (mode == 0) {
      ASSERT_EQ(TSDB_CODE_SUCCESS, nodesStringToNode(saveJson(op.get()).c_str(), &raw));
    } else {
      ASSERT_EQ(TSDB_CODE_SUCCESS, nodesNodeToMsg(op.get(), &msg, &len));
      int32_t code = nodesMsgToNode(msg, len, &raw);
      taosMemoryFree(msg);
      msg = nullptr;
      ASSERT_EQ(TSDB_CODE_SUCCESS, code);
    }
    decoded.reset(raw);
    value = reinterpret_cast<SValueNode*>(reinterpret_cast<SOperatorNode*>(raw)->pLeft);
    ASSERT_NE(nullptr, value);
    EXPECT_EQ(VALUE_FLAG_BINARY_LITERAL_RESULT, value->flag);
    ASSERT_EQ(2, varDataLen(value->datum.p));
    EXPECT_EQ(0, memcmp(varDataVal(value->datum.p), "\0\xff", 2));
  }
}

TEST(PlanDecodeTest, BinaryLiteralTlvRejectsWrongWirePayload) {
  NodePtr legacy = makeBinaryValue(TSDB_DATA_TYPE_VARBINARY, "abc", 0);
  char* msg = nullptr;
  int32_t len = 0;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesNodeToMsg(legacy.get(), &msg, &len));
  uint16_t wireType = htons(QUERY_NODE_BINARY_LITERAL_VALUE_WIRE);
  ASSERT_GE(len, static_cast<int32_t>(sizeof(wireType)));
  memcpy(msg, &wireType, sizeof(wireType));
  SNode* raw = nullptr;
  EXPECT_NE(TSDB_CODE_SUCCESS, nodesMsgToNode(msg, len, &raw));
  EXPECT_EQ(nullptr, raw);
  taosMemoryFree(msg);
}

TEST(PlanDecodeTest, BinaryLiteralDecimalSurvivesCloneAndWireFormats) {
  for (int8_t type : {TSDB_DATA_TYPE_DECIMAL64, TSDB_DATA_TYPE_DECIMAL}) {
    SNode* raw = nullptr;
    ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_VALUE, &raw));
    NodePtr source(raw, nodesDestroyNode);
    auto* value = reinterpret_cast<SValueNode*>(raw);
    value->node.resType.type = type;
    value->node.resType.bytes = type == TSDB_DATA_TYPE_DECIMAL64 ? DECIMAL64_BYTES : DECIMAL128_BYTES;
    value->node.resType.precision = type == TSDB_DATA_TYPE_DECIMAL64 ? 18 : 38;
    value->node.resType.scale = 3;
    value->flag = VALUE_FLAG_BINARY_LITERAL_RESULT;
    value->translate = true;
    const uint64_t words[] = {0xfedcba9876543210ULL, 0x1234567890abcdefULL};
    if (type == TSDB_DATA_TYPE_DECIMAL64) {
      memcpy(&value->datum.i, words, DECIMAL64_BYTES);
      value->typeData = value->datum.i;
    } else {
      value->datum.p = static_cast<char*>(taosMemoryMalloc(DECIMAL128_BYTES));
      ASSERT_NE(nullptr, value->datum.p);
      memcpy(value->datum.p, words, DECIMAL128_BYTES);
    }

    for (int mode : {0, 1, 2}) {
      SCOPED_TRACE(::testing::Message() << "type=" << static_cast<int>(type) << " mode=" << mode);
      raw = nullptr;
      if (mode == 0) {
        ASSERT_EQ(TSDB_CODE_SUCCESS, nodesCloneNode(source.get(), &raw));
      } else if (mode == 1) {
        std::string json = saveJson(source.get());
        EXPECT_NE(std::string::npos, json.find("\"Name\":\"BinaryLiteralValue\""));
        ASSERT_EQ(TSDB_CODE_SUCCESS, nodesStringToNode(json.c_str(), &raw));
      } else {
        char* msg = nullptr;
        int32_t len = 0;
        ASSERT_EQ(TSDB_CODE_SUCCESS, nodesNodeToMsg(source.get(), &msg, &len));
        uint16_t wireType = 0;
        ASSERT_GE(len, static_cast<int32_t>(sizeof(wireType)));
        memcpy(&wireType, msg, sizeof(wireType));
        EXPECT_EQ(QUERY_NODE_BINARY_LITERAL_VALUE_WIRE, ntohs(wireType));
        int32_t code = nodesMsgToNode(msg, len, &raw);
        taosMemoryFree(msg);
        ASSERT_EQ(TSDB_CODE_SUCCESS, code);
      }
      NodePtr copy(raw, nodesDestroyNode);
      auto* result = reinterpret_cast<SValueNode*>(raw);
      ASSERT_NE(nullptr, result);
      EXPECT_EQ(type, result->node.resType.type);
      EXPECT_EQ(value->node.resType.precision, result->node.resType.precision);
      EXPECT_EQ(value->node.resType.scale, result->node.resType.scale);
      EXPECT_EQ(value->flag, result->flag);
      if (type == TSDB_DATA_TYPE_DECIMAL64) {
        EXPECT_EQ(value->datum.i, result->datum.i);
        EXPECT_EQ(value->typeData, result->typeData);
      } else {
        ASSERT_NE(nullptr, result->datum.p);
        EXPECT_EQ(0, memcmp(value->datum.p, result->datum.p, DECIMAL128_BYTES));
      }
    }

    std::string json = saveJson(source.get());
    size_t start = json.find("\"Datum\":\"");
    ASSERT_NE(std::string::npos, start);
    size_t end = json.find('"', start + strlen("\"Datum\":\""));
    ASSERT_NE(std::string::npos, end);
    for (const std::string& badDatum : {"\"Datum\":\"0\"", "\"Datum\":\"not-hex\"", "\"Datum\":1"}) {
      std::string bad = json;
      bad.replace(start, end - start + 1, badDatum);
      raw = nullptr;
      EXPECT_NE(TSDB_CODE_SUCCESS, nodesStringToNode(bad.c_str(), &raw));
      EXPECT_EQ(nullptr, raw);
    }
  }
}

template <typename WindowNode>
void checkWindowPartitionEquality(ENodeType type) {
  SNode* raw = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(type, &raw));
  NodePtr source(raw, nodesDestroyNode);
  auto*   window = reinterpret_cast<WindowNode*>(source.get());
  SNode*  col = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_COLUMN, &col));
  reinterpret_cast<SColumnNode*>(col)->node.resType.type = TSDB_DATA_TYPE_DOUBLE;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesListMakeStrictAppend(&window->pPartitionKeys, col));
  window->numValuePartitionKeys = 1;

  SNode* cloned = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesCloneNode(raw, &cloned));
  NodePtr copy(cloned, nodesDestroyNode);
  EXPECT_TRUE(nodesEqualNode(raw, cloned));
  reinterpret_cast<WindowNode*>(cloned)->numValuePartitionKeys = 0;
  EXPECT_FALSE(nodesEqualNode(raw, cloned));
}

TEST(PlanDecodeTest, WindowPartitionComparisonAffectsEquality) {
  checkWindowPartitionEquality<SWindowFuncLogicNode>(QUERY_NODE_LOGIC_PLAN_WINDOW_FUNC);
  checkWindowPartitionEquality<SWindowFuncPhysiNode>(QUERY_NODE_PHYSICAL_PLAN_WINDOW_FUNC);
}

TEST(PlanDecodeTest, WindowPartitionComparisonSurvivesCloneAndWireFormats) {
  SNode* raw = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_PHYSICAL_PLAN_WINDOW_FUNC, &raw));
  NodePtr source(raw, nodesDestroyNode);
  auto*   window = reinterpret_cast<SWindowFuncPhysiNode*>(source.get());
  for (int i = 0; i < 2; ++i) {
    SNode* col = nullptr;
    ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_COLUMN, &col));
    ASSERT_EQ(TSDB_CODE_SUCCESS, nodesListMakeStrictAppend(&window->pPartitionKeys, col));
  }

  for (int count : {0, 1, 2}) {
    window->numValuePartitionKeys = count;
    auto check = [count](SNode* decoded) {
      NodePtr result(decoded, nodesDestroyNode);
      ASSERT_NE(nullptr, result.get());
      const auto* copy = reinterpret_cast<const SWindowFuncPhysiNode*>(result.get());
      EXPECT_EQ(2, LIST_LENGTH(copy->pPartitionKeys));
      EXPECT_EQ(count, copy->numValuePartitionKeys);
    };

    SNode* decoded = nullptr;
    ASSERT_EQ(TSDB_CODE_SUCCESS, nodesCloneNode(raw, &decoded));
    check(decoded);
    std::string json = saveJson(raw);
    EXPECT_EQ(count != 0, json.find("NumValuePartitionKeys") != std::string::npos);
    ASSERT_EQ(TSDB_CODE_SUCCESS, nodesStringToNode(json.c_str(), &decoded));
    check(decoded);
    char*   msg = nullptr;
    int32_t len = 0;
    ASSERT_EQ(TSDB_CODE_SUCCESS, nodesNodeToMsg(raw, &msg, &len));
    int32_t code = nodesMsgToNode(msg, len, &decoded);
    taosMemoryFree(msg);
    ASSERT_EQ(TSDB_CODE_SUCCESS, code);
    check(decoded);
  }
}

TEST(PlanDecodeTest, ScalarCheckPreservesInputSlots) {
  SNode* raw = nullptr;
  ASSERT_EQ(0, nodesMakeNode(QUERY_NODE_PHYSICAL_PLAN_SCALAR_CHECK, &raw));
  NodePtr check(raw, nodesDestroyNode);
  SColumnNode* count = nullptr;
  ASSERT_EQ(0, nodesMakeNode(QUERY_NODE_COLUMN, reinterpret_cast<SNode**>(&count)));
  count->node.resType.type = TSDB_DATA_TYPE_BIGINT;
  count->node.resType.bytes = sizeof(int64_t);
  count->slotId = 7;
  count->dataBlockId = 3;
  ASSERT_EQ(0, nodesListMakeStrictAppend(&reinterpret_cast<SScalarCheckPhysiNode*>(raw)->pProjections,
                                         reinterpret_cast<SNode*>(count)));
  SColumnNode* value = nullptr;
  ASSERT_EQ(0, nodesCloneNode(reinterpret_cast<SNode*>(count), reinterpret_cast<SNode**>(&value)));
  value->slotId = 5;
  ASSERT_EQ(0, nodesListMakeStrictAppend(&reinterpret_cast<SScalarCheckPhysiNode*>(raw)->pProjections,
                                         reinterpret_cast<SNode*>(value)));
  for (int mode : {0, 1, 2}) {
    SNode* decoded = nullptr;
    if (mode == 0) {
      ASSERT_EQ(0, nodesCloneNode(raw, &decoded));
    } else if (mode == 1) {
      ASSERT_EQ(0, nodesStringToNode(saveJson(raw).c_str(), &decoded));
    } else {
      char* msg = nullptr;
      int32_t len = 0;
      ASSERT_EQ(0, nodesNodeToMsg(raw, &msg, &len));
      auto code = nodesMsgToNode(msg, len, &decoded);
      taosMemoryFree(msg);
      ASSERT_EQ(0, code);
    }
    NodePtr copy(decoded, nodesDestroyNode);
    ASSERT_EQ(QUERY_NODE_PHYSICAL_PLAN_SCALAR_CHECK, nodeType(decoded));
    auto* col = reinterpret_cast<SColumnNode*>(nodesListGetNode(
        reinterpret_cast<SScalarCheckPhysiNode*>(decoded)->pProjections, 0));
    ASSERT_NE(nullptr, col);
    EXPECT_EQ(3, col->dataBlockId);
    EXPECT_EQ(7, col->slotId);
    EXPECT_EQ(TSDB_DATA_TYPE_BIGINT, col->node.resType.type);
    auto* candidate = reinterpret_cast<SColumnNode*>(nodesListGetNode(
        reinterpret_cast<SScalarCheckPhysiNode*>(decoded)->pProjections, 1));
    ASSERT_NE(nullptr, candidate);
    EXPECT_EQ(3, candidate->dataBlockId);
    EXPECT_EQ(5, candidate->slotId);
  }
}

struct JoinCase {
  EJoinType type;
  EJoinSubType subType;
  bool temporal;
};

// These are the normalized combinations produced by the physical planner.
const JoinCase kValidJoins[] = {
    {JOIN_TYPE_INNER, JOIN_STYPE_NONE, false}, {JOIN_TYPE_FULL, JOIN_STYPE_OUTER, false},
    {JOIN_TYPE_LEFT, JOIN_STYPE_OUTER, false}, {JOIN_TYPE_RIGHT, JOIN_STYPE_OUTER, false},
    {JOIN_TYPE_LEFT, JOIN_STYPE_SEMI, false}, {JOIN_TYPE_RIGHT, JOIN_STYPE_SEMI, false},
    {JOIN_TYPE_LEFT, JOIN_STYPE_ANTI, false}, {JOIN_TYPE_RIGHT, JOIN_STYPE_ANTI, false},
    {JOIN_TYPE_INNER, JOIN_STYPE_ASOF, true}, {JOIN_TYPE_INNER, JOIN_STYPE_WIN, true},
    {JOIN_TYPE_LEFT, JOIN_STYPE_ASOF, true}, {JOIN_TYPE_RIGHT, JOIN_STYPE_ASOF, true},
    {JOIN_TYPE_LEFT, JOIN_STYPE_WIN, true}, {JOIN_TYPE_RIGHT, JOIN_STYPE_WIN, true},
};

TEST(PlanDecodeTest, PhysicalJoinJsonAndTlvContracts) {
  for (auto nodeKind : {QUERY_NODE_PHYSICAL_PLAN_MERGE_JOIN, QUERY_NODE_PHYSICAL_PLAN_HASH_JOIN,
                        QUERY_NODE_PHYSICAL_PLAN_THETA_JOIN}) {
    for (int32_t type = -1; type <= JOIN_TYPE_MAX_VALUE; ++type) {
      for (int32_t subType = -1; subType <= JOIN_STYPE_MAX_VALUE; ++subType) {
        SCOPED_TRACE(::testing::Message() << "node=" << nodeKind << " join=" << type << " subtype=" << subType);
        bool valid = false;
        for (const auto& entry : kValidJoins) {
          if (entry.type == type && entry.subType == subType &&
              (!entry.temporal || nodeKind == QUERY_NODE_PHYSICAL_PLAN_MERGE_JOIN)) valid = true;
        }
        NodePtr source = makeJoin(nodeKind, type, subType);
        for (bool json : {true, false}) {
          SCOPED_TRACE(json ? "JSON" : "TLV");
          SNode* pDecoded = reinterpret_cast<SNode*>(1);
          int32_t code;
          if (json) {
            std::string text = saveJson(source.get());
            code = nodesStringToNode(text.c_str(), &pDecoded);
          } else {
            char* pMsg = nullptr;
            int32_t len = 0;
            ASSERT_EQ(TSDB_CODE_SUCCESS, nodesNodeToMsg(source.get(), &pMsg, &len));
            code = nodesMsgToNode(pMsg, len, &pDecoded);
            taosMemoryFree(pMsg);
          }
          NodePtr decoded(pDecoded, nodesDestroyNode);
          if (valid) {
            ASSERT_EQ(TSDB_CODE_SUCCESS, code);
            ASSERT_NE(nullptr, pDecoded);
            EXPECT_EQ(nodeKind, nodeType(pDecoded));
            if (nodeKind == QUERY_NODE_PHYSICAL_PLAN_MERGE_JOIN) {
              auto* pJoin = reinterpret_cast<SSortMergeJoinPhysiNode*>(pDecoded);
              EXPECT_EQ(type, pJoin->joinType);
              EXPECT_EQ(subType, pJoin->subType);
            } else {
              auto* pJoin = reinterpret_cast<SHashJoinPhysiNode*>(pDecoded);
              EXPECT_EQ(type, pJoin->joinType);
              EXPECT_EQ(subType, pJoin->subType);
            }
          } else {
            EXPECT_EQ(json ? TSDB_CODE_INVALID_JSON_FORMAT : TSDB_CODE_INVALID_MSG, code);
            EXPECT_EQ(nullptr, pDecoded);
          }
        }
      }
    }
  }
}

// Use the legacy nested-tree format, including a sibling and another top-level
// tree, so failure cleanup covers transferred and untransferred subplans.
std::string legacyPlanJson(int32_t childLevel, int32_t siblingLevel) {
  SSubplan subplans[5] = {};
  for (int32_t i = 0; i < 5; ++i) {
    subplans[i].type = QUERY_NODE_PHYSICAL_SUBPLAN;
    subplans[i].id.subplanId = i;
  }
  subplans[1].level = childLevel;
  subplans[2].level = 2;
  subplans[3].level = siblingLevel;
  EXPECT_EQ(TSDB_CODE_SUCCESS, nodesListMakeAppend(&subplans[0].pChildren, reinterpret_cast<SNode*>(&subplans[1])));
  EXPECT_EQ(TSDB_CODE_SUCCESS, nodesListMakeAppend(&subplans[1].pChildren, reinterpret_cast<SNode*>(&subplans[2])));
  EXPECT_EQ(TSDB_CODE_SUCCESS, nodesListMakeAppend(&subplans[0].pChildren, reinterpret_cast<SNode*>(&subplans[3])));
  SNodeListNode level = {};
  level.node.type = QUERY_NODE_NODE_LIST;
  EXPECT_EQ(TSDB_CODE_SUCCESS, nodesListMakeAppend(&level.pNodeList, reinterpret_cast<SNode*>(&subplans[0])));
  EXPECT_EQ(TSDB_CODE_SUCCESS, nodesListMakeAppend(&level.pNodeList, reinterpret_cast<SNode*>(&subplans[4])));
  SQueryPlan plan = {};
  plan.type = QUERY_NODE_PHYSICAL_PLAN;
  plan.numOfSubplans = 5;
  EXPECT_EQ(TSDB_CODE_SUCCESS, nodesListMakeAppend(&plan.pSubplans, reinterpret_cast<SNode*>(&level)));
  std::string json = saveJson(reinterpret_cast<SNode*>(&plan));
  nodesClearList(plan.pSubplans);
  nodesClearList(level.pNodeList);
  for (auto& subplan : subplans) nodesClearList(subplan.pChildren);
  return json;
}

TEST(PlanDecodeTest, SubplanParaOutputDimRoundTrip) {
  SNode* subplanNode = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_PHYSICAL_SUBPLAN, &subplanNode));
  NodePtr subplan(subplanNode, nodesDestroyNode);
  auto* pSubplan = reinterpret_cast<SSubplan*>(subplanNode);

  SNode* aggNode = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_PHYSICAL_PLAN_HASH_AGG, &aggNode));
  pSubplan->pNode = reinterpret_cast<SPhysiNode*>(aggNode);

  SParaExecDesc& para = reinterpret_cast<SPhysiNode*>(aggNode)->paraPlan.para;
  para.enabled = true;
  para.inputType = PARA_EXEC_TABLE;
  para.inputMethod = PARA_METHOD_RANGE;
  para.maxParaCount = 4;
  para.outputMode = OUTPUT_SHARD_NONE;
  para.fetchMode = PARA_FETCH_SINGLE;
  para.outputDimValid = true;
  para.outputDim.type = OUTPUT_DIM_TABLE;
  para.outputDim.numColumns = 2;
  para.outputDim.columns[0] = 0;
  para.outputDim.columns[1] = 1;
  para.parentParaSuggestValid = true;
  para.parentParaSuggest.type = OUTPUT_DIM_COLUMN;
  para.parentParaSuggest.numColumns = 1;
  para.parentParaSuggest.columns[0] = 2;
  para.isRoot = true;
  pSubplan->para = para;

  char*   msg = nullptr;
  int32_t len = 0;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesNodeToMsg(subplanNode, &msg, &len));
  SNode* decoded = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMsgToNode(msg, len, &decoded));
  taosMemoryFree(msg);
  NodePtr decodedPlan(decoded, nodesDestroyNode);

  auto* pDecodedSubplan = reinterpret_cast<SSubplan*>(decoded);
  EXPECT_TRUE(pDecodedSubplan->para.outputDimValid);
  EXPECT_EQ(OUTPUT_DIM_TABLE, pDecodedSubplan->para.outputDim.type);
  EXPECT_EQ(2, pDecodedSubplan->para.outputDim.numColumns);
  EXPECT_EQ(0, pDecodedSubplan->para.outputDim.columns[0]);
  EXPECT_EQ(1, pDecodedSubplan->para.outputDim.columns[1]);
  EXPECT_TRUE(pDecodedSubplan->para.parentParaSuggestValid);
  EXPECT_EQ(OUTPUT_DIM_COLUMN, pDecodedSubplan->para.parentParaSuggest.type);
  EXPECT_EQ(1, pDecodedSubplan->para.parentParaSuggest.numColumns);
  EXPECT_EQ(2, pDecodedSubplan->para.parentParaSuggest.columns[0]);
  EXPECT_TRUE(pDecodedSubplan->para.isRoot);

  ASSERT_NE(nullptr, pDecodedSubplan->pNode);
  const SParaExecDesc& decodedPara = reinterpret_cast<SPhysiNode*>(pDecodedSubplan->pNode)->paraPlan.para;
  EXPECT_TRUE(decodedPara.outputDimValid);
  EXPECT_EQ(OUTPUT_DIM_TABLE, decodedPara.outputDim.type);
  EXPECT_EQ(2, decodedPara.outputDim.numColumns);
  EXPECT_EQ(0, decodedPara.outputDim.columns[0]);
  EXPECT_EQ(1, decodedPara.outputDim.columns[1]);
  EXPECT_TRUE(decodedPara.parentParaSuggestValid);
  EXPECT_EQ(OUTPUT_DIM_COLUMN, decodedPara.parentParaSuggest.type);
  EXPECT_EQ(2, decodedPara.parentParaSuggest.columns[0]);
  EXPECT_TRUE(decodedPara.isRoot);
}

TEST(PlanDecodeTest, SubplanParaOutputDimJsonRoundTrip) {
  SNode* subplanNode = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_PHYSICAL_SUBPLAN, &subplanNode));
  NodePtr subplan(subplanNode, nodesDestroyNode);
  auto* pSubplan = reinterpret_cast<SSubplan*>(subplanNode);

  SNode* aggNode = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_PHYSICAL_PLAN_HASH_AGG, &aggNode));
  pSubplan->pNode = reinterpret_cast<SPhysiNode*>(aggNode);

  SParaExecDesc& para = reinterpret_cast<SPhysiNode*>(aggNode)->paraPlan.para;
  para.enabled = true;
  para.inputType = PARA_EXEC_TABLE;
  para.inputMethod = PARA_METHOD_RANGE;
  para.maxParaCount = 4;
  para.outputMode = OUTPUT_SHARD_NONE;
  para.fetchMode = PARA_FETCH_SINGLE;
  para.outputDimValid = true;
  para.outputDim.type = OUTPUT_DIM_TABLE;
  para.outputDim.numColumns = 2;
  para.outputDim.columns[0] = 3;
  para.outputDim.columns[1] = 4;
  para.parentParaSuggestValid = true;
  para.parentParaSuggest.type = OUTPUT_DIM_COLUMN;
  para.parentParaSuggest.numColumns = 1;
  para.parentParaSuggest.columns[0] = 5;
  para.isRoot = true;
  pSubplan->para = para;

  char*   json = nullptr;
  int32_t len = 0;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesNodeToString(subplanNode, false, &json, &len));
  SNode* decoded = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesStringToNode(json, &decoded));
  taosMemoryFree(json);
  NodePtr decodedPlan(decoded, nodesDestroyNode);

  auto* pDecodedSubplan = reinterpret_cast<SSubplan*>(decoded);
  EXPECT_TRUE(pDecodedSubplan->para.outputDimValid);
  EXPECT_EQ(OUTPUT_DIM_TABLE, pDecodedSubplan->para.outputDim.type);
  EXPECT_EQ(2, pDecodedSubplan->para.outputDim.numColumns);
  EXPECT_EQ(3, pDecodedSubplan->para.outputDim.columns[0]);
  EXPECT_EQ(4, pDecodedSubplan->para.outputDim.columns[1]);
  EXPECT_TRUE(pDecodedSubplan->para.parentParaSuggestValid);
  EXPECT_EQ(OUTPUT_DIM_COLUMN, pDecodedSubplan->para.parentParaSuggest.type);
  EXPECT_EQ(5, pDecodedSubplan->para.parentParaSuggest.columns[0]);
  EXPECT_TRUE(pDecodedSubplan->para.isRoot);

  ASSERT_NE(nullptr, pDecodedSubplan->pNode);
  const SParaExecDesc& decodedPara = reinterpret_cast<SPhysiNode*>(pDecodedSubplan->pNode)->paraPlan.para;
  EXPECT_TRUE(decodedPara.outputDimValid);
  EXPECT_EQ(OUTPUT_DIM_TABLE, decodedPara.outputDim.type);
  EXPECT_EQ(2, decodedPara.outputDim.numColumns);
  EXPECT_EQ(4, decodedPara.outputDim.columns[1]);
  EXPECT_TRUE(decodedPara.parentParaSuggestValid);
  EXPECT_EQ(5, decodedPara.parentParaSuggest.columns[0]);
  EXPECT_TRUE(decodedPara.isRoot);
}

TEST(PlanDecodeTest, LegacySubplanTreeRoundTrip) {
  std::string json = legacyPlanJson(1, 1);
  SNode* pDecoded = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesStringToNode(json.c_str(), &pDecoded));
  NodePtr decoded(pDecoded, nodesDestroyNode);
  auto* pPlan = reinterpret_cast<SQueryPlan*>(pDecoded);
  EXPECT_EQ(5, pPlan->numOfSubplans);
  EXPECT_EQ(3, LIST_LENGTH(pPlan->pSubplans));
  auto* pRoot = reinterpret_cast<SSubplan*>(nodesListGetNode(
      reinterpret_cast<SNodeListNode*>(nodesListGetNode(pPlan->pSubplans, 0))->pNodeList, 0));
  EXPECT_EQ(2, LIST_LENGTH(pRoot->pChildren));
}

TEST(PlanDecodeTest, InvalidLegacySubplanLevelsReturnNull) {
  for (const auto& json : {legacyPlanJson(-1, 1), legacyPlanJson(2, 1), legacyPlanJson(1, 4)}) {
    SNode* pDecoded = reinterpret_cast<SNode*>(1);
    EXPECT_EQ(TSDB_CODE_INVALID_JSON_FORMAT, nodesStringToNode(json.c_str(), &pDecoded));
    EXPECT_EQ(nullptr, pDecoded);
  }
}

TEST(PlanDecodeTest, PartialLegacySubplanTransferFailureReturnsNull) {
  std::string json = legacyPlanJson(1, 1);
  for (int32_t count = 0; count < 5; ++count) {
    SCOPED_TRACE(count);
    nodesTestSetSubplanAppendFailAfter(count);
    SNode* pDecoded = reinterpret_cast<SNode*>(1);
    EXPECT_EQ(TSDB_CODE_OUT_OF_MEMORY, nodesStringToNode(json.c_str(), &pDecoded));
    EXPECT_EQ(nullptr, pDecoded);
    nodesTestSetSubplanAppendFailAfter(-1);
  }
}

}  // namespace

TEST(PlanDecodeTest, Influx18ReferenceSurvivesCloneJsonAndTlv) {
  for (bool withBinding : {false, true}) {
    SNode* raw = nullptr;
    ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_EXTERNAL_TABLE, &raw));
    NodePtr source(raw, nodesDestroyNode);
    auto* table = reinterpret_cast<SExtTableNode*>(raw);
    if (withBinding) {
      tstrncpy(table->influxRp, "KeepCase", sizeof(table->influxRp));
      ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_COLUMN, &table->pSeriesCondition));
      tstrncpy(reinterpret_cast<SColumnNode*>(table->pSeriesCondition)->colName, "site", TSDB_COL_NAME_LEN);
      SNode* column = nullptr;
      ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_COLUMN, &column));
      auto* tag = reinterpret_cast<SColumnNode*>(column);
      tstrncpy(tag->colName, "site", sizeof(tag->colName));
      tag->node.resType.type = TSDB_DATA_TYPE_VARCHAR;
      tag->colType = COLUMN_TYPE_TAG;
      ASSERT_EQ(TSDB_CODE_SUCCESS, nodesListMakeStrictAppend(&table->pInfluxSchema, column));
    }
    for (int mode : {0, 1, 2}) {
      SNode* copy = nullptr;
      if (mode == 0) {
        ASSERT_EQ(TSDB_CODE_SUCCESS, nodesCloneNode(raw, &copy));
      } else if (mode == 1) {
        std::string json = saveJson(raw);
        ASSERT_EQ(TSDB_CODE_SUCCESS, nodesStringToNode(json.c_str(), &copy));
      } else {
        char* msg = nullptr;
        int32_t len = 0;
        ASSERT_EQ(TSDB_CODE_SUCCESS, nodesNodeToMsg(raw, &msg, &len));
        int32_t code = nodesMsgToNode(msg, len, &copy);
        taosMemoryFree(msg);
        ASSERT_EQ(TSDB_CODE_SUCCESS, code);
      }
      NodePtr owner(copy, nodesDestroyNode);
      auto* decoded = reinterpret_cast<SExtTableNode*>(copy);
      ASSERT_NE(nullptr, decoded);
      EXPECT_STREQ(withBinding ? "KeepCase" : "", decoded->influxRp);
      EXPECT_EQ(withBinding, decoded->pSeriesCondition != nullptr);
      EXPECT_EQ(withBinding ? 1 : 0, LIST_LENGTH(decoded->pInfluxSchema));
      if (withBinding) {
        EXPECT_NE(table->pSeriesCondition, decoded->pSeriesCondition);
        auto* tag = reinterpret_cast<SColumnNode*>(nodesListGetNode(decoded->pInfluxSchema, 0));
        EXPECT_STREQ("site", tag->colName);
        EXPECT_EQ(COLUMN_TYPE_TAG, tag->colType);
        EXPECT_EQ(TSDB_DATA_TYPE_VARCHAR, tag->node.resType.type);
      }
    }
  }
}

TEST(PlanDecodeTest, ExternalTableJsonChecksStringBounds) {
  SNode* raw = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_EXTERNAL_TABLE, &raw));
  NodePtr source(raw, nodesDestroyNode);
  auto* table = reinterpret_cast<SExtTableNode*>(raw);
  tstrncpy(table->influxRp, "rp", sizeof(table->influxRp));
  const struct {
    const char* name;
    size_t capacity;
  } fields[] = {
      {"DbName", sizeof(table->table.dbName)}, {"TableName", sizeof(table->table.tableName)},
      {"SourceName", sizeof(table->sourceName)}, {"SchemaName", sizeof(table->schemaName)},
      {"SrcHost", sizeof(table->srcHost)}, {"SrcUser", sizeof(table->srcUser)},
      {"SrcDatabase", sizeof(table->srcDatabase)}, {"SrcSchema", sizeof(table->srcSchema)},
      {"SrcOptions", sizeof(table->srcOptions)}, {"RemoteTableName", sizeof(table->remoteTableName)},
      {"InfluxRp", sizeof(table->influxRp)},
  };
  const std::string original = saveJson(raw);
  for (const auto& field : fields) {
    SCOPED_TRACE(field.name);
    for (size_t length : {field.capacity - 1, field.capacity}) {
      SCOPED_TRACE(length);
      std::string json = original;
      const std::string marker = std::string("\"") + field.name + "\":\"";
      size_t begin = json.find(marker);
      ASSERT_NE(std::string::npos, begin);
      begin += marker.size();
      size_t end = json.find('"', begin);
      ASSERT_NE(std::string::npos, end);
      const std::string value(length, 'x');
      json.replace(begin, end - begin, value);
      SNode* copy = nullptr;
      int32_t code = nodesStringToNode(json.c_str(), &copy);
      NodePtr owner(copy, nodesDestroyNode);
      if (length < field.capacity) {
        ASSERT_EQ(TSDB_CODE_SUCCESS, code);
        ASSERT_NE(nullptr, copy);
        EXPECT_NE(std::string::npos, saveJson(copy).find(marker + value + "\""));
      } else {
        EXPECT_EQ(TSDB_CODE_OUT_OF_MEMORY, code);
        EXPECT_EQ(nullptr, copy);
      }
    }
  }
}

TEST(PlanDecodeTest, ExternalTableJsonKeepsFirstErrorAndAcceptsMissingFlags) {
  SNode* raw = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_EXTERNAL_TABLE, &raw));
  NodePtr source(raw, nodesDestroyNode);
  auto* table = reinterpret_cast<SExtTableNode*>(raw);
  tstrncpy(table->influxRp, "rp", sizeof(table->influxRp));
  const std::string original = saveJson(raw);
  for (const char* name : {"SrcNameFromPath", "NsFromPathOnly"}) {
    SCOPED_TRACE(name);
    const std::string marker = std::string("\"") + name + "\":false";
    size_t begin = original.find(marker);
    ASSERT_NE(std::string::npos, begin);
    for (bool missing : {true, false}) {
      SCOPED_TRACE(missing);
      std::string json = original;
      if (missing) {
        ASSERT_EQ(',', json[begin + marker.size()]);
        json.erase(begin, marker.size() + 1);
      } else {
        json.replace(begin, marker.size(), std::string("\"") + name + "\":\"false\"");
        const std::string rp = "\"InfluxRp\":\"rp\"";
        size_t rpBegin = json.find(rp);
        ASSERT_NE(std::string::npos, rpBegin);
        json.replace(rpBegin, rp.size(), "\"InfluxRp\":\"" +
                     std::string(sizeof(table->influxRp), 'x') + "\"");
      }
      SNode* copy = nullptr;
      int32_t code = nodesStringToNode(json.c_str(), &copy);
      NodePtr owner(copy, nodesDestroyNode);
      if (missing) {
        ASSERT_EQ(TSDB_CODE_SUCCESS, code);
        ASSERT_NE(nullptr, copy);
        auto* decoded = reinterpret_cast<SExtTableNode*>(copy);
        EXPECT_FALSE(decoded->srcNameFromPath);
        EXPECT_FALSE(decoded->nsFromPathOnly);
      } else {
        EXPECT_EQ(TSDB_CODE_FAILED, code);
        EXPECT_EQ(nullptr, copy);
      }
    }
  }
}

template <typename Plan>
static void checkSubqueryDependencies(ENodeType type) {
  SNode* raw = nullptr;
  ASSERT_EQ(nodesMakeNode(type, &raw), TSDB_CODE_SUCCESS);
  NodePtr source(raw, nodesDestroyNode);
  auto* plan = reinterpret_cast<Plan*>(raw);
  for (bool known : {false, true}) {
    plan->subqueryDepsKnown = known;
    for (int32_t count : {0, 2}) {
      taosArrayDestroy(plan->pSubqueryDeps);
      plan->pSubqueryDeps = taosArrayInit(2, sizeof(int32_t));
      ASSERT_NE(plan->pSubqueryDeps, nullptr);
      for (int32_t i = 0; i < count; ++i) {
        int32_t dependency = i * 3;
        ASSERT_NE(taosArrayPush(plan->pSubqueryDeps, &dependency), nullptr);
      }
      for (bool json : {false, true}) {
        SNode* decodedRaw = nullptr;
        if (json) {
          ASSERT_EQ(nodesStringToNode(saveJson(raw).c_str(), &decodedRaw), TSDB_CODE_SUCCESS);
        } else {
          char* msg = nullptr;
          int32_t len = 0;
          ASSERT_EQ(nodesNodeToMsg(raw, &msg, &len), TSDB_CODE_SUCCESS);
          int32_t code = nodesMsgToNode(msg, len, &decodedRaw);
          taosMemoryFree(msg);
          ASSERT_EQ(code, TSDB_CODE_SUCCESS);
        }
        NodePtr decoded(decodedRaw, nodesDestroyNode);
        auto* copy = reinterpret_cast<Plan*>(decodedRaw);
        EXPECT_EQ(copy->subqueryDepsKnown, known);
        ASSERT_EQ(taosArrayGetSize(copy->pSubqueryDeps), known ? count : 0);
        if (known && count > 0) EXPECT_EQ(*static_cast<int32_t*>(taosArrayGet(copy->pSubqueryDeps, 1)), 3);
      }
    }
  }
}

TEST(PlanDecodeTest, SubqueryDependenciesSurviveJsonAndTlv) {
  checkSubqueryDependencies<SQueryPlan>(QUERY_NODE_PHYSICAL_PLAN);
}

TEST(PlanDecodeTest, TaskDependenciesSurviveJsonAndTlv) {
  checkSubqueryDependencies<SSubplan>(QUERY_NODE_PHYSICAL_SUBPLAN);
}

TEST(PlanDecodeTest, ThetaJoinSortKeysSurviveJsonTlvAndClone) {
  NodePtr source = makeJoin(QUERY_NODE_PHYSICAL_PLAN_THETA_JOIN, JOIN_TYPE_LEFT, JOIN_STYPE_OUTER);
  auto*   pJoin = reinterpret_cast<SThetaJoinPhysiNode*>(source.get());
  pJoin->leftPrimSlotId = 11;
  pJoin->rightPrimSlotId = 22;

  auto makeCol = [](int64_t blockId, int32_t slotId, uint8_t type, int32_t bytes) -> SNode* {
    SNode* pColRaw = nullptr;
    EXPECT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_COLUMN, &pColRaw));
    auto* pCol = reinterpret_cast<SColumnNode*>(pColRaw);
    pCol->dataBlockId = blockId;
    pCol->slotId = slotId;
    pCol->node.resType.type = type;
    pCol->node.resType.bytes = bytes;
    return pColRaw;
  };

  ASSERT_EQ(TSDB_CODE_SUCCESS,
            nodesListMakeStrictAppend(&pJoin->pOnLeft, makeCol(11, 1, TSDB_DATA_TYPE_FLOAT, sizeof(float))));
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            nodesListMakeStrictAppend(&pJoin->pOnRight, makeCol(22, 2, TSDB_DATA_TYPE_DOUBLE, sizeof(double))));

  SNode* pCondRaw = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_OPERATOR, &pCondRaw));
  auto* pCond = reinterpret_cast<SOperatorNode*>(pCondRaw);
  pCond->opType = OP_TYPE_EQUAL;
  pCond->pLeft = makeCol(33, 0, TSDB_DATA_TYPE_FLOAT, sizeof(float));
  pCond->pRight = makeCol(33, 1, TSDB_DATA_TYPE_DOUBLE, sizeof(double));
  pJoin->pFullOnCond = pCondRaw;

  for (int32_t i = 0; i < 2; ++i) {
    SNode* pTargetRaw = nullptr;
    ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_TARGET, &pTargetRaw));
    auto* pTarget = reinterpret_cast<STargetNode*>(pTargetRaw);
    pTarget->slotId = i;
    pTarget->pExpr = makeCol(i == 0 ? 11 : 22, i + 1, i == 0 ? TSDB_DATA_TYPE_FLOAT : TSDB_DATA_TYPE_DOUBLE,
                             i == 0 ? sizeof(float) : sizeof(double));
    ASSERT_EQ(TSDB_CODE_SUCCESS, nodesListMakeStrictAppend(&pJoin->pTargets, pTargetRaw));
  }

  auto verify = [&](const SNode* pCopyRaw, bool expectDistinctPtrs) {
    ASSERT_NE(nullptr, pCopyRaw);
    EXPECT_EQ(QUERY_NODE_PHYSICAL_PLAN_THETA_JOIN, nodeType(pCopyRaw));
    const auto* pCopy = reinterpret_cast<const SThetaJoinPhysiNode*>(pCopyRaw);
    EXPECT_EQ(JOIN_TYPE_LEFT, pCopy->joinType);
    EXPECT_EQ(JOIN_STYPE_OUTER, pCopy->subType);
    EXPECT_EQ(11, pCopy->leftPrimSlotId);
    EXPECT_EQ(22, pCopy->rightPrimSlotId);
    ASSERT_EQ(1, LIST_LENGTH(pCopy->pOnLeft));
    ASSERT_EQ(1, LIST_LENGTH(pCopy->pOnRight));
    ASSERT_EQ(2, LIST_LENGTH(pCopy->pTargets));
    ASSERT_NE(nullptr, pCopy->pFullOnCond);
    EXPECT_EQ(QUERY_NODE_OPERATOR, nodeType(pCopy->pFullOnCond));
    if (expectDistinctPtrs) {
      EXPECT_NE(pJoin->pOnLeft, pCopy->pOnLeft);
      EXPECT_NE(pJoin->pOnRight, pCopy->pOnRight);
      EXPECT_NE(pJoin->pFullOnCond, pCopy->pFullOnCond);
      EXPECT_NE(pJoin->pTargets, pCopy->pTargets);
    }
    const auto* pLeftKey = reinterpret_cast<const SColumnNode*>(nodesListGetNode(pCopy->pOnLeft, 0));
    const auto* pRightKey = reinterpret_cast<const SColumnNode*>(nodesListGetNode(pCopy->pOnRight, 0));
    EXPECT_EQ(11, pLeftKey->dataBlockId);
    EXPECT_EQ(1, pLeftKey->slotId);
    EXPECT_EQ(TSDB_DATA_TYPE_FLOAT, pLeftKey->node.resType.type);
    EXPECT_EQ(22, pRightKey->dataBlockId);
    EXPECT_EQ(2, pRightKey->slotId);
    EXPECT_EQ(TSDB_DATA_TYPE_DOUBLE, pRightKey->node.resType.type);
  };

  SNode* pCloned = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesCloneNode(source.get(), &pCloned));
  NodePtr clonedOwner(pCloned, nodesDestroyNode);
  verify(pCloned, true);

  SNode* pFromJson = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesStringToNode(saveJson(source.get()).c_str(), &pFromJson));
  NodePtr jsonOwner(pFromJson, nodesDestroyNode);
  verify(pFromJson, false);

  char*   pMsg = nullptr;
  int32_t len = 0;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesNodeToMsg(source.get(), &pMsg, &len));
  SNode*  pFromTlv = nullptr;
  int32_t code = nodesMsgToNode(pMsg, len, &pFromTlv);
  taosMemoryFree(pMsg);
  ASSERT_EQ(TSDB_CODE_SUCCESS, code);
  NodePtr tlvOwner(pFromTlv, nodesDestroyNode);
  verify(pFromTlv, false);
}

TEST(NodesVirtualScanPlanTest, PrunedDataScanFlagRoundTripsAndDefaultsOff) {
  SNode* raw = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_PHYSICAL_PLAN_VIRTUAL_TABLE_SCAN, &raw));
  ASSERT_NE(nullptr, raw);
  NodePtr source(raw, nodesDestroyNode);
  reinterpret_cast<SVirtualScanPhysiNode*>(raw)->prunedDataScan = true;

  const std::string json = saveJson(raw);
  EXPECT_NE(std::string::npos, json.find("\"prunedDataScan\":true"));
  size_t pos = json.find("\"prunedDataScan\":");
  ASSERT_NE(std::string::npos, pos);

  SNode* decodedRaw = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesStringToNode(json.c_str(), &decodedRaw));
  ASSERT_NE(nullptr, decodedRaw);
  NodePtr decoded(decodedRaw, nodesDestroyNode);
  EXPECT_TRUE(reinterpret_cast<SVirtualScanPhysiNode*>(decodedRaw)->prunedDataScan);

  SNode* clonedRaw = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesCloneNode(raw, &clonedRaw));
  ASSERT_NE(nullptr, clonedRaw);
  NodePtr cloned(clonedRaw, nodesDestroyNode);
  EXPECT_TRUE(reinterpret_cast<SVirtualScanPhysiNode*>(clonedRaw)->prunedDataScan);

  // TLV (sub-query templates / scheduler plans) must carry the flag too.
  char*   pMsg = nullptr;
  int32_t len = 0;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesNodeToMsg(raw, &pMsg, &len));
  SNode*  pFromTlv = nullptr;
  int32_t tlvCode = nodesMsgToNode(pMsg, len, &pFromTlv);
  taosMemoryFree(pMsg);
  ASSERT_EQ(TSDB_CODE_SUCCESS, tlvCode);
  NodePtr tlvOwner(pFromTlv, nodesDestroyNode);
  EXPECT_TRUE(reinterpret_cast<SVirtualScanPhysiNode*>(pFromTlv)->prunedDataScan);

  // A plan serialized before the flag existed keeps the full-layout behavior.
  SNode* legacyRaw = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_PHYSICAL_PLAN_VIRTUAL_TABLE_SCAN, &legacyRaw));
  ASSERT_NE(nullptr, legacyRaw);
  NodePtr legacy(legacyRaw, nodesDestroyNode);
  const std::string legacyJson = saveJson(legacyRaw);
  EXPECT_EQ(std::string::npos, legacyJson.find("prunedDataScan"));

  SNode* legacyDecodedRaw = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesStringToNode(legacyJson.c_str(), &legacyDecodedRaw));
  ASSERT_NE(nullptr, legacyDecodedRaw);
  NodePtr legacyDecoded(legacyDecodedRaw, nodesDestroyNode);
  EXPECT_FALSE(reinterpret_cast<SVirtualScanPhysiNode*>(legacyDecodedRaw)->prunedDataScan);

  // TLV from an encoder that never writes the field keeps the default too.
  char*   pLegacyMsg = nullptr;
  int32_t legacyLen = 0;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesNodeToMsg(legacyRaw, &pLegacyMsg, &legacyLen));
  SNode*  pLegacyFromTlv = nullptr;
  int32_t legacyTlvCode = nodesMsgToNode(pLegacyMsg, legacyLen, &pLegacyFromTlv);
  taosMemoryFree(pLegacyMsg);
  ASSERT_EQ(TSDB_CODE_SUCCESS, legacyTlvCode);
  NodePtr legacyTlvOwner(pLegacyFromTlv, nodesDestroyNode);
  EXPECT_FALSE(reinterpret_cast<SVirtualScanPhysiNode*>(pLegacyFromTlv)->prunedDataScan);
}

TEST(NodesVirtualScanPlanTest, LogicPrunedDataScanFlagRoundTripsAndDefaultsOff) {
  SNode* raw = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_LOGIC_PLAN_VIRTUAL_TABLE_SCAN, &raw));
  ASSERT_NE(nullptr, raw);
  NodePtr source(raw, nodesDestroyNode);
  reinterpret_cast<SVirtualScanLogicNode*>(raw)->prunedDataScan = true;

  const std::string json = saveJson(raw);
  ASSERT_NE(std::string::npos, json.find("\"prunedDataScan\":true"));

  SNode* decodedRaw = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesStringToNode(json.c_str(), &decodedRaw));
  ASSERT_NE(nullptr, decodedRaw);
  NodePtr decoded(decodedRaw, nodesDestroyNode);
  EXPECT_TRUE(reinterpret_cast<SVirtualScanLogicNode*>(decodedRaw)->prunedDataScan);

  SNode* clonedRaw = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesCloneNode(raw, &clonedRaw));
  ASSERT_NE(nullptr, clonedRaw);
  NodePtr cloned(clonedRaw, nodesDestroyNode);
  EXPECT_TRUE(reinterpret_cast<SVirtualScanLogicNode*>(clonedRaw)->prunedDataScan);

  SNode* legacyRaw = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_LOGIC_PLAN_VIRTUAL_TABLE_SCAN, &legacyRaw));
  ASSERT_NE(nullptr, legacyRaw);
  NodePtr legacy(legacyRaw, nodesDestroyNode);
  const std::string legacyJson = saveJson(legacyRaw);
  EXPECT_EQ(std::string::npos, legacyJson.find("prunedDataScan"));

  SNode* legacyDecodedRaw = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesStringToNode(legacyJson.c_str(), &legacyDecodedRaw));
  ASSERT_NE(nullptr, legacyDecodedRaw);
  NodePtr legacyDecoded(legacyDecodedRaw, nodesDestroyNode);
  EXPECT_FALSE(reinterpret_cast<SVirtualScanLogicNode*>(legacyDecodedRaw)->prunedDataScan);
}
