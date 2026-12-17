#include <gtest/gtest.h>

#include "nodes.h"
#include "os.h"
#include "querynodes.h"
#include "systable.h"
#include "syscond.h"

namespace {

const SSysDbTableSchema kSchema[] = {
    {"db_name", TSDB_DATA_TYPE_VARCHAR, 64, true},
    {"table_name", TSDB_DATA_TYPE_VARCHAR, 192, true},
    {"stable_name", TSDB_DATA_TYPE_VARCHAR, 192, true},
    {"uid", TSDB_DATA_TYPE_BIGINT, 8, true},
    {"create_time", TSDB_DATA_TYPE_TIMESTAMP, 8, true},
};
const SSysTableMeta kMeta = {"ins_test", kSchema, 5, true, 0};

SNode* colNode(const char* name, int32_t type) {
  SNode* p = NULL;
  EXPECT_EQ(nodesMakeNode(QUERY_NODE_COLUMN, &p), TSDB_CODE_SUCCESS);
  SColumnNode* c = (SColumnNode*)p;
  tstrncpy(c->colName, name, sizeof(c->colName));
  c->node.resType.type = type;
  c->node.resType.bytes = type == TSDB_DATA_TYPE_BIGINT ? 8 : 192;
  return p;
}

SNode* strValue(const char* v) {
  SNode* p = NULL;
  EXPECT_EQ(nodesMakeNode(QUERY_NODE_VALUE, &p), TSDB_CODE_SUCCESS);
  SValueNode* n = (SValueNode*)p;
  n->node.resType.type = TSDB_DATA_TYPE_VARCHAR;
  size_t len = strlen(v);
  n->datum.p = (char*)taosMemoryMalloc(VARSTR_HEADER_SIZE + len + 1);
  EXPECT_NE(n->datum.p, nullptr);
  memset(n->datum.p, 0, VARSTR_HEADER_SIZE + len + 1);
  varDataSetLen(n->datum.p, len);
  memcpy(varDataVal(n->datum.p), v, len);
  n->node.resType.bytes = (int32_t)len;
  return p;
}

SNode* intValue(int64_t v) {
  SNode* p = NULL;
  EXPECT_EQ(nodesMakeNode(QUERY_NODE_VALUE, &p), TSDB_CODE_SUCCESS);
  SValueNode* n = (SValueNode*)p;
  n->node.resType.type = TSDB_DATA_TYPE_BIGINT;
  n->node.resType.bytes = 8;
  n->typeData = v;
  return p;
}

SNode* doubleValue(double v) {
  SNode* p = NULL;
  EXPECT_EQ(nodesMakeNode(QUERY_NODE_VALUE, &p), TSDB_CODE_SUCCESS);
  SValueNode* n = (SValueNode*)p;
  n->node.resType.type = TSDB_DATA_TYPE_DOUBLE;
  n->node.resType.bytes = 8;
  memcpy(&n->typeData, &v, sizeof(v));
  return p;
}

SNode* opNode(EOperatorType op, SNode* left, SNode* right) {
  SNode* p = NULL;
  EXPECT_EQ(nodesMakeNode(QUERY_NODE_OPERATOR, &p), TSDB_CODE_SUCCESS);
  SOperatorNode* n = (SOperatorNode*)p;
  n->opType = op;
  n->pLeft = left;
  n->pRight = right;
  n->node.resType.type = TSDB_DATA_TYPE_BOOL;
  n->node.resType.bytes = sizeof(bool);
  return p;
}

SNode* andNode(SNode* a, SNode* b) {
  SNode* p = NULL;
  EXPECT_EQ(nodesMakeNode(QUERY_NODE_LOGIC_CONDITION, &p), TSDB_CODE_SUCCESS);
  SLogicConditionNode* n = (SLogicConditionNode*)p;
  n->condType = LOGIC_COND_TYPE_AND;
  EXPECT_EQ(nodesMakeList(&n->pParameterList), TSDB_CODE_SUCCESS);
  EXPECT_EQ(nodesListStrictAppend(n->pParameterList, a), TSDB_CODE_SUCCESS);
  EXPECT_EQ(nodesListStrictAppend(n->pParameterList, b), TSDB_CODE_SUCCESS);
  n->node.resType.type = TSDB_DATA_TYPE_BOOL;
  return p;
}

SNode* orNode(SNode* a, SNode* b) {
  SNode* p = andNode(a, b);
  ((SLogicConditionNode*)p)->condType = LOGIC_COND_TYPE_OR;
  return p;
}

SNode* inNode(const char* col, const char* const* vals, int32_t n) {
  SNode*     pLeft = colNode(col, TSDB_DATA_TYPE_VARCHAR);
  SNodeList* pList = NULL;
  EXPECT_EQ(nodesMakeList(&pList), TSDB_CODE_SUCCESS);
  for (int32_t i = 0; i < n; ++i) {
    EXPECT_EQ(nodesListStrictAppend(pList, strValue(vals[i])), TSDB_CODE_SUCCESS);
  }
  SNode* pListNode = NULL;
  EXPECT_EQ(nodesMakeNode(QUERY_NODE_NODE_LIST, &pListNode), TSDB_CODE_SUCCESS);
  SNodeListNode* pNL = (SNodeListNode*)pListNode;
  pNL->node.resType.type = TSDB_DATA_TYPE_VARCHAR;
  pNL->pNodeList = pList;
  return opNode(OP_TYPE_IN, pLeft, pListNode);
}

}  // namespace

TEST(sysCondTest, extract_eq_and_eval) {
  SSysTableCond cond = {0};
  SNode*        p = opNode(OP_TYPE_EQUAL, colNode("table_name", TSDB_DATA_TYPE_VARCHAR), strValue("t1"));
  ASSERT_EQ(sysCondExtract(p, &kMeta, false, &cond), TSDB_CODE_SUCCESS);
  ASSERT_EQ(cond.nUnits, 1);
  ASSERT_EQ(cond.units[0].colId, 2);

  char v[256] = {0};
  STR_TO_VARSTR(v, "t1");
  EXPECT_TRUE(sysCondKeep(&cond, 2, v));
  STR_TO_VARSTR(v, "t2");
  EXPECT_FALSE(sysCondKeep(&cond, 2, v));

  sysCondDestroy(&cond);
  nodesDestroyNode(p);
}

TEST(sysCondTest, scalar_mode_extracts_nothing) {
  SSysTableCond cond = {0};
  SNode*        p = opNode(OP_TYPE_EQUAL, colNode("table_name", TSDB_DATA_TYPE_VARCHAR), strValue("t1"));
  ASSERT_EQ(sysCondExtract(p, &kMeta, true, &cond), TSDB_CODE_SUCCESS);
  EXPECT_EQ(cond.nUnits, 0);
  sysCondDestroy(&cond);
  nodesDestroyNode(p);
}

TEST(sysCondTest, not_equal_is_not_extracted) {
  SSysTableCond cond = {0};
  SNode*        p = opNode(OP_TYPE_NOT_EQUAL, colNode("table_name", TSDB_DATA_TYPE_VARCHAR), strValue("t1"));
  ASSERT_EQ(sysCondExtract(p, &kMeta, false, &cond), TSDB_CODE_SUCCESS);
  EXPECT_EQ(cond.nUnits, 0);
  sysCondDestroy(&cond);
  nodesDestroyNode(p);
}

TEST(sysCondTest, name_list_and_single_eq) {
  SSysTableCond cond = {0};
  SNode*        p = opNode(OP_TYPE_EQUAL, colNode("stable_name", TSDB_DATA_TYPE_VARCHAR), strValue("s1"));
  ASSERT_EQ(sysCondExtract(p, &kMeta, false, &cond), TSDB_CODE_SUCCESS);

  char out[256] = {0};
  EXPECT_TRUE(sysCondGetEqString(&cond, 3, out, sizeof(out)));
  EXPECT_STREQ(out, "s1");

  SArray* names = sysCondGetNameList(&cond, 3);
  ASSERT_NE(names, nullptr);
  ASSERT_EQ(taosArrayGetSize(names), 1);
  EXPECT_STREQ(*(char**)taosArrayGet(names, 0), "s1");
  taosArrayDestroyEx(names, sysCondNameValueFree);

  sysCondDestroy(&cond);
  nodesDestroyNode(p);
}

TEST(sysCondTest, in_units_and_name_list) {
  const char* vals[] = {"s1", "s2"};
  SSysTableCond cond = {0};
  SNode*        p = inNode("stable_name", vals, 2);
  ASSERT_EQ(sysCondExtract(p, &kMeta, false, &cond), TSDB_CODE_SUCCESS);
  ASSERT_EQ(cond.nUnits, 1);
  ASSERT_EQ(cond.units[0].opType, OP_TYPE_IN);

  char v[256] = {0};
  STR_TO_VARSTR(v, "s2");
  EXPECT_TRUE(sysCondKeep(&cond, 3, v));
  STR_TO_VARSTR(v, "s3");
  EXPECT_FALSE(sysCondKeep(&cond, 3, v));

  SArray* names = sysCondGetNameList(&cond, 3);
  ASSERT_NE(names, nullptr);
  EXPECT_EQ(taosArrayGetSize(names), 2);
  taosArrayDestroyEx(names, sysCondNameValueFree);

  sysCondDestroy(&cond);
  nodesDestroyNode(p);
}

TEST(sysCondTest, top_level_or_folds_to_in) {
  SSysTableCond cond = {0};
  SNode*        p = orNode(opNode(OP_TYPE_EQUAL, colNode("stable_name", TSDB_DATA_TYPE_VARCHAR), strValue("s1")),
                           opNode(OP_TYPE_EQUAL, colNode("stable_name", TSDB_DATA_TYPE_VARCHAR), strValue("s2")));
  ASSERT_EQ(sysCondExtract(p, &kMeta, false, &cond), TSDB_CODE_SUCCESS);
  ASSERT_EQ(cond.nUnits, 1);
  EXPECT_EQ(cond.units[0].opType, OP_TYPE_IN);

  char v[256] = {0};
  STR_TO_VARSTR(v, "s2");
  EXPECT_TRUE(sysCondKeep(&cond, 3, v));
  STR_TO_VARSTR(v, "s3");
  EXPECT_FALSE(sysCondKeep(&cond, 3, v));

  sysCondDestroy(&cond);
  nodesDestroyNode(p);
}

TEST(sysCondTest, or_fold_skips_double_columns) {
  // Raw-bit IN hashing disagrees with numeric compare for -0.0/0.0 and NaN,
  // so OR fold must not extract a DOUBLE column; left to the block filter.
  const SSysDbTableSchema schema[] = {
      {"ratio", TSDB_DATA_TYPE_DOUBLE, 8, true},
  };
  const SSysTableMeta meta = {"ins_float_test", schema, 1, true, 0};
  SSysTableCond cond = {0};
  SNode*        p = orNode(opNode(OP_TYPE_EQUAL, colNode("ratio", TSDB_DATA_TYPE_DOUBLE), doubleValue(0.0)),
                           opNode(OP_TYPE_EQUAL, colNode("ratio", TSDB_DATA_TYPE_DOUBLE), doubleValue(1.0)));
  ASSERT_EQ(sysCondExtract(p, &meta, false, &cond), TSDB_CODE_SUCCESS);
  EXPECT_EQ(cond.nUnits, 0);
  sysCondDestroy(&cond);
  nodesDestroyNode(p);
}

TEST(sysCondTest, fixed_type_eq) {
  SSysTableCond cond = {0};
  SNode*        p = opNode(OP_TYPE_EQUAL, colNode("uid", TSDB_DATA_TYPE_BIGINT), intValue(42));
  ASSERT_EQ(sysCondExtract(p, &kMeta, false, &cond), TSDB_CODE_SUCCESS);
  ASSERT_EQ(cond.nUnits, 1);
  int64_t v = 42;
  EXPECT_TRUE(sysCondKeep(&cond, 4, &v));
  v = 43;
  EXPECT_FALSE(sysCondKeep(&cond, 4, &v));
  sysCondDestroy(&cond);
  nodesDestroyNode(p);
}

TEST(sysCondTest, string_literal_against_fixed_column_has_no_name_list) {
  // `uid = '42'`: the literal is VARCHAR but the column is BIGINT. The converted
  // operand is a fixed-size value, so no var-length name list may be produced.
  SSysTableCond cond = {0};
  SNode*        p = opNode(OP_TYPE_EQUAL, colNode("uid", TSDB_DATA_TYPE_BIGINT), strValue("42"));
  ASSERT_EQ(sysCondExtract(p, &kMeta, false, &cond), TSDB_CODE_SUCCESS);
  ASSERT_EQ(cond.nUnits, 1);
  EXPECT_EQ(sysCondGetNameList(&cond, 4), nullptr);

  int64_t v = 42;
  EXPECT_TRUE(sysCondKeep(&cond, 4, &v));
  v = 43;
  EXPECT_FALSE(sysCondKeep(&cond, 4, &v));
  sysCondDestroy(&cond);
  nodesDestroyNode(p);
}

TEST(sysCondTest, numeric_literal_against_string_column_builds_name_list) {
  // `table_name = 123`: the literal is numeric but the column is VARCHAR. The
  // converted operand is var-length, so the name list must be built from it.
  SSysTableCond cond = {0};
  SNode*        p = opNode(OP_TYPE_EQUAL, colNode("table_name", TSDB_DATA_TYPE_VARCHAR), intValue(123));
  ASSERT_EQ(sysCondExtract(p, &kMeta, false, &cond), TSDB_CODE_SUCCESS);
  ASSERT_EQ(cond.nUnits, 1);
  SArray* names = sysCondGetNameList(&cond, 2);
  ASSERT_NE(names, nullptr);
  ASSERT_EQ(taosArrayGetSize(names), 1);
  EXPECT_STREQ(*(char**)taosArrayGet(names, 0), "123");
  taosArrayDestroyEx(names, sysCondNameValueFree);
  sysCondDestroy(&cond);
  nodesDestroyNode(p);
}

TEST(sysCondTest, string_literal_against_timestamp_column_has_no_name_list) {
  // `create_time > '2024-01-01 00:00:00'`: string literal, timestamp column.
  // The operand is converted to an 8-byte timestamp and must not be read as
  // var-length data.
  SSysTableCond cond = {0};
  SNode*        p = opNode(OP_TYPE_GREATER_THAN, colNode("create_time", TSDB_DATA_TYPE_TIMESTAMP),
                           strValue("2024-01-01 00:00:00"));
  ASSERT_EQ(sysCondExtract(p, &kMeta, false, &cond), TSDB_CODE_SUCCESS);
  ASSERT_EQ(cond.nUnits, 1);
  EXPECT_EQ(sysCondGetNameList(&cond, 5), nullptr);
  int64_t future = 4102444800000LL;  // 2100-01-01
  int64_t past = 0;
  EXPECT_TRUE(sysCondKeep(&cond, 5, &future));
  EXPECT_FALSE(sysCondKeep(&cond, 5, &past));
  sysCondDestroy(&cond);
  nodesDestroyNode(p);
}

TEST(sysCondTest, only_matching_column_units_are_evaluated) {
  SSysTableCond cond = {0};
  SNode*        p = andNode(opNode(OP_TYPE_EQUAL, colNode("table_name", TSDB_DATA_TYPE_VARCHAR), strValue("t1")),
                            opNode(OP_TYPE_EQUAL, colNode("stable_name", TSDB_DATA_TYPE_VARCHAR), strValue("s1")));
  ASSERT_EQ(sysCondExtract(p, &kMeta, false, &cond), TSDB_CODE_SUCCESS);
  ASSERT_EQ(cond.nUnits, 2);

  char v[256] = {0};
  STR_TO_VARSTR(v, "t1");
  EXPECT_TRUE(sysCondKeep(&cond, 2, v));  // only table_name units apply
  STR_TO_VARSTR(v, "s1");
  EXPECT_TRUE(sysCondKeep(&cond, 3, v));  // only stable_name units apply

  sysCondDestroy(&cond);
  nodesDestroyNode(p);
}

TEST(sysCondTest, like_filter_and_null_value) {
  SSysTableCond cond = {0};
  SNode*        p = opNode(OP_TYPE_LIKE, colNode("table_name", TSDB_DATA_TYPE_VARCHAR), strValue("ct%"));
  ASSERT_EQ(sysCondExtract(p, &kMeta, false, &cond), TSDB_CODE_SUCCESS);
  ASSERT_EQ(cond.nUnits, 1);

  char v[256] = {0};
  STR_TO_VARSTR(v, "ct1");
  EXPECT_TRUE(sysCondKeep(&cond, 2, v));
  STR_TO_VARSTR(v, "ntb1");
  EXPECT_FALSE(sysCondKeep(&cond, 2, v));
  EXPECT_FALSE(sysCondKeep(&cond, 2, NULL));  // NULL is discarded by every extracted op

  sysCondDestroy(&cond);
  nodesDestroyNode(p);
}

TEST(sysCondTest, nchar_literal_is_normalized_for_name_lookup) {
  SNode* pCol = colNode("stable_name", TSDB_DATA_TYPE_VARCHAR);
  SNode* pVal = NULL;
  ASSERT_EQ(nodesMakeNode(QUERY_NODE_VALUE, &pVal), TSDB_CODE_SUCCESS);
  SValueNode* pv = (SValueNode*)pVal;
  pv->node.resType.type = TSDB_DATA_TYPE_NCHAR;
  uint32_t ucs4 = 0x73;  // 's'
  pv->datum.p = (char*)taosMemoryMalloc(VARSTR_HEADER_SIZE + 4);
  ASSERT_NE(pv->datum.p, nullptr);
  varDataSetLen(pv->datum.p, 4);
  memcpy(varDataVal(pv->datum.p), &ucs4, 4);
  pv->node.resType.bytes = 4;

  SNode* p = opNode(OP_TYPE_EQUAL, pCol, pVal);
  SSysTableCond cond = {0};
  ASSERT_EQ(sysCondExtract(p, &kMeta, false, &cond), TSDB_CODE_SUCCESS);
  ASSERT_EQ(cond.nUnits, 1);
  SArray* names = sysCondGetNameList(&cond, 3);
  ASSERT_NE(names, nullptr);
  ASSERT_EQ(taosArrayGetSize(names), 1);
  EXPECT_STREQ(*(char**)taosArrayGet(names, 0), "s");
  taosArrayDestroyEx(names, sysCondNameValueFree);
  sysCondDestroy(&cond);
  nodesDestroyNode(p);
}

TEST(sysCondTest, eleven_value_in_is_not_extracted_even_if_called) {
  const char* vals[11] = {"v0","v1","v2","v3","v4","v5","v6","v7","v8","v9","v10"};
  SSysTableCond cond = {0};
  SNode*        p = inNode("stable_name", vals, 11);
  ASSERT_EQ(sysCondExtract(p, &kMeta, false, &cond), TSDB_CODE_SUCCESS);
  EXPECT_EQ(cond.nUnits, 0);  // the extractor enforces the <=10 limit defensively
  sysCondDestroy(&cond);
  nodesDestroyNode(p);
}
