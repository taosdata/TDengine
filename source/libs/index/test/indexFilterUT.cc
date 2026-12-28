/*
 * Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 *
 * This program is free software: you can use, redistribute, and/or modify
 * it under the terms of the GNU Affero General Public License, version 3
 * or later ("AGPL-3.0-or-later"), as published by the Free Software Foundation.
 *
 * This program is distributed in the hope that it will be useful, but WITHOUT
 * ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or FITNESS
 * FOR A PARTICULAR PURPOSE. See the GNU Affero General Public License.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program. If not, see <http://www.gnu.org/licenses/>.
 */

#include <gtest/gtest.h>

#include <vector>

#include "index.h"
#include "indexInt.h"
#include "nodes.h"
#include "querynodes.h"
#include "ttypes.h"

namespace {

typedef struct SMockMeta {
  bool    unsorted;
  int32_t calls;
} SMockMeta;

static uint64_t *pushUid(SArray *uids, uint64_t uid) { return (uint64_t *)taosArrayPush(uids, &uid); }

static void appendMockCandidates(SArray *pUids, const uint64_t *vals, int32_t n, bool unsorted) {
  if (!unsorted || n <= 1) {
    for (int32_t i = 0; i < n; i++) {
      pushUid(pUids, vals[i]);
    }
    return;
  }
  // Simulate an anomalous producer that returns unsorted candidates with duplicates.
  for (int32_t i = n - 1; i >= 0; i--) {
    pushUid(pUids, vals[i]);
  }
  pushUid(pUids, vals[0]);
  pushUid(pUids, vals[n - 1]);
}

// Mock meta API: colId 2 maps to tag t2, colId 3 maps to tag t3. Each equality probe
// returns a fixed candidate set so tests can assert the candidate contract directly,
// independent of the downstream exact tag filter.
static int32_t mockFilterTableIds(void *pVnode, SMetaFltParam *param, SArray *pUids) {
  SMockMeta *meta = (SMockMeta *)pVnode;
  meta->calls++;
  if (param->matchType != SMETA_FLT_MATCH_CMP || param->type != TSDB_DATA_TYPE_INT || param->val == NULL) {
    return -1;
  }
  int32_t v = *(const int32_t *)param->val;
  if (param->cid == 2) {
    if (v == 1) {
      static const uint64_t vals[] = {100, 200, 300};
      appendMockCandidates(pUids, vals, 3, meta->unsorted);
    } else if (v == 2) {
      static const uint64_t vals[] = {500};
      appendMockCandidates(pUids, vals, 1, meta->unsorted);
    } else if (v == 3) {
      static const uint64_t vals[] = {700};
      appendMockCandidates(pUids, vals, 1, meta->unsorted);
    }
  } else if (param->cid == 3) {
    if (v == 1) {
      static const uint64_t vals[] = {200, 300, 400};
      appendMockCandidates(pUids, vals, 3, meta->unsorted);
    } else if (v == 2) {
      static const uint64_t vals[] = {600};
      appendMockCandidates(pUids, vals, 1, meta->unsorted);
    } else if (v == 3) {
      static const uint64_t vals[] = {800};
      appendMockCandidates(pUids, vals, 1, meta->unsorted);
    }
  }
  return 0;
}

static SNode *makeTagColumn(const char *name, col_id_t colId) {
  SNode *node = NULL;
  if (nodesMakeNode(QUERY_NODE_COLUMN, &node) != TSDB_CODE_SUCCESS) return NULL;
  SColumnNode *cn = (SColumnNode *)node;
  cn->colType = COLUMN_TYPE_TAG;
  cn->colId = colId;
  cn->node.resType.type = TSDB_DATA_TYPE_INT;
  cn->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_INT].bytes;
  snprintf(cn->dbName, sizeof(cn->dbName), "%s", "db");
  snprintf(cn->colName, sizeof(cn->colName), "%s", name);
  return node;
}

static SNode *makeIntValue(int32_t value) {
  SNode *node = NULL;
  if (nodesMakeNode(QUERY_NODE_VALUE, &node) != TSDB_CODE_SUCCESS) return NULL;
  SValueNode *vn = (SValueNode *)node;
  vn->node.resType.type = TSDB_DATA_TYPE_INT;
  vn->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_INT].bytes;
  char buf[32];
  snprintf(buf, sizeof(buf), "%d", value);
  vn->literal = taosStrdup(buf);
  assignVal((char *)nodesGetValueFromNode(vn), (const char *)&value, 0, TSDB_DATA_TYPE_INT);
  return node;
}

static SNode *makeEqual(const char *colName, col_id_t colId, int32_t value) {
  SNode *left = makeTagColumn(colName, colId);
  SNode *right = makeIntValue(value);
  if (left == NULL || right == NULL) {
    nodesDestroyNode(left);
    nodesDestroyNode(right);
    return NULL;
  }
  SNode *op = NULL;
  if (nodesMakeNode(QUERY_NODE_OPERATOR, &op) != TSDB_CODE_SUCCESS) {
    nodesDestroyNode(left);
    nodesDestroyNode(right);
    return NULL;
  }
  SOperatorNode *on = (SOperatorNode *)op;
  on->opType = OP_TYPE_EQUAL;
  on->pLeft = left;
  on->pRight = right;
  on->node.resType.type = TSDB_DATA_TYPE_BOOL;
  on->node.resType.bytes = sizeof(bool);
  return op;
}

static SNode *makeInList(const char *colName, col_id_t colId, const int32_t *values, int32_t nValues) {
  SNode *left = makeTagColumn(colName, colId);
  if (left == NULL) return NULL;
  SNode *listNode = NULL;
  if (nodesMakeNode(QUERY_NODE_NODE_LIST, &listNode) != TSDB_CODE_SUCCESS) {
    nodesDestroyNode(left);
    return NULL;
  }
  SNodeListNode *ln = (SNodeListNode *)listNode;
  if (nodesMakeList(&ln->pNodeList) != TSDB_CODE_SUCCESS) {
    nodesDestroyNode(left);
    nodesDestroyNode(listNode);
    return NULL;
  }
  ln->node.resType.type = TSDB_DATA_TYPE_BOOL;
  ln->node.resType.bytes = sizeof(bool);
  for (int32_t i = 0; i < nValues; i++) {
    SNode *val = makeIntValue(values[i]);
    if (val == NULL || nodesListAppend(ln->pNodeList, val) != TSDB_CODE_SUCCESS) {
      nodesDestroyNode(val);
      nodesDestroyNode(left);
      nodesDestroyNode(listNode);
      return NULL;
    }
  }
  SNode *op = NULL;
  if (nodesMakeNode(QUERY_NODE_OPERATOR, &op) != TSDB_CODE_SUCCESS) {
    nodesDestroyNode(left);
    nodesDestroyNode(listNode);
    return NULL;
  }
  SOperatorNode *on = (SOperatorNode *)op;
  on->opType = OP_TYPE_IN;
  on->pLeft = left;
  on->pRight = listNode;
  on->node.resType.type = TSDB_DATA_TYPE_BOOL;
  on->node.resType.bytes = sizeof(bool);
  return op;
}

static SNode *makeLogic(ELogicConditionType condType, SNode **children, int32_t nChildren) {
  SNode *node = NULL;
  if (nodesMakeNode(QUERY_NODE_LOGIC_CONDITION, &node) != TSDB_CODE_SUCCESS) return NULL;
  SLogicConditionNode *ln = (SLogicConditionNode *)node;
  ln->condType = condType;
  ln->node.resType.type = TSDB_DATA_TYPE_BOOL;
  ln->node.resType.bytes = sizeof(bool);
  if (nodesMakeList(&ln->pParameterList) != TSDB_CODE_SUCCESS) {
    nodesDestroyNode(node);
    return NULL;
  }
  for (int32_t i = 0; i < nChildren; i++) {
    if (children[i] == NULL || nodesListAppend(ln->pParameterList, children[i]) != TSDB_CODE_SUCCESS) {
      nodesDestroyNode(node);
      return NULL;
    }
  }
  return node;
}

static SNode *makeAnd2(SNode *a, SNode *b) {
  SNode *children[2] = {a, b};
  SNode *node = makeLogic(LOGIC_COND_TYPE_AND, children, 2);
  if (node == NULL) {
    nodesDestroyNode(a);
    nodesDestroyNode(b);
  }
  return node;
}

static SNode *makeAnd3(SNode *a, SNode *b, SNode *c) {
  SNode *children[3] = {a, b, c};
  SNode *node = makeLogic(LOGIC_COND_TYPE_AND, children, 3);
  if (node == NULL) {
    nodesDestroyNode(a);
    nodesDestroyNode(b);
    nodesDestroyNode(c);
  }
  return node;
}

static SNode *makeOr2(SNode *a, SNode *b) {
  SNode *children[2] = {a, b};
  SNode *node = makeLogic(LOGIC_COND_TYPE_OR, children, 2);
  if (node == NULL) {
    nodesDestroyNode(a);
    nodesDestroyNode(b);
  }
  return node;
}

static SArray *runDoFilterTag(SNode *cond, SMockMeta *meta, SIdxFltStatus *status) {
  SIndexMetaArg metaArg = {0};
  metaArg.suid = 1;
  metaArg.metaEx = meta;

  SMetaDataFilterAPI api = {0};
  api.metaFilterTableIds = mockFilterTableIds;

  SArray *result = taosArrayInit(8, sizeof(uint64_t));
  *status = SFLT_NOT_INDEX;
  int32_t code = doFilterTag(cond, &metaArg, result, status, &api);
  EXPECT_EQ(code, 0);
  return result;
}

static std::vector<uint64_t> arrayUids(const SArray *uids) {
  std::vector<uint64_t> out;
  size_t n = taosArrayGetSize(uids);
  for (size_t i = 0; i < n; i++) {
    out.push_back(*(const uint64_t *)taosArrayGet(uids, i));
  }
  return out;
}

static SArray *makeUidArray(const uint64_t *vals, int32_t n) {
  SArray *a = taosArrayInit(8, sizeof(uint64_t));
  for (int32_t i = 0; i < n; i++) {
    pushUid(a, vals[i]);
  }
  return a;
}

}  // namespace

TEST(IndexFilterUT, andIntersectsInsteadOfUnion) {
  SMockMeta meta = {false, 0};
  SIdxFltStatus status = SFLT_NOT_INDEX;

  SNode *andCond = makeAnd2(makeEqual("t2", 2, 1), makeEqual("t3", 3, 1));
  ASSERT_NE(andCond, nullptr);
  SArray *result = runDoFilterTag(andCond, &meta, &status);
  // Same-type INT equality is an exact index match, so AND/OR of these probes is accurate.
  EXPECT_EQ(status, SFLT_ACCURATE_INDEX);
  EXPECT_EQ(arrayUids(result), (std::vector<uint64_t>{200, 300}));
  EXPECT_EQ(taosArrayGetSize(result), 2u);  // union would be 4 candidates
  taosArrayDestroy(result);
  nodesDestroyNode(andCond);

  // OR keeps the union semantics.
  meta = {false, 0};
  SNode *orCond = makeOr2(makeEqual("t2", 2, 1), makeEqual("t3", 3, 1));
  ASSERT_NE(orCond, nullptr);
  result = runDoFilterTag(orCond, &meta, &status);
  EXPECT_EQ(status, SFLT_ACCURATE_INDEX);
  EXPECT_EQ(arrayUids(result), (std::vector<uint64_t>{100, 200, 300, 400}));
  taosArrayDestroy(result);
  nodesDestroyNode(orCond);
}

TEST(IndexFilterUT, andEmptyBranchReturnsEmptyCandidateSet) {
  SMockMeta meta = {false, 0};
  SIdxFltStatus status = SFLT_NOT_INDEX;

  // Empty first AND branch.
  SNode *cond = makeAnd2(makeEqual("t2", 2, 99), makeEqual("t3", 3, 1));
  ASSERT_NE(cond, nullptr);
  SArray *result = runDoFilterTag(cond, &meta, &status);
  EXPECT_EQ(status, SFLT_ACCURATE_INDEX);
  EXPECT_EQ(taosArrayGetSize(result), 0u);
  taosArrayDestroy(result);
  nodesDestroyNode(cond);

  // Empty last AND branch.
  cond = makeAnd2(makeEqual("t3", 3, 1), makeEqual("t2", 2, 99));
  ASSERT_NE(cond, nullptr);
  result = runDoFilterTag(cond, &meta, &status);
  EXPECT_EQ(status, SFLT_ACCURATE_INDEX);
  EXPECT_EQ(taosArrayGetSize(result), 0u);
  taosArrayDestroy(result);
  nodesDestroyNode(cond);

  // Three-way AND with an empty middle branch.
  cond = makeAnd3(makeEqual("t2", 2, 1), makeEqual("t3", 3, 99), makeEqual("t2", 2, 1));
  ASSERT_NE(cond, nullptr);
  result = runDoFilterTag(cond, &meta, &status);
  EXPECT_EQ(status, SFLT_ACCURATE_INDEX);
  EXPECT_EQ(taosArrayGetSize(result), 0u);
  taosArrayDestroy(result);
  nodesDestroyNode(cond);
}

TEST(IndexFilterUT, andHandlesUnsortedDuplicateProducers) {
  SMockMeta meta = {true, 0};
  SIdxFltStatus status = SFLT_NOT_INDEX;

  SNode *cond = makeAnd2(makeEqual("t2", 2, 1), makeEqual("t3", 3, 1));
  ASSERT_NE(cond, nullptr);
  SArray *result = runDoFilterTag(cond, &meta, &status);
  EXPECT_EQ(status, SFLT_ACCURATE_INDEX);
  EXPECT_EQ(arrayUids(result), (std::vector<uint64_t>{200, 300}));
  taosArrayDestroy(result);
  nodesDestroyNode(cond);

  // IN probes append one leaf result per literal and sort once; AND must still intersect.
  static const int32_t t2Values[] = {3, 1, 1};
  static const int32_t t3Values[] = {1};
  cond = makeAnd2(makeInList("t2", 2, t2Values, 3), makeInList("t3", 3, t3Values, 1));
  ASSERT_NE(cond, nullptr);
  result = runDoFilterTag(cond, &meta, &status);
  EXPECT_EQ(status, SFLT_ACCURATE_INDEX);
  EXPECT_EQ(arrayUids(result), (std::vector<uint64_t>{200, 300}));
  taosArrayDestroy(result);
  nodesDestroyNode(cond);
}

TEST(IndexFilterUT, intersectUidsKeepsSourceUnchanged) {
  // Sorted unique src fast path.
  {
    static const uint64_t dstVals[] = {1, 3, 5, 7};
    static const uint64_t srcVals[] = {3, 5, 9};
    SArray *dst = makeUidArray(dstVals, 4);
    SArray *src = makeUidArray(srcVals, 3);
    EXPECT_EQ(sifIntersectUids(dst, src), 0);
    EXPECT_EQ(arrayUids(dst), (std::vector<uint64_t>{3, 5}));
    EXPECT_EQ(arrayUids(src), (std::vector<uint64_t>{3, 5, 9}));
    EXPECT_EQ(taosArrayGetSize(src), 3u);
    taosArrayDestroy(dst);
    taosArrayDestroy(src);
  }

  // Unsorted dst and unsorted/duplicated borrowed src.
  {
    static const uint64_t dstVals[] = {7, 1, 5, 3, 5};
    static const uint64_t srcVals[] = {5, 1, 3, 1, 9};
    SArray *dst = makeUidArray(dstVals, 5);
    SArray *src = makeUidArray(srcVals, 5);
    EXPECT_EQ(sifIntersectUids(dst, src), 0);
    EXPECT_EQ(arrayUids(dst), (std::vector<uint64_t>{1, 3, 5}));
    // The borrowed src must keep its original content, order and size.
    EXPECT_EQ(arrayUids(src), (std::vector<uint64_t>{5, 1, 3, 1, 9}));
    EXPECT_EQ(taosArrayGetSize(src), 5u);
    taosArrayDestroy(dst);
    taosArrayDestroy(src);
  }

  // Empty sides.
  {
    static const uint64_t vals[] = {1, 2};
    SArray *empty = taosArrayInit(8, sizeof(uint64_t));
    SArray *src = makeUidArray(vals, 2);
    EXPECT_EQ(sifIntersectUids(empty, src), 0);
    EXPECT_EQ(taosArrayGetSize(empty), 0u);
    EXPECT_EQ(arrayUids(src), (std::vector<uint64_t>{1, 2}));
    taosArrayDestroy(empty);
    taosArrayDestroy(src);
  }
  {
    static const uint64_t vals[] = {1, 2};
    SArray *dst = makeUidArray(vals, 2);
    SArray *empty = taosArrayInit(8, sizeof(uint64_t));
    EXPECT_EQ(sifIntersectUids(dst, empty), 0);
    EXPECT_EQ(taosArrayGetSize(dst), 0u);
    EXPECT_EQ(taosArrayGetSize(empty), 0u);
    taosArrayDestroy(dst);
    taosArrayDestroy(empty);
  }
}
