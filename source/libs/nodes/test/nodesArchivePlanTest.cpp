/*
 * Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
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

namespace {

void freeBuf(char* p) { taosMemoryFreeClear(p); }

}  // namespace

TEST(NodesArchivePlanTest, queryInserterArchiveRoundTrip) {
  SNode* pNode = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_PHYSICAL_PLAN_QUERY_INSERT, &pNode));
  std::unique_ptr<SNode, void (*)(SNode*)> src(pNode, nodesDestroyNode);
  auto* pInsert = reinterpret_cast<SQueryInserterNode*>(src.get());
  pInsert->archive = true;
  pInsert->tableId = 11;
  pInsert->stableId = 7;
  pInsert->vgId = 2;
  snprintf(pInsert->tableName, sizeof(pInsert->tableName), "%s", "st1s1");

  SNode* pClone = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesCloneNode(src.get(), &pClone));
  std::unique_ptr<SNode, void (*)(SNode*)> clone(pClone, nodesDestroyNode);
  EXPECT_TRUE(reinterpret_cast<SQueryInserterNode*>(clone.get())->archive);

  char*   pJson = nullptr;
  int32_t jsonLen = 0;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesNodeToString(src.get(), false, &pJson, &jsonLen));
  std::unique_ptr<char, void (*)(char*)> jsonGuard(pJson, freeBuf);
  EXPECT_NE(std::string(pJson).find("Archive"), std::string::npos);

  SNode* pJsonNode = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesStringToNode(pJson, &pJsonNode));
  std::unique_ptr<SNode, void (*)(SNode*)> jsonNode(pJsonNode, nodesDestroyNode);
  EXPECT_TRUE(reinterpret_cast<SQueryInserterNode*>(jsonNode.get())->archive);

  char*   pMsg = nullptr;
  int32_t msgLen = 0;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesNodeToMsg(src.get(), &pMsg, &msgLen));
  std::unique_ptr<char, void (*)(char*)> msgGuard(pMsg, freeBuf);
  SNode*                                 pMsgNode = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMsgToNode(pMsg, msgLen, &pMsgNode));
  std::unique_ptr<SNode, void (*)(SNode*)> msgNode(pMsgNode, nodesDestroyNode);
  EXPECT_TRUE(reinterpret_cast<SQueryInserterNode*>(msgNode.get())->archive);
}

TEST(NodesArchivePlanTest, ordinaryPlanOmitsArchiveTlv) {
  SNode* pArchive = nullptr;
  SNode* pPlain = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_PHYSICAL_PLAN_QUERY_INSERT, &pArchive));
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_PHYSICAL_PLAN_QUERY_INSERT, &pPlain));
  std::unique_ptr<SNode, void (*)(SNode*)> archiveNode(pArchive, nodesDestroyNode);
  std::unique_ptr<SNode, void (*)(SNode*)> plainNode(pPlain, nodesDestroyNode);
  reinterpret_cast<SQueryInserterNode*>(archiveNode.get())->archive = true;

  char *  pArchiveMsg = nullptr, *pPlainMsg = nullptr;
  int32_t archiveLen = 0, plainLen = 0;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesNodeToMsg(archiveNode.get(), &pArchiveMsg, &archiveLen));
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesNodeToMsg(plainNode.get(), &pPlainMsg, &plainLen));
  std::unique_ptr<char, void (*)(char*)> archiveGuard(pArchiveMsg, freeBuf);
  std::unique_ptr<char, void (*)(char*)> plainGuard(pPlainMsg, freeBuf);
  EXPECT_GT(archiveLen, plainLen);

  SNode* pDecoded = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMsgToNode(pPlainMsg, plainLen, &pDecoded));
  std::unique_ptr<SNode, void (*)(SNode*)> decoded(pDecoded, nodesDestroyNode);
  EXPECT_FALSE(reinterpret_cast<SQueryInserterNode*>(decoded.get())->archive);
}

TEST(NodesArchivePlanTest, insertStmtArchiveJsonRoundTrip) {
  SNode* pNode = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_INSERT_STMT, &pNode));
  std::unique_ptr<SNode, void (*)(SNode*)> src(pNode, nodesDestroyNode);
  reinterpret_cast<SInsertStmt*>(src.get())->archive = true;

  char*   pJson = nullptr;
  int32_t len = 0;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesNodeToString(src.get(), false, &pJson, &len));
  std::unique_ptr<char, void (*)(char*)> jsonGuard(pJson, freeBuf);
  SNode*                                 pDecoded = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesStringToNode(pJson, &pDecoded));
  std::unique_ptr<SNode, void (*)(SNode*)> decoded(pDecoded, nodesDestroyNode);
  EXPECT_TRUE(reinterpret_cast<SInsertStmt*>(decoded.get())->archive);
}

namespace {

SNode* makeBoolValueNode(bool value) {
  SNode* pNode = nullptr;
  if (TSDB_CODE_SUCCESS != nodesMakeNode(QUERY_NODE_VALUE, &pNode) || nullptr == pNode) {
    return nullptr;
  }
  auto* pVal = reinterpret_cast<SValueNode*>(pNode);
  pVal->node.resType.type = TSDB_DATA_TYPE_BOOL;
  pVal->node.resType.bytes = sizeof(bool);
  pVal->translate = true;  // datumToJson only serializes translated non-null values
  pVal->datum.b = value;
  return pNode;
}

}  // namespace

TEST(NodesArchivePlanTest, deleteStmtTagConditionsJsonRoundTrip) {
  SNode* pNode = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_DELETE_STMT, &pNode));
  std::unique_ptr<SNode, void (*)(SNode*)> stmt(pNode, nodesDestroyNode);
  auto*                                    pDelete = reinterpret_cast<SDeleteStmt*>(stmt.get());
  pDelete->pTagCond = makeBoolValueNode(true);
  pDelete->pTagIndexCond = makeBoolValueNode(false);
  ASSERT_NE(nullptr, pDelete->pTagCond);
  ASSERT_NE(nullptr, pDelete->pTagIndexCond);

  char*   pJson = nullptr;
  int32_t len = 0;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesNodeToString(stmt.get(), false, &pJson, &len));
  std::unique_ptr<char, void (*)(char*)> jsonGuard(pJson, freeBuf);
  EXPECT_NE(std::string(pJson).find("\"TagCond\""), std::string::npos);
  EXPECT_NE(std::string(pJson).find("\"TagIndexCond\""), std::string::npos);

  SNode* pDecoded = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesStringToNode(pJson, &pDecoded));
  std::unique_ptr<SNode, void (*)(SNode*)> decoded(pDecoded, nodesDestroyNode);
  ASSERT_EQ(QUERY_NODE_DELETE_STMT, nodeType(decoded.get()));
  auto* pDecodedDelete = reinterpret_cast<SDeleteStmt*>(decoded.get());
  ASSERT_NE(nullptr, pDecodedDelete->pTagCond);
  ASSERT_NE(nullptr, pDecodedDelete->pTagIndexCond);
  EXPECT_NE(pDecodedDelete->pTagCond, pDecodedDelete->pTagIndexCond);
  EXPECT_TRUE(reinterpret_cast<SValueNode*>(pDecodedDelete->pTagCond)->datum.b);
  EXPECT_FALSE(reinterpret_cast<SValueNode*>(pDecodedDelete->pTagIndexCond)->datum.b);
}
