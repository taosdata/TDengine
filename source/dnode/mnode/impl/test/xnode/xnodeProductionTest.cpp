/*
 * Copyright (c) 2025 TAOS Data, Inc. <jhtao@taosdata.com>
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

/**
 * @file xnodeProductionTest.cpp
 * @brief Test Xnode objects using REAL production encode/decode functions from mndXnode.c
 * @version 1.0
 * @date 2025-12-25
 *
 * This test uses actual production encode/decode functions by linking against mnode library.
 * Tests cover all four Xnode object types with real SDB operations.
 */

#if defined(_WIN32)
// Installed cpp-stub includes windows.h, which pulls in winsock.h.
// mndInt.h later includes winsock2.h, so winsock2.h must come first.
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <winsock2.h>
#endif
#include "stub.h"
#include <gtest/gtest.h>
#include <openssl/hmac.h>
#include <atomic>
#include <cstdint>
#include <cstring>
#include <deque>
#include <fstream>
#include <iterator>
#include <memory>
#include <string>
#include <thread>
#include <vector>

extern "C" {
#include <cJSON.h>
#include "mndDef.h"
#include "mndDnode.h"
#include "mndInt.h"
#include "mndMnode.h"
#include "mndPrivilege.h"
#include "mndSync.h"
#include "mndToken.h"
#include "mndTrans.h"
#include "mndUser.h"
#include "mndXnode.h"
#include "querynodes.h"
#include "sdb.h"
#include "systable.h"
#include "taoserror.h"
#include "tglobal.h"
#include "tjson.h"
#include "txnode.h"
}

// These are the real production encode functions from mndXnode.c
// We declare them here to test them directly
extern "C" {
SSdbRaw* mndXnodeActionEncode(SXnodeObj* pObj);
SSdbRow* mndXnodeActionDecode(SSdbRaw* pRaw);

SSdbRaw* mndXnodeTaskActionEncode(SXnodeTaskObj* pObj);
SSdbRow* mndXnodeTaskActionDecode(SSdbRaw* pRaw);
int32_t mndXnodeTaskActionUpdate(SSdb* pSdb, SXnodeTaskObj* pOld, SXnodeTaskObj* pNew);
bool    mndXnodeIsLegacyDatabaseSink(const SXnodeTaskObj* pTask);
int32_t mndXnodeEncodedDsnPartLen(const char* value, int32_t valueLen, int32_t* pEncodedLen);
void    mndXnodeEncodeDsnPart(char* dst, int32_t* pOffset, const char* value, int32_t valueLen);

SSdbRaw* mndXnodeJobActionEncode(SXnodeJobObj* pObj);
SSdbRow* mndXnodeJobActionDecode(SSdbRaw* pRaw);
int32_t mndXnodeJobActionUpdate(SSdb* pSdb, SXnodeJobObj* pOld, SXnodeJobObj* pNew);
SSdbRaw* mndXnodeAgentActionEncode(SXnodeAgentObj* pObj);

SSdbRaw* mndXnodeUserPassActionEncode(SXnodeUserPassObj* pObj);
SSdbRow* mndXnodeUserPassActionDecode(SSdbRaw* pRaw);

int32_t mndXnodeMergeUpdateTaskSixStar(const SXnodeTaskObj* pOld, const SMUpdateXnodeTaskReq* pUpdate,
                                       char** ppMergedSource, int32_t* pMergedSourceLen, char** ppMergedSink,
                                       int32_t* pMergedSinkLen);
int32_t xnodeCheckPasswordFmt(const char* pwd);
int32_t mndStartXnoded(SMnode* pMnode, const char* user, const char* pass, const char* token);
}

typedef struct {
  int32_t  id;
  int32_t  via;
  int32_t  xnodeId;
  int64_t  createTime;
  int64_t  updateTime;
  int32_t  sourceType;
  int32_t  sinkType;
  int32_t  nameLen;
  int32_t  sourceDsnLen;
  int32_t  sinkDsnLen;
  int32_t  parserLen;
  int32_t  statusLen;
  int32_t  reasonLen;
  int32_t  createdByLen;
  int32_t  labelsLen;
  char*    name;
  char*    sourceDsn;
  char*    sinkDsn;
  char*    parser;
  char*    status;
  char*    reason;
  char*    createdBy;
  char*    labels;
  SRWLatch lock;
} SLegacyXnodeTaskObjLayout;

static constexpr int32_t kLegacyXnodeReserveSize = 64;

static int32_t deletionProposalCalls = 0;
static int32_t deletionFailProposal = 0;

static int32_t applyDeletionProposal(SMnode *node, SSdbRaw *raw, int32_t transId) {
  ++deletionProposalCalls;
  if (deletionProposalCalls == deletionFailProposal) return TSDB_CODE_MND_TRANS_SYNC_TIMEOUT;
  int32_t code = sdbWriteWithoutFree(node->pSdb, raw);
  if (code != TSDB_CODE_SUCCESS) return code;
  STrans *trans = mndAcquireTrans(node, transId);
  if (trans == nullptr) return terrno;
  code = mndTransApplySync(node, trans);
  mndReleaseTrans(node, trans);
  return code;
}

class XnodeDeletionTransactionTest : public ::testing::Test {
 protected:
  void SetUp() override {
    savedErrno_ = terrno;
    SSdbOpt options = {};
    options.path = TD_TMP_DIR_PATH "xnode_deletion_transaction";
    options.pMnode = &node_;
    taosRemoveDir(options.path);
    node_.deploy = true;
    node_.pSdb = sdbInit(&options);
    ASSERT_NE(node_.pSdb, nullptr);
    ASSERT_EQ(mndInitTrans(&node_), TSDB_CODE_SUCCESS);
    ASSERT_EQ(mndInitXnode(&node_), TSDB_CODE_SUCCESS);
    deletionProposalCalls = 0;
    deletionFailProposal = 0;
    stub_.set(mndSyncPropose, applyDeletionProposal);
    SXnodeTaskObj task = {};
    task.id = taskId_;
    task.type = XNODE_TASK_TYPE_REPLICA;
    task.status = (char *)"running";
    task.statusLen = strlen(task.status) + 1;
    task.reason = (char *)"old reason";
    task.reasonLen = strlen(task.reason) + 1;
    task.desiredState = XNODE_TASK_DESIRED_STATE_RUNNING;
    task.updateTime = taosGetTimestampMs();
    SSdbRaw *raw = mndXnodeTaskActionEncode(&task);
    ASSERT_NE(raw, nullptr);
    ASSERT_EQ(sdbSetRawStatus(raw, SDB_STATUS_READY), TSDB_CODE_SUCCESS);
    ASSERT_EQ(sdbWrite(node_.pSdb, raw), TSDB_CODE_SUCCESS);
    task_ = static_cast<SXnodeTaskObj *>(sdbAcquire(node_.pSdb, SDB_XNODE_TASK, &taskId_));
    ASSERT_NE(task_, nullptr);
    writeContext_ = mndWriteContextEnter();
  }

  void TearDown() override {
    mndWriteContextLeave(writeContext_);
    stub_.reset(mndSyncPropose);
    if (task_ != nullptr) sdbRelease(node_.pSdb, task_);
    if (node_.pSdb != nullptr) sdbCleanup(node_.pSdb);
    taosRemoveDir(TD_TMP_DIR_PATH "xnode_deletion_transaction");
    terrno = savedErrno_;
  }

  bool WriteCredentials(const char *user, const char *token) {
    SXnodeUserPassObj credentials = {};
    credentials.id = 1;
    credentials.user = (char *)user;
    credentials.userLen = user == nullptr ? 0 : strlen(user) + 1;
    credentials.token = (char *)token;
    credentials.tokenLen = token == nullptr ? 0 : strlen(token) + 1;
    SSdbRaw *raw = mndXnodeUserPassActionEncode(&credentials);
    if (raw == nullptr) return false;
    if (sdbSetRawStatus(raw, SDB_STATUS_READY) != TSDB_CODE_SUCCESS) {
      sdbFreeRaw(raw);
      return false;
    }
    return sdbWrite(node_.pSdb, raw) == TSDB_CODE_SUCCESS;
  }

  SMnode node_ = {};
  SXnodeTaskObj *task_ = nullptr;
  const int32_t taskId_ = 17;
  int32_t savedErrno_ = 0;
  bool writeContext_ = false;
  Stub stub_;
};

TEST_F(XnodeDeletionTransactionTest, DeletionStateIsAppliedBeforeReturnAndRepeatedDropClearsFailure) {
  const int64_t previousUpdate = task_->updateTime;
  ASSERT_EQ(mndXnodePersistDeletionStatus(&node_, task_, "deleting", "", 0), TSDB_CODE_SUCCESS);
  EXPECT_GT(task_->updateTime, previousUpdate);
  EXPECT_EQ(task_->desiredState, XNODE_TASK_DESIRED_STATE_STOPPED);
  EXPECT_STREQ(task_->status, "deleting");
  EXPECT_STREQ(task_->reason, "");
  EXPECT_GE(deletionProposalCalls, 2);
  ASSERT_EQ(mndXnodePersistDeletionStatus(&node_, task_, "delete_failed", "request failed", 0), TSDB_CODE_SUCCESS);
  EXPECT_STREQ(task_->status, "delete_failed");
  EXPECT_STREQ(task_->reason, "request failed");
  ASSERT_EQ(mndXnodePersistDeletionStatus(&node_, task_, "deleting", "", 0), TSDB_CODE_SUCCESS);
  EXPECT_STREQ(task_->status, "deleting");
  EXPECT_STREQ(task_->reason, "");
}

TEST_F(XnodeDeletionTransactionTest, FailedInitialProposalPreservesRunningTask) {
  deletionFailProposal = 1;
  EXPECT_EQ(mndXnodePersistDeletionStatus(&node_, task_, "deleting", "", 0), TSDB_CODE_MND_TRANS_SYNC_TIMEOUT);
  EXPECT_STREQ(task_->status, "running");
  EXPECT_STREQ(task_->reason, "old reason");
  EXPECT_EQ(task_->desiredState, XNODE_TASK_DESIRED_STATE_RUNNING);
}

TEST_F(XnodeDeletionTransactionTest, FailedCommitProposalIsNotReportedAsPersisted) {
  deletionFailProposal = 2;
  EXPECT_NE(mndXnodePersistDeletionStatus(&node_, task_, "deleting", "", 0), TSDB_CODE_SUCCESS);
  EXPECT_STREQ(task_->status, "running");
  EXPECT_EQ(task_->desiredState, XNODE_TASK_DESIRED_STATE_RUNNING);
}

TEST_F(XnodeDeletionTransactionTest, PendingCommitBlocksAnotherProposalForTheSameTask) {
  deletionFailProposal = 2;
  ASSERT_NE(mndXnodePersistDeletionStatus(&node_, task_, "deleting", "", 0), TSDB_CODE_SUCCESS);
  const int32_t attempts = deletionProposalCalls;
  ASSERT_GT(sdbGetSize(node_.pSdb, SDB_TRANS), 0);
  EXPECT_EQ(mndXnodePersistDeletionStatus(&node_, task_, "deleting", "", 0), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(deletionProposalCalls, attempts);
  EXPECT_STREQ(task_->status, "running");
}

TEST_F(XnodeDeletionTransactionTest, RestoredSerialCreateResumesOnlyOnWriteWorker) {
  STrans *proposal = mndTransCreate(&node_, TRN_POLICY_ROLLBACK, TRN_CONFLICT_NOTHING, nullptr, "create-xnode");
  ASSERT_NE(proposal, nullptr);
  mndTransSetSerial(proposal);
  mndTransSetOper(proposal, MND_OPER_CREATE_XNODE);
  SXnodeObj obj = {};
  obj.id = 41;
  obj.url = (char *)"localhost:6055";
  obj.urlLen = strlen(obj.url) + 1;
  SSdbRaw *redo = mndXnodeActionEncode(&obj);
  SSdbRaw *commit = mndXnodeActionEncode(&obj);
  ASSERT_NE(redo, nullptr);
  ASSERT_NE(commit, nullptr);
  ASSERT_EQ(sdbSetRawStatus(redo, SDB_STATUS_CREATING), 0);
  ASSERT_EQ(sdbSetRawStatus(commit, SDB_STATUS_READY), 0);
  ASSERT_EQ(mndTransAppendRedolog(proposal, redo), 0);
  ASSERT_EQ(mndTransAppendCommitlog(proposal, commit), 0);
  const int32_t id = proposal->id;
  SSdbRaw *prepared = mndTransEncode(proposal);
  mndTransDrop(proposal);
  ASSERT_NE(prepared, nullptr);
  ASSERT_EQ(sdbSetRawStatus(prepared, SDB_STATUS_READY), 0);
  ASSERT_EQ(applyDeletionProposal(&node_, prepared, id), 0);
  sdbFreeRaw(prepared);
  ASSERT_EQ(deletionProposalCalls, 1);
  ASSERT_EQ(sdbGetSize(node_.pSdb, SDB_TRANS), 1);

  struct RestoreKeyStatus {
    int32_t previous = tsEncryptKeysStatus;
    ~RestoreKeyStatus() { tsEncryptKeysStatus = previous; }
  } restoreKeyStatus;
  tsEncryptKeysStatus = TSDB_ENCRYPT_KEY_STAT_NOT_EXIST;
  sdbRelease(node_.pSdb, task_);
  task_ = nullptr;
  sdbSetApplyInfo(node_.pSdb, 1, 1, 0);
  ASSERT_EQ(sdbWriteFile(node_.pSdb, 0), 0);
  ASSERT_EQ(sdbReadFile(node_.pSdb), 0);
  STrans *restored = mndAcquireTrans(&node_, id);
  ASSERT_NE(restored, nullptr);
  EXPECT_EQ(restored->stage, TRN_STAGE_REDO_ACTION);
  mndReleaseTrans(&node_, restored);
  mndWriteContextLeave(false);
  mndTransPullup(&node_);
  EXPECT_EQ(deletionProposalCalls, 1);
  EXPECT_EQ(sdbGetSize(node_.pSdb, SDB_TRANS), 1);
  mndWriteContextEnter();
  mndTransPullup(&node_);
  EXPECT_EQ(sdbGetSize(node_.pSdb, SDB_TRANS), 0);
  void *created = sdbAcquire(node_.pSdb, SDB_XNODE, &obj.id);
  ASSERT_NE(created, nullptr);
  sdbRelease(node_.pSdb, created);
}

TEST_F(XnodeDeletionTransactionTest, CleanupNotificationAcceptsConfiguredUsername) {
  ASSERT_TRUE(WriteCredentials("xnode_controller", nullptr));
  SRpcMsg request = {};
  tstrncpy(request.info.conn.user, "xnode_controller", sizeof(request.info.conn.user));
  EXPECT_TRUE(mndXnodeTaskControllerRequest(&node_, &request));
  tstrncpy(request.info.conn.user, "another_user", sizeof(request.info.conn.user));
  EXPECT_FALSE(mndXnodeTaskControllerRequest(&node_, &request));
}

TEST_F(XnodeDeletionTransactionTest, CleanupNotificationAcceptsConfiguredToken) {
  const char *token = "configured_controller_token";
  ASSERT_TRUE(WriteCredentials(nullptr, token));
  SRpcMsg request = {};
  request.info.conn.isToken = true;
  tstrncpy(request.info.conn.identifier, token, sizeof(request.info.conn.identifier));
  EXPECT_TRUE(mndXnodeTaskControllerRequest(&node_, &request));
  request.info.conn.isToken = false;
  EXPECT_FALSE(mndXnodeTaskControllerRequest(&node_, &request));
  request.info.conn.isToken = true;
  tstrncpy(request.info.conn.identifier, "another_token", sizeof(request.info.conn.identifier));
  EXPECT_FALSE(mndXnodeTaskControllerRequest(&node_, &request));
}

TEST_F(XnodeDeletionTransactionTest, CleanupNotificationUsesConfiguredTokenBeforeUsername) {
  ASSERT_TRUE(WriteCredentials("xnode_controller", "configured_controller_token"));
  SRpcMsg request = {};
  tstrncpy(request.info.conn.user, "xnode_controller", sizeof(request.info.conn.user));
  EXPECT_FALSE(mndXnodeTaskControllerRequest(&node_, &request));
  request.info.conn.isToken = true;
  tstrncpy(request.info.conn.identifier, "configured_controller_token", sizeof(request.info.conn.identifier));
  EXPECT_TRUE(mndXnodeTaskControllerRequest(&node_, &request));
}

static int32_t handleXnodedResponse(EXnodedOp op, const std::string &body, SRpcMsg *request = nullptr,
                                    long status = 409, bool json = true, SXnodedRequestTarget target = {17, 0, 0, 0},
                                    SJson **out = nullptr) {
  SXnodedResponse response = {status, json, body.data(), body.size()};
  int32_t code = mndHandleXnodedResponse(op, target, &response, request, out);
  EXPECT_EQ(terrno, code);
  return code;
}

TEST(XnodeResponseTest, RequiresAnEntryForEveryOperation) {
  for (int32_t index = 0; index < XNODED_OP_COUNT; ++index) {
    SCOPED_TRACE(index);
    EXPECT_EQ(handleXnodedResponse(static_cast<EXnodedOp>(index), "{}", nullptr, 200), TSDB_CODE_SUCCESS);
  }
  EXPECT_EQ(handleXnodedResponse(XNODED_OP_COUNT, "{}", nullptr, 200), TSDB_CODE_INVALID_PARA);
  EXPECT_EQ(mndXnodedRequest(XNODED_OP_COUNT, "", {}, 0, nullptr, nullptr, nullptr), TSDB_CODE_INVALID_PARA);
}

TEST(XnodeResponseTest, MatchesXnodedFixturesAndKeepsBusinessDetailsIndependentOfMessage) {
  std::ifstream input(XNODED_ERROR_FIXTURE_PATH, std::ios::binary);
  ASSERT_TRUE(input.good());
  const std::string text((std::istreambuf_iterator<char>(input)), std::istreambuf_iterator<char>());
  std::unique_ptr<cJSON, decltype(&cJSON_Delete)> fixtures(cJSON_Parse(text.c_str()), cJSON_Delete);
  ASSERT_EQ(cJSON_GetArraySize(fixtures.get()), 4);
  for (const cJSON *item = fixtures->child; item != nullptr; item = item->next) {
    const std::string operation = cJSON_GetStringValue(cJSON_GetObjectItem(item, "operation"));
    ASSERT_TRUE(operation == "create" || operation == "drain" || operation == "undrain");
    EXnodedOp op = operation == "create" ? XNODED_CREATE : operation == "drain" ? XNODED_DRAIN : XNODED_UNDRAIN;
    int32_t nodeId = cJSON_GetObjectItem(item, "node")->valueint;
    long status = cJSON_GetObjectItem(item, "status")->valueint;
    ASSERT_STREQ(cJSON_GetStringValue(cJSON_GetObjectItem(item, "content_type")), "application/json");
    cJSON *payload = cJSON_GetObjectItem(item, "body");
    ASSERT_TRUE(cJSON_IsString(cJSON_GetObjectItem(payload, "message")));
    const auto expected = std::stoul(cJSON_GetStringValue(cJSON_GetObjectItem(item, "sql_code")), nullptr, 16);
    const char *detail = cJSON_GetStringValue(cJSON_GetObjectItem(item, "detail"));
    auto check = [&](const char *expectedDetail) {
      std::unique_ptr<char, decltype(&cJSON_free)> body(cJSON_PrintUnformatted(payload), cJSON_free);
      ASSERT_NE(body, nullptr);
      SCOPED_TRACE(body.get());
      SRpcMsg request = {};
      int32_t code = handleXnodedResponse(op, body.get(), &request, status, true, {nodeId, 0, 0, 0});
      EXPECT_EQ(static_cast<uint32_t>(code), expected);
      EXPECT_STREQ(static_cast<const char *>(request.info.rsp), expectedDetail);
      if (expectedDetail != nullptr) EXPECT_EQ(request.info.rspLen, static_cast<int32_t>(strlen(expectedDetail) + 1));
      rpcFreeCont(request.info.rsp);
    };
    check(detail);
    cJSON_DeleteItemFromObject(payload, "message");
    if (expected == static_cast<uint32_t>(TSDB_CODE_MND_XNODE_HTTP_CODE_ERROR)) {
      check(nullptr);
    } else {
      check(detail);
      ASSERT_NE(cJSON_AddStringToObject(payload, "message", "different summary"), nullptr);
      check(detail);
    }
  }
}

TEST(XnodeResponseTest, ClassificationRequiresMatchingOperationStatusAndNode) {
  const char busy[] = R"({"error_id":"XNODE_BUSY","params":{"xnode_id":17},"message":"owned by another cluster"})";
  const char jobs[] = R"({"error_id":"XNODE_HAS_JOBS","params":{"xnode_id":17,"jobs":3},"message":"请先迁移分片"})";
  const char owner[] = R"({"error_id":"XNODE_OWNED_BY_OTHER_CLUSTER","params":{},"message":false})";
  EXPECT_EQ(handleXnodedResponse(XNODED_UNDRAIN, busy), TSDB_CODE_MND_XNODE_BUSY);
  EXPECT_EQ(handleXnodedResponse(XNODED_UNDRAIN, jobs), TSDB_CODE_MND_XNODE_HAS_JOBS);
  EXPECT_EQ(handleXnodedResponse(XNODED_CREATE, owner), TSDB_CODE_MND_XNODE_OWNED_BY_OTHER_CLUSTER);
  EXPECT_EQ(handleXnodedResponse(XNODED_CREATE, busy), TSDB_CODE_MND_XNODE_HTTP_CODE_ERROR);
  EXPECT_EQ(handleXnodedResponse(XNODED_DRAIN, jobs), TSDB_CODE_MND_XNODE_HTTP_CODE_ERROR);
  EXPECT_EQ(handleXnodedResponse(XNODED_UNDRAIN, owner), TSDB_CODE_MND_XNODE_HTTP_CODE_ERROR);
  EXPECT_EQ(handleXnodedResponse(XNODED_UNDRAIN, busy, nullptr, 409, true, {18, 0, 0, 0}),
            TSDB_CODE_MND_XNODE_HTTP_CODE_ERROR);
  EXPECT_EQ(handleXnodedResponse(XNODED_CREATE, owner, nullptr, 504), TSDB_CODE_MND_XNODE_HTTP_CODE_ERROR);
  EXPECT_EQ(handleXnodedResponse(XNODED_CREATE, owner, nullptr, 409, false), TSDB_CODE_MND_XNODE_HTTP_CODE_ERROR);
  EXPECT_EQ(handleXnodedResponse(XNODED_CREATE, owner, nullptr, 200), TSDB_CODE_MND_XNODE_HTTP_CODE_ERROR);
}

TEST(XnodeResponseTest, InvalidErrorsDoNotBypassCreateCancellation) {
  const std::string owner = R"({"error_id":"XNODE_OWNED_BY_OTHER_CLUSTER","params":{}})";
  EXPECT_EQ(handleXnodedResponse(XNODED_CREATE, owner + std::string(4096 - owner.size(), ' ')),
            TSDB_CODE_MND_XNODE_OWNED_BY_OTHER_CLUSTER);
  const std::vector<std::string> invalid = {
      "", "Xnode is already owned by another cluster", "[]", owner + "{}", owner + '\0' + "ignored",
      owner.substr(0, owner.size() - 1), owner + std::string(4097 - owner.size(), ' '),
      R"({"error_id":"UNKNOWN","params":{},"message":"owned by another cluster"})",
      R"({"error_id":"XNODE_OWNED_BY_OTHER_CLUSTER","params":{},"message":"a","message":"b"})",
      R"({"error_id":"XNODE_OWNED_BY_OTHER_CLUSTER","params":{"xnode_id":17}})",
      R"({"error_id":"XNODE_OWNED_BY_OTHER_CLUSTER"})",
      R"({"error_id":"XNODE_OWNED_BY_OTHER_CLUSTER","params":null})",
      R"({"error_id":"XNODE_OWNED_BY_OTHER_CLUSTER","params":{},"error_id":"UNKNOWN"})",
      R"({"error_id":"XNODE_OWNED_BY_OTHER_CLUSTER","params":{},"params":{}})",
      R"({"error_id":"XNODE_OWNED_BY_OTHER_CLUSTER\u0000suffix","params":{}})",
      R"({"ERROR_ID":"XNODE_OWNED_BY_OTHER_CLUSTER","params":{}})",
      R"({"error_id":"xnode_owned_by_other_cluster","params":{}})",
  };
  for (const auto &body : invalid) {
    SRpcMsg request = {};
    SJson *output = &request;
    EXPECT_EQ(handleXnodedResponse(XNODED_CREATE, body, &request, 409, true, {17, 0, 0, 0}, &output),
              TSDB_CODE_MND_XNODE_HTTP_CODE_ERROR) << body;
    EXPECT_EQ(output, nullptr);
    EXPECT_EQ(request.info.rsp, nullptr);
  }
}

TEST(XnodeResponseTest, IgnoresInvalidOrOversizedSummaries) {
  for (const std::string &message : std::vector<std::string>{"null", "42", R"("first\nsecond")",
                                                            "\"" + std::string(1025, 'a') + "\""}) {
    SRpcMsg request = {};
    const std::string body = R"({"error_id":"XNODED_ERROR","params":{},"message":)" + message + "}";
    EXPECT_EQ(handleXnodedResponse(XNODED_TASK_CHECK, body, &request, 400), TSDB_CODE_MND_XNODE_HTTP_CODE_ERROR);
    EXPECT_EQ(request.info.rsp, nullptr);
  }
  const std::string large = R"({"status":"online","extension":")" + std::string(8192, 'x') + "\"}";
  EXPECT_EQ(handleXnodedResponse(XNODED_STATUS, large, nullptr, 200), TSDB_CODE_SUCCESS);
}

TEST(XnodeResponseTest, IgnoresEscapedControlCharactersInSummaries) {
  for (unsigned value = 0; value < 0x20; ++value) {
    char escape[8] = {};
    ASSERT_EQ(snprintf(escape, sizeof(escape), "\\u%04x", value), 6);
    SCOPED_TRACE(escape);
    const std::string body = std::string(R"({"error_id":"XNODED_ERROR","params":{},"message":"before)") + escape +
                             R"(after"})";
    SRpcMsg request = {};
    EXPECT_EQ(handleXnodedResponse(XNODED_TASK_CHECK, body, &request, 400), TSDB_CODE_MND_XNODE_HTTP_CODE_ERROR);
    EXPECT_EQ(request.info.rsp, nullptr);
    rpcFreeCont(request.info.rsp);
  }
}

TEST(XnodeResponseTest, AcceptsUtf8SummaryAtByteLimit) {
  std::string message = "请检查参数";
  message.resize(1024, 'a');
  const std::string body = R"({"error_id":"XNODED_ERROR","params":{},"message":")" + message + R"("})";
  SRpcMsg request = {};
  EXPECT_EQ(handleXnodedResponse(XNODED_TASK_CHECK, body, &request, 400), TSDB_CODE_MND_XNODE_HTTP_CODE_ERROR);
  ASSERT_NE(request.info.rsp, nullptr);
  EXPECT_NE(strstr(static_cast<const char *>(request.info.rsp), message.c_str()), nullptr);
  rpcFreeCont(request.info.rsp);
}

TEST(XnodeResponseTest, RejectsInvalidNumbersAndDuplicateParameters) {
  for (const char *params : {R"({"xnode_id":17})", R"({"xnode_id":"17","jobs":1})", R"({"xnode_id":17,"jobs":"3"})",
                             R"({"xnode_id":17,"jobs":0})", R"({"xnode_id":17,"jobs":-1})", R"({"xnode_id":17,"jobs":1.5})",
                             R"({"xnode_id":17.0000000000000001,"jobs":3})", R"({"xnode_id":17,"jobs":4294967295.0000001})",
                             R"({"xnode_id":17,"jobs":3e0})", R"({"xnode_id":17,"jo\u0062s":1.0000000000000001})",
                             R"({"xnode_id":17,"jobs":3,"jo\u0062s":4})", R"({"xnode_id":17,"jobs":18446744073709551617})",
                             R"({"xnode_id":17,"jobs":4294967296})", R"({"xnode_id":17,"jobs":3,"jobs":4})",
                             R"({"xnode_id":17,"xnode_id":18,"jobs":3})", R"({"xnode_id":17,"jobs":01})"}) {
    std::string body = std::string(R"({"error_id":"XNODE_HAS_JOBS","params":)") + params + "}";
    EXPECT_EQ(handleXnodedResponse(XNODED_UNDRAIN, body), TSDB_CODE_MND_XNODE_HTTP_CODE_ERROR) << params;
  }
  const char extended[] = R"({"error_id":"XNODE_HAS_JOBS","par\u0061ms":{"extra":{"jobs":0.1},)"
                          R"("xnode_id":2147483647,"jo\u0062s":3}})";
  EXPECT_EQ(handleXnodedResponse(XNODED_UNDRAIN, extended, nullptr, 409, true, {INT32_MAX, 0, 0, 0}),
            TSDB_CODE_MND_XNODE_HAS_JOBS);
  const char maxJobs[] = R"({"error_id":"XNODE_HAS_JOBS","params":{"xnode_id":17,"jobs":4294967295}})";
  SRpcMsg request = {};
  ASSERT_EQ(handleXnodedResponse(XNODED_UNDRAIN, maxJobs, &request), TSDB_CODE_MND_XNODE_HAS_JOBS);
  ASSERT_NE(request.info.rsp, nullptr);
  EXPECT_NE(strstr(static_cast<const char *>(request.info.rsp), "4294967295"), nullptr);
  rpcFreeCont(request.info.rsp);
}

static void *failXnodedDetailAllocation(int64_t) {
  terrno = TSDB_CODE_OUT_OF_MEMORY;
  return nullptr;
}

TEST(XnodeResponseTest, MissingDetailDoesNotChangeOwnershipDecision) {
  Stub stub;
  stub.set(rpcMallocCont, failXnodedDetailAllocation);
  SRpcMsg request = {};
  const char owner[] = R"({"error_id":"XNODE_OWNED_BY_OTHER_CLUSTER","params":{}})";
  EXPECT_EQ(handleXnodedResponse(XNODED_CREATE, owner, &request), TSDB_CODE_MND_XNODE_OWNED_BY_OTHER_CLUSTER);
  EXPECT_EQ(request.info.rsp, nullptr);
  stub.reset(rpcMallocCont);
}

template <typename Action>
static std::vector<std::string> captureXnodedFailures(Action action) {
  static std::vector<std::string> messages;
  messages.clear();
  LogFp   previousLog = tsLogFp;
  int32_t previousFlag = mDebugFlag;
  tsLogFp = [](int64_t, ELogLevel, const char *text) {
    if (strstr(text, "xnoded ") != nullptr) messages.emplace_back(text);
  };
  mDebugFlag |= DEBUG_ERROR;
  action();
  tsLogFp = previousLog;
  mDebugFlag = previousFlag;
  return messages;
}

TEST(XnodeResponseTest, LogsMalformedTaskNotificationWithoutBody) {
  auto messages = captureXnodedFailures([] {
    SXnodedRequestTarget target = {};
    target.taskId = 42;
    EXPECT_EQ(handleXnodedResponse(XNODED_TASK_STOP, "bad_private_payload", nullptr, 200, false, target),
              TSDB_CODE_INVALID_JSON_FORMAT);
    EXPECT_EQ(handleXnodedResponse(XNODED_TASK_STOP, "", nullptr, 200, false, target), TSDB_CODE_SUCCESS);
    EXPECT_EQ(handleXnodedResponse(XNODED_TASK_STOP, "{}", nullptr, 200, true, target), TSDB_CODE_SUCCESS);
  });
  ASSERT_EQ(messages.size(), 1u);
  const std::string &message = messages.front();
  EXPECT_NE(message.find("task stop"), std::string::npos);
  EXPECT_NE(message.find("task:42"), std::string::npos);
  EXPECT_NE(message.find("HTTP status:200"), std::string::npos);
  char code[32] = {};
  snprintf(code, sizeof(code), "code:0x%x", TSDB_CODE_INVALID_JSON_FORMAT);
  EXPECT_NE(message.find(code), std::string::npos);
  EXPECT_NE(message.find(tstrerror(TSDB_CODE_INVALID_JSON_FORMAT)), std::string::npos);
  EXPECT_EQ(message.find("private_payload"), std::string::npos);
}

TEST(XnodeResponseTest, TaskCheckAndSuccessPayloadsRemainDistinct) {
  SRpcMsg request = {};
  const char error[] = R"({"error_id":"XNODED_ERROR","params":{},"message":"Data source validation failed"})";
  EXPECT_EQ(handleXnodedResponse(XNODED_TASK_CHECK, error, &request, 400), TSDB_CODE_MND_XNODE_HTTP_CODE_ERROR);
  ASSERT_NE(request.info.rsp, nullptr);
  EXPECT_NE(strstr(static_cast<const char *>(request.info.rsp), "Data source validation failed"), nullptr);
  rpcFreeCont(request.info.rsp);
  EXPECT_EQ(handleXnodedResponse(XNODED_DROP, "", nullptr, 204), TSDB_CODE_SUCCESS);
  EXPECT_EQ(handleXnodedResponse(XNODED_CREATE, "", nullptr, 204), TSDB_CODE_MND_XNODE_HTTP_CODE_ERROR);
  EXPECT_EQ(handleXnodedResponse(XNODED_CREATE, "", nullptr, 200), TSDB_CODE_SUCCESS);
  EXPECT_EQ(handleXnodedResponse(XNODED_STATUS, "bad", nullptr, 200), TSDB_CODE_INVALID_JSON_FORMAT);
  SJson *output = nullptr;
  EXPECT_EQ(handleXnodedResponse(XNODED_TARGET_CHECK, R"({"conflict":true})", nullptr, 200, false, {}, &output), 0);
  ASSERT_NE(output, nullptr);
  bool conflict = false;
  EXPECT_EQ(tjsonGetBoolValue(output, "conflict", &conflict), 0);
  EXPECT_TRUE(conflict);
  tjsonDelete(output);
}

static constexpr EQueueType kXnodeCallWorker = QUEUE_MAX;

struct QueuedXnodeCreateRequest {
  EQueueType queue;
  SRpcMsg message;
  std::vector<char> content;
};

struct XnodeCreateHandlerHarness {
  SMnode *node = nullptr;
  int32_t writes = 0;
  int32_t writesAtHttp = -1;
  int32_t transactionError = 0;
  int32_t queueError = 0;
  int32_t taskCheckError = 0;
  SSdbRaw *commitDuringDrain = nullptr;
  bool leader = true;
  std::deque<QueuedXnodeCreateRequest> queued;
  EQueueType activeQueue = kXnodeCallWorker;
  EQueueType transactionQueue = XNODE_TASK_CHECK_QUEUE;
  EQueueType tokenQueue = XNODE_TASK_CHECK_QUEUE;
  EQueueType taskCheckQueue = WRITE_QUEUE;
  EQueueType targetCheckQueue = WRITE_QUEUE;
  int32_t taskChecks = 0;
  std::string taskCheckBody;
  int32_t targetChecks = 0;
  int32_t tokenCreates = 0;
  int32_t transactions = 0;
  int32_t jobIdScans = 0;
  int32_t proposals = 0;
  std::atomic<int32_t> controlChanges{0};
  SSyncCfg config = {};
  std::vector<int32_t> probes;
  int32_t silentMember = 0;
  bool wrongMember = false;
  bool echoProbe = false;
  bool staleTerm = false;
  bool changeDuringVote = false;
  bool loseLaunchDuringVote = false;
  bool replaceUserDuringVote = false;
  bool changePeerVoters = false;
  bool peerCandidate = false;
  bool peerRestoring = false;
  bool changeReplyNonce = false;
  bool changeBeforeWrite = false;
  bool currentLaunch = true;
  const char *liveStatus = nullptr;
  const char *observationRows = nullptr;
  int32_t observationCalls = 0;
  bool replaceDuringObservation = false;
  int64_t confirmedMs = 0;
  bool wrongReply = false;
  bool advanceDuringProposal = false;
  const char *proposedVersion = nullptr;
  const char *proposedAction = nullptr;
  std::string proposedView;
  std::vector<int32_t> proposedJobIds;
};

static XnodeCreateHandlerHarness *activeXnodeCreateHarness = nullptr;
static SUserObj fakeXnodeCreateUser = {};

static bool fakeXnodeLeader(SMnode *) { return activeXnodeCreateHarness->leader; }

static int64_t fakeXnodeTerm(SMnode *node) {
  return activeXnodeCreateHarness->staleTerm && node->selfDnodeId != 1 ? 11 : 12;
}

static int32_t fakeXnodeConfig(int64_t rid, SSyncCfg *config) {
  *config = activeXnodeCreateHarness->config;
  if (rid > 0) {
    for (int32_t i = 0; i < config->totalReplicaNum; ++i) {
      if (config->nodeInfo[i].nodeId == rid) config->myIndex = i;
    }
    if (activeXnodeCreateHarness->changePeerVoters) config->nodeInfo[0].nodeRole = TAOS_SYNC_ROLE_LEARNER;
  }
  return TSDB_CODE_SUCCESS;
}

static SSyncState fakeXnodeSyncState(int64_t) {
  SSyncState state = {};
  state.state = activeXnodeCreateHarness->peerCandidate ? TAOS_SYNC_STATE_CANDIDATE : TAOS_SYNC_STATE_FOLLOWER;
  state.term = 12;
  state.restored = !activeXnodeCreateHarness->peerRestoring;
  return state;
}

static int32_t fakeXnodeProbe(void *, SEpSet *eps, SRpcMsg *req, SRpcMsg *rsp, int8_t *, int32_t timeout) {
  auto *harness = activeXnodeCreateHarness;
  EXPECT_NE(harness->activeQueue, WRITE_QUEUE);
  EXPECT_EQ(eps->numOfEps, 1);
  EXPECT_GT(timeout, 0);
  int32_t member = eps->eps[0].port - 7000;
  harness->probes.push_back(member);
  EXPECT_EQ(req->msgType, TDMT_MND_XNODE_CHECK_REPLICA);
  if (harness->echoProbe) {
    rsp->pCont = req->pCont;
    rsp->contLen = req->contLen;
    return TSDB_CODE_SUCCESS;
  }
  if (member != harness->silentMember) {
    SMnode peer = {};
    peer.clusterId = harness->node->clusterId;
    peer.selfDnodeId = harness->wrongMember ? 1 : member;
    peer.syncMgmt.sync = member;
    peer.restored = true;
    peer.pSdb = harness->node->pSdb;
    req->info.node = &peer;
    auto handler = harness->node->msgFp[TMSG_INDEX(req->msgType)];
    rsp->code = handler == nullptr ? TSDB_CODE_MSG_NOT_PROCESSED : handler(req);
    rsp->pCont = req->info.rsp;
    rsp->contLen = req->info.rspLen;
    if (harness->changeDuringVote) ++harness->config.lastIndex;
    if (harness->loseLaunchDuringVote) harness->currentLaunch = false;
    if (harness->replaceUserDuringVote) {
      int32_t key = 1;
      auto *user = static_cast<SXnodeUserPassObj *>(sdbAcquire(peer.pSdb, SDB_XNODE_USER_PASS, &key));
      EXPECT_NE(user, nullptr);
      if (user != nullptr) {
        taosWLockLatch(&user->lock);
        user->user[0] = 'X';
        taosWUnLockLatch(&user->lock);
        sdbRelease(peer.pSdb, user);
      }
    }
    if (harness->changeReplyNonce && rsp->pCont != nullptr) {
      std::string reply(static_cast<char *>(rsp->pCont), rsp->contLen);
      auto offset = reply.find("00112233445566778899aabbccddeeff");
      EXPECT_NE(offset, std::string::npos);
      if (offset != std::string::npos) static_cast<char *>(rsp->pCont)[offset] = '9';
    }
  }
  rpcFreeCont(req->pCont);
  req->pCont = nullptr;
  if (member == harness->silentMember) return TSDB_CODE_RPC_TIMEOUT;
  return TSDB_CODE_SUCCESS;
}

static bool captureFakeLaunch(int64_t, int64_t term, char *launchId) {
  memcpy(launchId, "0123456789abcdef0123456789abcdef", XNODED_LAUNCH_ID_LEN + 1);
  return term == 12;
}

static bool fakeXnodeSession(int64_t clusterId, int64_t term, const char *launchId) {
  EXPECT_TRUE(activeXnodeCreateHarness->activeQueue == WRITE_QUEUE || activeXnodeCreateHarness->activeQueue == READ_QUEUE);
  return activeXnodeCreateHarness->currentLaunch && clusterId == activeXnodeCreateHarness->node->clusterId &&
         term == 12 && strcmp(launchId, "0123456789abcdef0123456789abcdef") == 0;
}

static void fakeRecordConfirmation(int64_t cluster, int64_t term, const char *launchId, int64_t startedMs) {
  if (fakeXnodeSession(cluster, term, launchId)) activeXnodeCreateHarness->confirmedMs = startedMs;
}

static bool fakeConfirmationFresh(int64_t cluster, int64_t term, int64_t nowMs) {
  auto *harness = activeXnodeCreateHarness;
  return harness->currentLaunch && cluster == harness->node->clusterId &&
         term == 12 && harness->confirmedMs > 0 && nowMs >= harness->confirmedMs;
}

static int32_t runFakeXnodeWrite(void *mgmt, FMndXnodeWrite writeFp, void *arg) {
  auto *harness = static_cast<XnodeCreateHandlerHarness *>(mgmt);
  EQueueType caller = harness->activeQueue;
  EXPECT_NE(caller, WRITE_QUEUE);
  ++harness->writes;
  if (harness->changeBeforeWrite) ++harness->config.lastIndex;
  harness->activeQueue = WRITE_QUEUE;
  bool previous = mndWriteContextEnter();
  terrno = 0;
  int32_t code = writeFp(harness->node, arg);
  mndWriteContextLeave(previous);
  harness->activeQueue = caller;
  return code;
}

static int32_t captureXnodeCreateQueue(void *pMgmt, EQueueType queue, SRpcMsg *pMsg) {
  auto *harness = static_cast<XnodeCreateHandlerHarness *>(pMgmt);
  if (harness->queueError != 0) return harness->queueError;
  QueuedXnodeCreateRequest request = {};
  request.queue = queue;
  request.message = *pMsg;
  request.content.assign(static_cast<const char *>(pMsg->pCont),
                         static_cast<const char *>(pMsg->pCont) + pMsg->contLen);
  harness->queued.push_back(std::move(request));
  return TSDB_CODE_SUCCESS;
}

static int32_t acquireFakeXnodeCreateUser(SMnode *, const char *, SUserObj **ppUser) {
  *ppUser = &fakeXnodeCreateUser;
  return TSDB_CODE_SUCCESS;
}

static void releaseFakeXnodeCreateUser(SMnode *, SUserObj *) {}

static int32_t createFakeXnodeTaskToken(SMnode *, SRpcMsg *, const SUserObj *, char **ppToken) {
  ++activeXnodeCreateHarness->tokenCreates;
  activeXnodeCreateHarness->tokenQueue = activeXnodeCreateHarness->activeQueue;
  *ppToken = static_cast<char *>(taosMemoryMalloc(sizeof("task-token")));
  if (*ppToken != nullptr) memcpy(*ppToken, "task-token", sizeof("task-token"));
  return *ppToken == nullptr ? terrno : TSDB_CODE_SUCCESS;
}

static int32_t captureXnodeTaskCheck(EXnodedOp op, const char *, SXnodedRequestTarget target, int64_t, const char *body,
                                     SRpcMsg *, SJson **out) {
  if (op == XNODED_TASK_PROPOSE) {
    EXPECT_NE(activeXnodeCreateHarness->activeQueue, WRITE_QUEUE);
    ++activeXnodeCreateHarness->proposals;
    SJson *proposal = tjsonCreateObject();
    EXPECT_EQ(strstr(body, "0123456789abcdef0123456789abcdef"), nullptr);
    const char *view = strstr(body, "\"view\":");
    const char *tag = strstr(body, ",\"proof\":");
    if (view == nullptr || tag == nullptr || tag <= view) return TSDB_CODE_INVALID_PARA;
    std::string snapshot(view + 7, tag);
    activeXnodeCreateHarness->proposedView = snapshot;
    char operation[6] = {};
    long long version = 0;
    EXPECT_EQ(sscanf(body, "{\"task_id\":1,\"operation\":\"%5[a-z]\",\"expected\":%lld,", operation, &version), 2);
    std::string context = std::string("12:") + operation + ":1:" + std::to_string(version) + ":" + snapshot;
    auto sign = [](const std::string &message) {
      unsigned char bytes[EVP_MAX_MD_SIZE] = {};
      unsigned int length = 0;
      EXPECT_NE(HMAC(EVP_sha256(), "0123456789abcdef0123456789abcdef", 32,
                     reinterpret_cast<const unsigned char *>(message.data()), message.size(), bytes, &length), nullptr);
      EXPECT_EQ(length, 32u);
      std::string result;
      for (unsigned int i = 0; i < length; ++i) {
        result += "0123456789abcdef"[bytes[i] >> 4];
        result += "0123456789abcdef"[bytes[i] & 15];
      }
      return result;
    };
    std::string request = sign("xnode:task:request:" + context);
    EXPECT_NE(strstr(body, request.c_str()), nullptr);
    const char *action = activeXnodeCreateHarness->proposedAction;
    if (action == nullptr) {
      action = strcmp(operation, "start") == 0 ? "queue" : strcmp(operation, "drop") == 0 ? "forget" : "stopped";
    }
    const char *next = activeXnodeCreateHarness->proposedVersion;
    if (next == nullptr) next = version == 0 && strcmp(operation, "start") != 0 ? "0" : "1";
    std::string reply = sign("xnode:task:response:" + context + ":" + action + ":" + next);
    if (activeXnodeCreateHarness->wrongReply) reply = request;
    EXPECT_EQ(tjsonAddStringToObject(proposal, "proof", reply.c_str()), 0);
    EXPECT_EQ(tjsonAddStringToObject(proposal, "action", action), 0);
    EXPECT_EQ(tjsonAddStringToObject(proposal, "next", next), 0);
    if (activeXnodeCreateHarness->advanceDuringProposal) {
      int32_t id = 1;
      auto *sdb = activeXnodeCreateHarness->node->pSdb;
      auto *task = static_cast<SXnodeTaskObj *>(sdbAcquire(sdb, SDB_XNODE_TASK, &id));
      EXPECT_NE(task, nullptr);
      if (task != nullptr) {
        int64_t revision = 0;
        memcpy(&revision, task->viewRevision, sizeof(revision));
        ++revision;
        memcpy(task->viewRevision, &revision, sizeof(revision));
        sdbRelease(sdb, task);
      }
    }
    if (out == nullptr) {
      tjsonDelete(proposal);
      TAOS_RETURN(TSDB_CODE_INVALID_PARA);
    }
    *out = proposal;
    TAOS_RETURN(TSDB_CODE_SUCCESS);
  }
  if (op == XNODED_CONTROL_CHANGED) {
    activeXnodeCreateHarness->controlChanges.fetch_add(1);
    return handleXnodedResponse(op, R"({"accepted":true})", nullptr, 200, true, target, out);
  }
  activeXnodeCreateHarness->writesAtHttp = activeXnodeCreateHarness->writes;
  if (op == XNODED_DRAIN && activeXnodeCreateHarness->commitDuringDrain != nullptr) {
    EXPECT_EQ(activeXnodeCreateHarness->activeQueue, kXnodeCallWorker);
    int32_t result = -1;
    std::thread apply([&result] {
      result = sdbWrite(activeXnodeCreateHarness->node->pSdb, activeXnodeCreateHarness->commitDuringDrain);
    });
    apply.join();
    EXPECT_EQ(result, TSDB_CODE_SUCCESS);
    activeXnodeCreateHarness->commitDuringDrain = nullptr;
  }
  if (op == XNODED_STATUS) {
    auto *harness = activeXnodeCreateHarness;
    EXPECT_EQ(harness->activeQueue, READ_QUEUE);
    ++harness->observationCalls;
    if (harness->replaceDuringObservation) harness->currentLaunch = false;
    if (harness->taskCheckError != 0) TAOS_RETURN(harness->taskCheckError);
    std::string rows = harness->observationRows != nullptr ? harness->observationRows :
                       harness->liveStatus == nullptr ? "[]" :
                       strcmp(harness->liveStatus, "online") == 0 ? "[[5,15000]]" : "[[5,0]]";
    std::string tag = harness->wrongReply ? "stale" :
        "0af378b6aeabbc012187dbfd3d470e3a2c7053e35c0cc4735ff614fae116d88c";
    return handleXnodedResponse(op, "{\"session\":\"" + tag + "\",\"nodes\":" + rows + "}", nullptr, 200, true,
                                 target, out);
  }
  if (op == XNODED_AGENT_DROP || op == XNODED_REBALANCE_MANUAL) {
    return handleXnodedResponse(op, "bad_private_payload", nullptr, op == XNODED_AGENT_DROP ? 409 : 200, true, target);
  }
  if (op == XNODED_TARGET_CHECK) {
    ++activeXnodeCreateHarness->targetChecks;
    activeXnodeCreateHarness->targetCheckQueue = activeXnodeCreateHarness->activeQueue;
    return handleXnodedResponse(op, R"({"conflict":false})", nullptr, 200, true, target, out);
  } else {
    ++activeXnodeCreateHarness->taskChecks;
    if (op == XNODED_TASK_CHECK && body != nullptr) activeXnodeCreateHarness->taskCheckBody = body;
    activeXnodeCreateHarness->taskCheckQueue = activeXnodeCreateHarness->activeQueue;
    if (activeXnodeCreateHarness->taskCheckError != 0) {
      TAOS_RETURN(activeXnodeCreateHarness->taskCheckError);
    }
  }
  TAOS_RETURN(TSDB_CODE_SUCCESS);
}

static STrans *captureXnodeCreateTransaction(SMnode *, ETrnPolicy, ETrnConflct, const SRpcMsg *req, const char *name) {
  if (strcmp(name, "update-xnode-task") == 0 && activeXnodeCreateHarness->proposals > 0) EXPECT_EQ(req, nullptr);
  ++activeXnodeCreateHarness->transactions;
  activeXnodeCreateHarness->transactionQueue = activeXnodeCreateHarness->activeQueue;
  terrno = activeXnodeCreateHarness->transactionError;
  return nullptr;
}

static int32_t countXnodeJobIdScans(SSdb *, ESdbType type) {
  if (type == SDB_XNODE_JOB) ++activeXnodeCreateHarness->jobIdScans;
  return 1;
}

static void *rejectTaskTableScan(SSdb *, ESdbType type, void *, void **obj) {
  EXPECT_NE(type, SDB_XNODE_TASK);
  *obj = nullptr;
  return nullptr;
}

static int32_t dropBeforeXnodeWrite(void *mgmt, FMndXnodeWrite writeFp, void *arg) {
  auto *harness = static_cast<XnodeCreateHandlerHarness *>(mgmt);
  SXnodeTaskObj task = {};
  task.id = 1;
  task.desiredState = XNODE_TASK_DESIRED_STATE_STOPPED;
  SSdbRaw *raw = mndXnodeTaskActionEncode(&task);
  if (raw == nullptr) return terrno;
  EXPECT_EQ(sdbSetRawStatus(raw, SDB_STATUS_DROPPED), TSDB_CODE_SUCCESS);
  EXPECT_EQ(sdbWrite(harness->node->pSdb, raw), TSDB_CODE_SUCCESS);
  return runFakeXnodeWrite(mgmt, writeFp, arg);
}

// The earlier DROP can finish between the privilege lookup and the
// pending-transaction check. Its old Job reference still exists.
static void finishJobDropAtBarrier(SSdb *sdb, ESdbType type, sdbTraverseFp, void *, void *, void *) {
  if (type != SDB_TRANS) return;
  SXnodeJobObj job = {};
  job.id = 41;
  job.taskId = 1;
  job.desiredState = XNODE_TASK_DESIRED_STATE_STOPPED;
  SSdbRaw *raw = mndXnodeJobActionEncode(&job);
  ASSERT_NE(raw, nullptr);
  ASSERT_EQ(sdbSetRawStatus(raw, SDB_STATUS_DROPPED), TSDB_CODE_SUCCESS);
  ASSERT_EQ(sdbWrite(sdb, raw), TSDB_CODE_SUCCESS);
}

static void moveJobAtBarrier(SSdb *sdb, ESdbType type, sdbTraverseFp, void *, void *, void *) {
  if (type != SDB_TRANS) return;
  SXnodeJobObj job = {};
  job.id = 41;
  job.taskId = 1;
  job.xnodeId = 6;
  job.executionVersion = 8;
  job.desiredState = XNODE_TASK_DESIRED_STATE_RUNNING;
  SSdbRaw *raw = mndXnodeJobActionEncode(&job);
  ASSERT_NE(raw, nullptr);
  ASSERT_EQ(sdbSetRawStatus(raw, SDB_STATUS_READY), TSDB_CODE_SUCCESS);
  ASSERT_EQ(sdbWrite(sdb, raw), TSDB_CODE_SUCCESS);
}

static int32_t captureJobProposal(SMnode *, STrans *trans) {
  const auto *action = static_cast<const STransAction *>(taosArrayGet(trans->commitActions, 0));
  if (action == nullptr || action->pRaw == nullptr || action->pRaw->type != SDB_XNODE_JOB) return TSDB_CODE_INVALID_MSG;
  int32_t id = 0;
  if (sdbGetRawInt32(action->pRaw, 0, &id) != 0) return TSDB_CODE_INVALID_MSG;
  activeXnodeCreateHarness->proposedJobIds.push_back(id);
  return TSDB_CODE_SUCCESS;
}

class XnodeCreateHandlerTest : public ::testing::Test {
 protected:
  void StartNotifier() {
    ASSERT_FALSE(notifierStarted_);
    ASSERT_EQ(mndInitXnodeNotifier(&node_), TSDB_CODE_SUCCESS);
    notifierStarted_ = true;
  }

  bool WaitForControlChanges(int32_t expected) {
    for (int32_t attempt = 0; attempt < 100; ++attempt) {
      if (harness_.controlChanges.load() >= expected) return true;
      taosMsleep(10);
    }
    return harness_.controlChanges.load() >= expected;
  }

  void SetUp() override {
    savedErrno_ = terrno;
    SSdbOpt options = {};
    options.path = TD_TMP_DIR_PATH "xnode_create_handler";
    options.pMnode = &node_;
    taosRemoveDir(options.path);
    node_.deploy = true;
    node_.pSdb = sdbInit(&options);
    ASSERT_NE(node_.pSdb, nullptr);
    node_.selfDnodeId = 1;
    node_.clusterId = 42;
    ASSERT_EQ(mndInitDnode(&node_), TSDB_CODE_SUCCESS);
    ASSERT_EQ(mndInitMnode(&node_), TSDB_CODE_SUCCESS);
    AddMember(1, TAOS_SYNC_ROLE_VOTER);
    ASSERT_EQ(mndInitTrans(&node_), TSDB_CODE_SUCCESS);
    ASSERT_EQ(mndInitXnode(&node_), TSDB_CODE_SUCCESS);

    fakeXnodeCreateUser = {};
    fakeXnodeCreateUser.uid = 1;
    fakeXnodeCreateUser.acctId = 1;
    fakeXnodeCreateUser.enable = true;
    fakeXnodeCreateUser.superUser = true;
    fakeXnodeCreateUser.passwordLifeTime = -1;
    tstrncpy(fakeXnodeCreateUser.user, "root", sizeof(fakeXnodeCreateUser.user));

    node_.msgCb.mgmt = &harness_;
    node_.msgCb.statusRpc = &harness_;
    node_.msgCb.putToQueueFp = captureXnodeCreateQueue;
    node_.runXnodeWrite = runFakeXnodeWrite;
    harness_.node = &node_;
    activeXnodeCreateHarness = &harness_;
    stub_.set(mndIsLeader, fakeXnodeLeader);
    stub_.set(mndGetTerm, fakeXnodeTerm);
    stub_.set(syncNodeGetConfig, fakeXnodeConfig);
    stub_.set(syncGetState, fakeXnodeSyncState);
    stub_.set(rpcSendRecvWithTimeout, fakeXnodeProbe);
    stub_.set(xnodeMgmtCaptureSession, captureFakeLaunch);
    stub_.set(xnodeMgmtMatchesSession, fakeXnodeSession);
    stub_.set(xnodeMgmtRecordConfirmation, fakeRecordConfirmation);
    stub_.set(xnodeMgmtConfirmationFresh, fakeConfirmationFresh);
    stub_.set(mndAcquireUser, acquireFakeXnodeCreateUser);
    stub_.set(mndReleaseUser, releaseFakeXnodeCreateUser);
    stub_.set(mndXnodeEnsureUserTaskToken, createFakeXnodeTaskToken);
    stub_.set(mndXnodedRequest, captureXnodeTaskCheck);
    stub_.set(mndTransCreate, captureXnodeCreateTransaction);
  }

  void TearDown() override {
    if (notifierStarted_) {
      mndCleanupXnodeNotifier(&node_);
      notifierStarted_ = false;
    }
    stub_.reset(mndIsLeader);
    stub_.reset(mndGetTerm);
    stub_.reset(syncNodeGetConfig);
    stub_.reset(syncGetState);
    stub_.reset(rpcSendRecvWithTimeout);
    stub_.reset(xnodeMgmtCaptureSession);
    stub_.reset(xnodeMgmtMatchesSession);
    stub_.reset(xnodeMgmtRecordConfirmation);
    stub_.reset(xnodeMgmtConfirmationFresh);
    stub_.reset(mndTransCreate);
    stub_.reset(mndXnodedRequest);
    stub_.reset(mndXnodeEnsureUserTaskToken);
    stub_.reset(mndReleaseUser);
    stub_.reset(mndAcquireUser);
    activeXnodeCreateHarness = nullptr;
    if (node_.pSdb != nullptr) sdbCleanup(node_.pSdb);
    taosRemoveDir(TD_TMP_DIR_PATH "xnode_create_handler");
    terrno = savedErrno_;
  }

  void AddMember(int32_t id, ESyncRole role, ESdbStatus status = SDB_STATUS_READY) {
    auto &config = harness_.config;
    auto &peer = config.nodeInfo[config.totalReplicaNum++];
    if (role == TAOS_SYNC_ROLE_VOTER) ++config.replicaNum;
    peer.nodeId = id;
    peer.clusterId = node_.clusterId;
    peer.nodeRole = role;
    peer.nodePort = 7000 + id;
    tstrncpy(peer.nodeFqdn, "localhost", sizeof(peer.nodeFqdn));
    SDnodeObj dnode = {};
    dnode.id = id;
    dnode.port = peer.nodePort;
    tstrncpy(dnode.fqdn, peer.nodeFqdn, sizeof(dnode.fqdn));
    auto *sdb = node_.pSdb;
    auto *raw = sdb->encodeFps[SDB_DNODE](&dnode);
    ASSERT_NE(raw, nullptr);
    ASSERT_EQ(sdbSetRawStatus(raw, SDB_STATUS_READY), TSDB_CODE_SUCCESS);
    ASSERT_EQ(sdbWrite(sdb, raw), TSDB_CODE_SUCCESS);
    SMnodeObj mnode = {};
    mnode.id = id;
    mnode.role = role;
    raw = sdb->encodeFps[SDB_MNODE](&mnode);
    ASSERT_NE(raw, nullptr);
    ASSERT_EQ(sdbSetRawStatus(raw, status), TSDB_CODE_SUCCESS);
    ASSERT_EQ(sdbWrite(sdb, raw), TSDB_CODE_SUCCESS);
  }

  void SeedTask(int8_t type, const char *sink, const char *name = "control-task", int64_t version = 0,
                const char *status = nullptr, int32_t owner = 0, const char *source = "tmq:///source") {
    SXnodeTaskObj task = {};
    task.id = 1;
    task.xnodeId = owner;
    task.type = type;
    task.name = (char *)name;
    task.nameLen = strlen(task.name) + 1;
    task.sourceType = XNODE_TASK_SOURCE_DSN;
    task.sourceDsn = (char *)source;
    task.sourceDsnLen = strlen(task.sourceDsn) + 1;
    task.sinkType = XNODE_TASK_SINK_DSN;
    task.sinkDsn = (char *)sink;
    task.sinkDsnLen = strlen(sink) + 1;
    task.createdBy = (char *)"root";
    task.createdByLen = strlen(task.createdBy) + 1;
    task.executionVersion = version;
    task.status = (char *)status;
    task.statusLen = status == nullptr ? 0 : strlen(status) + 1;
    task.desiredState = version > 0 && status == nullptr ? XNODE_TASK_DESIRED_STATE_RUNNING : XNODE_TASK_DESIRED_STATE_STOPPED;
    SSdbRaw *raw = mndXnodeTaskActionEncode(&task);
    ASSERT_NE(raw, nullptr);
    ASSERT_EQ(sdbSetRawStatus(raw, SDB_STATUS_READY), TSDB_CODE_SUCCESS);
    ASSERT_EQ(sdbWrite(node_.pSdb, raw), TSDB_CODE_SUCCESS);
    harness_.transactionError = TSDB_CODE_MND_TRANS_CONFLICT;
  }

  template <typename Request>
  int32_t ProcessControl(tmsg_t type, Request *control, int32_t (*serialize)(void *, int32_t, Request *)) {
    int32_t size = serialize(nullptr, 0, control);
    if (size <= 0) return TSDB_CODE_INVALID_MSG;
    std::vector<char> content(size);
    if (serialize(content.data(), size, control) != size) return TSDB_CODE_INVALID_MSG;
    SRpcMsg request = {};
    request.msgType = type;
    request.pCont = content.data();
    request.contLen = size;
    request.info.node = &node_;
    tstrncpy(request.info.conn.user, "root", sizeof(request.info.conn.user));
    MndMsgFp handler = node_.msgFp[TMSG_INDEX(type)];
    bool writeContext = harness_.activeQueue == WRITE_QUEUE;
    bool previous = writeContext ? mndWriteContextEnter() : false;
    int32_t code = handler == nullptr ? TSDB_CODE_INVALID_MSG : handler(&request);
    if (writeContext) mndWriteContextLeave(previous);
    rpcFreeCont(request.info.rsp);
    return code;
  }

  int32_t CreateJob() {
    SMCreateXnodeJobReq create = {};
    create.tid = 1;
    create.xnodeId = 5;
    create.config = xCreateCowStr(2, (char *)"{}", false);
    EQueueType previousQueue = harness_.activeQueue;
    harness_.activeQueue = WRITE_QUEUE;
    int32_t code = ProcessControl(TDMT_MND_CREATE_XNODE_JOB, &create, tSerializeSMCreateXnodeJobReq);
    harness_.activeQueue = previousQueue;
    tFreeSMCreateXnodeJobReq(&create);
    return code;
  }

  void SeedController() {
    SXnodeUserPassObj user = {};
    user.id = 1;
    user.user = (char *)"root";
    user.userLen = 5;
    SSdbRaw *raw = mndXnodeUserPassActionEncode(&user);
    ASSERT_NE(raw, nullptr);
    ASSERT_EQ(sdbSetRawStatus(raw, SDB_STATUS_READY), TSDB_CODE_SUCCESS);
    ASSERT_EQ(sdbWrite(node_.pSdb, raw), TSDB_CODE_SUCCESS);
    harness_.activeQueue = WRITE_QUEUE;
  }

  void SeedDeletion(int64_t version) {
    SeedTask(XNODE_TASK_TYPE_NORMAL, "taos:///analytics", "control-task", version, "deleting");
    SeedController();
  }

  void SeedOwner(int32_t id) {
    SXnodeObj owner = {};
    owner.id = id;
    owner.url = (char *)"localhost:6055";
    owner.urlLen = strlen(owner.url) + 1;
    auto *raw = mndXnodeActionEncode(&owner);
    ASSERT_NE(raw, nullptr);
    ASSERT_EQ(sdbSetRawStatus(raw, SDB_STATUS_READY), TSDB_CODE_SUCCESS);
    ASSERT_EQ(sdbWrite(node_.pSdb, raw), TSDB_CODE_SUCCESS);
  }

  void SeedPlan(int64_t version = 1) {
    SeedController();
    SeedOwner(5);
    SeedTask(XNODE_TASK_TYPE_NORMAL, "taos:///analytics", "control-task", version);
    int32_t id = 1;
    auto *task = static_cast<SXnodeTaskObj *>(sdbAcquire(node_.pSdb, SDB_XNODE_TASK, &id));
    ASSERT_NE(task, nullptr);
    task->planSize = XNODE_PLAN_UNSET;
    sdbRelease(node_.pSdb, task);
    stub_.reset(mndTransCreate);
    deletionProposalCalls = 0;
    deletionFailProposal = 0;
    stub_.set(mndSyncPropose, applyDeletionProposal);
  }

  int32_t ChangeNode(tmsg_t type, int32_t owner, bool force = false) {
    auto previous = harness_.activeQueue;
    harness_.activeQueue = kXnodeCallWorker;
    int32_t code;
    if (type == TDMT_MND_DROP_XNODE) {
      SMDropXnodeReq drop = {};
      drop.xnodeId = owner;
      drop.force = force;
      code = ProcessControl(type, &drop, tSerializeSMDropXnodeReq);
    } else {
      SMDrainXnodeReq drain = {};
      drain.xnodeId = owner;
      code = ProcessControl(type, &drain, tSerializeSMDrainXnodeReq);
    }
    harness_.activeQueue = previous;
    return code;
  }

  // A transaction restored from PREPARE can still commit even if none of
  // the affected rows are visible yet.
  void SeedPending(SSdbRaw *raw, ESdbStatus status = SDB_STATUS_READY) {
    ASSERT_NE(raw, nullptr);
    bool previous = mndWriteContextEnter();
    STrans *trans = mndTransCreate(&node_, TRN_POLICY_RETRY, TRN_CONFLICT_NOTHING, nullptr, "pending-xnode");
    mndWriteContextLeave(previous);
    ASSERT_NE(trans, nullptr);
    ASSERT_EQ(sdbSetRawStatus(raw, status), TSDB_CODE_SUCCESS);
    ASSERT_EQ(mndTransAppendCommitlog(trans, raw), TSDB_CODE_SUCCESS);
    auto *pending = mndTransEncode(trans);
    mndTransDrop(trans);
    ASSERT_NE(pending, nullptr);
    ASSERT_EQ(sdbSetRawStatus(pending, SDB_STATUS_READY), TSDB_CODE_SUCCESS);
    ASSERT_EQ(sdbWrite(node_.pSdb, pending), TSDB_CODE_SUCCESS);
  }

  static constexpr const char *firstInstance = "550e8400-e29b-41d4-a716-446655440000";
  static constexpr const char *nextInstance = "f2345678-9abc-4def-8123-456789abcdef";
  static constexpr const char *appendOne =
      "1:550e8400-e29b-41d4-a716-446655440000:"
      "f2c9ab9cae7ff08e09d09192d2ba140a46e822dcf28fb81fa02238adaf134cc3";
  static constexpr const char *appendFirst =
      "2:550e8400-e29b-41d4-a716-446655440000:"
      "e3ea51d74495bf2bdce8f15c2b3f7f6676694c3e84b00e2a8b918a82ce8cb017";
  static constexpr const char *appendSecond =
      "2:550e8400-e29b-41d4-a716-446655440000:"
      "94228d3392693cc7babf2adb2352b5de80946fc36c589077a1fe2cbeefa40568";
  static constexpr const char *appendThird =
      "3:550e8400-e29b-41d4-a716-446655440000:"
      "23d3061a2ae57a2015a8fdd242ba5cf4bfdd11336789607727923633a448dcb1";
  static constexpr const char *publishDirect =
      "direct:550e8400-e29b-41d4-a716-446655440000:"
      "7a06ac8c1468c980a3750395145b21dc6f0ef2f5e3dd177a31ed535b28b9a48d";
  static constexpr const char *retainDirect =
      "retain:550e8400-e29b-41d4-a716-446655440000:"
      "29240b38bee97b1a2293f7cdefd1cd799163e549524ddb507cecb5b77a94f862";
  static constexpr const char *redirectDirect =
      "redirect:f2345678-9abc-4def-8123-456789abcdef:"
      "4438b466dda3b975cd2ba394d3aa866bf0cb2c058bf261c44ae4371c435ae85e";
  static constexpr const char *restartDirect =
      "move:-1:f2345678-9abc-4def-8123-456789abcdef:"
      "ea1d5221050bf4dadb064988fb35045c9a10baf6ee01e035221e8fc1cb07c174";
  static constexpr const char *moveDirect =
      "move:-1:f2345678-9abc-4def-8123-456789abcdef:"
      "ce5deef387461122cd916d23d86f6651d2b40d91328e7e6b169b85c398b53c5a";
  static constexpr const char *moveJob =
      "move:1:f2345678-9abc-4def-8123-456789abcdef:"
      "cec9eece78e6528af66a43282d83afd19a356bc278999e0bc43505e401b8e5b7";
  static constexpr const char *restartJob =
      "move:1:f2345678-9abc-4def-8123-456789abcdef:"
      "5ca7f5af75f4bc214589013d7a5a6f509e755632f64d2ed9cefa14944c859c71";
  static constexpr const char *restartJob41 =
      "move:41:f2345678-9abc-4def-8123-456789abcdef:"
      "594f007a74df3e2ca816b60dcd8b24799ee7c8f626fa20073559604d1fa5f08c";

  int32_t Append(const char *condition, int32_t owner = 5) {
    SMCreateXnodeJobReq create = {};
    create.tid = 1;
    create.xnodeId = owner;
    create.config = xCreateCowStr(2, "{}", false);
    create.control = xCreateCowStr(strlen(condition), condition, false);
    return ProcessControl(TDMT_MND_CREATE_XNODE_JOB, &create, tSerializeSMCreateXnodeJobReq);
  }

  int32_t PlanDecision(const char *condition, int32_t owner = 0,
                       const char *status = nullptr, const char *reason = nullptr) {
    SMUpdateXnodeTaskReq update = {};
    update.tid = 1;
    update.xnodeId = owner;
    if (status != nullptr) update.status = xCreateCowStr(strlen(status), status, false);
    if (reason != nullptr) update.reason = xCreateCowStr(strlen(reason), reason, false);
    update.control = xCreateCowStr(strlen(condition), condition, false);
    return ProcessControl(TDMT_MND_UPDATE_XNODE_TASK, &update, tSerializeSMUpdateXnodeTaskReq);
  }

  static constexpr const char *lease = "lease:00112233445566778899aabbccddeeff:"
                                       "0e7b57ce478f3f9719b39baf892f8fd613daa2dbba48f3cd920f83d72dc73f32";

  int32_t Confirm(const char *condition = lease, int32_t tid = 0, int32_t owner = 0) {
    SMUpdateXnodeTaskReq update = {};
    update.tid = tid;
    update.xnodeId = owner;
    if (condition != nullptr) update.control = xCreateCowStr(strlen(condition), condition, false);
    EQueueType caller = harness_.activeQueue;
    harness_.activeQueue = READ_QUEUE;
    int32_t result = ProcessControl(TDMT_MND_XNODE_CONFIRM_CONTROLLER, &update, tSerializeSMUpdateXnodeTaskReq);
    harness_.activeQueue = caller;
    return result;
  }

  void SeedControlJob(int64_t version, const char *status = nullptr) {
    SXnodeJobObj job = {};
    job.id = 41;
    job.taskId = 1;
    job.xnodeId = 5;
    job.executionVersion = version;
    job.status = const_cast<char *>(status);
    job.statusLen = status ? strlen(status) + 1 : 0;
    job.desiredState = XNODE_TASK_DESIRED_STATE_RUNNING;
    auto *raw = mndXnodeJobActionEncode(&job);
    ASSERT_NE(raw, nullptr);
    ASSERT_EQ(sdbSetRawStatus(raw, SDB_STATUS_READY), TSDB_CODE_SUCCESS);
    ASSERT_EQ(sdbWrite(node_.pSdb, raw), TSDB_CODE_SUCCESS);
  }

  void RejectCompletedPlanRebind() {
    SeedPlan();
    SeedOwner(6);
    ASSERT_EQ(Append(appendOne), TSDB_CODE_ACTION_IN_PROGRESS);
    SMUpdateXnodeTaskReq update = {};
    update.tid = 1;
    update.xnodeId = 6;
    auto *task = static_cast<SXnodeTaskObj *>(sdbAcquire(node_.pSdb, SDB_XNODE_TASK, &update.tid));
    ASSERT_NE(task, nullptr);
    SXnodeTaskObj completed = *task;
    completed.status = (char *)"completed";
    completed.statusLen = sizeof("completed");
    auto *raw = mndXnodeTaskActionEncode(&completed);
    sdbRelease(node_.pSdb, task);
    ASSERT_NE(raw, nullptr);
    ASSERT_EQ(sdbSetRawStatus(raw, SDB_STATUS_READY), TSDB_CODE_SUCCESS);
    ASSERT_EQ(sdbWrite(node_.pSdb, raw), TSDB_CODE_SUCCESS);
    ASSERT_EQ(ProcessControl(TDMT_MND_UPDATE_XNODE_TASK, &update, tSerializeSMUpdateXnodeTaskReq),
              TSDB_CODE_MND_XNODE_INVALID_MSG);
    ExpectPlan(1, 1);
    ExpectShow(TSDB_MGMT_TABLE_XNODE_TASKS, "completed", "running");
    harness_.activeQueue = kXnodeCallWorker;
    harness_.proposedVersion = "2";
  }

  void ExpectShow(EShowType type, const char *status, const char *desired = nullptr,
                  const char *reason = nullptr, bool control = false, bool twoPages = false,
                  const char *instance = nullptr) {
    const char *name = type == TSDB_MGMT_TABLE_XNODES ? TSDB_INS_TABLE_XNODES
                       : type == TSDB_MGMT_TABLE_XNODE_TASKS ? TSDB_INS_TABLE_XNODE_TASKS
                                                            : TSDB_INS_TABLE_XNODE_JOBS;
    const auto *table = getSysTableMeta(TSDB_INFORMATION_SCHEMA_DB, name);
    ASSERT_NE(table, nullptr);
    std::vector<SSchema> schema(table->colNum);
    STableMetaRsp meta = {};
    meta.pSchemas = schema.data();
    meta.numOfColumns = table->colNum;
    SShowObj show = {};
    show.type = type;
    show.pMeta = &meta;
    show.numOfColumns = table->colNum;
    if (control) {
      show.numOfColumns += getXnodeControlColumns(name, &show.xnodeControlColumns);
      ASSERT_NE(show.xnodeControlColumns, nullptr);
    }
    SRpcMsg req = {};
    req.info.node = &node_;
    tstrncpy(req.info.conn.user, "root", sizeof(req.info.conn.user));
    SSDataBlock *block = nullptr;
    ASSERT_EQ(createDataBlock(&block), 0);
    for (int i = 0; i < table->colNum; ++i) {
      SColumnInfoData col = {};
      col.info.bytes = schema[i].bytes = table->schema[i].bytes;
      col.info.type = schema[i].type = table->schema[i].type;
      col.info.colId = schema[i].colId = i + 1;
      ASSERT_EQ(blockDataAppendColInfo(block, &col), 0);
    }
    for (int idx = table->colNum; idx < show.numOfColumns; ++idx) {
      const auto& extra = show.xnodeControlColumns[idx - table->colNum];
      SColumnInfoData col = {};
      col.info.bytes = extra.bytes;
      col.info.type = extra.type;
      col.info.colId = extra.colId;
      ASSERT_EQ(blockDataAppendColInfo(block, &col), 0);
    }
    ASSERT_EQ(blockDataEnsureCapacity(block, 2), 0);
    auto retrieve = node_.showMgmt.retrieveFps[type];
    ASSERT_NE(retrieve, nullptr);
    const EQueueType caller = harness_.activeQueue;
    harness_.activeQueue = READ_QUEUE;
    ASSERT_EQ(retrieve(&req, &show, block, twoPages ? 1 : 2), 1);
    if (control && type == TSDB_MGMT_TABLE_XNODES) {
      auto *drain = static_cast<SColumnInfoData *>(taosArrayGet(block->pDataBlock, 5));
      ASSERT_NE(drain, nullptr);
      ASSERT_FALSE(colDataIsNull_s(drain, 0));
      EXPECT_FALSE(*reinterpret_cast<bool *>(colDataGetData(drain, 0)));
      EXPECT_EQ(show.pShowCache, nullptr);
    }
    if (control && type != TSDB_MGMT_TABLE_XNODES) {
      const auto &extra = show.xnodeControlColumns[show.numOfColumns - table->colNum - 1];
      EXPECT_STREQ(extra.name, "xnode_instance_id");
      auto *col = static_cast<SColumnInfoData *>(taosArrayGet(block->pDataBlock, show.numOfColumns - 1));
      ASSERT_NE(col, nullptr);
      if (instance != nullptr) {
        ASSERT_FALSE(colDataIsNull_s(col, 0));
        const char *data = colDataGetData(col, 0);
        EXPECT_EQ(std::string(varDataVal(data), varDataLen(data)), instance);
      } else {
        EXPECT_TRUE(colDataIsNull_s(col, 0));
      }
    }
    for (int i = 0; i < table->colNum; ++i) {
      const char *colName = table->schema[i].name;
      EXPECT_STRNE(colName, "xnode_instance_id");
      const char *expected = strcmp(colName, "status") == 0 ? status
                             : strcmp(colName, "desired_state") == 0 ? desired
                             : strcmp(colName, "reason") == 0 ? reason : nullptr;
      if (expected == nullptr) continue;
      auto *col = static_cast<SColumnInfoData *>(taosArrayGet(block->pDataBlock, i));
      if (colDataIsNull_s(col, 0)) {
        ADD_FAILURE() << colName << " is NULL";
      } else {
        const char *data = colDataGetData(col, 0);
        EXPECT_EQ(std::string(varDataVal(data), varDataLen(data)), expected) << colName;
      }
    }
    if (twoPages) {
      ASSERT_NE(show.pShowCache, nullptr);
      blockDataCleanup(block);
      harness_.currentLaunch = false;
      ASSERT_EQ(retrieve(&req, &show, block, 1), 1);
      auto *column = static_cast<SColumnInfoData *>(taosArrayGet(block->pDataBlock, 2));
      ASSERT_FALSE(colDataIsNull_s(column, 0));
      const char *data = colDataGetData(column, 0);
      EXPECT_EQ(std::string(varDataVal(data), varDataLen(data)), "unknown");
      if (show.pIter != nullptr) sdbCancelFetchByType(node_.pSdb, show.pIter, SDB_XNODE);
    }
    if (show.freeShowCache != nullptr) show.freeShowCache(show.pShowCache);
    blockDataDestroy(block);
    harness_.activeQueue = caller;
  }

  void ExpectPlan(int32_t size, int32_t count, int64_t version = 1) {
    int32_t id = 1;
    auto *task = static_cast<SXnodeTaskObj *>(sdbAcquire(node_.pSdb, SDB_XNODE_TASK, &id));
    ASSERT_NE(task, nullptr);
    EXPECT_EQ(task->executionVersion, version);
    EXPECT_EQ(task->planSize, size);
    EXPECT_EQ(task->jobCount, count);
    sdbRelease(node_.pSdb, task);
    EXPECT_EQ(sdbGetSize(node_.pSdb, SDB_XNODE_JOB), count);
  }

  int32_t Finalize(const char *proof, const char *reason = nullptr) {
    SMUpdateXnodeTaskReq update = {};
    update.tid = 1;
    update.status = xCreateCowStr(12, "cleanup_done", false);
    if (proof != nullptr) update.control = xCreateCowStr(strlen(proof), proof, false);
    if (reason != nullptr) update.reason = xCreateCowStr(strlen(reason), reason, false);
    return ProcessControl(TDMT_MND_UPDATE_XNODE_TASK, &update, tSerializeSMUpdateXnodeTaskReq);
  }

  SRpcMsg CreateRequest(bool databaseSink, std::vector<char> *content, const char *dsn = "mysql://localhost/database",
                        int32_t owner = 0) {
    SMCreateXnodeTaskReq create = {};
    create.xnodeId = owner;
    const char *name = databaseSink ? "database-task" : "dsn-task";
    const char *source = "tmq:///source";
    const char *sink = databaseSink ? "analytics" : dsn;
    create.name = xCreateCowStr(strlen(name), (char *)name, false);
    create.source = xCreateTaskSource(XNODE_TASK_SOURCE_DSN, strlen(source), (char *)source);
    create.sink = xCreateTaskSink(databaseSink ? XNODE_TASK_SINK_DATABASE : XNODE_TASK_SINK_DSN, strlen(sink),
                                  (char *)sink);
    int32_t size = tSerializeSMCreateXnodeTaskReq(nullptr, 0, &create);
    EXPECT_GT(size, 0);
    content->resize(size);
    EXPECT_EQ(tSerializeSMCreateXnodeTaskReq(content->data(), size, &create), size);
    tFreeSMCreateXnodeTaskReq(&create);

    SRpcMsg request = {};
    request.msgType = TDMT_MND_CREATE_XNODE_TASK;
    request.pCont = content->data();
    request.contLen = content->size();
    request.info.node = &node_;
    tstrncpy(request.info.conn.user, "root", sizeof(request.info.conn.user));
    return request;
  }

  int32_t EditStart(const char *condition = "edit:start:0:0") {
    SMUpdateXnodeTaskReq update = {};
    update.tid = 1;
    update.control = xCreateCowStr(strlen(condition), condition, false);
    char source[] = "tmq:///new_source";
    char sink[] = "taos:///new_target";
    update.source = xCreateTaskSource(XNODE_TASK_SOURCE_DSN, strlen(source), source);
    update.sink = xCreateTaskSink(XNODE_TASK_SINK_DSN, strlen(sink), sink);
    return ProcessControl(TDMT_MND_EDIT_XNODE_TASK, &update, tSerializeSMUpdateXnodeTaskReq);
  }

  int32_t AlterReplica() {
    SeedController();
    SeedTask(XNODE_TASK_TYPE_REPLICA, "taos:///analytics");
    SMUpdateXnodeTaskReq update = {};
    update.tid = 1;
    const char *dsn = "taos:///other";
    update.sink = xCreateTaskSink(XNODE_TASK_SINK_DSN, strlen(dsn), const_cast<char *>(dsn));
    int32_t code = ProcessControl(TDMT_MND_UPDATE_XNODE_TASK, &update, tSerializeSMUpdateXnodeTaskReq);
    tFreeSMUpdateXnodeTaskReq(&update);
    return code;
  }

  int32_t ProcessNextAlter() {
    if (harness_.queued.empty()) return TSDB_CODE_INVALID_MSG;
    QueuedXnodeCreateRequest queued = std::move(harness_.queued.front());
    harness_.queued.pop_front();
    harness_.activeQueue = queued.queue;
    SRpcMsg request = queued.message;
    request.pCont = queued.content.data();
    request.contLen = queued.content.size();
    MndMsgFp handler = node_.msgFp[TMSG_INDEX(TDMT_MND_UPDATE_XNODE_TASK)];
    EXPECT_NE(handler, nullptr);
    bool previous = queued.queue == WRITE_QUEUE ? mndWriteContextEnter() : false;
    int32_t code = handler == nullptr ? TSDB_CODE_INVALID_MSG : handler(&request);
    if (queued.queue == WRITE_QUEUE) mndWriteContextLeave(previous);
    rpcFreeCont(request.info.rsp);
    return code;
  }

  void QueueRdbAlter(int32_t owner) {
    SeedOwner(3);
    SeedOwner(5);
    SeedTask(XNODE_TASK_TYPE_NORMAL, "mysql://user@localhost:3306/db?table=t&primary_key=ts",
             "control-task", 2, "stopped", 3, "tmq+ws://localhost:6041/db?query=select%20ts%20from%20t");
    SMUpdateXnodeTaskReq update = {};
    update.tid = 1;
    update.xnodeId = owner;
    char sink[] = "mysql://user@localhost:3306/db?table=t&primary_key=ts&batch_size=20";
    update.sink = xCreateTaskSink(XNODE_TASK_SINK_DSN, strlen(sink), sink);
    harness_.activeQueue = WRITE_QUEUE;
    ASSERT_EQ(ProcessControl(TDMT_MND_UPDATE_XNODE_TASK, &update, tSerializeSMUpdateXnodeTaskReq),
              TSDB_CODE_ACTION_IN_PROGRESS);
    ASSERT_EQ(ProcessNextAlter(), TSDB_CODE_ACTION_IN_PROGRESS);
  }

  int32_t ProcessNextQueuedRequest() {
    if (harness_.queued.empty()) return TSDB_CODE_INVALID_MSG;
    QueuedXnodeCreateRequest queued = std::move(harness_.queued.front());
    harness_.queued.pop_front();
    harness_.activeQueue = queued.queue;
    SRpcMsg request = queued.message;
    request.pCont = queued.content.data();
    request.contLen = queued.content.size();
    MndMsgFp handler = node_.msgFp[TMSG_INDEX(TDMT_MND_CREATE_XNODE_TASK)];
    EXPECT_NE(handler, nullptr);
    bool previous = queued.queue == WRITE_QUEUE ? mndWriteContextEnter() : false;
    int32_t code = handler == nullptr ? TSDB_CODE_INVALID_MSG : handler(&request);
    if (queued.queue == WRITE_QUEUE) mndWriteContextLeave(previous);
    return code;
  }

  SMnode node_ = {};
  bool notifierStarted_ = false;
  XnodeCreateHandlerHarness harness_;
  int32_t savedErrno_ = 0;
  Stub stub_;
};

TEST_F(XnodeCreateHandlerTest, QueuedStopRejectsReplacedControllerInTheSameTerm) {
  SeedTask(XNODE_TASK_TYPE_NORMAL, "taos:///analytics");
  SMStopXnodeTaskReq stop = {};
  stop.tid = 1;
  harness_.currentLaunch = false;
  EXPECT_EQ(ProcessControl(TDMT_MND_STOP_XNODE_TASK, &stop, tSerializeSMStopXnodeTaskReq), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(harness_.proposals, 1);
  EXPECT_EQ(harness_.transactions, 0);
  EXPECT_EQ(harness_.taskChecks, 0);
}

TEST_F(XnodeCreateHandlerTest, QueuedStopDoesNotAcceptAnEchoAsAProposal) {
  SeedTask(XNODE_TASK_TYPE_NORMAL, "taos:///analytics");
  SMStopXnodeTaskReq stop = {};
  stop.tid = 1;
  harness_.wrongReply = true;
  EXPECT_EQ(ProcessControl(TDMT_MND_STOP_XNODE_TASK, &stop, tSerializeSMStopXnodeTaskReq),
            TSDB_CODE_MND_XNODE_INVALID_MSG);
  EXPECT_EQ(harness_.transactions, 0);
  EXPECT_EQ(harness_.taskChecks, 0);
}

TEST_F(XnodeCreateHandlerTest, QueuedStartRejectsInvalidSuccessor) {
  SeedTask(XNODE_TASK_TYPE_NORMAL, "taos:///analytics");
  SMStartXnodeTaskReq start = {};
  start.tid = 1;
  for (auto version : {"0", "2", "01", "-1", "9223372036854775808"}) {
    harness_.proposedVersion = version;
    EXPECT_NE(ProcessControl(TDMT_MND_START_XNODE_TASK, &start, tSerializeSMStartXnodeTaskReq), TSDB_CODE_SUCCESS);
    EXPECT_EQ(harness_.transactions, 0);
  }
  EXPECT_EQ(harness_.proposals, 5);
}

TEST_F(XnodeCreateHandlerTest, QueuedStopOfALegacyTaskDoesNotActivateNewMetadata) {
  SeedTask(XNODE_TASK_TYPE_NORMAL, "taos:///analytics");
  stub_.reset(mndTransCreate);
  deletionProposalCalls = 0;
  deletionFailProposal = 0;
  Stub sync;
  sync.set(mndSyncPropose, applyDeletionProposal);
  SMStopXnodeTaskReq stop = {};
  stop.tid = 1;
  ASSERT_EQ(ProcessControl(TDMT_MND_STOP_XNODE_TASK, &stop, tSerializeSMStopXnodeTaskReq), TSDB_CODE_SUCCESS);
  auto *task = static_cast<SXnodeTaskObj *>(sdbAcquire(node_.pSdb, SDB_XNODE_TASK, &stop.tid));
  ASSERT_NE(task, nullptr);
  EXPECT_EQ(task->executionVersion, 0);
  EXPECT_EQ(task->desiredState, XNODE_TASK_DESIRED_STATE_STOPPED);
  SSdbRaw *raw = mndXnodeTaskActionEncode(task);
  sdbRelease(node_.pSdb, task);
  ASSERT_NE(raw, nullptr);
  EXPECT_EQ(raw->sver, TSDB_XNODE_VER_NUMBER);
  sdbFreeRaw(raw);
}

TEST_F(XnodeCreateHandlerTest, ControlViewRejectsNonController) {
  SeedController();
  SRpcMsg request = {};
  request.info.node = &node_;
  tstrncpy(request.info.conn.user, "other", sizeof(request.info.conn.user));
  SShowObj show = {};
  ASSERT_EQ(getXnodeControlColumns(TSDB_INS_TABLE_XNODE_JOBS, &show.xnodeControlColumns), 3);
  auto retrieve = node_.showMgmt.retrieveFps[TSDB_MGMT_TABLE_XNODE_JOBS];
  ASSERT_NE(retrieve, nullptr);
  SSDataBlock block = {};
  EXPECT_EQ(retrieve(&request, &show, &block, 1), TSDB_CODE_MND_NO_RIGHTS);
}

TEST_F(XnodeCreateHandlerTest, ShowUnavailableControllerDoesNotClaimOfflineOrRunning) {
  SeedController();
  SeedOwner(5);
  SeedTask(XNODE_TASK_TYPE_NORMAL, "taos:///analytics", "control-task", 1, "running");
  SeedControlJob(1, "running");
  harness_.taskCheckError = TSDB_CODE_RPC_TIMEOUT;
  ExpectShow(TSDB_MGMT_TABLE_XNODES, "unknown");
  ExpectShow(TSDB_MGMT_TABLE_XNODE_TASKS, "-", nullptr, "xnoded unavailable; execution unconfirmed");
  ExpectShow(TSDB_MGMT_TABLE_XNODE_JOBS, "-", "stopped", "xnoded unavailable; execution unconfirmed");
  ExpectShow(TSDB_MGMT_TABLE_XNODE_TASKS, "running", nullptr, nullptr, true);
  ExpectShow(TSDB_MGMT_TABLE_XNODE_JOBS, "running", "running", nullptr, true);
  EXPECT_EQ(harness_.writes, 0);
  EXPECT_EQ(harness_.transactions, 0);
}

TEST_F(XnodeCreateHandlerTest, ShowUsesSuccessfulControllerRoundButNotPreviousLaunch) {
  SeedController();
  SeedOwner(5);
  SeedTask(XNODE_TASK_TYPE_NORMAL, "taos:///analytics", "control-task", 1, "running");
  SeedControlJob(1, "running");
  harness_.liveStatus = "online";
  EXPECT_NE(Confirm("lease:"), TSDB_CODE_SUCCESS);
  ExpectShow(TSDB_MGMT_TABLE_XNODES, "unknown");
  ExpectShow(TSDB_MGMT_TABLE_XNODE_JOBS, "-");
  ASSERT_EQ(Confirm(), TSDB_CODE_SUCCESS);
  ExpectShow(TSDB_MGMT_TABLE_XNODES, "online");
  ExpectShow(TSDB_MGMT_TABLE_XNODE_TASKS, "running");
  ExpectShow(TSDB_MGMT_TABLE_XNODE_JOBS, "running");
  harness_.currentLaunch = false;
  ExpectShow(TSDB_MGMT_TABLE_XNODES, "unknown");
  ExpectShow(TSDB_MGMT_TABLE_XNODE_TASKS, "-");
  ExpectShow(TSDB_MGMT_TABLE_XNODE_JOBS, "-");
  harness_.liveStatus = "offline";
  ExpectShow(TSDB_MGMT_TABLE_XNODES, "unknown");
  harness_.currentLaunch = true;
  harness_.confirmedMs = 0;
  ExpectShow(TSDB_MGMT_TABLE_XNODES, "offline");
}

TEST_F(XnodeCreateHandlerTest, MetadataNeedsNoProbeAndShowBatchesAcrossPages) {
  SeedController();
  SeedOwner(5);
  ExpectShow(TSDB_MGMT_TABLE_XNODES, nullptr, nullptr, nullptr, true);
  EXPECT_EQ(harness_.observationCalls, 0);
  SeedOwner(6);
  ASSERT_EQ(Confirm(), TSDB_CODE_SUCCESS);
  harness_.observationRows = "[[5,15000],[6,15000]]";
  ExpectShow(TSDB_MGMT_TABLE_XNODES, "online", nullptr, nullptr, false, true);
  EXPECT_EQ(harness_.observationCalls, 1);
  EXPECT_EQ(harness_.transactions, 0);
}

TEST_F(XnodeCreateHandlerTest, ShowRejectsPartialDuplicateAndSupersededObservations) {
  SeedController();
  SeedOwner(5);
  ASSERT_EQ(Confirm(), TSDB_CODE_SUCCESS);
  harness_.observationRows = "[[6,15000]]";
  ExpectShow(TSDB_MGMT_TABLE_XNODES, "unknown");
  harness_.observationRows = "[[5,15000],[5,0]]";
  ExpectShow(TSDB_MGMT_TABLE_XNODES, "unknown");
  harness_.observationRows = "[[5,15000],[6,-1]]";
  ExpectShow(TSDB_MGMT_TABLE_XNODES, "unknown");
  harness_.observationRows = "[[5,15000]]";
  harness_.wrongReply = true;
  ExpectShow(TSDB_MGMT_TABLE_XNODES, "unknown");
  harness_.wrongReply = false;
  ExpectShow(TSDB_MGMT_TABLE_XNODES, "online");
  harness_.replaceDuringObservation = true;
  ExpectShow(TSDB_MGMT_TABLE_XNODES, "unknown");
  EXPECT_EQ(harness_.observationCalls, 6);
  EXPECT_EQ(harness_.transactions, 0);
}

TEST_F(XnodeCreateHandlerTest, ShowPreservesConfirmedTerminalStateAndEffectiveStop) {
  SeedController();
  SeedTask(XNODE_TASK_TYPE_NORMAL, "taos:///analytics", "control-task", 2, "stopped");
  SeedControlJob(1, "stopped");
  ExpectShow(TSDB_MGMT_TABLE_XNODE_TASKS, "stopped", "stopped");
  ExpectShow(TSDB_MGMT_TABLE_XNODE_JOBS, "stopped", "stopped");
  ExpectShow(TSDB_MGMT_TABLE_XNODE_JOBS, "stopped", "running", nullptr, true);
}

TEST_F(XnodeCreateHandlerTest, ConfirmControllerNeedsProofAndLiveSessionButNoTask) {
  EXPECT_NE(Confirm(), TSDB_CODE_SUCCESS);
  SeedController();
  EXPECT_EQ(Confirm(), TSDB_CODE_SUCCESS);
  EXPECT_NE(Confirm(nullptr), TSDB_CODE_SUCCESS);
  EXPECT_NE(Confirm("lease:"), TSDB_CODE_SUCCESS);
  EXPECT_NE(Confirm(lease, 2), TSDB_CODE_SUCCESS);
  EXPECT_NE(Confirm(lease, 0, 5), TSDB_CODE_SUCCESS);
  std::string altered = lease;
  altered[6] = '1';
  EXPECT_NE(Confirm(altered.c_str()), TSDB_CODE_SUCCESS);
  harness_.leader = false;
  EXPECT_NE(Confirm(), TSDB_CODE_SUCCESS);
  harness_.leader = true;
  harness_.currentLaunch = false;
  EXPECT_NE(Confirm(), TSDB_CODE_SUCCESS);
  EXPECT_TRUE(harness_.probes.empty());
  EXPECT_EQ(harness_.writes, 0);
  EXPECT_EQ(harness_.transactions, 0);
}

TEST_F(XnodeCreateHandlerTest, ConfirmControllerObservesPendingJobHighWater) {
  SeedTask(XNODE_TASK_TYPE_REPLICA, "analytics");
  SeedController();
  stub_.reset(mndTransCreate);

  SXnodeJobObj pending = {};
  pending.id = 105;
  pending.taskId = 99;
  pending.desiredState = XNODE_TASK_DESIRED_STATE_STOPPED;
  SeedPending(mndXnodeJobActionEncode(&pending));
  atomic_store_32(&node_.xnodeJobHighWater, 0);

  ASSERT_EQ(Confirm(), TSDB_CODE_SUCCESS);
  EXPECT_EQ(node_.xnodeJobHighWater, 105);
}

TEST_F(XnodeCreateHandlerTest, ConfirmControllerCountsCurrentVotersOnly) {
  SeedController();
  AddMember(2, TAOS_SYNC_ROLE_VOTER);
  AddMember(3, TAOS_SYNC_ROLE_LEARNER);
  harness_.silentMember = 2;
  EXPECT_NE(Confirm(), TSDB_CODE_SUCCESS);
  EXPECT_EQ(harness_.probes, (std::vector<int32_t>{2}));
  harness_.probes.clear();
  AddMember(4, TAOS_SYNC_ROLE_VOTER);
  EXPECT_EQ(Confirm(), TSDB_CODE_SUCCESS);
  EXPECT_EQ(harness_.probes, (std::vector<int32_t>{2, 4}));
  harness_.probes.clear();
  harness_.silentMember = 0;
  EXPECT_EQ(Confirm(), TSDB_CODE_SUCCESS);
  EXPECT_EQ(harness_.probes, (std::vector<int32_t>{2}));
  EXPECT_EQ(harness_.writes, 0);
  EXPECT_EQ(harness_.transactions, 0);
}

TEST_F(XnodeCreateHandlerTest, ConfirmControllerRejectsEchoWrongRoundAndChangedMembership) {
  SeedController();
  AddMember(2, TAOS_SYNC_ROLE_VOTER);
  ASSERT_EQ(Confirm(), TSDB_CODE_SUCCESS);
  for (bool *flag : {&harness_.echoProbe, &harness_.wrongMember, &harness_.staleTerm,
                     &harness_.changeReplyNonce, &harness_.changePeerVoters, &harness_.peerCandidate,
                     &harness_.peerRestoring, &harness_.changeDuringVote,
                     &harness_.loseLaunchDuringVote}) {
    *flag = true;
    EXPECT_NE(Confirm(), TSDB_CODE_SUCCESS);
    *flag = false;
  }
  EXPECT_EQ(harness_.writes, 0);
  EXPECT_EQ(harness_.transactions, 0);
}

TEST_F(XnodeCreateHandlerTest, ConfirmControllerRetestsCredentialsAfterPeerWait) {
  SeedController();
  AddMember(2, TAOS_SYNC_ROLE_VOTER);
  harness_.replaceUserDuringVote = true;
  EXPECT_NE(Confirm(), TSDB_CODE_SUCCESS);
  EXPECT_EQ(harness_.probes, (std::vector<int32_t>{2}));
  EXPECT_EQ(harness_.writes, 0);
  EXPECT_EQ(harness_.transactions, 0);
}

TEST_F(XnodeCreateHandlerTest, EditStopKeepsOldRouteAndStartRequiresFreshSnapshot) {
  SeedTask(XNODE_TASK_TYPE_NORMAL, "taos:///analytics", "control-task", 1);
  harness_.proposedVersion = "2";
  stub_.reset(mndTransCreate);
  deletionProposalCalls = 0;
  deletionFailProposal = 0;
  Stub sync;
  sync.set(mndSyncPropose, applyDeletionProposal);
  SMUpdateXnodeTaskReq stop = {};
  stop.tid = 1;
  const char *condition = "edit:stop:0:0";
  stop.control = xCreateCowStr(strlen(condition), condition, false);
  ASSERT_EQ(ProcessControl(TDMT_MND_EDIT_XNODE_TASK, &stop, tSerializeSMUpdateXnodeTaskReq), TSDB_CODE_SUCCESS);
  auto *task = static_cast<SXnodeTaskObj *>(sdbAcquire(node_.pSdb, SDB_XNODE_TASK, &stop.tid));
  ASSERT_NE(task, nullptr);
  EXPECT_STREQ(task->sourceDsn, "tmq:///source");
  EXPECT_STREQ(task->sinkDsn, "taos:///analytics");
  EXPECT_STREQ(task->status, "stopped");
  EXPECT_EQ(task->desiredState, XNODE_TASK_DESIRED_STATE_STOPPED);
  EXPECT_EQ(task->executionVersion, 2);
  EXPECT_GT(task->updateTime, 0);
  const std::string fresh = "edit:start:0:" + std::to_string(task->updateTime);
  sdbRelease(node_.pSdb, task);
  harness_.proposedVersion = "3";
  EXPECT_EQ(EditStart(), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(EditStart(fresh.c_str()), TSDB_CODE_SUCCESS);
  EXPECT_EQ(harness_.taskChecks, 1);
  harness_.proposedVersion = "4";
  EXPECT_EQ(ProcessControl(TDMT_MND_EDIT_XNODE_TASK, &stop, tSerializeSMUpdateXnodeTaskReq),
            TSDB_CODE_MND_TRANS_CONFLICT);
}

TEST_F(XnodeCreateHandlerTest, EditStopChecksTheProposedNameWithoutRenaming) {
  SeedPlan();
  harness_.activeQueue = kXnodeCallWorker;
  harness_.proposedVersion = "2";
  SXnodeTaskObj other = {};
  other.id = 2;
  other.name = (char *)"taken";
  other.nameLen = sizeof("taken");
  other.desiredState = XNODE_TASK_DESIRED_STATE_STOPPED;
  SSdbRaw *raw = mndXnodeTaskActionEncode(&other);
  ASSERT_NE(raw, nullptr);
  ASSERT_EQ(sdbSetRawStatus(raw, SDB_STATUS_READY), TSDB_CODE_SUCCESS);
  ASSERT_EQ(sdbWrite(node_.pSdb, raw), TSDB_CODE_SUCCESS);

  SMUpdateXnodeTaskReq edit = {};
  edit.tid = 1;
  auto submit = [&](const std::string &condition, const char *name = nullptr) {
    edit.control = xCreateCowStr(condition.size(), condition.c_str(), false);
    edit.updateName = name == nullptr ? CowStr{} : xCreateCowStr(strlen(name), name, false);
    return ProcessControl(TDMT_MND_EDIT_XNODE_TASK, &edit, tSerializeSMUpdateXnodeTaskReq);
  };
  const std::string stop = "edit:stop:0:0:";
  const std::string available(TSDB_XNODE_TASK_NAME_LEN, 'a');
  EXPECT_EQ(submit("edit:stop:0:0", "available"), TSDB_CODE_MND_XNODE_INVALID_MSG);
  EXPECT_EQ(submit("edit:stop:0:01"), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(submit(stop), TSDB_CODE_MND_XNODE_INVALID_MSG);
  EXPECT_EQ(submit(stop + available + "x"), TSDB_CODE_MND_XNODE_INVALID_MSG);
  EXPECT_EQ(submit(stop + "TAKEN"), TSDB_CODE_MND_XNODE_NAME_DUPLICATE);
  EXPECT_EQ(deletionProposalCalls, 0);
  ASSERT_EQ(submit(stop + available), TSDB_CODE_SUCCESS);
  auto *task = static_cast<SXnodeTaskObj *>(sdbAcquire(node_.pSdb, SDB_XNODE_TASK, &edit.tid));
  ASSERT_NE(task, nullptr);
  EXPECT_STREQ(task->name, "control-task");
  EXPECT_STREQ(task->status, "stopped");
  const std::string fresh = "edit:start:0:" + std::to_string(task->updateTime);
  sdbRelease(node_.pSdb, task);

  harness_.proposedVersion = "3";
  char source[] = "tmq:///source";
  char sink[] = "taos:///analytics";
  edit.source = xCreateTaskSource(XNODE_TASK_SOURCE_DSN, strlen(source), source);
  edit.sink = xCreateTaskSink(XNODE_TASK_SINK_DSN, strlen(sink), sink);
  EXPECT_EQ(submit(fresh + ":other", "taken"), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(submit(fresh, ""), TSDB_CODE_MND_XNODE_INVALID_MSG);
  EXPECT_EQ(submit(fresh, "taken"), TSDB_CODE_MND_XNODE_NAME_DUPLICATE);
  ASSERT_EQ(submit(fresh, available.c_str()), TSDB_CODE_SUCCESS);
  task = static_cast<SXnodeTaskObj *>(sdbAcquire(node_.pSdb, SDB_XNODE_TASK, &edit.tid));
  ASSERT_NE(task, nullptr);
  EXPECT_STREQ(task->name, available.c_str());
  sdbRelease(node_.pSdb, task);
}

TEST_F(XnodeCreateHandlerTest, EditStartCommitsTheConfigAndDecisionTogether) {
  SeedTask(XNODE_TASK_TYPE_NORMAL, "taos:///analytics", "control-task", 2, "stopped");
  harness_.proposedVersion = "3";
  stub_.reset(mndTransCreate);
  deletionProposalCalls = 0;
  deletionFailProposal = 0;
  Stub sync;
  sync.set(mndSyncPropose, applyDeletionProposal);
  ASSERT_EQ(EditStart(), TSDB_CODE_SUCCESS);
  EXPECT_EQ(harness_.taskChecks, 1);
  int32_t id = 1;
  auto *task = static_cast<SXnodeTaskObj *>(sdbAcquire(node_.pSdb, SDB_XNODE_TASK, &id));
  ASSERT_NE(task, nullptr);
  EXPECT_STREQ(task->sourceDsn, "tmq:///new_source");
  EXPECT_STREQ(task->sinkDsn, "taos:///new_target");
  EXPECT_EQ(task->desiredState, XNODE_TASK_DESIRED_STATE_RUNNING);
  EXPECT_EQ(task->executionVersion, 3);
  EXPECT_STREQ(task->status, "queued");
  EXPECT_EQ(task->planSize, XNODE_PLAN_UNSET);
  sdbRelease(node_.pSdb, task);
  harness_.proposedVersion = "4";
  EXPECT_EQ(EditStart(), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(harness_.taskChecks, 1);
}

TEST_F(XnodeCreateHandlerTest, AlterAndEditStartCheckTheOwnerUntilItsRemovalIsCommitted) {
  SeedOwner(5);
  SeedTask(XNODE_TASK_TYPE_NORMAL, "mysql://localhost/database", "control-task", 2, "stopped");
  harness_.proposedVersion = "3";
  harness_.taskCheckError = TSDB_CODE_MND_XNODE_INVALID_MSG;
  int32_t id = 1;
  auto *task = static_cast<SXnodeTaskObj *>(sdbAcquire(node_.pSdb, SDB_XNODE_TASK, &id));
  ASSERT_NE(task, nullptr);
  task->xnodeId = 5;
  task->planSize = 0;
  sdbRelease(node_.pSdb, task);

  auto check = [&](bool removed) {
    SMUpdateXnodeTaskReq update = {};
    update.tid = id;
    char source[] = "tmq:///source";
    char sink[] = "mysql://localhost/new";
    update.source = xCreateTaskSource(XNODE_TASK_SOURCE_DSN, strlen(source), source);
    update.sink = xCreateTaskSink(XNODE_TASK_SINK_DSN, strlen(sink), sink);
    harness_.activeQueue = WRITE_QUEUE;
    ASSERT_EQ(ProcessControl(TDMT_MND_UPDATE_XNODE_TASK, &update, tSerializeSMUpdateXnodeTaskReq),
              TSDB_CODE_ACTION_IN_PROGRESS);
    ASSERT_EQ(harness_.queued.size(), 1);
    EXPECT_EQ(ProcessNextAlter(), TSDB_CODE_MND_XNODE_INVALID_MSG);
    EXPECT_EQ(harness_.taskCheckBody.find("\"xnode_id\":5") == std::string::npos, removed);
    harness_.activeQueue = kXnodeCallWorker;
    update.control = xCreateCowStr(strlen("edit:start:0:0"), "edit:start:0:0", false);
    EXPECT_EQ(ProcessControl(TDMT_MND_EDIT_XNODE_TASK, &update, tSerializeSMUpdateXnodeTaskReq),
              TSDB_CODE_MND_XNODE_INVALID_MSG);
    EXPECT_EQ(harness_.taskCheckBody.find("\"xnode_id\":5") == std::string::npos, removed);
  };
  check(false);
  ASSERT_EQ(harness_.taskChecks, 2);
  SXnodeObj owner = {};
  owner.id = 5;
  auto *raw = mndXnodeActionEncode(&owner);
  ASSERT_NE(raw, nullptr);
  ASSERT_EQ(sdbSetRawStatus(raw, SDB_STATUS_DROPPED), TSDB_CODE_SUCCESS);
  ASSERT_EQ(sdbWrite(node_.pSdb, raw), TSDB_CODE_SUCCESS);
  check(true);
  ASSERT_EQ(harness_.taskChecks, 4);
  EXPECT_EQ(harness_.transactions, 0);
}

TEST_F(XnodeCreateHandlerTest, EditStartFailedValidationKeepsStoppedConfig) {
  SeedTask(XNODE_TASK_TYPE_NORMAL, "taos:///analytics", "control-task", 2, "stopped");
  harness_.proposedVersion = "3";
  harness_.taskCheckError = TSDB_CODE_MND_XNODE_INVALID_MSG;
  EXPECT_EQ(EditStart(), TSDB_CODE_MND_XNODE_INVALID_MSG);
  EXPECT_NE(harness_.taskCheckQueue, WRITE_QUEUE);
  EXPECT_EQ(harness_.transactions, 0);
  int32_t id = 1;
  auto *task = static_cast<SXnodeTaskObj *>(sdbAcquire(node_.pSdb, SDB_XNODE_TASK, &id));
  ASSERT_NE(task, nullptr);
  EXPECT_STREQ(task->sinkDsn, "taos:///analytics");
  EXPECT_EQ(task->executionVersion, 2);
  EXPECT_STREQ(task->status, "stopped");
  sdbRelease(node_.pSdb, task);
}

TEST_F(XnodeCreateHandlerTest, EditStartRejectsLiveExecutionEvenIfQueueWasProposed) {
  SeedTask(XNODE_TASK_TYPE_NORMAL, "taos:///analytics", "control-task", 1);
  harness_.proposedVersion = "2";
  EXPECT_EQ(EditStart(), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(harness_.taskChecks, 0);
  EXPECT_EQ(harness_.transactions, 0);
}

TEST_F(XnodeCreateHandlerTest, EditStartRechecksTheSnapshotAndProposal) {
  SeedTask(XNODE_TASK_TYPE_NORMAL, "taos:///analytics", "control-task", 2, "stopped");
  harness_.proposedVersion = "3";
  EXPECT_EQ(EditStart("edit:start:1:0"), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(EditStart("edit:start:0:1"), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(EditStart("edit:stop:0:0"), TSDB_CODE_MND_TRANS_CONFLICT);
  harness_.advanceDuringProposal = true;
  EXPECT_EQ(EditStart(), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(harness_.taskChecks, 0);
  EXPECT_EQ(harness_.transactions, 0);
}

TEST_F(XnodeCreateHandlerTest, FirstStartNeedsEveryReaderIncludingLearnersBeforePrepare) {
  SeedTask(XNODE_TASK_TYPE_NORMAL, "taos:///analytics");
  AddMember(2, TAOS_SYNC_ROLE_VOTER);
  AddMember(3, TAOS_SYNC_ROLE_LEARNER);
  harness_.silentMember = 3;
  SMStartXnodeTaskReq start = {};
  start.tid = 1;
  EXPECT_EQ(ProcessControl(TDMT_MND_START_XNODE_TASK, &start, tSerializeSMStartXnodeTaskReq),
            TSDB_CODE_VERSION_NOT_COMPATIBLE);
  EXPECT_EQ(harness_.probes, (std::vector<int32_t>{2, 3}));
  EXPECT_EQ(harness_.transactions, 0);
  EXPECT_EQ(harness_.taskChecks, 0);
}

TEST_F(XnodeCreateHandlerTest, FirstStartRejectsRedirectEchoAndStaleTerm) {
  SeedTask(XNODE_TASK_TYPE_NORMAL, "taos:///analytics");
  AddMember(2, TAOS_SYNC_ROLE_VOTER);
  SMStartXnodeTaskReq start = {};
  start.tid = 1;
  for (auto flag : {&harness_.wrongMember, &harness_.echoProbe, &harness_.staleTerm}) {
    *flag = true;
    EXPECT_EQ(ProcessControl(TDMT_MND_START_XNODE_TASK, &start, tSerializeSMStartXnodeTaskReq),
              TSDB_CODE_VERSION_NOT_COMPATIBLE);
    *flag = false;
  }
  EXPECT_EQ(harness_.transactions, 0);
  EXPECT_EQ(harness_.taskChecks, 0);
}

TEST_F(XnodeCreateHandlerTest, FirstStartCannotOmitCreatingReplicaOrTrustIncompleteConfig) {
  SeedTask(XNODE_TASK_TYPE_NORMAL, "taos:///analytics");
  AddMember(2, TAOS_SYNC_ROLE_LEARNER, SDB_STATUS_CREATING);
  SMStartXnodeTaskReq start = {};
  start.tid = 1;
  for (int count : {2, 1}) {
    harness_.config.totalReplicaNum = count;
    EXPECT_EQ(ProcessControl(TDMT_MND_START_XNODE_TASK, &start, tSerializeSMStartXnodeTaskReq),
              TSDB_CODE_MND_TRANS_CONFLICT);
  }
  EXPECT_TRUE(harness_.probes.empty());
  EXPECT_EQ(harness_.transactions, 0);
}

TEST_F(XnodeCreateHandlerTest, FirstStartRechecksMembershipAfterQueueing) {
  SeedTask(XNODE_TASK_TYPE_NORMAL, "taos:///analytics");
  harness_.changeBeforeWrite = true;
  SMStartXnodeTaskReq start = {};
  start.tid = 1;
  EXPECT_EQ(ProcessControl(TDMT_MND_START_XNODE_TASK, &start, tSerializeSMStartXnodeTaskReq),
            TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(harness_.transactions, 0);
  EXPECT_EQ(harness_.taskChecks, 0);
}

TEST_F(XnodeCreateHandlerTest, FirstStartWaitsForMembershipTransactionBeforeReplicaIsVisible) {
  SeedTask(XNODE_TASK_TYPE_NORMAL, "taos:///analytics");
  stub_.reset(mndTransCreate);
  STrans *trans = mndTransCreate(&node_, TRN_POLICY_RETRY, TRN_CONFLICT_GLOBAL, nullptr, "create-mnode");
  ASSERT_NE(trans, nullptr);
  SMnodeObj member = {};
  member.id = 2;
  member.role = TAOS_SYNC_ROLE_VOTER;
  auto *raw = node_.pSdb->encodeFps[SDB_MNODE](&member);
  ASSERT_NE(raw, nullptr);
  ASSERT_EQ(sdbSetRawStatus(raw, SDB_STATUS_READY), TSDB_CODE_SUCCESS);
  ASSERT_EQ(mndTransAppendCommitlog(trans, raw), TSDB_CODE_SUCCESS);
  auto *pending = mndTransEncode(trans);
  mndTransDrop(trans);
  ASSERT_NE(pending, nullptr);
  ASSERT_EQ(sdbSetRawStatus(pending, SDB_STATUS_READY), TSDB_CODE_SUCCESS);
  ASSERT_EQ(sdbWrite(node_.pSdb, pending), TSDB_CODE_SUCCESS);
  ASSERT_EQ(sdbGetSize(node_.pSdb, SDB_MNODE), 1);
  ASSERT_EQ(sdbGetSize(node_.pSdb, SDB_TRANS), 1);
  stub_.set(mndTransCreate, captureXnodeCreateTransaction);
  SeedController();
  EXPECT_NE(Confirm(), TSDB_CODE_SUCCESS);
  harness_.activeQueue = kXnodeCallWorker;
  SMStartXnodeTaskReq start = {};
  start.tid = 1;
  EXPECT_EQ(ProcessControl(TDMT_MND_START_XNODE_TASK, &start, tSerializeSMStartXnodeTaskReq),
            TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(harness_.transactions, 0);
  EXPECT_EQ(harness_.taskChecks, 0);
  EXPECT_EQ(node_.xnodeExecFormatSeen, 0);
  // A redundant STOP still uses the legacy format and must get to the writer.
  EXPECT_EQ(ProcessControl(TDMT_MND_STOP_XNODE_TASK, &start, tSerializeSMStopXnodeTaskReq),
            TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(harness_.transactions, 1);
}

TEST_F(XnodeCreateHandlerTest, QueuedStartPublishesVersionWithIntentAndNoPlan) {
  SeedTask(XNODE_TASK_TYPE_NORMAL, "taos:///analytics");
  AddMember(2, TAOS_SYNC_ROLE_VOTER);
  AddMember(3, TAOS_SYNC_ROLE_LEARNER);
  StartNotifier();
  stub_.reset(mndTransCreate);
  deletionProposalCalls = 0;
  deletionFailProposal = 0;
  Stub sync;
  sync.set(mndSyncPropose, applyDeletionProposal);
  SMStartXnodeTaskReq start = {};
  start.tid = 1;
  ASSERT_EQ(ProcessControl(TDMT_MND_START_XNODE_TASK, &start, tSerializeSMStartXnodeTaskReq), TSDB_CODE_SUCCESS);
  EXPECT_EQ(harness_.probes, (std::vector<int32_t>{2, 3}));
  EXPECT_EQ(node_.xnodeExecFormatSeen, 1);
  auto *task = static_cast<SXnodeTaskObj *>(sdbAcquire(node_.pSdb, SDB_XNODE_TASK, &start.tid));
  ASSERT_NE(task, nullptr);
  EXPECT_EQ(task->executionVersion, 1);
  EXPECT_EQ(task->desiredState, XNODE_TASK_DESIRED_STATE_RUNNING);
  EXPECT_EQ(task->planSize, XNODE_PLAN_UNSET);
  EXPECT_STREQ(task->status, "queued");
  EXPECT_EQ(harness_.taskChecks, 0);
  EXPECT_TRUE(WaitForControlChanges(1));
  EXPECT_EQ(harness_.controlChanges.load(), 1);
  sdbRelease(node_.pSdb, task);
}

TEST_F(XnodeCreateHandlerTest, QueuedStartCannotNotifyBeforeCommitAndAnotherStartCannotPass) {
  SeedTask(XNODE_TASK_TYPE_NORMAL, "taos:///analytics");
  stub_.reset(mndTransCreate);
  deletionProposalCalls = 0;
  deletionFailProposal = 2;
  Stub sync;
  sync.set(mndSyncPropose, applyDeletionProposal);
  SMStartXnodeTaskReq start = {};
  start.tid = 1;
  EXPECT_EQ(ProcessControl(TDMT_MND_START_XNODE_TASK, &start, tSerializeSMStartXnodeTaskReq),
            TSDB_CODE_MND_TRANS_UNKNOW_ERROR);
  EXPECT_EQ(harness_.taskChecks, 0);
  // PREPARE already replicated a V2 commit action even though the visible
  // row is still V1. A timed-out START is not a safe downgrade boundary.
  ASSERT_EQ(sdbGetSize(node_.pSdb, SDB_TRANS), 1);
  void *obj = nullptr;
  void *iter = sdbFetch(node_.pSdb, SDB_TRANS, nullptr, &obj);
  ASSERT_NE(iter, nullptr);
  auto *trans = static_cast<STrans *>(obj);
  auto *action = static_cast<STransAction *>(taosArrayGet(trans->commitActions, 0));
  EXPECT_NE(action, nullptr);
  if (action != nullptr) {
    EXPECT_EQ(action->actionType, TRANS_ACTION_RAW);
    EXPECT_NE(action->pRaw, nullptr);
    if (action->pRaw != nullptr) {
      EXPECT_EQ(action->pRaw->type, SDB_XNODE_TASK);
      EXPECT_EQ(action->pRaw->sver, TSDB_XNODE_EXEC_VER);
    }
  }
  sdbCancelFetch(node_.pSdb, iter);
  mndReleaseTrans(&node_, trans);
  auto *task = static_cast<SXnodeTaskObj *>(sdbAcquire(node_.pSdb, SDB_XNODE_TASK, &start.tid));
  ASSERT_NE(task, nullptr);
  EXPECT_EQ(task->executionVersion, 0);
  sdbRelease(node_.pSdb, task);
  auto calls = deletionProposalCalls;
  EXPECT_EQ(ProcessControl(TDMT_MND_START_XNODE_TASK, &start, tSerializeSMStartXnodeTaskReq),
            TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(deletionProposalCalls, calls);
  EXPECT_EQ(harness_.taskChecks, 0);
}

TEST_F(XnodeCreateHandlerTest, QueuedStartCannotRestoreADroppedTask) {
  SeedTask(XNODE_TASK_TYPE_NORMAL, "taos://localhost/analytics");
  node_.runXnodeWrite = dropBeforeXnodeWrite;
  SMStartXnodeTaskReq start = {};
  start.tid = 1;
  EXPECT_EQ(ProcessControl(TDMT_MND_START_XNODE_TASK, &start, tSerializeSMStartXnodeTaskReq),
            TSDB_CODE_MND_XNODE_TASK_NOT_EXIST);
  EXPECT_EQ(harness_.writes, 1);
  EXPECT_EQ(harness_.transactions, 0);
  EXPECT_EQ(harness_.writesAtHttp, -1);
  EXPECT_EQ(sdbGetSize(node_.pSdb, SDB_XNODE_TASK), 0);
}

TEST_F(XnodeCreateHandlerTest, JobLooksUpItsParentWithoutScanningAllTasks) {
  SeedOwner(5);
  SeedTask(XNODE_TASK_TYPE_REPLICA, "analytics");
  Stub scan;
  scan.set(sdbFetch, rejectTaskTableScan);
  EXPECT_EQ(CreateJob(), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(harness_.transactions, 1);
}

TEST_F(XnodeCreateHandlerTest, QueuedJobWritesCannotRecreateARetiredJob) {
  SeedTask(XNODE_TASK_TYPE_REPLICA, "analytics");
  Stub barrier;
  barrier.set(sdbTraverse, finishJobDropAtBarrier);
  for (bool drop : {false, true}) {
    SXnodeJobObj job = {};
    job.id = 41;
    job.taskId = 1;
    job.desiredState = XNODE_TASK_DESIRED_STATE_STOPPED;
    SSdbRaw *raw = mndXnodeJobActionEncode(&job);
    ASSERT_NE(raw, nullptr);
    ASSERT_EQ(sdbSetRawStatus(raw, SDB_STATUS_READY), TSDB_CODE_SUCCESS);
    ASSERT_EQ(sdbWrite(node_.pSdb, raw), TSDB_CODE_SUCCESS);
    if (drop) {
      SMDropXnodeJobReq req = {};
      req.jid = job.id;
      EXPECT_EQ(ProcessControl(TDMT_MND_DROP_XNODE_JOB, &req, tSerializeSMDropXnodeJobReq),
                TSDB_CODE_MND_XNODE_JOB_NOT_EXIST);
    } else {
      SMUpdateXnodeJobReq req = {};
      req.jid = job.id;
      req.xnodeId = 7;
      EXPECT_EQ(ProcessControl(TDMT_MND_UPDATE_XNODE_JOB, &req, tSerializeSMUpdateXnodeJobReq),
                TSDB_CODE_MND_XNODE_JOB_NOT_EXIST);
    }
    EXPECT_EQ(sdbGetSize(node_.pSdb, SDB_XNODE_JOB), 0);
    EXPECT_EQ(harness_.transactions, 0);
  }
}

TEST_F(XnodeCreateHandlerTest, CreateOnlyIgnoresCreatedAndNeverStoresClientState) {
  SeedPlan(0);
  harness_.activeQueue = kXnodeCallWorker;
  SMCreateXnodeTaskReq task = {};
  char source[] = "tmq:///source";
  char sink[] = "taos:///analytics";
  task.name = xCreateCowStr(3, "new", false);
  task.source = xCreateTaskSource(XNODE_TASK_SOURCE_DSN, sizeof(source) - 1, source);
  task.sink = xCreateTaskSink(XNODE_TASK_SINK_DSN, sizeof(sink) - 1, sink);
  task.options.optionsNum = 1;
  auto create = [&](const char *option) {
    task.options.options[0] = xCreateCowStr(strlen(option), option, false);
    return ProcessControl(TDMT_MND_CREATE_XNODE_TASK, &task, tSerializeSMCreateXnodeTaskReq);
  };
  EXPECT_EQ(create("status=STOPPED"), TSDB_CODE_MND_XNODE_INVALID_MSG);
  EXPECT_EQ(create("status="), TSDB_CODE_MND_XNODE_INVALID_MSG);
  EXPECT_EQ(create("reason=error"), TSDB_CODE_MND_XNODE_INVALID_MSG);
  EXPECT_EQ(harness_.taskChecks, 0);
  EXPECT_EQ(create("status=CrEaTeD"), TSDB_CODE_ACTION_IN_PROGRESS);
  tFreeSMCreateXnodeTaskReq(&task);
  ASSERT_EQ(ProcessNextQueuedRequest(), TSDB_CODE_ACTION_IN_PROGRESS);
  int32_t id = 2;
  auto *created = static_cast<SXnodeTaskObj *>(sdbAcquire(node_.pSdb, SDB_XNODE_TASK, &id));
  ASSERT_NE(created, nullptr);
  EXPECT_EQ(created->executionVersion, 0);
  EXPECT_EQ(created->desiredState, XNODE_TASK_DESIRED_STATE_STOPPED);
  EXPECT_EQ(created->status, nullptr);
  sdbRelease(node_.pSdb, created);
}

TEST_F(XnodeCreateHandlerTest, LegacyTaskAndJobStateAreReadOnly) {
  SeedPlan(0);
  SMUpdateXnodeTaskReq task = {};
  task.tid = 1;
  task.status = xCreateCowStr(7, "created", false);
  EXPECT_EQ(ProcessControl(TDMT_MND_UPDATE_XNODE_TASK, &task, tSerializeSMUpdateXnodeTaskReq),
            TSDB_CODE_MND_XNODE_INVALID_MSG);
  task.status = {};
  task.reason = xCreateCowStr(3, "bad", false);
  EXPECT_EQ(ProcessControl(TDMT_MND_UPDATE_XNODE_TASK, &task, tSerializeSMUpdateXnodeTaskReq),
            TSDB_CODE_MND_XNODE_INVALID_MSG);
  SMCreateXnodeJobReq job = {};
  job.tid = 1;
  job.xnodeId = 5;
  job.config = xCreateCowStr(2, "{}", false);
  job.status = xCreateCowStr(7, "RUNNING", false);
  EXPECT_EQ(ProcessControl(TDMT_MND_CREATE_XNODE_JOB, &job, tSerializeSMCreateXnodeJobReq),
            TSDB_CODE_MND_XNODE_INVALID_MSG);
  job.status = xCreateCowStr(7, "created", false);
  job.reason = task.reason;
  EXPECT_EQ(ProcessControl(TDMT_MND_CREATE_XNODE_JOB, &job, tSerializeSMCreateXnodeJobReq),
            TSDB_CODE_MND_XNODE_INVALID_MSG);
  job.reason = {};
  ASSERT_EQ(ProcessControl(TDMT_MND_CREATE_XNODE_JOB, &job, tSerializeSMCreateXnodeJobReq),
            TSDB_CODE_ACTION_IN_PROGRESS);
  SMUpdateXnodeJobReq update = {};
  update.jid = 1;
  char reason[] = "bad";
  update.reason = reason;
  update.reasonLen = sizeof(reason) - 1;
  EXPECT_EQ(ProcessControl(TDMT_MND_UPDATE_XNODE_JOB, &update, tSerializeSMUpdateXnodeJobReq),
            TSDB_CODE_MND_XNODE_INVALID_MSG);
  task.reason = {};
  task.xnodeId = 5;
  EXPECT_EQ(ProcessControl(TDMT_MND_UPDATE_XNODE_TASK, &task, tSerializeSMUpdateXnodeTaskReq),
            TSDB_CODE_MND_XNODE_INVALID_MSG);
}

TEST_F(XnodeCreateHandlerTest, LegacyStatusIsCanonicalInShowAndCommandProposals) {
  SeedController();
  SeedTask(XNODE_TASK_TYPE_NORMAL, "taos:///analytics", "control-task", 0, "STOPPED");
  SeedControlJob(0, "not-a-status");
  ExpectShow(TSDB_MGMT_TABLE_XNODE_TASKS, "stopped", "stopped");
  ExpectShow(TSDB_MGMT_TABLE_XNODE_TASKS, "stopped", "stopped", nullptr, true);
  ExpectShow(TSDB_MGMT_TABLE_XNODE_JOBS, "-", nullptr, nullptr, true);
  harness_.activeQueue = kXnodeCallWorker;
  harness_.proposedAction = "keep";
  SMStopXnodeTaskReq stop = {};
  stop.tid = 1;
  ASSERT_EQ(ProcessControl(TDMT_MND_STOP_XNODE_TASK, &stop, tSerializeSMStopXnodeTaskReq), TSDB_CODE_SUCCESS);
  EXPECT_NE(harness_.proposedView.find("\"status\":\"stopped\""), std::string::npos);
  ExpectPlan(XNODE_PLAN_UNSET, 1, 0);
}

TEST_F(XnodeCreateHandlerTest, UnknownLegacyStatusDoesNotBlockExplicitStart) {
  SeedTask(XNODE_TASK_TYPE_NORMAL, "taos:///analytics", "control-task", 0, "old\"status");
  stub_.reset(mndTransCreate);
  deletionProposalCalls = 0;
  deletionFailProposal = 0;
  Stub sync;
  sync.set(mndSyncPropose, applyDeletionProposal);
  SMStartXnodeTaskReq start = {};
  start.tid = 1;
  ASSERT_EQ(ProcessControl(TDMT_MND_START_XNODE_TASK, &start, tSerializeSMStartXnodeTaskReq), TSDB_CODE_SUCCESS);
  EXPECT_NE(harness_.proposedView.find("\"status\":\"-\""), std::string::npos);
  ExpectPlan(XNODE_PLAN_UNSET, 0, 1);
}

TEST_F(XnodeCreateHandlerTest, VersionedTaskRejectsUnconditionalStateAndPlanChanges) {
  SeedTask(XNODE_TASK_TYPE_NORMAL, "taos:///analytics", "control-task", 1);
  SMUpdateXnodeTaskReq update = {};
  update.tid = 1;
  update.desiredState = xCreateCowStr(7, "stopped", false);
  EXPECT_EQ(ProcessControl(TDMT_MND_UPDATE_XNODE_TASK, &update, tSerializeSMUpdateXnodeTaskReq),
            TSDB_CODE_MND_XNODE_INVALID_MSG);
  update.desiredState = {};
  update.xnodeId = 9;
  EXPECT_EQ(ProcessControl(TDMT_MND_UPDATE_XNODE_TASK, &update, tSerializeSMUpdateXnodeTaskReq),
            TSDB_CODE_MND_XNODE_INVALID_MSG);
  update.xnodeId = 0;
  update.status = xCreateCowStr(7, "running", false);
  EXPECT_EQ(ProcessControl(TDMT_MND_UPDATE_XNODE_TASK, &update, tSerializeSMUpdateXnodeTaskReq),
            TSDB_CODE_MND_XNODE_INVALID_MSG);
  EXPECT_EQ(CreateJob(), TSDB_CODE_MND_XNODE_INVALID_MSG);
  EXPECT_EQ(harness_.transactions, 0);
  EXPECT_EQ(node_.xnodeJobHighWater, 0);
}

TEST_F(XnodeCreateHandlerTest, LegacyJobCannotBeChangedAfterItsParentStartsANewPlan) {
  SeedTask(XNODE_TASK_TYPE_NORMAL, "taos:///analytics", "control-task", 1);
  SXnodeJobObj job = {};
  job.id = 41;
  job.taskId = 1;
  job.desiredState = XNODE_TASK_DESIRED_STATE_STOPPED;
  SSdbRaw *raw = mndXnodeJobActionEncode(&job);
  ASSERT_NE(raw, nullptr);
  ASSERT_EQ(sdbSetRawStatus(raw, SDB_STATUS_READY), TSDB_CODE_SUCCESS);
  ASSERT_EQ(sdbWrite(node_.pSdb, raw), TSDB_CODE_SUCCESS);
  SMUpdateXnodeJobReq update = {};
  update.jid = job.id;
  update.xnodeId = 7;
  EXPECT_EQ(ProcessControl(TDMT_MND_UPDATE_XNODE_JOB, &update, tSerializeSMUpdateXnodeJobReq),
            TSDB_CODE_MND_XNODE_INVALID_MSG);
  SMDropXnodeJobReq drop = {};
  drop.jid = job.id;
  EXPECT_EQ(ProcessControl(TDMT_MND_DROP_XNODE_JOB, &drop, tSerializeSMDropXnodeJobReq),
            TSDB_CODE_MND_XNODE_INVALID_MSG);
  EXPECT_EQ(harness_.transactions, 0);
}

TEST_F(XnodeCreateHandlerTest, AppendPlanRetryCannotConsumeAnotherSlot) {
  SeedPlan();
  const char *first = appendFirst;
  const char *second = appendSecond;
  EXPECT_EQ(Append(first, 6), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(Append(second), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(node_.xnodeJobHighWater, 0);
  ASSERT_EQ(Append(first), TSDB_CODE_ACTION_IN_PROGRESS);
  ExpectPlan(2, 1);
  EXPECT_EQ(Append(first), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(Append(appendThird), TSDB_CODE_MND_TRANS_CONFLICT);
  ExpectPlan(2, 1);
  ASSERT_EQ(Append(second), TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_EQ(Append(second), TSDB_CODE_MND_TRANS_CONFLICT);
  ExpectPlan(2, 2);
  EXPECT_EQ(node_.xnodeJobHighWater, 2);
  for (int32_t id : {1, 2}) {
    auto *job = static_cast<SXnodeJobObj *>(sdbAcquire(node_.pSdb, SDB_XNODE_JOB, &id));
    ASSERT_NE(job, nullptr);
    EXPECT_EQ(job->executionVersion, 1);
    EXPECT_EQ(job->xnodeId, 5);
    EXPECT_EQ(job->desiredState, XNODE_TASK_DESIRED_STATE_RUNNING);
    sdbRelease(node_.pSdb, job);
  }
}

TEST_F(XnodeCreateHandlerTest, AppendPlanNoPartialPublicationAfterPrepareFailure) {
  SeedPlan();
  const char *first = appendOne;
  deletionFailProposal = 1;
  EXPECT_EQ(Append(first), TSDB_CODE_MND_TRANS_SYNC_TIMEOUT);
  ExpectPlan(XNODE_PLAN_UNSET, 0);
  deletionFailProposal = 0;
  ASSERT_EQ(Append(first), TSDB_CODE_ACTION_IN_PROGRESS);
  ExpectPlan(1, 1);
}

TEST_F(XnodeCreateHandlerTest, AppendPlanRollbackDoesNotLeaveAReservedSlot) {
  SeedPlan();
  const char *first = appendOne;
  deletionFailProposal = 2;
  (void)Append(first);
  ASSERT_EQ(sdbGetSize(node_.pSdb, SDB_TRANS), 0);
  ExpectPlan(XNODE_PLAN_UNSET, 0);
  ASSERT_EQ(Append(first), TSDB_CODE_ACTION_IN_PROGRESS);
  ExpectPlan(1, 1);
}

TEST_F(XnodeCreateHandlerTest, AppendPlanPendingCommitBlocksRetry) {
  SeedPlan();
  const char *first = appendOne;
  // The serial Job transaction replicates PREPARE and REDO before COMMIT.
  deletionFailProposal = 3;
  (void)Append(first);
  ASSERT_EQ(sdbGetSize(node_.pSdb, SDB_TRANS), 1);
  EXPECT_EQ(Append(first), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(node_.xnodeJobHighWater, 1);
}

TEST_F(XnodeCreateHandlerTest, DirectInstanceIsRequiredAndReportsCannotRebind) {
  SeedPlan();
  SeedOwner(6);
  EXPECT_EQ(PlanDecision("direct:fb46b61937bab78fd8a2e54f0fdf66bd768705bba722a25a1ae45b340c1f7b1e", 5),
            TSDB_CODE_MND_XNODE_INVALID_MSG);
  std::string wrong = publishDirect;
  wrong[wrong.find(firstInstance) + 14] = '1';
  EXPECT_EQ(PlanDecision(wrong.c_str(), 5), TSDB_CODE_MND_XNODE_INVALID_MSG);
  wrong = publishDirect;
  wrong.replace(wrong.find(firstInstance), strlen(firstInstance), nextInstance);
  EXPECT_EQ(PlanDecision(wrong.c_str(), 5), TSDB_CODE_MND_TRANS_CONFLICT);
  ExpectPlan(XNODE_PLAN_UNSET, 0);
  ASSERT_EQ(PlanDecision(publishDirect, 5), TSDB_CODE_ACTION_IN_PROGRESS);
  ExpectShow(TSDB_MGMT_TABLE_XNODE_TASKS, nullptr, nullptr, nullptr, true, false, firstInstance);
  ASSERT_EQ(PlanDecision("report:-1:0ca5c442498ee64170e21179f1ed1747199e076f1e7ac44e045bd44212a4bfc3", 0, "completed"),
            TSDB_CODE_ACTION_IN_PROGRESS);
  ExpectShow(TSDB_MGMT_TABLE_XNODE_TASKS, "completed", nullptr, nullptr, true, false, firstInstance);
  ASSERT_EQ(PlanDecision("reassign:-1:97a4a5096558c72eccda528177c097296ec758d4c49e7a7390a86264b3e5d3a1", 6),
            TSDB_CODE_ACTION_IN_PROGRESS);
  ExpectShow(TSDB_MGMT_TABLE_XNODE_TASKS, "completed", nullptr, nullptr, true);
}

TEST_F(XnodeCreateHandlerTest, JobBindingChangesOnlyWithCommittedMove) {
  SeedPlan();
  SeedOwner(6);
  std::string wrong = appendOne;
  wrong.replace(wrong.find(firstInstance), strlen(firstInstance), nextInstance);
  EXPECT_EQ(Append(wrong.c_str()), TSDB_CODE_MND_TRANS_CONFLICT);
  ExpectPlan(XNODE_PLAN_UNSET, 0);
  ASSERT_EQ(Append(appendOne), TSDB_CODE_ACTION_IN_PROGRESS);
  ExpectShow(TSDB_MGMT_TABLE_XNODE_TASKS, nullptr, nullptr, nullptr, true);
  ExpectShow(TSDB_MGMT_TABLE_XNODE_JOBS, nullptr, nullptr, nullptr, true, false, firstInstance);
  wrong = moveJob;
  wrong.replace(wrong.find(nextInstance), strlen(nextInstance), firstInstance);
  EXPECT_EQ(PlanDecision(wrong.c_str(), 6), TSDB_CODE_MND_TRANS_CONFLICT);
  ExpectShow(TSDB_MGMT_TABLE_XNODE_JOBS, nullptr, nullptr, nullptr, true, false, firstInstance);
  ASSERT_EQ(PlanDecision(moveJob, 6), TSDB_CODE_ACTION_IN_PROGRESS);
  ExpectShow(TSDB_MGMT_TABLE_XNODE_JOBS, "queued", nullptr, nullptr, true, false, nextInstance);
  ExpectPlan(1, 1);
}

TEST_F(XnodeCreateHandlerTest, DirectRedirectRequiresCommittedDrainAndEligibleTarget) {
  SeedPlan();
  SeedOwner(6);
  int32_t id = 1;
  auto *task = static_cast<SXnodeTaskObj *>(sdbAcquire(node_.pSdb, SDB_XNODE_TASK, &id));
  ASSERT_NE(task, nullptr);
  task->xnodeId = 5;
  sdbRelease(node_.pSdb, task);
  EXPECT_EQ(PlanDecision(redirectDirect, 6), TSDB_CODE_MND_TRANS_CONFLICT);
  ASSERT_EQ(ChangeNode(TDMT_MND_DRAIN_XNODE, 5), TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_EQ(PlanDecision(retainDirect, 5), TSDB_CODE_MND_TRANS_CONFLICT);
  ASSERT_EQ(ChangeNode(TDMT_MND_DRAIN_XNODE, 6), TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_EQ(PlanDecision(redirectDirect, 6), TSDB_CODE_MND_TRANS_CONFLICT);
  ExpectPlan(XNODE_PLAN_UNSET, 0);
  ASSERT_EQ(ChangeNode(TDMT_MND_UNDRAIN_XNODE, 6), TSDB_CODE_ACTION_IN_PROGRESS);
  ASSERT_EQ(PlanDecision(redirectDirect, 6), TSDB_CODE_ACTION_IN_PROGRESS);
  ExpectPlan(0, 0);
  ExpectShow(TSDB_MGMT_TABLE_XNODE_TASKS, nullptr, nullptr, nullptr, true, false, nextInstance);
  EXPECT_EQ(PlanDecision(redirectDirect, 6), TSDB_CODE_MND_TRANS_CONFLICT);
}

TEST_F(XnodeCreateHandlerTest, ReplicaStartDuringDrainRedirectsBeforeHistoryMoves) {
  SeedController();
  SeedOwner(5);
  SeedOwner(6);
  SeedTask(XNODE_TASK_TYPE_REPLICA, "taos:///analytics", "control-task", 1, "stopped", 5);
  int32_t id = 1;
  stub_.reset(mndTransCreate);
  deletionProposalCalls = 0;
  deletionFailProposal = 0;
  stub_.set(mndSyncPropose, applyDeletionProposal);
  ASSERT_EQ(ChangeNode(TDMT_MND_DRAIN_XNODE, 5), TSDB_CODE_ACTION_IN_PROGRESS);

  harness_.activeQueue = kXnodeCallWorker;
  harness_.proposedVersion = "2";
  SMStartXnodeTaskReq start = {};
  start.tid = id;
  ASSERT_EQ(ProcessControl(TDMT_MND_START_XNODE_TASK, &start, tSerializeSMStartXnodeTaskReq), TSDB_CODE_SUCCESS);
  ExpectPlan(XNODE_PLAN_UNSET, 0, 2);
  harness_.activeQueue = WRITE_QUEUE;
  const char *redirect =
      "redirect:f2345678-9abc-4def-8123-456789abcdef:"
      "e84f43c1e8faa0b0ce011e5f61c86fef3f17117fe511dfbacb21324accf67820";
  EXPECT_EQ(PlanDecision(redirectDirect, 6), TSDB_CODE_MND_TRANS_CONFLICT);
  ASSERT_EQ(PlanDecision(redirect, 6), TSDB_CODE_ACTION_IN_PROGRESS);
  ExpectPlan(0, 0, 2);
  ExpectShow(TSDB_MGMT_TABLE_XNODE_TASKS, "queued", "running", nullptr, true, false, nextInstance);
  auto *task = static_cast<SXnodeTaskObj *>(sdbAcquire(node_.pSdb, SDB_XNODE_TASK, &id));
  ASSERT_NE(task, nullptr);
  EXPECT_EQ(task->type, XNODE_TASK_TYPE_REPLICA);
  EXPECT_EQ(task->xnodeId, 6);
  sdbRelease(node_.pSdb, task);
  EXPECT_EQ(PlanDecision(redirect, 6), TSDB_CODE_MND_TRANS_CONFLICT);
}

TEST_F(XnodeCreateHandlerTest, DirectPlanRespectsTheRequestedOwner) {
  SeedPlan();
  SeedOwner(6);
  const char *retain = retainDirect;
  EXPECT_EQ(PlanDecision(retain, 5), TSDB_CODE_MND_TRANS_CONFLICT);
  int32_t id = 1;
  auto *task = static_cast<SXnodeTaskObj *>(sdbAcquire(node_.pSdb, SDB_XNODE_TASK, &id));
  ASSERT_NE(task, nullptr);
  task->xnodeId = 6;
  EXPECT_EQ(PlanDecision(retain, 5), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(task->xnodeId, 6);
  EXPECT_EQ(task->planSize, XNODE_PLAN_UNSET);
  task->xnodeId = 5;
  sdbRelease(node_.pSdb, task);
  ASSERT_EQ(PlanDecision(retain, 5), TSDB_CODE_ACTION_IN_PROGRESS);
  ExpectPlan(0, 0);
  EXPECT_EQ(PlanDecision(retain, 5), TSDB_CODE_MND_TRANS_CONFLICT);
}

TEST_F(XnodeCreateHandlerTest, PlanDecisionDirectOwnerCannotBeReplacedByASecondPlan) {
  SeedPlan();
  const char *direct = publishDirect;
  EXPECT_EQ(PlanDecision(direct, 9), TSDB_CODE_MND_TRANS_CONFLICT);
  ASSERT_EQ(PlanDecision(direct, 5), TSDB_CODE_ACTION_IN_PROGRESS);
  ExpectPlan(0, 0);
  int32_t id = 1;
  auto *task = static_cast<SXnodeTaskObj *>(sdbAcquire(node_.pSdb, SDB_XNODE_TASK, &id));
  ASSERT_NE(task, nullptr);
  EXPECT_EQ(task->xnodeId, 5);
  sdbRelease(node_.pSdb, task);
  EXPECT_EQ(PlanDecision(direct, 5), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(PlanDecision("discard:13f680c4c2ea590a70daf7d81ef667f9e15f6c61e4dc1055c7d13b84132173cf"), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(Append(appendOne), TSDB_CODE_MND_TRANS_CONFLICT);
  ExpectPlan(0, 0);
}

TEST_F(XnodeCreateHandlerTest, PlanDecisionDiscardClearsPrefixAndRejectsOldAppend) {
  SeedPlan();
  ASSERT_EQ(Append(appendFirst), TSDB_CODE_ACTION_IN_PROGRESS);
  ASSERT_EQ(PlanDecision("discard:062edc92252aa2a27adbd71c2d4bc6410b6f7a4b01a5698979938bb924648f75"), TSDB_CODE_ACTION_IN_PROGRESS);
  ExpectPlan(XNODE_PLAN_UNSET, 0, 2);
  EXPECT_EQ(PlanDecision("release:1:6e257acf8cd2a25b5f57c11d200c84a3a1b1999b0a50afd709421b3bae5fcabf"),
            TSDB_CODE_MND_XNODE_JOB_NOT_EXIST);
  EXPECT_EQ(Append(appendSecond), TSDB_CODE_MND_TRANS_CONFLICT);
  ExpectPlan(XNODE_PLAN_UNSET, 0, 2);
}

TEST_F(XnodeCreateHandlerTest, FailedDiscardKeepsTheWholePrefix) {
  SeedPlan();
  ASSERT_EQ(Append(appendFirst), TSDB_CODE_ACTION_IN_PROGRESS);
  deletionFailProposal = deletionProposalCalls + 1;
  EXPECT_EQ(PlanDecision("discard:062edc92252aa2a27adbd71c2d4bc6410b6f7a4b01a5698979938bb924648f75"),
            TSDB_CODE_MND_TRANS_SYNC_TIMEOUT);
  ExpectPlan(2, 1);
}

TEST_F(XnodeCreateHandlerTest, CompletedPlanCanStartAfterRejectedRebind) {
  ASSERT_NO_FATAL_FAILURE(RejectCompletedPlanRebind());
  SMStartXnodeTaskReq start = {};
  start.tid = 1;
  ASSERT_EQ(ProcessControl(TDMT_MND_START_XNODE_TASK, &start, tSerializeSMStartXnodeTaskReq), TSDB_CODE_SUCCESS);
  ExpectPlan(XNODE_PLAN_UNSET, 1, 2);
}

TEST_F(XnodeCreateHandlerTest, CompletedPlanCanDropAfterRejectedRebind) {
  ASSERT_NO_FATAL_FAILURE(RejectCompletedPlanRebind());
  SMDropXnodeTaskReq drop = {};
  drop.id = 1;
  ASSERT_EQ(ProcessControl(TDMT_MND_DROP_XNODE_TASK, &drop, tSerializeSMDropXnodeTaskReq), TSDB_CODE_SUCCESS);
  ExpectShow(TSDB_MGMT_TABLE_XNODE_TASKS, "deleting", "stopped");
}

TEST_F(XnodeCreateHandlerTest, StartCancelsOnlyAnUnpublishedPrefix) {
  SeedPlan();
  ASSERT_EQ(Append(appendFirst), TSDB_CODE_ACTION_IN_PROGRESS);
  harness_.proposedVersion = "2";
  harness_.activeQueue = kXnodeCallWorker;
  SMStartXnodeTaskReq request = {};
  request.tid = 1;
  ASSERT_EQ(ProcessControl(TDMT_MND_START_XNODE_TASK, &request, tSerializeSMStartXnodeTaskReq), TSDB_CODE_SUCCESS);
  ExpectPlan(XNODE_PLAN_UNSET, 0, 2);
}

TEST_F(XnodeCreateHandlerTest, StopCancelsOnlyAnUnpublishedPrefix) {
  SeedPlan();
  ASSERT_EQ(Append(appendFirst), TSDB_CODE_ACTION_IN_PROGRESS);
  harness_.proposedVersion = "2";
  harness_.activeQueue = kXnodeCallWorker;
  SMStopXnodeTaskReq request = {};
  request.tid = 1;
  ASSERT_EQ(ProcessControl(TDMT_MND_STOP_XNODE_TASK, &request, tSerializeSMStopXnodeTaskReq), TSDB_CODE_SUCCESS);
  ExpectPlan(XNODE_PLAN_UNSET, 0, 2);
}

TEST_F(XnodeCreateHandlerTest, DropCancelsOnlyAnUnpublishedPrefix) {
  SeedPlan();
  ASSERT_EQ(Append(appendFirst), TSDB_CODE_ACTION_IN_PROGRESS);
  harness_.proposedVersion = "2";
  harness_.activeQueue = kXnodeCallWorker;
  SMDropXnodeTaskReq request = {};
  request.id = 1;
  ASSERT_EQ(ProcessControl(TDMT_MND_DROP_XNODE_TASK, &request, tSerializeSMDropXnodeTaskReq), TSDB_CODE_SUCCESS);
  ExpectPlan(XNODE_PLAN_UNSET, 0, 2);
}

TEST_F(XnodeCreateHandlerTest, PlanDecisionLastAppendWinsEvenAgainstFreshDiscard) {
  SeedPlan();
  ASSERT_EQ(Append(appendFirst), TSDB_CODE_ACTION_IN_PROGRESS);
  ASSERT_EQ(Append(appendSecond), TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_EQ(PlanDecision("discard:062edc92252aa2a27adbd71c2d4bc6410b6f7a4b01a5698979938bb924648f75"), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(PlanDecision("discard:bc4c3ef7042e15f12e260fac5d39c615dc9c7c7a253196de6bae26744f3464ef"), TSDB_CODE_MND_TRANS_CONFLICT);
  ExpectPlan(2, 2);
}

TEST_F(XnodeCreateHandlerTest, RecoveryViewRejectsAnOwnerChangeAtConstantTaskVersionAndCount) {
  SeedPlan();
  const char *empty = "view:16d6df28625e902d3eebb6d60e3161569bb9ec82f5fc75ee2fb7283c290cffcb";
  const char *before = "view:469a238feff547df2ab8b239491876ba4b0734eaade63d58bf31961966d6a45c";
  const char *after = "view:945061b68c85b74412e01cd69b2e039de8abdd6368ac57fe901e8f44205de342";
  EXPECT_EQ(PlanDecision(empty), TSDB_CODE_SUCCESS);
  SXnodeJobObj job = {};
  job.id = 41;
  job.taskId = 1;
  job.xnodeId = 5;
  job.executionVersion = 7;
  job.desiredState = XNODE_TASK_DESIRED_STATE_RUNNING;
  auto *raw = mndXnodeJobActionEncode(&job);
  ASSERT_NE(raw, nullptr);
  ASSERT_EQ(sdbSetRawStatus(raw, SDB_STATUS_READY), TSDB_CODE_SUCCESS);
  ASSERT_EQ(sdbWrite(node_.pSdb, raw), TSDB_CODE_SUCCESS);
  EXPECT_EQ(PlanDecision(empty), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(PlanDecision(before), TSDB_CODE_SUCCESS);
  moveJobAtBarrier(node_.pSdb, SDB_TRANS, nullptr, nullptr, nullptr, nullptr);
  EXPECT_EQ(PlanDecision(before), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(PlanDecision(after), TSDB_CODE_SUCCESS);
  EXPECT_EQ(PlanDecision("view:b27d929daabe0550ef4b005c78b843f4f01d7bc0802dfa396bd8956396321e1b"), TSDB_CODE_MND_TRANS_CONFLICT);
  harness_.currentLaunch = false;
  EXPECT_EQ(PlanDecision(after), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(deletionProposalCalls, 0);
}

TEST_F(XnodeCreateHandlerTest, ControlOnlyForceDropCanLeaveAnActiveJobAndAbsenceIsConditional) {
  SeedPlan();
  const char *absent = "absent:1:41003d20f19a4ace85c765b76a0ecf1574cfbf81be6bab466cd06788936c02ce";
  ASSERT_EQ(Append(appendOne), TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_EQ(ChangeNode(TDMT_MND_DROP_XNODE, 5), TSDB_CODE_MND_XNODE_HAS_JOBS);
  harness_.taskCheckError = TSDB_CODE_RPC_TIMEOUT;
  EXPECT_EQ(ChangeNode(TDMT_MND_DROP_XNODE, 5), TSDB_CODE_RPC_TIMEOUT);
  EXPECT_EQ(PlanDecision(absent), TSDB_CODE_MND_TRANS_CONFLICT);
  ASSERT_EQ(ChangeNode(TDMT_MND_DROP_XNODE, 5, true), TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_EQ(sdbGetSize(node_.pSdb, SDB_XNODE), 0);
  EXPECT_EQ(sdbGetMaxId(node_.pSdb, SDB_XNODE), 6);
  int before = deletionProposalCalls;
  EXPECT_EQ(PlanDecision(absent), TSDB_CODE_SUCCESS);
  EXPECT_EQ(deletionProposalCalls, before);
  ExpectPlan(1, 1);
  harness_.currentLaunch = false;
  EXPECT_EQ(PlanDecision(absent), TSDB_CODE_MND_TRANS_CONFLICT);
  harness_.currentLaunch = true;
  SeedOwner(6);
  ASSERT_EQ(PlanDecision(moveJob, 6),
            TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_EQ(PlanDecision(absent), TSDB_CODE_MND_TRANS_CONFLICT);
  ExpectPlan(1, 1);
}

TEST_F(XnodeCreateHandlerTest, ControlDirectOwnerRequiresCommittedAbsence) {
  SeedPlan();
  const char *absent = "absent:-1:9fae51ffc0b47e7e27d9d468aea853cd44e79126f4f62835d6e0b3299d80b7b3";
  ASSERT_EQ(PlanDecision(publishDirect, 5),
            TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_EQ(ChangeNode(TDMT_MND_DROP_XNODE, 5), TSDB_CODE_MND_XNODE_HAS_JOBS);
  SXnodeObj node = {};
  node.id = 5;
  for (auto status : {SDB_STATUS_DROPPING, SDB_STATUS_DROPPED}) {
    auto *raw = mndXnodeActionEncode(&node);
    ASSERT_NE(raw, nullptr);
    ASSERT_EQ(sdbSetRawStatus(raw, status), TSDB_CODE_SUCCESS);
    ASSERT_EQ(sdbWrite(node_.pSdb, raw), TSDB_CODE_SUCCESS);
    EXPECT_EQ(PlanDecision(absent), status == SDB_STATUS_DROPPED ? TSDB_CODE_SUCCESS : TSDB_CODE_MND_TRANS_CONFLICT);
  }
  node_.pSdb->maxId[SDB_XNODE] = 4;
  EXPECT_EQ(PlanDecision(absent), TSDB_CODE_MND_TRANS_CONFLICT);
}

TEST_F(XnodeCreateHandlerTest, UndrainRetrySkipsPrecheckOnlyWhenAlreadyClear) {
  SeedPlan();
  ASSERT_EQ(ChangeNode(TDMT_MND_DRAIN_XNODE, 5), TSDB_CODE_ACTION_IN_PROGRESS);
  ASSERT_EQ(ChangeNode(TDMT_MND_UNDRAIN_XNODE, 5), TSDB_CODE_ACTION_IN_PROGRESS);
  ASSERT_EQ(PlanDecision(publishDirect, 5), TSDB_CODE_ACTION_IN_PROGRESS);
  int before = deletionProposalCalls;
  int checks = harness_.taskChecks;
  harness_.taskCheckError = TSDB_CODE_RPC_TIMEOUT;
  EXPECT_EQ(ChangeNode(TDMT_MND_UNDRAIN_XNODE, 5), TSDB_CODE_SUCCESS);
  EXPECT_EQ(harness_.taskChecks, checks);
  EXPECT_EQ(deletionProposalCalls, before);
  harness_.taskCheckError = 0;
  ASSERT_EQ(ChangeNode(TDMT_MND_DRAIN_XNODE, 5), TSDB_CODE_ACTION_IN_PROGRESS);
  harness_.taskCheckError = TSDB_CODE_RPC_TIMEOUT;
  EXPECT_EQ(ChangeNode(TDMT_MND_UNDRAIN_XNODE, 5), TSDB_CODE_RPC_TIMEOUT);
}

TEST_F(XnodeCreateHandlerTest, DrainIgnoresUnrelatedExecutionObservations) {
  SeedPlan();
  SXnodeTaskObj task = {};
  task.id = 2;
  task.xnodeId = 6;
  task.name = (char *)"other-task";
  task.nameLen = strlen(task.name) + 1;
  task.executionVersion = 1;
  task.desiredState = XNODE_TASK_DESIRED_STATE_RUNNING;
  task.status = (char *)"running";
  task.statusLen = sizeof("running");
  SSdbRaw *raw = mndXnodeTaskActionEncode(&task);
  ASSERT_NE(raw, nullptr);
  ASSERT_EQ(sdbSetRawStatus(raw, SDB_STATUS_READY), TSDB_CODE_SUCCESS);
  ASSERT_EQ(sdbWrite(node_.pSdb, raw), TSDB_CODE_SUCCESS);
  task.status = (char *)"tick";
  task.statusLen = sizeof("tick");
  harness_.commitDuringDrain = mndXnodeTaskActionEncode(&task);
  ASSERT_NE(harness_.commitDuringDrain, nullptr);
  ASSERT_EQ(sdbSetRawStatus(harness_.commitDuringDrain, SDB_STATUS_READY), TSDB_CODE_SUCCESS);
  EXPECT_EQ(ChangeNode(TDMT_MND_DRAIN_XNODE, 5), TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_EQ(harness_.commitDuringDrain, nullptr);
}

TEST_F(XnodeCreateHandlerTest, DrainRechecksCommittedOwnershipAfterPrecheck) {
  SeedPlan();
  SXnodeTaskObj task = {};
  task.id = 2;
  task.xnodeId = 5;
  task.name = (char *)"new-owner";
  task.nameLen = strlen(task.name) + 1;
  harness_.commitDuringDrain = mndXnodeTaskActionEncode(&task);
  ASSERT_NE(harness_.commitDuringDrain, nullptr);
  ASSERT_EQ(sdbSetRawStatus(harness_.commitDuringDrain, SDB_STATUS_READY), TSDB_CODE_SUCCESS);
  EXPECT_EQ(ChangeNode(TDMT_MND_DRAIN_XNODE, 5), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(harness_.commitDuringDrain, nullptr);
  EXPECT_EQ(deletionProposalCalls, 0);
}

TEST_F(XnodeCreateHandlerTest, DrainRechecksJobOwnershipAfterPrecheck) {
  SeedPlan();
  SXnodeJobObj job = {};
  job.id = 41;
  job.taskId = 1;
  job.xnodeId = 5;
  job.executionVersion = 1;
  job.desiredState = XNODE_TASK_DESIRED_STATE_RUNNING;
  harness_.commitDuringDrain = mndXnodeJobActionEncode(&job);
  ASSERT_NE(harness_.commitDuringDrain, nullptr);
  ASSERT_EQ(sdbSetRawStatus(harness_.commitDuringDrain, SDB_STATUS_READY), TSDB_CODE_SUCCESS);
  EXPECT_EQ(ChangeNode(TDMT_MND_DRAIN_XNODE, 5), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(harness_.commitDuringDrain, nullptr);
  EXPECT_EQ(deletionProposalCalls, 0);
}

TEST_F(XnodeCreateHandlerTest, LegacyJobCannotEnterDrainButCanLeave) {
  SeedPlan(0);
  SeedOwner(6);
  SeedControlJob(0);
  ASSERT_EQ(ChangeNode(TDMT_MND_DRAIN_XNODE, 5), TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_EQ(CreateJob(), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(node_.xnodeJobHighWater, 41);
  SMUpdateXnodeJobReq update = {};
  update.jid = 41;
  update.xnodeId = 5;
  update.status = xCreateCowStr(7, "stopped", false);
  EXPECT_EQ(ProcessControl(TDMT_MND_UPDATE_XNODE_JOB, &update, tSerializeSMUpdateXnodeJobReq),
            TSDB_CODE_MND_XNODE_INVALID_MSG);
  update.status = {};
  update.xnodeId = 6;
  ASSERT_EQ(ProcessControl(TDMT_MND_UPDATE_XNODE_JOB, &update, tSerializeSMUpdateXnodeJobReq),
            TSDB_CODE_ACTION_IN_PROGRESS);
  update.xnodeId = 5;
  EXPECT_EQ(ProcessControl(TDMT_MND_UPDATE_XNODE_JOB, &update, tSerializeSMUpdateXnodeJobReq),
            TSDB_CODE_MND_TRANS_CONFLICT);
}

TEST_F(XnodeCreateHandlerTest, VersionedJobRequiresControlledPlacement) {
  SeedPlan();
  SeedOwner(6);
  ASSERT_EQ(Append(appendOne), TSDB_CODE_ACTION_IN_PROGRESS);
  SMUpdateXnodeJobReq update = {};
  update.jid = 1;
  update.xnodeId = 6;
  EXPECT_EQ(ProcessControl(TDMT_MND_UPDATE_XNODE_JOB, &update, tSerializeSMUpdateXnodeJobReq),
            TSDB_CODE_MND_XNODE_INVALID_MSG);
  update.xnodeId = 0;
  update.via = 7;
  EXPECT_EQ(ProcessControl(TDMT_MND_UPDATE_XNODE_JOB, &update, tSerializeSMUpdateXnodeJobReq),
            TSDB_CODE_MND_XNODE_INVALID_MSG);
  EXPECT_EQ(PlanDecision(moveJob, 6), TSDB_CODE_ACTION_IN_PROGRESS);
}

TEST_F(XnodeCreateHandlerTest, ExplicitOwnerChecksDrainAtWriteTime) {
  SeedPlan();
  std::vector<char> content;
  SRpcMsg request = CreateRequest(false, &content, "taos:///analytics", 5);
  MndMsgFp handler = node_.msgFp[TMSG_INDEX(TDMT_MND_CREATE_XNODE_TASK)];
  ASSERT_NE(handler, nullptr);
  ASSERT_EQ(handler(&request), TSDB_CODE_ACTION_IN_PROGRESS);
  ASSERT_EQ(ChangeNode(TDMT_MND_DRAIN_XNODE, 5), TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_EQ(ProcessNextQueuedRequest(), TSDB_CODE_MND_TRANS_CONFLICT);
  SeedOwner(6);
  SeedTask(XNODE_TASK_TYPE_NORMAL, "taos:///analytics", "unstarted");
  SMUpdateXnodeTaskReq update = {};
  update.tid = 1;
  update.xnodeId = 5;
  EXPECT_EQ(ProcessControl(TDMT_MND_UPDATE_XNODE_TASK, &update, tSerializeSMUpdateXnodeTaskReq),
            TSDB_CODE_MND_TRANS_CONFLICT);
  update.xnodeId = 6;
  EXPECT_EQ(ProcessControl(TDMT_MND_UPDATE_XNODE_TASK, &update, tSerializeSMUpdateXnodeTaskReq),
            TSDB_CODE_ACTION_IN_PROGRESS);
}

TEST_F(XnodeCreateHandlerTest, ControlPendingTargetChangeBlocksNewPlan) {
  SeedPlan();
  SXnodeObj node = {};
  node.id = 5;
  node.status = (char *)"drain";
  node.statusLen = strlen(node.status) + 1;
  SeedPending(mndXnodeActionEncode(&node));
  EXPECT_EQ(PlanDecision(publishDirect, 5),
            TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(Append(appendOne), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(ChangeNode(TDMT_MND_DROP_XNODE, 5, true), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(deletionProposalCalls, 0);
}

TEST_F(XnodeCreateHandlerTest, ControlPendingDropBlocksMoveToTarget) {
  SeedPlan();
  SeedOwner(6);
  ASSERT_EQ(Append(appendOne), TSDB_CODE_ACTION_IN_PROGRESS);
  SXnodeObj node = {};
  node.id = 6;
  SeedPending(mndXnodeActionEncode(&node), SDB_STATUS_DROPPED);
  EXPECT_EQ(PlanDecision(moveJob, 6),
            TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(PlanDecision(restartJob, 5),
            TSDB_CODE_ACTION_IN_PROGRESS);
}

TEST_F(XnodeCreateHandlerTest, ControlPendingJobPinsOnlyItsNewOwner) {
  SeedPlan();
  SeedOwner(6);
  SXnodeJobObj job = {};
  job.id = 41;
  job.taskId = 1;
  job.xnodeId = 5;
  job.executionVersion = 7;
  job.desiredState = XNODE_TASK_DESIRED_STATE_RUNNING;
  job.config = (char *)"{\"x\":1}";
  job.configLen = strlen(job.config) + 1;
  SeedPending(mndXnodeJobActionEncode(&job));
  EXPECT_EQ(ChangeNode(TDMT_MND_DRAIN_XNODE, 5), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(ChangeNode(TDMT_MND_DROP_XNODE, 5), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(ChangeNode(TDMT_MND_DROP_XNODE, 5, true), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(ChangeNode(TDMT_MND_DRAIN_XNODE, 6), TSDB_CODE_ACTION_IN_PROGRESS);
}

TEST_F(XnodeCreateHandlerTest, ControlPendingTaskPinsOnlyItsNewOwner) {
  SeedPlan();
  SeedOwner(6);
  SXnodeTaskObj task = {};
  task.id = 1;
  task.xnodeId = 5;
  task.executionVersion = 1;
  task.desiredState = XNODE_TASK_DESIRED_STATE_RUNNING;
  task.status = (char *)"queued";
  task.statusLen = strlen(task.status) + 1;
  SeedPending(mndXnodeTaskActionEncode(&task));
  EXPECT_EQ(ChangeNode(TDMT_MND_DRAIN_XNODE, 5), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(ChangeNode(TDMT_MND_DROP_XNODE, 5, true), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(ChangeNode(TDMT_MND_DROP_XNODE, 6), TSDB_CODE_ACTION_IN_PROGRESS);
}

TEST_F(XnodeCreateHandlerTest, ControlStandbyChangesViaAndLabelsOnlyOnTheConfirmedView) {
  SeedPlan();
  ASSERT_EQ(PlanDecision(publishDirect, 5),
            TSDB_CODE_ACTION_IN_PROGRESS);
  int32_t id = 1;
  auto *task = static_cast<SXnodeTaskObj *>(sdbAcquire(node_.pSdb, SDB_XNODE_TASK, &id));
  ASSERT_NE(task, nullptr);
  task->via = 7;
  auto standby = [&](int32_t via, const char *labels, int32_t owner = 0) {
    const char *proof = "standby:925c2e2e3221a1216c8e4b5b7900247948a300b9a40e403039eba36f352d3f12";
    SMUpdateXnodeTaskReq update = {};
    update.tid = 1;
    update.via = via;
    update.xnodeId = owner;
    update.labels = xCreateCowStr(strlen(labels), labels, false);
    update.control = xCreateCowStr(strlen(proof), proof, false);
    return ProcessControl(TDMT_MND_UPDATE_XNODE_TASK, &update, tSerializeSMUpdateXnodeTaskReq);
  };
  const char *labels = "{\"writer_epoch\":2}";
  EXPECT_NE(standby(8, labels, 6), TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_NE(standby(8, "{}"), TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_NE(standby(9, labels), TSDB_CODE_ACTION_IN_PROGRESS);
  harness_.currentLaunch = false;
  EXPECT_NE(standby(8, labels), TSDB_CODE_ACTION_IN_PROGRESS);
  harness_.currentLaunch = true;
  EXPECT_EQ(standby(8, labels), TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_EQ(task->via, 8);
  EXPECT_EQ(task->xnodeId, 5);
  EXPECT_STREQ(task->labels, labels);
  EXPECT_EQ(task->executionVersion, 1);
  EXPECT_EQ(task->planSize, 0);
  SMUpdateXnodeTaskReq bypass = {};
  bypass.tid = 1;
  bypass.labels = xCreateCowStr(2, "{}", false);
  EXPECT_EQ(ProcessControl(TDMT_MND_UPDATE_XNODE_TASK, &bypass, tSerializeSMUpdateXnodeTaskReq),
            TSDB_CODE_MND_XNODE_INVALID_MSG);
  EXPECT_STREQ(task->labels, labels);
  // Even if the selected Agent cycles back, this view cannot be reused.
  task->via = 7;
  EXPECT_NE(standby(8, labels), TSDB_CODE_ACTION_IN_PROGRESS);
  sdbRelease(node_.pSdb, task);
}

TEST_F(XnodeCreateHandlerTest, ControlReleaseRequiresUnpublishedPlanOrDeletion) {
  SeedPlan();
  const char *release = "release:1:f9770514575acd5c69d9aa5a8551db516b12091a23eb7131b839529da953ed07";
  ASSERT_EQ(Append(appendFirst), TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_EQ(PlanDecision(release), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(PlanDecision(restartJob, 5), TSDB_CODE_MND_TRANS_CONFLICT);
  ASSERT_EQ(Append(appendSecond), TSDB_CODE_ACTION_IN_PROGRESS);
  harness_.activeQueue = kXnodeCallWorker;
  harness_.proposedVersion = "2";
  harness_.proposedAction = "retire";
  SMStartXnodeTaskReq start = {};
  start.tid = 1;
  ASSERT_EQ(ProcessControl(TDMT_MND_START_XNODE_TASK, &start, tSerializeSMStartXnodeTaskReq), TSDB_CODE_SUCCESS);
  harness_.activeQueue = WRITE_QUEUE;
  ExpectPlan(XNODE_PLAN_UNSET, 2, 2);
  EXPECT_EQ(PlanDecision(release), TSDB_CODE_MND_TRANS_CONFLICT);
  ASSERT_EQ(PlanDecision("release:1:6e257acf8cd2a25b5f57c11d200c84a3a1b1999b0a50afd709421b3bae5fcabf"), TSDB_CODE_ACTION_IN_PROGRESS);
  ExpectPlan(XNODE_PLAN_UNSET, 1, 2);
}

TEST_F(XnodeCreateHandlerTest, ControlReleaseAcceptsLegacyJobsOnlyAfterExplicitStart) {
  SeedPlan();
  SeedControlJob(0);
  const char *release = "release:41:0f87fd09d4f6b2683cf3d2e0d422053904acac5f2f92f4775c8cdcd0be6db44d";
  harness_.currentLaunch = false;
  EXPECT_EQ(PlanDecision(release), TSDB_CODE_MND_TRANS_CONFLICT);
  harness_.currentLaunch = true;
  EXPECT_EQ(PlanDecision("release:41:39112d11ba6e78f0e0eb9f547264588fac3b343a0b63def40a2c96c96ed6bf90"), TSDB_CODE_MND_TRANS_CONFLICT);
  ASSERT_EQ(PlanDecision(release), TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_EQ(PlanDecision(release), TSDB_CODE_MND_XNODE_JOB_NOT_EXIST);
  ExpectPlan(XNODE_PLAN_UNSET, 0);
}

TEST_F(XnodeCreateHandlerTest, ControlDirectOwnerRemainsUntilReleased) {
  SeedPlan();
  const int32_t id = 1;
  auto *task = static_cast<SXnodeTaskObj *>(sdbAcquire(node_.pSdb, SDB_XNODE_TASK, &id));
  ASSERT_NE(task, nullptr);
  task->xnodeId = 5;
  sdbRelease(node_.pSdb, task);
  const char *direct = publishDirect;
  const char *release = "release:-1:94926047083a7f154028faab62039336bafa0ddbc24a91cbeae111a9b209c55e";
  EXPECT_EQ(PlanDecision(direct, 5), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(Append(appendOne), TSDB_CODE_MND_TRANS_CONFLICT);
  ASSERT_EQ(PlanDecision(release), TSDB_CODE_ACTION_IN_PROGRESS);
  ASSERT_EQ(PlanDecision(direct, 5), TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_EQ(PlanDecision(release), TSDB_CODE_MND_TRANS_CONFLICT);
  ASSERT_EQ(PlanDecision(restartDirect, 5), TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_EQ(PlanDecision(moveDirect, 6), TSDB_CODE_MND_TRANS_CONFLICT);
  ExpectPlan(0, 0, 2);
}

TEST_F(XnodeCreateHandlerTest, ControlJobRestartAndMoveCompeteForOneVersion) {
  SeedPlan();
  ASSERT_EQ(Append(appendOne), TSDB_CODE_ACTION_IN_PROGRESS);
  const char *move = moveJob;
  const char *restart = restartJob;
  EXPECT_EQ(PlanDecision("release:1:f9770514575acd5c69d9aa5a8551db516b12091a23eb7131b839529da953ed07"), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(PlanDecision(move, 5), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_NE(PlanDecision(move, 6), TSDB_CODE_ACTION_IN_PROGRESS);
  SeedOwner(6);
  ASSERT_EQ(PlanDecision(restart, 5), TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_EQ(PlanDecision(move, 6), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(PlanDecision(restart, 5), TSDB_CODE_MND_TRANS_CONFLICT);
  int32_t id = 1;
  auto *job = static_cast<SXnodeJobObj *>(sdbAcquire(node_.pSdb, SDB_XNODE_JOB, &id));
  ASSERT_NE(job, nullptr);
  EXPECT_EQ(job->executionVersion, 2);
  EXPECT_EQ(job->xnodeId, 5);
  EXPECT_STREQ(job->config, "{}");
  EXPECT_STREQ(job->status, "queued");
  sdbRelease(node_.pSdb, job);
  ExpectPlan(1, 1);
}

TEST_F(XnodeCreateHandlerTest, ControlJobMoveWinsAgainstRestartAndPreservesShard) {
  SeedPlan();
  SeedOwner(6);
  ASSERT_EQ(Append(appendOne), TSDB_CODE_ACTION_IN_PROGRESS);
  ASSERT_EQ(PlanDecision(moveJob, 6), TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_EQ(PlanDecision(restartJob, 5), TSDB_CODE_MND_TRANS_CONFLICT);
  int32_t id = 1;
  auto *job = static_cast<SXnodeJobObj *>(sdbAcquire(node_.pSdb, SDB_XNODE_JOB, &id));
  ASSERT_NE(job, nullptr);
  EXPECT_EQ(job->executionVersion, 2);
  EXPECT_EQ(job->xnodeId, 6);
  EXPECT_STREQ(job->config, "{}");
  sdbRelease(node_.pSdb, job);
  ExpectPlan(1, 1);
}

TEST_F(XnodeCreateHandlerTest, ControlDirectCompletionWinsAgainstDelayedMigration) {
  SeedPlan();
  ASSERT_EQ(PlanDecision(publishDirect, 5),
            TSDB_CODE_ACTION_IN_PROGRESS);
  ASSERT_EQ(PlanDecision("report:-1:0ca5c442498ee64170e21179f1ed1747199e076f1e7ac44e045bd44212a4bfc3", 0, "completed"),
            TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_EQ(PlanDecision("report:-1:832c05e0d1e21dbbe2c7be1ce865e08bddecf87ba116f27b13fad8d4cfcd6c84", 0, "running"),
            TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(PlanDecision(restartDirect, 5), TSDB_CODE_MND_TRANS_CONFLICT);
  ExpectPlan(0, 0);
}

TEST_F(XnodeCreateHandlerTest, ControlJobCompletionWinsAgainstDelayedMigration) {
  SeedPlan();
  int32_t id = 1;
  auto *task = static_cast<SXnodeTaskObj *>(sdbAcquire(node_.pSdb, SDB_XNODE_TASK, &id));
  ASSERT_NE(task, nullptr);
  task->planSize = 1;
  sdbRelease(node_.pSdb, task);
  SeedControlJob(7);
  ASSERT_EQ(PlanDecision("report:41:e257e5cacc87e5047c0e56a652e3d1c81648e2f91797d3a4db3a18d6c07547af", 0, "completed"),
            TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_EQ(PlanDecision(restartJob41, 5), TSDB_CODE_MND_TRANS_CONFLICT);
  ExpectPlan(1, 1);
}

TEST_F(XnodeCreateHandlerTest, ControlReassignCannotRestartCompletedDirectTask) {
  SeedPlan();
  SeedOwner(6);
  const char *reassign = "reassign:-1:97a4a5096558c72eccda528177c097296ec758d4c49e7a7390a86264b3e5d3a1";
  ASSERT_EQ(PlanDecision(publishDirect, 5),
            TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_EQ(PlanDecision(reassign, 6), TSDB_CODE_MND_TRANS_CONFLICT);
  ASSERT_EQ(PlanDecision("report:-1:0ca5c442498ee64170e21179f1ed1747199e076f1e7ac44e045bd44212a4bfc3", 0, "completed"),
            TSDB_CODE_ACTION_IN_PROGRESS);
  ASSERT_EQ(ChangeNode(TDMT_MND_DROP_XNODE, 5), TSDB_CODE_ACTION_IN_PROGRESS);
  ASSERT_EQ(PlanDecision(reassign, 6), TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_EQ(PlanDecision(reassign, 6), TSDB_CODE_MND_TRANS_CONFLICT);
  int32_t id = 1;
  auto *task = static_cast<SXnodeTaskObj *>(sdbAcquire(node_.pSdb, SDB_XNODE_TASK, &id));
  ASSERT_NE(task, nullptr);
  EXPECT_EQ(task->xnodeId, 6);
  EXPECT_STREQ(task->status, "completed");
  sdbRelease(node_.pSdb, task);
  ExpectPlan(0, 0, 2);
}

TEST_F(XnodeCreateHandlerTest, ControlReassignOnlyTheCompletedMemberOfARunningPlan) {
  SeedPlan();
  SeedOwner(6);
  ASSERT_EQ(Append(appendFirst), TSDB_CODE_ACTION_IN_PROGRESS);
  ASSERT_EQ(Append(appendSecond), TSDB_CODE_ACTION_IN_PROGRESS);
  int32_t id = 1;
  auto *job = static_cast<SXnodeJobObj *>(sdbAcquire(node_.pSdb, SDB_XNODE_JOB, &id));
  ASSERT_NE(job, nullptr);
  SXnodeJobObj completed = *job;
  completed.status = (char *)"completed";
  completed.statusLen = strlen(completed.status) + 1;
  auto *raw = mndXnodeJobActionEncode(&completed);
  ASSERT_NE(raw, nullptr);
  ASSERT_EQ(sdbSetRawStatus(raw, SDB_STATUS_READY), TSDB_CODE_SUCCESS);
  ASSERT_EQ(sdbWrite(node_.pSdb, raw), TSDB_CODE_SUCCESS);
  EXPECT_EQ(PlanDecision("reassign:2:c4455e0a490ac6a5ae7f474a3b5639929f680f9d3412dde298d56c0f5b0d84f1", 6), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(PlanDecision("reassign:1:d37df6029d39225a2afd52bb10fdb12a93f5391bfe324469f27bffa0350c77e7", 6), TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_EQ(job->xnodeId, 6);
  EXPECT_EQ(job->executionVersion, 2);
  EXPECT_STREQ(job->status, "completed");
  EXPECT_STREQ(job->config, "{}");
  sdbRelease(node_.pSdb, job);
  EXPECT_EQ(ChangeNode(TDMT_MND_DROP_XNODE, 5), TSDB_CODE_MND_XNODE_HAS_JOBS);
  EXPECT_EQ(ChangeNode(TDMT_MND_DROP_XNODE, 6), TSDB_CODE_ACTION_IN_PROGRESS);
  ExpectPlan(2, 2);
}

TEST_F(XnodeCreateHandlerTest, ControlReassignWaitsForConfirmedStop) {
  SeedPlan();
  SeedOwner(6);
  int32_t id = 1;
  auto *task = static_cast<SXnodeTaskObj *>(sdbAcquire(node_.pSdb, SDB_XNODE_TASK, &id));
  ASSERT_NE(task, nullptr);
  task->planSize = 1;
  task->desiredState = XNODE_TASK_DESIRED_STATE_STOPPED;
  SeedControlJob(7);
  const char *reassign = "reassign:41:b75aada294d5ed9580284737972fd7b6b9a72c977d72f54c2940f2865a4d7670";
  EXPECT_EQ(PlanDecision(reassign, 6), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(ChangeNode(TDMT_MND_DROP_XNODE, 5), TSDB_CODE_MND_XNODE_HAS_JOBS);
  task->status = taosStrdup("stopped");
  task->statusLen = strlen(task->status) + 1;
  sdbRelease(node_.pSdb, task);
  ASSERT_EQ(PlanDecision(reassign, 6), TSDB_CODE_ACTION_IN_PROGRESS);
  id = 41;
  auto *job = static_cast<SXnodeJobObj *>(sdbAcquire(node_.pSdb, SDB_XNODE_JOB, &id));
  ASSERT_NE(job, nullptr);
  EXPECT_EQ(job->executionVersion, 8);
  EXPECT_EQ(job->xnodeId, 6);
  EXPECT_EQ(job->status, nullptr);
  sdbRelease(node_.pSdb, job);
  EXPECT_EQ(ChangeNode(TDMT_MND_DROP_XNODE, 6), TSDB_CODE_ACTION_IN_PROGRESS);
  ExpectPlan(1, 1);
}

TEST_F(XnodeCreateHandlerTest, ControlPendingMoveBlocksBothCandidates) {
  SeedPlan();
  SeedOwner(6);
  ASSERT_EQ(Append(appendOne), TSDB_CODE_ACTION_IN_PROGRESS);
  deletionFailProposal = deletionProposalCalls + 2;
  const char *move = moveJob;
  (void)PlanDecision(move, 6);
  ASSERT_EQ(sdbGetSize(node_.pSdb, SDB_TRANS), 1);
  EXPECT_EQ(PlanDecision(restartJob, 5), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(PlanDecision(move, 6), TSDB_CODE_MND_TRANS_CONFLICT);
  ExpectPlan(1, 1);
}

TEST_F(XnodeCreateHandlerTest, ControlDeletionWaitsForReleaseOfDirectOwner) {
  SeedDeletion(2);
  int32_t id = 1;
  auto *task = static_cast<SXnodeTaskObj *>(sdbAcquire(node_.pSdb, SDB_XNODE_TASK, &id));
  ASSERT_NE(task, nullptr);
  task->xnodeId = 5;
  sdbRelease(node_.pSdb, task);
  stub_.reset(mndTransCreate);
  deletionProposalCalls = 0;
  deletionFailProposal = 0;
  Stub sync;
  sync.set(mndSyncPropose, applyDeletionProposal);
  const char *proof = "ba0b2f33af5e64a0429a7b87d85c979a4e044364b2c0634b0caa3b804f52e42f";
  ASSERT_EQ(Finalize(proof), TSDB_CODE_MND_TRANS_CONFLICT);
  ASSERT_EQ(PlanDecision("release:-1:05b593bcebf9625a175fb8d3ec11c0d20b10c099a213d1966ac16bdedcc7f3af"), TSDB_CODE_ACTION_IN_PROGRESS);
  ASSERT_EQ(Finalize(proof), TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_EQ(sdbGetSize(node_.pSdb, SDB_XNODE_TASK), 0);
}

TEST_F(XnodeCreateHandlerTest, ControlDeletionKeepsIntentUntilEveryJobIsRemoved) {
  SeedDeletion(2);
  SeedControlJob(7);
  stub_.reset(mndTransCreate);
  deletionProposalCalls = 0;
  deletionFailProposal = 0;
  Stub sync;
  sync.set(mndSyncPropose, applyDeletionProposal);
  const char *proof = "ba0b2f33af5e64a0429a7b87d85c979a4e044364b2c0634b0caa3b804f52e42f";
  EXPECT_EQ(Finalize(proof), TSDB_CODE_MND_TRANS_CONFLICT);
  ASSERT_EQ(PlanDecision("release:41:715fbb07be597c615a5b50f6103406110cd3f1993e4a9e87897fed94f321a373"), TSDB_CODE_ACTION_IN_PROGRESS);
  ASSERT_EQ(Finalize(proof), TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_EQ(sdbGetSize(node_.pSdb, SDB_XNODE_TASK), 0);
}

TEST_F(XnodeCreateHandlerTest, DropAfterExitDoesNotWaitForRemovedReceiver) {
  SeedPlan();
  ASSERT_EQ(PlanDecision(publishDirect, 5), TSDB_CODE_ACTION_IN_PROGRESS);
  ASSERT_EQ(PlanDecision("report:-1:0ca5c442498ee64170e21179f1ed1747199e076f1e7ac44e045bd44212a4bfc3", 0, "completed"),
            TSDB_CODE_ACTION_IN_PROGRESS);
  ASSERT_EQ(ChangeNode(TDMT_MND_DROP_XNODE, 5), TSDB_CODE_ACTION_IN_PROGRESS);
  harness_.activeQueue = kXnodeCallWorker;
  harness_.proposedAction = "forget";
  harness_.proposedVersion = "2";
  SMDropXnodeTaskReq drop = {};
  drop.id = 1;
  ASSERT_EQ(ProcessControl(TDMT_MND_DROP_XNODE_TASK, &drop, tSerializeSMDropXnodeTaskReq), TSDB_CODE_SUCCESS);
  auto *task = static_cast<SXnodeTaskObj *>(sdbAcquire(node_.pSdb, SDB_XNODE_TASK, &drop.id));
  ASSERT_NE(task, nullptr);
  EXPECT_EQ(task->xnodeId, 0);
  EXPECT_STREQ(task->status, "deleting");
  EXPECT_EQ(task->executionVersion, 2);
  sdbRelease(node_.pSdb, task);
}

TEST_F(XnodeCreateHandlerTest, DropBeforeExitPreservesReceiver) {
  SeedPlan();
  ASSERT_EQ(PlanDecision(publishDirect, 5), TSDB_CODE_ACTION_IN_PROGRESS);
  harness_.activeQueue = kXnodeCallWorker;
  harness_.proposedAction = "delete";
  harness_.proposedVersion = "2";
  SMDropXnodeTaskReq drop = {};
  drop.id = 1;
  ASSERT_EQ(ProcessControl(TDMT_MND_DROP_XNODE_TASK, &drop, tSerializeSMDropXnodeTaskReq), TSDB_CODE_SUCCESS);
  auto *task = static_cast<SXnodeTaskObj *>(sdbAcquire(node_.pSdb, SDB_XNODE_TASK, &drop.id));
  ASSERT_NE(task, nullptr);
  EXPECT_EQ(task->xnodeId, 5);
  EXPECT_STREQ(task->status, "deleting");
  sdbRelease(node_.pSdb, task);
}

TEST_F(XnodeCreateHandlerTest, NoOpStopRechecksObservationWithinSameExecution) {
  SeedTask(XNODE_TASK_TYPE_NORMAL, "taos:///analytics", "control-task", 1, "stopped");
  harness_.advanceDuringProposal = true;
  harness_.proposedAction = "keep";
  SMStopXnodeTaskReq stop = {};
  stop.tid = 1;
  EXPECT_EQ(ProcessControl(TDMT_MND_STOP_XNODE_TASK, &stop, tSerializeSMStopXnodeTaskReq), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(harness_.transactions, 0);
}

TEST_F(XnodeCreateHandlerTest, ControlStopKeepsCommittedCompletion) {
  SeedTask(XNODE_TASK_TYPE_NORMAL, "taos:///analytics", "control-task", 1, "completed");
  harness_.proposedVersion = "1";
  harness_.proposedAction = "keep";
  stub_.reset(mndTransCreate);
  deletionProposalCalls = 0;
  deletionFailProposal = 0;
  Stub sync;
  sync.set(mndSyncPropose, applyDeletionProposal);
  SMStopXnodeTaskReq stop = {};
  stop.tid = 1;
  ASSERT_EQ(ProcessControl(TDMT_MND_STOP_XNODE_TASK, &stop, tSerializeSMStopXnodeTaskReq), TSDB_CODE_SUCCESS);
  auto *task = static_cast<SXnodeTaskObj *>(sdbAcquire(node_.pSdb, SDB_XNODE_TASK, &stop.tid));
  ASSERT_NE(task, nullptr);
  EXPECT_EQ(task->executionVersion, 1);
  EXPECT_EQ(task->desiredState, XNODE_TASK_DESIRED_STATE_STOPPED);
  EXPECT_STREQ(task->status, "completed");
  sdbRelease(node_.pSdb, task);
}

TEST_F(XnodeCreateHandlerTest, ControlTickPreservesExecutionAndRejectsStaleReports) {
  SeedPlan();
  ASSERT_EQ(PlanDecision(publishDirect, 5),
            TSDB_CODE_ACTION_IN_PROGRESS);
  const char *tick = "report:-1:c7e5dd389a498a22eb1c28af586c4b50b1c513096d44788bf06088fe4aa7e729";
  ASSERT_EQ(PlanDecision(tick, 0, "tick"), TSDB_CODE_ACTION_IN_PROGRESS);
  int32_t id = 1;
  auto *task = static_cast<SXnodeTaskObj *>(sdbAcquire(node_.pSdb, SDB_XNODE_TASK, &id));
  ASSERT_NE(task, nullptr);
  EXPECT_STREQ(task->status, "tick");
  EXPECT_EQ(task->desiredState, XNODE_TASK_DESIRED_STATE_RUNNING);
  EXPECT_EQ(task->executionVersion, 1);
  EXPECT_EQ(task->xnodeId, 5);
  sdbRelease(node_.pSdb, task);
  ASSERT_EQ(PlanDecision("report:-1:832c05e0d1e21dbbe2c7be1ce865e08bddecf87ba116f27b13fad8d4cfcd6c84", 0, "running"),
            TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_EQ(PlanDecision(tick, 0, "tick"), TSDB_CODE_MND_TRANS_CONFLICT);
}

TEST_F(XnodeCreateHandlerTest, ControlTaskReportsCompareTheObservedRevision) {
  SeedPlan();
  ASSERT_EQ(PlanDecision(publishDirect, 5),
            TSDB_CODE_ACTION_IN_PROGRESS);
  const char *queued = "report:-1:f7c29ad5e396427fb8f3ac7a80a8cda38ad71eb7138f534db52c133c17e7bd9a";
  EXPECT_EQ(PlanDecision(queued, 0, "queued", "wrong"), TSDB_CODE_MND_TRANS_CONFLICT);
  ASSERT_EQ(PlanDecision(queued, 0, "queued", "not online"), TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_EQ(PlanDecision("report:-1:41535c4de17fcfdb76ea41fe4c3df484a7fba2d071a9d0241657b359c71ac810", 0, "running"),
            TSDB_CODE_MND_TRANS_CONFLICT);
  ASSERT_EQ(PlanDecision("report:-1:832c05e0d1e21dbbe2c7be1ce865e08bddecf87ba116f27b13fad8d4cfcd6c84", 0, "running"),
            TSDB_CODE_ACTION_IN_PROGRESS);
  int32_t id = 1;
  auto *task = static_cast<SXnodeTaskObj *>(sdbAcquire(node_.pSdb, SDB_XNODE_TASK, &id));
  ASSERT_NE(task, nullptr);
  EXPECT_EQ(task->xnodeId, 5);
  EXPECT_STREQ(task->status, "running");
  EXPECT_TRUE(task->reason == nullptr || task->reason[0] == 0);
  EXPECT_EQ(task->desiredState, XNODE_TASK_DESIRED_STATE_RUNNING);
  sdbRelease(node_.pSdb, task);
  ExpectPlan(0, 0);
}

TEST_F(XnodeCreateHandlerTest, ControlJobReportsCannotOverwriteNewerObservations) {
  SeedPlan();
  int32_t id = 1;
  auto *task = static_cast<SXnodeTaskObj *>(sdbAcquire(node_.pSdb, SDB_XNODE_TASK, &id));
  ASSERT_NE(task, nullptr);
  task->planSize = 1;
  sdbRelease(node_.pSdb, task);
  SeedControlJob(7);
  const char *queued = "report:41:9f92a523417f6c7abc452f96c6056fa30a5e45ccf242cff4236c4fe01a854c1f";
  ASSERT_EQ(PlanDecision(queued, 0, "queued", "not online"), TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_EQ(PlanDecision("report:41:86fcc8c57ce51076782c329d9cb4d4501c4e4a45bf170eef2879f2e4621d95ff", 0, "running"),
            TSDB_CODE_MND_TRANS_CONFLICT);
  ASSERT_EQ(PlanDecision("report:41:e1b78d03776edcf5b159071751bb893a4db6a164a89ea799632a985ddd65bb16", 0, "running"),
            TSDB_CODE_ACTION_IN_PROGRESS);
  id = 41;
  auto *job = static_cast<SXnodeJobObj *>(sdbAcquire(node_.pSdb, SDB_XNODE_JOB, &id));
  ASSERT_NE(job, nullptr);
  EXPECT_EQ(job->executionVersion, 7);
  EXPECT_EQ(job->xnodeId, 5);
  EXPECT_STREQ(job->status, "running");
  EXPECT_TRUE(job->reason == nullptr || job->reason[0] == 0);
  EXPECT_EQ(job->desiredState, XNODE_TASK_DESIRED_STATE_RUNNING);
  sdbRelease(node_.pSdb, job);
  ExpectPlan(1, 1);
}

TEST_F(XnodeCreateHandlerTest, FailedMemberCommitsOnlyOneParentStop) {
  SeedPlan();
  int32_t id = 1;
  auto *task = static_cast<SXnodeTaskObj *>(sdbAcquire(node_.pSdb, SDB_XNODE_TASK, &id));
  ASSERT_NE(task, nullptr);
  task->planSize = 1;
  sdbRelease(node_.pSdb, task);
  SeedControlJob(7);
  const char *report = "report:41:c6d2c0e8b12ccc364b8d95c2ba2cca0ce04873e9b4a620ac4f3cc3d73de76a01";
  EXPECT_EQ(PlanDecision(report, 0, "failed", "not online"), TSDB_CODE_MND_TRANS_CONFLICT);
  const char *fail = "fail:41:b9b054df915864a6df1b5f99ee97af8f26f7bd08d49b8ff7d2357755b102c52f";
  const char *reason = "job 41: invalid";
  EXPECT_EQ(PlanDecision(fail, 0, "failing", "wrong"), TSDB_CODE_MND_TRANS_CONFLICT);
  ASSERT_EQ(PlanDecision(fail, 0, "failing", reason), TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_EQ(PlanDecision(fail, 0, "failing", reason), TSDB_CODE_MND_TRANS_CONFLICT);
  ExpectShow(TSDB_MGMT_TABLE_XNODE_TASKS, "failing", "stopped", reason, true);
  ExpectShow(TSDB_MGMT_TABLE_XNODE_TASKS, "stopping", "stopped", reason);
  const char *finish = "report:-1:6048e0b99afb8700babe8c1516c4681ad6f789c29276253dbc3f6968935f3348";
  EXPECT_EQ(PlanDecision(finish, 0, "failed", "wrong"), TSDB_CODE_MND_TRANS_CONFLICT);
  ASSERT_EQ(PlanDecision(finish, 0, "failed", reason), TSDB_CODE_ACTION_IN_PROGRESS);
  ExpectShow(TSDB_MGMT_TABLE_XNODE_TASKS, "failed", "stopped", reason);
}

TEST_F(XnodeCreateHandlerTest, DirectFailureRetainsOwnerAndStopsOnce) {
  SeedPlan();
  ASSERT_EQ(PlanDecision(publishDirect, 5),
            TSDB_CODE_ACTION_IN_PROGRESS);
  const char *fail = "fail:-1:44737a6a8eed91e1e9927c52001bddf05afe0c899cefd11384e156203d826d7e";
  const char *reason = "job -1: invalid";
  ASSERT_EQ(PlanDecision(fail, 0, "failing", reason), TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_EQ(PlanDecision(fail, 0, "failing", reason), TSDB_CODE_MND_TRANS_CONFLICT);
  const char *finish = "report:-1:07928b49009efe6e17d310d097c3f73cad4ae04fc4c0a87d5412f09ea5a6275d";
  ASSERT_EQ(PlanDecision(finish, 0, "failed", reason), TSDB_CODE_ACTION_IN_PROGRESS);
  ExpectShow(TSDB_MGMT_TABLE_XNODE_TASKS, "failed", "stopped", reason);
}

TEST_F(XnodeCreateHandlerTest, JobIdAllocationDoesNotScanTheJobTable) {
  SeedOwner(5);
  SeedTask(XNODE_TASK_TYPE_REPLICA, "analytics");
  Stub scan;
  scan.set(sdbGetMaxId, countXnodeJobIdScans);
  EXPECT_EQ(CreateJob(), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(harness_.transactions, 1);
  EXPECT_EQ(harness_.jobIdScans, 0);
}

TEST_F(XnodeCreateHandlerTest, QueuedBatchDropCannotRemoveAMovedJob) {
  SeedTask(XNODE_TASK_TYPE_REPLICA, "analytics");
  SXnodeJobObj job = {};
  job.id = 41;
  job.taskId = 1;
  job.xnodeId = 5;
  job.executionVersion = 7;
  job.desiredState = XNODE_TASK_DESIRED_STATE_RUNNING;
  SSdbRaw *raw = mndXnodeJobActionEncode(&job);
  ASSERT_NE(raw, nullptr);
  ASSERT_EQ(sdbSetRawStatus(raw, SDB_STATUS_READY), TSDB_CODE_SUCCESS);
  ASSERT_EQ(sdbWrite(node_.pSdb, raw), TSDB_CODE_SUCCESS);

  SValueNode where = {};
  where.node.type = QUERY_NODE_VALUE;
  where.node.resType.type = TSDB_DATA_TYPE_BOOL;
  where.node.resType.bytes = 1;
  where.literal = (char *)"true";
  char *ast = nullptr;
  ASSERT_EQ(nodesNodeToString(reinterpret_cast<SNode *>(&where), false, &ast, nullptr), TSDB_CODE_SUCCESS);
  SMDropXnodeJobReq drop = {};
  drop.ast = xCreateCowStr(strlen(ast), ast, false);
  Stub barrier;
  barrier.set(sdbTraverse, moveJobAtBarrier);
  EXPECT_EQ(ProcessControl(TDMT_MND_DROP_XNODE_JOB, &drop, tSerializeSMDropXnodeJobReq), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(harness_.transactions, 0);
  auto *moved = static_cast<SXnodeJobObj *>(sdbAcquire(node_.pSdb, SDB_XNODE_JOB, &job.id));
  ASSERT_NE(moved, nullptr);
  EXPECT_EQ(moved->executionVersion, 8);
  sdbRelease(node_.pSdb, moved);
  tFreeSMDropXnodeJobReq(&drop);
  taosMemoryFree(ast);
}

TEST_F(XnodeCreateHandlerTest, JobIdSkipsAnotherTasksUnappliedCommitAfterTakeover) {
  SeedOwner(5);
  SeedTask(XNODE_TASK_TYPE_REPLICA, "analytics");
  stub_.reset(mndTransCreate);
  Stub prepare;
  prepare.set(mndTransPrepare, captureJobProposal);
  bool previous = mndWriteContextEnter();
  STrans *trans = mndTransCreate(&node_, TRN_POLICY_ROLLBACK, TRN_CONFLICT_NOTHING, nullptr, "create-xnode-job");
  mndWriteContextLeave(previous);
  ASSERT_NE(trans, nullptr);
  SXnodeJobObj pending = {};
  pending.id = 71;
  pending.taskId = 2;
  pending.desiredState = XNODE_TASK_DESIRED_STATE_RUNNING;
  SSdbRaw *job = mndXnodeJobActionEncode(&pending);
  ASSERT_NE(job, nullptr);
  ASSERT_EQ(sdbSetRawStatus(job, SDB_STATUS_READY), TSDB_CODE_SUCCESS);
  ASSERT_EQ(mndTransAppendCommitlog(trans, job), TSDB_CODE_SUCCESS);
  SSdbRaw *raw = mndTransEncode(trans);
  mndTransDrop(trans);
  ASSERT_NE(raw, nullptr);
  ASSERT_EQ(sdbSetRawStatus(raw, SDB_STATUS_READY), TSDB_CODE_SUCCESS);
  ASSERT_EQ(sdbWrite(node_.pSdb, raw), TSDB_CODE_SUCCESS);
  ASSERT_EQ(sdbGetSize(node_.pSdb, SDB_XNODE_JOB), 0);
  ASSERT_EQ(CreateJob(), TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_EQ(harness_.proposedJobIds, std::vector<int32_t>({72}));
}

TEST_F(XnodeCreateHandlerTest, JobCountRestoredFromSnapshotAndNotFromHighestId) {
  SeedTask(XNODE_TASK_TYPE_REPLICA, "analytics");
  struct RestoreKeyStatus {
    int32_t previous = tsEncryptKeysStatus;
    ~RestoreKeyStatus() { tsEncryptKeysStatus = previous; }
  } restoreKeyStatus;
  tsEncryptKeysStatus = TSDB_ENCRYPT_KEY_STAT_NOT_EXIST;
  SXnodeJobObj job = {};
  job.taskId = 1;
  job.desiredState = XNODE_TASK_DESIRED_STATE_STOPPED;
  for (int32_t id : {11, 33}) {
    job.id = id;
    auto *raw = mndXnodeJobActionEncode(&job);
    ASSERT_NE(raw, nullptr);
    ASSERT_EQ(sdbSetRawStatus(raw, SDB_STATUS_READY), TSDB_CODE_SUCCESS);
    ASSERT_EQ(sdbWrite(node_.pSdb, raw), TSDB_CODE_SUCCESS);
  }
  sdbSetApplyInfo(node_.pSdb, 1, 1, 0);
  ASSERT_EQ(sdbWriteFile(node_.pSdb, 0), TSDB_CODE_SUCCESS);
  for (int32_t reload = 0; reload < 2; ++reload) {
    ASSERT_EQ(sdbReadFile(node_.pSdb), TSDB_CODE_SUCCESS);
    auto *task = static_cast<SXnodeTaskObj *>(sdbAcquire(node_.pSdb, SDB_XNODE_TASK, &job.taskId));
    ASSERT_NE(task, nullptr);
    EXPECT_EQ(task->jobCount, 2);
    sdbRelease(node_.pSdb, task);
  }
}

TEST_F(XnodeCreateHandlerTest, NodeIdKeepsEmptySnapshotHighWaterAndNeverWraps) {
  SeedController();
  harness_.activeQueue = kXnodeCallWorker;
  SeedOwner(INT32_MAX);
  SXnodeObj node = {};
  node.id = INT32_MAX;
  auto *raw = mndXnodeActionEncode(&node);
  ASSERT_NE(raw, nullptr);
  ASSERT_EQ(sdbSetRawStatus(raw, SDB_STATUS_DROPPED), TSDB_CODE_SUCCESS);
  ASSERT_EQ(sdbWrite(node_.pSdb, raw), TSDB_CODE_SUCCESS);
  struct RestoreKeyStatus {
    int32_t previous = tsEncryptKeysStatus;
    ~RestoreKeyStatus() { tsEncryptKeysStatus = previous; }
  } restoreKeyStatus;
  tsEncryptKeysStatus = TSDB_ENCRYPT_KEY_STAT_NOT_EXIST;
  sdbSetApplyInfo(node_.pSdb, 1, 1, 0);
  ASSERT_EQ(sdbWriteFile(node_.pSdb, 0), TSDB_CODE_SUCCESS);
  ASSERT_EQ(sdbReadFile(node_.pSdb), TSDB_CODE_SUCCESS);
  ASSERT_EQ(sdbGetSize(node_.pSdb, SDB_XNODE), 0);
  ASSERT_EQ(node_.pSdb->maxId[SDB_XNODE], INT32_MAX);
  SMCreateXnodeReq create = {};
  create.url = (char *)"localhost:6055";
  create.urlLen = strlen(create.url) + 1;
  EXPECT_EQ(ProcessControl(TDMT_MND_CREATE_XNODE, &create, tSerializeSMCreateXnodeReq), TSDB_CODE_OUT_OF_RANGE);
  EXPECT_EQ(harness_.transactions, 0);
}

TEST_F(XnodeCreateHandlerTest, JobIdKeepsEmptySnapshotHighWaterAndNeverWraps) {
  SeedOwner(5);
  SeedTask(XNODE_TASK_TYPE_REPLICA, "analytics");
  // Plaintext SDB fixture, as in sdbTest.cpp. No server loads keys in this test.
  struct RestoreKeyStatus {
    int32_t previous = tsEncryptKeysStatus;
    ~RestoreKeyStatus() { tsEncryptKeysStatus = previous; }
  } restoreKeyStatus;
  tsEncryptKeysStatus = TSDB_ENCRYPT_KEY_STAT_NOT_EXIST;
  stub_.reset(mndTransCreate);
  Stub prepare;
  prepare.set(mndTransPrepare, captureJobProposal);
  node_.pSdb->maxId[SDB_XNODE_JOB] = INT32_MAX - 1;
  sdbSetApplyInfo(node_.pSdb, 1, 1, 0);
  ASSERT_EQ(sdbWriteFile(node_.pSdb, 0), TSDB_CODE_SUCCESS);
  ASSERT_EQ(sdbReadFile(node_.pSdb), TSDB_CODE_SUCCESS);
  ASSERT_EQ(sdbGetSize(node_.pSdb, SDB_XNODE_JOB), 0);
  ASSERT_EQ(CreateJob(), TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_EQ(CreateJob(), TSDB_CODE_OUT_OF_RANGE);
  EXPECT_EQ(harness_.proposedJobIds, std::vector<int32_t>({INT32_MAX}));
}

TEST_F(XnodeCreateHandlerTest, JobIdAdvancesOnReplayedRowsEvenAfterTheirRemoval) {
  SeedOwner(5);
  SeedTask(XNODE_TASK_TYPE_REPLICA, "analytics");
  stub_.reset(mndTransCreate);
  Stub prepare;
  prepare.set(mndTransPrepare, captureJobProposal);
  SXnodeJobObj job = {};
  job.taskId = 2;
  job.id = 105;
  job.desiredState = XNODE_TASK_DESIRED_STATE_STOPPED;
  for (auto status : {SDB_STATUS_READY, SDB_STATUS_DROPPED}) {
    SSdbRaw *raw = mndXnodeJobActionEncode(&job);
    ASSERT_NE(raw, nullptr);
    ASSERT_EQ(sdbSetRawStatus(raw, status), TSDB_CODE_SUCCESS);
    ASSERT_EQ(sdbWrite(node_.pSdb, raw), TSDB_CODE_SUCCESS);
  }
  ASSERT_EQ(sdbGetSize(node_.pSdb, SDB_XNODE_JOB), 0);
  ASSERT_EQ(CreateJob(), TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_EQ(harness_.proposedJobIds, std::vector<int32_t>({106}));
}

TEST_F(XnodeCreateHandlerTest, JobIdNeverReusedAfterNaturalDropAndSnapshotReload) {
  SeedOwner(5);
  SeedTask(XNODE_TASK_TYPE_REPLICA, "analytics");

  // Exercise the normal SDB lifecycle rather than only setting maxId by hand:
  // a committed Job is inserted, then logically dropped, leaving no Job row.
  SXnodeJobObj job = {};
  job.id = 105;
  job.taskId = 1;
  job.desiredState = XNODE_TASK_DESIRED_STATE_STOPPED;
  auto *ready = mndXnodeJobActionEncode(&job);
  ASSERT_NE(ready, nullptr);
  ASSERT_EQ(sdbSetRawStatus(ready, SDB_STATUS_READY), TSDB_CODE_SUCCESS);
  ASSERT_EQ(sdbWrite(node_.pSdb, ready), TSDB_CODE_SUCCESS);
  EXPECT_EQ(sdbGetSize(node_.pSdb, SDB_XNODE_JOB), 1);

  auto *dropped = mndXnodeJobActionEncode(&job);
  ASSERT_NE(dropped, nullptr);
  ASSERT_EQ(sdbSetRawStatus(dropped, SDB_STATUS_DROPPED), TSDB_CODE_SUCCESS);
  ASSERT_EQ(sdbWrite(node_.pSdb, dropped), TSDB_CODE_SUCCESS);
  EXPECT_EQ(sdbGetSize(node_.pSdb, SDB_XNODE_JOB), 0);
  EXPECT_EQ(sdbGetMaxId(node_.pSdb, SDB_XNODE_JOB), 106);

  // Keep the fixture plaintext and force a real snapshot write/read cycle.
  struct RestoreKeyStatus {
    int32_t previous = tsEncryptKeysStatus;
    ~RestoreKeyStatus() { tsEncryptKeysStatus = previous; }
  } restoreKeyStatus;
  tsEncryptKeysStatus = TSDB_ENCRYPT_KEY_STAT_NOT_EXIST;
  sdbSetApplyInfo(node_.pSdb, 1, 1, 0);
  ASSERT_EQ(sdbWriteFile(node_.pSdb, 0), TSDB_CODE_SUCCESS);
  // Simulate the process-local allocator being reset before startup reads the
  // persisted snapshot. The load hook must restore it from SDB's max-id
  // header, not from the surviving Job hash (which is empty).
  atomic_store_32(&node_.xnodeJobHighWater, 0);
  ASSERT_EQ(sdbReadFile(node_.pSdb), TSDB_CODE_SUCCESS);
  EXPECT_EQ(node_.xnodeJobHighWater, 105);
  EXPECT_EQ(sdbGetSize(node_.pSdb, SDB_XNODE_JOB), 0);
  EXPECT_EQ(sdbGetMaxId(node_.pSdb, SDB_XNODE_JOB), 106);

  // A new allocation after restart must advance the persisted high-water mark,
  // even though the old Job itself is no longer present.
  stub_.reset(mndTransCreate);
  Stub prepare;
  prepare.set(mndTransPrepare, captureJobProposal);
  ASSERT_EQ(CreateJob(), TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_EQ(harness_.proposedJobIds, std::vector<int32_t>({106}));
}

TEST_F(XnodeCreateHandlerTest, LegacyReplicaStartChecksOffWriteThreadAndCommitsOnWriteThread) {
  SeedTask(XNODE_TASK_TYPE_REPLICA, "analytics");
  SMStartXnodeTaskReq start = {};
  start.tid = 1;
  EXPECT_EQ(ProcessControl(TDMT_MND_START_XNODE_TASK, &start, tSerializeSMStartXnodeTaskReq),
            TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(harness_.tokenCreates, 1);
  EXPECT_EQ(harness_.tokenQueue, WRITE_QUEUE);
  EXPECT_EQ(harness_.writes, 2);
  EXPECT_EQ(harness_.writesAtHttp, 1);
  EXPECT_EQ(harness_.taskChecks, 1);
  EXPECT_NE(harness_.taskCheckQueue, WRITE_QUEUE);
  EXPECT_EQ(harness_.transactions, 1);
  EXPECT_EQ(harness_.transactionQueue, WRITE_QUEUE);
}

TEST_F(XnodeCreateHandlerTest, LegacyReplicaStartStopsBeforeCommitOnCheckFailure) {
  SeedTask(XNODE_TASK_TYPE_REPLICA, "analytics");
  harness_.taskCheckError = TSDB_CODE_MND_XNODE_URL_RESP_TIMEOUT;
  SMStartXnodeTaskReq start = {};
  start.tid = 1;
  EXPECT_EQ(ProcessControl(TDMT_MND_START_XNODE_TASK, &start, tSerializeSMStartXnodeTaskReq), harness_.taskCheckError);
  EXPECT_EQ(harness_.writes, 1);
  EXPECT_EQ(harness_.taskChecks, 1);
  EXPECT_EQ(harness_.transactions, 0);
}

TEST_F(XnodeCreateHandlerTest, StartAndStopDoNotNotifyXnodedAfterFailedWrite) {
  SeedTask(XNODE_TASK_TYPE_NORMAL, "taos:///analytics");
  SMStartXnodeTaskReq task = {};
  task.tid = 1;
  EXPECT_EQ(ProcessControl(TDMT_MND_START_XNODE_TASK, &task, tSerializeSMStartXnodeTaskReq),
            TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(harness_.transactionQueue, WRITE_QUEUE);
  EXPECT_EQ(ProcessControl(TDMT_MND_STOP_XNODE_TASK, &task, tSerializeSMStopXnodeTaskReq),
            TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(harness_.transactionQueue, WRITE_QUEUE);
  EXPECT_EQ(harness_.writes, 2);
  EXPECT_EQ(harness_.transactions, 2);
  EXPECT_EQ(harness_.taskChecks, 0);
}

TEST_F(XnodeCreateHandlerTest, NormalDropDoesNotNotifyOrRemoveBeforeCommit) {
  SeedTask(XNODE_TASK_TYPE_NORMAL, "taos:///analytics");
  SMDropXnodeTaskReq drop = {};
  drop.id = 1;
  EXPECT_EQ(ProcessControl(TDMT_MND_DROP_XNODE_TASK, &drop, tSerializeSMDropXnodeTaskReq), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(harness_.proposals, 1);
  EXPECT_EQ(harness_.taskChecks, 0);
  EXPECT_EQ(sdbGetSize(node_.pSdb, SDB_XNODE_TASK), 1);
  EXPECT_EQ(harness_.transactions, 1);
  EXPECT_EQ(harness_.transactionQueue, WRITE_QUEUE);
}

TEST_F(XnodeCreateHandlerTest, NormalDropCommitsNewVersionBeforeLostNotification) {
  SeedTask(XNODE_TASK_TYPE_NORMAL, "taos:///analytics");
  StartNotifier();
  stub_.reset(mndTransCreate);
  deletionProposalCalls = 0;
  deletionFailProposal = 0;
  Stub sync;
  sync.set(mndSyncPropose, applyDeletionProposal);
  SMStartXnodeTaskReq start = {};
  start.tid = 1;
  ASSERT_EQ(ProcessControl(TDMT_MND_START_XNODE_TASK, &start, tSerializeSMStartXnodeTaskReq), TSDB_CODE_SUCCESS);
  ASSERT_TRUE(WaitForControlChanges(1));
  harness_.proposedVersion = "2";
  harness_.taskCheckError = TSDB_CODE_MND_XNODE_URL_RESP_TIMEOUT;
  SMDropXnodeTaskReq drop = {};
  drop.id = 1;
  EXPECT_EQ(ProcessControl(TDMT_MND_DROP_XNODE_TASK, &drop, tSerializeSMDropXnodeTaskReq), TSDB_CODE_SUCCESS);
  EXPECT_EQ(harness_.proposals, 2);
  EXPECT_EQ(harness_.taskChecks, 0);
  EXPECT_EQ(harness_.writesAtHttp, -1);
  EXPECT_TRUE(WaitForControlChanges(2));
  EXPECT_EQ(harness_.controlChanges.load(), 2);
  auto *task = static_cast<SXnodeTaskObj *>(sdbAcquire(node_.pSdb, SDB_XNODE_TASK, &drop.id));
  ASSERT_NE(task, nullptr);
  EXPECT_EQ(task->executionVersion, 2);
  EXPECT_EQ(task->desiredState, XNODE_TASK_DESIRED_STATE_STOPPED);
  EXPECT_STREQ(task->status, "deleting");
  sdbRelease(node_.pSdb, task);
}

TEST_F(XnodeCreateHandlerTest, ControlLegacyDropReleasesOnlyDeletingJobs) {
  SeedDeletion(0);
  SeedControlJob(0);
  stub_.reset(mndTransCreate);
  deletionProposalCalls = 0;
  deletionFailProposal = 0;
  Stub sync;
  sync.set(mndSyncPropose, applyDeletionProposal);
  const char *proof = "b460113b173325e42bcec32ea63eed669a62079f751dc26b7bc3af81cdf4fa17";
  EXPECT_EQ(Finalize(proof), TSDB_CODE_MND_TRANS_CONFLICT);
  ASSERT_EQ(PlanDecision("release:41:0bf680d2597b12e2d2809c435dab9433a87a6cb3ed262b362ca23927bc86bc72"),
            TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_EQ(sdbGetSize(node_.pSdb, SDB_XNODE_JOB), 0);
  ASSERT_EQ(Finalize(proof), TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_EQ(sdbGetSize(node_.pSdb, SDB_XNODE_TASK), 0);
}

TEST_F(XnodeCreateHandlerTest, LegacyCleanupStillRequiresCurrentController) {
  SeedDeletion(0);
  EXPECT_EQ(Finalize(nullptr), TSDB_CODE_MND_XNODE_INVALID_MSG);
  EXPECT_EQ(harness_.transactions, 0);
  EXPECT_EQ(Finalize("b460113b173325e42bcec32ea63eed669a62079f751dc26b7bc3af81cdf4fa17"),
            TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(harness_.transactions, 1);
}

TEST_F(XnodeCreateHandlerTest, CleanupBoundToDecisionAndSession) {
  SeedDeletion(2);
  const char *proof = "ba0b2f33af5e64a0429a7b87d85c979a4e044364b2c0634b0caa3b804f52e42f";
  EXPECT_EQ(Finalize(nullptr), TSDB_CODE_MND_XNODE_INVALID_MSG);
  EXPECT_EQ(Finalize("74d2ff0750d244b09882efd9610208d1b6d09ad87a34f5be7da4e97f7ad424d8"),
            TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(Finalize(proof, "unexpected"), TSDB_CODE_MND_XNODE_INVALID_MSG);
  harness_.currentLaunch = false;
  EXPECT_EQ(Finalize(proof), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(harness_.transactions, 0);
  harness_.currentLaunch = true;
  EXPECT_EQ(Finalize(proof), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(harness_.transactions, 1);
}

TEST_F(XnodeCreateHandlerTest, CleanupWaitsForLogicalRemovalOfAllJobs) {
  SeedDeletion(2);
  const char *proof = "ba0b2f33af5e64a0429a7b87d85c979a4e044364b2c0634b0caa3b804f52e42f";
  SXnodeJobObj job = {};
  job.id = 41;
  job.taskId = 1;
  job.desiredState = XNODE_TASK_DESIRED_STATE_STOPPED;
  auto *raw = mndXnodeJobActionEncode(&job);
  ASSERT_NE(raw, nullptr);
  ASSERT_EQ(sdbSetRawStatus(raw, SDB_STATUS_READY), TSDB_CODE_SUCCESS);
  ASSERT_EQ(sdbWrite(node_.pSdb, raw), TSDB_CODE_SUCCESS);
  auto *held = sdbAcquire(node_.pSdb, SDB_XNODE_JOB, &job.id);
  ASSERT_NE(held, nullptr);
  EXPECT_EQ(Finalize(proof), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(harness_.transactions, 0);
  raw = mndXnodeJobActionEncode(&job);
  ASSERT_NE(raw, nullptr);
  ASSERT_EQ(sdbSetRawStatus(raw, SDB_STATUS_DROPPED), TSDB_CODE_SUCCESS);
  ASSERT_EQ(sdbWrite(node_.pSdb, raw), TSDB_CODE_SUCCESS);
  EXPECT_EQ(Finalize(proof), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(harness_.transactions, 1);
  sdbRelease(node_.pSdb, held);
}

static void replaceControllerDuringCheck(SSdb *, ESdbType type, sdbTraverseFp, void *, void *, void *) {
  if (type == SDB_TRANS) activeXnodeCreateHarness->currentLaunch = false;
}

TEST_F(XnodeCreateHandlerTest, DropRechecksSessionAfterThePendingBarrier) {
  SeedTask(XNODE_TASK_TYPE_NORMAL, "taos:///analytics");
  Stub pending;
  pending.set(sdbTraverse, replaceControllerDuringCheck);
  SMDropXnodeTaskReq drop = {};
  drop.id = 1;
  EXPECT_EQ(ProcessControl(TDMT_MND_DROP_XNODE_TASK, &drop, tSerializeSMDropXnodeTaskReq), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(harness_.transactions, 0);
}

TEST_F(XnodeCreateHandlerTest, RepeatedDropDoesNotSupersedeAnActiveCleanup) {
  SeedTask(XNODE_TASK_TYPE_NORMAL, "taos:///analytics", "control-task", 1, "deleting");
  StartNotifier();
  harness_.proposedVersion = "1";
  harness_.proposedAction = "keep";
  SMDropXnodeTaskReq drop = {};
  drop.id = 1;
  EXPECT_EQ(ProcessControl(TDMT_MND_DROP_XNODE_TASK, &drop, tSerializeSMDropXnodeTaskReq), TSDB_CODE_SUCCESS);
  EXPECT_EQ(harness_.transactions, 0);
  EXPECT_EQ(harness_.taskChecks, 0);
  EXPECT_EQ(harness_.controlChanges.load(), 0);
}

TEST_F(XnodeCreateHandlerTest, DropRejectsReplacedControllerBeforeAnySideEffect) {
  SeedTask(XNODE_TASK_TYPE_REPLICA, "taos:///analytics");
  harness_.currentLaunch = false;
  SMDropXnodeTaskReq drop = {};
  drop.id = 1;
  EXPECT_EQ(ProcessControl(TDMT_MND_DROP_XNODE_TASK, &drop, tSerializeSMDropXnodeTaskReq), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(harness_.proposals, 1);
  EXPECT_EQ(harness_.taskChecks, 0);
  EXPECT_EQ(harness_.transactions, 0);
}

TEST_F(XnodeCreateHandlerTest, RdbDropPersistsDeletingBeforeNotifyingXnoded) {
  SeedTask(XNODE_TASK_TYPE_NORMAL, "mysql://localhost/database");
  SMDropXnodeTaskReq drop = {};
  drop.id = 1;
  EXPECT_EQ(ProcessControl(TDMT_MND_DROP_XNODE_TASK, &drop, tSerializeSMDropXnodeTaskReq), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(harness_.taskChecks, 0);
  EXPECT_EQ(harness_.transactions, 1);
  EXPECT_EQ(harness_.transactionQueue, WRITE_QUEUE);
}

TEST_F(XnodeCreateHandlerTest, DrainCompletesHttpBeforeDelegatingMetadataWrite) {
  SXnodeObj node = {};
  node.id = 1;
  node.url = (char *)"localhost:6055";
  node.urlLen = strlen(node.url) + 1;
  SSdbRaw *raw = mndXnodeActionEncode(&node);
  ASSERT_NE(raw, nullptr);
  ASSERT_EQ(sdbSetRawStatus(raw, SDB_STATUS_READY), TSDB_CODE_SUCCESS);
  ASSERT_EQ(sdbWrite(node_.pSdb, raw), TSDB_CODE_SUCCESS);
  harness_.transactionError = TSDB_CODE_MND_TRANS_CONFLICT;
  SMDrainXnodeReq drain = {};
  drain.xnodeId = node.id;
  EXPECT_EQ(ProcessControl(TDMT_MND_DRAIN_XNODE, &drain, tSerializeSMDrainXnodeReq), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(harness_.writesAtHttp, 0);
  EXPECT_NE(harness_.taskCheckQueue, WRITE_QUEUE);
  EXPECT_EQ(harness_.transactions, 1);
  EXPECT_EQ(harness_.transactionQueue, WRITE_QUEUE);
}

TEST_F(XnodeCreateHandlerTest, AgentCreateRequiresSuccessfulWriteBeforeHttp) {
  harness_.transactionError = TSDB_CODE_MND_TRANS_CONFLICT;
  SMCreateXnodeAgentReq agent = {};
  agent.name = xCreateCowStr(5, (char *)"agent", false);
  EXPECT_EQ(ProcessControl(TDMT_MND_CREATE_XNODE_AGENT, &agent, tSerializeSMCreateXnodeAgentReq),
            TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(harness_.writesAtHttp, -1);
  EXPECT_EQ(harness_.transactions, 1);
  EXPECT_EQ(harness_.transactionQueue, WRITE_QUEUE);
  tFreeSMCreateXnodeAgentReq(&agent);
}

TEST_F(XnodeCreateHandlerTest, FailedNotificationsIdentifyAgentsAndRebalancedJob) {
  SeedTask(XNODE_TASK_TYPE_NORMAL, "taos:///analytics");
  SXnodeJobObj job = {};
  job.id = 19;
  job.taskId = 1;
  job.xnodeId = 9;
  SSdbRaw *raw = mndXnodeJobActionEncode(&job);
  ASSERT_NE(raw, nullptr);
  ASSERT_EQ(sdbSetRawStatus(raw, SDB_STATUS_READY), TSDB_CODE_SUCCESS);
  ASSERT_EQ(sdbWrite(node_.pSdb, raw), TSDB_CODE_SUCCESS);
  auto messages = captureXnodedFailures([&] {
    for (int32_t id : {7, 8}) {
      SXnodeAgentObj agent = {};
      agent.id = id;
      SSdbRaw *agentRaw = mndXnodeAgentActionEncode(&agent);
      ASSERT_NE(agentRaw, nullptr);
      ASSERT_EQ(sdbSetRawStatus(agentRaw, SDB_STATUS_READY), TSDB_CODE_SUCCESS);
      ASSERT_EQ(sdbWrite(node_.pSdb, agentRaw), TSDB_CODE_SUCCESS);
      SMDropXnodeAgentReq drop = {};
      drop.id = id;
      EXPECT_EQ(ProcessControl(TDMT_MND_DROP_XNODE_AGENT, &drop, tSerializeSMDropXnodeAgentReq),
                TSDB_CODE_MND_TRANS_CONFLICT);
    }
    SMRebalanceXnodeJobReq rebalance = {};
    rebalance.jid = job.id;
    rebalance.xnodeId = 17;
    EXPECT_EQ(ProcessControl(TDMT_MND_REBALANCE_XNODE_JOB, &rebalance, tSerializeSMRebalanceXnodeJobReq),
              TSDB_CODE_SUCCESS);
  });
  EXPECT_EQ(harness_.transactions, 2);
  ASSERT_EQ(messages.size(), 3u);
  EXPECT_NE(messages[0].find("agent drop failed, agent:7,"), std::string::npos);
  EXPECT_NE(messages[1].find("agent drop failed, agent:8,"), std::string::npos);
  EXPECT_NE(messages[2].find("manual rebalance failed, task:1, job:19, node:17,"), std::string::npos);
  for (const auto &message : messages) {
    EXPECT_EQ(message.find("http://"), std::string::npos);
    EXPECT_EQ(message.find("private_payload"), std::string::npos);
  }
}

TEST_F(XnodeCreateHandlerTest, LeadershipLossPreventsDelegatedWrite) {
  SeedTask(XNODE_TASK_TYPE_NORMAL, "taos:///analytics");
  harness_.leader = false;
  SMStopXnodeTaskReq stop = {};
  stop.tid = 1;
  EXPECT_EQ(ProcessControl(TDMT_MND_STOP_XNODE_TASK, &stop, tSerializeSMStopXnodeTaskReq), TSDB_CODE_SYN_NOT_LEADER);
  EXPECT_EQ(harness_.writes, 1);
  EXPECT_EQ(harness_.transactions, 0);
  EXPECT_EQ(harness_.taskChecks, 0);
}

TEST_F(XnodeCreateHandlerTest, DsnCheckedOnCallerBeforeSingleWriteHandoff) {
  std::vector<char> content;
  SRpcMsg request = CreateRequest(false, &content, "taos:///analytics");
  request.info.handle = &harness_;
  request.info.rsp = content.data();
  request.info.rspLen = content.size();
  MndMsgFp handler = node_.msgFp[TMSG_INDEX(TDMT_MND_CREATE_XNODE_TASK)];
  ASSERT_NE(handler, nullptr);
  EXPECT_EQ(handler(&request), TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_EQ(harness_.writes, 0);
  EXPECT_EQ(harness_.tokenCreates, 0);
  EXPECT_EQ(harness_.taskChecks, 1);
  EXPECT_EQ(harness_.taskCheckQueue, kXnodeCallWorker);
  EXPECT_EQ(harness_.transactions, 0);
  ASSERT_EQ(harness_.queued.size(), 1);
  const auto &queued = harness_.queued.front();
  EXPECT_EQ(queued.queue, WRITE_QUEUE);
  EXPECT_EQ(queued.content, content);
  EXPECT_EQ(queued.message.info.handle, request.info.handle);
  EXPECT_EQ(queued.message.info.rsp, nullptr);
  EXPECT_EQ(queued.message.info.rspLen, 0);
  EXPECT_EQ(queued.message.xnodeTaskCheckVersion, XNODE_TASK_CHECK_CREATE_VALIDATED);
  EXPECT_EQ(ProcessNextQueuedRequest(), TSDB_CODE_MND_RETURN_VALUE_NULL);
  EXPECT_EQ(harness_.taskChecks, 1);
  EXPECT_EQ(harness_.transactions, 1);
  EXPECT_EQ(harness_.transactionQueue, WRITE_QUEUE);
}

TEST_F(XnodeCreateHandlerTest, WriteRechecksNameAfterTaskCheck) {
  std::vector<char> content;
  SRpcMsg request = CreateRequest(false, &content, "taos:///analytics");
  MndMsgFp handler = node_.msgFp[TMSG_INDEX(TDMT_MND_CREATE_XNODE_TASK)];
  ASSERT_NE(handler, nullptr);
  ASSERT_EQ(handler(&request), TSDB_CODE_ACTION_IN_PROGRESS);
  SeedTask(XNODE_TASK_TYPE_NORMAL, "taos:///another", "dsn-task");
  EXPECT_EQ(ProcessNextQueuedRequest(), TSDB_CODE_MND_XNODE_TASK_ALREADY_EXIST);
  EXPECT_EQ(harness_.taskChecks, 1);
  EXPECT_EQ(harness_.transactions, 0);
}

TEST_F(XnodeCreateHandlerTest, RejectsMismatchedCheckStages) {
  std::vector<char> content;
  MndMsgFp handler = node_.msgFp[TMSG_INDEX(TDMT_MND_CREATE_XNODE_TASK)];
  ASSERT_NE(handler, nullptr);
  SRpcMsg request = CreateRequest(true, &content);
  request.xnodeTaskCheckVersion = XNODE_TASK_CHECK_CREATE_VALIDATED;
  EXPECT_EQ(handler(&request), TSDB_CODE_INVALID_MSG);
  request = CreateRequest(false, &content);
  request.xnodeTaskCheckVersion = XNODE_TASK_CHECK_CREATE_VALIDATED;
  EXPECT_EQ(handler(&request), TSDB_CODE_INVALID_MSG);
  request = CreateRequest(false, &content, "taos:///analytics");
  request.xnodeTaskCheckVersion = 1;
  EXPECT_EQ(handler(&request), TSDB_CODE_INVALID_MSG);
  EXPECT_TRUE(harness_.queued.empty());
  EXPECT_EQ(harness_.taskChecks, 0);
  EXPECT_EQ(harness_.transactions, 0);
}

TEST_F(XnodeCreateHandlerTest, FailedCheckOrHandoffDoesNotCreateTask) {
  std::vector<char> content;
  SRpcMsg request = CreateRequest(false, &content, "taos:///analytics");
  MndMsgFp handler = node_.msgFp[TMSG_INDEX(TDMT_MND_CREATE_XNODE_TASK)];
  ASSERT_NE(handler, nullptr);
  harness_.taskCheckError = TSDB_CODE_MND_XNODE_URL_RESP_TIMEOUT;
  EXPECT_EQ(handler(&request), harness_.taskCheckError);
  EXPECT_TRUE(harness_.queued.empty());
  harness_.taskCheckError = 0;
  harness_.queueError = TSDB_CODE_MNODE_STOPPED;
  EXPECT_EQ(handler(&request), harness_.queueError);
  EXPECT_TRUE(harness_.queued.empty());
  EXPECT_EQ(harness_.transactions, 0);
}

TEST_F(XnodeCreateHandlerTest, LeadershipLossPreventsDatabaseTokenAndCheck) {
  std::vector<char> content;
  SRpcMsg request = CreateRequest(true, &content);
  MndMsgFp handler = node_.msgFp[TMSG_INDEX(TDMT_MND_CREATE_XNODE_TASK)];
  ASSERT_NE(handler, nullptr);
  harness_.leader = false;
  EXPECT_EQ(handler(&request), TSDB_CODE_SYN_NOT_LEADER);
  EXPECT_EQ(harness_.tokenCreates, 0);
  EXPECT_EQ(harness_.taskChecks, 0);
  EXPECT_TRUE(harness_.queued.empty());
}

TEST_F(XnodeCreateHandlerTest, DatabaseSinkDelegatesTokenBeforeCheckAndQueuesNormalizedTask) {
  std::vector<char> content;
  SRpcMsg request = CreateRequest(true, &content);
  MndMsgFp handler = node_.msgFp[TMSG_INDEX(TDMT_MND_CREATE_XNODE_TASK)];
  ASSERT_NE(handler, nullptr);

  EXPECT_EQ(handler(&request), TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_EQ(harness_.writes, 1);
  EXPECT_EQ(harness_.tokenCreates, 1);
  EXPECT_EQ(harness_.tokenQueue, WRITE_QUEUE);
  EXPECT_EQ(harness_.writesAtHttp, 1);
  EXPECT_EQ(harness_.taskChecks, 1);
  EXPECT_EQ(harness_.taskCheckQueue, kXnodeCallWorker);
  EXPECT_EQ(harness_.transactions, 0);
  ASSERT_EQ(harness_.queued.size(), 1);
  EXPECT_EQ(harness_.queued.front().queue, WRITE_QUEUE);
  auto &queued = harness_.queued.front();
  EXPECT_EQ(queued.message.xnodeTaskCheckVersion, XNODE_TASK_CHECK_CREATE_VALIDATED);
  SMCreateXnodeTaskReq normalized = {};
  ASSERT_EQ(tDeserializeSMCreateXnodeTaskReq(queued.content.data(), queued.content.size(), &normalized), 0);
  EXPECT_EQ(normalized.sink.type, XNODE_TASK_SINK_DSN);
  EXPECT_STREQ(normalized.sink.cstr.ptr, "taos:///analytics?bearer_token=task-token&subject_encoded=true");
  tFreeSMCreateXnodeTaskReq(&normalized);

  EXPECT_EQ(ProcessNextQueuedRequest(), TSDB_CODE_MND_RETURN_VALUE_NULL);
  EXPECT_EQ(harness_.tokenCreates, 1);
  EXPECT_EQ(harness_.taskChecks, 1);
  EXPECT_EQ(harness_.transactions, 1);
  EXPECT_EQ(harness_.transactionQueue, WRITE_QUEUE);
}

TEST_F(XnodeCreateHandlerTest, ReplicaAlterChecksOffWorkerAndRechecksAfterConcurrentChange) {
  ASSERT_EQ(AlterReplica(), TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_EQ(harness_.taskChecks, 0);
  ASSERT_EQ(ProcessNextAlter(), TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_EQ(harness_.taskCheckQueue, XNODE_TASK_CHECK_QUEUE);
  EXPECT_EQ(harness_.taskChecks, 1);
  EXPECT_EQ(harness_.transactions, 0);
  int32_t id = 1;
  auto *task = static_cast<SXnodeTaskObj *>(sdbAcquire(node_.pSdb, SDB_XNODE_TASK, &id));
  ASSERT_NE(task, nullptr);
  auto *raw = mndXnodeTaskActionEncode(task);
  sdbRelease(node_.pSdb, task);
  ASSERT_NE(raw, nullptr);
  ASSERT_EQ(sdbSetRawStatus(raw, SDB_STATUS_READY), TSDB_CODE_SUCCESS);
  ASSERT_EQ(sdbWrite(node_.pSdb, raw), TSDB_CODE_SUCCESS);
  ASSERT_EQ(ProcessNextAlter(), TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_EQ(harness_.transactions, 0);
  ASSERT_EQ(ProcessNextAlter(), TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_EQ(harness_.taskCheckQueue, XNODE_TASK_CHECK_QUEUE);
  EXPECT_EQ(harness_.taskChecks, 2);
  EXPECT_EQ(harness_.targetChecks, 0);
  EXPECT_EQ(ProcessNextAlter(), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(harness_.transactions, 1);
  EXPECT_EQ(harness_.transactionQueue, WRITE_QUEUE);
}

TEST_F(XnodeCreateHandlerTest, ReplicaAlterValidationTimeoutDoesNotStartTransaction) {
  harness_.taskCheckError = TSDB_CODE_MND_XNODE_URL_RESP_TIMEOUT;
  ASSERT_EQ(AlterReplica(), TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_EQ(ProcessNextAlter(), harness_.taskCheckError);
  EXPECT_EQ(harness_.taskCheckQueue, XNODE_TASK_CHECK_QUEUE);
  EXPECT_EQ(harness_.transactions, 0);
  EXPECT_TRUE(harness_.queued.empty());
}

TEST_F(XnodeCreateHandlerTest, ReplicaCreateWithRdbTargetReturnsTaskValidationError) {
  SMCreateXnodeTaskReq create = {};
  char source[] = "tmq:///source";
  char sink[] = "mysql://localhost/database";
  create.name = xCreateCowStr(7, "replica", false);
  create.source = xCreateTaskSource(XNODE_TASK_SOURCE_DSN, sizeof(source) - 1, source);
  create.sink = xCreateTaskSink(XNODE_TASK_SINK_DSN, sizeof(sink) - 1, sink);
  create.options.optionsNum = 1;
  create.options.options[0] = xCreateCowStr(12, "type=replica", false);
  harness_.taskCheckError = TSDB_CODE_MND_XNODE_HTTP_CODE_ERROR;
  int32_t code = ProcessControl(TDMT_MND_CREATE_XNODE_TASK, &create, tSerializeSMCreateXnodeTaskReq);
  tFreeSMCreateXnodeTaskReq(&create);

  ASSERT_EQ(code, TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_EQ(ProcessNextQueuedRequest(), harness_.taskCheckError);
  EXPECT_EQ(harness_.taskCheckQueue, XNODE_TASK_CHECK_QUEUE);
  EXPECT_EQ(harness_.taskChecks, 1);
  EXPECT_EQ(harness_.targetChecks, 0);
  EXPECT_EQ(harness_.transactions, 0);
  EXPECT_TRUE(harness_.queued.empty());
}

TEST_F(XnodeCreateHandlerTest, RdbTargetCheckReturnsToWriteQueueBeforeTransactionCreation) {
  std::vector<char> content;
  SRpcMsg request = CreateRequest(false, &content);
  MndMsgFp handler = node_.msgFp[TMSG_INDEX(TDMT_MND_CREATE_XNODE_TASK)];
  ASSERT_NE(handler, nullptr);

  EXPECT_EQ(handler(&request), TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_EQ(harness_.writes, 0);
  EXPECT_EQ(harness_.taskChecks, 0);
  EXPECT_EQ(harness_.transactions, 0);
  ASSERT_EQ(harness_.queued.size(), 1);
  EXPECT_EQ(harness_.queued.front().queue, XNODE_TASK_CHECK_QUEUE);

  EXPECT_EQ(ProcessNextQueuedRequest(), TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_EQ(harness_.taskChecks, 1);
  EXPECT_EQ(harness_.taskCheckQueue, XNODE_TASK_CHECK_QUEUE);
  EXPECT_EQ(harness_.targetChecks, 1);
  EXPECT_EQ(harness_.targetCheckQueue, XNODE_TASK_CHECK_QUEUE);
  EXPECT_EQ(harness_.transactions, 0);
  ASSERT_EQ(harness_.queued.size(), 1);
  EXPECT_EQ(harness_.queued.front().queue, WRITE_QUEUE);

  EXPECT_EQ(ProcessNextQueuedRequest(), TSDB_CODE_MND_RETURN_VALUE_NULL);
  EXPECT_EQ(harness_.transactions, 1);
  EXPECT_EQ(harness_.transactionQueue, WRITE_QUEUE);
}

TEST_F(XnodeCreateHandlerTest, RdbAlterPreservesExplicitOwnerAcrossRechecks) {
  QueueRdbAlter(5);
  EXPECT_NE(harness_.taskCheckBody.find("\"xnode_id\":5"), std::string::npos);
  EXPECT_NE(harness_.taskCheckBody.find("\"xnode_draining\":false"), std::string::npos);
  ++node_.xnodeRdbTargetVersion;
  ASSERT_EQ(ProcessNextAlter(), TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_EQ(harness_.transactions, 0);
  harness_.taskCheckBody.clear();
  ASSERT_EQ(ProcessNextAlter(), TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_EQ(harness_.taskChecks, 2);
  EXPECT_NE(harness_.taskCheckBody.find("\"xnode_id\":5"), std::string::npos);
  EXPECT_EQ(harness_.taskCheckQueue, XNODE_TASK_CHECK_QUEUE);
  EXPECT_EQ(ProcessNextAlter(), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(harness_.transactions, 1);
  EXPECT_EQ(harness_.transactionQueue, WRITE_QUEUE);
}

TEST_F(XnodeCreateHandlerTest, RdbAlterRechecksAnInheritedOwnerAfterReassignment) {
  QueueRdbAlter(0);
  EXPECT_NE(harness_.taskCheckBody.find("\"xnode_id\":3"), std::string::npos);
  int32_t id = 1;
  auto *task = static_cast<SXnodeTaskObj *>(sdbAcquire(node_.pSdb, SDB_XNODE_TASK, &id));
  ASSERT_NE(task, nullptr);
  SXnodeTaskObj next = *task;
  next.xnodeId = 5;
  auto *raw = mndXnodeTaskActionEncode(&next);
  sdbRelease(node_.pSdb, task);
  ASSERT_NE(raw, nullptr);
  ASSERT_EQ(sdbSetRawStatus(raw, SDB_STATUS_READY), TSDB_CODE_SUCCESS);
  ASSERT_EQ(sdbWrite(node_.pSdb, raw), TSDB_CODE_SUCCESS);

  ASSERT_EQ(ProcessNextAlter(), TSDB_CODE_ACTION_IN_PROGRESS);
  harness_.taskCheckError = TSDB_CODE_MND_XNODE_INVALID_MSG;
  EXPECT_EQ(ProcessNextAlter(), harness_.taskCheckError);
  EXPECT_EQ(harness_.taskChecks, 2);
  EXPECT_NE(harness_.taskCheckBody.find("\"xnode_id\":5"), std::string::npos);
  EXPECT_NE(harness_.taskCheckBody.find("\"xnode_draining\":false"), std::string::npos);
  EXPECT_EQ(harness_.transactions, 0);
  EXPECT_TRUE(harness_.queued.empty());
}

TEST_F(XnodeCreateHandlerTest, RdbAlterRechecksWhenTheInheritedOwnerStartsDraining) {
  SeedController();
  QueueRdbAlter(0);
  ASSERT_EQ(harness_.taskChecks, 1);
  EXPECT_NE(harness_.taskCheckBody.find("\"xnode_draining\":false"), std::string::npos);
  stub_.reset(mndTransCreate);
  deletionProposalCalls = 0;
  deletionFailProposal = 0;
  stub_.set(mndSyncPropose, applyDeletionProposal);
  ASSERT_EQ(ChangeNode(TDMT_MND_DRAIN_XNODE, 3), TSDB_CODE_ACTION_IN_PROGRESS);
  ASSERT_EQ(ProcessNextAlter(), TSDB_CODE_ACTION_IN_PROGRESS);
  ASSERT_EQ(harness_.queued.size(), 1);
  EXPECT_EQ(harness_.queued.front().queue, XNODE_TASK_CHECK_QUEUE);
  EXPECT_EQ(harness_.queued.front().message.xnodeTaskCheckAttempts, 2);
  ASSERT_EQ(ProcessNextAlter(), TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_EQ(harness_.targetChecks, 2);
  EXPECT_NE(harness_.taskCheckBody.find("\"xnode_id\":3"), std::string::npos);
  EXPECT_NE(harness_.taskCheckBody.find("\"xnode_draining\":true"), std::string::npos);
  ASSERT_EQ(ProcessNextAlter(), TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_TRUE(harness_.queued.empty());
  int32_t id = 1;
  auto *task = static_cast<SXnodeTaskObj *>(sdbAcquire(node_.pSdb, SDB_XNODE_TASK, &id));
  ASSERT_NE(task, nullptr);
  EXPECT_EQ(task->xnodeId, 3);
  EXPECT_NE(strstr(task->sinkDsn, "batch_size=20"), nullptr);
  sdbRelease(node_.pSdb, task);
}

TEST_F(XnodeCreateHandlerTest, RdbVersionChangeRequiresNewCheckBeforeWrite) {
  std::vector<char> content;
  SRpcMsg request = CreateRequest(false, &content);
  MndMsgFp handler = node_.msgFp[TMSG_INDEX(TDMT_MND_CREATE_XNODE_TASK)];
  ASSERT_NE(handler, nullptr);
  ASSERT_EQ(handler(&request), TSDB_CODE_ACTION_IN_PROGRESS);
  ASSERT_EQ(ProcessNextQueuedRequest(), TSDB_CODE_ACTION_IN_PROGRESS);
  ++node_.xnodeRdbTargetVersion;
  ASSERT_EQ(ProcessNextQueuedRequest(), TSDB_CODE_ACTION_IN_PROGRESS);
  ASSERT_EQ(harness_.queued.size(), 1);
  EXPECT_EQ(harness_.queued.front().queue, XNODE_TASK_CHECK_QUEUE);
  EXPECT_EQ(harness_.queued.front().message.xnodeTaskCheckAttempts, 2);
  EXPECT_EQ(harness_.transactions, 0);
  ASSERT_EQ(ProcessNextQueuedRequest(), TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_EQ(harness_.targetChecks, 2);
  EXPECT_EQ(ProcessNextQueuedRequest(), TSDB_CODE_MND_RETURN_VALUE_NULL);
  EXPECT_EQ(harness_.transactions, 1);
  EXPECT_EQ(harness_.transactionQueue, WRITE_QUEUE);
}

class XnodeProductionTest : public ::testing::Test {
 protected:
  void SetUp() override {}
  void TearDown() override {}

  // Helper to free XnodeObj
  void freeXnodeObj(SXnodeObj* pObj) {
    if (!pObj) return;
    if (pObj->url) taosMemoryFree(pObj->url);
    if (pObj->status) taosMemoryFree(pObj->status);
  }

  // Helper to free XnodeTaskObj
  void freeXnodeTaskObj(SXnodeTaskObj* pObj) {
    if (!pObj) return;
    if (pObj->name) taosMemoryFree(pObj->name);
    if (pObj->sourceDsn) taosMemoryFree(pObj->sourceDsn);
    if (pObj->sinkDsn) taosMemoryFree(pObj->sinkDsn);
    if (pObj->parser) taosMemoryFree(pObj->parser);
    if (pObj->status) taosMemoryFree(pObj->status);
    if (pObj->reason) taosMemoryFree(pObj->reason);
    if (pObj->createdBy) taosMemoryFree(pObj->createdBy);
    if (pObj->labels) taosMemoryFree(pObj->labels);
  }

  // Helper to free XnodeJobObj
  void freeXnodeJobObj(SXnodeJobObj* pObj) {
    if (!pObj) return;
    if (pObj->config) taosMemoryFree(pObj->config);
    if (pObj->status) taosMemoryFree(pObj->status);
    if (pObj->reason) taosMemoryFree(pObj->reason);
  }

  // Helper to free XnodeUserPassObj
  void freeXnodeUserPassObj(SXnodeUserPassObj* pObj) {
    if (!pObj) return;
    if (pObj->user) taosMemoryFree(pObj->user);
    if (pObj->pass) taosMemoryFree(pObj->pass);
  }
};

// ========== SXnodeObj Production Tests ==========

TEST_F(XnodeProductionTest, XnodeObj_RealEncodeDecode_Basic) {
  // Create a real XnodeObj
  SXnodeObj obj = {0};
  obj.id = 1;
  obj.urlLen = 20;
  obj.url = (char*)taosMemoryCalloc(obj.urlLen, 1);
  strcpy(obj.url, "http://xnode1:6051");
  obj.statusLen = 7;
  obj.status = (char*)taosMemoryCalloc(obj.statusLen, 1);
  strcpy(obj.status, "online");
  obj.createTime = 1234567890;
  obj.updateTime = 1234567900;

  // Use REAL production encode function
  SSdbRaw* pRaw = mndXnodeActionEncode(&obj);
  ASSERT_NE(pRaw, nullptr);
  EXPECT_EQ(pRaw->type, SDB_XNODE);

  // Use REAL production decode function
  SSdbRow* pRow = mndXnodeActionDecode(pRaw);
  ASSERT_NE(pRow, nullptr);

  SXnodeObj* pDecoded = (SXnodeObj*)sdbGetRowObj(pRow);
  ASSERT_NE(pDecoded, nullptr);

  // Verify decoded data matches original
  EXPECT_EQ(pDecoded->id, obj.id);
  EXPECT_EQ(pDecoded->urlLen, obj.urlLen);
  EXPECT_STREQ(pDecoded->url, obj.url);
  EXPECT_EQ(pDecoded->statusLen, obj.statusLen);
  EXPECT_STREQ(pDecoded->status, obj.status);
  EXPECT_EQ(pDecoded->createTime, obj.createTime);
  EXPECT_EQ(pDecoded->updateTime, obj.updateTime);

  // Cleanup
  freeXnodeObj(&obj);
  freeXnodeObj(pDecoded);
  taosMemoryFree(pRow);
  sdbFreeRaw(pRaw);
}

TEST_F(XnodeProductionTest, XnodeObj_PersistedDrainOverridesLiveStatus) {
  SXnodeObj obj = {0};
  obj.id = 1;
  obj.status = (char*)"drain";
  obj.statusLen = strlen(obj.status) + 1;
  char status[TSDB_XNODE_STATUS_LEN] = {0};

  EXPECT_EQ(mndGetXnodeShowStatus(&obj, status, sizeof(status)), 0);
  EXPECT_STREQ(status, "drain");
}

TEST_F(XnodeProductionTest, XnodeObj_RealEncodeDecode_EmptyFields) {
  SXnodeObj obj = {0};
  obj.id = 2;
  obj.urlLen = 0;
  obj.url = nullptr;
  obj.statusLen = 0;
  obj.status = nullptr;
  obj.createTime = 1000000;
  obj.updateTime = 2000000;

  SSdbRaw* pRaw = mndXnodeActionEncode(&obj);
  ASSERT_NE(pRaw, nullptr);

  SSdbRow* pRow = mndXnodeActionDecode(pRaw);
  ASSERT_NE(pRow, nullptr);

  SXnodeObj* pDecoded = (SXnodeObj*)sdbGetRowObj(pRow);
  ASSERT_NE(pDecoded, nullptr);
  EXPECT_EQ(pDecoded->id, obj.id);
  EXPECT_EQ(pDecoded->urlLen, 0);
  EXPECT_EQ(pDecoded->url, nullptr);
  EXPECT_EQ(pDecoded->statusLen, 0);
  EXPECT_EQ(pDecoded->status, nullptr);

  freeXnodeObj(pDecoded);
  taosMemoryFree(pRow);
  sdbFreeRaw(pRaw);
}

TEST_F(XnodeProductionTest, XnodeObj_RealEncodeDecode_LongStrings) {
  SXnodeObj obj = {0};
  obj.id = 3;
  obj.urlLen = 256;
  obj.url = (char*)taosMemoryCalloc(obj.urlLen, 1);
  memset(obj.url, 'U', obj.urlLen - 1);
  obj.url[obj.urlLen - 1] = '\0';

  obj.statusLen = 128;
  obj.status = (char*)taosMemoryCalloc(obj.statusLen, 1);
  memset(obj.status, 'S', obj.statusLen - 1);
  obj.status[obj.statusLen - 1] = '\0';

  obj.createTime = INT64_MAX - 1000;
  obj.updateTime = INT64_MAX - 500;

  SSdbRaw* pRaw = mndXnodeActionEncode(&obj);
  ASSERT_NE(pRaw, nullptr);

  SSdbRow* pRow = mndXnodeActionDecode(pRaw);
  ASSERT_NE(pRow, nullptr);

  SXnodeObj* pDecoded = (SXnodeObj*)sdbGetRowObj(pRow);
  ASSERT_NE(pDecoded, nullptr);
  EXPECT_EQ(pDecoded->urlLen, obj.urlLen);
  EXPECT_EQ(memcmp(pDecoded->url, obj.url, obj.urlLen), 0);
  EXPECT_EQ(pDecoded->statusLen, obj.statusLen);
  EXPECT_EQ(memcmp(pDecoded->status, obj.status, obj.statusLen), 0);

  freeXnodeObj(&obj);
  freeXnodeObj(pDecoded);
  taosMemoryFree(pRow);
  sdbFreeRaw(pRaw);
}

// ========== SXnodeTaskObj Production Tests ==========

TEST_F(XnodeProductionTest, XnodeTaskObj_RealEncodeDecode_Complete) {
  SXnodeTaskObj obj = {0};
  obj.id = 100;
  obj.via = 1;
  obj.xnodeId = 10;
  obj.createTime = 5555555;
  obj.updateTime = 6666666;
  obj.sourceType = 1;
  obj.sinkType = 2;
  obj.ownerId = 987654321;
  obj.acctId = 42;
  obj.desiredState = XNODE_TASK_DESIRED_STATE_RUNNING;

  obj.nameLen = 10;
  obj.name = (char*)taosMemoryCalloc(obj.nameLen, 1);
  strcpy(obj.name, "task_name");

  obj.sourceDsnLen = 15;
  obj.sourceDsn = (char*)taosMemoryCalloc(obj.sourceDsnLen, 1);
  strcpy(obj.sourceDsn, "kafka://source");

  obj.sinkDsnLen = 13;
  obj.sinkDsn = (char*)taosMemoryCalloc(obj.sinkDsnLen, 1);
  strcpy(obj.sinkDsn, "taos://sink");

  obj.parserLen = 11;
  obj.parser = (char*)taosMemoryCalloc(obj.parserLen, 1);
  strcpy(obj.parser, "csv_parser");

  obj.statusLen = 8;
  obj.status = (char*)taosMemoryCalloc(obj.statusLen, 1);
  strcpy(obj.status, "running");

  obj.reasonLen = 0;
  obj.reason = nullptr;

  // Use REAL production encode
  SSdbRaw* pRaw = mndXnodeTaskActionEncode(&obj);
  ASSERT_NE(pRaw, nullptr);
  EXPECT_EQ(pRaw->type, SDB_XNODE_TASK);

  // Use REAL production decode
  SSdbRow* pRow = mndXnodeTaskActionDecode(pRaw);
  ASSERT_NE(pRow, nullptr);

  SXnodeTaskObj* pDecoded = (SXnodeTaskObj*)sdbGetRowObj(pRow);
  ASSERT_NE(pDecoded, nullptr);

  // Verify all fields
  EXPECT_EQ(pDecoded->id, obj.id);
  EXPECT_EQ(pDecoded->via, obj.via);
  EXPECT_EQ(pDecoded->xnodeId, obj.xnodeId);
  EXPECT_EQ(pDecoded->sourceType, obj.sourceType);
  EXPECT_EQ(pDecoded->sinkType, obj.sinkType);
  EXPECT_EQ(pDecoded->nameLen, obj.nameLen);
  EXPECT_STREQ(pDecoded->name, obj.name);
  EXPECT_EQ(pDecoded->sourceDsnLen, obj.sourceDsnLen);
  EXPECT_STREQ(pDecoded->sourceDsn, obj.sourceDsn);
  EXPECT_EQ(pDecoded->sinkDsnLen, obj.sinkDsnLen);
  EXPECT_STREQ(pDecoded->sinkDsn, obj.sinkDsn);
  EXPECT_EQ(pDecoded->parserLen, obj.parserLen);
  EXPECT_STREQ(pDecoded->parser, obj.parser);
  EXPECT_EQ(pDecoded->statusLen, obj.statusLen);
  EXPECT_STREQ(pDecoded->status, obj.status);
  EXPECT_EQ(pDecoded->createTime, obj.createTime);
  EXPECT_EQ(pDecoded->updateTime, obj.updateTime);
  EXPECT_EQ(pDecoded->ownerId, obj.ownerId);
  EXPECT_EQ(pDecoded->acctId, obj.acctId);
  EXPECT_EQ(pDecoded->desiredState, obj.desiredState);

  // Cleanup
  freeXnodeTaskObj(&obj);
  freeXnodeTaskObj(pDecoded);
  taosMemoryFree(pRow);
  sdbFreeRaw(pRaw);
}

TEST_F(XnodeProductionTest, XnodeTaskObj_ReplicaTypeRoundTrips) {
  SXnodeTaskObj obj = {0};
  obj.id = 104;
  obj.type = XNODE_TASK_TYPE_REPLICA;
  obj.statusLen = strlen("deleting") + 1;
  obj.status = (char *)taosMemoryCalloc(obj.statusLen, 1);
  strcpy(obj.status, "deleting");
  SSdbRaw *raw = mndXnodeTaskActionEncode(&obj);
  ASSERT_NE(raw, nullptr);
  SSdbRow *row = mndXnodeTaskActionDecode(raw);
  ASSERT_NE(row, nullptr);
  SXnodeTaskObj *decoded = (SXnodeTaskObj *)sdbGetRowObj(row);
  ASSERT_NE(decoded, nullptr);
  EXPECT_EQ(decoded->type, XNODE_TASK_TYPE_REPLICA);
  EXPECT_STREQ(decoded->status, "deleting");
  freeXnodeTaskObj(&obj);
  freeXnodeTaskObj(decoded);
  taosMemoryFree(row);
  sdbFreeRaw(raw);
}

TEST_F(XnodeProductionTest, ReplicaUpdateRejectsImmutableOptions) {
  SXnodeTaskObj oldObj = {0};
  oldObj.type = XNODE_TASK_TYPE_REPLICA;
  oldObj.status = (char *)"running";
  SMUpdateXnodeTaskReq update = {0};
  update.via = 7;
  EXPECT_EQ(mndXnodeValidateTaskUpdate(&oldObj, &update, false), TSDB_CODE_MND_XNODE_REPLICA_TASK_OPTION);
  update.via = 0;
  update.parser = xCreateCowStr(0, "", false);
  EXPECT_EQ(mndXnodeValidateTaskUpdate(&oldObj, &update, false), TSDB_CODE_MND_XNODE_REPLICA_TASK_OPTION);
  update.parser = xCreateCowStr(0, nullptr, false);
  update.source = xCreateTaskSource(XNODE_TASK_SOURCE_DATABASE, 3, (char *)"src");
  EXPECT_EQ(mndXnodeValidateTaskUpdate(&oldObj, &update, false), TSDB_CODE_MND_XNODE_REPLICA_TASK_OPTION);
}

TEST_F(XnodeProductionTest, ReplicaTypeIsDefaultedAndValidatedBeforeCreate) {
  SMCreateXnodeTaskReq create = {0};
  create.source = xCreateTaskSource(XNODE_TASK_SOURCE_DSN, 10, (char *)"tmq:///src");
  create.sink = xCreateTaskSink(XNODE_TASK_SINK_DSN, 11, (char *)"taos:///dst");
  int8_t type = -1;
  EXPECT_EQ(mndXnodeCheckTaskType(&create, &type, nullptr), TSDB_CODE_SUCCESS);
  EXPECT_EQ(type, XNODE_TASK_TYPE_NORMAL);
  create.options.optionsNum = 1;
  create.options.options[0] = xCreateCowStr(12, "type=RePlIcA", false);
  EXPECT_EQ(mndXnodeCheckTaskType(&create, &type, nullptr), TSDB_CODE_SUCCESS);
  EXPECT_EQ(type, XNODE_TASK_TYPE_REPLICA);
  create.options.via = 1;
  EXPECT_EQ(mndXnodeCheckTaskType(&create, &type, nullptr), TSDB_CODE_MND_XNODE_REPLICA_TASK_OPTION);
  create.options.via = 0;
  create.options.parser = xCreateCowStr(0, "", false);
  EXPECT_EQ(mndXnodeCheckTaskType(&create, &type, nullptr), TSDB_CODE_MND_XNODE_REPLICA_TASK_OPTION);
  create.options.parser = xCreateCowStr(0, nullptr, false);
  create.source.type = XNODE_TASK_SOURCE_DATABASE;
  EXPECT_EQ(mndXnodeCheckTaskType(&create, &type, nullptr), TSDB_CODE_MND_XNODE_REPLICA_TASK_OPTION);
  create.source.type = XNODE_TASK_SOURCE_DSN;
  create.options.options[0] = xCreateCowStr(11, "type=normal", false);
  EXPECT_EQ(mndXnodeCheckTaskType(&create, &type, nullptr), TSDB_CODE_MND_XNODE_INVALID_TASK_TYPE);
}

TEST_F(XnodeProductionTest, NormalTaskReservedParamsUseDecodedExactNames) {
  const char *reserved[] = {"tmq:///db?replica", "sync+ws:///db?msg.consume.excluded=0",
                            "tmq://host/db?%72eplica=0", "tmq:///db?%6dsg.consume.excluded=false",
                            "tmq:///db?other=1&replica=0&replica=1",
                            "tmq://host/a?replica=1?other=1",
                            "sync://host/a?msg.consume.excluded=1?other=1"};
  for (const char *dsn : reserved) {
    const char *param = nullptr;
    EXPECT_EQ(mndXnodeCheckReservedReplicaParam(dsn, strlen(dsn), &param),
              TSDB_CODE_MND_XNODE_REPLICA_PARAM_RESERVED) << dsn;
    ASSERT_NE(param, nullptr);
    EXPECT_TRUE(strcmp(param, "replica") == 0 || strcmp(param, "msg.consume.excluded") == 0);
  }
  const char *allowed[] = {"tmq:///db?Replica=1", "csv:path?replica=1", "tmq:///db?x=replica",
                           "tmq:///db?replica_extra=1", "tmq:///db?repli%ca=1",
                           "tmq://user:p?replica=1@host/a?other=1",
                           "tmq://user:p?msg.consume.excluded=1@host/a?other=1",
                           "tmq://host/a?other=?replica=1"};
  for (const char *dsn : allowed) {
    EXPECT_EQ(mndXnodeCheckReservedReplicaParam(dsn, strlen(dsn), nullptr), TSDB_CODE_SUCCESS) << dsn;
  }
}

TEST_F(XnodeProductionTest, CleanupFinalizerRequiresControllerAndDeletionState) {
  SXnodeTaskObj oldObj = {0};
  oldObj.type = XNODE_TASK_TYPE_REPLICA;
  oldObj.status = (char *)"deleting";
  SMUpdateXnodeTaskReq update = {0};
  update.status = xCreateCowStr(12, "cleanup_done", false);
  EXPECT_EQ(mndXnodeValidateTaskUpdate(&oldObj, &update, false), TSDB_CODE_MND_XNODE_INVALID_MSG);
  EXPECT_EQ(mndXnodeValidateTaskUpdate(&oldObj, &update, true), TSDB_CODE_SUCCESS);
  update.desiredState = xCreateCowStr(7, "running", false);
  EXPECT_EQ(mndXnodeValidateTaskUpdate(&oldObj, &update, true), TSDB_CODE_MND_XNODE_INVALID_MSG);
  update.desiredState = xCreateCowStr(0, nullptr, false);
  oldObj.status = (char *)"delete_failed";
  EXPECT_EQ(mndXnodeValidateTaskUpdate(&oldObj, &update, true), TSDB_CODE_MND_XNODE_INVALID_MSG);
  oldObj.status = (char *)"running";
  EXPECT_EQ(mndXnodeValidateTaskUpdate(&oldObj, &update, true), TSDB_CODE_MND_XNODE_INVALID_MSG);
  oldObj.status = (char *)"deleting";
  oldObj.type = XNODE_TASK_TYPE_NORMAL;
  EXPECT_EQ(mndXnodeValidateTaskUpdate(&oldObj, &update, true), TSDB_CODE_SUCCESS);
  EXPECT_EQ(mndXnodeValidateTaskUpdate(&oldObj, &update, false), TSDB_CODE_MND_XNODE_INVALID_MSG);
  oldObj.status = (char *)"delete_failed";
  EXPECT_EQ(mndXnodeValidateTaskUpdate(&oldObj, &update, true), TSDB_CODE_MND_XNODE_INVALID_MSG);
}

TEST_F(XnodeProductionTest, DeletionStateSurvivesLateRuntimeStatusAndRunningIntent) {
  SXnodeTaskObj oldObj = {0};
  oldObj.type = XNODE_TASK_TYPE_REPLICA;
  SMUpdateXnodeTaskReq update = {0};
  const char *states[] = {"deleting", "delete_failed"};
  for (const char *state : states) {
    oldObj.status = (char *)state;
    update.status = xCreateCowStr(6, "failed", false);
    EXPECT_EQ(mndXnodeValidateTaskUpdate(&oldObj, &update, true), TSDB_CODE_MND_XNODE_INVALID_MSG);
    update.status = xCreateCowStr(0, nullptr, false);
    update.desiredState = xCreateCowStr(7, "running", false);
    EXPECT_EQ(mndXnodeValidateTaskUpdate(&oldObj, &update, true), TSDB_CODE_MND_XNODE_INVALID_MSG);
    update.desiredState = xCreateCowStr(0, nullptr, false);
    update.status = xCreateCowStr(13, "delete_failed", false);
    EXPECT_EQ(mndXnodeValidateTaskUpdate(&oldObj, &update, true), TSDB_CODE_SUCCESS);
    EXPECT_EQ(mndXnodeValidateTaskUpdate(&oldObj, &update, false), TSDB_CODE_MND_XNODE_INVALID_MSG);
  }
}

TEST_F(XnodeProductionTest, DeleteFailureNotificationOnlyChangesReplicaStatusAndReason) {
  SXnodeTaskObj oldObj = {};
  oldObj.type = XNODE_TASK_TYPE_REPLICA;
  oldObj.status = (char *)"deleting";
  SMUpdateXnodeTaskReq update = {};
  update.status = xCreateCowStr(13, "delete_failed", false);
  update.reason = xCreateCowStr(14, "cleanup failed", false);
  EXPECT_EQ(mndXnodeValidateTaskUpdate(&oldObj, &update, true), TSDB_CODE_SUCCESS);
  update.source = xCreateTaskSource(XNODE_TASK_SOURCE_DSN, 10, (char *)"tmq:///src");
  EXPECT_EQ(mndXnodeValidateTaskUpdate(&oldObj, &update, true), TSDB_CODE_MND_XNODE_INVALID_MSG);
  update.source = {};
  update.xnodeId = 4;
  EXPECT_EQ(mndXnodeValidateTaskUpdate(&oldObj, &update, true), TSDB_CODE_MND_XNODE_INVALID_MSG);
  update.xnodeId = 0;
  oldObj.type = XNODE_TASK_TYPE_NORMAL;
  EXPECT_EQ(mndXnodeValidateTaskUpdate(&oldObj, &update, true), TSDB_CODE_MND_XNODE_INVALID_MSG);
  oldObj.sourceDsn = (char *)"tmq+ws://host:6041/db";
  oldObj.sinkDsn = (char *)"mysql://host:3306/db";
  oldObj.sourceDsnLen = strlen(oldObj.sourceDsn) + 1;
  oldObj.sinkDsnLen = strlen(oldObj.sinkDsn) + 1;
  EXPECT_EQ(mndXnodeValidateTaskUpdate(&oldObj, &update, true), TSDB_CODE_SUCCESS);
  EXPECT_EQ(mndXnodeValidateTaskUpdate(&oldObj, &update, false), TSDB_CODE_MND_XNODE_INVALID_MSG);
}

TEST_F(XnodeProductionTest, ReplicaHttpStartAndDropBodyIncludesKindAndDsns) {
  SXnodeTaskObj obj = {0};
  obj.type = XNODE_TASK_TYPE_REPLICA;
  obj.sourceDsn = (char *)"tmq://user:password@source/src";
  obj.sourceDsnLen = strlen(obj.sourceDsn) + 1;
  obj.sinkDsn = (char *)"taos://user:password@target/dst";
  obj.sinkDsnLen = strlen(obj.sinkDsn) + 1;
  const int32_t oldProtection = tsXnodeDsnProtection;
  tsXnodeDsnProtection = 0;
  char *body = nullptr;
  const int32_t code = mndXnodeBuildHttpTaskBody(&obj, &body);
  tsXnodeDsnProtection = oldProtection;
  ASSERT_EQ(code, TSDB_CODE_SUCCESS);
  ASSERT_NE(body, nullptr);
  SJson *json = tjsonParse(body);
  ASSERT_NE(json, nullptr);
  char type[16] = {0};
  char from[128] = {0};
  char to[128] = {0};
  EXPECT_EQ(tjsonGetStringValue(json, "type", type), TSDB_CODE_SUCCESS);
  EXPECT_EQ(tjsonGetStringValue(json, "from", from), TSDB_CODE_SUCCESS);
  EXPECT_EQ(tjsonGetStringValue(json, "to", to), TSDB_CODE_SUCCESS);
  EXPECT_STREQ(type, "replica");
  EXPECT_STREQ(from, obj.sourceDsn);
  EXPECT_STREQ(to, obj.sinkDsn);
  tjsonDelete(json);
  taosMemoryFree(body);
}

TEST_F(XnodeProductionTest, PreReplicaRowDefaultsKindWithoutLosingDesiredState) {
  SXnodeTaskObj obj = {0};
  obj.id = 105;
  obj.type = XNODE_TASK_TYPE_REPLICA;
  obj.desiredState = XNODE_TASK_DESIRED_STATE_RUNNING;
  SSdbRaw *raw = mndXnodeTaskActionEncode(&obj);
  ASSERT_NE(raw, nullptr);
  ASSERT_EQ(sdbSetRawDataLen(raw, raw->dataLen - sizeof(int8_t)), TSDB_CODE_SUCCESS);
  SSdbRow *row = mndXnodeTaskActionDecode(raw);
  ASSERT_NE(row, nullptr);
  SXnodeTaskObj *decoded = (SXnodeTaskObj *)sdbGetRowObj(row);
  EXPECT_EQ(decoded->type, XNODE_TASK_TYPE_NORMAL);
  EXPECT_EQ(decoded->desiredState, XNODE_TASK_DESIRED_STATE_RUNNING);
  freeXnodeTaskObj(decoded);
  taosMemoryFree(row);
  sdbFreeRaw(raw);
}

TEST_F(XnodeProductionTest, ExecutionMetadataExtendsOnlyVersionedRows) {
  SXnodeTaskObj task = {};
  task.id = 17;
  task.desiredState = XNODE_TASK_DESIRED_STATE_STOPPED;
  task.planSize = XNODE_PLAN_UNSET;
  SXnodeJobObj job = {};
  job.id = 71;
  job.taskId = task.id;
  job.desiredState = XNODE_TASK_DESIRED_STATE_STOPPED;

  auto check = [](SSdbRaw *legacy, SSdbRaw *current, int32_t extraBytes) {
    ASSERT_NE(legacy, nullptr);
    ASSERT_NE(current, nullptr);
    EXPECT_EQ(legacy->sver, TSDB_XNODE_VER_NUMBER);
    EXPECT_EQ(current->sver, TSDB_XNODE_EXEC_VER);
    EXPECT_EQ(current->dataLen, legacy->dataLen + extraBytes);
    if (current->dataLen >= legacy->dataLen) {
      EXPECT_EQ(memcmp(legacy->pData, current->pData, legacy->dataLen), 0);
    }
    sdbFreeRaw(legacy);
    sdbFreeRaw(current);
  };
  SSdbRaw *legacyTask = mndXnodeTaskActionEncode(&task);
  SSdbRaw *legacyJob = mndXnodeJobActionEncode(&job);
  task.executionVersion = 7;
  job.executionVersion = 11;
  check(legacyTask, mndXnodeTaskActionEncode(&task), sizeof(int64_t) + sizeof(int32_t));
  check(legacyJob, mndXnodeJobActionEncode(&job), sizeof(int64_t));
}

TEST_F(XnodeProductionTest, InstanceBindingReplaysOnlyInVersionedRowsWithoutGrowingThem) {
  const char uuid[TSDB_XNODE_INSTANCE_BYTES] = {1, 2, 3, 4, 5, 6, 0x41, 8, (char)0x80, 10, 11, 12, 13, 14, 15, 16};
  const char missing[TSDB_XNODE_INSTANCE_BYTES] = {};
  for (int64_t version : {0, 1}) {
    SXnodeTaskObj task = {};
    task.id = 1;
    task.xnodeId = 5;
    task.executionVersion = version;
    task.desiredState = XNODE_TASK_DESIRED_STATE_STOPPED;
    SXnodeJobObj job = {};
    job.id = 7;
    job.taskId = 1;
    job.xnodeId = 5;
    job.executionVersion = version;
    job.desiredState = XNODE_TASK_DESIRED_STATE_STOPPED;
    auto *unboundTask = mndXnodeTaskActionEncode(&task);
    auto *unboundJob = mndXnodeJobActionEncode(&job);
    ASSERT_NE(unboundTask, nullptr);
    ASSERT_NE(unboundJob, nullptr);
    memcpy(task.xnodeInstanceId, uuid, sizeof(uuid));
    memcpy(job.xnodeInstanceId, uuid, sizeof(uuid));
    auto *rawTask = mndXnodeTaskActionEncode(&task);
    auto *rawJob = mndXnodeJobActionEncode(&job);
    ASSERT_NE(rawTask, nullptr);
    ASSERT_NE(rawJob, nullptr);
    EXPECT_EQ(rawTask->dataLen, unboundTask->dataLen);
    EXPECT_EQ(rawJob->dataLen, unboundJob->dataLen);
    auto *taskRow = mndXnodeTaskActionDecode(rawTask);
    auto *jobRow = mndXnodeJobActionDecode(rawJob);
    ASSERT_NE(taskRow, nullptr);
    ASSERT_NE(jobRow, nullptr);
    const char *expected = version == 0 ? missing : uuid;
    EXPECT_EQ(memcmp(static_cast<SXnodeTaskObj *>(sdbGetRowObj(taskRow))->xnodeInstanceId, expected, sizeof(uuid)), 0);
    EXPECT_EQ(memcmp(static_cast<SXnodeJobObj *>(sdbGetRowObj(jobRow))->xnodeInstanceId, expected, sizeof(uuid)), 0);
    taosMemoryFree(taskRow);
    taosMemoryFree(jobRow);
    sdbFreeRaw(unboundTask);
    sdbFreeRaw(unboundJob);
    sdbFreeRaw(rawTask);
    sdbFreeRaw(rawJob);
  }
}

TEST_F(XnodeProductionTest, TaskExecutionDecisionRequiresExplicitVersionAndCompletePlanField) {
  SXnodeTaskObj task = {0};
  task.id = 17;
  task.desiredState = XNODE_TASK_DESIRED_STATE_RUNNING;
  task.executionVersion = INT64_MAX;
  for (int32_t size : {XNODE_PLAN_UNSET, 0, 100}) {
    task.planSize = size;
    SSdbRaw *raw = mndXnodeTaskActionEncode(&task);
    ASSERT_NE(raw, nullptr);
    EXPECT_EQ(raw->sver, TSDB_XNODE_EXEC_VER);
    SSdbRow *row = mndXnodeTaskActionDecode(raw);
    ASSERT_NE(row, nullptr);
    SXnodeTaskObj current = {0};
    current.id = task.id;
    ASSERT_EQ(mndXnodeTaskActionUpdate(nullptr, &current, (SXnodeTaskObj *)sdbGetRowObj(row)), 0);
    EXPECT_EQ(current.executionVersion, INT64_MAX);
    EXPECT_EQ(current.planSize, size);
    taosMemoryFree(row);

    ASSERT_EQ(sdbSetRawDataLen(raw, raw->dataLen - 1), TSDB_CODE_SUCCESS);
    EXPECT_EQ(mndXnodeTaskActionDecode(raw), nullptr);
    sdbFreeRaw(raw);
  }
  task.planSize = XNODE_PLAN_UNSET - 1;
  EXPECT_EQ(mndXnodeTaskActionEncode(&task), nullptr);
  task.planSize = 0;
  task.desiredState = XNODE_TASK_DESIRED_STATE_UNKNOWN;
  EXPECT_EQ(mndXnodeTaskActionEncode(&task), nullptr);
}

TEST_F(XnodeProductionTest, JobExecutionDecisionCannotFallBackToLegacyOnMalformedVersion) {
  SXnodeJobObj job = {0};
  job.id = 71;
  job.taskId = 17;
  job.desiredState = XNODE_TASK_DESIRED_STATE_STOPPED;
  job.executionVersion = 9;
  SSdbRaw *raw = mndXnodeJobActionEncode(&job);
  ASSERT_NE(raw, nullptr);
  EXPECT_EQ(raw->sver, TSDB_XNODE_EXEC_VER);
  SSdbRow *row = mndXnodeJobActionDecode(raw);
  ASSERT_NE(row, nullptr);
  SXnodeJobObj current = {0};
  current.id = job.id;
  current.taskId = job.taskId;
  ASSERT_EQ(mndXnodeJobActionUpdate(nullptr, &current, (SXnodeJobObj *)sdbGetRowObj(row)), 0);
  EXPECT_EQ(current.executionVersion, 9);
  taosMemoryFree(row);

  ASSERT_EQ(sdbSetRawInt64(raw, raw->dataLen - sizeof(int64_t), 0), TSDB_CODE_SUCCESS);
  EXPECT_EQ(mndXnodeJobActionDecode(raw), nullptr);
  ASSERT_EQ(sdbSetRawDataLen(raw, raw->dataLen - sizeof(int64_t)), TSDB_CODE_SUCCESS);
  EXPECT_EQ(mndXnodeJobActionDecode(raw), nullptr);
  sdbFreeRaw(raw);
}

TEST_F(XnodeProductionTest, XnodeTaskObj_RealDecode_LegacyAllocatedData) {
  SXnodeTaskObj obj = {0};
  obj.id = 102;
  const char* status = "running";
  obj.statusLen = strlen(status) + 1;
  obj.status = (char*)taosMemoryCalloc(obj.statusLen, 1);
  ASSERT_NE(obj.status, nullptr);
  strcpy(obj.status, status);

  SSdbRaw* pEncoded = mndXnodeTaskActionEncode(&obj);
  ASSERT_NE(pEncoded, nullptr);

  const int32_t tailLen = sizeof(int64_t) + sizeof(int32_t) + sizeof(int8_t) * 2;
  const int32_t legacyPayloadLen = pEncoded->dataLen - tailLen;
  ASSERT_GT(legacyPayloadLen, 0);
  const int32_t legacyRawDataLen =
      sizeof(SXnodeTaskObj) + kLegacyXnodeReserveSize + obj.nameLen + obj.sourceDsnLen + obj.sinkDsnLen +
      obj.parserLen + obj.reasonLen + obj.statusLen + obj.createdByLen + obj.labelsLen;
  ASSERT_GE(legacyRawDataLen, legacyPayloadLen + tailLen);

  SSdbRaw* pLegacyRaw = sdbAllocRaw(SDB_XNODE_TASK, TSDB_XNODE_VER_NUMBER, legacyRawDataLen);
  ASSERT_NE(pLegacyRaw, nullptr);
  memcpy(pLegacyRaw->pData, pEncoded->pData, legacyPayloadLen);

  const char zeroTail[sizeof(int64_t) + sizeof(int32_t) + sizeof(int8_t)] = {0};
  ASSERT_EQ(memcmp(pLegacyRaw->pData + legacyPayloadLen, zeroTail, sizeof(zeroTail)), 0);

  SSdbRow* pRow = mndXnodeTaskActionDecode(pLegacyRaw);
  ASSERT_NE(pRow, nullptr);
  SXnodeTaskObj* pDecoded = (SXnodeTaskObj*)sdbGetRowObj(pRow);
  ASSERT_NE(pDecoded, nullptr);
  EXPECT_EQ(pDecoded->ownerId, 0);
  EXPECT_EQ(pDecoded->acctId, 0);
  EXPECT_EQ(pDecoded->desiredState, XNODE_TASK_DESIRED_STATE_RUNNING);
  EXPECT_EQ(pDecoded->type, XNODE_TASK_TYPE_NORMAL);
  EXPECT_EQ(pDecoded->executionVersion, 0);
  EXPECT_EQ(pDecoded->planSize, XNODE_PLAN_UNSET);
  SSdbRaw *snapshot = mndXnodeTaskActionEncode(pDecoded);
  ASSERT_NE(snapshot, nullptr);
  EXPECT_EQ(snapshot->sver, TSDB_XNODE_VER_NUMBER);
  sdbFreeRaw(snapshot);

  freeXnodeTaskObj(pDecoded);
  taosMemoryFree(pRow);
  sdbFreeRaw(pLegacyRaw);
  sdbFreeRaw(pEncoded);
  freeXnodeTaskObj(&obj);
}

TEST_F(XnodeProductionTest, LegacyDeletionRequiresExactStatus) {
  const struct {
    const char *stored;
    const char *decoded;
  } cases[] = {{"DELETING", "-"}, {"Deleting", "-"}, {"DELETE_FAILED", "-"},
               {"deleting", "deleting"}, {"delete_failed", "delete_failed"}, {"STOPPED", "stopped"}};
  for (const auto &entry : cases) {
    SXnodeTaskObj task = {};
    task.id = 1;
    task.status = (char *)entry.stored;
    task.statusLen = strlen(entry.stored) + 1;
    task.desiredState = XNODE_TASK_DESIRED_STATE_STOPPED;
    auto *raw = mndXnodeTaskActionEncode(&task);
    ASSERT_NE(raw, nullptr);
    ASSERT_EQ(raw->sver, TSDB_XNODE_VER_NUMBER);
    auto *row = mndXnodeTaskActionDecode(raw);
    ASSERT_NE(row, nullptr);
    auto *decoded = static_cast<SXnodeTaskObj *>(sdbGetRowObj(row));
    ASSERT_NE(decoded, nullptr);
    EXPECT_STREQ(decoded->status, entry.decoded) << entry.stored;
    EXPECT_EQ(decoded->statusLen, static_cast<int32_t>(strlen(entry.decoded) + 1));
    freeXnodeTaskObj(decoded);
    taosMemoryFree(row);
    sdbFreeRaw(raw);
  }
}

TEST_F(XnodeProductionTest, XnodeTaskObj_RealDecode_LegacyTruncatedData) {
  SXnodeTaskObj obj = {0};
  obj.id = 103;
  const char* status = "running";
  obj.statusLen = strlen(status) + 1;
  obj.status = (char*)taosMemoryCalloc(obj.statusLen, 1);
  ASSERT_NE(obj.status, nullptr);
  strcpy(obj.status, status);

  SSdbRaw* pEncoded = mndXnodeTaskActionEncode(&obj);
  ASSERT_NE(pEncoded, nullptr);

  const int32_t tailLen = sizeof(int64_t) + sizeof(int32_t) + sizeof(int8_t) * 2;
  const int32_t legacyPayloadLen = pEncoded->dataLen - tailLen;
  ASSERT_GT(legacyPayloadLen, 0);

  SSdbRaw* pLegacyRaw = sdbAllocRaw(SDB_XNODE_TASK, TSDB_XNODE_VER_NUMBER, legacyPayloadLen);
  ASSERT_NE(pLegacyRaw, nullptr);
  memcpy(pLegacyRaw->pData, pEncoded->pData, legacyPayloadLen);

  SSdbRow* pRow = mndXnodeTaskActionDecode(pLegacyRaw);
  ASSERT_NE(pRow, nullptr);
  SXnodeTaskObj* pDecoded = (SXnodeTaskObj*)sdbGetRowObj(pRow);
  ASSERT_NE(pDecoded, nullptr);
  EXPECT_EQ(pDecoded->ownerId, 0);
  EXPECT_EQ(pDecoded->acctId, 0);
  EXPECT_EQ(pDecoded->desiredState, XNODE_TASK_DESIRED_STATE_RUNNING);
  EXPECT_EQ(pDecoded->type, XNODE_TASK_TYPE_NORMAL);

  freeXnodeTaskObj(pDecoded);
  taosMemoryFree(pRow);
  sdbFreeRaw(pLegacyRaw);
  sdbFreeRaw(pEncoded);
  freeXnodeTaskObj(&obj);
}

TEST_F(XnodeProductionTest, XnodeTaskObj_RealEncodeDecode_WithReason) {
  SXnodeTaskObj obj = {0};
  obj.id = 101;
  obj.via = 2;
  obj.xnodeId = 20;
  obj.createTime = 7777777;
  obj.updateTime = 8888888;
  obj.sourceType = 1;
  obj.sinkType = 2;

  obj.nameLen = 6;
  obj.name = (char*)taosMemoryCalloc(obj.nameLen, 1);
  strcpy(obj.name, "task2");

  obj.sourceDsnLen = 5;
  obj.sourceDsn = (char*)taosMemoryCalloc(obj.sourceDsnLen, 1);
  strcpy(obj.sourceDsn, "src1");

  obj.sinkDsnLen = 6;
  obj.sinkDsn = (char*)taosMemoryCalloc(obj.sinkDsnLen, 1);
  strcpy(obj.sinkDsn, "sink1");

  obj.parserLen = 0;
  obj.parser = nullptr;

  obj.statusLen = 7;
  obj.status = (char*)taosMemoryCalloc(obj.statusLen, 1);
  strcpy(obj.status, "failed");

  obj.reasonLen = 15;
  obj.reason = (char*)taosMemoryCalloc(obj.reasonLen, 1);
  strcpy(obj.reason, "timeout_error");

  SSdbRaw* pRaw = mndXnodeTaskActionEncode(&obj);
  ASSERT_NE(pRaw, nullptr);

  SSdbRow* pRow = mndXnodeTaskActionDecode(pRaw);
  ASSERT_NE(pRow, nullptr);

  SXnodeTaskObj* pDecoded = (SXnodeTaskObj*)sdbGetRowObj(pRow);
  ASSERT_NE(pDecoded, nullptr);
  EXPECT_EQ(pDecoded->reasonLen, obj.reasonLen);
  EXPECT_STREQ(pDecoded->reason, obj.reason);
  EXPECT_STREQ(pDecoded->status, obj.status);

  freeXnodeTaskObj(&obj);
  freeXnodeTaskObj(pDecoded);
  taosMemoryFree(pRow);
  sdbFreeRaw(pRaw);
}

TEST_F(XnodeProductionTest, XnodeTaskObj_RealEncodeDecode_MaxParser) {
  SXnodeTaskObj obj = {0};
  obj.id = 102;
  obj.parserLen = TSDB_XNODE_TASK_PARSER_MAX_LEN + 1;
  obj.parser = (char*)taosMemoryCalloc(obj.parserLen, 1);
  ASSERT_NE(obj.parser, nullptr);
  memset(obj.parser, 'p', TSDB_XNODE_TASK_PARSER_MAX_LEN);

  SSdbRaw* pRaw = mndXnodeTaskActionEncode(&obj);
  ASSERT_NE(pRaw, nullptr);
  SSdbRow* pRow = mndXnodeTaskActionDecode(pRaw);
  ASSERT_NE(pRow, nullptr);

  SXnodeTaskObj* pDecoded = (SXnodeTaskObj*)sdbGetRowObj(pRow);
  ASSERT_NE(pDecoded, nullptr);
  EXPECT_EQ(pDecoded->parserLen, obj.parserLen);
  EXPECT_EQ(memcmp(pDecoded->parser, obj.parser, obj.parserLen), 0);

  freeXnodeTaskObj(&obj);
  freeXnodeTaskObj(pDecoded);
  taosMemoryFree(pRow);
  sdbFreeRaw(pRaw);
}

TEST_F(XnodeProductionTest, XnodeTaskObj_UpdatePropagatesSinkTypeAndLegacyOwner) {
  SXnodeTaskObj oldObj = {0};
  oldObj.sourceType = XNODE_TASK_SOURCE_DSN;
  oldObj.sinkType = XNODE_TASK_SINK_DATABASE;
  oldObj.sinkDsnLen = strlen("target") + 1;
  oldObj.sinkDsn = (char*)taosMemoryCalloc(oldObj.sinkDsnLen, 1);
  ASSERT_NE(oldObj.sinkDsn, nullptr);
  strcpy(oldObj.sinkDsn, "target");

  SXnodeTaskObj newObj = {0};
  newObj.sourceType = XNODE_TASK_SOURCE_TOPIC;
  newObj.sinkType = XNODE_TASK_SINK_DSN;
  newObj.ownerId = 123456;
  newObj.acctId = 42;
  newObj.sinkDsnLen = strlen("taos:///target?bearer_token=token") + 1;
  newObj.sinkDsn = (char*)taosMemoryCalloc(newObj.sinkDsnLen, 1);
  ASSERT_NE(newObj.sinkDsn, nullptr);
  strcpy(newObj.sinkDsn, "taos:///target?bearer_token=token");

  ASSERT_EQ(mndXnodeTaskActionUpdate(nullptr, &oldObj, &newObj), 0);
  EXPECT_EQ(oldObj.sourceType, XNODE_TASK_SOURCE_TOPIC);
  EXPECT_EQ(oldObj.sinkType, XNODE_TASK_SINK_DSN);
  EXPECT_EQ(oldObj.ownerId, 123456);
  EXPECT_EQ(oldObj.acctId, 42);
  EXPECT_STREQ(oldObj.sinkDsn, "taos:///target?bearer_token=token");

  freeXnodeTaskObj(&oldObj);
  freeXnodeTaskObj(&newObj);
}

TEST_F(XnodeProductionTest, XnodeTaskObj_LegacyDatabaseSinkIsDetectedByContent) {
  struct {
    int32_t     sinkType;
    const char* sink;
    bool        legacy;
  } cases[] = {
      {XNODE_TASK_SINK_DATABASE, "target", true},
      // Stale sinkType next to a bare database name.
      {XNODE_TASK_SINK_DSN, "target", true},
      // Stale sinkType next to a complete DSN: must never be rewritten as a database name.
      {XNODE_TASK_SINK_DATABASE, "taos://root:taosdata@localhost:6030/target", false},
      {XNODE_TASK_SINK_DATABASE, "local:/tmp/backup", false},
      {XNODE_TASK_SINK_DSN, "taos:///target?bearer_token=token&subject_encoded=true", false},
      {XNODE_TASK_SINK_DATABASE, "", false},
  };

  for (const auto& c : cases) {
    SXnodeTaskObj obj = {0};
    obj.sinkType = c.sinkType;
    obj.sinkDsn = const_cast<char*>(c.sink);
    obj.sinkDsnLen = strlen(c.sink) + 1;
    EXPECT_EQ(mndXnodeIsLegacyDatabaseSink(&obj), c.legacy) << c.sink;
  }

  SXnodeTaskObj empty = {0};
  EXPECT_FALSE(mndXnodeIsLegacyDatabaseSink(&empty));
}

// The encoded forms are the ones the taosX subject decoder is tested against in
// taos-xservice/crates/utils/src/dsn.rs, so both sides stay inverse to each other.
TEST_F(XnodeProductionTest, XnodeTaskObj_DsnPartEncodingMatchesTaosxDecoder) {
  struct {
    const char* raw;
    const char* encoded;
  } cases[] = {
      {"target_db", "target_db"},
      {"Az09-._~", "Az09-._~"},
      {"db-中文?part/100%#", "db-%E4%B8%AD%E6%96%87%3Fpart%2F100%25%23"},
      {"db%41", "db%2541"},
      {"a b&c=d:e@f+g", "a%20b%26c%3Dd%3Ae%40f%2Bg"},
  };

  for (const auto& c : cases) {
    int32_t rawLen = strlen(c.raw);
    int32_t encodedLen = 0;
    ASSERT_EQ(mndXnodeEncodedDsnPartLen(c.raw, rawLen, &encodedLen), 0) << c.raw;
    ASSERT_EQ(encodedLen, (int32_t)strlen(c.encoded)) << c.raw;

    char    encoded[128] = {0};
    int32_t offset = 0;
    mndXnodeEncodeDsnPart(encoded, &offset, c.raw, rawLen);
    EXPECT_EQ(offset, encodedLen) << c.raw;
    EXPECT_STREQ(encoded, c.encoded) << c.raw;
  }

  int32_t encodedLen = 0;
  EXPECT_EQ(mndXnodeEncodedDsnPartLen("", 0, &encodedLen), TSDB_CODE_INVALID_PARA);
  std::string tooLong(TSDB_XNODE_TASK_SINK_LEN + 1, 'a');
  EXPECT_EQ(mndXnodeEncodedDsnPartLen(tooLong.c_str(), tooLong.size(), &encodedLen), TSDB_CODE_PAR_VALUE_TOO_LONG);
}

TEST_F(XnodeProductionTest, XnodeTaskObj_UpdatePreservesExistingOwner) {
  SXnodeTaskObj oldObj = {0};
  oldObj.ownerId = 123456;
  oldObj.acctId = 42;
  SXnodeTaskObj newObj = {0};
  newObj.ownerId = 654321;
  newObj.acctId = 24;

  ASSERT_EQ(mndXnodeTaskActionUpdate(nullptr, &oldObj, &newObj), 0);
  EXPECT_EQ(oldObj.ownerId, 123456);
  EXPECT_EQ(oldObj.acctId, 42);
}

// ========== SXnodeJobObj Production Tests ==========

TEST_F(XnodeProductionTest, XnodeJobObj_RealEncodeDecode_Complete) {
  SXnodeJobObj obj = {0};
  obj.id = 200;
  obj.taskId = 100;
  obj.via = 1;
  obj.xnodeId = 10;
  obj.createTime = 3333333;
  obj.updateTime = 4444444;
  obj.desiredState = XNODE_TASK_DESIRED_STATE_RUNNING;

  obj.configLen = 30;
  obj.config = (char*)taosMemoryCalloc(obj.configLen, 1);
  strcpy(obj.config, "{\"threads\": 4, \"batch\": 10}");

  obj.statusLen = 8;
  obj.status = (char*)taosMemoryCalloc(obj.statusLen, 1);
  strcpy(obj.status, "running");

  obj.reasonLen = 0;
  obj.reason = nullptr;

  // Use REAL production encode
  SSdbRaw* pRaw = mndXnodeJobActionEncode(&obj);
  ASSERT_NE(pRaw, nullptr);
  EXPECT_EQ(pRaw->type, SDB_XNODE_JOB);

  // Use REAL production decode
  SSdbRow* pRow = mndXnodeJobActionDecode(pRaw);
  ASSERT_NE(pRow, nullptr);

  SXnodeJobObj* pDecoded = (SXnodeJobObj*)sdbGetRowObj(pRow);
  ASSERT_NE(pDecoded, nullptr);

  // Verify
  EXPECT_EQ(pDecoded->id, obj.id);
  EXPECT_EQ(pDecoded->taskId, obj.taskId);
  EXPECT_EQ(pDecoded->via, obj.via);
  EXPECT_EQ(pDecoded->xnodeId, obj.xnodeId);
  EXPECT_EQ(pDecoded->configLen, obj.configLen);
  EXPECT_STREQ(pDecoded->config, obj.config);
  EXPECT_EQ(pDecoded->statusLen, obj.statusLen);
  EXPECT_STREQ(pDecoded->status, obj.status);
  EXPECT_EQ(pDecoded->createTime, obj.createTime);
  EXPECT_EQ(pDecoded->updateTime, obj.updateTime);
  EXPECT_EQ(pDecoded->desiredState, obj.desiredState);

  freeXnodeJobObj(&obj);
  freeXnodeJobObj(pDecoded);
  taosMemoryFree(pRow);
  sdbFreeRaw(pRaw);
}

TEST_F(XnodeProductionTest, XnodeJobObj_RealDecode_LegacyAllocatedData) {
  SXnodeJobObj obj = {0};
  obj.id = 203;
  obj.taskId = 103;
  const char* status = "running";
  obj.statusLen = strlen(status) + 1;
  obj.status = (char*)taosMemoryCalloc(obj.statusLen, 1);
  ASSERT_NE(obj.status, nullptr);
  strcpy(obj.status, status);

  SSdbRaw* pEncoded = mndXnodeJobActionEncode(&obj);
  ASSERT_NE(pEncoded, nullptr);

  const int32_t tailLen = sizeof(int8_t);
  const int32_t legacyPayloadLen = pEncoded->dataLen - tailLen;
  ASSERT_GT(legacyPayloadLen, 0);
  // Base-version job encoding allocated sizeof(SXnodeJobObj) + reserve + string
  // lengths without SDB_SET_DATALEN. Recreate that zero-filled slack so this
  // test exercises the real legacy decode path instead of the exact-truncate
  // branch.
  const int32_t legacyReserveSize = kLegacyXnodeReserveSize;
  const int32_t legacyRawDataLen =
      sizeof(SXnodeJobObj) + legacyReserveSize + obj.configLen + obj.reasonLen + obj.statusLen;
  ASSERT_GE(legacyRawDataLen, legacyPayloadLen + tailLen);
  SSdbRaw* pLegacyRaw = sdbAllocRaw(SDB_XNODE_JOB, TSDB_XNODE_VER_NUMBER, legacyRawDataLen);
  ASSERT_NE(pLegacyRaw, nullptr);
  memcpy(pLegacyRaw->pData, pEncoded->pData, legacyPayloadLen);

  SSdbRow* pRow = mndXnodeJobActionDecode(pLegacyRaw);
  ASSERT_NE(pRow, nullptr);
  SXnodeJobObj* pDecoded = (SXnodeJobObj*)sdbGetRowObj(pRow);
  ASSERT_NE(pDecoded, nullptr);
  EXPECT_EQ(pDecoded->desiredState, XNODE_TASK_DESIRED_STATE_RUNNING);
  EXPECT_EQ(pDecoded->executionVersion, 0);
  SSdbRaw *snapshot = mndXnodeJobActionEncode(pDecoded);
  ASSERT_NE(snapshot, nullptr);
  EXPECT_EQ(snapshot->sver, TSDB_XNODE_VER_NUMBER);
  sdbFreeRaw(snapshot);

  freeXnodeJobObj(pDecoded);
  taosMemoryFree(pRow);
  sdbFreeRaw(pLegacyRaw);
  sdbFreeRaw(pEncoded);
  freeXnodeJobObj(&obj);
}

TEST_F(XnodeProductionTest, XnodeJobObj_RealEncodeDecode_WithReason) {
  SXnodeJobObj obj = {0};
  obj.id = 201;
  obj.taskId = 101;
  obj.via = 2;
  obj.xnodeId = 20;
  obj.createTime = 5555555;
  obj.updateTime = 6666666;

  obj.configLen = 20;
  obj.config = (char*)taosMemoryCalloc(obj.configLen, 1);
  strcpy(obj.config, "{\"retry\": true}");

  obj.statusLen = 7;
  obj.status = (char*)taosMemoryCalloc(obj.statusLen, 1);
  strcpy(obj.status, "failed");

  obj.reasonLen = 18;
  obj.reason = (char*)taosMemoryCalloc(obj.reasonLen, 1);
  strcpy(obj.reason, "connection_error");

  SSdbRaw* pRaw = mndXnodeJobActionEncode(&obj);
  ASSERT_NE(pRaw, nullptr);

  SSdbRow* pRow = mndXnodeJobActionDecode(pRaw);
  ASSERT_NE(pRow, nullptr);

  SXnodeJobObj* pDecoded = (SXnodeJobObj*)sdbGetRowObj(pRow);
  ASSERT_NE(pDecoded, nullptr);
  EXPECT_EQ(pDecoded->reasonLen, obj.reasonLen);
  EXPECT_STREQ(pDecoded->reason, obj.reason);

  freeXnodeJobObj(&obj);
  freeXnodeJobObj(pDecoded);
  taosMemoryFree(pRow);
  sdbFreeRaw(pRaw);
}

TEST_F(XnodeProductionTest, XnodeJobObj_RealEncodeDecode_MaxConfig) {
  SXnodeJobObj obj = {0};
  obj.id = 202;
  obj.taskId = 102;
  obj.configLen = TSDB_XNODE_TASK_JOB_CONFIG_MAX_LEN + 1;
  obj.config = (char*)taosMemoryCalloc(obj.configLen, 1);
  ASSERT_NE(obj.config, nullptr);
  memset(obj.config, 'c', TSDB_XNODE_TASK_JOB_CONFIG_MAX_LEN);
  obj.config[TSDB_XNODE_TASK_JOB_CONFIG_MAX_LEN / 2] = '\0';

  SSdbRaw* pRaw = mndXnodeJobActionEncode(&obj);
  ASSERT_NE(pRaw, nullptr);
  SSdbRow* pRow = mndXnodeJobActionDecode(pRaw);
  ASSERT_NE(pRow, nullptr);

  SXnodeJobObj* pDecoded = (SXnodeJobObj*)sdbGetRowObj(pRow);
  ASSERT_NE(pDecoded, nullptr);
  EXPECT_EQ(pDecoded->configLen, obj.configLen);
  EXPECT_EQ(memcmp(pDecoded->config, obj.config, obj.configLen), 0);

  SColumnInfoData column =
      createColumnInfoData(TSDB_DATA_TYPE_BLOB, TSDB_XNODE_TASK_JOB_CONFIG_SHOW_MAX_LEN + BLOBSTR_HEADER_SIZE, 1);
  ASSERT_EQ(colInfoDataEnsureCapacity(&column, 3, true), TSDB_CODE_SUCCESS);
  ASSERT_EQ(mndSetXnodeBlobColumn(&column, 0, pDecoded->config, pDecoded->configLen),
            TSDB_CODE_SUCCESS);

  const char* materialized = colDataGetData(&column, 0);
  ASSERT_NE(materialized, nullptr);
  EXPECT_EQ(blobDataLen(materialized), TSDB_XNODE_TASK_JOB_CONFIG_MAX_LEN);
  EXPECT_EQ(memcmp(blobDataVal(materialized), obj.config, TSDB_XNODE_TASK_JOB_CONFIG_MAX_LEN), 0);

  const char empty[] = "";
  ASSERT_EQ(mndSetXnodeBlobColumn(&column, 1, empty, sizeof(empty)), TSDB_CODE_SUCCESS);
  EXPECT_FALSE(colDataIsNull_s(&column, 1));
  EXPECT_EQ(blobDataLen(colDataGetData(&column, 1)), 0);

  ASSERT_EQ(mndSetXnodeBlobColumn(&column, 2, nullptr, 0), TSDB_CODE_SUCCESS);
  EXPECT_TRUE(colDataIsNull_s(&column, 2));

  colDataDestroy(&column);
  freeXnodeJobObj(&obj);
  freeXnodeJobObj(pDecoded);
  taosMemoryFree(pRow);
  sdbFreeRaw(pRaw);
}

TEST_F(XnodeProductionTest, XnodeBlobColumn_TrimsLegacyTrailingNuls) {
  SColumnInfoData column = createColumnInfoData(TSDB_DATA_TYPE_BLOB, 64, 1);
  ASSERT_EQ(colInfoDataEnsureCapacity(&column, 2, true), TSDB_CODE_SUCCESS);

  const char legacyParser[] = {'{', '"', 'p', '"', ':', '1', '}', '\0', '\0', '\0'};
  ASSERT_EQ(mndSetXnodeBlobColumn(&column, 0, legacyParser, sizeof(legacyParser)), TSDB_CODE_SUCCESS);
  EXPECT_EQ(blobDataLen(colDataGetData(&column, 0)), 7);
  EXPECT_EQ(memcmp(blobDataVal(colDataGetData(&column, 0)), legacyParser, 7), 0);

  const char embeddedNul[] = {'a', '\0', 'b', '\0', '\0'};
  ASSERT_EQ(mndSetXnodeBlobColumn(&column, 1, embeddedNul, sizeof(embeddedNul)), TSDB_CODE_SUCCESS);
  EXPECT_EQ(blobDataLen(colDataGetData(&column, 1)), 3);
  EXPECT_EQ(memcmp(blobDataVal(colDataGetData(&column, 1)), embeddedNul, 3), 0);

  colDataDestroy(&column);
}

// ========== SXnodeUserPassObj Production Tests ==========

TEST_F(XnodeProductionTest, XnodeUserPassObj_RealEncodeDecode_Complete) {
  SXnodeUserPassObj obj = {0};
  obj.id = 300;
  obj.createTime = 7777777;
  obj.updateTime = 8888888;

  obj.userLen = 10;
  obj.user = (char*)taosMemoryCalloc(obj.userLen, 1);
  strcpy(obj.user, "testuser1");

  obj.passLen = 15;
  obj.pass = (char*)taosMemoryCalloc(obj.passLen, 1);
  strcpy(obj.pass, "securepass123");

  // Use REAL production encode
  SSdbRaw* pRaw = mndXnodeUserPassActionEncode(&obj);
  ASSERT_NE(pRaw, nullptr);
  EXPECT_EQ(pRaw->type, SDB_XNODE_USER_PASS);

  // Use REAL production decode
  SSdbRow* pRow = mndXnodeUserPassActionDecode(pRaw);
  ASSERT_NE(pRow, nullptr);

  SXnodeUserPassObj* pDecoded = (SXnodeUserPassObj*)sdbGetRowObj(pRow);
  ASSERT_NE(pDecoded, nullptr);

  // Verify
  EXPECT_EQ(pDecoded->id, obj.id);
  EXPECT_EQ(pDecoded->userLen, obj.userLen);
  EXPECT_STREQ(pDecoded->user, obj.user);
  EXPECT_EQ(pDecoded->passLen, obj.passLen);
  EXPECT_STREQ(pDecoded->pass, obj.pass);
  EXPECT_EQ(pDecoded->createTime, obj.createTime);
  EXPECT_EQ(pDecoded->updateTime, obj.updateTime);

  freeXnodeUserPassObj(&obj);
  freeXnodeUserPassObj(pDecoded);
  taosMemoryFree(pRow);
  sdbFreeRaw(pRaw);
}

TEST_F(XnodeProductionTest, XnodeUserPassObj_RealEncodeDecode_EmptyFields) {
  SXnodeUserPassObj obj = {0};
  obj.id = 301;
  obj.userLen = 0;
  obj.user = nullptr;
  obj.passLen = 0;
  obj.pass = nullptr;
  obj.createTime = 1111111;
  obj.updateTime = 2222222;

  SSdbRaw* pRaw = mndXnodeUserPassActionEncode(&obj);
  ASSERT_NE(pRaw, nullptr);

  SSdbRow* pRow = mndXnodeUserPassActionDecode(pRaw);
  ASSERT_NE(pRow, nullptr);

  SXnodeUserPassObj* pDecoded = (SXnodeUserPassObj*)sdbGetRowObj(pRow);
  ASSERT_NE(pDecoded, nullptr);
  EXPECT_EQ(pDecoded->id, obj.id);
  EXPECT_EQ(pDecoded->userLen, 0);
  EXPECT_EQ(pDecoded->user, nullptr);
  EXPECT_EQ(pDecoded->passLen, 0);
  EXPECT_EQ(pDecoded->pass, nullptr);

  freeXnodeUserPassObj(pDecoded);
  taosMemoryFree(pRow);
  sdbFreeRaw(pRaw);
}

TEST_F(XnodeProductionTest, XnodeUserPassObj_RealEncodeDecode_LongCredentials) {
  SXnodeUserPassObj obj = {0};
  obj.id = 302;
  obj.createTime = 3333333;
  obj.updateTime = 4444444;

  obj.userLen = 64;
  obj.user = (char*)taosMemoryCalloc(obj.userLen, 1);
  memset(obj.user, 'u', obj.userLen - 1);
  obj.user[obj.userLen - 1] = '\0';

  obj.passLen = 128;
  obj.pass = (char*)taosMemoryCalloc(obj.passLen, 1);
  memset(obj.pass, 'p', obj.passLen - 1);
  obj.pass[obj.passLen - 1] = '\0';

  SSdbRaw* pRaw = mndXnodeUserPassActionEncode(&obj);
  ASSERT_NE(pRaw, nullptr);

  SSdbRow* pRow = mndXnodeUserPassActionDecode(pRaw);
  ASSERT_NE(pRow, nullptr);

  SXnodeUserPassObj* pDecoded = (SXnodeUserPassObj*)sdbGetRowObj(pRow);
  ASSERT_NE(pDecoded, nullptr);
  EXPECT_EQ(pDecoded->userLen, obj.userLen);
  EXPECT_EQ(memcmp(pDecoded->user, obj.user, obj.userLen), 0);
  EXPECT_EQ(pDecoded->passLen, obj.passLen);
  EXPECT_EQ(memcmp(pDecoded->pass, obj.pass, obj.passLen), 0);

  freeXnodeUserPassObj(&obj);
  freeXnodeUserPassObj(pDecoded);
  taosMemoryFree(pRow);
  sdbFreeRaw(pRaw);
}

// ========== Edge Cases and Error Handling ==========

TEST_F(XnodeProductionTest, TaskUpdateDesiredStateOnlyKeepsOtherFields) {
  SXnodeTaskObj oldObj = {0};
  oldObj.id = 42;
  oldObj.name = (char*)"legacy-task";
  oldObj.nameLen = (int32_t)strlen(oldObj.name) + 1;
  oldObj.sourceDsn = (char*)"taos://localhost/db";
  oldObj.sourceDsnLen = (int32_t)strlen(oldObj.sourceDsn) + 1;
  oldObj.sinkDsn = (char*)"taos://localhost/out";
  oldObj.sinkDsnLen = (int32_t)strlen(oldObj.sinkDsn) + 1;

  SMUpdateXnodeTaskReq updateReq = {0};
  updateReq.tid = 42;

  char* mergedSource = nullptr;
  char* mergedSink = nullptr;
  int32_t mergedSourceLen = 0;
  int32_t mergedSinkLen = 0;

  int32_t code = mndXnodeMergeUpdateTaskSixStar(&oldObj, &updateReq, &mergedSource, &mergedSourceLen, &mergedSink,
                                                &mergedSinkLen);

  EXPECT_EQ(code, TSDB_CODE_SUCCESS);
  EXPECT_EQ(mergedSource, nullptr);
  EXPECT_EQ(mergedSink, nullptr);
  EXPECT_EQ(mergedSourceLen, 0);
  EXPECT_EQ(mergedSinkLen, 0);
}

TEST_F(XnodeProductionTest, AllObjects_NullEncodeInput) {
  // Test that encode functions handle nullptr gracefully
  EXPECT_EQ(mndXnodeActionEncode(nullptr), nullptr);
  EXPECT_EQ(mndXnodeTaskActionEncode(nullptr), nullptr);
  EXPECT_EQ(mndXnodeJobActionEncode(nullptr), nullptr);
  EXPECT_EQ(mndXnodeUserPassActionEncode(nullptr), nullptr);
}

TEST_F(XnodeProductionTest, AllObjects_NullDecodeInput) {
  // Test that decode functions handle nullptr gracefully
  EXPECT_EQ(mndXnodeActionDecode(nullptr), nullptr);
  EXPECT_EQ(mndXnodeTaskActionDecode(nullptr), nullptr);
  EXPECT_EQ(mndXnodeJobActionDecode(nullptr), nullptr);
  EXPECT_EQ(mndXnodeUserPassActionDecode(nullptr), nullptr);
}

TEST_F(XnodeProductionTest, MultipleObjects_Sequential) {
  // Test encoding/decoding multiple objects sequentially
  std::vector<SSdbRaw*> rawList;
  std::vector<SSdbRow*> rowList;

  // Create 10 XnodeObj objects
  for (int i = 0; i < 10; i++) {
    SXnodeObj obj = {0};
    obj.id = i;
    obj.urlLen = 15;
    obj.url = (char*)taosMemoryCalloc(obj.urlLen, 1);
    snprintf(obj.url, obj.urlLen, "xnode%d:6051", i);
    obj.statusLen = 7;
    obj.status = (char*)taosMemoryCalloc(obj.statusLen, 1);
    strcpy(obj.status, "online");
    obj.createTime = 1000000 + i;
    obj.updateTime = 2000000 + i;

    SSdbRaw* pRaw = mndXnodeActionEncode(&obj);
    ASSERT_NE(pRaw, nullptr);
    rawList.push_back(pRaw);

    freeXnodeObj(&obj);
  }

  // Decode all objects
  for (auto pRaw : rawList) {
    SSdbRow* pRow = mndXnodeActionDecode(pRaw);
    ASSERT_NE(pRow, nullptr);
    rowList.push_back(pRow);
  }

  // Verify
  for (size_t i = 0; i < rowList.size(); i++) {
    SXnodeObj* pObj = (SXnodeObj*)sdbGetRowObj(rowList[i]);
    ASSERT_NE(pObj, nullptr);
    EXPECT_EQ(pObj->id, (int)i);
    freeXnodeObj(pObj);
  }

  // Cleanup
  for (auto pRaw : rawList) sdbFreeRaw(pRaw);
  for (auto pRow : rowList) taosMemoryFree(pRow);
}

// Real-path credential validation tests: these call the production decoder and
// mndXnode.c handlers linked into libmnode instead of restating their logic.
static SXnodeOpt fakeStartCapturedOption = {};
static int32_t   fakeStartOpenCalls = 0;

static int32_t fakeStartCaptureOpenXnd(const SXnodeOpt* pOption) {
  fakeStartCapturedOption = *pOption;
  ++fakeStartOpenCalls;
  return TSDB_CODE_SUCCESS;
}

TEST_F(XnodeCreateHandlerTest, CreateRejectsMalformedCredentialsInProductionDecoder) {
  // userLen/passLen include the trailing NUL, so TSDB_USER_LEN / TSDB_USER_PASSWORD_LONGLEN
  // bytes of string content encode to one byte over the accepted limit.
  char overlongUser[TSDB_USER_LEN + 1] = {};
  memset(overlongUser, 'u', sizeof(overlongUser) - 1);
  char overlongPass[TSDB_USER_PASSWORD_LONGLEN + 1] = {};
  memset(overlongPass, 'p', sizeof(overlongPass) - 1);

  auto expectDecodeReject = [&](SMCreateXnodeReq* create) {
    create->url = (char*)"http://x:1";
    create->urlLen = (int32_t)strlen(create->url) + 1;
    EXPECT_EQ(ProcessControl(TDMT_MND_CREATE_XNODE, create, tSerializeSMCreateXnodeReq),
              TSDB_CODE_INVALID_MSG);
  };

  SMCreateXnodeReq userOnly = {};
  userOnly.user = (char*)"root";
  userOnly.userLen = (int32_t)strlen(userOnly.user) + 1;
  expectDecodeReject(&userOnly);

  SMCreateXnodeReq passOnly = {};
  passOnly.pass = (char*)"taosdata";
  passOnly.passLen = (int32_t)strlen(passOnly.pass) + 1;
  expectDecodeReject(&passOnly);

  SMCreateXnodeReq userOverlong = {};
  userOverlong.user = overlongUser;
  userOverlong.userLen = (int32_t)strlen(overlongUser) + 1;
  userOverlong.pass = (char*)"taosdata";
  userOverlong.passLen = (int32_t)strlen(userOverlong.pass) + 1;
  expectDecodeReject(&userOverlong);

  SMCreateXnodeReq passOverlong = {};
  passOverlong.user = (char*)"root";
  passOverlong.userLen = (int32_t)strlen(passOverlong.user) + 1;
  passOverlong.pass = overlongPass;
  passOverlong.passLen = (int32_t)strlen(overlongPass) + 1;
  expectDecodeReject(&passOverlong);
}

TEST_F(XnodeCreateHandlerTest, UpdateRejectsMalformedCredentialsInProductionDecoder) {
  // UPDATE CowStr lengths exclude the trailing NUL: TSDB_USER_LEN /
  // TSDB_USER_PASSWORD_LONGLEN bytes already hit the rejected boundary.
  char overlongUser[TSDB_USER_LEN + 1] = {};
  memset(overlongUser, 'u', sizeof(overlongUser) - 1);
  char overlongPass[TSDB_USER_PASSWORD_LONGLEN + 1] = {};
  memset(overlongPass, 'p', sizeof(overlongPass) - 1);

  auto expectDecodeReject = [&](SMUpdateXnodeReq* update) {
    update->id = 1;
    EXPECT_EQ(ProcessControl(TDMT_MND_UPDATE_XNODE, update, tSerializeSMUpdateXnodeReq),
              TSDB_CODE_MND_XNODE_INVALID_MSG);
  };

  SMUpdateXnodeReq userOnly = {};
  userOnly.user = xCreateCowStr((int32_t)strlen("root"), (char*)"root", false);
  expectDecodeReject(&userOnly);

  SMUpdateXnodeReq passOnly = {};
  passOnly.pass = xCreateCowStr((int32_t)strlen("taosdata"), (char*)"taosdata", false);
  expectDecodeReject(&passOnly);

  SMUpdateXnodeReq userOverlong = {};
  userOverlong.user = xCreateCowStr((int32_t)strlen(overlongUser), overlongUser, false);
  userOverlong.pass = xCreateCowStr((int32_t)strlen("taosdata"), (char*)"taosdata", false);
  expectDecodeReject(&userOverlong);

  SMUpdateXnodeReq passOverlong = {};
  passOverlong.user = xCreateCowStr((int32_t)strlen("root"), (char*)"root", false);
  passOverlong.pass = xCreateCowStr((int32_t)strlen(overlongPass), overlongPass, false);
  expectDecodeReject(&passOverlong);
}

TEST_F(XnodeCreateHandlerTest, PasswordFormatRejectsNullPassword) {
  EXPECT_EQ(xnodeCheckPasswordFmt(nullptr), TSDB_CODE_MND_INVALID_PASS_FORMAT);
}

TEST_F(XnodeCreateHandlerTest, StartXnodedClampsTruncatedUserPassLength) {
  Stub st;
  st.set(mndOpenXnd, fakeStartCaptureOpenXnd);

  fakeStartOpenCalls = 0;
  fakeStartCapturedOption = {};
  EXPECT_EQ(mndStartXnoded(&node_, "root", "taosdata", nullptr), TSDB_CODE_SUCCESS);
  EXPECT_EQ(fakeStartOpenCalls, 1);
  EXPECT_EQ(fakeStartCapturedOption.upLen, 13);
  EXPECT_STREQ(fakeStartCapturedOption.userPass, "root:taosdata");

  char user[1001];
  memset(user, 'u', sizeof(user) - 1);
  user[sizeof(user) - 1] = '\0';
  char pass[1001];
  memset(pass, 'p', sizeof(pass) - 1);
  pass[sizeof(pass) - 1] = '\0';

  fakeStartOpenCalls = 0;
  fakeStartCapturedOption = {};
  EXPECT_EQ(mndStartXnoded(&node_, user, pass, nullptr), TSDB_CODE_SUCCESS);
  EXPECT_EQ(fakeStartOpenCalls, 1);
  EXPECT_EQ(fakeStartCapturedOption.upLen, XNODE_USER_PASS_LEN - 1);
  EXPECT_EQ(strlen(fakeStartCapturedOption.userPass), (size_t)(XNODE_USER_PASS_LEN - 1));
  EXPECT_EQ(fakeStartCapturedOption.userPass[XNODE_USER_PASS_LEN - 1], '\0');
}
