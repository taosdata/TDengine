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
#include <cstdint>
#include <cstring>
#include <deque>
#include <fstream>
#include <iterator>
#include <memory>
#include <string>
#include <vector>

extern "C" {
#include <cJSON.h>
#include "mndDef.h"
#include "mndInt.h"
#include "mndPrivilege.h"
#include "mndSync.h"
#include "mndToken.h"
#include "mndTrans.h"
#include "mndUser.h"
#include "mndXnode.h"
#include "sdb.h"
#include "taoserror.h"
#include "tglobal.h"
#include "tjson.h"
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
SSdbRaw* mndXnodeAgentActionEncode(SXnodeAgentObj* pObj);

SSdbRaw* mndXnodeUserPassActionEncode(SXnodeUserPassObj* pObj);
SSdbRow* mndXnodeUserPassActionDecode(SSdbRaw* pRaw);

int32_t mndXnodeMergeUpdateTaskSixStar(const SXnodeTaskObj* pOld, const SMUpdateXnodeTaskReq* pUpdate,
                                       char** ppMergedSource, int32_t* pMergedSourceLen, char** ppMergedSink,
                                       int32_t* pMergedSinkLen);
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
  mndTransRefresh(node, trans);
  mndReleaseTrans(node, trans);
  return TSDB_CODE_SUCCESS;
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
  }

  void TearDown() override {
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
  Stub stub_;
};

TEST_F(XnodeDeletionTransactionTest, DeletionStateIsAppliedBeforeReturnAndRepeatedDropClearsFailure) {
  const int64_t previousUpdate = task_->updateTime;
  ASSERT_EQ(mndXnodePersistDeletionStatus(&node_, task_, "deleting", ""), TSDB_CODE_SUCCESS);
  EXPECT_GT(task_->updateTime, previousUpdate);
  EXPECT_EQ(task_->desiredState, XNODE_TASK_DESIRED_STATE_STOPPED);
  EXPECT_STREQ(task_->status, "deleting");
  EXPECT_STREQ(task_->reason, "");
  EXPECT_GE(deletionProposalCalls, 2);
  ASSERT_EQ(mndXnodePersistDeletionStatus(&node_, task_, "delete_failed", "request failed"), TSDB_CODE_SUCCESS);
  EXPECT_STREQ(task_->status, "delete_failed");
  EXPECT_STREQ(task_->reason, "request failed");
  ASSERT_EQ(mndXnodePersistDeletionStatus(&node_, task_, "deleting", ""), TSDB_CODE_SUCCESS);
  EXPECT_STREQ(task_->status, "deleting");
  EXPECT_STREQ(task_->reason, "");
}

TEST_F(XnodeDeletionTransactionTest, FailedInitialProposalPreservesRunningTask) {
  deletionFailProposal = 1;
  EXPECT_EQ(mndXnodePersistDeletionStatus(&node_, task_, "deleting", ""), TSDB_CODE_MND_TRANS_SYNC_TIMEOUT);
  EXPECT_STREQ(task_->status, "running");
  EXPECT_STREQ(task_->reason, "old reason");
  EXPECT_EQ(task_->desiredState, XNODE_TASK_DESIRED_STATE_RUNNING);
}

TEST_F(XnodeDeletionTransactionTest, FailedCommitProposalIsNotReportedAsPersisted) {
  deletionFailProposal = 2;
  EXPECT_NE(mndXnodePersistDeletionStatus(&node_, task_, "deleting", ""), TSDB_CODE_SUCCESS);
  EXPECT_STREQ(task_->status, "running");
  EXPECT_EQ(task_->desiredState, XNODE_TASK_DESIRED_STATE_RUNNING);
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
  bool leader = true;
  std::deque<QueuedXnodeCreateRequest> queued;
  EQueueType activeQueue = kXnodeCallWorker;
  EQueueType transactionQueue = XNODE_TASK_CHECK_QUEUE;
  EQueueType tokenQueue = XNODE_TASK_CHECK_QUEUE;
  EQueueType taskCheckQueue = WRITE_QUEUE;
  EQueueType targetCheckQueue = WRITE_QUEUE;
  int32_t taskChecks = 0;
  int32_t targetChecks = 0;
  int32_t tokenCreates = 0;
  int32_t transactions = 0;
};

static XnodeCreateHandlerHarness *activeXnodeCreateHarness = nullptr;
static SUserObj fakeXnodeCreateUser = {};

static bool fakeXnodeLeader(SMnode *) { return activeXnodeCreateHarness->leader; }

static int32_t runFakeXnodeWrite(void *mgmt, FMndXnodeWrite writeFp, void *arg) {
  auto *harness = static_cast<XnodeCreateHandlerHarness *>(mgmt);
  EQueueType caller = harness->activeQueue;
  EXPECT_NE(caller, WRITE_QUEUE);
  ++harness->writes;
  harness->activeQueue = WRITE_QUEUE;
  terrno = 0;
  int32_t code = writeFp(harness->node, arg);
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

static int32_t captureXnodeTaskCheck(EXnodedOp op, const char *, SXnodedRequestTarget target, int64_t, const char *,
                                     SRpcMsg *, SJson **out) {
  activeXnodeCreateHarness->writesAtHttp = activeXnodeCreateHarness->writes;
  if (op == XNODED_AGENT_DROP || op == XNODED_REBALANCE_MANUAL) {
    return handleXnodedResponse(op, "bad_private_payload", nullptr, op == XNODED_AGENT_DROP ? 409 : 200, true, target);
  }
  if (op == XNODED_TARGET_CHECK) {
    ++activeXnodeCreateHarness->targetChecks;
    activeXnodeCreateHarness->targetCheckQueue = activeXnodeCreateHarness->activeQueue;
    return handleXnodedResponse(op, R"({"conflict":false})", nullptr, 200, true, target, out);
  } else {
    ++activeXnodeCreateHarness->taskChecks;
    activeXnodeCreateHarness->taskCheckQueue = activeXnodeCreateHarness->activeQueue;
    if (activeXnodeCreateHarness->taskCheckError != 0) {
      TAOS_RETURN(activeXnodeCreateHarness->taskCheckError);
    }
  }
  TAOS_RETURN(TSDB_CODE_SUCCESS);
}

static STrans *captureXnodeCreateTransaction(SMnode *, ETrnPolicy, ETrnConflct, const SRpcMsg *, const char *) {
  ++activeXnodeCreateHarness->transactions;
  activeXnodeCreateHarness->transactionQueue = activeXnodeCreateHarness->activeQueue;
  terrno = activeXnodeCreateHarness->transactionError;
  return nullptr;
}

class XnodeCreateHandlerTest : public ::testing::Test {
 protected:
  void SetUp() override {
    savedErrno_ = terrno;
    SSdbOpt options = {};
    options.path = TD_TMP_DIR_PATH "xnode_create_handler";
    options.pMnode = &node_;
    taosRemoveDir(options.path);
    node_.deploy = true;
    node_.pSdb = sdbInit(&options);
    ASSERT_NE(node_.pSdb, nullptr);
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
    node_.msgCb.putToQueueFp = captureXnodeCreateQueue;
    node_.runXnodeWrite = runFakeXnodeWrite;
    harness_.node = &node_;
    activeXnodeCreateHarness = &harness_;
    stub_.set(mndIsLeader, fakeXnodeLeader);
    stub_.set(mndAcquireUser, acquireFakeXnodeCreateUser);
    stub_.set(mndReleaseUser, releaseFakeXnodeCreateUser);
    stub_.set(mndXnodeEnsureUserTaskToken, createFakeXnodeTaskToken);
    stub_.set(mndXnodedRequest, captureXnodeTaskCheck);
    stub_.set(mndTransCreate, captureXnodeCreateTransaction);
  }

  void TearDown() override {
    stub_.reset(mndIsLeader);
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

  void SeedTask(int8_t type, const char *sink, const char *name = "control-task") {
    SXnodeTaskObj task = {};
    task.id = 1;
    task.type = type;
    task.name = (char *)name;
    task.nameLen = strlen(task.name) + 1;
    task.sourceType = XNODE_TASK_SOURCE_DSN;
    task.sourceDsn = (char *)"tmq:///source";
    task.sourceDsnLen = strlen(task.sourceDsn) + 1;
    task.sinkType = XNODE_TASK_SINK_DSN;
    task.sinkDsn = (char *)sink;
    task.sinkDsnLen = strlen(sink) + 1;
    task.createdBy = (char *)"root";
    task.createdByLen = strlen(task.createdBy) + 1;
    task.desiredState = XNODE_TASK_DESIRED_STATE_STOPPED;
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
    int32_t code = handler == nullptr ? TSDB_CODE_INVALID_MSG : handler(&request);
    rpcFreeCont(request.info.rsp);
    return code;
  }

  SRpcMsg CreateRequest(bool databaseSink, std::vector<char> *content, const char *dsn = "mysql://localhost/database") {
    SMCreateXnodeTaskReq create = {};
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
    return handler == nullptr ? TSDB_CODE_INVALID_MSG : handler(&request);
  }

  SMnode node_ = {};
  XnodeCreateHandlerHarness harness_;
  int32_t savedErrno_ = 0;
  Stub stub_;
};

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

TEST_F(XnodeCreateHandlerTest, NormalDropNotifiesXnodedBeforeWrite) {
  SeedTask(XNODE_TASK_TYPE_NORMAL, "taos:///analytics");
  SMDropXnodeTaskReq drop = {};
  drop.id = 1;
  EXPECT_EQ(ProcessControl(TDMT_MND_DROP_XNODE_TASK, &drop, tSerializeSMDropXnodeTaskReq), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_EQ(harness_.taskChecks, 1);
  EXPECT_EQ(harness_.writesAtHttp, 0);
  EXPECT_NE(harness_.taskCheckQueue, WRITE_QUEUE);
  EXPECT_EQ(harness_.transactions, 1);
  EXPECT_EQ(harness_.transactionQueue, WRITE_QUEUE);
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

  freeXnodeTaskObj(pDecoded);
  taosMemoryFree(pRow);
  sdbFreeRaw(pLegacyRaw);
  sdbFreeRaw(pEncoded);
  freeXnodeTaskObj(&obj);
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
