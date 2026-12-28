/*
 * Copyright (c) 2021 TAOS Data, Inc. <jhtao@taosdata.com>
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

#include <vector>

#include "tqueue.h"
#include "qndInt.h"
#include "qworker.h"
#include "stub.h"
#include "tmsg.h"

namespace {

int32_t gQnodeQueryCount = 0;
int32_t gQnodeQueryCode = TSDB_CODE_SUCCESS;
tmsg_t  gQnodeLastQueryType = 0;
SRpcMsg gQnodeCapabilityRsp = {};

void qnodeCaptureCapabilityRsp(SRpcMsg* msg) {
  if (gQnodeCapabilityRsp.pCont != nullptr) {
    rpcFreeCont(gQnodeCapabilityRsp.pCont);
  }
  gQnodeCapabilityRsp = *msg;
  msg->pCont = nullptr;
  msg->contLen = 0;
}

int32_t qnodeTestQuery(void* node, void* mgmt, SRpcMsg* msg, int64_t ts) {
  (void)node;
  (void)ts;
  ++gQnodeQueryCount;
  gQnodeLastQueryType = msg->msgType;
  EXPECT_NE(nullptr, mgmt);
  return gQnodeQueryCode;
}

}  // namespace

TEST(QnodeCqRoutingTest, capabilityProbeDoesNotExecuteQuery) {
  void* mgmt = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, qWorkerInit(NODE_TYPE_QNODE, QNODE_HANDLE, &mgmt, nullptr));
  SQnode qnode = {};
  qnode.qndId = QNODE_HANDLE;
  qnode.pQuery = static_cast<SQWorker*>(mgmt);
  SQueueInfo info = {};
  SCqWorkerCapabilityReq request = {};
  request.protocolVersion = CQ_PROTOCOL_VERSION;
  request.requiredCapabilities = CQ_CAPABILITY_QUERY_EXECUTION;
  request.nodeType = CQ_WORKER_NODE_QNODE;
  request.nodeId = QNODE_HANDLE;
  request.header.vgId = QNODE_HANDLE;
  int32_t len = tSerializeSCqWorkerCapabilityReq(nullptr, 0, &request);
  ASSERT_GT(len, 0);
  std::vector<char> body(len);
  ASSERT_EQ(len, tSerializeSCqWorkerCapabilityReq(body.data(), body.size(), &request));
  SCqWorkerCapabilityReq decoded = {};
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            tDeserializeSCqWorkerCapabilityReq(body.data(), body.size(), &decoded));
  SRpcMsg msg = {};
  msg.msgType = TDMT_SCH_CQ_QUERY_CAPABILITY;
  msg.pCont = body.data();
  msg.contLen = len;

  gQnodeQueryCount = 0;
  gQnodeCapabilityRsp = {};

  Stub stub;
  stub.set(tmsgSendRsp, qnodeCaptureCapabilityRsp);
  EXPECT_EQ(TSDB_CODE_ACTION_IN_PROGRESS, qndProcessQueryMsg(&qnode, &info, &msg));
  EXPECT_EQ(0, gQnodeQueryCount);
  ASSERT_EQ(0, gQnodeCapabilityRsp.code);
  SCqWorkerCapabilityRsp response = {};
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            tDeserializeSCqWorkerCapabilityRsp(gQnodeCapabilityRsp.pCont,
                                               gQnodeCapabilityRsp.contLen, &response));
  EXPECT_EQ(CQ_WORKER_NODE_QNODE, response.nodeType);
  EXPECT_EQ(QNODE_HANDLE, response.nodeId);
  EXPECT_EQ(qWorkerGetCqStartupIdFor(mgmt), response.startupId);
  EXPECT_EQ(CQ_CAPABILITY_QUERY_EXECUTION, response.capabilities);
  rpcFreeCont(gQnodeCapabilityRsp.pCont);
  gQnodeCapabilityRsp = {};
  qWorkerDestroy(&mgmt);
}

TEST(QnodeCqRoutingTest, cqQueryUsesQnodeQueryHandlerAndPreservesErrors) {
  // Patch the query entry point instead of relying on the Linux only `--wrap` link option, so the
  // same stub works on every platform that registers this test.
  Stub stub;
  stub.set(qWorkerProcessQueryMsg, qnodeTestQuery);

  SQnode qnode = {};
  qnode.qndId = QNODE_HANDLE;
  qnode.pQuery = reinterpret_cast<SQWorker*>(0x1);
  SQueueInfo info = {};
  SRpcMsg    msg = {};
  msg.msgType = TDMT_SCH_CQ_QUERY;

  gQnodeQueryCount = 0;
  gQnodeQueryCode = TSDB_CODE_SUCCESS;

  EXPECT_EQ(TSDB_CODE_ACTION_IN_PROGRESS, qndProcessQueryMsg(&qnode, &info, &msg));
  EXPECT_EQ(1, gQnodeQueryCount);
  EXPECT_EQ(TDMT_SCH_CQ_QUERY, gQnodeLastQueryType);

  gQnodeQueryCode = TSDB_CODE_TMQ_CQ_STALE_STATE;
  EXPECT_EQ(TSDB_CODE_TMQ_CQ_STALE_STATE, qndProcessQueryMsg(&qnode, &info, &msg));
  EXPECT_EQ(2, gQnodeQueryCount);
}

TEST(QnodeCqRoutingTest, ordinaryQueryAndMergeQueryKeepLegacyRouting) {
  Stub stub;
  stub.set(qWorkerProcessQueryMsg, qnodeTestQuery);

  SQnode qnode = {};
  qnode.qndId = QNODE_HANDLE;
  qnode.pQuery = reinterpret_cast<SQWorker*>(0x1);
  SQueueInfo info = {};

  gQnodeQueryCount = 0;
  gQnodeQueryCode = TSDB_CODE_SUCCESS;

  SRpcMsg query = {};
  query.msgType = TDMT_SCH_QUERY;
  SRpcMsg merge = {};
  merge.msgType = TDMT_SCH_MERGE_QUERY;
  EXPECT_EQ(TSDB_CODE_ACTION_IN_PROGRESS, qndProcessQueryMsg(&qnode, &info, &query));
  EXPECT_EQ(TDMT_SCH_QUERY, gQnodeLastQueryType);
  EXPECT_EQ(TSDB_CODE_ACTION_IN_PROGRESS, qndProcessQueryMsg(&qnode, &info, &merge));
  EXPECT_EQ(TDMT_SCH_MERGE_QUERY, gQnodeLastQueryType);
  EXPECT_EQ(2, gQnodeQueryCount);
}
