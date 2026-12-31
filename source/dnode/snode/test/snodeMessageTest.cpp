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
#include <string>
#include <vector>
#include "stub.h"

extern "C" {
#include "sndInt.h"
#include "streamInt.h"
#include "streamRunner.h"
#include "streamTriggerTask.h"
#include "tglobal.h"
#include "ttimer.h"
}

namespace {
constexpr int64_t kStreamId = 0x1234;
constexpr int64_t kTaskId = 0x5678;
int32_t           responseCode = 0;
int32_t           executions = 0;
int32_t           executeCode = TSDB_CODE_APP_ERROR;
int32_t           executeCompletedWins = 0;
int32_t           executedInboundWins = -1;
bool              executedRetainRsp = false;
std::vector<char> responseBody;

class SnodeMessageTest : public testing::Test {
 protected:
  SSnode             node = {};
  std::string        savedDataDir;
  std::string        dataDir;
  bool               savedSkipKeyCheck = false;
  SHashObj*          savedTaskMap = nullptr;
  SHashObj*          savedGroup = nullptr;
  SHashObj*          taskMap = nullptr;
  SHashObj*          group = nullptr;
  SStreamTriggerTask trigger = {};

  void SetUp() override {
    responseCode = executions = 0;
    executeCode = TSDB_CODE_APP_ERROR;
    executeCompletedWins = 0;
    executedInboundWins = -1;
    executedRetainRsp = false;
    responseBody.clear();
    savedTaskMap = gStreamMgmt.taskMap;
    savedGroup = gStreamMgmt.stmGrp[STREAM_GID(kStreamId)];
    savedSkipKeyCheck = tsSkipKeyCheckMode;
    tsSkipKeyCheckMode = true;
    savedDataDir = tsDataDir;
    dataDir = std::string(TD_TMP_DIR_PATH) + "snode-message-" + std::to_string(taosGetPId());
    tstrncpy(tsDataDir, dataDir.c_str(), PATH_MAX);
    ASSERT_EQ(taosMulMkDir((dataDir + "/snode/checkpoint").c_str()), 0);
    taskMap = taosHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_ENTRY_LOCK);
    ASSERT_NE(taskMap, nullptr);
    group = taosHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_ENTRY_LOCK);
    ASSERT_NE(group, nullptr);
    gStreamMgmt.taskMap = taskMap;
    gStreamMgmt.stmGrp[STREAM_GID(kStreamId)] = group;
    trigger.task.type = STREAM_TRIGGER_TASK;
    trigger.task.streamId = kStreamId;
    trigger.task.taskId = kTaskId + 1;
    SStreamTask* task = &trigger.task;
    int64_t      key[] = {kStreamId, trigger.task.taskId};
    ASSERT_EQ(taosHashPut(taskMap, key, sizeof(key), &task, sizeof(task)), 0);
    SStreamInfo stream = {};
    stream.triggerTaskId = trigger.task.taskId;
    ASSERT_EQ(taosHashPut(group, &kStreamId, sizeof(kStreamId), &stream, sizeof(stream)), 0);
  }

  void TearDown() override {
    gStreamMgmt.taskMap = savedTaskMap;
    gStreamMgmt.stmGrp[STREAM_GID(kStreamId)] = savedGroup;
    tstrncpy(tsDataDir, savedDataDir.c_str(), PATH_MAX);
    tsSkipKeyCheckMode = savedSkipKeyCheck;
    taosHashCleanup(taskMap);
    taosHashCleanup(group);
    taosRemoveDir(dataDir.c_str());
  }

  void addTask(SStreamTask* task) {
    task->streamId = kStreamId;
    task->taskId = kTaskId;
    int64_t key[] = {kStreamId, kTaskId};
    ASSERT_EQ(taosHashPut(gStreamMgmt.taskMap, key, sizeof(key), &task, sizeof(task)), 0);
  }

  int32_t process(int32_t type, void* body, int32_t length, int32_t error = 0, STraceId trace = {}) {
    SRpcMsg msg = {};
    msg.info.traceId = trace;
    msg.msgType = type;
    msg.pCont = body;
    msg.contLen = length;
    msg.code = error;
    return sndProcessStreamMsg(&node, nullptr, &msg, 0);
  }

  std::vector<char> checkpoint(int32_t version, int64_t start) {
    // Legacy v1, one WAL reader and zero group cutoffs.
    int32_t frame[] = {0, version, 0, 0, 1, 1, 7};
    int32_t groups = 0;
    std::vector<char> data(sizeof(frame) + sizeof(start) + sizeof(groups));
    frame[0] = static_cast<int32_t>(data.size() - INT_BYTES);
    memcpy(frame + 2, &kStreamId, sizeof(kStreamId));
    memcpy(data.data(), frame, sizeof(frame));
    memcpy(data.data() + sizeof(frame), &start, sizeof(start));
    memcpy(data.data() + sizeof(frame) + sizeof(start), &groups, sizeof(groups));
    return data;
  }

  int32_t handoff(int32_t command, int64_t operation, int32_t version, const std::vector<char>& checkpoint = {}) {
    std::vector<char> message(sizeof(SMsgHead) + STREAM_RELOAD_CHECKPOINT_HEADER_SIZE + checkpoint.size());
    char* p = message.data() + sizeof(SMsgHead);
    memcpy(p + INT_BYTES, &command, INT_BYTES);
    memcpy(p + 2 * INT_BYTES, &kStreamId, LONG_BYTES);
    memcpy(p + 2 * INT_BYTES + LONG_BYTES, &operation, LONG_BYTES);
    memcpy(p + 2 * INT_BYTES + 2 * LONG_BYTES, &version, INT_BYTES);
    if (!checkpoint.empty()) memcpy(p + STREAM_RELOAD_CHECKPOINT_HEADER_SIZE, checkpoint.data(), checkpoint.size());
    EXPECT_EQ(0, process(TDMT_STREAM_RELOAD_CHECKPOINT, message.data(), static_cast<int32_t>(message.size())));
    EXPECT_TRUE(responseBody.empty());
    return responseCode;
  }

  void expectActiveCheckpoint(const std::vector<char>& expected) {
    void*   actual = nullptr;
    int64_t size = 0;
    ASSERT_EQ(0, streamReadCheckPoint(kStreamId, &actual, &size));
    EXPECT_EQ(expected.size(), size);
    if (expected.empty()) {
      EXPECT_EQ(nullptr, actual);
    } else if (actual && size == static_cast<int64_t>(expected.size())) {
      EXPECT_EQ(0, memcmp(expected.data(), actual, size));
    } else {
      ADD_FAILURE() << "active checkpoint missing or truncated";
    }
    taosMemoryFree(actual);
  }

  int32_t fetch(int32_t type, SStreamRuntimeFuncInfo* runtime, bool reset = true) {
    SResFetchReq req = {};
    req.queryId = kStreamId;
    req.taskId = kTaskId;
    req.reset = reset;
    req.pStRtFuncInfo = runtime;
    int32_t length = tSerializeSResFetchReq(nullptr, 0, &req, true, false);
    EXPECT_GT(length, 0);
    if (length <= 0) return TSDB_CODE_INVALID_MSG;
    std::vector<char> body(length);
    int32_t           encoded = tSerializeSResFetchReq(body.data(), length, &req, true, false);
    EXPECT_EQ(encoded, length);
    if (encoded != length) return TSDB_CODE_INVALID_MSG;
    return process(type, body.data(), length);
  }

  void makeTriggerCalcBody(int32_t windowCount, int32_t completedWins, std::vector<char>* body) {
    ASSERT_NE(nullptr, body);
    SSTriggerCalcRequest calc = {};
    calc.streamId = kStreamId;
    calc.runnerTaskId = kTaskId;
    calc.sessionId = 1;
    calc.triggerType = STREAM_TRIGGER_SLIDING;
    calc.isWindowTrigger = true;
    calc.gid = 42;
    calc.createTable = 0;
    calc.vtableCompletedWins = completedWins;
    calc.params = taosArrayInit(windowCount, sizeof(SSTriggerCalcParam));
    ASSERT_NE(nullptr, calc.params);
    for (int32_t i = 0; i < windowCount; ++i) {
      SSTriggerCalcParam param = {};
      param.wstart = i * 1000;
      param.wend = (i + 1) * 1000;
      param.notifyType = STRIGGER_EVENT_WINDOW_CLOSE;
      ASSERT_NE(nullptr, taosArrayPush(calc.params, &param));
    }
    const int32_t len = tSerializeSTriggerCalcRequest(nullptr, 0, &calc);
    ASSERT_GT(len, 0);
    body->assign(sizeof(SMsgHead) + len, 0);
    const int32_t encoded =
        tSerializeSTriggerCalcRequest(body->data() + sizeof(SMsgHead), len, &calc);
    tDestroySTriggerCalcRequest(&calc);
    ASSERT_EQ(len, encoded);
  }
};

TEST_F(SnodeMessageTest, CheckpointMessagesRejectTruncatedBodies) {
  for (auto entry : {std::pair<int32_t, int32_t>{TDMT_STREAM_SYNC_CHECKPOINT, 24},
                     {TDMT_STREAM_SYNC_CHECKPOINT_RSP, 16},
                     {TDMT_STREAM_DELETE_CHECKPOINT, 16}}) {
    for (int32_t length = 0; length < entry.second; ++length) {
      SCOPED_TRACE(::testing::Message() << "type=" << entry.first << " length=" << length);
      void* body = taosMemoryCalloc(1, length > 0 ? length : 1);
      EXPECT_EQ(process(entry.first, body, length), TSDB_CODE_INVALID_MSG);
      taosMemoryFree(body);
    }
    EXPECT_EQ(process(entry.first, nullptr, entry.second), TSDB_CODE_INVALID_MSG);
  }
  EXPECT_EQ(trigger.checkpointSyncState, STREAM_CHECKPOINT_SYNC_PENDING);
}

TEST_F(SnodeMessageTest, CheckpointErrorResponseDoesNotNeedABody) {
  EXPECT_EQ(process(TDMT_STREAM_SYNC_CHECKPOINT_RSP, nullptr, 0, TSDB_CODE_RPC_BROKEN_LINK), TSDB_CODE_RPC_BROKEN_LINK);
  EXPECT_EQ(trigger.checkpointSyncState, STREAM_CHECKPOINT_SYNC_PENDING);
}

TEST_F(SnodeMessageTest, CheckpointSentinelAndDeleteKeepTheirWireLayouts) {
  int64_t body[3] = {};
  int32_t version = -1;
  memcpy(reinterpret_cast<char*>(body) + 4, &version, sizeof(version));
  memcpy(reinterpret_cast<char*>(body) + 8, &kStreamId, sizeof(kStreamId));
  EXPECT_EQ(process(TDMT_STREAM_SYNC_CHECKPOINT_RSP, body, 16), 0);
  EXPECT_EQ(trigger.checkpointSyncState, STREAM_CHECKPOINT_SYNC_READY);
  EXPECT_EQ(process(TDMT_STREAM_DELETE_CHECKPOINT, body, 16), 0);
}

TEST_F(SnodeMessageTest, MissingCheckpointRequestReturnsSentinelWithoutCreatingFile) {
  int64_t body[3] = {};
  int32_t version = -1;
  memcpy(reinterpret_cast<char*>(body) + sizeof(SMsgHead) + INT_BYTES, &version, sizeof(version));
  memcpy(reinterpret_cast<char*>(body) + sizeof(SMsgHead) + 2 * INT_BYTES, &kStreamId, sizeof(kStreamId));
  ASSERT_EQ(process(TDMT_STREAM_SYNC_CHECKPOINT, body, sizeof(body)), 0);
  ASSERT_EQ(responseCode, 0);
  ASSERT_EQ(responseBody.size(), 16U);
  int32_t returnedVersion = 0;
  int64_t returnedStreamId = 0;
  memcpy(&returnedVersion, responseBody.data() + INT_BYTES, sizeof(returnedVersion));
  memcpy(&returnedStreamId, responseBody.data() + 2 * INT_BYTES, sizeof(returnedStreamId));
  EXPECT_EQ(returnedVersion, -1);
  EXPECT_EQ(returnedStreamId, kStreamId);
  EXPECT_EQ(process(TDMT_STREAM_SYNC_CHECKPOINT_RSP, responseBody.data(), responseBody.size()), 0);
  EXPECT_EQ(trigger.checkpointSyncState, STREAM_CHECKPOINT_SYNC_READY);
  EXPECT_FALSE(taosCheckExistFile((dataDir + "/snode/checkpoint/1234.ck").c_str()));
}

TEST_F(SnodeMessageTest, CandidateDrainBeforeCheckpointReadWaitsForAdmissionAndPreservesOriginalFile) {
  auto original = checkpoint(5, 91);
  ASSERT_EQ(0, streamWriteCheckPoint(kStreamId, original.data(), original.size()));
  trigger.task.seriousId = 23;
  trigger.reloadCheckpointVersion = 5;
  SStreamReloadProbe probe{};
  probe.mode = STREAM_RELOAD_DRAIN_CANDIDATE;
  probe.streamId = kStreamId;
  probe.taskId = trigger.task.taskId;
  probe.seriousId = trigger.task.seriousId;
  probe.version = 5;
  probe.operation = 14;
  probe.transaction = 4;
  SStreamTask* work = nullptr;
  void* addr = nullptr;
  ASSERT_EQ(0, streamAcquireTask(kStreamId, probe.taskId, &work, &addr));

  auto savedGetMnode = gStreamMgmt.getMnode;
  auto savedRpc = gStreamMgmt.msgCb.clientRpc;
  gStreamMgmt.getMnode = +[](void*, SEpSet* eps) { eps->numOfEps = 1; };
  gStreamMgmt.msgCb.clientRpc = &trigger;
  Stub stub;
  stub.set(rpcSendRecvWithTimeout, +[](void*, SEpSet*, SRpcMsg* req, SRpcMsg*, int8_t*, int32_t) -> int32_t {
    SStreamReloadProbe verified{};
    EXPECT_EQ(TDMT_MND_VERIFY_RELOAD_PROBE, req->msgType);
    EXPECT_EQ(0, tDeserializeStreamReloadProbe(req->pCont, req->contLen, &verified));
    EXPECT_EQ(STREAM_RELOAD_DRAIN_CANDIDATE, verified.mode);
    EXPECT_EQ(tSerializeStreamReloadProbe(nullptr, 0, &verified), req->contLen);
    rpcFreeCont(req->pCont);
    return 0;
  });
  int32_t version = 0;
  EXPECT_EQ(TSDB_CODE_MND_TRANS_CONFLICT, streamProbeReloadTrigger(&probe, &version));
  EXPECT_EQ(0, trigger.reloadHandoffOperation);
  streamReleaseTask(addr);
  EXPECT_EQ(0, streamProbeReloadTrigger(&probe, &version));
  EXPECT_EQ(probe.operation, trigger.reloadHandoffOperation);
  EXPECT_EQ(0, streamProbeReloadTrigger(&probe, &version));  // retried before STOP is replicated
  EXPECT_EQ(TSDB_CODE_STREAM_TASK_NOT_EXIST, streamAcquireTask(kStreamId, probe.taskId, &work, &addr));
  gStreamMgmt.getMnode = savedGetMnode;
  gStreamMgmt.msgCb.clientRpc = savedRpc;
  expectActiveCheckpoint(original);
}

TEST_F(SnodeMessageTest, ReloadAdmissionIsScopedToTheFrozenTriggerGeneration) {
  trigger.task.status = STREAM_STATUS_RUNNING;
  trigger.task.seriousId = 23;
  trigger.checkpointVersion = 8;
  trigger.reloadCheckpointRead = 1;
  SStreamReloadProbe probe = {};
  probe.mode = STREAM_RELOAD_OBSERVE;
  probe.streamId = kStreamId;
  probe.taskId = trigger.task.taskId;
  probe.seriousId = 22;
  int32_t version = 0;
  EXPECT_NE(0, streamProbeReloadTrigger(&probe, &version));
  probe.seriousId = 23;
  EXPECT_EQ(0, streamProbeReloadTrigger(&probe, &version));
  EXPECT_EQ(8, version);
  SStreamTask* task = nullptr;
  void*        addr = nullptr;
  trigger.reloadHandoffOperation = 55;
  EXPECT_EQ(TSDB_CODE_STREAM_TASK_NOT_EXIST, streamAcquireTask(kStreamId, probe.taskId, &task, &addr));
  EXPECT_EQ(nullptr, addr);
  EXPECT_NE(0, streamProbeReloadTrigger(&probe, &version));
  trigger.reloadHandoffOperation = 0;
  ASSERT_EQ(0, streamAcquireTask(kStreamId, probe.taskId, &task, &addr));
  streamReleaseTask(addr);
  probe.mode = STREAM_RELOAD_RESTORED;
  probe.version = trigger.reloadCheckpointVersion = 8;
  EXPECT_NE(0, streamProbeReloadTrigger(&probe, &version));
  trigger.restoredReloadVersion = 8;
  EXPECT_EQ(0, streamProbeReloadTrigger(&probe, &version));
}

TEST_F(SnodeMessageTest, ReloadReservationIsReleasedOnlyByItsOwner) {
  trigger.task.status = STREAM_STATUS_RUNNING;
  trigger.task.seriousId = 23;
  SStreamReloadProbe probe = {};
  probe.mode = STREAM_RELOAD_OBSERVE;
  probe.streamId = kStreamId;
  probe.taskId = trigger.task.taskId;
  probe.seriousId = trigger.task.seriousId;
  probe.operation = 11;
  int32_t version = 0;
  trigger.reloadCheckpointVersion = 5;
  EXPECT_EQ(TSDB_CODE_MND_STREAM_NOT_AVAILABLE, streamProbeReloadTrigger(&probe, &version));
  EXPECT_EQ(0, trigger.reloadObservedOperation);
  trigger.reloadCheckpointRead = 1;
  EXPECT_EQ(TSDB_CODE_MND_STREAM_NOT_AVAILABLE, streamProbeReloadTrigger(&probe, &version));
  EXPECT_EQ(0, trigger.reloadObservedOperation);
  trigger.checkpointVersion = 5;
  ASSERT_EQ(0, streamProbeReloadTrigger(&probe, &version));
  EXPECT_EQ(11, trigger.reloadObservedOperation);
  int64_t deadline = trigger.reloadObservedUntilNs;
  ASSERT_EQ(0, streamProbeReloadTrigger(&probe, &version));
  EXPECT_EQ(deadline, trigger.reloadObservedUntilNs);

  probe.operation = 12;
  EXPECT_EQ(TSDB_CODE_MND_TRANS_CONFLICT, streamProbeReloadTrigger(&probe, &version));
  probe.version = -1;
  ASSERT_EQ(0, streamProbeReloadTrigger(&probe, &version));
  EXPECT_EQ(11, trigger.reloadObservedOperation);
  probe.operation = 11;
  ASSERT_EQ(0, streamProbeReloadTrigger(&probe, &version));
  EXPECT_EQ(0, trigger.reloadObservedOperation);
  probe.operation = 12;
  probe.version = 0;
  ASSERT_EQ(0, streamProbeReloadTrigger(&probe, &version));
}

TEST_F(SnodeMessageTest, LostFreezeReplyCanBeConfirmedOnlyForTheSameCheckpoint) {
  auto* savedReceipts = gStreamMgmt.reloadReceipts;
  auto* receipts = taosHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), true, HASH_ENTRY_LOCK);
  ASSERT_NE(nullptr, receipts);
  SStreamReloadProbe request{};
  request.mode = STREAM_RELOAD_CLOSED;
  request.streamId = kStreamId;
  request.taskId = trigger.task.taskId;
  request.seriousId = 31;
  request.operation = 71;
  request.transaction = 18;
  request.version = 9;
  int32_t version = 0;
  gStreamMgmt.reloadReceipts = receipts;
  EXPECT_EQ(TSDB_CODE_NOT_FOUND, streamProbeReloadTrigger(&request, &version));
  SStreamReloadProbe receipt = request;
  receipt.mode = STREAM_RELOAD_ARM;
  EXPECT_EQ(0, taosHashPut(receipts, &request.streamId, sizeof(request.streamId), &receipt, sizeof(receipt)));
  EXPECT_EQ(0, streamProbeReloadTrigger(&request, &version));
  EXPECT_EQ(9, version);
  ++request.version;
  EXPECT_EQ(TSDB_CODE_NOT_FOUND, streamProbeReloadTrigger(&request, &version));
  --request.version;
  ++request.operation;
  EXPECT_EQ(TSDB_CODE_NOT_FOUND, streamProbeReloadTrigger(&request, &version));
  --request.operation;
  receipt.mode = STREAM_RELOAD_THAW;
  EXPECT_EQ(0, taosHashPut(receipts, &request.streamId, sizeof(request.streamId), &receipt, sizeof(receipt)));
  EXPECT_EQ(TSDB_CODE_NOT_FOUND, streamProbeReloadTrigger(&request, &version));
  receipt.mode = STREAM_RELOAD_ARM;
  EXPECT_EQ(0, streamSaveReloadReceipt(&receipt));
  EXPECT_EQ(0, taosHashRemove(receipts, &request.streamId, sizeof(request.streamId)));
  EXPECT_EQ(0, streamProbeReloadTrigger(&request, &version));
  ++request.seriousId;
  EXPECT_EQ(TSDB_CODE_NOT_FOUND, streamProbeReloadTrigger(&request, &version));
  --request.seriousId;
  ++request.transaction;
  EXPECT_EQ(TSDB_CODE_NOT_FOUND, streamProbeReloadTrigger(&request, &version));
  gStreamMgmt.reloadReceipts = savedReceipts;
  taosHashCleanup(receipts);
}

TEST_F(SnodeMessageTest, ProbeLeavesCheckpointWithInvalidVersionIntact) {
  int32_t checkpoint[] = {20, -2, 0, 0, 41, 42};
  memcpy(checkpoint + 2, &kStreamId, sizeof(kStreamId));
  ASSERT_EQ(streamWriteCheckPoint(kStreamId, checkpoint, sizeof(checkpoint)), 0);
  int32_t probe[sizeof(SMsgHead) / sizeof(int32_t) + 4]{};
  int32_t* payload = probe + sizeof(SMsgHead) / sizeof(int32_t);
  payload[1] = -1;
  memcpy(payload + 2, &kStreamId, sizeof(kStreamId));
  EXPECT_EQ(process(TDMT_STREAM_SYNC_CHECKPOINT, probe, sizeof(probe)), TSDB_CODE_FILE_CORRUPTED);
  EXPECT_EQ(responseCode, TSDB_CODE_FILE_CORRUPTED);
  void* data = nullptr;
  int64_t length = 0;
  ASSERT_EQ(streamReadCheckPoint(kStreamId, &data, &length), 0);
  ASSERT_EQ(length, sizeof(checkpoint));
  EXPECT_EQ(memcmp(data, checkpoint, length), 0);
  taosMemoryFree(data);
}

TEST_F(SnodeMessageTest, FirstPeerCheckpointIsAcknowledgedAfterWriteClearsErrno) {
  int64_t body[3] = {};
  int32_t version = 4;
  memcpy(reinterpret_cast<char*>(body) + sizeof(SMsgHead) + INT_BYTES, &version, sizeof(version));
  memcpy(reinterpret_cast<char*>(body) + sizeof(SMsgHead) + 2 * INT_BYTES, &kStreamId, sizeof(kStreamId));
  Stub stub;
  stub.set(taosRenameFile, +[](const char*, const char*) -> int32_t {
    terrno = 0;
    return TSDB_CODE_SUCCESS;
  });
  ASSERT_EQ(0, process(TDMT_STREAM_SYNC_CHECKPOINT, body, sizeof(body)));
  ASSERT_EQ(16U, responseBody.size());
  int32_t ackVersion = 0;
  memcpy(&ackVersion, responseBody.data() + INT_BYTES, sizeof(ackVersion));
  EXPECT_EQ(-1, ackVersion);
}

TEST_F(SnodeMessageTest, CheckpointErrorRequiresCompleteSentinelForTaskCorrelation) {
  int32_t body[5] = {};
  body[1] = -1;
  memcpy(body + 2, &kStreamId, sizeof(kStreamId));
  const int32_t error = TAOS_SYSTEM_ERROR(ENOSPC);
  for (int32_t length = 0; length < 16; ++length) {
    EXPECT_EQ(process(TDMT_STREAM_SYNC_CHECKPOINT_RSP, body, length, error), error);
    EXPECT_EQ(trigger.checkpointSyncState, STREAM_CHECKPOINT_SYNC_PENDING);
  }
  EXPECT_EQ(process(TDMT_STREAM_SYNC_CHECKPOINT_RSP, body, sizeof(body), error), error);
  EXPECT_EQ(trigger.checkpointSyncState, STREAM_CHECKPOINT_SYNC_PENDING);
  body[0] = 12;
  EXPECT_EQ(process(TDMT_STREAM_SYNC_CHECKPOINT_RSP, body, 16, error), error);
  EXPECT_EQ(trigger.checkpointSyncState, STREAM_CHECKPOINT_SYNC_PENDING);
  body[0] = 0;
  body[1] = 2;
  EXPECT_EQ(process(TDMT_STREAM_SYNC_CHECKPOINT_RSP, body, 16, error), error);
  EXPECT_EQ(trigger.checkpointSyncState, STREAM_CHECKPOINT_SYNC_PENDING);
}

static TdFilePtr failCheckpointOpen(const char*, int32_t) {
  terrno = TAOS_SYSTEM_ERROR(EACCES);
  return nullptr;
}

TEST_F(SnodeMessageTest, CheckpointReadPropagatesOpenFailure) {
  Stub stub;
  stub.set(taosOpenFile, failCheckpointOpen);
  void*   data = nullptr;
  int64_t length = 0;
  EXPECT_EQ(streamReadCheckPoint(kStreamId, &data, &length), static_cast<int32_t>(TAOS_SYSTEM_ERROR(EACCES)));
  EXPECT_EQ(data, nullptr);
  EXPECT_EQ(length, 0);
}

TEST_F(SnodeMessageTest, FetchRequiresRuntimeInfoBeforeTaskLookup) {
  for (int32_t type : {TDMT_STREAM_FETCH_FROM_RUNNER, TDMT_STREAM_FETCH_FROM_CACHE}) {
    EXPECT_EQ(fetch(type, nullptr), TSDB_CODE_INVALID_MSG);
    EXPECT_EQ(responseCode, TSDB_CODE_INVALID_MSG);
  }
  EXPECT_EQ(executions, 0);
}

TEST_F(SnodeMessageTest, RunnerMessagesRejectOtherTaskTypesBeforeWritingTaskState) {
  SStreamReaderTask  readerTask = {};
  SStreamTriggerTask triggerTask = {};
  readerTask.task.type = STREAM_READER_TASK;
  triggerTask.task.type = STREAM_TRIGGER_TASK;
  const struct {
    SStreamTask* task;
    size_t       size;
  } cases[] = {{&readerTask.task, sizeof(readerTask)}, {&triggerTask.task, sizeof(triggerTask)}};
  for (const auto& entry : cases) {
    addTask(entry.task);
    const auto* begin = reinterpret_cast<const char*>(entry.task);
    const std::vector<char> original(begin, begin + entry.size);
    SStreamRuntimeFuncInfo runtime = {};
    EXPECT_EQ(fetch(TDMT_STREAM_FETCH_FROM_RUNNER, &runtime), TSDB_CODE_INVALID_MSG);

    SSTriggerCalcRequest calc = {};
    calc.streamId = kStreamId;
    calc.runnerTaskId = kTaskId;
    calc.createTable = 1;
    int32_t length = tSerializeSTriggerCalcRequest(nullptr, 0, &calc);
    ASSERT_GT(length, 0);
    std::vector<char> body(sizeof(SMsgHead) + length);
    ASSERT_EQ(tSerializeSTriggerCalcRequest(body.data() + sizeof(SMsgHead), length, &calc), length);
    EXPECT_EQ(process(TDMT_STREAM_TRIGGER_CALC, body.data(), body.size()), TSDB_CODE_INVALID_MSG);

    SSTriggerDropRequest drop = {};
    drop.streamId = kStreamId;
    drop.runnerTaskId = kTaskId;
    length = tSerializeSTriggerDropTableRequest(nullptr, 0, &drop);
    ASSERT_GT(length, 0);
    body.resize(sizeof(SMsgHead) + length);
    ASSERT_EQ(tSerializeSTriggerDropTableRequest(body.data() + sizeof(SMsgHead), length, &drop), length);
    EXPECT_EQ(process(TDMT_STREAM_TRIGGER_DROP, body.data(), body.size()), TSDB_CODE_INVALID_MSG);
    EXPECT_EQ(memcmp(entry.task, original.data(), entry.size), 0);
    EXPECT_EQ(executions, 0);
    int64_t key[] = {kStreamId, kTaskId};
    EXPECT_EQ(taosHashRemove(gStreamMgmt.taskMap, key, sizeof(key)), 0);
  }
}

TEST_F(SnodeMessageTest, ValidRunnerStillReachesExecution) {
  SStreamRunnerTask task = {};
  task.task.type = STREAM_RUNNER_TASK;
  addTask(&task.task);
  SStreamRuntimeFuncInfo runtime = {};
  EXPECT_EQ(fetch(TDMT_STREAM_FETCH_FROM_RUNNER, &runtime), TSDB_CODE_APP_ERROR);
  EXPECT_EQ(fetch(TDMT_STREAM_FETCH_FROM_RUNNER, &runtime, false), TSDB_CODE_APP_ERROR);
  EXPECT_EQ(executions, 2);
}

TEST_F(SnodeMessageTest, TriggerCalcResponseReturnsVtableRetryProgress) {
  SStreamRunnerTask task = {};
  task.task.type = STREAM_RUNNER_TASK;
  addTask(&task.task);

  std::vector<char> body;
  ASSERT_NO_FATAL_FAILURE(makeTriggerCalcBody(3, 1, &body));

  executeCode = TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY;
  executeCompletedWins = 2;
  EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY, process(TDMT_STREAM_TRIGGER_CALC, body.data(), body.size()));
  EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY, responseCode);
  EXPECT_EQ(1, executedInboundWins);
  EXPECT_TRUE(executedRetainRsp);
  ASSERT_FALSE(responseBody.empty());

  SSTriggerCalcResponse rsp = {};
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            tDeserializeSTriggerCalcResponse(responseBody.data(), static_cast<int32_t>(responseBody.size()), &rsp));
  EXPECT_EQ(2, rsp.vtableCompletedWins);
}

TEST_F(SnodeMessageTest, TriggerCalcNeedRedeployWithoutProgressReturnsEmptyBody) {
  SStreamRunnerTask task = {};
  task.task.type = STREAM_RUNNER_TASK;
  addTask(&task.task);

  std::vector<char> body;
  ASSERT_NO_FATAL_FAILURE(makeTriggerCalcBody(3, 1, &body));

  executeCode = TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY;
  executeCompletedWins = 1;
  EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY,
            process(TDMT_STREAM_TRIGGER_CALC, body.data(), body.size()));
  EXPECT_EQ(TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY, responseCode);
  EXPECT_EQ(1, executedInboundWins);
  EXPECT_TRUE(executedRetainRsp);
  EXPECT_TRUE(responseBody.empty());
}

class SnodeResultWaitTest : public SnodeMessageTest {
 protected:
  static SnodeResultWaitTest* self;
  Stub                        hooks;
  SStreamRunnerTask           runner{};
  TAOS_TMR_CALLBACK           timerCallback = nullptr;
  void*                       timerArg = nullptr;
  bool                        rejectTimer = false;
  bool                        completeOnWake = false;
  SRpcMsg                     queued{};
  int32_t                     queueError = TSDB_CODE_UTIL_QUEUE_OUT_OF_MEMORY;
  int32_t                     firstResult = 0;
  int32_t                     wakeDelay = 0;
  int64_t                     nowUs = MICROSECOND_PER_SECOND;
  int                         cancelled = 0;
  int                         posts = 0;

  void SetUp() override {
    SnodeMessageTest::SetUp();
    self = this;
    ASSERT_EQ(0, taosThreadMutexInit(&node.resultLock, nullptr));
    ASSERT_EQ(0, taosThreadCondInit(&node.resultDrained, nullptr));
    node.resultTimer = &node;
    node.msgCb.putToQueueFp = +[](void*, EQueueType queue, SRpcMsg* wake) -> int32_t {
      EXPECT_EQ(STREAM_RUNNER_QUEUE, queue);
      EXPECT_EQ(TDMT_STREAM_TASK_RESUME, wake->msgType);
      ++self->posts;
      if (self->completeOnWake) {
        EXPECT_EQ(0, sndProcessStreamMsg(&self->node, nullptr, wake, 0));
        EXPECT_EQ(0, self->node.activeResultWriters);
        EXPECT_EQ(1, self->node.activeResultPosts);
        return 0;
      }
      if (!self->queueError) self->queued = *wake;
      return self->queueError;
    };
    hooks.set(
        taosTmrStart, +[](TAOS_TMR_CALLBACK callback, int32_t ms, void* arg, void*) -> tmr_h {
          EXPECT_GT(ms, 0);
          if (self->rejectTimer) return nullptr;
          self->wakeDelay = ms;
          self->timerCallback = callback;
          self->timerArg = arg;
          return arg;
        });
    hooks.set(
        stRunnerTaskExecuteResumable,
        +[](SStreamRunnerTask* task, SSTriggerCalcRequest* req, int64_t, SStreamResultWait* wait) -> int32_t {
          if (taosHasRWWFlag(&task->task.entryLock)) wait->cancelled = true;
          if (wait->cancelled) {
            ++self->cancelled;
            return TSDB_CODE_STREAM_EXEC_CANCELLED;
          }
          if (req->createGroups) {
            auto* groups = static_cast<SStreamCreateGroup*>(taosArrayGet(req->createGroups, 0));
            groups[0].code = self->firstResult;
            groups[0].uid = self->firstResult ? 0 : 101;
            if (self->completeOnWake) groups[1].uid = 102;
          }
          if (self->completeOnWake) return 0;
          wait->delayMs = 10;
          return TSDB_CODE_ACTION_IN_PROGRESS;
        });
    runner.task.type = STREAM_RUNNER_TASK;
    runner.topTask = true;
    runner.addOptions = STREAM_OPTION_TIME_ALIGN;
    addTask(&runner.task);
  }
  void TearDown() override {
    EXPECT_EQ(0, node.activeResultWriters);
    EXPECT_EQ(0, node.activeResultPosts);
    EXPECT_EQ(0, runner.task.entryLock);
    (void)taosThreadCondDestroy(&node.resultDrained);
    (void)taosThreadMutexDestroy(&node.resultLock);
    self = nullptr;
    SnodeMessageTest::TearDown();
  }
  int32_t start(bool precreate = false) {
    SSTriggerCalcRequest calc{};
    calc.streamId = kStreamId;
    calc.runnerTaskId = kTaskId;
    calc.sessionId = STREAM_TRIGGER_REALTIME_SESSIONID;
    calc.createTable = 1;
    if (precreate) {
      hooks.set(streamTaskGetMonotonicUs, +[]() -> int64_t { return self->nowUs; });
      queueError = TSDB_CODE_OUT_OF_RPC_MEMORY_QUEUE;
      calc.gid = 1;
      calc.params = taosArrayInit_s(sizeof(SSTriggerCalcParam), 1);
      calc.createGroups = taosArrayInit_s(sizeof(SStreamCreateGroup), 2);
      auto* groups = static_cast<SStreamCreateGroup*>(taosArrayGet(calc.createGroups, 0));
      groups[0].gid = 1;
      groups[1].gid = 2;
    }
    calc.resultAdmission = {kStreamId, kTaskId + 1, kTaskId, calc.sessionId, 2, 3, 0, 1};
    int32_t len = tSerializeSTriggerCalcRequest(nullptr, 0, &calc);
    if (len <= 0) {
      tDestroySTriggerCalcRequest(&calc);
      return len;
    }
    std::vector<char> body(sizeof(SMsgHead) + len);
    EXPECT_EQ(len, tSerializeSTriggerCalcRequest(body.data() + sizeof(SMsgHead), len, &calc));
    tDestroySTriggerCalcRequest(&calc);
    return process(TDMT_STREAM_TRIGGER_CALC, body.data(), body.size());
  }
  void checkGroups(int32_t pendingCode) {
    ASSERT_EQ(0, responseCode);
    SArray* results = nullptr;
    ASSERT_EQ(0,
              tDeserializeStreamCreateGroups(responseBody.data(), static_cast<int32_t>(responseBody.size()), &results));
    ASSERT_EQ(2U, taosArrayGetSize(results));
    const auto* groups = static_cast<SStreamCreateGroup*>(taosArrayGet(results, 0));
    EXPECT_EQ(1, groups[0].gid);
    EXPECT_EQ(firstResult, groups[0].code);
    EXPECT_EQ(firstResult ? 0 : 101, groups[0].uid);
    EXPECT_EQ(2, groups[1].gid);
    EXPECT_EQ(pendingCode, groups[1].code);
    EXPECT_EQ(pendingCode ? 0 : 102, groups[1].uid);
    taosArrayDestroyEx(results, tDestroyStreamCreateGroup);
  }
  static void fireOnStop(bool) { self->fire(); }
  void fire() {
    ASSERT_NE(nullptr, timerCallback);
    auto callback = timerCallback;
    timerCallback = nullptr;
    callback(timerArg, nullptr);
  }
};

SnodeResultWaitTest* SnodeResultWaitTest::self = nullptr;

TEST_F(SnodeResultWaitTest, PrecreateBacksOffAndResumesAfterQueueCongestion) {
  ASSERT_EQ(0, start(true));
  for (int32_t delay : {50, 100, 200, 400, 800, 1000, 1000}) {
    nowUs += wakeDelay * 1000LL;
    ASSERT_NO_FATAL_FAILURE(fire());
    ASSERT_EQ(1, node.activeResultWriters);
    EXPECT_EQ(nullptr, node.readyResults);
    EXPECT_EQ(0, cancelled);
    EXPECT_TRUE(responseBody.empty());
    EXPECT_EQ(delay, wakeDelay);
    queueError = TSDB_CODE_UTIL_QUEUE_OUT_OF_MEMORY;
  }
  completeOnWake = true;
  ASSERT_NO_FATAL_FAILURE(fire());
  EXPECT_EQ(8, posts);
  EXPECT_EQ(0, cancelled);
  checkGroups(0);
}

TEST_F(SnodeResultWaitTest, PrecreateQueueRetryTimerFailureReturnsTheCompletedPrefix) {
  ASSERT_EQ(0, start(true));
  rejectTimer = true;
  ASSERT_NO_FATAL_FAILURE(fire());
  EXPECT_EQ(1, cancelled);
  EXPECT_EQ(0, node.activeResultWriters);
  EXPECT_EQ(nullptr, node.readyResults);
  checkGroups(queueError);
}

TEST_F(SnodeResultWaitTest, PrecreateQueueDeadlinePreservesConfirmedAndPermanentResults) {
  for (int32_t result : {0, TSDB_CODE_TDB_TABLE_IN_OTHER_STABLE}) {
    firstResult = result;
    ASSERT_EQ(0, start(true));
    nowUs += (static_cast<int64_t>(tsReadTimeout) - 1) * MICROSECOND_PER_SECOND;
    ASSERT_NO_FATAL_FAILURE(fire());
    EXPECT_EQ(0, node.activeResultWriters);
    EXPECT_EQ(nullptr, node.readyResults);
    ASSERT_NO_FATAL_FAILURE(checkGroups(queueError));
  }
  EXPECT_EQ(2, cancelled);
}

TEST_F(SnodeResultWaitTest, UndeployAfterEnqueuePreservesResultsAcrossTimeAlignRestart) {
  hooks.set(
      stRunnerTaskUndeploy, +[](SStreamRunnerTask** task, bool) -> int32_t {
        // Release the fixture's stack-owned Runner after its last ticket.
        taosWUnLockLatch(&(*task)->task.entryLock);
        return 0;
      });
  hooks.set(tdListAppend, +[](SList*, const void*) -> int32_t { return 0; });
  trigger.addOptions = STREAM_OPTION_TIME_ALIGN;
  trigger.triggerType = STREAM_TRIGGER_STATE;
  trigger.task.nodeId = 1;
  trigger.realtimeStarted = 1;

  for (int32_t result : {0, TSDB_CODE_PAR_INVALID_IDENTIFIER_NAME}) {
    firstResult = result;
    ASSERT_EQ(0, start(true));
    queueError = 0;
    ASSERT_NO_FATAL_FAILURE(fire());
    ASSERT_NE(nullptr, node.readyResults);
    EXPECT_EQ(1, node.activeResultWriters);
    EXPECT_NE(0, taosWTryForceLockLatch(&runner.task.entryLock));
    EXPECT_EQ(0, sndProcessStreamMsg(&node, nullptr, &queued, 0));
    EXPECT_EQ(nullptr, node.readyResults);
    EXPECT_EQ(0, node.activeResultWriters);
    EXPECT_EQ(posts, cancelled);
    EXPECT_EQ(0, runner.task.entryLock);
    EXPECT_NO_FATAL_FAILURE(checkGroups(TSDB_CODE_STREAM_EXEC_CANCELLED));

    // Feed the serialized snode reply into the Trigger while it drains the previous round.
    SSTriggerRealtimeContext ctx{};
    trigger.pRealtimeContext = &ctx;
    ctx.pTask = &trigger;
    ctx.sessionId = STREAM_TRIGGER_REALTIME_SESSIONID;
    ctx.timeAlignRestart = true;
    ctx.createBatchesInFlight = 1;
    ctx.pendingCreateTableIndex = 2;
    ctx.pPendingCreateTableGids = taosArrayInit_s(sizeof(SSTriggerPendingCreateTableEntry), 2);

    trigger.runnerList = taosArrayInit_s(sizeof(SStreamRunnerTarget), 1);
    static_cast<SStreamRunnerTarget*>(taosArrayGet(trigger.runnerList, 0))->addr.taskId = kTaskId;
    trigger.pCalcNodes = taosArrayInit_s(sizeof(SSTriggerCalcNode), 1);
    auto* calcNode = static_cast<SSTriggerCalcNode*>(taosArrayGet(trigger.pCalcNodes, 0));
    calcNode->pSlots = taosArrayInit_s(sizeof(SSTriggerCalcSlot), 1);
    auto& slot = *static_cast<SSTriggerCalcSlot*>(taosArrayGet(calcNode->pSlots, 0));
    slot.generation = 1;
    slot.req.sessionId = ctx.sessionId;
    slot.req.runnerTaskId = kTaskId;
    slot.req.createGroups = taosArrayInit_s(sizeof(SStreamCreateGroup), 2);
    trigger.pGroupRunning = tSimpleHashInit(2, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY));
    trigger.pSessionRunning = tSimpleHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
    int64_t running = 1;
    ASSERT_EQ(
        0, tSimpleHashPut(trigger.pSessionRunning, &ctx.sessionId, sizeof(ctx.sessionId), &running, sizeof(running)));
    SSTriggerGroupRunning* groups[2]{};
    for (int i = 0; i < 2; ++i) {
      auto* entry = static_cast<SSTriggerPendingCreateTableEntry*>(taosArrayGet(ctx.pPendingCreateTableGids, i));
      entry->gid = i + 1;
      entry->attemptCount = 1;
      static_cast<SStreamCreateGroup*>(taosArrayGet(slot.req.createGroups, i))->gid = entry->gid;
      int64_t key[] = {ctx.sessionId, entry->gid};
      char    reservation[sizeof(SSTriggerGroupRunning) + sizeof(bool)]{};
      ASSERT_EQ(0, tSimpleHashPut(trigger.pGroupRunning, key, sizeof(key), reservation, sizeof(reservation)));
      groups[i] = static_cast<SSTriggerGroupRunning*>(tSimpleHashGet(trigger.pGroupRunning, key, sizeof(key)));
      groups[i]->runningRequests = 1;
    }
    SSTriggerAHandle handle{};
    handle.param = &slot.req;
    handle.sessionId = ctx.sessionId;
    SMsgSendInfo send{};
    send.param = &handle;
    send.requestObjRefId = slot.generation;
    SRpcMsg rsp{};
    rsp.msgType = TDMT_STREAM_TRIGGER_CALC_RSP;
    rsp.info.ahandle = &send;
    rsp.code = responseCode;
    rsp.pCont = responseBody.data();
    rsp.contLen = static_cast<int32_t>(responseBody.size());
    int64_t errorTaskId = 0;
    EXPECT_EQ(result, stTriggerTaskProcessRsp(&trigger.task, &rsp, &errorTaskId));
    EXPECT_EQ(result, ctx.createError);
    EXPECT_EQ(0, ctx.createBatchesInFlight);
    EXPECT_EQ(1, TD_DLIST_NELES(&calcNode->idleSlots));
    EXPECT_EQ(0, groups[0]->runningRequests);
    EXPECT_EQ(0, groups[1]->runningRequests);
    EXPECT_EQ(!result, groups[0]->runnerInitialized[0]);
    EXPECT_FALSE(groups[1]->runnerInitialized[0]);
    EXPECT_FALSE(ctx.boundDetermined);
    EXPECT_EQ(result ? 2U : 3U, taosArrayGetSize(ctx.pPendingCreateTableGids));
    if (!result) {
      auto* retry = static_cast<SSTriggerPendingCreateTableEntry*>(taosArrayGetLast(ctx.pPendingCreateTableGids));
      EXPECT_EQ(2, retry->gid);
      EXPECT_EQ(1, retry->attemptCount);
    }
    tSimpleHashCleanup(trigger.pSessionRunning);
    tSimpleHashCleanup(trigger.pGroupRunning);
    taosArrayDestroy(calcNode->pSlots);
    taosArrayDestroy(trigger.pCalcNodes);
    taosArrayDestroy(trigger.runnerList);
    taosArrayDestroy(ctx.pPendingCreateTableGids);
    trigger.pRealtimeContext = nullptr;
  }
}

TEST_F(SnodeResultWaitTest, QueueFailureFinalizesTheOriginalCalculation) {
  ASSERT_EQ(0, start());
  EXPECT_EQ(1, node.activeResultWriters);
  ASSERT_NO_FATAL_FAILURE(fire());
  EXPECT_EQ(TSDB_CODE_UTIL_QUEUE_OUT_OF_MEMORY, responseCode);
  EXPECT_EQ(1, posts);
  EXPECT_EQ(1, cancelled);
}

TEST_F(SnodeResultWaitTest, QueueRemainsOwnedUntilItsPostReturns) {
  ASSERT_EQ(0, start());
  ASSERT_EQ(1, node.activeResultWriters);
  completeOnWake = true;
  ASSERT_NO_FATAL_FAILURE(fire());
  EXPECT_EQ(0, node.activeResultPosts);
  EXPECT_EQ(0, responseCode);
  EXPECT_EQ(1, posts);
  EXPECT_EQ(0, cancelled);
}

TEST_F(SnodeResultWaitTest, TimerFailureReturnsItsCreditAndReleasesTheTask) {
  rejectTimer = true;
  EXPECT_EQ(TSDB_CODE_OUT_OF_MEMORY, start());
  EXPECT_EQ(TSDB_CODE_OUT_OF_MEMORY, responseCode);
  EXPECT_EQ(0, posts);
  EXPECT_EQ(1, cancelled);
}

TEST_F(SnodeResultWaitTest, StopDrainsParkedWorkBeforeClosingTheRunnerQueue) {
  ASSERT_EQ(0, start());
  ASSERT_EQ(1, node.activeResultWriters);
  hooks.set(streamSetSnodeDisabled, fireOnStop);
  sndStop(&node);
  EXPECT_EQ(TSDB_CODE_STREAM_EXEC_CANCELLED, responseCode);
  EXPECT_EQ(0, node.activeResultWriters);
  EXPECT_EQ(0, posts);
  EXPECT_EQ(1, cancelled);
  EXPECT_EQ(TSDB_CODE_STREAM_EXEC_CANCELLED, start());
  EXPECT_EQ(1, cancelled);
}

TEST_F(SnodeMessageTest, TriggerProgressRejectsReaderAndRunnerTasks) {
  for (auto type : {STREAM_READER_TASK, STREAM_RUNNER_TASK}) {
    SStreamTask task = {};
    task.type = type;
    int64_t delay = 123;
    bool    finished = false;
    EXPECT_EQ(stTriggerTaskGetDelay(&task, &delay, &finished), TSDB_CODE_INVALID_MSG);
    EXPECT_EQ(delay, 123);
    EXPECT_FALSE(finished);
  }
}

TEST_F(SnodeMessageTest, ExternalFetchRejectsNonReaderEvenWithExternalSourceFlag) {
  SStreamTriggerTask triggerTask = {};
  SStreamRunnerTask  runnerTask = {};
  triggerTask.task.type = STREAM_TRIGGER_TASK;
  runnerTask.task.type = STREAM_RUNNER_TASK;
  for (SStreamTask* task : {&triggerTask.task, &runnerTask.task}) {
    task->flags = STREAM_FLAG_REF_EXT_SOURCE;
    addTask(task);
    EXPECT_EQ(fetch(TDMT_STREAM_FETCH_EXT, nullptr), TSDB_CODE_INVALID_MSG);
    int64_t key[] = {kStreamId, kTaskId};
    EXPECT_EQ(taosHashRemove(gStreamMgmt.taskMap, key, sizeof(key)), 0);
  }
}

TEST_F(SnodeMessageTest, CheckpointSyncPersistsAndDeleteRemovesValidData) {
  int64_t body[3] = {};
  int32_t version = 1;
  memcpy(reinterpret_cast<char*>(body) + 12, &version, sizeof(version));
  memcpy(reinterpret_cast<char*>(body) + 16, &kStreamId, sizeof(kStreamId));
  EXPECT_EQ(process(TDMT_STREAM_SYNC_CHECKPOINT, body, 24), 0);
  EXPECT_EQ(responseCode, 0);
  void*   data = nullptr;
  int64_t length = 0;
  ASSERT_EQ(streamReadCheckPoint(kStreamId, &data, &length), 0);
  ASSERT_EQ(length, 16);
  ASSERT_NE(data, nullptr);
  EXPECT_EQ(memcmp(data, reinterpret_cast<char*>(body) + 8, 16), 0);
  taosMemoryFree(data);
  memcpy(reinterpret_cast<char*>(body) + 8, &kStreamId, sizeof(kStreamId));
  EXPECT_EQ(process(TDMT_STREAM_DELETE_CHECKPOINT, body, 16), 0);
  EXPECT_FALSE(taosCheckExistFile((dataDir + "/snode/checkpoint/1234.ck").c_str()));
}

TEST_F(SnodeMessageTest, ReloadCheckpointEnvelopeRequiresDedicatedRequestAndCompleteHeader) {
  char message[sizeof(SMsgHead) + STREAM_RELOAD_CHECKPOINT_HEADER_SIZE] = {};
  int32_t command = STREAM_RELOAD_PROMOTE_CHECKPOINT;
  memcpy(message + sizeof(SMsgHead) + INT_BYTES, &command, INT_BYTES);
  memcpy(message + sizeof(SMsgHead) + 2 * INT_BYTES, &kStreamId, LONG_BYTES);
  for (int32_t size = 0; size < static_cast<int32_t>(sizeof(message)); ++size) {
    ASSERT_EQ(0, process(TDMT_STREAM_RELOAD_CHECKPOINT, message, size));
    EXPECT_EQ(TSDB_CODE_INVALID_MSG, responseCode);
  }
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, process(TDMT_STREAM_SYNC_CHECKPOINT, message, sizeof(message)));
  expectActiveCheckpoint({});
}

TEST_F(SnodeMessageTest, AbortingAnUnfrozenHandoffRemovesOnlyItsProvisionalCopy) {
  auto target = checkpoint(7, 251);
  ASSERT_EQ(0, handoff(STREAM_RELOAD_STAGE_CHECKPOINT, 11, 7, target));
  ASSERT_EQ(0, handoff(STREAM_RELOAD_CANCEL_CHECKPOINT, 10, 7));
  ASSERT_EQ(0, handoff(STREAM_RELOAD_CANCEL_CHECKPOINT, 11, 6));
  ASSERT_TRUE(taosCheckExistFile((dataDir + "/snode/checkpoint/1234.stage").c_str()));
  ASSERT_EQ(0, handoff(STREAM_RELOAD_CANCEL_CHECKPOINT, 11, 7));
  EXPECT_FALSE(taosCheckExistFile((dataDir + "/snode/checkpoint/1234.stage").c_str()));
  EXPECT_EQ(0, handoff(STREAM_RELOAD_CANCEL_CHECKPOINT, 11, 7));
  EXPECT_EQ(TSDB_CODE_NOT_FOUND, handoff(STREAM_RELOAD_PROMOTE_CHECKPOINT, 11, 7));
  expectActiveCheckpoint({});
}

TEST_F(SnodeMessageTest, ReloadStageRemainsPrivateUntilAMatchingPromotion) {
  const auto data = checkpoint(5, 100);
  ASSERT_EQ(TSDB_CODE_NOT_FOUND, handoff(STREAM_RELOAD_PROMOTE_CHECKPOINT, 11, 5));
  ASSERT_EQ(0, handoff(STREAM_RELOAD_STAGE_CHECKPOINT, 11, 5, data));
  ASSERT_EQ(0, handoff(STREAM_RELOAD_STAGE_CHECKPOINT, 11, 5, data));
  EXPECT_EQ(TSDB_CODE_MND_STREAM_NOT_AVAILABLE, handoff(STREAM_RELOAD_STAGE_CHECKPOINT, 11, 5, checkpoint(5, 99)));
  EXPECT_EQ(TSDB_CODE_NOT_FOUND, handoff(STREAM_RELOAD_PROMOTE_CHECKPOINT, 22, 5));
  EXPECT_EQ(TSDB_CODE_MND_STREAM_NOT_AVAILABLE, handoff(STREAM_RELOAD_PROMOTE_CHECKPOINT, 11, 6));
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, handoff(STREAM_RELOAD_STAGE_CHECKPOINT, 11, 6, data));
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, handoff(STREAM_RELOAD_PROMOTE_CHECKPOINT, 11, 5, data));
  expectActiveCheckpoint({});
  int64_t probe[3] = {};
  const int32_t command = -1;
  memcpy(reinterpret_cast<char*>(probe) + sizeof(SMsgHead) + INT_BYTES, &command, INT_BYTES);
  memcpy(reinterpret_cast<char*>(probe) + sizeof(SMsgHead) + 2 * INT_BYTES, &kStreamId, LONG_BYTES);
  ASSERT_EQ(0, process(TDMT_STREAM_SYNC_CHECKPOINT, probe, sizeof(probe)));
  ASSERT_EQ(2 * INT_BYTES + LONG_BYTES, responseBody.size());
  EXPECT_EQ(0, memcmp(responseBody.data(), reinterpret_cast<char*>(probe) + sizeof(SMsgHead), responseBody.size()));

  ASSERT_EQ(0, handoff(STREAM_RELOAD_PROMOTE_CHECKPOINT, 11, 5));
  expectActiveCheckpoint(data);
  ASSERT_EQ(0, handoff(STREAM_RELOAD_PROMOTE_CHECKPOINT, 11, 5));
  auto next = checkpoint(6, 120);
  ASSERT_EQ(0, handoff(STREAM_RELOAD_STAGE_CHECKPOINT, 22, 6, next));
  EXPECT_EQ(TSDB_CODE_NOT_FOUND, handoff(STREAM_RELOAD_PROMOTE_CHECKPOINT, 11, 5));
  expectActiveCheckpoint(data);
  ASSERT_EQ(0, handoff(STREAM_RELOAD_PROMOTE_CHECKPOINT, 22, 6));
  expectActiveCheckpoint(next);
  int64_t drop[] = {0, kStreamId};
  ASSERT_EQ(0, process(TDMT_STREAM_DELETE_CHECKPOINT, drop, sizeof(drop)));
  EXPECT_EQ(TSDB_CODE_NOT_FOUND, handoff(STREAM_RELOAD_PROMOTE_CHECKPOINT, 22, 6));
  expectActiveCheckpoint({});
}

TEST_F(SnodeMessageTest, ReloadStageAndPromotionCannotReplaceConflictingActiveCheckpoint) {
  auto target = checkpoint(7, 250);
  ASSERT_EQ(0, handoff(STREAM_RELOAD_STAGE_CHECKPOINT, 11, 7, target));
  for (auto active : {checkpoint(7, 249), checkpoint(8, 300)}) {
    ASSERT_EQ(0, streamWriteCheckPoint(kStreamId, active.data(), active.size()));
    EXPECT_EQ(TSDB_CODE_MND_STREAM_NOT_AVAILABLE, handoff(STREAM_RELOAD_STAGE_CHECKPOINT, 11, 7, target));
    EXPECT_EQ(TSDB_CODE_MND_STREAM_NOT_AVAILABLE, handoff(STREAM_RELOAD_REPAIR_CHECKPOINT, 11, 7, target));
    EXPECT_EQ(TSDB_CODE_MND_STREAM_NOT_AVAILABLE, handoff(STREAM_RELOAD_PROMOTE_CHECKPOINT, 11, 7));
    expectActiveCheckpoint(active);
  }
}

TEST_F(SnodeMessageTest, ReloadPromotionDetectsCorruptionOfStagedBytes) {
  auto target = checkpoint(7, 251);
  ASSERT_EQ(0, handoff(STREAM_RELOAD_STAGE_CHECKPOINT, 11, 7, target));
  TdFilePtr file = taosOpenFile((dataDir + "/snode/checkpoint/1234.stage").c_str(), TD_FILE_READ | TD_FILE_WRITE);
  ASSERT_NE(nullptr, file);
  int64_t fileSize = 0;
  ASSERT_EQ(0, taosFStatFile(file, &fileSize, nullptr));
  uint8_t byte = 0;
  ASSERT_EQ(1, taosPReadFile(file, &byte, 1, fileSize - 1));
  byte ^= 0xFF;
  ASSERT_EQ(1, taosPWriteFile(file, &byte, 1, fileSize - 1));
  ASSERT_EQ(0, taosCloseFile(&file));
  EXPECT_EQ(TSDB_CODE_FILE_CORRUPTED, handoff(STREAM_RELOAD_PROMOTE_CHECKPOINT, 11, 7));
  expectActiveCheckpoint({});
  EXPECT_EQ(TSDB_CODE_FILE_CORRUPTED, handoff(STREAM_RELOAD_STAGE_CHECKPOINT, 11, 7, target));
  ASSERT_EQ(0, handoff(STREAM_RELOAD_REPAIR_CHECKPOINT, 11, 7, target));
  ASSERT_EQ(0, handoff(STREAM_RELOAD_PROMOTE_CHECKPOINT, 11, 7));
  expectActiveCheckpoint(target);
}

class SnodeCheckpointMigrationTest : public SnodeMessageTest {
 protected:
  char savedKey[sizeof(tsMetaKey)] = {};
  int32_t savedAlgorithm = 0;

  void SetUp() override {
    memcpy(savedKey, tsMetaKey, sizeof(tsMetaKey));
    savedAlgorithm = tsEncryptAlgorithmType;
    memset(tsMetaKey, 0, sizeof(tsMetaKey));
    tsEncryptAlgorithmType = TSDB_ENCRYPT_ALGO_NONE;
    SnodeMessageTest::SetUp();
  }

  void TearDown() override {
    memcpy(tsMetaKey, savedKey, sizeof(tsMetaKey));
    tsEncryptAlgorithmType = savedAlgorithm;
    SnodeMessageTest::TearDown();
  }

  void enableEncryption() {
    tstrncpy(tsMetaKey, "1234567890123456", sizeof(tsMetaKey));
    tsEncryptAlgorithmType = TSDB_ENCRYPT_ALGO_SM4;
  }
};

TEST_F(SnodeCheckpointMigrationTest, MigratesLoneStageWithoutPublishingAndCanRepeatBeforeFlagIsSaved) {
  auto target = checkpoint(7, 251);
  ASSERT_EQ(0, handoff(STREAM_RELOAD_STAGE_CHECKPOINT, 11, 7, target));
  const auto stage = dataDir + "/snode/checkpoint/1234.stage";
  int64_t plainSize = 0, encryptedSize = 0;
  ASSERT_EQ(0, taosStatFile(stage.c_str(), &plainSize, nullptr, nullptr));
  enableEncryption();
  ASSERT_EQ(0, streamMigrateCheckpointFiles());
  ASSERT_EQ(0, taosStatFile(stage.c_str(), &encryptedSize, nullptr, nullptr));
  // The stage (envelope, WAL checkpoint and CRC) takes 72 bytes before CBC padding.
  EXPECT_GT(encryptedSize, plainSize);
  expectActiveCheckpoint({});
  // A restart after the stage rename and before the node flag must not rewrite the encrypted record.
  ASSERT_EQ(0, taosMkDir((stage + ".tmp").c_str()));
  ASSERT_EQ(0, streamMigrateCheckpointFiles());
  EXPECT_EQ(TSDB_CODE_NOT_FOUND, handoff(STREAM_RELOAD_PROMOTE_CHECKPOINT, 12, 7));
  ASSERT_EQ(0, handoff(STREAM_RELOAD_PROMOTE_CHECKPOINT, 11, 7));
  expectActiveCheckpoint(target);
}

TEST_F(SnodeCheckpointMigrationTest, ContinuesWithPlainStageAndPreviouslyEncryptedActiveCheckpoint) {
  auto target = checkpoint(7, 251);
  ASSERT_EQ(0, handoff(STREAM_RELOAD_STAGE_CHECKPOINT, 11, 7, target));
  enableEncryption();
  auto active = checkpoint(6, 200);
  ASSERT_EQ(0, streamWriteCheckPoint(kStreamId, active.data(), active.size()));
  ASSERT_EQ(0, taosMkDir((dataDir + "/snode/checkpoint/1234.tmp").c_str()));
  ASSERT_EQ(0, streamMigrateCheckpointFiles());
  expectActiveCheckpoint(active);
  taosRemoveDir((dataDir + "/snode/checkpoint/1234.tmp").c_str());
  ASSERT_EQ(0, handoff(STREAM_RELOAD_PROMOTE_CHECKPOINT, 11, 7));
  expectActiveCheckpoint(target);
}

TEST_F(SnodeCheckpointMigrationTest, MigratesLegacyRawActiveAndBlockAlignedStage) {
  auto active = checkpoint(6, 200);
  TdFilePtr file = taosOpenFile((dataDir + "/snode/checkpoint/1234.ck").c_str(), TD_FILE_CREATE | TD_FILE_WRITE);
  ASSERT_NE(nullptr, file);
  ASSERT_EQ(static_cast<int64_t>(active.size()), taosWriteFile(file, active.data(), active.size()));
  ASSERT_EQ(0, taosCloseFile(&file));

  auto target = checkpoint(7, 251);
  // Checkpoint format 2 adds lastScanVersion after startVersion. With this payload, the stage plus CRC
  // is exactly 80 bytes both before and after encryption.
  int64_t saved = 251;
  target.insert(target.end() - INT_BYTES, LONG_BYTES, 0);
  memcpy(target.data() + target.size() - INT_BYTES - LONG_BYTES, &saved, LONG_BYTES);
  int32_t frame = static_cast<int32_t>(target.size() - INT_BYTES);
  int32_t format = STREAM_TRIGGER_CHECKPOINT_ADD_LAST_SCAN_VERSION;
  memcpy(target.data(), &frame, INT_BYTES);
  memcpy(target.data() + 2 * INT_BYTES + LONG_BYTES, &format, INT_BYTES);
  ASSERT_EQ(0, handoff(STREAM_RELOAD_STAGE_CHECKPOINT, 11, 7, target));
  enableEncryption();
  ASSERT_EQ(0, streamMigrateCheckpointFiles());
  ASSERT_EQ(0, streamMigrateCheckpointFiles());
  expectActiveCheckpoint(active);
  ASSERT_EQ(0, handoff(STREAM_RELOAD_PROMOTE_CHECKPOINT, 11, 7));
  expectActiveCheckpoint(target);
}

TEST_F(SnodeCheckpointMigrationTest, RemovesOnlyAbandonedCheckpointTempFiles) {
  const auto directory = dataDir + "/snode/checkpoint/";
  for (const char* name : {"1234.tmp", "1234.stage.tmp", "backup.stage.tmp", "01234.tmp", "1234.stage.tmp.save"}) {
    TdFilePtr file = taosOpenFile((directory + name).c_str(), TD_FILE_CREATE | TD_FILE_WRITE | TD_FILE_TRUNC);
    ASSERT_NE(nullptr, file);
    ASSERT_EQ(0, taosCloseFile(&file));
  }
  ASSERT_EQ(0, taosMkDir((directory + "5678.stage.tmp").c_str()));
  enableEncryption();
  ASSERT_EQ(0, streamMigrateCheckpointFiles());
  EXPECT_FALSE(taosCheckExistFile((directory + "1234.tmp").c_str()));
  EXPECT_FALSE(taosCheckExistFile((directory + "1234.stage.tmp").c_str()));
  EXPECT_TRUE(taosIsDir((directory + "5678.stage.tmp").c_str()));
  for (const char* name : {"backup.stage.tmp", "01234.tmp", "1234.stage.tmp.save"})
    EXPECT_TRUE(taosCheckExistFile((directory + name).c_str()));
}

TEST_F(SnodeCheckpointMigrationTest, CorruptStageCannotBeMarkedMigrated) {
  auto target = checkpoint(7, 251);
  ASSERT_EQ(0, handoff(STREAM_RELOAD_STAGE_CHECKPOINT, 11, 7, target));
  auto stage = dataDir + "/snode/checkpoint/1234.stage";
  TdFilePtr file = taosOpenFile(stage.c_str(), TD_FILE_READ | TD_FILE_WRITE);
  ASSERT_NE(nullptr, file);
  int64_t size = 0;
  ASSERT_EQ(0, taosFStatFile(file, &size, nullptr));
  uint8_t byte = 0;
  ASSERT_EQ(1, taosPReadFile(file, &byte, 1, size - 1));
  byte ^= 1;
  ASSERT_EQ(1, taosPWriteFile(file, &byte, 1, size - 1));
  ASSERT_EQ(0, taosCloseFile(&file));
  enableEncryption();
  EXPECT_EQ(TSDB_CODE_FILE_CORRUPTED, streamMigrateCheckpointFiles());
  int64_t preservedSize = 0;
  ASSERT_EQ(0, taosStatFile(stage.c_str(), &preservedSize, nullptr, nullptr));
  EXPECT_EQ(size, preservedSize);
  expectActiveCheckpoint({});
}

TEST_F(SnodeMessageTest, PeerReplyCanRepairUnreadableLocalCheckpointAndNeverRegressesItsVersion) {
  TdFilePtr file = taosOpenFile((dataDir + "/snode/checkpoint/1234.ck").c_str(), TD_FILE_CREATE | TD_FILE_WRITE);
  ASSERT_NE(nullptr, file);
  ASSERT_EQ(0, taosCloseFile(&file));
  auto data = checkpoint(6, 100);
  ASSERT_EQ(0, process(TDMT_STREAM_SYNC_CHECKPOINT_RSP, data.data(), data.size()));
  expectActiveCheckpoint(data);
  auto older = checkpoint(5, 90);
  ASSERT_EQ(0, process(TDMT_STREAM_SYNC_CHECKPOINT_RSP, older.data(), older.size()));
  expectActiveCheckpoint(data);
}

TEST_F(SnodeMessageTest, CheckpointWriteFailureDoesNotMarkReadyOrAcknowledgeSuccess) {
  // A directory at the checkpoint filename forces the real file write to fail.
  ASSERT_EQ(taosMkDir((dataDir + "/snode/checkpoint/1234.ck").c_str()), 0);
  int64_t body[3] = {};
  int32_t version = 1;
  memcpy(reinterpret_cast<char*>(body) + 12, &version, sizeof(version));
  memcpy(reinterpret_cast<char*>(body) + 16, &kStreamId, sizeof(kStreamId));
  EXPECT_NE(process(TDMT_STREAM_SYNC_CHECKPOINT_RSP, reinterpret_cast<char*>(body) + 8, 16), 0);
  EXPECT_EQ(trigger.checkpointSyncState, STREAM_CHECKPOINT_SYNC_RETRY);
  EXPECT_NE(process(TDMT_STREAM_SYNC_CHECKPOINT, body, 24), 0);
  EXPECT_NE(responseCode, 0);

  // A later background sync failure must not restart an already ready task.
  trigger.checkpointSyncState = STREAM_CHECKPOINT_SYNC_READY;
  EXPECT_NE(process(TDMT_STREAM_SYNC_CHECKPOINT_RSP, reinterpret_cast<char*>(body) + 8, 16), 0);
  EXPECT_EQ(trigger.checkpointSyncState, STREAM_CHECKPOINT_SYNC_READY);
}

TEST_F(SnodeMessageTest, CheckpointWriteRejectsShortDataWithoutCreatingFile) {
  char body[16] = {};
  for (int32_t length = 0; length < 16; ++length) {
    EXPECT_EQ(streamWriteCheckPoint(kStreamId, body, length), TSDB_CODE_INVALID_PARA);
  }
  EXPECT_FALSE(taosCheckExistFile((dataDir + "/snode/checkpoint/1234.ck").c_str()));
}

static int64_t failCheckpointBodyWrite(TdFilePtr file, const void* data, int64_t length) {
  if (length == sizeof(int64_t)) return taosPWriteFile(file, data, length, 0);
  terrno = TAOS_SYSTEM_ERROR(ENOSPC);
  return -1;
}

TEST_F(SnodeMessageTest, FailedFirstWriteDoesNotPublishPartialCheckpoint) {
  int32_t checkpoint[7] = {};
  checkpoint[0] = sizeof(checkpoint) - INT_BYTES;
  checkpoint[1] = 2;
  checkpoint[4] = 1;
  memcpy(checkpoint + 2, &kStreamId, sizeof(kStreamId));
  Stub stub;
  stub.set(taosWriteFile, failCheckpointBodyWrite);
  EXPECT_EQ(streamWriteCheckPoint(kStreamId, checkpoint, sizeof(checkpoint)), TAOS_SYSTEM_ERROR(ENOSPC));
  EXPECT_FALSE(taosCheckExistFile((dataDir + "/snode/checkpoint/1234.ck").c_str()));
  stub.reset(taosWriteFile);

  ASSERT_EQ(streamWriteCheckPoint(kStreamId, checkpoint, sizeof(checkpoint)), 0);
  void*   data = nullptr;
  int64_t length = 0;
  ASSERT_EQ(streamReadCheckPoint(kStreamId, &data, &length), 0);
  ASSERT_EQ(length, sizeof(checkpoint));
  ASSERT_NE(data, nullptr);
  EXPECT_EQ(memcmp(data, checkpoint, sizeof(checkpoint)), 0);
  taosMemoryFree(data);
}

TEST_F(SnodeMessageTest, CheckpointWriteTruncatesStaleTempFile) {
  const auto temp = dataDir + "/snode/checkpoint/1234.tmp";
  TdFilePtr  fp = taosOpenFile(temp.c_str(), TD_FILE_CREATE | TD_FILE_WRITE | TD_FILE_TRUNC);
  ASSERT_NE(fp, nullptr);
  char stale[64] = {};
  ASSERT_EQ(taosWriteFile(fp, stale, sizeof(stale)), sizeof(stale));
  ASSERT_EQ(taosCloseFile(&fp), 0);
  int32_t checkpoint[7] = {};
  checkpoint[0] = sizeof(checkpoint) - INT_BYTES;
  checkpoint[1] = 2;
  checkpoint[4] = 1;
  memcpy(checkpoint + 2, &kStreamId, sizeof(kStreamId));
  ASSERT_EQ(streamWriteCheckPoint(kStreamId, checkpoint, sizeof(checkpoint)), 0);
  EXPECT_FALSE(taosCheckExistFile(temp.c_str()));
  void*   data = nullptr;
  int64_t length = 0;
  ASSERT_EQ(streamReadCheckPoint(kStreamId, &data, &length), 0);
  EXPECT_EQ(length, sizeof(checkpoint));
  ASSERT_NE(data, nullptr);
  if (length == sizeof(checkpoint)) EXPECT_EQ(memcmp(data, checkpoint, sizeof(checkpoint)), 0);
  taosMemoryFree(data);
}

TEST_F(SnodeMessageTest, CheckpointReadRejectsShortLegacyAndLengthPrefixedFiles) {
  const auto file = dataDir + "/snode/checkpoint/1234.ck";
  for (bool prefixed : {false, true}) {
    for (int64_t length = 0; length < 16; ++length) {
      SCOPED_TRACE(::testing::Message() << "prefixed=" << prefixed << " length=" << length);
      TdFilePtr fp = taosOpenFile(file.c_str(), TD_FILE_CREATE | TD_FILE_WRITE | TD_FILE_TRUNC);
      ASSERT_NE(fp, nullptr);
      if (prefixed) ASSERT_EQ(taosWriteFile(fp, &length, sizeof(length)), sizeof(length));
      char body[16] = {};
      ASSERT_EQ(taosWriteFile(fp, body, length), length);
      ASSERT_EQ(taosCloseFile(&fp), 0);
      void*   data = nullptr;
      int64_t dataLen = 0;
      EXPECT_EQ(streamReadCheckPoint(kStreamId, &data, &dataLen), TSDB_CODE_FILE_CORRUPTED);
      EXPECT_EQ(data, nullptr);
      EXPECT_EQ(dataLen, 0);
      taosMemoryFree(data);
    }
  }
}

TEST_F(SnodeMessageTest, CheckpointReadPreservesValidLegacyFormat) {
  int64_t body[2] = {};
  int32_t frameLength = 12;
  int32_t version = 1;
  memcpy(body, &frameLength, sizeof(frameLength));
  memcpy(reinterpret_cast<char*>(body) + 4, &version, sizeof(version));
  memcpy(reinterpret_cast<char*>(body) + 8, &kStreamId, sizeof(kStreamId));
  TdFilePtr fp =
      taosOpenFile((dataDir + "/snode/checkpoint/1234.ck").c_str(), TD_FILE_CREATE | TD_FILE_WRITE | TD_FILE_TRUNC);
  ASSERT_NE(fp, nullptr);
  ASSERT_EQ(taosWriteFile(fp, body, sizeof(body)), sizeof(body));
  ASSERT_EQ(taosCloseFile(&fp), 0);
  void*   data = nullptr;
  int64_t length = 0;
  ASSERT_EQ(streamReadCheckPoint(kStreamId, &data, &length), 0);
  ASSERT_EQ(length, 16);
  ASSERT_NE(data, nullptr);
  EXPECT_EQ(memcmp(data, body, sizeof(body)), 0);
  taosMemoryFree(data);
}

static SEpSet                         checkpointEndpoint = {};
static std::vector<std::vector<char>> checkpointRequests;
static STraceId                       checkpointTrace = {};
static int32_t                        checkpointSendCode = 0;
static int32_t                        checkpointWaits = 0;

static SEpSet* getCheckpointEndpoint(int32_t) { return &checkpointEndpoint; }
static SEpSet* noCheckpointEndpoint(int32_t) { return nullptr; }

static int32_t captureCheckpointRequest(const SEpSet*, SRpcMsg* msg) {
  EXPECT_EQ(msg->msgType, TDMT_STREAM_SYNC_CHECKPOINT);
  auto* body = static_cast<char*>(msg->pCont);
  checkpointRequests.emplace_back(body, body + msg->contLen);
  checkpointTrace = msg->info.traceId;
  rpcFreeCont(msg->pCont);
  return checkpointSendCode;
}

static int32_t captureCheckpointWait(SList*, const void*) {
  // Count scheduled waits; this fixture resumes the context explicitly without a timer.
  ++checkpointWaits;
  return 0;
}

class SnodeCheckpointRecoveryTest : public SnodeMessageTest {
 protected:
  Stub                     stub;
  getSynEpset_f            savedEndpoint = nullptr;
  SSTriggerRealtimeContext context = {};
  int64_t                  errorTaskId = 0;

  void SetUp() override {
    savedEndpoint = gStreamMgmt.getSynEpset;
    SnodeMessageTest::SetUp();
    if (HasFatalFailure()) return;
    checkpointRequests.clear();
    checkpointTrace = {};
    checkpointSendCode = checkpointWaits = 0;
    gStreamMgmt.getSynEpset = getCheckpointEndpoint;
    stub.set(tmsgSendReq, captureCheckpointRequest);
    stub.set(tdListAppend, captureCheckpointWait);
    trigger.task.status = STREAM_STATUS_RUNNING;
    trigger.triggerType = STREAM_TRIGGER_SLIDING;
    trigger.realtimeStarted = 1;
    trigger.historyCalcStarted = true;
    trigger.pRealtimeContext = &context;
    context.pTask = &trigger;
    context.sessionId = 1;  // Realtime session ID used by STRIGGER_CTRL_START.
  }

  void TearDown() override {
    stub.reset(tmsgSendReq);
    stub.reset(tdListAppend);
    gStreamMgmt.getSynEpset = savedEndpoint;
    tSimpleHashCleanup(trigger.pHistoryCutoffTime);
    taosArrayDestroy(trigger.readerList);
    tSimpleHashCleanup(context.pReaderWalProgress);
    SnodeMessageTest::TearDown();
  }

  int32_t resume() {
    SSTriggerCtrlRequest request = {};
    request.type = STRIGGER_CTRL_START;
    request.streamId = kStreamId;
    request.taskId = trigger.task.taskId;
    request.sessionId = context.sessionId;
    int32_t length = tSerializeSTriggerCtrlRequest(nullptr, 0, &request);
    EXPECT_GT(length, 0);
    if (length <= 0) return TSDB_CODE_INVALID_MSG;
    std::vector<char> body(length);
    int32_t           encoded = tSerializeSTriggerCtrlRequest(body.data(), length, &request);
    EXPECT_EQ(encoded, length);
    if (encoded != length) return TSDB_CODE_INVALID_MSG;
    SRpcMsg message = {};
    message.msgType = TDMT_STREAM_TRIGGER_CTRL;
    message.pCont = body.data();
    message.contLen = length;
    return stTriggerTaskProcessRsp(&trigger.task, &message, &errorTaskId);
  }
};

TEST_F(SnodeCheckpointRecoveryTest, FailedPersistenceRetriesAndBecomesReadyAfterStorageRecovers) {
  // Legacy v1 payload: frame length, version, stream ID, format, reader/group counts.
  int32_t checkpoint[7] = {};
  checkpoint[0] = sizeof(checkpoint) - INT_BYTES;
  checkpoint[4] = 1;
  int32_t version = 1;
  memcpy(reinterpret_cast<char*>(checkpoint) + INT_BYTES, &version, sizeof(version));
  memcpy(reinterpret_cast<char*>(checkpoint) + 2 * INT_BYTES, &kStreamId, sizeof(kStreamId));
  ASSERT_EQ(streamWriteCheckPoint(kStreamId, checkpoint, sizeof(checkpoint)), 0);
  const auto blockedTemp = dataDir + "/snode/checkpoint/1234.tmp";
  ASSERT_EQ(taosMkDir(blockedTemp.c_str()), 0);

  version = 2;
  memcpy(reinterpret_cast<char*>(checkpoint) + INT_BYTES, &version, sizeof(version));
  ASSERT_NE(process(TDMT_STREAM_SYNC_CHECKPOINT_RSP, checkpoint, sizeof(checkpoint)), 0);
  EXPECT_EQ(trigger.checkpointSyncState, STREAM_CHECKPOINT_SYNC_RETRY);
  ASSERT_EQ(resume(), 0);
  ASSERT_EQ(checkpointRequests.size(), 1U);
  EXPECT_EQ(checkpointWaits, 1);
  EXPECT_EQ(trigger.checkpointSyncState, STREAM_CHECKPOINT_SYNC_PENDING);

  // An in-flight retry must finish before another request is sent.
  ASSERT_EQ(resume(), 0);
  EXPECT_EQ(checkpointRequests.size(), 1U);
  EXPECT_EQ(checkpointWaits, 2);
  ASSERT_NE(process(TDMT_STREAM_SYNC_CHECKPOINT_RSP, checkpoint, sizeof(checkpoint)), 0);
  EXPECT_EQ(trigger.checkpointSyncState, STREAM_CHECKPOINT_SYNC_RETRY);

  taosRemoveDir(blockedTemp.c_str());
  ASSERT_EQ(resume(), 0);
  ASSERT_EQ(checkpointRequests.size(), 2U);
  EXPECT_EQ(checkpointWaits, 3);
  EXPECT_EQ(trigger.checkpointSyncState, STREAM_CHECKPOINT_SYNC_PENDING);
  for (const auto& request : checkpointRequests) {
    ASSERT_EQ(request.size(), sizeof(SMsgHead) + sizeof(checkpoint));
    int32_t sentVersion = 0;
    memcpy(&sentVersion, request.data() + sizeof(SMsgHead) + INT_BYTES, sizeof(sentVersion));
    EXPECT_EQ(sentVersion, 1);
  }

  ASSERT_EQ(process(TDMT_STREAM_SYNC_CHECKPOINT_RSP, checkpoint, sizeof(checkpoint)), 0);
  EXPECT_EQ(trigger.checkpointSyncState, STREAM_CHECKPOINT_SYNC_READY);
  EXPECT_EQ(trigger.task.status, STREAM_STATUS_RUNNING);
  void*   data = nullptr;
  int64_t length = 0;
  ASSERT_EQ(streamReadCheckPoint(kStreamId, &data, &length), 0);
  ASSERT_EQ(length, sizeof(checkpoint));
  ASSERT_NE(data, nullptr);
  EXPECT_EQ(memcmp(data, checkpoint, sizeof(checkpoint)), 0);
  taosMemoryFree(data);
  ASSERT_EQ(resume(), 0);
  EXPECT_TRUE(context.haveReadCheckpoint);
  EXPECT_EQ(trigger.checkpointVersion, version);
  EXPECT_EQ(context.status, STRIGGER_CONTEXT_FETCH_META);
  EXPECT_EQ(checkpointRequests.size(), 2U);
}

TEST_F(SnodeCheckpointRecoveryTest, ReloadRecoversLocalWalAfterPeerDisconnectAndIgnoresLateReplies) {
  trigger.reloadCheckpointVersion = 4;
  constexpr int32_t vgId = 3;
  constexpr int64_t walCursor = 17;
  int32_t checkpoint[10] = {};
  checkpoint[0] = sizeof(checkpoint) - INT_BYTES;
  checkpoint[1] = 4;
  memcpy(checkpoint + 2, &kStreamId, sizeof(kStreamId));
  checkpoint[4] = 1;  // format v1
  checkpoint[5] = 1;  // one WAL cursor
  checkpoint[6] = vgId;
  memcpy(checkpoint + 7, &walCursor, sizeof(walCursor));
  ASSERT_EQ(0, streamWriteCheckPoint(kStreamId, checkpoint, sizeof(checkpoint)));
  // Restore the saved cursor without dispatching WAL pulls in this fixture.
  trigger.readerList = taosArrayInit(1, sizeof(SStreamTaskAddr));
  ASSERT_NE(nullptr, trigger.readerList);
  SSTriggerWalProgress progress = {};
  context.pReaderWalProgress = tSimpleHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT));
  ASSERT_NE(nullptr, context.pReaderWalProgress);
  ASSERT_EQ(0, tSimpleHashPut(context.pReaderWalProgress, &vgId, sizeof(vgId), &progress, sizeof(progress)));

  ASSERT_EQ(0, streamSyncStartupCheckpoint(&trigger, &checkpointEndpoint));
  const STraceId first = checkpointTrace;
  ASSERT_EQ(kStreamId, first.rootId);
  ASSERT_NE(0, first.msgId);
  const int32_t storageError = TAOS_SYSTEM_ERROR(ENOSPC);
  ASSERT_EQ(storageError, process(TDMT_STREAM_SYNC_CHECKPOINT_RSP, nullptr, 0, storageError, first));
  ASSERT_EQ(STREAM_CHECKPOINT_SYNC_RETRY, trigger.checkpointSyncState);
  ASSERT_EQ(0, resume());
  const STraceId retry = checkpointTrace;
  ASSERT_EQ(kStreamId, retry.rootId);
  ASSERT_NE(first.msgId, retry.msgId);
  ASSERT_EQ(0, process(TDMT_STREAM_SYNC_CHECKPOINT_RSP, nullptr, 0, TSDB_CODE_RPC_BROKEN_LINK, first));
  ASSERT_EQ(STREAM_CHECKPOINT_SYNC_PENDING, trigger.checkpointSyncState);
  ASSERT_EQ(0, process(TDMT_STREAM_SYNC_CHECKPOINT_RSP, nullptr, 0, TSDB_CODE_RPC_BROKEN_LINK, retry));
  ASSERT_EQ(STREAM_CHECKPOINT_SYNC_READY, trigger.checkpointSyncState);

  checkpoint[1] = 2;
  ASSERT_EQ(0, process(TDMT_STREAM_SYNC_CHECKPOINT_RSP, checkpoint, sizeof(checkpoint), 0, first));
  ASSERT_EQ(0, process(TDMT_STREAM_SYNC_CHECKPOINT_RSP, checkpoint, sizeof(checkpoint), 0, retry));
  ASSERT_EQ(0, process(TDMT_STREAM_SYNC_CHECKPOINT_RSP, checkpoint, sizeof(checkpoint)));
  ASSERT_EQ(0, resume());
  EXPECT_TRUE(context.haveReadCheckpoint);
  EXPECT_EQ(4, trigger.checkpointVersion);
  auto* recovered = static_cast<SSTriggerWalProgress*>(tSimpleHashGet(context.pReaderWalProgress, &vgId, sizeof(vgId)));
  ASSERT_NE(nullptr, recovered);
  EXPECT_EQ(walCursor, recovered->doneVer);
}

TEST_F(SnodeCheckpointRecoveryTest, StartupPeerFailureFallsBackToLocalCheckpoint) {
  int32_t checkpoint[7] = {};
  checkpoint[0] = sizeof(checkpoint) - INT_BYTES;
  checkpoint[4] = 1;
  int32_t version = 1;
  memcpy(reinterpret_cast<char*>(checkpoint) + INT_BYTES, &version, sizeof(version));
  memcpy(reinterpret_cast<char*>(checkpoint) + 2 * INT_BYTES, &kStreamId, sizeof(kStreamId));
  ASSERT_EQ(0, streamWriteCheckPoint(kStreamId, checkpoint, sizeof(checkpoint)));

  trigger.checkpointSyncState = STREAM_CHECKPOINT_SYNC_PENDING;
  ASSERT_EQ(0, streamSyncStartupCheckpoint(&trigger, &checkpointEndpoint));
  ASSERT_EQ(1U, checkpointRequests.size());
  const STraceId first = checkpointTrace;
  ASSERT_EQ(kStreamId, first.rootId);
  ASSERT_NE(0, first.msgId);

  EXPECT_EQ(0, process(TDMT_STREAM_SYNC_CHECKPOINT_RSP, nullptr, 0, TSDB_CODE_RPC_NETWORK_UNAVAIL, first));
  ASSERT_EQ(STREAM_CHECKPOINT_SYNC_READY, trigger.checkpointSyncState);

  ASSERT_EQ(0, resume());
  EXPECT_TRUE(context.haveReadCheckpoint);
  EXPECT_EQ(1U, checkpointRequests.size());
  EXPECT_EQ(version, trigger.checkpointVersion);
}

TEST_F(SnodeCheckpointRecoveryTest, StartupPeerSendFailureFallsBackToLocalCheckpoint) {
  trigger.checkpointSyncState = STREAM_CHECKPOINT_SYNC_PENDING;
  checkpointSendCode = TSDB_CODE_RPC_NETWORK_UNAVAIL;
  ASSERT_EQ(0, streamSyncStartupCheckpoint(&trigger, &checkpointEndpoint));
  ASSERT_EQ(1U, checkpointRequests.size());
  EXPECT_EQ(STREAM_CHECKPOINT_SYNC_READY, trigger.checkpointSyncState);
}

TEST_F(SnodeCheckpointRecoveryTest, ReloadStillRejectsMissingLocalCheckpointAfterPeerTimeout) {
  trigger.reloadCheckpointVersion = 4;
  ASSERT_EQ(0, streamSyncStartupCheckpoint(&trigger, &checkpointEndpoint));
  ASSERT_EQ(0, process(TDMT_STREAM_SYNC_CHECKPOINT_RSP, nullptr, 0, TSDB_CODE_RPC_TIMEOUT, checkpointTrace));
  ASSERT_EQ(STREAM_CHECKPOINT_SYNC_READY, trigger.checkpointSyncState);
  EXPECT_EQ(TSDB_CODE_MND_STREAM_NOT_AVAILABLE, resume());
  EXPECT_FALSE(context.haveReadCheckpoint);
}

TEST_F(SnodeCheckpointRecoveryTest, PendingResponseDoesNotResendCheckpoint) {
  ASSERT_EQ(resume(), 0);
  ASSERT_EQ(resume(), 0);
  EXPECT_TRUE(checkpointRequests.empty());
  EXPECT_EQ(checkpointWaits, 2);
  EXPECT_EQ(trigger.checkpointSyncState, STREAM_CHECKPOINT_SYNC_PENDING);
}

TEST_F(SnodeCheckpointRecoveryTest, PeerWriteFailureRetriesAfterStorageRecovers) {
  int32_t checkpoint[7] = {};
  checkpoint[0] = sizeof(checkpoint) - INT_BYTES;
  checkpoint[1] = 1;
  checkpoint[4] = 1;
  memcpy(checkpoint + 2, &kStreamId, sizeof(kStreamId));
  const auto peerDir = dataDir + "/peer";
  ASSERT_EQ(taosMulMkDir((peerDir + "/snode/checkpoint").c_str()), 0);
  tstrncpy(tsDataDir, peerDir.c_str(), PATH_MAX);
  ASSERT_EQ(streamWriteCheckPoint(kStreamId, checkpoint, sizeof(checkpoint)), 0);
  const auto blockedTemp = peerDir + "/snode/checkpoint/1234.tmp";
  ASSERT_EQ(taosMkDir(blockedTemp.c_str()), 0);

  tstrncpy(tsDataDir, dataDir.c_str(), PATH_MAX);
  checkpoint[1] = 2;
  ASSERT_EQ(streamWriteCheckPoint(kStreamId, checkpoint, sizeof(checkpoint)), 0);
  ASSERT_EQ(streamSyncWriteCheckpoint(kStreamId, &checkpointEndpoint, nullptr, 0), 0);
  ASSERT_EQ(checkpointRequests.size(), 1U);

  // Execute the peer's actual request handler, then deliver its actual error response.
  tstrncpy(tsDataDir, peerDir.c_str(), PATH_MAX);
  auto&         request = checkpointRequests.front();
  const int32_t error = process(TDMT_STREAM_SYNC_CHECKPOINT, request.data(), request.size());
  ASSERT_NE(error, 0);
  ASSERT_EQ(responseCode, error);
  EXPECT_EQ(responseBody.size(), 16U);
  tstrncpy(tsDataDir, dataDir.c_str(), PATH_MAX);
  EXPECT_EQ(process(TDMT_STREAM_SYNC_CHECKPOINT_RSP, responseBody.empty() ? nullptr : responseBody.data(),
                    responseBody.size(), responseCode),
            error);
  ASSERT_EQ(trigger.checkpointSyncState, STREAM_CHECKPOINT_SYNC_RETRY);
  ASSERT_EQ(resume(), 0);
  ASSERT_EQ(checkpointRequests.size(), 2U);
  EXPECT_EQ(trigger.checkpointSyncState, STREAM_CHECKPOINT_SYNC_PENDING);
  ASSERT_EQ(resume(), 0);
  EXPECT_EQ(checkpointRequests.size(), 2U);

  taosRemoveDir(blockedTemp.c_str());
  tstrncpy(tsDataDir, peerDir.c_str(), PATH_MAX);
  auto& retry = checkpointRequests.back();
  ASSERT_EQ(process(TDMT_STREAM_SYNC_CHECKPOINT, retry.data(), retry.size()), 0);
  ASSERT_EQ(responseCode, 0);
  ASSERT_EQ(responseBody.size(), 16U);
  void*   data = nullptr;
  int64_t length = 0;
  ASSERT_EQ(streamReadCheckPoint(kStreamId, &data, &length), 0);
  ASSERT_EQ(length, sizeof(checkpoint));
  ASSERT_NE(data, nullptr);
  EXPECT_EQ(memcmp(data, checkpoint, sizeof(checkpoint)), 0);
  taosMemoryFree(data);

  tstrncpy(tsDataDir, dataDir.c_str(), PATH_MAX);
  ASSERT_EQ(process(TDMT_STREAM_SYNC_CHECKPOINT_RSP, responseBody.data(), responseBody.size(), responseCode), 0);
  EXPECT_EQ(trigger.checkpointSyncState, STREAM_CHECKPOINT_SYNC_READY);
  ASSERT_EQ(resume(), 0);
  EXPECT_TRUE(context.haveReadCheckpoint);
  EXPECT_EQ(trigger.checkpointVersion, 2);
  EXPECT_EQ(context.status, STRIGGER_CONTEXT_FETCH_META);
  EXPECT_EQ(checkpointRequests.size(), 2U);
}

TEST_F(SnodeCheckpointRecoveryTest, MissingRetryPeerPropagatesToTriggerErrorHandling) {
  trigger.checkpointSyncState = STREAM_CHECKPOINT_SYNC_RETRY;
  gStreamMgmt.getSynEpset = noCheckpointEndpoint;
  EXPECT_EQ(resume(), TSDB_CODE_SNODE_NOT_FOUND);
  EXPECT_TRUE(checkpointRequests.empty());
  EXPECT_EQ(checkpointWaits, 0);
  EXPECT_EQ(errorTaskId, trigger.task.taskId);
  EXPECT_EQ(trigger.checkpointSyncState, STREAM_CHECKPOINT_SYNC_RETRY);
}

TEST_F(SnodeCheckpointRecoveryTest, CorruptPeerCheckpointFailsStartupWithoutRetrying) {
  int32_t checkpoint[7] = {};
  checkpoint[0] = sizeof(checkpoint) - INT_BYTES;
  checkpoint[1] = 2;
  checkpoint[4] = 1;
  memcpy(checkpoint + 2, &kStreamId, sizeof(kStreamId));
  ASSERT_EQ(streamWriteCheckPoint(kStreamId, checkpoint, sizeof(checkpoint)), 0);
  ASSERT_EQ(streamSyncWriteCheckpoint(kStreamId, &checkpointEndpoint, nullptr, 0), 0);
  ASSERT_EQ(checkpointRequests.size(), 1U);

  const auto peerDir = dataDir + "/peer";
  ASSERT_EQ(taosMulMkDir((peerDir + "/snode/checkpoint").c_str()), 0);
  const auto peerFile = peerDir + "/snode/checkpoint/1234.ck";
  TdFilePtr  fp = taosOpenFile(peerFile.c_str(), TD_FILE_CREATE | TD_FILE_WRITE | TD_FILE_TRUNC);
  ASSERT_NE(fp, nullptr);
  int64_t originalLength = sizeof(checkpoint);
  ASSERT_EQ(taosWriteFile(fp, &originalLength, sizeof(originalLength)), sizeof(originalLength));
  ASSERT_EQ(taosCloseFile(&fp), 0);
  tstrncpy(tsDataDir, peerDir.c_str(), PATH_MAX);
  auto& request = checkpointRequests.front();
  ASSERT_EQ(process(TDMT_STREAM_SYNC_CHECKPOINT, request.data(), request.size()), TSDB_CODE_FILE_CORRUPTED);
  ASSERT_EQ(responseCode, TSDB_CODE_FILE_CORRUPTED);
  ASSERT_EQ(responseBody.size(), 16U);
  int64_t fileSize = 0;
  ASSERT_EQ(taosStatFile(peerFile.c_str(), &fileSize, nullptr, nullptr), 0);
  EXPECT_EQ(fileSize, sizeof(originalLength));

  tstrncpy(tsDataDir, dataDir.c_str(), PATH_MAX);
  EXPECT_EQ(process(TDMT_STREAM_SYNC_CHECKPOINT_RSP, responseBody.data(), responseBody.size(), responseCode),
            TSDB_CODE_FILE_CORRUPTED);
  const int32_t error = resume();
  EXPECT_EQ(error, TSDB_CODE_FILE_CORRUPTED);
  EXPECT_EQ(errorTaskId, trigger.task.taskId);
  // A late success must not clear the terminal startup error.
  EXPECT_EQ(process(TDMT_STREAM_SYNC_CHECKPOINT_RSP, responseBody.data(), responseBody.size()), 0);
  EXPECT_EQ(resume(), TSDB_CODE_FILE_CORRUPTED);
  // Apply the same task-error callback used by the Trigger worker on a failed resume.
  streamHandleTaskError(kStreamId, errorTaskId, error);
  EXPECT_EQ(trigger.task.status, STREAM_STATUS_FAILED);
  EXPECT_EQ(trigger.task.errorCode, TSDB_CODE_FILE_CORRUPTED);
  EXPECT_FALSE(context.haveReadCheckpoint);
  EXPECT_EQ(checkpointWaits, 0);
  EXPECT_EQ(checkpointRequests.size(), 1U);
}

TEST_F(SnodeCheckpointRecoveryTest, CorruptBackgroundCheckpointDoesNotInvalidateReadyTask) {
  trigger.checkpointSyncState = STREAM_CHECKPOINT_SYNC_READY;
  int32_t sentinel[4] = {0, -1, 0, 0};
  memcpy(sentinel + 2, &kStreamId, sizeof(kStreamId));
  EXPECT_EQ(process(TDMT_STREAM_SYNC_CHECKPOINT_RSP, sentinel, sizeof(sentinel), TSDB_CODE_FILE_CORRUPTED),
            TSDB_CODE_FILE_CORRUPTED);
  EXPECT_EQ(trigger.checkpointSyncState, STREAM_CHECKPOINT_SYNC_READY);
  EXPECT_EQ(trigger.task.status, STREAM_STATUS_RUNNING);
  EXPECT_EQ(trigger.task.errorCode, 0);
}

TEST_F(SnodeCheckpointRecoveryTest, RetryPeerDisconnectFallsBackToLocalCheckpoint) {
  int32_t checkpoint[7] = {};
  checkpoint[0] = sizeof(checkpoint) - INT_BYTES;
  checkpoint[1] = 1;
  checkpoint[4] = 1;
  memcpy(checkpoint + 2, &kStreamId, sizeof(kStreamId));
  ASSERT_EQ(streamWriteCheckPoint(kStreamId, checkpoint, sizeof(checkpoint)), 0);

  trigger.checkpointSyncState = STREAM_CHECKPOINT_SYNC_RETRY;
  checkpointSendCode = TSDB_CODE_RPC_BROKEN_LINK;
  ASSERT_EQ(resume(), 0);
  ASSERT_EQ(checkpointRequests.size(), 1U);
  ASSERT_EQ(trigger.checkpointSyncState, STREAM_CHECKPOINT_SYNC_READY);

  ASSERT_EQ(resume(), 0);
  EXPECT_TRUE(context.haveReadCheckpoint);
  EXPECT_EQ(trigger.checkpointVersion, 1);
  EXPECT_EQ(checkpointRequests.size(), 1U);
}

TEST_F(SnodeCheckpointRecoveryTest, RetrySendFailurePropagatesToTriggerErrorHandling) {
  trigger.checkpointSyncState = STREAM_CHECKPOINT_SYNC_RETRY;
  checkpointSendCode = TSDB_CODE_OUT_OF_MEMORY;
  EXPECT_EQ(resume(), TSDB_CODE_OUT_OF_MEMORY);
  EXPECT_EQ(checkpointRequests.size(), 1U);
  EXPECT_EQ(checkpointWaits, 0);
  EXPECT_EQ(errorTaskId, trigger.task.taskId);
  EXPECT_EQ(trigger.checkpointSyncState, STREAM_CHECKPOINT_SYNC_PENDING);
}
}  // namespace

extern "C" {
int32_t __wrap_rpcSendResponse(const SRpcMsg* msg) {
  responseCode = msg->code;
  responseBody.clear();
  if (msg->pCont != nullptr && msg->contLen > 0) {
    const auto* body = static_cast<const char*>(msg->pCont);
    responseBody.assign(body, body + msg->contLen);
  }
  rpcFreeCont(msg->pCont);
  return 0;
}
void    __wrap_tmsgSendRsp(SRpcMsg* msg) { (void)__wrap_rpcSendResponse(msg); }
int32_t __wrap_stRunnerTaskExecute(SStreamRunnerTask*, SSTriggerCalcRequest* req, int64_t) {
  ++executions;
  if (req != nullptr) {
    executedInboundWins = req->vtableCompletedWins;
    executedRetainRsp = req->vtableRetryRspRetain;
    if (req->vtableRetryRspRetain && executeCode == TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY &&
        executeCompletedWins > req->vtableCompletedWins) {
      SSTriggerCalcResponse calcRsp = {};
      calcRsp.vtableCompletedWins = executeCompletedWins;
      int32_t len = tSerializeSTriggerCalcResponse(nullptr, 0, &calcRsp);
      if (len > 0) {
        req->pVtableRetryRsp = rpcMallocCont(len);
        if (req->pVtableRetryRsp != nullptr) {
          req->vtableRetryRspLen = tSerializeSTriggerCalcResponse(req->pVtableRetryRsp, len, &calcRsp);
        }
      }
    }
  }
  return executeCode;
}
int32_t __wrap_stRunnerTaskDropTable(SStreamRunnerTask*, SSTriggerDropRequest*) {
  ++executions;
  return TSDB_CODE_APP_ERROR;
}
}
