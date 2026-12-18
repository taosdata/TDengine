#include <gtest/gtest.h>

#include <chrono>
#include <cstdint>
#include <cstring>
#include <memory>
#include <string>
#include <vector>

#include "replayLane.h"

class ReplayLaneTest : public testing::Test {
 protected:
  std::unique_ptr<SReplayShared> shared{new SReplayShared{}};
  SReplaySession session{};
  std::vector<SReplayEvent> events;
  bool mapLockInitialized{false};

  void SetUp() override {
    ASSERT_EQ(0, taosThreadMutexInit(&shared->mapLock, nullptr));
    mapLockInitialized = true;
  }

  void TearDown() override {
    replayLaneFreeDeps(shared.get());
    if (mapLockInitialized) {
      EXPECT_EQ(0, taosThreadMutexDestroy(&shared->mapLock));
    }
  }

  void append(uint64_t callId, uint16_t apiType, uint16_t phase,
              uint64_t parentCallId = 0, uint64_t stmtId = 0) {
    SReplayEvent event{};
    event.callId = callId;
    event.apiType = apiType;
    event.phase = phase;
    event.parentCallId = parentCallId;
    event.stmtId = stmtId;
    event.connId = 1;
    event.stmt2Async = apiType == WLR_API_STMT2_EXEC;
    events.push_back(event);
  }

  int32_t initialize() {
    session.events = events.data();
    session.eventCount = static_cast<int32_t>(events.size());
    shared->session = &session;
    return replayLaneInitDeps(shared.get());
  }
};

TEST_F(ReplayLaneTest, StatementFilterStateIsReturnedWithHandleAndCanBeCleared) {
  auto *stmt = reinterpret_cast<TAOS_STMT *>(static_cast<uintptr_t>(1));
  auto *stmt2 = reinterpret_cast<TAOS_STMT2 *>(static_cast<uintptr_t>(2));
  ASSERT_TRUE(replayLaneAddStmt(shared.get(), 0, 7, 1, stmt, nullptr));
  ASSERT_TRUE(replayLaneAddStmt(shared.get(), 0, 8, 1, nullptr, stmt2));

  replayLaneSetStmtFilterExcluded(shared.get(), 0, 7, true);
  replayLaneSetStmt2FilterExcluded(shared.get(), 0, 8, true);
  bool excluded = false;
  EXPECT_EQ(stmt, replayLaneFindStmtWithState(shared.get(), 0, 7, nullptr, &excluded));
  EXPECT_TRUE(excluded);
  EXPECT_EQ(stmt2, replayLaneFindStmt2WithState(shared.get(), 0, 8, nullptr, &excluded));
  EXPECT_TRUE(excluded);

  replayLaneSetStmtFilterExcluded(shared.get(), 0, 7, false);
  replayLaneSetStmt2FilterExcluded(shared.get(), 0, 8, false);
  EXPECT_EQ(stmt, replayLaneFindStmtWithState(shared.get(), 0, 7, nullptr, &excluded));
  EXPECT_FALSE(excluded);
  EXPECT_EQ(stmt2, replayLaneFindStmt2WithState(shared.get(), 0, 8, nullptr, &excluded));
  EXPECT_FALSE(excluded);

  excluded = true;
  EXPECT_EQ(nullptr, replayLaneFindStmtWithState(shared.get(), 0, 9, nullptr, &excluded));
  EXPECT_FALSE(excluded);
  excluded = true;
  EXPECT_EQ(nullptr, replayLaneFindStmt2WithState(shared.get(), 0, 9, nullptr, &excluded));
  EXPECT_FALSE(excluded);
}

TEST_F(ReplayLaneTest, PrepareResetInvalidatesShapeAndUpdatesFilter) {
  auto *stmt = reinterpret_cast<TAOS_STMT *>(static_cast<uintptr_t>(1));
  auto *stmt2 = reinterpret_cast<TAOS_STMT2 *>(static_cast<uintptr_t>(2));
  ASSERT_TRUE(replayLaneAddStmt(shared.get(), 0, 7, 1, stmt, nullptr));
  ASSERT_TRUE(replayLaneAddStmt(shared.get(), 0, 8, 1, nullptr, stmt2));
  replayLaneSetStmtShape(shared.get(), 0, 7, 3, true);
  replayLaneSetStmt2Shape(shared.get(), 0, 8, 4, 2, true);

  int32_t cols = 0;
  int32_t tags = 0;
  EXPECT_TRUE(replayLaneGetStmtShape(shared.get(), 0, 7, &cols));
  EXPECT_TRUE(replayLaneGetStmt2Shape(shared.get(), 0, 8, &cols, &tags));
  bool excluded = false;

  replayLaneResetStmtPrepare(shared.get(), 0, 7, true);
  replayLaneResetStmt2Prepare(shared.get(), 0, 8, true);
  EXPECT_FALSE(replayLaneGetStmtShape(shared.get(), 0, 7, &cols));
  EXPECT_FALSE(replayLaneGetStmt2Shape(shared.get(), 0, 8, &cols, &tags));
  EXPECT_EQ(stmt, replayLaneFindStmtWithState(shared.get(), 0, 7, nullptr, &excluded));
  EXPECT_TRUE(excluded);
  EXPECT_EQ(stmt2, replayLaneFindStmt2WithState(shared.get(), 0, 8, nullptr, &excluded));
  EXPECT_TRUE(excluded);

  replayLaneResetStmtPrepare(shared.get(), 0, 7, false);
  replayLaneResetStmt2Prepare(shared.get(), 0, 8, false);
  EXPECT_EQ(stmt, replayLaneFindStmtWithState(shared.get(), 0, 7, nullptr, &excluded));
  EXPECT_FALSE(excluded);
  EXPECT_EQ(stmt2, replayLaneFindStmt2WithState(shared.get(), 0, 8, nullptr, &excluded));
  EXPECT_FALSE(excluded);
}

TEST_F(ReplayLaneTest, LongQueryCallbackChain) {
  const int32_t queryCount = 40000;
  events.reserve(queryCount * 5);
  for (int32_t index = 0; index < queryCount; ++index) {
    uint64_t callId = static_cast<uint64_t>(index) * 2 + 1;
    uint64_t parentCallId = index > 0 ? callId - 2 : 0;
    append(callId, WLR_API_QUERY_A, WLR_PHASE_BEGIN, parentCallId);
    append(callId, WLR_API_QUERY_A, WLR_PHASE_RETURN);
    append(callId, WLR_API_QUERY_A, WLR_PHASE_DONE);
    events.back().resultId = callId;
    append(callId + 1, WLR_API_FREE_RESULT, WLR_PHASE_BEGIN, callId);
    events.back().resultId = callId;
    append(callId + 1, WLR_API_FREE_RESULT, WLR_PHASE_RETURN);
  }
  auto started = std::chrono::steady_clock::now();
  ASSERT_EQ(initialize(), REPLAY_EXIT_OK);
  auto elapsed = std::chrono::steady_clock::now() - started;
  EXPECT_LT(std::chrono::duration_cast<std::chrono::milliseconds>(elapsed).count(), 10000);
  EXPECT_EQ(shared->returnCount, queryCount * 2);
  EXPECT_EQ(shared->terminalByBegin[0], 2);
  EXPECT_EQ(shared->terminalByBegin[(queryCount - 1) * 5], (queryCount - 1) * 5 + 2);
}

TEST_F(ReplayLaneTest, InheritedStmt2AncestorRejectsLifecycleOverlap) {
  const uint16_t operations[] = {WLR_API_STMT2_EXEC, WLR_API_STMT2_CLOSE, WLR_API_STMT2_PREPARE};
  for (uint16_t operation : operations) {
    for (bool overlaps : {false, true}) {
      SCOPED_TRACE(testing::Message() << operation << ": " << overlaps);
      events.clear();
      append(1, WLR_API_STMT2_BIND_PARAM_A, WLR_PHASE_BEGIN, 0, 7);
      append(1, WLR_API_STMT2_BIND_PARAM_A, WLR_PHASE_DONE);
      append(2, WLR_API_QUERY_A, WLR_PHASE_BEGIN, 1);
      append(2, WLR_API_QUERY_A, WLR_PHASE_DONE);
      append(3, WLR_API_QUERY_A, WLR_PHASE_BEGIN, 2);
      if (!overlaps) append(3, WLR_API_QUERY_A, WLR_PHASE_DONE);
      append(4, operation, WLR_PHASE_BEGIN, 0, 7);
      append(4, operation, WLR_PHASE_DONE);
      if (overlaps) append(3, WLR_API_QUERY_A, WLR_PHASE_DONE);
      EXPECT_EQ(initialize(), overlaps ? REPLAY_EXIT_INPUT : REPLAY_EXIT_OK);
    }
  }
}

TEST_F(ReplayLaneTest, BindWaitsForOverlappingAsyncExecute) {
  const uint16_t bindApis[] = {WLR_API_STMT2_BIND_PARAM, WLR_API_STMT2_BIND_PARAM_A,
                               WLR_API_STMT2_BIND_PARAM_COLUMN, WLR_API_STMT2_BIND_PARAM_COLUMN_A};
  for (uint16_t bindApi : bindApis) {
    SCOPED_TRACE(bindApi);
    uint16_t bindTerminal = (bindApi == WLR_API_STMT2_BIND_PARAM_A ||
                             bindApi == WLR_API_STMT2_BIND_PARAM_COLUMN_A)
                                ? WLR_PHASE_DONE : WLR_PHASE_RETURN;
    events.clear();
    append(1, WLR_API_STMT2_EXEC, WLR_PHASE_BEGIN, 0, 7);
    append(1, WLR_API_STMT2_EXEC, WLR_PHASE_RETURN, 0, 7);
    append(2, bindApi, WLR_PHASE_BEGIN, 0, 7);
    events.back().originTid = 2;
    append(1, WLR_API_STMT2_EXEC, WLR_PHASE_DONE, 0, 7);
    append(2, bindApi, bindTerminal, 0, 7);
    events.back().originTid = 2;
    ASSERT_EQ(initialize(), REPLAY_EXIT_OK);
    EXPECT_EQ(shared->closePending[2], 1);
    EXPECT_EQ(shared->dependentClose[shared->dependentHead[0]], 2);

    events.clear();
    append(1, WLR_API_STMT2_EXEC, WLR_PHASE_BEGIN, 0, 7);
    append(1, WLR_API_STMT2_EXEC, WLR_PHASE_RETURN, 0, 7);
    append(1, WLR_API_STMT2_EXEC, WLR_PHASE_DONE, 0, 7);
    append(2, bindApi, WLR_PHASE_BEGIN, 0, 7);
    append(2, bindApi, bindTerminal, 0, 7);
    ASSERT_EQ(initialize(), REPLAY_EXIT_OK);
    EXPECT_EQ(shared->closePending[3], 0);
  }
}

TEST_F(ReplayLaneTest, PrepareWaitsForOverlappingAsyncExecute) {
  append(1, WLR_API_STMT2_EXEC, WLR_PHASE_BEGIN, 0, 7);
  append(1, WLR_API_STMT2_EXEC, WLR_PHASE_RETURN, 0, 7);
  append(2, WLR_API_STMT2_PREPARE, WLR_PHASE_BEGIN, 0, 7);
  events.back().originTid = 2;
  append(1, WLR_API_STMT2_EXEC, WLR_PHASE_DONE, 0, 7);
  append(2, WLR_API_STMT2_PREPARE, WLR_PHASE_RETURN, 0, 7);
  events.back().originTid = 2;
  ASSERT_EQ(initialize(), REPLAY_EXIT_OK);
  EXPECT_EQ(shared->closePending[2], 1);
  EXPECT_EQ(shared->dependentClose[shared->dependentHead[0]], 2);
}

TEST_F(ReplayLaneTest, RejectsBindOverlappingExecuteCallback) {
  append(1, WLR_API_STMT2_EXEC, WLR_PHASE_BEGIN, 0, 7);
  append(1, WLR_API_STMT2_EXEC, WLR_PHASE_RETURN, 0, 7);
  append(2, WLR_API_QUERY_A, WLR_PHASE_BEGIN, 1);
  append(3, WLR_API_STMT2_BIND_PARAM, WLR_PHASE_BEGIN, 0, 7);
  append(2, WLR_API_QUERY_A, WLR_PHASE_DONE, 0, 0);
  append(3, WLR_API_STMT2_BIND_PARAM, WLR_PHASE_RETURN, 0, 7);
  EXPECT_EQ(initialize(), REPLAY_EXIT_INPUT);
}

TEST_F(ReplayLaneTest, RejectsBindStartedBeforeExecuteCallback) {
  append(1, WLR_API_STMT2_EXEC, WLR_PHASE_BEGIN, 0, 7);
  append(1, WLR_API_STMT2_EXEC, WLR_PHASE_RETURN, 0, 7);
  append(3, WLR_API_STMT2_BIND_PARAM, WLR_PHASE_BEGIN, 0, 7);
  events.back().originTid = 3;
  append(1, WLR_API_STMT2_EXEC, WLR_PHASE_DONE, 0, 7);
  append(2, WLR_API_QUERY_A, WLR_PHASE_BEGIN, 1);
  events.back().originTid = 2;
  append(2, WLR_API_QUERY_A, WLR_PHASE_DONE, 0, 0);
  append(3, WLR_API_STMT2_BIND_PARAM, WLR_PHASE_RETURN, 0, 7);
  events.back().originTid = 3;
  EXPECT_EQ(initialize(), REPLAY_EXIT_INPUT);
}

TEST_F(ReplayLaneTest, RejectsUnfinishedBindAndCallbackOverlap) {
  for (bool finishBind : {false, true}) {
    for (bool finishCallback : {false, true}) {
      if (finishBind && finishCallback) continue;
      SCOPED_TRACE(testing::Message() << "finishBind=" << finishBind
                                      << " finishCallback=" << finishCallback);
      events.clear();
      append(1, WLR_API_STMT2_EXEC, WLR_PHASE_BEGIN, 0, 7);
      append(1, WLR_API_STMT2_EXEC, WLR_PHASE_RETURN, 0, 7);
      append(1, WLR_API_STMT2_EXEC, WLR_PHASE_DONE, 0, 7);
      append(2, WLR_API_QUERY_A, WLR_PHASE_BEGIN, 1);
      events.back().originTid = 2;
      append(3, WLR_API_STMT2_BIND_PARAM, WLR_PHASE_BEGIN, 0, 7);
      events.back().originTid = 3;
      if (finishCallback) {
        append(2, WLR_API_QUERY_A, WLR_PHASE_DONE);
        events.back().originTid = 2;
      }
      if (finishBind) {
        append(3, WLR_API_STMT2_BIND_PARAM, WLR_PHASE_RETURN, 0, 7);
        events.back().originTid = 3;
      }
      EXPECT_EQ(initialize(), REPLAY_EXIT_INPUT);
    }
  }
}

TEST_F(ReplayLaneTest, NestedStmt2AncestorsAreRejected) {
  append(1, WLR_API_STMT2_BIND_PARAM_COLUMN_A, WLR_PHASE_BEGIN, 0, 7);
  append(1, WLR_API_STMT2_BIND_PARAM_COLUMN_A, WLR_PHASE_DONE);
  append(2, WLR_API_QUERY_A, WLR_PHASE_BEGIN, 1);
  append(2, WLR_API_QUERY_A, WLR_PHASE_DONE);
  append(3, WLR_API_STMT2_EXEC, WLR_PHASE_BEGIN, 2, 8);
  append(3, WLR_API_STMT2_EXEC, WLR_PHASE_DONE);
  append(4, WLR_API_QUERY_A, WLR_PHASE_BEGIN, 3);
  append(4, WLR_API_QUERY_A, WLR_PHASE_DONE);
  EXPECT_EQ(initialize(), REPLAY_EXIT_INPUT);
}

TEST_F(ReplayLaneTest, MissingParentIsAllowedButForwardAndSelfParentsAreRejected) {
  append(1, WLR_API_QUERY_A, WLR_PHASE_BEGIN, 99);
  append(1, WLR_API_QUERY_A, WLR_PHASE_DONE);
  append(2, WLR_API_QUERY_A, WLR_PHASE_BEGIN, 1);
  append(2, WLR_API_QUERY_A, WLR_PHASE_DONE);
  EXPECT_EQ(initialize(), REPLAY_EXIT_OK);
  events[0].parentCallId = 1;
  EXPECT_EQ(initialize(), REPLAY_EXIT_INPUT);
  events[0].parentCallId = 2;
  EXPECT_EQ(initialize(), REPLAY_EXIT_INPUT);
}

class ReplayInputTest : public testing::Test {
 protected:
  SReplaySession session{};
  std::vector<std::string> paths;

  void TearDown() override {
    replayFreeSession(&session);
    for (const auto& path : paths) EXPECT_EQ(taosRemoveFile(path.c_str()), 0);
  }

  void writeInput(uint8_t sessionId, const char *clockDomain, int64_t wallNs, int64_t startMonoNs,
                  int64_t eventMonoNs, bool legacy = false, const char *key = nullptr,
                  uint16_t api = WLR_API_SML_INSERT_TTL_WITH_REQID_TBNAME_KEY,
                  uint32_t segmentIndex = 0, int64_t eventWallNs = -1) {
    int64_t eventWall = eventWallNs >= 0 ? eventWallNs : wallNs;
    SWlrFileHeader header{};
    header.sessionId[0] = sessionId;
    header.pid = sessionId;
    header.processStartWallNs = wallNs;
    header.processStartMonoNs = startMonoNs;
    header.segmentIndex = segmentIndex;
    header.firstEventSeq = segmentIndex + 1;
    if (clockDomain != nullptr) tstrncpy(header.clockDomainId, clockDomain, sizeof(header.clockDomainId));
    std::vector<uint8_t> bytes(WLR_FILE_HEADER_SIZE);
    ASSERT_EQ(wlrEncodeFileHeader(bytes.data(), bytes.size(), &header), WLR_FILE_HEADER_SIZE);
    if (legacy) {
      wlrPutU16(bytes.data() + WLR_HDR_OFF_MINOR, 0);
      wlrPutU16(bytes.data() + WLR_HDR_OFF_HDRLEN, WLR_FILE_HEADER_V0_SIZE);
      bytes.resize(WLR_FILE_HEADER_V0_SIZE);
    }

    uint8_t payload[512]{};
    size_t offset = 0;
    const uint16_t tags[] = {WLR_TAG_WALL_NS, WLR_TAG_MONO_NS, WLR_TAG_ORIGIN_TID,
                             WLR_TAG_EMITTER_TID, WLR_TAG_API_TYPE, WLR_TAG_EVENT_PHASE,
                             WLR_TAG_CALL_ID, WLR_TAG_CONN_ID, WLR_TAG_SML_PROTOCOL, WLR_TAG_SML_PRECISION};
    const uint64_t values[] = {static_cast<uint64_t>(eventWall), static_cast<uint64_t>(eventMonoNs),
                               1, 1, api, WLR_PHASE_BEGIN, segmentIndex + 1, 1, 1, 4};
    for (size_t index = 0; index < sizeof(tags) / sizeof(tags[0]); ++index) {
      int32_t count = wlrEncodeTlvU64(payload + offset, sizeof(payload) - offset,
                                     tags[index], true, values[index]);
      ASSERT_GT(count, 0);
      offset += count;
    }
    if (key != nullptr) {
      int32_t count = wlrEncodeTlv(payload + offset, sizeof(payload) - offset,
                                  WLR_TAG_SML_TBNAME_KEY, false, 0, key, strlen(key));
      ASSERT_GT(count, 0);
      offset += count;
    }
    SWlrFrameHeader frame{};
    frame.type = WLR_FRAME_EVENT;
    frame.eventSequence = header.firstEventSeq;
    frame.logicalEventId = header.firstEventSeq;
    frame.payloadLength = static_cast<uint32_t>(offset);
    size_t headerSize = bytes.size();
    bytes.resize(headerSize + wlrFrameEncodedSize(frame.payloadLength));
    ASSERT_GT(wlrEncodeFrame(bytes.data() + headerSize, bytes.size() - headerSize, &frame, payload), 0);

    char temporary[PATH_MAX]{};
    taosGetTmpfilePath(testing::TempDir().c_str(), "replay-input", temporary);
    paths.push_back(std::string(temporary) + ".wlr");
    TdFilePtr file = taosOpenFile(paths.back().c_str(), TD_FILE_WRITE | TD_FILE_CREATE | TD_FILE_EXCL);
    ASSERT_NE(file, nullptr);
    EXPECT_EQ(taosWriteFile(file, bytes.data(), bytes.size()), static_cast<int64_t>(bytes.size()));
    EXPECT_EQ(taosCloseFile(&file), 0);
  }

  int32_t load(bool allowIncomplete = false) {
    replayFreeSession(&session);
    SReplayOpts options{};
    options.mode = REPLAY_MODE_REPLAY;
    options.allowIncomplete = allowIncomplete;
    options.inputCount = static_cast<int32_t>(paths.size());
    for (size_t index = 0; index < paths.size(); ++index) options.inputs[index] = paths[index].c_str();
    return replayLoadInputs(&options, &session);
  }

  int32_t loadWithCap(int32_t maxEvents) {
    replayFreeSession(&session);
    SReplayOpts options{};
    options.mode = REPLAY_MODE_REPLAY;
    options.maxEvents = maxEvents;
    options.inputCount = static_cast<int32_t>(paths.size());
    for (size_t index = 0; index < paths.size(); ++index) options.inputs[index] = paths[index].c_str();
    return replayLoadInputs(&options, &session);
  }
};

TEST_F(ReplayInputTest, RejectsDifferentBootsWithSimilarWallOffsets) {
  writeInput(1, "linux:boot-a:0:0", 1000000000000LL, 1000000000LL, 1000000000000LL);
  writeInput(2, "linux:boot-b:0:0", 1000000000000LL, 3000000000LL, 999000000000LL);
  EXPECT_EQ(load(), REPLAY_EXIT_INPUT);
  EXPECT_EQ(load(true), REPLAY_EXIT_INPUT);
}

TEST_F(ReplayInputTest, RejectsDifferentMonotonicNamespaceOffsets) {
  writeInput(1, "linux:boot-a:0:0", 1000000000000LL, 1000000000LL, 1000000000000LL);
  writeInput(2, "linux:boot-a:2:0", 1000000000000LL, 3000000000LL, 999000000000LL);
  EXPECT_EQ(load(), REPLAY_EXIT_INPUT);
}

TEST_F(ReplayInputTest, SameDomainPreservesOrderAcrossWallClockChanges) {
  writeInput(1, "linux:boot-a:0:0", 1000000000000LL, 1000000000LL, 1000000000000LL);
  writeInput(2, "linux:boot-a:0:0", 5000000000000LL, 3000000000LL, 1001000000000LL);
  ASSERT_EQ(load(), REPLAY_EXIT_OK);
  ASSERT_EQ(session.eventCount, 2);
  EXPECT_EQ(session.events[0].sessionIdx, 0);
  EXPECT_EQ(session.events[0].monoNs, 0);
  EXPECT_EQ(session.events[1].monoNs, 1000000000LL);
  EXPECT_EQ(session.timelineSpanUs, 1000000LL);
  EXPECT_FALSE(session.haveWallOrigin);
}

TEST_F(ReplayInputTest, WallOriginUsesEventWallClock) {
  const int64_t startWallNs = 1797350400000000000LL;
  const int64_t startMonoNs = 1000000LL;
  const int64_t eventMonoNs = 5000000000LL;
  const int64_t eventWallNs = startWallNs + 5500000000LL;
  writeInput(1, "linux:boot-a:0:0", startWallNs, startMonoNs, eventMonoNs, false, nullptr,
             WLR_API_SML_INSERT_TTL_WITH_REQID_TBNAME_KEY, 0, eventWallNs);
  ASSERT_EQ(load(), REPLAY_EXIT_OK);
  ASSERT_TRUE(session.haveWallOrigin);
  EXPECT_EQ(session.wallOriginUs, eventWallNs / 1000);
  EXPECT_EQ(session.timelineSpanUs, 0);
}

TEST_F(ReplayInputTest, WallOriginFallsBackToSegmentHeader) {
  const int64_t startWallNs = 1797350400000000000LL;
  const int64_t startMonoNs = 1000000LL;
  const int64_t eventMonoNs = 5000000000LL;
  const int64_t eventWallNs = 1000000000000LL;
  writeInput(1, "linux:boot-a:0:0", startWallNs, startMonoNs, eventMonoNs, false, nullptr,
             WLR_API_SML_INSERT_TTL_WITH_REQID_TBNAME_KEY, 0, eventWallNs);
  ASSERT_EQ(load(), REPLAY_EXIT_OK);
  ASSERT_TRUE(session.haveWallOrigin);
  EXPECT_EQ(session.wallOriginUs, (startWallNs + (eventMonoNs - startMonoNs)) / 1000);
}

TEST_F(ReplayInputTest, NoUsableWallClockDisablesWallOrigin) {
  writeInput(1, "linux:boot-a:0:0", 1000000000000LL, 1000000000LL, 1000000000000LL);
  ASSERT_EQ(load(), REPLAY_EXIT_OK);
  EXPECT_FALSE(session.haveWallOrigin);
  EXPECT_EQ(session.wallOriginUs, 0);
  EXPECT_EQ(session.timelineSpanUs, 0);
}

TEST_F(ReplayInputTest, RejectsMissingClockIdentityInMergedInputs) {
  writeInput(1, "linux:boot-a:0:0", 1000, 100, 200);
  writeInput(2, nullptr, 1000, 100, 201);
  EXPECT_EQ(load(), REPLAY_EXIT_INPUT);
}

TEST_F(ReplayInputTest, LegacySessionRemainsReadableButCannotBeMerged) {
  writeInput(1, nullptr, 1000, 100, 200, true);
  ASSERT_EQ(load(), REPLAY_EXIT_OK);
  EXPECT_EQ(session.eventCount, 1);
  writeInput(2, nullptr, 1000, 100, 201, true);
  EXPECT_EQ(load(), REPLAY_EXIT_INPUT);
}

TEST_F(ReplayInputTest, RejectsClockIdentityChangesWithinSession) {
  writeInput(1, "linux:boot-a:0:0", 1000, 100, 200);
  writeInput(1, "linux:boot-b:0:0", 1000, 100, 201, false, nullptr,
             WLR_API_SML_INSERT_TTL_WITH_REQID_TBNAME_KEY, 1);
  EXPECT_EQ(load(), REPLAY_EXIT_INPUT);
}

TEST_F(ReplayInputTest, EventCapTruncatesTheInputAndKeepsThePrefix) {
  writeInput(1, "linux:boot-a:0:0", 1000, 100, 200);
  writeInput(2, "linux:boot-a:0:0", 1000, 100, 201);
  writeInput(3, "linux:boot-a:0:0", 1000, 100, 202);

  /* Reaching the cap is no longer an input error: the accepted prefix is
   * replayed and the rest is dropped with a WARNING on stderr. */
  ASSERT_EQ(loadWithCap(2), REPLAY_EXIT_OK);
  EXPECT_TRUE(session.truncatedByCap);
  EXPECT_EQ(session.eventCount, 2);

  ASSERT_EQ(loadWithCap(3), REPLAY_EXIT_OK);
  EXPECT_FALSE(session.truncatedByCap);
  EXPECT_EQ(session.eventCount, 3);

  /* 0 keeps the default cap, which this input is far inside. */
  ASSERT_EQ(loadWithCap(0), REPLAY_EXIT_OK);
  EXPECT_FALSE(session.truncatedByCap);
  EXPECT_EQ(session.eventCount, 3);
}

TEST_F(ReplayInputTest, RetainsSchemalessKeyPresenceForLineAndRawCalls) {
  const char *keys[] = {nullptr, "", "id"};
  const uint16_t apis[] = {WLR_API_SML_INSERT_TTL_WITH_REQID_TBNAME_KEY,
                           WLR_API_SML_INSERT_RAW_TTL_WITH_REQID_TBNAME_KEY};
  uint8_t sessionId = 0;
  for (uint16_t api : apis) {
    for (const char *key : keys) {
      ++sessionId;
      writeInput(sessionId, "linux:boot-a:0:0", 1000, 100, 200 + sessionId, false, key, api);
    }
  }
  ASSERT_EQ(load(), REPLAY_EXIT_OK);
  ASSERT_EQ(session.eventCount, 6);
  for (int32_t index = 0; index < session.eventCount; ++index) {
    const SReplayEvent& event = session.events[index];
    const char *expected = keys[index % 3];
    EXPECT_EQ(event.smlTbnameKeySet, expected != nullptr);
    EXPECT_EQ(event.smlTbnameKeyLen, expected == nullptr ? 0u : strlen(expected));
    if (event.smlTbnameKeyLen > 0) EXPECT_EQ(memcmp(event.smlTbnameKey, expected, event.smlTbnameKeyLen), 0);
  }
}

int main(int argc, char **argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}

TEST(ReplaySkipDb, DetectsQualifiedAndUseStatements) {
  const char *qualified[] = {
      "insert into log.adapter_requests values(1,2)",
      "insert into `log`.`taosd_cluster_basic` values(1)",
      "select now(), count(*) from LOG.taos_sql_req",
      "select * from `log` . `adapter_requests`",
      "select * from business.t join log.u on t.ts = u.ts",
      "insert into business.t using log.s tags(1) values(1)",
      "delete from log.t where ts > 0",
  };
  for (const char *sql : qualified) {
    EXPECT_TRUE(replaySqlReferencesDb(sql, (uint32_t)strlen(sql), "log")) << sql;
  }

  const char *useStatements[] = {
      "use log", "USE `log`", "  use LOG  ", "/* probe */ use log", "-- x\nuse log",
  };
  for (const char *sql : useStatements) {
    EXPECT_TRUE(replaySqlReferencesDb(sql, (uint32_t)strlen(sql), "log")) << sql;
  }

  const char *unrelated[] = {
      "insert into `KUN:CAST-PIT1:BatchActive` values(1)",
      "select * from kun_mi_tsdb.log_value",     /* a column, not the database */
      "select * from logbook.entries",           /* longer identifier */
      "insert into t values('log.1', 'use log')", /* literal values */
      "select server_version()",
      /* "log" is a table name in business, or an alias, not the database. */
      "select log.ts from business.log",
      "select log.ts from business.t as log",
      "select * from business.t log where log.ts = 1",
  };
  for (const char *sql : unrelated) {
    EXPECT_FALSE(replaySqlReferencesDb(sql, (uint32_t)strlen(sql), "log")) << sql;
  }
}

class ReplaySkipDbFilterTest : public testing::Test {
 protected:
  std::vector<SReplayEvent> events;
  SReplaySession            session{};
  SReplayOpts               opts{};

  void add(uint16_t api, uint16_t phase, uint64_t callId, uint64_t connId = 1,
           const char *sql = nullptr, const char *db = nullptr, uint64_t resultId = 0,
           uint64_t stmtId = 0, uint64_t parentCallId = 0, int32_t retCode = 0) {
    SReplayEvent event{};
    event.apiType = api;
    event.phase = phase;
    event.callId = callId;
    event.parentCallId = parentCallId;
    event.connId = connId;
    event.resultId = resultId;
    event.stmtId = stmtId;
    event.retCode = retCode;
    event.sql = sql;
    event.sqlLen = sql != nullptr ? (uint32_t)strlen(sql) : 0;
    event.db = db;
    event.dbLen = db != nullptr ? (uint32_t)strlen(db) : 0;
    events.push_back(event);
  }

  int32_t run() {
    session.events = events.data();
    session.eventCount = static_cast<int32_t>(events.size());
    return replayDropSkippedDbCalls(&session, &opts);
  }

  void expectKept(const std::vector<uint64_t> &callIds) {
    ASSERT_EQ(session.eventCount, static_cast<int32_t>(callIds.size()));
    for (size_t i = 0; i < callIds.size(); ++i) EXPECT_EQ(session.events[i].callId, callIds[i]);
  }
};

TEST_F(ReplaySkipDbFilterTest, DropsResultAndStatementChildrenOfDroppedCalls) {
  add(WLR_API_QUERY_A_WITH_REQID, WLR_PHASE_BEGIN, 1, 1,
      "insert into log.adapter_requests values(1)");
  add(WLR_API_QUERY_A_WITH_REQID, WLR_PHASE_DONE, 1, 0, nullptr, nullptr, 7);
  add(WLR_API_FREE_RESULT, WLR_PHASE_BEGIN, 2, 0, nullptr, nullptr, 7);
  add(WLR_API_FREE_RESULT, WLR_PHASE_RETURN, 2, 0, nullptr, nullptr, 7);
  add(WLR_API_STMT_PREPARE, WLR_PHASE_BEGIN, 3, 1, "insert into log.t values(?)", nullptr, 0, 11);
  add(WLR_API_STMT_EXECUTE, WLR_PHASE_BEGIN, 4, 1, nullptr, nullptr, 0, 11);
  add(WLR_API_QUERY_A_WITH_REQID, WLR_PHASE_BEGIN, 5, 1, "insert into idmp.t values(1)");

  ASSERT_EQ(run(), 0);
  expectKept({5});
  EXPECT_EQ(session.skippedDbCalls, 4);
  EXPECT_EQ(session.skippedDbEvents, 6);
}

TEST_F(ReplaySkipDbFilterTest, DefaultListIsAdditiveAndNoneDisablesFilter) {
  add(WLR_API_QUERY, WLR_PHASE_BEGIN, 1, 1, "insert into log.t values(1)");
  add(WLR_API_QUERY, WLR_PHASE_BEGIN, 2, 1, "insert into idmp.t values(1)");
  add(WLR_API_QUERY, WLR_PHASE_BEGIN, 3, 1, "insert into other.t values(1)");
  opts.skipDbCount = 1;
  opts.skipDbs[0] = "idmp";

  ASSERT_EQ(run(), 0);
  expectKept({3});
  EXPECT_EQ(session.skippedDbCalls, 2);
  EXPECT_EQ(session.skippedDbEvents, 2);

  events.clear();
  session = SReplaySession{};
  add(WLR_API_QUERY, WLR_PHASE_BEGIN, 1, 1, "insert into log.t values(1)");
  add(WLR_API_QUERY, WLR_PHASE_BEGIN, 2, 1, "insert into idmp.t values(1)");
  opts.skipDbs[0] = "none";

  ASSERT_EQ(run(), 0);
  expectKept({1, 2});
  EXPECT_EQ(session.skippedDbCalls, 0);
  EXPECT_EQ(session.skippedDbEvents, 0);
}

TEST_F(ReplaySkipDbFilterTest, DropsUseAndFollowingUnqualifiedStatements) {
  add(WLR_API_QUERY_A_WITH_REQID, WLR_PHASE_BEGIN, 1, 1, "use `log`");
  add(WLR_API_QUERY_A_WITH_REQID, WLR_PHASE_DONE, 1, 0);
  add(WLR_API_QUERY_A_WITH_REQID, WLR_PHASE_BEGIN, 2, 1, "insert into t values(1)");
  add(WLR_API_QUERY_A_WITH_REQID, WLR_PHASE_BEGIN, 3, 1, "use idmp");
  add(WLR_API_QUERY_A_WITH_REQID, WLR_PHASE_DONE, 3, 0);
  add(WLR_API_QUERY_A_WITH_REQID, WLR_PHASE_BEGIN, 4, 1, "insert into t values(2)");

  ASSERT_EQ(run(), 0);
  expectKept({3, 3, 4});
  EXPECT_EQ(session.skippedDbCalls, 2);
  EXPECT_EQ(session.skippedDbEvents, 3);
}

TEST_F(ReplaySkipDbFilterTest, TracksDefaultDatabaseFromConnectSelectDbAndReset) {
  add(WLR_API_CONNECT, WLR_PHASE_BEGIN, 1, 0, nullptr, "log");
  add(WLR_API_CONNECT, WLR_PHASE_RETURN, 1, 5);
  add(WLR_API_QUERY_A_WITH_REQID, WLR_PHASE_BEGIN, 2, 5,
      "create stable if not exists s (ts timestamp)");
  add(WLR_API_QUERY_A_WITH_REQID, WLR_PHASE_BEGIN, 3, 5, "use idmp");
  add(WLR_API_QUERY_A_WITH_REQID, WLR_PHASE_DONE, 3, 0);
  add(WLR_API_QUERY_A_WITH_REQID, WLR_PHASE_BEGIN, 4, 5, "insert into t values(1)");
  add(WLR_API_SELECT_DB, WLR_PHASE_BEGIN, 5, 5, nullptr, "log");
  add(WLR_API_SELECT_DB, WLR_PHASE_RETURN, 5, 5);
  add(WLR_API_QUERY_A_WITH_REQID, WLR_PHASE_BEGIN, 6, 5, "insert into t values(2)");
  add(WLR_API_RESET_CURRENT_DB, WLR_PHASE_BEGIN, 7, 5);
  add(WLR_API_RESET_CURRENT_DB, WLR_PHASE_RETURN, 7, 5);
  add(WLR_API_QUERY_A_WITH_REQID, WLR_PHASE_BEGIN, 8, 5, "select 1");

  ASSERT_EQ(run(), 0);
  /* Connect stays in full; call 5's RETURN is handled for state before being dropped. */
  expectKept({1, 1, 3, 3, 4, 7, 7, 8});
  EXPECT_EQ(session.skippedDbCalls, 3);
  EXPECT_EQ(session.skippedDbEvents, 4);
}

TEST_F(ReplaySkipDbFilterTest, KeepsQualifiedStatementWhenDefaultDbIsSkipped) {
  add(WLR_API_CONNECT, WLR_PHASE_BEGIN, 1, 0, nullptr, "log");
  add(WLR_API_CONNECT, WLR_PHASE_RETURN, 1, 5);
  add(WLR_API_QUERY_A_WITH_REQID, WLR_PHASE_BEGIN, 2, 5, "insert into business.t values(1)");
  add(WLR_API_QUERY_A_WITH_REQID, WLR_PHASE_BEGIN, 3, 5, "select * from `business`.`t`");
  add(WLR_API_QUERY_A_WITH_REQID, WLR_PHASE_BEGIN, 4, 5, "select t.ts from t");

  ASSERT_EQ(run(), 0);
  /* Call 4 only has a column qualifier, so it still targets the skipped default db. */
  expectKept({1, 1, 2, 3});
  EXPECT_EQ(session.skippedDbCalls, 1);
  EXPECT_EQ(session.skippedDbEvents, 1);
}

TEST_F(ReplaySkipDbFilterTest, FailedUseDoesNotChangeDefaultDatabase) {
  add(WLR_API_CONNECT, WLR_PHASE_BEGIN, 1, 0, nullptr, "business");
  add(WLR_API_CONNECT, WLR_PHASE_RETURN, 1, 5);
  add(WLR_API_QUERY_A_WITH_REQID, WLR_PHASE_BEGIN, 2, 5, "use log");
  add(WLR_API_QUERY_A_WITH_REQID, WLR_PHASE_DONE, 2, 0, nullptr, nullptr, 0, 0, 0,
      -2147482744);
  add(WLR_API_QUERY_A_WITH_REQID, WLR_PHASE_BEGIN, 3, 5, "insert into t values(1)");

  ASSERT_EQ(run(), 0);
  /* The failed USE is dropped, but conn 5 stays on business so call 3 is kept. */
  expectKept({1, 1, 3});
  EXPECT_EQ(session.skippedDbCalls, 1);
  EXPECT_EQ(session.skippedDbEvents, 2);
}

TEST_F(ReplaySkipDbFilterTest, FailedSelectDbKeepsFollowingUnqualifiedStatement) {
  add(WLR_API_CONNECT, WLR_PHASE_BEGIN, 1, 0, nullptr, "business");
  add(WLR_API_CONNECT, WLR_PHASE_RETURN, 1, 5);
  add(WLR_API_SELECT_DB, WLR_PHASE_BEGIN, 2, 5, nullptr, "log");
  add(WLR_API_SELECT_DB, WLR_PHASE_RETURN, 2, 5, nullptr, nullptr, 0, 0, 0, -2147482744);
  add(WLR_API_QUERY_A_WITH_REQID, WLR_PHASE_BEGIN, 3, 5, "insert into t values(1)");

  ASSERT_EQ(run(), 0);
  expectKept({1, 1, 3});
  EXPECT_EQ(session.skippedDbCalls, 1);
  EXPECT_EQ(session.skippedDbEvents, 2);
}

TEST_F(ReplaySkipDbFilterTest, MixedQualifiedAndUnqualifiedTablesAreDropped) {
  add(WLR_API_CONNECT, WLR_PHASE_BEGIN, 1, 0, nullptr, "log");
  add(WLR_API_CONNECT, WLR_PHASE_RETURN, 1, 5);
  add(WLR_API_QUERY_A_WITH_REQID, WLR_PHASE_BEGIN, 2, 5,
      "insert into t select * from business.u");
  add(WLR_API_QUERY_A_WITH_REQID, WLR_PHASE_BEGIN, 3, 5,
      "insert into business.t select * from business.u");
  add(WLR_API_QUERY_A_WITH_REQID, WLR_PHASE_BEGIN, 4, 5,
      "select * from business.t where x in (select ts from u)");
  add(WLR_API_QUERY_A_WITH_REQID, WLR_PHASE_BEGIN, 5, 5,
      "select * from business.t t1 join business.u t2 on t1.ts = t2.ts");

  ASSERT_EQ(run(), 0);
  /* Calls 2 and 4 still read/write an unqualified table on the skipped default db. */
  expectKept({1, 1, 3, 5});
  EXPECT_EQ(session.skippedDbCalls, 2);
  EXPECT_EQ(session.skippedDbEvents, 2);
}

TEST_F(ReplaySkipDbFilterTest, ValidatedUseDoesNotChangeDefaultDatabase) {
  add(WLR_API_CONNECT, WLR_PHASE_BEGIN, 1, 0, nullptr, "business");
  add(WLR_API_CONNECT, WLR_PHASE_RETURN, 1, 5);
  add(WLR_API_VALIDATE_SQL, WLR_PHASE_BEGIN, 2, 5, "use log");
  add(WLR_API_VALIDATE_SQL, WLR_PHASE_RETURN, 2, 5);
  add(WLR_API_QUERY_A_WITH_REQID, WLR_PHASE_BEGIN, 3, 5, "insert into t values(1)");

  ASSERT_EQ(run(), 0);
  /* validate_sql("use log") does not execute the USE; conn 5 stays on business. */
  expectKept({1, 1, 3});
  EXPECT_EQ(session.skippedDbCalls, 1);
  EXPECT_EQ(session.skippedDbEvents, 2);
}

TEST_F(ReplaySkipDbFilterTest, KeepsQualifierNamedLikeSkippedDb) {
  add(WLR_API_CONNECT, WLR_PHASE_BEGIN, 1, 0, nullptr, "log");
  add(WLR_API_CONNECT, WLR_PHASE_RETURN, 1, 5);
  add(WLR_API_QUERY_A_WITH_REQID, WLR_PHASE_BEGIN, 2, 5,
      "select log.ts from business.t as log");
  add(WLR_API_QUERY_A_WITH_REQID, WLR_PHASE_BEGIN, 3, 5,
      "select log.ts from business.log as log");
  add(WLR_API_QUERY_A_WITH_REQID, WLR_PHASE_BEGIN, 4, 5, "select * from log.t");
  add(WLR_API_QUERY_A_WITH_REQID, WLR_PHASE_BEGIN, 5, 5,
      "insert into business.t using log.s tags(1) values(1)");

  ASSERT_EQ(run(), 0);
  /* Calls 2/3 only use "log" as a table/column qualifier; 4/5 really target log. */
  expectKept({1, 1, 2, 3});
  EXPECT_EQ(session.skippedDbCalls, 2);
  EXPECT_EQ(session.skippedDbEvents, 2);
}
