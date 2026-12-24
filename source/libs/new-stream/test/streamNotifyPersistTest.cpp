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

// A task buffers notifications per round and persists them as rows of complete events. These tests
// pin the boundaries that keep that buffer honest: the row limit counts real JSON bytes, an event is
// never split or dropped silently, two rounds of one task share one budget, and one send lease means
// one sink call at a time.

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <cctype>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <future>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "cJSON.h"

extern "C" {
#include "os.h"
#include "streamNotifyPersist.h"
#include "taoserror.h"
}

namespace {

constexpr int32_t kSlowSubmitWaitMs = 5500;

struct SubmittedRow {
  std::string json;
  std::string messageId;
  int32_t     len = 0;
  int64_t     ts = 0;
};

// Records every row the persist layer hands to the fixed-target inserter.
class FakeSink {
 public:
  static int32_t send(void *pParam, const SStreamNotifyUnit *pUnit, int8_t *pResult) {
    auto *self = static_cast<FakeSink *>(pParam);
    const int32_t before = self->concurrent_.fetch_add(1) + 1;
    int32_t       seen = self->maxConcurrent_.load();
    while (before > seen && !self->maxConcurrent_.compare_exchange_weak(seen, before)) {
    }
    if (self->sleepMs_ > 0) {
      std::this_thread::sleep_for(std::chrono::milliseconds(self->sleepMs_));
    }

    {
      std::unique_lock<std::mutex> guard(self->holdLock_);
      self->entered_ = true;
      self->holdCv_.notify_all();
      self->holdCv_.wait(guard, [self] { return !self->hold_ || *self->hold_ == false; });
    }

    int32_t nextError = TSDB_CODE_SUCCESS;
    {
      std::lock_guard<std::mutex> guard(self->lock_);
      if (self->failRemaining_ > 0) {
        self->failRemaining_--;
        nextError = TSDB_CODE_FAILED;
      }
    }
    if (nextError != TSDB_CODE_SUCCESS) {
      self->concurrent_.fetch_sub(1);
      return nextError;
    }

    {
      std::lock_guard<std::mutex> guard(self->lock_);
      for (int32_t i = 0; i < pUnit->numOfRows; ++i) {
        SubmittedRow row;
        row.json.assign(pUnit->pRows[i].data, pUnit->pRows[i].len);
        row.len = pUnit->pRows[i].len;
        row.ts = pUnit->pRows[i].ts;
        row.messageId = pUnit->pRows[i].messageId;
        self->rows_.push_back(row);
      }
      if (self->pContext_ != nullptr) {
        const int64_t reserved = streamNotifyPersistReservedBytes(self->pContext_);
        if (reserved > self->maxReserved_) self->maxReserved_ = reserved;
      }
    }

    self->concurrent_.fetch_sub(1);
    *pResult = STREAM_NOTIFY_SUBMIT_OK;
    return TSDB_CODE_SUCCESS;
  }

  void bind(SStreamNotifyPersistContext *pContext) { pContext_ = pContext; }
  void setSleepMs(int32_t ms) { sleepMs_ = ms; }
  // Lets the test hold a submit inside the sink, which is the only way to observe a send in flight.
  void holdSubmits(std::atomic<bool> *pHold) {
    std::lock_guard<std::mutex> guard(holdLock_);
    hold_ = pHold;
  }
  void clearHold() {
    std::lock_guard<std::mutex> guard(holdLock_);
    hold_ = nullptr;
    holdCv_.notify_all();
  }
  bool waitForSubmitEntry(int32_t timeoutMs) {
    std::unique_lock<std::mutex> guard(holdLock_);
    return holdCv_.wait_for(guard, std::chrono::milliseconds(timeoutMs), [this] { return entered_; });
  }
  void failNextSubmits(int32_t n) {
    std::lock_guard<std::mutex> guard(lock_);
    failRemaining_ = n;
  }

  int32_t numOfRows() {
    std::lock_guard<std::mutex> guard(lock_);
    return static_cast<int32_t>(rows_.size());
  }
  std::vector<SubmittedRow> rows() {
    std::lock_guard<std::mutex> guard(lock_);
    return rows_;
  }
  int32_t maxConcurrent() const { return maxConcurrent_.load(); }
  int64_t maxReserved() {
    std::lock_guard<std::mutex> guard(lock_);
    return maxReserved_;
  }

 private:
  std::mutex               lock_;
  std::vector<SubmittedRow> rows_;
  std::atomic<int32_t>     concurrent_{0};
  std::atomic<int32_t>     maxConcurrent_{0};
  int64_t                  maxReserved_ = 0;
  int32_t                  sleepMs_ = 0;
  int32_t                  failRemaining_ = 0;
  SStreamNotifyPersistContext *pContext_ = nullptr;

  std::mutex               holdLock_;
  std::condition_variable  holdCv_;
  std::atomic<bool>       *hold_ = nullptr;
  bool                     entered_ = false;
};

SStreamNotifyPersistOpenParam makeParam(FStreamNotifyUnitSubmit fp, void *param, const char *streamName) {
  SStreamNotifyPersistOpenParam p = {};
  tstrncpy(p.target.notifyDbFName, "1.notify", sizeof(p.target.notifyDbFName));
  p.target.notifyDbUid = 700;
  p.target.ctbUid = 0x00c0ffee1234ULL;
  tstrncpy(p.target.ctbName, "stream_notifications_1a2b3c", sizeof(p.target.ctbName));
  p.target.schemaVer = 9;
  p.target.vgId = 10;
  p.target.vgVersion = 3;
  p.streamId = 0x1a2b3c;
  p.taskId = 4242;
  tstrncpy(p.streamName, streamName, sizeof(p.streamName));
  p.submitFp = fp;
  p.submitParam = param;
  return p;
}

// A complete event whose serialized size is exactly `bytes`, valid JSON throughout.
std::string eventOfSizeWithText(int32_t bytes, const std::string &text) {
  const std::string head = "{\"m\":\"" + text + "\",\"pad\":\"";
  const std::string tail = "\"}";
  const int32_t     pad = bytes - static_cast<int32_t>(head.size() + tail.size());
  EXPECT_GE(pad, 0);
  return head + std::string(pad > 0 ? pad : 0, 'x') + tail;
}

std::string eventOfSize(int32_t bytes) { return eventOfSizeWithText(bytes, ""); }

std::string eventWithText(const std::string &text) {
  cJSON *pRoot = cJSON_CreateObject();
  cJSON_AddStringToObject(pRoot, "msg", text.c_str());
  char *pOut = cJSON_PrintUnformatted(pRoot);
  std::string out = pOut;
  cJSON_free(pOut);
  cJSON_Delete(pRoot);
  return out;
}

int32_t eventBytesForRow(const char *streamName, int32_t rowBytes) {
  return rowBytes - streamNotifyPersistRowEnvelopeBytes(streamName, 1, 0);
}

std::vector<std::string> knownEvents(const std::string &prefixText, int32_t count, int32_t bytesEach) {
  std::vector<std::string> events;
  for (int32_t i = 0; i < count; ++i) {
    std::string event = eventOfSizeWithText(bytesEach, prefixText + std::to_string(i));
    EXPECT_EQ(static_cast<int32_t>(event.size()), bytesEach);
    events.push_back(event);
  }
  return events;
}

bool isCanonicalUuid(const std::string &value) {
  if (value.size() != STREAM_NOTIFY_MESSAGE_ID_LEN) {
    return false;
  }
  for (int32_t i = 0; i < STREAM_NOTIFY_MESSAGE_ID_LEN; ++i) {
    if (i == 8 || i == 13 || i == 18 || i == 23) {
      if (value[i] != '-') return false;
    } else if (!isxdigit(static_cast<unsigned char>(value[i]))) {
      return false;
    }
  }
  return true;
}

}  // namespace

// A complete row of exactly 32768 JSON bytes is written; the limit counts bytes, not characters and
// not the C terminator.
TEST(StreamNotifyPersistTest, NotifyPersistJson32768) {
  const char *name = "1.src.stream";
  FakeSink    sink;
  const std::string event = eventOfSize(eventBytesForRow(name, 32768));

  ASSERT_EQ(static_cast<int32_t>(event.size()), eventBytesForRow(name, 32768));
  ASSERT_EQ(streamNotifyPersistRowEnvelopeBytes(name, 1, static_cast<int32_t>(event.size())), 32768);

  SStreamNotifyPersistContext *pContext = nullptr;
  SStreamNotifyPersistOpenParam param = makeParam(FakeSink::send, &sink, name);
  ASSERT_EQ(streamNotifyPersistOpen(&param, &pContext), TSDB_CODE_SUCCESS);
  sink.bind(pContext);

  SStreamNotifyPersistRound *pRound = nullptr;
  ASSERT_EQ(streamNotifyPersistBeginRound(pContext, &pRound), TSDB_CODE_SUCCESS);
  EXPECT_EQ(streamNotifyPersistAppend(pRound, event.data(), static_cast<int32_t>(event.size())), TSDB_CODE_SUCCESS);

  SStreamNotifyPersistStats st = {};
  ASSERT_EQ(streamNotifyPersistEndRound(&pRound, &st), TSDB_CODE_SUCCESS);
  EXPECT_EQ(pRound, nullptr);
  EXPECT_EQ(st.numOfEvents, 1);
  EXPECT_EQ(st.numOfRows, 1);
  EXPECT_EQ(st.numOfSubmitted, 1);

  ASSERT_EQ(sink.numOfRows(), 1);
  std::vector<SubmittedRow> rows = sink.rows();
  EXPECT_EQ(rows[0].len, 32768);
  EXPECT_EQ(rows[0].json.size(), 32768u);

  cJSON *pRow = cJSON_Parse(rows[0].json.c_str());
  ASSERT_NE(pRow, nullptr);
  cJSON *pName = cJSON_GetObjectItem(pRow, "streamName");
  ASSERT_NE(pName, nullptr);
  EXPECT_STREQ(pName->valuestring, name);
  cJSON *pEvents = cJSON_GetObjectItem(pRow, "events");
  ASSERT_NE(pEvents, nullptr);
  EXPECT_EQ(cJSON_GetArraySize(pEvents), 1);
  cJSON_Delete(pRow);

  ASSERT_EQ(streamNotifyPersistClose(&pContext, false), TSDB_CODE_SUCCESS);
  EXPECT_EQ(pContext, nullptr);
}

// Every sealed row carries a canonical UUID generated once at seal time. Separate task contexts
// must not derive their row identity from the same task-local clock and counter.
TEST(StreamNotifyPersistTest, NotifyPersistSealsCanonicalUuid) {
  const char *name = "1.src.stream";
  const std::string event = eventWithText("seed");

  auto sealOne = [&](std::string *pMessageId) {
    FakeSink sink;
    SStreamNotifyPersistContext *pContext = nullptr;
    SStreamNotifyPersistOpenParam param = makeParam(FakeSink::send, &sink, name);
    ASSERT_EQ(streamNotifyPersistOpen(&param, &pContext), TSDB_CODE_SUCCESS);
    sink.bind(pContext);

    SStreamNotifyPersistRound *pRound = nullptr;
    ASSERT_EQ(streamNotifyPersistBeginRound(pContext, &pRound), TSDB_CODE_SUCCESS);
    EXPECT_EQ(streamNotifyPersistAppend(pRound, event.data(), static_cast<int32_t>(event.size())),
              TSDB_CODE_SUCCESS);

    SStreamNotifyPersistStats st = {};
    ASSERT_EQ(streamNotifyPersistEndRound(&pRound, &st), TSDB_CODE_SUCCESS);
    ASSERT_EQ(sink.numOfRows(), 1);
    *pMessageId = sink.rows()[0].messageId;
    ASSERT_EQ(streamNotifyPersistClose(&pContext, false), TSDB_CODE_SUCCESS);
  };

  std::string messageIdA;
  std::string messageIdB;
  sealOne(&messageIdA);
  sealOne(&messageIdB);

  EXPECT_TRUE(isCanonicalUuid(messageIdA)) << messageIdA;
  EXPECT_TRUE(isCanonicalUuid(messageIdB)) << messageIdB;
  EXPECT_NE(messageIdA, messageIdB);
}

// One byte more than a row can hold is refused for that event alone: it is neither truncated nor
// allowed to break the row it would have joined.
TEST(StreamNotifyPersistTest, NotifyPersistJson32769) {
  const char *name = "1.src.stream";
  FakeSink    sink;
  const int32_t tooBig = eventBytesForRow(name, 32769);
  const std::string oversize = eventOfSize(tooBig);
  const std::string small = eventWithText("kept");

  SStreamNotifyPersistContext *pContext = nullptr;
  SStreamNotifyPersistOpenParam param = makeParam(FakeSink::send, &sink, name);
  ASSERT_EQ(streamNotifyPersistOpen(&param, &pContext), TSDB_CODE_SUCCESS);
  sink.bind(pContext);

  SStreamNotifyPersistRound *pRound = nullptr;
  ASSERT_EQ(streamNotifyPersistBeginRound(pContext, &pRound), TSDB_CODE_SUCCESS);
  EXPECT_EQ(streamNotifyPersistAppend(pRound, oversize.data(), static_cast<int32_t>(oversize.size())),
            TSDB_CODE_STREAM_INVALID_NOTIFY);
  EXPECT_EQ(streamNotifyPersistAppend(pRound, small.data(), static_cast<int32_t>(small.size())), TSDB_CODE_SUCCESS);

  SStreamNotifyPersistStats st = {};
  ASSERT_EQ(streamNotifyPersistEndRound(&pRound, &st), TSDB_CODE_SUCCESS);
  EXPECT_EQ(st.numOfOversize, 1);
  EXPECT_EQ(st.numOfRejected, 1);
  EXPECT_EQ(st.numOfEvents, 1);
  EXPECT_EQ(st.numOfRows, 1);
  // The event that did fit is the one that reached the target.
  std::vector<SubmittedRow> rows = sink.rows();
  ASSERT_EQ(rows.size(), 1u);
  EXPECT_NE(rows[0].json.find("kept"), std::string::npos);

  EXPECT_EQ(streamNotifyPersistClose(&pContext, false), TSDB_CODE_SUCCESS);
}

// The row carries UTF-8 and JSON escapes verbatim: the stream name and the event text come back
// identical after a parse, and the byte count is the escaped length.
TEST(StreamNotifyPersistTest, NotifyPersistUtf8Escaping) {
  const char *name = "1.流计算\"q\\b.s";
  const std::string text = "通知\"引号\\反斜杠/换行\n结束";
  FakeSink    sink;
  const std::string event = eventWithText(text);

  SStreamNotifyPersistContext *pContext = nullptr;
  SStreamNotifyPersistOpenParam param = makeParam(FakeSink::send, &sink, name);
  ASSERT_EQ(streamNotifyPersistOpen(&param, &pContext), TSDB_CODE_SUCCESS);
  sink.bind(pContext);

  SStreamNotifyPersistRound *pRound = nullptr;
  ASSERT_EQ(streamNotifyPersistBeginRound(pContext, &pRound), TSDB_CODE_SUCCESS);
  ASSERT_EQ(streamNotifyPersistAppend(pRound, event.data(), static_cast<int32_t>(event.size())), TSDB_CODE_SUCCESS);
  SStreamNotifyPersistStats st = {};
  ASSERT_EQ(streamNotifyPersistEndRound(&pRound, &st), TSDB_CODE_SUCCESS);

  std::vector<SubmittedRow> rows = sink.rows();
  ASSERT_EQ(rows.size(), 1u);
  EXPECT_EQ(static_cast<int32_t>(rows[0].json.size()),
            streamNotifyPersistRowEnvelopeBytes(name, 1, static_cast<int32_t>(event.size())));

  cJSON *pRow = cJSON_Parse(rows[0].json.c_str());
  ASSERT_NE(pRow, nullptr);
  EXPECT_STREQ(cJSON_GetObjectItem(pRow, "streamName")->valuestring, name);
  cJSON *pEvents = cJSON_GetObjectItem(pRow, "events");
  ASSERT_NE(pEvents, nullptr);
  ASSERT_EQ(cJSON_GetArraySize(pEvents), 1);
  cJSON *pMsg = cJSON_GetObjectItem(cJSON_GetArrayItem(pEvents, 0), "msg");
  ASSERT_NE(pMsg, nullptr);
  EXPECT_STREQ(pMsg->valuestring, text.c_str());
  cJSON_Delete(pRow);

  EXPECT_EQ(streamNotifyPersistClose(&pContext, false), TSDB_CODE_SUCCESS);
}

// An event that cannot fit a row affects only itself: events before and after it are still stored.
TEST(StreamNotifyPersistTest, NotifyPersistOversizeEventOnly) {
  const char *name = "1.src.stream";
  FakeSink    sink;
  const std::string before = eventWithText("before");
  const std::string oversize = eventOfSize(eventBytesForRow(name, 32769));
  const std::string after = eventWithText("after");

  SStreamNotifyPersistContext *pContext = nullptr;
  SStreamNotifyPersistOpenParam param = makeParam(FakeSink::send, &sink, name);
  ASSERT_EQ(streamNotifyPersistOpen(&param, &pContext), TSDB_CODE_SUCCESS);
  sink.bind(pContext);

  SStreamNotifyPersistRound *pRound = nullptr;
  ASSERT_EQ(streamNotifyPersistBeginRound(pContext, &pRound), TSDB_CODE_SUCCESS);
  ASSERT_EQ(streamNotifyPersistAppend(pRound, before.data(), static_cast<int32_t>(before.size())), TSDB_CODE_SUCCESS);
  EXPECT_EQ(streamNotifyPersistAppend(pRound, oversize.data(), static_cast<int32_t>(oversize.size())),
            TSDB_CODE_STREAM_INVALID_NOTIFY);
  ASSERT_EQ(streamNotifyPersistAppend(pRound, after.data(), static_cast<int32_t>(after.size())), TSDB_CODE_SUCCESS);

  SStreamNotifyPersistStats st = {};
  ASSERT_EQ(streamNotifyPersistEndRound(&pRound, &st), TSDB_CODE_SUCCESS);
  EXPECT_EQ(st.numOfOversize, 1);
  EXPECT_EQ(st.numOfRejected, 1);
  EXPECT_EQ(st.numOfEvents, 2);
  EXPECT_EQ(st.numOfRows, 2);
  EXPECT_EQ(st.numOfSubmitted, 2);

  std::vector<SubmittedRow> rows = sink.rows();
  ASSERT_EQ(rows.size(), 2u);
  EXPECT_NE(rows[0].messageId, rows[1].messageId);
  // The inserter sorts rows by (ts, messageId), not by append order. Equal
  // timestamps or a realtime clock adjustment must not change this check.
  std::vector<std::string> actualEvents;
  for (size_t i = 0; i < rows.size(); ++i) {
    const SubmittedRow &row = rows[i];
    SCOPED_TRACE(::testing::Message() << "row=" << i << " ts=" << row.ts
                                    << " messageId=" << row.messageId
                                    << " len=" << row.len << " json=" << row.json);
    EXPECT_EQ(row.len, static_cast<int32_t>(row.json.size()));
    EXPECT_LE(row.len, STREAM_NOTIFY_PERSIST_ROW_MAX_BYTES);
    std::unique_ptr<cJSON, decltype(&cJSON_Delete)> parsed(
        cJSON_Parse(row.json.c_str()), cJSON_Delete);
    ASSERT_NE(parsed, nullptr);
    const cJSON *streamName = cJSON_GetObjectItem(parsed.get(), "streamName");
    ASSERT_TRUE(cJSON_IsString(streamName));
    EXPECT_STREQ(streamName->valuestring, name);
    const cJSON *events = cJSON_GetObjectItem(parsed.get(), "events");
    ASSERT_TRUE(cJSON_IsArray(events));
    ASSERT_EQ(cJSON_GetArraySize(events), 1);
    char *event = cJSON_PrintUnformatted(cJSON_GetArrayItem(events, 0));
    ASSERT_NE(event, nullptr);
    actualEvents.emplace_back(event);
    cJSON_free(event);
  }
  // Compare complete events, so duplicates, missing events and corrupted
  // payloads still fail even when the sink receives the two rows in reverse.
  std::vector<std::string> expectedEvents = {before, after};
  std::sort(actualEvents.begin(), actualEvents.end());
  std::sort(expectedEvents.begin(), expectedEvents.end());
  EXPECT_EQ(actualEvents, expectedEvents);

  EXPECT_EQ(streamNotifyPersistClose(&pContext, false), TSDB_CODE_SUCCESS);
}

// Two rounds of one task share one budget: together they never hold more than 1 MiB of JSON, and
// each still gets its own events persisted.
TEST(StreamNotifyPersistTest, NotifyPersistTwoRoundsBudget) {
  const char *name = "1.src.stream";
  FakeSink    sink;
  sink.setSleepMs(1);

  SStreamNotifyPersistContext *pContext = nullptr;
  SStreamNotifyPersistOpenParam param = makeParam(FakeSink::send, &sink, name);
  ASSERT_EQ(streamNotifyPersistOpen(&param, &pContext), TSDB_CODE_SUCCESS);
  sink.bind(pContext);

  std::vector<std::string> a = knownEvents("A", 20, 30 * 1024);
  std::vector<std::string> b = knownEvents("B", 20, 30 * 1024);

  SStreamNotifyPersistRound *pRoundA = nullptr;
  SStreamNotifyPersistRound *pRoundB = nullptr;
  ASSERT_EQ(streamNotifyPersistBeginRound(pContext, &pRoundA), TSDB_CODE_SUCCESS);
  ASSERT_EQ(streamNotifyPersistBeginRound(pContext, &pRoundB), TSDB_CODE_SUCCESS);

  int32_t codeA = TSDB_CODE_SUCCESS;
  int32_t codeB = TSDB_CODE_SUCCESS;
  std::thread threadA([&]() {
    for (const std::string &event : a) {
      int32_t code = streamNotifyPersistAppend(pRoundA, event.data(), static_cast<int32_t>(event.size()));
      if (code != TSDB_CODE_SUCCESS) {
        codeA = code;
        return;
      }
    }
  });
  std::thread threadB([&]() {
    for (const std::string &event : b) {
      int32_t code = streamNotifyPersistAppend(pRoundB, event.data(), static_cast<int32_t>(event.size()));
      if (code != TSDB_CODE_SUCCESS) {
        codeB = code;
        return;
      }
    }
  });
  threadA.join();
  threadB.join();
  EXPECT_EQ(codeA, TSDB_CODE_SUCCESS);
  EXPECT_EQ(codeB, TSDB_CODE_SUCCESS);

  SStreamNotifyPersistStats stA = {};
  SStreamNotifyPersistStats stB = {};
  ASSERT_EQ(streamNotifyPersistEndRound(&pRoundA, &stA), TSDB_CODE_SUCCESS);
  ASSERT_EQ(streamNotifyPersistEndRound(&pRoundB, &stB), TSDB_CODE_SUCCESS);
  EXPECT_EQ(stA.numOfEvents + stB.numOfEvents, 40);
  EXPECT_EQ(stA.numOfOversize + stB.numOfOversize, 0);
  EXPECT_LE(sink.maxReserved(), STREAM_NOTIFY_PERSIST_BUDGET_BYTES);
  EXPECT_GE(sink.numOfRows(), 2);

  EXPECT_EQ(streamNotifyPersistClose(&pContext, false), TSDB_CODE_SUCCESS);
}

TEST(StreamNotifyPersistTest, NotifyPersistWaitsForSlowBudgetRelease) {
  const char *name = "1.src.stream";
  FakeSink sink;
  std::atomic<bool> hold{true};
  sink.holdSubmits(&hold);
  const std::string event = eventWithText("one-row-budget");
  SStreamNotifyPersistOpenParam param = makeParam(FakeSink::send, &sink, name);
  param.budgetBytes = streamNotifyPersistRowEnvelopeBytes(name, 1, static_cast<int32_t>(event.size()));
  SStreamNotifyPersistContext *pContext = nullptr;
  ASSERT_EQ(streamNotifyPersistOpen(&param, &pContext), TSDB_CODE_SUCCESS);
  sink.bind(pContext);

  SStreamNotifyPersistRound *pFirst = nullptr, *pSecond = nullptr;
  ASSERT_EQ(streamNotifyPersistBeginRound(pContext, &pFirst), TSDB_CODE_SUCCESS);
  ASSERT_EQ(streamNotifyPersistBeginRound(pContext, &pSecond), TSDB_CODE_SUCCESS);
  ASSERT_EQ(streamNotifyPersistAppend(pFirst, event.data(), static_cast<int32_t>(event.size())), TSDB_CODE_SUCCESS);
  std::thread sender([&] { EXPECT_EQ(streamNotifyPersistEndRound(&pFirst, nullptr), TSDB_CODE_SUCCESS); });
  EXPECT_TRUE(sink.waitForSubmitEntry(5000));
  std::atomic<bool> started{false};
  std::atomic<bool> completed{false};
  std::thread collector([&] {
    started = true;
    EXPECT_EQ(streamNotifyPersistAppend(pSecond, event.data(), static_cast<int32_t>(event.size())), TSDB_CODE_SUCCESS);
    completed = true;
  });
  while (!started.load()) std::this_thread::yield();
  std::this_thread::sleep_for(std::chrono::milliseconds(5200));
  EXPECT_FALSE(completed.load());
  hold = false;
  sink.clearHold();
  collector.join();
  sender.join();
  EXPECT_EQ(streamNotifyPersistEndRound(&pSecond, nullptr), TSDB_CODE_SUCCESS);
  EXPECT_EQ(sink.numOfRows(), 2);
  EXPECT_EQ(streamNotifyPersistClose(&pContext, false), TSDB_CODE_SUCCESS);
}

// Ending one round persists that round's events only: the other round keeps its buffered content
// and is neither flushed nor cleared on its neighbour's way out.
TEST(StreamNotifyPersistTest, NotifyPersistRoundExitIsolation) {
  const char *name = "1.src.stream";
  FakeSink    sink;
  const std::string eventA = eventWithText("from-round-a");
  const std::string eventB = eventWithText("from-round-b");

  SStreamNotifyPersistContext *pContext = nullptr;
  SStreamNotifyPersistOpenParam param = makeParam(FakeSink::send, &sink, name);
  ASSERT_EQ(streamNotifyPersistOpen(&param, &pContext), TSDB_CODE_SUCCESS);
  sink.bind(pContext);

  SStreamNotifyPersistRound *pRoundA = nullptr;
  SStreamNotifyPersistRound *pRoundB = nullptr;
  ASSERT_EQ(streamNotifyPersistBeginRound(pContext, &pRoundA), TSDB_CODE_SUCCESS);
  ASSERT_EQ(streamNotifyPersistBeginRound(pContext, &pRoundB), TSDB_CODE_SUCCESS);
  ASSERT_EQ(streamNotifyPersistAppend(pRoundA, eventA.data(), static_cast<int32_t>(eventA.size())),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(streamNotifyPersistAppend(pRoundB, eventB.data(), static_cast<int32_t>(eventB.size())),
            TSDB_CODE_SUCCESS);

  SStreamNotifyPersistStats stA = {};
  ASSERT_EQ(streamNotifyPersistEndRound(&pRoundA, &stA), TSDB_CODE_SUCCESS);
  std::vector<SubmittedRow> afterA = sink.rows();
  ASSERT_EQ(afterA.size(), 1u);
  EXPECT_NE(afterA[0].json.find("from-round-a"), std::string::npos);
  EXPECT_EQ(afterA[0].json.find("from-round-b"), std::string::npos);

  SStreamNotifyPersistStats stB = {};
  ASSERT_EQ(streamNotifyPersistEndRound(&pRoundB, &stB), TSDB_CODE_SUCCESS);
  std::vector<SubmittedRow> afterB = sink.rows();
  ASSERT_EQ(afterB.size(), 2u);
  EXPECT_NE(afterB[1].json.find("from-round-b"), std::string::npos);
  EXPECT_EQ(afterB[1].json.find("from-round-a"), std::string::npos);
  // Nothing of one round is counted by the other.
  EXPECT_EQ(stA.numOfEvents, 1);
  EXPECT_EQ(stB.numOfEvents, 1);

  EXPECT_EQ(streamNotifyPersistClose(&pContext, false), TSDB_CODE_SUCCESS);
}

// One task, one sink at a time: two rounds ending concurrently never submit at the same moment.
TEST(StreamNotifyPersistTest, NotifyPersistSerializedSink) {
  const char *name = "1.src.stream";
  FakeSink    sink;
  sink.setSleepMs(20);

  SStreamNotifyPersistContext *pContext = nullptr;
  SStreamNotifyPersistOpenParam param = makeParam(FakeSink::send, &sink, name);
  ASSERT_EQ(streamNotifyPersistOpen(&param, &pContext), TSDB_CODE_SUCCESS);
  sink.bind(pContext);

  std::vector<std::string> a = knownEvents("A", 4, 20 * 1024);
  std::vector<std::string> b = knownEvents("B", 4, 20 * 1024);

  std::atomic<int32_t> errors{0};
  auto run = [&](std::vector<std::string> &events) {
    SStreamNotifyPersistRound *pRound = nullptr;
    if (streamNotifyPersistBeginRound(pContext, &pRound) != TSDB_CODE_SUCCESS) {
      ++errors;
      return;
    }
    for (const std::string &event : events) {
      if (streamNotifyPersistAppend(pRound, event.data(), static_cast<int32_t>(event.size())) !=
          TSDB_CODE_SUCCESS) {
        ++errors;
      }
    }
    SStreamNotifyPersistStats st = {};
    if (streamNotifyPersistEndRound(&pRound, &st) != TSDB_CODE_SUCCESS) ++errors;
  };

  std::thread t1(run, std::ref(a));
  std::thread t2(run, std::ref(b));
  t1.join();
  t2.join();
  EXPECT_EQ(errors.load(), 0);
  EXPECT_EQ(sink.maxConcurrent(), 1);
  EXPECT_GE(sink.numOfRows(), 2);

  EXPECT_EQ(streamNotifyPersistClose(&pContext, false), TSDB_CODE_SUCCESS);
}

TEST(StreamNotifyPersistTest, NotifyPersistWaitsForSlowSubmit) {
  FakeSink sink;
  std::atomic<bool> hold{true};
  sink.holdSubmits(&hold);

  SStreamNotifyPersistContext *pContext = nullptr;
  SStreamNotifyPersistOpenParam param = makeParam(FakeSink::send, &sink, "1.src.stream");
  ASSERT_EQ(streamNotifyPersistOpen(&param, &pContext), TSDB_CODE_SUCCESS);
  sink.bind(pContext);

  SStreamNotifyPersistRound *pFirst = nullptr;
  SStreamNotifyPersistRound *pSecond = nullptr;
  ASSERT_EQ(streamNotifyPersistBeginRound(pContext, &pFirst), TSDB_CODE_SUCCESS);
  ASSERT_EQ(streamNotifyPersistBeginRound(pContext, &pSecond), TSDB_CODE_SUCCESS);
  const std::string event = eventWithText("persisted");
  const int32_t eventBytes = static_cast<int32_t>(event.size());
  ASSERT_EQ(streamNotifyPersistAppend(pFirst, event.data(), eventBytes), TSDB_CODE_SUCCESS);
  ASSERT_EQ(streamNotifyPersistAppend(pSecond, event.data(), eventBytes), TSDB_CODE_SUCCESS);

  SStreamNotifyPersistStats firstStats = {};
  auto first = std::async(std::launch::async, [&] { return streamNotifyPersistEndRound(&pFirst, &firstStats); });
  EXPECT_TRUE(sink.waitForSubmitEntry(5000));

  SStreamNotifyPersistStats secondStats = {};
  auto second = std::async(std::launch::async, [&] { return streamNotifyPersistEndRound(&pSecond, &secondStats); });
  EXPECT_EQ(second.wait_for(std::chrono::milliseconds(kSlowSubmitWaitMs)),
            std::future_status::timeout);
  sink.clearHold();

  EXPECT_EQ(first.get(), TSDB_CODE_SUCCESS);
  EXPECT_EQ(second.get(), TSDB_CODE_SUCCESS);
  EXPECT_EQ(firstStats.numOfSubmitted, 1);
  EXPECT_EQ(secondStats.numOfSubmitted, 1);
  EXPECT_EQ(secondStats.numOfRejected, 0);
  EXPECT_EQ(secondStats.code, TSDB_CODE_SUCCESS);
  EXPECT_EQ(sink.numOfRows(), 2);
  EXPECT_EQ(sink.maxConcurrent(), 1);
  EXPECT_EQ(streamNotifyPersistClose(&pContext, false), TSDB_CODE_SUCCESS);
}

TEST(StreamNotifyPersistTest, NotifyPersistDropWakesWaitingSubmit) {
  FakeSink sink;
  std::atomic<bool> hold{true};
  sink.holdSubmits(&hold);

  SStreamNotifyPersistContext *pContext = nullptr;
  SStreamNotifyPersistOpenParam param = makeParam(FakeSink::send, &sink, "1.src.stream");
  ASSERT_EQ(streamNotifyPersistOpen(&param, &pContext), TSDB_CODE_SUCCESS);
  sink.bind(pContext);

  SStreamNotifyPersistRound *pFirst = nullptr;
  SStreamNotifyPersistRound *pSecond = nullptr;
  ASSERT_EQ(streamNotifyPersistBeginRound(pContext, &pFirst), TSDB_CODE_SUCCESS);
  ASSERT_EQ(streamNotifyPersistBeginRound(pContext, &pSecond), TSDB_CODE_SUCCESS);
  const std::string event = eventWithText("discard-after-drop");
  const int32_t eventBytes = static_cast<int32_t>(event.size());
  ASSERT_EQ(streamNotifyPersistAppend(pFirst, event.data(), eventBytes), TSDB_CODE_SUCCESS);
  ASSERT_EQ(streamNotifyPersistAppend(pSecond, event.data(), eventBytes), TSDB_CODE_SUCCESS);

  auto first = std::async(std::launch::async, [&] { return streamNotifyPersistEndRound(&pFirst, nullptr); });
  EXPECT_TRUE(sink.waitForSubmitEntry(5000));

  SStreamNotifyPersistStats secondStats = {};
  auto second = std::async(std::launch::async, [&] { return streamNotifyPersistEndRound(&pSecond, &secondStats); });
  EXPECT_EQ(second.wait_for(std::chrono::milliseconds(100)), std::future_status::timeout);
  auto close = std::async(std::launch::async, [&] { return streamNotifyPersistClose(&pContext, true); });
  EXPECT_EQ(second.wait_for(std::chrono::seconds(2)), std::future_status::ready);
  sink.clearHold();

  EXPECT_EQ(first.get(), TSDB_CODE_SUCCESS);
  EXPECT_EQ(second.get(), TSDB_CODE_SUCCESS);
  EXPECT_EQ(secondStats.numOfDropped, 1);
  EXPECT_EQ(secondStats.numOfSubmitted, 0);
  EXPECT_EQ(close.get(), TSDB_CODE_SUCCESS);
  EXPECT_EQ(sink.numOfRows(), 1);
}

// Staged events are not committable: an aborted effect leaves no row behind and no budget held,
// while a committed stage does reach the target.
TEST(StreamNotifyPersistTest, NotifyPersistStageAbort) {
  const char *name = "1.src.stream";
  FakeSink    sink;
  const std::string aborted = eventWithText("aborted-effect");
  const std::string committed = eventWithText("committed-effect");

  SStreamNotifyPersistContext *pContext = nullptr;
  SStreamNotifyPersistOpenParam param = makeParam(FakeSink::send, &sink, name);
  ASSERT_EQ(streamNotifyPersistOpen(&param, &pContext), TSDB_CODE_SUCCESS);
  sink.bind(pContext);

  SStreamNotifyPersistRound *pRound = nullptr;
  ASSERT_EQ(streamNotifyPersistBeginRound(pContext, &pRound), TSDB_CODE_SUCCESS);
  ASSERT_EQ(streamNotifyPersistStage(pRound, aborted.data(), static_cast<int32_t>(aborted.size())),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(streamNotifyPersistRollbackStage(pRound), TSDB_CODE_SUCCESS);
  // A rolled back stage holds nothing against the task budget.
  EXPECT_EQ(streamNotifyPersistReservedBytes(pContext), 0);

  ASSERT_EQ(streamNotifyPersistStage(pRound, committed.data(), static_cast<int32_t>(committed.size())),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(streamNotifyPersistCommitStage(pRound), TSDB_CODE_SUCCESS);

  SStreamNotifyPersistStats st = {};
  ASSERT_EQ(streamNotifyPersistEndRound(&pRound, &st), TSDB_CODE_SUCCESS);
  EXPECT_EQ(st.numOfEvents, 1);
  std::vector<SubmittedRow> rows = sink.rows();
  ASSERT_EQ(rows.size(), 1u);
  EXPECT_NE(rows[0].json.find("committed-effect"), std::string::npos);
  EXPECT_EQ(rows[0].json.find("aborted-effect"), std::string::npos);

  const int64_t reservedAfterRound = streamNotifyPersistReservedBytes(pContext);
  EXPECT_EQ(reservedAfterRound, 0);
  EXPECT_EQ(streamNotifyPersistClose(&pContext, false), TSDB_CODE_SUCCESS);
  EXPECT_EQ(pContext, nullptr);
}

// One execution collects its events once, before any destination is contacted: one ordinary event
// and two nested ones reach the target as a single row of three events, not one row per URL.
TEST(StreamNotifyPersistTest, NotifyPersistOrdinaryAndNestedOnce) {
  const char *name = "1.src.stream";
  FakeSink    sink;
  const std::string ordinary = eventWithText("ordinary-open");
  const std::string nestedA = eventWithText("nested-close-a");
  const std::string nestedB = eventWithText("nested-close-b");
  const char *ppJson[3] = {ordinary.data(), nestedA.data(), nestedB.data()};
  const int32_t pBytes[3] = {static_cast<int32_t>(ordinary.size()), static_cast<int32_t>(nestedA.size()),
                             static_cast<int32_t>(nestedB.size())};

  SStreamNotifyPersistContext *pContext = nullptr;
  SStreamNotifyPersistOpenParam param = makeParam(FakeSink::send, &sink, name);
  ASSERT_EQ(streamNotifyPersistOpen(&param, &pContext), TSDB_CODE_SUCCESS);
  sink.bind(pContext);

  SStreamNotifyPersistStats st = {};
  ASSERT_EQ(streamNotifyPersistCollectEvents(pContext, ppJson, pBytes, 3, &st), TSDB_CODE_SUCCESS);
  EXPECT_EQ(st.numOfEvents, 3);
  EXPECT_EQ(st.numOfRows, 1);
  EXPECT_EQ(st.numOfSubmitted, 1);

  ASSERT_EQ(sink.numOfRows(), 1);
  std::vector<SubmittedRow> rows = sink.rows();
  cJSON *pRow = cJSON_Parse(rows[0].json.c_str());
  ASSERT_NE(pRow, nullptr);
  cJSON *pEvents = cJSON_GetObjectItem(pRow, "events");
  ASSERT_NE(pEvents, nullptr);
  ASSERT_EQ(cJSON_GetArraySize(pEvents), 3);
  EXPECT_STREQ(cJSON_GetObjectItem(cJSON_GetArrayItem(pEvents, 0), "msg")->valuestring, "ordinary-open");
  EXPECT_STREQ(cJSON_GetObjectItem(cJSON_GetArrayItem(pEvents, 1), "msg")->valuestring, "nested-close-a");
  EXPECT_STREQ(cJSON_GetObjectItem(cJSON_GetArrayItem(pEvents, 2), "msg")->valuestring, "nested-close-b");
  cJSON_Delete(pRow);

  EXPECT_EQ(streamNotifyPersistClose(&pContext, false), TSDB_CODE_SUCCESS);
  EXPECT_EQ(pContext, nullptr);
}

// A stream with no websocket destination still persists: no URL is contacted, no push result exists,
// and the row is written anyway.
TEST(StreamNotifyPersistTest, NotifyPersistWithoutResultSink) {
  const char *name = "1.src.stream";
  FakeSink    sink;
  const std::string event = eventWithText("calc-notify-only");
  const char *ppJson[1] = {event.data()};
  const int32_t pBytes[1] = {static_cast<int32_t>(event.size())};

  SStreamNotifyPersistContext *pContext = nullptr;
  SStreamNotifyPersistOpenParam param = makeParam(FakeSink::send, &sink, name);
  ASSERT_EQ(streamNotifyPersistOpen(&param, &pContext), TSDB_CODE_SUCCESS);
  sink.bind(pContext);

  ASSERT_EQ(streamNotifyPersistCollectEvents(pContext, ppJson, pBytes, 1, nullptr), TSDB_CODE_SUCCESS);
  ASSERT_EQ(sink.numOfRows(), 1);
  EXPECT_NE(sink.rows()[0].json.find("calc-notify-only"), std::string::npos);

  EXPECT_EQ(streamNotifyPersistClose(&pContext, false), TSDB_CODE_SUCCESS);
  EXPECT_EQ(pContext, nullptr);
}

// A round whose effect was rolled back leaves no row behind, even when it had buffered events.
TEST(StreamNotifyPersistTest, NotifyPersistAbortRoundDropsBuffered) {
  const char *name = "1.src.stream";
  FakeSink    sink;
  const std::string aborted = eventWithText("rolled-back-effect");

  SStreamNotifyPersistContext *pContext = nullptr;
  SStreamNotifyPersistOpenParam param = makeParam(FakeSink::send, &sink, name);
  ASSERT_EQ(streamNotifyPersistOpen(&param, &pContext), TSDB_CODE_SUCCESS);
  sink.bind(pContext);

  SStreamNotifyPersistRound *pRound = nullptr;
  ASSERT_EQ(streamNotifyPersistBeginRound(pContext, &pRound), TSDB_CODE_SUCCESS);
  ASSERT_EQ(streamNotifyPersistAppend(pRound, aborted.data(), static_cast<int32_t>(aborted.size())),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(streamNotifyPersistAbortRound(&pRound), TSDB_CODE_SUCCESS);
  EXPECT_EQ(pRound, nullptr);
  EXPECT_EQ(sink.numOfRows(), 0);
  EXPECT_EQ(streamNotifyPersistReservedBytes(pContext), 0);

  EXPECT_EQ(streamNotifyPersistClose(&pContext, false), TSDB_CODE_SUCCESS);
  EXPECT_EQ(pContext, nullptr);
}

// A stop that arrives while a send is in flight neither hangs nor hands out new rounds: the close
// waits for the send it cannot cancel, refuses the round the caller asks for meanwhile, and finishes
// once the send returns.
TEST(StreamNotifyPersistTest, NotifyPersistStopWhileBudgetWait) {
  const char *name = "1.src.stream";
  FakeSink    sink;
  const std::string event = eventWithText("in-flight");

  std::atomic<bool> hold{true};
  sink.holdSubmits(&hold);

  SStreamNotifyPersistContext *pContext = nullptr;
  SStreamNotifyPersistOpenParam param = makeParam(FakeSink::send, &sink, name);
  ASSERT_EQ(streamNotifyPersistOpen(&param, &pContext), TSDB_CODE_SUCCESS);
  sink.bind(pContext);

  SStreamNotifyPersistRound *pRound = nullptr;
  ASSERT_EQ(streamNotifyPersistBeginRound(pContext, &pRound), TSDB_CODE_SUCCESS);
  ASSERT_EQ(streamNotifyPersistAppend(pRound, event.data(), static_cast<int32_t>(event.size())),
            TSDB_CODE_SUCCESS);

  std::atomic<bool> roundDone{false};
  std::thread       sender([&] {
    SStreamNotifyPersistStats st = {};
    (void)streamNotifyPersistEndRound(&pRound, &st);
    roundDone = true;
  });
  ASSERT_TRUE(sink.waitForSubmitEntry(5000));

  std::atomic<bool>        closeDone{false};
  std::atomic<int32_t>     closeCode{TSDB_CODE_FAILED};
  std::thread              closer([&] {
    closeCode = streamNotifyPersistClose(&pContext, false);
    closeDone = true;
  });

  // Once the context is closing no new round may start. A round handed out before the close reached
  // the context is legitimate and is ended here, so the retry loop also proves the close progresses.
  bool refused = false;
  for (int32_t i = 0; i < 200 && !refused; ++i) {
    SStreamNotifyPersistRound *pLate = nullptr;
    if (streamNotifyPersistBeginRound(pContext, &pLate) == TSDB_CODE_SUCCESS) {
      ASSERT_NE(pLate, nullptr);
      SStreamNotifyPersistStats st = {};
      ASSERT_EQ(streamNotifyPersistEndRound(&pLate, &st), TSDB_CODE_SUCCESS);
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
      continue;
    }
    EXPECT_EQ(pLate, nullptr);
    refused = true;
  }
  EXPECT_TRUE(refused);
  // The close is still waiting for the send it cannot cancel.
  EXPECT_FALSE(closeDone.load());

  hold = false;
  sink.clearHold();
  sender.join();
  closer.join();

  EXPECT_TRUE(roundDone.load());
  EXPECT_EQ(closeCode.load(), TSDB_CODE_SUCCESS);
  EXPECT_EQ(pContext, nullptr);
  EXPECT_EQ(sink.numOfRows(), 1);
}

// Undeploy while a send is on the wire waits for it instead of freeing the context under it: after
// close returns, nothing arrives at the target any more.
TEST(StreamNotifyPersistTest, NotifyPersistUndeployDuringRpc) {
  const char *name = "1.src.stream";
  FakeSink    sink;
  sink.setSleepMs(20);

  SStreamNotifyPersistContext *pContext = nullptr;
  SStreamNotifyPersistOpenParam param = makeParam(FakeSink::send, &sink, name);
  ASSERT_EQ(streamNotifyPersistOpen(&param, &pContext), TSDB_CODE_SUCCESS);
  sink.bind(pContext);

  const std::string event = eventWithText("undeployed");
  std::vector<std::thread> senders;
  senders.reserve(4);
  for (int32_t i = 0; i < 4; ++i) {
    senders.emplace_back([&] {
      SStreamNotifyPersistRound *pRound = nullptr;
      if (streamNotifyPersistBeginRound(pContext, &pRound) != TSDB_CODE_SUCCESS) {
        return;
      }
      (void)streamNotifyPersistAppend(pRound, event.data(), static_cast<int32_t>(event.size()));
      SStreamNotifyPersistStats st = {};
      (void)streamNotifyPersistEndRound(&pRound, &st);
    });
  }

  const int32_t closeCode = streamNotifyPersistClose(&pContext, false);
  EXPECT_EQ(closeCode, TSDB_CODE_SUCCESS);
  EXPECT_EQ(pContext, nullptr);

  // The close waited for the lease: the row count is final the moment it returns.
  const int32_t rowsAtClose = sink.numOfRows();
  for (std::thread &t : senders) {
    t.join();
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(100));
  EXPECT_EQ(sink.numOfRows(), rowsAtClose);
}

// A round that exits through an error keeps its accounting and leaves the task usable: the sink
// failure is reported in that round's stats and the next round still writes.
TEST(StreamNotifyPersistTest, NotifyPersistRoundErrorExit) {
  const char *name = "1.src.stream";
  FakeSink    sink;
  const std::string good = eventWithText("after-error");
  const std::string oversize = eventOfSize(eventBytesForRow(name, 32769));

  SStreamNotifyPersistContext *pContext = nullptr;
  SStreamNotifyPersistOpenParam param = makeParam(FakeSink::send, &sink, name);
  ASSERT_EQ(streamNotifyPersistOpen(&param, &pContext), TSDB_CODE_SUCCESS);
  sink.bind(pContext);

  // A deterministic sink error is final and is not retried.
  sink.failNextSubmits(1024);
  SStreamNotifyPersistRound *pRound = nullptr;
  ASSERT_EQ(streamNotifyPersistBeginRound(pContext, &pRound), TSDB_CODE_SUCCESS);
  EXPECT_EQ(streamNotifyPersistAppend(pRound, oversize.data(), static_cast<int32_t>(oversize.size())),
            TSDB_CODE_STREAM_INVALID_NOTIFY);
  ASSERT_EQ(streamNotifyPersistAppend(pRound, good.data(), static_cast<int32_t>(good.size())), TSDB_CODE_SUCCESS);
  SStreamNotifyPersistStats st = {};
  (void)streamNotifyPersistEndRound(&pRound, &st);
  EXPECT_EQ(st.numOfOversize, 1);
  EXPECT_EQ(st.numOfFailed, 1);
  EXPECT_EQ(st.numOfRetried, 0);
  EXPECT_NE(st.code, TSDB_CODE_SUCCESS);
  EXPECT_EQ(streamNotifyPersistReservedBytes(pContext), 0);

  sink.failNextSubmits(0);
  SStreamNotifyPersistStats next = {};
  ASSERT_EQ(streamNotifyPersistCollectEvents(pContext, nullptr, nullptr, 0, &next), TSDB_CODE_SUCCESS);
  SStreamNotifyPersistRound *pNext = nullptr;
  ASSERT_EQ(streamNotifyPersistBeginRound(pContext, &pNext), TSDB_CODE_SUCCESS);
  ASSERT_EQ(streamNotifyPersistAppend(pNext, good.data(), static_cast<int32_t>(good.size())), TSDB_CODE_SUCCESS);
  ASSERT_EQ(streamNotifyPersistEndRound(&pNext, &next), TSDB_CODE_SUCCESS);
  EXPECT_EQ(next.numOfSubmitted, 1);
  EXPECT_EQ(next.numOfFailed, 0);

  EXPECT_EQ(streamNotifyPersistClose(&pContext, false), TSDB_CODE_SUCCESS);
  EXPECT_EQ(pContext, nullptr);
}

// A round that ends after the drop was committed must not resurrect the notifications it buffered:
// the rows are discarded, the sink is never called, and the close still completes.
TEST(StreamNotifyPersistTest, NotifyPersistLateOldRequestNoResurrection) {
  const char *name = "1.src.stream";
  FakeSink    sink;

  SStreamNotifyPersistContext *pContext = nullptr;
  SStreamNotifyPersistOpenParam param = makeParam(FakeSink::send, &sink, name);
  ASSERT_EQ(streamNotifyPersistOpen(&param, &pContext), TSDB_CODE_SUCCESS);
  sink.bind(pContext);

  // Buffered under the row limit, so the row is still in the round when the drop commits.
  const std::string event = eventWithText("dropped-with-the-old-object");
  SStreamNotifyPersistRound *pRound = nullptr;
  ASSERT_EQ(streamNotifyPersistBeginRound(pContext, &pRound), TSDB_CODE_SUCCESS);
  ASSERT_EQ(streamNotifyPersistAppend(pRound, event.data(), static_cast<int32_t>(event.size())), TSDB_CODE_SUCCESS);

  std::atomic<int32_t> closeCode{TSDB_CODE_FAILED};
  std::thread          closer([&] { closeCode.store(streamNotifyPersistClose(&pContext, true)); });

  // The closer must first reach the context; a round handed out before that is not a violation.
  bool refused = false;
  for (int32_t i = 0; i < 200 && !refused; ++i) {
    SStreamNotifyPersistRound *pProbe = nullptr;
    if (streamNotifyPersistBeginRound(pContext, &pProbe) == TSDB_CODE_SUCCESS) {
      SStreamNotifyPersistStats probeStats = {};
      ASSERT_EQ(streamNotifyPersistEndRound(&pProbe, &probeStats), TSDB_CODE_SUCCESS);
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
      continue;
    }
    refused = true;
  }
  ASSERT_TRUE(refused);

  // The late producer ends after the drop committed: its buffered row must be dropped, not sent.
  SStreamNotifyPersistStats st = {};
  ASSERT_EQ(streamNotifyPersistEndRound(&pRound, &st), TSDB_CODE_SUCCESS);
  EXPECT_EQ(pRound, nullptr);
  EXPECT_GT(st.numOfDropped, 0);
  EXPECT_EQ(st.numOfSubmitted, 0);

  closer.join();
  EXPECT_EQ(closeCode.load(), TSDB_CODE_SUCCESS);
  EXPECT_EQ(pContext, nullptr);
  EXPECT_EQ(sink.numOfRows(), 0);
}

// A pause stops collecting but drains what the task already holds, and the resume keeps writing to
// the identity the stream was created with.
TEST(StreamNotifyPersistTest, NotifyPersistPauseResumeOriginalTarget) {
  const char *name = "1.src.stream";
  FakeSink    sink;

  SStreamNotifyPersistContext *pContext = nullptr;
  SStreamNotifyPersistOpenParam param = makeParam(FakeSink::send, &sink, name);
  ASSERT_EQ(streamNotifyPersistOpen(&param, &pContext), TSDB_CODE_SUCCESS);
  sink.bind(pContext);

  const std::string event = eventWithText("sent-before-the-pause");
  SStreamNotifyPersistRound *pRound = nullptr;
  ASSERT_EQ(streamNotifyPersistBeginRound(pContext, &pRound), TSDB_CODE_SUCCESS);
  ASSERT_EQ(streamNotifyPersistAppend(pRound, event.data(), static_cast<int32_t>(event.size())), TSDB_CODE_SUCCESS);

  std::atomic<int32_t> closeCode{TSDB_CODE_FAILED};
  std::thread          closer([&] { closeCode.store(streamNotifyPersistClose(&pContext, false)); });

  bool refused = false;
  for (int32_t i = 0; i < 200 && !refused; ++i) {
    SStreamNotifyPersistRound *pProbe = nullptr;
    if (streamNotifyPersistBeginRound(pContext, &pProbe) == TSDB_CODE_SUCCESS) {
      SStreamNotifyPersistStats probeStats = {};
      ASSERT_EQ(streamNotifyPersistEndRound(&pProbe, &probeStats), TSDB_CODE_SUCCESS);
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
      continue;
    }
    refused = true;
  }
  ASSERT_TRUE(refused);

  // Nothing was dropped: a pause drains, so the buffered row still reaches the fixed target.
  SStreamNotifyPersistStats st = {};
  ASSERT_EQ(streamNotifyPersistEndRound(&pRound, &st), TSDB_CODE_SUCCESS);
  EXPECT_EQ(st.numOfDropped, 0);
  EXPECT_EQ(st.numOfSubmitted, 1);
  closer.join();
  EXPECT_EQ(closeCode.load(), TSDB_CODE_SUCCESS);
  EXPECT_EQ(pContext, nullptr);
  ASSERT_EQ(sink.numOfRows(), 1);

  // The resume reopens with the identity the task was created with and keeps writing there.
  SStreamNotifyPersistContext *pResumed = nullptr;
  ASSERT_EQ(streamNotifyPersistOpen(&param, &pResumed), TSDB_CODE_SUCCESS);
  sink.bind(pResumed);
  const std::string afterResume = eventWithText("sent-after-the-resume");
  SStreamNotifyPersistRound *pNext = nullptr;
  ASSERT_EQ(streamNotifyPersistBeginRound(pResumed, &pNext), TSDB_CODE_SUCCESS);
  ASSERT_EQ(streamNotifyPersistAppend(pNext, afterResume.data(), static_cast<int32_t>(afterResume.size())),
            TSDB_CODE_SUCCESS);
  SStreamNotifyPersistStats next = {};
  ASSERT_EQ(streamNotifyPersistEndRound(&pNext, &next), TSDB_CODE_SUCCESS);
  EXPECT_EQ(next.numOfSubmitted, 1);
  EXPECT_EQ(sink.numOfRows(), 2);
  EXPECT_EQ(streamNotifyPersistClose(&pResumed, false), TSDB_CODE_SUCCESS);
  EXPECT_EQ(pResumed, nullptr);
}

// A rolled back staging never reaches the target, and the same round keeps collecting afterwards: a
// rollback resumes the stream instead of wedging it.
TEST(StreamNotifyPersistTest, NotifyPersistDropRollbackResumes) {
  const char *name = "1.src.stream";
  FakeSink    sink;

  SStreamNotifyPersistContext *pContext = nullptr;
  SStreamNotifyPersistOpenParam param = makeParam(FakeSink::send, &sink, name);
  ASSERT_EQ(streamNotifyPersistOpen(&param, &pContext), TSDB_CODE_SUCCESS);
  sink.bind(pContext);

  const std::string neverStored = eventWithText("rolled-back-with-the-drop");
  const std::string afterRollback = eventWithText("collected-after-the-rollback");

  SStreamNotifyPersistRound *pRound = nullptr;
  ASSERT_EQ(streamNotifyPersistBeginRound(pContext, &pRound), TSDB_CODE_SUCCESS);
  ASSERT_EQ(streamNotifyPersistStage(pRound, neverStored.data(), static_cast<int32_t>(neverStored.size())),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(streamNotifyPersistRollbackStage(pRound), TSDB_CODE_SUCCESS);
  // A commit that follows a rollback must not resurrect what the rollback discarded.
  ASSERT_EQ(streamNotifyPersistCommitStage(pRound), TSDB_CODE_SUCCESS);
  EXPECT_EQ(sink.numOfRows(), 0);
  EXPECT_EQ(streamNotifyPersistReservedBytes(pContext), 0);

  // The rollback happened inside a transaction; the round itself is not rolled back.
  ASSERT_EQ(streamNotifyPersistAppend(pRound, afterRollback.data(), static_cast<int32_t>(afterRollback.size())),
            TSDB_CODE_SUCCESS);
  SStreamNotifyPersistStats st = {};
  ASSERT_EQ(streamNotifyPersistEndRound(&pRound, &st), TSDB_CODE_SUCCESS);
  EXPECT_EQ(st.numOfSubmitted, 1);
  EXPECT_EQ(st.numOfEvents, 1);
  ASSERT_EQ(sink.numOfRows(), 1);
  std::vector<SubmittedRow> rows = sink.rows();
  EXPECT_EQ(rows[0].json.find("collected-after-the-rollback") != std::string::npos, true);
  EXPECT_EQ(rows[0].json.find("rolled-back-with-the-drop") != std::string::npos, false);

  EXPECT_EQ(streamNotifyPersistClose(&pContext, false), TSDB_CODE_SUCCESS);
  EXPECT_EQ(pContext, nullptr);
}
