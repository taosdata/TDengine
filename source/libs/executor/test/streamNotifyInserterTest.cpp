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

// The notification inserter writes every persisted notification to one child table whose identity
// was fixed at deploy time. These tests pin the properties that make that safe: nothing is routed,
// created or cached, rows are never split or merged, and a retry repeats identical bytes.

#include <gtest/gtest.h>

#include <cstring>
#include <string>
#include <vector>

extern "C" {
#include "executor.h"
#include "os.h"
#include "taoserror.h"
}

extern "C" int64_t dataInserterTestSharedSchemaCount(void);

namespace {

struct SendCall {
  std::vector<SStreamNotifyRow> rows;
  int32_t                       dataLen = 0;
};

// Records what the inserter sent, and answers with a scripted result per attempt.
class FakeTarget {
 public:
  explicit FakeTarget(std::vector<int32_t> script) : script_(std::move(script)) {}

  static int32_t send(void *pParam, const SStreamNotifyUnit *pUnit, int8_t *pResult) {
    auto *self = static_cast<FakeTarget *>(pParam);
    SendCall call;
    for (int32_t i = 0; i < pUnit->numOfRows; ++i) call.rows.push_back(pUnit->pRows[i]);
    call.dataLen = pUnit->dataLen;
    self->calls.push_back(call);

    const int32_t attempt = static_cast<int32_t>(self->calls.size()) - 1;
    if (attempt < static_cast<int32_t>(self->script_.size())) {
      const int32_t scripted = self->script_[attempt];
      // Error codes are negative in this code base, result values are not.
      if (scripted < 0) return scripted;
      *pResult = static_cast<int8_t>(scripted);
      return TSDB_CODE_SUCCESS;
    }
    *pResult = STREAM_NOTIFY_SUBMIT_OK;
    return TSDB_CODE_SUCCESS;
  }

  std::vector<SendCall> calls;

 private:
  std::vector<int32_t> script_;
};

SStreamNotifyInsertConfig makeConfig(FStreamNotifyUnitSubmit fp, void *param) {
  SStreamNotifyInsertConfig cfg = {};
  tstrncpy(cfg.target.notifyDbFName, "1.notify", sizeof(cfg.target.notifyDbFName));
  cfg.target.notifyDbUid = 700;
  cfg.target.ctbUid = 0x00c0ffee1234ULL;
  tstrncpy(cfg.target.ctbName, "stream_notifications_1a2b3c", sizeof(cfg.target.ctbName));
  cfg.target.schemaVer = 9;
  cfg.target.vgId = 10;
  cfg.target.vgVersion = 3;
  cfg.streamId = 0x1a2b3c;
  cfg.taskId = 4242;
  tstrncpy(cfg.streamName, "1.src.stream", sizeof(cfg.streamName));
  cfg.submitFp = fp;
  cfg.submitParam = param;
  return cfg;
}

struct RowData {
  std::string bytes;
  std::string messageId;
};

std::vector<SStreamNotifyRow> makeRows(std::vector<RowData> &storage, int32_t rowsPerTs, int32_t len) {
  std::vector<SStreamNotifyRow> rows;
  for (int32_t i = 0; i < static_cast<int32_t>(storage.size()); ++i) {
    storage[i].bytes.assign(len, static_cast<char>('a' + (i % 26)));
    char messageId[STREAM_NOTIFY_MESSAGE_ID_LEN + 1] = {0};
    (void)snprintf(messageId, sizeof(messageId), "00000000-0000-4000-8000-%012d", i);
    storage[i].messageId = messageId;
    SStreamNotifyRow row = {};
    row.ts = 1700000000000LL + (i / rowsPerTs);
    (void)snprintf(row.messageId, sizeof(row.messageId), "%s", storage[i].messageId.c_str());
    row.len = len;
    row.data = storage[i].bytes.data();
    rows.push_back(row);
  }
  return rows;
}

}  // namespace

// The composite key keeps every row: two notifications in the same microsecond are different events
// with different message IDs, so neither may be dropped or merged.
TEST(StreamNotifyInserterTest, NotifyPersistCompositeKeyRows) {
  std::vector<RowData> storage(4);
  std::vector<SStreamNotifyRow> rows = makeRows(storage, 2, 16);
  FakeTarget target({STREAM_NOTIFY_SUBMIT_OK});

  SStreamNotifyInserter *pInserter = nullptr;
  SStreamNotifyInsertConfig cfg = makeConfig(FakeTarget::send, &target);
  ASSERT_EQ(createStreamNotifyInserter(&cfg, &pInserter), TSDB_CODE_SUCCESS);
  ASSERT_NE(pInserter, nullptr);

  SStreamNotifySubmitStat st = {};
  ASSERT_EQ(streamNotifyInserterSubmit(pInserter, rows.data(), static_cast<int32_t>(rows.size()), &st),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(target.calls.size(), 1u);
  ASSERT_EQ(target.calls[0].rows.size(), 4u);
  EXPECT_EQ(target.calls[0].rows[0].ts, target.calls[0].rows[1].ts);
  EXPECT_STRNE(target.calls[0].rows[0].messageId, target.calls[0].rows[1].messageId);
  for (int32_t i = 0; i < 4; ++i) {
    EXPECT_STREQ(target.calls[0].rows[i].messageId, rows[i].messageId);
    ASSERT_EQ(target.calls[0].rows[i].len, rows[i].len);
    EXPECT_EQ(0, memcmp(target.calls[0].rows[i].data, rows[i].data, rows[i].len));
  }
  EXPECT_EQ(st.numOfUnits, 1);
  EXPECT_EQ(st.numOfSucceeded, 4);
  EXPECT_EQ(st.numOfRetried, 0);

  destroyStreamNotifyInserter(pInserter);
}

TEST(StreamNotifyInserterTest, NotifyPersistSortsByCompositeKeyBeforeSubmit) {
  std::vector<RowData> storage(4);
  std::vector<SStreamNotifyRow> rows = makeRows(storage, 1, 16);
  rows[0].ts = 200;
  rows[1].ts = 100;
  rows[2].ts = 100;
  rows[3].ts = 300;
  (void)snprintf(rows[0].messageId, sizeof(rows[0].messageId), "dddddddd-dddd-4ddd-8ddd-dddddddddddd");
  (void)snprintf(rows[1].messageId, sizeof(rows[1].messageId), "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb");
  (void)snprintf(rows[2].messageId, sizeof(rows[2].messageId), "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa");
  (void)snprintf(rows[3].messageId, sizeof(rows[3].messageId), "cccccccc-cccc-4ccc-8ccc-cccccccccccc");
  FakeTarget target({STREAM_NOTIFY_SUBMIT_OK});

  SStreamNotifyInserter *pInserter = nullptr;
  SStreamNotifyInsertConfig cfg = makeConfig(FakeTarget::send, &target);
  ASSERT_EQ(createStreamNotifyInserter(&cfg, &pInserter), TSDB_CODE_SUCCESS);

  SStreamNotifySubmitStat st = {};
  ASSERT_EQ(streamNotifyInserterSubmit(pInserter, rows.data(), static_cast<int32_t>(rows.size()), &st),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(target.calls.size(), 1u);
  ASSERT_EQ(target.calls[0].rows.size(), 4u);
  EXPECT_EQ(target.calls[0].rows[0].ts, 100);
  EXPECT_STREQ(target.calls[0].rows[0].messageId, "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa");
  EXPECT_STREQ(target.calls[0].rows[1].messageId, "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb");
  EXPECT_EQ(target.calls[0].rows[2].ts, 200);
  EXPECT_EQ(target.calls[0].rows[3].ts, 300);

  destroyStreamNotifyInserter(pInserter);
}

TEST(StreamNotifyInserterTest, NotifyPersistCountsConflictingDuplicateRowsAsFailed) {
  std::vector<RowData> storage(2);
  std::vector<SStreamNotifyRow> rows = makeRows(storage, 1, 8);
  rows[1].ts = rows[0].ts;
  (void)snprintf(rows[1].messageId, sizeof(rows[1].messageId), "%s", rows[0].messageId);
  FakeTarget target({STREAM_NOTIFY_SUBMIT_OK});

  SStreamNotifyInserter *pInserter = nullptr;
  SStreamNotifyInsertConfig cfg = makeConfig(FakeTarget::send, &target);
  ASSERT_EQ(createStreamNotifyInserter(&cfg, &pInserter), TSDB_CODE_SUCCESS);

  SStreamNotifySubmitStat st = {};
  EXPECT_EQ(streamNotifyInserterSubmit(pInserter, rows.data(), static_cast<int32_t>(rows.size()), &st),
            TSDB_CODE_STREAM_INVALID_NOTIFY);
  EXPECT_EQ(target.calls.size(), 0u);
  EXPECT_EQ(st.numOfSucceeded, 0);
  EXPECT_EQ(st.numOfSkipped, 0);
  EXPECT_EQ(st.numOfFailed, 2);

  destroyStreamNotifyInserter(pInserter);
}

TEST(StreamNotifyInserterTest, NotifyPersistStatsCountRowsInASuccessfulUnit) {
  std::vector<RowData> storage(2);
  std::vector<SStreamNotifyRow> rows = makeRows(storage, 2, 16);
  FakeTarget target({STREAM_NOTIFY_SUBMIT_OK});

  SStreamNotifyInserter *pInserter = nullptr;
  SStreamNotifyInsertConfig cfg = makeConfig(FakeTarget::send, &target);
  ASSERT_EQ(createStreamNotifyInserter(&cfg, &pInserter), TSDB_CODE_SUCCESS);

  SStreamNotifySubmitStat st = {};
  ASSERT_EQ(streamNotifyInserterSubmit(pInserter, rows.data(), static_cast<int32_t>(rows.size()), &st),
            TSDB_CODE_SUCCESS);
  EXPECT_EQ(st.numOfUnits, 1);
  EXPECT_EQ(st.numOfSucceeded, 2);
  EXPECT_EQ(st.numOfFailed, 0);

  destroyStreamNotifyInserter(pInserter);
}

TEST(StreamNotifyInserterTest, NotifyPersistDoesNotRetryDeterministicErrors) {
  std::vector<RowData> storage(1);
  std::vector<SStreamNotifyRow> rows = makeRows(storage, 1, 8);
  FakeTarget target({TSDB_CODE_INVALID_PARA});

  SStreamNotifyInserter *pInserter = nullptr;
  SStreamNotifyInsertConfig cfg = makeConfig(FakeTarget::send, &target);
  ASSERT_EQ(createStreamNotifyInserter(&cfg, &pInserter), TSDB_CODE_SUCCESS);

  SStreamNotifySubmitStat st = {};
  EXPECT_EQ(streamNotifyInserterSubmit(pInserter, rows.data(), static_cast<int32_t>(rows.size()), &st),
            TSDB_CODE_INVALID_PARA);
  EXPECT_EQ(target.calls.size(), 1u);
  EXPECT_EQ(st.numOfRetried, 0);
  EXPECT_EQ(st.numOfFailed, 1);

  destroyStreamNotifyInserter(pInserter);
}

// The target cannot move and nothing else is consulted: the bytes leave for the fixed identity and
// no insert schema is shared or cached on the way.
TEST(StreamNotifyInserterTest, NotifyPersistNoGlobalCacheAccess) {
  std::vector<RowData> storage(2);
  std::vector<SStreamNotifyRow> rows = makeRows(storage, 2, 8);
  FakeTarget target({STREAM_NOTIFY_SUBMIT_OK});

  SStreamNotifyInserter *pInserter = nullptr;
  SStreamNotifyInsertConfig cfg = makeConfig(FakeTarget::send, &target);
  ASSERT_EQ(createStreamNotifyInserter(&cfg, &pInserter), TSDB_CODE_SUCCESS);

  const int64_t sharedBefore = dataInserterTestSharedSchemaCount();
  SStreamNotifySubmitStat st = {};
  ASSERT_EQ(streamNotifyInserterSubmit(pInserter, rows.data(), static_cast<int32_t>(rows.size()), &st),
            TSDB_CODE_SUCCESS);
  EXPECT_EQ(dataInserterTestSharedSchemaCount(), sharedBefore);

  // The deploy-time identity survives: the inserter reports it back unchanged, so a later deploy
  // can re-verify the target it writes to.
  SStreamNotifyTarget seen = {};
  int64_t streamId = 0, taskId = 0;
  char    streamName[TSDB_STREAM_FNAME_LEN] = {0};
  ASSERT_EQ(streamNotifyInserterIdentity(pInserter, &seen, &streamId, &taskId, streamName, sizeof(streamName)),
            TSDB_CODE_SUCCESS);
  EXPECT_EQ(seen.ctbUid, 0x00c0ffee1234ULL);
  EXPECT_EQ(seen.notifyDbUid, 700);
  EXPECT_STREQ(seen.ctbName, "stream_notifications_1a2b3c");
  EXPECT_EQ(seen.vgId, 10);
  EXPECT_EQ(seen.schemaVer, 9);
  EXPECT_EQ(streamId, 0x1a2b3c);
  EXPECT_EQ(taskId, 4242);
  EXPECT_STREQ(streamName, "1.src.stream");

  destroyStreamNotifyInserter(pInserter);
}

// Every path carries the task log context: a notification that fails is attributed to the stream and
// task that produced it, even after the caller's config is gone.
TEST(StreamNotifyInserterTest, NotifyPersistTriggerLogContext) {
  std::vector<RowData> storage(1);
  std::vector<SStreamNotifyRow> rows = makeRows(storage, 1, 4);
  FakeTarget target({STREAM_NOTIFY_SUBMIT_OK});

  SStreamNotifyInserter *pInserter = nullptr;
  SStreamNotifyInsertConfig cfg = makeConfig(FakeTarget::send, &target);
  ASSERT_EQ(createStreamNotifyInserter(&cfg, &pInserter), TSDB_CODE_SUCCESS);
  // The inserter owns its copy: scribbling over the caller's config cannot change what it reports.
  memset(&cfg, 0x5a, sizeof(cfg));

  SStreamNotifyTarget seen = {};
  int64_t streamId = 0, taskId = 0;
  char    streamName[TSDB_STREAM_FNAME_LEN] = {0};
  ASSERT_EQ(streamNotifyInserterIdentity(pInserter, &seen, &streamId, &taskId, streamName, sizeof(streamName)),
            TSDB_CODE_SUCCESS);
  EXPECT_EQ(streamId, 0x1a2b3c);
  EXPECT_EQ(taskId, 4242);
  EXPECT_STREQ(streamName, "1.src.stream");

  SStreamNotifySubmitStat st = {};
  ASSERT_EQ(streamNotifyInserterSubmit(pInserter, rows.data(), static_cast<int32_t>(rows.size()), &st),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(target.calls.size(), 1u);

  destroyStreamNotifyInserter(pInserter);
}

// A lost response is retried with the same bytes, exactly once more, and a success ends the unit.
TEST(StreamNotifyInserterTest, NotifyPersistResponseLostRetry) {
  std::vector<RowData> storage(2);
  std::vector<SStreamNotifyRow> rows = makeRows(storage, 1, 12);
  FakeTarget target({STREAM_NOTIFY_SUBMIT_UNACKED, STREAM_NOTIFY_SUBMIT_OK});

  SStreamNotifyInserter *pInserter = nullptr;
  SStreamNotifyInsertConfig cfg = makeConfig(FakeTarget::send, &target);
  ASSERT_EQ(createStreamNotifyInserter(&cfg, &pInserter), TSDB_CODE_SUCCESS);

  SStreamNotifySubmitStat st = {};
  ASSERT_EQ(streamNotifyInserterSubmit(pInserter, rows.data(), static_cast<int32_t>(rows.size()), &st),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(target.calls.size(), 2u);
  EXPECT_EQ(st.numOfRetried, 1);
  EXPECT_EQ(st.numOfSucceeded, 2);
  // Byte-for-byte identical, rows in the same order.
  ASSERT_EQ(target.calls[0].rows.size(), target.calls[1].rows.size());
  for (size_t i = 0; i < target.calls[0].rows.size(); ++i) {
    EXPECT_STREQ(target.calls[0].rows[i].messageId, target.calls[1].rows[i].messageId);
    EXPECT_EQ(0, memcmp(target.calls[0].rows[i].data, target.calls[1].rows[i].data, target.calls[0].rows[i].len));
  }
  // A unit that is acknowledged is never sent a third time.
  EXPECT_EQ(target.calls.size(), 2u);

  destroyStreamNotifyInserter(pInserter);
}

TEST(StreamNotifyInserterTest, NotifyPersistMovedVgroupRetry) {
  std::vector<RowData> storage(1);
  std::vector<SStreamNotifyRow> rows = makeRows(storage, 1, 12);
  FakeTarget target({TSDB_CODE_VND_INVALID_VGROUP_ID, STREAM_NOTIFY_SUBMIT_OK});

  SStreamNotifyInserter *pInserter = nullptr;
  SStreamNotifyInsertConfig cfg = makeConfig(FakeTarget::send, &target);
  ASSERT_EQ(createStreamNotifyInserter(&cfg, &pInserter), TSDB_CODE_SUCCESS);

  SStreamNotifySubmitStat st = {};
  EXPECT_EQ(streamNotifyInserterSubmit(pInserter, rows.data(), 1, &st), TSDB_CODE_SUCCESS);
  EXPECT_EQ(st.numOfRetried, 1);
  EXPECT_EQ(st.numOfSucceeded, 1);
  ASSERT_EQ(target.calls.size(), 2u);
  EXPECT_STREQ(target.calls[0].rows[0].messageId, target.calls[1].rows[0].messageId);

  destroyStreamNotifyInserter(pInserter);
}

TEST(StreamNotifyInserterTest, NotifyPersistRejectionAfterLostResponseStaysUnconfirmed) {
  std::vector<RowData> storage(1);
  std::vector<SStreamNotifyRow> rows = makeRows(storage, 1, 12);
  FakeTarget target({STREAM_NOTIFY_SUBMIT_UNACKED, TSDB_CODE_VND_INVALID_VGROUP_ID});

  SStreamNotifyInserter *pInserter = nullptr;
  SStreamNotifyInsertConfig cfg = makeConfig(FakeTarget::send, &target);
  ASSERT_EQ(createStreamNotifyInserter(&cfg, &pInserter), TSDB_CODE_SUCCESS);

  SStreamNotifySubmitStat st = {};
  EXPECT_EQ(streamNotifyInserterSubmit(pInserter, rows.data(), 1, &st), TSDB_CODE_VND_INVALID_VGROUP_ID);
  EXPECT_EQ(st.numOfRetried, 1);
  EXPECT_EQ(st.numOfFailed, 0);
  EXPECT_EQ(st.numOfUnconfirmed, 1);

  destroyStreamNotifyInserter(pInserter);
}

// One failing unit does not take the following ones with it, and a unit that already succeeded is
// never resent.
TEST(StreamNotifyInserterTest, NotifyPersistThreeUnitsPartialFailure) {
  std::vector<RowData> storage(3);
  std::vector<SStreamNotifyRow> rows = makeRows(storage, 1, 10);
  rows[0].logicalRows = 2;
  rows[1].logicalRows = 5;
  rows[2].logicalRows = 7;
  // Unit 1 ok, unit 2 fails both attempts, unit 3 ok.
  FakeTarget target({STREAM_NOTIFY_SUBMIT_OK, TSDB_CODE_RPC_NETWORK_UNAVAIL,
                     TSDB_CODE_RPC_NETWORK_UNAVAIL, STREAM_NOTIFY_SUBMIT_OK});

  SStreamNotifyInserter *pInserter = nullptr;
  SStreamNotifyInsertConfig cfg = makeConfig(FakeTarget::send, &target);
  cfg.maxUnitBytes = 10;  // one row per unit
  ASSERT_EQ(createStreamNotifyInserter(&cfg, &pInserter), TSDB_CODE_SUCCESS);

  SStreamNotifySubmitStat st = {};
  EXPECT_EQ(streamNotifyInserterSubmit(pInserter, rows.data(), static_cast<int32_t>(rows.size()), &st),
            TSDB_CODE_RPC_NETWORK_UNAVAIL);
  EXPECT_EQ(st.numOfUnits, 3);
  EXPECT_EQ(st.numOfSucceeded, 2);
  EXPECT_EQ(st.numOfConfirmedLogicalRows, 9u);
  EXPECT_EQ(st.numOfFailed, 1);
  ASSERT_EQ(target.calls.size(), 4u);
  EXPECT_STREQ(target.calls[0].rows[0].messageId, rows[0].messageId);
  EXPECT_STREQ(target.calls[1].rows[0].messageId, rows[1].messageId);
  EXPECT_STREQ(target.calls[2].rows[0].messageId, rows[1].messageId);
  EXPECT_STREQ(target.calls[3].rows[0].messageId, rows[2].messageId);

  destroyStreamNotifyInserter(pInserter);
}

// The retry budget is bounded per unit, so a permanently unacknowledged target cannot be retried
// forever.
TEST(StreamNotifyInserterTest, NotifyPersistRouteRetryBudget) {
  std::vector<RowData> storage(2);
  std::vector<SStreamNotifyRow> rows = makeRows(storage, 1, 8);
  FakeTarget target({STREAM_NOTIFY_SUBMIT_UNACKED, STREAM_NOTIFY_SUBMIT_UNACKED, STREAM_NOTIFY_SUBMIT_UNACKED,
                     STREAM_NOTIFY_SUBMIT_UNACKED});

  SStreamNotifyInserter *pInserter = nullptr;
  SStreamNotifyInsertConfig cfg = makeConfig(FakeTarget::send, &target);
  cfg.maxUnitBytes = 8;  // one row per unit
  ASSERT_EQ(createStreamNotifyInserter(&cfg, &pInserter), TSDB_CODE_SUCCESS);

  SStreamNotifySubmitStat st = {};
  EXPECT_EQ(streamNotifyInserterSubmit(pInserter, rows.data(), static_cast<int32_t>(rows.size()), &st),
            TSDB_CODE_TIMEOUT_ERROR);
  EXPECT_EQ(st.numOfRetried, 2);
  EXPECT_EQ(st.numOfFailed, 0);
  EXPECT_EQ(st.numOfUnconfirmed, 2);
  // Two attempts per unit, never a third.
  ASSERT_EQ(target.calls.size(), 4u);

  destroyStreamNotifyInserter(pInserter);
}

// A schema difference stops the round instead of turning into an implicit create: writing to a
// target whose schema moved is an error, not an invitation to make a new table.
TEST(StreamNotifyInserterTest, NotifyPersistSchemaMismatchStops) {
  std::vector<RowData> storage(3);
  std::vector<SStreamNotifyRow> rows = makeRows(storage, 1, 6);
  FakeTarget target({STREAM_NOTIFY_SUBMIT_OK, TSDB_CODE_TDB_INVALID_TABLE_SCHEMA_VER});

  SStreamNotifyInserter *pInserter = nullptr;
  SStreamNotifyInsertConfig cfg = makeConfig(FakeTarget::send, &target);
  cfg.maxUnitBytes = 6;
  ASSERT_EQ(createStreamNotifyInserter(&cfg, &pInserter), TSDB_CODE_SUCCESS);

  SStreamNotifySubmitStat st = {};
  EXPECT_EQ(streamNotifyInserterSubmit(pInserter, rows.data(), static_cast<int32_t>(rows.size()), &st),
            TSDB_CODE_TDB_INVALID_TABLE_SCHEMA_VER);
  EXPECT_TRUE(st.stoppedOnSchema);
  // The unit after the mismatch is never attempted.
  ASSERT_EQ(target.calls.size(), 2u);
  EXPECT_STREQ(target.calls[1].rows[0].messageId, rows[1].messageId);
  EXPECT_EQ(st.numOfFailed, 2);

  destroyStreamNotifyInserter(pInserter);
}

TEST(StreamNotifyInserterTest, NotifyPersistConfirmsRowsBeforeTheNextUnit) {
  std::vector<RowData> storage(3);
  std::vector<SStreamNotifyRow> rows = makeRows(storage, 1, 8);
  rows[0].logicalRows = 2;
  rows[1].logicalRows = 5;
  rows[2].logicalRows = 7;
  FakeTarget target({STREAM_NOTIFY_SUBMIT_OK, TSDB_CODE_STREAM_NOTIFY_DB_INVALID});
  struct Confirmed {
    FakeTarget* target;
    uint64_t rows;
  } confirmed = {&target, 0};
  SStreamNotifyInsertConfig cfg = makeConfig(FakeTarget::send, &target);
  cfg.maxUnitBytes = 8;
  cfg.confirmRowsParam = &confirmed;
  cfg.confirmRowsFp = +[](void* param, uint64_t rows) {
    auto* confirmed = static_cast<Confirmed*>(param);
    EXPECT_EQ(confirmed->target->calls.size(), 1u);
    confirmed->rows += rows;
  };
  SStreamNotifyInserter* pInserter = nullptr;
  ASSERT_EQ(createStreamNotifyInserter(&cfg, &pInserter), TSDB_CODE_SUCCESS);

  SStreamNotifySubmitStat stats = {};
  EXPECT_EQ(streamNotifyInserterSubmit(pInserter, rows.data(), rows.size(), &stats),
            TSDB_CODE_STREAM_NOTIFY_DB_INVALID);
  EXPECT_EQ(confirmed.rows, 2u);
  EXPECT_EQ(stats.numOfConfirmedLogicalRows, 2u);
  EXPECT_EQ(stats.numOfFailed, 2);
  EXPECT_EQ(target.calls.size(), 2u);
  destroyStreamNotifyInserter(pInserter);
}

TEST(StreamNotifyInserterTest, NotifyPersistUnitIncludesWireOverhead) {
  std::vector<RowData> storage(2);
  std::vector<SStreamNotifyRow> rows = makeRows(storage, 1, 32768);
  FakeTarget target({STREAM_NOTIFY_SUBMIT_OK, STREAM_NOTIFY_SUBMIT_OK});
  SStreamNotifyInserter *pInserter = nullptr;
  SStreamNotifyInsertConfig cfg = makeConfig(FakeTarget::send, &target);
  ASSERT_EQ(createStreamNotifyInserter(&cfg, &pInserter), TSDB_CODE_SUCCESS);
  SStreamNotifySubmitStat stat = {};
  EXPECT_EQ(streamNotifyInserterSubmit(pInserter, rows.data(), 2, &stat), TSDB_CODE_SUCCESS);
  EXPECT_EQ(2, stat.numOfUnits);
  EXPECT_EQ(2, stat.numOfSucceeded);
  destroyStreamNotifyInserter(pInserter);
}
