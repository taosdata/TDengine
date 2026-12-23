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

#include "gtest/gtest.h"

#include <cstring>
#include <initializer_list>
#include <string>
#include <vector>

#include "../../test/scopedTempDir.h"
#include "executorInt.h"
#include "operator.h"
#include "querytask.h"
#include "tdatablock.h"
#include "tglobal.h"
#include "ttime.h"

namespace {

class DistinctFilterTest : public testing::Test {
 protected:
  SExecTaskInfo             task{};
  char                      name[16] = "distinct";
  SDistinctFilterPhysiNode  plan{};
  SOperatorInfo*            op = nullptr;
  std::vector<SSDataBlock*> input;
  size_t                    pos = 0;
  int32_t                   threshold = tsPQSortMemThreshold;

  ScopedTestTempDir directory;
  char savedPath[PATH_MAX]{};

  void SetUp() override {
    tstrncpy(savedPath, tsTempDir, sizeof(savedPath));
    ASSERT_EQ(directory.code, 0);
    tstrncpy(tsTempDir, directory.path, PATH_MAX);
    task.id.str = name;
    plan.distinctColSlotId = 1;
    plan.colType = TSDB_DATA_TYPE_VARCHAR;
    plan.colBytes = 64;
    plan.interval = plan.sliding = 100;
    plan.intervalUnit = plan.slidingUnit = TIME_UNIT_MILLISECOND;
    plan.precision = TSDB_TIME_PRECISION_MILLI;
  }

  void TearDown() override {
    tsPQSortMemThreshold = threshold;
    destroyOperator(op);
    tstrncpy(tsTempDir, savedPath, PATH_MAX);
    for (auto* block : input) {
      blockDataDestroy(block);
    }
  }

  static SColumnInfoData* col(SSDataBlock* block, int32_t slot) {
    return static_cast<SColumnInfoData*>(taosArrayGet(block->pDataBlock, slot));
  }

  void add(uint64_t group, int64_t ts,
           std::initializer_list<const char*> values) {
    SSDataBlock* block = nullptr;
    ASSERT_EQ(0, createDataBlock(&block));
    input.push_back(block);
    auto stamp = createColumnInfoData(TSDB_DATA_TYPE_TIMESTAMP, sizeof(ts), 1);
    auto text = createColumnInfoData(plan.colType, plan.colBytes, 2);
    ASSERT_EQ(0, blockDataAppendColInfo(block, &stamp));
    ASSERT_EQ(0, blockDataAppendColInfo(block, &text));
    ASSERT_EQ(0, blockDataEnsureCapacity(block, (uint32_t)values.size()));
    block->info.id.groupId = group;
    block->info.dataLoad = true;
    int32_t row = 0;
    for (const auto* value : values) {
      const auto* data = reinterpret_cast<const char*>(&ts);
      ASSERT_EQ(0, colDataSetVal(col(block, 0), row, data, false));
      if (value) {
        char raw[64] = {};
        ASSERT_LE(strlen(value) + VARSTR_HEADER_SIZE, sizeof(raw));
        STR_TO_VARSTR(raw, value);
        ASSERT_EQ(0, colDataSetVal(col(block, 1), row, raw, false));
      } else {
        colDataSetNULL(col(block, 1), row);
      }
      ++ts;
      ++row;
    }
    block->info.rows = row;
  }

  void start() {
    auto* source = static_cast<SOperatorInfo*>(
        taosMemoryCalloc(1, sizeof(SOperatorInfo)));
    ASSERT_NE(nullptr, source);
    source->info = this;
    source->fpSet.getNextFn = [](SOperatorInfo* op, SSDataBlock** out) {
      auto* test = static_cast<DistinctFilterTest*>(op->info);
      *out = test->pos < test->input.size() ? test->input[test->pos++]
                                            : nullptr;
      return TSDB_CODE_SUCCESS;
    };
    int32_t code = createDistinctFilterOperatorInfo(source, &plan, &task, &op);
    if (code != 0) destroyOperator(source);
    ASSERT_EQ(0, code);
    op->resultInfo.capacity = 1;
  }

  void expect(uint64_t group, std::initializer_list<const char*> values) {
    ASSERT_NE(nullptr, op);
    SSDataBlock* block = nullptr;
    int32_t code = setjmp(task.env);
    ASSERT_EQ(0, code);
    ASSERT_EQ(0, op->fpSet.getNextFn(op, &block));
    if (values.size() == 0) {
      EXPECT_EQ(nullptr, block);
      return;
    }
    ASSERT_NE(nullptr, block);
    EXPECT_EQ(group, block->info.id.groupId);
    ASSERT_EQ(static_cast<int64_t>(values.size()), block->info.rows);
    auto* text = col(block, 1);
    int32_t row = 0;
    for (const auto* value : values) {
      ASSERT_EQ(value == nullptr, colDataIsNull_s(text, row));
      if (value) {
        auto* raw = colDataGetData(text, row);
        EXPECT_EQ(value, std::string(varDataVal(raw), varDataLen(raw)));
      }
      ++row;
    }
  }
};

TEST_F(DistinctFilterTest, GlobalHashAndReplayAgreeAcrossBlocks) {
  // Force the transition after the first block, then emit one row per call.
  tsPQSortMemThreshold = 0;
  const char* a = "123456789012";
  const char* b = "1234567890123";
  const char* c = "12345678901234";
  add(0, 0, {nullptr, "", a, b, c});
  add(0, 5, {a, nullptr, "long-value-b-000", b, "long-value-a-000"});
  add(0, 10, {c, "", "long-value-a-000", "long-value-b-000"});
  start();
  expect(0, {nullptr, "", a, b, c});
  expect(0, {"long-value-a-000"});
  expect(0, {"long-value-b-000"});
  expect(0, {});
}

TEST_F(DistinctFilterTest, GlobalZeroAndNullAreDistinct) {
  add(0, 0, {"zero", "null", "two"});
  colDataSetNULL(col(input.front(), 0), 1);
  plan.distinctColSlotId = 0;
  plan.colType = TSDB_DATA_TYPE_TIMESTAMP;
  plan.colBytes = sizeof(int64_t);
  start();
  expect(0, {"zero", "null", "two"});
  expect(0, {});
}

TEST_F(DistinctFilterTest, InterleavedGroupsKeepIndependentKeys) {
  plan.numGroupCols = 1;
  add(1, 0, {"wide-value-000000", nullptr});
  add(2, 2, {"wide-value-000000", nullptr});
  add(1, 4, {"wide-value-000000", nullptr, "wide-value-000001"});
  start();
  expect(1, {"wide-value-000000", nullptr});
  expect(2, {"wide-value-000000", nullptr});
  expect(1, {"wide-value-000001"});
  expect(0, {});
}

TEST_F(DistinctFilterTest, SortedIntervalResetsOnlyAtWindowBoundary) {
  plan.hasInterval = true;
  add(7, 100, {"wide-value-000000", "", "wide-value-000000"});
  add(9, 0, {"wide-value-000000", nullptr, "wide-value-000000"});
  start();
  expect(0, {"wide-value-000000"});
  expect(0, {nullptr});
  expect(0, {"wide-value-000000"});
  expect(0, {""});
  expect(0, {});
}

}  // namespace
