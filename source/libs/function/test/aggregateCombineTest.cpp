/*
 * Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */

#include <gtest/gtest.h>
#include <cstring>
#include <vector>

#include "builtinsimpl.h"

namespace {

struct CellBuffer {
  explicit CellBuffer(size_t bufBytes)
      : storage(sizeof(SResultRowEntryInfo) + bufBytes, 0), ctx{} {
    info = reinterpret_cast<SResultRowEntryInfo*>(storage.data());
    ctx.resultInfo = info;
  }

  void* interBuf() { return GET_ROWCELL_INTERBUF(info); }

  std::vector<char>      storage;
  SResultRowEntryInfo*   info;
  SqlFunctionCtx         ctx;
};

}  // namespace

TEST(AggregateCombineTest, countCombinePreservesSourceZeroValidity) {
  CellBuffer dest(sizeof(int64_t));
  CellBuffer src(sizeof(int64_t));
  *static_cast<int64_t*>(dest.interBuf()) = 0;
  *static_cast<int64_t*>(src.interBuf()) = 0;
  dest.info->numOfRes = 0;
  src.info->numOfRes = 1;
  src.info->isNullRes = 0;

  ASSERT_EQ(combineFunction(&dest.ctx, &src.ctx), TSDB_CODE_SUCCESS);
  EXPECT_EQ(*static_cast<int64_t*>(dest.interBuf()), 0);
  EXPECT_EQ(dest.info->numOfRes, 1U);
  EXPECT_EQ(dest.info->isNullRes, 0U);
}

TEST(AggregateCombineTest, floatMinMaxCombineUsesFloatOrdering) {
  CellBuffer dest(sizeof(SMinmaxResInfo));
  CellBuffer src(sizeof(SMinmaxResInfo));
  auto* destBuf = static_cast<SMinmaxResInfo*>(dest.interBuf());
  auto* srcBuf = static_cast<SMinmaxResInfo*>(src.interBuf());
  dest.info->numOfRes = 1;
  src.info->numOfRes = 1;
  dest.info->isNullRes = 0;
  src.info->isNullRes = 0;
  destBuf->type = TSDB_DATA_TYPE_FLOAT;
  srcBuf->type = TSDB_DATA_TYPE_FLOAT;
  destBuf->assign = true;
  srcBuf->assign = true;
  float destValue = 1.0f;
  float srcValue = -2.0f;
  memcpy(&destBuf->v, &destValue, sizeof(destValue));
  memcpy(&srcBuf->v, &srcValue, sizeof(srcValue));

  ASSERT_EQ(minCombine(&dest.ctx, &src.ctx), TSDB_CODE_SUCCESS);
  float minResult = 0.0f;
  memcpy(&minResult, &destBuf->v, sizeof(minResult));
  EXPECT_FLOAT_EQ(minResult, -2.0f);

  destBuf->assign = true;
  destValue = 1.0f;
  memcpy(&destBuf->v, &destValue, sizeof(destValue));
  ASSERT_EQ(maxCombine(&dest.ctx, &src.ctx), TSDB_CODE_SUCCESS);
  float maxResult = 0.0f;
  memcpy(&maxResult, &destBuf->v, sizeof(maxResult));
  EXPECT_FLOAT_EQ(maxResult, 1.0f);
}

TEST(AggregateCombineTest, avgCombineKeepsSignedIntegerPrecisionBeforeOverflow) {
  CellBuffer dest(sizeof(SAvgRes));
  CellBuffer src(sizeof(SAvgRes));
  dest.ctx.inputType = TSDB_DATA_TYPE_BIGINT;
  src.ctx.inputType = TSDB_DATA_TYPE_BIGINT;
  dest.info->numOfRes = 1;
  src.info->numOfRes = 1;
  auto* destAvg = static_cast<SAvgRes*>(dest.interBuf());
  auto* srcAvg = static_cast<SAvgRes*>(src.interBuf());
  destAvg->type = TSDB_DATA_TYPE_BIGINT;
  destAvg->sum.type = TSDB_DATA_TYPE_BIGINT;
  destAvg->sum.isum = -9007199254740992LL;
  destAvg->count = 1;
  srcAvg->type = TSDB_DATA_TYPE_BIGINT;
  srcAvg->sum.type = TSDB_DATA_TYPE_BIGINT;
  srcAvg->sum.isum = 9007199254740993LL;
  srcAvg->count = 1;

  ASSERT_EQ(avgCombine(&dest.ctx, &src.ctx), TSDB_CODE_SUCCESS);
  EXPECT_FALSE(destAvg->sum.overflow);
  EXPECT_EQ(destAvg->sum.isum, 1LL);
  EXPECT_EQ(destAvg->count, 2LL);
}

TEST(AggregateCombineTest, avgCombineKeepsUnsignedIntegerPrecisionBeforeOverflow) {
  CellBuffer dest(sizeof(SAvgRes));
  CellBuffer src(sizeof(SAvgRes));
  dest.ctx.inputType = TSDB_DATA_TYPE_UBIGINT;
  src.ctx.inputType = TSDB_DATA_TYPE_UBIGINT;
  dest.info->numOfRes = 1;
  src.info->numOfRes = 1;
  auto* destAvg = static_cast<SAvgRes*>(dest.interBuf());
  auto* srcAvg = static_cast<SAvgRes*>(src.interBuf());
  destAvg->type = TSDB_DATA_TYPE_UBIGINT;
  destAvg->sum.type = TSDB_DATA_TYPE_UBIGINT;
  destAvg->sum.usum = 9007199254740992ULL;
  destAvg->count = 1;
  srcAvg->type = TSDB_DATA_TYPE_UBIGINT;
  srcAvg->sum.type = TSDB_DATA_TYPE_UBIGINT;
  srcAvg->sum.usum = 1ULL;
  srcAvg->count = 1;

  ASSERT_EQ(avgCombine(&dest.ctx, &src.ctx), TSDB_CODE_SUCCESS);
  EXPECT_FALSE(destAvg->sum.overflow);
  EXPECT_EQ(destAvg->sum.usum, 9007199254740993ULL);
  EXPECT_EQ(destAvg->count, 2LL);
}
