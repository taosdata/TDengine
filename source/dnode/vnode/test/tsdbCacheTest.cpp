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

 #ifdef LINUX
 #include <vnodeInt.h>
 
 #include <taoserror.h>
 #include <tglobal.h>
 #include <iostream>
 
 #include <tmsg.h>
 #include <random>
 #include <string>
 
 #pragma GCC diagnostic push
 #pragma GCC diagnostic ignored "-Wwrite-strings"
 #pragma GCC diagnostic ignored "-Wunused-function"
 #pragma GCC diagnostic ignored "-Wunused-variable"
 #pragma GCC diagnostic ignored "-Wsign-compare"
 
 // vnode meta layer expects this global in some builds; unit tests provide a stub.
 SDmNotifyHandle dmNotifyHdl = {};
 
 #include "tsdb.h"
 #include "tsdbUtil2.h"
 #endif


int main(int argc, char **argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}

#ifdef LINUX
// ===========================================================================
// Regression tests for tStatisBlockGet – oversized numOfPKs must not overflow
// the SRowKey::pks[TD_MAX_PK_COLS] array (tsdbUtil2.c fix).
// ===========================================================================
class TsdbStatisBlockGetSecurityTest : public ::testing::Test {
 protected:
  void SetUp() override {}
  void TearDown() override {}
};

// Test case: numOfPKs > TD_MAX_PK_COLS must be rejected with FILE_CORRUPTED.
// Prior to the fix, the loop bound was unchecked so values > 2 would write past
// the end of record->firstKey.pks[TD_MAX_PK_COLS] and
// record->lastKey.pks[TD_MAX_PK_COLS], corrupting adjacent stack/heap memory.
TEST_F(TsdbStatisBlockGetSecurityTest, oversizedNumOfPKsRejected) {
  STbStatisBlock block = {};
  ASSERT_EQ(tStatisBlockInit(&block), 0);

  // Populate the 5 required int64_t column buffers with one zero-valued entry
  // so the scalar reads (suid, uid, timestamps, count) succeed and execution
  // reaches the numOfPKs guard.
  ASSERT_EQ(tBufferPutI64(&block.suids, 0), 0);
  ASSERT_EQ(tBufferPutI64(&block.uids, 0), 0);
  ASSERT_EQ(tBufferPutI64(&block.firstKeyTimestamps, 0), 0);
  ASSERT_EQ(tBufferPutI64(&block.lastKeyTimestamps, 0), 0);
  ASSERT_EQ(tBufferPutI64(&block.counts, 0), 0);
  block.numOfRecords = 1;
  block.numOfPKs     = (int8_t)(TD_MAX_PK_COLS + 1);  // 3 > TD_MAX_PK_COLS=2

  STbStatisRecord record = {};
  int32_t code = tStatisBlockGet(&block, 0, &record);

  // The fix must intercept this and return FILE_CORRUPTED without touching the
  // out-of-bounds pks[] slots.
  EXPECT_EQ(code, TSDB_CODE_FILE_CORRUPTED);

  tStatisBlockDestroy(&block);
}

// Test case: numOfPKs == 0 must be accepted (no PK loop executed).
TEST_F(TsdbStatisBlockGetSecurityTest, zeroNumOfPKsAccepted) {
  STbStatisBlock block = {};
  ASSERT_EQ(tStatisBlockInit(&block), 0);

  ASSERT_EQ(tBufferPutI64(&block.suids, 0), 0);
  ASSERT_EQ(tBufferPutI64(&block.uids, 0), 0);
  ASSERT_EQ(tBufferPutI64(&block.firstKeyTimestamps, 0), 0);
  ASSERT_EQ(tBufferPutI64(&block.lastKeyTimestamps, 0), 0);
  ASSERT_EQ(tBufferPutI64(&block.counts, 0), 0);
  block.numOfRecords = 1;
  block.numOfPKs     = 0;

  STbStatisRecord record = {};
  int32_t code = tStatisBlockGet(&block, 0, &record);

  // numOfPKs=0 is valid; function must succeed (code 0).
  EXPECT_EQ(code, 0);

  tStatisBlockDestroy(&block);
}
#include "tsdbReadUtil.h"

// Cached value length is row-declared; it must fit the schema-sized destination.
TEST(TsdbCacheCopyBytes, RejectsOverflow) {
  int32_t copyBytes = -1;

  // varchar(8): bytes = 8 + VARSTR_HEADER_SIZE
  int32_t bytes = 8 + VARSTR_HEADER_SIZE;
  EXPECT_EQ(tsdbCacheCalcCopyBytes(TSDB_DATA_TYPE_VARCHAR, bytes, 8, &copyBytes), TSDB_CODE_SUCCESS);
  EXPECT_EQ(copyBytes, 8);
  EXPECT_EQ(tsdbCacheCalcCopyBytes(TSDB_DATA_TYPE_VARCHAR, bytes, 9, &copyBytes), TSDB_CODE_INVALID_PARA);
  EXPECT_EQ(tsdbCacheCalcCopyBytes(TSDB_DATA_TYPE_VARCHAR, bytes, -1, &copyBytes), TSDB_CODE_INVALID_PARA);
  EXPECT_EQ(tsdbCacheCalcCopyBytes(TSDB_DATA_TYPE_VARCHAR, 1, 0, &copyBytes), TSDB_CODE_INVALID_PARA);

  // blob copies at most the 8-byte sequence id, and never more than the cached nData
  EXPECT_EQ(tsdbCacheCalcCopyBytes(TSDB_DATA_TYPE_BLOB, (int32_t)BSE_SEQUECE_SIZE, 100, &copyBytes), TSDB_CODE_SUCCESS);
  EXPECT_EQ(copyBytes, (int32_t)BSE_SEQUECE_SIZE);
  EXPECT_EQ(tsdbCacheCalcCopyBytes(TSDB_DATA_TYPE_BLOB, (int32_t)BSE_SEQUECE_SIZE, 3, &copyBytes), TSDB_CODE_SUCCESS);
  EXPECT_EQ(copyBytes, 3);

  // fixed-size decimal
  EXPECT_EQ(tsdbCacheCalcCopyBytes(TSDB_DATA_TYPE_DECIMAL, 16, 16, &copyBytes), TSDB_CODE_SUCCESS);
  EXPECT_EQ(tsdbCacheCalcCopyBytes(TSDB_DATA_TYPE_DECIMAL, 16, 17, &copyBytes), TSDB_CODE_INVALID_PARA);

  EXPECT_EQ(tsdbCacheCalcCopyBytes(TSDB_DATA_TYPE_VARCHAR, bytes, 1, NULL), TSDB_CODE_INVALID_PARA);
  EXPECT_EQ(tsdbCacheCalcCopyBytes(TSDB_DATA_TYPE_MAX, bytes, 1, &copyBytes), TSDB_CODE_INVALID_PARA);
}
#endif  // LINUX

