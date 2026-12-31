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

#include <algorithm>
#include <atomic>
#include <array>
#include <chrono>
#include <thread>
#include <condition_variable>
#include <cstring>
#include <functional>
#include <future>
#include <iostream>

#include <memory>
#include <mutex>
#include <vector>

#include "dataSink.h"
#include "nodes.h"
#include "osTimezone.h"
#include "stream.h"
#include "streamInt.h"
#include "streamReader.h"
#include "streamReaderExt.h"
#include "extConnector.h"
#include "extTypeMap.h"
#include "streamRunner.h"
#include "stub.h"
#include "tmsg.h"

#include "../../../common/test/readerFetchBenchmarkTest.h"

using reader_fetch_benchmark::ReaderFetchLayout;

extern "C" int32_t stExtReaderOpen(void *pSpec, const SStreamTask *pTask, SNode *pCalcTimeRange,
                                   const char *timezone, int8_t tsTzClass, void **ppInfo);
extern "C" void stExtReaderClose(void *pInfo);
extern "C" int32_t createDataBlockForTs(SSDataBlock **pBlockRet);

TEST(StreamReaderTest, TimestampTemplateClonesGrowWithoutAllocatingTemplate) {
  SSDataBlock *raw = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, createDataBlockForTs(&raw));
  std::unique_ptr<SSDataBlock, decltype(&blockDataDestroy)> tmpl(raw, blockDataDestroy);
  ASSERT_NE(nullptr, tmpl.get());
  EXPECT_EQ(0, tmpl->info.capacity);
  const size_t templateBytes = blockDataGetMemorySize(tmpl.get());

  SSDataBlock *oldRaw = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, createOneDataBlock(tmpl.get(), false, &oldRaw));
  std::unique_ptr<SSDataBlock, decltype(&blockDataDestroy)> oldTemplate(oldRaw, blockDataDestroy);
  ASSERT_EQ(TSDB_CODE_SUCCESS, blockDataEnsureCapacity(oldTemplate.get(), 4096));
  EXPECT_EQ(4096U * sizeof(int64_t) + 512U, blockDataGetMemorySize(oldTemplate.get()) - templateBytes);

  SSDataBlock *dstRaw = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, createOneDataBlock(tmpl.get(), false, &dstRaw));
  std::unique_ptr<SSDataBlock, decltype(&blockDataDestroy)> dst(dstRaw, blockDataDestroy);
  for (int32_t rows : {1, 4096, 4097}) {
    SSDataBlock *srcRaw = nullptr;
    ASSERT_EQ(TSDB_CODE_SUCCESS, createOneDataBlock(tmpl.get(), false, &srcRaw));
    std::unique_ptr<SSDataBlock, decltype(&blockDataDestroy)> src(srcRaw, blockDataDestroy);
    ASSERT_EQ(TSDB_CODE_SUCCESS, blockDataEnsureCapacity(src.get(), rows));
    auto *column = static_cast<SColumnInfoData *>(taosArrayGet(src->pDataBlock, 0));
    const int64_t start = dst->info.rows;
    for (int32_t row = 0; row < rows; ++row) {
      int64_t ts = start + row;
      ASSERT_EQ(TSDB_CODE_SUCCESS, colDataSetVal(column, row, reinterpret_cast<const char *>(&ts), false));
    }
    src->info.rows = rows;
    ASSERT_EQ(TSDB_CODE_SUCCESS, blockDataMerge(dst.get(), src.get()));
    EXPECT_EQ(start + rows, dst->info.rows);
    auto *result = static_cast<SColumnInfoData *>(taosArrayGet(dst->pDataBlock, 0));
    for (int64_t row = 0; row < dst->info.rows; ++row) {
      EXPECT_EQ(row, reinterpret_cast<const int64_t *>(result->pData)[row]);
    }
    EXPECT_EQ(0, tmpl->info.capacity);
    EXPECT_EQ(templateBytes, blockDataGetMemorySize(tmpl.get()));
  }
}

namespace {

std::string gInfluxPrecisionSql;
std::string gCapturedConnTimezone;
int32_t gInfluxQueryCalls = 0;

int32_t captureInfluxPrecisionQuery(SExtConnectorHandle *, const SFederatedScanPhysiNode *,
                                    const char *timezoneName, const char *sql,
                                    SExtQueryHandle **query, SExtConnectorError *) {
  ++gInfluxQueryCalls;
  gInfluxPrecisionSql = sql;
  gCapturedConnTimezone = (timezoneName != nullptr) ? timezoneName : "";
  *query = nullptr;
  return TSDB_CODE_SUCCESS;
}

int32_t finishInfluxPrecisionQuery(SExtQueryHandle *, const SExtColTypeMapping *, int32_t,
                                   SSDataBlock **block, SExtConnectorError *) {
  *block = nullptr;
  return TSDB_CODE_SUCCESS;
}

void closeInfluxPrecisionQuery(SExtQueryHandle *) {}

/* Restores the process-wide timezone whatever the assertion outcome: every test
 * in this binary shares the taosd global timezone, so a mid-test ASSERT failure
 * would otherwise leave the following cases running in the wrong timezone. */
class GlobalTimezoneGuard {
 public:
  explicit GlobalTimezoneGuard(const char *timezone) : code_(taosSetGlobalTimezone(timezone)) {}
  ~GlobalTimezoneGuard() {
    if (code_ == TSDB_CODE_SUCCESS) {
      (void)taosSetGlobalTimezone("UTC");
    }
  }
  int32_t code() const { return code_; }

 private:
  int32_t code_;
};

TEST(StreamReaderTest, InfluxCalcBoundsUseReaderPrecisionAndSaturate) {
  Stub stub;
  stub.set(extConnectorExecQuery, captureInfluxPrecisionQuery);
  stub.set(extConnectorFetchBlock, finishInfluxPrecisionQuery);
  stub.set(extConnectorCloseQuery, closeInfluxPrecisionQuery);
  SStreamTask task = {};
  SStreamExtReaderInfo reader = {};
  reader.pTask = &task;
  reader.spec.sourceType = EXT_SOURCE_INFLUXDB;
  tstrncpy(reader.spec.extTable, "metrics", sizeof(reader.spec.extTable));
  for (int8_t precision : {TSDB_TIME_PRECISION_MILLI, TSDB_TIME_PRECISION_MICRO, TSDB_TIME_PRECISION_NANO}) {
    reader.spec.precision = precision;
    int64_t factor = precision == TSDB_TIME_PRECISION_MILLI ? 1000000 :
                     precision == TSDB_TIME_PRECISION_MICRO ? 1000 : 1;
    SSDataBlock *block = nullptr;
    ASSERT_EQ(streamReaderExtFetchData(&reader, 1700000000, 1700000001, &block), TSDB_CODE_SUCCESS);
    EXPECT_NE(gInfluxPrecisionSql.find("to_timestamp_nanos(" + std::to_string(1700000000LL * factor) + ")"),
              std::string::npos);
    EXPECT_NE(gInfluxPrecisionSql.find("to_timestamp_nanos(" + std::to_string(1700000001LL * factor + factor - 1) + ")"),
              std::string::npos);
    ASSERT_EQ(streamReaderExtFetchData(&reader, INT64_MIN, INT64_MAX, &block), TSDB_CODE_SUCCESS);
    EXPECT_EQ(gInfluxPrecisionSql.find("to_timestamp_nanos"), std::string::npos);
    ASSERT_EQ(streamReaderExtFetchData(&reader, INT64_MIN + 1, INT64_MAX - 1, &block), TSDB_CODE_SUCCESS);
    EXPECT_NE(gInfluxPrecisionSql.find("to_timestamp_nanos(" +
                  std::to_string(factor == 1 ? INT64_MIN + 1 : INT64_MIN) + ")"), std::string::npos);
    EXPECT_NE(gInfluxPrecisionSql.find("to_timestamp_nanos(" +
                  std::to_string(factor == 1 ? INT64_MAX - 1 : INT64_MAX) + ")"), std::string::npos);
  }
}

/* Remote SQL bounds must be rendered with the same timezone the connector
 * uses to decode the source column: the stream client timezone for
 * timezone-naive columns (MySQL DATETIME, PG timestamp without time zone,
 * SQL Server datetime2), and an absolute UTC instant for timezone-aware ones
 * (MySQL TIMESTAMP, PG timestamptz).  Before this, bounds were always rendered
 * in the server timezone, so a stream whose timezone differs from the server
 * shifted every fetch and metadata range. */
TEST(StreamReaderTest, RelationalFetchBoundsFollowSourceColumnTimezone) {
  Stub stub;
  stub.set(extConnectorExecQuery, captureInfluxPrecisionQuery);
  stub.set(extConnectorFetchBlock, finishInfluxPrecisionQuery);
  stub.set(extConnectorCloseQuery, closeInfluxPrecisionQuery);

  SStreamTask task = {};
  SStreamExtReaderInfo reader = {};
  reader.pTask = &task;
  reader.spec.sourceType = EXT_SOURCE_MYSQL;
  reader.spec.precision = TSDB_TIME_PRECISION_MICRO;
  tstrncpy(reader.spec.extDb, "testdb", sizeof(reader.spec.extDb));
  tstrncpy(reader.spec.extTable, "metrics", sizeof(reader.spec.extTable));
  tstrncpy(reader.spec.tsColumn, "ts", sizeof(reader.spec.tsColumn));

  // 2026-10-21 04:00:00Z == 2026-10-21 12:00:00 in Asia/Shanghai.
  const int64_t skey = 1792555200000000LL;
  const int64_t ekey = skey + 1000000LL;
  SSDataBlock *block = nullptr;

  // Timezone-naive column: bounds follow the stream timezone, matching the
  // timezone the connector is told to use for decoding.
  tstrncpy(reader.timezone, "Asia/Shanghai", sizeof(reader.timezone));
  reader.tsTzClass = EXT_TIMESTAMP_TZ_CLASS_NAIVE;
  ASSERT_EQ(streamReaderExtFetchData(&reader, skey, ekey, &block), TSDB_CODE_SUCCESS);
  EXPECT_EQ(gCapturedConnTimezone, "Asia/Shanghai");
  EXPECT_NE(gInfluxPrecisionSql.find("'2026-10-21 12:00:00.000000'"), std::string::npos)
      << gInfluxPrecisionSql;

  // Timezone-aware column: MySQL interprets an offset-less literal in its own
  // session timezone, which the reader cannot observe, and an explicit
  // "+00:00" suffix is only understood from MySQL 8.0.19 on (5.7 treats it as
  // trailing garbage).  The bound is therefore an absolute instant rendered as
  // FROM_UNIXTIME(<epoch>), which every supported MySQL evaluates in its
  // session timezone, and it must not follow the stream timezone: the SQL is
  // identical for two different stream timezones.
  reader.tsTzClass = EXT_TIMESTAMP_TZ_CLASS_AWARE;
  ASSERT_EQ(streamReaderExtFetchData(&reader, skey, ekey, &block), TSDB_CODE_SUCCESS);
  EXPECT_NE(gInfluxPrecisionSql.find(">= FROM_UNIXTIME(1792555200.000000)"), std::string::npos)
      << gInfluxPrecisionSql;
  EXPECT_NE(gInfluxPrecisionSql.find("<= FROM_UNIXTIME(1792555201.000000)"), std::string::npos)
      << gInfluxPrecisionSql;
  EXPECT_EQ(gInfluxPrecisionSql.find("+00:00"), std::string::npos) << gInfluxPrecisionSql;
  const std::string awareShanghai = gInfluxPrecisionSql;
  tstrncpy(reader.timezone, "UTC", sizeof(reader.timezone));
  ASSERT_EQ(streamReaderExtFetchData(&reader, skey, ekey, &block), TSDB_CODE_SUCCESS);
  EXPECT_EQ(gInfluxPrecisionSql, awareShanghai);
}

TEST(StreamReaderTest, SqlServerAwareBoundsUseUtcAndNaiveBoundsUseClientTimezone) {
  Stub stub;
  stub.set(extConnectorExecQuery, captureInfluxPrecisionQuery);
  stub.set(extConnectorFetchBlock, finishInfluxPrecisionQuery);
  stub.set(extConnectorCloseQuery, closeInfluxPrecisionQuery);
  SStreamTask task = {};
  SStreamExtReaderInfo reader = {};
  reader.pTask = &task;
  reader.spec.sourceType = EXT_SOURCE_SQLSERVER;
  reader.spec.precision = TSDB_TIME_PRECISION_MICRO;
  tstrncpy(reader.spec.extDb, "testdb", sizeof(reader.spec.extDb));
  tstrncpy(reader.spec.extSchema, "dbo", sizeof(reader.spec.extSchema));
  tstrncpy(reader.spec.extTable, "metrics", sizeof(reader.spec.extTable));
  tstrncpy(reader.spec.tsColumn, "ts", sizeof(reader.spec.tsColumn));
  const int64_t skey = 1792555200000000LL;
  SSDataBlock *block = nullptr;
  for (const char *timezone : {"Asia/Shanghai", "America/New_York"}) {
    tstrncpy(reader.timezone, timezone, sizeof(reader.timezone));
    reader.tsTzClass = EXT_TIMESTAMP_TZ_CLASS_AWARE;
    ASSERT_EQ(streamReaderExtFetchData(&reader, skey, skey + 1000000, &block), TSDB_CODE_SUCCESS);
    EXPECT_NE(gInfluxPrecisionSql.find("'2026-10-21 04:00:00.000000'"), std::string::npos);
    EXPECT_NE(gInfluxPrecisionSql.find("'2026-10-21 04:00:01.000000'"), std::string::npos);
    // SQL Server reads an offset-less datetimeoffset literal as +00:00, so the
    // literal keeps the suffix-free form the end-to-end case validates.
    EXPECT_EQ(gInfluxPrecisionSql.find("+00:00"), std::string::npos) << gInfluxPrecisionSql;
    EXPECT_EQ(gCapturedConnTimezone, timezone);
  }
  tstrncpy(reader.timezone, "Asia/Shanghai", sizeof(reader.timezone));
  reader.tsTzClass = EXT_TIMESTAMP_TZ_CLASS_NAIVE;
  ASSERT_EQ(streamReaderExtFetchData(&reader, skey, skey + 1000000, &block), TSDB_CODE_SUCCESS);
  EXPECT_NE(gInfluxPrecisionSql.find("'2026-10-21 12:00:00.000000'"), std::string::npos);
}

/* Regression for a non-UTC taosd.  The reader used to render every remote SQL
 * bound with the server global timezone, so on an Asia/Shanghai server the
 * bounds above were emitted as 12:00:00 for the 04:00:00Z instant.  SQL Server
 * reads an offset-less literal as +00:00, which shifted the whole fetch range
 * by eight hours: rows just past the metadata watermark were filtered out and
 * the window fetch returned nothing.  A tz-aware time axis must therefore stay
 * on UTC whatever the server or stream timezone is, while a tz-naive one keeps
 * following the stream timezone. */
TEST(StreamReaderTest, SqlServerAwareBoundsIgnoreNonUtcServerTimezone) {
  Stub stub;
  stub.set(extConnectorExecQuery, captureInfluxPrecisionQuery);
  stub.set(extConnectorFetchBlock, finishInfluxPrecisionQuery);
  stub.set(extConnectorCloseQuery, closeInfluxPrecisionQuery);
  SStreamTask task = {};
  SStreamExtReaderInfo reader = {};
  reader.pTask = &task;
  reader.spec.sourceType = EXT_SOURCE_SQLSERVER;
  reader.spec.precision = TSDB_TIME_PRECISION_MICRO;
  tstrncpy(reader.spec.extDb, "testdb", sizeof(reader.spec.extDb));
  tstrncpy(reader.spec.extSchema, "dbo", sizeof(reader.spec.extSchema));
  tstrncpy(reader.spec.extTable, "metrics", sizeof(reader.spec.extTable));
  tstrncpy(reader.spec.tsColumn, "ts", sizeof(reader.spec.tsColumn));
  // 2026-10-21 04:00:00Z == 2026-10-21 12:00:00 in Asia/Shanghai.
  const int64_t skey = 1792555200000000LL;
  SSDataBlock *block = nullptr;

  GlobalTimezoneGuard tzGuard("Asia/Shanghai");
  ASSERT_EQ(tzGuard.code(), TSDB_CODE_SUCCESS);

  // tz-aware (datetimeoffset): bounds must stay in UTC even though the server
  // timezone now differs from the stream timezone.
  reader.tsTzClass = EXT_TIMESTAMP_TZ_CLASS_AWARE;
  tstrncpy(reader.timezone, "Asia/Shanghai", sizeof(reader.timezone));
  ASSERT_EQ(streamReaderExtFetchData(&reader, skey, skey + 1000000, &block), TSDB_CODE_SUCCESS);
  EXPECT_NE(gInfluxPrecisionSql.find("'2026-10-21 04:00:00.000000'"), std::string::npos)
      << gInfluxPrecisionSql;
  EXPECT_EQ(gInfluxPrecisionSql.find("'2026-10-21 12:00:00.000000'"), std::string::npos)
      << gInfluxPrecisionSql;

  // tz-naive (datetime2): the stream timezone decides, not the server one.
  reader.tsTzClass = EXT_TIMESTAMP_TZ_CLASS_NAIVE;
  tstrncpy(reader.timezone, "UTC", sizeof(reader.timezone));
  ASSERT_EQ(streamReaderExtFetchData(&reader, skey, skey + 1000000, &block), TSDB_CODE_SUCCESS);
  EXPECT_NE(gInfluxPrecisionSql.find("'2026-10-21 04:00:00.000000'"), std::string::npos)
      << gInfluxPrecisionSql;
  EXPECT_EQ(gInfluxPrecisionSql.find("'2026-10-21 12:00:00.000000'"), std::string::npos)
      << gInfluxPrecisionSql;
}

bool gInfluxTimestampBatchPending = false;
int32_t fetchInfluxTimestampBatch(SExtQueryHandle *, const SExtColTypeMapping *, int32_t,
                                 SSDataBlock **block, SExtConnectorError *) {
  *block = nullptr;
  if (!gInfluxTimestampBatchPending) return TSDB_CODE_SUCCESS;
  gInfluxTimestampBatchPending = false;
  int32_t code = createDataBlock(block);
  if (code != TSDB_CODE_SUCCESS) return code;
  SColumnInfoData column = createColumnInfoData(TSDB_DATA_TYPE_TIMESTAMP, sizeof(int64_t), 0);
  column.info.precision = TSDB_TIME_PRECISION_NANO;
  code = blockDataAppendColInfo(*block, &column);
  if (code != TSDB_CODE_SUCCESS) return code;
  code = blockDataEnsureCapacity(*block, 2);
  if (code != TSDB_CODE_SUCCESS) return code;
  auto *ts = static_cast<SColumnInfoData *>(taosArrayGet((*block)->pDataBlock, 0));
  int64_t values[] = {1700000000123456789LL, 1700000000456789123LL};
  for (int32_t row = 0; row < 2; ++row) {
    code = colDataSetVal(ts, row, reinterpret_cast<const char *>(&values[row]), false);
    if (code != TSDB_CODE_SUCCESS) return code;
  }
  (*block)->info.rows = 2;
  return TSDB_CODE_SUCCESS;
}

TEST(StreamReaderTest, InfluxMetaAndLastTimestampShareReaderPrecision) {
  Stub stub;
  stub.set(extConnectorExecQuery, captureInfluxPrecisionQuery);
  stub.set(extConnectorFetchBlock, fetchInfluxTimestampBatch);
  stub.set(extConnectorCloseQuery, closeInfluxPrecisionQuery);
  SStreamTask task = {};
  SStreamExtReaderInfo reader = {};
  reader.pTask = &task;
  reader.spec.sourceType = EXT_SOURCE_INFLUXDB;
  tstrncpy(reader.spec.extTable, "metrics", sizeof(reader.spec.extTable));
  reader.pUidIndex = tSimpleHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
  ASSERT_NE(reader.pUidIndex, nullptr);
  uint64_t uid = 42;
  SUidIndexEntry entry = {};
  entry.groupId = 7;
  ASSERT_EQ(tSimpleHashPut(reader.pUidIndex, &uid, sizeof(uid), &entry, sizeof(entry)), TSDB_CODE_SUCCESS);
  SSTriggerExtPullReq request = {};
  request.pUidMaxTs = tSimpleHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
  ASSERT_NE(request.pUidMaxTs, nullptr);
  for (int8_t precision : {TSDB_TIME_PRECISION_MILLI, TSDB_TIME_PRECISION_MICRO, TSDB_TIME_PRECISION_NANO}) {
    reader.spec.precision = precision;
    int64_t divisor = precision == TSDB_TIME_PRECISION_MILLI ? 1000000 :
                      precision == TSDB_TIME_PRECISION_MICRO ? 1000 : 1;
    int64_t watermark = 1700000000000000000LL / divisor;
    ASSERT_EQ(tSimpleHashPut(request.pUidMaxTs, &uid, sizeof(uid), &watermark, sizeof(watermark)),
              TSDB_CODE_SUCCESS);
    for (auto type : {STRIGGER_PULL_LAST_TS_EXT, STRIGGER_PULL_META_EXT}) {
      void *response = nullptr;
      gInfluxTimestampBatchPending = true;
      ASSERT_EQ(streamReaderExtHandlePull(&reader, type, &request, &response), TSDB_CODE_SUCCESS);
      auto *rsp = static_cast<SSTriggerExtPullRsp *>(response);
      ASSERT_NE(rsp, nullptr);
      if (type == STRIGGER_PULL_LAST_TS_EXT) {
        auto *last = static_cast<SExtLastTsInfo *>(taosArrayGet(rsp->pLastTsArr, 0));
        ASSERT_NE(last, nullptr);
        EXPECT_EQ(last->ts, 1700000000456789123LL / divisor);
      } else {
        ASSERT_NE(rsp->pMetaBlock, nullptr);
        auto *first = static_cast<SColumnInfoData *>(taosArrayGet(rsp->pMetaBlock->pDataBlock, 1));
        auto *last = static_cast<SColumnInfoData *>(taosArrayGet(rsp->pMetaBlock->pDataBlock, 2));
        EXPECT_EQ(*reinterpret_cast<int64_t *>(colDataGetData(first, 0)), 1700000000123456789LL / divisor);
        EXPECT_EQ(*reinterpret_cast<int64_t *>(colDataGetData(last, 0)), 1700000000456789123LL / divisor);
        EXPECT_NE(gInfluxPrecisionSql.find("to_timestamp_nanos(" + std::to_string(1700000000000000000LL + divisor - 1) + ")"), std::string::npos);
      }
      streamExtPullRspFree(rsp);
    }
    watermark = 1700000000456789123LL / divisor;
    ASSERT_EQ(tSimpleHashPut(request.pUidMaxTs, &uid, sizeof(uid), &watermark, sizeof(watermark)),
              TSDB_CODE_SUCCESS);
    void *response = nullptr;
    gInfluxTimestampBatchPending = false;
    ASSERT_EQ(streamReaderExtHandlePull(&reader, STRIGGER_PULL_META_EXT, &request, &response),
              TSDB_CODE_STREAM_NO_DATA);
    int64_t scannedThrough = watermark * divisor + divisor - 1;
    EXPECT_GE(scannedThrough, 1700000000456789123LL);
    EXPECT_NE(gInfluxPrecisionSql.find("> to_timestamp_nanos(" + std::to_string(scannedThrough) + ")"),
              std::string::npos);
    streamExtPullRspFree(static_cast<SSTriggerExtPullRsp *>(response));
  }
  tSimpleHashCleanup(request.pUidMaxTs);
  tSimpleHashCleanup(reader.pUidIndex);
}

TEST(StreamReaderTest, InfluxDataBoundsUseReaderPrecisionInSingleAndBatchFetch) {
  Stub stub;
  stub.set(extConnectorExecQuery, captureInfluxPrecisionQuery);
  stub.set(extConnectorFetchBlock, finishInfluxPrecisionQuery);
  stub.set(extConnectorCloseQuery, closeInfluxPrecisionQuery);
  SStreamTask task = {};
  SStreamExtReaderInfo reader = {};
  reader.pTask = &task;
  reader.spec.sourceType = EXT_SOURCE_INFLUXDB;
  tstrncpy(reader.spec.extTable, "metrics", sizeof(reader.spec.extTable));
  reader.pUidIndex = tSimpleHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
  ASSERT_NE(reader.pUidIndex, nullptr);
  uint64_t uid = 42;
  SUidIndexEntry entry = {};
  entry.groupId = 7;
  ASSERT_EQ(tSimpleHashPut(reader.pUidIndex, &uid, sizeof(uid), &entry, sizeof(entry)), TSDB_CODE_SUCCESS);
  SSTriggerExtPullReq request = {};
  request.pUidWindow = tSimpleHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
  ASSERT_NE(request.pUidWindow, nullptr);
  SExtColTypeMapping mapping = {};
  mapping.tdType.type = TSDB_DATA_TYPE_TIMESTAMP;
  mapping.tdType.bytes = sizeof(int64_t);
  mapping.tdType.precision = TSDB_TIME_PRECISION_NANO;
  tstrncpy(mapping.colName, "ts", sizeof(mapping.colName));
  reader.spec.pColMappings = &mapping;
  reader.spec.numColMappings = 1;
  reader.spec.triggerColumns = taosArrayInit(1, TSDB_COL_NAME_LEN);
  ASSERT_NE(reader.spec.triggerColumns, nullptr);
  char timestampColumn[TSDB_COL_NAME_LEN] = "ts";
  ASSERT_NE(taosArrayPush(reader.spec.triggerColumns, timestampColumn), nullptr);
  for (bool batched : {false, true}) {
    if (batched) {
      reader.pInfluxTagCols = taosArrayInit(1, TSDB_COL_NAME_LEN);
      ASSERT_NE(reader.pInfluxTagCols, nullptr);
      char tagColumn[TSDB_COL_NAME_LEN] = "host";
      ASSERT_NE(taosArrayPush(reader.pInfluxTagCols, tagColumn), nullptr);
    }
    for (int8_t precision : {TSDB_TIME_PRECISION_MILLI, TSDB_TIME_PRECISION_MICRO, TSDB_TIME_PRECISION_NANO}) {
      reader.spec.precision = precision;
      int64_t divisor = precision == TSDB_TIME_PRECISION_MILLI ? 1000000 :
                        precision == TSDB_TIME_PRECISION_MICRO ? 1000 : 1;
      SExtUidWindow window = {};
      window.skey = 1700000000123000000LL / divisor;
      window.ekey = 1700000000456000000LL / divisor;
      ASSERT_EQ(tSimpleHashPut(request.pUidWindow, &uid, sizeof(uid), &window, sizeof(window)),
                TSDB_CODE_SUCCESS);
      void *response = nullptr;
      ASSERT_EQ(streamReaderExtHandlePull(&reader, STRIGGER_PULL_DATA_EXT, &request, &response),
                TSDB_CODE_STREAM_NO_DATA);
      EXPECT_NE(gInfluxPrecisionSql.find("to_timestamp_nanos(1700000000123000000)"), std::string::npos);
      EXPECT_NE(gInfluxPrecisionSql.find("to_timestamp_nanos(" + std::to_string(1700000000456000000LL + divisor - 1) + ")"), std::string::npos);
      streamExtPullRspFree(static_cast<SSTriggerExtPullRsp *>(response));
    }
  }
  taosArrayDestroy(reader.pInfluxTagCols);
  taosArrayDestroy(reader.spec.triggerColumns);
  tSimpleHashCleanup(request.pUidWindow);
  tSimpleHashCleanup(reader.pUidIndex);
}

TEST(StreamReaderTest, InfluxBatcherSplitsWideUidQueriesBySqlCapacity) {
  Stub stub;
  stub.set(extConnectorExecQuery, captureInfluxPrecisionQuery);
  stub.set(extConnectorFetchBlock, finishInfluxPrecisionQuery);
  stub.set(extConnectorCloseQuery, closeInfluxPrecisionQuery);

  SStreamTask task = {};
  SStreamExtReaderInfo reader = {};
  reader.pTask = &task;
  reader.spec.sourceType = EXT_SOURCE_INFLUXDB;
  reader.spec.precision = TSDB_TIME_PRECISION_NANO;
  tstrncpy(reader.spec.extTable, "metrics", sizeof(reader.spec.extTable));
  tstrncpy(reader.spec.tsColumn, "ts", sizeof(reader.spec.tsColumn));
  reader.pUidIndex = tSimpleHashInit(64, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
  ASSERT_NE(reader.pUidIndex, nullptr);

  reader.spec.triggerColumns = taosArrayInit(51, TSDB_COL_NAME_LEN);
  ASSERT_NE(reader.spec.triggerColumns, nullptr);
  reader.spec.pColMappings =
      static_cast<SExtColTypeMapping *>(taosMemoryCalloc(51, sizeof(SExtColTypeMapping)));
  ASSERT_NE(reader.spec.pColMappings, nullptr);
  reader.spec.numColMappings = 51;
  for (int32_t i = 0; i < 51; ++i) {
    char column[TSDB_COL_NAME_LEN] = {0};
    if (i == 0) {
      tstrncpy(column, "ts", sizeof(column));
    } else {
      snprintf(column, sizeof(column), "m%02d", i - 1);
    }
    ASSERT_NE(taosArrayPush(reader.spec.triggerColumns, column), nullptr);
    tstrncpy(reader.spec.pColMappings[i].colName, column, sizeof(reader.spec.pColMappings[i].colName));
    reader.spec.pColMappings[i].tdType.type =
        i == 0 ? TSDB_DATA_TYPE_TIMESTAMP : TSDB_DATA_TYPE_DOUBLE;
    reader.spec.pColMappings[i].tdType.bytes =
        i == 0 ? sizeof(int64_t) : sizeof(double);
    if (i == 0) {
      reader.spec.pColMappings[i].tdType.precision = TSDB_TIME_PRECISION_NANO;
    }
  }

  reader.pInfluxTagCols = taosArrayInit(1, TSDB_COL_NAME_LEN);
  ASSERT_NE(reader.pInfluxTagCols, nullptr);
  char tagColumn[TSDB_COL_NAME_LEN] = "host";
  ASSERT_NE(taosArrayPush(reader.pInfluxTagCols, tagColumn), nullptr);

  SSTriggerExtPullReq request = {};
  request.pUidWindow = tSimpleHashInit(64, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
  ASSERT_NE(request.pUidWindow, nullptr);
  for (uint64_t uid = 1; uid <= 64; ++uid) {
    SUidIndexEntry entry = {};
    ASSERT_EQ(tSimpleHashPut(reader.pUidIndex, &uid, sizeof(uid), &entry, sizeof(entry)),
              TSDB_CODE_SUCCESS);
    SExtUidWindow window = {.skey = 1700000000000000000LL, .ekey = 1700000001000000000LL};
    ASSERT_EQ(tSimpleHashPut(request.pUidWindow, &uid, sizeof(uid), &window, sizeof(window)),
              TSDB_CODE_SUCCESS);
  }

  gInfluxQueryCalls = 0;
  void *response = nullptr;
  ASSERT_EQ(streamReaderExtHandlePull(&reader, STRIGGER_PULL_DATA_EXT, &request, &response),
            TSDB_CODE_STREAM_NO_DATA);
  EXPECT_GT(gInfluxQueryCalls, 1);
  EXPECT_LT(gInfluxPrecisionSql.size(), 16384U);
  streamExtPullRspFree(static_cast<SSTriggerExtPullRsp *>(response));

  taosArrayDestroy(reader.pInfluxTagCols);
  taosArrayDestroy(reader.spec.triggerColumns);
  taosMemoryFree(reader.spec.pColMappings);
  tSimpleHashCleanup(request.pUidWindow);
  tSimpleHashCleanup(reader.pUidIndex);
}

bool gInfluxManyRowsPending = false;

int32_t fetchInfluxManyRows(SExtQueryHandle *, const SExtColTypeMapping *, int32_t,
                            SSDataBlock **block, SExtConnectorError *) {
  *block = nullptr;
  if (!gInfluxManyRowsPending) return TSDB_CODE_SUCCESS;
  gInfluxManyRowsPending = false;
  int32_t code = createDataBlock(block);
  if (code != TSDB_CODE_SUCCESS) return code;
  SColumnInfoData time = createColumnInfoData(TSDB_DATA_TYPE_TIMESTAMP, sizeof(int64_t), 0);
  time.info.precision = TSDB_TIME_PRECISION_NANO;
  SColumnInfoData tag =
      createColumnInfoData(TSDB_DATA_TYPE_NCHAR, EXT_INFLUX_TAG_NCHAR_CHARS, 1);
  code = blockDataAppendColInfo(*block, &time);
  if (code == TSDB_CODE_SUCCESS) code = blockDataAppendColInfo(*block, &tag);
  if (code == TSDB_CODE_SUCCESS) code = blockDataEnsureCapacity(*block, 100);
  if (code != TSDB_CODE_SUCCESS) return code;
  auto *timeColumn = static_cast<SColumnInfoData *>(taosArrayGet((*block)->pDataBlock, 0));
  auto *tagColumn = static_cast<SColumnInfoData *>(taosArrayGet((*block)->pDataBlock, 1));
  for (int32_t row = 0; row < 100; ++row) {
    int64_t ts = 1700000000000000000LL + row;
    code = colDataSetVal(timeColumn, row, reinterpret_cast<const char *>(&ts), false);
    if (code != TSDB_CODE_SUCCESS) return code;
    char tagValue[EXT_INFLUX_TAG_NCHAR_CHARS] = {0};
    varDataSetLen(tagValue, TSDB_NCHAR_SIZE);
    *reinterpret_cast<unsigned char *>(varDataVal(tagValue)) = 'a';
    code = colDataSetVal(tagColumn, row, tagValue, false);
    if (code != TSDB_CODE_SUCCESS) return code;
  }
  (*block)->info.rows = 100;
  return TSDB_CODE_SUCCESS;
}

bool gInfluxSparseRowsPending = false;

int32_t fetchInfluxSparseRows(SExtQueryHandle *, const SExtColTypeMapping *, int32_t,
                              SSDataBlock **block, SExtConnectorError *) {
  *block = nullptr;
  if (!gInfluxSparseRowsPending) return TSDB_CODE_SUCCESS;
  gInfluxSparseRowsPending = false;
  int32_t code = createDataBlock(block);
  if (code != TSDB_CODE_SUCCESS) return code;
  SColumnInfoData time = createColumnInfoData(TSDB_DATA_TYPE_TIMESTAMP, sizeof(int64_t), 0);
  time.info.precision = TSDB_TIME_PRECISION_NANO;
  SColumnInfoData tag =
      createColumnInfoData(TSDB_DATA_TYPE_NCHAR, EXT_INFLUX_TAG_NCHAR_CHARS, 1);
  code = blockDataAppendColInfo(*block, &time);
  if (code == TSDB_CODE_SUCCESS) code = blockDataAppendColInfo(*block, &tag);
  if (code == TSDB_CODE_SUCCESS) code = blockDataEnsureCapacity(*block, 4);
  if (code != TSDB_CODE_SUCCESS) return code;
  auto *timeColumn = static_cast<SColumnInfoData *>(taosArrayGet((*block)->pDataBlock, 0));
  auto *tagColumn = static_cast<SColumnInfoData *>(taosArrayGet((*block)->pDataBlock, 1));
  for (int32_t row = 0; row < 4; ++row) {
    int64_t ts = 1700000000000000000LL + row;
    code = colDataSetVal(timeColumn, row, reinterpret_cast<const char *>(&ts), false);
    if (code != TSDB_CODE_SUCCESS) return code;
    char tagValue[EXT_INFLUX_TAG_NCHAR_CHARS] = {0};
    varDataSetLen(tagValue, TSDB_NCHAR_SIZE);
    *reinterpret_cast<unsigned char *>(varDataVal(tagValue)) =
        static_cast<unsigned char>('a' + row);
    code = colDataSetVal(tagColumn, row, tagValue, false);
    if (code != TSDB_CODE_SUCCESS) return code;
  }
  (*block)->info.rows = 4;
  return TSDB_CODE_SUCCESS;
}

TEST(StreamReaderTest, InfluxDemuxGrowsDestinationBlocksGeometrically) {
  Stub stub;
  stub.set(extConnectorExecQuery, captureInfluxPrecisionQuery);
  stub.set(extConnectorFetchBlock, fetchInfluxManyRows);
  stub.set(extConnectorCloseQuery, closeInfluxPrecisionQuery);

  SStreamTask task = {};
  SStreamExtReaderInfo reader = {};
  reader.pTask = &task;
  reader.spec.sourceType = EXT_SOURCE_INFLUXDB;
  reader.spec.precision = TSDB_TIME_PRECISION_NANO;
  tstrncpy(reader.spec.extTable, "metrics", sizeof(reader.spec.extTable));
  tstrncpy(reader.spec.tsColumn, "ts", sizeof(reader.spec.tsColumn));
  reader.pUidIndex = tSimpleHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
  reader.pTagsetIndex = tSimpleHashInit(1, MurmurHash3_32);
  ASSERT_NE(reader.pUidIndex, nullptr);
  ASSERT_NE(reader.pTagsetIndex, nullptr);

  SExtColTypeMapping mapping = {};
  mapping.tdType.type = TSDB_DATA_TYPE_TIMESTAMP;
  mapping.tdType.bytes = sizeof(int64_t);
  mapping.tdType.precision = TSDB_TIME_PRECISION_NANO;
  tstrncpy(mapping.colName, "ts", sizeof(mapping.colName));
  reader.spec.pColMappings = &mapping;
  reader.spec.numColMappings = 1;
  reader.spec.triggerColumns = taosArrayInit(1, TSDB_COL_NAME_LEN);
  ASSERT_NE(reader.spec.triggerColumns, nullptr);
  char timestampColumn[TSDB_COL_NAME_LEN] = "ts";
  ASSERT_NE(taosArrayPush(reader.spec.triggerColumns, timestampColumn), nullptr);
  reader.pInfluxTagCols = taosArrayInit(1, TSDB_COL_NAME_LEN);
  ASSERT_NE(reader.pInfluxTagCols, nullptr);
  char tagColumn[TSDB_COL_NAME_LEN] = "host";
  ASSERT_NE(taosArrayPush(reader.pInfluxTagCols, tagColumn), nullptr);

  uint64_t uid = 42;
  SUidIndexEntry entry = {};
  ASSERT_EQ(tSimpleHashPut(reader.pUidIndex, &uid, sizeof(uid), &entry, sizeof(entry)),
            TSDB_CODE_SUCCESS);
  const char *tagKey = "host=a";
  ASSERT_EQ(tSimpleHashPut(reader.pTagsetIndex, tagKey, strlen(tagKey) + 1,
                           &uid, sizeof(uid)),
            TSDB_CODE_SUCCESS);
  SSTriggerExtPullReq request = {};
  request.pUidWindow = tSimpleHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
  ASSERT_NE(request.pUidWindow, nullptr);
  SExtUidWindow window = {.skey = 1700000000000000000LL, .ekey = 1700000001000000000LL};
  ASSERT_EQ(tSimpleHashPut(request.pUidWindow, &uid, sizeof(uid), &window, sizeof(window)),
            TSDB_CODE_SUCCESS);

  gInfluxManyRowsPending = true;
  void *response = nullptr;
  ASSERT_EQ(streamReaderExtHandlePull(&reader, STRIGGER_PULL_DATA_EXT, &request, &response),
            TSDB_CODE_SUCCESS);
  auto *rsp = static_cast<SSTriggerExtPullRsp *>(response);
  ASSERT_NE(rsp, nullptr);
  ASSERT_NE(rsp->pDataBlock, nullptr);
  EXPECT_EQ(rsp->pDataBlock->info.rows, 100);
  EXPECT_GT(rsp->pDataBlock->info.capacity, 100U);
  streamExtPullRspFree(rsp);

  taosArrayDestroy(reader.pInfluxTagCols);
  taosArrayDestroy(reader.spec.triggerColumns);
  tSimpleHashCleanup(request.pUidWindow);
  tSimpleHashCleanup(reader.pTagsetIndex);
  tSimpleHashCleanup(reader.pUidIndex);
}

TEST(StreamReaderTest, InfluxDemuxKeepsSparsePerUidCapacityBounded) {
  Stub stub;
  stub.set(extConnectorExecQuery, captureInfluxPrecisionQuery);
  stub.set(extConnectorFetchBlock, fetchInfluxSparseRows);
  stub.set(extConnectorCloseQuery, closeInfluxPrecisionQuery);

  SStreamTask task = {};
  SStreamExtReaderInfo reader = {};
  reader.pTask = &task;
  reader.spec.sourceType = EXT_SOURCE_INFLUXDB;
  reader.spec.precision = TSDB_TIME_PRECISION_NANO;
  tstrncpy(reader.spec.extTable, "metrics", sizeof(reader.spec.extTable));
  tstrncpy(reader.spec.tsColumn, "ts", sizeof(reader.spec.tsColumn));
  reader.pUidIndex = tSimpleHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
  reader.pTagsetIndex = tSimpleHashInit(4, MurmurHash3_32);
  ASSERT_NE(reader.pUidIndex, nullptr);
  ASSERT_NE(reader.pTagsetIndex, nullptr);

  SExtColTypeMapping mapping = {};
  mapping.tdType.type = TSDB_DATA_TYPE_TIMESTAMP;
  mapping.tdType.bytes = sizeof(int64_t);
  mapping.tdType.precision = TSDB_TIME_PRECISION_NANO;
  tstrncpy(mapping.colName, "ts", sizeof(mapping.colName));
  reader.spec.pColMappings = &mapping;
  reader.spec.numColMappings = 1;
  reader.spec.triggerColumns = taosArrayInit(1, TSDB_COL_NAME_LEN);
  ASSERT_NE(reader.spec.triggerColumns, nullptr);
  char timestampColumn[TSDB_COL_NAME_LEN] = "ts";
  ASSERT_NE(taosArrayPush(reader.spec.triggerColumns, timestampColumn), nullptr);
  reader.pInfluxTagCols = taosArrayInit(1, TSDB_COL_NAME_LEN);
  ASSERT_NE(reader.pInfluxTagCols, nullptr);
  char tagColumn[TSDB_COL_NAME_LEN] = "host";
  ASSERT_NE(taosArrayPush(reader.pInfluxTagCols, tagColumn), nullptr);

  SSTriggerExtPullReq request = {};
  request.pUidWindow = tSimpleHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
  ASSERT_NE(request.pUidWindow, nullptr);
  for (uint64_t uid = 1; uid <= 4; ++uid) {
    SUidIndexEntry entry = {};
    ASSERT_EQ(tSimpleHashPut(reader.pUidIndex, &uid, sizeof(uid), &entry, sizeof(entry)),
              TSDB_CODE_SUCCESS);
    SExtUidWindow window = {.skey = 1700000000000000000LL, .ekey = 1700000001000000000LL};
    ASSERT_EQ(tSimpleHashPut(request.pUidWindow, &uid, sizeof(uid), &window, sizeof(window)),
              TSDB_CODE_SUCCESS);
    char tagKey[16] = {0};
    snprintf(tagKey, sizeof(tagKey), "host=%c", static_cast<int>('a' + uid - 1));
    ASSERT_EQ(tSimpleHashPut(reader.pTagsetIndex, tagKey, strlen(tagKey) + 1,
                             &uid, sizeof(uid)),
              TSDB_CODE_SUCCESS);
  }

  gInfluxSparseRowsPending = true;
  void *response = nullptr;
  ASSERT_EQ(streamReaderExtHandlePull(&reader, STRIGGER_PULL_DATA_EXT, &request, &response),
            TSDB_CODE_SUCCESS);
  auto *rsp = static_cast<SSTriggerExtPullRsp *>(response);
  ASSERT_NE(rsp, nullptr);
  ASSERT_NE(rsp->pDataBlock, nullptr);
  EXPECT_EQ(rsp->pDataBlock->info.rows, 4);
  EXPECT_EQ(rsp->pDataBlock->info.capacity, 4U);
  streamExtPullRspFree(rsp);

  taosArrayDestroy(reader.pInfluxTagCols);
  taosArrayDestroy(reader.spec.triggerColumns);
  tSimpleHashCleanup(request.pUidWindow);
  tSimpleHashCleanup(reader.pTagsetIndex);
  tSimpleHashCleanup(reader.pUidIndex);
}

TEST(StreamReaderTest, InfluxCalcBoundsCoverTruncatedNegativeAndZeroTicks) {
  Stub stub;
  stub.set(extConnectorExecQuery, captureInfluxPrecisionQuery);
  stub.set(extConnectorFetchBlock, finishInfluxPrecisionQuery);
  stub.set(extConnectorCloseQuery, closeInfluxPrecisionQuery);
  SStreamTask task = {};
  SStreamExtReaderInfo reader = {};
  reader.pTask = &task;
  reader.spec.sourceType = EXT_SOURCE_INFLUXDB;
  tstrncpy(reader.spec.extTable, "metrics", sizeof(reader.spec.extTable));
  for (int8_t precision : {TSDB_TIME_PRECISION_MILLI, TSDB_TIME_PRECISION_MICRO, TSDB_TIME_PRECISION_NANO}) {
    reader.spec.precision = precision;
    int64_t factor = precision == TSDB_TIME_PRECISION_MILLI ? 1000000 :
                     precision == TSDB_TIME_PRECISION_MICRO ? 1000 : 1;
    for (int64_t tick : {-2LL, -1LL, 0LL, 1LL}) {
      SSDataBlock *block = nullptr;
      ASSERT_EQ(streamReaderExtFetchData(&reader, tick, tick, &block), TSDB_CODE_SUCCESS);
      int64_t first = tick * factor - (tick <= 0 ? factor - 1 : 0);
      int64_t last = tick * factor + (tick >= 0 ? factor - 1 : 0);
      EXPECT_NE(gInfluxPrecisionSql.find(">= to_timestamp_nanos(" + std::to_string(first) + ")"),
                std::string::npos);
      EXPECT_NE(gInfluxPrecisionSql.find("<= to_timestamp_nanos(" + std::to_string(last) + ")"),
                std::string::npos);
      EXPECT_EQ(first / factor, tick);
      EXPECT_EQ(last / factor, tick);
      EXPECT_GT((last + 1) / factor, tick);
    }
  }
}

SNode *gExternalReaderPlan = nullptr;
int32_t gExternalReaderOpenCalls = 0;

int32_t cloneExternalReaderPlan(const char *, SNode **ppNode) {
  return nodesCloneNode(gExternalReaderPlan, ppNode);
}

int32_t stopExternalReaderOpen(void *, const SStreamTask *, SNode *range, const char *, int8_t,
                               void **) {
  ++gExternalReaderOpenCalls;
  nodesDestroyNode(range);
  return TSDB_CODE_OPS_NOT_SUPPORT;
}

void buildExternalReaderPlan(SNode **ppNode, bool matchingRoot) {
  ASSERT_EQ(nodesMakeNode(QUERY_NODE_PHYSICAL_PLAN_FEDERATED_SCAN, ppNode), TSDB_CODE_SUCCESS);
  auto *scan = reinterpret_cast<SFederatedScanPhysiNode *>(*ppNode);
  ASSERT_EQ(nodesMakeNode(QUERY_NODE_LOGIC_PLAN_SCAN, &scan->pRemotePlan), TSDB_CODE_SUCCESS);
  auto *remote = reinterpret_cast<SLogicNode *>(scan->pRemotePlan);
  SNode *hint = nullptr;
  ASSERT_EQ(nodesMakeNode(QUERY_NODE_HINT, &hint), TSDB_CODE_SUCCESS);
  ASSERT_EQ(nodesListMakeAppend(&remote->pHint, hint), TSDB_CODE_SUCCESS);
  ASSERT_EQ(nodesMakeNode(QUERY_NODE_EXTERNAL_TABLE, &scan->pExtTable), TSDB_CODE_SUCCESS);
  auto *table = reinterpret_cast<SExtTableNode *>(scan->pExtTable);
  tstrncpy(table->sourceName, matchingRoot ? "remote" : "other", sizeof(table->sourceName));
  tstrncpy(table->table.dbName, "metrics", sizeof(table->table.dbName));

  if (!matchingRoot) {
    SNode *child = nullptr;
    ASSERT_EQ(nodesMakeNode(QUERY_NODE_PHYSICAL_PLAN_FEDERATED_SCAN, &child), TSDB_CODE_SUCCESS);
    ASSERT_EQ(nodesListMakeAppend(&scan->node.pChildren, child), TSDB_CODE_SUCCESS);
    scan = reinterpret_cast<SFederatedScanPhysiNode *>(child);
    ASSERT_EQ(nodesMakeNode(QUERY_NODE_EXTERNAL_TABLE, &scan->pExtTable), TSDB_CODE_SUCCESS);
    table = reinterpret_cast<SExtTableNode *>(scan->pExtTable);
    tstrncpy(table->sourceName, "remote", sizeof(table->sourceName));
    tstrncpy(table->table.dbName, "metrics", sizeof(table->table.dbName));
  }

  SNode *column = nullptr;
  ASSERT_EQ(nodesMakeNode(QUERY_NODE_COLUMN, &column), TSDB_CODE_SUCCESS);
  auto *columnInfo = reinterpret_cast<SColumnNode *>(column);
  tstrncpy(columnInfo->colName, "cpu", sizeof(columnInfo->colName));
  columnInfo->node.resType.type = TSDB_DATA_TYPE_DOUBLE;
  columnInfo->node.resType.bytes = sizeof(double);
  ASSERT_EQ(nodesListMakeAppend(&scan->pScanCols, column), TSDB_CODE_SUCCESS);
}

TEST(StreamReaderTest, ExternalDeployDoesNotTraverseRemoteLogicalHintsAsPhysicalNodes) {
  for (bool matchingRoot : {true, false}) {
    buildExternalReaderPlan(&gExternalReaderPlan, matchingRoot);
    ASSERT_NE(gExternalReaderPlan, nullptr);
    std::unique_ptr<SNode, decltype(&nodesDestroyNode)> plan(gExternalReaderPlan, nodesDestroyNode);
    SStreamReaderTask task = {};
    SStreamExtTriggerSpec spec = {};
    tstrncpy(spec.sourceName, "remote", sizeof(spec.sourceName));
    SStreamReaderDeployMsg message = {};
    message.pExtSpec = &spec;
    message.msg.calc.execReplica = 1;
    message.msg.calc.calcScanPlan = const_cast<char *>("external-reader-plan");
    gExternalReaderOpenCalls = 0;
    Stub stub;
    stub.set(nodesStringToNode, cloneExternalReaderPlan);
    stub.set(stExtReaderOpen, stopExternalReaderOpen);

    EXPECT_EQ(stReaderTaskDeploy(&task, &message), TSDB_CODE_OPS_NOT_SUPPORT);
    EXPECT_EQ(gExternalReaderOpenCalls, 1);
    EXPECT_STREQ(spec.extDb, "metrics");
    EXPECT_EQ(spec.numCalcMappings, 1);
    if (taosArrayGetSize(spec.calcColumns) == 1) {
      EXPECT_STREQ(static_cast<const char *>(taosArrayGet(spec.calcColumns, 0)), "cpu");
    } else {
      ADD_FAILURE() << "Missing external calculation column";
    }
    stub.reset(stExtReaderOpen);
    stub.reset(nodesStringToNode);
    streamTaskStatsHandleLifecycle(&task.pStats, STREAM_TASK_STATS_OWNER_DESTROYED);
    taosArrayDestroy(spec.calcColumns);
    taosMemoryFree(spec.pCalcMappings);
    gExternalReaderPlan = nullptr;
  }
}

SNode *gExternalTriggerFallbackPlan = nullptr;
SNode *gExternalMismatchedCalcPlan = nullptr;

int32_t cloneExternalReaderPlanByText(const char *plan, SNode **ppNode) {
  if (strcmp(plan, "trigger-plan") == 0) {
    return nodesCloneNode(gExternalTriggerFallbackPlan, ppNode);
  }
  if (strcmp(plan, "mismatched-calc-plan") == 0) {
    return nodesCloneNode(gExternalMismatchedCalcPlan, ppNode);
  }
  return TSDB_CODE_INVALID_PARA;
}

void buildFederatedReaderPlan(SNode **ppNode, const char *sourceName, const char *colName) {
  ASSERT_EQ(nodesMakeNode(QUERY_NODE_PHYSICAL_PLAN_FEDERATED_SCAN, ppNode), TSDB_CODE_SUCCESS);
  auto *scan = reinterpret_cast<SFederatedScanPhysiNode *>(*ppNode);
  ASSERT_EQ(nodesMakeNode(QUERY_NODE_EXTERNAL_TABLE, &scan->pExtTable), TSDB_CODE_SUCCESS);
  auto *table = reinterpret_cast<SExtTableNode *>(scan->pExtTable);
  tstrncpy(table->sourceName, sourceName, sizeof(table->sourceName));
  tstrncpy(table->table.dbName, "metrics", sizeof(table->table.dbName));

  SNode *column = nullptr;
  ASSERT_EQ(nodesMakeNode(QUERY_NODE_COLUMN, &column), TSDB_CODE_SUCCESS);
  auto *columnInfo = reinterpret_cast<SColumnNode *>(column);
  tstrncpy(columnInfo->colName, colName, sizeof(columnInfo->colName));
  columnInfo->node.resType.type = TSDB_DATA_TYPE_TIMESTAMP;
  columnInfo->node.resType.bytes = sizeof(int64_t);
  ASSERT_EQ(nodesListMakeAppend(&scan->pScanCols, column), TSDB_CODE_SUCCESS);
}

int32_t openExternalTriggerReaderForProjectionTest(void *, const SStreamTask *, SNode *range,
                                                   const char *, int8_t, void **ppInfo) {
  ++gExternalReaderOpenCalls;
  nodesDestroyNode(range);
  *ppInfo = new int(1);
  return TSDB_CODE_SUCCESS;
}

void closeExternalTriggerReaderForProjectionTest(void *info) {
  delete static_cast<int *>(info);
}

void finishExternalTriggerReaderProjectionUndeploy(void *) {}

TEST(StreamReaderTest, ExternalTriggerFallsBackWhenCalcCachePlanDoesNotMatchSource) {
  buildFederatedReaderPlan(&gExternalTriggerFallbackPlan, "remote", "ts");
  buildFederatedReaderPlan(&gExternalMismatchedCalcPlan, "other", "other_ts");
  ASSERT_NE(gExternalTriggerFallbackPlan, nullptr);
  ASSERT_NE(gExternalMismatchedCalcPlan, nullptr);
  std::unique_ptr<SNode, decltype(&nodesDestroyNode)> triggerPlan(
      gExternalTriggerFallbackPlan, nodesDestroyNode);
  std::unique_ptr<SNode, decltype(&nodesDestroyNode)> calcPlan(
      gExternalMismatchedCalcPlan, nodesDestroyNode);

  SStreamReaderTask task = {};
  SStreamExtTriggerSpec spec = {};
  tstrncpy(spec.sourceName, "remote", sizeof(spec.sourceName));
  SStreamReaderDeployMsg message = {};
  message.pExtSpec = &spec;
  message.triggerReader = 1;
  message.msg.trigger.triggerScanPlan = const_cast<char *>("trigger-plan");
  message.msg.trigger.calcCacheScanPlan = const_cast<char *>("mismatched-calc-plan");

  gExternalReaderOpenCalls = 0;
  Stub stub;
  stub.set(nodesStringToNode, cloneExternalReaderPlanByText);
  stub.set(stExtReaderOpen, openExternalTriggerReaderForProjectionTest);
  stub.set(stExtReaderClose, closeExternalTriggerReaderForProjectionTest);

  EXPECT_EQ(stReaderTaskDeploy(&task, &message), TSDB_CODE_SUCCESS);
  EXPECT_EQ(gExternalReaderOpenCalls, 1);
  EXPECT_EQ(spec.numCalcMappings, 1);
  ASSERT_NE(spec.calcColumns, nullptr);
  ASSERT_EQ(taosArrayGetSize(spec.calcColumns), 1U);
  EXPECT_STREQ(static_cast<const char *>(taosArrayGet(spec.calcColumns, 0)), "ts");

  SStreamReaderTask *readerTask = &task;
  task.task.undeployCb = finishExternalTriggerReaderProjectionUndeploy;
  EXPECT_EQ(stReaderTaskUndeploy(&readerTask, true), TSDB_CODE_SUCCESS);
  stub.reset(stExtReaderClose);
  stub.reset(stExtReaderOpen);
  stub.reset(nodesStringToNode);
  streamTaskStatsHandleLifecycle(&task.pStats, STREAM_TASK_STATS_OWNER_DESTROYED);
  taosArrayDestroy(spec.calcColumns);
  taosMemoryFree(spec.pCalcMappings);
  gExternalTriggerFallbackPlan = nullptr;
  gExternalMismatchedCalcPlan = nullptr;
}

struct ExternalCalcReaderStub {
  SNode *range;
  std::string timezone;
  int8_t tsTzClass;
};

int32_t gExternalReaderCloseCalls = 0;
int32_t gExternalReaderFailAt = 0;

int32_t openExternalCalcReaderStub(void *, const SStreamTask *, SNode *range, const char *timezone, int8_t tsTzClass,
                                   void **info) {
  ++gExternalReaderOpenCalls;
  *info = nullptr;
  if (gExternalReaderOpenCalls == gExternalReaderFailAt) {
    nodesDestroyNode(range);
    return TSDB_CODE_EXT_RESOURCE_EXHAUSTED;
  }
  *info = new ExternalCalcReaderStub{range, timezone, tsTzClass};
  return TSDB_CODE_SUCCESS;
}

void closeExternalCalcReaderStub(void *info) {
  if (info == nullptr) return;
  auto *reader = static_cast<ExternalCalcReaderStub *>(info);
  nodesDestroyNode(reader->range);
  delete reader;
  ++gExternalReaderCloseCalls;
}

void finishExternalReaderUndeploy(void *) {}

class ExternalCalcReaderDeployTest : public ::testing::Test {
 protected:
  void SetUp() override {
    buildExternalReaderPlan(&gExternalReaderPlan, true);
    ASSERT_NE(gExternalReaderPlan, nullptr);
    auto *scan = reinterpret_cast<SFederatedScanPhysiNode *>(gExternalReaderPlan);
    ASSERT_EQ(nodesMakeNode(QUERY_NODE_TIME_RANGE, &scan->pTimeRange), TSDB_CODE_SUCCESS);
    tstrncpy(spec.sourceName, "remote", sizeof(spec.sourceName));
    message.pExtSpec = &spec;
    message.msg.calc.calcScanPlan = const_cast<char *>("external-reader-plan");
    message.msg.calc.execReplica = 3;
    gExternalReaderOpenCalls = 0;
    gExternalReaderCloseCalls = 0;
    gExternalReaderFailAt = 0;
    stub.set(nodesStringToNode, cloneExternalReaderPlan);
    stub.set(stExtReaderOpen, openExternalCalcReaderStub);
    stub.set(stExtReaderClose, closeExternalCalcReaderStub);
  }

  void TearDown() override {
    if (task.info != nullptr) undeploy();
    streamTaskStatsHandleLifecycle(&task.pStats, STREAM_TASK_STATS_OWNER_DESTROYED);
    taosArrayDestroy(spec.calcColumns);
    taosMemoryFree(spec.pCalcMappings);
    nodesDestroyNode(gExternalReaderPlan);
    gExternalReaderPlan = nullptr;
  }

  void undeploy() {
    SStreamReaderTask *readerTask = &task;
    task.task.undeployCb = finishExternalReaderUndeploy;
    EXPECT_EQ(stReaderTaskUndeploy(&readerTask, true), TSDB_CODE_SUCCESS);
  }

  SStreamReaderTask task = {};
  SStreamExtTriggerSpec spec = {};
  SStreamReaderDeployMsg message = {};
  Stub stub;
};

TEST_F(ExternalCalcReaderDeployTest, PreservesCaseSensitiveTimestampColumnIdentity) {
  auto *scan = reinterpret_cast<SFederatedScanPhysiNode *>(gExternalReaderPlan);
  scan->sourceType = EXT_SOURCE_POSTGRESQL;
  tstrncpy(scan->timezone, "Asia/Shanghai", sizeof(scan->timezone));
  tstrncpy(spec.tsColumn, "ts", sizeof(spec.tsColumn));
  scan->pTimestampTypeHints = static_cast<SExtTimestampTypeHint *>(
      taosMemoryCalloc(2, sizeof(SExtTimestampTypeHint)));
  ASSERT_NE(scan->pTimestampTypeHints, nullptr);
  scan->numTimestampTypeHints = 2;
  tstrncpy(scan->pTimestampTypeHints[0].colName, "Ts", TSDB_COL_NAME_LEN);
  scan->pTimestampTypeHints[0].tzClass = EXT_TIMESTAMP_TZ_CLASS_AWARE;
  tstrncpy(scan->pTimestampTypeHints[1].colName, "ts", TSDB_COL_NAME_LEN);
  scan->pTimestampTypeHints[1].tzClass = EXT_TIMESTAMP_TZ_CLASS_NAIVE;
  ASSERT_EQ(stReaderTaskDeploy(&task, &message), TSDB_CODE_SUCCESS);
  auto *readers = static_cast<SArray *>(task.info);
  for (int32_t i = 0; i < message.msg.calc.execReplica; ++i) {
    auto *reader = static_cast<ExternalCalcReaderStub *>(taosArrayGetP(readers, i));
    EXPECT_EQ(reader->timezone, "Asia/Shanghai");
    EXPECT_EQ(reader->tsTzClass, EXT_TIMESTAMP_TZ_CLASS_NAIVE);
  }
}

/* Oracle folds an unquoted reference to upper case, so one table can hold both
 * TS and a quoted "ts".  The hints keep the catalog order, so a folding-first
 * lookup took the class of TS (stored first) and rendered the naive primary
 * column's fetch bounds in the aware column's UTC basis - the META/DATA windows
 * then disagreed with the column the reader actually decodes.  The exact spelling
 * has to win, as it does in DDL validation and in the prefilter. */
TEST_F(ExternalCalcReaderDeployTest, ResolvesCaseSiblingTimestampHintByExactSpelling) {
  auto *scan = reinterpret_cast<SFederatedScanPhysiNode *>(gExternalReaderPlan);
  scan->sourceType = EXT_SOURCE_ORACLE;
  tstrncpy(scan->timezone, "Asia/Shanghai", sizeof(scan->timezone));
  tstrncpy(spec.tsColumn, "ts", sizeof(spec.tsColumn));
  scan->pTimestampTypeHints = static_cast<SExtTimestampTypeHint *>(
      taosMemoryCalloc(2, sizeof(SExtTimestampTypeHint)));
  ASSERT_NE(scan->pTimestampTypeHints, nullptr);
  scan->numTimestampTypeHints = 2;
  tstrncpy(scan->pTimestampTypeHints[0].colName, "TS", TSDB_COL_NAME_LEN);
  scan->pTimestampTypeHints[0].tzClass = EXT_TIMESTAMP_TZ_CLASS_AWARE;
  tstrncpy(scan->pTimestampTypeHints[1].colName, "ts", TSDB_COL_NAME_LEN);
  scan->pTimestampTypeHints[1].tzClass = EXT_TIMESTAMP_TZ_CLASS_NAIVE;
  ASSERT_EQ(stReaderTaskDeploy(&task, &message), TSDB_CODE_SUCCESS);
  auto *readers = static_cast<SArray *>(task.info);
  for (int32_t i = 0; i < message.msg.calc.execReplica; ++i) {
    auto *reader = static_cast<ExternalCalcReaderStub *>(taosArrayGetP(readers, i));
    EXPECT_EQ(reader->tsTzClass, EXT_TIMESTAMP_TZ_CLASS_NAIVE);
  }
}

/* The CALC reader overrides its table identity with the name carried in the
 * deploy message.  MySQL reports the raw INFORMATION_SCHEMA name there, which may
 * legitimately contain literal double quotes - a table named "metrics" is
 * created with backticks around the whole name - and every source now keeps the
 * spelling verbatim: stripping those quotes would silently address another
 * table (or fail with "not found"), because the reader re-quotes whatever the
 * spec holds. */
TEST_F(ExternalCalcReaderDeployTest, KeepsMysqlCalcTableSpellingVerbatim) {
  spec.sourceType = EXT_SOURCE_MYSQL;
  tstrncpy(message.msg.calc.extTable, "\"metrics\"", sizeof(message.msg.calc.extTable));
  ASSERT_EQ(stReaderTaskDeploy(&task, &message), TSDB_CODE_SUCCESS);
  EXPECT_STREQ(spec.extTable, "\"metrics\"");
}

/* The deploy message carries the exact remote spelling resolved by the parser;
 * Oracle is no longer special-cased and a literal double quote that is part of
 * the name must survive verbatim - the renderer doubles it when it quotes the
 * identifier. */
TEST_F(ExternalCalcReaderDeployTest, KeepsOracleCalcTableSpellingVerbatim) {
  spec.sourceType = EXT_SOURCE_ORACLE;
  tstrncpy(message.msg.calc.extTable, "a\"b", sizeof(message.msg.calc.extTable));
  ASSERT_EQ(stReaderTaskDeploy(&task, &message), TSDB_CODE_SUCCESS);
  EXPECT_STREQ(spec.extTable, "a\"b");
}

/* The calc column mappings must keep the SOURCE transport precision carried by
 * the plan, which is independent of the output precision the stream normalizes
 * to.  Dropping it made the Oracle connector decode a TIMESTAMP(7..9) column at
 * microseconds; normalizing that to nanoseconds afterwards only pads zeros, so
 * the projected timestamp is wrong and rows inside one microsecond collide. */
TEST_F(ExternalCalcReaderDeployTest, CarriesPlanSourceTimestampPrecisionIntoCalcMappings) {
  auto *scan = reinterpret_cast<SFederatedScanPhysiNode *>(gExternalReaderPlan);
  nodesDestroyList(scan->pScanCols);
  scan->pScanCols = nullptr;

  SNode *column = nullptr;
  ASSERT_EQ(nodesMakeNode(QUERY_NODE_COLUMN, &column), TSDB_CODE_SUCCESS);
  auto *col = reinterpret_cast<SColumnNode *>(column);
  tstrncpy(col->colName, "ts", sizeof(col->colName));
  col->node.resType.type = TSDB_DATA_TYPE_TIMESTAMP;
  col->node.resType.bytes = sizeof(int64_t);
  col->node.resType.precision = TSDB_TIME_PRECISION_NANO;
  ASSERT_EQ(nodesListMakeAppend(&scan->pScanCols, column), TSDB_CODE_SUCCESS);

  scan->pColTypeMappings =
      static_cast<SExtColTypeMapping *>(taosMemoryCalloc(1, sizeof(SExtColTypeMapping)));
  ASSERT_NE(scan->pColTypeMappings, nullptr);
  scan->numColTypeMappings = 1;
  scan->pColTypeMappings[0].tdType.type = TSDB_DATA_TYPE_TIMESTAMP;
  scan->pColTypeMappings[0].tdType.bytes = sizeof(int64_t);
  scan->pColTypeMappings[0].tdType.precision = TSDB_TIME_PRECISION_NANO;
  // The scanned table holds a TIMESTAMP(9) column while the trigger table (and
  // therefore the spec) works at microseconds, so only the plan knows the
  // source precision.
  scan->pColTypeMappings[0].tsPrecision = TSDB_TIME_PRECISION_NANO;
  tstrncpy(scan->pColTypeMappings[0].colName, "ts", sizeof(scan->pColTypeMappings[0].colName));
  spec.precision = TSDB_TIME_PRECISION_MICRO;
  tstrncpy(spec.tsColumn, "ts", sizeof(spec.tsColumn));

  ASSERT_EQ(stReaderTaskDeploy(&task, &message), TSDB_CODE_SUCCESS);
  ASSERT_EQ(spec.numCalcMappings, 1);
  EXPECT_EQ(static_cast<int>(spec.pCalcMappings[0].tsPrecision),
            static_cast<int>(TSDB_TIME_PRECISION_NANO));
  EXPECT_EQ(static_cast<int>(spec.pCalcMappings[0].tdType.precision),
            static_cast<int>(TSDB_TIME_PRECISION_MICRO));
}

TEST_F(ExternalCalcReaderDeployTest, CreatesIndependentReplicasAndClosesAll) {
  ASSERT_EQ(stReaderTaskDeploy(&task, &message), TSDB_CODE_SUCCESS);
  ASSERT_EQ(gExternalReaderOpenCalls, 3);
  auto *readers = static_cast<SArray *>(task.info);
  ASSERT_EQ(taosArrayGetSize(readers), 3);
  auto *first = static_cast<ExternalCalcReaderStub *>(taosArrayGetP(readers, 0));
  auto *second = static_cast<ExternalCalcReaderStub *>(taosArrayGetP(readers, 1));
  ASSERT_NE(first, second);
  ASSERT_NE(first->range, nullptr);
  ASSERT_NE(second->range, nullptr);
  ASSERT_NE(first->range, second->range);
  reinterpret_cast<STimeRangeNode *>(first->range)->needCalc = true;
  EXPECT_FALSE(reinterpret_cast<STimeRangeNode *>(second->range)->needCalc);
  undeploy();
  EXPECT_EQ(task.info, nullptr);
  EXPECT_EQ(gExternalReaderCloseCalls, 3);
}

TEST_F(ExternalCalcReaderDeployTest, RollsBackPreviouslyOpenedReplicas) {
  gExternalReaderFailAt = 3;
  EXPECT_EQ(stReaderTaskDeploy(&task, &message), TSDB_CODE_EXT_RESOURCE_EXHAUSTED);
  EXPECT_EQ(gExternalReaderOpenCalls, 3);
  EXPECT_EQ(gExternalReaderCloseCalls, 2);
  EXPECT_EQ(task.info, nullptr);
}

TEST_F(ExternalCalcReaderDeployTest, RejectsZeroReplicaCount) {
  message.msg.calc.execReplica = 0;
  EXPECT_EQ(stReaderTaskDeploy(&task, &message), TSDB_CODE_INVALID_PARA);
  EXPECT_EQ(gExternalReaderOpenCalls, 0);
  EXPECT_EQ(task.info, nullptr);
}

TEST_F(ExternalCalcReaderDeployTest, OpensReplicasWithoutTimeRange) {
  auto *scan = reinterpret_cast<SFederatedScanPhysiNode *>(gExternalReaderPlan);
  nodesDestroyNode(scan->pTimeRange);
  scan->pTimeRange = nullptr;
  ASSERT_EQ(stReaderTaskDeploy(&task, &message), TSDB_CODE_SUCCESS);
  ASSERT_EQ(gExternalReaderOpenCalls, 3);
  auto *readers = static_cast<SArray *>(task.info);
  for (int32_t execId = 0; execId < message.msg.calc.execReplica; ++execId) {
    auto *reader = static_cast<ExternalCalcReaderStub *>(taosArrayGetP(readers, execId));
    EXPECT_EQ(reader->range, nullptr);
  }
}

TEST_F(ExternalCalcReaderDeployTest, FirstOpenFailureLeavesNoInstances) {
  gExternalReaderFailAt = 1;
  EXPECT_EQ(stReaderTaskDeploy(&task, &message), TSDB_CODE_EXT_RESOURCE_EXHAUSTED);
  EXPECT_EQ(gExternalReaderOpenCalls, 1);
  EXPECT_EQ(gExternalReaderCloseCalls, 0);
  EXPECT_EQ(task.info, nullptr);
}

/* A stream whose trigger table is a virtual table backed by an external source
 * is deployed as an original-table reader from a plain table scan: its plan has
 * no federated-scan node, so the federated-scan lookup finds neither the client
 * timezone nor the ts-column timezone class.  The reader then fell back to the
 * server global timezone and EXT_TIMESTAMP_TZ_CLASS_UNKNOWN, which rendered
 * SQL Server datetimeoffset bounds as an offset-less wall clock in the server
 * timezone instead of UTC and dropped rows just past the watermark.  The plan's
 * STableScanPhysiNode.timezoneName and the remote type in the deploy spec carry
 * exactly the same information. */
void buildVirtualTableScanPlan(SNode **ppNode, const char *timezone) {
  ASSERT_EQ(nodesMakeNode(QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN, ppNode), TSDB_CODE_SUCCESS);
  auto *scan = reinterpret_cast<STableScanPhysiNode *>(*ppNode);
  tstrncpy(scan->timezoneName, timezone, sizeof(scan->timezoneName));
}

class ExternalTriggerReaderDeployTest : public ::testing::Test {
 protected:
  void SetUp() override {
    buildVirtualTableScanPlan(&gExternalReaderPlan, "Asia/Shanghai");
    ASSERT_NE(gExternalReaderPlan, nullptr);

    spec.sourceType = EXT_SOURCE_SQLSERVER;
    spec.precision = TSDB_TIME_PRECISION_MICRO;
    tstrncpy(spec.sourceName, "remote", sizeof(spec.sourceName));
    tstrncpy(spec.extDb, "metrics", sizeof(spec.extDb));
    tstrncpy(spec.extSchema, "dbo", sizeof(spec.extSchema));
    tstrncpy(spec.extTable, "dto_t", sizeof(spec.extTable));
    tstrncpy(spec.tsColumn, "ts", sizeof(spec.tsColumn));

    char tsCol[TSDB_COL_NAME_LEN] = {0};
    tstrncpy(tsCol, "ts", sizeof(tsCol));
    spec.triggerColumns = taosArrayInit(1, TSDB_COL_NAME_LEN);
    ASSERT_NE(spec.triggerColumns, nullptr);
    ASSERT_NE(taosArrayPush(spec.triggerColumns, tsCol), nullptr);
    spec.pColMappings = static_cast<SExtColTypeMapping *>(
        taosMemoryCalloc(1, sizeof(SExtColTypeMapping)));
    ASSERT_NE(spec.pColMappings, nullptr);
    spec.numColMappings = 1;
    tstrncpy(spec.pColMappings[0].colName, "ts", sizeof(spec.pColMappings[0].colName));

    message.triggerReader = 1;
    message.pExtSpec = &spec;
    message.msg.trigger.triggerScanPlan = const_cast<char *>("virtual-table-scan-plan");

    gExternalReaderOpenCalls = 0;
    gExternalReaderCloseCalls = 0;
    gExternalReaderFailAt = 0;
    stub.set(nodesStringToNode, cloneExternalReaderPlan);
    stub.set(stExtReaderOpen, openExternalCalcReaderStub);
    stub.set(stExtReaderClose, closeExternalCalcReaderStub);
  }

  void TearDown() override {
    if (task.info != nullptr) {
      SStreamReaderTask *readerTask = &task;
      task.task.undeployCb = finishExternalReaderUndeploy;
      EXPECT_EQ(stReaderTaskUndeploy(&readerTask, true), TSDB_CODE_SUCCESS);
    }
    streamTaskStatsHandleLifecycle(&task.pStats, STREAM_TASK_STATS_OWNER_DESTROYED);
    taosArrayDestroy(spec.triggerColumns);
    taosMemoryFree(spec.pColMappings);
    nodesDestroyNode(gExternalReaderPlan);
    gExternalReaderPlan = nullptr;
  }

  void setRemoteType(const char *extTypeName) {
    tstrncpy(spec.pColMappings[0].extTypeName, extTypeName, sizeof(spec.pColMappings[0].extTypeName));
  }

  SStreamReaderTask task = {};
  SStreamExtTriggerSpec spec = {};
  SStreamReaderDeployMsg message = {};
  Stub stub;
};

TEST_F(ExternalTriggerReaderDeployTest, TakesTimezoneFromVirtualTableScanPlan) {
  setRemoteType("datetime2(6)");
  ASSERT_EQ(stReaderTaskDeploy(&task, &message), TSDB_CODE_SUCCESS);
  auto *reader = static_cast<ExternalCalcReaderStub *>(task.info);
  ASSERT_NE(reader, nullptr);
  EXPECT_EQ(reader->timezone, "Asia/Shanghai");
  EXPECT_EQ(reader->tsTzClass, EXT_TIMESTAMP_TZ_CLASS_NAIVE);
}

TEST_F(ExternalTriggerReaderDeployTest, ClassifiesDatetimeoffsetFromRemoteTypeMapping) {
  setRemoteType("datetimeoffset(6)");
  ASSERT_EQ(stReaderTaskDeploy(&task, &message), TSDB_CODE_SUCCESS);
  auto *reader = static_cast<ExternalCalcReaderStub *>(task.info);
  ASSERT_NE(reader, nullptr);
  EXPECT_EQ(reader->timezone, "Asia/Shanghai");
  EXPECT_EQ(reader->tsTzClass, EXT_TIMESTAMP_TZ_CLASS_AWARE);
}

TEST_F(ExternalTriggerReaderDeployTest, ClassifiesZeroScaleDatetimeoffsetFromRemoteTypeMapping) {
  setRemoteType("datetimeoffset(0)");
  ASSERT_EQ(stReaderTaskDeploy(&task, &message), TSDB_CODE_SUCCESS);
  auto *reader = static_cast<ExternalCalcReaderStub *>(task.info);
  ASSERT_NE(reader, nullptr);
  EXPECT_EQ(reader->tsTzClass, EXT_TIMESTAMP_TZ_CLASS_AWARE);
}

/* A mapping that leaves tsPrecision at 0 is decoded by the provider as
 * microseconds (DS 5.3.7), so every timestamp column of the directly referenced
 * trigger table has to carry the table's transport precision - not only the one
 * the trigger windows on.  Only filling the window column made an Oracle
 * TIMESTAMP(7..9) side column lose its last three digits at fetch time, and the
 * later normalization to the stream precision can only pad zeros. */
TEST_F(ExternalTriggerReaderDeployTest, FillsSourceTimestampPrecisionForEveryTimestampColumn) {
  spec.sourceType = EXT_SOURCE_ORACLE;
  // Nanoseconds: an Oracle table holding any TIMESTAMP(7..9) column transports
  // its timestamps at nanosecond precision.
  spec.precision = TSDB_TIME_PRECISION_NANO;
  // This builder only runs when mnode did not pre-fill the mappings, which is the
  // directly referenced external table (a virtual table ships its spec from
  // mnode instead).
  taosArrayDestroy(spec.triggerColumns);
  spec.triggerColumns = nullptr;
  taosMemoryFree(spec.pColMappings);
  spec.pColMappings = nullptr;
  spec.numColMappings = 0;

  static const char *kTriggerCols[] = {"ts", "event_ts"};
  SNodeList *triggerCols = nullptr;
  for (const char *name : kTriggerCols) {
    SNode *node = nullptr;
    ASSERT_EQ(nodesMakeNode(QUERY_NODE_COLUMN, &node), TSDB_CODE_SUCCESS);
    auto *column = reinterpret_cast<SColumnNode *>(node);
    tstrncpy(column->colName, name, sizeof(column->colName));
    column->node.resType.type = TSDB_DATA_TYPE_TIMESTAMP;
    column->node.resType.bytes = sizeof(int64_t);
    column->node.resType.precision = TSDB_TIME_PRECISION_NANO;
    ASSERT_EQ(nodesListMakeAppend(&triggerCols, node), TSDB_CODE_SUCCESS);
  }
  char   *serialized = nullptr;
  int32_t serializedLen = 0;
  ASSERT_EQ(nodesListToString(triggerCols, false, &serialized, &serializedLen), TSDB_CODE_SUCCESS);
  message.msg.trigger.triggerCols = serialized;

  ASSERT_EQ(stReaderTaskDeploy(&task, &message), TSDB_CODE_SUCCESS);
  ASSERT_EQ(spec.numColMappings, 2);
  EXPECT_STREQ(static_cast<const char *>(taosArrayGet(spec.triggerColumns, 0)), "ts");
  EXPECT_STREQ(static_cast<const char *>(taosArrayGet(spec.triggerColumns, 1)), "event_ts");
  for (int32_t i = 0; i < spec.numColMappings; ++i) {
    EXPECT_EQ(static_cast<int>(TSDB_DATA_TYPE_TIMESTAMP),
              static_cast<int>(spec.pColMappings[i].tdType.type))
        << "column " << i;
    EXPECT_EQ(static_cast<int>(TSDB_TIME_PRECISION_NANO),
              static_cast<int>(spec.pColMappings[i].tsPrecision))
        << "column " << i;
  }

  nodesDestroyList(triggerCols);
  taosMemoryFree(serialized);
  message.msg.trigger.triggerCols = nullptr;
}

TEST(StreamReaderTest, FoldsExternalColumnNamesPerSourceSemantics) {
  // MySQL and SQL Server resolve unquoted identifiers case-insensitively, so a
  // reference written in a different case still binds to the stored column;
  // PostgreSQL and InfluxDB compare names literally.
  EXPECT_TRUE(extColumnNameEqual(EXT_SOURCE_MYSQL, "Ts", "ts"));
  EXPECT_TRUE(extColumnNameEqual(EXT_SOURCE_SQLSERVER, "Ts", "ts"));
  EXPECT_FALSE(extColumnNameEqual(EXT_SOURCE_POSTGRESQL, "Ts", "ts"));
  EXPECT_FALSE(extColumnNameEqual(EXT_SOURCE_INFLUXDB, "Ts", "ts"));
  EXPECT_TRUE(extColumnNameEqual(EXT_SOURCE_POSTGRESQL, "ts", "ts"));
  // Oracle matches the resolved spelling literally: TDengine lower-cases an
  // unquoted identifier and keeps a backticked one verbatim, so the catalog
  // name must match those bytes exactly.
  EXPECT_FALSE(extColumnNameEqual(EXT_SOURCE_ORACLE, "VAL", "val"));
  EXPECT_TRUE(extColumnNameEqual(EXT_SOURCE_ORACLE, "VAL", "VAL"));
  EXPECT_FALSE(extColumnNameEqual(EXT_SOURCE_ORACLE, "VAL", "Val"));
  EXPECT_TRUE(extColumnNameEqualReference(EXT_SOURCE_ORACLE, "val", "val"));
  EXPECT_FALSE(extColumnNameEqualReference(EXT_SOURCE_ORACLE, "VAL", "val"));
  EXPECT_TRUE(extColumnNameEqualReference(EXT_SOURCE_ORACLE, "VAL", "VAL"));
  EXPECT_FALSE(extColumnNameEqualReference(EXT_SOURCE_ORACLE, "val", "\"val\""));
  std::string longTable(80, 'a');
  longTable.back() = 'b';
  EXPECT_TRUE(extColumnNameEqualReference(EXT_SOURCE_ORACLE, longTable.c_str(), longTable.c_str()));
  // The helper stays total for optional metadata: a NULL name never matches a
  // real one, and two NULLs compare equal.
  EXPECT_FALSE(extColumnNameEqual(EXT_SOURCE_MYSQL, "ts", nullptr));
  EXPECT_TRUE(extColumnNameEqual(EXT_SOURCE_MYSQL, nullptr, nullptr));
}

/* The connector reports the exact spelling, which must be kept byte for byte
 * (the stream reader adds its own quoting when it renders the reference).  A
 * name that does not fit is truncated rather than overrunning the destination,
 * and the result is always NUL-terminated. */
TEST(StreamReaderTest, CopiesRemoteTableSpellingWithinCapacity) {
  char out[16] = {0};
  extCopyRemoteTableSpelling("same_a", out, sizeof(out));
  EXPECT_STREQ("same_a", out);

  extCopyRemoteTableSpelling("sa\"me", out, sizeof(out));
  EXPECT_STREQ("sa\"me", out);

  char tight[4] = {0};
  extCopyRemoteTableSpelling("sa\"me", tight, sizeof(tight));
  EXPECT_STREQ("sa\"", tight);

  std::string longIn(199, 'a');
  char        small[8] = {0};
  extCopyRemoteTableSpelling(longIn.c_str(), small, sizeof(small));
  EXPECT_EQ(std::string(7, 'a'), std::string(small));

  char one[1] = {'x'};
  extCopyRemoteTableSpelling("abc", one, sizeof(one));
  EXPECT_EQ('\0', one[0]);

  extCopyRemoteTableSpelling(nullptr, out, sizeof(out));
  EXPECT_STREQ("", out);
}

SSDataBlock *makeReaderFetchDataBlock(uint64_t baseGId, int32_t value) {
  SSDataBlock *pBlock = nullptr;
  EXPECT_EQ(TSDB_CODE_SUCCESS, createDataBlock(&pBlock));
  if (pBlock == nullptr) return nullptr;

  SColumnInfoData column = createColumnInfoData(TSDB_DATA_TYPE_INT, sizeof(int32_t), 1);
  EXPECT_EQ(TSDB_CODE_SUCCESS, blockDataAppendColInfo(pBlock, &column));
  EXPECT_EQ(TSDB_CODE_SUCCESS, blockDataEnsureCapacity(pBlock, 1));
  auto *pColumn = static_cast<SColumnInfoData *>(taosArrayGet(pBlock->pDataBlock, 0));
  EXPECT_NE(nullptr, pColumn);
  if (pColumn == nullptr ||
      colDataSetVal(pColumn, 0, reinterpret_cast<const char *>(&value), false) != TSDB_CODE_SUCCESS) {
    blockDataDestroy(pBlock);
    return nullptr;
  }
  pBlock->info.rows = 1;
  pBlock->info.id.groupId = baseGId;
  pBlock->info.id.baseGId = baseGId;
  return pBlock;
}

std::vector<uint8_t> encodeReaderFetchBatchFields(uint8_t version, int32_t itemCount, uint8_t type, uint64_t baseGId,
                                                  const std::vector<uint8_t> &block) {
  std::vector<uint8_t> bytes(sizeof(uint8_t) + sizeof(int32_t) + sizeof(uint8_t) + sizeof(uint64_t) + sizeof(uint32_t) +
                             block.size());
  SEncoder             encoder = {};
  tEncoderInit(&encoder, bytes.data(), bytes.size());
  EXPECT_EQ(TSDB_CODE_SUCCESS, tEncodeU8(&encoder, version));
  EXPECT_EQ(TSDB_CODE_SUCCESS, tEncodeI32(&encoder, itemCount));
  if (itemCount > 0) {
    EXPECT_EQ(TSDB_CODE_SUCCESS, tEncodeU8(&encoder, type));
    EXPECT_EQ(TSDB_CODE_SUCCESS, tEncodeU64(&encoder, baseGId));
    EXPECT_EQ(TSDB_CODE_SUCCESS,
              tEncodeBinary(&encoder, block.empty() ? nullptr : block.data(), static_cast<uint32_t>(block.size())));
  }
  bytes.resize(encoder.pos);
  tEncoderClear(&encoder);
  return bytes;
}

std::vector<uint8_t> encodeReaderFetchBlock(const SSDataBlock *pBlock) {
  const int32_t blockLen = blockGetInternalEncodeSize(pBlock);
  EXPECT_GT(blockLen, 0);
  std::vector<uint8_t> bytes(blockLen);
  EXPECT_EQ(blockLen, blockEncodeInternal(pBlock, reinterpret_cast<char *>(bytes.data()), bytes.size(),
                                          taosArrayGetSize(pBlock->pDataBlock)));
  return bytes;
}

void expectReaderFetchBatchDecodeFailure(const std::vector<uint8_t> &bytes) {
  SArray *pItems = reinterpret_cast<SArray *>(static_cast<uintptr_t>(1));
  EXPECT_NE(TSDB_CODE_SUCCESS,
            tDecodeStreamReaderFetchBatch(bytes.empty() ? nullptr : bytes.data(), bytes.size(), &pItems));
  EXPECT_EQ(nullptr, pItems);
}

TEST(StreamReaderFetchBatchTest, LegacyResponseDropsEogBetweenDataBlocks) {
  SArray *pBlocks = taosArrayInit(3, sizeof(SSDataBlock *));
  ASSERT_NE(nullptr, pBlocks);
  SSDataBlock *pFirst = makeReaderFetchDataBlock(101, 11);
  SSDataBlock *pEog = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, createDataBlock(&pEog));
  ASSERT_EQ(TSDB_CODE_SUCCESS, qSetMultiGroupEogBlock(pEog, 101));
  SSDataBlock *pSecond = makeReaderFetchDataBlock(202, 22);
  ASSERT_NE(nullptr, pFirst);
  ASSERT_NE(nullptr, pSecond);
  ASSERT_NE(nullptr, taosArrayPush(pBlocks, &pFirst));
  ASSERT_NE(nullptr, taosArrayPush(pBlocks, &pEog));
  ASSERT_NE(nullptr, taosArrayPush(pBlocks, &pSecond));

  void  *pData = nullptr;
  size_t size = 0;
  ASSERT_EQ(TSDB_CODE_SUCCESS, streamBuildFetchRsp(pBlocks, true, &pData, &size, TSDB_TIME_PRECISION_MILLI));
  ASSERT_NE(nullptr, pData);
  const auto *pRsp = static_cast<const SRetrieveTableRsp *>(pData);
  EXPECT_EQ(2, ntohl(pRsp->numOfBlocks));
  EXPECT_EQ(2, be64toh(pRsp->numOfRows));
  EXPECT_EQ(size - sizeof(*pRsp), ntohl(pRsp->payloadLen));
  EXPECT_EQ(size - sizeof(*pRsp), ntohl(pRsp->compLen));
  EXPECT_EQ(0, pRsp->compressed);

  const char *pCursor = pRsp->data;
  for (uint64_t expectedGid : {UINT64_C(101), UINT64_C(202)}) {
    const int32_t blockLen = *reinterpret_cast<const int32_t *>(pCursor);
    pCursor += INT_BYTES * 2;
    SSDataBlock decoded = {};
    const char *pEnd = nullptr;
    ASSERT_EQ(TSDB_CODE_SUCCESS, blockDecodeInternalBounded(&decoded, pCursor, blockLen, &pEnd));
    EXPECT_EQ(expectedGid, decoded.info.id.baseGId);
    EXPECT_EQ(pCursor + blockLen, pEnd);
    blockDataFreeRes(&decoded);
    pCursor = pEnd;
  }
  EXPECT_EQ(static_cast<const char *>(pData) + size, pCursor);

  rpcFreeCont(pData);
  blockDataDestroy(pFirst);
  blockDataDestroy(pEog);
  blockDataDestroy(pSecond);
  taosArrayDestroy(pBlocks);
}

TEST(StreamReaderFetchBatchTest, LegacyEmptyResponseHasZeroPayloadLength) {
  SArray *pBlocks = taosArrayInit(1, sizeof(SSDataBlock *));
  ASSERT_NE(nullptr, pBlocks);
  void *pData = nullptr;
  size_t size = 0;
  ASSERT_EQ(TSDB_CODE_SUCCESS, streamBuildFetchRsp(pBlocks, false, &pData, &size, TSDB_TIME_PRECISION_MILLI));
  ASSERT_NE(nullptr, pData);
  const auto *pRsp = static_cast<const SRetrieveTableRsp *>(pData);
  EXPECT_EQ(sizeof(*pRsp), size);
  EXPECT_EQ(0, ntohl(pRsp->payloadLen));
  EXPECT_EQ(0, ntohl(pRsp->compLen));
  EXPECT_EQ(1, pRsp->completed);
  rpcFreeCont(pData);
  taosArrayDestroy(pBlocks);
}

int32_t invalidLegacyFetchBlockSize(const SSDataBlock *) { return INT32_MAX; }

TEST(StreamReaderFetchBatchTest, LegacyResponseRejectsOversizedBlock) {
  SArray *pBlocks = taosArrayInit(1, sizeof(SSDataBlock *));
  ASSERT_NE(nullptr, pBlocks);
  SSDataBlock *pBlock = makeReaderFetchDataBlock(101, 11);
  ASSERT_NE(nullptr, pBlock);
  ASSERT_NE(nullptr, taosArrayPush(pBlocks, &pBlock));
  Stub sizeStub;
  sizeStub.set(blockGetInternalEncodeSize, invalidLegacyFetchBlockSize);
  void *pData = reinterpret_cast<void *>(static_cast<uintptr_t>(1));
  size_t size = 123;
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, streamBuildFetchRsp(pBlocks, false, &pData, &size, TSDB_TIME_PRECISION_MILLI));
  EXPECT_EQ(nullptr, pData);
  EXPECT_EQ(0, size);
  blockDataDestroy(pBlock);
  taosArrayDestroy(pBlocks);
}

TEST(StreamReaderFetchBatchTest, DedicatedResponseRoundTripsDataEogData) {
  SArray *pBlocks = taosArrayInit(3, sizeof(SSDataBlock *));
  ASSERT_NE(nullptr, pBlocks);
  SSDataBlock *pFirst = makeReaderFetchDataBlock(101, 11);
  SSDataBlock *pEog = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, createDataBlock(&pEog));
  ASSERT_EQ(TSDB_CODE_SUCCESS, qSetMultiGroupEogBlock(pEog, 101));
  SSDataBlock *pSecond = makeReaderFetchDataBlock(202, 22);
  ASSERT_NE(nullptr, pFirst);
  ASSERT_NE(nullptr, pSecond);
  ASSERT_NE(nullptr, taosArrayPush(pBlocks, &pFirst));
  ASSERT_NE(nullptr, taosArrayPush(pBlocks, &pEog));
  ASSERT_NE(nullptr, taosArrayPush(pBlocks, &pSecond));

  void  *pData = nullptr;
  size_t size = 0;
  ASSERT_EQ(TSDB_CODE_SUCCESS, streamBuildGroupFetchRsp(pBlocks, false, &pData, &size, TSDB_TIME_PRECISION_MILLI));
  ASSERT_NE(nullptr, pData);
  const auto *pRsp = static_cast<const SRetrieveTableRsp *>(pData);
  EXPECT_EQ(3, pRsp->streamBlockType);
  EXPECT_EQ(1, pRsp->completed);
  EXPECT_EQ(2, ntohl(pRsp->numOfBlocks));
  EXPECT_EQ(2, be64toh(pRsp->numOfRows));
  const int32_t payloadLen = ntohl(pRsp->payloadLen);
  EXPECT_EQ(size - sizeof(SRetrieveTableRsp), static_cast<size_t>(payloadLen));

  SArray *pItems = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, tDecodeStreamReaderFetchBatch(pRsp->data, payloadLen, &pItems));
  ASSERT_NE(nullptr, pItems);
  ASSERT_EQ(3, taosArrayGetSize(pItems));
  const auto *pFirstItem = static_cast<const SStreamReaderFetchItem *>(taosArrayGet(pItems, 0));
  const auto *pEndItem = static_cast<const SStreamReaderFetchItem *>(taosArrayGet(pItems, 1));
  const auto *pSecondItem = static_cast<const SStreamReaderFetchItem *>(taosArrayGet(pItems, 2));
  ASSERT_NE(nullptr, pFirstItem);
  ASSERT_NE(nullptr, pEndItem);
  ASSERT_NE(nullptr, pSecondItem);
  EXPECT_EQ(STREAM_RUNNER_FETCH_DATA, pFirstItem->type);
  ASSERT_NE(nullptr, pFirstItem->pBlock);
  EXPECT_EQ(101U, pFirstItem->baseGId);
  EXPECT_EQ(101U, pFirstItem->pBlock->info.id.baseGId);
  const auto *pFirstColumn = static_cast<const SColumnInfoData *>(taosArrayGet(pFirstItem->pBlock->pDataBlock, 0));
  ASSERT_NE(nullptr, pFirstColumn);
  EXPECT_EQ(11, *reinterpret_cast<const int32_t *>(colDataGetData(pFirstColumn, 0)));
  EXPECT_EQ(STREAM_RUNNER_FETCH_EOG, pEndItem->type);
  EXPECT_EQ(101U, pEndItem->baseGId);
  EXPECT_EQ(nullptr, pEndItem->pBlock);
  EXPECT_EQ(STREAM_RUNNER_FETCH_DATA, pSecondItem->type);
  ASSERT_NE(nullptr, pSecondItem->pBlock);
  EXPECT_EQ(202U, pSecondItem->baseGId);
  EXPECT_EQ(202U, pSecondItem->pBlock->info.id.baseGId);
  const auto *pSecondColumn = static_cast<const SColumnInfoData *>(taosArrayGet(pSecondItem->pBlock->pDataBlock, 0));
  ASSERT_NE(nullptr, pSecondColumn);
  EXPECT_EQ(22, *reinterpret_cast<const int32_t *>(colDataGetData(pSecondColumn, 0)));

  for (int32_t cut = 0; cut < payloadLen; ++cut) {
    SArray *pTruncatedItems = nullptr;
    EXPECT_NE(TSDB_CODE_SUCCESS, tDecodeStreamReaderFetchBatch(pRsp->data, cut, &pTruncatedItems));
    EXPECT_EQ(nullptr, pTruncatedItems);
  }

  taosArrayDestroyEx(pItems, tDestroyStreamReaderFetchItem);
  rpcFreeCont(pData);
  blockDataDestroy(pFirst);
  blockDataDestroy(pEog);
  blockDataDestroy(pSecond);
  taosArrayDestroy(pBlocks);
}

TEST(StreamReaderFetchBatchTest, DecoderRejectsMalformedEnvelopeAndItems) {
  SSDataBlock *pBlock = makeReaderFetchDataBlock(101, 11);
  ASSERT_NE(nullptr, pBlock);
  const auto encodedBlock = encodeReaderFetchBlock(pBlock);
  const auto valid =
      encodeReaderFetchBatchFields(STREAM_READER_FETCH_BATCH_VERSION, 1, STREAM_RUNNER_FETCH_DATA, 101, encodedBlock);

  for (size_t cut = 0; cut < valid.size(); ++cut) {
    expectReaderFetchBatchDecodeFailure(std::vector<uint8_t>(valid.begin(), valid.begin() + cut));
  }

  expectReaderFetchBatchDecodeFailure(encodeReaderFetchBatchFields(STREAM_READER_FETCH_BATCH_VERSION + 1, 1,
                                                                   STREAM_RUNNER_FETCH_DATA, 101, encodedBlock));
  expectReaderFetchBatchDecodeFailure(
      encodeReaderFetchBatchFields(STREAM_READER_FETCH_BATCH_VERSION, 1, 0, 101, encodedBlock));
  expectReaderFetchBatchDecodeFailure(
      encodeReaderFetchBatchFields(STREAM_READER_FETCH_BATCH_VERSION, 1, 99, 101, encodedBlock));
  expectReaderFetchBatchDecodeFailure(
      encodeReaderFetchBatchFields(STREAM_READER_FETCH_BATCH_VERSION, 1, STREAM_RUNNER_FETCH_DATA, 0, encodedBlock));
  expectReaderFetchBatchDecodeFailure(
      encodeReaderFetchBatchFields(STREAM_READER_FETCH_BATCH_VERSION, 1, STREAM_RUNNER_FETCH_DATA, 202, encodedBlock));
  expectReaderFetchBatchDecodeFailure(
      encodeReaderFetchBatchFields(STREAM_READER_FETCH_BATCH_VERSION, 1, STREAM_RUNNER_FETCH_DATA, 101, {}));
  expectReaderFetchBatchDecodeFailure(
      encodeReaderFetchBatchFields(STREAM_READER_FETCH_BATCH_VERSION, 1, STREAM_RUNNER_FETCH_EOG, 101, {1}));
  expectReaderFetchBatchDecodeFailure(
      encodeReaderFetchBatchFields(STREAM_READER_FETCH_BATCH_VERSION, INT32_MAX, 0, 0, {}));
  expectReaderFetchBatchDecodeFailure(encodeReaderFetchBatchFields(STREAM_READER_FETCH_BATCH_VERSION, -1, 0, 0, {}));

  auto zeroRowsBlock = encodedBlock;
  ASSERT_GE(zeroRowsBlock.size(), sizeof(int32_t) * 3);
  const int32_t zeroRows = 0;
  memcpy(zeroRowsBlock.data() + sizeof(int32_t) * 2, &zeroRows, sizeof(zeroRows));
  expectReaderFetchBatchDecodeFailure(
      encodeReaderFetchBatchFields(STREAM_READER_FETCH_BATCH_VERSION, 1, STREAM_RUNNER_FETCH_DATA, 101, zeroRowsBlock));

  auto trailing = valid;
  trailing.push_back(0);
  expectReaderFetchBatchDecodeFailure(trailing);

  auto shortBlock = valid;
  ASSERT_GT(shortBlock.size(), encodedBlock.size());
  const size_t blockLengthOffset = shortBlock.size() - encodedBlock.size() - 1;
  ASSERT_LT(encodedBlock.size(), 128);
  ASSERT_EQ(encodedBlock.size(), shortBlock[blockLengthOffset]);
  --shortBlock[blockLengthOffset];
  expectReaderFetchBatchDecodeFailure(shortBlock);

  blockDataDestroy(pBlock);
}

TEST(StreamReaderFetchBatchTest, BuilderRejectsInvalidDataAndClearsOutputs) {
  SSDataBlock *pBlock = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, createDataBlock(&pBlock));
  pBlock->info.id.baseGId = 101;
  SArray *pBlocks = taosArrayInit(1, sizeof(SSDataBlock *));
  ASSERT_NE(nullptr, pBlocks);
  ASSERT_NE(nullptr, taosArrayPush(pBlocks, &pBlock));

  void  *pData = reinterpret_cast<void *>(static_cast<uintptr_t>(1));
  size_t size = 99;
  EXPECT_NE(TSDB_CODE_SUCCESS, streamBuildGroupFetchRsp(pBlocks, true, &pData, &size, TSDB_TIME_PRECISION_MILLI));
  EXPECT_EQ(nullptr, pData);
  EXPECT_EQ(0, size);

  blockDataDestroy(pBlock);
  taosArrayDestroy(pBlocks);

  pBlock = makeReaderFetchDataBlock(101, 11);
  ASSERT_NE(nullptr, pBlock);
  pBlock->info.id.baseGId = 0;
  pBlocks = taosArrayInit(1, sizeof(SSDataBlock *));
  ASSERT_NE(nullptr, pBlocks);
  ASSERT_NE(nullptr, taosArrayPush(pBlocks, &pBlock));
  pData = reinterpret_cast<void *>(static_cast<uintptr_t>(1));
  size = 99;
  EXPECT_NE(TSDB_CODE_SUCCESS, streamBuildGroupFetchRsp(pBlocks, true, &pData, &size, TSDB_TIME_PRECISION_MILLI));
  EXPECT_EQ(nullptr, pData);
  EXPECT_EQ(0, size);
  blockDataDestroy(pBlock);
  taosArrayDestroy(pBlocks);
}

TEST(StreamReaderFetchBatchTest, PureEogAndEofOnlyDoNotCountAsData) {
  SSDataBlock *pEog = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, createDataBlock(&pEog));
  ASSERT_EQ(TSDB_CODE_SUCCESS, qSetMultiGroupEogBlock(pEog, 101));
  SArray *pBlocks = taosArrayInit(1, sizeof(SSDataBlock *));
  ASSERT_NE(nullptr, pBlocks);
  ASSERT_NE(nullptr, taosArrayPush(pBlocks, &pEog));

  void  *pData = nullptr;
  size_t size = 0;
  ASSERT_EQ(TSDB_CODE_SUCCESS, streamBuildGroupFetchRsp(pBlocks, true, &pData, &size, TSDB_TIME_PRECISION_MICRO));
  const auto *pRsp = static_cast<const SRetrieveTableRsp *>(pData);
  EXPECT_EQ(0, pRsp->completed);
  EXPECT_EQ(0, ntohl(pRsp->numOfBlocks));
  EXPECT_EQ(0, be64toh(pRsp->numOfRows));
  EXPECT_EQ(0, be64toh(pRsp->numOfCols));
  EXPECT_EQ(ntohl(pRsp->payloadLen), ntohl(pRsp->compLen));
  SArray *pItems = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, tDecodeStreamReaderFetchBatch(pRsp->data, ntohl(pRsp->payloadLen), &pItems));
  ASSERT_EQ(1, taosArrayGetSize(pItems));
  const auto *pItem = static_cast<const SStreamReaderFetchItem *>(taosArrayGet(pItems, 0));
  ASSERT_NE(nullptr, pItem);
  EXPECT_EQ(STREAM_RUNNER_FETCH_EOG, pItem->type);
  EXPECT_EQ(101U, pItem->baseGId);
  EXPECT_EQ(nullptr, pItem->pBlock);
  taosArrayDestroyEx(pItems, tDestroyStreamReaderFetchItem);
  rpcFreeCont(pData);

  pData = nullptr;
  size = 0;
  ASSERT_EQ(TSDB_CODE_SUCCESS, streamBuildGroupFetchRsp(nullptr, false, &pData, &size, TSDB_TIME_PRECISION_NANO));
  pRsp = static_cast<const SRetrieveTableRsp *>(pData);
  EXPECT_EQ(1, pRsp->completed);
  EXPECT_EQ(0, ntohl(pRsp->numOfBlocks));
  EXPECT_EQ(0, be64toh(pRsp->numOfRows));
  pItems = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, tDecodeStreamReaderFetchBatch(pRsp->data, ntohl(pRsp->payloadLen), &pItems));
  EXPECT_EQ(0, taosArrayGetSize(pItems));
  taosArrayDestroyEx(pItems, tDestroyStreamReaderFetchItem);
  rpcFreeCont(pData);

  blockDataDestroy(pEog);
  taosArrayDestroy(pBlocks);
}

void releaseStackReaderTask(void *pParam) {
  auto **ppTask = static_cast<SStreamReaderTask **>(pParam);
  streamTaskStatsHandleLifecycle(&(*ppTask)->pStats, STREAM_TASK_STATS_OWNER_DESTROYED);
  *ppTask = nullptr;
}

void appendReaderPolicy(SStreamRuntimeFuncInfo *runtime, int64_t gid, int32_t paramIndex) {
  if (runtime->pContextPolicy == nullptr) {
    runtime->pContextPolicy = static_cast<SStreamContextPolicy *>(taosMemoryCalloc(1, sizeof(SStreamContextPolicy)));
    ASSERT_NE(runtime->pContextPolicy, nullptr);
    runtime->pContextPolicy->pEntries = taosArrayInit(1, sizeof(SStreamContextPolicyEntry));
    ASSERT_NE(runtime->pContextPolicy->pEntries, nullptr);
  }
  SStreamContextPolicyEntry entry = {};
  entry.gid = gid;
  entry.paramIndex = paramIndex;
  entry.contextPolicy = STREAM_CONTEXT_POLICY_ANCESTOR;
  ASSERT_NE(taosArrayPush(runtime->pContextPolicy->pEntries, &entry), nullptr);
}

void appendReaderNonePolicy(SStreamRuntimeFuncInfo *runtime, int64_t gid, int32_t paramIndex) {
  if (runtime->pContextPolicy == nullptr) {
    runtime->pContextPolicy = static_cast<SStreamContextPolicy *>(taosMemoryCalloc(1, sizeof(SStreamContextPolicy)));
    ASSERT_NE(runtime->pContextPolicy, nullptr);
    runtime->pContextPolicy->pEntries = taosArrayInit(1, sizeof(SStreamContextPolicyEntry));
    ASSERT_NE(runtime->pContextPolicy->pEntries, nullptr);
  }
  SStreamContextPolicyEntry entry = {};
  entry.gid = gid;
  entry.paramIndex = paramIndex;
  entry.contextPolicy = STREAM_CONTEXT_POLICY_NONE;
  ASSERT_NE(taosArrayPush(runtime->pContextPolicy->pEntries, &entry), nullptr);
}

void appendReaderAncestorContext(SStreamRuntimeFuncInfo *runtime, int64_t gid, int32_t paramIndex, int64_t lineageStart,
                                 int64_t ancestorStart) {
  if (runtime->pAncestorContext == nullptr) {
    runtime->pAncestorContext =
        static_cast<SStreamAncestorContext *>(taosMemoryCalloc(1, sizeof(SStreamAncestorContext)));
    ASSERT_NE(runtime->pAncestorContext, nullptr);
    runtime->pAncestorContext->pParamContexts = taosArrayInit(1, sizeof(SStreamAncestorParamContext));
    ASSERT_NE(runtime->pAncestorContext->pParamContexts, nullptr);
  }

  SStreamAncestorParamContext context = {};
  context.paramIndex = paramIndex;
  context.leafIdentity.gid = gid;
  context.leafIdentity.triggerType = WINDOW_TYPE_COUNT;
  context.leafIdentity.openingTs = lineageStart + 10;
  context.leafIdentity.nativeDiscriminator = paramIndex + 1;
  context.leafIdentity.lineage.pScopes = taosArrayInit(1, sizeof(SScopeInstanceId));
  ASSERT_NE(context.leafIdentity.lineage.pScopes, nullptr);
  SScopeInstanceId scope = {};
  scope.layerIndex = 0;
  scope.triggerType = WINDOW_TYPE_INTERVAL;
  scope.openingTs = lineageStart;
  scope.nativeDiscriminator = 7;
  ASSERT_NE(taosArrayPush(context.leafIdentity.lineage.pScopes, &scope), nullptr);
  context.pSnapshots = taosArrayInit(1, sizeof(SWindowAncestorSnapshot));
  ASSERT_NE(context.pSnapshots, nullptr);
  SWindowAncestorSnapshot snapshot = {};
  snapshot.layerIndex = 0;
  snapshot.triggerType = WINDOW_TYPE_INTERVAL;
  snapshot.placeholderMask = PLACE_HOLDER_WSTART | PLACE_HOLDER_WEND;
  snapshot.values.window.start = ancestorStart;
  snapshot.values.window.end = ancestorStart + 99;
  snapshot.values.window.duration = 100;
  snapshot.values.window.rownum = 1;
  ASSERT_NE(taosArrayPush(context.pSnapshots, &snapshot), nullptr);
  ASSERT_NE(taosArrayPush(runtime->pAncestorContext->pParamContexts, &context), nullptr);
}

void appendReaderBinding(SStreamRuntimeFuncInfo *runtime, int32_t vgId, int32_t readInfoIndex,
                         int32_t paramContextIndex) {
  if (runtime->pAncestorContext->pReadScopeBindings == nullptr) {
    runtime->pAncestorContext->pReadScopeBindings = taosArrayInit(1, sizeof(SStreamReadScopeBinding));
    ASSERT_NE(runtime->pAncestorContext->pReadScopeBindings, nullptr);
  }
  const auto *context = static_cast<const SStreamAncestorParamContext *>(
      taosArrayGet(runtime->pAncestorContext->pParamContexts, paramContextIndex));
  ASSERT_NE(context, nullptr);
  SStreamReadScopeBinding binding = {};
  binding.vgId = vgId;
  binding.readInfoIndex = readInfoIndex;
  binding.scope.gid = context->leafIdentity.gid;
  binding.scope.lineage.pScopes = taosArrayDup(context->leafIdentity.lineage.pScopes, nullptr);
  ASSERT_NE(binding.scope.lineage.pScopes, nullptr);
  ASSERT_NE(taosArrayPush(runtime->pAncestorContext->pReadScopeBindings, &binding), nullptr);
}

void extendReaderAncestorDepth(SStreamAncestorParamContext *context, int32_t ancestorDepth) {
  ASSERT_NE(context, nullptr);
  ASSERT_TRUE(ancestorDepth == 1 || ancestorDepth == 3);
  while (taosArrayGetSize(context->leafIdentity.lineage.pScopes) < ancestorDepth) {
    const int32_t    layer = taosArrayGetSize(context->leafIdentity.lineage.pScopes);
    SScopeInstanceId scope = {};
    scope.layerIndex = layer;
    scope.triggerType = WINDOW_TYPE_COUNT;
    scope.openingTs = layer * 100;
    scope.nativeDiscriminator = layer + 20;
    ASSERT_NE(taosArrayPush(context->leafIdentity.lineage.pScopes, &scope), nullptr);
    SWindowAncestorSnapshot snapshot = {};
    snapshot.layerIndex = layer;
    snapshot.triggerType = WINDOW_TYPE_COUNT;
    snapshot.values.window.start = layer * 100;
    snapshot.values.window.end = layer * 100 + 99;
    snapshot.values.window.duration = 100;
    snapshot.values.window.rownum = 1;
    ASSERT_NE(taosArrayPush(context->pSnapshots, &snapshot), nullptr);
  }
}

SStreamRuntimeFuncInfo makeReaderFetchScaleRuntime(int32_t totalParams, int32_t nodeCount, ReaderFetchLayout layout,
                                                   int32_t ancestorDepth) {
  SStreamRuntimeFuncInfo runtime = {};
  EXPECT_GT(totalParams, 0);
  EXPECT_GT(nodeCount, 0);
  EXPECT_TRUE(ancestorDepth == 1 || ancestorDepth == 3);
  if (totalParams <= 0 || nodeCount <= 0 || (ancestorDepth != 1 && ancestorDepth != 3)) return runtime;

  const auto    groups = reader_fetch_benchmark::makeScalePlan(totalParams, nodeCount, layout);
  const int32_t groupCount = static_cast<int32_t>(groups.size());
  runtime.isMultiGroupCalc = true;
  runtime.addOptions = STREAM_OPTION_NESTED_WINDOW_PLAN;
  runtime.sessionId = 33;
  runtime.triggerType = STREAM_TRIGGER_COUNT;
  runtime.isWindowTrigger = true;
  runtime.precision = TSDB_TIME_PRECISION_MILLI;
  runtime.pGroupCalcInfos = tSimpleHashInit(groupCount, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
  runtime.pGroupReadInfos = tSimpleHashInit(nodeCount, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT));
  runtime.pGroupCalcOrder = taosArrayInit(groupCount, sizeof(uint64_t));
  EXPECT_NE(runtime.pGroupCalcInfos, nullptr);
  EXPECT_NE(runtime.pGroupReadInfos, nullptr);
  EXPECT_NE(runtime.pGroupCalcOrder, nullptr);
  tSimpleHashSetFreeFp(runtime.pGroupCalcInfos, tDestroySSTriggerGroupCalcInfo);
  tSimpleHashSetFreeFp(runtime.pGroupReadInfos, tDestroySSTriggerGroupReadInfoArray);

  std::vector<SArray *> nodeReads(nodeCount, nullptr);
  for (int32_t node = 0; node < nodeCount; ++node) {
    nodeReads[node] = taosArrayInit(1, sizeof(SSTriggerGroupReadInfo));
    EXPECT_NE(nodeReads[node], nullptr);
  }

  int32_t globalParamIndex = 0;
  for (const auto &group : groups) {
    const int64_t gid = group.gid;
    EXPECT_NE(taosArrayPush(runtime.pGroupCalcOrder, &gid), nullptr);
    SSTriggerGroupCalcInfo calc = {};
    calc.pParams = taosArrayInit(group.paramCount, sizeof(SSTriggerCalcParam));
    EXPECT_NE(calc.pParams, nullptr);
    for (int32_t paramIndex = 0; paramIndex < group.paramCount; ++paramIndex) {
      SSTriggerCalcParam param = {};
      param.wstart = static_cast<int64_t>(globalParamIndex) * 100;
      param.wend = param.wstart + 99;
      param.notifyType = BIT_FLAG_MASK(0);
      EXPECT_NE(taosArrayPush(calc.pParams, &param), nullptr);
      appendReaderPolicy(&runtime, gid, paramIndex);
      appendReaderAncestorContext(&runtime, gid, paramIndex, group.gid * 1000, group.gid * 1000);
      auto *context =
          static_cast<SStreamAncestorParamContext *>(taosArrayGetLast(runtime.pAncestorContext->pParamContexts));
      extendReaderAncestorDepth(context, ancestorDepth);
      ++globalParamIndex;
    }
    EXPECT_EQ(TSDB_CODE_SUCCESS, tSimpleHashPut(runtime.pGroupCalcInfos, &gid, sizeof(gid), &calc, sizeof(calc)));
  }

  if (layout == ReaderFetchLayout::SharedGroup) {
    for (const auto &segment : groups.front().segments) {
      for (int32_t paramIndex = segment.beginParam; paramIndex < segment.endParam; ++paramIndex) {
        auto *context = static_cast<SStreamAncestorParamContext *>(
            taosArrayGet(runtime.pAncestorContext->pParamContexts, paramIndex));
        for (int32_t layer = 0; layer < taosArrayGetSize(context->leafIdentity.lineage.pScopes); ++layer) {
          auto *scope = static_cast<SScopeInstanceId *>(taosArrayGet(context->leafIdentity.lineage.pScopes, layer));
          scope->openingTs += static_cast<int64_t>(segment.nodeIndex) * 100000;
          scope->nativeDiscriminator += segment.nodeIndex * 100;
        }
      }
    }
  }

  for (const auto &group : groups) {
    const int64_t gid = group.gid;
    auto *calc = static_cast<SSTriggerGroupCalcInfo *>(tSimpleHashGet(runtime.pGroupCalcInfos, &gid, sizeof(gid)));
    EXPECT_NE(calc, nullptr);
    for (const auto &segment : group.segments) {
      SSTriggerGroupReadInfo read = {};
      read.gid = gid;
      read.firstParam = *static_cast<SSTriggerCalcParam *>(taosArrayGet(calc->pParams, segment.beginParam));
      read.lastParam = *static_cast<SSTriggerCalcParam *>(taosArrayGet(calc->pParams, segment.endParam - 1));
      const int32_t readInfoIndex = taosArrayGetSize(nodeReads[segment.nodeIndex]);
      EXPECT_NE(taosArrayPush(nodeReads[segment.nodeIndex], &read), nullptr);
      appendReaderBinding(&runtime, segment.nodeIndex + 1, readInfoIndex, group.paramOffset + segment.beginParam);
    }
  }
  for (int32_t node = 0; node < nodeCount; ++node) {
    if (taosArrayGetSize(nodeReads[node]) == 0) {
      taosArrayDestroy(nodeReads[node]);
      continue;
    }
    const int32_t nodeId = node + 1;
    EXPECT_EQ(TSDB_CODE_SUCCESS,
              tSimpleHashPut(runtime.pGroupReadInfos, &nodeId, sizeof(nodeId), &nodeReads[node], POINTER_BYTES));
  }
  EXPECT_EQ(totalParams, globalParamIndex);
  SSTriggerCalcRequest validation = {};
  validation.isMultiGroupCalc = true;
  validation.pGroupCalcInfos = runtime.pGroupCalcInfos;
  validation.pGroupReadInfos = runtime.pGroupReadInfos;
  validation.pContextPolicy = runtime.pContextPolicy;
  validation.pAncestorContext = runtime.pAncestorContext;
  EXPECT_EQ(TSDB_CODE_SUCCESS, tValidateSTriggerCalcRequest(&validation));
  EXPECT_EQ(TSDB_CODE_SUCCESS, tAdmitStreamContext(runtime.pContextPolicy, runtime.pAncestorContext, true));
  EXPECT_EQ(TSDB_CODE_SUCCESS, tValidateStreamCalcContextForFetch(&runtime, true, false));
  return runtime;
}

TEST(StreamReaderFetchScaleTest, BoundaryInputsDecodeAndPassNodeAdmission) {
  struct BoundaryCase {
    int32_t           params;
    int32_t           nodes;
    ReaderFetchLayout layout;
    int32_t           depth;
  };
  for (const auto &testCase :
       {BoundaryCase{2, 3, ReaderFetchLayout::Even, 1}, BoundaryCase{128, 3, ReaderFetchLayout::Skewed, 3},
        BoundaryCase{128, 3, ReaderFetchLayout::SharedGroup, 3}, BoundaryCase{40960, 30, ReaderFetchLayout::Even, 1}}) {
    SCOPED_TRACE(testCase.params);
    SStreamRuntimeFuncInfo runtime =
        makeReaderFetchScaleRuntime(testCase.params, testCase.nodes, testCase.layout, testCase.depth);
    const int32_t nodeId = 1;
    auto        **reads = static_cast<SArray **>(tSimpleHashGet(runtime.pGroupReadInfos, &nodeId, sizeof(nodeId)));
    ASSERT_NE(reads, nullptr);
    runtime.curNodeId = nodeId;
    runtime.curGrpRead = *reads;
    runtime.curGrpReadOwnership = STREAM_GRP_READ_BORROWED;
    SResFetchReq request = {};
    request.header.vgId = nodeId;
    request.reset = true;
    request.readerGroupMode = true;
    request.readerFetchId = 300;
    request.pStRtFuncInfo = &runtime;
    void   *wire = nullptr;
    int32_t wireLen = 0;
    ASSERT_EQ(TSDB_CODE_SUCCESS, tBuildStreamReaderFetchReq(&request, &wire, &wireLen));
    SResFetchReq decoded = {};
    ASSERT_EQ(TSDB_CODE_SUCCESS, tDeserializeSResFetchReq(wire, wireLen, &decoded));
    ASSERT_NE(decoded.pStRtFuncInfo, nullptr);
    EXPECT_EQ(TSDB_CODE_SUCCESS, stValidateNodeGroupReadBindings(decoded.pStRtFuncInfo, nodeId));
    const auto expected = reader_fetch_benchmark::expectedSelection(
        reader_fetch_benchmark::makeScalePlan(testCase.params, testCase.nodes, testCase.layout), nodeId - 1);
    EXPECT_EQ(expected.first, tSimpleHashGetSize(decoded.pStRtFuncInfo->pGroupCalcInfos));
    EXPECT_EQ(expected.second, reader_fetch_benchmark::paramCount(decoded.pStRtFuncInfo));
    tDestroySResFetchReq(&decoded);
    taosMemoryFree(wire);
    runtime.curGrpRead = nullptr;
    runtime.curGrpReadOwnership = STREAM_GRP_READ_BORROWED;
    tDestroyStRtFuncInfo(&runtime);
  }
}

TEST(StreamReaderFetchBenchmark, DISABLED_Scale) {
  const std::array<int32_t, 4>           params = {2, 128, 4096, 40960};
  const std::array<int32_t, 3>           nodes = {1, 3, 30};
  const std::array<ReaderFetchLayout, 3> layouts = {ReaderFetchLayout::Even, ReaderFetchLayout::Skewed,
                                                    ReaderFetchLayout::SharedGroup};
  const std::array<int32_t, 2>           depths = {1, 3};

  for (int32_t totalParams : params) {
    for (int32_t nodeCount : nodes) {
      for (ReaderFetchLayout layout : layouts) {
        for (int32_t ancestorDepth : depths) {
          SStreamRuntimeFuncInfo runtime = makeReaderFetchScaleRuntime(totalParams, nodeCount, layout, ancestorDepth);
          ASSERT_EQ(TSDB_CODE_SUCCESS, tValidateStreamCalcContextForFetch(&runtime, true, false));
          for (int32_t nodeId = 1; nodeId <= nodeCount; ++nodeId) {
            auto **reads = static_cast<SArray **>(tSimpleHashGet(runtime.pGroupReadInfos, &nodeId, sizeof(nodeId)));
            if (reads == nullptr || taosArrayGetSize(*reads) == 0) {
              reader_fetch_benchmark::emit("admission", "skip", totalParams, nodeCount, layout, ancestorDepth, nodeId,
                                           0, 0, 0, 0, 0, 0, 0);
              continue;
            }
            runtime.curNodeId = nodeId;
            runtime.curGrpRead = *reads;
            runtime.curGrpReadOwnership = STREAM_GRP_READ_BORROWED;
            SResFetchReq request = {};
            request.header.vgId = nodeId;
            request.reset = true;
            request.readerGroupMode = true;
            request.readerFetchId = 500;
            request.pStRtFuncInfo = &runtime;
            void   *wire = nullptr;
            int32_t wireLen = 0;
            ASSERT_EQ(TSDB_CODE_SUCCESS, tBuildStreamReaderFetchReq(&request, &wire, &wireLen));
            SResFetchReq warmup = {};
            ASSERT_EQ(TSDB_CODE_SUCCESS, tDeserializeSResFetchReq(wire, wireLen, &warmup));
            ASSERT_NE(warmup.pStRtFuncInfo, nullptr);
            ASSERT_EQ(TSDB_CODE_SUCCESS, stValidateNodeGroupReadBindings(warmup.pStRtFuncInfo, nodeId));
            tDestroySResFetchReq(&warmup);

            for (int32_t sample = 0; sample < 3; ++sample) {
              SResFetchReq  decoded = {};
              const int64_t decodeNs = reader_fetch_benchmark::elapsedNs(
                  [&] { ASSERT_EQ(TSDB_CODE_SUCCESS, tDeserializeSResFetchReq(wire, wireLen, &decoded)); });
              ASSERT_NE(decoded.pStRtFuncInfo, nullptr);
              const int64_t admissionNs = reader_fetch_benchmark::elapsedNs([&] {
                ASSERT_EQ(TSDB_CODE_SUCCESS, stValidateNodeGroupReadBindings(decoded.pStRtFuncInfo, nodeId));
              });
              reader_fetch_benchmark::emit("admission", "pruned", totalParams, nodeCount, layout, ancestorDepth, nodeId,
                                           sample, tSimpleHashGetSize(decoded.pStRtFuncInfo->pGroupCalcInfos),
                                           reader_fetch_benchmark::paramCount(decoded.pStRtFuncInfo), wireLen, 0,
                                           decodeNs, admissionNs);
              tDestroySResFetchReq(&decoded);
            }
            taosMemoryFree(wire);
            runtime.curGrpRead = nullptr;
            runtime.curGrpReadOwnership = STREAM_GRP_READ_BORROWED;
          }
          tDestroyStRtFuncInfo(&runtime);
        }
      }
    }
  }
}

const SStreamAncestorParamContext *onlyProjectedReaderContext(const SStreamRuntimeFuncInfo &runtime) {
  if (runtime.pAncestorContext == nullptr || taosArrayGetSize(runtime.pAncestorContext->pParamContexts) != 1) {
    return nullptr;
  }
  return static_cast<const SStreamAncestorParamContext *>(taosArrayGet(runtime.pAncestorContext->pParamContexts, 0));
}

char *makeCalcSubplanJson(bool requiresAncestorContext) {
  SSubplan *subplan = nullptr;
  EXPECT_EQ(nodesMakeNode(QUERY_NODE_PHYSICAL_SUBPLAN, reinterpret_cast<SNode **>(&subplan)), TSDB_CODE_SUCCESS);
  if (subplan == nullptr) return nullptr;
  subplan->requiresAncestorContext = requiresAncestorContext;
  EXPECT_EQ(nodesMakeNode(QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN, reinterpret_cast<SNode **>(&subplan->pNode)),
            TSDB_CODE_SUCCESS);

  char   *json = nullptr;
  int32_t length = 0;
  EXPECT_EQ(nodesNodeToString(reinterpret_cast<SNode *>(subplan), false, &json, &length), TSDB_CODE_SUCCESS);
  nodesDestroyNode(reinterpret_cast<SNode *>(subplan));
  return json;
}

struct ScopedReadCalls {
  int32_t hashGet;
  int32_t hashPut;
  int32_t dataCache;
};

ScopedReadCalls gScopedReadCalls = {};
void           *gScopedReadIter = nullptr;
char            gCacheSentinel = 0;

struct CacheReadConcurrencyGate {
  std::mutex              mutex;
  std::condition_variable condition;
  bool                    fetchEntered = false;
  bool                    allowFetch = false;
};

CacheReadConcurrencyGate *gCacheReadConcurrencyGate = nullptr;

class ScopedCacheReadConcurrencyGate {
 public:
  explicit ScopedCacheReadConcurrencyGate(CacheReadConcurrencyGate *gate) {
    EXPECT_EQ(gCacheReadConcurrencyGate, nullptr);
    gCacheReadConcurrencyGate = gate;
  }

  ~ScopedCacheReadConcurrencyGate() { gCacheReadConcurrencyGate = nullptr; }
};

void *countScopedHashGet(SHashObj *, const void *, size_t) {
  ++gScopedReadCalls.hashGet;
  return gScopedReadCalls.hashGet == 1 ? nullptr : &gScopedReadIter;
}

int32_t countScopedHashPut(SHashObj *, const void *, size_t, const void *, size_t) {
  ++gScopedReadCalls.hashPut;
  return TSDB_CODE_SUCCESS;
}

int32_t countScopedDataCache(void *, int64_t, TSKEY, TSKEY, void **pIter) {
  ++gScopedReadCalls.dataCache;
  *pIter = reinterpret_cast<void *>(static_cast<uintptr_t>(0x6001));
  return TSDB_CODE_SUCCESS;
}

int32_t acquireFakeCacheLease(int64_t, int64_t, int64_t, SStreamDataCacheLease **ppLease, void **ppCache) {
  ++gScopedReadCalls.dataCache;
  *ppLease = nullptr;
  *ppCache = &gCacheSentinel;
  return TSDB_CODE_SUCCESS;
}

void releaseFakeCacheLease(SStreamDataCacheLease **ppLease) { *ppLease = nullptr; }

int32_t makeEmptyScopedIterator(void *, const SStreamCacheScope *, TSKEY, TSKEY, void **ppIter) {
  auto *pIter = static_cast<SResultIter *>(taosMemoryCalloc(1, sizeof(SResultIter)));
  if (pIter == nullptr) return terrno;
  pIter->scopedResult = true;
  *ppIter = pIter;
  return TSDB_CODE_SUCCESS;
}

int32_t makeEmptyLegacyIterator(void *, int64_t, TSKEY, TSKEY, void **ppIter) {
  return makeEmptyScopedIterator(nullptr, nullptr, 0, 0, ppIter);
}

int32_t blockConcurrentCacheRead(void **, SSDataBlock **ppBlock) {
  CacheReadConcurrencyGate *gate = gCacheReadConcurrencyGate;
  if (gate == nullptr) return TSDB_CODE_INTERNAL_ERROR;

  std::unique_lock<std::mutex> lock(gate->mutex);
  gate->fetchEntered = true;
  gate->condition.notify_all();
  if (!gate->condition.wait_for(lock, std::chrono::seconds(5), [gate] { return gate->allowFetch; })) {
    return TSDB_CODE_INTERNAL_ERROR;
  }
  *ppBlock = nullptr;
  return TSDB_CODE_SUCCESS;
}

int32_t removeConcurrentCacheReadScope(SHashObj *, const void *, size_t) { return TSDB_CODE_SUCCESS; }

class StreamReaderCacheTest : public ::testing::Test {
 protected:
  void SetUp() override {
    ASSERT_EQ(gStreamMgmt.taskMap, nullptr);
    gStreamMgmt.taskMap = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_ENTRY_LOCK);
    ASSERT_NE(gStreamMgmt.taskMap, nullptr);

    ASSERT_EQ(stCreateCalcDataCacheIterMap(&scopedIters_), TSDB_CODE_SUCCESS);
    realtime_.sessionId = kSessionId;
    realtime_.pCalcDataCacheIters = scopedIters_;

    task_.task.type = STREAM_TRIGGER_TASK;
    task_.task.streamId = kStreamId;
    task_.task.taskId = kTaskId;
    task_.triggerType = STREAM_TRIGGER_COUNT;
    task_.addOptions = STREAM_OPTION_NESTED_WINDOW_PLAN;
    task_.pRealtimeContext = &realtime_;
    SStreamTask *pTask = reinterpret_cast<SStreamTask *>(&task_);
    ASSERT_EQ(taosHashPut(gStreamMgmt.taskMap, &task_.task.streamId,
                          sizeof(task_.task.streamId) + sizeof(task_.task.taskId), &pTask, POINTER_BYTES),
              TSDB_CODE_SUCCESS);

    gScopedReadCalls = {};
    gScopedReadIter = nullptr;
  }

  void TearDown() override {
    const int64_t key[2] = {kStreamId, kTaskId};
    if (gStreamMgmt.taskMap != nullptr) {
      EXPECT_EQ(taosHashRemove(gStreamMgmt.taskMap, key, sizeof(key)), TSDB_CODE_SUCCESS);
      EXPECT_EQ(taosHashGetSize(gStreamMgmt.taskMap), 0);
      taosHashCleanup(gStreamMgmt.taskMap);
      gStreamMgmt.taskMap = nullptr;
    }
    taosHashCleanup(scopedIters_);
    scopedIters_ = nullptr;
  }

  void expectNoScopedRead() {
    EXPECT_EQ(task_.task.entryLock, 0);
    EXPECT_EQ(gScopedReadCalls.hashGet, 0);
    EXPECT_EQ(gScopedReadCalls.hashPut, 0);
    EXPECT_EQ(gScopedReadCalls.dataCache, 0);
  }

  static constexpr int64_t kStreamId = 0x1234;
  static constexpr int64_t kTaskId = 0x5678;
  static constexpr int64_t kSessionId = 0x9abc;

  SStreamTriggerTask       task_ = {};
  SSTriggerRealtimeContext realtime_ = {};
  SHashObj                *scopedIters_ = nullptr;
};

TEST(StreamReaderTest, DeployCopiesRequiresContextPolicyCapability) {
  SStreamReaderTask task = {};
  task.task.undeployCb = releaseStackReaderTask;
  SStreamReaderDeployMsg msg = {};
  msg.msg.calc.execReplica = 1;
  msg.msg.calc.calcScanPlan = makeCalcSubplanJson(true);
  ASSERT_NE(msg.msg.calc.calcScanPlan, nullptr);

  ASSERT_EQ(stReaderTaskDeploy(&task, &msg), TSDB_CODE_SUCCESS);
  ASSERT_NE(task.info, nullptr);
  auto *info = static_cast<SStreamTriggerReaderCalcInfo *>(taosArrayGetP(static_cast<SArray *>(task.info), 0));
  ASSERT_NE(info, nullptr);
  EXPECT_TRUE(info->requiresContextPolicy);

  SStreamReaderTask *taskPtr = &task;
  ASSERT_EQ(stReaderTaskUndeploy(&taskPtr, true), TSDB_CODE_SUCCESS);
  EXPECT_EQ(taskPtr, nullptr);
  taosMemoryFree(msg.msg.calc.calcScanPlan);
}

TEST(StreamReaderTest, CalcSlotsShareTextButKeepIndependentAstAcrossRedeploy) {
  SStreamReaderTask task = {};
  task.task.undeployCb = releaseStackReaderTask;
  for (int round = 0; round < 2; ++round) {
    SStreamReaderDeployMsg msg = {};
    msg.msg.calc.execReplica = 15;
    msg.msg.calc.calcScanPlan = makeCalcSubplanJson(true);
    ASSERT_NE(msg.msg.calc.calcScanPlan, nullptr);
    const std::string original(static_cast<char *>(msg.msg.calc.calcScanPlan));
    ASSERT_EQ(stReaderTaskDeploy(&task, &msg), TSDB_CODE_SUCCESS);
    taosMemoryFreeClear(msg.msg.calc.calcScanPlan);
    auto *slots = static_cast<SArray *>(task.info);
    ASSERT_EQ(taosArrayGetSize(slots), 15);
    auto *first = static_cast<SStreamTriggerReaderCalcInfo *>(taosArrayGetP(slots, 0));
    ASSERT_NE(first, nullptr);
    ASSERT_NE(first->pCalcPlanOwner, nullptr);
    for (int i = 0; i < 15; ++i) {
      auto *info = static_cast<SStreamTriggerReaderCalcInfo *>(taosArrayGetP(slots, i));
      ASSERT_NE(info, nullptr);
      EXPECT_EQ(first->calcScanPlan, info->calcScanPlan);
      EXPECT_EQ(first->pCalcPlanOwner, info->pCalcPlanOwner);
      EXPECT_STREQ(original.c_str(), info->calcScanPlan);
      EXPECT_EQ(info->calcAst, nullptr);
      SNode *parsed = nullptr;
      ASSERT_EQ(nodesStringToNode(info->calcScanPlan, &parsed), TSDB_CODE_SUCCESS);
      ASSERT_NE(parsed, nullptr);
      nodesDestroyNode(parsed);
    }
    auto *second = static_cast<SStreamTriggerReaderCalcInfo *>(taosArrayGetP(slots, 1));
    ASSERT_EQ(stReaderEnsureCalcAst(first), TSDB_CODE_SUCCESS);
    ASSERT_EQ(stReaderEnsureCalcAst(second), TSDB_CODE_SUCCESS);
    ASSERT_NE(first->calcAst, nullptr);
    ASSERT_NE(second->calcAst, nullptr);
    EXPECT_NE(first->calcAst, second->calcAst);
    auto *sameAst = first->calcAst;
    EXPECT_EQ(stReaderEnsureCalcAst(first), TSDB_CODE_SUCCESS);
    EXPECT_EQ(first->calcAst, sameAst);
    first->calcAst->requiresAncestorContext = false;
    EXPECT_TRUE(second->calcAst->requiresAncestorContext);
    for (int i = 2; i < 15; ++i) {
      auto *unused = static_cast<SStreamTriggerReaderCalcInfo *>(taosArrayGetP(slots, i));
      EXPECT_EQ(unused->calcAst, nullptr);
    }
    void *last = taosArrayGetP(slots, 14);
    taosArraySet(slots, 0, &last);
    taosArraySet(slots, 14, &first);
    SStreamReaderTask *taskPtr = &task;
    ASSERT_EQ(stReaderTaskUndeploy(&taskPtr, true), TSDB_CODE_SUCCESS);
    EXPECT_EQ(task.info, nullptr);
  }
}

namespace {
int32_t gCalcParamInitCalls = 0;
SArray *failSecondCalcParamInit(size_t elemSize, size_t initialSize) {
  if (elemSize == sizeof(SSTriggerCalcParam) && ++gCalcParamInitCalls == 2) {
    terrno = TSDB_CODE_OUT_OF_MEMORY;
    return nullptr;
  }
  SArray *result = taosArrayInit(initialSize, elemSize);
  return result;
}

int32_t failLazyCalcParse(const char *, SNode **result) {
  int32_t code = nodesMakeNode(QUERY_NODE_PHYSICAL_SUBPLAN, result);
  if (code != TSDB_CODE_SUCCESS) return code;
  // A failed decoder may have produced a partial tree: ensure it is discarded.
  terrno = TSDB_CODE_OUT_OF_MEMORY;
  return TSDB_CODE_OUT_OF_MEMORY;
}

int32_t returnNonSubplan(const char *, SNode **result) {
  terrno = TSDB_CODE_SUCCESS;
  return nodesMakeNode(QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN, result);
}
}

TEST(StreamReaderTest, CalcPlanSharedOwnerRollsBackAfterPartialDeploy) {
  SStreamReaderTask task = {};
  task.task.undeployCb = releaseStackReaderTask;
  SStreamReaderDeployMsg msg = {};
  msg.msg.calc.execReplica = 15;
  msg.msg.calc.calcScanPlan = makeCalcSubplanJson(true);
  ASSERT_NE(msg.msg.calc.calcScanPlan, nullptr);
  {
    Stub stub;
    gCalcParamInitCalls = 0;
    stub.set(taosArrayInit_s, failSecondCalcParamInit);
    EXPECT_EQ(stReaderTaskDeploy(&task, &msg), TSDB_CODE_OUT_OF_MEMORY);
    EXPECT_EQ(task.info, nullptr);
  }
  ASSERT_EQ(stReaderTaskDeploy(&task, &msg), TSDB_CODE_SUCCESS);
  SStreamReaderTask *taskPtr = &task;
  ASSERT_EQ(stReaderTaskUndeploy(&taskPtr, true), TSDB_CODE_SUCCESS);
  taosMemoryFree(msg.msg.calc.calcScanPlan);
}

TEST(StreamReaderTest, LazyCalcAstFailureIsRetryableAndUnusedSlotsStayEmpty) {
  SStreamReaderTask task = {};
  task.task.undeployCb = releaseStackReaderTask;
  SStreamReaderDeployMsg msg = {};
  msg.msg.calc.execReplica = 15;
  msg.msg.calc.calcScanPlan = makeCalcSubplanJson(true);
  ASSERT_NE(msg.msg.calc.calcScanPlan, nullptr);
  ASSERT_EQ(stReaderTaskDeploy(&task, &msg), TSDB_CODE_SUCCESS);
  taosMemoryFreeClear(msg.msg.calc.calcScanPlan);
  auto *slots = static_cast<SArray *>(task.info);
  auto *info = static_cast<SStreamTriggerReaderCalcInfo *>(taosArrayGetP(slots, 7));
  ASSERT_NE(info, nullptr);
  EXPECT_TRUE(info->requiresContextPolicy);
  {
    Stub stub;
    stub.set(nodesStringToNode, failLazyCalcParse);
    EXPECT_EQ(stReaderEnsureCalcAst(info), TSDB_CODE_OUT_OF_MEMORY);
    EXPECT_EQ(info->calcAst, nullptr);
    EXPECT_EQ(info->pTargetNodeTs, nullptr);
  }
  ASSERT_EQ(stReaderEnsureCalcAst(info), TSDB_CODE_SUCCESS);
  ASSERT_NE(info->calcAst, nullptr);
  EXPECT_TRUE(info->calcAst->requiresAncestorContext);
  for (int i = 0; i < 15; ++i) {
    auto *other = static_cast<SStreamTriggerReaderCalcInfo *>(taosArrayGetP(slots, i));
    if (i != 7) EXPECT_EQ(other->calcAst, nullptr);
  }
  SStreamReaderTask *taskPtr = &task;
  ASSERT_EQ(stReaderTaskUndeploy(&taskPtr, true), TSDB_CODE_SUCCESS);
  EXPECT_EQ(stReaderEnsureCalcAst(nullptr), TSDB_CODE_INVALID_PARA);
  SStreamTriggerReaderCalcInfo empty = {};
  EXPECT_EQ(stReaderEnsureCalcAst(&empty), TSDB_CODE_INVALID_PARA);
}

TEST(StreamReaderTest, DeployRejectsNonSubplanWithSpecificError) {
  SStreamReaderTask task = {};
  task.task.undeployCb = releaseStackReaderTask;
  SStreamReaderDeployMsg msg = {};
  msg.msg.calc.execReplica = 1;
  msg.msg.calc.calcScanPlan = makeCalcSubplanJson(true);
  ASSERT_NE(msg.msg.calc.calcScanPlan, nullptr);
  {
    Stub stub;
    stub.set(nodesStringToNode, returnNonSubplan);
    EXPECT_EQ(stReaderTaskDeploy(&task, &msg), TSDB_CODE_STREAM_NOT_TABLE_SCAN_PLAN);
    EXPECT_EQ(task.info, nullptr);
  }
  taosMemoryFree(msg.msg.calc.calcScanPlan);
}

TEST(StreamReaderTest, ProjectsSingleGroupFirstAndLastAncestorContextsToTemporaryParam) {
  SStreamRuntimeFuncInfo source = {};
  source.pStreamPesudoFuncVals = taosArrayInit_s(sizeof(SSTriggerCalcParam), 2);
  source.groupId = 101;
  ASSERT_NE(source.pStreamPesudoFuncVals, nullptr);
  appendReaderPolicy(&source, source.groupId, 0);
  appendReaderPolicy(&source, source.groupId, 1);
  appendReaderAncestorContext(&source, source.groupId, 0, 1000, 1100);
  appendReaderAncestorContext(&source, source.groupId, 1, 2000, 2100);

  SStreamRuntimeFuncInfo target = {};
  target.pStreamPesudoFuncVals = taosArrayInit_s(sizeof(SSTriggerCalcParam), 1);
  ASSERT_NE(target.pStreamPesudoFuncVals, nullptr);

  ASSERT_EQ(stProjectReaderCalcContext(&source, 7, -1, 0, &target), TSDB_CODE_SUCCESS);
  EXPECT_EQ(target.groupId, source.groupId);
  EXPECT_EQ(target.curIdx, 0);
  ASSERT_EQ(taosArrayGetSize(target.pContextPolicy->pEntries), 1);
  const auto *first = onlyProjectedReaderContext(target);
  ASSERT_NE(first, nullptr);
  EXPECT_EQ(first->paramIndex, 0);
  const auto *firstSnapshot = static_cast<const SWindowAncestorSnapshot *>(taosArrayGet(first->pSnapshots, 0));
  ASSERT_NE(firstSnapshot, nullptr);
  EXPECT_EQ(firstSnapshot->values.window.start, 1100);

  ASSERT_EQ(stProjectReaderCalcContext(&source, 7, -1, 1, &target), TSDB_CODE_SUCCESS);
  const auto *last = onlyProjectedReaderContext(target);
  ASSERT_NE(last, nullptr);
  EXPECT_EQ(last->paramIndex, 0);
  const auto *lastSnapshot = static_cast<const SWindowAncestorSnapshot *>(taosArrayGet(last->pSnapshots, 0));
  ASSERT_NE(lastSnapshot, nullptr);
  EXPECT_EQ(lastSnapshot->values.window.start, 2100);

  tDestroyStreamContextPolicy(&source.pContextPolicy);
  tDestroyStreamAncestorContext(&source.pAncestorContext);
  taosArrayDestroy(source.pStreamPesudoFuncVals);
  tDestroyStreamContextPolicy(&target.pContextPolicy);
  tDestroyStreamAncestorContext(&target.pAncestorContext);
  taosArrayDestroy(target.pStreamPesudoFuncVals);
}

TEST(StreamReaderTest, ProjectsMultiGroupAncestorContextSelectedByReadBinding) {
  SStreamRuntimeFuncInfo source = {};
  source.isMultiGroupCalc = true;
  source.curGrpRead = taosArrayInit_s(sizeof(SSTriggerGroupReadInfo), 2);
  ASSERT_NE(source.curGrpRead, nullptr);
  static_cast<SSTriggerGroupReadInfo *>(taosArrayGet(source.curGrpRead, 0))->gid = 101;
  static_cast<SSTriggerGroupReadInfo *>(taosArrayGet(source.curGrpRead, 1))->gid = 202;
  appendReaderPolicy(&source, 101, 0);
  appendReaderPolicy(&source, 202, 3);
  appendReaderAncestorContext(&source, 101, 0, 1000, 1100);
  appendReaderAncestorContext(&source, 202, 3, 2000, 2100);
  appendReaderBinding(&source, 7, 0, 0);
  appendReaderBinding(&source, 7, 1, 1);

  SStreamRuntimeFuncInfo target = {};
  target.pStreamPesudoFuncVals = taosArrayInit_s(sizeof(SSTriggerCalcParam), 1);
  ASSERT_NE(target.pStreamPesudoFuncVals, nullptr);

  ASSERT_EQ(stProjectReaderCalcContext(&source, 7, 1, -1, &target), TSDB_CODE_SUCCESS);
  EXPECT_EQ(target.groupId, 202);
  EXPECT_EQ(target.curIdx, 0);
  ASSERT_EQ(taosArrayGetSize(target.pContextPolicy->pEntries), 1);
  const auto *entry = static_cast<const SStreamContextPolicyEntry *>(taosArrayGet(target.pContextPolicy->pEntries, 0));
  ASSERT_NE(entry, nullptr);
  EXPECT_EQ(entry->gid, 202);
  EXPECT_EQ(entry->paramIndex, 0);
  const auto *context = onlyProjectedReaderContext(target);
  ASSERT_NE(context, nullptr);
  EXPECT_EQ(context->leafIdentity.gid, 202);
  EXPECT_EQ(context->paramIndex, 0);
  const SStreamAncestorParamContext *indexed = nullptr;
  ASSERT_EQ(tLookupStreamAncestorParam(target.pAncestorContext, 202, 0, &indexed), TSDB_CODE_SUCCESS);
  EXPECT_EQ(indexed, context);
  EXPECT_NE(tLookupStreamAncestorParam(target.pAncestorContext, 202, 3, &indexed), TSDB_CODE_SUCCESS);
  EXPECT_EQ(indexed, nullptr);
  const auto *snapshot = static_cast<const SWindowAncestorSnapshot *>(taosArrayGet(context->pSnapshots, 0));
  ASSERT_NE(snapshot, nullptr);
  EXPECT_EQ(snapshot->values.window.start, 2100);
  ASSERT_EQ(taosArrayGetSize(target.pAncestorContext->pReadScopeBindings), 1);
  const auto *binding =
      static_cast<const SStreamReadScopeBinding *>(taosArrayGet(target.pAncestorContext->pReadScopeBindings, 0));
  ASSERT_NE(binding, nullptr);
  EXPECT_EQ(binding->vgId, 7);
  EXPECT_EQ(binding->readInfoIndex, 1);
  EXPECT_NE(stProjectReaderCalcContext(&source, 8, 1, -1, &target), TSDB_CODE_SUCCESS);

  tDestroyStreamContextPolicy(&source.pContextPolicy);
  tDestroyStreamAncestorContext(&source.pAncestorContext);
  taosArrayDestroy(source.curGrpRead);
  tDestroyStreamContextPolicy(&target.pContextPolicy);
  tDestroyStreamAncestorContext(&target.pAncestorContext);
  taosArrayDestroy(target.pStreamPesudoFuncVals);
}

TEST(StreamReaderBindingTest, ValidatesMultipleGidsForOneActualNode) {
  SStreamRuntimeFuncInfo source = {};
  source.isMultiGroupCalc = true;
  source.addOptions = STREAM_OPTION_NESTED_WINDOW_PLAN;
  source.curGrpRead = taosArrayInit_s(sizeof(SSTriggerGroupReadInfo), 3);
  ASSERT_NE(nullptr, source.curGrpRead);
  static_cast<SSTriggerGroupReadInfo *>(taosArrayGet(source.curGrpRead, 0))->gid = 101;
  static_cast<SSTriggerGroupReadInfo *>(taosArrayGet(source.curGrpRead, 1))->gid = 101;
  static_cast<SSTriggerGroupReadInfo *>(taosArrayGet(source.curGrpRead, 2))->gid = 202;
  source.pGroupCalcInfos = tSimpleHashInit(2, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
  ASSERT_NE(nullptr, source.pGroupCalcInfos);
  tSimpleHashSetFreeFp(source.pGroupCalcInfos, tDestroySSTriggerGroupCalcInfo);
  SSTriggerCalcParam firstParam = {};
  firstParam.wstart = 1000;
  firstParam.wend = 1099;
  SSTriggerGroupCalcInfo firstCalc = {};
  firstCalc.pParams = taosArrayInit(1, sizeof(SSTriggerCalcParam));
  ASSERT_NE(nullptr, firstCalc.pParams);
  ASSERT_NE(nullptr, taosArrayPush(firstCalc.pParams, &firstParam));
  const int64_t firstGid = 101;
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            tSimpleHashPut(source.pGroupCalcInfos, &firstGid, sizeof(firstGid), &firstCalc, sizeof(firstCalc)));
  SSTriggerCalcParam secondParam = {};
  secondParam.wstart = 2000;
  secondParam.wend = 2099;
  SSTriggerGroupCalcInfo secondCalc = {};
  secondCalc.pParams = taosArrayInit(1, sizeof(SSTriggerCalcParam));
  ASSERT_NE(nullptr, secondCalc.pParams);
  ASSERT_NE(nullptr, taosArrayPush(secondCalc.pParams, &secondParam));
  const int64_t otherGid = 202;
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            tSimpleHashPut(source.pGroupCalcInfos, &otherGid, sizeof(otherGid), &secondCalc, sizeof(secondCalc)));
  auto *firstRead = static_cast<SSTriggerGroupReadInfo *>(taosArrayGet(source.curGrpRead, 0));
  auto *secondRead = static_cast<SSTriggerGroupReadInfo *>(taosArrayGet(source.curGrpRead, 1));
  auto *thirdRead = static_cast<SSTriggerGroupReadInfo *>(taosArrayGet(source.curGrpRead, 2));
  firstRead->firstParam = firstRead->lastParam = firstParam;
  secondRead->firstParam = secondRead->lastParam = firstParam;
  thirdRead->firstParam = thirdRead->lastParam = secondParam;
  appendReaderPolicy(&source, 101, 0);
  appendReaderPolicy(&source, 202, 0);
  appendReaderAncestorContext(&source, 101, 0, 1000, 1100);
  appendReaderAncestorContext(&source, 202, 0, 2000, 2100);
  appendReaderBinding(&source, 7, 0, 0);
  appendReaderBinding(&source, 7, 1, 0);
  appendReaderBinding(&source, 7, 2, 1);

  EXPECT_EQ(TSDB_CODE_SUCCESS, stValidateNodeGroupReadBindings(&source, 7));

  taosArrayDestroy(source.curGrpRead);
  tSimpleHashCleanup(source.pGroupCalcInfos);
  tDestroyStreamContextPolicy(&source.pContextPolicy);
  tDestroyStreamAncestorContext(&source.pAncestorContext);
}

TEST(StreamReaderBindingTest, FromTriggerFetchKeepsFullBatchForNodeValidation) {
  SStreamRuntimeFuncInfo runtime = {};
  runtime.isMultiGroupCalc = true;
  runtime.addOptions = STREAM_OPTION_NESTED_WINDOW_PLAN;
  runtime.curNodeId = 7;
  runtime.groupId = 101;
  runtime.curIdx = 0;
  runtime.curGrpRead = taosArrayInit_s(sizeof(SSTriggerGroupReadInfo), 1);
  ASSERT_NE(nullptr, runtime.curGrpRead);
  runtime.curGrpReadOwnership = STREAM_GRP_READ_OWNED_DEEP;
  auto *read = static_cast<SSTriggerGroupReadInfo *>(taosArrayGet(runtime.curGrpRead, 0));
  ASSERT_NE(nullptr, read);
  read->gid = 101;
  read->pTables = taosArrayInit_s(sizeof(uint64_t), 1);
  ASSERT_NE(nullptr, read->pTables);
  const uint64_t uid = 9001;
  ASSERT_NE(nullptr, taosArrayPush(read->pTables, &uid));

  runtime.pGroupCalcInfos = tSimpleHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
  ASSERT_NE(nullptr, runtime.pGroupCalcInfos);
  tSimpleHashSetFreeFp(runtime.pGroupCalcInfos, tDestroySSTriggerGroupCalcInfo);
  SSTriggerGroupCalcInfo calc = {};
  calc.pParams = taosArrayInit(2, sizeof(SSTriggerCalcParam));
  ASSERT_NE(nullptr, calc.pParams);
  SSTriggerCalcParam param = {};
  param.wstart = 1000;
  param.wend = 1099;
  ASSERT_NE(nullptr, taosArrayPush(calc.pParams, &param));
  SSTriggerCalcParam otherParam = {};
  otherParam.wstart = 2000;
  otherParam.wend = 2099;
  ASSERT_NE(nullptr, taosArrayPush(calc.pParams, &otherParam));
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            tSimpleHashPut(runtime.pGroupCalcInfos, &read->gid, sizeof(read->gid), &calc, sizeof(calc)));
  read->firstParam = param;
  read->lastParam = param;
  runtime.pGroupReadInfos = tSimpleHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT));
  ASSERT_NE(nullptr, runtime.pGroupReadInfos);
  tSimpleHashSetFreeFp(runtime.pGroupReadInfos, tDestroySSTriggerGroupReadInfoArray);
  SArray *nodeReads = taosArrayInit(1, sizeof(SSTriggerGroupReadInfo));
  ASSERT_NE(nullptr, nodeReads);
  SSTriggerGroupReadInfo sourceRead = *read;
  sourceRead.pTables = nullptr;
  ASSERT_NE(nullptr, taosArrayPush(nodeReads, &sourceRead));
  const int32_t nodeId = 7;
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            tSimpleHashPut(runtime.pGroupReadInfos, &nodeId, sizeof(nodeId), &nodeReads, POINTER_BYTES));
  SArray *otherNodeReads = taosArrayInit(1, sizeof(SSTriggerGroupReadInfo));
  ASSERT_NE(nullptr, otherNodeReads);
  SSTriggerGroupReadInfo otherRead = sourceRead;
  otherRead.firstParam = otherParam;
  otherRead.lastParam = otherParam;
  ASSERT_NE(nullptr, taosArrayPush(otherNodeReads, &otherRead));
  const int32_t otherNodeId = 8;
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            tSimpleHashPut(runtime.pGroupReadInfos, &otherNodeId, sizeof(otherNodeId), &otherNodeReads, POINTER_BYTES));
  appendReaderPolicy(&runtime, read->gid, 0);
  appendReaderPolicy(&runtime, read->gid, 1);
  appendReaderAncestorContext(&runtime, read->gid, 0, 1000, 1100);
  appendReaderAncestorContext(&runtime, read->gid, 1, 2000, 2100);
  appendReaderBinding(&runtime, 7, 0, 0);
  appendReaderBinding(&runtime, 8, 0, 1);

  SResFetchReq request = {};
  request.header.vgId = 7;
  request.reset = true;
  request.pStRtFuncInfo = &runtime;
  void   *wire = nullptr;
  int32_t wireLen = 0;
  request.readerFetchId = 200;
  ASSERT_EQ(TSDB_CODE_SUCCESS, tBuildStreamReaderFetchReq(&request, &wire, &wireLen));

  SResFetchReq decoded = {};
  ASSERT_EQ(TSDB_CODE_SUCCESS, tDeserializeSResFetchReq(wire, wireLen, &decoded));
  taosMemoryFree(wire);
  ASSERT_NE(nullptr, decoded.pStRtFuncInfo);
  auto *decodedCalc = static_cast<SSTriggerGroupCalcInfo *>(
      tSimpleHashGet(decoded.pStRtFuncInfo->pGroupCalcInfos, &read->gid, sizeof(read->gid)));
  ASSERT_NE(nullptr, decodedCalc);
  EXPECT_EQ(taosArrayGetSize(decodedCalc->pParams), 2);
  EXPECT_EQ(TSDB_CODE_SUCCESS, stValidateNodeGroupReadBindings(decoded.pStRtFuncInfo, 7));
  auto *decodedRead = static_cast<SSTriggerGroupReadInfo *>(taosArrayGet(decoded.pStRtFuncInfo->curGrpRead, 0));
  ASSERT_NE(nullptr, decodedRead);
  --decodedRead->firstParam.wstart;
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, stValidateNodeGroupReadBindings(decoded.pStRtFuncInfo, 7));
  ++decodedRead->firstParam.wstart;
  ++decodedRead->lastParam.wend;
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, stValidateNodeGroupReadBindings(decoded.pStRtFuncInfo, 7));
  --decodedRead->lastParam.wend;
  auto *decodedBinding = static_cast<SStreamReadScopeBinding *>(
      taosArrayGet(decoded.pStRtFuncInfo->pAncestorContext->pReadScopeBindings, 0));
  ASSERT_NE(nullptr, decodedBinding);
  decodedBinding->vgId = 8;
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, stValidateNodeGroupReadBindings(decoded.pStRtFuncInfo, 7));
  decodedBinding->vgId = 7;
  taosArrayDestroy(decodedBinding->scope.lineage.pScopes);
  decodedBinding->scope.lineage.pScopes = nullptr;
  taosArrayRemove(decoded.pStRtFuncInfo->pAncestorContext->pReadScopeBindings, 0);
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, stValidateNodeGroupReadBindings(decoded.pStRtFuncInfo, 7));

  tDestroySResFetchReq(&decoded);
  tDestroyStRtFuncInfo(&runtime);
}

TEST(StreamReaderBindingTest, DecodedRegularNodeValidatesAtAdmissionLimit) {
  constexpr int32_t      kParamCount = STREAM_MULTI_GROUP_CALC_REQ_MAX_WIN_NUM;
  SStreamRuntimeFuncInfo runtime = {};
  runtime.isMultiGroupCalc = true;
  runtime.curGrpRead = taosArrayInit_s(sizeof(SSTriggerGroupReadInfo), 1);
  ASSERT_NE(nullptr, runtime.curGrpRead);
  runtime.curGrpReadOwnership = STREAM_GRP_READ_OWNED_DEEP;
  auto *read = static_cast<SSTriggerGroupReadInfo *>(taosArrayGet(runtime.curGrpRead, 0));
  ASSERT_NE(nullptr, read);
  read->gid = 101;

  runtime.pGroupCalcInfos = tSimpleHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
  ASSERT_NE(nullptr, runtime.pGroupCalcInfos);
  tSimpleHashSetFreeFp(runtime.pGroupCalcInfos, tDestroySSTriggerGroupCalcInfo);
  SSTriggerGroupCalcInfo calc = {};
  calc.pParams = taosArrayInit(kParamCount, sizeof(SSTriggerCalcParam));
  ASSERT_NE(nullptr, calc.pParams);
  for (int32_t i = 0; i < kParamCount; ++i) {
    SSTriggerCalcParam param = {};
    param.wstart = i * 100;
    param.wend = param.wstart + 99;
    ASSERT_NE(nullptr, taosArrayPush(calc.pParams, &param));
  }
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            tSimpleHashPut(runtime.pGroupCalcInfos, &read->gid, sizeof(read->gid), &calc, sizeof(calc)));
  read->firstParam = *static_cast<SSTriggerCalcParam *>(taosArrayGet(calc.pParams, 0));
  read->lastParam = *static_cast<SSTriggerCalcParam *>(taosArrayGet(calc.pParams, kParamCount - 1));

  SResFetchReq request = {};
  request.header.vgId = 7;
  request.pStRtFuncInfo = &runtime;
  const int32_t size = tSerializeSResFetchReq(nullptr, 0, &request, true, true);
  ASSERT_GT(size, 0);
  std::vector<uint8_t> bytes(size);
  ASSERT_EQ(size, tSerializeSResFetchReq(bytes.data(), bytes.size(), &request, true, true));

  SResFetchReq decoded = {};
  ASSERT_EQ(TSDB_CODE_SUCCESS, tDeserializeSResFetchReq(bytes.data(), bytes.size(), &decoded));
  ASSERT_NE(nullptr, decoded.pStRtFuncInfo);
  EXPECT_EQ(nullptr, decoded.pStRtFuncInfo->pGroupReadInfos);
  EXPECT_EQ(TSDB_CODE_SUCCESS, stValidateNodeGroupReadBindings(decoded.pStRtFuncInfo, 7));

  SSTriggerCalcParam excess = {};
  excess.wstart = kParamCount * 100LL;
  excess.wend = excess.wstart + 99;
  ASSERT_NE(nullptr, taosArrayPush(calc.pParams, &excess));
  read->lastParam = excess;
  const int32_t oversizedSize = tSerializeSResFetchReq(nullptr, 0, &request, true, true);
  ASSERT_GT(oversizedSize, 0);
  std::vector<uint8_t> oversizedBytes(oversizedSize);
  ASSERT_EQ(oversizedSize, tSerializeSResFetchReq(oversizedBytes.data(), oversizedBytes.size(), &request, true, true));
  SResFetchReq oversized = {};
  ASSERT_EQ(TSDB_CODE_SUCCESS, tDeserializeSResFetchReq(oversizedBytes.data(), oversizedBytes.size(), &oversized));
  ASSERT_NE(nullptr, oversized.pStRtFuncInfo);
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, stValidateNodeGroupReadBindings(oversized.pStRtFuncInfo, 7));

  tDestroySResFetchReq(&oversized);
  tDestroySResFetchReq(&decoded);
  tDestroyStRtFuncInfo(&runtime);
}

TEST(StreamReaderBindingTest, DecodedRegularNodeRejectsZeroParamCalcGroup) {
  SStreamRuntimeFuncInfo runtime = {};
  runtime.isMultiGroupCalc = true;
  runtime.curGrpRead = taosArrayInit_s(sizeof(SSTriggerGroupReadInfo), 1);
  ASSERT_NE(nullptr, runtime.curGrpRead);
  runtime.curGrpReadOwnership = STREAM_GRP_READ_OWNED_DEEP;
  auto *read = static_cast<SSTriggerGroupReadInfo *>(taosArrayGet(runtime.curGrpRead, 0));
  ASSERT_NE(nullptr, read);
  read->gid = 101;

  runtime.pGroupCalcInfos = tSimpleHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
  ASSERT_NE(nullptr, runtime.pGroupCalcInfos);
  tSimpleHashSetFreeFp(runtime.pGroupCalcInfos, tDestroySSTriggerGroupCalcInfo);
  SSTriggerGroupCalcInfo calc = {};
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            tSimpleHashPut(runtime.pGroupCalcInfos, &read->gid, sizeof(read->gid), &calc, sizeof(calc)));

  SResFetchReq request = {};
  request.header.vgId = 7;
  request.pStRtFuncInfo = &runtime;
  const int32_t size = tSerializeSResFetchReq(nullptr, 0, &request, true, true);
  ASSERT_GT(size, 0);
  std::vector<uint8_t> bytes(size);
  ASSERT_EQ(size, tSerializeSResFetchReq(bytes.data(), bytes.size(), &request, true, true));

  SResFetchReq decoded = {};
  ASSERT_EQ(TSDB_CODE_SUCCESS, tDeserializeSResFetchReq(bytes.data(), bytes.size(), &decoded));
  ASSERT_NE(nullptr, decoded.pStRtFuncInfo);
  const auto *decodedCalc = static_cast<const SSTriggerGroupCalcInfo *>(
      tSimpleHashGet(decoded.pStRtFuncInfo->pGroupCalcInfos, &read->gid, sizeof(read->gid)));
  ASSERT_NE(nullptr, decodedCalc);
  EXPECT_EQ(nullptr, decodedCalc->pParams);
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, stValidateNodeGroupReadBindings(decoded.pStRtFuncInfo, 7));

  tDestroySResFetchReq(&decoded);
  tDestroyStRtFuncInfo(&runtime);
}

TEST(StreamReaderBindingTest, RejectsWrongNodeDuplicateBindingAndUnknownGid) {
  SStreamRuntimeFuncInfo source = {};
  source.isMultiGroupCalc = true;
  source.addOptions = STREAM_OPTION_NESTED_WINDOW_PLAN;
  source.curGrpRead = taosArrayInit_s(sizeof(SSTriggerGroupReadInfo), 1);
  ASSERT_NE(nullptr, source.curGrpRead);
  static_cast<SSTriggerGroupReadInfo *>(taosArrayGet(source.curGrpRead, 0))->gid = 101;
  source.pGroupCalcInfos = tSimpleHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
  ASSERT_NE(nullptr, source.pGroupCalcInfos);
  tSimpleHashSetFreeFp(source.pGroupCalcInfos, tDestroySSTriggerGroupCalcInfo);
  SSTriggerCalcParam param = {};
  param.wstart = 1000;
  param.wend = 1099;
  SSTriggerGroupCalcInfo calc = {};
  calc.pParams = taosArrayInit(1, sizeof(SSTriggerCalcParam));
  ASSERT_NE(nullptr, calc.pParams);
  ASSERT_NE(nullptr, taosArrayPush(calc.pParams, &param));
  const int64_t gid = 101;
  ASSERT_EQ(TSDB_CODE_SUCCESS, tSimpleHashPut(source.pGroupCalcInfos, &gid, sizeof(gid), &calc, sizeof(calc)));
  auto *read = static_cast<SSTriggerGroupReadInfo *>(taosArrayGet(source.curGrpRead, 0));
  read->firstParam = read->lastParam = param;
  appendReaderPolicy(&source, gid, 0);
  appendReaderAncestorContext(&source, gid, 0, 1000, 1100);
  appendReaderBinding(&source, 8, 0, 0);

  EXPECT_EQ(TSDB_CODE_INVALID_PARA, stValidateNodeGroupReadBindings(&source, 7));
  appendReaderBinding(&source, 7, 0, 0);
  EXPECT_EQ(TSDB_CODE_SUCCESS, stValidateNodeGroupReadBindings(&source, 7));
  appendReaderBinding(&source, 7, 0, 0);
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, stValidateNodeGroupReadBindings(&source, 7));
  static_cast<SSTriggerGroupReadInfo *>(taosArrayGet(source.curGrpRead, 0))->gid = 999;
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, stValidateNodeGroupReadBindings(&source, 7));

  taosArrayDestroy(source.curGrpRead);
  tSimpleHashCleanup(source.pGroupCalcInfos);
  tDestroyStreamContextPolicy(&source.pContextPolicy);
  tDestroyStreamAncestorContext(&source.pAncestorContext);
}

TEST(StreamReaderBindingTest, OneBindingMayCoverSameLineageFirstAndLastParams) {
  SStreamRuntimeFuncInfo source = {};
  source.isMultiGroupCalc = true;
  source.addOptions = STREAM_OPTION_NESTED_WINDOW_PLAN;
  source.curGrpRead = taosArrayInit_s(sizeof(SSTriggerGroupReadInfo), 1);
  ASSERT_NE(nullptr, source.curGrpRead);
  static_cast<SSTriggerGroupReadInfo *>(taosArrayGet(source.curGrpRead, 0))->gid = 101;
  source.pGroupCalcInfos = tSimpleHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
  ASSERT_NE(nullptr, source.pGroupCalcInfos);
  SSTriggerGroupCalcInfo calc = {};
  const int64_t          gid = 101;
  ASSERT_EQ(TSDB_CODE_SUCCESS, tSimpleHashPut(source.pGroupCalcInfos, &gid, sizeof(gid), &calc, sizeof(calc)));
  appendReaderPolicy(&source, gid, 0);
  appendReaderPolicy(&source, gid, 1);
  appendReaderAncestorContext(&source, gid, 0, 1000, 1100);
  appendReaderAncestorContext(&source, gid, 1, 1000, 1200);
  appendReaderBinding(&source, 7, 0, 0);

  SStreamRuntimeFuncInfo target = {};
  target.pStreamPesudoFuncVals = taosArrayInit_s(sizeof(SSTriggerCalcParam), 1);
  ASSERT_NE(nullptr, target.pStreamPesudoFuncVals);
  EXPECT_EQ(TSDB_CODE_SUCCESS, stProjectReaderCalcContext(&source, 7, 0, -1, &target));
  EXPECT_EQ(gid, target.groupId);
  ASSERT_NE(nullptr, target.pContextPolicy);
  EXPECT_EQ(0, static_cast<SStreamContextPolicyEntry *>(taosArrayGet(target.pContextPolicy->pEntries, 0))->paramIndex);
  const auto *projected = onlyProjectedReaderContext(target);
  ASSERT_NE(nullptr, projected);
  const auto *snapshot = static_cast<const SWindowAncestorSnapshot *>(taosArrayGet(projected->pSnapshots, 0));
  ASSERT_NE(nullptr, snapshot);
  EXPECT_EQ(1100, snapshot->values.window.start);

  taosArrayDestroy(source.curGrpRead);
  tSimpleHashCleanup(source.pGroupCalcInfos);
  tDestroyStreamContextPolicy(&source.pContextPolicy);
  tDestroyStreamAncestorContext(&source.pAncestorContext);
  tDestroyStreamContextPolicy(&target.pContextPolicy);
  tDestroyStreamAncestorContext(&target.pAncestorContext);
  taosArrayDestroy(target.pStreamPesudoFuncVals);
}

TEST(StreamReaderTest, MultiGroupReadWithoutAncestorBindingKeepsLeafOnlyTemporaryContext) {
  SStreamRuntimeFuncInfo source = {};
  source.isMultiGroupCalc = true;
  source.curNodeId = 0;
  source.curGrpRead = taosArrayInit_s(sizeof(SSTriggerGroupReadInfo), 2);
  ASSERT_NE(source.curGrpRead, nullptr);
  static_cast<SSTriggerGroupReadInfo *>(taosArrayGet(source.curGrpRead, 0))->gid = 101;
  static_cast<SSTriggerGroupReadInfo *>(taosArrayGet(source.curGrpRead, 1))->gid = 202;
  appendReaderNonePolicy(&source, 101, 0);
  appendReaderPolicy(&source, 202, 0);
  appendReaderAncestorContext(&source, 202, 0, 2000, 2100);
  appendReaderBinding(&source, 7, 1, 0);

  SStreamRuntimeFuncInfo target = {};
  target.pStreamPesudoFuncVals = taosArrayInit_s(sizeof(SSTriggerCalcParam), 1);
  ASSERT_NE(target.pStreamPesudoFuncVals, nullptr);

  ASSERT_EQ(stProjectReaderCalcContext(&source, 7, 0, -1, &target), TSDB_CODE_SUCCESS);
  EXPECT_EQ(target.groupId, 101);
  EXPECT_EQ(target.curIdx, 0);
  EXPECT_EQ(target.pContextPolicy, nullptr);
  EXPECT_EQ(target.pAncestorContext, nullptr);

  tDestroyStreamContextPolicy(&source.pContextPolicy);
  tDestroyStreamAncestorContext(&source.pAncestorContext);
  taosArrayDestroy(source.curGrpRead);
  taosArrayDestroy(target.pStreamPesudoFuncVals);
}

TEST(StreamReaderTest, ProjectsSameReadInfoIndexIndependentlyForEachActualNode) {
  SStreamRuntimeFuncInfo source = {};
  source.isMultiGroupCalc = true;
  source.curGrpRead = taosArrayInit_s(sizeof(SSTriggerGroupReadInfo), 1);
  ASSERT_NE(source.curGrpRead, nullptr);
  auto *currentRead = static_cast<SSTriggerGroupReadInfo *>(taosArrayGet(source.curGrpRead, 0));
  ASSERT_NE(currentRead, nullptr);
  currentRead->gid = 101;
  appendReaderPolicy(&source, 101, 0);
  appendReaderPolicy(&source, 202, 0);
  appendReaderAncestorContext(&source, 101, 0, 1000, 1100);
  appendReaderAncestorContext(&source, 202, 0, 2000, 2100);
  appendReaderBinding(&source, 7, 0, 0);
  appendReaderBinding(&source, 8, 0, 1);

  SStreamRuntimeFuncInfo target = {};
  target.pStreamPesudoFuncVals = taosArrayInit_s(sizeof(SSTriggerCalcParam), 1);
  ASSERT_NE(target.pStreamPesudoFuncVals, nullptr);

  int32_t code = stProjectReaderCalcContext(&source, 7, 0, -1, &target);
  EXPECT_EQ(code, TSDB_CODE_SUCCESS);
  if (code == TSDB_CODE_SUCCESS) {
    EXPECT_EQ(target.groupId, 101);
    const auto *context = onlyProjectedReaderContext(target);
    ASSERT_NE(context, nullptr);
    EXPECT_EQ(context->leafIdentity.gid, 101);
  }

  currentRead->gid = 202;
  code = stProjectReaderCalcContext(&source, 8, 0, -1, &target);
  EXPECT_EQ(code, TSDB_CODE_SUCCESS);
  if (code == TSDB_CODE_SUCCESS) {
    EXPECT_EQ(target.groupId, 202);
    const auto *context = onlyProjectedReaderContext(target);
    ASSERT_NE(context, nullptr);
    EXPECT_EQ(context->leafIdentity.gid, 202);
  }

  tDestroyStreamContextPolicy(&source.pContextPolicy);
  tDestroyStreamAncestorContext(&source.pAncestorContext);
  taosArrayDestroy(source.curGrpRead);
  tDestroyStreamContextPolicy(&target.pContextPolicy);
  tDestroyStreamAncestorContext(&target.pAncestorContext);
  taosArrayDestroy(target.pStreamPesudoFuncVals);
}

TEST(StreamReaderTest, RejectsAncestorDependencyWithoutBindingForActualNode) {
  SStreamRuntimeFuncInfo source = {};
  source.isMultiGroupCalc = true;
  source.curGrpRead = taosArrayInit_s(sizeof(SSTriggerGroupReadInfo), 1);
  ASSERT_NE(source.curGrpRead, nullptr);
  static_cast<SSTriggerGroupReadInfo *>(taosArrayGet(source.curGrpRead, 0))->gid = 101;
  appendReaderPolicy(&source, 101, 0);
  appendReaderAncestorContext(&source, 101, 0, 1000, 1100);

  SStreamRuntimeFuncInfo target = {};
  target.pStreamPesudoFuncVals = taosArrayInit_s(sizeof(SSTriggerCalcParam), 1);
  ASSERT_NE(target.pStreamPesudoFuncVals, nullptr);

  EXPECT_NE(stProjectReaderCalcContext(&source, 7, 0, -1, &target), TSDB_CODE_SUCCESS);

  tDestroyStreamContextPolicy(&source.pContextPolicy);
  tDestroyStreamAncestorContext(&source.pAncestorContext);
  taosArrayDestroy(source.curGrpRead);
  taosArrayDestroy(target.pStreamPesudoFuncVals);
}

TEST_F(StreamReaderCacheTest, NestedMissingPolicyRejectsBeforeScopedRead) {
  Stub scopedReadStubs;
  scopedReadStubs.set(taosHashGet, countScopedHashGet);
  scopedReadStubs.set(taosHashPut, countScopedHashPut);
  scopedReadStubs.set(getStreamDataCache, countScopedDataCache);

  SStreamCacheReadInfo readInfo = {};
  readInfo.taskInfo.streamId = kStreamId;
  readInfo.taskInfo.taskId = kTaskId;
  readInfo.taskInfo.sessionId = kSessionId;
  readInfo.gid = 101;
  readInfo.start = 100;
  readInfo.end = 199;
  bool finished = false;
  EXPECT_EQ(stRunnerFetchDataFromCache(&readInfo, &finished), TSDB_CODE_INVALID_PARA);
  EXPECT_EQ(readInfo.pBlock, nullptr);
  expectNoScopedRead();
}

TEST_F(StreamReaderCacheTest, NestedAncestorPolicyWithoutContextRejectsBeforeScopedRead) {
  SStreamContextPolicy policy = {};
  policy.pEntries = taosArrayInit(1, sizeof(SStreamContextPolicyEntry));
  ASSERT_NE(policy.pEntries, nullptr);
  SStreamContextPolicyEntry entry = {};
  entry.gid = 101;
  entry.paramIndex = 0;
  entry.contextPolicy = STREAM_CONTEXT_POLICY_ANCESTOR;
  ASSERT_NE(taosArrayPush(policy.pEntries, &entry), nullptr);

  Stub scopedReadStubs;
  scopedReadStubs.set(taosHashGet, countScopedHashGet);
  scopedReadStubs.set(taosHashPut, countScopedHashPut);
  scopedReadStubs.set(getStreamDataCache, countScopedDataCache);

  SStreamCacheReadInfo readInfo = {};
  readInfo.taskInfo.streamId = kStreamId;
  readInfo.taskInfo.taskId = kTaskId;
  readInfo.taskInfo.sessionId = kSessionId;
  readInfo.gid = 101;
  readInfo.start = 100;
  readInfo.end = 199;
  readInfo.pContextPolicy = &policy;
  bool finished = false;
  EXPECT_EQ(stRunnerFetchDataFromCache(&readInfo, &finished), TSDB_CODE_INVALID_PARA);
  EXPECT_EQ(readInfo.pBlock, nullptr);
  expectNoScopedRead();

  taosArrayDestroy(policy.pEntries);
}

TEST_F(StreamReaderCacheTest, NestedTaskRejectsLegacyScopeBeforeCacheRead) {
  SStreamContextPolicy policy = {};
  policy.pEntries = taosArrayInit(1, sizeof(SStreamContextPolicyEntry));
  ASSERT_NE(policy.pEntries, nullptr);

  Stub cacheStubs;
  cacheStubs.set(acquireStreamDataCacheLease, acquireFakeCacheLease);
  cacheStubs.set(releaseStreamDataCacheLease, releaseFakeCacheLease);
  cacheStubs.set(getStreamDataCache, makeEmptyLegacyIterator);

  SStreamCacheReadInfo readInfo = {};
  readInfo.taskInfo.streamId = kStreamId;
  readInfo.taskInfo.taskId = kTaskId;
  readInfo.taskInfo.sessionId = kSessionId;
  readInfo.gid = 101;
  readInfo.start = 100;
  readInfo.end = 199;
  readInfo.pContextPolicy = &policy;
  readInfo.cacheScope.gid = readInfo.gid;
  readInfo.hasCacheScope = true;
  bool finished = false;

  EXPECT_EQ(TSDB_CODE_INVALID_PARA, stRunnerFetchDataFromCache(&readInfo, &finished));
  EXPECT_EQ(0, gScopedReadCalls.dataCache);
  EXPECT_EQ(0, taosHashGetSize(scopedIters_));
  taosArrayDestroy(policy.pEntries);
}

TEST_F(StreamReaderCacheTest, NestedTaskRejectsPreboundPopulatedScopeWithoutRuntime) {
  SStreamContextPolicy policy = {};
  policy.pEntries = taosArrayInit(1, sizeof(SStreamContextPolicyEntry));
  ASSERT_NE(policy.pEntries, nullptr);
  SStreamCacheScope scope = {};
  scope.gid = 101;
  scope.lineage.pScopes = taosArrayInit(1, sizeof(SScopeInstanceId));
  ASSERT_NE(scope.lineage.pScopes, nullptr);
  SScopeInstanceId scopeId = {};
  scopeId.layerIndex = 0;
  scopeId.triggerType = WINDOW_TYPE_INTERVAL;
  scopeId.openingTs = 100;
  scopeId.nativeDiscriminator = 7;
  ASSERT_NE(taosArrayPush(scope.lineage.pScopes, &scopeId), nullptr);

  Stub cacheStubs;
  cacheStubs.set(acquireStreamDataCacheLease, acquireFakeCacheLease);
  cacheStubs.set(releaseStreamDataCacheLease, releaseFakeCacheLease);
  cacheStubs.set(getStreamDataCacheScoped, makeEmptyScopedIterator);

  SStreamCacheReadInfo readInfo = {};
  readInfo.taskInfo.streamId = kStreamId;
  readInfo.taskInfo.taskId = kTaskId;
  readInfo.taskInfo.sessionId = kSessionId;
  readInfo.gid = scope.gid;
  readInfo.start = 100;
  readInfo.end = 199;
  readInfo.pContextPolicy = &policy;
  readInfo.cacheScope = scope;
  readInfo.hasCacheScope = true;
  bool finished = false;

  EXPECT_EQ(TSDB_CODE_INVALID_PARA, stRunnerFetchDataFromCache(&readInfo, &finished));
  EXPECT_FALSE(finished);
  EXPECT_EQ(nullptr, readInfo.pBlock);
  EXPECT_EQ(0, taosHashGetSize(scopedIters_));

  taosArrayDestroy(scope.lineage.pScopes);
  taosArrayDestroy(policy.pEntries);
}

TEST_F(StreamReaderCacheTest, ConcurrentExactScopeCleanupWaitsForActiveFetch) {
  SStreamRuntimeFuncInfo runtime = {};
  runtime.groupId = 101;
  runtime.addOptions = STREAM_OPTION_NESTED_WINDOW_PLAN;
  appendReaderPolicy(&runtime, runtime.groupId, 0);
  appendReaderAncestorContext(&runtime, runtime.groupId, 0, 1000, 1100);
  SStreamCacheReadInfo   readInfo = {};
  readInfo.taskInfo.streamId = kStreamId;
  readInfo.taskInfo.taskId = kTaskId;
  readInfo.taskInfo.sessionId = kSessionId;
  readInfo.gid = runtime.groupId;
  readInfo.start = 100;
  readInfo.end = 199;
  readInfo.pRuntime = &runtime;

  CacheReadConcurrencyGate       gate;
  ScopedCacheReadConcurrencyGate scopedGate(&gate);
  Stub                           cacheStubs;
  cacheStubs.set(acquireStreamDataCacheLease, acquireFakeCacheLease);
  cacheStubs.set(getStreamDataCacheScoped, makeEmptyScopedIterator);
  cacheStubs.set(getNextStreamDataCache, blockConcurrentCacheRead);
  cacheStubs.set(taosHashRemove, removeConcurrentCacheReadScope);

  auto fetch = std::async(std::launch::async, [&readInfo] {
    bool finished = false;
    return stRunnerFetchDataFromCache(&readInfo, &finished);
  });
  {
    std::unique_lock<std::mutex> lock(gate.mutex);
    ASSERT_TRUE(gate.condition.wait_for(lock, std::chrono::seconds(5), [&gate] { return gate.fetchEntered; }));
  }

  auto cleanup = std::async(std::launch::async, [&readInfo] { return stRemoveStreamCacheReadScope(&readInfo); });
  EXPECT_EQ(cleanup.wait_for(std::chrono::milliseconds(200)), std::future_status::timeout);

  {
    std::lock_guard<std::mutex> lock(gate.mutex);
    gate.allowFetch = true;
  }
  gate.condition.notify_all();

  ASSERT_EQ(fetch.wait_for(std::chrono::seconds(5)), std::future_status::ready);
  EXPECT_EQ(fetch.get(), TSDB_CODE_SUCCESS);
  ASSERT_EQ(cleanup.wait_for(std::chrono::seconds(5)), std::future_status::ready);
  EXPECT_EQ(cleanup.get(), TSDB_CODE_SUCCESS);
  stClearStreamCacheReadScope(&readInfo);
  tDestroyStreamContextPolicy(&runtime.pContextPolicy);
  tDestroyStreamAncestorContext(&runtime.pAncestorContext);
}

}  // namespace

int main(int argc, char **argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}

namespace {
int     readerGroupEnableCalls;
bool    readerGroupEnableRequested;
bool    readerGroupEnableSupported;
int32_t readerGroupEnableCode;
int32_t readerGroupEnableStub(qTaskInfo_t, bool requested, bool *enabled) {
  ++readerGroupEnableCalls;
  readerGroupEnableRequested = requested;
  *enabled = requested && readerGroupEnableSupported && readerGroupEnableCode == 0;
  return readerGroupEnableCode;
}
}  // namespace

TEST(StreamReaderGroupModeTest, ResetDecidesAndContinuationRetainsCapability) {
  Stub stub;
  stub.set(qEnableReaderGroupOutput, readerGroupEnableStub);
  readerGroupEnableCalls = 0;
  readerGroupEnableSupported = true;
  readerGroupEnableCode = 0;
  SStreamTriggerReaderCalcInfo calc = {};
  SResFetchReq                 req = {};
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, stReaderSetGroupOutputMode(&calc, &req));
  req.reset = true;
  req.readerGroupMode = true;
  ASSERT_EQ(0, stReaderSetGroupOutputMode(&calc, &req));
  EXPECT_TRUE(calc.readerGroupAccepted);
  EXPECT_EQ(1, readerGroupEnableCalls);
  req.reset = false;
  ASSERT_EQ(0, stReaderSetGroupOutputMode(&calc, &req));
  EXPECT_TRUE(calc.readerGroupAccepted);
  EXPECT_EQ(1, readerGroupEnableCalls);
  req.readerGroupMode = false;
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, stReaderSetGroupOutputMode(&calc, &req));
  EXPECT_TRUE(calc.readerGroupAccepted);
  req.reset = true;
  ASSERT_EQ(0, stReaderSetGroupOutputMode(&calc, &req));
  EXPECT_FALSE(calc.readerGroupAccepted);
  EXPECT_FALSE(readerGroupEnableRequested);
}

TEST(StreamReaderGroupModeTest, UnsupportedFallbackAndResetFailureDoNotClaimGroupedOutput) {
  Stub stub;
  stub.set(qEnableReaderGroupOutput, readerGroupEnableStub);
  readerGroupEnableCalls = 0;
  readerGroupEnableSupported = false;
  readerGroupEnableCode = 0;
  SStreamTriggerReaderCalcInfo calc = {};
  SResFetchReq                 req = {};
  req.reset = true;
  req.readerGroupMode = true;
  ASSERT_EQ(0, stReaderSetGroupOutputMode(&calc, &req));
  EXPECT_FALSE(calc.readerGroupAccepted);
  req.reset = false;
  ASSERT_EQ(0, stReaderSetGroupOutputMode(&calc, &req));
  EXPECT_EQ(1, readerGroupEnableCalls);
  req.reset = true;
  readerGroupEnableSupported = true;
  readerGroupEnableCode = TSDB_CODE_OUT_OF_MEMORY;
  EXPECT_EQ(TSDB_CODE_OUT_OF_MEMORY, stReaderSetGroupOutputMode(&calc, &req));
  EXPECT_FALSE(calc.readerGroupAccepted);
  EXPECT_FALSE(calc.readerGroupModeSet);
  req.reset = false;
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, stReaderSetGroupOutputMode(&calc, &req));
}

TEST(StreamReaderGroupModeTest, ReleasedParamsRetainParameterizedContinuation) {
  SStreamTriggerReaderCalcInfo calc = {};
  SResFetchReq req = {};
  calc.readerParamsReleased = true;
  calc.readerGroupModeSet = true;
  ASSERT_EQ(TSDB_CODE_SUCCESS, stReaderSetGroupOutputMode(&calc, &req));
  EXPECT_TRUE(stReaderCanSkipReleasedParams(&calc, &req));

  SOperatorParam param = {};
  req.pOpParam = &param;
  ASSERT_EQ(TSDB_CODE_SUCCESS, stReaderSetGroupOutputMode(&calc, &req));
  EXPECT_FALSE(stReaderCanSkipReleasedParams(&calc, &req));

  stReaderRecordFetchResult(&calc, true);
  req.pOpParam = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, stReaderSetGroupOutputMode(&calc, &req));
  EXPECT_FALSE(stReaderCanSkipReleasedParams(&calc, &req));

  stReaderRecordFetchResult(&calc, false);
  EXPECT_TRUE(stReaderCanSkipReleasedParams(&calc, &req));
}

TEST(StreamReaderFetchStateTest, StaleContinuationPreservesReplacement) {
  SStreamTriggerReaderCalcInfo calc = {};
  SStreamRuntimeFuncInfo       runtime = {};
  runtime.isMultiGroupCalc = true;
  runtime.streamGen = 12;
  runtime.sessionId = 1;
  SResFetchReq request = {};
  request.readerFetchId = 200;
  request.queryId = 11;
  request.taskId = 22;
  request.execId = 3;
  request.pStRtFuncInfo = &runtime;
  stReaderCaptureFetchState(&calc.fetchState, &request, 8);
  request.readerFetchId = 100;
  EXPECT_EQ(stReaderCheckFetchContinuation(&calc, &request, 8), TSDB_CODE_INVALID_MSG);
  EXPECT_EQ(calc.fetchState.id, 200);
  request.readerFetchId = 200;
  EXPECT_EQ(stReaderCheckFetchContinuation(&calc, &request, 8), TSDB_CODE_SUCCESS);
  stReaderInvalidateFetchState(&calc);
  EXPECT_TRUE(calc.fetchState.enabled);
  EXPECT_EQ(stReaderCheckFetchContinuation(&calc, &request, 8), TSDB_CODE_INVALID_MSG);
}

TEST(StreamReaderFetchStateTest, DimensionBatchIdentityAndThinContinuation) {
  SStreamTriggerReaderCalcInfo calc = {};
  SStreamRuntimeFuncInfo       runtime = {};
  runtime.isMultiGroupCalc = true;
  runtime.streamGen = 12;
  runtime.sessionId = 3;
  SResFetchReq request = {};
  request.reset = true;
  request.readerFetchId = 205;
  request.queryId = 11;
  request.taskId = 22;
  request.execId = 4;
  request.readerGroupMode = true;
  request.readerDimensionBatch = true;
  request.pStRtFuncInfo = &runtime;
  stReaderCaptureFetchState(&calc.fetchState, &request, 8);
  request.reset = false;
  ASSERT_EQ(TSDB_CODE_SUCCESS, stReaderCheckFetchContinuation(&calc, &request, 8));
  const SStreamReaderFetchState snapshot = calc.fetchState;
  for (int field = 0; field < 9; ++field) {
    SCOPED_TRACE(field);
    SResFetchReq           changed = request;
    SStreamRuntimeFuncInfo changedRuntime = runtime;
    changed.pStRtFuncInfo = &changedRuntime;
    int node = 8;
    switch (field) {
      case 0:
        ++changed.queryId;
        break;
      case 1:
        ++changed.taskId;
        break;
      case 2:
        ++changed.execId;
        break;
      case 3:
        ++node;
        break;
      case 4:
        ++changedRuntime.streamGen;
        break;
      case 5:
        ++changedRuntime.sessionId;
        break;
      case 6:
        ++changed.readerFetchId;
        break;
      case 7:
        changed.readerGroupMode = false;
        break;
      case 8:
        changed.readerDimensionBatch = false;
        break;
    }
    EXPECT_EQ(TSDB_CODE_INVALID_MSG, stReaderCheckFetchContinuation(&calc, &changed, node));
    EXPECT_EQ(0, memcmp(&snapshot, &calc.fetchState, sizeof(snapshot)));
  }
  SStreamContextPolicy unexpected = {};
  runtime.pContextPolicy = &unexpected;
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, stReaderCheckFetchContinuation(&calc, &request, 8));
  EXPECT_EQ(0, memcmp(&snapshot, &calc.fetchState, sizeof(snapshot)));
  runtime.pContextPolicy = nullptr;
  SArray *params = taosArrayInit_s(sizeof(SSTriggerCalcParam), 1);
  ASSERT_NE(nullptr, params);
  SSTriggerGroupCalcInfo group = {};
  group.pParams = params;
  SSHashObj *groups = tSimpleHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
  ASSERT_NE(nullptr, groups);
  const int64_t gid = 1000;
  ASSERT_EQ(TSDB_CODE_SUCCESS, tSimpleHashPut(groups, &gid, sizeof(gid), &group, sizeof(group)));
  runtime.pGroupCalcInfos = groups;
  void   *smallWire = nullptr;
  int32_t smallBytes = 0;
  ASSERT_EQ(TSDB_CODE_SUCCESS, tBuildStreamReaderFetchReq(&request, &smallWire, &smallBytes));
  SArray *largeParams = taosArrayInit_s(sizeof(SSTriggerCalcParam), 40960);
  ASSERT_NE(nullptr, largeParams);
  auto *storedGroup = static_cast<SSTriggerGroupCalcInfo *>(tSimpleHashGet(groups, &gid, sizeof(gid)));
  ASSERT_NE(nullptr, storedGroup);
  storedGroup->pParams = largeParams;
  void   *largeWire = nullptr;
  int32_t largeBytes = 0;
  ASSERT_EQ(TSDB_CODE_SUCCESS, tBuildStreamReaderFetchReq(&request, &largeWire, &largeBytes));
  EXPECT_EQ(smallBytes, largeBytes);
  SResFetchReq decoded = {};
  ASSERT_EQ(TSDB_CODE_SUCCESS, tDeserializeSResFetchReq(largeWire, largeBytes, &decoded));
  EXPECT_TRUE(decoded.readerDimensionBatch);
  EXPECT_EQ(nullptr, decoded.pStRtFuncInfo->pGroupCalcInfos);
  EXPECT_EQ(nullptr, decoded.pStRtFuncInfo->pContextPolicy);
  EXPECT_EQ(nullptr, decoded.pStRtFuncInfo->pAncestorContext);
  tDestroySResFetchReq(&decoded);
  taosMemoryFree(smallWire);
  taosMemoryFree(largeWire);
  tSimpleHashCleanup(groups);
  taosArrayDestroy(params);
  taosArrayDestroy(largeParams);
}

class StreamReaderFetchIdentityTest : public testing::TestWithParam<int> {};
TEST_P(StreamReaderFetchIdentityTest, MismatchDoesNotChangeState) {
  SStreamTriggerReaderCalcInfo calc = {};
  SStreamRuntimeFuncInfo       runtime = {};
  runtime.isMultiGroupCalc = true;
  runtime.streamGen = 12;
  runtime.sessionId = 1;
  SResFetchReq request = {};
  request.readerFetchId = 200;
  request.queryId = 11;
  request.taskId = 22;
  request.execId = 3;
  request.pStRtFuncInfo = &runtime;
  stReaderCaptureFetchState(&calc.fetchState, &request, 8);
  int node = 8;
  switch (GetParam()) {
    case 0:
      request.readerFetchId = 0;
      break;
    case 1:
      ++request.queryId;
      break;
    case 2:
      ++request.taskId;
      break;
    case 3:
      ++request.execId;
      break;
    case 4:
      ++node;
      break;
    case 5:
      ++runtime.streamGen;
      break;
    case 6:
      ++runtime.sessionId;
      break;
    case 7:
      request.dynTbname = true;
      break;
    case 8:
      request.readerGroupMode = true;
      break;
    case 9:
      request.reset = true;
      break;
    case 10:
      request.reuseReader = true;
      break;
    case 11:
      runtime.isMultiGroupCalc = false;
      break;
  }
  EXPECT_EQ(stReaderCheckFetchContinuation(&calc, &request, node), TSDB_CODE_INVALID_MSG);
  EXPECT_EQ(calc.fetchState.id, 200);
}
INSTANTIATE_TEST_SUITE_P(Identity, StreamReaderFetchIdentityTest, testing::Range(0, 12));

TEST(StreamReaderFetchStateTest, ContinuationRejectsAttachedContext) {
  SStreamTriggerReaderCalcInfo calc = {};
  SStreamRuntimeFuncInfo       runtime = {};
  runtime.isMultiGroupCalc = true;
  SResFetchReq request = {};
  request.readerFetchId = 200;
  request.pStRtFuncInfo = &runtime;
  stReaderCaptureFetchState(&calc.fetchState, &request, 8);
  SSHashObj *hash = tSimpleHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
  ASSERT_NE(hash, nullptr);
  SArray                 array = {};
  SStreamContextPolicy   policy = {};
  SStreamAncestorContext ancestor = {};
  SStreamContextFrames   frames = {};
  SOperatorParam         op = {};
  for (int field = 0; field < 7; ++field) {
    SCOPED_TRACE(field);
    runtime.pGroupCalcInfos = field == 0 ? hash : nullptr;
    runtime.pGroupReadInfos = field == 1 ? hash : nullptr;
    runtime.curGrpRead = field == 2 ? &array : nullptr;
    runtime.pContextPolicy = field == 3 ? &policy : nullptr;
    runtime.pAncestorContext = field == 4 ? &ancestor : nullptr;
    request.pContextFrames = field == 5 ? &frames : nullptr;
    request.pOpParam = field == 6 ? &op : nullptr;
    EXPECT_EQ(stReaderCheckFetchContinuation(&calc, &request, 8), TSDB_CODE_INVALID_MSG);
    EXPECT_EQ(calc.fetchState.id, 200);
  }
  tSimpleHashCleanup(hash);
}

namespace {
int  dimensionOwnerDestroyCalls = 0;
void destroyDimensionBorrower(qTaskInfo_t task) {
  if (task == nullptr) return;
  auto *calc = static_cast<SStreamTriggerReaderCalcInfo *>(task);
  EXPECT_TRUE(calc->dimensionBatch.installed);
  EXPECT_NE(nullptr, calc->dimensionBatch.runtime.pGroupCalcInfos);
  EXPECT_NE(nullptr, calc->rtInfo.funcInfo.pStreamPesudoFuncVals);
  EXPECT_EQ(2, taosArrayGetSize(calc->rtInfo.funcInfo.pStreamPesudoFuncVals));
  ++dimensionOwnerDestroyCalls;
}
}  // namespace

TEST(StreamReaderDimensionBatchTest, BindsAllWindowsAndClearsBorrowerBeforeOwner) {
  Stub probe;
  probe.set(qDestroyTask, destroyDimensionBorrower);
  dimensionOwnerDestroyCalls = 0;
  SStreamTriggerReaderCalcInfo calc = {};
  auto                        &batch = calc.dimensionBatch;
  batch.installed = true;
  batch.runtime.isMultiGroupCalc = true;
  batch.runtime.pGroupCalcInfos = tSimpleHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
  ASSERT_NE(nullptr, batch.runtime.pGroupCalcInfos);
  tSimpleHashSetFreeFp(batch.runtime.pGroupCalcInfos, tDestroySSTriggerGroupCalcInfo);
  SSTriggerGroupCalcInfo group = {};
  group.pParams = taosArrayInit(2, sizeof(SSTriggerCalcParam));
  group.pGroupColVals = taosArrayInit(1, sizeof(SStreamGroupValue));
  group.createTable = 1;
  for (int64_t start : {100, 300}) {
    SSTriggerCalcParam param = {};
    param.wstart = start;
    ASSERT_NE(nullptr, taosArrayPush(group.pParams, &param));
  }
  const uint64_t gid = UINT64_C(0x8000000000000001);
  ASSERT_EQ(0, tSimpleHashPut(batch.runtime.pGroupCalcInfos, &gid, sizeof(gid), &group, sizeof(group)));
  batch.pGroupOrder = taosArrayInit(1, sizeof(uint64_t));
  ASSERT_NE(nullptr, taosArrayPush(batch.pGroupOrder, &gid));
  ASSERT_EQ(0, tProjectStreamCalcContextForAllGroups(nullptr, nullptr, &batch.pContextViews));
  ASSERT_EQ(0, stReaderBindDimensionGroup(&calc, gid));
  EXPECT_FALSE(calc.rtInfo.funcInfo.isMultiGroupCalc);
  EXPECT_EQ(gid, static_cast<uint64_t>(calc.rtInfo.funcInfo.groupId));
  EXPECT_EQ(group.pParams, calc.rtInfo.funcInfo.pStreamPesudoFuncVals);
  EXPECT_EQ(group.pGroupColVals, calc.rtInfo.funcInfo.pStreamPartColVals);
  EXPECT_EQ(nullptr, calc.rtInfo.funcInfo.pGroupCalcInfos);
  EXPECT_EQ(nullptr, calc.rtInfo.funcInfo.curGrpRead);
  EXPECT_EQ(1, *calc.rtInfo.funcInfo.createTable);
  EXPECT_NE(0, stReaderBindDimensionGroup(&calc, 7));
  EXPECT_EQ(group.pParams, calc.rtInfo.funcInfo.pStreamPesudoFuncVals);
  calc.pTaskInfo = &calc;
  stReaderClearDimensionBatch(&calc);
  EXPECT_EQ(1, dimensionOwnerDestroyCalls);
  EXPECT_EQ(nullptr, calc.pTaskInfo);
  EXPECT_EQ(nullptr, calc.rtInfo.funcInfo.pStreamPesudoFuncVals);
  EXPECT_EQ(nullptr, batch.runtime.pGroupCalcInfos);
  EXPECT_EQ(nullptr, batch.pContextViews);
  EXPECT_EQ(nullptr, batch.pGroupOrder);
  EXPECT_FALSE(batch.installed);
  stReaderClearDimensionBatch(&calc);
  EXPECT_EQ(1, dimensionOwnerDestroyCalls);
}

namespace {

// One-column (INT) block used by the vc_cols cache tests.
SSDataBlock *makeVcColsTestBlock(int32_t rows, int32_t firstValue) {
  SSDataBlock *pBlock = nullptr;
  if (createDataBlock(&pBlock) != TSDB_CODE_SUCCESS) return nullptr;
  SColumnInfoData column = createColumnInfoData(TSDB_DATA_TYPE_INT, sizeof(int32_t), 1);
  if (blockDataAppendColInfo(pBlock, &column) != TSDB_CODE_SUCCESS ||
      blockDataEnsureCapacity(pBlock, rows) != TSDB_CODE_SUCCESS) {
    blockDataDestroy(pBlock);
    return nullptr;
  }
  SColumnInfoData *pCol = static_cast<SColumnInfoData *>(taosArrayGet(pBlock->pDataBlock, 0));
  for (int32_t row = 0; row < rows; ++row) {
    int32_t value = firstValue + row;
    if (colDataSetVal(pCol, row, reinterpret_cast<const char *>(&value), false) != TSDB_CODE_SUCCESS) {
      blockDataDestroy(pBlock);
      return nullptr;
    }
  }
  pBlock->info.rows = rows;
  return pBlock;
}

void freeVcColsTestBlocks(SArray *pBlocks) {
  if (pBlocks == nullptr) return;
  for (int32_t i = 0; i < taosArrayGetSize(pBlocks); ++i) {
    blockDataDestroy(*static_cast<SSDataBlock **>(taosArrayGet(pBlocks, i)));
  }
  taosArrayDestroy(pBlocks);
}

// Reserve `bytes` and install a one-block accumulator, mirroring the operator path.
bool installVcColsTestBlocks(SStreamVcColsCache *pCache, int32_t numOfBlocks) {
  SArray *pBlocks = taosArrayInit(numOfBlocks, POINTER_BYTES);
  if (pBlocks == nullptr) return false;
  int64_t bytes = 0;
  for (int32_t i = 0; i < numOfBlocks; ++i) {
    SSDataBlock *pCopy = nullptr;
    SSDataBlock *pSrc = makeVcColsTestBlock(2, 10 * (i + 1));
    if (pSrc == nullptr) {
      freeVcColsTestBlocks(pBlocks);
      return false;
    }
    int64_t blockBytes = static_cast<int64_t>(blockDataGetMemorySize(pSrc));
    if (!stStreamVcColsCacheTryReserve(blockBytes)) {
      blockDataDestroy(pSrc);
      freeVcColsTestBlocks(pBlocks);
      return false;
    }
    int32_t code = createOneDataBlock(pSrc, true, &pCopy);
    blockDataDestroy(pSrc);
    if (code != TSDB_CODE_SUCCESS || pCopy == nullptr || taosArrayPush(pBlocks, &pCopy) == nullptr) {
      blockDataDestroy(pCopy);
      stStreamVcColsCacheRelease(blockBytes);
      freeVcColsTestBlocks(pBlocks);
      return false;
    }
    bytes += blockBytes;
  }
  uint64_t generation = stStreamVcColsCacheGetGeneration(pCache);
  stStreamVcColsCacheCommit(pCache, pBlocks, generation, bytes);
  return true;
}

}  // namespace

TEST(StreamVcColsCacheTest, SharesOneEntryPerVnodeSuidAndFingerprint) {
  int64_t savedSize = tsStreamVcColsCacheSize;
  tsStreamVcColsCacheSize = 2LL * 1024 * 1024 * 1024;

  const uint64_t fp[2] = {0x123456789abcdef0ULL, 0x0fedcba987654321ULL};
  const uint64_t fp2[2] = {0xaaaaaaaaaaaaaaaaULL, 0xbbbbbbbbbbbbbbbbULL};

  // Same (vgId, suid, fingerprint) reuses one entry.
  SStreamVcColsCache *pFirst = stStreamVcColsCacheAcquire(101, 1001, fp, 1);
  ASSERT_NE(pFirst, nullptr);
  SStreamVcColsCache *pSecond = stStreamVcColsCacheAcquire(101, 1001, fp, 1);
  EXPECT_EQ(pFirst, pSecond);
  stStreamVcColsCacheUnref(pSecond);

  // A different suid under the same vnode gets a different entry.
  SStreamVcColsCache *pOtherKey = stStreamVcColsCacheAcquire(101, 1002, fp, 1);
  ASSERT_NE(pOtherKey, nullptr);
  EXPECT_NE(pOtherKey, pFirst);
  stStreamVcColsCacheUnref(pOtherKey);

  // A different tag-filter fingerprint under the same suid gets a different entry.
  SStreamVcColsCache *pOtherFp = stStreamVcColsCacheAcquire(101, 1001, fp2, 1);
  ASSERT_NE(pOtherFp, nullptr);
  EXPECT_NE(pOtherFp, pFirst);
  stStreamVcColsCacheUnref(pOtherFp);

  // A new generation replaces the cache entries for this (vgId, suid).
  ASSERT_TRUE(installVcColsTestBlocks(pFirst, 1));
  EXPECT_TRUE(stStreamVcColsCacheIsValid(pFirst));
  SStreamVcColsCache *pStale = stStreamVcColsCacheAcquire(101, 1001, fp, 2);
  ASSERT_NE(pStale, nullptr);
  EXPECT_NE(pStale, pFirst);
  EXPECT_FALSE(stStreamVcColsCacheIsValid(pFirst));
  EXPECT_FALSE(stStreamVcColsCacheIsValid(pStale));
  stStreamVcColsCacheUnref(pStale);

  stStreamVcColsCacheUnref(pFirst);

  // 0 disables the cache completely.
  tsStreamVcColsCacheSize = 0;
  EXPECT_EQ(stStreamVcColsCacheAcquire(101, 1003, fp, 1), nullptr);

  tsStreamVcColsCacheSize = savedSize;
}

// A generation bump for one virtual super table must leave the cached scans of
// the other super tables in the same vnode serveable: that is what stops a
// rebuild of one element template from invalidating every other stream's
// vc_cols cache on the vnode.
TEST(StreamVcColsCacheTest, SuidGenerationScopesInvalidationToItsSuperTable) {
  int64_t savedSize = tsStreamVcColsCacheSize;
  tsStreamVcColsCacheSize = 2LL * 1024 * 1024 * 1024;
  const int64_t baseBytes = stStreamVcColsCacheGetTotalBytes();

  const uint64_t      fp[2] = {0x0f0f0f0f0f0f0f0fULL, 0xf0f0f0f0f0f0f0f0ULL};
  SStreamVcColsCache *pChanged = stStreamVcColsCacheAcquire(301, 9001, fp, 7);
  ASSERT_NE(pChanged, nullptr);
  SStreamVcColsCache *pOther = stStreamVcColsCacheAcquire(301, 9002, fp, 7);
  ASSERT_NE(pOther, nullptr);
  ASSERT_NE(pChanged, pOther);
  ASSERT_TRUE(installVcColsTestBlocks(pChanged, 1));
  ASSERT_TRUE(installVcColsTestBlocks(pOther, 1));
  ASSERT_TRUE(stStreamVcColsCacheIsValid(pChanged));
  ASSERT_TRUE(stStreamVcColsCacheIsValid(pOther));

  // Only 9001 moved to generation 8.
  SStreamVcColsCache *pRescan = stStreamVcColsCacheAcquire(301, 9001, fp, 8);
  ASSERT_NE(pRescan, nullptr);
  EXPECT_NE(pRescan, pChanged);
  EXPECT_FALSE(stStreamVcColsCacheIsValid(pChanged));
  EXPECT_FALSE(stStreamVcColsCacheIsValid(pRescan));
  EXPECT_TRUE(stStreamVcColsCacheIsValid(pOther));

  // Return the installed blocks of the untouched super table to the shared budget; the registry keeps the
  // shell alive, so a leftover entry would be charged to the byte-budget tests that run after this one.
  stStreamVcColsCacheClear(pOther);
  EXPECT_EQ(baseBytes, stStreamVcColsCacheGetTotalBytes());
  stStreamVcColsCacheUnref(pRescan);
  stStreamVcColsCacheUnref(pChanged);
  stStreamVcColsCacheUnref(pOther);
  stStreamVcColsCacheCleanupVg(301);

  tsStreamVcColsCacheSize = savedSize;
}

TEST(StreamVcColsCacheTest, ServesInstalledBlocksAndReportsEof) {
  int64_t savedSize = tsStreamVcColsCacheSize;
  tsStreamVcColsCacheSize = 2LL * 1024 * 1024 * 1024;
  int64_t baseBytes = stStreamVcColsCacheGetTotalBytes();
  const uint64_t fp[2] = {0x1111111111111111ULL, 0x2222222222222222ULL};

  SStreamVcColsCache *pCache = stStreamVcColsCacheAcquire(102, 2001, fp, 1);
  ASSERT_NE(pCache, nullptr);
  EXPECT_FALSE(stStreamVcColsCacheIsValid(pCache));
  ASSERT_TRUE(installVcColsTestBlocks(pCache, 2));
  EXPECT_TRUE(stStreamVcColsCacheIsValid(pCache));
  EXPECT_GT(stStreamVcColsCacheGetTotalBytes(), baseBytes);

  SSDataBlock *pDst = makeVcColsTestBlock(0, 0);
  ASSERT_NE(pDst, nullptr);
  uint64_t generation = 0;
  bool finished = false;
  ASSERT_EQ(TSDB_CODE_SUCCESS, stStreamVcColsCacheReadBlock(pCache, 1, 0, pDst, &generation, &finished));
  EXPECT_FALSE(finished);
  EXPECT_EQ(2, pDst->info.rows);
  SColumnInfoData *pCol = static_cast<SColumnInfoData *>(taosArrayGet(pDst->pDataBlock, 0));
  int32_t *pValue = reinterpret_cast<int32_t *>(colDataGetData(pCol, 0));
  ASSERT_NE(pValue, nullptr);
  EXPECT_EQ(10, *pValue);
  ASSERT_EQ(TSDB_CODE_SUCCESS, stStreamVcColsCacheReadBlock(pCache, 1, 1, pDst, &generation, &finished));
  EXPECT_FALSE(finished);
  pValue = reinterpret_cast<int32_t *>(colDataGetData(pCol, 0));
  ASSERT_NE(pValue, nullptr);
  EXPECT_EQ(20, *pValue);
  ASSERT_EQ(TSDB_CODE_SUCCESS, stStreamVcColsCacheReadBlock(pCache, 1, 2, pDst, &generation, &finished));
  EXPECT_TRUE(finished);

  // A different destination schema cannot be served from this cache.
  SSDataBlock *pOther = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, createDataBlock(&pOther));
  SColumnInfoData tsColumn = createColumnInfoData(TSDB_DATA_TYPE_TIMESTAMP, sizeof(int64_t), 1);
  ASSERT_EQ(TSDB_CODE_SUCCESS, blockDataAppendColInfo(pOther, &tsColumn));
  uint64_t otherGeneration = 0;
  EXPECT_EQ(TSDB_CODE_NOT_FOUND,
            stStreamVcColsCacheReadBlock(pCache, 1, 0, pOther, &otherGeneration, &finished));

  // A second committer is discarded and its reservation released.
  int64_t bytesBeforeSecondCommit = stStreamVcColsCacheGetTotalBytes();
  SArray *pLosing = taosArrayInit(1, POINTER_BYTES);
  ASSERT_NE(pLosing, nullptr);
  SSDataBlock *pLosingBlock = makeVcColsTestBlock(1, 99);
  ASSERT_NE(pLosingBlock, nullptr);
  int64_t losingBytes = static_cast<int64_t>(blockDataGetMemorySize(pLosingBlock));
  ASSERT_TRUE(stStreamVcColsCacheTryReserve(losingBytes));
  ASSERT_NE(nullptr, taosArrayPush(pLosing, &pLosingBlock));
  stStreamVcColsCacheCommit(pCache, pLosing, stStreamVcColsCacheGetGeneration(pCache), losingBytes);
  EXPECT_EQ(bytesBeforeSecondCommit, stStreamVcColsCacheGetTotalBytes());

  stStreamVcColsCacheClear(pCache);
  EXPECT_FALSE(stStreamVcColsCacheIsValid(pCache));
  EXPECT_EQ(baseBytes, stStreamVcColsCacheGetTotalBytes());
  uint64_t clearedGeneration = 0;
  EXPECT_EQ(TSDB_CODE_NOT_FOUND,
            stStreamVcColsCacheReadBlock(pCache, 1, 0, pDst, &clearedGeneration, &finished));

  // Clearing returns the installed blocks to the budget; the empty shell stays.
  ASSERT_TRUE(installVcColsTestBlocks(pCache, 1));
  EXPECT_GT(stStreamVcColsCacheGetTotalBytes(), baseBytes);
  stStreamVcColsCacheClear(pCache);
  EXPECT_EQ(baseBytes, stStreamVcColsCacheGetTotalBytes());
  stStreamVcColsCacheUnref(pCache);
  pCache = nullptr;

  blockDataDestroy(pDst);
  blockDataDestroy(pOther);
  tsStreamVcColsCacheSize = savedSize;
}

TEST(StreamVcColsCacheTest, CachesEmptyResultAsEof) {
  int64_t savedSize = tsStreamVcColsCacheSize;
  tsStreamVcColsCacheSize = 2LL * 1024 * 1024 * 1024;
  const uint64_t fp[2] = {0x9999999999999999ULL, 0xaaaaaaaaaaaaaaaaULL};

  SStreamVcColsCache *pCache = stStreamVcColsCacheAcquire(106, 6001, fp, 1);
  ASSERT_NE(pCache, nullptr);
  SArray *pEmpty = taosArrayInit(1, POINTER_BYTES);
  ASSERT_NE(pEmpty, nullptr);
  stStreamVcColsCacheCommit(pCache, pEmpty, stStreamVcColsCacheGetGeneration(pCache), 0);
  EXPECT_TRUE(stStreamVcColsCacheIsValid(pCache));

  SSDataBlock *pDst = makeVcColsTestBlock(0, 0);
  ASSERT_NE(pDst, nullptr);
  uint64_t generation = 0;
  bool finished = false;
  EXPECT_EQ(TSDB_CODE_SUCCESS, stStreamVcColsCacheReadBlock(pCache, 1, 0, pDst, &generation, &finished));
  EXPECT_TRUE(finished);

  blockDataDestroy(pDst);
  stStreamVcColsCacheUnref(pCache);
  tsStreamVcColsCacheSize = savedSize;
}

TEST(StreamVcColsCacheTest, NewFingerprintInvalidatesPinnedAndEmptyEntries) {
  int64_t savedSize = tsStreamVcColsCacheSize;
  tsStreamVcColsCacheSize = 2LL * 1024 * 1024 * 1024;
  const uint64_t pinnedFp[2] = {1, 2};
  const uint64_t emptyFp[2] = {3, 4};
  const uint64_t newFp[2] = {5, 6};
  SStreamVcColsCache *pPinned = stStreamVcColsCacheAcquire(307, 9101, pinnedFp, 7);
  SStreamVcColsCache *pEmpty = stStreamVcColsCacheAcquire(307, 9101, emptyFp, 7);
  ASSERT_NE(pPinned, nullptr);
  ASSERT_NE(pEmpty, nullptr);
  ASSERT_TRUE(installVcColsTestBlocks(pPinned, 2));
  SArray *pEmptyBlocks = taosArrayInit(1, POINTER_BYTES);
  ASSERT_NE(pEmptyBlocks, nullptr);
  stStreamVcColsCacheCommit(pEmpty, pEmptyBlocks, stStreamVcColsCacheGetGeneration(pEmpty), 0);

  SSDataBlock *pDst = makeVcColsTestBlock(0, 0);
  ASSERT_NE(pDst, nullptr);
  uint64_t pinnedGeneration = 0;
  bool finished = false;
  ASSERT_EQ(TSDB_CODE_SUCCESS, stStreamVcColsCacheReadBlock(pPinned, 7, 0, pDst, &pinnedGeneration, &finished));
  EXPECT_EQ(TSDB_CODE_STREAM_INTERNAL_ERROR,
            stStreamVcColsCacheReadBlock(pPinned, 8, 1, pDst, &pinnedGeneration, &finished));
  EXPECT_TRUE(stStreamVcColsCacheIsValid(pPinned));

  SStreamVcColsCache *pNew = stStreamVcColsCacheAcquire(307, 9101, newFp, 8);
  ASSERT_NE(pNew, nullptr);
  EXPECT_EQ(TSDB_CODE_STREAM_INTERNAL_ERROR,
            stStreamVcColsCacheReadBlock(pPinned, 8, 1, pDst, &pinnedGeneration, &finished));
  EXPECT_FALSE(stStreamVcColsCacheIsValid(pEmpty));

  SStreamVcColsCache *pRebuiltEmpty = stStreamVcColsCacheAcquire(307, 9101, emptyFp, 8);
  ASSERT_NE(pRebuiltEmpty, nullptr);
  EXPECT_NE(pEmpty, pRebuiltEmpty);
  SStreamVcColsCache *pStale = stStreamVcColsCacheAcquire(307, 9101, pinnedFp, 7);
  EXPECT_EQ(nullptr, pStale);
  stStreamVcColsCacheUnref(pStale);

  stStreamVcColsCacheUnref(pRebuiltEmpty);
  stStreamVcColsCacheUnref(pNew);
  stStreamVcColsCacheUnref(pEmpty);
  stStreamVcColsCacheUnref(pPinned);
  blockDataDestroy(pDst);
  stStreamVcColsCacheCleanupVg(307);
  tsStreamVcColsCacheSize = savedSize;
}

TEST(StreamVcColsCacheTest, ClearRejectsPinnedServeRoundAndStaleCommit) {
  int64_t savedSize = tsStreamVcColsCacheSize;
  tsStreamVcColsCacheSize = 2LL * 1024 * 1024 * 1024;
  int64_t baseBytes = stStreamVcColsCacheGetTotalBytes();
  const uint64_t fp[2] = {0x3333333333333333ULL, 0x4444444444444444ULL};

  SStreamVcColsCache *pCache = stStreamVcColsCacheAcquire(103, 3001, fp, 1);
  ASSERT_NE(pCache, nullptr);
  ASSERT_TRUE(installVcColsTestBlocks(pCache, 2));

  SSDataBlock *pDst = makeVcColsTestBlock(0, 0);
  ASSERT_NE(pDst, nullptr);
  uint64_t pinnedGeneration = 0;
  bool finished = false;
  ASSERT_EQ(TSDB_CODE_SUCCESS, stStreamVcColsCacheReadBlock(pCache, 1, 0, pDst, &pinnedGeneration, &finished));

  // Invalidate mid-serve: the pinned round must not silently continue.
  stStreamVcColsCacheClear(pCache);
  EXPECT_EQ(TSDB_CODE_STREAM_INTERNAL_ERROR,
            stStreamVcColsCacheReadBlock(pCache, 1, 1, pDst, &pinnedGeneration, &finished));

  // A scan that started before the invalidation must not reinstall its result.
  SArray *pStale = taosArrayInit(1, POINTER_BYTES);
  ASSERT_NE(pStale, nullptr);
  SSDataBlock *pStaleBlock = makeVcColsTestBlock(1, 7);
  ASSERT_NE(pStaleBlock, nullptr);
  int64_t staleBytes = static_cast<int64_t>(blockDataGetMemorySize(pStaleBlock));
  ASSERT_TRUE(stStreamVcColsCacheTryReserve(staleBytes));
  ASSERT_NE(nullptr, taosArrayPush(pStale, &pStaleBlock));
  stStreamVcColsCacheCommit(pCache, pStale, pinnedGeneration, staleBytes);
  EXPECT_FALSE(stStreamVcColsCacheIsValid(pCache));
  EXPECT_EQ(baseBytes, stStreamVcColsCacheGetTotalBytes());

  blockDataDestroy(pDst);
  stStreamVcColsCacheUnref(pCache);
  tsStreamVcColsCacheSize = savedSize;
}

TEST(StreamVcColsCacheTest, BudgetBoundsInstalledAndInFlightBytes) {
  int64_t savedSize = tsStreamVcColsCacheSize;
  int64_t baseBytes = stStreamVcColsCacheGetTotalBytes();
  const uint64_t fp[2] = {0x5555555555555555ULL, 0x6666666666666666ULL};
  SStreamVcColsCache *pCache = stStreamVcColsCacheAcquire(104, 4001, fp, 1);
  ASSERT_NE(pCache, nullptr);

  // A budget smaller than one block rejects the build reservation.
  tsStreamVcColsCacheSize = baseBytes + 16;
  EXPECT_FALSE(stStreamVcColsCacheTryReserve(64));
  EXPECT_EQ(baseBytes, stStreamVcColsCacheGetTotalBytes());
  EXPECT_TRUE(stStreamVcColsCacheTryReserve(16));
  EXPECT_EQ(baseBytes + 16, stStreamVcColsCacheGetTotalBytes());
  stStreamVcColsCacheRelease(16);
  EXPECT_EQ(baseBytes, stStreamVcColsCacheGetTotalBytes());

  // 0 disables reservation entirely.
  tsStreamVcColsCacheSize = 0;
  EXPECT_FALSE(stStreamVcColsCacheTryReserve(16));
  EXPECT_EQ(baseBytes, stStreamVcColsCacheGetTotalBytes());

  stStreamVcColsCacheUnref(pCache);
  tsStreamVcColsCacheSize = savedSize;
}

TEST(StreamVcColsCacheTest, GenerationFloorReclaimsOldEmptyResultsOnlyInItsVnode) {
  const int32_t vgId = 309;
  const int32_t otherVgId = 310;
  const int64_t emptySuid = 9301;
  const int64_t activeSuid = 9302;
  const int64_t newerSuid = 9303;
  const uint64_t fp[2] = {1, 2};
  auto unref = stStreamVcColsCacheUnref;
  using CacheRef = std::unique_ptr<SStreamVcColsCache, decltype(unref)>;
  auto acquire = [&](int32_t cacheVgId, int64_t suid, int64_t gen, int64_t floor) {
    return CacheRef(stStreamVcColsCacheAcquireChecked(cacheVgId, suid, fp, gen, floor, nullptr, nullptr), unref);
  };

  auto empty = acquire(vgId, emptySuid, 7, 7);
  auto newer = acquire(vgId, newerSuid, 10, 7);
  auto otherVnode = acquire(otherVgId, emptySuid, 7, 7);
  ASSERT_NE(empty, nullptr);
  ASSERT_NE(newer, nullptr);
  ASSERT_NE(otherVnode, nullptr);
  ASSERT_TRUE(installVcColsTestBlocks(empty.get(), 0));
  ASSERT_TRUE(installVcColsTestBlocks(newer.get(), 0));
  ASSERT_TRUE(installVcColsTestBlocks(otherVnode.get(), 0));

  ASSERT_NE(acquire(vgId, activeSuid, 8, 7), nullptr);
  EXPECT_TRUE(stStreamVcColsCacheIsValid(empty.get()));
  ASSERT_NE(acquire(vgId, activeSuid, 9, 9), nullptr);
  EXPECT_FALSE(stStreamVcColsCacheIsValid(empty.get()));
  EXPECT_TRUE(stStreamVcColsCacheIsValid(newer.get()));
  EXPECT_TRUE(stStreamVcColsCacheIsValid(otherVnode.get()));
  EXPECT_EQ(acquire(vgId, emptySuid, 7, 7), nullptr);
  EXPECT_EQ(acquire(vgId, emptySuid, 7, 0), nullptr);

  stStreamVcColsCacheCleanupVg(vgId);
  // The first lookup with a positive floor must reclaim groups created without one.
  auto withoutFloor = acquire(vgId, emptySuid, 7, 0);
  ASSERT_NE(withoutFloor, nullptr);
  ASSERT_TRUE(installVcColsTestBlocks(withoutFloor.get(), 0));
  ASSERT_NE(acquire(vgId, activeSuid, 9, 9), nullptr);
  EXPECT_FALSE(stStreamVcColsCacheIsValid(withoutFloor.get()));
  EXPECT_TRUE(stStreamVcColsCacheIsValid(otherVnode.get()));

  stStreamVcColsCacheCleanupVg(vgId);
  stStreamVcColsCacheCleanupVg(otherVgId);
}

TEST(StreamVcColsCacheTest, BudgetEvictsIdleFingerprintsAndKeepsPinnedEntries) {
  const int64_t savedSize = tsStreamVcColsCacheSize;
  tsStreamVcColsCacheSize = 2LL * 1024 * 1024 * 1024;
  const uint64_t firstFp[2] = {1, 2};
  const uint64_t secondFp[2] = {3, 4};
  const uint64_t fillingFp[2] = {5, 6};
  const uint64_t emptyFp[2] = {7, 8};
  SStreamVcColsCache *pPinned = stStreamVcColsCacheAcquire(308, 9201, firstFp, 1);
  SStreamVcColsCache *pIdle = stStreamVcColsCacheAcquire(308, 9201, secondFp, 1);
  SStreamVcColsCache *pOtherIdle = stStreamVcColsCacheAcquire(308, 9202, firstFp, 2);
  ASSERT_NE(pPinned, nullptr);
  ASSERT_NE(pIdle, nullptr);
  ASSERT_NE(pOtherIdle, nullptr);
  ASSERT_TRUE(installVcColsTestBlocks(pPinned, 1));
  ASSERT_TRUE(installVcColsTestBlocks(pIdle, 1));
  ASSERT_TRUE(installVcColsTestBlocks(pOtherIdle, 1));
  SStreamVcColsCache *pFilling = stStreamVcColsCacheAcquire(308, 9201, fillingFp, 1);
  SStreamVcColsCache *pEmpty = stStreamVcColsCacheAcquire(308, 9201, emptyFp, 1);
  ASSERT_NE(pFilling, nullptr);
  ASSERT_NE(pEmpty, nullptr);
  const uint64_t fillingGen = stStreamVcColsCacheGetGeneration(pFilling);
  ASSERT_TRUE(installVcColsTestBlocks(pEmpty, 0));
  stStreamVcColsCacheUnref(pIdle);
  stStreamVcColsCacheUnref(pOtherIdle);
  stStreamVcColsCacheUnref(pFilling);
  stStreamVcColsCacheUnref(pEmpty);

  const int64_t bytesBeforeEviction = stStreamVcColsCacheGetTotalBytes();
  tsStreamVcColsCacheSize = bytesBeforeEviction;
  ASSERT_TRUE(stStreamVcColsCacheTryReserve(1));
  EXPECT_LT(stStreamVcColsCacheGetTotalBytes(), bytesBeforeEviction);
  EXPECT_TRUE(stStreamVcColsCacheIsValid(pPinned));
  SStreamVcColsCache *pEvicted = stStreamVcColsCacheAcquire(308, 9202, firstFp, 1);
  ASSERT_NE(pEvicted, nullptr);
  EXPECT_FALSE(stStreamVcColsCacheIsValid(pEvicted));
  stStreamVcColsCacheUnref(pEvicted);
  pFilling = stStreamVcColsCacheAcquire(308, 9201, fillingFp, 1);
  pEmpty = stStreamVcColsCacheAcquire(308, 9201, emptyFp, 1);
  ASSERT_NE(pFilling, nullptr);
  ASSERT_NE(pEmpty, nullptr);
  EXPECT_EQ(fillingGen, stStreamVcColsCacheGetGeneration(pFilling));
  EXPECT_TRUE(stStreamVcColsCacheIsValid(pEmpty));
  stStreamVcColsCacheUnref(pFilling);
  stStreamVcColsCacheUnref(pEmpty);
  stStreamVcColsCacheRelease(1);
  stStreamVcColsCacheUnref(pPinned);
  stStreamVcColsCacheCleanupVg(308);
  tsStreamVcColsCacheSize = savedSize;
}

TEST(StreamVcColsCacheTest, MasterSwitchDisablesCaching) {
  int64_t savedSize = tsStreamVcColsCacheSize;
  bool    savedSwitch = tsStreamVcColsCache;
  tsStreamVcColsCacheSize = 2LL * 1024 * 1024 * 1024;
  const uint64_t fp[2] = {0x7777777777777777ULL, 0x8888888888888888ULL};

  // Disabling the master switch turns off acquire/reserve and releases blocks
  // already installed in the registry.
  SStreamVcColsCache *pInstalled = stStreamVcColsCacheAcquire(105, 5000, fp, 1);
  ASSERT_NE(pInstalled, nullptr);
  ASSERT_TRUE(installVcColsTestBlocks(pInstalled, 1));
  EXPECT_GT(stStreamVcColsCacheGetTotalBytes(), 0);
  tsStreamVcColsCache = false;
  EXPECT_EQ(stStreamVcColsCacheAcquire(105, 5001, fp, 1), nullptr);
  EXPECT_FALSE(stStreamVcColsCacheTryReserve(64));
  EXPECT_EQ(0, stStreamVcColsCacheGetTotalBytes());
  stStreamVcColsCacheUnref(pInstalled);

  // Re-enabling restores caching.
  tsStreamVcColsCache = true;
  SStreamVcColsCache *pCache = stStreamVcColsCacheAcquire(105, 5001, fp, 1);
  ASSERT_NE(pCache, nullptr);
  ASSERT_TRUE(installVcColsTestBlocks(pCache, 1));
  tsStreamVcColsCacheSize = 0;
  EXPECT_EQ(stStreamVcColsCacheAcquire(105, 5002, fp, 1), nullptr);
  EXPECT_EQ(0, stStreamVcColsCacheGetTotalBytes());
  stStreamVcColsCacheUnref(pCache);

  tsStreamVcColsCache = savedSwitch;
  tsStreamVcColsCacheSize = savedSize;
}

TEST(StreamReaderTest, HistoryTableMembershipUsesReaderVersions) {
  SStreamTriggerReaderInfo reader = {};
  taosInitRWLatch(&reader.lock);
  reader.tableList.version = 10;
  ASSERT_EQ(0, qStreamSetTableList(&reader.tableList, 101, 7));
  ASSERT_EQ(0, qStreamSetTableList(&reader.tableList, 102, 7));
  ASSERT_EQ(0, qStreamSetTableList(&reader.tableList, 103, 7));
  SStreamTableKeyInfo *removed = static_cast<SStreamTableKeyInfo *>(taosArrayGetP(reader.tableList.pTableList, 0));
  ASSERT_NE(removed, nullptr);
  ASSERT_EQ(0, qStreamRemoveTableListAtVersion(&reader.tableList, 101, 20));
  EXPECT_EQ(20, removed->removedVersion);
  SStreamTableKeyInfo *dropped = static_cast<SStreamTableKeyInfo *>(taosArrayGetP(reader.tableList.pTableList, 2));
  ASSERT_NE(dropped, nullptr);
  ASSERT_EQ(0, qStreamRemoveTableListAtVersion(&reader.tableList, 103, 20));
  EXPECT_EQ(20, dropped->removedVersion);
  ASSERT_EQ(0, qStreamSetTableList(&reader.tableList, 101, 8));
  SStreamTableKeyInfo *added = static_cast<SStreamTableKeyInfo *>(taosArrayGetP(reader.tableList.pTableList, 3));
  ASSERT_NE(added, nullptr);
  added->addedVersion = 20;
  EXPECT_EQ(nullptr, reader.tableList.historyGIdMap);

  STableKeyInfo *tables = nullptr;
  int32_t count = 0;
  ASSERT_EQ(0, qStreamGetTableList(&reader, 7, &tables, &count));
  ASSERT_EQ(1, count);
  EXPECT_EQ(102, tables[0].uid);
  taosMemoryFree(tables);

  tables = nullptr;
  ASSERT_EQ(0, qStreamGetHistoryTableList(&reader, 7, 19, &tables, &count));
  EXPECT_NE(nullptr, reader.tableList.historyGIdMap);
  ASSERT_EQ(3, count);
  EXPECT_EQ(101, tables[0].uid);
  EXPECT_EQ(102, tables[1].uid);
  EXPECT_EQ(103, tables[2].uid);
  taosMemoryFree(tables);

  tables = nullptr;
  ASSERT_EQ(0, qStreamGetHistoryTableList(&reader, 7, 20, &tables, &count));
  EXPECT_EQ(1, count);
  EXPECT_EQ(102, tables[0].uid);
  taosMemoryFree(tables);

  tables = nullptr;
  ASSERT_EQ(0, qStreamGetHistoryTableList(&reader, 8, 20, &tables, &count));
  EXPECT_EQ(1, count);
  EXPECT_EQ(101, tables[0].uid);
  taosMemoryFree(tables);

  EXPECT_EQ(TSDB_CODE_WAL_LOG_NOT_EXIST, qStreamGetHistoryTableList(&reader, 7, 9, &tables, &count));
  qStreamDestroyTableInfo(&reader.tableList);
}

TEST(StreamReaderTest, HistoryTableIdentitySurvivesReaderRecreation) {
  SStreamTriggerReaderInfo reader = {};
  taosInitRWLatch(&reader.lock);
  reader.groupByTbname = true;
  reader.tableList.version = 30;
  ASSERT_EQ(0, qStreamSetTableList(&reader.tableList, 102, 102));

  STableKeyInfo *tables = nullptr;
  int32_t count = 0;
  ASSERT_EQ(0, qStreamGetHistoryTableList(&reader, 101, 10, &tables, &count));
  ASSERT_EQ(1, count);
  EXPECT_EQ(101, tables[0].uid);
  EXPECT_EQ(101, tables[0].groupId);
  taosMemoryFreeClear(tables);

  EXPECT_EQ(TSDB_CODE_WAL_LOG_NOT_EXIST, qStreamGetHistoryTableList(&reader, 0, 10, &tables, &count));
  EXPECT_EQ(nullptr, tables);
  EXPECT_EQ(0, count);
  reader.isRollupReader = true;
  EXPECT_EQ(TSDB_CODE_WAL_LOG_NOT_EXIST, qStreamGetHistoryTableList(&reader, 101, 10, &tables, &count));
  reader.isRollupReader = false;
  reader.isVtableStream = true;
  EXPECT_EQ(TSDB_CODE_WAL_LOG_NOT_EXIST, qStreamGetHistoryTableList(&reader, 101, 10, &tables, &count));
  reader.isVtableStream = false;
  reader.groupByTbname = false;
  reader.tableType = TD_NORMAL_TABLE;
  reader.uid = 103;
  ASSERT_EQ(0, qStreamGetHistoryTableList(&reader, 0, 10, &tables, &count));
  ASSERT_EQ(1, count);
  EXPECT_EQ(103, tables[0].uid);
  taosMemoryFreeClear(tables);
  EXPECT_EQ(TSDB_CODE_WAL_LOG_NOT_EXIST, qStreamGetHistoryTableList(&reader, 104, 10, &tables, &count));
  qStreamDestroyTableInfo(&reader.tableList);
}

TEST(StreamReaderTest, HistoryTableMultiMembershipSurvivesRemovalAndClear) {
  SStreamTriggerReaderInfo reader = {};
  taosInitRWLatch(&reader.lock);
  reader.tableList.version = 10;
  ASSERT_EQ(0, initStreamTableListInfo(&reader.tableList, UIDMAP_MULTI));
  ASSERT_EQ(0, qStreamSetTableList(&reader.tableList, 101, 7));
  ASSERT_EQ(0, qStreamSetTableList(&reader.tableList, 101, 8));
  ASSERT_EQ(0, qStreamSetTableList(&reader.tableList, 102, 9));
  ASSERT_EQ(0, qStreamRemoveTableListAtVersion(&reader.tableList, 999, 15));
  ASSERT_EQ(0, qStreamRemoveTableListAtVersion(&reader.tableList, 101, 20));
  ASSERT_EQ(0, qStreamRemoveTableListAtVersion(&reader.tableList, 101, 30));

  STableKeyInfo *tables = nullptr;
  int32_t count = 0;
  for (uint64_t gid : {7, 8}) {
    ASSERT_EQ(0, qStreamGetHistoryTableList(&reader, gid, 19, &tables, &count));
    ASSERT_EQ(1, count);
    EXPECT_EQ(101, tables[0].uid);
    EXPECT_EQ(gid, tables[0].groupId);
    taosMemoryFreeClear(tables);
    ASSERT_EQ(0, qStreamGetHistoryTableList(&reader, gid, 20, &tables, &count));
    EXPECT_EQ(0, count);
    EXPECT_EQ(nullptr, tables);
  }
  ASSERT_EQ(0, qStreamGetHistoryTableList(&reader, 0, 20, &tables, &count));
  ASSERT_EQ(1, count);
  EXPECT_EQ(102, tables[0].uid);
  taosMemoryFreeClear(tables);
  qStreamClearTableInfo(&reader.tableList);
  ASSERT_EQ(0, qStreamSetTableList(&reader.tableList, 103, 7));
  ASSERT_EQ(0, qStreamGetHistoryTableList(&reader, 7, 30, &tables, &count));
  ASSERT_EQ(1, count);
  EXPECT_EQ(103, tables[0].uid);
  taosMemoryFreeClear(tables);
  ASSERT_EQ(0, qStreamGetHistoryTableList(&reader, 8, 30, &tables, &count));
  EXPECT_EQ(0, count);
  EXPECT_EQ(nullptr, tables);
  qStreamDestroyTableInfo(&reader.tableList);
}

namespace {

void vtResolveTestFreeColItem(void *ptr) {
  SColResolveItem *pItem = *(SColResolveItem **)ptr;
  if (pItem != nullptr) {
    taosMemoryFreeClear(pItem->tagCondJson);
    taosMemoryFree(pItem);
  }
}

void vtResolveTestFreeTagItem(void *ptr) {
  STagValue **pp = (STagValue **)ptr;
  if (pp && *pp) {
    taosMemoryFreeClear((*pp)->pData);
    taosMemoryFreeClear(*pp);
  }
}

SVTableResolveResult *makeTestResolveResult(const char *refTable, const char *refCol, const char *tagCond,
                                            const char *tagStr, bool tagFromRef, bool addUnrefCol = false) {
  auto *pRes = (SVTableResolveResult *)taosMemoryCalloc(1, sizeof(SVTableResolveResult));
  EXPECT_NE(nullptr, pRes);
  pRes->colMap = tSimpleHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_SMALLINT));
  pRes->tagMap = tSimpleHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_SMALLINT));
  EXPECT_NE(nullptr, pRes->colMap);
  EXPECT_NE(nullptr, pRes->tagMap);
  tSimpleHashSetFreeFp(pRes->colMap, vtResolveTestFreeColItem);
  tSimpleHashSetFreeFp(pRes->tagMap, vtResolveTestFreeTagItem);

  col_id_t cid1 = 1;
  auto *item = (SColResolveItem *)taosMemoryCalloc(1, sizeof(SColResolveItem));
  EXPECT_NE(nullptr, item);
  item->hasRef = true;
  item->refType = 0;
  tstrncpy(item->refDbName, "db1", sizeof(item->refDbName));
  tstrncpy(item->refTableName, refTable, sizeof(item->refTableName));
  tstrncpy(item->refColName, refCol, sizeof(item->refColName));
  if (tagCond != nullptr) {
    int32_t len = (int32_t)strlen(tagCond);
    item->tagCondJson = (char *)taosMemoryMalloc((size_t)len + 1);
    EXPECT_NE(nullptr, item->tagCondJson);
    memcpy(item->tagCondJson, tagCond, (size_t)len + 1);
    item->tagCondLen = len;
  }
  EXPECT_EQ(0, tSimpleHashPut(pRes->colMap, &cid1, sizeof(cid1), &item, sizeof(item)));

  if (addUnrefCol) {
    col_id_t cid2 = 2;
    auto *item2 = (SColResolveItem *)taosMemoryCalloc(1, sizeof(SColResolveItem));
    EXPECT_NE(nullptr, item2);
    item2->hasRef = false;
    EXPECT_EQ(0, tSimpleHashPut(pRes->colMap, &cid2, sizeof(cid2), &item2, sizeof(item2)));
  }

  col_id_t tcid1 = 100;
  auto *tv = (STagValue *)taosMemoryCalloc(1, sizeof(STagValue));
  EXPECT_NE(nullptr, tv);
  tv->type = TSDB_DATA_TYPE_BINARY;
  tv->fromRef = tagFromRef;
  if (tagStr != nullptr) {
    int32_t len = (int32_t)strlen(tagStr);
    tv->nLen = len;
    tv->pData = (char *)taosMemoryMalloc((size_t)len + 1);
    EXPECT_NE(nullptr, tv->pData);
    memcpy(tv->pData, tagStr, (size_t)len + 1);
  }
  EXPECT_EQ(0, tSimpleHashPut(pRes->tagMap, &tcid1, sizeof(tcid1), &tv, sizeof(tv)));

  return pRes;
}

class StreamVtResolveShareTest : public ::testing::Test {
 protected:
  void SetUp() override {
    savedShare_ = tsStreamVtResolveShare;
    savedSize_ = tsStreamVtResolveShareSize;
    stStreamVtResolveCacheClearAll();
  }
  void TearDown() override {
    stStreamVtResolveCacheClearAll();
    tsStreamVtResolveShare = savedShare_;
    tsStreamVtResolveShareSize = savedSize_;
  }
  bool    savedShare_ = false;
  int64_t savedSize_ = 0;
};

}  // namespace

TEST_F(StreamVtResolveShareTest, DisabledSwitchFollowsLegacyPrivatePath) {
  tsStreamVtResolveShare = false;
  tsStreamVtResolveShareSize = 512LL * 1024 * 1024;

  const uint64_t fp[2] = {11, 22};
  SVTableResolveResult *r1 = makeTestResolveResult("src_t1", "c1", nullptr, "areaA", false);
  SVTableResolveResult *r2 = makeTestResolveResult("src_t1", "c1", nullptr, "areaA", false);

  EXPECT_FALSE(stStreamVtResolveCacheIntern(1, 1000, fp, 1, 2001, r1));
  EXPECT_FALSE(stStreamVtResolveCacheIntern(1, 1000, fp, 1, 2001, r2));
  EXPECT_EQ(nullptr, r1->pShared);
  EXPECT_EQ(nullptr, r2->pShared);
  EXPECT_NE(r1->colMap, r2->colMap);
  EXPECT_NE(r1->tagMap, r2->tagMap);

  SStreamVtResolveShareStats stats = {};
  stStreamVtResolveCacheGetStats(&stats);
  EXPECT_EQ(0, stats.totalBytes);
  EXPECT_EQ(0, stats.entryCount);
  EXPECT_EQ(0, stats.hits);
  EXPECT_EQ(0, stats.misses);

  // Size == 0 also disables sharing even when bool switch is true.
  tsStreamVtResolveShare = true;
  tsStreamVtResolveShareSize = 0;
  EXPECT_FALSE(stStreamVtResolveCacheIntern(1, 1000, fp, 1, 2001, r1));
  EXPECT_EQ(nullptr, r1->pShared);

  streamVTableResolveResultDestroy(&r1);
  streamVTableResolveResultDestroy(&r2);
}

TEST_F(StreamVtResolveShareTest, SharedPayloadHitRefcountAndRelease) {
  tsStreamVtResolveShare = true;
  tsStreamVtResolveShareSize = 64LL * 1024 * 1024;

  const uint64_t fp[2] = {101, 202};
  SVTableResolveResult *r1 = makeTestResolveResult("src_t1", "c1", "{\"k\":\"v\"}", "zone1", true, true);
  SVTableResolveResult *r2 = makeTestResolveResult("src_t1", "c1", "{\"k\":\"v\"}", "zone1", true, true);
  r1->validatedPartitionSlot = 7;
  r2->validatedPartitionSlot = 99;
  r1->groupTableName = taosStrdup("grp_reader1");
  r2->groupTableName = taosStrdup("grp_reader2");

  ASSERT_TRUE(stStreamVtResolveCacheIntern(10, 5000, fp, 1, 9001, r1));
  ASSERT_NE(nullptr, r1->pShared);
  EXPECT_EQ(2, atomic_load_32(&r1->pShared->refCount));

  ASSERT_TRUE(stStreamVtResolveCacheIntern(10, 5000, fp, 1, 9001, r2));
  EXPECT_EQ(r1->pShared, r2->pShared);
  EXPECT_EQ(r1->colMap, r2->colMap);
  EXPECT_EQ(r1->tagMap, r2->tagMap);
  EXPECT_EQ(3, atomic_load_32(&r1->pShared->refCount));

  // Reader-private fields remain independent.
  EXPECT_EQ(7u, r1->validatedPartitionSlot);
  EXPECT_EQ(99u, r2->validatedPartitionSlot);
  EXPECT_STREQ("grp_reader1", r1->groupTableName);
  EXPECT_STREQ("grp_reader2", r2->groupTableName);

  SStreamVtResolveShareStats stats = {};
  stStreamVtResolveCacheGetStats(&stats);
  EXPECT_EQ(1, stats.entryCount);
  EXPECT_EQ(1, stats.misses);
  EXPECT_EQ(1, stats.hits);
  EXPECT_GT(stats.totalBytes, 0);

  // Release r1: refCount drops 3 -> 2; r2 still valid.
  SStreamVtResolvePayload *sharedPtr = r1->pShared;
  streamVTableResolveResultDestroy(&r1);
  EXPECT_EQ(2, atomic_load_32(&sharedPtr->refCount));

  col_id_t cid1 = 1;
  auto **ppCol = (SColResolveItem **)tSimpleHashGet(r2->colMap, &cid1, sizeof(cid1));
  ASSERT_NE(nullptr, ppCol);
  ASSERT_NE(nullptr, *ppCol);
  EXPECT_STREQ("src_t1", (*ppCol)->refTableName);
  EXPECT_STREQ("c1", (*ppCol)->refColName);
  EXPECT_STREQ("{\"k\":\"v\"}", (*ppCol)->tagCondJson);

  // CleanupVg removes registry ref: refCount drops 2 -> 1; r2 still alive and safe!
  stStreamVtResolveCacheCleanupVg(10);
  EXPECT_EQ(1, atomic_load_32(&sharedPtr->refCount));
  ppCol = (SColResolveItem **)tSimpleHashGet(r2->colMap, &cid1, sizeof(cid1));
  ASSERT_NE(nullptr, ppCol);
  EXPECT_STREQ("src_t1", (*ppCol)->refTableName);

  // Release last reader ref: payload freed and totalBytes returns to 0.
  streamVTableResolveResultDestroy(&r2);
  EXPECT_EQ(0, stStreamVtResolveCacheGetTotalBytes());
}

TEST_F(StreamVtResolveShareTest, IsolationByTagFilterGenerationAndReqCids) {
  tsStreamVtResolveShare = true;
  tsStreamVtResolveShareSize = 64LL * 1024 * 1024;

  // Canonical request fingerprint: reordered reqColCids share; NULL vs empty vs subset do not.
  const uint64_t tfA[2] = {1, 2};
  const uint64_t tfB[2] = {3, 4};
  SArray *cols12 = taosArrayInit(2, sizeof(col_id_t));
  SArray *cols21 = taosArrayInit(2, sizeof(col_id_t));
  SArray *colsEmpty = taosArrayInit(0, sizeof(col_id_t));
  col_id_t c1 = 1, c2 = 2;
  ASSERT_NE(nullptr, taosArrayPush(cols12, &c1));
  ASSERT_NE(nullptr, taosArrayPush(cols12, &c2));
  ASSERT_NE(nullptr, taosArrayPush(cols21, &c2));
  ASSERT_NE(nullptr, taosArrayPush(cols21, &c1));

  uint64_t fp12[2] = {}, fp21[2] = {}, fpNull[2] = {}, fpEmpty[2] = {}, fpOtherTagFilter[2] = {};
  stStreamVtResolveComputeRequestFingerprint(tfA, cols12, nullptr, false, false, fp12);
  stStreamVtResolveComputeRequestFingerprint(tfA, cols21, nullptr, false, false, fp21);
  stStreamVtResolveComputeRequestFingerprint(tfA, nullptr, nullptr, false, false, fpNull);
  stStreamVtResolveComputeRequestFingerprint(tfA, colsEmpty, nullptr, false, false, fpEmpty);
  stStreamVtResolveComputeRequestFingerprint(tfB, cols12, nullptr, false, false, fpOtherTagFilter);

  EXPECT_EQ(fp12[0], fp21[0]);
  EXPECT_EQ(fp12[1], fp21[1]);
  EXPECT_FALSE(fpNull[0] == fpEmpty[0] && fpNull[1] == fpEmpty[1]);
  EXPECT_FALSE(fp12[0] == fpOtherTagFilter[0] && fp12[1] == fpOtherTagFilter[1]);

  // Different tag filters do NOT share.
  SVTableResolveResult *rA = makeTestResolveResult("src_t1", "c1", nullptr, "z1", false);
  SVTableResolveResult *rB = makeTestResolveResult("src_t1", "c1", nullptr, "z1", false);
  ASSERT_TRUE(stStreamVtResolveCacheIntern(1, 100, fp12, 1, 500, rA));
  ASSERT_TRUE(stStreamVtResolveCacheIntern(1, 100, fpOtherTagFilter, 1, 500, rB));
  EXPECT_NE(rA->pShared, rB->pShared);

  // Higher generation invalidates old generation and does NOT share with old payload.
  SVTableResolveResult *rGen2 = makeTestResolveResult("src_t1", "c1", nullptr, "z1", false);
  ASSERT_TRUE(stStreamVtResolveCacheIntern(1, 100, fp12, 2, 500, rGen2));
  EXPECT_NE(rA->pShared, rGen2->pShared);
  EXPECT_EQ(1, atomic_load_32(&rA->pShared->refCount));    // registry dropped gen=1
  EXPECT_EQ(2, atomic_load_32(&rGen2->pShared->refCount)); // registry + rGen2

  // Stale (lower) generation is rejected and stays private.
  SVTableResolveResult *rStale = makeTestResolveResult("src_t1", "c1", nullptr, "z1", false);
  EXPECT_FALSE(stStreamVtResolveCacheIntern(1, 100, fp12, 1, 500, rStale));
  EXPECT_EQ(nullptr, rStale->pShared);

  streamVTableResolveResultDestroy(&rA);
  streamVTableResolveResultDestroy(&rB);
  streamVTableResolveResultDestroy(&rGen2);
  streamVTableResolveResultDestroy(&rStale);
  taosArrayDestroy(cols12);
  taosArrayDestroy(cols21);
  taosArrayDestroy(colsEmpty);
}

TEST_F(StreamVtResolveShareTest, FingerprintTagCidsNullEqualsEmptyAndFlagsIsolate) {
  const uint64_t tf[2] = {1, 2};
  SArray *tagsEmpty = taosArrayInit(0, sizeof(col_id_t));
  ASSERT_NE(nullptr, tagsEmpty);
  uint64_t fpNull[2] = {}, fpEmpty[2] = {}, fpOwn[2] = {}, fpLocal[2] = {}, fpTags[2] = {};
  stStreamVtResolveComputeRequestFingerprint(tf, nullptr, nullptr, false, false, fpNull);
  stStreamVtResolveComputeRequestFingerprint(tf, nullptr, tagsEmpty, false, false, fpEmpty);
  // reqTagCids NULL and empty both mean "no tags" and must share one entry.
  EXPECT_EQ(fpNull[0], fpEmpty[0]);
  EXPECT_EQ(fpNull[1], fpEmpty[1]);

  stStreamVtResolveComputeRequestFingerprint(tf, nullptr, nullptr, true, false, fpOwn);
  EXPECT_FALSE(fpNull[0] == fpOwn[0] && fpNull[1] == fpOwn[1]);
  stStreamVtResolveComputeRequestFingerprint(tf, nullptr, nullptr, false, true, fpLocal);
  EXPECT_FALSE(fpNull[0] == fpLocal[0] && fpNull[1] == fpLocal[1]);

  col_id_t tag9 = 9;
  SArray *tags9 = taosArrayInit(1, sizeof(col_id_t));
  ASSERT_NE(nullptr, tags9);
  ASSERT_NE(nullptr, taosArrayPush(tags9, &tag9));
  stStreamVtResolveComputeRequestFingerprint(tf, nullptr, tags9, false, false, fpTags);
  EXPECT_FALSE(fpNull[0] == fpTags[0] && fpNull[1] == fpTags[1]);

  taosArrayDestroy(tagsEmpty);
  taosArrayDestroy(tags9);
}

TEST_F(StreamVtResolveShareTest, InFlightSafetyUnderCleanupVgSuidAndGenAdvance) {
  tsStreamVtResolveShare = true;
  tsStreamVtResolveShareSize = 64LL * 1024 * 1024;

  struct FakeGenCtx {
    int64_t regGen;
  } ctx = {.regGen = 5};

  auto getRegGen = [](void *p, int64_t) -> int64_t { return static_cast<FakeGenCtx *>(p)->regGen; };
  const uint64_t fp[2] = {7, 8};

  // In-flight resolve captured gen=5, then metadata bumped to gen=6 before intern: rejected!
  ctx.regGen = 6;
  SVTableResolveResult *inFlightStale = makeTestResolveResult("src_t1", "c1", nullptr, "z1", false);
  EXPECT_FALSE(stStreamVtResolveCacheInternChecked(2, 200, fp, 5, 0, 801, inFlightStale, &ctx, getRegGen));
  EXPECT_EQ(nullptr, inFlightStale->pShared);
  streamVTableResolveResultDestroy(&inFlightStale);

  // Normal intern at gen=6 for suid=200 and suid=201.
  SVTableResolveResult *r200 = makeTestResolveResult("src_t1", "c1", nullptr, "z1", false);
  SVTableResolveResult *r201 = makeTestResolveResult("src_t2", "c2", nullptr, "z2", false);
  ASSERT_TRUE(stStreamVtResolveCacheInternChecked(2, 200, fp, 6, 0, 801, r200, &ctx, getRegGen));
  ASSERT_TRUE(stStreamVtResolveCacheInternChecked(2, 201, fp, 6, 0, 802, r201, &ctx, getRegGen));

  // CleanupSuid with dropGen=7 drops suid=200 (gen 6 < 7) while keeping suid=201 untouched.
  stStreamVtResolveCacheCleanupSuid(2, 200, 7);
  EXPECT_EQ(1, atomic_load_32(&r200->pShared->refCount));
  EXPECT_EQ(2, atomic_load_32(&r201->pShared->refCount));

  // CleanupSuid with dropGen <= current gen does NOT drop a newer incarnation.
  stStreamVtResolveCacheCleanupSuid(2, 201, 6);
  EXPECT_EQ(2, atomic_load_32(&r201->pShared->refCount));

  // CleanupVg on vgId=2 drops vgId=2 while leaving vgId=3 untouched.
  SVTableResolveResult *rVg3 = makeTestResolveResult("src_t3", "c3", nullptr, "z3", false);
  ASSERT_TRUE(stStreamVtResolveCacheIntern(3, 300, fp, 6, 803, rVg3));
  stStreamVtResolveCacheCleanupVg(2);
  EXPECT_EQ(1, atomic_load_32(&r201->pShared->refCount));
  EXPECT_EQ(2, atomic_load_32(&rVg3->pShared->refCount));

  streamVTableResolveResultDestroy(&r200);
  streamVTableResolveResultDestroy(&r201);
  streamVTableResolveResultDestroy(&rVg3);
  stStreamVtResolveCacheCleanupVg(3);
  EXPECT_EQ(0, stStreamVtResolveCacheGetTotalBytes());
}

TEST_F(StreamVtResolveShareTest, RemoteMultiHopChangeKeepsOtherReaderBaselineIntact) {
  tsStreamVtResolveShare = true;
  tsStreamVtResolveShareSize = 64LL * 1024 * 1024;

  const uint64_t fp[2] = {55, 66};
  SVTableResolveResult *r1Old = makeTestResolveResult("src_old", "c1", nullptr, "v1", true);
  SVTableResolveResult *r2Old = makeTestResolveResult("src_old", "c1", nullptr, "v1", true);
  ASSERT_TRUE(stStreamVtResolveCacheIntern(1, 100, fp, 1, 900, r1Old));
  ASSERT_TRUE(stStreamVtResolveCacheIntern(1, 100, fp, 1, 900, r2Old));
  ASSERT_EQ(r1Old->pShared, r2Old->pShared);
  SStreamVtResolvePayload *pOld = r1Old->pShared;
  EXPECT_EQ(3, atomic_load_32(&pOld->refCount));

  // Remote source changes to src_new under the SAME local vtableGen=1.
  SVTableResolveResult *r1New = makeTestResolveResult("src_new", "c1", nullptr, "v1", true);
  ASSERT_TRUE(stStreamVtResolveCacheIntern(1, 100, fp, 1, 900, r1New));
  EXPECT_NE(pOld, r1New->pShared);
  EXPECT_EQ(2, atomic_load_32(&pOld->refCount));        // registry dropped pOld; r1Old + r2Old remain
  EXPECT_EQ(2, atomic_load_32(&r1New->pShared->refCount));

  // Reader 1 swaps its cache entry to r1New and frees r1Old.
  streamVTableResolveResultDestroy(&r1Old);
  EXPECT_EQ(1, atomic_load_32(&pOld->refCount));  // Reader 2 still pins pOld untouched!

  // Verify Reader 2 still observes "src_old" so its recheck detects the change.
  col_id_t cid1 = 1;
  auto **ppOldCol = (SColResolveItem **)tSimpleHashGet(r2Old->colMap, &cid1, sizeof(cid1));
  ASSERT_NE(nullptr, ppOldCol);
  EXPECT_STREQ("src_old", (*ppOldCol)->refTableName);

  // Reader 2 rechecks and interns r2New -> hits r1New's shared payload, then drops r2Old (pOld freed).
  SVTableResolveResult *r2New = makeTestResolveResult("src_new", "c1", nullptr, "v1", true);
  ASSERT_TRUE(stStreamVtResolveCacheIntern(1, 100, fp, 1, 900, r2New));
  EXPECT_EQ(r1New->pShared, r2New->pShared);
  EXPECT_EQ(3, atomic_load_32(&r1New->pShared->refCount));
  streamVTableResolveResultDestroy(&r2Old);

  streamVTableResolveResultDestroy(&r1New);
  streamVTableResolveResultDestroy(&r2New);
  stStreamVtResolveCacheCleanupVg(1);
  EXPECT_EQ(0, stStreamVtResolveCacheGetTotalBytes());
}

TEST_F(StreamVtResolveShareTest, SharedMatchesPrivateValueEquality) {
  const uint64_t fp[2] = {77, 88};
  SVTableResolveResult *privRes = makeTestResolveResult("src_eq", "val_col", "{\"a\":1}", "tag_val", true, true);
  SVTableResolveResult *shrRes1 = makeTestResolveResult("src_eq", "val_col", "{\"a\":1}", "tag_val", true, true);
  SVTableResolveResult *shrRes2 = makeTestResolveResult("src_eq", "val_col", "{\"a\":1}", "tag_val", true, true);

  tsStreamVtResolveShare = true;
  tsStreamVtResolveShareSize = 64LL * 1024 * 1024;
  ASSERT_TRUE(stStreamVtResolveCacheIntern(4, 400, fp, 1, 901, shrRes1));
  ASSERT_TRUE(stStreamVtResolveCacheIntern(4, 400, fp, 1, 901, shrRes2));
  ASSERT_EQ(shrRes1->pShared, shrRes2->pShared);

  // Entry-by-entry comparison between private result and shared hit result.
  ASSERT_EQ(tSimpleHashGetSize(privRes->colMap), tSimpleHashGetSize(shrRes2->colMap));
  void   *iter = nullptr;
  int32_t slot = 0;
  while ((iter = tSimpleHashIterate(privRes->colMap, iter, &slot)) != nullptr) {
    col_id_t         cid = *(col_id_t *)tSimpleHashGetKey(iter, nullptr);
    SColResolveItem *pA = *(SColResolveItem **)iter;
    auto           **ppB = (SColResolveItem **)tSimpleHashGet(shrRes2->colMap, &cid, sizeof(cid));
    ASSERT_NE(nullptr, ppB);
    SColResolveItem *pB = *ppB;
    ASSERT_NE(nullptr, pB);
    EXPECT_EQ(pA->hasRef, pB->hasRef);
    EXPECT_EQ(pA->refType, pB->refType);
    EXPECT_STREQ(pA->refSourceName, pB->refSourceName);
    EXPECT_STREQ(pA->refSchemaName, pB->refSchemaName);
    EXPECT_STREQ(pA->refDbName, pB->refDbName);
    EXPECT_STREQ(pA->refTableName, pB->refTableName);
    EXPECT_STREQ(pA->refColName, pB->refColName);
    EXPECT_EQ(pA->tagCondLen, pB->tagCondLen);
    if (pA->tagCondLen > 0) {
      EXPECT_EQ(0, memcmp(pA->tagCondJson, pB->tagCondJson, (size_t)pA->tagCondLen));
    }
  }

  ASSERT_EQ(tSimpleHashGetSize(privRes->tagMap), tSimpleHashGetSize(shrRes2->tagMap));
  iter = nullptr;
  slot = 0;
  while ((iter = tSimpleHashIterate(privRes->tagMap, iter, &slot)) != nullptr) {
    col_id_t   cid = *(col_id_t *)tSimpleHashGetKey(iter, nullptr);
    STagValue *tA = *(STagValue **)iter;
    auto     **ppB = (STagValue **)tSimpleHashGet(shrRes2->tagMap, &cid, sizeof(cid));
    ASSERT_NE(nullptr, ppB);
    STagValue *tB = *ppB;
    ASSERT_NE(nullptr, tB);
    EXPECT_EQ(tA->type, tB->type);
    EXPECT_EQ(tA->fromRef, tB->fromRef);
    EXPECT_EQ(tA->nLen, tB->nLen);
    if (tA->pData != nullptr) {
      ASSERT_NE(nullptr, tB->pData);
      EXPECT_EQ(0, memcmp(tA->pData, tB->pData, (size_t)tA->nLen));
    }
  }

  streamVTableResolveResultDestroy(&privRes);
  streamVTableResolveResultDestroy(&shrRes1);
  streamVTableResolveResultDestroy(&shrRes2);
}

TEST_F(StreamVtResolveShareTest, BudgetCapAndIdleEviction) {
  tsStreamVtResolveShare = true;
  const uint64_t fp[2] = {33, 44};

  SVTableResolveResult *rA = makeTestResolveResult("src_a", "c1", nullptr, "ta", false);
  int64_t oneBytes = stStreamVtResolveEstimatePayloadBytes(rA->colMap, rA->tagMap);
  ASSERT_GT(oneBytes, 0);
  // Budget fits exactly 1 entry, not 2.
  tsStreamVtResolveShareSize = oneBytes + 64;

  ASSERT_TRUE(stStreamVtResolveCacheIntern(5, 500, fp, 1, 1001, rA));
  EXPECT_EQ(oneBytes, stStreamVtResolveCacheGetTotalBytes());

  // Make entry A idle (only registry holds refCount==1).
  streamVTableResolveResultDestroy(&rA);
  EXPECT_EQ(oneBytes, stStreamVtResolveCacheGetTotalBytes());

  // Inserting entry B triggers idle eviction of A and succeeds.
  SVTableResolveResult *rB = makeTestResolveResult("src_b", "c1", nullptr, "tb", false);
  ASSERT_TRUE(stStreamVtResolveCacheIntern(5, 500, fp, 1, 1002, rB));
  SStreamVtResolveShareStats stats = {};
  stStreamVtResolveCacheGetStats(&stats);
  EXPECT_GE(stats.evictions, 1);
  EXPECT_EQ(1, stats.entryCount);

  // Entry B is actively pinned (refCount==2): inserting C cannot evict B, degrades to private.
  SVTableResolveResult *rC = makeTestResolveResult("src_c", "c1", nullptr, "tc", false);
  EXPECT_FALSE(stStreamVtResolveCacheIntern(5, 500, fp, 1, 1003, rC));
  EXPECT_EQ(nullptr, rC->pShared);
  EXPECT_NE(nullptr, rB->pShared);

  streamVTableResolveResultDestroy(&rB);
  // Destroying rB drops refCount 2->1 (idle): the sequence advances, so the
  // next saturated intern must scan again and evict B instead of staying in
  // the skip state forever.
  SVTableResolveResult *rD = makeTestResolveResult("src_d", "c1", nullptr, "td", false);
  ASSERT_TRUE(stStreamVtResolveCacheIntern(5, 500, fp, 1, 1004, rD));
  EXPECT_NE(nullptr, rD->pShared);
  stStreamVtResolveCacheGetStats(&stats);
  EXPECT_GE(stats.evictions, 2);
  streamVTableResolveResultDestroy(&rD);
  streamVTableResolveResultDestroy(&rC);
  stStreamVtResolveCacheCleanupVg(5);
  EXPECT_EQ(0, stStreamVtResolveCacheGetTotalBytes());
}

TEST_F(StreamVtResolveShareTest, ConcurrentInternUnrefWithCleanup) {
  tsStreamVtResolveShare = true;
  tsStreamVtResolveShareSize = 64LL * 1024 * 1024;
  const uint64_t fp[2] = {77, 88};
  std::vector<std::thread> threads;
  for (int t = 0; t < 4; ++t) {
    threads.emplace_back([&, t]() {
      for (int i = 0; i < 200; ++i) {
        SVTableResolveResult *r = makeTestResolveResult("src_t", "c1", nullptr, "z", false);
        stStreamVtResolveCacheIntern(7, 700, fp, 1, 2000 + (i % 8), r);
        streamVTableResolveResultDestroy(&r);
      }
    });
  }
  threads.emplace_back([&]() {
    for (int i = 0; i < 100; ++i) {
      stStreamVtResolveCacheCleanupVg(7);
      std::this_thread::sleep_for(std::chrono::microseconds(200));
    }
  });
  for (auto &th : threads) th.join();
  stStreamVtResolveCacheCleanupVg(7);
  EXPECT_EQ(0, stStreamVtResolveCacheGetTotalBytes());
}

TEST_F(StreamVtResolveShareTest, ConcurrentEvictionAndUnref) {
  tsStreamVtResolveShare = true;
  const uint64_t fp[2] = {91, 92};
  SVTableResolveResult *probe = makeTestResolveResult("src_x", "c1", nullptr, "tx", false);
  int64_t oneBytes = stStreamVtResolveEstimatePayloadBytes(probe->colMap, probe->tagMap);
  streamVTableResolveResultDestroy(&probe);
  ASSERT_GT(oneBytes, 0);
  // Budget fits exactly one entry so every intern goes through idle eviction.
  tsStreamVtResolveShareSize = oneBytes + 64;
  std::vector<std::thread> threads;
  for (int t = 0; t < 4; ++t) {
    threads.emplace_back([&, t]() {
      for (int i = 0; i < 200; ++i) {
        SVTableResolveResult *r = makeTestResolveResult("src_t", "c1", nullptr, "z", false);
        stStreamVtResolveCacheIntern(9, 900, fp, 1, 3000 + (i % 4), r);
        streamVTableResolveResultDestroy(&r);
      }
    });
  }
  for (auto &th : threads) th.join();
  stStreamVtResolveCacheCleanupVg(9);
  EXPECT_EQ(0, stStreamVtResolveCacheGetTotalBytes());
}

