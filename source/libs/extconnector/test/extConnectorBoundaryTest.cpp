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
#include <array>
#include <atomic>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <limits>
#include <string>
#include <thread>
#include <vector>

extern "C" {
#include "extConnectorInt.h"
#include "extDialect.h"
#ifdef TD_ENTERPRISE
#include "extInfluxHttpCommon.h"
#include "extInfluxV1.h"
#endif
#include "decimal.h"
#include "osSleep.h"
#include "osTime.h"
#include "tdatablock.h"
#include "tdef.h"
#include "ttypes.h"
}

namespace {

int32_t poolConnectCalls = 0;
int32_t poolDisconnectCalls = 0;

int32_t connectPoolDatabase(const SExtSourceCfg* config, void** connection) {
  ++poolConnectCalls;
  *connection = new std::string(config->default_database);
  return TSDB_CODE_SUCCESS;
}

int32_t failConnectPoolDatabase(const SExtSourceCfg* config, void** connection) {
  (void)connection;
  ++poolConnectCalls;
  // Unknown remote database: emulate the provider rejecting the connection.
  (void)config;
  return TSDB_CODE_EXT_CONNECT_FAILED;
}

void disconnectPoolDatabase(void* connection) {
  ++poolDisconnectCalls;
  delete static_cast<std::string*>(connection);
}

// Race regression: the creator of a pool must not remove it while a concurrent
// borrower holds a healthy connection from it.  Removing it anyway would stop
// the borrowed connection from being counted by extSourceLiveConnections()
// (taosHashIterate skips deleted nodes) and allow replacement pools to exceed
// the per-source cap.
std::atomic<int32_t> raceConnectCalls{0};
std::atomic<bool>    raceCreatorEnteredConnect{false};
std::atomic<bool>    raceBorrowerConnectSucceeded{false};

int32_t raceConnect(const SExtSourceCfg* config, void** connection) {
  int32_t call = raceConnectCalls.fetch_add(1) + 1;
  if (call == 1) {
    // Pool creator: keep the first connect() pending until the concurrent
    // borrower's connect() has succeeded, then fail.  The timeout guards
    // against a stalled borrower thread.
    raceCreatorEnteredConnect = true;
    int64_t deadline = taosGetTimestampMs() + 10000;
    while (!raceBorrowerConnectSucceeded.load() && taosGetTimestampMs() < deadline) {
      taosMsleep(1);
    }
    return TSDB_CODE_EXT_CONNECT_FAILED;
  }
  *connection = new std::string(config->default_database);
  if (call == 2) raceBorrowerConnectSucceeded = true;
  return TSDB_CODE_SUCCESS;
}

class ExternalDatabasePoolTest : public ::testing::Test {
 protected:
  void SetUp() override {
    SExtConnectorModuleCfg config = {};
    config.max_pool_size_per_source = 2;
    ASSERT_EQ(extConnectorModuleInit(&config), TSDB_CODE_SUCCESS);
    for (auto sourceType : {EXT_SOURCE_MYSQL, EXT_SOURCE_INFLUXDB}) {
      SExtProvider provider = {};
      provider.type = sourceType;
      provider.connect = connectPoolDatabase;
      provider.disconnect = disconnectPoolDatabase;
      gExtProviders[sourceType] = provider;
    }
    poolConnectCalls = 0;
    poolDisconnectCalls = 0;
  }

  void TearDown() override { extConnectorModuleDestroy(); }

  SExtSourceCfg config(EExtSourceType sourceType, const char* database) {
    SExtSourceCfg result = {};
    result.source_type = sourceType;
    result.meta_version = 1;
    tstrncpy(result.source_name, "shared_source", sizeof(result.source_name));
    tstrncpy(result.default_database, database, sizeof(result.default_database));
    return result;
  }

  void fetch(const SExtSourceCfg& config) {
    SExtConnectorHandle* handle = nullptr;
    ASSERT_EQ(extConnectorOpen(&config, &handle), TSDB_CODE_SUCCESS);
    ASSERT_NE(handle, nullptr);
    EXPECT_EQ(*static_cast<std::string*>(handle->pEntry->pConn), config.default_database);
    extConnectorClose(handle);
  }
};

TEST_F(ExternalDatabasePoolTest, MysqlStreamAndQueryContextsReuseConnections) {
  for (int32_t iteration = 0; iteration < 3; ++iteration) {
    fetch(config(EXT_SOURCE_MYSQL, ""));
    fetch(config(EXT_SOURCE_MYSQL, "db_a"));
  }
  EXPECT_EQ(poolConnectCalls, 2);
  EXPECT_EQ(poolDisconnectCalls, 0);
}

TEST_F(ExternalDatabasePoolTest, InfluxDatabasesReuseIndependentConnections) {
  for (int32_t iteration = 0; iteration < 3; ++iteration) {
    fetch(config(EXT_SOURCE_INFLUXDB, "db_a"));
    fetch(config(EXT_SOURCE_INFLUXDB, "db_b"));
  }
  EXPECT_EQ(poolConnectCalls, 2);
  EXPECT_EQ(poolDisconnectCalls, 0);
}

TEST_F(ExternalDatabasePoolTest, ConfigRefreshResolvesTimeoutOptions) {
  auto source = config(EXT_SOURCE_INFLUXDB, "db_a");
  for (int32_t version = 1; version <= 2; ++version) {
    source.meta_version = version;
    tstrncpy(source.options, version == 1
                                ? "{\"connect_timeout_ms\":\"2000\",\"read_timeout_ms\":\"4000\"}"
                                : "{\"connect_timeout_ms\":\"500\",\"read_timeout_ms\":\"1000\"}",
             sizeof(source.options));
    SExtConnectorHandle* handle = nullptr;
    ASSERT_EQ(TSDB_CODE_SUCCESS, extConnectorOpen(&source, &handle));
    EXPECT_EQ(version == 1 ? 2000 : 500, handle->pPool->cfg.conn_timeout_ms);
    EXPECT_EQ(version == 1 ? 4000 : 1000, handle->pPool->cfg.query_timeout_ms);
    extConnectorClose(handle);
  }
  EXPECT_EQ(2, poolConnectCalls);
  EXPECT_EQ(1, poolDisconnectCalls);
}

TEST_F(ExternalDatabasePoolTest, RemoveSourceRemovesEveryDatabaseAndPreservesBorrowedHandles) {
  auto firstConfig = config(EXT_SOURCE_INFLUXDB, "db_a");
  auto secondConfig = config(EXT_SOURCE_INFLUXDB, "db_b");
  SExtConnectorHandle* borrowed = nullptr;
  ASSERT_EQ(extConnectorOpen(&firstConfig, &borrowed), TSDB_CODE_SUCCESS);
  fetch(secondConfig);
  extConnectorPoolRemove("shared_source");
  EXPECT_EQ(poolDisconnectCalls, 1);
  EXPECT_EQ(*static_cast<std::string*>(borrowed->pEntry->pConn), "db_a");
  extConnectorClose(borrowed);
  EXPECT_EQ(poolDisconnectCalls, 2);
  fetch(firstConfig);
  fetch(secondConfig);
  EXPECT_EQ(poolConnectCalls, 4);
}

TEST_F(ExternalDatabasePoolTest, SourceLimitIsSharedAcrossDatabases) {
  auto firstConfig = config(EXT_SOURCE_INFLUXDB, "db_a");
  auto secondConfig = config(EXT_SOURCE_INFLUXDB, "db_b");
  SExtConnectorHandle* first = nullptr;
  SExtConnectorHandle* second = nullptr;
  ASSERT_EQ(extConnectorOpen(&firstConfig, &first), TSDB_CODE_SUCCESS);
  ASSERT_EQ(extConnectorOpen(&secondConfig, &second), TSDB_CODE_SUCCESS);
  auto thirdConfig = config(EXT_SOURCE_INFLUXDB, "db_c");
  SExtConnectorHandle* handle = nullptr;
  EXPECT_EQ(extConnectorOpen(&thirdConfig, &handle), TSDB_CODE_EXT_RESOURCE_EXHAUSTED);
  extConnectorClose(handle);
  EXPECT_EQ(poolConnectCalls, 2);
  extConnectorClose(first);
  extConnectorClose(second);
}

TEST_F(ExternalDatabasePoolTest, IdleConnectionsCanBeReclaimedForAnotherDatabase) {
  fetch(config(EXT_SOURCE_INFLUXDB, "db_a"));
  fetch(config(EXT_SOURCE_INFLUXDB, "db_b"));
  fetch(config(EXT_SOURCE_INFLUXDB, "db_c"));
  EXPECT_EQ(poolConnectCalls, 3);
  EXPECT_EQ(poolDisconnectCalls, 1);
  fetch(config(EXT_SOURCE_INFLUXDB, "db_c"));
  EXPECT_EQ(poolConnectCalls, 3);
}

TEST_F(ExternalDatabasePoolTest, RepeatedReclamationKeepsConnectionsInTheirDatabase) {
  for (int32_t iteration = 0; iteration < 10; ++iteration) {
    for (const char* database : {"db_a", "db_b", "db_c", "db_d"}) {
      fetch(config(EXT_SOURCE_INFLUXDB, database));
      EXPECT_LE(poolConnectCalls - poolDisconnectCalls, 2);
    }
  }
  extConnectorPoolRemove("shared_source");
  EXPECT_EQ(poolConnectCalls, poolDisconnectCalls);
}

TEST_F(ExternalDatabasePoolTest, RemovingSourceDoesNotRemoveOtherSources) {
  auto otherConfig = config(EXT_SOURCE_MYSQL, "db_a");
  tstrncpy(otherConfig.source_name, "other_source", sizeof(otherConfig.source_name));
  fetch(config(EXT_SOURCE_MYSQL, "db_a"));
  fetch(config(EXT_SOURCE_MYSQL, "db_b"));
  fetch(otherConfig);
  extConnectorPoolRemove("shared_source");
  EXPECT_EQ(poolDisconnectCalls, 2);
  fetch(otherConfig);
  EXPECT_EQ(poolConnectCalls, 3);
}

TEST_F(ExternalDatabasePoolTest, FailedConnectsDoNotAccumulateEmptyPools) {
  gExtProviders[EXT_SOURCE_MYSQL].connect = failConnectPoolDatabase;
  for (const char* database : {"missing_a", "missing_b", "missing_c", "missing_d"}) {
    auto cfg = config(EXT_SOURCE_MYSQL, database);
    SExtConnectorHandle* handle = nullptr;
    EXPECT_EQ(extConnectorOpen(&cfg, &handle), TSDB_CODE_EXT_CONNECT_FAILED);
    EXPECT_EQ(handle, nullptr);
  }
  EXPECT_EQ(poolConnectCalls, 4);
  EXPECT_EQ(extConnectorPoolCount(), 0);

  // A healthy provider still connects afterwards and leaves exactly one pool.
  gExtProviders[EXT_SOURCE_MYSQL].connect = connectPoolDatabase;
  fetch(config(EXT_SOURCE_MYSQL, "db_a"));
  EXPECT_EQ(extConnectorPoolCount(), 1);
}

TEST_F(ExternalDatabasePoolTest, FailedCreatorKeepsPoolBorrowedByAnotherThread) {
  // Fixture caps the source at 2 connections (max_pool_size_per_source = 2).
  gExtProviders[EXT_SOURCE_MYSQL].connect = raceConnect;
  raceConnectCalls = 0;
  raceCreatorEnteredConnect = false;
  raceBorrowerConnectSucceeded = false;

  auto creatorCfg = config(EXT_SOURCE_MYSQL, "db_a");
  auto borrowerCfg = config(EXT_SOURCE_MYSQL, "db_a");

  int32_t creatorCode = TSDB_CODE_SUCCESS;
  SExtConnectorHandle* creatorHandle = nullptr;
  std::thread creator([&] { creatorCode = extConnectorOpen(&creatorCfg, &creatorHandle); });

  // Wait until the creator's connect() is pending, then start the borrower so
  // the creator is deterministically the first connect() caller.  The borrower
  // is started regardless: if the creator never entered connect(), the
  // borrower simply wins the race and the assertions below fail — but both
  // threads are always joined.
  int64_t deadline = taosGetTimestampMs() + 10000;
  while (!raceCreatorEnteredConnect.load() && taosGetTimestampMs() < deadline) {
    taosMsleep(1);
  }

  int32_t borrowerCode = TSDB_CODE_SUCCESS;
  SExtConnectorHandle* borrowerHandle = nullptr;
  std::thread borrower([&] { borrowerCode = extConnectorOpen(&borrowerCfg, &borrowerHandle); });

  creator.join();
  borrower.join();

  ASSERT_TRUE(raceCreatorEnteredConnect.load());

  EXPECT_EQ(creatorCode, TSDB_CODE_EXT_CONNECT_FAILED);
  EXPECT_EQ(creatorHandle, nullptr);
  EXPECT_EQ(borrowerCode, TSDB_CODE_SUCCESS);
  ASSERT_NE(borrowerHandle, nullptr);

  // The pool must survive: it was created by the failed open() but is still
  // borrowed by the concurrent one.
  EXPECT_EQ(extConnectorPoolCount(), 1);

  // The borrowed connection still counts against the per-source cap of 2:
  // a third open() succeeds but a fourth is refused.
  auto thirdCfg = config(EXT_SOURCE_MYSQL, "db_b");
  SExtConnectorHandle* third = nullptr;
  EXPECT_EQ(extConnectorOpen(&thirdCfg, &third), TSDB_CODE_SUCCESS);
  ASSERT_NE(third, nullptr);
  auto fourthCfg = config(EXT_SOURCE_MYSQL, "db_c");
  SExtConnectorHandle* fourth = nullptr;
  EXPECT_EQ(extConnectorOpen(&fourthCfg, &fourth), TSDB_CODE_EXT_RESOURCE_EXHAUSTED);
  EXPECT_EQ(fourth, nullptr);

  extConnectorClose(third);
  extConnectorClose(borrowerHandle);
}

TEST(ExternalDatabasePoolReclaimTest, EmptyPoolsAreReclaimedAfterTtl) {
  SExtConnectorModuleCfg moduleCfg = {};
  moduleCfg.max_pool_size_per_source = 2;
  moduleCfg.idle_conn_ttl_s = 1;
  ASSERT_EQ(extConnectorModuleInit(&moduleCfg), TSDB_CODE_SUCCESS);
  for (auto sourceType : {EXT_SOURCE_MYSQL, EXT_SOURCE_INFLUXDB}) {
    SExtProvider provider = {};
    provider.type = sourceType;
    provider.connect = connectPoolDatabase;
    provider.disconnect = disconnectPoolDatabase;
    gExtProviders[sourceType] = provider;
  }

  SExtSourceCfg srcCfg = {};
  srcCfg.source_type = EXT_SOURCE_INFLUXDB;
  srcCfg.meta_version = 1;
  tstrncpy(srcCfg.source_name, "shared_source", sizeof(srcCfg.source_name));
  tstrncpy(srcCfg.default_database, "db_a", sizeof(srcCfg.default_database));

  SExtConnectorHandle* handle = nullptr;
  ASSERT_EQ(extConnectorOpen(&srcCfg, &handle), TSDB_CODE_SUCCESS);
  ASSERT_NE(handle, nullptr);
  extConnectorClose(handle);
  EXPECT_EQ(extConnectorPoolCount(), 1);

  // The eviction thread disconnects the idle connection after the 1s TTL and
  // reclaims the now-empty pool in the same pass (its scan interval is ~10s).
  // Poll up to 20s instead of sleeping a fixed long interval.
  int64_t deadline = taosGetTimestampMs() + 20000;
  while (extConnectorPoolCount() > 0 && taosGetTimestampMs() < deadline) {
    taosMsleep(200);
  }
  EXPECT_EQ(extConnectorPoolCount(), 0);

  extConnectorModuleDestroy();
}

// Regression for the TTL-reclaim race: the reclaim pass re-verifies emptiness
// under the write lock, so a pool borrowed between the candidate check and the
// removal is kept.  The test overlaps the reclaim path with open()/close() and
// asserts the pool state stays consistent and usable.
TEST(ExternalDatabasePoolReclaimTest, ReclaimRacingWithBorrowsKeepsPoolConsistent) {
  SExtConnectorModuleCfg moduleCfg = {};
  moduleCfg.max_pool_size_per_source = 2;
  moduleCfg.idle_conn_ttl_s = 1;
  ASSERT_EQ(extConnectorModuleInit(&moduleCfg), TSDB_CODE_SUCCESS);
  for (auto sourceType : {EXT_SOURCE_MYSQL, EXT_SOURCE_INFLUXDB}) {
    SExtProvider provider = {};
    provider.type = sourceType;
    provider.connect = connectPoolDatabase;
    provider.disconnect = disconnectPoolDatabase;
    gExtProviders[sourceType] = provider;
  }

  SExtSourceCfg srcCfg = {};
  srcCfg.source_type = EXT_SOURCE_INFLUXDB;
  srcCfg.meta_version = 1;
  tstrncpy(srcCfg.source_name, "shared_source", sizeof(srcCfg.source_name));
  tstrncpy(srcCfg.default_database, "db_a", sizeof(srcCfg.default_database));

  // A borrowed connection keeps the pool alive even when the reclaim pass is
  // forced with a far-future timestamp.
  SExtConnectorHandle* borrowed = nullptr;
  ASSERT_EQ(extConnectorOpen(&srcCfg, &borrowed), TSDB_CODE_SUCCESS);
  ASSERT_NE(borrowed, nullptr);
  extConnectorReclaimExpiredEmptyPools(taosGetTimestampMs() + 3600000, 1000);
  EXPECT_EQ(extConnectorPoolCount(), 1);
  extConnectorClose(borrowed);

  // Overlap the forced reclaim pass with a concurrent borrower loop to
  // exercise the window between "verify empty" and "remove".
  std::atomic<bool>    stop{false};
  std::atomic<int32_t> openFailures{0};
  std::thread borrower([&] {
    while (!stop.load()) {
      SExtConnectorHandle* handle = nullptr;
      if (extConnectorOpen(&srcCfg, &handle) != TSDB_CODE_SUCCESS) {
        ++openFailures;
        continue;
      }
      extConnectorClose(handle);
    }
  });

  int64_t deadline = taosGetTimestampMs() + 3000;
  while (taosGetTimestampMs() < deadline) {
    extConnectorReclaimExpiredEmptyPools(taosGetTimestampMs() + 3600000, 1000);
    taosMsleep(10);
  }
  stop = true;
  borrower.join();

  EXPECT_EQ(openFailures.load(), 0);

  // After the borrower stops, the pool holds one idle connection: reclaim does
  // not drop it, and a fresh open() reuses the connection.
  EXPECT_EQ(extConnectorPoolCount(), 1);
  SExtConnectorHandle* handle = nullptr;
  EXPECT_EQ(extConnectorOpen(&srcCfg, &handle), TSDB_CODE_SUCCESS);
  ASSERT_NE(handle, nullptr);
  extConnectorClose(handle);
  EXPECT_EQ(extConnectorPoolCount(), 1);

  extConnectorModuleDestroy();
}

TEST_F(ExternalDatabasePoolTest, ConnectionConfigChangeStillInvalidatesMatchingPool) {
  auto firstConfig = config(EXT_SOURCE_MYSQL, "db_a");
  auto secondConfig = config(EXT_SOURCE_MYSQL, "db_b");
  fetch(firstConfig);
  fetch(secondConfig);
  tstrncpy(firstConfig.host, "updated_host", sizeof(firstConfig.host));
  fetch(firstConfig);
  fetch(secondConfig);
  EXPECT_EQ(poolConnectCalls, 3);
  EXPECT_EQ(poolDisconnectCalls, 1);
}

class ColumnDataGuard {
 public:
  ColumnDataGuard(int16_t type, int32_t bytes, int32_t rows = 4) : data_(createColumnInfoData(type, bytes, 1)) {
    EXPECT_EQ(TSDB_CODE_SUCCESS, colInfoDataEnsureCapacity(&data_, rows, true));
    for (int32_t row = 0; row < rows; ++row) {
      colDataSetNULL(&data_, row);
    }
  }
  ~ColumnDataGuard() { colDataDestroy(&data_); }

  SColumnInfoData* get() { return &data_; }

 private:
  SColumnInfoData data_;
};

const std::array<EExtSourceType, 5> kProviders = {
    EXT_SOURCE_MYSQL,
    EXT_SOURCE_POSTGRESQL,
    EXT_SOURCE_INFLUXDB,
    EXT_SOURCE_SQLSERVER,
    EXT_SOURCE_ORACLE,
};

std::string getVarData(const SColumnInfoData* column, int32_t row) {
  const char* value = colDataGetData(column, row);
  return std::string(varDataVal(value), varDataLen(value));
}

std::vector<char> getBlobData(const SColumnInfoData* column, int32_t row) {
  const char* value = colDataGetData(column, row);
  return std::vector<char>(blobDataVal(value), blobDataVal(value) + blobDataLen(value));
}

int64_t getSignedInteger(const SColumnInfoData* column, int8_t type, int32_t row) {
  const char* value = colDataGetData(column, row);
  switch (type) {
    case TSDB_DATA_TYPE_TINYINT: return *(const int8_t*)value;
    case TSDB_DATA_TYPE_SMALLINT: return *(const int16_t*)value;
    case TSDB_DATA_TYPE_INT: return *(const int32_t*)value;
    case TSDB_DATA_TYPE_BIGINT: return *(const int64_t*)value;
    default: return 0;
  }
}

uint64_t getUnsignedInteger(const SColumnInfoData* column, int8_t type, int32_t row) {
  const char* value = colDataGetData(column, row);
  switch (type) {
    case TSDB_DATA_TYPE_UTINYINT: return *(const uint8_t*)value;
    case TSDB_DATA_TYPE_USMALLINT: return *(const uint16_t*)value;
    case TSDB_DATA_TYPE_UINT: return *(const uint32_t*)value;
    case TSDB_DATA_TYPE_UBIGINT: return *(const uint64_t*)value;
    default: return 0;
  }
}

std::string getDecimal128(const SColumnInfoData* column, int32_t row) {
  char text[64] = {0};
  EXPECT_EQ(TSDB_CODE_SUCCESS,
            decimal128ToStr((const DecimalType*)colDataGetData(column, row), column->info.scale, text, sizeof(text)));
  return text;
}

int32_t fakeFetchBatch(EExtSourceType provider, int8_t tdType, const std::vector<std::string>& values,
                       SColumnInfoData* column, int32_t firstRow) {
  for (size_t index = 0; index < values.size(); ++index) {
    const std::string& value = values[index];
    int32_t code = extValueConvert(provider, tdType, value.data(), (int32_t)value.size(), column,
                                   firstRow + (int32_t)index);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }
  return TSDB_CODE_SUCCESS;
}

}  // namespace

TEST(ExtConnectorMetadataIngressTest, RejectsRawIdentifiersBeforeFixedBufferCopy) {
  const std::string prefix63(63, 'p');
  const std::string prefix64(64, 'p');
  const std::string prefix191(191, 't');
  const std::string prefix192(192, 't');

  for (EExtSourceType provider : kProviders) {
    SCOPED_TRACE(provider);
    EXPECT_EQ(TSDB_CODE_SUCCESS,
              extValidateMetadataIdentifier("column", prefix63.c_str(), prefix63.size(), TSDB_COL_NAME_LEN));
    EXPECT_EQ(TSDB_CODE_SUCCESS,
              extValidateMetadataIdentifier("column", prefix64.c_str(), prefix64.size(), TSDB_COL_NAME_LEN));
    EXPECT_EQ(TSDB_CODE_EXT_IDENTIFIER_TOO_LONG,
              extValidateMetadataIdentifier("column", (prefix64 + "a").c_str(), prefix64.size() + 1,
                                            TSDB_COL_NAME_LEN));
    EXPECT_EQ(TSDB_CODE_SUCCESS,
              extValidateMetadataIdentifier("table", prefix191.c_str(), prefix191.size(), TSDB_TABLE_NAME_LEN));
    EXPECT_EQ(TSDB_CODE_SUCCESS,
              extValidateMetadataIdentifier("table", prefix192.c_str(), prefix192.size(), TSDB_TABLE_NAME_LEN));
    EXPECT_EQ(TSDB_CODE_EXT_IDENTIFIER_TOO_LONG,
              extValidateMetadataIdentifier("table", (prefix192 + "a").c_str(), prefix192.size() + 1,
                                            TSDB_TABLE_NAME_LEN));
  }
}

TEST(ExtConnectorPostgresProtocolTest, JsonbVersionByteIsValidatedAndNeverLeaked) {
  const std::array<char, 8> valid = {{1, '{', '\"', 'a', '\"', ':', '1', '}'}};
  const std::array<char, 1> emptyPayload = {{1}};
  const std::array<char, 2> unsupportedVersion = {{2, '{'}};
  const char *jsonValue = NULL;
  int32_t jsonLen = 0;

  ASSERT_EQ(TSDB_CODE_SUCCESS,
            extDecodePostgresqlJsonb(valid.data(), (int32_t)valid.size(), &jsonValue, &jsonLen));
  ASSERT_NE(nullptr, jsonValue);
  EXPECT_EQ(7, jsonLen);
  EXPECT_EQ("{\"a\":1}", std::string(jsonValue, jsonLen));

  EXPECT_EQ(TSDB_CODE_EXT_TYPE_CONVERT_FAILED,
            extDecodePostgresqlJsonb(emptyPayload.data(), (int32_t)emptyPayload.size(), &jsonValue, &jsonLen));
  EXPECT_EQ(TSDB_CODE_EXT_TYPE_CONVERT_FAILED,
            extDecodePostgresqlJsonb(unsupportedVersion.data(), (int32_t)unsupportedVersion.size(),
                                     &jsonValue, &jsonLen));
  EXPECT_EQ(TSDB_CODE_EXT_TYPE_CONVERT_FAILED,
            extDecodePostgresqlJsonb(nullptr, 0, &jsonValue, &jsonLen));

  ASSERT_EQ(TSDB_CODE_SUCCESS,
            extDecodePostgresqlJsonb(valid.data(), (int32_t)valid.size(), &jsonValue, &jsonLen));
  EXPECT_EQ("{\"a\":1}", std::string(jsonValue, jsonLen));
}

TEST(ExtConnectorValueConvertTest, PreservesBinaryNulAndRejectsOverflowForEachProvider) {
  const std::array<char, 3> payload = {{'a', '\0', 'b'}};
  const std::array<char, 4> overflow = {{'a', '\0', 'b', 'c'}};

  for (EExtSourceType provider : kProviders) {
    SCOPED_TRACE(provider);
    ColumnDataGuard column(TSDB_DATA_TYPE_VARBINARY, VARSTR_HEADER_SIZE + payload.size());

    ASSERT_EQ(TSDB_CODE_SUCCESS,
              extValueConvert(provider, TSDB_DATA_TYPE_VARBINARY, payload.data(), payload.size(), column.get(), 0));
    EXPECT_FALSE(colDataIsNull_s(column.get(), 0));
    EXPECT_EQ(std::string(payload.data(), payload.size()), getVarData(column.get(), 0));

    EXPECT_EQ(TSDB_CODE_EXT_TYPE_CONVERT_FAILED,
              extValueConvert(provider, TSDB_DATA_TYPE_VARBINARY, overflow.data(), overflow.size(), column.get(), 1));
    EXPECT_TRUE(colDataIsNull_s(column.get(), 1));

    ASSERT_EQ(TSDB_CODE_SUCCESS,
              extValueConvert(provider, TSDB_DATA_TYPE_VARBINARY, payload.data(), payload.size(), column.get(), 2));
    EXPECT_FALSE(colDataIsNull_s(column.get(), 2));
    EXPECT_EQ(std::string(payload.data(), payload.size()), getVarData(column.get(), 2));
  }
}

TEST(ExtConnectorValueConvertTest, InvalidUtf8AndNcharOverflowNeverBecomeNullSuccess) {
  const std::array<char, 2> valid = {{'A', 'B'}};
  const std::array<char, 2> invalid = {{static_cast<char>(0xc3), static_cast<char>(0x28)}};
  const std::array<char, 3> overflow = {{'A', 'B', 'C'}};

  for (EExtSourceType provider : kProviders) {
    SCOPED_TRACE(provider);
    ColumnDataGuard column(TSDB_DATA_TYPE_NCHAR, VARSTR_HEADER_SIZE + 2 * sizeof(TdUcs4));

    ASSERT_EQ(TSDB_CODE_SUCCESS,
              extValueConvert(provider, TSDB_DATA_TYPE_NCHAR, valid.data(), valid.size(), column.get(), 0));
    EXPECT_FALSE(colDataIsNull_s(column.get(), 0));

    EXPECT_EQ(TSDB_CODE_EXT_TYPE_CONVERT_FAILED,
              extValueConvert(provider, TSDB_DATA_TYPE_NCHAR, invalid.data(), invalid.size(), column.get(), 1));
    EXPECT_TRUE(colDataIsNull_s(column.get(), 1));

    EXPECT_EQ(TSDB_CODE_EXT_TYPE_CONVERT_FAILED,
              extValueConvert(provider, TSDB_DATA_TYPE_NCHAR, overflow.data(), overflow.size(), column.get(), 2));
    EXPECT_TRUE(colDataIsNull_s(column.get(), 2));

    ASSERT_EQ(TSDB_CODE_SUCCESS,
              extValueConvert(provider, TSDB_DATA_TYPE_NCHAR, valid.data(), valid.size(), column.get(), 3));
    EXPECT_FALSE(colDataIsNull_s(column.get(), 3));
  }
}

TEST(ExtConnectorValueConvertTest, NcharMaxBoundaryRejectsOneExtraCharacterForEachProvider) {
  const std::string exactLimit(TSDB_MAX_NCHAR_LEN / TSDB_NCHAR_SIZE, 'x');
  const std::string overflow = exactLimit + 'y';

  for (EExtSourceType provider : kProviders) {
    SCOPED_TRACE(provider);
    ColumnDataGuard column(TSDB_DATA_TYPE_NCHAR, TSDB_MAX_NCHAR_LEN);

    ASSERT_EQ(TSDB_CODE_SUCCESS,
              extValueConvert(provider, TSDB_DATA_TYPE_NCHAR, exactLimit.data(), (int32_t)exactLimit.size(),
                              column.get(), 0));
    EXPECT_FALSE(colDataIsNull_s(column.get(), 0));

    EXPECT_EQ(TSDB_CODE_EXT_TYPE_CONVERT_FAILED,
              extValueConvert(provider, TSDB_DATA_TYPE_NCHAR, overflow.data(), (int32_t)overflow.size(),
                              column.get(), 1));
    EXPECT_TRUE(colDataIsNull_s(column.get(), 1));
  }
}

TEST(ExtConnectorValueConvertTest, BlobFourMiBBoundaryIsLosslessOrFailsForEachProvider) {
  std::vector<char> below(TSDB_MAX_BLOB_LEN - 1, 'a');
  std::vector<char> at(TSDB_MAX_BLOB_LEN, 'b');
  std::vector<char> above(TSDB_MAX_BLOB_LEN + 1, 'c');
  below.front() = '\0';
  below.back() = static_cast<char>(0xff);
  at.front() = static_cast<char>(0xfe);
  at.back() = '\0';

  for (EExtSourceType provider : kProviders) {
    SCOPED_TRACE(provider);
    ColumnDataGuard column(TSDB_DATA_TYPE_BLOB, TSDB_MAX_BLOB_LEN + BLOBSTR_HEADER_SIZE, 3);

    ASSERT_EQ(TSDB_CODE_SUCCESS,
              extValueConvert(provider, TSDB_DATA_TYPE_BLOB, below.data(), below.size(), column.get(), 0));
    EXPECT_EQ(below, getBlobData(column.get(), 0));

    ASSERT_EQ(TSDB_CODE_SUCCESS,
              extValueConvert(provider, TSDB_DATA_TYPE_BLOB, at.data(), at.size(), column.get(), 1));
    EXPECT_EQ(at, getBlobData(column.get(), 1));

    EXPECT_EQ(TSDB_CODE_EXT_TYPE_CONVERT_FAILED,
              extValueConvert(provider, TSDB_DATA_TYPE_BLOB, above.data(), above.size(), column.get(), 2));
    EXPECT_TRUE(colDataIsNull_s(column.get(), 2));
  }
}

TEST(ExtConnectorFakeFetchTest, ConversionErrorInSecondBatchPropagatesWithoutCorruptingOtherBatches) {
  const std::vector<std::string> firstBatch = {std::string("a\0", 2), "bc"};
  const std::vector<std::string> failingSecondBatch = {"de", "toolong"};
  const std::vector<std::string> finalBatch = {std::string("f\0", 2)};

  for (EExtSourceType provider : kProviders) {
    SCOPED_TRACE(provider);
    ColumnDataGuard column(TSDB_DATA_TYPE_VARBINARY, VARSTR_HEADER_SIZE + 2, 5);

    ASSERT_EQ(TSDB_CODE_SUCCESS,
              fakeFetchBatch(provider, TSDB_DATA_TYPE_VARBINARY, firstBatch, column.get(), 0));
    EXPECT_EQ(firstBatch[0], getVarData(column.get(), 0));
    EXPECT_EQ(firstBatch[1], getVarData(column.get(), 1));

    EXPECT_EQ(TSDB_CODE_EXT_TYPE_CONVERT_FAILED,
              fakeFetchBatch(provider, TSDB_DATA_TYPE_VARBINARY, failingSecondBatch, column.get(), 2));
    EXPECT_EQ(failingSecondBatch[0], getVarData(column.get(), 2));
    EXPECT_TRUE(colDataIsNull_s(column.get(), 3));

    ASSERT_EQ(TSDB_CODE_SUCCESS,
              fakeFetchBatch(provider, TSDB_DATA_TYPE_VARBINARY, finalBatch, column.get(), 4));
    EXPECT_EQ(finalBatch[0], getVarData(column.get(), 4));
  }
}

TEST(ExtConnectorValueConvertTest, IntegerExtremaRejectWrapAndRecoverForEachProvider) {
  struct SignedCase {
    int8_t      type;
    int32_t     bytes;
    const char* min;
    const char* max;
    const char* below;
    const char* above;
    int64_t     minValue;
    int64_t     maxValue;
  };
  const std::array<SignedCase, 4> signedCases = {{
      {TSDB_DATA_TYPE_TINYINT, sizeof(int8_t), "-128", "127", "-129", "128", INT8_MIN, INT8_MAX},
      {TSDB_DATA_TYPE_SMALLINT, sizeof(int16_t), "-32768", "32767", "-32769", "32768", INT16_MIN, INT16_MAX},
      {TSDB_DATA_TYPE_INT, sizeof(int32_t), "-2147483648", "2147483647", "-2147483649", "2147483648", INT32_MIN, INT32_MAX},
      {TSDB_DATA_TYPE_BIGINT, sizeof(int64_t), "-9223372036854775808", "9223372036854775807",
       "-9223372036854775809", "9223372036854775808", INT64_MIN, INT64_MAX},
  }};
  struct UnsignedCase {
    int8_t      type;
    int32_t     bytes;
    const char* max;
    const char* negative;
    const char* above;
    uint64_t    maxValue;
  };
  const std::array<UnsignedCase, 4> unsignedCases = {{
      {TSDB_DATA_TYPE_UTINYINT, sizeof(uint8_t), "255", "-1", "256", UINT8_MAX},
      {TSDB_DATA_TYPE_USMALLINT, sizeof(uint16_t), "65535", "-1", "65536", UINT16_MAX},
      {TSDB_DATA_TYPE_UINT, sizeof(uint32_t), "4294967295", "-1", "4294967296", UINT32_MAX},
      {TSDB_DATA_TYPE_UBIGINT, sizeof(uint64_t), "18446744073709551615", "-1", "18446744073709551616", UINT64_MAX},
  }};

  for (EExtSourceType provider : kProviders) {
    SCOPED_TRACE(provider);
    for (const SignedCase& test : signedCases) {
      ColumnDataGuard column(test.type, test.bytes, 5);
      ASSERT_EQ(TSDB_CODE_SUCCESS, extValueConvert(provider, test.type, test.min, strlen(test.min), column.get(), 0));
      ASSERT_EQ(TSDB_CODE_SUCCESS, extValueConvert(provider, test.type, test.max, strlen(test.max), column.get(), 1));
      EXPECT_EQ(test.minValue, getSignedInteger(column.get(), test.type, 0));
      EXPECT_EQ(test.maxValue, getSignedInteger(column.get(), test.type, 1));
      EXPECT_EQ(TSDB_CODE_EXT_TYPE_CONVERT_FAILED,
                extValueConvert(provider, test.type, test.below, strlen(test.below), column.get(), 2));
      EXPECT_TRUE(colDataIsNull_s(column.get(), 2));
      EXPECT_EQ(TSDB_CODE_EXT_TYPE_CONVERT_FAILED,
                extValueConvert(provider, test.type, test.above, strlen(test.above), column.get(), 3));
      EXPECT_TRUE(colDataIsNull_s(column.get(), 3));
      ASSERT_EQ(TSDB_CODE_SUCCESS, extValueConvert(provider, test.type, "0", 1, column.get(), 4));
      EXPECT_EQ(0, getSignedInteger(column.get(), test.type, 4));
    }
    for (const UnsignedCase& test : unsignedCases) {
      ColumnDataGuard column(test.type, test.bytes, 5);
      ASSERT_EQ(TSDB_CODE_SUCCESS, extValueConvert(provider, test.type, "0", 1, column.get(), 0));
      ASSERT_EQ(TSDB_CODE_SUCCESS, extValueConvert(provider, test.type, test.max, strlen(test.max), column.get(), 1));
      EXPECT_EQ(0U, getUnsignedInteger(column.get(), test.type, 0));
      EXPECT_EQ(test.maxValue, getUnsignedInteger(column.get(), test.type, 1));
      EXPECT_EQ(TSDB_CODE_EXT_TYPE_CONVERT_FAILED,
                extValueConvert(provider, test.type, test.negative, strlen(test.negative), column.get(), 2));
      EXPECT_TRUE(colDataIsNull_s(column.get(), 2));
      EXPECT_EQ(TSDB_CODE_EXT_TYPE_CONVERT_FAILED,
                extValueConvert(provider, test.type, test.above, strlen(test.above), column.get(), 3));
      EXPECT_TRUE(colDataIsNull_s(column.get(), 3));
      ASSERT_EQ(TSDB_CODE_SUCCESS, extValueConvert(provider, test.type, "1", 1, column.get(), 4));
      EXPECT_EQ(1U, getUnsignedInteger(column.get(), test.type, 4));
    }
  }
}

TEST(ExtConnectorValueConvertTest, FloatSpecialValuesAndMySqlBitRangeHaveStableContracts) {
  const std::array<const char*, 4> invalidFloatValues = {{"nan", "inf", "-inf", "1e999"}};
  for (EExtSourceType provider : kProviders) {
    SCOPED_TRACE(provider);
    ColumnDataGuard floatColumn(TSDB_DATA_TYPE_FLOAT, sizeof(float), 7);
    ASSERT_EQ(TSDB_CODE_SUCCESS,
              extValueConvert(provider, TSDB_DATA_TYPE_FLOAT, "1.17549435e-38", 14, floatColumn.get(), 0));
    ASSERT_EQ(TSDB_CODE_SUCCESS,
              extValueConvert(provider, TSDB_DATA_TYPE_FLOAT, "3.4028234e+38", 13, floatColumn.get(), 1));
    EXPECT_EQ((std::numeric_limits<float>::min)(), *(const float*)colDataGetData(floatColumn.get(), 0));
    EXPECT_TRUE(std::isfinite(*(const float*)colDataGetData(floatColumn.get(), 1)));
    for (int32_t row = 0; row < (int32_t)invalidFloatValues.size(); ++row) {
      const char* value = invalidFloatValues[row];
      EXPECT_EQ(TSDB_CODE_EXT_TYPE_CONVERT_FAILED,
                extValueConvert(provider, TSDB_DATA_TYPE_FLOAT, value, strlen(value), floatColumn.get(), row + 2));
      EXPECT_TRUE(colDataIsNull_s(floatColumn.get(), row + 2));
    }
    ASSERT_EQ(TSDB_CODE_SUCCESS,
              extValueConvert(provider, TSDB_DATA_TYPE_FLOAT, "1.25", 4, floatColumn.get(), 6));
    EXPECT_FLOAT_EQ(1.25F, *(const float*)colDataGetData(floatColumn.get(), 6));
  }

  const std::array<uint8_t, 8> signedMax = {{0x7f, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}};
  const std::array<uint8_t, 8> signedOverflow = {{0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00}};
  const std::array<uint8_t, 8> unsignedMax = {{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}};
  ColumnDataGuard signedBit(TSDB_DATA_TYPE_BIGINT, sizeof(int64_t), 3);
  ASSERT_EQ(TSDB_CODE_SUCCESS, extValueConvert(EXT_SOURCE_MYSQL, TSDB_DATA_TYPE_BIGINT,
                                                signedMax.data(), signedMax.size(), signedBit.get(), 0));
  EXPECT_EQ(INT64_MAX, getSignedInteger(signedBit.get(), TSDB_DATA_TYPE_BIGINT, 0));
  EXPECT_EQ(TSDB_CODE_EXT_TYPE_CONVERT_FAILED,
            extValueConvert(EXT_SOURCE_MYSQL, TSDB_DATA_TYPE_BIGINT,
                            signedOverflow.data(), signedOverflow.size(), signedBit.get(), 1));
  EXPECT_TRUE(colDataIsNull_s(signedBit.get(), 1));
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            extValueConvert(EXT_SOURCE_MYSQL, TSDB_DATA_TYPE_BIGINT, "1", 1, signedBit.get(), 2));
  EXPECT_EQ(1, getSignedInteger(signedBit.get(), TSDB_DATA_TYPE_BIGINT, 2));

  ColumnDataGuard unsignedBit(TSDB_DATA_TYPE_UBIGINT, sizeof(uint64_t));
  ASSERT_EQ(TSDB_CODE_SUCCESS, extValueConvert(EXT_SOURCE_MYSQL, TSDB_DATA_TYPE_UBIGINT,
                                                unsignedMax.data(), unsignedMax.size(), unsignedBit.get(), 0));
  EXPECT_EQ(UINT64_MAX, getUnsignedInteger(unsignedBit.get(), TSDB_DATA_TYPE_UBIGINT, 0));
}

TEST(ExtConnectorValueConvertTest, TimeIntervalAndDecimalOverflowNeverRoundForEachProvider) {
  struct TimeCase {
    EExtSourceType provider;
    int64_t        expectedMillisecondsOrMicroseconds;
  };
  const std::array<TimeCase, 3> timeCases = {{
      {EXT_SOURCE_MYSQL, 45296000LL},
      {EXT_SOURCE_POSTGRESQL, 45296000000LL},
      {EXT_SOURCE_INFLUXDB, 45296000LL},
  }};

  for (const TimeCase& test : timeCases) {
    SCOPED_TRACE(test.provider);
    ColumnDataGuard column(TSDB_DATA_TYPE_BIGINT, sizeof(int64_t), 3);
    ASSERT_EQ(TSDB_CODE_SUCCESS,
              extValueConvert(test.provider, TSDB_DATA_TYPE_BIGINT, "12:34:56", 8, column.get(), 0));
    EXPECT_EQ(test.expectedMillisecondsOrMicroseconds,
              getSignedInteger(column.get(), TSDB_DATA_TYPE_BIGINT, 0));
    EXPECT_EQ(TSDB_CODE_EXT_TYPE_CONVERT_FAILED,
              extValueConvert(test.provider, TSDB_DATA_TYPE_BIGINT, "12:60:00", 8, column.get(), 1));
    EXPECT_TRUE(colDataIsNull_s(column.get(), 1));
    ASSERT_EQ(TSDB_CODE_SUCCESS,
              extValueConvert(test.provider, TSDB_DATA_TYPE_BIGINT, "00:00:01", 8, column.get(), 2));
    EXPECT_EQ(test.provider == EXT_SOURCE_POSTGRESQL ? 1000000LL : 1000LL,
              getSignedInteger(column.get(), TSDB_DATA_TYPE_BIGINT, 2));
  }

  ColumnDataGuard pgInterval(TSDB_DATA_TYPE_BIGINT, sizeof(int64_t), 7);
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            extValueConvert(EXT_SOURCE_POSTGRESQL, TSDB_DATA_TYPE_BIGINT, "1 day 12:34:56", 14,
                            pgInterval.get(), 0));
  EXPECT_EQ(131696000000LL, getSignedInteger(pgInterval.get(), TSDB_DATA_TYPE_BIGINT, 0));
  EXPECT_EQ(TSDB_CODE_EXT_TYPE_CONVERT_FAILED,
            extValueConvert(EXT_SOURCE_POSTGRESQL, TSDB_DATA_TYPE_BIGINT, "106751992 days", 14,
                            pgInterval.get(), 1));
  EXPECT_TRUE(colDataIsNull_s(pgInterval.get(), 1));
  EXPECT_EQ(TSDB_CODE_EXT_TYPE_CONVERT_FAILED,
            extValueConvert(EXT_SOURCE_POSTGRESQL, TSDB_DATA_TYPE_BIGINT, "106751991 days 04:00:55", 23,
                            pgInterval.get(), 2));
  EXPECT_TRUE(colDataIsNull_s(pgInterval.get(), 2));
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            extValueConvert(EXT_SOURCE_POSTGRESQL, TSDB_DATA_TYPE_BIGINT, "0 day 00:00:01", 14,
                            pgInterval.get(), 3));
  EXPECT_EQ(1000000LL, getSignedInteger(pgInterval.get(), TSDB_DATA_TYPE_BIGINT, 3));
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            extValueConvert(EXT_SOURCE_POSTGRESQL, TSDB_DATA_TYPE_BIGINT, "106751992 days -24:00:00", 24,
                            pgInterval.get(), 4));
  EXPECT_EQ(9223372022400000000LL, getSignedInteger(pgInterval.get(), TSDB_DATA_TYPE_BIGINT, 4));
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            extValueConvert(EXT_SOURCE_POSTGRESQL, TSDB_DATA_TYPE_BIGINT, "-106751992 days 24:00:00", 24,
                            pgInterval.get(), 5));
  EXPECT_EQ(-9223372022400000000LL, getSignedInteger(pgInterval.get(), TSDB_DATA_TYPE_BIGINT, 5));
  EXPECT_EQ(TSDB_CODE_EXT_TYPE_CONVERT_FAILED,
            extValueConvert(EXT_SOURCE_POSTGRESQL, TSDB_DATA_TYPE_BIGINT, "-106751992 days", 15,
                            pgInterval.get(), 6));
  EXPECT_TRUE(colDataIsNull_s(pgInterval.get(), 6));

  for (EExtSourceType provider : kProviders) {
    SCOPED_TRACE(provider);
    ColumnDataGuard column(TSDB_DATA_TYPE_DECIMAL, DECIMAL128_BYTES, 7);
    column.get()->info.precision = 6;
    column.get()->info.scale = 2;
    ASSERT_EQ(TSDB_CODE_SUCCESS,
              extValueConvert(provider, TSDB_DATA_TYPE_DECIMAL, "1234.56", 7, column.get(), 0));
    ASSERT_EQ(TSDB_CODE_SUCCESS,
              extValueConvert(provider, TSDB_DATA_TYPE_DECIMAL, "-12.30", 6, column.get(), 1));
    EXPECT_EQ("1234.56", getDecimal128(column.get(), 0));
    EXPECT_EQ("-12.30", getDecimal128(column.get(), 1));
    EXPECT_EQ(TSDB_CODE_EXT_TYPE_CONVERT_FAILED,
              extValueConvert(provider, TSDB_DATA_TYPE_DECIMAL, "1.234", 5, column.get(), 2));
    EXPECT_TRUE(colDataIsNull_s(column.get(), 2));
    EXPECT_EQ(TSDB_CODE_EXT_TYPE_CONVERT_FAILED,
              extValueConvert(provider, TSDB_DATA_TYPE_DECIMAL, "10000.00", 8, column.get(), 3));
    EXPECT_TRUE(colDataIsNull_s(column.get(), 3));
    ASSERT_EQ(TSDB_CODE_SUCCESS,
              extValueConvert(provider, TSDB_DATA_TYPE_DECIMAL, "1.230", 5, column.get(), 4));
    EXPECT_EQ("1.23", getDecimal128(column.get(), 4));
    ASSERT_EQ(TSDB_CODE_SUCCESS,
              extValueConvert(provider, TSDB_DATA_TYPE_DECIMAL, "0.01", 4, column.get(), 5));
    EXPECT_EQ("0.01", getDecimal128(column.get(), 5));
    ASSERT_EQ(TSDB_CODE_SUCCESS,
              extValueConvert(provider, TSDB_DATA_TYPE_DECIMAL, "0e-1000", 7, column.get(), 6));
    EXPECT_EQ("0.00", getDecimal128(column.get(), 6));
  }
}

TEST(InfluxOptions, LegacyVersionAndProtocolDefaults) {
  EExtSQLDialect dialect = EXT_SQL_DIALECT_INFLUXQL;
  ASSERT_EQ(TSDB_CODE_SUCCESS, extConnectorValidateInfluxOptions("{}", "", &dialect));
  EXPECT_EQ(EXT_SQL_DIALECT_INFLUXQL, dialect);
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            extConnectorValidateInfluxOptions(R"({"version":"3","protocol":"HTTP"})", "", &dialect));
  EXPECT_EQ(EXT_SQL_DIALECT_INFLUXQL, dialect);
  EXPECT_EQ(TSDB_CODE_SUCCESS, extConnectorValidateInfluxOptions("{}", "", nullptr));
}

TEST(InfluxOptions, Version18DefaultsToHttpAndAcceptsRp) {
  EExtSQLDialect dialect = EXT_SQL_DIALECT_INFLUXQL;
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            extConnectorValidateInfluxOptions(R"({"version":"1.8","retention_policy":"KeepThirtyDays"})", "", &dialect));
  EXPECT_EQ(EXT_SQL_DIALECT_INFLUXDB_1_8, dialect);
  EXPECT_EQ(FQ_CAP_INFLUX_1_8, fqDialectBit(dialect));
  EXPECT_EQ(FQ_CAP_INFLUX, fqDialectBit(EXT_SQL_DIALECT_INFLUXQL));
}

TEST(InfluxOptions, RetentionPolicyUsesTheInfluxIdentifierByteLimit) {
  std::string prefix = "{\"version\":\"1.8\",\"retention_policy\":\"";
  std::string maximum = prefix + std::string(255, 'r') + "\"}";
  std::string oversized = prefix + std::string(256, 'r') + "\"}";
  EXPECT_EQ(TSDB_CODE_SUCCESS, extConnectorValidateInfluxOptions(maximum.c_str(), "", nullptr));
  EXPECT_EQ(TSDB_CODE_PAR_NAME_OR_PASSWD_TOO_LONG,
            extConnectorValidateInfluxOptions(oversized.c_str(), "", nullptr));
}

TEST(InfluxOptions, RejectsInvalidVersionAndRetentionPolicy) {
  const char *invalid[] = {
      R"({"version":""})", R"({"version":"1"})", R"({"version":"2"})", R"({"version":"3.0"})",
      R"({"version":1.8})", R"({"version":"1.8","retention_policy":""})",
      R"({"version":"1.8","retention_policy":null})", "[]", "not-json"};
  for (const char *json : invalid) {
    SCOPED_TRACE(json);
    EExtSQLDialect dialect = EXT_SQL_DIALECT_INFLUXQL;
    EXPECT_EQ(TSDB_CODE_PAR_SYNTAX_ERROR, extConnectorValidateInfluxOptions(json, "", &dialect));
  }
}

TEST(InfluxOptions, RejectsIncompatibleCompleteConfigurations) {
  const char *invalid[] = {
      R"({"retention_policy":"autogen"})", R"({"version":"3","retention_policy":"autogen"})",
      R"({"version":"1.8","protocol":"flight_sql"})", R"({"version":"1.8","api_token":"secret"})",
      R"({"version":"1.8","tls_client_cert":"cert","tls_client_key":"key"})"};
  for (const char *json : invalid) {
    SCOPED_TRACE(json);
    EExtSQLDialect dialect = EXT_SQL_DIALECT_INFLUXQL;
    EXPECT_EQ(TSDB_CODE_EXT_SYNTAX_UNSUPPORTED, extConnectorValidateInfluxOptions(json, "", &dialect));
  }
  EExtSQLDialect dialect = EXT_SQL_DIALECT_INFLUXQL;
  EXPECT_EQ(TSDB_CODE_EXT_SYNTAX_UNSUPPORTED,
            extConnectorValidateInfluxOptions(R"({"version":"1.8"})", "public", &dialect));
}

TEST(InfluxOptions, AllowsEmptyCredentialsAndDeletedOptions) {
  EExtSQLDialect dialect = EXT_SQL_DIALECT_INFLUXQL;
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            extConnectorValidateInfluxOptions(R"({"version":"1.8","api_token":"","tls_client_cert":"","tls_client_key":""})",
                                               "", &dialect));
  ASSERT_EQ(TSDB_CODE_SUCCESS, extConnectorValidateInfluxOptions(R"({"version":"1.8"})", "", &dialect));
  ASSERT_EQ(TSDB_CODE_SUCCESS, extConnectorValidateInfluxOptions("{}", "", &dialect));
  EXPECT_EQ(EXT_SQL_DIALECT_INFLUXQL, dialect);
}

TEST(InfluxOptions, SourceCapabilityTracksVersionChanges) {
  SExtSourceCapability capability = {};
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            extLoadSourceDialectDefaults(EXT_SOURCE_INFLUXDB, "{}", &capability));
  EXPECT_EQ(EXT_SQL_DIALECT_INFLUXQL, capability.dialect);
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            extLoadSourceDialectDefaults(EXT_SOURCE_INFLUXDB, R"({"version":"1.8"})", &capability));
  EXPECT_EQ(EXT_SQL_DIALECT_INFLUXDB_1_8, capability.dialect);
  EXPECT_EQ(FQ_CAP_INFLUX_1_8, fqDialectBit(capability.dialect));
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            extLoadSourceDialectDefaults(EXT_SOURCE_INFLUXDB, "{}", &capability));
  EXPECT_EQ(EXT_SQL_DIALECT_INFLUXQL, capability.dialect);
  extCapDestroy(&capability);
}

#ifdef TD_ENTERPRISE
TEST(InfluxV1Json, PreservesWideIntegersAndOriginalStringTypes) {
  const char *json = R"({"n":9007199254740993,"i":-9223372036854775808,"u":18446744073709551615,"s":"N9007199254740993","empty":""})";
  cJSON *root = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, influxV1JsonParse(json, strlen(json), &root));
  int64_t signedValue = 0;
  uint64_t unsignedValue = 0;
  EXPECT_EQ(TSDB_CODE_SUCCESS, influxV1JsonInt64(cJSON_GetObjectItem(root, "n"), &signedValue));
  EXPECT_EQ(INT64_C(9007199254740993), signedValue);
  EXPECT_EQ(TSDB_CODE_SUCCESS, influxV1JsonInt64(cJSON_GetObjectItem(root, "i"), &signedValue));
  EXPECT_EQ((std::numeric_limits<int64_t>::min)(), signedValue);
  EXPECT_EQ(TSDB_CODE_SUCCESS, influxV1JsonUInt64(cJSON_GetObjectItem(root, "u"), &unsignedValue));
  EXPECT_EQ((std::numeric_limits<uint64_t>::max)(), unsignedValue);
  EXPECT_STREQ("N9007199254740993", influxV1JsonString(cJSON_GetObjectItem(root, "s")));
  EXPECT_STREQ("", influxV1JsonString(cJSON_GetObjectItem(root, "empty")));
  EXPECT_EQ(nullptr, influxV1JsonNumber(cJSON_GetObjectItem(root, "s")));
  cJSON_Delete(root);
}

TEST(InfluxV1Json, RejectsInvalidIntegerConversions) {
  const char *json = R"({"overflow":9223372036854775808,"uoverflow":18446744073709551616,"negative":-1,"fraction":1.5,"exponent":1e2,"string":"42","object":{"N":"42"}})";
  cJSON *root = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, influxV1JsonParse(json, strlen(json), &root));
  int64_t signedValue = 0;
  uint64_t unsignedValue = 0;
  EXPECT_EQ(TSDB_CODE_EXT_TYPE_CONVERT_FAILED, influxV1JsonInt64(cJSON_GetObjectItem(root, "overflow"), &signedValue));
  EXPECT_EQ(TSDB_CODE_EXT_TYPE_CONVERT_FAILED, influxV1JsonUInt64(cJSON_GetObjectItem(root, "uoverflow"), &unsignedValue));
  EXPECT_EQ(TSDB_CODE_EXT_TYPE_CONVERT_FAILED, influxV1JsonUInt64(cJSON_GetObjectItem(root, "negative"), &unsignedValue));
  for (const char *name : {"fraction", "exponent", "string", "object"}) {
    EXPECT_EQ(TSDB_CODE_EXT_TYPE_CONVERT_FAILED, influxV1JsonInt64(cJSON_GetObjectItem(root, name), &signedValue));
  }
  cJSON_Delete(root);
}

TEST(InfluxV1Json, DenseNumbersAndFullSizeWhitespaceKeepExactTokens) {
  std::string dense = "{\"numbers\":[";
  for (int i = 0; i < 4096; ++i) dense += i == 0 ? "0" : ",0";
  dense += "],\"escaped\\\"key\":\"quote\\\"and\\\\slash\"}";
  cJSON* root = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, influxV1JsonParse(dense.data(), dense.size(), &root));
  EXPECT_EQ(4096, cJSON_GetArraySize(cJSON_GetObjectItem(root, "numbers")));
  EXPECT_STREQ("0", influxV1JsonNumber(cJSON_GetArrayItem(cJSON_GetObjectItem(root, "numbers"), 4095)));
  EXPECT_STREQ("quote\"and\\slash", influxV1JsonString(cJSON_GetObjectItem(root, "escaped\"key")));
  cJSON_Delete(root);
  std::string padded = "{" + std::string(INFLUX_V1_JSON_LIMIT - 2, ' ') + "}";
  ASSERT_EQ(TSDB_CODE_SUCCESS, influxV1JsonParse(padded.data(), padded.size(), &root));
  cJSON_Delete(root);
}

TEST(InfluxV1Json, DoesNotRepairMalformedJson) {
  const char *invalid[] = {R"({"n":01})", R"({"n":1.})", R"({"n":1e})", R"({1:2})", R"({"n":NaN})", "{}trailing", R"({"s":"a\u0000b"})"};
  for (const char *json : invalid) {
    SCOPED_TRACE(json);
    cJSON *root = nullptr;
    EXPECT_EQ(TSDB_CODE_EXT_FETCH_FAILED, influxV1JsonParse(json, strlen(json), &root));
    EXPECT_EQ(nullptr, root);
    cJSON_Delete(root);
  }
  const char embeddedNull[] = {'{', '}', '\0', 'x'};
  cJSON *root = nullptr;
  EXPECT_EQ(TSDB_CODE_EXT_FETCH_FAILED, influxV1JsonParse(embeddedNull, sizeof(embeddedNull), &root));
}

namespace {
int32_t collectInfluxJson(void *context, const char *data, size_t length) {
  static_cast<std::vector<std::string> *>(context)->emplace_back(data, length);
  return TSDB_CODE_SUCCESS;
}
}  // namespace

TEST(InfluxV1Json, FramesEveryRootAcrossArbitraryNetworkBoundaries) {
  const std::string input = R"({"text":"braces }[ and quote \"","n":9007199254740993})" "\n\t" R"({"text":"\u4e2d\n","n":-1})";
  for (size_t chunk : {size_t(1), size_t(3), input.size()}) {
    SCOPED_TRACE(chunk);
    std::vector<std::string> roots;
    SInfluxV1JsonFramer framer = {};
    framer.context = &roots;
    framer.emit = collectInfluxJson;
    for (size_t at = 0; at < input.size(); at += chunk) {
      ASSERT_EQ(TSDB_CODE_SUCCESS, influxV1JsonFeed(&framer, input.data() + at, (std::min)(chunk, input.size() - at)));
    }
    EXPECT_EQ(TSDB_CODE_SUCCESS, influxV1JsonFinish(&framer));
    ASSERT_EQ(size_t(2), roots.size());
    for (const auto &json : roots) {
      cJSON *root = nullptr;
      EXPECT_EQ(TSDB_CODE_SUCCESS, influxV1JsonParse(json.data(), json.size(), &root));
      cJSON_Delete(root);
    }
    influxV1JsonDestroy(&framer);
  }
}

TEST(InfluxV1Json, RejectsTruncationAndResourceLimit) {
  std::vector<std::string> roots;
  SInfluxV1JsonFramer framer = {};
  framer.context = &roots;
  framer.emit = collectInfluxJson;
  const char *partial = "{\"values\":[[1,2]";
  ASSERT_EQ(TSDB_CODE_SUCCESS, influxV1JsonFeed(&framer, partial, strlen(partial)));
  EXPECT_EQ(TSDB_CODE_EXT_FETCH_FAILED, influxV1JsonFinish(&framer));
  EXPECT_TRUE(roots.empty());
  influxV1JsonDestroy(&framer);
  framer = {};
  framer.context = &roots;
  framer.emit = collectInfluxJson;
  framer.length = INFLUX_V1_JSON_LIMIT;
  EXPECT_EQ(TSDB_CODE_EXT_RESOURCE_EXHAUSTED, influxV1JsonFeed(&framer, "x", 1));
  cJSON *root = nullptr;
  EXPECT_EQ(TSDB_CODE_EXT_RESOURCE_EXHAUSTED, influxV1JsonParse("{}", INFLUX_V1_JSON_LIMIT + 1, &root));
}
#endif  // TD_ENTERPRISE

TEST(InfluxCapabilities, IndependentBitAndRestrictedGrammar) {
  EXPECT_EQ(1U, FQ_CAP_MYSQL);
  EXPECT_EQ(2U, FQ_CAP_PG);
  EXPECT_EQ(4U, FQ_CAP_INFLUX);
  EXPECT_EQ(64U, FQ_CAP_SQLSERVER);
  EXPECT_EQ(128U, FQ_CAP_ORACLE);
  EXPECT_EQ(256U, FQ_CAP_INFLUX_1_8);
  EXPECT_EQ(16, FQ_CAP_SESSION_SHIFT);
  const int32_t dialect = EXT_SQL_DIALECT_INFLUXDB_1_8;
  const EOperatorType enabled[] = {
      OP_TYPE_ADD, OP_TYPE_SUB, OP_TYPE_MULTI, OP_TYPE_DIV, OP_TYPE_MINUS,
      OP_TYPE_EQUAL, OP_TYPE_NOT_EQUAL, OP_TYPE_GREATER_THAN, OP_TYPE_GREATER_EQUAL,
      OP_TYPE_LOWER_THAN, OP_TYPE_LOWER_EQUAL, OP_TYPE_IN, OP_TYPE_NOT_IN,
      OP_TYPE_LIKE, OP_TYPE_NOT_LIKE, OP_TYPE_IS_NULL, OP_TYPE_IS_NOT_NULL};
  for (int32_t op = 0; op <= OP_TYPE_ASSIGN; ++op) {
    bool expected = std::find(std::begin(enabled), std::end(enabled), (EOperatorType)op) != std::end(enabled);
    EXPECT_EQ(expected, fqOpIsPushable((EOperatorType)op, dialect, nullptr)) << op;
    EXPECT_EQ(expected ? FQ_CAP_INFLUX_1_8 : 0U, fqOpCapBitmap((EOperatorType)op) & FQ_CAP_INFLUX_1_8) << op;
  }
  const EExtClauseKind clauses[] = {EXT_CLAUSE_FILTER, EXT_CLAUSE_PROJECTION, EXT_CLAUSE_AGG,
      EXT_CLAUSE_ORDER, EXT_CLAUSE_LIMIT, EXT_CLAUSE_OFFSET, EXT_CLAUSE_INTERVAL_TUMBLING,
      EXT_CLAUSE_PARTITION_COLUMN};
  for (int32_t clause = 0; clause < EXT_CLAUSE_MAX; ++clause) {
    bool expected = std::find(std::begin(clauses), std::end(clauses), (EExtClauseKind)clause) != std::end(clauses);
    EXPECT_EQ(expected, fqClauseIsPushable((EExtClauseKind)clause, dialect, nullptr)) << clause;
    EXPECT_EQ(expected, extDialectClauseMappable(dialect, (EExtClauseKind)clause)) << clause;
    EXPECT_EQ(0U, fqClauseTransformCapBitmap((EExtClauseKind)clause));
  }
}

#ifdef TD_ENTERPRISE
TEST(InfluxRedactSecret, PreservesTextWithoutSecret) {
  char out[128] = {0};
  extInfluxRedactSecret("secret-token", "invalid token: upstream rejected", out, (int32_t)sizeof(out));
  EXPECT_STREQ("invalid token: upstream rejected", out);
}

TEST(InfluxRedactSecret, RedactsEveryOccurrence) {
  char out[128] = {0};
  extInfluxRedactSecret("apiv3_secret", "invalid token apiv3_secret (Bearer apiv3_secret)", out,
                        (int32_t)sizeof(out));
  EXPECT_STREQ("invalid token *** (Bearer ***)", out);
  EXPECT_EQ(nullptr, strstr(out, "apiv3_secret"));
}

TEST(InfluxRedactSecret, EmptyOrNullSecretCopiesSrc) {
  char out[64] = {0};
  extInfluxRedactSecret("", "plain error", out, (int32_t)sizeof(out));
  EXPECT_STREQ("plain error", out);
  extInfluxRedactSecret(nullptr, "plain error", out, (int32_t)sizeof(out));
  EXPECT_STREQ("plain error", out);
  extInfluxRedactSecret("secret", nullptr, out, (int32_t)sizeof(out));
  EXPECT_STREQ("", out);
}

TEST(InfluxRedactSecret, TruncatesSafely) {
  char out[8] = {0};
  extInfluxRedactSecret("secret", "a secret b secret c", out, (int32_t)sizeof(out));
  EXPECT_EQ('\0', out[sizeof(out) - 1]);
  EXPECT_STREQ("a *** b", out);
  extInfluxRedactSecret("secret", "anything", nullptr, 0);
}
#endif
