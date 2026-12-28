/*
 * Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 */

#include <gtest/gtest.h>

#include "os.h"
#include "qcost.h"
#include "qcostInt.h"
#include "querynodes.h"

namespace {

SQCostVgroupStats makeStats(int32_t vgId, int64_t rows, int64_t updatedAtMs = 0) {
  SQCostVgroupStats stats = {0};
  stats.vgId = vgId;
  stats.numOfTables = 8;
  stats.numOfGroups = 2;
  stats.numOfRows = rows;
  stats.numOfBlocks = 64;
  stats.numOfBytes = rows * 32;
  stats.avgRowBytes = 32;
  stats.tagCardinality = 8;
  stats.rowsAccuracy = QCOST_META_ESTIMATE;
  stats.tagAccuracy = QCOST_META_EXACT;
  stats.catalogEpoch = 7;
  stats.blockVersion = 11;
  stats.updatedAtMs = updatedAtMs;
  return stats;
}

class QCostCacheTest : public ::testing::Test {
 protected:
  void SetUp() override { qcostClearStats(); }
  void TearDown() override { qcostClearStats(); }
};

TEST_F(QCostCacheTest, putThenGetReturnsTheEntry) {
  SQCostVgroupStats in = makeStats(3, 4800);
  ASSERT_EQ(TSDB_CODE_SUCCESS, qcostPutVgroupStats("1.db_para1", &in));

  SQCostVgroupStats out = {0};
  ASSERT_TRUE(qcostGetVgroupStats("1.db_para1", 3, &out));
  EXPECT_EQ(3, out.vgId);
  EXPECT_EQ(4800, out.numOfRows);
  EXPECT_EQ(QCOST_META_ESTIMATE, out.rowsAccuracy);
  EXPECT_EQ(7U, out.catalogEpoch);
  EXPECT_GT(out.updatedAtMs, 0);
}

TEST_F(QCostCacheTest, unknownAndMismatchedKeysMiss) {
  SQCostVgroupStats in = makeStats(3, 4800);
  ASSERT_EQ(TSDB_CODE_SUCCESS, qcostPutVgroupStats("1.db_para1", &in));

  SQCostVgroupStats out = {0};
  EXPECT_FALSE(qcostGetVgroupStats("1.db_para1", 4, &out));
  EXPECT_FALSE(qcostGetVgroupStats("1.db_other", 3, &out));
  EXPECT_FALSE(qcostGetVgroupStats("", 3, &out));
}

TEST_F(QCostCacheTest, expiredEntryIsDropped) {
  int64_t stale = taosGetTimestampMs() - QCOST_CACHE_TTL_MS - 1000;
  SQCostVgroupStats in = makeStats(3, 4800, stale);
  ASSERT_EQ(TSDB_CODE_SUCCESS, qcostPutVgroupStats("1.db_para1", &in));

  SQCostVgroupStats out = {0};
  EXPECT_FALSE(qcostGetVgroupStats("1.db_para1", 3, &out));
  EXPECT_EQ(0, qcostStatsSize());
}

TEST_F(QCostCacheTest, invalidateVgroupAndDb) {
  SQCostVgroupStats statsA1 = makeStats(1, 10);
  SQCostVgroupStats statsA2 = makeStats(2, 20);
  SQCostVgroupStats statsB1 = makeStats(1, 30);
  ASSERT_EQ(TSDB_CODE_SUCCESS, qcostPutVgroupStats("1.db_a", &statsA1));
  ASSERT_EQ(TSDB_CODE_SUCCESS, qcostPutVgroupStats("1.db_a", &statsA2));
  ASSERT_EQ(TSDB_CODE_SUCCESS, qcostPutVgroupStats("1.db_b", &statsB1));
  EXPECT_EQ(3, qcostStatsSize());

  qcostInvalidateVgroupStats("1.db_a", 1);
  EXPECT_EQ(2, qcostStatsSize());

  qcostInvalidateDbStats("1.db_a");
  EXPECT_EQ(1, qcostStatsSize());

  qcostClearStats();
  EXPECT_EQ(0, qcostStatsSize());
}

TEST_F(QCostCacheTest, capacityIsBounded) {
  for (int32_t i = 0; i < QCOST_CACHE_CAPACITY + 16; ++i) {
    SQCostVgroupStats stats = makeStats(i, i + 1);
    ASSERT_EQ(TSDB_CODE_SUCCESS, qcostPutVgroupStats("1.db_cap", &stats));
  }
  EXPECT_LE(qcostStatsSize(), QCOST_CACHE_CAPACITY);
  EXPECT_GT(qcostStatsSize(), 0);
}

SQCostCalibrationSample makeSample(int32_t opType, double usPerRow, double selectivity, int64_t inputRows) {
  SQCostCalibrationSample sample = {0};
  sample.opType = opType;
  sample.usPerInputRow = usPerRow;
  sample.selectivity = selectivity;
  sample.startupUs = usPerRow * 2;
  sample.waitRatio = 0.1;
  sample.inputRows = inputRows;
  sample.outputRows = (int64_t)((double)inputRows * selectivity);
  return sample;
}

class QCostCalibrationTest : public ::testing::Test {
 protected:
  void SetUp() override { qcostClearCalibrations(); }
  void TearDown() override { qcostClearCalibrations(); }
};

TEST_F(QCostCalibrationTest, signatureFoldsLiteralsAndWhitespace) {
  uint64_t a = qcostQuerySignature("SELECT * FROM t1 WHERE c1 = 42 AND c2 = 'abc'");
  uint64_t b = qcostQuerySignature("  select * from t1 where c1=7 and c2='xyz' ");
  uint64_t c = qcostQuerySignature("SELECT * FROM t1 WHERE c1 = 42");
  EXPECT_EQ(a, b);
  EXPECT_NE(a, c);
}

TEST_F(QCostCalibrationTest, environmentFingerprintIncludesResources) {
  uint64_t a = qcostEnvironmentFingerprint("3.3.6", 16, 8, false);
  uint64_t b = qcostEnvironmentFingerprint("3.3.6", 32, 16, false);
  uint64_t c = qcostEnvironmentFingerprint("3.3.6", 16, 8, true);
  EXPECT_NE(a, b);
  EXPECT_NE(a, c);
  EXPECT_EQ(a, qcostEnvironmentFingerprint("3.3.6", 16, 8, false));
}

TEST_F(QCostCalibrationTest, putThenGetReturnsMedianSample) {
  const uint64_t sig = qcostQuerySignature("SELECT count(*) FROM st");
  const uint64_t fingerprint = 0x1234;
  const uint64_t epoch = 7;
  const uint64_t env = qcostEnvironmentFingerprint("3.3.6", 16, 8, false);

  SQCostCalibrationSample s1 = makeSample(1002, 2.0, 0.1, 1000);
  SQCostCalibrationSample s2 = makeSample(1002, 6.0, 0.3, 3000);
  SQCostCalibrationSample s3 = makeSample(1002, 4.0, 0.2, 2000);
  ASSERT_EQ(TSDB_CODE_SUCCESS, qcostPutCalibration(sig, fingerprint, epoch, env, &s1));
  ASSERT_EQ(TSDB_CODE_SUCCESS, qcostPutCalibration(sig, fingerprint, epoch, env, &s2));
  ASSERT_EQ(TSDB_CODE_SUCCESS, qcostPutCalibration(sig, fingerprint, epoch, env, &s3));

  SQCostCalibration out = {0};
  ASSERT_TRUE(qcostGetCalibration(sig, fingerprint, epoch, env, 1002, &out));
  EXPECT_EQ(3, out.sampleCount);
  EXPECT_DOUBLE_EQ(4.0, out.usPerInputRow);
  EXPECT_DOUBLE_EQ(0.2, out.selectivity);
  EXPECT_EQ(2000, out.inputRows);
  EXPECT_EQ(1, qcostCalibrationSize());
}

TEST_F(QCostCalibrationTest, anyKeyPartMismatchMisses) {
  const uint64_t sig = qcostQuerySignature("SELECT * FROM st");
  const uint64_t env = qcostEnvironmentFingerprint("3.3.6", 16, 8, false);
  SQCostCalibrationSample sample = makeSample(1000, 3.0, 1.0, 1000);
  ASSERT_EQ(TSDB_CODE_SUCCESS, qcostPutCalibration(sig, 1, 2, env, &sample));

  SQCostCalibration out = {0};
  EXPECT_FALSE(qcostGetCalibration(sig + 1, 1, 2, env, 1000, &out));
  EXPECT_FALSE(qcostGetCalibration(sig, 9, 2, env, 1000, &out));
  EXPECT_FALSE(qcostGetCalibration(sig, 1, 9, env, 1000, &out));
  EXPECT_FALSE(qcostGetCalibration(sig, 1, 2, env + 1, 1000, &out));
  EXPECT_FALSE(qcostGetCalibration(sig, 1, 2, env, 1001, &out));
  EXPECT_TRUE(qcostGetCalibration(sig, 1, 2, env, 1000, &out));
}

TEST_F(QCostCalibrationTest, invalidateBySignatureAndClear) {
  const uint64_t sigA = qcostQuerySignature("SELECT * FROM a");
  const uint64_t sigB = qcostQuerySignature("SELECT * FROM b");
  const uint64_t env = qcostEnvironmentFingerprint("3.3.6", 16, 8, false);
  SQCostCalibrationSample sample = makeSample(1000, 3.0, 1.0, 1000);
  ASSERT_EQ(TSDB_CODE_SUCCESS, qcostPutCalibration(sigA, 1, 0, env, &sample));
  ASSERT_EQ(TSDB_CODE_SUCCESS, qcostPutCalibration(sigB, 1, 0, env, &sample));
  EXPECT_EQ(2, qcostCalibrationSize());

  qcostInvalidateCalibration(sigA);
  EXPECT_EQ(1, qcostCalibrationSize());
  SQCostCalibration out = {0};
  EXPECT_FALSE(qcostGetCalibration(sigA, 1, 0, env, 1000, &out));
  EXPECT_TRUE(qcostGetCalibration(sigB, 1, 0, env, 1000, &out));

  qcostClearCalibrations();
  EXPECT_EQ(0, qcostCalibrationSize());
}

SQCostSummary makeSummary(int32_t scope, uint64_t tableId, int32_t vgId, uint64_t catalogEpoch,
                          uint64_t blockVersion) {
  SQCostSummary summary = {0};
  summary.scope = scope;
  summary.tableType = 1;
  summary.tableId = tableId;
  summary.stableId = 10;
  summary.vgId = vgId;
  summary.catalogEpoch = catalogEpoch;
  summary.tableListVersion = catalogEpoch + 1;
  summary.blockVersion = blockVersion;
  summary.numOfRows = 100000;
  summary.numOfBlocks = 400;
  summary.numOfFiles = 8;
  summary.minTs = 1000;
  summary.maxTs = 2000;
  summary.tagCardinality = 64;
  summary.fileMinFid = 100;
  summary.fileMaxFid = 107;
  summary.rowsAccuracy = QCOST_META_EXACT;
  summary.tagAccuracy = QCOST_META_ESTIMATE;

  SQCostDimensionStats timeRange = {0};
  timeRange.dimension = QCOST_DIM_TIME_RANGE;
  timeRange.numOfUnits = 1000;
  timeRange.numOfRows = summary.numOfRows;
  timeRange.minValue = summary.minTs;
  timeRange.maxValue = summary.maxTs;
  timeRange.accuracy = QCOST_META_EXACT;
  EXPECT_TRUE(qcostSummarySetDimension(&summary, &timeRange));

  SQCostDimensionStats tag = {0};
  tag.dimension = QCOST_DIM_TAG_VALUE;
  tag.numOfUnits = summary.tagCardinality;
  tag.numOfRows = summary.numOfRows;
  tag.accuracy = QCOST_META_ESTIMATE;
  EXPECT_TRUE(qcostSummarySetDimension(&summary, &tag));
  return summary;
}

class QCostSummaryTest : public ::testing::Test {
 protected:
  void SetUp() override { qcostClearSummaries(); }
  void TearDown() override { qcostClearSummaries(); }
};

TEST_F(QCostSummaryTest, putThenGetKeepsDimensionStats) {
  SQCostSummary in = makeSummary(QCOST_SUMMARY_SCOPE_SUPERTABLE, 42, 3, 7, 11);
  ASSERT_EQ(TSDB_CODE_SUCCESS, qcostPutSummary("1.db_para1", &in));

  SQCostSummary out = {0};
  ASSERT_TRUE(qcostGetSummary("1.db_para1", 42, 3, QCOST_SUMMARY_SCOPE_SUPERTABLE, &out));
  EXPECT_EQ(42U, out.tableId);
  EXPECT_EQ(3, out.vgId);
  EXPECT_EQ(2, out.numOfDimensions);
  EXPECT_EQ(100000, out.numOfRows);
  EXPECT_EQ(100000, out.dimensions[0].numOfRows);

  const SQCostDimensionStats *pTime = qcostSummaryGetDimension(&out, QCOST_DIM_TIME_RANGE);
  ASSERT_NE(nullptr, pTime);
  EXPECT_EQ(1000, pTime->minValue);
  EXPECT_EQ(2000, pTime->maxValue);
  EXPECT_GT(out.updatedAtMs, 0);

  const SQCostDimensionStats *pTag = qcostSummaryGetDimension(&out, QCOST_DIM_TAG_VALUE);
  ASSERT_NE(nullptr, pTag);
  EXPECT_EQ(64, pTag->numOfUnits);
}

TEST_F(QCostSummaryTest, scopesAndKeysDoNotCollide) {
  SQCostSummary vnode = makeSummary(QCOST_SUMMARY_SCOPE_VNODE, 0, 3, 7, 11);
  SQCostSummary table = makeSummary(QCOST_SUMMARY_SCOPE_TABLE, 42, 3, 7, 11);
  ASSERT_EQ(TSDB_CODE_SUCCESS, qcostPutSummary("1.db", &vnode));
  ASSERT_EQ(TSDB_CODE_SUCCESS, qcostPutSummary("1.db", &table));

  SQCostSummary out = {0};
  EXPECT_TRUE(qcostGetSummary("1.db", 0, 3, QCOST_SUMMARY_SCOPE_VNODE, &out));
  EXPECT_EQ(QCOST_SUMMARY_SCOPE_VNODE, out.scope);
  EXPECT_TRUE(qcostGetSummary("1.db", 42, 3, QCOST_SUMMARY_SCOPE_TABLE, &out));
  EXPECT_EQ(QCOST_SUMMARY_SCOPE_TABLE, out.scope);
  EXPECT_FALSE(qcostGetSummary("1.other", 42, 3, QCOST_SUMMARY_SCOPE_TABLE, &out));
  EXPECT_FALSE(qcostGetSummary("1.db", 42, 3, QCOST_SUMMARY_SCOPE_SUPERTABLE, &out));
}

TEST_F(QCostSummaryTest, summariesHaveNoShortTtl) {
  SQCostSummary in = makeSummary(QCOST_SUMMARY_SCOPE_TABLE, 42, 3, 7, 11);
  in.updatedAtMs = 1;
  ASSERT_EQ(TSDB_CODE_SUCCESS, qcostPutSummary("1.db", &in));

  SQCostSummary out = {0};
  EXPECT_TRUE(qcostGetSummary("1.db", 42, 3, QCOST_SUMMARY_SCOPE_TABLE, &out));
  EXPECT_EQ(1, out.updatedAtMs);
}

TEST_F(QCostSummaryTest, olderVersionDoesNotOverwriteNewerSummary) {
  SQCostSummary current = makeSummary(QCOST_SUMMARY_SCOPE_TABLE, 42, 3, 7, 11);
  current.numOfRows = 100000;
  ASSERT_EQ(TSDB_CODE_SUCCESS, qcostPutSummary("1.db", &current));

  SQCostSummary stale = makeSummary(QCOST_SUMMARY_SCOPE_TABLE, 42, 3, 6, 10);
  stale.numOfRows = 1;
  ASSERT_EQ(TSDB_CODE_SUCCESS, qcostPutSummary("1.db", &stale));

  SQCostSummary out = {0};
  ASSERT_TRUE(qcostGetSummary("1.db", 42, 3, QCOST_SUMMARY_SCOPE_TABLE, &out));
  EXPECT_EQ(100000, out.numOfRows);
  EXPECT_EQ(7U, out.catalogEpoch);

  SQCostSummary newer = makeSummary(QCOST_SUMMARY_SCOPE_TABLE, 42, 3, 8, 12);
  newer.numOfRows = 200000;
  ASSERT_EQ(TSDB_CODE_SUCCESS, qcostPutSummary("1.db", &newer));
  ASSERT_TRUE(qcostGetSummary("1.db", 42, 3, QCOST_SUMMARY_SCOPE_TABLE, &out));
  EXPECT_EQ(200000, out.numOfRows);
}

TEST_F(QCostSummaryTest, invalidationByTableScopeAndDb) {
  SQCostSummary table = makeSummary(QCOST_SUMMARY_SCOPE_TABLE, 42, 3, 7, 11);
  SQCostSummary stable = makeSummary(QCOST_SUMMARY_SCOPE_SUPERTABLE, 42, 3, 7, 11);
  SQCostSummary other = makeSummary(QCOST_SUMMARY_SCOPE_TABLE, 43, 3, 7, 11);
  SQCostSummary otherDb = makeSummary(QCOST_SUMMARY_SCOPE_TABLE, 42, 4, 7, 11);
  ASSERT_EQ(TSDB_CODE_SUCCESS, qcostPutSummary("1.db", &table));
  ASSERT_EQ(TSDB_CODE_SUCCESS, qcostPutSummary("1.db", &stable));
  ASSERT_EQ(TSDB_CODE_SUCCESS, qcostPutSummary("1.db", &other));
  ASSERT_EQ(TSDB_CODE_SUCCESS, qcostPutSummary("2.db", &otherDb));
  EXPECT_EQ(4, qcostSummarySize());

  qcostInvalidateSummary("1.db", 42, 3, QCOST_SUMMARY_SCOPE_TABLE);
  EXPECT_EQ(3, qcostSummarySize());

  qcostInvalidateTableSummaries("1.db", 42);
  EXPECT_EQ(2, qcostSummarySize());

  qcostInvalidateDbSummaries("1.db");
  EXPECT_EQ(1, qcostSummarySize());

  qcostClearSummaries();
  EXPECT_EQ(0, qcostSummarySize());
}

TEST_F(QCostSummaryTest, capacityIsBounded) {
  for (int32_t i = 0; i < 5000; ++i) {
    SQCostSummary summary =
        makeSummary(QCOST_SUMMARY_SCOPE_TABLE, (uint64_t)i + 1, 3, 7, 11);
    ASSERT_EQ(TSDB_CODE_SUCCESS, qcostPutSummary("1.db_cap", &summary));
  }
  EXPECT_LE(qcostSummarySize(), 4096);
  EXPECT_GT(qcostSummarySize(), 0);
}

TEST(QCostExplainSignatureTest, stripsExplainPrefixAndOptions) {
  const char *inner = "SELECT count(*) FROM st WHERE ts > 1";
  const uint64_t expected = qcostQuerySignature(inner);
  EXPECT_EQ(expected, qcostExplainQuerySignature(inner));
  EXPECT_EQ(expected, qcostExplainQuerySignature("EXPLAIN SELECT count(*) FROM st WHERE ts > 1"));
  EXPECT_EQ(expected, qcostExplainQuerySignature("  explain analyze verbose select count(*) from st where ts>1"));
  EXPECT_EQ(expected, qcostExplainQuerySignature("EXPLAIN (analyze, verbose) SELECT count(*) FROM st WHERE ts > 1"));
}

TEST(QCostExplainParseTest, extractsOperatorSamplesWithStackAssociation) {
  const char *lines[] = {
      "   Table Scan on t (rows=100000)",
      "      Exec cost: compute=10.000 create=2026-01-01 00:00:00.000 start=1.000 times=1 "
      "input_wait=2.000 output_wait=3.000 input_rows_total=100000 output_rows_total=100000",
      "      Projection",
      "         Exec cost: compute=5.000 create=2026-01-01 00:00:00.000 start=0.500 times=1 "
      "input_wait=0.000 output_wait=0.000 input_rows_total=100000 output_rows_total=50000",
      "   Sort",
      "      Exec cost: compute=2.000(4.000) create=2026-01-01 00:00:00.000 start=0 times=2 "
      "input_wait=1.000 output_wait=1.000 input_rows_total=50000 output_rows_total=50000",
  };
  SQCostExplainSample samples[8] = {0};
  int32_t count = qcostExtractExplainSamples(lines, 6, samples, 8);
  ASSERT_EQ(3, count);

  EXPECT_EQ(QUERY_NODE_LOGIC_PLAN_SCAN, samples[0].opType);
  EXPECT_EQ(100000, samples[0].inputRows);
  EXPECT_EQ(100000, samples[0].outputRows);
  EXPECT_DOUBLE_EQ(0.1, samples[0].usPerInputRow);
  EXPECT_DOUBLE_EQ(1.0, samples[0].selectivity);
  EXPECT_DOUBLE_EQ(1000.0, samples[0].startupUs);
  EXPECT_DOUBLE_EQ(0.5, samples[0].waitRatio);

  EXPECT_EQ(QUERY_NODE_LOGIC_PLAN_PROJECT, samples[1].opType);
  EXPECT_EQ(100000, samples[1].inputRows);
  EXPECT_EQ(50000, samples[1].outputRows);
  EXPECT_DOUBLE_EQ(0.05, samples[1].usPerInputRow);
  EXPECT_DOUBLE_EQ(0.5, samples[1].selectivity);

  EXPECT_EQ(QUERY_NODE_LOGIC_PLAN_SORT, samples[2].opType);
  EXPECT_DOUBLE_EQ(0.04, samples[2].usPerInputRow);
  EXPECT_DOUBLE_EQ(1.0, samples[2].waitRatio);
}

TEST(QCostExplainParseTest, skipsSmallAndIncompleteSamples) {
  const char *lines[] = {
      "   Table Scan on t (rows=500)",
      "      Exec cost: compute=1.000 start=0 input_rows_total=500 output_rows_total=500",
      "   Projection",
      "      Exec cost: compute=1.000 start=0 input_rows_total=100000 output_rows_total=50000",
      "   Sort",
      "      Exec cost: input_rows_total=100000 output_rows_total=100000",
  };
  SQCostExplainSample samples[8] = {0};
  int32_t count = qcostExtractExplainSamples(lines, 6, samples, 8);
  ASSERT_EQ(1, count);
  EXPECT_EQ(QUERY_NODE_LOGIC_PLAN_PROJECT, samples[0].opType);
  EXPECT_EQ(0.5, samples[0].selectivity);
}

TEST(QCostExplainParseTest, ignoresPropertyLinesAndUnknownRows) {
  const char *lines[] = {
      "   Sort",
      "      Sort Key: c1",
      "      Window: gap=100",
      "      Merge Key: c1",
      "      Unknown thing",
      "      Exec cost: compute=3.000 start=0 input_rows_total=10000 output_rows_total=10000",
  };
  SQCostExplainSample samples[8] = {0};
  int32_t count = qcostExtractExplainSamples(lines, 6, samples, 8);
  ASSERT_EQ(1, count);
  EXPECT_EQ(QUERY_NODE_LOGIC_PLAN_SORT, samples[0].opType);
}

TEST_F(QCostSummaryTest, dimensionHelpersReplaceAndRejectOverflow) {
  SQCostSummary summary = {0};
  SQCostDimensionStats stats = {0};
  stats.dimension = QCOST_DIM_BLOCK_RANGE;
  stats.numOfUnits = 10;
  ASSERT_TRUE(qcostSummarySetDimension(&summary, &stats));
  stats.numOfUnits = 20;
  ASSERT_TRUE(qcostSummarySetDimension(&summary, &stats));
  EXPECT_EQ(1, summary.numOfDimensions);
  ASSERT_NE(nullptr, qcostSummaryGetDimension(&summary, QCOST_DIM_BLOCK_RANGE));
  EXPECT_EQ(20, qcostSummaryGetDimension(&summary, QCOST_DIM_BLOCK_RANGE)->numOfUnits);

  for (int32_t d = 0; d < QCOST_DIM__COUNT; ++d) {
    if (d == QCOST_DIM_BLOCK_RANGE) {
      continue;
    }
    SQCostDimensionStats extra = {0};
    extra.dimension = d;
    if (summary.numOfDimensions < QCOST_SUMMARY_MAX_DIMENSIONS) {
      ASSERT_TRUE(qcostSummarySetDimension(&summary, &extra));
    } else {
      EXPECT_FALSE(qcostSummarySetDimension(&summary, &extra));
    }
  }
  EXPECT_EQ(QCOST_SUMMARY_MAX_DIMENSIONS, summary.numOfDimensions);
  EXPECT_EQ(nullptr, qcostSummaryGetDimension(&summary, QCOST_DIM__COUNT));
}

}  // namespace
