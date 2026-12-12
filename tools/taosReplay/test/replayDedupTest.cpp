/*
 * Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>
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

/*
 * Report-by-exception filter used by --drop-unchanged.
 *
 * The filter may only ever remove a row whose non-timestamp fields equal the last row
 * written to that table. Every test that keeps a row is as important as one that
 * drops it: dropping a real change is data loss, keeping a duplicate is merely noise.
 */

#include <gtest/gtest.h>

#include <cstring>
#include <string>

#include "replayInt.h"

namespace {

enum class Outcome { kPassThrough, kDropped, kRewritten };

struct Result {
  Outcome     outcome;
  std::string sql;
};

Result filterOn(SReplayDedup *d, uint64_t connId, const char *sql) {
  int32_t len = 0;
  bool    allDropped = false;
  char   *out = replayDedupSql(d, 0, connId, sql, (int32_t)strlen(sql), &len, &allDropped);
  if (allDropped) {
    EXPECT_EQ(out, nullptr);
    return {Outcome::kDropped, std::string()};
  }
  if (out == NULL) return {Outcome::kPassThrough, std::string()};
  std::string text(out, (size_t)len);
  taosMemoryFree(out);
  return {Outcome::kRewritten, text};
}

Result filter(SReplayDedup *d, const char *sql) { return filterOn(d, 1, sql); }

class DedupTest : public ::testing::Test {
 protected:
  void SetUp() override { d = replayDedupCreate(0.0); }
  void TearDown() override { replayDedupDestroy(d); }
  void reset(double tolerance) {
    replayDedupDestroy(d);
    d = replayDedupCreate(tolerance);
  }
  SReplayDedup *d = nullptr;
};

}  // namespace

TEST_F(DedupTest, FirstRowIsWrittenAndRepeatIsDropped) {
  const char *a = "insert into `KUN:A` (`ts`,`value`,`status`) VALUES (1796458520411,0,192)";
  const char *b = "insert into `KUN:A` (`ts`,`value`,`status`) VALUES (1796458521411,0,192)";
  EXPECT_EQ(filter(d, a).outcome, Outcome::kPassThrough);
  EXPECT_EQ(filter(d, b).outcome, Outcome::kDropped);

  SReplayDedupStats st;
  replayDedupGetStats(d, &st);
  EXPECT_EQ(st.rowsKept, 1);
  EXPECT_EQ(st.rowsDropped, 1);
  EXPECT_EQ(st.stmtsDropped, 1);
  EXPECT_EQ(st.tables, 1);
}

TEST_F(DedupTest, ValueOrStatusChangeIsWritten) {
  filter(d, "insert into `KUN:A` (`ts`,`value`,`status`) VALUES (1,5,192)");
  EXPECT_EQ(filter(d, "insert into `KUN:A` (`ts`,`value`,`status`) VALUES (2,6,192)").outcome,
            Outcome::kPassThrough);
  EXPECT_EQ(filter(d, "insert into `KUN:A` (`ts`,`value`,`status`) VALUES (3,6,8)").outcome,
            Outcome::kPassThrough);
  EXPECT_EQ(filter(d, "insert into `KUN:A` (`ts`,`value`,`status`) VALUES (4,6,8)").outcome, Outcome::kDropped);
}

TEST_F(DedupTest, MultiTableStatementKeepsOnlyChangedClauses) {
  filter(d,
         "insert into `KUN:A` (`ts`,`value`,`status`) VALUES (1,10,192) "
         "`KUN:B` (`ts`,`value`,`status`) VALUES (1,20,192)  `KUN:C` (`ts`,`value`,`status`) VALUES (1,30,192)");
  Result r = filter(d,
                    "insert into `KUN:A` (`ts`,`value`,`status`) VALUES (2,10,192) "
                    "`KUN:B` (`ts`,`value`,`status`) VALUES (2,21,192)  `KUN:C` (`ts`,`value`,`status`) VALUES "
                    "(2,30,192)");
  ASSERT_EQ(r.outcome, Outcome::kRewritten);
  EXPECT_EQ(r.sql, "insert into `KUN:B` (`ts`,`value`,`status`) VALUES (2,21,192)");

  SReplayDedupStats st;
  replayDedupGetStats(d, &st);
  EXPECT_EQ(st.stmtsRewritten, 1);
}

TEST_F(DedupTest, MultiRowClauseComparesRowByRow) {
  Result r = filter(d, "insert into t1 values (1, 1.5) (2, 1.5), (3, 2.5) (4, 2.5)");
  ASSERT_EQ(r.outcome, Outcome::kRewritten);
  EXPECT_EQ(r.sql, "insert into t1 values (1, 1.5) (3, 2.5)");
}

TEST_F(DedupTest, FloatDeadbandComparesAgainstLastWritten) {
  reset(0.01);
  filter(d, "insert into t values (1, 1.000)");
  EXPECT_EQ(filter(d, "insert into t values (2, 1.004)").outcome, Outcome::kDropped);
  /* 1.008 is within 0.01 of the written 1.000; a drift past the band is reported. */
  EXPECT_EQ(filter(d, "insert into t values (3, 1.008)").outcome, Outcome::kDropped);
  EXPECT_EQ(filter(d, "insert into t values (4, 1.02)").outcome, Outcome::kPassThrough);
  EXPECT_EQ(filter(d, "insert into t values (5, 1.015)").outcome, Outcome::kDropped);
  EXPECT_EQ(filter(d, "insert into t values (6, 1.0)").outcome, Outcome::kPassThrough);
}

TEST_F(DedupTest, IntegersIgnoreTolerance) {
  reset(10.0);
  filter(d, "insert into t values (1, 5, 192)");
  EXPECT_EQ(filter(d, "insert into t values (2, 6, 192)").outcome, Outcome::kPassThrough);
  /* One side written as a float is enough to use the band. */
  EXPECT_EQ(filter(d, "insert into t values (3, 6.5, 192)").outcome, Outcome::kDropped);
}

TEST_F(DedupTest, LargeIntegersCompareExactly) {
  /* Both values round to the same double; they are still different readings. */
  filter(d, "insert into t values (1, 9007199254740993)");
  EXPECT_EQ(filter(d, "insert into t values (2, 9007199254740992)").outcome, Outcome::kPassThrough);
  EXPECT_EQ(filter(d, "insert into t values (3, 9007199254740992)").outcome, Outcome::kDropped);
  EXPECT_TRUE(replayDedupFieldEqual("007", 3, "+7", 2, 0.0));
  EXPECT_TRUE(replayDedupFieldEqual("-0", 2, "0", 1, 0.0));
  EXPECT_FALSE(replayDedupFieldEqual("-7", 2, "7", 1, 100.0));
  EXPECT_FALSE(replayDedupFieldEqual("18446744073709551615", 20, "18446744073709551614", 20, 0.0));
}

TEST_F(DedupTest, SameBareNameInTwoDatabasesIsTwoTables) {
  replayDedupSetDb(d, 0, 1, "db1", 3);
  replayDedupSetDb(d, 0, 2, "db2", 3);
  EXPECT_EQ(filterOn(d, 1, "insert into t values (1, 5)").outcome, Outcome::kPassThrough);
  EXPECT_EQ(filterOn(d, 2, "insert into t values (1, 5)").outcome, Outcome::kPassThrough);
  EXPECT_EQ(filterOn(d, 2, "insert into t values (2, 5)").outcome, Outcome::kDropped);
}

TEST_F(DedupTest, UseSwitchesTheDatabaseOfBareNames) {
  replayDedupSetDb(d, 0, 1, "db1", 3);
  filterOn(d, 1, "insert into t values (1, 5)");
  const char *use = "USE `db2`;";
  replayDedupNoteUse(d, 0, 1, use, (int32_t)strlen(use));
  EXPECT_EQ(filterOn(d, 1, "insert into t values (2, 5)").outcome, Outcome::kPassThrough);
  EXPECT_EQ(filterOn(d, 1, "insert into db1.t values (3, 5)").outcome, Outcome::kDropped);
}

TEST_F(DedupTest, QualifiedAndBareNamesOfOneTableShareState) {
  /* Pooled connections write one table in different spellings; they must see the same
   * last value, otherwise a stale value on one connection hides a real change. */
  replayDedupSetDb(d, 0, 1, "Power", 5);
  filterOn(d, 1, "insert into Meter values (1, 5)");
  EXPECT_EQ(filterOn(d, 2, "insert into power.meter values (2, 6)").outcome, Outcome::kPassThrough);
  EXPECT_EQ(filterOn(d, 1, "insert into `meter` values (3, 5)").outcome, Outcome::kPassThrough);
  EXPECT_EQ(filterOn(d, 2, "insert into `power`.`meter` values (4, 5)").outcome, Outcome::kDropped);
  /* A quoted name keeps its case and is a different table. */
  EXPECT_EQ(filterOn(d, 1, "insert into `Meter` values (5, 5)").outcome, Outcome::kPassThrough);
}

TEST_F(DedupTest, FieldComparisonRules) {
  EXPECT_TRUE(replayDedupFieldEqual("NULL", 4, "null", 4, 0.0));
  EXPECT_TRUE(replayDedupFieldEqual("true", 4, "TRUE", 4, 0.0));
  EXPECT_TRUE(replayDedupFieldEqual("1.0", 3, "1.00", 4, 0.0));
  EXPECT_TRUE(replayDedupFieldEqual("1e2", 3, "100.0", 5, 0.0));
  EXPECT_FALSE(replayDedupFieldEqual("\"3003\"", 6, "3003", 4, 1.0));
  EXPECT_FALSE(replayDedupFieldEqual("\"E5578\"", 7, "\"e5578\"", 7, 0.0));
  EXPECT_FALSE(replayDedupFieldEqual("NULL", 4, "0", 1, 1.0));
  EXPECT_FALSE(replayDedupFieldEqual("0.5", 3, "0.51", 4, 0.001));
}

TEST_F(DedupTest, QuotedStringsWithSeparatorsStayOneField) {
  filter(d, "insert into t values (1, \"a,b\", 'x)y')");
  EXPECT_EQ(filter(d, "insert into t values (2, \"a,b\", 'x)y')").outcome, Outcome::kDropped);
  EXPECT_EQ(filter(d, "insert into t values (3, \"a,c\", 'x)y')").outcome, Outcome::kPassThrough);
}

TEST_F(DedupTest, DifferentColumnListIsNotComparedPositionally) {
  filter(d, "insert into t (ts, a, b) values (1, 1, 2)");
  EXPECT_EQ(filter(d, "insert into t (ts, b, a) values (2, 1, 2)").outcome, Outcome::kPassThrough);
}

TEST_F(DedupTest, UsingTagsClauseIsKeptWithItsRows) {
  filter(d,
         "insert into a using st tags ('h', 0) values('2026-12-05T16:18:15+08:00', 0, 0) "
         "b using st tags ('h', 1) values('2026-12-05T16:18:15+08:00', 0, 0)");
  Result r = filter(d,
                    "insert into a using st tags ('h', 0) values('2026-12-05T16:18:30+08:00', 0, 0) "
                    "b using st tags ('h', 1) values('2026-12-05T16:18:30+08:00', 1, 0)");
  ASSERT_EQ(r.outcome, Outcome::kRewritten);
  EXPECT_EQ(r.sql, "insert into b using st tags ('h', 1) values ('2026-12-05T16:18:30+08:00', 1, 0)");
}

TEST_F(DedupTest, NonValuesStatementsPassThroughUntouched) {
  EXPECT_EQ(filter(d, "select server_version()").outcome, Outcome::kPassThrough);
  EXPECT_EQ(filter(d, "insert into t select * from s").outcome, Outcome::kPassThrough);
  EXPECT_EQ(filter(d, "insert into t file '/tmp/x.csv'").outcome, Outcome::kPassThrough);
  EXPECT_EQ(filter(d, "insert into t values (1, 'unterminated)").outcome, Outcome::kPassThrough);

  SReplayDedupStats st;
  replayDedupGetStats(d, &st);
  EXPECT_EQ(st.rowsKept + st.rowsDropped, 0);
}

TEST_F(DedupTest, DroppedResultIsConsumedOnce) {
  replayDedupNoteDroppedResult(d, 0, 42);
  EXPECT_TRUE(replayDedupResultDropped(d, 0, 42, false));
  EXPECT_FALSE(replayDedupResultDropped(d, 1, 42, false));
  EXPECT_TRUE(replayDedupResultDropped(d, 0, 42, true));
  EXPECT_FALSE(replayDedupResultDropped(d, 0, 42, true));
  replayDedupNoteDroppedResult(d, 0, 0);
  EXPECT_FALSE(replayDedupResultDropped(d, 0, 0, true));
}

TEST_F(DedupTest, ManyTablesSurviveRehash) {
  char sql[128];
  for (int i = 0; i < 20000; ++i) {
    ASSERT_GT(snprintf(sql, sizeof(sql), "insert into `t%d` values (1, %d)", i, i), 0);
    ASSERT_LT(strlen(sql), sizeof(sql) - 1);
    ASSERT_EQ(filter(d, sql).outcome, Outcome::kPassThrough);
  }
  for (int i = 0; i < 20000; ++i) {
    ASSERT_GT(snprintf(sql, sizeof(sql), "insert into `t%d` values (2, %d)", i, i), 0);
    ASSERT_LT(strlen(sql), sizeof(sql) - 1);
    ASSERT_EQ(filter(d, sql).outcome, Outcome::kDropped) << i;
  }
}
