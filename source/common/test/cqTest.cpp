#include <gtest/gtest.h>

#include "taoserror.h"
#include "tcq.h"
#include "ttime.h"

namespace {

class CqTimeTest : public ::testing::Test {
 protected:
  SCqTimeConfig config(int64_t start, int64_t value, char unit) {
    return {TSDB_TIME_PRECISION_MILLI, start, false, 0, value, unit, 0, utc};
  }

  void expectWindow(const SCqTimeConfig &cfg, int64_t read, int64_t now, int64_t end) {
    SCqWindow       window{};
    ECqWindowStatus status = CQ_WINDOW_WAIT;
    ASSERT_EQ(TSDB_CODE_SUCCESS, cqComputeNextWindow(&cfg, read, now, &window, &status));
    EXPECT_EQ(CQ_WINDOW_READY, status);
    EXPECT_EQ(read, window.start);
    EXPECT_EQ(end, window.end);
  }

  timezone_t utc = nullptr;
};

#ifndef TD_ASTRA
class CqTimezoneTest : public CqTimeTest {
 protected:
  void SetUp() override {
    utc = tzalloc("UTC");
    ASSERT_NE(nullptr, utc);
    newYork = tzalloc("America/New_York");
    ASSERT_NE(nullptr, newYork);
  }

  void TearDown() override {
    if (newYork != nullptr) tzfree(newYork);
    if (utc != nullptr) tzfree(utc);
  }

  timezone_t newYork = nullptr;
};
#endif

TEST_F(CqTimeTest, ConvertsMillisecondsWithoutSaturating) {
  SCqTimeInput input{};
  input.type = CQ_TIME_INPUT_MILLISECONDS;
  input.milliseconds = 9223372036854LL;
  int64_t result = 0;
  EXPECT_EQ(TSDB_CODE_SUCCESS, cqParseTimeInput(&input, TSDB_TIME_PRECISION_NANO, utc, &result));
  EXPECT_EQ(9223372036854000000LL, result);
  input.milliseconds++;
  EXPECT_EQ(TSDB_CODE_TMQ_CQ_TIME_OVERFLOW, cqParseTimeInput(&input, TSDB_TIME_PRECISION_NANO, utc, &result));
  EXPECT_EQ(9223372036854000000LL, result);

  input.milliseconds = INT64_MAX;
  EXPECT_EQ(TSDB_CODE_SUCCESS, cqParseTimeInput(&input, TSDB_TIME_PRECISION_MILLI, utc, &result));
  EXPECT_EQ(INT64_MAX, result);
  input.milliseconds = 12;
  EXPECT_EQ(TSDB_CODE_SUCCESS, cqParseTimeInput(&input, TSDB_TIME_PRECISION_MICRO, utc, &result));
  EXPECT_EQ(12000, result);
  EXPECT_EQ(TSDB_CODE_TMQ_CQ_INVALID_TIME, cqParseTimeInput(&input, -1, utc, &result));
  input.milliseconds = 0;
  EXPECT_EQ(TSDB_CODE_TMQ_CQ_INVALID_TIME, cqParseTimeInput(&input, TSDB_TIME_PRECISION_MILLI, utc, &result));
  input.milliseconds = -1;
  EXPECT_EQ(TSDB_CODE_TMQ_CQ_INVALID_TIME, cqParseTimeInput(&input, TSDB_TIME_PRECISION_MILLI, utc, &result));
  EXPECT_EQ(12000, result);
}

#ifndef TD_ASTRA
TEST_F(CqTimezoneTest, ParsesExplicitOffsetsAndPreservesOutputOnFailure) {
  SCqTimeInput input{};
  input.type = CQ_TIME_INPUT_STRING;
  input.string = "2024-01-31T00:00:00.123456+08:00";
  int64_t result = 0;
  EXPECT_EQ(TSDB_CODE_SUCCESS, cqParseTimeInput(&input, TSDB_TIME_PRECISION_MICRO, newYork, &result));
  EXPECT_EQ(1706630400123456LL, result);
  input.string = "2262-04-11T23:47:16.854775807Z";
  EXPECT_EQ(TSDB_CODE_SUCCESS, cqParseTimeInput(&input, TSDB_TIME_PRECISION_NANO, utc, &result));
  EXPECT_EQ(INT64_MAX, result);
  input.string = "2262-04-11T23:47:16.854775808Z";
  EXPECT_NE(TSDB_CODE_SUCCESS, cqParseTimeInput(&input, TSDB_TIME_PRECISION_NANO, utc, &result));
  input.string = "2262-04-11 23:47:16.854775808";
  EXPECT_NE(TSDB_CODE_SUCCESS, cqParseTimeInput(&input, TSDB_TIME_PRECISION_NANO, utc, &result));
  input.string = "invalid";
  EXPECT_EQ(TSDB_CODE_TMQ_CQ_INVALID_TIME, cqParseTimeInput(&input, TSDB_TIME_PRECISION_MILLI, utc, &result));
  input.string = "1970-01-01T00:00:00Z";
  EXPECT_EQ(TSDB_CODE_TMQ_CQ_INVALID_TIME, cqParseTimeInput(&input, TSDB_TIME_PRECISION_MILLI, utc, &result));
  EXPECT_EQ(INT64_MAX, result);
}

TEST_F(CqTimezoneTest, MatchesSqlTimeParsing) {
  for (const char *literal : {"2024-03-10 02:30:00", "2024-11-03T01:30:00", "2024-03-10",
                              "2024-03-10 00:00:00.123junk", "2024-02-31T00:00:00Z"}) {
    SCOPED_TRACE(literal);
    SCqTimeInput input{};
    input.type = CQ_TIME_INPUT_STRING;
    input.string = literal;
    int64_t expected = 0;
    int64_t actual = 0;
    int32_t sqlCode =
        taosParseTime(literal, &expected, static_cast<int32_t>(strlen(literal)), TSDB_TIME_PRECISION_MILLI, newYork);
    int32_t cqCode = cqParseTimeInput(&input, TSDB_TIME_PRECISION_MILLI, newYork, &actual);
    EXPECT_EQ(sqlCode == TSDB_CODE_SUCCESS, cqCode == TSDB_CODE_SUCCESS);
    if (sqlCode == TSDB_CODE_SUCCESS) EXPECT_EQ(expected, actual);
  }
}
#else
TEST_F(CqTimeTest, RejectsTimezoneDependentTimeOnAstra) {
  SCqTimeInput input{};
  input.type = CQ_TIME_INPUT_STRING;
  input.string = "2024-03-10 00:00:00";
  int64_t offset = 73;
  EXPECT_EQ(TSDB_CODE_TMQ_CQ_NOT_SUPPORTED, cqParseTimeInput(&input, TSDB_TIME_PRECISION_MILLI, utc, &offset));
  input.string = "2024-03-10T00:00:00Z";
  EXPECT_EQ(TSDB_CODE_TMQ_CQ_NOT_SUPPORTED, cqParseTimeInput(&input, TSDB_TIME_PRECISION_MILLI, utc, &offset));
  EXPECT_EQ(73, offset);

  for (char unit : {'n', 'q', 'y', 'd', 'w'}) {
    auto cfg = config(100, 1, unit);
    SCqWindow       window{11, 12};
    ECqWindowStatus status = CQ_WINDOW_COMPLETE;
    EXPECT_EQ(TSDB_CODE_TMQ_CQ_NOT_SUPPORTED, cqValidateTimeConfig(&cfg));
    EXPECT_EQ(TSDB_CODE_TMQ_CQ_NOT_SUPPORTED, cqComputeNextWindow(&cfg, 100, 3000, &window, &status));
    EXPECT_EQ(11, window.start);
    EXPECT_EQ(12, window.end);
    EXPECT_EQ(CQ_WINDOW_COMPLETE, status);
  }
}
#endif

TEST_F(CqTimeTest, ChecksDelayAndIntervalConversions) {
  int64_t ticks = -1;
  EXPECT_EQ(TSDB_CODE_SUCCESS, cqDelaySecondsToTicks(0, TSDB_TIME_PRECISION_MILLI, &ticks));
  EXPECT_EQ(0, ticks);
  EXPECT_EQ(TSDB_CODE_SUCCESS, cqDelaySecondsToTicks(2, TSDB_TIME_PRECISION_MICRO, &ticks));
  EXPECT_EQ(2000000, ticks);
  EXPECT_EQ(TSDB_CODE_SUCCESS, cqDelaySecondsToTicks(9223372036LL, TSDB_TIME_PRECISION_NANO, &ticks));
  EXPECT_EQ(9223372036000000000LL, ticks);
  EXPECT_EQ(TSDB_CODE_TMQ_CQ_TIME_OVERFLOW, cqDelaySecondsToTicks(9223372037LL, TSDB_TIME_PRECISION_NANO, &ticks));
  EXPECT_EQ(TSDB_CODE_TMQ_CQ_INVALID_TIME, cqDelaySecondsToTicks(-1, TSDB_TIME_PRECISION_MILLI, &ticks));
  EXPECT_EQ(TSDB_CODE_TMQ_CQ_INVALID_TIME, cqDelaySecondsToTicks(1, -1, &ticks));
  EXPECT_EQ(9223372036000000000LL, ticks);

  auto cfg = config(1, 1, 'b');
  EXPECT_EQ(TSDB_CODE_TMQ_CQ_INVALID_TIME, cqValidateTimeConfig(&cfg));
  cfg.intervalValue = 1000000;
  EXPECT_EQ(TSDB_CODE_SUCCESS, cqValidateTimeConfig(&cfg));
  cfg = config(1, INT64_MAX, 'h');
  EXPECT_EQ(TSDB_CODE_TMQ_CQ_TIME_OVERFLOW, cqValidateTimeConfig(&cfg));
  cfg = config(1, 1, 'x');
  EXPECT_EQ(TSDB_CODE_TMQ_CQ_INVALID_TIME, cqValidateTimeConfig(&cfg));
  cfg = config(1, 0, 's');
  EXPECT_EQ(TSDB_CODE_TMQ_CQ_INVALID_TIME, cqValidateTimeConfig(&cfg));
}

TEST_F(CqTimeTest, RejectsInvalidConfigurationAndReadPositions) {
  auto cfg = config(0, 1, 's');
  EXPECT_EQ(TSDB_CODE_TMQ_CQ_INVALID_TIME, cqValidateTimeConfig(&cfg));
  cfg.start = 10;
  cfg.hasEnd = true;
  cfg.end = 10;
  EXPECT_EQ(TSDB_CODE_TMQ_CQ_INVALID_TIME, cqValidateTimeConfig(&cfg));
  cfg.end = 20;
  cfg.delayTicks = -1;
  EXPECT_EQ(TSDB_CODE_TMQ_CQ_INVALID_TIME, cqValidateTimeConfig(&cfg));
  cfg.delayTicks = 0;
  cfg.precision = 3;
  EXPECT_EQ(TSDB_CODE_TMQ_CQ_INVALID_TIME, cqValidateTimeConfig(&cfg));
  cfg.precision = TSDB_TIME_PRECISION_MILLI;
  EXPECT_EQ(TSDB_CODE_SUCCESS, cqValidateTimeConfig(&cfg));
  SCqWindow       window{11, 12};
  ECqWindowStatus status = CQ_WINDOW_COMPLETE;
  EXPECT_EQ(TSDB_CODE_TMQ_CQ_INVALID_TIME, cqComputeNextWindow(&cfg, 0, 20, &window, &status));
  EXPECT_EQ(11, window.start);
  EXPECT_EQ(12, window.end);
  EXPECT_EQ(CQ_WINDOW_COMPLETE, status);
}

TEST_F(CqTimeTest, TruncatesBeforeAdditionAndWaitsAtMaximumWithoutEnd) {
  auto cfg = config(1, 1, 's');
  expectWindow(cfg, INT64_MAX - 5, INT64_MAX, INT64_MAX);
  SCqWindow       window{};
  ECqWindowStatus status = CQ_WINDOW_READY;
  ASSERT_EQ(TSDB_CODE_SUCCESS, cqComputeNextWindow(&cfg, INT64_MAX, INT64_MAX, &window, &status));
  EXPECT_EQ(CQ_WINDOW_WAIT, status);
}

TEST_F(CqTimeTest, AdvancesFixedWindowsFromTheActualReadPosition) {
  auto cfg = config(1, 1, 's');
  expectWindow(cfg, 120, 3000, 1120);
  expectWindow(cfg, 1120, 3000, 2120);
}

TEST_F(CqTimeTest, CompletesAtRestoredPositionBeforeLookingAtClock) {
  auto cfg = config(1, 1, 's');
  cfg.hasEnd = true;
  cfg.end = 400;
  cfg.delayTicks = 1;
  for (int64_t read : {400, 500}) {
    SCqWindow       window{};
    ECqWindowStatus status = CQ_WINDOW_WAIT;
    ASSERT_EQ(TSDB_CODE_SUCCESS, cqComputeNextWindow(&cfg, read, INT64_MIN, &window, &status));
    EXPECT_EQ(CQ_WINDOW_COMPLETE, status);
    EXPECT_EQ(read, window.start);
    EXPECT_EQ(read, window.end);
  }
}

TEST_F(CqTimeTest, WaitsForNegativeLimitOrClockRollbackAndRejectsUnderflow) {
  auto cfg = config(1, 1, 's');
  cfg.delayTicks = 5;
  int64_t         read = 120;
  SCqWindow       window{};
  ECqWindowStatus status = CQ_WINDOW_READY;
  for (int64_t now : {3, 80, 125}) {
    ASSERT_EQ(TSDB_CODE_SUCCESS, cqComputeNextWindow(&cfg, read, now, &window, &status));
    EXPECT_EQ(CQ_WINDOW_WAIT, status);
    EXPECT_EQ(read, window.start);
    EXPECT_EQ(read, window.end);
  }
  EXPECT_EQ(TSDB_CODE_TMQ_CQ_TIME_OVERFLOW, cqComputeNextWindow(&cfg, read, INT64_MIN, &window, &status));
  EXPECT_EQ(CQ_WINDOW_WAIT, status);
  EXPECT_EQ(read, window.start);
  EXPECT_EQ(read, window.end);
  expectWindow(cfg, read, 500, 495);
}

#ifndef TD_ASTRA
TEST_F(CqTimezoneTest, RepeatsFromTheActualMonthEndAndTruncatesAtConfiguredEnd) {
  auto cfg = config(1706659200000LL, 1, 'n');
  cfg.hasEnd = true;
  cfg.end = 1711929600000LL;
  expectWindow(cfg, 1706659200000LL, INT64_MAX, 1709164800000LL);
  expectWindow(cfg, 1709164800000LL, INT64_MAX, 1711670400000LL);
  expectWindow(cfg, 1711670400000LL, INT64_MAX, 1711929600000LL);
  cfg = config(1706659200000LL, 1, 'Q');
  expectWindow(cfg, 1706659200000LL, INT64_MAX, 1714435200000LL);
}

TEST_F(CqTimezoneTest, RepeatsYearsFromTheClampedLeapDay) {
  auto cfg = config(1709164800000LL, 1, 'y');
  expectWindow(cfg, 1709164800000LL, INT64_MAX, 1740700800000LL);
  expectWindow(cfg, 1740700800000LL, INT64_MAX, 1772236800000LL);
}

TEST_F(CqTimezoneTest, UsesCreationTimezoneAcrossCalendarSteps) {
  auto cfg = config(1709269200000LL, 1, 'n');
  cfg.timezone = newYork;
  expectWindow(cfg, 1709269200000LL, INT64_MAX, 1711944000000LL);
  expectWindow(cfg, 1711944000000LL, INT64_MAX, 1714536000000LL);
  cfg = config(1710046800000LL, 1, 'd');
  cfg.timezone = newYork;
  expectWindow(cfg, 1710046800000LL, INT64_MAX, 1710129600000LL);
  cfg.intervalUnit = 'w';
  expectWindow(cfg, 1710046800000LL, INT64_MAX, 1710648000000LL);
}

TEST_F(CqTimezoneTest, RejectsUnrepresentableCalendarCandidates) {
  auto cfg = config(1, 1, 'n');
  SCqWindow       window{41, 42};
  ECqWindowStatus status = CQ_WINDOW_READY;
  EXPECT_EQ(TSDB_CODE_TMQ_CQ_TIME_OVERFLOW, cqComputeNextWindow(&cfg, INT64_MAX - 5, INT64_MAX, &window, &status));
  cfg.intervalUnit = 'd';
  cfg.intervalValue = INT64_C(2147483647);
  EXPECT_EQ(TSDB_CODE_TMQ_CQ_TIME_OVERFLOW, cqComputeNextWindow(&cfg, 1, INT64_MAX, &window, &status));
  cfg.intervalUnit = 'w';
  EXPECT_EQ(TSDB_CODE_TMQ_CQ_TIME_OVERFLOW, cqComputeNextWindow(&cfg, 1, INT64_MAX, &window, &status));
  cfg.intervalUnit = 'q';
  cfg.intervalValue = INT64_MAX;
  EXPECT_EQ(TSDB_CODE_TMQ_CQ_TIME_OVERFLOW, cqValidateTimeConfig(&cfg));
  EXPECT_EQ(41, window.start);
  EXPECT_EQ(42, window.end);
  EXPECT_EQ(CQ_WINDOW_READY, status);
}
#endif

}
