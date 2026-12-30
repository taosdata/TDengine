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
 * Timestamp rewriting used by --start-time/--repeat (DS 6.23).
 *
 * The property under test is narrow on purpose: shift exactly the timestamp that
 * identifies a written row, and leave every other byte alone. A rewriter that also
 * moved tag literals or non-timestamp string columns would silently change the data
 * a replay is supposed to reproduce.
 */

#include <gtest/gtest.h>

#include <cstring>
#include <string>
#include <vector>

#include "replayInt.h"
#include "taos.h"

namespace {

constexpr int64_t kOneDayUs = 86400LL * 1000000LL;

std::string shiftSql(const char *sql, int64_t shiftUs) {
  int32_t len = 0;
  char   *out = replayShiftSqlTimestamps(sql, (int32_t)strlen(sql), shiftUs, &len);
  if (out == NULL) return std::string();
  std::string result(out, (size_t)len);
  taosMemoryFree(out);
  return result;
}

std::string shiftSml(const char *payload, int32_t precision, int64_t shiftUs) {
  int32_t len = 0;
  char   *out = replayShiftSmlTimestamps(payload, (int32_t)strlen(payload), precision, shiftUs, &len);
  if (out == NULL) return std::string();
  std::string result(out, (size_t)len);
  taosMemoryFree(out);
  return result;
}

}  // namespace
namespace {

/* Range of the rewritten write timestamps, as --start-time computes it. */
struct TimeRange {
  int64_t minUs = INT64_MAX;
  int64_t maxUs = INT64_MIN;
};

TimeRange probeSql(const char *sql) {
  TimeRange r;
  replayProbeSqlTimestamps(sql, (int32_t)strlen(sql), &r.minUs, &r.maxUs);
  return r;
}

TimeRange probeSml(const char *payload, int32_t precision) {
  TimeRange r;
  replayProbeSmlTimestamps(payload, (int32_t)strlen(payload), precision, &r.minUs, &r.maxUs);
  return r;
}

}  // namespace

/* --------------------------------------------------------------- start time */

TEST(ReplayStartTime, NowStaysSymbolic) {
  int64_t us = -1;
  bool    isNow = false;
  EXPECT_TRUE(replayParseStartTime("now", &us, &isNow));
  EXPECT_TRUE(isNow);
  EXPECT_TRUE(replayParseStartTime("NOW", &us, &isNow));
  EXPECT_TRUE(isNow);
  EXPECT_TRUE(replayParseStartTime(" NoW ", &us, &isNow));
  EXPECT_TRUE(isNow);
}

TEST(ReplayStartTime, IsoWithOffsetIsAnInstant) {
  int64_t us = 0;
  bool    isNow = true;
  ASSERT_TRUE(replayParseStartTime("2026-12-16T00:00:00+08:00", &us, &isNow));
  EXPECT_FALSE(isNow);
  /* 2026-12-16 00:00:00+08:00 == 2026-12-15 16:00:00Z */
  EXPECT_EQ(us, INT64_C(1797350400000000));
}

TEST(ReplayStartTime, IsoWithZuluAndFraction) {
  int64_t us = 0;
  bool    isNow = true;
  ASSERT_TRUE(replayParseStartTime("2026-12-15 16:00:00.250Z", &us, &isNow));
  EXPECT_EQ(us, INT64_C(1797350400250000));
}

TEST(ReplayStartTime, EpochUnits) {
  int64_t us = 0;
  bool    isNow = false;
  ASSERT_TRUE(replayParseStartTime("1797350400", &us, &isNow));
  EXPECT_EQ(us, INT64_C(1797350400000000));
  ASSERT_TRUE(replayParseStartTime("1797350400250", &us, &isNow));
  EXPECT_EQ(us, INT64_C(1797350400250000));
  ASSERT_TRUE(replayParseStartTime("1797350400250000", &us, &isNow));
  EXPECT_EQ(us, INT64_C(1797350400250000));
  ASSERT_TRUE(replayParseStartTime("1797350400250000000", &us, &isNow));
  EXPECT_EQ(us, INT64_C(1797350400250000));
}

TEST(ReplayStartTime, LocalWallClockRoundTrips) {
  /* Zone-less means local, whatever the machine is set to: parse and format must agree
   * without the test knowing the offset. */
  int64_t us = 0;
  bool    isNow = false;
  ASSERT_TRUE(replayParseStartTime("2026-12-16 00:00:00.123", &us, &isNow));
  char out[40];
  ASSERT_TRUE(replayFormatLocalTime(us, out, sizeof(out)));
  EXPECT_STREQ(out, "2026-12-16 00:00:00.123");
}

TEST(ReplayStartTime, AcceptsOffsetWithoutColonAndBareDate) {
  int64_t us = 0;
  bool    isNow = false;
  ASSERT_TRUE(replayParseStartTime("2026-12-16T00:00:00+0800", &us, &isNow));
  EXPECT_EQ(us, INT64_C(1797350400000000));
  /* A bare date is local midnight; assert the shape rather than the offset so the test
   * holds in any timezone. */
  ASSERT_TRUE(replayParseStartTime("2026-12-16", &us, &isNow));
  char out[40];
  ASSERT_TRUE(replayFormatLocalTime(us, out, sizeof(out)));
  EXPECT_STREQ(out, "2026-12-16 00:00:00.000");
}

TEST(ReplayStartTime, RejectsGarbage) {
  int64_t us = 0;
  bool    isNow = false;
  EXPECT_FALSE(replayParseStartTime("", &us, &isNow));
  EXPECT_FALSE(replayParseStartTime("nowish", &us, &isNow));
  EXPECT_FALSE(replayParseStartTime("2026-13-01", &us, &isNow));
  EXPECT_FALSE(replayParseStartTime("17973504", &us, &isNow));
  EXPECT_FALSE(replayParseStartTime("2026-12-16T00:00:00+8", &us, &isNow));
}

/* --------------------------------------------------------------- STMT binds */

namespace {

/* One TIMESTAMP column followed by one INT column: the shape a typical parametrized
 * insert records, so a shift that touched the wrong column would show up here. */
std::vector<uint8_t> encodeBindWithTs(const std::vector<int64_t> &ts, const std::vector<int32_t> &ints,
                                      const std::vector<uint8_t> *isNull = nullptr) {
  std::vector<uint8_t> tsBytes(ts.size() * sizeof(int64_t));
  if (!tsBytes.empty()) memcpy(tsBytes.data(), ts.data(), tsBytes.size());
  std::vector<uint8_t> intBytes(ints.size() * sizeof(int32_t));
  if (!intBytes.empty()) memcpy(intBytes.data(), ints.data(), intBytes.size());

  SWlrBindEncodeCol cols[2] = {};
  cols[0].type = TSDB_DATA_TYPE_TIMESTAMP;
  cols[0].elemCount = (int32_t)ts.size();
  cols[0].values = tsBytes.data();
  cols[0].valueBytes = (uint32_t)tsBytes.size();
  cols[0].isNull = isNull != nullptr ? isNull->data() : nullptr;
  cols[1].type = TSDB_DATA_TYPE_INT;
  cols[1].elemCount = (int32_t)ints.size();
  cols[1].values = intBytes.data();
  cols[1].valueBytes = (uint32_t)intBytes.size();
  cols[1].isNull = isNull != nullptr ? isNull->data() : nullptr;

  uint32_t need = wlrBindEncodedSize(cols, 2);
  EXPECT_NE(need, UINT32_MAX);
  std::vector<uint8_t> out(need);
  EXPECT_GE(wlrEncodeBind(out.data(), out.size(), cols, 2), 0);
  return out;
}

std::vector<int64_t> decodeTsColumn(const uint8_t *blob, uint32_t len) {
  SWlrBindCol cols[8];
  int32_t     count = 0;
  if (wlrDecodeBind(blob, len, cols, 8, &count) != WLR_DECODE_OK || count < 1) return {};
  std::vector<int64_t> out((size_t)cols[0].elemCount);
  if (!out.empty()) memcpy(out.data(), cols[0].values, out.size() * sizeof(int64_t));
  return out;
}

std::vector<int32_t> decodeIntColumn(const uint8_t *blob, uint32_t len) {
  SWlrBindCol cols[8];
  int32_t     count = 0;
  if (wlrDecodeBind(blob, len, cols, 8, &count) != WLR_DECODE_OK || count < 2) return {};
  std::vector<int32_t> out((size_t)cols[1].elemCount);
  if (!out.empty()) memcpy(out.data(), cols[1].values, out.size() * sizeof(int32_t));
  return out;
}

}  // namespace

TEST(ReplayBindShift, ShiftsTheTimestampColumnOnly) {
  const std::vector<int64_t> ts = {INT64_C(1796458520411), INT64_C(1796458520707)};
  const std::vector<int32_t> ints = {7, 8};
  std::vector<uint8_t> blob = encodeBindWithTs(ts, ints);

  uint32_t outLen = 0;
  uint8_t *shifted = replayShiftBindTimestamps(blob.data(), (uint32_t)blob.size(), 86400LL * 1000000LL, &outLen);
  ASSERT_NE(shifted, nullptr);
  EXPECT_GT(outLen, 0u);

  std::vector<int64_t> gotTs = decodeTsColumn(shifted, outLen);
  std::vector<int32_t> gotInts = decodeIntColumn(shifted, outLen);
  ASSERT_EQ(gotTs.size(), ts.size());
  EXPECT_EQ(gotTs[0], ts[0] + 86400LL * 1000);
  EXPECT_EQ(gotTs[1], ts[1] + 86400LL * 1000);
  EXPECT_EQ(gotInts, ints);
  taosMemoryFree(shifted);
}

TEST(ReplayBindShift, InfersTheUnitFromMagnitude) {
  const int64_t shiftUs = 3600LL * 1000000LL; /* one hour */
  /* 10 digits: seconds. */
  {
    std::vector<uint8_t> blob = encodeBindWithTs({INT64_C(1796458520)}, {1});
    uint32_t outLen = 0;
    uint8_t *shifted = replayShiftBindTimestamps(blob.data(), (uint32_t)blob.size(), shiftUs, &outLen);
    ASSERT_NE(shifted, nullptr);
    EXPECT_EQ(decodeTsColumn(shifted, outLen)[0], INT64_C(1796458520) + 3600);
    taosMemoryFree(shifted);
  }
  /* 19 digits: nanoseconds. */
  {
    std::vector<uint8_t> blob = encodeBindWithTs({INT64_C(1796458520411000000)}, {1});
    uint32_t outLen = 0;
    uint8_t *shifted = replayShiftBindTimestamps(blob.data(), (uint32_t)blob.size(), shiftUs, &outLen);
    ASSERT_NE(shifted, nullptr);
    EXPECT_EQ(decodeTsColumn(shifted, outLen)[0], INT64_C(1796458520411000000) + INT64_C(3600) * 1000000000);
    taosMemoryFree(shifted);
  }
}

TEST(ReplayBindShift, SkipsNullElements) {
  const std::vector<int64_t> ts = {INT64_C(1796458520411), INT64_C(1796458520707)};
  std::vector<uint8_t>       isNull = {0, 1};
  std::vector<uint8_t>       blob = encodeBindWithTs(ts, {1, 2}, &isNull);

  uint32_t outLen = 0;
  uint8_t *shifted = replayShiftBindTimestamps(blob.data(), (uint32_t)blob.size(), 1000000LL, &outLen);
  ASSERT_NE(shifted, nullptr);
  std::vector<int64_t> got = decodeTsColumn(shifted, outLen);
  EXPECT_EQ(got[0], ts[0] + 1000);
  EXPECT_EQ(got[1], ts[1]); /* flagged NULL: left exactly as recorded */
  taosMemoryFree(shifted);
}

TEST(ReplayBindShift, ReturnsNullWhenNothingToShift) {
  /* No TIMESTAMP column. */
  std::vector<uint8_t> blob = encodeBindWithTs({}, {1, 2});
  uint32_t             outLen = 0;
  EXPECT_EQ(replayShiftBindTimestamps(blob.data(), (uint32_t)blob.size(), 1000000LL, &outLen), nullptr);
  /* A zero shift never rewrites the payload. */
  std::vector<uint8_t> withTs = encodeBindWithTs({INT64_C(1796458520411)}, {1});
  EXPECT_EQ(replayShiftBindTimestamps(withTs.data(), (uint32_t)withTs.size(), 0, &outLen), nullptr);
  /* Values that are not an epoch shape are left alone rather than scaled by a guess. */
  std::vector<uint8_t> odd = encodeBindWithTs({INT64_C(12345)}, {1});
  EXPECT_EQ(replayShiftBindTimestamps(odd.data(), (uint32_t)odd.size(), 1000000LL, &outLen), nullptr);
}

/* ------------------------------------------------------------ repeat/rounds */

TEST(ReplayRepeat, ResolvesDefaultAndRejectsImpossible) {
  int32_t out = 0;
  /* No origin: one round, whether --repeat was omitted or given as 1. */
  ASSERT_TRUE(replayResolveRepeat(false, 0, &out));
  EXPECT_EQ(out, 1);
  ASSERT_TRUE(replayResolveRepeat(false, 1, &out));
  EXPECT_EQ(out, 1);
  /* More than one round without an origin would rewrite the recorded keys. */
  EXPECT_FALSE(replayResolveRepeat(false, 2, &out));
  /* An origin makes 24 the default and keeps an explicit count. */
  ASSERT_TRUE(replayResolveRepeat(true, 0, &out));
  EXPECT_EQ(out, REPLAY_REPEAT_DEFAULT);
  ASSERT_TRUE(replayResolveRepeat(true, 3, &out));
  EXPECT_EQ(out, 3);
}

TEST(ReplayRounds, CycleIsSpanPlusOneMillisecond) {
  EXPECT_EQ(replayRoundCycleUs(0), REPLAY_ROUND_GAP_US);
  EXPECT_EQ(replayRoundCycleUs(4459805000LL), 4459805000LL + REPLAY_ROUND_GAP_US);
}

TEST(ReplayRounds, ShiftAnchorsWallOriginAndAdvances) {
  const int64_t start = INT64_C(1797350400000000);        /* 2026-12-16 00:00:00+08:00 */
  const int64_t wallOrigin = INT64_C(1797216748977000);   /* recorded wall clock at origin */
  const int64_t timelineSpan = INT64_C(8973899000);       /* recorded event span: 2h29m34s */
  const int64_t shift0 = replayRoundShiftUs(start, wallOrigin, timelineSpan, 0);
  /* The recorded timeline origin maps exactly onto the requested instant. */
  EXPECT_EQ(wallOrigin + shift0, start);
  /* A real-time sample and a 93-day-old backfilled sample written at the same moment
   * keep the offsets they had relative to that write instant. */
  const int64_t realtimeTs = wallOrigin + INT64_C(30000000); /* +30 s */
  const int64_t backfillTs = wallOrigin - INT64_C(93) * kOneDayUs;
  EXPECT_EQ(realtimeTs + shift0, start + INT64_C(30000000));
  EXPECT_EQ(backfillTs + shift0, start - INT64_C(93) * kOneDayUs);
  /* Round r starts one full cycle after round r-1 starts. */
  const int64_t cycle = replayRoundCycleUs(timelineSpan);
  EXPECT_EQ(wallOrigin + replayRoundShiftUs(start, wallOrigin, timelineSpan, 1) - start, cycle);
  EXPECT_EQ(wallOrigin + replayRoundShiftUs(start, wallOrigin, timelineSpan, 2) - start, 2 * cycle);
  /* Two rounds therefore cover [start, start+timelineSpan] and
   * [start+cycle, start+cycle+timelineSpan] with no shared boundary instant. */
  EXPECT_GT(start + cycle, start + timelineSpan);
}

TEST(ReplayRounds, BackfillSpanCanOverlapAcrossRounds) {
  const int64_t start = INT64_C(1797350400000000);
  const int64_t wallOrigin = INT64_C(1797216748977000);
  const int64_t timelineSpan = INT64_C(8973899000);
  const int64_t cycle = replayRoundCycleUs(timelineSpan);
  /* The timeline step only separates real-time data. A recording whose backfilled
   * timestamps are spaced by exactly one round step can reuse a round-1 timestamp
   * in round 2; keep the limitation documented in the user guide. */
  const int64_t firstTs = wallOrigin - INT64_C(93) * kOneDayUs;
  const int64_t secondTs = firstTs + cycle;
  EXPECT_EQ(secondTs + replayRoundShiftUs(start, wallOrigin, timelineSpan, 0),
            firstTs + replayRoundShiftUs(start, wallOrigin, timelineSpan, 1));
}

/* ---------------------------------------------------------- timestamp align */

TEST(ReplayAlign, ParsesIntervalUnits) {
  int64_t us = 0;
  ASSERT_TRUE(replayParseAlignInterval("60s", &us));
  EXPECT_EQ(us, INT64_C(60000000));
  ASSERT_TRUE(replayParseAlignInterval("1m", &us));
  EXPECT_EQ(us, INT64_C(60000000));
  ASSERT_TRUE(replayParseAlignInterval("1h", &us));
  EXPECT_EQ(us, INT64_C(3600000000));
  ASSERT_TRUE(replayParseAlignInterval("250ms", &us));
  EXPECT_EQ(us, INT64_C(250000));
  ASSERT_TRUE(replayParseAlignInterval("100us", &us));
  EXPECT_EQ(us, INT64_C(100));
  ASSERT_TRUE(replayParseAlignInterval("60", &us));
  EXPECT_EQ(us, INT64_C(60000000));
  ASSERT_TRUE(replayParseAlignInterval(" 60 s ", &us));
  EXPECT_EQ(us, INT64_C(60000000));

  EXPECT_FALSE(replayParseAlignInterval("", &us));
  EXPECT_FALSE(replayParseAlignInterval("0s", &us));
  EXPECT_FALSE(replayParseAlignInterval("-60s", &us));
  EXPECT_FALSE(replayParseAlignInterval("60x", &us));
  EXPECT_FALSE(replayParseAlignInterval("1.5m", &us));
}

TEST(ReplayAlign, KeepsMinuteAlignedDataOnMinuteGrid) {
  const int64_t interval = INT64_C(60000000);
  const int64_t dataTs = (INT64_C(1797587353625258) / interval) * interval;
  /* An arbitrary --start-time like "now" leaves an arbitrary shift remainder. */
  const int64_t rawShift = INT64_C(3706201235258);
  const int64_t aligned = replayAlignShiftUs(rawShift, interval);
  EXPECT_EQ(aligned % interval, 0);
  EXPECT_EQ((dataTs + aligned) % interval, 0);
  EXPECT_EQ(replayAlignShiftUs(rawShift, 0), rawShift);

  const int64_t negative = replayAlignShiftUs(-rawShift, interval);
  EXPECT_EQ(negative % interval, 0);
  EXPECT_EQ((dataTs + negative) % interval, 0);

  /* --start-time now rounds forward so the round loop can wait for the aligned
   * instant without moving the mapped data earlier than requested. */
  const int64_t up = replayAlignShiftUpUs(rawShift, interval);
  EXPECT_EQ(up % interval, 0);
  EXPECT_GE(up, rawShift);
  EXPECT_LT(up - rawShift, interval);
  EXPECT_EQ(replayAlignShiftUpUs(interval * 3, interval), interval * 3);
  EXPECT_EQ(replayAlignShiftUpUs(rawShift, 0), rawShift);

  /* The round loop waits until this aligned start before round 1. */
  const int64_t anchor = INT64_C(1797216748977077);
  const int64_t rawStart = anchor + rawShift;
  const int64_t alignedStart = anchor + replayAlignShiftUpUs(rawStart - anchor, interval);
  EXPECT_EQ((alignedStart - anchor) % interval, 0);
  EXPECT_GT(alignedStart, rawStart);
  EXPECT_LT(alignedStart - rawStart, interval);
  EXPECT_EQ(replayWallClockWaitUs(alignedStart, replayRoundCycleUs(INT64_C(8973899000)), 0, rawStart),
            alignedStart - rawStart);
}

TEST(ReplayAlign, RoundsCycleUpAndAlignsEveryRound) {
  const int64_t interval = INT64_C(60000000);
  const int64_t timelineSpan = INT64_C(8973899000);
  const int64_t rawCycle = replayRoundCycleUs(timelineSpan);
  const int64_t alignedCycle = replayAlignCycleUs(rawCycle, interval);
  EXPECT_GE(alignedCycle, rawCycle);
  EXPECT_EQ(alignedCycle % interval, 0);
  EXPECT_EQ(alignedCycle, INT64_C(9000000000));
  EXPECT_EQ(replayAlignCycleUs(rawCycle, 0), rawCycle);

  const int64_t base = replayAlignShiftUs(INT64_C(1234567), interval);
  for (int32_t round = 0; round < 4; ++round) {
    EXPECT_EQ((base + (int64_t)round * alignedCycle) % interval, 0);
  }
}

TEST(ReplayAlign, MixedPrecisionLiteralsDoNotCollide) {
  /* A 1.5s alignment shift must not truncate the second literal to the same value as
   * the first one: the un-fractioned literal must grow fractional digits. */
  const char *sql =
      "insert into t values ('2026-12-16T12:00:00.500+08:00',1) "
      "('2026-12-16T12:00:01+08:00',2)";
  std::string shifted = shiftSql(sql, INT64_C(1500000));
  EXPECT_NE(shifted.find("12:00:02.000+08:00"), std::string::npos) << shifted;
  EXPECT_NE(shifted.find("12:00:02.500+08:00"), std::string::npos) << shifted;

  const char *withOneDigit = "insert into t values ('2026-12-16T12:00:00.5+08:00',1)";
  std::string widened = shiftSql(withOneDigit, INT64_C(1000001));
  EXPECT_NE(widened.find("12:00:01.500001+08:00"), std::string::npos) << widened;
}

TEST(ReplayAlign, RejectsUnrepresentableAlignedRange) {
  int64_t out = 0;
  EXPECT_FALSE(replayCheckedAddI64(INT64_MAX, 1, &out));
  EXPECT_FALSE(replayCheckedAddI64(INT64_MIN, -1, &out));
  EXPECT_FALSE(replayCheckedSubI64(INT64_MIN, 1, &out));
  EXPECT_FALSE(replayCheckedSubI64(INT64_MAX, -1, &out));
  EXPECT_FALSE(replayCheckedMulI64(INT64_MAX, 2, &out));
  EXPECT_FALSE(replayCheckedMulI64(INT64_MIN, -1, &out));
  EXPECT_FALSE(replayCheckedMulI64(INT64_C(-4611686018427387905), 2, &out));
  EXPECT_TRUE(replayCheckedMulI64(100000, 1000, &out));
  EXPECT_EQ(out, INT64_C(100000000));

  const int64_t anchor = INT64_C(1797216748977077);
  const int64_t rawStart = anchor + INT64_C(123456789);
  int64_t alignedStart = 0;
  int64_t alignedShift = 0;
  bool    wait = false;
  ASSERT_TRUE(replayPlanAlignedStart(rawStart, anchor, INT64_C(60000000), true, &alignedStart,
                                     &alignedShift, &wait));
  EXPECT_TRUE(wait);
  EXPECT_GT(alignedStart, rawStart);
  EXPECT_EQ((alignedStart - anchor) % INT64_C(60000000), 0);
  EXPECT_EQ(replayWallClockWaitUs(alignedStart, replayRoundCycleUs(INT64_C(8973899000)), 0, rawStart),
            alignedStart - rawStart);
  EXPECT_FALSE(replayPlanAlignedStart(rawStart, anchor, INT64_MAX, true, &alignedStart, &alignedShift,
                                      &wait));
}

/* ------------------------------------------------------- session-wide probe */

TEST(ReplayProbe, EventWalkCoversSqlAndBothSmlShapes) {
  /* The three shapes a recording can carry: an INSERT statement, a raw (newline text)
   * schemaless payload, and the length-prefixed line form. */
  const char *rawLine1 = "m,host=a v=1 1796458520411";
  const char *rawLine2 = "m,host=b v=2 1796458520707";
  std::string rawText = std::string(rawLine1) + "\n" + rawLine2 + "\n";

  const char *lineForm[1] = {"m,host=c v=3 1796500000000"};
  uint32_t    encodedLen = wlrSmlLinesEncodedSize(lineForm, 1);
  ASSERT_GT(encodedLen, 0u);
  std::vector<uint8_t> encoded(encodedLen);
  ASSERT_GE(wlrEncodeSmlLines(encoded.data(), encoded.size(), lineForm, 1), 0);

  SReplayEvent events[3];
  memset(events, 0, sizeof(events));
  const char *sql = "insert into t values (1796400000000, 1)";
  events[0].apiType = WLR_API_QUERY;
  events[0].sql = sql;
  events[0].sqlLen = (uint32_t)strlen(sql);
  events[1].apiType = WLR_API_SML_INSERT_RAW;
  events[1].smlPayload = (const uint8_t *)rawText.data();
  events[1].smlPayloadLen = (uint32_t)rawText.size();
  events[1].smlPrecision = TSDB_SML_TIMESTAMP_MILLI_SECONDS;
  events[2].apiType = WLR_API_SML_INSERT;
  events[2].smlPayload = encoded.data();
  events[2].smlPayloadLen = encodedLen;
  events[2].smlPrecision = TSDB_SML_TIMESTAMP_MILLI_SECONDS;

  SReplaySession session;
  memset(&session, 0, sizeof(session));
  session.events = events;
  session.eventCount = 3;

  int64_t minUs = INT64_MAX;
  int64_t maxUs = INT64_MIN;
  replayProbeWriteTimestamps(&session, &minUs, &maxUs);
  EXPECT_EQ(minUs, INT64_C(1796400000000000));
  EXPECT_EQ(maxUs, INT64_C(1796500000000000));
}

TEST(ReplayProbe, EmptySessionReportsNothing) {
  SReplaySession session;
  memset(&session, 0, sizeof(session));
  int64_t minUs = INT64_MAX;
  int64_t maxUs = INT64_MIN;
  replayProbeWriteTimestamps(&session, &minUs, &maxUs);
  /* INT64_MAX is how the caller detects "no rewritable write timestamp" and falls back
   * to the recorded times. */
  EXPECT_EQ(minUs, INT64_MAX);
  EXPECT_EQ(maxUs, INT64_MIN);
}

/* -------------------------------------------------------------------- probe */

TEST(ReplayProbe, SqlSpansEveryValueRow) {
  const char *sql =
      "insert into t values ('2026-12-05T16:00:00+08:00',1) ('2026-12-05T16:10:00+08:00',2) "
      "t2 values (1796500000000,3)";
  TimeRange r = probeSql(sql);
  /* 2026-12-05 16:00:00+08:00 = 1796457600000000us; 16:10 adds 10 min; the epoch row is
   * 1796500000000000us, which is the maximum. */
  EXPECT_EQ(r.minUs, INT64_C(1796457600000000));
  EXPECT_EQ(r.maxUs, INT64_C(1796500000000000));
}

TEST(ReplayProbe, IgnoresNonWritesAndNonTimestamps) {
  TimeRange r = probeSql("select * from t where ts > '2026-12-05 16:00:00'");
  EXPECT_EQ(r.minUs, INT64_MAX);
  /* The first field of a value row is the timestamp by contract, and a non-date first
   * field stays untouched -- so it must not contribute to the measured range. */
  r = probeSql("insert into t values ('abc', 1796458520411)");
  EXPECT_EQ(r.minUs, INT64_MAX);
}

TEST(ReplayProbe, IgnoresTagsInTheUsingForm) {
  /* The shape taosX/taosAdapter actually write: a child table created on the fly, where
   * the tag happens to look like a timestamp too. Only the value row is data. */
  const char *sql =
      "insert into c1 using st tags('2026-12-01 00:00:00') values ('2026-12-05 16:00:00', 1)";
  TimeRange r = probeSql(sql);
  char      out[40];
  ASSERT_TRUE(replayFormatLocalTime(r.minUs, out, sizeof(out)));
  EXPECT_STREQ(out, "2026-12-05 16:00:00.000");
  EXPECT_EQ(r.minUs, r.maxUs);
}

TEST(ReplayProbe, SmlTrailingTokenPerLine) {
  const char *payload = "m,host=a v=1 1796458520411\nm,host=b v=2 1796458520707\n";
  TimeRange   r = probeSml(payload, TSDB_SML_TIMESTAMP_MILLI_SECONDS);
  EXPECT_EQ(r.minUs, INT64_C(1796458520411000));
  EXPECT_EQ(r.maxUs, INT64_C(1796458520707000));
}

/*
 * The rewrite and the probe must agree: whatever interval the probe reports is exactly
 * the interval the rewritten payload covers, shifted. If one side ever learns a shape
 * the other does not, this fails instead of silently anchoring --start-time elsewhere.
 */
TEST(ReplayProbe, MatchesRewrittenPayload) {
  /* A whole number of milliseconds: an epoch payload can only express a shift the size
   * of its own unit, so the invariant is stated where it is exact. */
  const int64_t shift = INT64_C(1234567000);
  const char   *sql = "insert into t values (1796458520411,1) (1796458520707,2)";
  TimeRange     before = probeSql(sql);
  std::string   shifted = shiftSql(sql, shift);
  ASSERT_FALSE(shifted.empty());
  TimeRange after = probeSql(shifted.c_str());
  EXPECT_EQ(after.minUs - shift, before.minUs);
  EXPECT_EQ(after.maxUs - shift, before.maxUs);

  const char *payload = "m,host=a v=1 1796458520411\nm,host=b v=2 1796458520707\n";
  before = probeSml(payload, TSDB_SML_TIMESTAMP_MILLI_SECONDS);
  shifted = shiftSml(payload, TSDB_SML_TIMESTAMP_MILLI_SECONDS, shift);
  ASSERT_FALSE(shifted.empty());
  after = probeSml(shifted.c_str(), TSDB_SML_TIMESTAMP_MILLI_SECONDS);
  EXPECT_EQ(after.minUs - shift, before.minUs);
  EXPECT_EQ(after.maxUs - shift, before.maxUs);
}

TEST(ReplayShift, EpochMillisecondsShiftPerRow) {
  const char *sql = "insert into t (ts,v) values (1796458520411,1) (1796458520707,2)";
  EXPECT_EQ(shiftSql(sql, kOneDayUs),
            "insert into t (ts,v) values (1796544920411,1) (1796544920707,2)");
}

TEST(ReplayShift, IsoOffsetLiteralKeepsItsShape) {
  const char *sql = "insert into `t` values('2026-12-05T16:18:15+08:00', 0, 0)";
  EXPECT_EQ(shiftSql(sql, kOneDayUs), "insert into `t` values('2026-12-06T16:18:15+08:00', 0, 0)");
}

TEST(ReplayShift, FractionalSecondsKeepTheirWidth) {
  const char *sql = "insert into t values('2026-12-05 16:18:15.123', 1)";
  EXPECT_EQ(shiftSql(sql, kOneDayUs), "insert into t values('2026-12-06 16:18:15.123', 1)");
}

TEST(ReplayShift, NowExpressionIsLeftAlone) {
  const char *sql = "insert into t using st tags('x') values ( now,  0.000000, 0.055987, 0)";
  EXPECT_TRUE(shiftSql(sql, kOneDayUs).empty());
}

TEST(ReplayShift, SelectIsNotRewritten) {
  const char *sql = "select count(*) from t where ts > '2026-12-05 00:00:00'";
  EXPECT_TRUE(shiftSql(sql, kOneDayUs).empty());
}

TEST(ReplayShift, TagLiteralIsNotATimestamp) {
  const char *sql =
      "insert into c using st tags('2026-12-05 00:00:00') values('2026-12-05 00:00:01', 1)";
  EXPECT_EQ(shiftSql(sql, kOneDayUs),
            "insert into c using st tags('2026-12-05 00:00:00') values('2026-12-06 00:00:01', 1)");
}

TEST(ReplayShift, OnlyTheFirstFieldOfARowIsShifted) {
  const char *sql = "insert into t values('2026-12-05 00:00:01','2026-12-05 00:00:02')";
  EXPECT_EQ(shiftSql(sql, kOneDayUs),
            "insert into t values('2026-12-06 00:00:01','2026-12-05 00:00:02')");
}

TEST(ReplayShift, ZeroShiftIsANoop) {
  EXPECT_TRUE(shiftSql("insert into t values(1796458520411,1)", 0).empty());
}

TEST(ReplayShift, SmlLinesShiftByRecordedPrecision) {
  const char *payload = "m,t=v f=1 1796458520411\nm,t=v f=2 1796458520707";
  EXPECT_EQ(shiftSml(payload, TSDB_SML_TIMESTAMP_MILLI_SECONDS, kOneDayUs),
            "m,t=v f=1 1796544920411\nm,t=v f=2 1796544920707");
}

TEST(ReplayShift, SmlUnknownPrecisionIsRefused) {
  const char *payload = "m,t=v f=1 1796458520411";
  EXPECT_TRUE(shiftSml(payload, TSDB_SML_TIMESTAMP_NOT_CONFIGURED, kOneDayUs).empty());
}

TEST(ReplayRounds, WallClockWaitOnlyAppliesWhenARoundWouldRunAhead) {
  const int64_t startUs = 1800000000000000LL;
  const int64_t cycleUs = 60000000LL; /* one minute per round */

  /* Round 0 never waits: it is the anchor itself. */
  EXPECT_EQ(replayWallClockWaitUs(startUs, cycleUs, 0, startUs), 0);
  /* Round 2 is due at start+2min; if the wall clock is still at start+30s the
   * loop has to wait the remaining 90 s. */
  EXPECT_EQ(replayWallClockWaitUs(startUs, cycleUs, 2, startUs + 30000000LL), 90000000LL);
  /* Once the clock has caught up (or passed) the round starts immediately. */
  EXPECT_EQ(replayWallClockWaitUs(startUs, cycleUs, 2, startUs + 120000000LL), 0);
  EXPECT_EQ(replayWallClockWaitUs(startUs, cycleUs, 2, startUs + 900000000LL), 0);
}
