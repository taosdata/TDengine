/*
 * Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 *
 * This program is free software: you can use, redistribute, and/or modify
 * it under the terms of the GNU Affero General Public License, version 3
 * or later ("AGPL-3.0-or-later"), as published by the Free Software Foundation.
 */

#include <gtest/gtest.h>

#include <string>
#include <vector>

#include "taoserror.h"
#include "tmsg.h"

namespace {

template <typename T, typename SerFn>
std::vector<char> SerializeRoundTrip(T *in, SerFn ser) {
  int32_t len = ser(nullptr, 0, in);
  EXPECT_GT(len, 0);
  std::vector<char> buf((size_t)(len > 0 ? len : 0));
  if (len > 0) {
    EXPECT_EQ(ser(buf.data(), len, in), len);
  }
  return buf;
}

std::string LongString(size_t n, char c) { return std::string(n, c); }

}  // namespace

TEST(LastCacheMsgTest, MessageTypesAreValidAndNamed) {
  const tmsg_t types[] = {
      TDMT_MND_REBUILD_LAST_CACHE,
      TDMT_MND_KILL_LAST_CACHE,
      TDMT_MND_LAST_CACHE_TIMER,
      TDMT_VND_REBUILD_LAST_CACHE,
      TDMT_VND_KILL_LAST_CACHE,
      TDMT_VND_QUERY_LAST_CACHE_PROGRESS,
  };
  for (tmsg_t type : types) {
    EXPECT_TRUE(tmsgIsValid(type)) << type;
    const char *info = TMSG_INFO(type);
    ASSERT_NE(info, nullptr);
    EXPECT_STRNE(info, "unKnown");
  }
}

TEST(LastCacheMsgTest, RebuildReqRoundTripAllSources) {
  for (int8_t source = 0; source <= 2; ++source) {
    SRebuildLastCacheReq req = {};
    tstrncpy(req.db, "1.bench_10w", sizeof(req.db));
    req.source = source;
    auto buf = SerializeRoundTrip(&req, tSerializeSRebuildLastCacheReq);
    SRebuildLastCacheReq got = {};
    ASSERT_EQ(tDeserializeSRebuildLastCacheReq(buf.data(), (int32_t)buf.size(), &got), TSDB_CODE_SUCCESS);
    EXPECT_EQ(std::string(got.db), std::string(req.db));
    EXPECT_EQ(got.source, source);
    tFreeSRebuildLastCacheReq(&got);
  }
}

TEST(LastCacheMsgTest, RebuildReqEmptyAndLongDbName) {
  SRebuildLastCacheReq empty = {};
  empty.source = LAST_CACHE_BUILD_SOURCE_RAW;
  auto buf = SerializeRoundTrip(&empty, tSerializeSRebuildLastCacheReq);
  SRebuildLastCacheReq got = {};
  ASSERT_EQ(tDeserializeSRebuildLastCacheReq(buf.data(), (int32_t)buf.size(), &got), TSDB_CODE_SUCCESS);
  EXPECT_EQ(got.db[0], '\0');
  EXPECT_EQ(got.source, LAST_CACHE_BUILD_SOURCE_RAW);
  tFreeSRebuildLastCacheReq(&got);

  SRebuildLastCacheReq longReq = {};
  std::string db = LongString(sizeof(longReq.db) - 1, 'd');
  tstrncpy(longReq.db, db.c_str(), sizeof(longReq.db));
  longReq.source = LAST_CACHE_BUILD_SOURCE_ROCKSDB;
  buf = SerializeRoundTrip(&longReq, tSerializeSRebuildLastCacheReq);
  got = {};
  ASSERT_EQ(tDeserializeSRebuildLastCacheReq(buf.data(), (int32_t)buf.size(), &got), TSDB_CODE_SUCCESS);
  EXPECT_EQ(std::string(got.db), db);
  EXPECT_EQ(got.source, LAST_CACHE_BUILD_SOURCE_ROCKSDB);
  tFreeSRebuildLastCacheReq(&got);
}

TEST(LastCacheMsgTest, KillReqRoundTripBoundaries) {
  const int32_t ids[] = {0, 1, 42, INT32_MAX, -1, INT32_MIN};
  for (int32_t id : ids) {
    SKillLastCacheReq req = {};
    req.jobId = id;
    auto buf = SerializeRoundTrip(&req, tSerializeSKillLastCacheReq);
    SKillLastCacheReq got = {};
    ASSERT_EQ(tDeserializeSKillLastCacheReq(buf.data(), (int32_t)buf.size(), &got), TSDB_CODE_SUCCESS);
    EXPECT_EQ(got.jobId, id);
    tFreeSKillLastCacheReq(&got);
  }
}

TEST(LastCacheMsgTest, VnodeBuildReqRoundTrip) {
  const int8_t sources[] = {LAST_CACHE_BUILD_SOURCE_AUTO, LAST_CACHE_BUILD_SOURCE_ROCKSDB,
                            LAST_CACHE_BUILD_SOURCE_RAW};
  for (int8_t source : sources) {
    SVLastCacheBuildReq req = {};
    req.jobId = 987654321;
    req.source = source;
    auto buf = SerializeRoundTrip(&req, tSerializeSVLastCacheBuildReq);
    SVLastCacheBuildReq got = {};
    ASSERT_EQ(tDeserializeSVLastCacheBuildReq(buf.data(), (int32_t)buf.size(), &got), TSDB_CODE_SUCCESS);
    EXPECT_EQ(got.jobId, req.jobId);
    EXPECT_EQ(got.source, source);
  }
}

TEST(LastCacheMsgTest, VnodeBuildRspRoundTripSuccessAndFailure) {
  SVLastCacheBuildRsp rsp = {};
  rsp.jobId = 123;
  rsp.vgId = 4;
  rsp.dnodeId = 1;
  rsp.status = LAST_CACHE_BUILD_STATUS_RUNNING;
  rsp.errorCode = TSDB_CODE_SUCCESS;
  rsp.error[0] = '\0';
  auto buf = SerializeRoundTrip(&rsp, tSerializeSVLastCacheBuildRsp);
  SVLastCacheBuildRsp got = {};
  ASSERT_EQ(tDeserializeSVLastCacheBuildRsp(buf.data(), (int32_t)buf.size(), &got), TSDB_CODE_SUCCESS);
  EXPECT_EQ(got.jobId, 123);
  EXPECT_EQ(got.vgId, 4);
  EXPECT_EQ(got.dnodeId, 1);
  EXPECT_EQ(got.status, LAST_CACHE_BUILD_STATUS_RUNNING);
  EXPECT_EQ(got.errorCode, TSDB_CODE_SUCCESS);
  EXPECT_EQ(got.error[0], '\0');

  rsp.status = LAST_CACHE_BUILD_STATUS_FAILED;
  rsp.errorCode = TSDB_CODE_ACTION_IN_PROGRESS;
  tstrncpy(rsp.error, "Action in progress", sizeof(rsp.error));
  buf = SerializeRoundTrip(&rsp, tSerializeSVLastCacheBuildRsp);
  got = {};
  ASSERT_EQ(tDeserializeSVLastCacheBuildRsp(buf.data(), (int32_t)buf.size(), &got), TSDB_CODE_SUCCESS);
  EXPECT_EQ(got.status, LAST_CACHE_BUILD_STATUS_FAILED);
  EXPECT_EQ(got.errorCode, TSDB_CODE_ACTION_IN_PROGRESS);
  EXPECT_STREQ(got.error, "Action in progress");
}

TEST(LastCacheMsgTest, KillAndProgressReqRoundTrip) {
  SVLastCacheKillReq killReq = {};
  killReq.jobId = 7;
  killReq.vgId = 3;
  killReq.dnodeId = 1;
  auto buf = SerializeRoundTrip(&killReq, tSerializeSVLastCacheKillReq);
  SVLastCacheKillReq killGot = {};
  ASSERT_EQ(tDeserializeSVLastCacheKillReq(buf.data(), (int32_t)buf.size(), &killGot), TSDB_CODE_SUCCESS);
  EXPECT_EQ(killGot.jobId, 7);
  EXPECT_EQ(killGot.vgId, 3);
  EXPECT_EQ(killGot.dnodeId, 1);

  SVQueryLastCacheProgressReq req = {};
  req.jobId = 99;
  req.vgId = 5;
  req.dnodeId = 2;
  buf = SerializeRoundTrip(&req, tSerializeSVQueryLastCacheProgressReq);
  SVQueryLastCacheProgressReq got = {};
  ASSERT_EQ(tDeserializeSVQueryLastCacheProgressReq(buf.data(), (int32_t)buf.size(), &got), TSDB_CODE_SUCCESS);
  EXPECT_EQ(got.jobId, 99);
  EXPECT_EQ(got.vgId, 5);
  EXPECT_EQ(got.dnodeId, 2);
}

TEST(LastCacheMsgTest, ProgressRspRoundTripAllFields) {
  SVQueryLastCacheProgressRsp rsp = {};
  rsp.jobId = 0x12345678;
  rsp.vgId = 2;
  rsp.dnodeId = 1;
  rsp.source = LAST_CACHE_BUILD_SOURCE_ROCKSDB;
  rsp.status = LAST_CACHE_BUILD_STATUS_RUNNING;
  rsp.progress = 37;
  rsp.errorCode = 0;
  rsp.totalTables = 100020;
  rsp.doneTables = 37049;
  rsp.bytesWritten = 1234567890123LL;
  rsp.startTime = 1700000000000LL;
  rsp.remainTime = 4200;
  tstrncpy(rsp.error, "partial warning", sizeof(rsp.error));
  auto buf = SerializeRoundTrip(&rsp, tSerializeSVQueryLastCacheProgressRsp);
  SVQueryLastCacheProgressRsp got = {};
  ASSERT_EQ(tDeserializeSVQueryLastCacheProgressRsp(buf.data(), (int32_t)buf.size(), &got), TSDB_CODE_SUCCESS);
  EXPECT_EQ(got.jobId, rsp.jobId);
  EXPECT_EQ(got.vgId, rsp.vgId);
  EXPECT_EQ(got.dnodeId, rsp.dnodeId);
  EXPECT_EQ(got.source, rsp.source);
  EXPECT_EQ(got.status, rsp.status);
  EXPECT_EQ(got.progress, rsp.progress);
  EXPECT_EQ(got.errorCode, rsp.errorCode);
  EXPECT_EQ(got.totalTables, rsp.totalTables);
  EXPECT_EQ(got.doneTables, rsp.doneTables);
  EXPECT_EQ(got.bytesWritten, rsp.bytesWritten);
  EXPECT_EQ(got.startTime, rsp.startTime);
  EXPECT_EQ(got.remainTime, rsp.remainTime);
  EXPECT_STREQ(got.error, "partial warning");
}

TEST(LastCacheMsgTest, ProgressRspTerminalStatusesAndMaxError) {
  const int8_t statuses[] = {LAST_CACHE_BUILD_STATUS_IDLE, LAST_CACHE_BUILD_STATUS_DONE,
                             LAST_CACHE_BUILD_STATUS_CANCELLED, LAST_CACHE_BUILD_STATUS_FAILED};
  for (int8_t status : statuses) {
    SVQueryLastCacheProgressRsp rsp = {};
    rsp.jobId = 1;
    rsp.status = status;
    rsp.progress = (status == LAST_CACHE_BUILD_STATUS_DONE) ? 100 : 0;
    rsp.errorCode = (status == LAST_CACHE_BUILD_STATUS_FAILED) ? TSDB_CODE_OUT_OF_MEMORY : 0;
    std::string err = LongString(sizeof(rsp.error) - 1, 'e');
    tstrncpy(rsp.error, err.c_str(), sizeof(rsp.error));
    auto buf = SerializeRoundTrip(&rsp, tSerializeSVQueryLastCacheProgressRsp);
    SVQueryLastCacheProgressRsp got = {};
    ASSERT_EQ(tDeserializeSVQueryLastCacheProgressRsp(buf.data(), (int32_t)buf.size(), &got), TSDB_CODE_SUCCESS);
    EXPECT_EQ(got.status, status);
    EXPECT_EQ(got.progress, rsp.progress);
    EXPECT_EQ(got.errorCode, rsp.errorCode);
    EXPECT_EQ(std::string(got.error), err);
  }
}

TEST(LastCacheMsgTest, TruncatedBodiesRejected) {
  SRebuildLastCacheReq req = {};
  tstrncpy(req.db, "1.db", sizeof(req.db));
  req.source = LAST_CACHE_BUILD_SOURCE_RAW;
  auto rbuf = SerializeRoundTrip(&req, tSerializeSRebuildLastCacheReq);
  for (int32_t len = 0; len < (int32_t)rbuf.size(); ++len) {
    SRebuildLastCacheReq got = {};
    EXPECT_NE(tDeserializeSRebuildLastCacheReq(rbuf.data(), len, &got), TSDB_CODE_SUCCESS) << "len=" << len;
    tFreeSRebuildLastCacheReq(&got);
  }

  SVQueryLastCacheProgressRsp rsp = {};
  rsp.jobId = 1;
  rsp.status = LAST_CACHE_BUILD_STATUS_DONE;
  rsp.progress = 100;
  tstrncpy(rsp.error, "err", sizeof(rsp.error));
  auto pbuf = SerializeRoundTrip(&rsp, tSerializeSVQueryLastCacheProgressRsp);
  for (int32_t len = 0; len < (int32_t)pbuf.size(); ++len) {
    SVQueryLastCacheProgressRsp got = {};
    EXPECT_NE(tDeserializeSVQueryLastCacheProgressRsp(pbuf.data(), len, &got), TSDB_CODE_SUCCESS) << "len=" << len;
  }
}

TEST(LastCacheMsgTest, SerializeRejectsTooSmallBuffer) {
  SRebuildLastCacheReq req = {};
  tstrncpy(req.db, "1.db", sizeof(req.db));
  req.source = LAST_CACHE_BUILD_SOURCE_RAW;
  int32_t len = tSerializeSRebuildLastCacheReq(nullptr, 0, &req);
  ASSERT_GT(len, 1);
  std::vector<char> tiny((size_t)len - 1);
  EXPECT_LT(tSerializeSRebuildLastCacheReq(tiny.data(), (int32_t)tiny.size(), &req), 0);
}
