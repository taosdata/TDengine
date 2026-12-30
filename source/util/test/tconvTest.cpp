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
 * FITNESS FOR A PARTICULAR PURPOSE. See the GNU Affero General Public License
 * for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program. If not, see <http://www.gnu.org/licenses/>.
 */

#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <cstring>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "osAtomic.h"
#include "osDef.h"
#include "osEnv.h"
#include "osString.h"
#include "taoserror.h"
#include "tconv.h"

namespace {

// "中文" encoded in GBK.
constexpr char   kGbkText[] = {'\xD6', '\xD0', '\xCE', '\xC4'};
constexpr size_t kGbkTextLen = sizeof(kGbkText);

// Converts an MBS string to UCS-4 and back through the same charset context,
// exercising whichever converter handles the call has to obtain.
bool roundTrip(void *cxt, const char *mbs, size_t mbsLen, std::string *out) {
  TdUcs4  ucs4[64];
  int32_t ucs4Len = 0;
  if (!taosMbsToUcs4(mbs, mbsLen, ucs4, sizeof(ucs4), &ucs4Len, cxt)) {
    return false;
  }

  char    back[sizeof(ucs4)] = {0};
  int32_t backLen = taosUcs4ToMbs(ucs4, ucs4Len, back, cxt);
  if (backLen < 0) {
    return false;
  }

  out->assign(back, (size_t)backLen);
  return true;
}

// Runs `k` threads concurrently, each calling fn(t), and joins them. A
// ready/start barrier releases them together so tests exercise true
// contention rather than staggered start times.
template <typename F>
void runConcurrently(int32_t k, F fn) {
  std::atomic<int32_t> ready{0};
  std::atomic<bool> start{false};
  std::vector<std::thread> threads(k);

  for (int32_t t = 0; t < k; ++t) {
    threads[t] = std::thread([&, t] {
      ready.fetch_add(1, std::memory_order_release);
      while (!start.load(std::memory_order_acquire)) {
        std::this_thread::yield();
      }
      fn(t);
    });
  }
  while (ready.load(std::memory_order_acquire) != k) {
    std::this_thread::yield();
  }
  start.store(true, std::memory_order_release);
  for (std::thread &th : threads) {
    th.join();
  }
}

}  // namespace

class TaosConvTestBase : public testing::Test {
 protected:
  void SetUp() override {
    taosConvDestroy();
    savedCacheSize_ = atomic_load_32(&tsCharsetCacheSize);
  }
  void TearDown() override {
    taosConvDestroy();
    atomic_store_32(&tsCharsetCacheSize, savedCacheSize_);
  }

  int32_t savedCacheSize_ = 0;
};

class TaosConvCacheTest : public TaosConvTestBase {};
class TaosConvLruTest : public TaosConvTestBase {};

TEST_F(TaosConvCacheTest, rejectsOverlongCharsetName) {
  // TD_CHARSET_LEN includes the NUL, so a name of exactly this length has
  // no room for a terminator and must be rejected outright rather than
  // silently truncated into a possibly-different, unintended charset.
  std::string longName(TD_CHARSET_LEN, 'A');
  terrno = TSDB_CODE_SUCCESS;
  void *cxt = taosConvInit(longName.c_str());
  EXPECT_EQ(nullptr, cxt);
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, terrno);
}

TEST_F(TaosConvCacheTest, acceptsCharsetNameUnderLimit) {
  // A normal supported name under the limit must resolve successfully.
  terrno = TSDB_CODE_SUCCESS;
  void *cxt = taosConvInit("UTF-8");
  EXPECT_NE(nullptr, cxt);
}

TEST_F(TaosConvCacheTest, boundaryLengthPassesGuardThenRejectedByIconv) {
  // A 63-byte name still fits with its terminator and must reach iconv rather
  // than being rejected by the length guard.
  std::string boundaryName(TD_CHARSET_LEN - 1, 'A');
  terrno = TSDB_CODE_SUCCESS;
  void *cxt = taosConvInit(boundaryName.c_str());
  EXPECT_EQ(nullptr, cxt);
  EXPECT_NE(TSDB_CODE_SUCCESS, terrno);
  EXPECT_NE(TSDB_CODE_INVALID_PARA, terrno);
}

TEST_F(TaosConvCacheTest, rejectsUnknownShortCharsetNameWithoutCrashing) {
  // Regression probe: any name iconv doesn't recognize must fail cleanly.
  // (A prior bug in the cleanup path segfaulted here -- see
  // taosConvDestroyInner.)
  terrno = TSDB_CODE_SUCCESS;
  void *cxt = taosConvInit("NOT-A-REAL-CHARSET");
  EXPECT_EQ(nullptr, cxt);
  EXPECT_NE(TSDB_CODE_SUCCESS, terrno);
}

TEST_F(TaosConvCacheTest, caseVariantsShareOneEntry) {
  void *lower = taosConvInit("utf-8");
  ASSERT_NE(nullptr, lower);
  EXPECT_EQ(lower, taosConvInit("UTF-8"));
}

TEST_F(TaosConvCacheTest, validatesCharsetKeysBeforeRegistration) {
  void *utf8 = taosConvInit("UTF-8");
  ASSERT_NE(nullptr, utf8);
  EXPECT_EQ(utf8, taosConvInit("utf-8//"));
  for (const char *name : {"", "UTF-8//UNKNOWN", "UTF-8 ", "UTF!8"}) {
    EXPECT_EQ(nullptr, taosConvInit(name));
    EXPECT_EQ(TSDB_CODE_INVALID_PARA, terrno);
  }
  EXPECT_EQ(1, taosConvEntryCount());
#ifdef __GLIBC__
  void *lossy = taosConvInit("ASCII//TRANSLIT,IGNORE");
  ASSERT_NE(nullptr, lossy);
  EXPECT_EQ(lossy, taosConvInit("ascii//ignore//translit"));
  EXPECT_EQ(lossy, taosConvInit("ASCII//IGNORE,IGNORE,TRANSLIT"));
  EXPECT_NE(lossy, taosConvInit("ASCII"));
  EXPECT_EQ(3, taosConvEntryCount());
#endif
}

TEST_F(TaosConvCacheTest, destroyAllowsCacheReinitialization) {
  ASSERT_NE(nullptr, taosConvInit("UTF-8"));

  taosConvDestroy();

  EXPECT_NE(nullptr, taosConvInit("UTF-8"));
}

TEST_F(TaosConvCacheTest, concurrentFirstInitSharesOneEntry) {
  constexpr int32_t kThreads = 8;
  std::array<void *, kThreads> contexts = {nullptr};

  runConcurrently(kThreads, [&](int32_t i) {
    contexts[i] = taosConvInit("UTF-16LE");
  });

  ASSERT_NE(nullptr, contexts[0]);
  for (int32_t i = 1; i < kThreads; ++i) {
    EXPECT_EQ(contexts[0], contexts[i]);
  }
}

TEST_F(TaosConvCacheTest, acceptsMoreThanTenCharsets) {
  // Charset names are unlimited: only the resident converter pools are capped
  // and reclaimed by LRU. TearDown restores the budget.
  atomic_store_32(&tsCharsetCacheSize, 32);

  const char *candidates[] = {
      "UTF-8",      "UTF8",       "GBK",       "GB18030",
      "BIG5",       "ISO-8859-1", "ISO-8859-2", "ISO-8859-15",
      "UTF-16LE",   "UTF-16BE",   "UTF-32LE",  "UTF-32BE",
      "CP1252",     "SHIFT_JIS",  "EUC-JP",
  };

  int32_t accepted = 0;
  for (const char *charset : candidates) {
    if (taosConvInit(charset) != nullptr) {
      ++accepted;
    }
  }
  EXPECT_GT(accepted, 10);
  // Every accepted charset keeps its pool under this budget.
  EXPECT_EQ(accepted, taosConvOpenPoolCount());
}

TEST_F(TaosConvLruTest, nonpositiveBudgetKeepsNewAndRebuiltPools) {
  atomic_store_32(&tsCharsetCacheSize, 1);
  void *utf8 = taosConvInit("UTF-8");
  ASSERT_NE(nullptr, utf8);
  ASSERT_NE(nullptr, taosConvInit("GBK"));
  ASSERT_EQ(1, taosConvOpenPoolCount());

  std::string out;
  atomic_store_32(&tsCharsetCacheSize, 0);
  ASSERT_TRUE(roundTrip(utf8, "A", 1, &out));
  EXPECT_EQ("A", out);
  EXPECT_EQ(2, taosConvOpenPoolCount());

  atomic_store_32(&tsCharsetCacheSize, INT32_MIN);
  void *latin1 = taosConvInit("ISO-8859-1");
  ASSERT_NE(nullptr, latin1);
  ASSERT_TRUE(roundTrip(latin1, "B", 1, &out));
  EXPECT_EQ("B", out);
  EXPECT_EQ(3, taosConvOpenPoolCount());

  atomic_store_32(&tsCharsetCacheSize, 1);
  ASSERT_TRUE(roundTrip(utf8, "C", 1, &out));
  EXPECT_EQ("C", out);
  EXPECT_EQ(1, taosConvOpenPoolCount());
}

TEST_F(TaosConvLruTest, evictedCharsetStillConverts) {
  atomic_store_32(&tsCharsetCacheSize, 2);
  void *gbk = taosConvInit("GBK");
  void *utf16 = taosConvInit("UTF-16LE");
  void *latin1 = taosConvInit("ISO-8859-1");
  ASSERT_NE(nullptr, gbk);
  ASSERT_NE(nullptr, utf16);
  ASSERT_NE(nullptr, latin1);

  // Registering latin1 evicted one of the two older pools. Round trips must
  // rebuild whatever was reclaimed.
  EXPECT_EQ(2, taosConvOpenPoolCount());

  std::string out;
  ASSERT_TRUE(roundTrip(gbk, kGbkText, kGbkTextLen, &out));
  EXPECT_EQ(std::string(kGbkText, kGbkTextLen), out);
  EXPECT_EQ(2, taosConvOpenPoolCount());

  ASSERT_TRUE(roundTrip(utf16, "abcdef", 6, &out));
  EXPECT_EQ("abcdef", out);
  EXPECT_EQ(2, taosConvOpenPoolCount());

  ASSERT_TRUE(roundTrip(latin1, "caf\xE9", 4, &out));
  EXPECT_EQ(std::string("caf\xE9", 4), out);
  EXPECT_EQ(2, taosConvOpenPoolCount());
}

TEST_F(TaosConvLruTest, concurrentEvictionAndReopen) {
  atomic_store_32(&tsCharsetCacheSize, 2);
  const char *charsets[] = {"GBK", "ISO-8859-1", "UTF-8", "BIG5"};
  constexpr int32_t kNumCharsets = sizeof(charsets) / sizeof(charsets[0]);
  void *cxts[kNumCharsets];
  for (int32_t i = 0; i < kNumCharsets; ++i) {
    cxts[i] = taosConvInit(charsets[i]);
    ASSERT_NE(nullptr, cxts[i]);
  }

  constexpr int32_t kThreads = 8;
  constexpr int32_t kRounds = 200;
  std::atomic<int32_t> failures{0};

  runConcurrently(kThreads, [&](int32_t t) {
    for (int32_t i = 0; i < kRounds; ++i) {
      std::string out;
      void       *cxt = cxts[(t + i) % kNumCharsets];
      if (!roundTrip(cxt, "abcdef", 6, &out) || out != "abcdef") {
        failures.fetch_add(1);
      }
    }
  });

  EXPECT_EQ(0, failures.load());
}

TEST_F(TaosConvLruTest, busyReleaseReclaimsIdlePoolAfterBudgetReduction) {
  atomic_store_32(&tsCharsetCacheSize, 2);
  void *utf8 = taosConvInit("UTF-8");
  ASSERT_NE(nullptr, utf8);
  ASSERT_NE(nullptr, taosConvInit("GBK"));

  SConvBorrow first, second;
  iconv_t h1 = taosAcquireConv(&first, M2C, utf8);
  ASSERT_NE((iconv_t)-1, h1);
  iconv_t h2 = taosAcquireConv(&second, M2C, utf8);
  ASSERT_NE((iconv_t)-1, h2);

  atomic_store_32(&tsCharsetCacheSize, 1);
  taosReleaseConv(second, h2, M2C);
  EXPECT_EQ(1, taosConvOpenPoolCount());
  taosReleaseConv(first, h1, M2C);
}

TEST_F(TaosConvLruTest, idleReleaseBetweenBudgetChangesAllowsReclaim) {
  atomic_store_32(&tsCharsetCacheSize, 2);
  void *utf8 = taosConvInit("UTF-8");
  void *gbk = taosConvInit("GBK");
  ASSERT_NE(nullptr, utf8);
  ASSERT_NE(nullptr, gbk);

  SConvBorrow first, second, extra;
  iconv_t h1 = taosAcquireConv(&first, M2C, utf8);
  iconv_t h2 = taosAcquireConv(&second, M2C, gbk);
  ASSERT_NE((iconv_t)-1, h1);
  ASSERT_NE((iconv_t)-1, h2);

  atomic_store_32(&tsCharsetCacheSize, 1);
  iconv_t h3 = taosAcquireConv(&extra, C2M, utf8);
  ASSERT_NE((iconv_t)-1, h3);
  taosReleaseConv(extra, h3, C2M);
  EXPECT_EQ(2, taosConvOpenPoolCount());

  atomic_store_32(&tsCharsetCacheSize, 2);
  taosReleaseConv(second, h2, M2C);
  EXPECT_EQ(2, taosConvOpenPoolCount());

  atomic_store_32(&tsCharsetCacheSize, 1);
  h3 = taosAcquireConv(&extra, C2M, utf8);
  ASSERT_NE((iconv_t)-1, h3);
  taosReleaseConv(extra, h3, C2M);
  EXPECT_EQ(1, taosConvOpenPoolCount());
  taosReleaseConv(first, h1, M2C);
}

TEST_F(TaosConvLruTest, releaseReclaimsOvershoot) {
  atomic_store_32(&tsCharsetCacheSize, 1);
  void *c1 = taosConvInit("GBK");
  void *c2 = taosConvInit("UTF-8");
  void *c3 = taosConvInit("ISO-8859-1");
  ASSERT_NE(nullptr, c1);
  ASSERT_NE(nullptr, c2);
  ASSERT_NE(nullptr, c3);

  // Borrow from all three so every pool is busy; eviction never reclaims a busy
  // pool, so the resident count temporarily exceeds the budget of one.
  SConvBorrow borrow1{}, borrow2{}, borrow3{};
  iconv_t h1 = taosAcquireConv(&borrow1, M2C, c1);
  iconv_t h2 = taosAcquireConv(&borrow2, M2C, c2);
  iconv_t h3 = taosAcquireConv(&borrow3, M2C, c3);
  ASSERT_NE((iconv_t)-1, h1);
  ASSERT_NE((iconv_t)-1, h2);
  ASSERT_NE((iconv_t)-1, h3);
  EXPECT_EQ(3, taosConvOpenPoolCount());

  // Releasing every handle must drive the overshoot back to the budget, not
  // leave the extra pools resident until the next init/rebuild.
  taosReleaseConv(borrow1, h1, M2C);
  taosReleaseConv(borrow2, h2, M2C);
  taosReleaseConv(borrow3, h3, M2C);
  EXPECT_EQ(1, taosConvOpenPoolCount());
}

TEST_F(TaosConvCacheTest, freelistReusesSingleHandleInSteadyState) {
  void *cxt = taosConvInit("UTF-8");
  ASSERT_NE(nullptr, cxt);
  SConvInfo *info = (SConvInfo *)cxt;

  for (int32_t i = 0; i < 1000; ++i) {
    SConvBorrow borrow;
    iconv_t h = taosAcquireConv(&borrow, M2C, cxt);
    ASSERT_NE((iconv_t)-1, h);
    taosReleaseConv(borrow, h, M2C);
  }

  // 单线程反复借还，M2C 复用 init 的探测句柄，openCount 保持 1；C2M 方向
  // 未被借过，仅保留 init 的探测句柄（openCount=1，不因借用而增长）。
  EXPECT_EQ(1, info->openCount[M2C]);
  EXPECT_EQ(1, info->openCount[C2M]);
}

TEST_F(TaosConvCacheTest, freelistTracksPeakConcurrency) {
  void *cxt = taosConvInit("UTF-8");
  ASSERT_NE(nullptr, cxt);
  SConvInfo *info = (SConvInfo *)cxt;

  constexpr int32_t kThreads = 8;
  std::array<SConvBorrow, kThreads> borrows{};
  std::array<iconv_t, kThreads> hs{};

  // 8 线程同时借（持有不还），峰值并发精确为 8。
  runConcurrently(kThreads, [&](int32_t t) {
    hs[t] = taosAcquireConv(&borrows[t], M2C, cxt);
  });

  std::set<iconv_t> handles;
  std::set<SConv *> slots;
  for (int32_t t = 0; t < kThreads; ++t) {
    ASSERT_NE((iconv_t)-1, hs[t]);
    ASSERT_NE(nullptr, hs[t]);
    ASSERT_EQ(info, borrows[t].pool);
    ASSERT_GE(borrows[t].slot, info->gConv[M2C]);
    ASSERT_LT(borrows[t].slot, info->gConv[M2C] + info->gConvMaxNum[M2C]);
    ASSERT_TRUE(handles.insert(hs[t]).second);
    ASSERT_TRUE(slots.insert(borrows[t].slot).second);
  }
  EXPECT_EQ(kThreads, info->openCount[M2C]);
  for (int32_t t = 0; t < kThreads; ++t) {
    taosReleaseConv(borrows[t], hs[t], M2C);
  }
  EXPECT_EQ(kThreads, info->openCount[M2C]);
}

TEST_F(TaosConvCacheTest, freelistReusesAcrossSerialThreads) {
  void *cxt = taosConvInit("UTF-8");
  ASSERT_NE(nullptr, cxt);
  SConvInfo *info = (SConvInfo *)cxt;

  const iconv_t probe = info->gConv[M2C][0].conv;
  constexpr int32_t kThreads = 128;
  for (int32_t t = 0; t < kThreads; ++t) {
    SConvBorrow borrow{};
    iconv_t handle = nullptr;
    std::thread th([&] {
      handle = taosAcquireConv(&borrow, M2C, cxt);
      if (handle != (iconv_t)-1) {
        taosReleaseConv(borrow, handle, M2C);
      }
    });
    th.join();
    ASSERT_NE((iconv_t)-1, handle);
    EXPECT_EQ(&info->gConv[M2C][0], borrow.slot);
    EXPECT_EQ(probe, handle);
  }

  // 128 线程串行（峰值并发 1），复用 1 个句柄，不随线程数增长。
  EXPECT_EQ(1, info->openCount[M2C]);
}

TEST_F(TaosConvLruTest, freelistResetsOnEvictionAndRebuild) {
  atomic_store_32(&tsCharsetCacheSize, 1);
  void *c1 = taosConvInit("GBK");
  ASSERT_NE(nullptr, c1);
  SConvInfo *info1 = (SConvInfo *)c1;

  SConvBorrow borrow;
  iconv_t h = taosAcquireConv(&borrow, M2C, c1);
  ASSERT_NE((iconv_t)-1, h);
  tstrncpy(info1->charset, "NOT-A-REAL-CHARSET", sizeof(info1->charset));
  SConvBorrow failedBorrow;
  EXPECT_EQ((iconv_t)-1, taosAcquireConv(&failedBorrow, M2C, c1));
  tstrncpy(info1->charset, "GBK", sizeof(info1->charset));
  taosReleaseConv(borrow, h, M2C);
  EXPECT_EQ(2, info1->openCount[M2C]);
  EXPECT_NE(nullptr, info1->retryList[M2C]);
  EXPECT_NE(nullptr, info1->freeList[M2C]);

  // init c2 使预算超限，淘汰 least-recently-used 的 c1。
  void *c2 = taosConvInit("UTF-8");
  ASSERT_NE(nullptr, c2);

  // c1 被淘汰：freeList 清空，openCount 归零。
  EXPECT_EQ(0, info1->openCount[M2C]);
  EXPECT_EQ(nullptr, info1->freeList[M2C]);
  EXPECT_EQ(nullptr, info1->retryList[M2C]);

  // rebuild c1：借还一次，重新 openCount=1。
  h = taosAcquireConv(&borrow, M2C, c1);
  ASSERT_NE((iconv_t)-1, h);
  taosReleaseConv(borrow, h, M2C);
  EXPECT_EQ(1, info1->openCount[M2C]);
}

TEST_F(TaosConvCacheTest, initSeedsProbeHandlesIntoFreeList) {
  void *cxt = taosConvInit("UTF-8");
  ASSERT_NE(nullptr, cxt);
  SConvInfo *info = (SConvInfo *)cxt;

  // init 的探测句柄已纳入 freeList、openCount 记 1，首次借用复用而非重开。
  EXPECT_EQ(1, info->openCount[M2C]);
  EXPECT_EQ(1, info->openCount[C2M]);
  EXPECT_NE(nullptr, info->freeList[M2C]);
  EXPECT_NE(nullptr, info->freeList[C2M]);

  // 首次借用 pop 探测句柄，openCount 不增长（不重新 iconv_open）。
  SConvBorrow borrow;
  iconv_t h = taosAcquireConv(&borrow, M2C, cxt);
  ASSERT_NE((iconv_t)-1, h);
  EXPECT_EQ(1, info->openCount[M2C]);
  taosReleaseConv(borrow, h, M2C);
}
