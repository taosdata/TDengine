
/*
 * Copyright (c) 2024 TAOS Data, Inc. <jhtao@taosdata.com>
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

#include <chrono>
#include <cstdio>
#include <gtest/gtest.h>
#include <limits.h>
#ifndef WINDOWS
#include <atomic>
#include <cstdlib>
#include <locale.h>
#include <setjmp.h>
#include <string>
#include <unistd.h>
#include <thread>
#include <vector>
#include "regexCancelTest.h"
#endif
#include <taosdef.h>
#include "os.h"
#include "tutil.h"
#include "regex.h"
#include "osDef.h"
#include "tcompare.h"
#include "tconv.h"
#include "ttypes.h"

extern "C" {
  typedef struct UsingRegex UsingRegex;
  typedef struct HashRegexPtr HashRegexPtr;
  int32_t getRegComp(const char *pPattern, HashRegexPtr **regexRet);
  int32_t threadGetRegComp(regex_t **regex, const char *pPattern);
}

class regexTest {
 public:
  regexTest() { (void)InitRegexCache(); }
  ~regexTest() { (void)DestroyRegexCache(); }
};
static regexTest test;

static threadlocal regex_t pRegex;
static threadlocal char    *pOldPattern = NULL;

void DestoryThreadLocalRegComp1() {
  if (NULL != pOldPattern) {
    regfree(&pRegex);
    taosMemoryFree(pOldPattern);
    pOldPattern = NULL;
  }
}

static regex_t *threadGetRegComp1(const char *pPattern) {
  if (NULL != pOldPattern) {
    if( strcmp(pOldPattern, pPattern) == 0) {
      return &pRegex;
    } else {
      DestoryThreadLocalRegComp1();
    }
  }
  pOldPattern = (char*)taosMemoryMalloc(strlen(pPattern) + 1);
  if (NULL == pOldPattern) {
    uError("Failed to Malloc when compile regex pattern %s.", pPattern);
    return NULL;
  }
  strcpy(pOldPattern, pPattern);
  int32_t cflags = REG_EXTENDED;
  int32_t ret = regcomp(&pRegex, pPattern, cflags);
  if (ret != 0) {
    char msgbuf[256] = {0};
    regerror(ret, &pRegex, msgbuf, tListLen(msgbuf));
    uError("Failed to compile regex pattern %s. reason %s", pPattern, msgbuf);
    DestoryThreadLocalRegComp1();
    return NULL;
  }
  return &pRegex;
}

TEST(testCase, regexCacheTest1) {
  int times = 100000;
  char    s1[] = "abc";
  auto start = std::chrono::high_resolution_clock::now();

#ifndef WINDOWS
  uint64_t t0 = taosGetTimestampUs();
  for (int i = 0; i < times; i++) {
    HashRegexPtr* ret = NULL;
    int32_t       code = getRegComp(s1, &ret);
    if (code != 0) {
      FAIL() << "Failed to compile regex pattern " << s1;
    }
  }
  uint64_t t1 = taosGetTimestampUs();

  printf("%s regex(current) %d times:%" PRIu64 " us.\n", s1, times, t1 - t0);
 #endif

  uint64_t t2 = taosGetTimestampUs();
  for(int i = 0; i < times; i++) {
    regex_t* rex = threadGetRegComp1(s1);
  }
  uint64_t t3 = taosGetTimestampUs();

  printf("%s regex(before) %d times:%" PRIu64 " us.\n", s1, times, t3 - t2);

  t2 = taosGetTimestampUs();
  for(int i = 0; i < times; i++) {
    regex_t* rex = NULL;
    (void)threadGetRegComp(&rex, s1);
  }
  t3 = taosGetTimestampUs();

  printf("%s regex(new) %d times:%" PRIu64 " us.\n", s1, times, t3 - t2);
}

TEST(testCase, regexCacheTest2) {
  int times = 100000;
  char    s1[] = "abc%*";
  auto start = std::chrono::high_resolution_clock::now();

#ifndef WINDOWS
  uint64_t t0 = taosGetTimestampUs();
  for (int i = 0; i < times; i++) {
    HashRegexPtr* ret = NULL;
    int32_t       code = getRegComp(s1, &ret);
    if (code != 0) {
      FAIL() << "Failed to compile regex pattern " << s1;
    }
  }
  uint64_t t1 = taosGetTimestampUs();

  printf("%s regex(current) %d times:%" PRIu64 " us.\n", s1, times, t1 - t0);
  #endif

  uint64_t t2 = taosGetTimestampUs();
  for(int i = 0; i < times; i++) {
    regex_t* rex = threadGetRegComp1(s1);
  }
  uint64_t t3 = taosGetTimestampUs();

  printf("%s regex(before) %d times:%" PRIu64 " us.\n", s1, times, t3 - t2);

  t2 = taosGetTimestampUs();
  for(int i = 0; i < times; i++) {
    regex_t* rex = NULL;
    (void)threadGetRegComp(&rex, s1);
  }
  t3 = taosGetTimestampUs();

  printf("%s regex(new) %d times:%" PRIu64 " us.\n", s1, times, t3 - t2);
}

TEST(testCase, regexCacheTest3) {
  int times = 100000;
  char    s1[] = "abc%*";
  char    s2[] = "abc";
  auto start = std::chrono::high_resolution_clock::now();

#ifndef WINDOWS
  uint64_t t0 = taosGetTimestampUs();
  for (int i = 0; i < times; i++) {
    HashRegexPtr* ret = NULL;
    int32_t       code = getRegComp(s1, &ret);
    if (code != 0) {
      FAIL() << "Failed to compile regex pattern " << s1;
    }
  }
  uint64_t t1 = taosGetTimestampUs();

  printf("'%s' and '%s' take place by turn regex(current) %d times:%" PRIu64 " us.\n", s1, s2, times, t1 - t0);
#endif

  uint64_t t2 = taosGetTimestampUs();
  for(int i = 0; i < times; i++) {
    regex_t* rex = threadGetRegComp1(s1);
    rex = threadGetRegComp1(s2);
  }
  uint64_t t3 = taosGetTimestampUs();

  printf("'%s' and '%s' take place by turn regex(before) %d times:%" PRIu64 " us.\n", s1, s2, times, t3 - t2);

  t2 = taosGetTimestampUs();
  for(int i = 0; i < times; i++) {
    regex_t* rex = NULL;
    (void)threadGetRegComp(&rex, s1);
    (void)threadGetRegComp(&rex, s2);
  }
  t3 = taosGetTimestampUs();

  printf("'%s' and '%s' take place by turn regex(new) %d times:%" PRIu64 " us.\n", s1, s2, times, t3 - t2);
}

TEST(testCase, regexCacheTest4) {
  int times = 100;
  int count = 1000;
  char    s1[] = "abc%*";
  char    s2[] = "abc";
  auto start = std::chrono::high_resolution_clock::now();

#ifndef WINDOWS
  uint64_t t0 = taosGetTimestampUs();
  for (int i = 0; i < times; i++) {
    for (int j = 0; j < count; ++j) {
      HashRegexPtr* ret = NULL;
      int32_t       code = getRegComp(s1, &ret);
      if (code != 0) {
        FAIL() << "Failed to compile regex pattern " << s1;
      }
    }
    for (int j = 0; j < count; ++j) {
      HashRegexPtr* ret = NULL;
      int32_t       code = getRegComp(s2, &ret);
      if (code != 0) {
        FAIL() << "Failed to compile regex pattern " << s2;
      }
    }
  }
  uint64_t t1 = taosGetTimestampUs();

  printf("'%s' and '%s' take place by turn(per %d count) regex(current) %d times:%" PRIu64 " us.\n", s1, s2, count, times, t1 - t0);
#endif

  uint64_t t2 = taosGetTimestampUs();
  for (int i = 0; i < times; i++) {
    for (int j = 0; j < count; ++j) {
      regex_t* rex = threadGetRegComp1(s1);
    }
    for (int j = 0; j < count; ++j) {
      regex_t* rex = threadGetRegComp1(s2);
    }
  }
  uint64_t t3 = taosGetTimestampUs();

  printf("'%s' and '%s' take place by turn(per %d count) regex(before) %d times:%" PRIu64 " us.\n", s1, s2, count, times, t3 - t2);

  t2 = taosGetTimestampUs();
  for (int i = 0; i < times; i++) {
    for (int j = 0; j < count; ++j) {
      regex_t* rex = NULL;
      (void)threadGetRegComp(&rex, s1);
    }
    for (int j = 0; j < count; ++j) {
      regex_t* rex = NULL;
      (void)threadGetRegComp(&rex, s2);
    }
  }
  t3 = taosGetTimestampUs();

  printf("'%s' and '%s' take place by turn(per %d count) regex(new) %d times:%" PRIu64 " us.\n", s1, s2, count, times, t3 - t2);
}

//  It is not a good idea to test this case, because it will take a long time.
/*
TEST(testCase, regexCacheTest5) {
  int times = 10000;
  int count = 10000;
  char    s1[] = "abc%*";
  char    s2[] = "abc";
  auto start = std::chrono::high_resolution_clock::now();

  uint64_t t0 = taosGetTimestampUs();
  for (int i = 0; i < times; i++) {
    for (int j = 0; j < count; ++j) {
      HashRegexPtr* ret = NULL;
      int32_t       code = getRegComp(s1, &ret);
      if (code != 0) {
        FAIL() << "Failed to compile regex pattern " << s1;
      }
    }
    for (int j = 0; j < count; ++j) {
      HashRegexPtr* ret = NULL;
      int32_t       code = getRegComp(s2, &ret);
      if (code != 0) {
        FAIL() << "Failed to compile regex pattern " << s2;
      }
    }
  }
  uint64_t t1 = taosGetTimestampUs();

  printf("'%s' and '%s' take place by turn(per %d count) regex(current) %d times:%" PRIu64 " us.\n", s1, s2, count, times, t1 - t0);

  uint64_t t2 = taosGetTimestampUs();
  for (int i = 0; i < times; i++) {
    for (int j = 0; j < count; ++j) {
      regex_t* rex = threadGetRegComp1(s1);
    }
    for (int j = 0; j < count; ++j) {
      regex_t* rex = threadGetRegComp1(s2);
    }
  }
  uint64_t t3 = taosGetTimestampUs();

  printf("'%s' and '%s' take place by turn(per %d count) regex(before) %d times:%" PRIu64 " us.\n", s1, s2, count, times, t3 - t2);

  t2 = taosGetTimestampUs();
  for (int i = 0; i < times; i++) {
    for (int j = 0; j < count; ++j) {
      regex_t* rex = NULL;
      (void)threadGetRegComp(&rex, s1);
    }
    for (int j = 0; j < count; ++j) {
      regex_t* rex = NULL;
      (void)threadGetRegComp(&rex, s2);
    }
  }
  t3 = taosGetTimestampUs();

  printf("'%s' and '%s' take place by turn(per %d count) regex(new) %d times:%" PRIu64 " us.\n", s1, s2, count, times, t3 - t2);
}

TEST(testCase, regexCacheTest6) {
  int  times = 10000;
  int  count = 1000;
  char s1[] = "abc%*";
  char s2[] = "abc";
  auto start = std::chrono::high_resolution_clock::now();

  uint64_t t0 = taosGetTimestampUs();
  for (int i = 0; i < times; i++) {
    for (int j = 0; j < count; ++j) {
      HashRegexPtr* ret = NULL;
      int32_t       code = getRegComp(s1, &ret);
      if (code != 0) {
        FAIL() << "Failed to compile regex pattern " << s1;
      }
    }
    for (int j = 0; j < count; ++j) {
      HashRegexPtr* ret = NULL;
      int32_t       code = getRegComp(s2, &ret);
      if (code != 0) {
        FAIL() << "Failed to compile regex pattern " << s2;
      }
    }
  }
  uint64_t t1 = taosGetTimestampUs();

  printf("'%s' and '%s' take place by turn(per %d count) regex(current) %d times:%" PRIu64 " us.\n", s1, s2, count, times, t1 - t0);

  uint64_t t2 = taosGetTimestampUs();
  for (int i = 0; i < times; i++) {
    for (int j = 0; j < count; ++j) {
      regex_t* rex = threadGetRegComp1(s1);
    }
    for (int j = 0; j < count; ++j) {
      regex_t* rex = threadGetRegComp1(s2);
    }
  }
  uint64_t t3 = taosGetTimestampUs();

  printf("'%s' and '%s' take place by turn(per %d count) regex(before) %d times:%" PRIu64 " us.\n", s1, s2, count, times, t3 - t2);

  t2 = taosGetTimestampUs();
  for (int i = 0; i < times; i++) {
    for (int j = 0; j < count; ++j) {
      regex_t* rex = NULL;
      (void)threadGetRegComp(&rex, s1);
    }
    for (int j = 0; j < count; ++j) {
      regex_t* rex = NULL;
      (void)threadGetRegComp(&rex, s2);
    }
  }
  t3 = taosGetTimestampUs();

  printf("'%s' and '%s' take place by turn(per %d count) regex(new) %d times:%" PRIu64 " us.\n", s1, s2, count, times, t3 - t2);
}
*/
// Releases a matcher held in the slot on every exit path, so an early
// ASSERT_* return cannot leak the handle into later live-count checks.
struct RegexMatcherSlotGuard {
  SRegexMatcher **slot;
  ~RegexMatcherSlotGuard() {
    if (*slot != nullptr) {
      taosRegexMatcherRelease(*slot);
      *slot = nullptr;
    }
  }
};

#ifndef WINDOWS
class RegexCharsetTest : public testing::Test {
 protected:
  void SetUp() override { taosRegexSetPoolSize(1); }
  void TearDown() override { taosRegexSetPoolSize(1); }
};

TEST_F(RegexCharsetTest, regexClientCharsetPool) {
  taosRegexSetPoolSize(2);
  void *utf8 = taosConvInit("UTF-8");
  ASSERT_NE(utf8, nullptr);
  locale_t original = uselocale((locale_t)0);
  ASSERT_EQ(taosCheckRegexLocale(utf8), TSDB_CODE_SUCCESS);
  EXPECT_EQ(uselocale((locale_t)0), original);
  ASSERT_EQ(taosExecRegexMatchCharset("\xe4\xb8\xad", "^(.)$", utf8), 0);
  EXPECT_EQ(uselocale((locale_t)0), original);
  EXPECT_EQ(taosExecRegexMatchCharset("ab", "^(.)$", utf8), 1);
  EXPECT_EQ(taosExecRegexMatchCharset("ab", "", utf8), 1);
  EXPECT_EQ(taosCheckRegexCharset("(", utf8), TSDB_CODE_PAR_REGULAR_EXPRESSION_ERROR);
  EXPECT_EQ(uselocale((locale_t)0), original);
  int32_t start = -1, len = -1;
  ASSERT_EQ(taosExecRegexGroupsCharset("\xe4\xb8\xad", "(.)", 1, &start, &len, utf8), 0);
  EXPECT_EQ(start, 0);
  EXPECT_EQ(len, 3);
  ASSERT_EQ(taosExecRegexGroupsCharset("ab", "(a|ab)", 1, &start, &len, utf8), 0);
  EXPECT_EQ(len, 2);

  std::atomic<int> failures(0);
  std::vector<std::thread> workers;
  for (int i = 0; i < 8; ++i) {
    workers.emplace_back([&]() {
      locale_t before = uselocale((locale_t)0);
      for (int j = 0; j < 500; ++j) {
        if (taosExecRegexMatchCharset("\xe4\xb8\xad", "^(.)$", utf8) != 0 ||
            uselocale((locale_t)0) != before) ++failures;
      }
    });
  }
  for (auto &worker : workers) worker.join();
  EXPECT_EQ(failures.load(), 0);

  // Executor failures/kill checks may longjmp after scalar evaluation returns.
  // There must be no query-wide locale guard left on that unwinding path.
  jmp_buf exitPoint;
  if (setjmp(exitPoint) == 0) {
    int32_t code = taosCheckRegexCharset("(", utf8);
    if (code != TSDB_CODE_SUCCESS) longjmp(exitPoint, 1);
  }
  EXPECT_EQ(uselocale((locale_t)0), original);
  EXPECT_EQ(taosExecRegexMatchCharset("\xe4\xb8\xad", "^(.)$", utf8), 0);
}

// The cancellation worker is compiled as C: glibc's C++ cleanup guard uses
// exception unwinding, which does not cover arbitrary asynchronous cancellation
// points (for example the atomic start notification) with normal C++ flags.
TEST_F(RegexCharsetTest, regexPoolRestoresLocaleBeforeThreadCancellation) {
  // Re-exec instead of forking the regex cache's running timer thread. Isolate
  // leaked locks/slots so a regression fails promptly without hanging CTest.
  const std::string previousStyle = testing::FLAGS_gtest_death_test_style;
  testing::FLAGS_gtest_death_test_style = "threadsafe";
  EXPECT_EXIT({
    alarm(20);
    std::_Exit(regexCancelAndReusePool(true) ? 0 : 1);
  }, testing::ExitedWithCode(0), "");
  testing::FLAGS_gtest_death_test_style = previousStyle;
}

TEST_F(RegexCharsetTest, regexCancellationCleanupWithoutPool) {
  // Check the cancellation probe itself, including cancellation before the
  // first regex call. No pool or locale operation can mask a missing cleanup.
  const std::string previousStyle = testing::FLAGS_gtest_death_test_style;
  testing::FLAGS_gtest_death_test_style = "threadsafe";
  EXPECT_EXIT({
    alarm(20);
    std::_Exit(regexCancelAndReusePool(false) ? 0 : 1);
  }, testing::ExitedWithCode(0), "");
  testing::FLAGS_gtest_death_test_style = previousStyle;
}

TEST_F(RegexCharsetTest, regexMatcherCancellationRestoresPool) {
  // Cancellation may race with taosRegexMatcherAcquire/Release; the pool slot,
  // lock and hash reference must still be returned before the worker exits.
  const std::string previousStyle = testing::FLAGS_gtest_death_test_style;
  testing::FLAGS_gtest_death_test_style = "threadsafe";
  EXPECT_EXIT({
    alarm(20);
    std::_Exit(regexCancelMatcherAndReusePool(true) ? 0 : 1);
  }, testing::ExitedWithCode(0), "");
  testing::FLAGS_gtest_death_test_style = previousStyle;
}

TEST_F(RegexCharsetTest, regexPoolPreservesCancellationSettings) {
  void *charset = taosConvInit("UTF-8");
  ASSERT_NE(charset, nullptr);
  for (int state : {PTHREAD_CANCEL_ENABLE, PTHREAD_CANCEL_DISABLE}) {
    for (int type : {PTHREAD_CANCEL_DEFERRED, PTHREAD_CANCEL_ASYNCHRONOUS}) {
      int32_t originalState = 0, originalType = 0;
      ASSERT_EQ(taosThreadSetCancelState(state, &originalState), 0);
      ASSERT_EQ(taosThreadSetCancelType(type, &originalType), 0);
      EXPECT_EQ(taosCheckRegexLocale(charset), 0);
      int32_t actualState = 0, actualType = 0;
      EXPECT_EQ(taosThreadSetCancelState(state, &actualState), 0);
      EXPECT_EQ(taosThreadSetCancelType(type, &actualType), 0);
      EXPECT_EQ(actualState, state);
      EXPECT_EQ(actualType, type);
      EXPECT_EQ(taosExecRegexMatchCharset("a", "^(a)$", charset), 0);
      EXPECT_NE(taosCheckRegexCharset("[", charset), 0);
      EXPECT_EQ(taosThreadSetCancelState(originalState, &actualState), 0);
      EXPECT_EQ(taosThreadSetCancelType(originalType, &actualType), 0);
      EXPECT_EQ(actualState, state);
      EXPECT_EQ(actualType, type);
    }
  }
}
#endif
#ifndef WINDOWS
TEST_F(RegexCharsetTest, regexClientCharsetPoolsAreSeparate) {
  void *utf8 = taosConvInit("UTF-8");
  void *gbk = taosConvInit("GBK");
  if (gbk == nullptr) GTEST_SKIP() << "GBK converter unavailable";
  int32_t code = taosCheckRegexLocale(gbk);
  if (code == TSDB_CODE_CHARSET_CONVERT_ERROR) GTEST_SKIP() << "GBK locale unavailable";
  ASSERT_EQ(code, TSDB_CODE_SUCCESS);
  ASSERT_NE(utf8, nullptr);
  locale_t original = uselocale((locale_t)0);
  for (int i = 0; i < 100; ++i) {
    EXPECT_EQ(taosExecRegexMatchCharset("\xe4\xb8\xad", "^(.)$", utf8), 0);
    EXPECT_EQ(taosExecRegexMatchCharset("\xd6\xd0", "^(.)$", gbk), 0);
  }
#ifdef __GLIBC__
  void *cp936 = taosConvInit("CP936");
  ASSERT_NE(cp936, nullptr);
  EXPECT_EQ(taosCheckRegexLocale(cp936), TSDB_CODE_SUCCESS);
  EXPECT_EQ(taosExecRegexMatchCharset("\xd6\xd0", "^(.)$", cp936), 0);
#endif
  EXPECT_EQ(taosExecRegexMatchCharset("\x81\x5c", "^[\x81\x5c]$", gbk), 0);
  int32_t start = -1, len = -1;
  ASSERT_EQ(taosExecRegexGroupsCharset("\xd6\xd0", "(.)", 1, &start, &len, gbk), 0);
  EXPECT_EQ(start, 0);
  EXPECT_EQ(len, 2);

  char input[VARSTR_HEADER_SIZE + sizeof(TdUcs4)] = {};
  char pattern[VARSTR_HEADER_SIZE + 8] = {};
  TdUcs4 cp = 0x4e2d;
  memcpy(varDataVal(input), &cp, sizeof(cp));
  varDataSetLen(input, sizeof(cp));
  memcpy(varDataVal(pattern), "^.$", 3);
  varDataSetLen(pattern, 3);
  int32_t match = 1;
  ASSERT_EQ(taosCompareRegexCharset(input, TSDB_DATA_TYPE_NCHAR, pattern, TSDB_DATA_TYPE_VARCHAR,
                                  gbk, &match), TSDB_CODE_SUCCESS);
  EXPECT_EQ(match, 0);
  cp = 0x1f600;  // Not representable in GBK: fail conversion, never invert into NMATCH success.
  memcpy(varDataVal(input), &cp, sizeof(cp));
  EXPECT_EQ(taosCompareRegexCharset(input, TSDB_DATA_TYPE_NCHAR, pattern, TSDB_DATA_TYPE_VARCHAR,
                                  gbk, &match), TSDB_CODE_SCALAR_CONVERT_NCHAR_ERROR);
  EXPECT_EQ(uselocale((locale_t)0), original);
}

TEST_F(RegexCharsetTest, regexPoolEvictionUnderConcurrentUse) {
  void *utf8 = taosConvInit("UTF-8");
  ASSERT_NE(utf8, nullptr);
  ASSERT_EQ(taosCheckRegexLocale(utf8), TSDB_CODE_SUCCESS);
  std::atomic<int> failures(0);
  std::atomic<bool> start(false);
  std::vector<std::thread> workers;
  // More than the cache's 20 entries forces eviction and recompilation. Workers
  // also revisit shared patterns while other workers cycle through new keys.
  for (int i = 0; i < 4; ++i) {
    workers.emplace_back([&, i]() {
      locale_t original = uselocale((locale_t)0);
      while (!start.load()) std::this_thread::yield();
      for (int j = 0; j < 80; ++j) {
        char pattern[64];
        snprintf(pattern, sizeof(pattern), "^(a|key%d_%d)$", i, j % 40);
        if (taosExecRegexMatchCharset("a", pattern, utf8) != 0 ||
            taosExecRegexMatchCharset("z", pattern, utf8) != 1 ||
            taosExecRegexMatchCharset("a", "^(a|shared)$", utf8) != 0 ||
            uselocale((locale_t)0) != original) {
          ++failures;
        }
      }
    });
  }
  start.store(true);
  for (auto &worker : workers) worker.join();
  EXPECT_EQ(failures.load(), 0);
  // Changing the configured size must preserve existing cached matchers and
  // allow new pools to be created under the new setting.
  taosRegexSetPoolSize(3);
  EXPECT_EQ(taosExecRegexMatchCharset("a", "^(a|shared)$", utf8), 0);
  EXPECT_EQ(taosExecRegexMatchCharset("a", "^(a|new_pool_size)$", utf8), 0);
}
#endif

TEST(regexTest, connectionCharsetCaptureOffsets) {
  void *gbk = taosConvInit("GBK");
  void *utf8 = taosConvInit("UTF-8");
  ASSERT_NE(gbk, nullptr);
  ASSERT_NE(utf8, nullptr);
#ifndef WINDOWS
  if (taosCheckRegexLocale(gbk) != 0) GTEST_SKIP() << "GBK locale unavailable";
#endif
  regmatch_t matches[3];
  ASSERT_EQ(taosExecRegexCapturesCharset("x\xd6\xd0\xce\xc4", "x(.)(.)", 3, matches, 0, gbk), 0);
  EXPECT_EQ(matches[1].rm_so, 1);
  EXPECT_EQ(matches[1].rm_eo, 3);
  EXPECT_EQ(matches[2].rm_so, 3);
  EXPECT_EQ(matches[2].rm_eo, 5);
  EXPECT_EQ(taosExecRegexMatchCharset("\xe6\x96\x87\xe4\xb8\xad", "^...$", gbk), 0);
  EXPECT_EQ(taosExecRegexMatchCharset("\xe6\x96\x87\xe4\xb8\xad", "^...$", utf8), 1);
  EXPECT_EQ(taosExecRegexCapturesCharset("abc", "^a", 3, matches, REG_NOTBOL, gbk), 1);
  EXPECT_NE(taosCheckRegexCharset("[", gbk), 0);
  EXPECT_EQ(taosExecRegexMatchCharset("\x81\x5c", "^[\x81\x5c]$", gbk), 0);
}

TEST(regexTest, emptyPatternReplacementPreservesMatchSemantics) {
  void *utf8 = taosConvInit("UTF-8");
  ASSERT_NE(utf8, nullptr);
  regmatch_t match;
  ASSERT_EQ(0, taosExecRegexCapturesCharset("ab", "", 1, &match, 0, utf8));
  EXPECT_EQ(0, match.rm_so);
  EXPECT_EQ(0, match.rm_eo);
  ASSERT_EQ(0, taosExecRegexCapturesCharset("b", "", 1, &match, REG_NOTBOL, utf8));
  EXPECT_EQ(0, match.rm_so);
  EXPECT_EQ(0, match.rm_eo);
  EXPECT_EQ(1, taosExecRegexMatchCharset("ab", "", utf8));
  int32_t start = -1, length = 0;
  EXPECT_EQ(1, taosExecRegexGroupsCharset("ab", "", 0, &start, &length, utf8));
}

#ifndef WINDOWS
TEST(regexTest, asciiSyntaxValidationUsesBuiltinLocale) {
  // Exercise both platforms' CODESET names, including the ASCII context that
  // checkRegexPattern creates internally regardless of its input context.
  const char *names[] = {"ASCII", "US-ASCII", "ANSI_X3.4-1968", "CP367", "IBM367", "ISO646-US"};
  for (const char *name : names) {
    SCOPED_TRACE(name);
    void *ascii = taosConvInit(name);
    ASSERT_NE(ascii, nullptr);
    ASSERT_EQ(0, taosCheckRegexLocale(ascii));
    EXPECT_EQ(0, taosExecRegexMatchCharset("abc", "^[a-z]+$", ascii));
    EXPECT_EQ(0, checkRegexPattern("^[a-z]+$", ascii));
    EXPECT_NE(0, checkRegexPattern("[", ascii));
  }
}
#endif

TEST(regexMatcherTest, regexMatcherMatchesPerCallApi) {
  void *utf8 = taosConvInit("UTF-8");
  ASSERT_NE(utf8, nullptr);
  const char *patterns[] = {"^dev-[0-9]+$", "^[A-Z]{2}[0-9]{4}$", "([0-9]+)", "a.c", "(a|ab)", ""};
  const char *strings[] = {"dev-123", "DEV-123", "AB1234", "ab1234", "a\nc", "abc", "ab", ""};
  const int32_t optsList[] = {0, TD_REGEX_ICASE, TD_REGEX_MULTILINE, TD_REGEX_DOTALL,
                              TD_REGEX_ICASE | TD_REGEX_MULTILINE};
  for (const char *pattern : patterns) {
    for (int32_t opts : optsList) {
      SCOPED_TRACE(::testing::Message() << "pattern=" << pattern << " opts=" << opts);
      SRegexMatcher *matcher = nullptr;
      ASSERT_EQ(taosRegexMatcherAcquire(pattern, opts, utf8, &matcher), TSDB_CODE_SUCCESS);
      ASSERT_NE(matcher, nullptr);
      int32_t groups = -1;
      ASSERT_EQ(taosRegexMatcherGroupCount(matcher, &groups), TSDB_CODE_SUCCESS);
      int32_t oldGroups = -1;
      ASSERT_EQ(taosExecRegexGroupCount(pattern, opts, utf8, &oldGroups), TSDB_CODE_SUCCESS);
      EXPECT_EQ(groups, oldGroups);

      for (const char *str : strings) {
        SCOPED_TRACE(::testing::Message() << "str=" << str);
        EXPECT_EQ(taosRegexMatcherMatch(matcher, str),
                  taosExecRegexMatchOptsCharset(str, pattern, opts, utf8));

        for (int32_t flags : {0, REG_NOTBOL}) {
          regmatch_t got[3], ref[3];
          memset(got, 0, sizeof(got));
          memset(ref, 0, sizeof(ref));
          int32_t gotCode = taosRegexMatcherCaptures(matcher, str, 3, got, flags);
          int32_t refCode = taosExecRegexCapturesOptsCharset(str, pattern, 3, ref, flags, opts, utf8);
          EXPECT_EQ(gotCode, refCode);
          if (gotCode == refCode) {
            for (size_t i = 0; i < 3; ++i) {
              EXPECT_EQ(got[i].rm_so, ref[i].rm_so) << "group " << i;
              EXPECT_EQ(got[i].rm_eo, ref[i].rm_eo) << "group " << i;
            }
          }
        }

        for (int32_t group : {-1, 0, 1}) {
          int32_t gs = -5, gl = -5, rs = -5, rl = -5;
          int32_t gotCode = taosRegexMatcherGroups(matcher, str, group, &gs, &gl);
          int32_t refCode;
          if (opts == 0) {
            refCode = taosExecRegexGroupsCharset(str, pattern, group, &rs, &rl, utf8);
          } else if (group < 0) {
            refCode = pattern[0] == '\0'
                          ? 1
                          : taosExecRegexCapturesOptsCharset(str, pattern, 0, NULL, 0, opts, utf8);
          } else if (pattern[0] == '\0') {
            rs = -1;
            rl = 0;
            refCode = 1;
          } else {
            regmatch_t rm[2];
            memset(rm, 0, sizeof(rm));
            refCode = taosExecRegexCapturesOptsCharset(str, pattern, 2, rm, 0, opts, utf8);
            rs = -1;
            rl = 0;
            if (refCode == 0 && rm[group].rm_so >= 0) {
              rs = rm[group].rm_so;
              rl = rm[group].rm_eo - rm[group].rm_so;
            }
          }
          EXPECT_EQ(gotCode, refCode);
          if (gotCode == refCode) {
            EXPECT_EQ(gs, rs) << "group " << group;
            EXPECT_EQ(gl, rl) << "group " << group;
          }
        }
      }
      taosRegexMatcherRelease(matcher);
    }
  }

  for (const char *bad : {"(", "[", "*"}) {
    SRegexMatcher *matcher = nullptr;
    int32_t code = taosRegexMatcherAcquire(bad, 0, utf8, &matcher);
    EXPECT_EQ(code, taosCheckRegexCharset(bad, utf8));
    EXPECT_NE(code, TSDB_CODE_SUCCESS);
    EXPECT_EQ(matcher, nullptr);
  }
  EXPECT_EQ(taosRegexMatcherAcquire(nullptr, 0, utf8, nullptr), TSDB_CODE_INVALID_PARA);
}

TEST(regexMatcherTest, regexMatcherEmptyPatternSemantics) {
  void *utf8 = taosConvInit("UTF-8");
  ASSERT_NE(utf8, nullptr);
  SRegexMatcher *matcher = nullptr;
  ASSERT_EQ(taosRegexMatcherAcquire("", 0, utf8, &matcher), TSDB_CODE_SUCCESS);
  ASSERT_NE(matcher, nullptr);
  EXPECT_EQ(taosRegexMatcherMatch(matcher, "ab"), 1);
  // Empty pattern does not compile anything: invalid regex charset still yields the empty semantics.
  regmatch_t match;
  ASSERT_EQ(taosRegexMatcherCaptures(matcher, "ab", 1, &match, 0), TSDB_CODE_SUCCESS);
  EXPECT_EQ(match.rm_so, 0);
  EXPECT_EQ(match.rm_eo, 0);
  int32_t start = -1, len = 7;
  EXPECT_EQ(taosRegexMatcherGroups(matcher, "ab", 0, &start, &len), 1);
  EXPECT_EQ(start, -1);
  EXPECT_EQ(len, 0);
  int32_t groups = 42;
  EXPECT_EQ(taosRegexMatcherGroupCount(matcher, &groups), TSDB_CODE_SUCCESS);
  EXPECT_EQ(groups, 0);
  EXPECT_EQ(taosRegexMatcherMatch(nullptr, "a"), TSDB_CODE_INVALID_PARA);
  EXPECT_EQ(taosRegexMatcherMatch(matcher, nullptr), TSDB_CODE_INVALID_PARA);
  taosRegexMatcherRelease(matcher);
  taosRegexMatcherRelease(nullptr);
}

TEST(regexMatcherTest, regexMatcherCompareValue) {
  void *utf8 = taosConvInit("UTF-8");
  ASSERT_NE(utf8, nullptr);
  SRegexMatcher *matcher = nullptr;
  ASSERT_EQ(taosRegexMatcherAcquire("^dev-[0-9]+$", 0, utf8, &matcher), TSDB_CODE_SUCCESS);

  char value[VARSTR_HEADER_SIZE + 32] = {0};
  const char *text = "dev-42";
  varDataSetLen(value, (int32_t)strlen(text));
  memcpy(varDataVal(value), text, strlen(text));
  int32_t result = -1, refResult = -1;
  ASSERT_EQ(taosRegexMatcherCompareValue(matcher, value, TSDB_DATA_TYPE_VARCHAR, utf8, &result),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(taosCompareRegexCharset(value, TSDB_DATA_TYPE_VARCHAR, value, TSDB_DATA_TYPE_VARCHAR, utf8,
                                   &refResult),
            TSDB_CODE_SUCCESS);
  EXPECT_EQ(result, 0);
  EXPECT_EQ(result, refResult);

  // A varData pattern value is compiled once and matches the value argument semantics.
  SRegexMatcher *fromValue = nullptr;
  ASSERT_EQ(taosRegexMatcherAcquireValue(value, TSDB_DATA_TYPE_VARCHAR, 0, utf8, &fromValue),
            TSDB_CODE_SUCCESS);
  ASSERT_NE(fromValue, nullptr);
  int32_t selfMatch = 1;
  ASSERT_EQ(taosRegexMatcherCompareValue(fromValue, value, TSDB_DATA_TYPE_VARCHAR, utf8, &selfMatch),
            TSDB_CODE_SUCCESS);
  EXPECT_EQ(selfMatch, 0);
  taosRegexMatcherRelease(fromValue);

  int32_t invalid = 0;
  EXPECT_NE(taosRegexMatcherCompareValue(matcher, value, TSDB_DATA_TYPE_JSON, utf8, &invalid),
            TSDB_CODE_SUCCESS);
  EXPECT_EQ(taosRegexMatcherCompareValue(nullptr, value, TSDB_DATA_TYPE_VARCHAR, utf8, &invalid),
            TSDB_CODE_INVALID_PARA);
  taosRegexMatcherRelease(matcher);
}

#ifndef WINDOWS
TEST_F(RegexCharsetTest, regexMatcherSamePatternMultipleHandles) {
  void *utf8 = taosConvInit("UTF-8");
  ASSERT_NE(utf8, nullptr);
  SRegexMatcher *first = nullptr;
  SRegexMatcher *second = nullptr;
  ASSERT_EQ(taosRegexMatcherAcquire("^dev-[0-9]+$", 0, utf8, &first), TSDB_CODE_SUCCESS);
  ASSERT_EQ(taosRegexMatcherAcquire("^dev-[0-9]+$", 0, utf8, &second), TSDB_CODE_SUCCESS);
  ASSERT_NE(first, second);
  for (int i = 0; i < 50; ++i) {
    EXPECT_EQ(taosRegexMatcherMatch(first, "dev-1"), 0);
    EXPECT_EQ(taosRegexMatcherMatch(second, "dev-2"), 0);
    EXPECT_EQ(taosRegexMatcherMatch(first, "nope"), 1);
  }
  taosRegexMatcherRelease(first);
  taosRegexMatcherRelease(second);
}

TEST_F(RegexCharsetTest, regexMatcherSurvivesEvictionAndPoolResize) {
  void *utf8 = taosConvInit("UTF-8");
  ASSERT_NE(utf8, nullptr);
  ASSERT_EQ(taosCheckRegexLocale(utf8), TSDB_CODE_SUCCESS);
  SRegexMatcher *held = nullptr;
  ASSERT_EQ(taosRegexMatcherAcquire("^held-[0-9]+$", 0, utf8, &held), TSDB_CODE_SUCCESS);

  std::atomic<int> failures(0);
  std::atomic<bool> start(false);
  std::vector<std::thread> workers;
  for (int i = 0; i < 4; ++i) {
    workers.emplace_back([&, i]() {
      locale_t original = uselocale((locale_t)0);
      while (!start.load()) std::this_thread::yield();
      for (int j = 0; j < 40; ++j) {
        char pattern[64];
        snprintf(pattern, sizeof(pattern), "^(evict%d_%d)$", i, j % 30);
        SRegexMatcher *m = nullptr;
        if (taosRegexMatcherAcquire(pattern, 0, utf8, &m) != TSDB_CODE_SUCCESS || m == nullptr) {
          ++failures;
          continue;
        }
        if (taosRegexMatcherMatch(m, "x") != 1) ++failures;
        taosRegexMatcherRelease(m);
        if (uselocale((locale_t)0) != original) ++failures;
      }
    });
  }
  start.store(true);
  for (auto &worker : workers) worker.join();
  EXPECT_EQ(failures.load(), 0);
  // The pool may have been evicted and the pool size changed; the held matcher must keep working.
  EXPECT_EQ(taosRegexMatcherMatch(held, "held-7"), 0);
  taosRegexSetPoolSize(3);
  SRegexMatcher *other = nullptr;
  ASSERT_EQ(taosRegexMatcherAcquire("^held-[0-9]+$", 0, utf8, &other), TSDB_CODE_SUCCESS);
  EXPECT_EQ(taosRegexMatcherMatch(other, "held-8"), 0);
  EXPECT_EQ(taosRegexMatcherMatch(held, "held-9"), 0);
  taosRegexMatcherRelease(other);
  taosRegexMatcherRelease(held);
}

struct RegexAcquireCancelProbe {
  void          *charset;
  SRegexMatcher *held;
  int32_t        publishedAtHook;
  int32_t        returnedFromAcquire;
  int32_t        cancelCode;
};

// Clears the engine-wide hook even when a gtest assertion returns early, so no
// later test observes a hook pointing at a discarded stack probe.
struct RegexCancelHookGuard {
  ~RegexCancelHookGuard() { taosRegexMatcherTestSetBeforeCancelRestoreHook(nullptr, nullptr); }
};

static void regexAcquireCancelHook(void *arg) {
  RegexAcquireCancelProbe *probe = (RegexAcquireCancelProbe *)arg;
  probe->publishedAtHook = probe->held != nullptr;
  probe->cancelCode = taosThreadCancel(taosThreadSelf());
}

static void *regexAcquireCancelWorker(void *arg) {
  RegexAcquireCancelProbe *probe = (RegexAcquireCancelProbe *)arg;
  int32_t                  code = taosThreadSetCancelType(PTHREAD_CANCEL_ASYNCHRONOUS, nullptr);
  if (code != 0) {
    probe->publishedAtHook = -1;
    return nullptr;
  }
  // Acquire publishes into probe->held; the hook cancels the thread just before
  // the cancellation guard is restored. glibc delivers the pending asynchronous
  // cancellation while restoring the cancel type inside Acquire; platforms such
  // as Darwin only act at the next cancellation point, so make one explicit.
  (void)taosRegexMatcherAcquire("^cancel-[0-9]+$", 0, probe->charset, &probe->held);
  taosThreadTestCancel();
  probe->returnedFromAcquire = 1;
  return nullptr;
}

TEST_F(RegexCharsetTest, regexMatcherPublishesBeforeCancelRestore) {
  void *utf8 = taosConvInit("UTF-8");
  ASSERT_NE(utf8, nullptr);
  int32_t                 liveBefore = taosRegexMatcherTestLiveCount();
  RegexAcquireCancelProbe probe = {utf8, nullptr, 0, 0, 0};
  RegexMatcherSlotGuard   heldGuard{&probe.held};
  RegexCancelHookGuard    hookGuard;
  taosRegexMatcherTestSetBeforeCancelRestoreHook(regexAcquireCancelHook, &probe);
  TdThread worker;
  int32_t  createCode = taosThreadCreate(&worker, nullptr, regexAcquireCancelWorker, &probe);
  int32_t  joinCode = 0;
  if (createCode == 0) joinCode = taosThreadJoin(worker, nullptr);
  taosRegexMatcherTestSetBeforeCancelRestoreHook(nullptr, nullptr);
  ASSERT_EQ(createCode, 0);
  ASSERT_EQ(joinCode, 0);
  EXPECT_EQ(probe.cancelCode, 0);
  EXPECT_EQ(probe.publishedAtHook, 1);
  EXPECT_EQ(probe.returnedFromAcquire, 0);
  ASSERT_NE(probe.held, nullptr);
  // The caller owns the already published handle after cancellation.
  EXPECT_EQ(taosRegexMatcherMatch(probe.held, "cancel-7"), 0);
  taosRegexMatcherRelease(probe.held);
  probe.held = nullptr;
  EXPECT_EQ(taosRegexMatcherTestLiveCount(), liveBefore);
}
#endif

TEST(regexMatcherTest, regexMatcherGroupIndexLimit) {
  void *utf8 = taosConvInit("UTF-8");
  ASSERT_NE(utf8, nullptr);
  SRegexMatcher         *matcher = nullptr;
  RegexMatcherSlotGuard  matcherGuard{&matcher};
  ASSERT_EQ(taosRegexMatcherAcquire("(a)", 0, utf8, &matcher), TSDB_CODE_SUCCESS);
  ASSERT_NE(matcher, nullptr);
  int32_t start = 7, len = 9;
  EXPECT_EQ(taosRegexMatcherGroups(matcher, "a", TSDB_REGEX_MAX_GROUP_IDX + 1, &start, &len), TSDB_CODE_INVALID_PARA);
  EXPECT_EQ(start, -1);
  EXPECT_EQ(len, 0);
  // The boundary index is accepted and matches the per-call API semantics.
  int32_t gotStart = -5, gotLen = -5;
  int32_t gotCode = taosRegexMatcherGroups(matcher, "a", TSDB_REGEX_MAX_GROUP_IDX, &gotStart, &gotLen);
  int32_t refStart = -5, refLen = -5;
  int32_t refCode = taosExecRegexGroupsCharset("a", "(a)", TSDB_REGEX_MAX_GROUP_IDX, &refStart, &refLen, utf8);
  EXPECT_EQ(gotCode, refCode);
  EXPECT_EQ(gotStart, refStart);
  EXPECT_EQ(gotLen, refLen);

  int32_t        liveBefore = taosRegexMatcherTestLiveCount();
  SRegexMatcher *badMatcher = nullptr;
  EXPECT_NE(taosRegexMatcherAcquire("[", 0, utf8, &badMatcher), TSDB_CODE_SUCCESS);
  EXPECT_EQ(badMatcher, nullptr);
  EXPECT_EQ(taosRegexMatcherTestLiveCount(), liveBefore);
}
