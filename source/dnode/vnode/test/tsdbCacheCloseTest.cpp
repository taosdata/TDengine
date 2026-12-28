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
#include <tmsg.h>

#include <cstring>
#include <string>
#include <sys/stat.h>

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wwrite-strings"
#pragma GCC diagnostic ignored "-Wunused-function"
#pragma GCC diagnostic ignored "-Wunused-variable"
#pragma GCC diagnostic ignored "-Wsign-compare"

// vnode meta layer expects this global in some builds; unit tests provide a stub.
SDmNotifyHandle dmNotifyHdl = {};

#include "tsdb.h"

// ---------------------------------------------------------------------------
// Regression test for the shared-storage vnode close path:
//
//   tsdbOpenCache() (with tsSsEnabled) creates bcache + page cache and
//   initializes pTsdb->bMutex / pTsdb->pgMutex; tsdbCloseCache() closes both
//   caches via tsdbCloseBCache() and tsdbClosePgCache().
//
//   tsdbClosePgCache() used to destroy pTsdb->bMutex instead of
//   pTsdb->pgMutex, so closing a vnode under shared storage destroyed bMutex
//   twice and left pgMutex un-destroyed.
//
// The test intercepts taosThreadMutexDestroy through the linker wrap option
// (-Wl,--wrap=taosThreadMutexDestroy) to count destroys per mutex address.
// ---------------------------------------------------------------------------

extern "C" int32_t __real_taosThreadMutexDestroy(TdThreadMutex *mutex);

namespace {
typedef struct {
  const void *addr;
  int         count;
} SDestroyRec;

SDestroyRec gDestroyed[64];
int          gDestroyedN = 0;

int destroyCount(const void *addr) {
  for (int i = 0; i < gDestroyedN; ++i) {
    if (gDestroyed[i].addr == addr) {
      return gDestroyed[i].count;
    }
  }
  return 0;
}

void resetDestroyRecords() {
  gDestroyedN = 0;
  memset(gDestroyed, 0, sizeof(gDestroyed));
}
}  // namespace

extern "C" int32_t __wrap_taosThreadMutexDestroy(TdThreadMutex *mutex) {
  const void *addr = (const void *)mutex;
  for (int i = 0; i < gDestroyedN; ++i) {
    if (gDestroyed[i].addr == addr) {
      gDestroyed[i].count++;
      return __real_taosThreadMutexDestroy(mutex);
    }
  }
  if (gDestroyedN < (int)(sizeof(gDestroyed) / sizeof(gDestroyed[0]))) {
    gDestroyed[gDestroyedN].addr = addr;
    gDestroyed[gDestroyedN].count = 1;
    gDestroyedN++;
  }
  return __real_taosThreadMutexDestroy(mutex);
}

int main(int argc, char **argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}

class TsdbCacheCloseTest : public ::testing::Test {
 protected:
  SVnode      vnode_{};
  STsdb       tsdb_{};
  std::string path_;

  int32_t savedSsEnabled_ = 0;
  int32_t savedBlockSize_ = 0;
  int32_t savedBlockCacheSize_ = 0;
  int32_t savedPageCacheSize_ = 0;

  void SetUp() override {
    char tmpl[] = "/tmp/tsdb-cache-close-XXXXXX";
    char *dir = mkdtemp(tmpl);
    ASSERT_NE(nullptr, dir);
    path_ = dir;

    vnode_.path = const_cast<char *>(path_.c_str());
    vnode_.pTfs = nullptr;
    vnode_.mounted = false;
    vnode_.diskPrimary = 0;
    vnode_.config.tsdbPageSize = 4096;
    vnode_.config.cacheLastSize = 1;        // MB
    vnode_.config.cacheLastShardBits = -1;  // auto

    tsdb_.pVnode = &vnode_;
    snprintf(tsdb_.name, sizeof(tsdb_.name), "tsdb");

    // tsdbGetRocksPath() builds "<vnode path>/<tsdb name>/cache.rdb"; the
    // directory must exist before rocksdb_open() runs.
    std::string tsdbDir = path_ + "/tsdb";
    ASSERT_EQ(0, mkdir(tsdbDir.c_str(), 0755));

    resetDestroyRecords();

    savedSsEnabled_ = tsSsEnabled;
    savedBlockSize_ = tsSsBlockSize;
    savedBlockCacheSize_ = tsSsBlockCacheSize;
    savedPageCacheSize_ = tsSsPageCacheSize;
  }

  void TearDown() override {
    tsSsEnabled = savedSsEnabled_;
    tsSsBlockSize = savedBlockSize_;
    tsSsBlockCacheSize = savedBlockCacheSize_;
    tsSsPageCacheSize = savedPageCacheSize_;
    if (!path_.empty()) {
      taosRemoveDir(path_.c_str());
    }
  }
};

TEST_F(TsdbCacheCloseTest, CloseDestroysBMutexAndPgMutexExactlyOnce) {
#ifdef USE_SHARED_STORAGE
  tsSsEnabled = 1;
  tsSsBlockSize = 1;        // clamped to 1024 by tsdbOpenBCache
  tsSsBlockCacheSize = 1;
  tsSsPageCacheSize = 4;

  ASSERT_EQ(0, tsdbOpenCache(&tsdb_));
  ASSERT_NE(nullptr, tsdb_.bCache);
  ASSERT_NE(nullptr, tsdb_.pgCache);

  tsdbCloseCache(&tsdb_);

  // Each mutex belongs to one cache and must be destroyed exactly once.
  EXPECT_EQ(1, destroyCount((const void *)&tsdb_.bMutex));
  EXPECT_EQ(1, destroyCount((const void *)&tsdb_.pgMutex));
#else
  GTEST_SKIP() << "USE_SHARED_STORAGE is not enabled in this build";
#endif
}
#endif  // LINUX