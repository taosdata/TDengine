/*
 * Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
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

// Regression test for the atomic config-file write in tencrypt.c.
//
// taosWriteCfgFile() used to write every caller to the same
// "<filepath>.tmp". When two writers raced (for example mnode.json being
// rewritten while an mnode was created or its role was switched), one writer's
// rename() made the shared temporary name disappear and the other writer
// failed with ENOENT. The same failure path could also delete the temporary
// file another writer was about to rename.
//
// Platform scope: under POSIX every concurrent write must succeed. On Windows
// taosRenameFile() replaces the target through MoveFileTransacted(), and two
// concurrent transactions that modify the same target may return
// ERROR_TRANSACTIONAL_CONFLICT even when each writer owns a distinct temporary
// file. That error is inherent to the target-file transaction, not evidence of
// a shared temporary path, so it is tolerated here; a temporary-file conflict
// (file not found) still counts as a failure on every platform. The final file
// content is checked on all platforms because it proves no write tore or
// interleaved another writer's payload.
//
// CI coverage: registered as the tencryptCfgWriteTest CTest target in this
// directory's CMakeLists.txt. The strict all-writes-succeed assertion applies
// to the POSIX unit-test jobs; the Windows jobs exercise the tolerated
// transaction-conflict path plus the content-integrity assertion.

#include <gtest/gtest.h>

#include <atomic>
#include <string>
#include <thread>
#include <vector>

#include "os.h"
#include "tdef.h"
#include "tencrypt.h"
#include "tglobal.h"

namespace {

// Windows detects that another transaction holds the same target file and
// fails the replacement with ERROR_TRANSACTIONAL_CONFLICT. This is a property
// of MoveFileTransacted() on a shared target, not of the temporary path, so it
// does not indicate the regression this test guards against. Any other
// error, including the file-not-found produced by a shared ".tmp", remains a
// failure.
bool isToleratedConcurrentReplaceError(int32_t code) {
#ifdef WINDOWS
  return code == TAOS_SYSTEM_WINAPI_ERROR(ERROR_TRANSACTIONAL_CONFLICT);
#else
  (void)code;
  return false;
#endif
}

class TencryptCfgWriteTest : public ::testing::Test {
 protected:
  void SetUp() override {
    // Exercise the plaintext branch: no CFG_KEY is configured.
    tsCfgKey[0] = '\0';
    dir_ = std::string(TD_TMP_DIR_PATH) + "tencrypt-cfg-" + std::to_string(taosGetPId()) + "-" +
           std::to_string(taosGetTimestampUs());
    ASSERT_EQ(taosMulMkDir(dir_.c_str()), 0);
    file_ = dir_ + TD_DIRSEP + "mnode.json";
  }

  void TearDown() override {
    taosRemoveDir(dir_.c_str());
    tsCfgKey[0] = '\0';
  }

  std::string dir_;
  std::string file_;
};

TEST_F(TencryptCfgWriteTest, ConcurrentWritesUseDistinctTemporaryFiles) {
  static constexpr int32_t kThreads = 8;
  static constexpr int32_t kWritesPerThread = 100;
  static constexpr int32_t kPadding = 48;

  std::atomic<int32_t> failures{0};
  std::atomic<int32_t> tolerated{0};
  std::atomic<bool>    start{false};
  std::vector<std::thread> threads;
  threads.reserve(kThreads);

  for (int32_t t = 0; t < kThreads; ++t) {
    threads.emplace_back([this, t, &failures, &tolerated, &start, kPadding, kWritesPerThread]() {
      const std::string payload = std::string(kPadding, static_cast<char>('a' + t)) + std::to_string(t);
      while (!start.load(std::memory_order_acquire)) {
        std::this_thread::yield();
      }
      for (int32_t i = 0; i < kWritesPerThread; ++i) {
        int32_t code = taosWriteCfgFile(file_.c_str(), payload.data(), static_cast<int32_t>(payload.size()));
        if (code == 0) {
          continue;
        }
        if (isToleratedConcurrentReplaceError(code)) {
          tolerated.fetch_add(1, std::memory_order_relaxed);
          continue;
        }
        failures.fetch_add(1, std::memory_order_relaxed);
      }
    });
  }

  start.store(true, std::memory_order_release);
  for (auto &th : threads) {
    th.join();
  }

  // A shared ".tmp" makes concurrent writers fail with a missing temporary
  // file on every platform; only the Windows target-file transaction conflict
  // is filtered out above.
  EXPECT_EQ(failures.load(), 0) << "concurrent taosWriteCfgFile() calls must all succeed, except Windows "
                                   "transactional conflicts on the shared target";

  // Record how much of the Windows run depended on the tolerated path. Nothing
  // is tolerated on POSIX, so this stays 0 there.
  RecordProperty("tolerated_transactional_conflicts", static_cast<int32_t>(tolerated.load()));

  // The last completed writer owns the target file. Its payload must be present
  // as a whole: a shared temporary file can tear it or rename a partial buffer.
  TdFilePtr pFile = taosOpenFile(file_.c_str(), TD_FILE_READ);
  ASSERT_NE(pFile, nullptr);

  char    buf[kPadding + 16] = {0};
  int64_t nread = taosReadFile(pFile, buf, sizeof(buf));
  (void)taosCloseFile(&pFile);
  ASSERT_GT(nread, 0);

  const std::string content(buf, static_cast<size_t>(nread));
  ASSERT_EQ(content.size(), static_cast<size_t>(kPadding + 1));

  const char first = content[0];
  ASSERT_GE(first, 'a');
  ASSERT_LT(first, 'a' + kThreads);
  EXPECT_EQ(content, std::string(kPadding, first) + std::to_string(first - 'a'))
      << "target file contains a torn or interleaved payload";
}

}  // namespace
