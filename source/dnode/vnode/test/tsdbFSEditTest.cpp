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

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wwrite-strings"
#pragma GCC diagnostic ignored "-Wunused-function"
#pragma GCC diagnostic ignored "-Wunused-variable"

#include <vnodeInt.h>
#include "tsdbFS2.h"
#include "tsdbFSet2.h"

#pragma GCC diagnostic pop

#include <sys/stat.h>
#include <unistd.h>
#include <string>

// Required stub for builds that reference this symbol via dmRepair linkage.
extern "C" SDmNotifyHandle dmNotifyHdl = {};

// ---------------------------------------------------------------------------
// Test fixture
// ---------------------------------------------------------------------------
//
// Regression test for the ASAN-reported memory leak in tsdbFSEditBegin.
//
// Root cause: when edit_fs (tsdbFSDupState) succeeds but save_fs fails, the
// error path in tsdbFSEditBegin previously did not:
//   1. Clear fSetArrTmp  -> leaked every STFileSet* copy allocated by
//      tsdbFSDupState (ultimately traced to taosMemMalloc in tsdbTFileObjInit).
//   2. Post canEdit back -> any subsequent tsdbFSEditBegin call deadlocked.
//
// The test triggers the failure by pointing the tsdb path to a directory that
// does not exist, so taosWriteCfgFile (called from save_fs) returns an error.
//
class TsdbFSEditBeginTest : public ::testing::Test {
 protected:
  SVnode        vnode_{};
  STsdb         tsdb_{};
  STFileSystem  fs_{};

  void SetUp() override {
    // pTfs = NULL + mounted = false -> vnodeGetPrimaryDir just copies path as-is.
    // Use a path whose tsdb subdir is guaranteed not to exist.
    vnode_.path    = const_cast<char *>("/nonexistent_vnode_base_tsdbFSEditTest");
    vnode_.pTfs    = nullptr;
    vnode_.mounted = false;

    tsdb_.pVnode = &vnode_;
    // name is used as the final path component; the combined path will not
    // exist on any real filesystem.
    snprintf(tsdb_.name, sizeof(tsdb_.name), "tsdb");

    fs_.tsdb = &tsdb_;
    ASSERT_EQ(tsem_init(&fs_.canEdit, 0, 1), 0);
    TARRAY2_INIT(fs_.fSetArr);
    TARRAY2_INIT(fs_.fSetArrTmp);
  }

  void TearDown() override {
    TARRAY2_DESTROY(fs_.fSetArr,    tsdbTFileSetClear);
    TARRAY2_DESTROY(fs_.fSetArrTmp, tsdbTFileSetClear);
    (void)tsem_destroy(&fs_.canEdit);
  }
};

// ---------------------------------------------------------------------------
// Test: failed tsdbFSEditBegin must clear fSetArrTmp and release semaphore
// ---------------------------------------------------------------------------
//
// Scenario:
//   - fSetArr has one STFileSet (no files, no stt levels).
//   - tsdbFSDupState copies it into fSetArrTmp (allocates an STFileSet*).
//   - save_fs fails because the target directory does not exist.
//   - tsdbFSEditBegin must:
//       (a) clear fSetArrTmp (freeing the copied STFileSet*)
//       (b) post canEdit so the next caller is not blocked forever
//
TEST_F(TsdbFSEditBeginTest, FailedSaveFSClearsTmpAndReleaseSemaphore) {
  // Populate fSetArr so tsdbFSDupState has something to copy.
  STFileSet *fset = nullptr;
  ASSERT_EQ(tsdbTFileSetInit(1, &fset), 0);
  ASSERT_EQ(TARRAY2_SORT_INSERT(fs_.fSetArr, fset, tsdbTFileSetCmprFn), 0);

  TFileOpArray opArr;
  TARRAY2_INIT(&opArr);

  // This call goes through edit_fs (tsdbFSDupState succeeds, fSetArrTmp gets
  // one entry) then hits save_fs which fails because the path does not exist.
  int32_t code = tsdbFSEditBegin(&fs_, &opArr, TSDB_FEDIT_COMMIT);

  TARRAY2_DESTROY(&opArr, nullptr);

  // (a) The call must have failed.
  ASSERT_NE(0, code);

  // (b) fSetArrTmp must be empty — no leaked STFileSet* copies.
  ASSERT_EQ(0, TARRAY2_SIZE(fs_.fSetArrTmp));

  // (c) canEdit semaphore must be available again (posted back on failure).
  //     tsem_timewait returns 0 on success (decrements the count).
  ASSERT_EQ(0, tsem_timewait(&fs_.canEdit, 200));

  // Restore semaphore count so TearDown's tsem_destroy works cleanly.
  (void)tsem_post(&fs_.canEdit);
}

// ---------------------------------------------------------------------------
// Test: a second tsdbFSEditBegin call is not blocked after a prior failure
// ---------------------------------------------------------------------------
//
// Without the semaphore fix, canEdit would be stuck at 0 after the first
// failure and the second call would block forever (or deadlock in tests).
//
TEST_F(TsdbFSEditBeginTest, SubsequentEditBeginIsNotBlockedAfterFailure) {
  TFileOpArray opArr;
  TARRAY2_INIT(&opArr);

  // First call — fails (no directory).
  int32_t code1 = tsdbFSEditBegin(&fs_, &opArr, TSDB_FEDIT_COMMIT);
  ASSERT_NE(0, code1);

  // Second call — must also return promptly (not block on the semaphore).
  int32_t code2 = tsdbFSEditBegin(&fs_, &opArr, TSDB_FEDIT_COMMIT);
  ASSERT_NE(0, code2);

  TARRAY2_DESTROY(&opArr, nullptr);

  // Semaphore must still be available after both failures.
  ASSERT_EQ(0, tsem_timewait(&fs_.canEdit, 200));
  (void)tsem_post(&fs_.canEdit);
}

// ---------------------------------------------------------------------------
// Regression test for the STT statis-cache fileset-layout invalidation fix.
//
// Root cause: the STT statis cache (tsdbMergeTree.c, cacheSttStatis=true,
// stream fill_history backfill reader) was keyed only by fset->lastCommit.
// A concurrent STT merge rewrites the same fid's level/file layout in place
// (TSDB_FEDIT_MERGE) without bumping lastCommit, so a reader opened after the
// merge could reuse a cache entry describing the *old* layout and index it
// with the *new* (levelIdx, fileIdx), going out of bounds and returning
// TSDB_CODE_INVALID_PARA -- which caused mnode to stop the whole stream.
//
// Fix: STFileSet.lastEdit is a version bumped by edit_fs() for *every*
// EFEditT (not just COMMIT), so the statis cache's validity check (now keyed
// on lastEdit) correctly detects the post-merge layout change.
//
// This fixture drives the real tsdbFSEditBegin()/edit_fs() path (unlike
// TsdbFSEditBeginTest above, which deliberately fails save_fs) by pointing
// the tsdb at a real, writable temporary directory.
// ---------------------------------------------------------------------------
class TsdbFSEditLastEditTest : public ::testing::Test {
 protected:
  SVnode       vnode_{};
  STsdb        tsdb_{};
  STFileSystem fs_{};
  std::string  path_;

  void SetUp() override {
    char tmpl[] = "/tmp/tsdb-fs-edit-lastedit-XXXXXX";
    ASSERT_NE(nullptr, mkdtemp(tmpl));
    path_ = tmpl;

    vnode_.path    = const_cast<char *>(path_.c_str());
    vnode_.pTfs    = nullptr;
    vnode_.mounted = false;

    tsdb_.pVnode = &vnode_;
    snprintf(tsdb_.name, sizeof(tsdb_.name), "tsdb");

    // save_fs() writes "<vnode_.path>/<tsdb_.name>/current.{c,m}.json" -- the
    // subdirectory must exist for this to be the *successful* edit path,
    // unlike TsdbFSEditBeginTest's deliberately-missing-directory setup.
    std::string tsdbDir = path_ + "/tsdb";
    ASSERT_EQ(0, mkdir(tsdbDir.c_str(), 0755));

    fs_.tsdb = &tsdb_;
    ASSERT_EQ(tsem_init(&fs_.canEdit, 0, 1), 0);
    TARRAY2_INIT(fs_.fSetArr);
    TARRAY2_INIT(fs_.fSetArrTmp);
  }

  void TearDown() override {
    TARRAY2_DESTROY(fs_.fSetArr, tsdbTFileSetClear);
    TARRAY2_DESTROY(fs_.fSetArrTmp, tsdbTFileSetClear);
    (void)tsem_destroy(&fs_.canEdit);
    taosRemoveDir(path_.c_str());
  }

  // One CREATE op for an STT file at (fid, level, cid) -- enough for
  // tsdbTFileSetEdit() to grow fset->lvlArr without needing a real file on
  // disk (edit_fs only mutates in-memory STFileSet state).
  STFileOp sttCreateOp(int32_t fid, int32_t level, int64_t cid) {
    STFileOp op{};
    op.optype       = TSDB_FOP_CREATE;
    op.fid          = fid;
    op.nf.type      = TSDB_FTYPE_STT;
    op.nf.fid       = fid;
    op.nf.cid       = cid;
    op.nf.stt[0].level = level;
    return op;
  }
};

TEST_F(TsdbFSEditLastEditTest, MergeBumpsLastEditEvenThoughLastCommitIsUnchanged) {
  // First edit: TSDB_FEDIT_COMMIT creates one STT file at level 0.
  TFileOpArray commitOps;
  TARRAY2_INIT(&commitOps);
  STFileOp commitOp = sttCreateOp(1, 0, 11);
  ASSERT_EQ(0, TARRAY2_APPEND(&commitOps, commitOp));
  ASSERT_EQ(0, tsdbFSEditBegin(&fs_, &commitOps, TSDB_FEDIT_COMMIT));
  ASSERT_EQ(0, tsdbFSEditCommit(&fs_));
  TARRAY2_DESTROY(&commitOps, nullptr);

  ASSERT_EQ(1, TARRAY2_SIZE(fs_.fSetArr));
  STFileSet *fset = TARRAY2_FIRST(fs_.fSetArr);
  const int64_t lastCommitAfterCommit = fset->lastCommit;
  const int64_t lastEditAfterCommit   = fset->lastEdit;
  const int32_t numOfLevelsAfterCommit = TARRAY2_SIZE(fset->lvlArr);
  ASSERT_GT(lastEditAfterCommit, 0);
  ASSERT_GT(lastCommitAfterCommit, 0);

  // Second edit: TSDB_FEDIT_MERGE rewrites the same fid's layout in place --
  // remove the level-0 file, add a level-1 file. This is the exact shape of
  // a real STT merge: same fid, different (level, file-count) layout.
  TFileOpArray mergeOps;
  TARRAY2_INIT(&mergeOps);
  STFileOp removeOp{};
  removeOp.optype = TSDB_FOP_REMOVE;
  removeOp.fid    = 1;
  removeOp.of     = fset->lvlArr->data[0]->fobjArr->data[0]->f[0];
  ASSERT_EQ(0, TARRAY2_APPEND(&mergeOps, removeOp));
  STFileOp addOp = sttCreateOp(1, 1, 21);
  ASSERT_EQ(0, TARRAY2_APPEND(&mergeOps, addOp));
  ASSERT_EQ(0, tsdbFSEditBegin(&fs_, &mergeOps, TSDB_FEDIT_MERGE));
  ASSERT_EQ(0, tsdbFSEditCommit(&fs_));
  TARRAY2_DESTROY(&mergeOps, nullptr);

  ASSERT_EQ(1, TARRAY2_SIZE(fs_.fSetArr));
  fset = TARRAY2_FIRST(fs_.fSetArr);

  // The layout did change (merge moved the file from level 0 to level 1).
  EXPECT_EQ(1, TARRAY2_SIZE(fset->lvlArr));
  EXPECT_EQ(1, fset->lvlArr->data[0]->level);

  // This is the regression this fix closes: TSDB_FEDIT_MERGE must NOT leave
  // lastCommit as the only indicator of fileset staleness. Before the fix,
  // lastCommit was untouched by MERGE, so a cache keyed on lastCommit would
  // have wrongly looked valid here.
  EXPECT_EQ(lastCommitAfterCommit, fset->lastCommit)
      << "sanity check: TSDB_FEDIT_MERGE must not touch lastCommit, "
         "otherwise this test is not exercising the bug this fix closes";

  // lastEdit, by contrast, must have advanced -- this is what the STT statis
  // cache now keys its validity check on.
  EXPECT_GT(fset->lastEdit, lastEditAfterCommit);
}

TEST_F(TsdbFSEditLastEditTest, EveryEditTypeBumpsLastEditStrictlyMonotonically) {
  const EFEditT etypes[] = {TSDB_FEDIT_COMMIT, TSDB_FEDIT_MERGE, TSDB_FEDIT_COMPACT, TSDB_FEDIT_SSMIGRATE};
  int64_t       previousLastEdit = 0;
  const int32_t fid = 1;  // same fileset across edit types; each edit just adds another STT file

  for (size_t i = 0; i < sizeof(etypes) / sizeof(etypes[0]); ++i) {
    TFileOpArray ops;
    TARRAY2_INIT(&ops);
    STFileOp op = sttCreateOp(fid, 0, 10 + static_cast<int64_t>(i));
    ASSERT_EQ(0, TARRAY2_APPEND(&ops, op));
    ASSERT_EQ(0, tsdbFSEditBegin(&fs_, &ops, etypes[i]));
    ASSERT_EQ(0, tsdbFSEditCommit(&fs_));
    TARRAY2_DESTROY(&ops, nullptr);

    ASSERT_EQ(1, TARRAY2_SIZE(fs_.fSetArr));
    STFileSet *fset = TARRAY2_FIRST(fs_.fSetArr);
    EXPECT_EQ(fid, fset->fid);
    EXPECT_GT(fset->lastEdit, previousLastEdit)
        << "edit type " << static_cast<int>(etypes[i]) << " did not strictly advance lastEdit";
    previousLastEdit = fset->lastEdit;
  }
}

TEST_F(TsdbFSEditLastEditTest, LastEditSurvivesJsonRoundTrip) {
  TFileOpArray ops;
  TARRAY2_INIT(&ops);
  STFileOp op = sttCreateOp(1, 0, 11);
  ASSERT_EQ(0, TARRAY2_APPEND(&ops, op));
  ASSERT_EQ(0, tsdbFSEditBegin(&fs_, &ops, TSDB_FEDIT_MERGE));
  ASSERT_EQ(0, tsdbFSEditCommit(&fs_));
  TARRAY2_DESTROY(&ops, nullptr);

  ASSERT_EQ(1, TARRAY2_SIZE(fs_.fSetArr));
  STFileSet *fset = TARRAY2_FIRST(fs_.fSetArr);
  ASSERT_GT(fset->lastEdit, 0);

  cJSON *json = cJSON_CreateObject();
  ASSERT_NE(nullptr, json);
  ASSERT_EQ(0, tsdbTFileSetToJson(fset, json));

  STFileSet *restored = nullptr;
  ASSERT_EQ(0, tsdbJsonToTFileSet(&tsdb_, json, &restored));
  EXPECT_EQ(fset->lastEdit, restored->lastEdit);
  tsdbTFileSetClear(&restored);
  cJSON_Delete(json);
}

TEST_F(TsdbFSEditLastEditTest, MissingLastEditFieldDefaultsToZero) {
  // Simulates loading a fileset persisted by a version of taosd that
  // predates this field: the JSON simply does not have "last edit".
  cJSON *json = cJSON_CreateObject();
  ASSERT_NE(nullptr, json);
  ASSERT_NE(nullptr, cJSON_AddNumberToObject(json, "fid", 1));
  ASSERT_NE(nullptr, cJSON_AddArrayToObject(json, "stt lvl"));

  STFileSet *restored = nullptr;
  ASSERT_EQ(0, tsdbJsonToTFileSet(&tsdb_, json, &restored));
  EXPECT_EQ(0, restored->lastEdit);
  tsdbTFileSetClear(&restored);
  cJSON_Delete(json);
}

TEST(TsdbSsMigrateHardening, KeyBasename) {
  EXPECT_STREQ(tsdbSsKeyBasename("vnode2/f1/v2f1ver1.m1.head"), "v2f1ver1.m1.head");
  EXPECT_EQ(tsdbSsKeyBasename("noslash.head"), nullptr);
  EXPECT_EQ(tsdbSsKeyBasename("vnode2/f1/"), nullptr);
  EXPECT_EQ(tsdbSsKeyBasename(nullptr), nullptr);
#ifdef WINDOWS
  // the fs backend joins the '/' prefix and the name with the local separator
  EXPECT_STREQ(tsdbSsKeyBasename("vnode2/f1/\\v2f1ver1.m1.head"), "v2f1ver1.m1.head");
  EXPECT_EQ(tsdbSsKeyBasename("vnode2/f1\\"), nullptr);
#endif
}

TEST(TsdbSsMigrateHardening, ValidateRemoteFset) {
  EXPECT_EQ(tsdbValidateRemoteFset(nullptr, 1), TSDB_CODE_INVALID_PARA);

  STFileSet fset = {};
  fset.fid = 5;
  // no files at all
  EXPECT_EQ(tsdbValidateRemoteFset(&fset, 5), TSDB_CODE_FILE_CORRUPTED);

  STFileObj data = {}, head = {}, sma = {};
  fset.farr[TSDB_FTYPE_DATA] = &data;
  EXPECT_EQ(tsdbValidateRemoteFset(&fset, 5), TSDB_CODE_FILE_CORRUPTED);  // head and sma missing
  fset.farr[TSDB_FTYPE_HEAD] = &head;
  EXPECT_EQ(tsdbValidateRemoteFset(&fset, 5), TSDB_CODE_FILE_CORRUPTED);  // sma missing
  fset.farr[TSDB_FTYPE_SMA] = &sma;
  EXPECT_EQ(tsdbValidateRemoteFset(&fset, 5), TSDB_CODE_SUCCESS);
  EXPECT_EQ(tsdbValidateRemoteFset(&fset, 6), TSDB_CODE_FILE_CORRUPTED);  // fid mismatch
}

int main(int argc, char **argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}

#else

int main(int argc, char **argv) { return 0; }

#endif  // LINUX
