/*
 * Copyright (c) 2021 TAOS Data, Inc. <jhtao@taosdata.com>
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
#include <cstring>
#include <iostream>
#include <queue>
#include <thread>
#include <vector>
#include <atomic>
#include <fstream>

#include "walInt.h"
#include "tglobal.h"

const char*  ranStr = "tvapq02tcp";
const int    ranStrLen = strlen(ranStr);
SWalSyncInfo syncMeta = {0};

class WalCleanEnv : public ::testing::Test {
 protected:
  static void SetUpTestCase() {
    int code = walInit(NULL);
    ASSERT(code == 0);
  }

  static void TearDownTestCase() { walCleanUp(); }

  void SetUp() override {
    taosRemoveDir(pathName);
    SWalCfg* pCfg = (SWalCfg*)taosMemoryMalloc(sizeof(SWalCfg));
    memset(pCfg, 0, sizeof(SWalCfg));
    pCfg->rollPeriod = -1;
    pCfg->segSize = -1;
    pCfg->retentionPeriod = 0;
    pCfg->retentionSize = 0;
    pCfg->level = TAOS_WAL_FSYNC;
    pWal = walOpen(pathName, pCfg);
    taosMemoryFree(pCfg);
    ASSERT(pWal != NULL);
  }

  void TearDown() override {
    walClose(pWal);
    pWal = NULL;
  }

  SWal*       pWal = NULL;
  const char* pathName = TD_TMP_DIR_PATH "wal_test";
};

class WalCleanDeleteEnv : public ::testing::Test {
 protected:
  static void SetUpTestCase() {
    int code = walInit(NULL);
    ASSERT(code == 0);
  }

  static void TearDownTestCase() { walCleanUp(); }

  void SetUp() override {
    taosRemoveDir(pathName);
    SWalCfg* pCfg = (SWalCfg*)taosMemoryMalloc(sizeof(SWalCfg));
    memset(pCfg, 0, sizeof(SWalCfg));
    pCfg->retentionPeriod = 0;
    pCfg->retentionSize = 0;
    pCfg->level = TAOS_WAL_FSYNC;
    pWal = walOpen(pathName, pCfg);
    taosMemoryFree(pCfg);
    ASSERT(pWal != NULL);
  }

  void TearDown() override {
    walClose(pWal);
    pWal = NULL;
  }

  SWal*       pWal = NULL;
  const char* pathName = TD_TMP_DIR_PATH "wal_test";
};

class WalKeepEnv : public ::testing::Test {
 protected:
  static void SetUpTestCase() {
    int code = walInit(NULL);
    ASSERT(code == 0);
  }

  static void TearDownTestCase() { walCleanUp(); }

  void walResetEnv() {
    TearDown();
    taosRemoveDir(pathName);
    SetUp();
  }

  void SetUp() override {
    SWalCfg* pCfg = (SWalCfg*)taosMemoryMalloc(sizeof(SWalCfg));
    memset(pCfg, 0, sizeof(SWalCfg));
    pCfg->rollPeriod = -1;
    pCfg->segSize = -1;
    pCfg->retentionPeriod = 0;
    pCfg->retentionSize = 0;
    pCfg->level = TAOS_WAL_FSYNC;
    taosSetSkipKeyCheckMode();
    pWal = walOpen(pathName, pCfg);
    taosMemoryFree(pCfg);
    ASSERT(pWal != NULL);
  }

  void TearDown() override {
    if (pWal != NULL) {
      walClose(pWal);
      pWal = NULL;
    }
  }

  SWal*       pWal = NULL;
  const char* pathName = TD_TMP_DIR_PATH "wal_test";
};

class WalRetentionEnv : public ::testing::Test {
 protected:
  static void SetUpTestCase() {
    int code = walInit(NULL);
    ASSERT(code == 0);
  }

  static void TearDownTestCase() { walCleanUp(); }

  void walResetEnv() {
    TearDown();
    taosRemoveDir(pathName);
    SetUp();
  }

  void SetUp() override {
    SWalCfg cfg = {0};
    cfg.rollPeriod = -1;
    cfg.segSize = -1;
    cfg.committed = -1;
    cfg.retentionPeriod = -1;
    cfg.retentionSize = 0;
    cfg.rollPeriod = 0;
    cfg.vgId = 0;
    cfg.level = TAOS_WAL_FSYNC;
    pWal = walOpen(pathName, &cfg);
    ASSERT(pWal != NULL);
  }

  void TearDown() override {
    walClose(pWal);
    pWal = NULL;
  }

  SWal*       pWal = NULL;
  const char* pathName = TD_TMP_DIR_PATH "wal_test";
};

class WalSkipLevel : public ::testing::Test {
 protected:
  static void SetUpTestCase() {
    int code = walInit(NULL);
    ASSERT(code == 0);
  }

  static void TearDownTestCase() { walCleanUp(); }

  void walResetEnv() {
    TearDown();
    taosRemoveDir(pathName);
    SetUp();
  }

  void SetUp() override {
    SWalCfg cfg = {0};
    cfg.rollPeriod = -1;
    cfg.segSize = -1;
    cfg.committed = -1;
    cfg.retentionPeriod = -1;
    cfg.retentionSize = 0;
    cfg.rollPeriod = 0;
    cfg.vgId = 1;
    cfg.level = TAOS_WAL_SKIP;
    pWal = walOpen(pathName, &cfg);
    ASSERT(pWal != NULL);
  }

  void TearDown() override {
    walClose(pWal);
    pWal = NULL;
  }

  SWal*       pWal = NULL;
  const char* pathName = TD_TMP_DIR_PATH "wal_test";
};

class WalEncrypted : public ::testing::Test {
 protected:
  static void SetUpTestCase() {
    int code = walInit(NULL);
    ASSERT(code == 0);
  }

  static void TearDownTestCase() { walCleanUp(); }

  void walResetEnv() {
    TearDown();
    taosRemoveDir(pathName);
    SetUp();
  }

  void SetUp() override {
    SWalCfg cfg = {0};
    cfg.rollPeriod = -1;
    cfg.segSize = -1;
    cfg.committed = -1;
    cfg.retentionPeriod = -1;
    cfg.retentionSize = 0;
    cfg.rollPeriod = 0;
    cfg.vgId = 0;
    cfg.level = TAOS_WAL_FSYNC;
    cfg.encryptAlgr = 1;
    pWal = walOpen(pathName, &cfg);
    ASSERT(pWal != NULL);
  }

  void TearDown() override {
    walClose(pWal);
    pWal = NULL;
  }

  SWal*       pWal = NULL;
  const char* pathName = TD_TMP_DIR_PATH "wal_test";
};

TEST_F(WalCleanEnv, createNew) {
  walRollFileInfo(pWal);
  ASSERT(pWal->fileInfoSet != NULL);
  ASSERT_EQ(pWal->fileInfoSet->size, 1);
  SWalFileInfo* pInfo = (SWalFileInfo*)taosArrayGetLast(pWal->fileInfoSet);
  ASSERT_EQ(pInfo->firstVer, 0);
  ASSERT_EQ(pInfo->lastVer, -1);
  ASSERT_EQ(pInfo->closeTs, -1);
  ASSERT_EQ(pInfo->fileSize, 0);
}

TEST_F(WalCleanEnv, serialize) {
  int code = walRollFileInfo(pWal);
  ASSERT(code == 0);
  ASSERT(pWal->fileInfoSet != NULL);

  code = walRollFileInfo(pWal);
  ASSERT(code == 0);
  code = walRollFileInfo(pWal);
  ASSERT(code == 0);
  code = walRollFileInfo(pWal);
  ASSERT(code == 0);
  code = walRollFileInfo(pWal);
  ASSERT(code == 0);
  code = walRollFileInfo(pWal);
  ASSERT(code == 0);
  char* ss = NULL;
  code = walMetaSerialize(pWal, &ss);
  ASSERT(code == 0);
  printf("%s\n", ss);
  taosMemoryFree(ss);
  code = walSaveMeta(pWal);
  ASSERT(code == 0);
}

TEST_F(WalCleanEnv, removeOldMeta) {
  int code = walRollFileInfo(pWal);
  ASSERT(code == 0);
  ASSERT(pWal->fileInfoSet != NULL);
  code = walSaveMeta(pWal);
  ASSERT(code == 0);
  code = walRollFileInfo(pWal);
  ASSERT(code == 0);
  code = walSaveMeta(pWal);
  ASSERT(code == 0);
}

TEST_F(WalKeepEnv, readOldMeta) {
  walResetEnv();
  int code;

  syncMeta.isWeek = -1;
  syncMeta.seqNum = UINT64_MAX;
  syncMeta.term = UINT64_MAX;

  for (int i = 0; i < 10; i++) {
    code = walAppendLog(pWal, i, i + 1, syncMeta, (void*)ranStr, ranStrLen, 0, NULL);
    ASSERT_EQ(code, 0);
    ASSERT_EQ(pWal->vers.lastVer, i);
    code = walAppendLog(pWal, i + 2, i, syncMeta, (void*)ranStr, ranStrLen, 0, NULL);
    ASSERT_EQ(code, TSDB_CODE_WAL_INVALID_VER);
    ASSERT_EQ(pWal->vers.lastVer, i);
  }
  char* oldss = NULL;
  code = walMetaSerialize(pWal, &oldss);
  ASSERT(code == 0);

  TearDown();
  SetUp();

  ASSERT_EQ(pWal->vers.firstVer, 0);
  ASSERT_EQ(pWal->vers.lastVer, 9);

  char* newss = NULL;
  code = walMetaSerialize(pWal, &newss);
  ASSERT(code == 0);

  int len = strlen(oldss);
  ASSERT_EQ(len, strlen(newss));
  for (int i = 0; i < len; i++) {
    EXPECT_EQ(oldss[i], newss[i]);
  }
  taosMemoryFree(oldss);
  taosMemoryFree(newss);
}

TEST_F(WalCleanEnv, write) {
  int code;
  for (int i = 0; i < 10; i++) {
    code = walAppendLog(pWal, i, i + 1, syncMeta, (void*)ranStr, ranStrLen, 0, NULL);
    ASSERT_EQ(code, 0);
    ASSERT_EQ(pWal->vers.lastVer, i);
    code = walAppendLog(pWal, i + 2, i, syncMeta, (void*)ranStr, ranStrLen, 0, NULL);
    ASSERT_EQ(code, TSDB_CODE_WAL_INVALID_VER);
    ASSERT_EQ(pWal->vers.lastVer, i);
  }
  code = walSaveMeta(pWal);
  ASSERT_EQ(code, 0);
}

TEST_F(WalCleanEnv, inspectRejectsCorruptionInsideSnapshot) {
  struct EncryptStatusGuard {
    int32_t saved = tsEncryptKeysStatus;
    ~EncryptStatusGuard() { tsEncryptKeysStatus = saved; }
  } guard;
  tsEncryptKeysStatus = TSDB_ENCRYPT_KEY_STAT_NOT_EXIST;
  for (int64_t index = 0; index < 30; ++index) {
    ASSERT_EQ(walAppendLog(pWal, index, 1, syncMeta, (void*)ranStr, ranStrLen, 0, NULL), 0);
  }
  ASSERT_EQ(walCommit(pWal, 29), 0);
  ASSERT_EQ(walSaveMeta(pWal), 0);
  walClose(pWal);
  pWal = NULL;
  SWalInspectOption option = {};
  option.path = pathName;
  option.cfg.vgId = 1;
  option.snapshotIndex = 29;
  option.snapshotTerm = syncMeta.term;
  option.inspectAllRecords = true;
  SWalInspectResult result = {};
  ASSERT_EQ(walInspect(&option, &result), 0);
  std::string metaPath = std::string(pathName) + "/meta-ver2";
  std::string meta;
  {
    std::ifstream input(metaPath, std::ios::binary);
    ASSERT_TRUE(input.is_open());
    meta.assign(std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>());
  }
  size_t createTs = meta.find("\"createTs\"");
  ASSERT_NE(createTs, std::string::npos);
  size_t createValue = meta.find(':', createTs);
  ASSERT_NE(createValue, std::string::npos);
  size_t createEnd = meta.find_first_of(",}", createValue + 1);
  ASSERT_NE(createEnd, std::string::npos);
  std::string originalCreateValue = meta.substr(createValue + 1, createEnd - createValue - 1);
  meta.replace(createValue + 1, createEnd - createValue - 1, "\"invalid\"");
  {
    std::ofstream output(metaPath, std::ios::binary | std::ios::trunc);
    output.write(meta.data(), meta.size());
  }
  EXPECT_NE(walInspect(&option, &result), 0);
  meta.replace(createValue + 1, std::string("\"invalid\"").size(), originalCreateValue);
  {
    std::ofstream output(metaPath, std::ios::binary | std::ios::trunc);
    output.write(meta.data(), meta.size());
  }
  ASSERT_EQ(walInspect(&option, &result), 0);
  std::string idxPath = std::string(pathName) + "/00000000000000000000.idx";
  std::string logPath = std::string(pathName) + "/00000000000000000000.log";
  for (int64_t slot : {int64_t{0}, int64_t{5}}) {
    SWalIdxEntry original = {};
    {
      std::fstream idx(idxPath, std::ios::binary | std::ios::in | std::ios::out);
      ASSERT_TRUE(idx.is_open());
      idx.seekg(slot * sizeof(SWalIdxEntry));
      idx.read(reinterpret_cast<char*>(&original), sizeof(original));
      ASSERT_TRUE(idx.good());
      SWalIdxEntry damaged = original;
      ++damaged.offset;
      idx.seekp(slot * sizeof(SWalIdxEntry));
      idx.write(reinterpret_cast<const char*>(&damaged), sizeof(damaged));
      ASSERT_TRUE(idx.good());
    }
    EXPECT_EQ(walInspect(&option, &result), TSDB_CODE_WAL_FILE_CORRUPTED);
    {
      std::fstream idx(idxPath, std::ios::binary | std::ios::in | std::ios::out);
      ASSERT_TRUE(idx.is_open());
      idx.seekp(slot * sizeof(SWalIdxEntry));
      idx.write(reinterpret_cast<const char*>(&original), sizeof(original));
      ASSERT_TRUE(idx.good());
    }
    ASSERT_EQ(walInspect(&option, &result), 0);
  }
  SWalIdxEntry middle = {};
  {
    std::ifstream idx(idxPath, std::ios::binary);
    ASSERT_TRUE(idx.is_open());
    idx.seekg(5 * sizeof(SWalIdxEntry));
    idx.read(reinterpret_cast<char*>(&middle), sizeof(middle));
    ASSERT_TRUE(idx.good());
  }
  for (int64_t offset : {middle.offset, middle.offset + (int64_t)sizeof(SWalCkHead)}) {
    char original = 0;
    {
      std::fstream log(logPath, std::ios::binary | std::ios::in | std::ios::out);
      ASSERT_TRUE(log.is_open());
      log.seekg(offset);
      log.read(&original, 1);
      ASSERT_TRUE(log.good());
      char damaged = original ^ 1;
      log.seekp(offset);
      log.write(&damaged, 1);
    }
    EXPECT_NE(walInspect(&option, &result), 0);
    {
      std::fstream log(logPath, std::ios::binary | std::ios::in | std::ios::out);
      ASSERT_TRUE(log.is_open());
      log.seekp(offset);
      log.write(&original, 1);
    }
    ASSERT_EQ(walInspect(&option, &result), 0);
  }
  {
    std::fstream idx(idxPath, std::ios::binary | std::ios::in | std::ios::out);
    ASSERT_TRUE(idx.is_open());
    idx.seekp(5 * sizeof(SWalIdxEntry));
    int64_t invalidVersion = 999;
    idx.write(reinterpret_cast<const char*>(&invalidVersion), sizeof(invalidVersion));
  }
  EXPECT_NE(walInspect(&option, &result), 0);
  SWalCfg cfg = {};
  cfg.rollPeriod = -1;
  cfg.segSize = -1;
  cfg.level = TAOS_WAL_FSYNC;
  pWal = walOpen(pathName, &cfg);
  ASSERT_NE(pWal, nullptr);
}

TEST_F(WalCleanEnv, strictInspectionRejectsMissingWal) {
  SWalInspectOption option = {};
  option.path = TD_TMP_DIR_PATH "wal_inspect_absent";
  option.snapshotIndex = 10;
  option.snapshotTerm = 1;
  option.inspectAllRecords = true;
  taosRemoveDir(option.path);
  SWalInspectResult result = {};
  EXPECT_EQ(walInspect(&option, &result), TSDB_CODE_WAL_FILE_CORRUPTED);
  taosRemoveDir(option.path);
}

TEST_F(WalCleanEnv, rollback) {
  int code;
  for (int i = 0; i < 10; i++) {
    code = walAppendLog(pWal, i, i + 1, syncMeta, (void*)ranStr, ranStrLen, 0, NULL);
    ASSERT_EQ(code, 0);
    ASSERT_EQ(pWal->vers.lastVer, i);
  }
  code = walRollback(pWal, 12);
  ASSERT_NE(code, 0);
  ASSERT_EQ(pWal->vers.lastVer, 9);
  code = walRollback(pWal, 9);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(pWal->vers.lastVer, 8);
  code = walRollback(pWal, 5);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(pWal->vers.lastVer, 4);
  code = walRollback(pWal, 3);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(pWal->vers.lastVer, 2);
  code = walSaveMeta(pWal);
  ASSERT_EQ(code, 0);
}

TEST_F(WalCleanEnv, rollbackMultiFile) {
  int code;
  for (int i = 0; i < 10; i++) {
    code = walAppendLog(pWal, i, i + 1, syncMeta, (void*)ranStr, ranStrLen, 0, NULL);
    ASSERT_EQ(code, 0);
    ASSERT_EQ(pWal->vers.lastVer, i);
    if (i == 5) {
      walBeginSnapshot(pWal, i, 0);
      walEndSnapshot(pWal, false);
    }
  }
  code = walRollback(pWal, 12);
  ASSERT_NE(code, 0);
  ASSERT_EQ(pWal->vers.lastVer, 9);
  code = walRollback(pWal, 9);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(pWal->vers.lastVer, 8);
  code = walRollback(pWal, 6);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(pWal->vers.lastVer, 5);
  code = walRollback(pWal, 5);
  ASSERT_NE(code, 0);

  ASSERT_EQ(pWal->vers.lastVer, 5);

  code = walAppendLog(pWal, 6, 6, syncMeta, (void*)ranStr, ranStrLen, 0, NULL);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(pWal->vers.lastVer, 6);

  code = walSaveMeta(pWal);
  ASSERT_EQ(code, 0);
}

TEST_F(WalCleanDeleteEnv, roll) {
  int code;
  int i;
  for (i = 0; i < 100; i++) {
    code = walAppendLog(pWal, i, 0, syncMeta, (void*)ranStr, ranStrLen, 0, NULL);
    ASSERT_EQ(code, 0);
    ASSERT_EQ(pWal->vers.lastVer, i);
    code = walCommit(pWal, i);
    ASSERT_EQ(pWal->vers.commitVer, i);
  }

  walBeginSnapshot(pWal, i - 1, 0);
  ASSERT_EQ(pWal->vers.verInSnapshotting, i - 1);
  walEndSnapshot(pWal, false);
  ASSERT_EQ(pWal->vers.snapshotVer, i - 1);
  ASSERT_EQ(pWal->vers.verInSnapshotting, -1);

  code = walAppendLog(pWal, 5, 0, syncMeta, (void*)ranStr, ranStrLen, 0, NULL);
  ASSERT_NE(code, 0);

  for (; i < 200; i++) {
    code = walAppendLog(pWal, i, 0, syncMeta, (void*)ranStr, ranStrLen, 0, NULL);
    ASSERT_EQ(code, 0);
    code = walCommit(pWal, i);
    ASSERT_EQ(pWal->vers.commitVer, i);
  }

  code = walBeginSnapshot(pWal, i - 1, 0);
  ASSERT_EQ(code, 0);
  code = walEndSnapshot(pWal, false);
  ASSERT_EQ(code, 0);
}

TEST_F(WalKeepEnv, readHandleRead) {
  walResetEnv();
  int         code;
  SWalReader* pRead = walOpenReader(pWal, 0);
  ASSERT(pRead != NULL);

  int i;
  for (i = 0; i < 100; i++) {
    char newStr[100];
    sprintf(newStr, "%s-%d", ranStr, i);
    int len = strlen(newStr);
    code = walAppendLog(pWal, i, 0, syncMeta, newStr, len, 0, NULL);
    ASSERT_EQ(code, 0);
  }
  for (int i = 0; i < 1000; i++) {
    int ver = taosRand() % 100;
    code = walReadVer(pRead, ver);
    ASSERT_EQ(code, 0);

    // printf("rrbody: \n");
    // for(int i = 0; i < pRead->pHead->head.len; i++) {
    // printf("%d ", pRead->pHead->head.body[i]);
    //}
    // printf("\n");

    ASSERT_EQ(pRead->pHead->head.version, ver);
    ASSERT_EQ(pRead->curVersion, ver + 1);
    char newStr[100];
    sprintf(newStr, "%s-%d", ranStr, ver);
    int len = strlen(newStr);
    ASSERT_EQ(pRead->pHead->head.bodyLen, len);
    for (int j = 0; j < len; j++) {
      EXPECT_EQ(newStr[j], pRead->pHead->head.body[j]);
    }
  }
  walCloseReader(pRead);
}

TEST_F(WalCleanEnv, readResetRestoresSameVersionAfterCursorAdvance) {
  ASSERT_EQ(walAppendLog(pWal, 0, 0, syncMeta, (void*)ranStr, ranStrLen, 0, NULL), 0);
  ASSERT_EQ(walAppendLog(pWal, 1, 0, syncMeta, (void*)ranStr, ranStrLen, 0, NULL), 0);
  ASSERT_EQ(walCommit(pWal, 1), 0);

  SWalReader* pRead = walOpenReader(pWal, 0);
  ASSERT_NE(pRead, nullptr);
  ASSERT_EQ(walReadVer(pRead, 0), 0);
  ASSERT_EQ(pRead->pHead->head.version, 0);
  ASSERT_EQ(pRead->curVersion, 1);

  // Simulate a failed body read: the file cursor is already after V, but curVersion still names V.
  pRead->curVersion = 0;
  walReadReset(pRead);
  ASSERT_EQ(pRead->curVersion, -1);

  ASSERT_EQ(walReadVer(pRead, 0), 0);
  ASSERT_EQ(pRead->pHead->head.version, 0);
  ASSERT_EQ(walReadVer(pRead, 1), 0);
  ASSERT_EQ(pRead->pHead->head.version, 1);
  walCloseReader(pRead);
}

TEST_F(WalKeepEnv, recreateMissingTailLogResetsIdx) {
  walResetEnv();
  pWal->cfg.level = TAOS_WAL_WRITE;

  for (int64_t ver = 0; ver < 3; ++ver) {
    ASSERT_EQ(walAppendLog(pWal, ver, 0, syncMeta, ranStr, ranStrLen, 0, NULL), 0);
  }
  ASSERT_EQ(walRollImpl(pWal), 0);
  for (int64_t ver = 3; ver < 6; ++ver) {
    ASSERT_EQ(walAppendLog(pWal, ver, 0, syncMeta, ranStr, ranStrLen, 0, NULL), 0);
  }

  char logName[WAL_FILE_LEN];
  char idxName[WAL_FILE_LEN];
  walBuildLogName(pWal, 3, logName);
  walBuildIdxName(pWal, 3, idxName);
  SWalCfg cfg = pWal->cfg;
  walClose(pWal);
  pWal = NULL;
  ASSERT_EQ(taosRemoveFile(logName), 0);

  int64_t idxSize = 0;
  ASSERT_EQ(taosStatFile(idxName, &idxSize, NULL, NULL), 0);
  ASSERT_EQ(idxSize, 3 * (int64_t)sizeof(SWalIdxEntry));

  pWal = walOpen(pathName, &cfg);
  ASSERT_NE(pWal, nullptr);
  ASSERT_EQ(pWal->vers.lastVer, 2);
  // Reuse the missing tail's first version, as Raft does during catch-up.
  ASSERT_EQ(walRollImpl(pWal), 0);
  ASSERT_EQ(taosStatFile(idxName, &idxSize, NULL, NULL), 0);
  ASSERT_EQ(idxSize, 0);
  for (int64_t ver = 3; ver < 6; ++ver) {
    ASSERT_EQ(walAppendLog(pWal, ver, 0, syncMeta, ranStr, ranStrLen, 0, NULL), 0);
  }
  ASSERT_EQ(taosStatFile(idxName, &idxSize, NULL, NULL), 0);
  ASSERT_EQ(idxSize, 3 * (int64_t)sizeof(SWalIdxEntry));
  ASSERT_EQ(walCommit(pWal, 5), 0);
  walClose(pWal);
  pWal = walOpen(pathName, &cfg);
  ASSERT_NE(pWal, nullptr);
  ASSERT_EQ(pWal->vers.lastVer, 5);

  SWalReader* reader = walOpenReader(pWal, 0);
  ASSERT_NE(reader, nullptr);
  for (int64_t ver = 0; ver < 6; ++ver) {
    ASSERT_EQ(walReadVer(reader, ver), 0);
    EXPECT_EQ(reader->pHead->head.version, ver);
    ASSERT_EQ(reader->pHead->head.bodyLen, ranStrLen);
    EXPECT_EQ(memcmp(reader->pHead->head.body, ranStr, ranStrLen), 0);
  }
  walCloseReader(reader);
}

TEST_F(WalKeepEnv, walLogExist) {
  walResetEnv();
  int         code;
  SWalReader* pRead = walOpenReader(pWal, 0);
  ASSERT(pRead != NULL);

  int i;
  for (i = 0; i < 100; i++) {
    char newStr[100];
    sprintf(newStr, "%s-%d", ranStr, i);
    int len = strlen(newStr);
    code = walAppendLog(pWal, i, 0, syncMeta, newStr, len, 0, NULL);
    ASSERT_EQ(code, 0);
  }
  walLogExist(pWal, 0);
  ASSERT_EQ(code, 0);
  walCloseReader(pRead);
}

TEST_F(WalKeepEnv, walScanLogGetLastVerHeadMissMatch) {
  walResetEnv();
  int code;
  do {
    char newStr[100];
    sprintf(newStr, "%s-%d", ranStr, 0);
    sprintf(newStr, "%s-%d", ranStr, 0);
    int len = strlen(newStr);
    code = walAppendLog(pWal, 0, 0, syncMeta, newStr, len, 0, NULL);
  } while (0);

  int  i = 0;
  char newStr[100];
  sprintf(newStr, "%s-%d", ranStr, i);
  int           len = strlen(newStr);
  int64_t       offset = walGetCurFileOffset(pWal);
  SWalFileInfo* pFileInfo = walGetCurFileInfo(pWal);

  pWal->writeHead.head.version = i;
  pWal->writeHead.head.bodyLen = len;
  pWal->writeHead.head.msgType = 0;
  pWal->writeHead.head.ingestTs = taosGetTimestampUs();

  pWal->writeHead.head.syncMeta = syncMeta;

  pWal->writeHead.cksumHead = 1;
  pWal->writeHead.cksumBody = walCalcBodyCksum(newStr, len);
  taosWriteFile(pWal->pLogFile, &pWal->writeHead, sizeof(SWalCkHead));
  taosWriteFile(pWal->pLogFile, newStr, len);

  int64_t lastVer = 0;
  code = walScanLogGetLastVer(pWal, 0, &lastVer);
  ASSERT_EQ(code, TSDB_CODE_WAL_CHKSUM_MISMATCH);
}

TEST_F(WalKeepEnv, walScanLogGetLastVerBodyMissMatch) {
  walResetEnv();
  int code;
  do {
    char newStr[100];
    sprintf(newStr, "%s-%d", ranStr, 0);
    sprintf(newStr, "%s-%d", ranStr, 0);
    int len = strlen(newStr);
    code = walAppendLog(pWal, 0, 0, syncMeta, newStr, len, 0, NULL);
  } while (0);

  int  i = 0;
  char newStr[100];
  sprintf(newStr, "%s-%d", ranStr, i);
  int           len = strlen(newStr);
  int64_t       offset = walGetCurFileOffset(pWal);
  SWalFileInfo* pFileInfo = walGetCurFileInfo(pWal);

  pWal->writeHead.head.version = i;
  pWal->writeHead.head.bodyLen = len;
  pWal->writeHead.head.msgType = 0;
  pWal->writeHead.head.ingestTs = taosGetTimestampUs();

  pWal->writeHead.head.syncMeta = syncMeta;

  pWal->writeHead.cksumHead = walCalcHeadCksum(&pWal->writeHead);
  pWal->writeHead.cksumBody = 1;
  taosWriteFile(pWal->pLogFile, &pWal->writeHead, sizeof(SWalCkHead));
  taosWriteFile(pWal->pLogFile, newStr, len);

  int64_t lastVer = 0;
  code = walScanLogGetLastVer(pWal, 0, &lastVer);
  ASSERT_EQ(code, TSDB_CODE_WAL_CHKSUM_MISMATCH);
}

TEST_F(WalKeepEnv, walCheckAndRepairIdxFile) {
  walResetEnv();
  int code;
  do {
    char newStr[100];
    sprintf(newStr, "%s-%d", ranStr, 0);
    sprintf(newStr, "%s-%d", ranStr, 0);
    int len = strlen(newStr);
    code = walAppendLog(pWal, 0, 0, syncMeta, newStr, len, 0, NULL);
  } while (0);
  SWalFileInfo* pFileInfo = walGetCurFileInfo(pWal);
  for (int i = 1; i < 100; i++) {
    char newStr[100];
    sprintf(newStr, "%s-%d", ranStr, i);
    int len = strlen(newStr);
    pWal->writeHead.head.version = i;
    pWal->writeHead.head.bodyLen = len;
    pWal->writeHead.head.msgType = 0;
    pWal->writeHead.head.ingestTs = taosGetTimestampUs();
    pWal->writeHead.head.syncMeta = syncMeta;
    pWal->writeHead.cksumHead = walCalcHeadCksum(&pWal->writeHead);
    pWal->writeHead.cksumBody = walCalcBodyCksum(newStr, len);
    taosWriteFile(pWal->pLogFile, &pWal->writeHead, sizeof(SWalCkHead));
    taosWriteFile(pWal->pLogFile, newStr, len);
  }
  pWal->vers.lastVer = 99;
  pFileInfo->lastVer = 99;
  code = walCheckAndRepairIdx(pWal);
  ASSERT_EQ(code, 0);
}

// Zero the idx slot at slotOffset, keeping the file length unchanged. The handle is
// always closed (even on failure) so an ASSERT on the result cannot leak it.
static bool zeroIdxSlot(const char* idxName, int64_t slotOffset) {
  TdFilePtr pIdx = taosOpenFile(idxName, TD_FILE_READ | TD_FILE_WRITE);
  if (pIdx == NULL) return false;

  SWalIdxEntry zero = {0};
  if (taosLSeekFile(pIdx, slotOffset, SEEK_SET) != slotOffset) {
    (void)taosCloseFile(&pIdx);
    return false;
  }
  if (taosWriteFile(pIdx, &zero, sizeof(zero)) != (int64_t)sizeof(zero)) {
    (void)taosCloseFile(&pIdx);
    return false;
  }
  return taosCloseFile(&pIdx) == 0;
}

// Regression for the Windows mnode failover failure: a same-size idx file whose last
// slot is a zero-filled hole (stale write position after walRollback, or a partially
// flushed write) must be detected and rebuilt from the durable log on restart. Before
// the fix the size check alone accepted it, so raftLogLastTerm() returned
// SYNC_TERM_INVALID and the node refused every RequestVote.
TEST_F(WalKeepEnv, repairIdxWhenTailSlotIsZeroed) {
  walResetEnv();

  const int n = 100;
  for (int i = 0; i < n; ++i) {
    char body[100];
    snprintf(body, sizeof(body), "%s-%d", ranStr, i);
    ASSERT_EQ(walAppendLog(pWal, i, 0, syncMeta, body, (int32_t)strlen(body), 0, NULL), 0);
  }
  ASSERT_EQ(walCommit(pWal, n - 1), 0);

  int64_t firstVer = walGetCurFileFirstVer(pWal);
  ASSERT_EQ(firstVer, 0);
  char idxName[WAL_FILE_LEN];
  walBuildIdxName(pWal, firstVer, idxName);

  // Close the WAL so the idx file below is flushed and no longer held open; reopening
  // then runs the restart-time repair pass. Use walClose directly (not TearDown) so a
  // later ASSERT failure cannot leave the fixture for a second TearDown with pWal NULL.
  walClose(pWal);
  pWal = NULL;

  // Keep the file length exactly as the recovery size check expects, but erase the slot
  // raft reads for its last term. This is what a mispositioned/partially flushed write
  // leaves behind on Windows.
  //
  // The idx file is a bare array of SWalIdxEntry (no header/alignment): the slot for
  // ver v lives at (v - firstVer) * sizeof(SWalIdxEntry).
  ASSERT_TRUE(zeroIdxSlot(idxName, (int64_t)(n - 1) * (int64_t)sizeof(SWalIdxEntry)));

  SetUp();

  ASSERT_EQ(pWal->vers.lastVer, (int64_t)(n - 1));

  // The size check alone cannot tell a zeroed tail from a valid one, so the repair must
  // have rebuilt the WHOLE idx file from offset 0, not just re-anchored the tail. Read
  // the rebuilt slots directly and check the ones just before the zeroed tail too.
  {
    TdFilePtr pIdx = taosOpenFile(idxName, TD_FILE_READ);
    ASSERT_NE(pIdx, nullptr);
    SWalIdxEntry entries[3];
    int64_t      slotOffset = (int64_t)(n - 3) * (int64_t)sizeof(SWalIdxEntry);
    ASSERT_EQ(taosLSeekFile(pIdx, slotOffset, SEEK_SET), slotOffset);
    ASSERT_EQ(taosReadFile(pIdx, entries, sizeof(entries)), (int64_t)sizeof(entries));
    for (int32_t k = 0; k < 3; ++k) {
      ASSERT_EQ(entries[k].ver, (int64_t)(n - 3 + k));
      ASSERT_GT(entries[k].offset, 0);
    }
    ASSERT_EQ(taosCloseFile(&pIdx), 0);
  }

  SWalReader* pRead = walOpenReader(pWal, 0);
  ASSERT_NE(pRead, nullptr);

  ASSERT_EQ(walReadVer(pRead, n - 1), 0);
  ASSERT_EQ(pRead->pHead->head.version, (int64_t)(n - 1));
  char expected[100];
  snprintf(expected, sizeof(expected), "%s-%d", ranStr, n - 1);
  ASSERT_EQ(pRead->pHead->head.bodyLen, (int32_t)strlen(expected));
  ASSERT_EQ(0, memcmp(pRead->pHead->head.body, expected, strlen(expected)));

  walCloseReader(pRead);
}

// A raft log truncation followed by a re-append at the same index is routine during a
// leader switch. The re-appended record and its idx slot must land at the truncated end,
// not at the write handle's stale position (Windows TD_FILE_APPEND is pointer-based).
TEST_F(WalKeepEnv, rollbackThenReappendKeepsIdxConsistent) {
  walResetEnv();

  const int n = 20;
  for (int i = 0; i < n; ++i) {
    char body[100];
    snprintf(body, sizeof(body), "%s-%d", ranStr, i);
    ASSERT_EQ(walAppendLog(pWal, i, 0, syncMeta, body, (int32_t)strlen(body), 0, NULL), 0);
  }
  ASSERT_EQ(walCommit(pWal, 9), 0);

  // walRollback(pWal, ver) truncates to BEFORE ver: entries >= ver are discarded,
  // so lastVer becomes ver - 1.
  ASSERT_EQ(walRollback(pWal, 15), 0);
  ASSERT_EQ(pWal->vers.lastVer, 14);

  for (int i = 15; i < n; ++i) {
    char body[100];
    snprintf(body, sizeof(body), "%s-%d", ranStr, i);
    ASSERT_EQ(walAppendLog(pWal, i, 0, syncMeta, body, (int32_t)strlen(body), 0, NULL), 0);
  }
  ASSERT_EQ(walCommit(pWal, n - 1), 0);

  // Reopen so the restart-time idx consistency check runs against the on-disk state;
  // this is the Windows failover path (commit/fsync, then recovery from the idx file).
  walClose(pWal);
  pWal = NULL;
  SetUp();
  ASSERT_EQ(pWal->vers.lastVer, (int64_t)(n - 1));

  SWalReader* pRead = walOpenReader(pWal, 0);
  ASSERT_NE(pRead, nullptr);
  for (int i = 0; i < n; ++i) {
    ASSERT_EQ(walReadVer(pRead, i), 0) << "index " << i;
    ASSERT_EQ(pRead->pHead->head.version, (int64_t)i);
    char expected[100];
    snprintf(expected, sizeof(expected), "%s-%d", ranStr, i);
    ASSERT_EQ(pRead->pHead->head.bodyLen, (int32_t)strlen(expected));
    ASSERT_EQ(0, memcmp(pRead->pHead->head.body, expected, strlen(expected)));
  }
  walCloseReader(pRead);
}

TEST_F(WalKeepEnv, walRestoreFromSnapshot1) {
  walResetEnv();
  int code;

  int i;
  for (i = 0; i < 100; i++) {
    char newStr[100];
    sprintf(newStr, "%s-%d", ranStr, i);
    int len = strlen(newStr);
    code = walAppendLog(pWal, i, 0, syncMeta, newStr, len, 0, NULL);
    ASSERT_EQ(code, 0);
  }
  code = walRestoreFromSnapshot(pWal, 50);
  ASSERT_EQ(code, 0);
}

TEST_F(WalKeepEnv, walRestoreFromSnapshot2) {
  walResetEnv();
  int code;

  int i;
  for (i = 0; i < 100; i++) {
    char newStr[100];
    sprintf(newStr, "%s-%d", ranStr, i);
    int len = strlen(newStr);
    code = walAppendLog(pWal, i, 0, syncMeta, newStr, len, 0, NULL);
    ASSERT_EQ(code, 0);
  }
  SWalRef* ref = walOpenRef(pWal);
  ref->refVer = 10;
  code = walRestoreFromSnapshot(pWal, 99);
  ASSERT_EQ(code, -1);
}

TEST_F(WalKeepEnv, walRollback) {
  walResetEnv();
  int code;

  int i;
  for (i = 0; i < 100; i++) {
    char newStr[100];
    sprintf(newStr, "%s-%d", ranStr, i);
    int len = strlen(newStr);
    code = walAppendLog(pWal, i, 0, syncMeta, newStr, len, 0, NULL);
    ASSERT_EQ(code, 0);
  }
  code = walRollback(pWal, -1);
  ASSERT_EQ(code, TSDB_CODE_WAL_INVALID_VER);
  pWal->vers.lastVer = 50;
  pWal->vers.commitVer = 40;
  pWal->vers.snapshotVer = 40;
  SWalFileInfo* fileInfo = walGetCurFileInfo(pWal);

  code = walRollback(pWal, 48);
  ASSERT_EQ(code, 0);
}

TEST_F(WalKeepEnv, walChangeWrite) {
  walResetEnv();
  int code;

  int i;
  for (i = 0; i < 100; i++) {
    char newStr[100];
    sprintf(newStr, "%s-%d", ranStr, i);
    int len = strlen(newStr);
    code = walAppendLog(pWal, i, 0, syncMeta, newStr, len, 0, NULL);
    ASSERT_EQ(code, 0);
  }
  
  code = walChangeWrite(pWal, 50);
  ASSERT_EQ(code, 0);
}

TEST_F(WalCleanEnv, walRepairLogFileTs2) {
  int code;

  int i;
  for (i = 0; i < 100; i++) {
    char newStr[100];
    sprintf(newStr, "%s-%d", ranStr, i);
    int len = strlen(newStr);
    code = walAppendLog(pWal, i, 0, syncMeta, newStr, len, 0, NULL);
    ASSERT_EQ(code, 0);
  }

  code = walRollImpl(pWal);
  ASSERT_EQ(code, 0);

  for (i = 100; i < 200; i++) {
    char newStr[100];
    sprintf(newStr, "%s-%d", ranStr, i);
    int len = strlen(newStr);
    code = walAppendLog(pWal, i, 0, syncMeta, newStr, len, 0, NULL);
    ASSERT_EQ(code, 0);
  }

  code = walRollImpl(pWal);
  ASSERT_EQ(code, 0);

  for (i = 200; i < 300; i++) {
    char newStr[100];
    sprintf(newStr, "%s-%d", ranStr, i);
    int len = strlen(newStr);
    code = walAppendLog(pWal, i, 0, syncMeta, newStr, len, 0, NULL);
    ASSERT_EQ(code, 0);
  }

  code = walRollImpl(pWal);
  ASSERT_EQ(code, 0);

  // Try to step in ts repair logic.
  SWalFileInfo* pFileInfo = (SWalFileInfo*)taosArrayGet(pWal->fileInfoSet, 2);
  pFileInfo->closeTs = -1;

  code = walCheckAndRepairMeta(pWal);
  ASSERT_EQ(code, 0);
}

TEST_F(WalRetentionEnv, repairMeta1) {
  walResetEnv();
  int code;

  int i;
  for (i = 0; i < 100; i++) {
    char newStr[100];
    sprintf(newStr, "%s-%d", ranStr, i);
    int len = strlen(newStr);
    code = walAppendLog(pWal, i, 0, syncMeta, newStr, len, 0, NULL);
    ASSERT_EQ(code, 0);
  }

  TearDown();

  // getchar();
  char buf[100];
  sprintf(buf, "%s/meta-ver%d", pathName, 0);
  taosRemoveFile(buf);
  sprintf(buf, "%s/meta-ver%d", pathName, 1);
  taosRemoveFile(buf);
  SetUp();
  // getchar();

  ASSERT_EQ(pWal->vers.lastVer, 99);

  SWalReader* pRead = walOpenReader(pWal, 0);
  ASSERT(pRead != NULL);

  for (int i = 0; i < 1000; i++) {
    int ver = taosRand() % 100;
    code = walReadVer(pRead, ver);
    ASSERT_EQ(code, 0);

    // printf("rrbody: \n");
    // for(int i = 0; i < pRead->pHead->head.len; i++) {
    // printf("%d ", pRead->pHead->head.body[i]);
    //}
    // printf("\n");

    ASSERT_EQ(pRead->pHead->head.version, ver);
    ASSERT_EQ(pRead->curVersion, ver + 1);
    char newStr[100];
    sprintf(newStr, "%s-%d", ranStr, ver);
    int len = strlen(newStr);
    ASSERT_EQ(pRead->pHead->head.bodyLen, len);
    for (int j = 0; j < len; j++) {
      EXPECT_EQ(newStr[j], pRead->pHead->head.body[j]);
    }
  }

  for (i = 100; i < 200; i++) {
    char newStr[100];
    sprintf(newStr, "%s-%d", ranStr, i);
    int len = strlen(newStr);
    code = walAppendLog(pWal, i, 0, syncMeta, newStr, len, 0, NULL);
    ASSERT_EQ(code, 0);
  }

  for (int i = 0; i < 1000; i++) {
    int ver = taosRand() % 200;
    code = walReadVer(pRead, ver);
    ASSERT_EQ(code, 0);

    // printf("rrbody: \n");
    // for(int i = 0; i < pRead->pHead->head.len; i++) {
    // printf("%d ", pRead->pHead->head.body[i]);
    //}
    // printf("\n");

    ASSERT_EQ(pRead->pHead->head.version, ver);
    ASSERT_EQ(pRead->curVersion, ver + 1);
    char newStr[100];
    sprintf(newStr, "%s-%d", ranStr, ver);
    int len = strlen(newStr);
    ASSERT_EQ(pRead->pHead->head.bodyLen, len);
    for (int j = 0; j < len; j++) {
      EXPECT_EQ(newStr[j], pRead->pHead->head.body[j]);
    }
  }
  walCloseReader(pRead);
}

TEST_F(WalSkipLevel, restart) {
  walResetEnv();
  int code;

  int i;
  for (i = 0; i < 100; i++) {
    char newStr[100];
    sprintf(newStr, "%s-%d", ranStr, i);
    int len = strlen(newStr);
    code = walAppendLog(pWal, i, 0, syncMeta, newStr, len, 0, NULL);
    ASSERT_EQ(code, 0);
  }

  TearDown();

  SetUp();
}

TEST_F(WalSkipLevel, roll) {
  int code;
  int i;
  for (i = 0; i < 100; i++) {
    code = walAppendLog(pWal, i, 0, syncMeta, (void*)ranStr, ranStrLen, 0, NULL);
    ASSERT_EQ(code, 0);
    code = walCommit(pWal, i);
  }
  walBeginSnapshot(pWal, i - 1, 0);
  walEndSnapshot(pWal, false);
  code = walAppendLog(pWal, 5, 0, syncMeta, (void*)ranStr, ranStrLen, 0, NULL);
  ASSERT_NE(code, 0);
  for (; i < 200; i++) {
    code = walAppendLog(pWal, i, 0, syncMeta, (void*)ranStr, ranStrLen, 0, NULL);
    ASSERT_EQ(code, 0);
    code = walCommit(pWal, i);
  }
  code = walBeginSnapshot(pWal, i - 1, 0);
  ASSERT_EQ(code, 0);
  code = walEndSnapshot(pWal, false);
  ASSERT_EQ(code, 0);
}

TEST_F(WalEncrypted, write) {
  int code;
  for (int i = 0; i < 100; i++) {
    code = walAppendLog(pWal, i, i + 1, syncMeta, (void*)ranStr, ranStrLen, 0, NULL);
    ASSERT_EQ(code, 0);
    ASSERT_EQ(pWal->vers.lastVer, i);
  }
  code = walSaveMeta(pWal);
  ASSERT_EQ(code, 0);
}

TEST_F(WalKeepEnv, walSetKeepVersionBasic) {
  walResetEnv();
  int code;

  // Test setting keep version
  code = walSetKeepVersion(pWal, 50);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(pWal->keepVersion, 50);

  // Test setting different keep version
  code = walSetKeepVersion(pWal, 100);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(pWal->keepVersion, 100);

  // -1 is the valid "release" sentinel (no constraint); other negatives are invalid
  code = walSetKeepVersion(pWal, -1);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(pWal->keepVersion, -1);

  // Values < -1 are invalid
  code = walSetKeepVersion(pWal, -5);
  ASSERT_NE(code, 0);
  // keepVersion must not have changed after the failed call
  ASSERT_EQ(pWal->keepVersion, -1);

  // Test NULL pointer
  code = walSetKeepVersion(NULL, 50);
  ASSERT_NE(code, 0);
}

// Test: -1 releases the keep constraint so WAL trimming is unrestricted.
TEST_F(WalCleanDeleteEnv, walSetKeepVersionReleaseAllowsTrim) {
  int code;
  int i;

  for (i = 0; i < 200; i++) {
    code = walAppendLog(pWal, i, 0, syncMeta, (void*)ranStr, ranStrLen, 0, NULL);
    ASSERT_EQ(code, 0);
    code = walCommit(pWal, i);
    ASSERT_EQ(pWal->vers.commitVer, i);
  }

  // Set keep version, then release it with -1.
  code = walSetKeepVersion(pWal, 50);
  ASSERT_EQ(code, 0);

  code = walSetKeepVersion(pWal, -1);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(pWal->keepVersion, -1);

  // With keepVersion == -1 the WAL trim check is skipped (pWal->keepVersion >= 0 is false),
  // so a full snapshot should be allowed to trim everything up to commitVer.
  walBeginSnapshot(pWal, i - 1, 0);
  code = walEndSnapshot(pWal, false);
  ASSERT_EQ(code, 0);

  // firstVer should now be at or near lastVer (all old segments trimmed).
  ASSERT_GE(pWal->vers.firstVer, 0);
}

// Test: keepVersion persists across WAL close/open.
TEST_F(WalKeepEnv, walSetKeepVersionPersists) {
  walResetEnv();
  int code;

  code = walSetKeepVersion(pWal, 77);
  ASSERT_EQ(code, 0);

  TearDown();
  SetUp();

  // After reopen, keepVersion should be restored from meta.
  ASSERT_EQ(pWal->keepVersion, 77);

  // Same for the release sentinel.
  code = walSetKeepVersion(pWal, -1);
  ASSERT_EQ(code, 0);

  TearDown();
  SetUp();

  ASSERT_EQ(pWal->keepVersion, -1);
}

TEST_F(WalCleanDeleteEnv, walSetKeepVersionWithDeletion) {
  int code;
  int i;
  
  // Write 200 logs
  for (i = 0; i < 200; i++) {
    code = walAppendLog(pWal, i, 0, syncMeta, (void*)ranStr, ranStrLen, 0, NULL);
    ASSERT_EQ(code, 0);
    ASSERT_EQ(pWal->vers.lastVer, i);
    code = walCommit(pWal, i);
    ASSERT_EQ(pWal->vers.commitVer, i);
  }

  // Set keep version to 50, so versions >= 50 should not be deleted
  code = walSetKeepVersion(pWal, 50);
  ASSERT_EQ(code, 0);

  // Trigger snapshot, this should not delete logs with version >= 50
  walBeginSnapshot(pWal, i - 1, 0);
  ASSERT_EQ(pWal->vers.verInSnapshotting, i - 1);
  walEndSnapshot(pWal, false);
  ASSERT_EQ(pWal->vers.snapshotVer, i - 1);
  ASSERT_EQ(pWal->vers.verInSnapshotting, -1);

  // The firstVer should be no greater than 50
  ASSERT_LE(pWal->vers.firstVer, 50);

  // Continue writing more logs
  for (; i < 300; i++) {
    code = walAppendLog(pWal, i, 0, syncMeta, (void*)ranStr, ranStrLen, 0, NULL);
    ASSERT_EQ(code, 0);
    code = walCommit(pWal, i);
    ASSERT_EQ(pWal->vers.commitVer, i);
  }

  // Update keep version to 150
  code = walSetKeepVersion(pWal, 150);
  ASSERT_EQ(code, 0);

  // Trigger another snapshot
  code = walBeginSnapshot(pWal, i - 1, 0);
  ASSERT_EQ(code, 0);
  code = walEndSnapshot(pWal, false);
  ASSERT_EQ(code, 0);

  // The firstVer should be no greater than 150
  ASSERT_LE(pWal->vers.firstVer, 150);
}


TEST_F(WalKeepEnv, walSetKeepVersionConcurrent) {
  walResetEnv();
  int code;

  // Write some logs first
  for (int i = 0; i < 100; i++) {
    char newStr[100];
    sprintf(newStr, "%s-%d", ranStr, i);
    int len = strlen(newStr);
    code = walAppendLog(pWal, i, 0, syncMeta, newStr, len, 0, NULL);
    ASSERT_EQ(code, 0);
  }

  // Test concurrent calls to walSetKeepVersion with multiple threads
  const int numThreads = 10;
  const int callsPerThread = 100;
  std::vector<std::thread> threads;
  std::atomic<int> successCount(0);
  
  for (int i = 0; i < numThreads; i++) {
    threads.push_back(std::thread([this, i, &successCount, callsPerThread]() {
      for (int j = 0; j < callsPerThread; j++) {
        int64_t ver = i * callsPerThread + j;
        int code = walSetKeepVersion(pWal, ver);
        if (code == 0) {
          successCount.fetch_add(1);
        }
      }
    }));
  }

  // Wait for all threads to complete
  for (auto& thread : threads) {
    thread.join();
  }

  // All calls should succeed
  ASSERT_EQ(successCount.load(), numThreads * callsPerThread);
  
  // The final keepVersion should be one of the values set by the threads
  // We can't predict which one exactly due to race conditions, but it should be valid
  int64_t finalVersion = pWal->keepVersion;
  ASSERT_GE(finalVersion, 0);
  ASSERT_LT(finalVersion, numThreads * callsPerThread);
}

// Test walRenameCorruptedDir: delete first wal log file
TEST_F(WalRetentionEnv, corruptedDirDeleteFirstFile) {
  walResetEnv();
  int code;
  
  // Enable walDeleteOnCorruption
  bool oldVal = tsWalDeleteOnCorruption;
  tsWalDeleteOnCorruption = true;

  // Write logs to create multiple wal files
  for (int i = 0; i < 100; i++) {
    char newStr[100];
    sprintf(newStr, "%s-%d", ranStr, i);
    int len = strlen(newStr);
    code = walAppendLog(pWal, i, 0, syncMeta, newStr, len, 0, NULL);
    ASSERT_EQ(code, 0);
  }
  
  // Roll to create second file
  code = walRollImpl(pWal);
  ASSERT_EQ(code, 0);
  
  for (int i = 100; i < 200; i++) {
    char newStr[100];
    sprintf(newStr, "%s-%d", ranStr, i);
    int len = strlen(newStr);
    code = walAppendLog(pWal, i, 0, syncMeta, newStr, len, 0, NULL);
    ASSERT_EQ(code, 0);
  }
  
  // Roll to create third file
  code = walRollImpl(pWal);
  ASSERT_EQ(code, 0);
  
  for (int i = 200; i < 300; i++) {
    char newStr[100];
    sprintf(newStr, "%s-%d", ranStr, i);
    int len = strlen(newStr);
    code = walAppendLog(pWal, i, 0, syncMeta, newStr, len, 0, NULL);
    ASSERT_EQ(code, 0);
  }
  
  TearDown();
  
  // List and find the first log file in the WAL directory
  TdDirPtr pDir = taosOpenDir(pathName);
  ASSERT_NE(pDir, nullptr);
  
  char firstLogFile[256] = {0};
  TdDirEntryPtr pDirEntry;
  while ((pDirEntry = taosReadDir(pDir)) != NULL) {
    char* name = taosDirEntryBaseName(taosGetDirEntryName(pDirEntry));
    if (strstr(name, ".log") != NULL) {
      if (firstLogFile[0] == 0 || strcmp(name, firstLogFile) < 0) {
        strncpy(firstLogFile, name, sizeof(firstLogFile) - 1);
      }
    }
  }
  taosCloseDir(&pDir);
  
  ASSERT_NE(firstLogFile[0], 0);
  char logFile[256];
  snprintf(logFile, sizeof(logFile), "%s" TD_DIRSEP "%s", pathName, firstLogFile);
  printf("Deleting first log file: %s\n", logFile);
  taosRemoveFile(logFile);
  
  // Wait for file system to complete the operation (especially important on Windows)
  taosMsleep(100);
  
  // Re-open should trigger walRenameCorruptedDir
  SetUp();
  
  // After rename, WAL should be recreated and empty
  ASSERT_NE(pWal, nullptr);
  ASSERT_EQ(pWal->vers.firstVer, 100);
  ASSERT_EQ(pWal->vers.lastVer, 299);
  
  // Verify old directory was renamed
  char corruptedPath[300];
  sprintf(corruptedPath, "%s.corrupted", pathName);
  // The actual path will have a timestamp, so we just verify new dir exists and is empty
  
  // Restore old value
  tsWalDeleteOnCorruption = oldVal;
}

#ifndef WINDOWS
// Test walRenameCorruptedDir: delete middle wal log file
TEST_F(WalRetentionEnv, corruptedDirDeleteMiddleFile) {
  walResetEnv();
  int code;
  
  bool oldVal = tsWalDeleteOnCorruption;
  tsWalDeleteOnCorruption = true;

  // Write logs to create multiple wal files
  for (int i = 0; i < 100; i++) {
    char newStr[100];
    sprintf(newStr, "%s-%d", ranStr, i);
    int len = strlen(newStr);
    code = walAppendLog(pWal, i, 0, syncMeta, newStr, len, 0, NULL);
    ASSERT_EQ(code, 0);
  }
  
  code = walRollImpl(pWal);
  ASSERT_EQ(code, 0);
  
  for (int i = 100; i < 200; i++) {
    char newStr[100];
    sprintf(newStr, "%s-%d", ranStr, i);
    int len = strlen(newStr);
    code = walAppendLog(pWal, i, 0, syncMeta, newStr, len, 0, NULL);
    ASSERT_EQ(code, 0);
  }
  
  code = walRollImpl(pWal);
  ASSERT_EQ(code, 0);
  
  for (int i = 200; i < 300; i++) {
    char newStr[100];
    sprintf(newStr, "%s-%d", ranStr, i);
    int len = strlen(newStr);
    code = walAppendLog(pWal, i, 0, syncMeta, newStr, len, 0, NULL);
    ASSERT_EQ(code, 0);
  }
  
  TearDown();
  
  // List all log files and find the middle one
  TdDirPtr pDir = taosOpenDir(pathName);
  ASSERT_NE(pDir, nullptr);
  
  SArray* logFiles = taosArrayInit(10, sizeof(char[256]));
  TdDirEntryPtr pDirEntry;
  while ((pDirEntry = taosReadDir(pDir)) != NULL) {
    char* name = taosDirEntryBaseName(taosGetDirEntryName(pDirEntry));
    if (strstr(name, ".log") != NULL) {
      char fileName[256];
      strncpy(fileName, name, sizeof(fileName) - 1);
      taosArrayPush(logFiles, fileName);
    }
  }
  taosCloseDir(&pDir);
  
  int fileCount = taosArrayGetSize(logFiles);
  ASSERT_GT(fileCount, 1);
  
  // Sort to ensure consistent ordering
  taosArraySort(logFiles, (__compar_fn_t)strcmp);
  
  // Delete the middle log file
  char* middleFile = (char*)taosArrayGet(logFiles, fileCount / 2);
  char logFile[256];
  snprintf(logFile, sizeof(logFile), "%s" TD_DIRSEP "%s", pathName, middleFile);
  printf("Deleting middle log file: %s\n", logFile);
  taosRemoveFile(logFile);
  
  taosArrayDestroy(logFiles);
  
  // Wait for file system to complete the operation (especially important on Windows)
  taosMsleep(100);
  
  // Re-open should trigger walRenameCorruptedDir
  SetUp();
  
  // After rename, WAL should be recreated and empty
  ASSERT_NE(pWal, nullptr);
  ASSERT_EQ(pWal->vers.firstVer, -1);
  ASSERT_EQ(pWal->vers.lastVer, -1);
  
  tsWalDeleteOnCorruption = oldVal;
}
#endif

// Test walRenameCorruptedDir: delete last wal log file
TEST_F(WalRetentionEnv, corruptedDirDeleteLastFile) {
  walResetEnv();
  int code;
  
  bool oldVal = tsWalDeleteOnCorruption;
  tsWalDeleteOnCorruption = true;

  // Write logs to create multiple wal files
  for (int i = 0; i < 100; i++) {
    char newStr[100];
    sprintf(newStr, "%s-%d", ranStr, i);
    int len = strlen(newStr);
    code = walAppendLog(pWal, i, 0, syncMeta, newStr, len, 0, NULL);
    ASSERT_EQ(code, 0);
  }
  
  code = walRollImpl(pWal);
  ASSERT_EQ(code, 0);
  
  for (int i = 100; i < 200; i++) {
    char newStr[100];
    sprintf(newStr, "%s-%d", ranStr, i);
    int len = strlen(newStr);
    code = walAppendLog(pWal, i, 0, syncMeta, newStr, len, 0, NULL);
    ASSERT_EQ(code, 0);
  }
  
  code = walRollImpl(pWal);
  ASSERT_EQ(code, 0);
  
  for (int i = 200; i < 300; i++) {
    char newStr[100];
    sprintf(newStr, "%s-%d", ranStr, i);
    int len = strlen(newStr);
    code = walAppendLog(pWal, i, 0, syncMeta, newStr, len, 0, NULL);
    ASSERT_EQ(code, 0);
  }
  
  TearDown();
  
  // List all log files and find the last one
  TdDirPtr pDir = taosOpenDir(pathName);
  ASSERT_NE(pDir, nullptr);
  
  char lastLogFile[256] = {0};
  TdDirEntryPtr pDirEntry;
  while ((pDirEntry = taosReadDir(pDir)) != NULL) {
    char* name = taosDirEntryBaseName(taosGetDirEntryName(pDirEntry));
    if (strstr(name, ".log") != NULL) {
      if (lastLogFile[0] == 0 || strcmp(name, lastLogFile) > 0) {
        strncpy(lastLogFile, name, sizeof(lastLogFile) - 1);
      }
    }
  }
  taosCloseDir(&pDir);
  
  ASSERT_NE(lastLogFile[0], 0);
  char logFile[256];
  snprintf(logFile, sizeof(logFile), "%s" TD_DIRSEP "%s", pathName, lastLogFile);
  printf("Deleting last log file: %s\n", logFile);
  taosRemoveFile(logFile);
  
  // Wait for file system to complete the operation (especially important on Windows)
  taosMsleep(100);
  
  // Re-open should trigger walRenameCorruptedDir
  SetUp();
  
  // After rename, WAL should be recreated and empty
  ASSERT_NE(pWal, nullptr);
  ASSERT_EQ(pWal->vers.firstVer, 0);
  ASSERT_EQ(pWal->vers.lastVer, 199);

  tsWalDeleteOnCorruption = oldVal;
}

// Test for the bug: data loss after WAL corruption and recovery
// Scenario:
// 1. Write data to WAL
// 2. Simulate crash (close WAL)
// 3. Manually corrupt the last WAL file by appending garbage data
// 4. Restart and write new data
// 5. Restart again - verify new data is not lost
TEST_F(WalKeepEnv, corruptionRecoveryDataLoss) {
  // Start with clean environment
  walClose(pWal);
  taosRemoveDir(pathName);

  SWalCfg cfg = {0};
  cfg.rollPeriod = -1;
  cfg.segSize = -1;
  cfg.retentionPeriod = 0;
  cfg.retentionSize = 0;
  cfg.level = TAOS_WAL_FSYNC;
  pWal = walOpen(pathName, &cfg);
  ASSERT_NE(pWal, nullptr);

  int code;

  // Step 1: Write initial data (version 0-9)
  for (int i = 0; i < 10; i++) {
    char newStr[100];
    sprintf(newStr, "%s-%d", ranStr, i);
    int len = strlen(newStr);
    code = walAppendLog(pWal, i, 0, syncMeta, newStr, len, 0, NULL);
    ASSERT_EQ(code, 0);
  }

  // Get the log file path before closing
  SWalFileInfo* pFileInfo = walGetCurFileInfo(pWal);
  ASSERT_NE(pFileInfo, nullptr);
  int64_t firstVer = pFileInfo->firstVer;
  int64_t validFileSize = pFileInfo->fileSize;

  char logFileName[256];
  snprintf(logFileName, sizeof(logFileName), "%s" TD_DIRSEP "%020" PRId64 ".log", pathName, firstVer);

  printf("Log file: %s, valid size: %" PRId64 "\n", logFileName, validFileSize);

  // Step 2: Simulate crash - close WAL (but don't delete directory)
  walClose(pWal);
  pWal = NULL;

  // Step 3: Manually corrupt the WAL file by appending garbage data
  TdFilePtr pFile = taosOpenFile(logFileName, TD_FILE_WRITE | TD_FILE_APPEND);
  if (pFile == nullptr) {
    printf("Failed to open file: %s, error: %s\n", logFileName, strerror(errno));
  }
  ASSERT_NE(pFile, nullptr);

  // Append 100 bytes of garbage data
  char garbage[100];
  memset(garbage, 0xFF, sizeof(garbage));
  int64_t written = taosWriteFile(pFile, garbage, sizeof(garbage));
  ASSERT_EQ(written, sizeof(garbage));
  taosCloseFile(&pFile);

  printf("Corrupted WAL file: %s (appended %d bytes of garbage)\n", logFileName, (int)sizeof(garbage));

  // Step 4: Restart WAL and write new data (version 10-19)
  pWal = walOpen(pathName, &cfg);
  ASSERT_NE(pWal, nullptr);

  // Verify that we recovered to version 9
  ASSERT_EQ(pWal->vers.lastVer, 9);

  // Write new data after corruption
  for (int i = 10; i < 20; i++) {
    char newStr[100];
    sprintf(newStr, "%s-%d", ranStr, i);
    int len = strlen(newStr);
    code = walAppendLog(pWal, i, 0, syncMeta, newStr, len, 0, NULL);
    ASSERT_EQ(code, 0);
  }

  ASSERT_EQ(pWal->vers.lastVer, 19);

  // Step 5: Restart again and verify all data (0-19) can be read
  walClose(pWal);
  pWal = walOpen(pathName, &cfg);
  ASSERT_NE(pWal, nullptr);

  // After restart, lastVer should still be 19
  ASSERT_EQ(pWal->vers.lastVer, 19);

  // Verify we can read all data from 0 to 19
  SWalReader* pRead = walOpenReader(pWal, 0);
  ASSERT_NE(pRead, nullptr);

  for (int i = 0; i < 20; i++) {
    code = walReadVer(pRead, i);
    ASSERT_EQ(code, 0) << "Failed to read version " << i;

    ASSERT_EQ(pRead->pHead->head.version, i);
    char expectedStr[100];
    sprintf(expectedStr, "%s-%d", ranStr, i);
    int expectedLen = strlen(expectedStr);
    ASSERT_EQ(pRead->pHead->head.bodyLen, expectedLen);

    for (int j = 0; j < expectedLen; j++) {
      EXPECT_EQ(expectedStr[j], pRead->pHead->head.body[j]);
    }
  }

  walCloseReader(pRead);

  printf("SUCCESS: All data (version 0-19) recovered correctly after corruption\n");
}

// Test for the bug with multiple files
// Verify that corruption in the last file doesn't affect data recovery
TEST_F(WalKeepEnv, corruptionRecoveryMultipleFiles) {
  // Start with clean environment
  walClose(pWal);
  taosRemoveDir(pathName);

  SWalCfg cfg = {0};
  cfg.rollPeriod = -1;
  cfg.segSize = -1;
  cfg.retentionPeriod = 0;
  cfg.retentionSize = 0;
  cfg.level = TAOS_WAL_FSYNC;
  pWal = walOpen(pathName, &cfg);
  ASSERT_NE(pWal, nullptr);

  int code;

  // Write data to first file (version 0-99)
  for (int i = 0; i < 100; i++) {
    char newStr[100];
    sprintf(newStr, "%s-%d", ranStr, i);
    int len = strlen(newStr);
    code = walAppendLog(pWal, i, 0, syncMeta, newStr, len, 0, NULL);
    ASSERT_EQ(code, 0);
  }

  // Roll to create second file
  code = walRollImpl(pWal);
  ASSERT_EQ(code, 0);

  // Write data to second file (version 100-199)
  for (int i = 100; i < 200; i++) {
    char newStr[100];
    sprintf(newStr, "%s-%d", ranStr, i);
    int len = strlen(newStr);
    code = walAppendLog(pWal, i, 0, syncMeta, newStr, len, 0, NULL);
    ASSERT_EQ(code, 0);
  }

  // Get the last log file path
  SWalFileInfo* pFileInfo = walGetCurFileInfo(pWal);
  ASSERT_NE(pFileInfo, nullptr);
  int64_t lastFileFirstVer = pFileInfo->firstVer;

  char logFileName[256];
  snprintf(logFileName, sizeof(logFileName), "%s" TD_DIRSEP "%020" PRId64 ".log", pathName, lastFileFirstVer);

  // Close WAL
  walClose(pWal);
  pWal = NULL;

  // Corrupt the last file by appending garbage
  TdFilePtr pFile = taosOpenFile(logFileName, TD_FILE_WRITE | TD_FILE_APPEND);
  ASSERT_NE(pFile, nullptr);

  char garbage[200];
  memset(garbage, 0xAA, sizeof(garbage));
  int64_t written = taosWriteFile(pFile, garbage, sizeof(garbage));
  ASSERT_EQ(written, sizeof(garbage));
  taosCloseFile(&pFile);

  printf("Corrupted last WAL file: %s\n", logFileName);

  // Restart and write new data
  pWal = walOpen(pathName, &cfg);
  ASSERT_NE(pWal, nullptr);

  ASSERT_EQ(pWal->vers.lastVer, 199);

  // Write new data (version 200-249)
  for (int i = 200; i < 250; i++) {
    char newStr[100];
    sprintf(newStr, "%s-%d", ranStr, i);
    int len = strlen(newStr);
    code = walAppendLog(pWal, i, 0, syncMeta, newStr, len, 0, NULL);
    ASSERT_EQ(code, 0);
  }

  ASSERT_EQ(pWal->vers.lastVer, 249);

  // Restart and verify all data
  walClose(pWal);
  pWal = walOpen(pathName, &cfg);
  ASSERT_NE(pWal, nullptr);

  ASSERT_EQ(pWal->vers.lastVer, 249);

  // Verify we can read all data
  SWalReader* pRead = walOpenReader(pWal, 0);
  ASSERT_NE(pRead, nullptr);

  for (int i = 0; i < 250; i++) {
    code = walReadVer(pRead, i);
    ASSERT_EQ(code, 0) << "Failed to read version " << i;
    ASSERT_EQ(pRead->pHead->head.version, i);
  }

  walCloseReader(pRead);

  printf("SUCCESS: All data recovered correctly with multiple files\n");
}

// Test behavior when corruption is in the middle of a WAL file (file size unchanged).
// The repair logic triggers a full scan when fileSize != meta fileSize (e.g. appended garbage).
// For in-place overwrites the file size matches, so the scan is skipped and lastVer stays at 19.
// Reading entries at/after the corrupted offset will fail with a checksum error.
TEST_F(WalKeepEnv, corruptionInMiddleOfFile) {
  // Start with clean environment
  walClose(pWal);
  taosRemoveDir(pathName);

  SWalCfg cfg = {0};
  cfg.rollPeriod = -1;
  cfg.segSize = -1;
  cfg.retentionPeriod = 0;
  cfg.retentionSize = 0;
  cfg.level = TAOS_WAL_FSYNC;
  pWal = walOpen(pathName, &cfg);
  ASSERT_NE(pWal, nullptr);

  int code;

  // Write initial data (version 0-19)
  for (int i = 0; i < 20; i++) {
    char newStr[100];
    sprintf(newStr, "%s-%d", ranStr, i);
    int len = strlen(newStr);
    code = walAppendLog(pWal, i, 0, syncMeta, newStr, len, 0, NULL);
    ASSERT_EQ(code, 0);
  }

  SWalFileInfo* pFileInfo = walGetCurFileInfo(pWal);
  ASSERT_NE(pFileInfo, nullptr);
  int64_t validFileSize = pFileInfo->fileSize;
  int64_t firstVer = pFileInfo->firstVer;

  char logFileName[256];
  snprintf(logFileName, sizeof(logFileName), "%s" TD_DIRSEP "%020" PRId64 ".log", pathName, firstVer);

  // Close WAL
  walClose(pWal);
  pWal = NULL;

  // Corrupt by overwriting middle of file with garbage (file size unchanged)
  TdFilePtr pFile = taosOpenFile(logFileName, TD_FILE_WRITE);
  ASSERT_NE(pFile, nullptr);

  int64_t corruptOffset = validFileSize / 2;
  taosLSeekFile(pFile, corruptOffset, SEEK_SET);

  char garbage[50];
  memset(garbage, 0xBB, sizeof(garbage));
  taosWriteFile(pFile, garbage, sizeof(garbage));
  taosCloseFile(&pFile);

  printf("Corrupted middle of WAL file at offset %" PRId64 "\n", corruptOffset);

  // Restart - file size matches meta, so repair scan is skipped; lastVer stays at 19
  pWal = walOpen(pathName, &cfg);
  ASSERT_NE(pWal, nullptr);
  ASSERT_EQ(pWal->vers.lastVer, 19);

  // Reading entries at/after the corrupted offset will fail
  SWalReader* pRead = walOpenReader(pWal, 0);
  ASSERT_NE(pRead, nullptr);

  // Version 0 (before corruption) should be readable
  code = walReadVer(pRead, 0);
  ASSERT_EQ(code, 0);

  // At least one entry in the corrupted region should fail
  bool foundError = false;
  for (int i = 0; i < 20; i++) {
    if (walReadVer(pRead, i) != 0) {
      foundError = true;
      printf("Read error at version %d as expected\n", i);
      break;
    }
  }
  ASSERT_TRUE(foundError) << "Expected at least one read failure due to middle corruption";

  walCloseReader(pRead);

  printf("SUCCESS: Middle corruption detected at read time as expected\n");
}

// ---------------------------------------------------------------------------
// Recovery-scan hardening (forged framing / unbounded bodyLen / termination)
// ---------------------------------------------------------------------------

// Fill `body` with back-to-back records that are indistinguishable from real framing:
// WAL_MAGIC, a valid header CRC32C and a valid body CRC32C, all of which an entry
// proposer can precompute because none of them is keyed. `forgedVer` is the version the
// forged chain claims. This is what a WAL body looks like when someone wants the
// recovery scan to adopt their framing instead of the real record chain.
static void fillWithForgedRecords(char* body, int32_t bodyLen, int64_t forgedVer) {
  const int32_t kForgedBodyLen = 8;
  const int32_t kForgedRecLen = (int32_t)sizeof(SWalCkHead) + kForgedBodyLen;

  memset(body, 0x5A, bodyLen);

  for (int32_t pos = 0; pos + kForgedRecLen <= bodyLen; pos += kForgedRecLen) {
    SWalCkHead* pForged = (SWalCkHead*)(body + pos);
    memset(pForged, 0, sizeof(SWalCkHead));
    pForged->magic = WAL_MAGIC;
    pForged->head.version = forgedVer;
    pForged->head.bodyLen = kForgedBodyLen;
    pForged->head.msgType = 0;
    pForged->head.ingestTs = 0;
    memset(pForged->head.body, 0x5A, kForgedBodyLen);
    pForged->cksumBody = walCalcBodyCksum(pForged->head.body, kForgedBodyLen);
    pForged->cksumHead = walCalcHeadCksum(pForged);
  }
}

// Bodies carrying a forged record chain must not influence recovery at all: the segment
// has to come back with exactly the lastVer/fileSize it would have had if the bodies
// were ordinary data. The scan used to search the 3 MB below the meta-saved fileSize for
// the first WAL_MAGIC, which lands inside a body, so the forged chain decided lastVer.
TEST_F(WalKeepEnv, walScanIgnoresForgedFramingInBody) {
  walClose(pWal);
  taosRemoveDir(pathName);

  SWalCfg cfg = {0};
  cfg.rollPeriod = -1;
  cfg.segSize = -1;
  cfg.retentionPeriod = 0;
  cfg.retentionSize = 0;
  cfg.level = TAOS_WAL_FSYNC;
  taosSetSkipKeyCheckMode();
  pWal = walOpen(pathName, &cfg);
  ASSERT_NE(pWal, nullptr);

  // The old scan started its backward magic search at (meta fileSize - WAL_SCAN_BUF_SIZE),
  // so the forged chain has to cover at least that much of the segment to be the first
  // magic found. Keep a margin above the buffer size.
  //
  // kBodyLen is deliberately not a multiple of the forged record size: a forged chain
  // that happened to end exactly on the next real header would rejoin the real chain and
  // hide the bug. With a remainder, the forged chain dead-ends inside the body, which is
  // what makes the forged version the scan's answer.
  const int32_t kBodyLen = 4000;
  const int64_t kForgedVer = 1000000;
  const int32_t kRecords = (int32_t)(((int64_t)WAL_SCAN_BUF_SIZE + 512 * 1024) / kBodyLen) + 1;

  std::vector<char> body(kBodyLen);
  for (int32_t i = 0; i < kRecords; i++) {
    fillWithForgedRecords(body.data(), kBodyLen, kForgedVer);
    ASSERT_EQ(walAppendLog(pWal, i, 0, syncMeta, body.data(), kBodyLen, 0, NULL), 0);
  }

  int64_t realLastVer = kRecords - 1;
  ASSERT_EQ(pWal->vers.lastVer, realLastVer);

  SWalFileInfo* pFileInfo = walGetCurFileInfo(pWal);
  ASSERT_NE(pFileInfo, nullptr);
  int64_t realFileSize = pFileInfo->fileSize;
  int64_t firstVer = pFileInfo->firstVer;

  char logFileName[256];
  snprintf(logFileName, sizeof(logFileName), "%s" TD_DIRSEP "%020" PRId64 ".log", pathName, firstVer);

  // meta is saved on close, then an unclean shutdown is simulated by making the on-disk
  // size differ from the saved one -- which is what makes walOpen run the scan
  walClose(pWal);
  pWal = NULL;

  TdFilePtr pFile = taosOpenFile(logFileName, TD_FILE_WRITE | TD_FILE_APPEND);
  ASSERT_NE(pFile, nullptr);
  char garbage[64];
  memset(garbage, 0xFF, sizeof(garbage));
  ASSERT_EQ(taosWriteFile(pFile, garbage, sizeof(garbage)), sizeof(garbage));
  taosCloseFile(&pFile);

  pWal = walOpen(pathName, &cfg);
  ASSERT_NE(pWal, nullptr);

  // the forged version must be nowhere in sight, and the damaged tail must be the only
  // thing that was dropped
  ASSERT_EQ(pWal->vers.lastVer, realLastVer);
  pFileInfo = walGetCurFileInfo(pWal);
  ASSERT_NE(pFileInfo, nullptr);
  ASSERT_EQ(pFileInfo->fileSize, realFileSize);

  // and the real records are all still readable
  SWalReader* pRead = walOpenReader(pWal, 0);
  ASSERT_NE(pRead, nullptr);
  for (int64_t ver : {(int64_t)0, realLastVer / 2, realLastVer}) {
    ASSERT_EQ(walReadVer(pRead, ver), 0) << "failed to read index " << ver;
    ASSERT_EQ(pRead->pHead->head.version, ver);
    ASSERT_EQ(pRead->pHead->head.bodyLen, kBodyLen);
  }
  walCloseReader(pRead);
}

// A header declaring a negative bodyLen must be rejected before the length reaches a
// checksum, a read or an offset advance. walValidBodyCksum passes bodyLen to
// taosCheckChecksum as a uint32_t, so -1 used to mean "CRC32C about 4 GB of heap".
TEST_F(WalKeepEnv, walScanRejectsNegativeBodyLen) {
  walResetEnv();

  char newStr[100];
  sprintf(newStr, "%s-%d", ranStr, 0);
  int len = strlen(newStr);
  ASSERT_EQ(walAppendLog(pWal, 0, 0, syncMeta, newStr, len, 0, NULL), 0);

  // append a header whose checksum is valid but whose bodyLen is negative
  SWalCkHead forged;
  memset(&forged, 0, sizeof(forged));
  forged.magic = WAL_MAGIC;
  forged.head.version = 1;
  forged.head.bodyLen = -1;
  forged.head.msgType = 0;
  forged.head.ingestTs = 0;
  forged.head.syncMeta = syncMeta;
  forged.cksumBody = 0;
  forged.cksumHead = walCalcHeadCksum(&forged);
  ASSERT_EQ(taosWriteFile(pWal->pLogFile, &forged, sizeof(forged)), sizeof(forged));

  int64_t lastVer = -1;
  int32_t code = walScanLogGetLastVer(pWal, 0, &lastVer);

  // the valid record survives, the bogus header is reported and dropped
  ASSERT_NE(code, 0);
  ASSERT_EQ(lastVer, 0);
}

// The scan must terminate on every path. The window-based scan exited its outer loop
// only on terrno != 0 or "window reached EOF"; a forward-stage header failure set
// neither, so a segment with more than WAL_SCAN_BUF_SIZE of trailing non-record bytes
// made walOpen re-read the same window forever.
TEST_F(WalKeepEnv, walScanTerminatesOnLongGarbageTail) {
  walClose(pWal);
  taosRemoveDir(pathName);

  SWalCfg cfg = {0};
  cfg.rollPeriod = -1;
  cfg.segSize = -1;
  cfg.retentionPeriod = 0;
  cfg.retentionSize = 0;
  cfg.level = TAOS_WAL_FSYNC;
  taosSetSkipKeyCheckMode();
  pWal = walOpen(pathName, &cfg);
  ASSERT_NE(pWal, nullptr);

  for (int i = 0; i < 10; i++) {
    char newStr[100];
    sprintf(newStr, "%s-%d", ranStr, i);
    int len = strlen(newStr);
    ASSERT_EQ(walAppendLog(pWal, i, 0, syncMeta, newStr, len, 0, NULL), 0);
  }

  SWalFileInfo* pFileInfo = walGetCurFileInfo(pWal);
  ASSERT_NE(pFileInfo, nullptr);
  int64_t realFileSize = pFileInfo->fileSize;
  int64_t firstVer = pFileInfo->firstVer;

  char logFileName[256];
  snprintf(logFileName, sizeof(logFileName), "%s" TD_DIRSEP "%020" PRId64 ".log", pathName, firstVer);

  walClose(pWal);
  pWal = NULL;

  // more than one scan buffer worth of trailing garbage: the records end well below
  // (EOF - WAL_SCAN_BUF_SIZE), which is exactly the case that used to spin
  TdFilePtr pFile = taosOpenFile(logFileName, TD_FILE_WRITE | TD_FILE_APPEND);
  ASSERT_NE(pFile, nullptr);
  std::vector<char> garbage((size_t)WAL_SCAN_BUF_SIZE + 1024 * 1024, (char)0xFF);
  ASSERT_EQ(taosWriteFile(pFile, garbage.data(), garbage.size()), (int64_t)garbage.size());
  taosCloseFile(&pFile);

  pWal = walOpen(pathName, &cfg);
  ASSERT_NE(pWal, nullptr);

  ASSERT_EQ(pWal->vers.lastVer, 9);
  pFileInfo = walGetCurFileInfo(pWal);
  ASSERT_NE(pFileInfo, nullptr);
  ASSERT_EQ(pFileInfo->fileSize, realFileSize);
}

TEST_F(WalKeepEnv, walReaderFindVerByIngestTsUsesHeaderLowerBound) {
  walResetEnv();
  for (int i = 0; i < 6; ++i) {
    taosMsleep(2);
    char body[64];
    snprintf(body, sizeof(body), "%s-%d", ranStr, i);
    ASSERT_EQ(walAppendLog(pWal, i, 0, syncMeta, body, (int32_t)strlen(body), 0, NULL), 0);
  }
  ASSERT_EQ(walCommit(pWal, 5), 0);

  SWalReader* reader = walOpenReader(pWal, 0);
  ASSERT_NE(reader, nullptr);

  int64_t ingestTs[6] = {0};
  for (int i = 0; i < 6; ++i) {
    ASSERT_EQ(walReadVer(reader, i), 0);
    ingestTs[i] = reader->pHead->head.ingestTs;
    if (i > 0) ASSERT_LE(ingestTs[i - 1], ingestTs[i]);
  }

  auto expectedStart = [&](int64_t beginVer, int64_t endVer, int64_t cutoffUs) {
    for (int64_t ver = beginVer; ver < endVer; ++ver) {
      if (ingestTs[ver] >= cutoffUs) return ver;
    }
    return endVer;
  };

  struct Case {
    int64_t beginVer;
    int64_t endVer;
    int64_t cutoffUs;
  };
  const Case cases[] = {
      {0, 6, INT64_MIN},
      {0, 6, ingestTs[2]},
      {0, 6, ingestTs[4] + 1},
      {0, 6, INT64_MAX},
      {2, 5, ingestTs[1]},
      {2, 5, ingestTs[4]},
      {2, 5, ingestTs[4] + 1},
  };
  for (const Case& testCase : cases) {
    SWalIngestTsLookupResult result = {};
    ASSERT_EQ(walReaderFindVerByIngestTs(reader, testCase.beginVer, testCase.endVer,
                                         testCase.cutoffUs, &result),
              0);
    EXPECT_EQ(expectedStart(testCase.beginVer, testCase.endVer, testCase.cutoffUs), result.ver);
    EXPECT_FALSE(result.requiredPrefixMissing);
  }

  SWalIngestTsLookupResult result = {};
  ASSERT_EQ(walReaderFindVerByIngestTs(reader, 3, 3, INT64_MAX, &result), 0);
  EXPECT_EQ(3, result.ver);
  ASSERT_EQ(walReaderFindVerByIngestTs(reader, 6, 10, INT64_MIN, &result), 0);
  EXPECT_EQ(6, result.ver);

  // Reusing the reader after a lookup must not continue from the header cursor
  // left by the binary search. Repeat a single-version lookup and then seek/read
  // the returned record through the normal body path.
  ASSERT_EQ(walReaderFindVerByIngestTs(reader, 2, 3, ingestTs[2], &result), 0);
  EXPECT_EQ(2, result.ver);
  ASSERT_EQ(walReaderFindVerByIngestTs(reader, 2, 3, ingestTs[2], &result), 0);
  EXPECT_EQ(2, result.ver);
  ASSERT_EQ(walReaderSeekVer(reader, 2), 0);
  ASSERT_EQ(walReadVer(reader, 2), 0);
  EXPECT_EQ(ingestTs[2], reader->pHead->head.ingestTs);
  walCloseReader(reader);
}
