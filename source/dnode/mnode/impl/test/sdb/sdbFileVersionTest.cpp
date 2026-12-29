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

/**
 * @file sdbFileVersionTest.cpp
 * @author Wang Mingming
 * @brief SDB versioned file header tests
 *
 * @copyright Copyright (c) 2026
 *
 */

#include <gtest/gtest.h>

#include <limits>
#include <cstring>
#include <vector>

#include "sdb.h"
#include "tchecksum.h"
#include "tglobal.h"
#include "tjson.h"

extern "C" void dumpHeader(SSdb *pSdb, SJson *json);

namespace {

void putI32(std::vector<uint8_t> &buf, size_t offset, int32_t value) {
  memcpy(buf.data() + offset, &value, sizeof(value));
}

void putI64(std::vector<uint8_t> &buf, size_t offset, int64_t value) {
  memcpy(buf.data() + offset, &value, sizeof(value));
}

void putU32Le(std::vector<uint8_t> &buf, size_t offset, uint32_t value) {
  for (int32_t index = 0; index < 4; ++index) {
    buf[offset + index] = static_cast<uint8_t>((value >> (index * 8)) & 0xff);
  }
}

void putU64Le(std::vector<uint8_t> &buf, size_t offset, uint64_t value) {
  for (int32_t index = 0; index < 8; ++index) {
    buf[offset + index] = static_cast<uint8_t>((value >> (index * 8)) & 0xff);
  }
}

std::vector<uint8_t> makeV1Header() {
  std::vector<uint8_t> header(SDB_FILE_V1_HEADER_SIZE, 0);
  putI64(header, 0, 1);
  putI64(header, 8, 100);
  putI64(header, 16, 200);
  putI64(header, 24, 300);
  size_t offset = 32;
  for (int32_t index = 0; index < 24; ++index, offset += 8) {
    putI64(header, offset, index + 1000);
  }
  for (int32_t index = 0; index < 24; ++index, offset += 8) {
    putI64(header, offset, index + 2000);
  }
  for (int32_t index = 24; index < 56; ++index) {
    putI64(header, offset, index + 1000);
    offset += 8;
    putI64(header, offset, index + 2000);
    offset += 8;
  }
  return header;
}

std::vector<uint8_t> makeV2Header(int32_t tableCount) {
  const uint32_t length = SDB_FILE_V2_HEADER_FIXED_SIZE + tableCount * SDB_FILE_V2_ENTRY_SIZE;
  std::vector<uint8_t> header(length, 0);
  putU64Le(header, 0, 2);
  putU32Le(header, 8, length);
  putU32Le(header, 12, static_cast<uint32_t>(tableCount));
  putU64Le(header, 16, 101);
  putU64Le(header, 24, 202);
  putU64Le(header, 32, 303);
  putU32Le(header, 40, 0);
  putU32Le(header, 44, SDB_FILE_V2_ENTRY_SIZE);
  putU64Le(header, 48, 0);
  putU32Le(header, 60, 0);
  for (int32_t index = 0; index < tableCount; ++index) {
    size_t offset = SDB_FILE_V2_HEADER_FIXED_SIZE + index * SDB_FILE_V2_ENTRY_SIZE;
    putU64Le(header, offset, static_cast<uint64_t>(index + 1000));
    putU64Le(header, offset + 8, static_cast<uint64_t>(index + 2000));
  }
  uint32_t checksum =
      static_cast<uint32_t>(taosCalcChecksum(0, header.data(), static_cast<int32_t>(header.size())));
  putU32Le(header, 56, checksum);
  return header;
}

typedef struct SSimpleObj {
  int32_t key;
  int32_t value;
} SSimpleObj;

int32_t gSimpleEncodeType = SDB_USER;

SSdbRaw *simpleEncode(SSimpleObj *object) {
  SSdbRaw *raw = sdbAllocRaw((ESdbType)gSimpleEncodeType, 1, sizeof(*object));
  if (raw == NULL) return NULL;
  int32_t offset = 0;
  if (sdbSetRawInt32(raw, offset, object->key) != 0) {
    sdbFreeRaw(raw);
    return NULL;
  }
  offset += sizeof(object->key);
  if (sdbSetRawInt32(raw, offset, object->value) != 0 || sdbSetRawDataLen(raw, offset + sizeof(object->value)) != 0) {
    sdbFreeRaw(raw);
    return NULL;
  }
  return raw;
}

SSdbRow *simpleDecode(SSdbRaw *raw) {
  SSdbRow *row = sdbAllocRow(sizeof(SSimpleObj));
  if (row == NULL) return NULL;
  SSimpleObj *object = static_cast<SSimpleObj *>(sdbGetRowObj(row));
  int32_t offset = 0;
  if (sdbGetRawInt32(raw, offset, &object->key) != 0) {
    taosMemoryFree(row);
    return NULL;
  }
  offset += sizeof(object->key);
  if (sdbGetRawInt32(raw, offset, &object->value) != 0) {
    taosMemoryFree(row);
    return NULL;
  }
  return row;
}

int32_t simpleInsert(SSdb *, void *) { return 0; }
int32_t simpleUpdate(SSdb *, void *, void *) { return 0; }
int32_t simpleDrop(SSdb *, void *) { return 0; }
int32_t simpleDelete(SSdb *, void *, bool) { return 0; }

int32_t classifySimple(const SSdb *, const SSdbRaw *, int32_t *fileVersion) {
  *fileVersion = SDB_FILE_VERSION_INITIAL;
  return 0;
}

int32_t classifyV2(const SSdb *, const SSdbRaw *, int32_t *fileVersion) {
  *fileVersion = SDB_FILE_VERSION_CURRENT;
  return 0;
}

// Classifier whose answer for SDB_USER can be switched after rows were written, so a test can make
// one table's raw newer than the version the file header was written for.
int32_t gUserClassifyVersion = SDB_FILE_VERSION_INITIAL;

int32_t classifyUserByFlag(const SSdb *, const SSdbRaw *raw, int32_t *fileVersion) {
  *fileVersion = (raw != nullptr && raw->type == SDB_USER) ? gUserClassifyVersion : SDB_FILE_VERSION_INITIAL;
  return 0;
}

// Per-table encoders: simpleEncode stamps the raw with the current gSimpleEncodeType, which one
// shared encoder cannot resolve correctly once a test registers two tables.
SSdbRaw *simpleEncodeUser(SSimpleObj *object) {
  gSimpleEncodeType = SDB_USER;
  return simpleEncode(object);
}

SSdbRaw *simpleEncodeTrans(SSimpleObj *object) {
  gSimpleEncodeType = SDB_TRANS;
  return simpleEncode(object);
}

int32_t keepRaw(SSdbRaw *, void *, SSdbRaw **newRaw) {
  if (newRaw != NULL) *newRaw = nullptr;
  return 0;
}

int32_t visitRaw(SSdbRaw *, void *) { return 0; }

int32_t rewriteToV2Raw(SSdbRaw *raw, void *param, SSdbRaw **newRaw) {
  if (param != nullptr) ++*static_cast<int32_t *>(param);
  SSimpleObj object = {};
  object.key = raw != nullptr ? ((SSdbRaw *)raw)->type : 1;
  object.value = 99;
  gSimpleEncodeType = SDB_TRANS;
  *newRaw = simpleEncode(&object);
  return *newRaw == nullptr ? terrno : 0;
}

SSdb *createTestSdb(const char *name) {
  char path[PATH_MAX] = {0};
  snprintf(path, sizeof(path), TD_TMP_DIR_PATH "sdb-version-%s", name);
  taosRemoveDir(path);
  SSdbOpt option = {};
  option.path = path;
  SSdb *sdb = sdbInit(&option);
  return sdb;
}

void registerSimpleTable(SSdb *sdb, ESdbType type, SdbClassifyFileVersionFp classifier,
                         SdbEncodeFp encodeFp = (SdbEncodeFp)simpleEncode) {
  gSimpleEncodeType = type;
  SSdbTable table = {};
  table.sdbType = type;
  table.keyType = SDB_KEY_INT32;
  table.encodeFp = encodeFp;
  table.decodeFp = (SdbDecodeFp)simpleDecode;
  table.insertFp = simpleInsert;
  table.updateFp = simpleUpdate;
  table.dropFp = simpleDrop;
  table.deleteFp = simpleDelete;
  table.classifyFileVersionFp = classifier;
  ASSERT_EQ(sdbSetTable(sdb, table), 0);
}

void insertSimple(SSdb *sdb, int32_t key, int32_t value) {
  SSimpleObj object = {};
  object.key = key;
  object.value = value;
  SSdbRaw *raw = simpleEncode(&object);
  ASSERT_NE(raw, nullptr);
  ASSERT_EQ(sdbSetRawStatus(raw, SDB_STATUS_READY), 0);
  ASSERT_EQ(sdbWriteWithoutFree(sdb, raw), 0);
}

SSdbFileHeader readFileHeaderAt(const char *path) {
  TdFilePtr file = taosOpenFile(path, TD_FILE_READ);
  EXPECT_NE(file, nullptr);
  uint8_t buffer[SDB_FILE_MAX_HEADER_SIZE] = {0};
  int64_t length = taosReadFile(file, buffer, sizeof(buffer));
  EXPECT_GT(length, 0);
  EXPECT_EQ(taosCloseFile(&file), 0);
  SSdbFileHeader header{};
  EXPECT_EQ(sdbParseFileHeader(buffer, length, &header), 0);
  return header;
}

void writeRawRecord(TdFilePtr file, SSdbRaw *raw) {
  ASSERT_NE(file, nullptr);
  ASSERT_NE(raw, nullptr);
  ASSERT_EQ(taosWriteFile(file, raw, sizeof(SSdbRaw)), static_cast<int64_t>(sizeof(SSdbRaw)));
  ASSERT_EQ(taosWriteFile(file, raw->pData, raw->dataLen), raw->dataLen);
  int32_t checksum = taosCalcChecksum(0, reinterpret_cast<uint8_t *>(raw),
                                      sizeof(SSdbRaw) + raw->dataLen);
  ASSERT_EQ(taosWriteFile(file, &checksum, sizeof(checksum)), static_cast<int64_t>(sizeof(checksum)));
}

int32_t writeHeaderFile(const char *path, const SSdbFileHeader &header) {
  TdFilePtr file = taosOpenFile(path, TD_FILE_CREATE | TD_FILE_WRITE | TD_FILE_TRUNC);
  if (file == nullptr) return terrno;
  uint8_t bytes[SDB_FILE_MAX_HEADER_SIZE] = {0};
  int64_t length = 0;
  int32_t code = sdbSerializeFileHeader(&header, bytes, sizeof(bytes), &length);
  if (code == 0 && taosWriteFile(file, bytes, length) != length) code = terrno;
  int32_t closeCode = taosCloseFile(&file);
  return code == 0 ? closeCode : code;
}

}  // namespace

class SdbFileVersionFixture : public testing::Test {
 protected:
  void SetUp() override {
    savedKeyStatus = tsEncryptKeysStatus;
    tsEncryptKeysStatus = TSDB_ENCRYPT_KEY_STAT_NOT_EXIST;
  }

  void TearDown() override { tsEncryptKeysStatus = savedKeyStatus; }

 private:
  int32_t savedKeyStatus = 0;
};

TEST(SdbFileVersion, ParsesFixedV1HeaderAndKeepsSlotFiftyFive) {
  std::vector<uint8_t> bytes = makeV1Header();
  SSdbFileHeader header{};

  ASSERT_EQ(sdbParseFileHeader(bytes.data(), static_cast<int64_t>(bytes.size()), &header), 0);
  EXPECT_EQ(header.fileVersion, 1);
  EXPECT_EQ(header.headerLength, SDB_FILE_V1_HEADER_SIZE);
  EXPECT_EQ(header.tableCount, SDB_FILE_V1_TABLE_COUNT);
  EXPECT_EQ(header.applyIndex, 100);
  EXPECT_EQ(header.applyTerm, 200);
  EXPECT_EQ(header.applyConfig, 300);
  EXPECT_EQ(header.maxId[0], 1000);
  EXPECT_EQ(header.tableVer[0], 2000);
  EXPECT_EQ(header.maxId[55], 1055);
  EXPECT_EQ(header.tableVer[55], 2055);
}

TEST(SdbFileVersion, ParsesSelfDescribedV2HeaderBeforeP3AddsTables) {
  std::vector<uint8_t> bytes = makeV2Header(57);
  SSdbFileHeader header{};

  ASSERT_EQ(sdbParseFileHeader(bytes.data(), static_cast<int64_t>(bytes.size()), &header), 0);
  EXPECT_EQ(header.fileVersion, 2);
  EXPECT_EQ(header.headerLength, 64 + 57 * 16);
  EXPECT_EQ(header.tableCount, 57);
  EXPECT_EQ(header.applyIndex, 101);
  EXPECT_EQ(header.applyTerm, 202);
  EXPECT_EQ(header.applyConfig, 303);
  EXPECT_EQ(header.maxId[55], 1055);
  EXPECT_EQ(header.tableVer[55], 2055);
  EXPECT_EQ(header.maxId[56], 1056);
  EXPECT_EQ(header.tableVer[56], 2056);
}

TEST(SdbFileVersion, RejectsCorruptAndUnknownV2Headers) {
  SSdbFileHeader header{};

  std::vector<uint8_t> checksum = makeV2Header(57);
  checksum[70] ^= 0x7f;
  EXPECT_EQ(sdbParseFileHeader(checksum.data(), static_cast<int64_t>(checksum.size()), &header),
            TSDB_CODE_FILE_CORRUPTED);

  std::vector<uint8_t> version = makeV2Header(57);
  putU64Le(version, 0, 3);
  EXPECT_EQ(sdbParseFileHeader(version.data(), static_cast<int64_t>(version.size()), &header),
            TSDB_CODE_SDB_INVALID_DATA_VER);

  std::vector<uint8_t> truncated = makeV2Header(57);
  truncated.resize(80);
  EXPECT_EQ(sdbParseFileHeader(truncated.data(), static_cast<int64_t>(truncated.size()), &header),
            TSDB_CODE_FILE_CORRUPTED);
}

TEST(SdbFileVersion, ValidatesRawTypesAgainstHeaderVersion) {
  std::vector<uint8_t> v1Bytes = makeV1Header();
  SSdbFileHeader v1{};
  ASSERT_EQ(sdbParseFileHeader(v1Bytes.data(), static_cast<int64_t>(v1Bytes.size()), &v1), 0);
  EXPECT_EQ(sdbValidateRawTypeForHeader(&v1, 0), 0);
  EXPECT_EQ(sdbValidateRawTypeForHeader(&v1, 55), 0);
  EXPECT_EQ(sdbValidateRawTypeForHeader(&v1, 56), TSDB_CODE_SDB_INVALID_DATA_VER);
  EXPECT_EQ(sdbValidateRawTypeForHeader(&v1, -1), TSDB_CODE_SDB_INVALID_DATA_VER);

  std::vector<uint8_t> v2Bytes = makeV2Header(57);
  SSdbFileHeader v2{};
  ASSERT_EQ(sdbParseFileHeader(v2Bytes.data(), static_cast<int64_t>(v2Bytes.size()), &v2), 0);
  EXPECT_EQ(sdbValidateRawTypeForHeader(&v2, 56), 0);
  EXPECT_EQ(sdbValidateRawTypeForHeader(&v2, 57), TSDB_CODE_SDB_INVALID_DATA_VER);
}

TEST(SdbFileVersion, DetectsCqTopicSubtypeWithoutTableRegistration) {
  const int32_t offset = TSDB_TOPIC_FNAME_LEN + TSDB_DB_FNAME_LEN + TSDB_USER_LEN +
                         3 * (int32_t)sizeof(int64_t) + (int32_t)sizeof(int64_t) +
                         (int32_t)sizeof(int32_t);
  SSdbRaw *raw = sdbAllocRaw(SDB_TOPIC, 1, offset + 1);
  ASSERT_NE(raw, nullptr);
  ASSERT_EQ(sdbSetRawInt8(raw, offset, TOPIC_SUB_TYPE__CQ), 0);
  SSdb sdb{};
  int32_t version = 0;
  ASSERT_EQ(sdbClassifyRawFileVersion(&sdb, raw, &version), 0);
  EXPECT_EQ(version, 2);
  sdbFreeRaw(raw);
}

TEST_F(SdbFileVersionFixture, PromotesCommittedV1FileWithoutNewData) {
  SSdb *sdb = createTestSdb("promote");
  ASSERT_NE(sdb, nullptr);
  registerSimpleTable(sdb, SDB_USER, classifySimple);
  insertSimple(sdb, 1, 10);
  sdbSetApplyInfo(sdb, 10, 2, 3);
  sdb->commitIndex = 9;
  sdb->commitTerm = 1;
  sdb->commitConfig = 2;
  ASSERT_EQ(sdbWriteFile(sdb, 0), 0);

  char path[PATH_MAX] = {0};
  snprintf(path, sizeof(path), "%s%ssdb.data", sdb->currDir, TD_DIRSEP);
  SSdbFileHeader v1 = readFileHeaderAt(path);
  EXPECT_EQ(v1.fileVersion, 1);
  EXPECT_EQ(sdbGetWrittenFileVersion(sdb), 1);

  ASSERT_EQ(sdbRequireFileVersion(sdb, SDB_FILE_VERSION_CURRENT), 0);
  ASSERT_EQ(sdbWriteFile(sdb, 0), 0);
  SSdbFileHeader v2 = readFileHeaderAt(path);
  EXPECT_EQ(v2.fileVersion, 2);
  EXPECT_EQ(v2.applyIndex, 10);
  EXPECT_EQ(v2.applyTerm, 2);
  EXPECT_EQ(v2.applyConfig, 3);
  EXPECT_EQ(sdbGetWrittenFileVersion(sdb), 2);
  EXPECT_EQ(sdbGetRequiredFileVersion(sdb), 2);
  sdbCleanup(sdb);
}

TEST_F(SdbFileVersionFixture, ClassifierMakesCqRowsRequireV2BeforeDecode) {
  SSdb *sdb = createTestSdb("classifier");
  ASSERT_NE(sdb, nullptr);
  registerSimpleTable(sdb, SDB_CQ_TOPIC_STATE, classifyV2);
  insertSimple(sdb, 1, 20);
  sdbSetApplyInfo(sdb, 20, 2, 3);
  ASSERT_EQ(sdbGetRequiredFileVersion(sdb), 2);
  ASSERT_EQ(sdbWriteFile(sdb, 0), 0);

  char path[PATH_MAX] = {0};
  snprintf(path, sizeof(path), "%s%ssdb.data", sdb->currDir, TD_DIRSEP);
  SSdbFileHeader header = readFileHeaderAt(path);
  EXPECT_EQ(header.fileVersion, 2);
  sdbCleanup(sdb);
}

TEST_F(SdbFileVersionFixture, SnapshotUpgradeUsesCheckpointBoundaryAndCopiesMetadata) {
  SSdb *sdb = createTestSdb("snapshot");
  ASSERT_NE(sdb, nullptr);
  registerSimpleTable(sdb, SDB_USER, classifySimple);
  insertSimple(sdb, 1, 30);
  sdbSetApplyInfo(sdb, 30, 4, 5);
  sdb->commitIndex = 20;
  sdb->commitTerm = 3;
  sdb->commitConfig = 4;
  ASSERT_EQ(sdbRequireFileVersion(sdb, SDB_FILE_VERSION_CURRENT), 0);

  int32_t copied = 0;
  auto copyMeta = [](void *param) {
    ++*static_cast<int32_t *>(param);
    return 0;
  };
  SSdbIter *iter = nullptr;
  int64_t index = 0;
  int64_t term = 0;
  int64_t config = 0;
  ASSERT_EQ(sdbStartReadWithMetaCopy(sdb, &iter, &index, &term, &config, copyMeta, &copied), 0);
  ASSERT_NE(iter, nullptr);
  EXPECT_EQ(copied, 1);
  EXPECT_EQ(index, 30);
  EXPECT_EQ(term, 4);
  EXPECT_EQ(config, 5);
  sdbStopRead(sdb, iter);

  char path[PATH_MAX] = {0};
  snprintf(path, sizeof(path), "%s%ssdb.data", sdb->currDir, TD_DIRSEP);
  SSdbFileHeader header = readFileHeaderAt(path);
  EXPECT_EQ(header.fileVersion, 2);
  EXPECT_EQ(header.applyIndex, 30);
  sdbCleanup(sdb);
}

// A metadata copy must observe every applied change, including rows that are still below the normal
// write threshold. Skipping the flush would copy the previous sdb.data and silently lose them.
TEST_F(SdbFileVersionFixture, MetaCopyFlushesPendingChangesBeforeCopying) {
  SSdb *sdb = createTestSdb("meta-copy-flush");
  ASSERT_NE(sdb, nullptr);
  registerSimpleTable(sdb, SDB_USER, classifySimple);
  insertSimple(sdb, 1, 10);
  sdbSetApplyInfo(sdb, 5, 1, 1);
  sdb->commitIndex = 4;
  sdb->commitTerm = 1;
  sdb->commitConfig = 1;
  ASSERT_EQ(sdbWriteFile(sdb, 0), 0);

  insertSimple(sdb, 2, 20);
  sdbSetApplyInfo(sdb, 6, 1, 1);
  sdb->commitIndex = 5;

  int32_t copied = 0;
  auto    copyMeta = [](void *param) {
    ++*static_cast<int32_t *>(param);
    return 0;
  };
  SSdbIter *iter = nullptr;
  int64_t   index = 0;
  int64_t   term = 0;
  int64_t   config = 0;
  ASSERT_EQ(sdbStartReadWithMetaCopy(sdb, &iter, &index, &term, &config, copyMeta, &copied), 0);
  ASSERT_NE(iter, nullptr);
  EXPECT_EQ(copied, 1);
  EXPECT_EQ(index, 6);

  SSdbFileHeader copiedHeader = readFileHeaderAt(iter->name);
  EXPECT_EQ(copiedHeader.applyIndex, 6);
  sdbStopRead(sdb, iter);
  sdbCleanup(sdb);
}

// SDB_USER is written before SDB_TRANS (the loop walks table indexes downwards). A failure while
// encoding SDB_USER must abort the whole snapshot instead of being cleared by the SDB_TRANS write
// that follows it.
TEST_F(SdbFileVersionFixture, WriteFailureInOneTableDoesNotReplaceCurrentSnapshot) {
  SSdb *sdb = createTestSdb("write-failure");
  ASSERT_NE(sdb, nullptr);
  gUserClassifyVersion = SDB_FILE_VERSION_INITIAL;
  registerSimpleTable(sdb, SDB_USER, classifyUserByFlag, (SdbEncodeFp)simpleEncodeUser);
  registerSimpleTable(sdb, SDB_TRANS, classifyUserByFlag, (SdbEncodeFp)simpleEncodeTrans);

  gSimpleEncodeType = SDB_USER;
  insertSimple(sdb, 1, 10);
  gSimpleEncodeType = SDB_TRANS;
  insertSimple(sdb, 2, 20);
  sdbSetApplyInfo(sdb, 5, 1, 1);
  sdb->commitIndex = 4;
  sdb->commitTerm = 1;
  sdb->commitConfig = 1;
  ASSERT_EQ(sdbWriteFile(sdb, 0), 0);

  char path[PATH_MAX] = {0};
  snprintf(path, sizeof(path), "%s%ssdb.data", sdb->currDir, TD_DIRSEP);
  SSdbFileHeader before = readFileHeaderAt(path);
  ASSERT_EQ(before.applyIndex, 5);

  // SDB_USER now encodes with a version newer than the current v1 file, so the write must fail
  // without touching the file or the commit position even though SDB_TRANS succeeds afterwards.
  gUserClassifyVersion = SDB_FILE_VERSION_CURRENT;
  sdbSetApplyInfo(sdb, 10, 2, 2);
  sdb->commitIndex = 5;
  EXPECT_NE(sdbWriteFile(sdb, 0), 0);

  SSdbFileHeader after = readFileHeaderAt(path);
  EXPECT_EQ(after.applyIndex, 5);
  EXPECT_EQ(after.fileVersion, before.fileVersion);
  EXPECT_EQ(sdbGetWrittenFileVersion(sdb), before.fileVersion);
  EXPECT_EQ(sdb->commitIndex, 5);

  gUserClassifyVersion = SDB_FILE_VERSION_INITIAL;
  sdbCleanup(sdb);
}

TEST_F(SdbFileVersionFixture, InspectAndRewritePreserveV2HeaderAndRows) {
  SSdb *sdb = createTestSdb("rewrite");
  ASSERT_NE(sdb, nullptr);
  registerSimpleTable(sdb, SDB_CQ_TOPIC_STATE, classifyV2);
  insertSimple(sdb, 1, 40);
  sdbSetApplyInfo(sdb, 40, 6, 7);
  ASSERT_EQ(sdbWriteFile(sdb, 0), 0);

  char path[PATH_MAX] = {0};
  snprintf(path, sizeof(path), "%s%ssdb.data", sdb->currDir, TD_DIRSEP);
  SSdb inspect = {0};
  inspect.requiredFileVersion = SDB_FILE_VERSION_INITIAL;
  inspect.writtenFileVersion = SDB_FILE_VERSION_INITIAL;
  ASSERT_EQ(sdbInspectFile(path, false, &inspect, visitRaw, nullptr), 0);
  EXPECT_EQ(inspect.readFileVersion, 2);

  ASSERT_EQ(sdbRewriteFile(path, false, keepRaw, nullptr), 0);
  SSdbFileHeader header = readFileHeaderAt(path);
  EXPECT_EQ(header.fileVersion, 2);
  EXPECT_EQ(header.applyIndex, 40);
  EXPECT_EQ(header.applyTerm, 6);
  EXPECT_EQ(header.applyConfig, 7);
  sdbCleanup(sdb);
}

TEST_F(SdbFileVersionFixture, RejectsInvalidSnapshotBeforeReplacingCurrentFile) {
  SSdb *sdb = createTestSdb("candidate");
  ASSERT_NE(sdb, nullptr);
  registerSimpleTable(sdb, SDB_USER, classifySimple);
  insertSimple(sdb, 1, 50);
  sdbSetApplyInfo(sdb, 50, 8, 9);
  sdb->commitIndex = 49;
  ASSERT_EQ(sdbWriteFile(sdb, 0), 0);

  char path[PATH_MAX] = {0};
  snprintf(path, sizeof(path), "%s%ssdb.data", sdb->currDir, TD_DIRSEP);
  SSdbFileHeader before = readFileHeaderAt(path);

  SSdbIter *iter = nullptr;
  ASSERT_EQ(sdbStartWrite(sdb, &iter), 0);
  std::vector<uint8_t> invalid(SDB_FILE_V1_HEADER_SIZE, 0);
  ASSERT_EQ(sdbDoWrite(sdb, iter, invalid.data(), static_cast<int32_t>(invalid.size())), 0);
  EXPECT_NE(sdbStopWrite(sdb, iter, true, 50, 8, 9), 0);

  SSdbFileHeader after = readFileHeaderAt(path);
  EXPECT_EQ(after.fileVersion, before.fileVersion);
  EXPECT_EQ(after.applyIndex, before.applyIndex);
  EXPECT_EQ(after.applyTerm, before.applyTerm);
  EXPECT_EQ(after.applyConfig, before.applyConfig);
  sdbCleanup(sdb);
}

TEST_F(SdbFileVersionFixture, SnapshotTransferInstallsV2AfterCandidateValidation) {
  SSdb *source = createTestSdb("transfer-source");
  SSdb *target = createTestSdb("transfer-target");
  ASSERT_NE(source, nullptr);
  ASSERT_NE(target, nullptr);
  registerSimpleTable(source, SDB_CQ_TOPIC_STATE, classifyV2);
  registerSimpleTable(target, SDB_CQ_TOPIC_STATE, classifyV2);
  insertSimple(source, 1, 60);
  sdbSetApplyInfo(source, 60, 10, 11);
  ASSERT_EQ(sdbWriteFile(source, 0), 0);

  SSdbIter *reader = nullptr;
  SSdbIter *writer = nullptr;
  int64_t index = 0;
  int64_t term = 0;
  int64_t config = 0;
  ASSERT_EQ(sdbStartRead(source, &reader, &index, &term, &config), 0);
  ASSERT_EQ(sdbStartWrite(target, &writer), 0);
  while (true) {
    void *buffer = nullptr;
    int32_t length = 0;
    ASSERT_EQ(sdbDoRead(source, reader, &buffer, &length), 0);
    if (buffer == nullptr) break;
    ASSERT_GT(length, 0);
    ASSERT_EQ(sdbDoWrite(target, writer, buffer, length), 0);
    taosMemoryFree(buffer);
  }
  sdbStopRead(source, reader);
  ASSERT_EQ(sdbStopWrite(target, writer, true, index, term, config), 0);

  char path[PATH_MAX] = {0};
  snprintf(path, sizeof(path), "%s%ssdb.data", target->currDir, TD_DIRSEP);
  SSdbFileHeader header = readFileHeaderAt(path);
  EXPECT_EQ(header.fileVersion, 2);
  EXPECT_EQ(header.applyIndex, 60);
  EXPECT_EQ(header.applyTerm, 10);
  EXPECT_EQ(header.applyConfig, 11);
  sdbCleanup(source);
  sdbCleanup(target);
}

TEST_F(SdbFileVersionFixture, RewritePromotesLegacyV1CqFileToV2) {
  SSdb *sdb = createTestSdb("rewrite-legacy-cq");
  ASSERT_NE(sdb, nullptr);
  char path[PATH_MAX] = {0};
  snprintf(path, sizeof(path), "%s%ssdb.data", sdb->currDir, TD_DIRSEP);
  TdFilePtr file = taosOpenFile(path, TD_FILE_CREATE | TD_FILE_WRITE | TD_FILE_TRUNC);
  ASSERT_NE(file, nullptr);

  SSdbFileHeader header{};
  header.fileVersion = SDB_FILE_VERSION_INITIAL;
  header.tableCount = SDB_FILE_V1_TABLE_COUNT;
  header.applyIndex = 70;
  header.applyTerm = 12;
  header.applyConfig = 13;
  uint8_t headerBytes[SDB_FILE_MAX_HEADER_SIZE] = {0};
  int64_t headerLength = 0;
  ASSERT_EQ(sdbSerializeFileHeader(&header, headerBytes, sizeof(headerBytes), &headerLength), 0);
  ASSERT_EQ(taosWriteFile(file, headerBytes, headerLength), headerLength);

  SSimpleObj object = {};
  object.key = 1;
  object.value = 70;
  gSimpleEncodeType = SDB_CQ_TOPIC_STATE;
  SSdbRaw *raw = simpleEncode(&object);
  ASSERT_NE(raw, nullptr);
  ASSERT_EQ(sdbSetRawStatus(raw, SDB_STATUS_READY), 0);
  ASSERT_EQ(taosWriteFile(file, raw, sizeof(SSdbRaw)), static_cast<int64_t>(sizeof(SSdbRaw)));
  ASSERT_EQ(taosWriteFile(file, raw->pData, raw->dataLen), raw->dataLen);
  int32_t checksum = taosCalcChecksum(0, reinterpret_cast<uint8_t *>(raw),
                                      sizeof(SSdbRaw) + raw->dataLen);
  ASSERT_EQ(taosWriteFile(file, &checksum, sizeof(checksum)), static_cast<int64_t>(sizeof(checksum)));
  sdbFreeRaw(raw);
  ASSERT_EQ(taosCloseFile(&file), 0);

  ASSERT_EQ(sdbRewriteFile(path, false, keepRaw, nullptr), 0);
  SSdbFileHeader rewritten = readFileHeaderAt(path);
  EXPECT_EQ(rewritten.fileVersion, 2);
  EXPECT_EQ(rewritten.applyIndex, 70);
  EXPECT_EQ(rewritten.applyTerm, 12);
  EXPECT_EQ(rewritten.applyConfig, 13);
  sdbCleanup(sdb);
}

TEST_F(SdbFileVersionFixture, RejectsMalformedRawLengthsBeforePayloadRead) {
  for (int32_t fileVersion : {SDB_FILE_VERSION_INITIAL, SDB_FILE_VERSION_CURRENT}) {
    for (bool encrypted : {false, true}) {
      for (int32_t dataLen : {-1, (std::numeric_limits<int32_t>::max)() - 4,
                              (std::numeric_limits<int32_t>::max)()}) {
        SSdb *sdb = createTestSdb("bad-raw-length");
        ASSERT_NE(sdb, nullptr);
        sdb->encrypted = encrypted;
        char path[PATH_MAX] = {0};
        snprintf(path, sizeof(path), "%s%ssdb.data", sdb->currDir, TD_DIRSEP);
        SSdbFileHeader header{};
        header.fileVersion = fileVersion;
        header.tableCount = fileVersion == SDB_FILE_VERSION_INITIAL ? SDB_FILE_V1_TABLE_COUNT : SDB_MAX;
        header.applyIndex = 10;
        header.applyTerm = 2;
        header.applyConfig = 3;
        ASSERT_EQ(writeHeaderFile(path, header), 0);
        TdFilePtr file = taosOpenFile(path, TD_FILE_WRITE | TD_FILE_APPEND);
        ASSERT_NE(file, nullptr);
        SSdbRaw *rawHead = static_cast<SSdbRaw *>(taosMemoryCalloc(1, sizeof(SSdbRaw)));
        ASSERT_NE(rawHead, nullptr);
        rawHead->type = SDB_USER;
        rawHead->status = SDB_STATUS_READY;
        rawHead->sver = 1;
        rawHead->dataLen = dataLen;
        ASSERT_EQ(taosWriteFile(file, rawHead, sizeof(SSdbRaw)),
                  static_cast<int64_t>(sizeof(SSdbRaw)));
        taosMemoryFree(rawHead);
        ASSERT_EQ(taosCloseFile(&file), 0);
        EXPECT_NE(sdbReadFile(sdb), 0) << "version:" << fileVersion << " encrypted:" << encrypted
                                       << " dataLen:" << dataLen;
        sdbCleanup(sdb);
      }
    }
  }
}

TEST_F(SdbFileVersionFixture, InspectUsesClassifiersAndRejectsV1WithV2Raw) {
  SSdb *sdb = createTestSdb("inspect-v2-raw");
  ASSERT_NE(sdb, nullptr);
  char path[PATH_MAX] = {0};
  snprintf(path, sizeof(path), "%s%ssdb.data", sdb->currDir, TD_DIRSEP);
  SSdbFileHeader header{};
  header.fileVersion = SDB_FILE_VERSION_INITIAL;
  header.tableCount = SDB_FILE_V1_TABLE_COUNT;
  header.applyIndex = 80;
  header.applyTerm = 14;
  header.applyConfig = 15;
  ASSERT_EQ(writeHeaderFile(path, header), 0);
  TdFilePtr file = taosOpenFile(path, TD_FILE_WRITE | TD_FILE_APPEND);
  SSimpleObj object = {};
  object.key = 1;
  object.value = 80;
  gSimpleEncodeType = SDB_TRANS;
  SSdbRaw *raw = simpleEncode(&object);
  ASSERT_EQ(sdbSetRawStatus(raw, SDB_STATUS_READY), 0);
  writeRawRecord(file, raw);
  ASSERT_EQ(taosCloseFile(&file), 0);
  sdbFreeRaw(raw);

  SSdb classifiers{};
  classifiers.classifyFileVersionFps[SDB_TRANS] = classifyV2;
  EXPECT_EQ(sdbInspectFile(path, false, &classifiers, visitRaw, nullptr),
            TSDB_CODE_SDB_INVALID_DATA_VER);
  sdbCleanup(sdb);
}

TEST_F(SdbFileVersionFixture, RewritePromotesMetadataAndReplacementRaws) {
  char path[PATH_MAX] = {0};
  snprintf(path, sizeof(path), TD_TMP_DIR_PATH "sdb-rewrite-metadata");
  taosRemoveDir(path);
  ASSERT_EQ(taosMkDir(path), 0);
  char filePath[PATH_MAX] = {0};
  snprintf(filePath, sizeof(filePath), "%s%ssdb.data", path, TD_DIRSEP);
  std::vector<uint8_t> headerBytes = makeV1Header();
  TdFilePtr file = taosOpenFile(filePath, TD_FILE_CREATE | TD_FILE_WRITE | TD_FILE_TRUNC);
  ASSERT_NE(file, nullptr);
  ASSERT_EQ(taosWriteFile(file, headerBytes.data(), headerBytes.size()),
            static_cast<int64_t>(headerBytes.size()));
  ASSERT_EQ(taosCloseFile(&file), 0);

  SSdb classifiers{};
  classifiers.classifyFileVersionFps[SDB_TRANS] = classifyV2;
  ASSERT_EQ(sdbRewriteFileWithClassifiers(filePath, false, &classifiers, keepRaw, nullptr), 0);
  SSdbFileHeader metadataOutput = readFileHeaderAt(filePath);
#if SDB_MAX > SDB_FILE_V1_LAST_TABLE_INDEX
  EXPECT_EQ(metadataOutput.fileVersion, SDB_FILE_VERSION_CURRENT);
#else
  EXPECT_EQ(metadataOutput.fileVersion, SDB_FILE_VERSION_INITIAL);
#endif

  SSdbFileHeader header{};
  header.fileVersion = SDB_FILE_VERSION_INITIAL;
  header.tableCount = SDB_FILE_V1_TABLE_COUNT;
  header.applyIndex = 90;
  header.applyTerm = 16;
  header.applyConfig = 17;
  ASSERT_EQ(writeHeaderFile(filePath, header), 0);
  file = taosOpenFile(filePath, TD_FILE_WRITE | TD_FILE_APPEND);
  SSimpleObj object = {};
  object.key = 1;
  object.value = 90;
  gSimpleEncodeType = SDB_USER;
  SSdbRaw *raw = simpleEncode(&object);
  ASSERT_EQ(sdbSetRawStatus(raw, SDB_STATUS_READY), 0);
  writeRawRecord(file, raw);
  ASSERT_EQ(taosCloseFile(&file), 0);
  sdbFreeRaw(raw);

  int32_t rewritten = 0;
  ASSERT_EQ(sdbRewriteFileWithClassifiers(filePath, false, &classifiers, rewriteToV2Raw, &rewritten),
            0);
  EXPECT_EQ(rewritten, 1);
  SSdbFileHeader replacementOutput = readFileHeaderAt(filePath);
  EXPECT_EQ(replacementOutput.fileVersion, SDB_FILE_VERSION_CURRENT);
  taosRemoveDir(path);
}

TEST_F(SdbFileVersionFixture, ReadFileUpgradesLegacyCqV1BeforeReturning) {
  SSdb *sdb = createTestSdb("startup-upgrade");
  ASSERT_NE(sdb, nullptr);
  registerSimpleTable(sdb, SDB_CQ_TOPIC_STATE, classifyV2);
  char path[PATH_MAX] = {0};
  snprintf(path, sizeof(path), "%s%ssdb.data", sdb->currDir, TD_DIRSEP);
  SSdbFileHeader header{};
  header.fileVersion = SDB_FILE_VERSION_INITIAL;
  header.tableCount = SDB_FILE_V1_TABLE_COUNT;
  header.applyIndex = 100;
  header.applyTerm = 18;
  header.applyConfig = 19;
  ASSERT_EQ(writeHeaderFile(path, header), 0);
  TdFilePtr file = taosOpenFile(path, TD_FILE_WRITE | TD_FILE_APPEND);
  SSimpleObj object = {};
  object.key = 1;
  object.value = 100;
  gSimpleEncodeType = SDB_CQ_TOPIC_STATE;
  SSdbRaw *raw = simpleEncode(&object);
  ASSERT_EQ(sdbSetRawStatus(raw, SDB_STATUS_READY), 0);
  writeRawRecord(file, raw);
  ASSERT_EQ(taosCloseFile(&file), 0);
  sdbFreeRaw(raw);

  ASSERT_EQ(sdbReadFile(sdb), 0);
  EXPECT_EQ(sdbGetRequiredFileVersion(sdb), SDB_FILE_VERSION_CURRENT);
  EXPECT_EQ(sdbGetWrittenFileVersion(sdb), SDB_FILE_VERSION_CURRENT);
  SSdbFileHeader upgraded = readFileHeaderAt(path);
  EXPECT_EQ(upgraded.fileVersion, SDB_FILE_VERSION_CURRENT);
  sdbCleanup(sdb);
}

TEST_F(SdbFileVersionFixture, ReadFileFailsWhenStartupUpgradeCannotWrite) {
  SSdb *sdb = createTestSdb("startup-upgrade-failure");
  ASSERT_NE(sdb, nullptr);
  registerSimpleTable(sdb, SDB_CQ_TOPIC_STATE, classifyV2);
  char path[PATH_MAX] = {0};
  snprintf(path, sizeof(path), "%s%ssdb.data", sdb->currDir, TD_DIRSEP);
  SSdbFileHeader header{};
  header.fileVersion = SDB_FILE_VERSION_INITIAL;
  header.tableCount = SDB_FILE_V1_TABLE_COUNT;
  header.applyIndex = 101;
  header.applyTerm = 19;
  header.applyConfig = 20;
  ASSERT_EQ(writeHeaderFile(path, header), 0);
  TdFilePtr file = taosOpenFile(path, TD_FILE_WRITE | TD_FILE_APPEND);
  SSimpleObj object = {};
  object.key = 1;
  object.value = 101;
  gSimpleEncodeType = SDB_CQ_TOPIC_STATE;
  SSdbRaw *raw = simpleEncode(&object);
  ASSERT_EQ(sdbSetRawStatus(raw, SDB_STATUS_READY), 0);
  writeRawRecord(file, raw);
  ASSERT_EQ(taosCloseFile(&file), 0);
  sdbFreeRaw(raw);

  char *savedTmpDir = sdb->tmpDir;
  sdb->tmpDir = taosStrdup("/nonexistent/tdengine/sdb-upgrade");
  ASSERT_NE(sdb->tmpDir, nullptr);
  EXPECT_NE(sdbReadFile(sdb), 0);
  EXPECT_EQ(sdbGetWrittenFileVersion(sdb), SDB_FILE_VERSION_INITIAL);
  taosMemoryFree(sdb->tmpDir);
  sdb->tmpDir = savedTmpDir;
  sdbCleanup(sdb);
}

TEST_F(SdbFileVersionFixture, ValidatesCompleteCandidateBeforeRestoreInstall) {
  SSdb *sdb = createTestSdb("full-candidate");
  ASSERT_NE(sdb, nullptr);
  registerSimpleTable(sdb, SDB_USER, classifySimple);
  insertSimple(sdb, 1, 110);
  sdbSetApplyInfo(sdb, 110, 20, 21);
  ASSERT_EQ(sdbWriteFile(sdb, 0), 0);
  char path[PATH_MAX] = {0};
  snprintf(path, sizeof(path), "%s%ssdb.data", sdb->currDir, TD_DIRSEP);
  ASSERT_EQ(sdbValidateFile(path, false, sdb), 0);
  EXPECT_NE(sdbValidateFile(path, true, sdb), 0);

  int64_t size = 0;
  ASSERT_EQ(taosStatFile(path, &size, nullptr, nullptr), 0);
  std::vector<uint8_t> bytes(size, 0);
  TdFilePtr file = taosOpenFile(path, TD_FILE_READ);
  ASSERT_NE(file, nullptr);
  ASSERT_EQ(taosReadFile(file, bytes.data(), size), size);
  ASSERT_EQ(taosCloseFile(&file), 0);

  SSdbFileHeader fileHeader = readFileHeaderAt(path);
  ASSERT_GT(bytes.size(), fileHeader.headerLength + sizeof(SSdbRaw));
  bytes[fileHeader.headerLength + sizeof(SSdbRaw)] ^= 0xff;
  file = taosOpenFile(path, TD_FILE_WRITE | TD_FILE_TRUNC);
  ASSERT_NE(file, nullptr);
  ASSERT_EQ(taosWriteFile(file, bytes.data(), size), size);
  ASSERT_EQ(taosCloseFile(&file), 0);
  EXPECT_EQ(sdbValidateFile(path, false, sdb), TSDB_CODE_CHECKSUM_ERROR);

  file = taosOpenFile(path, TD_FILE_WRITE | TD_FILE_TRUNC);
  ASSERT_NE(file, nullptr);
  ASSERT_EQ(taosWriteFile(file, bytes.data(), size - 1), size - 1);
  ASSERT_EQ(taosCloseFile(&file), 0);
  EXPECT_NE(sdbValidateFile(path, false, sdb), 0);

  SSdbFileHeader future{};
  future.fileVersion = SDB_FILE_VERSION_CURRENT;
  future.tableCount = SDB_FILE_V1_TABLE_COUNT + 1;
  future.applyIndex = 120;
  future.applyTerm = 22;
  future.applyConfig = 23;
  ASSERT_EQ(writeHeaderFile(path, future), 0);
  file = taosOpenFile(path, TD_FILE_WRITE | TD_FILE_APPEND);
  ASSERT_NE(file, nullptr);
  SSdbRaw *raw = static_cast<SSdbRaw *>(taosMemoryCalloc(1, sizeof(SSdbRaw) + 1));
  ASSERT_NE(raw, nullptr);
  raw->type = SDB_MAX;
  raw->status = SDB_STATUS_READY;
  raw->sver = 1;
  raw->dataLen = 1;
  raw->pData[0] = 0;
  ASSERT_EQ(taosWriteFile(file, raw, sizeof(SSdbRaw)), static_cast<int64_t>(sizeof(SSdbRaw)));
  ASSERT_EQ(taosWriteFile(file, raw->pData, raw->dataLen), raw->dataLen);
  int32_t checksum = taosCalcChecksum(0, reinterpret_cast<uint8_t *>(raw),
                                      sizeof(SSdbRaw) + raw->dataLen);
  ASSERT_EQ(taosWriteFile(file, &checksum, sizeof(checksum)),
            static_cast<int64_t>(sizeof(checksum)));
  ASSERT_EQ(taosCloseFile(&file), 0);
  EXPECT_EQ(sdbValidateFile(path, false, sdb), TSDB_CODE_SDB_INVALID_DATA_VER);
  taosMemoryFree(raw);
  sdbCleanup(sdb);
}

TEST(SdbFileVersion, DumpHeaderRecordsSnapshotFileVersionSeparately) {
  SSdb sdb{};
  // dumpHeader() reads the file version through sdbGetRequiredFileVersion(), which takes formatLock.
  // The lock has to be initialised like sdbInit() does: an all-zero CRITICAL_SECTION faults on Windows.
  ASSERT_EQ(taosThreadMutexInit(&sdb.formatLock, nullptr), 0);
  sdb.requiredFileVersion = SDB_FILE_VERSION_CURRENT;
  SJson *json = tjsonCreateObject();
  ASSERT_NE(json, nullptr);
  dumpHeader(&sdb, json);
  char version[32] = {0};
  EXPECT_EQ(tjsonGetStringValue1(json, "snapshotFileVersion", version, sizeof(version)), 0);
  EXPECT_STREQ(version, "2");
  char sver[32] = {0};
  EXPECT_EQ(tjsonGetStringValue1(json, "sver", sver, sizeof(sver)), 0);
  EXPECT_STREQ(sver, "1");
  tjsonDelete(json);
  (void)taosThreadMutexDestroy(&sdb.formatLock);
}
