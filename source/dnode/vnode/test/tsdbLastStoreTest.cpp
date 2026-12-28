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

#include <cstring>
#include <string>
#include <vector>

extern "C" {
#include "os.h"
#include "vnodeInt.h"
#include "tsdb.h"

SDmNotifyHandle dmNotifyHdl = {};
}

namespace {

constexpr int8_t kLflagLastRow = 0;
constexpr int8_t kLflagLast = 1;

SLastCol MakeFixedCol(int64_t ts, int16_t cid, int8_t type, int64_t val) {
  SLastCol c{};
  c.rowKey.ts = ts;
  c.dirty = 0;
  c.colVal.cid = cid;
  c.colVal.flag = CV_FLAG_VALUE;
  c.colVal.value.type = type;
  c.colVal.value.val = val;
  c.cacheStatus = TSDB_LAST_CACHE_VALID;
  return c;
}

SLastCol MakeVarCol(int64_t ts, int16_t cid, int8_t type, const char *data, uint32_t len) {
  SLastCol c{};
  c.rowKey.ts = ts;
  c.colVal.cid = cid;
  c.colVal.flag = CV_FLAG_VALUE;
  c.colVal.value.type = type;
  c.colVal.value.nData = len;
  c.colVal.value.pData = reinterpret_cast<uint8_t *>(const_cast<char *>(data));
  c.cacheStatus = TSDB_LAST_CACHE_VALID;
  return c;
}

void FreeCol(SLastCol *c) {
  if (c == nullptr) return;
  tsdbCacheFreeSLastColItem(c);
  taosMemoryFree(c);
}

SLastStoreTestKey MakeKey(tb_uid_t uid, int16_t cid, int8_t lflag) {
  SLastStoreTestKey k{};
  k.uid = uid;
  k.cid = cid;
  k.lflag = lflag;
  return k;
}

std::vector<uint8_t> SerializeCol(const SLastCol &col, bool fast = true) {
  void *buf = nullptr;
  int32_t len = 0;
  EXPECT_EQ(tsdbLastStoreTestSerializeCol(&col, &buf, &len, fast), TSDB_CODE_SUCCESS);
  EXPECT_NE(buf, nullptr);
  EXPECT_GT(len, 0);
  std::vector<uint8_t> out;
  if (buf != nullptr && len > 0) {
    out.assign(static_cast<uint8_t *>(buf), static_cast<uint8_t *>(buf) + len);
  }
  taosMemoryFree(buf);
  return out;
}

class TsdbLastStoreTest : public ::testing::Test {
 protected:
  void TearDown() override {
    if (!tmpDir_.empty()) {
      taosRemoveDir(tmpDir_.c_str());
      tmpDir_.clear();
    }
  }

  std::string tmpDir_;
};

struct SLastColRdbV0Mirror {
  TSKEY  ts;
  int8_t dirty;
  struct {
    int16_t cid;
    int8_t  type;
    int8_t  flag;
    union {
      int64_t val;
      struct {
        uint32_t nData;
        uint8_t *pData;
      };
    } value;
  } colVal;
};

}  // namespace

TEST_F(TsdbLastStoreTest, SerializeColFastMatchesSlowForFixedTypes) {
  const int8_t types[] = {TSDB_DATA_TYPE_INT,     TSDB_DATA_TYPE_BIGINT, TSDB_DATA_TYPE_DOUBLE,
                          TSDB_DATA_TYPE_FLOAT,   TSDB_DATA_TYPE_BOOL,   TSDB_DATA_TYPE_TIMESTAMP,
                          TSDB_DATA_TYPE_SMALLINT, TSDB_DATA_TYPE_TINYINT, TSDB_DATA_TYPE_UTINYINT};
  for (int8_t type : types) {
    SLastCol col = MakeFixedCol(1700000000123LL, 7, type, 0x1122334455667788LL);
    col.dirty = 1;
    col.colVal.flag = CV_FLAG_VALUE;
    col.cacheStatus = TSDB_LAST_CACHE_VALID;
    auto fast = SerializeCol(col, true);
    auto slow = SerializeCol(col, false);
    ASSERT_EQ(fast, slow) << "type=" << int(type);
    ASSERT_FALSE(fast.empty());
  }
}

TEST_F(TsdbLastStoreTest, SerializeColRoundTripsFixedAndStatus) {
  SLastCol col = MakeFixedCol(TSKEY_MAX - 1, -3, TSDB_DATA_TYPE_BIGINT, -1234567890123LL);
  col.colVal.flag = CV_FLAG_VALUE;
  col.cacheStatus = TSDB_LAST_CACHE_NO_CACHE;
  auto bytes = SerializeCol(col);
  SLastCol *out = nullptr;
  ASSERT_EQ(tsdbLastStoreTestDeserializeCol(bytes.data(), (int32_t)bytes.size(), &out), TSDB_CODE_SUCCESS);
  ASSERT_NE(out, nullptr);
  EXPECT_EQ(out->rowKey.ts, col.rowKey.ts);
  EXPECT_EQ(out->colVal.cid, col.colVal.cid);
  EXPECT_EQ(out->colVal.flag, col.colVal.flag);
  EXPECT_EQ(out->colVal.value.type, TSDB_DATA_TYPE_BIGINT);
  EXPECT_EQ(out->colVal.value.val, col.colVal.value.val);
  EXPECT_EQ(out->cacheStatus, TSDB_LAST_CACHE_NO_CACHE);
  FreeCol(out);
}

TEST_F(TsdbLastStoreTest, SerializeColRoundTripsVarDataAndPrimaryKeys) {
  const char payload[] = "hello-last-cache";
  SLastCol col = MakeVarCol(42, 9, TSDB_DATA_TYPE_BINARY, payload, sizeof(payload) - 1);
  col.rowKey.numOfPKs = 2;
  col.rowKey.pks[0].type = TSDB_DATA_TYPE_INT;
  col.rowKey.pks[0].val = 77;
  col.rowKey.pks[1].type = TSDB_DATA_TYPE_BINARY;
  col.rowKey.pks[1].nData = 3;
  col.rowKey.pks[1].pData = reinterpret_cast<uint8_t *>(const_cast<char *>("pk1"));
  auto bytes = SerializeCol(col);
  SLastCol *out = nullptr;
  ASSERT_EQ(tsdbLastStoreTestDeserializeCol(bytes.data(), (int32_t)bytes.size(), &out), TSDB_CODE_SUCCESS);
  ASSERT_NE(out, nullptr);
  EXPECT_EQ(out->rowKey.numOfPKs, 2);
  EXPECT_EQ(out->rowKey.pks[0].type, TSDB_DATA_TYPE_INT);
  EXPECT_EQ(out->rowKey.pks[0].val, 77);
  EXPECT_EQ(out->rowKey.pks[1].type, TSDB_DATA_TYPE_BINARY);
  ASSERT_EQ(out->rowKey.pks[1].nData, 3);
  ASSERT_NE(out->rowKey.pks[1].pData, nullptr);
  EXPECT_EQ(memcmp(out->rowKey.pks[1].pData, "pk1", 3), 0);
  ASSERT_EQ(out->colVal.value.nData, sizeof(payload) - 1);
  EXPECT_EQ(memcmp(out->colVal.value.pData, payload, sizeof(payload) - 1), 0);
  FreeCol(out);
}

TEST_F(TsdbLastStoreTest, SerializeColRoundTripsEmptyVarDataAndDecimal) {
  SLastCol empty = MakeVarCol(1, 2, TSDB_DATA_TYPE_BINARY, nullptr, 0);
  auto bytes = SerializeCol(empty);
  SLastCol *out = nullptr;
  ASSERT_EQ(tsdbLastStoreTestDeserializeCol(bytes.data(), (int32_t)bytes.size(), &out), TSDB_CODE_SUCCESS);
  ASSERT_NE(out, nullptr);
  EXPECT_EQ(out->colVal.value.nData, 0);
  EXPECT_EQ(out->colVal.value.pData, nullptr);
  FreeCol(out);

  const char dec[16] = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16};
  SLastCol dcol = MakeVarCol(2, 3, TSDB_DATA_TYPE_DECIMAL, dec, sizeof(dec));
  auto dbytes = SerializeCol(dcol);
  out = nullptr;
  ASSERT_EQ(tsdbLastStoreTestDeserializeCol(dbytes.data(), (int32_t)dbytes.size(), &out), TSDB_CODE_SUCCESS);
  ASSERT_NE(out, nullptr);
  ASSERT_EQ(out->colVal.value.nData, 16);
  EXPECT_EQ(memcmp(out->colVal.value.pData, dec, 16), 0);
  FreeCol(out);
}

TEST_F(TsdbLastStoreTest, DeserializeColRejectsMalformedInput) {
  SLastCol col = MakeFixedCol(10, 1, TSDB_DATA_TYPE_INT, 5);
  auto bytes = SerializeCol(col);
  for (size_t len = 0; len < bytes.size(); ++len) {
    SLastCol *out = nullptr;
    EXPECT_NE(tsdbLastStoreTestDeserializeCol(bytes.data(), (int32_t)len, &out), TSDB_CODE_SUCCESS)
        << "truncated len=" << len;
    EXPECT_EQ(out, nullptr);
  }

  std::vector<uint8_t> bad = bytes;
  // rowKey.numOfPKs is at offset sizeof(int64_t)
  bad[sizeof(int64_t)] = (uint8_t)(TD_MAX_PK_COLS + 1);
  SLastCol *out = nullptr;
  EXPECT_EQ(tsdbLastStoreTestDeserializeCol(bad.data(), (int32_t)bad.size(), &out), TSDB_CODE_FILE_CORRUPTED);
  EXPECT_EQ(out, nullptr);

  SLastCol var = MakeVarCol(1, 1, TSDB_DATA_TYPE_BINARY, "abc", 3);
  auto vbytes = SerializeCol(var);
  // var length is at offset sizeof(int64_t) + 1 + 1 (numPKs) + 1 (cacheStatus) + 2 (cid) + 1 (flag) + 1 (type)
  const size_t lenOff = sizeof(int64_t) + 1 + 1 + 1 + 2 + 1 + 1;
  uint32_t huge = 0x7fffffffU;
  memcpy(vbytes.data() + lenOff, &huge, sizeof(huge));
  out = nullptr;
  EXPECT_EQ(tsdbLastStoreTestDeserializeCol(vbytes.data(), (int32_t)vbytes.size(), &out), TSDB_CODE_FILE_CORRUPTED);
  EXPECT_EQ(out, nullptr);
}

TEST_F(TsdbLastStoreTest, PackUnpackKeyRoundTrip) {
  struct Case {
    tb_uid_t uid;
    int16_t  cid;
    int8_t   lflag;
  };
  const Case cases[] = {
      {0, 0, kLflagLastRow}, {1, 1, kLflagLast}, {INT64_MAX, INT16_MAX, kLflagLast},
      {0x1234567890abcdefLL, -1, kLflagLastRow}, {42, 1234, kLflagLast},
  };
  for (const auto &tc : cases) {
    SLastStoreTestKey in = MakeKey(tc.uid, tc.cid, tc.lflag);
    uint8_t buf[11] = {0};
    tsdbLastStoreTestPackKey(&in, buf);
    SLastStoreTestKey out{};
    tsdbLastStoreTestUnpackKey(buf, &out);
    EXPECT_EQ(out.uid, in.uid);
    EXPECT_EQ(out.cid, in.cid);
    EXPECT_EQ(out.lflag, in.lflag);
  }
}

TEST_F(TsdbLastStoreTest, CrcKnownVectors) {
  EXPECT_EQ(tsdbLastStoreTestCrc(nullptr, 0), 2166136261U);
  const char *v = "123456789";
  EXPECT_EQ(tsdbLastStoreTestCrc(v, (int32_t)strlen(v)), 0xbb86b11cU);
  EXPECT_NE(tsdbLastStoreTestCrc("abc", 3), tsdbLastStoreTestCrc("abd", 3));
}

TEST_F(TsdbLastStoreTest, IndexPutGetUpdateDeleteResize) {
  void *idx = tsdbLastStoreTestIdxCreate(4);
  ASSERT_NE(idx, nullptr);
  constexpr int N = 200;
  for (int i = 0; i < N; ++i) {
    SLastStoreTestKey k = MakeKey(1000 + i, (int16_t)(i % 7), (int8_t)(i & 1));
    tsdbLastStoreTestIdxPut(idx, &k, (int64_t)i * 100, (uint32_t)(i + 1));
  }
  EXPECT_GT(tsdbLastStoreTestIdxCap(idx), 4);
  EXPECT_EQ(tsdbLastStoreTestIdxUsed(idx), N);

  for (int i = 0; i < N; ++i) {
    SLastStoreTestKey k = MakeKey(1000 + i, (int16_t)(i % 7), (int8_t)(i & 1));
    int64_t off = 0;
    uint32_t len = 0;
    ASSERT_EQ(tsdbLastStoreTestIdxGet(idx, &k, &off, &len), TSDB_CODE_SUCCESS) << i;
    EXPECT_EQ(off, (int64_t)i * 100);
    EXPECT_EQ(len, (uint32_t)(i + 1));
  }

  SLastStoreTestKey k0 = MakeKey(1000, 0, 0);
  tsdbLastStoreTestIdxPut(idx, &k0, 999999, 7);
  int64_t off = 0;
  uint32_t len = 0;
  ASSERT_EQ(tsdbLastStoreTestIdxGet(idx, &k0, &off, &len), TSDB_CODE_SUCCESS);
  EXPECT_EQ(off, 999999);
  EXPECT_EQ(len, 7);
  EXPECT_EQ(tsdbLastStoreTestIdxUsed(idx), N);

  tsdbLastStoreTestIdxDel(idx, &k0);
  EXPECT_EQ(tsdbLastStoreTestIdxGet(idx, &k0, &off, &len), TSDB_CODE_NOT_FOUND);
  EXPECT_EQ(tsdbLastStoreTestIdxUsed(idx), N - 1);

  SLastStoreTestKey k0b = MakeKey(1000, 0, 1);
  tsdbLastStoreTestIdxPut(idx, &k0b, 123, 4);
  EXPECT_EQ(tsdbLastStoreTestIdxUsed(idx), N);
  tsdbLastStoreTestIdxDestroy(idx);
}

TEST_F(TsdbLastStoreTest, LegacyRocksDecodeFixedVarAndPks) {
  SLastColRdbV0Mirror v0{};
  v0.ts = 1700000000999LL;
  v0.dirty = 1;
  v0.colVal.cid = 5;
  v0.colVal.type = TSDB_DATA_TYPE_INT;
  v0.colVal.flag = CV_FLAG_VALUE;
  v0.colVal.value.val = 12345;
  std::vector<uint8_t> raw(sizeof(v0));
  memcpy(raw.data(), &v0, sizeof(v0));

  SLastCol out{};
  ASSERT_EQ(tsdbLastStoreTestDecodeRocksCol(raw.data(), (int32_t)raw.size(), &out), TSDB_CODE_SUCCESS);
  EXPECT_EQ(out.rowKey.ts, v0.ts);
  EXPECT_EQ(out.colVal.cid, 5);
  EXPECT_EQ(out.colVal.value.val, 12345);
  EXPECT_EQ(out.cacheStatus, TSDB_LAST_CACHE_VALID);

  // version 0 variable payload
  SLastColRdbV0Mirror vv{};
  vv.ts = 7;
  vv.colVal.cid = 6;
  vv.colVal.type = TSDB_DATA_TYPE_BINARY;
  vv.colVal.flag = CV_FLAG_VALUE;
  vv.colVal.value.nData = 3;
  std::vector<uint8_t> vraw(sizeof(vv) + 3);
  memcpy(vraw.data(), &vv, sizeof(vv));
  memcpy(vraw.data() + sizeof(vv), "xyz", 3);
  out = {};
  ASSERT_EQ(tsdbLastStoreTestDecodeRocksCol(vraw.data(), (int32_t)vraw.size(), &out), TSDB_CODE_SUCCESS);
  ASSERT_EQ(out.colVal.value.nData, 3);
  ASSERT_NE(out.colVal.value.pData, nullptr);
  EXPECT_EQ(memcmp(out.colVal.value.pData, "xyz", 3), 0);

  // version 2 with a scalar PK and cacheStatus=NO_CACHE
  SLastColRdbV0Mirror v2{};
  v2.ts = 8;
  v2.colVal.cid = 2;
  v2.colVal.type = TSDB_DATA_TYPE_INT;
  v2.colVal.flag = CV_FLAG_VALUE;
  v2.colVal.value.val = 88;
  std::vector<uint8_t> v2raw(sizeof(v2));
  memcpy(v2raw.data(), &v2, sizeof(v2));
  uint8_t version = 2;
  uint8_t nPk = 1;
  SValue pk{};
  pk.type = TSDB_DATA_TYPE_INT;
  pk.val = 99;
  uint8_t status = TSDB_LAST_CACHE_NO_CACHE;
  size_t pos = v2raw.size();
  v2raw.resize(pos + 1 + 1 + sizeof(SValue) + 1);
  v2raw[pos++] = version;
  v2raw[pos++] = nPk;
  memcpy(v2raw.data() + pos, &pk, sizeof(SValue));
  pos += sizeof(SValue);
  v2raw[pos++] = status;
  out = {};
  ASSERT_EQ(tsdbLastStoreTestDecodeRocksCol(v2raw.data(), (int32_t)v2raw.size(), &out), TSDB_CODE_SUCCESS);
  EXPECT_EQ(out.rowKey.numOfPKs, 1);
  EXPECT_EQ(out.rowKey.pks[0].type, TSDB_DATA_TYPE_INT);
  EXPECT_EQ(out.rowKey.pks[0].val, 99);
  EXPECT_EQ(out.cacheStatus, TSDB_LAST_CACHE_NO_CACHE);

  // malformed: too short, oversized var length, too many PKs
  out = {};
  EXPECT_EQ(tsdbLastStoreTestDecodeRocksCol(raw.data(), (int32_t)raw.size() - 1, &out), TSDB_CODE_INVALID_DATA_FMT);
  std::vector<uint8_t> bad = vraw;
  uint32_t huge = 0xffffffffU;
  size_t nOff = offsetof(SLastColRdbV0Mirror, colVal) + offsetof(decltype(vv.colVal), value);
  memcpy(bad.data() + nOff, &huge, sizeof(huge));
  EXPECT_EQ(tsdbLastStoreTestDecodeRocksCol(bad.data(), (int32_t)bad.size(), &out), TSDB_CODE_INVALID_DATA_FMT);
  std::vector<uint8_t> badPk = raw;
  badPk.resize(sizeof(v2) + 2);
  memcpy(badPk.data() + sizeof(v2), &version, 1);
  uint8_t tooMany = (uint8_t)(TD_MAX_PK_COLS + 1);
  memcpy(badPk.data() + sizeof(v2) + 1, &tooMany, 1);
  EXPECT_EQ(tsdbLastStoreTestDecodeRocksCol(badPk.data(), (int32_t)badPk.size(), &out), TSDB_CODE_INVALID_DATA_FMT);
}

TEST_F(TsdbLastStoreTest, FileCommitDeleteReloadAndCompleteFlag) {
  char tmpl[] = "/tmp/tsdb_last_store_test_XXXXXX";
  char *dir = mkdtemp(tmpl);
  ASSERT_NE(dir, nullptr);
  tmpDir_ = dir;
  std::string tsdbDir = tmpDir_ + "/tsdb";
  ASSERT_EQ(taosMulMkDir(tsdbDir.c_str()), 0);
  std::string lastDir = tsdbDir + "/last";
  ASSERT_EQ(taosMulMkDir(lastDir.c_str()), 0);
  std::string stale = lastDir + "/last.db.rebuild.12345";
  TdFilePtr sf = taosOpenFile(stale.c_str(), TD_FILE_CREATE | TD_FILE_READ | TD_FILE_WRITE);
  ASSERT_NE(sf, nullptr);
  taosCloseFile(&sf);

  SVnode vnode{};
  vnode.path = const_cast<char *>(tmpDir_.c_str());
  STsdb tsdb{};
  tsdb.pVnode = &vnode;
  strncpy(tsdb.name, "tsdb", sizeof(tsdb.name) - 1);

  ASSERT_EQ(tsdbLastStoreTestOpen(&tsdb), TSDB_CODE_SUCCESS);
  EXPECT_TRUE(tsdb.lastStoreReady);
  EXPECT_FALSE(tsdb.lastStoreComplete);
  EXPECT_FALSE(taosCheckExistFile(stale.c_str()));
  EXPECT_GT(tsdb.lastStoreFileSize, 0);
  // An incomplete store never caches values; mark it complete like a rebuilt store.
  ASSERT_EQ(tsdbLastStoreTestSetComplete(&tsdb, true), TSDB_CODE_SUCCESS);

  SLastStoreTestKey key1 = MakeKey(1001, 1, kLflagLastRow);
  SLastCol col1 = MakeFixedCol(100, 1, TSDB_DATA_TYPE_INT, 11);
  tsdbLastStoreTestMarkDirty(&tsdb, &key1, 0, &col1);
  SLastStoreTestKey key2 = MakeKey(1002, 2, kLflagLast);
  SLastCol col2 = MakeFixedCol(200, 2, TSDB_DATA_TYPE_BIGINT, 22);
  tsdbLastStoreTestMarkDirty(&tsdb, &key2, 0, &col2);
  ASSERT_EQ(tsdbLastStoreTestCommit(&tsdb), TSDB_CODE_SUCCESS);

  SLastCol *got = nullptr;
  ASSERT_EQ(tsdbLastStoreTestGet(&tsdb, &key1, &got), TSDB_CODE_SUCCESS);
  ASSERT_NE(got, nullptr);
  EXPECT_EQ(got->rowKey.ts, 100);
  EXPECT_EQ(got->colVal.value.val, 11);
  FreeCol(got);
  got = nullptr;
  ASSERT_EQ(tsdbLastStoreTestGet(&tsdb, &key2, &got), TSDB_CODE_SUCCESS);
  ASSERT_NE(got, nullptr);
  EXPECT_EQ(got->colVal.value.val, 22);
  FreeCol(got);

  tsdbLastStoreTestMarkDirty(&tsdb, &key1, 1, nullptr);
  ASSERT_EQ(tsdbLastStoreTestCommit(&tsdb), TSDB_CODE_SUCCESS);
  got = nullptr;
  EXPECT_EQ(tsdbLastStoreTestGet(&tsdb, &key1, &got), TSDB_CODE_NOT_FOUND);
  EXPECT_EQ(got, nullptr);

  ASSERT_EQ(tsdbLastStoreTestSetComplete(&tsdb, true), TSDB_CODE_SUCCESS);
  tsdbLastStoreTestClose(&tsdb);

  STsdb reopened{};
  reopened.pVnode = &vnode;
  strncpy(reopened.name, "tsdb", sizeof(reopened.name) - 1);
  ASSERT_EQ(tsdbLastStoreTestOpen(&reopened), TSDB_CODE_SUCCESS);
  EXPECT_TRUE(reopened.lastStoreComplete);
  got = nullptr;
  EXPECT_EQ(tsdbLastStoreTestGet(&reopened, &key1, &got), TSDB_CODE_NOT_FOUND);
  got = nullptr;
  ASSERT_EQ(tsdbLastStoreTestGet(&reopened, &key2, &got), TSDB_CODE_SUCCESS);
  ASSERT_NE(got, nullptr);
  EXPECT_EQ(got->rowKey.ts, 200);
  EXPECT_EQ(got->colVal.value.val, 22);
  FreeCol(got);
  tsdbLastStoreTestClose(&reopened);
}

TEST_F(TsdbLastStoreTest, FileRecoversTruncatedTail) {
  char tmpl[] = "/tmp/tsdb_last_store_tail_XXXXXX";
  char *dir = mkdtemp(tmpl);
  ASSERT_NE(dir, nullptr);
  tmpDir_ = dir;
  std::string tsdbDir = tmpDir_ + "/tsdb";
  ASSERT_EQ(taosMulMkDir(tsdbDir.c_str()), 0);

  SVnode vnode{};
  vnode.path = const_cast<char *>(tmpDir_.c_str());
  STsdb tsdb{};
  tsdb.pVnode = &vnode;
  strncpy(tsdb.name, "tsdb", sizeof(tsdb.name) - 1);
  ASSERT_EQ(tsdbLastStoreTestOpen(&tsdb), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tsdbLastStoreTestSetComplete(&tsdb, true), TSDB_CODE_SUCCESS);
  SLastStoreTestKey key = MakeKey(77, 3, kLflagLast);
  SLastCol col = MakeFixedCol(555, 3, TSDB_DATA_TYPE_BIGINT, 888);
  tsdbLastStoreTestMarkDirty(&tsdb, &key, 0, &col);
  ASSERT_EQ(tsdbLastStoreTestCommit(&tsdb), TSDB_CODE_SUCCESS);
  int64_t goodSize = tsdb.lastStoreFileSize;
  std::string path = tsdb.lastStorePath;
  tsdbLastStoreTestClose(&tsdb);

  TdFilePtr f = taosOpenFile(path.c_str(), TD_FILE_READ | TD_FILE_WRITE);
  ASSERT_NE(f, nullptr);
  const char garbage[] = "not-a-valid-frame-tail";
  ASSERT_EQ(taosPWriteFile(f, garbage, (int64_t)sizeof(garbage) - 1, goodSize), (int64_t)sizeof(garbage) - 1);
  taosCloseFile(&f);

  STsdb reopened{};
  reopened.pVnode = &vnode;
  strncpy(reopened.name, "tsdb", sizeof(reopened.name) - 1);
  ASSERT_EQ(tsdbLastStoreTestOpen(&reopened), TSDB_CODE_SUCCESS);
  EXPECT_EQ(reopened.lastStoreFileSize, goodSize);
  SLastCol *got = nullptr;
  ASSERT_EQ(tsdbLastStoreTestGet(&reopened, &key, &got), TSDB_CODE_SUCCESS);
  ASSERT_NE(got, nullptr);
  EXPECT_EQ(got->rowKey.ts, 555);
  EXPECT_EQ(got->colVal.value.val, 888);
  FreeCol(got);
  tsdbLastStoreTestClose(&reopened);
}

TEST_F(TsdbLastStoreTest, OutOfOrderWriteKeepsNewerRow) {
  char tmpl[] = "/tmp/tsdb_last_store_ooo_XXXXXX";
  char *dir = mkdtemp(tmpl);
  ASSERT_NE(dir, nullptr);
  tmpDir_ = dir;
  std::string tsdbDir = tmpDir_ + "/tsdb";
  ASSERT_EQ(taosMulMkDir(tsdbDir.c_str()), 0);

  SVnode vnode{};
  vnode.path = const_cast<char *>(tmpDir_.c_str());
  STsdb tsdb{};
  tsdb.pVnode = &vnode;
  strncpy(tsdb.name, "tsdb", sizeof(tsdb.name) - 1);
  ASSERT_EQ(tsdbLastStoreTestOpen(&tsdb), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tsdbLastStoreTestSetComplete(&tsdb, true), TSDB_CODE_SUCCESS);

  SLastStoreTestKey key = MakeKey(2001, 1, kLflagLastRow);
  SLastCol newer = MakeFixedCol(100, 1, TSDB_DATA_TYPE_INT, 11);
  SLastCol older = MakeFixedCol(50, 1, TSDB_DATA_TYPE_INT, 22);

  tsdbLastStoreTestMarkDirty(&tsdb, &key, 0, &newer);
  ASSERT_EQ(tsdbLastStoreTestCommit(&tsdb), TSDB_CODE_SUCCESS);
  // A later commit with an older row must not replace the newer cached value.
  tsdbLastStoreTestMarkDirty(&tsdb, &key, 0, &older);
  ASSERT_EQ(tsdbLastStoreTestCommit(&tsdb), TSDB_CODE_SUCCESS);

  SLastCol *got = nullptr;
  ASSERT_EQ(tsdbLastStoreTestGet(&tsdb, &key, &got), TSDB_CODE_SUCCESS);
  ASSERT_NE(got, nullptr);
  EXPECT_EQ(got->rowKey.ts, 100);
  EXPECT_EQ(got->colVal.value.val, 11);
  FreeCol(got);

  SLastCol newest = MakeFixedCol(150, 1, TSDB_DATA_TYPE_INT, 33);
  tsdbLastStoreTestMarkDirty(&tsdb, &key, 0, &newest);
  ASSERT_EQ(tsdbLastStoreTestCommit(&tsdb), TSDB_CODE_SUCCESS);
  got = nullptr;
  ASSERT_EQ(tsdbLastStoreTestGet(&tsdb, &key, &got), TSDB_CODE_SUCCESS);
  ASSERT_NE(got, nullptr);
  EXPECT_EQ(got->rowKey.ts, 150);
  EXPECT_EQ(got->colVal.value.val, 33);
  FreeCol(got);
  tsdbLastStoreTestClose(&tsdb);
}

TEST_F(TsdbLastStoreTest, DeleteRangeKeepsFloorAndBlocksOlderWrites) {
  char tmpl[] = "/tmp/tsdb_last_store_delr_XXXXXX";
  char *dir = mkdtemp(tmpl);
  ASSERT_NE(dir, nullptr);
  tmpDir_ = dir;
  std::string tsdbDir = tmpDir_ + "/tsdb";
  ASSERT_EQ(taosMulMkDir(tsdbDir.c_str()), 0);

  SVnode vnode{};
  vnode.path = const_cast<char *>(tmpDir_.c_str());
  STsdb tsdb{};
  tsdb.pVnode = &vnode;
  strncpy(tsdb.name, "tsdb", sizeof(tsdb.name) - 1);
  ASSERT_EQ(tsdbLastStoreTestOpen(&tsdb), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tsdbLastStoreTestSetComplete(&tsdb, true), TSDB_CODE_SUCCESS);

  SLastStoreTestKey key = MakeKey(2002, 1, kLflagLast);
  SLastCol col = MakeFixedCol(100, 1, TSDB_DATA_TYPE_INT, 11);
  tsdbLastStoreTestMarkDirty(&tsdb, &key, 0, &col);
  ASSERT_EQ(tsdbLastStoreTestCommit(&tsdb), TSDB_CODE_SUCCESS);

  // Delete the cached row: the key must fall back to raw data (NOT_FOUND here), and
  // a later write older than the deleted row must not revive a cached value.
  tsdbLastStoreTestDeleteRange(&tsdb, &key, 90, 110);
  ASSERT_EQ(tsdbLastStoreTestCommit(&tsdb), TSDB_CODE_SUCCESS);
  SLastCol *got = nullptr;
  EXPECT_EQ(tsdbLastStoreTestGet(&tsdb, &key, &got), TSDB_CODE_NOT_FOUND);
  SLastCol older = MakeFixedCol(80, 1, TSDB_DATA_TYPE_INT, 44);
  tsdbLastStoreTestMarkDirty(&tsdb, &key, 0, &older);
  ASSERT_EQ(tsdbLastStoreTestCommit(&tsdb), TSDB_CODE_SUCCESS);
  got = nullptr;
  EXPECT_EQ(tsdbLastStoreTestGet(&tsdb, &key, &got), TSDB_CODE_NOT_FOUND);

  // A newer row than the deleted one is cached again.
  SLastCol newer = MakeFixedCol(120, 1, TSDB_DATA_TYPE_INT, 55);
  tsdbLastStoreTestMarkDirty(&tsdb, &key, 0, &newer);
  ASSERT_EQ(tsdbLastStoreTestCommit(&tsdb), TSDB_CODE_SUCCESS);
  got = nullptr;
  ASSERT_EQ(tsdbLastStoreTestGet(&tsdb, &key, &got), TSDB_CODE_SUCCESS);
  ASSERT_NE(got, nullptr);
  EXPECT_EQ(got->rowKey.ts, 120);
  EXPECT_EQ(got->colVal.value.val, 55);
  FreeCol(got);
  tsdbLastStoreTestClose(&tsdb);
}

TEST_F(TsdbLastStoreTest, IncompleteStoreDoesNotCacheValues) {
  char tmpl[] = "/tmp/tsdb_last_store_inc_XXXXXX";
  char *dir = mkdtemp(tmpl);
  ASSERT_NE(dir, nullptr);
  tmpDir_ = dir;
  std::string tsdbDir = tmpDir_ + "/tsdb";
  ASSERT_EQ(taosMulMkDir(tsdbDir.c_str()), 0);

  SVnode vnode{};
  vnode.path = const_cast<char *>(tmpDir_.c_str());
  STsdb tsdb{};
  tsdb.pVnode = &vnode;
  strncpy(tsdb.name, "tsdb", sizeof(tsdb.name) - 1);
  ASSERT_EQ(tsdbLastStoreTestOpen(&tsdb), TSDB_CODE_SUCCESS);
  EXPECT_FALSE(tsdb.lastStoreComplete);

  SLastStoreTestKey key = MakeKey(2003, 1, kLflagLastRow);
  SLastCol col = MakeFixedCol(100, 1, TSDB_DATA_TYPE_INT, 11);
  tsdbLastStoreTestMarkDirty(&tsdb, &key, 0, &col);
  ASSERT_EQ(tsdbLastStoreTestCommit(&tsdb), TSDB_CODE_SUCCESS);
  SLastCol *got = nullptr;
  EXPECT_EQ(tsdbLastStoreTestGet(&tsdb, &key, &got), TSDB_CODE_NOT_FOUND);
  EXPECT_EQ(tsdb.lastStoreFileSize, (int64_t)12);

  // After the store becomes complete, newly written values are cached again.
  ASSERT_EQ(tsdbLastStoreTestSetComplete(&tsdb, true), TSDB_CODE_SUCCESS);
  tsdbLastStoreTestMarkDirty(&tsdb, &key, 0, &col);
  ASSERT_EQ(tsdbLastStoreTestCommit(&tsdb), TSDB_CODE_SUCCESS);
  got = nullptr;
  ASSERT_EQ(tsdbLastStoreTestGet(&tsdb, &key, &got), TSDB_CODE_SUCCESS);
  ASSERT_NE(got, nullptr);
  EXPECT_EQ(got->colVal.value.val, 11);
  FreeCol(got);
  tsdbLastStoreTestClose(&tsdb);
}

TEST_F(TsdbLastStoreTest, CompactKeepsNoCacheFloor) {
  char tmpl[] = "/tmp/tsdb_last_store_cmp_XXXXXX";
  char *dir = mkdtemp(tmpl);
  ASSERT_NE(dir, nullptr);
  tmpDir_ = dir;
  std::string tsdbDir = tmpDir_ + "/tsdb";
  ASSERT_EQ(taosMulMkDir(tsdbDir.c_str()), 0);

  SVnode vnode{};
  vnode.path = const_cast<char *>(tmpDir_.c_str());
  STsdb tsdb{};
  tsdb.pVnode = &vnode;
  strncpy(tsdb.name, "tsdb", sizeof(tsdb.name) - 1);
  ASSERT_EQ(tsdbLastStoreTestOpen(&tsdb), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tsdbLastStoreTestSetComplete(&tsdb, true), TSDB_CODE_SUCCESS);

  SLastStoreTestKey key = MakeKey(2004, 1, kLflagLast);
  SLastCol col = MakeFixedCol(100, 1, TSDB_DATA_TYPE_INT, 11);
  tsdbLastStoreTestMarkDirty(&tsdb, &key, 0, &col);
  ASSERT_EQ(tsdbLastStoreTestCommit(&tsdb), TSDB_CODE_SUCCESS);
  tsdbLastStoreTestDeleteRange(&tsdb, &key, 90, 110);
  ASSERT_EQ(tsdbLastStoreTestCommit(&tsdb), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tsdbLastStoreTestCompact(&tsdb), TSDB_CODE_SUCCESS);

  // The NO_CACHE floor survives compaction: older writes stay ignored, reads fall back.
  SLastCol older = MakeFixedCol(80, 1, TSDB_DATA_TYPE_INT, 44);
  tsdbLastStoreTestMarkDirty(&tsdb, &key, 0, &older);
  ASSERT_EQ(tsdbLastStoreTestCommit(&tsdb), TSDB_CODE_SUCCESS);
  SLastCol *got = nullptr;
  EXPECT_EQ(tsdbLastStoreTestGet(&tsdb, &key, &got), TSDB_CODE_NOT_FOUND);
  tsdbLastStoreTestClose(&tsdb);
}

TEST_F(TsdbLastStoreTest, UnknownVersionFileIsDiscarded) {
  char tmpl[] = "/tmp/tsdb_last_store_ver_XXXXXX";
  char *dir = mkdtemp(tmpl);
  ASSERT_NE(dir, nullptr);
  tmpDir_ = dir;
  std::string tsdbDir = tmpDir_ + "/tsdb";
  ASSERT_EQ(taosMulMkDir(tsdbDir.c_str()), 0);
  std::string lastDir = tsdbDir + "/last";
  ASSERT_EQ(taosMulMkDir(lastDir.c_str()), 0);
  std::string path = lastDir + "/last.db";
  TdFilePtr f = taosOpenFile(path.c_str(), TD_FILE_CREATE | TD_FILE_READ | TD_FILE_WRITE | TD_FILE_TRUNC);
  ASSERT_NE(f, nullptr);
  uint8_t old[64] = {0};
  memcpy(old, "LSTC", 4);
  uint32_t ver = 0x7fffffff;
  memcpy(old + 4, &ver, 4);
  ASSERT_EQ(taosPWriteFile(f, old, sizeof(old), 0), (int64_t)sizeof(old));
  taosCloseFile(&f);

  SVnode vnode{};
  vnode.path = const_cast<char *>(tmpDir_.c_str());
  STsdb tsdb{};
  tsdb.pVnode = &vnode;
  strncpy(tsdb.name, "tsdb", sizeof(tsdb.name) - 1);
  ASSERT_EQ(tsdbLastStoreTestOpen(&tsdb), TSDB_CODE_SUCCESS);
  EXPECT_EQ(tsdb.lastStoreFileSize, (int64_t)12);
  EXPECT_FALSE(tsdb.lastStoreComplete);
  ASSERT_EQ(tsdbLastStoreTestSetComplete(&tsdb, true), TSDB_CODE_SUCCESS);

  // Updates written after discarding the old file must land at a sane offset and persist.
  SLastStoreTestKey key = MakeKey(2005, 1, kLflagLastRow);
  SLastCol col = MakeFixedCol(100, 1, TSDB_DATA_TYPE_INT, 11);
  tsdbLastStoreTestMarkDirty(&tsdb, &key, 0, &col);
  ASSERT_EQ(tsdbLastStoreTestCommit(&tsdb), TSDB_CODE_SUCCESS);
  SLastCol *got = nullptr;
  ASSERT_EQ(tsdbLastStoreTestGet(&tsdb, &key, &got), TSDB_CODE_SUCCESS);
  ASSERT_NE(got, nullptr);
  EXPECT_EQ(got->colVal.value.val, 11);
  FreeCol(got);
  tsdbLastStoreTestClose(&tsdb);

  STsdb reopened{};
  reopened.pVnode = &vnode;
  strncpy(reopened.name, "tsdb", sizeof(reopened.name) - 1);
  ASSERT_EQ(tsdbLastStoreTestOpen(&reopened), TSDB_CODE_SUCCESS);
  got = nullptr;
  ASSERT_EQ(tsdbLastStoreTestGet(&reopened, &key, &got), TSDB_CODE_SUCCESS);
  ASSERT_NE(got, nullptr);
  EXPECT_EQ(got->colVal.value.val, 11);
  FreeCol(got);
  tsdbLastStoreTestClose(&reopened);
}

TEST_F(TsdbLastStoreTest, CompositePkSameTsKeepsNewerPk) {
  char tmpl[] = "/tmp/tsdb_last_store_pk_XXXXXX";
  char *dir = mkdtemp(tmpl);
  ASSERT_NE(dir, nullptr);
  tmpDir_ = dir;
  std::string tsdbDir = tmpDir_ + "/tsdb";
  ASSERT_EQ(taosMulMkDir(tsdbDir.c_str()), 0);

  SVnode vnode{};
  vnode.path = const_cast<char *>(tmpDir_.c_str());
  STsdb tsdb{};
  tsdb.pVnode = &vnode;
  strncpy(tsdb.name, "tsdb", sizeof(tsdb.name) - 1);
  ASSERT_EQ(tsdbLastStoreTestOpen(&tsdb), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tsdbLastStoreTestSetComplete(&tsdb, true), TSDB_CODE_SUCCESS);

  auto makePkCol = [](int64_t ts, int64_t pkVal, int64_t dataVal) {
    SLastCol c = MakeFixedCol(ts, 1, TSDB_DATA_TYPE_INT, dataVal);
    c.rowKey.numOfPKs = 1;
    c.rowKey.pks[0].type = TSDB_DATA_TYPE_INT;
    c.rowKey.pks[0].val = pkVal;
    return c;
  };

  SLastStoreTestKey key = MakeKey(3001, 1, kLflagLast);
  SLastCol newerPk = makePkCol(100, 5, 50);
  SLastCol olderPk = makePkCol(100, 2, 20);
  SLastCol newestPk = makePkCol(100, 9, 90);

  tsdbLastStoreTestMarkDirty(&tsdb, &key, 0, &newerPk);
  ASSERT_EQ(tsdbLastStoreTestCommit(&tsdb), TSDB_CODE_SUCCESS);
  // Same ts, smaller pk: must not replace the cached row.
  tsdbLastStoreTestMarkDirty(&tsdb, &key, 0, &olderPk);
  ASSERT_EQ(tsdbLastStoreTestCommit(&tsdb), TSDB_CODE_SUCCESS);

  SLastCol *got = nullptr;
  ASSERT_EQ(tsdbLastStoreTestGet(&tsdb, &key, &got), TSDB_CODE_SUCCESS);
  ASSERT_NE(got, nullptr);
  EXPECT_EQ(got->rowKey.numOfPKs, 1);
  EXPECT_EQ(got->rowKey.pks[0].val, 5);
  EXPECT_EQ(got->colVal.value.val, 50);
  FreeCol(got);

  // Same ts, larger pk: replaces the cached row.
  tsdbLastStoreTestMarkDirty(&tsdb, &key, 0, &newestPk);
  ASSERT_EQ(tsdbLastStoreTestCommit(&tsdb), TSDB_CODE_SUCCESS);
  got = nullptr;
  ASSERT_EQ(tsdbLastStoreTestGet(&tsdb, &key, &got), TSDB_CODE_SUCCESS);
  ASSERT_NE(got, nullptr);
  EXPECT_EQ(got->rowKey.pks[0].val, 9);
  EXPECT_EQ(got->colVal.value.val, 90);
  FreeCol(got);
  tsdbLastStoreTestClose(&tsdb);
}
