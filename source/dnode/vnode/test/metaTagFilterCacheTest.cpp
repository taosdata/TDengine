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

#include <algorithm>
#include <array>
#include <cstring>
#include <functional>
#include <future>
#include <memory>
#include <string>
#include <vector>

#include "gtest/gtest.h"
#include "stub.h"
#include "tdTestSeam.h"
#include "streamReader.h"

namespace {

// The engine that runs from libtaosd_shared.so reads its own copy of the seam
// pointers, so the test assigns that copy explicitly instead of the one linked
// into this binary.
using tdtestseam::seamSlot;

}  // namespace



extern "C" {
#include "functionMgt.h"
#include "meta.h"
#include "tcommon.h"
#include "tdataformat.h"
#include "tglobal.h"
#include "tmd5.h"
#include "tmsgcb.h"
#include "vnd.h"
#include "vnode.h"
}

SDmNotifyHandle dmNotifyHdl = {};
extern "C" int32_t vnodeTestQueueChangedGroupRefresh(SStreamTriggerReaderInfo* reader, SArray* tables);
extern "C" int32_t vnodeTestAppendWalGroupRefresh(SStreamTriggerReaderInfo* reader, SArray** infos,
                                                 int32_t* consumed, bool requireAllVersions);
extern "C" int32_t vnodeTestReadHistoryTagEntry(SMetaReader* reader, int64_t version, tb_uid_t uid);
extern "C" int32_t vnodeTestCacheHistoryTags(SStreamTriggerReaderInfo* reader, int64_t uid, int64_t version);
extern "C" int32_t vnodeTestValidateStateHistoryMembers(SStreamTriggerReaderInfo* reader, int64_t version,
                                                       const SArray* groups, int64_t sessionId);

namespace {
const void* failUidAppend = nullptr;
bool        uidAppendFailed = false;
int32_t     cursorNextBeforeFailure = -1;
bool        failCursorSeek = false;
int32_t     versionCursorSeeks = 0;
int32_t     versionCursorReads = 0;
int32_t     versionCursorMoves = 0;
int32_t     versionReadFailureAt = -1;
int32_t     versionMoveFailureAt = -1;
int32_t     versionMoveError = TSDB_CODE_OUT_OF_MEMORY;
int32_t     versionSeekFailureAt = -1;
bool        failCursorAdjust = false;
bool        forceSuccessorResume = false;
bool        forcedSuccessorResume = false;
uint64_t    successorResumeUid = 0;

// Clears the seam for the duration of the call so the replacement can reach the
// real implementation.
template <typename T, typename Fn>
auto bypassSeam(T& slot, Fn&& fn) -> decltype(fn()) {
  T saved = slot;
  slot = nullptr;
  auto result = fn();
  slot = saved;
  return result;
}
}  // namespace

extern "C" void* seamTaosArrayAddBatch(SArray* array, const void* data, int32_t count) {
  if (data != nullptr && data == failUidAppend) {
    failUidAppend = nullptr;
    uidAppendFailed = true;
    terrno = TSDB_CODE_OUT_OF_MEMORY;
    return nullptr;
  }
  return bypassSeam(gTdSeam_taosArrayAddBatch, [&] { return taosArrayAddBatch(array, data, count); });
}

extern "C" int32_t seamTdbTbcNext(TBC* cursor, void** key, int32_t* keyLen, void** value, int32_t* valueLen) {
  if (cursorNextBeforeFailure == 0) {
    cursorNextBeforeFailure = -1;
    return TSDB_CODE_OUT_OF_MEMORY;
  }
  if (cursorNextBeforeFailure > 0) --cursorNextBeforeFailure;
  return bypassSeam(gTdSeam_tdbTbcNext, [&] { return tdbTbcNext(cursor, key, keyLen, value, valueLen); });
}

extern "C" int32_t seamTdbTbcMoveTo(TBC* cursor, const void* key, int32_t keyLen, int32_t* comparison) {
  ++versionCursorSeeks;
  if (versionCursorSeeks == versionSeekFailureAt) return TSDB_CODE_OUT_OF_MEMORY;
  if (failCursorSeek) {
    failCursorSeek = false;
    return TSDB_CODE_OUT_OF_MEMORY;
  }
  int32_t code =
      bypassSeam(gTdSeam_tdbTbcMoveTo, [&] { return tdbTbcMoveTo(cursor, key, keyLen, comparison); });
  if (code == TSDB_CODE_SUCCESS && forceSuccessorResume && keyLen == sizeof(SCtbIdxKey)) {
    const auto* ctbKey = static_cast<const SCtbIdxKey*>(key);
    if (ctbKey->uid == successorResumeUid) {
      forceSuccessorResume = false;
      code = bypassSeam(gTdSeam_tdbTbcMoveToNext, [&] { return tdbTbcMoveToNext(cursor); });
      if (code == TSDB_CODE_SUCCESS) {
        *comparison = -1;
        forcedSuccessorResume = true;
      }
    }
  }
  return code;
}

extern "C" int32_t seamTdbTbcMoveToNext(TBC* cursor) {
  if (failCursorAdjust) {
    failCursorAdjust = false;
    return TSDB_CODE_OUT_OF_MEMORY;
  }
  return bypassSeam(gTdSeam_tdbTbcMoveToNext, [&] { return tdbTbcMoveToNext(cursor); });
}

extern "C" int32_t seamTdbTbcMoveToPrev(TBC* cursor) {
  if (++versionCursorMoves == versionMoveFailureAt) return versionMoveError;
  return bypassSeam(gTdSeam_tdbTbcMoveToPrev, [&] { return tdbTbcMoveToPrev(cursor); });
}

extern "C" int32_t seamTdbTbcGet(TBC* cursor, const void** key, int* keyLen, const void** value, int* valueLen) {
  if (++versionCursorReads == versionReadFailureAt) return TSDB_CODE_OUT_OF_MEMORY;
  return bypassSeam(gTdSeam_tdbTbcGet, [&] { return tdbTbcGet(cursor, key, keyLen, value, valueLen); });
}

namespace {

using ArrayOwner = std::unique_ptr<SArray, decltype(&taosArrayDestroy)>;
using TagOwner = std::unique_ptr<STag, decltype(&tTagFree)>;

void destroyVersionTagList(SArray* tags) {
  for (size_t i = 0; i < taosArrayGetSize(tags); ++i) {
    auto* info = static_cast<STUidTagInfo*>(taosArrayGet(tags, i));
    taosMemoryFree(info->pTagVal);
  }
  taosArrayDestroy(tags);
}

constexpr tb_uid_t    kSuid = 700001;
constexpr tb_uid_t    kVstSuidA = 710001;
constexpr tb_uid_t    kVstSuidB = 710002;
constexpr tb_uid_t    kVcUidA = 720001;
constexpr col_id_t    kTagId = 100;
constexpr int64_t     kTxnId = 42;
const uint8_t         kCondition[] = "100";
std::function<void()> onMetaUnlock;

void expectIntTagValue(const void* tags, int32_t expected) {
  STagVal value = {};
  value.cid = kTagId;
  ASSERT_TRUE(tTagGet(static_cast<const STag*>(tags), &value));
  ASSERT_EQ(TSDB_DATA_TYPE_INT, value.type);
  // tTagGet populates only the bytes belonging to the stored tag type.
  int32_t actual = 0;
  memcpy(&actual, &value.i64, sizeof(actual));
  EXPECT_EQ(expected, actual);
}

void unlockMetaThenMutate(SMeta* meta) {
  EXPECT_EQ(0, taosThreadRwlockUnlock(&meta->lock));
  if (onMetaUnlock) {
    auto action = std::move(onMetaUnlock);
    onMetaUnlock = nullptr;
    action();
  }
}

std::array<uint8_t, 16> tagKey(int32_t value, bool isNull = false) {
  // The public cache API accepts the digest of (column id, typed TAG value).
  uint8_t bytes[sizeof(kTagId) + sizeof(value)] = {};
  const col_id_t cid = isNull ? -kTagId : kTagId;
  memcpy(bytes, &cid, sizeof(cid));
  memcpy(bytes + sizeof(kTagId), &value, sizeof(value));
  T_MD5_CTX context = {};
  tMD5Init(&context);
  tMD5Update(&context, bytes, isNull ? sizeof(cid) : sizeof(bytes));
  tMD5Final(&context);
  std::array<uint8_t, 16> key = {};
  memcpy(key.data(), context.digest, key.size());
  return key;
}

struct CacheResult {
  int32_t               code = 0;
  bool                  acquired = false;
  bool                  needWarmup = false;
  int64_t               missGeneration = 0;
  std::vector<uint64_t> uids;
};

class MetaTagFilterCacheTest : public ::testing::Test {
 protected:
  void SetUp() override {
    ASSERT_NE(nullptr, mkdtemp(directory_));
    vnode_.path = directory_;
    vnode_.config.vgId = 1;
    vnode_.config.szPage = 4096;
    vnode_.config.szCache = 256;
    ASSERT_EQ(0, metaOpen(&vnode_, &vnode_.pMeta, 0));
    ASSERT_EQ(0, metaBegin(vnode_.pMeta, META_BEGIN_HEAP_OS));
    ASSERT_EQ(0, vnodeTxnInit(&vnode_));

    SSchema rows[2] = {};
    rows[0].type = TSDB_DATA_TYPE_TIMESTAMP;
    rows[0].colId = 1;
    rows[0].bytes = sizeof(int64_t);
    tstrncpy(rows[0].name, "ts", sizeof(rows[0].name));
    rows[1].type = TSDB_DATA_TYPE_INT;
    rows[1].colId = 2;
    rows[1].bytes = sizeof(int32_t);
    tstrncpy(rows[1].name, "v", sizeof(rows[1].name));
    tagSchema_.type = tagType_;
    tagSchema_.colId = kTagId;
    tagSchema_.bytes = tagBytes_;
    tstrncpy(tagSchema_.name, "pile_code", sizeof(tagSchema_.name));
    SColCmpr compression[2] = {};
    for (int i = 0; i < 2; ++i) {
      compression[i].id = rows[i].colId;
      compression[i].alg = createDefaultColCmprByType(rows[i].type);
    }
    SVCreateStbReq request = {};
    request.name = const_cast<char*>("pile");
    request.suid = kSuid;
    request.colCmpred = 1;
    request.schemaRow.nCols = 2;
    request.schemaRow.pSchema = rows;
    request.schemaTag.nCols = 1;
    request.schemaTag.pSchema = &tagSchema_;
    request.colCmpr.nCols = 2;
    request.colCmpr.pColCmpr = compression;
    ASSERT_EQ(0, metaCreateSuperTable(vnode_.pMeta, ++version_, &request));

    columns_.reset(taosArrayInit(1, sizeof(col_id_t)));
    ASSERT_NE(nullptr, columns_);
    ASSERT_NE(nullptr, taosArrayPush(columns_.get(), &kTagId));

    *seamSlot(gTdSeam_taosArrayAddBatch, "gTdSeam_taosArrayAddBatch") = reinterpret_cast<void*>(&seamTaosArrayAddBatch);
    *seamSlot(gTdSeam_tdbTbcNext, "gTdSeam_tdbTbcNext") = reinterpret_cast<void*>(&seamTdbTbcNext);
    *seamSlot(gTdSeam_tdbTbcMoveTo, "gTdSeam_tdbTbcMoveTo") = reinterpret_cast<void*>(&seamTdbTbcMoveTo);
    *seamSlot(gTdSeam_tdbTbcMoveToNext, "gTdSeam_tdbTbcMoveToNext") = reinterpret_cast<void*>(&seamTdbTbcMoveToNext);
    *seamSlot(gTdSeam_tdbTbcMoveToPrev, "gTdSeam_tdbTbcMoveToPrev") = reinterpret_cast<void*>(&seamTdbTbcMoveToPrev);
    *seamSlot(gTdSeam_tdbTbcGet, "gTdSeam_tdbTbcGet") = reinterpret_cast<void*>(&seamTdbTbcGet);
  }

  void TearDown() override {
    *seamSlot(gTdSeam_taosArrayAddBatch, "gTdSeam_taosArrayAddBatch") = nullptr;
    *seamSlot(gTdSeam_tdbTbcNext, "gTdSeam_tdbTbcNext") = nullptr;
    *seamSlot(gTdSeam_tdbTbcMoveTo, "gTdSeam_tdbTbcMoveTo") = nullptr;
    *seamSlot(gTdSeam_tdbTbcMoveToNext, "gTdSeam_tdbTbcMoveToNext") = nullptr;
    *seamSlot(gTdSeam_tdbTbcMoveToPrev, "gTdSeam_tdbTbcMoveToPrev") = nullptr;
    *seamSlot(gTdSeam_tdbTbcGet, "gTdSeam_tdbTbcGet") = nullptr;
    *seamSlot(gTdSeam_metaULock, "gTdSeam_metaULock") = nullptr;
    versionCursorSeeks = versionCursorReads = versionCursorMoves = 0;
    versionReadFailureAt = versionMoveFailureAt = versionSeekFailureAt = -1;
    onMetaUnlock = nullptr;
    failUidAppend = nullptr;
    cursorNextBeforeFailure = -1;
    failCursorSeek = false;
    failCursorAdjust = false;
    forceSuccessorResume = false;
    forcedSuccessorResume = false;
    successorResumeUid = 0;
    stub_.reset(metaULock);
    vnodeTxnCleanup(&vnode_);
    metaClose(&vnode_.pMeta);
    taosRemoveDir(directory_);
  }

  int32_t putChild(uint64_t uid, int32_t value, bool isNull = false, bool failAppend = false, int64_t txnId = 0) {
    STagVal tag = {};
    tag.cid = kTagId;
    tag.type = TSDB_DATA_TYPE_INT;
    tag.i64 = value;
    return putChildTag(uid, tag, isNull, failAppend, txnId);
  }

  int32_t putChildTag(uint64_t uid, const STagVal& tag, bool isNull = false, bool failAppend = false,
                      int64_t txnId = 0) {
    ArrayOwner values(taosArrayInit(1, sizeof(STagVal)), taosArrayDestroy);
    if (values == nullptr) return terrno;
    if (!isNull && taosArrayPush(values.get(), &tag) == nullptr) return terrno;
    STag*    raw = nullptr;
    int32_t  code = tTagNew(values.get(), 0, 0, &raw);
    TagOwner tags(raw, tTagFree);
    if (code != 0) return code;
    const std::string name = "p" + std::to_string(uid);
    SMetaEntry        child = {};
    child.version = ++version_;
    child.type = TSDB_CHILD_TABLE;
    child.uid = uid;
    child.name = const_cast<char*>(name.c_str());
    child.ctbEntry.suid = kSuid;
    child.ctbEntry.pTags = reinterpret_cast<uint8_t*>(tags.get());
    child.txnId = txnId;
    child.txnStatus = txnId == 0 ? META_TXN_NORMAL : META_TXN_PRE_CREATE;
    if (failAppend) {
      uidAppendFailed = false;
      failUidAppend = &child.uid;
    }
    code = metaHandleEntry2(vnode_.pMeta, &child);
    failUidAppend = nullptr;
    return code;
  }

  int32_t putPendingChild(uint64_t uid, int32_t value) {
    int32_t code = vnodeTxnEnsureEntry(&vnode_, kTxnId, version_ + 1);
    if (code != 0) return code;
    code = putChild(uid, value, false, false, kTxnId);
    if (code != 0) return code;
    code = metaTxnIdxUpsert(vnode_.pMeta, uid, kTxnId, META_TXN_PRE_CREATE, -1);
    if (code != 0) return code;
    return vnodeTxnTrackTable(&vnode_, kTxnId, uid);
  }

  int32_t commitPendingChildren() {
    SVTxnCommitReq req = {};
    req.txnId = kTxnId;
    std::array<char, 128> buffer = {};
    const int32_t         len = tSerializeSVTxnCommitReq(buffer.data(), buffer.size(), &req);
    if (len < 0) return len;
    return vnodeProcessTxnCommitReq(&vnode_, ++version_, buffer.data(), len, nullptr);
  }

  int32_t dropChild(uint64_t uid) {
    SMetaEntry child = {};
    child.version = ++version_;
    child.type = -TSDB_CHILD_TABLE;
    child.uid = uid;
    return metaHandleEntry2(vnode_.pMeta, &child);
  }

  int32_t createVirtualStb(tb_uid_t suid, const char* name) {
    SSchema rows[2] = {};
    rows[0].type = TSDB_DATA_TYPE_TIMESTAMP;
    rows[0].colId = 1;
    rows[0].bytes = sizeof(int64_t);
    tstrncpy(rows[0].name, "ts", sizeof(rows[0].name));
    rows[1].type = TSDB_DATA_TYPE_INT;
    rows[1].colId = 2;
    rows[1].bytes = sizeof(int32_t);
    tstrncpy(rows[1].name, "v", sizeof(rows[1].name));
    SColCmpr compression[2] = {};
    for (int i = 0; i < 2; ++i) {
      compression[i].id = rows[i].colId;
      compression[i].alg = createDefaultColCmprByType(rows[i].type);
    }
    SVCreateStbReq request = {};
    request.name = const_cast<char*>(name);
    request.suid = suid;
    request.virtualStb = 1;
    request.colCmpred = 1;
    request.schemaRow.nCols = 2;
    request.schemaRow.pSchema = rows;
    request.schemaTag.nCols = 1;
    request.schemaTag.pSchema = &tagSchema_;
    request.colCmpr.nCols = 2;
    request.colCmpr.pColCmpr = compression;
    return metaCreateSuperTable(vnode_.pMeta, ++version_, &request);
  }

  int32_t putVirtualChild(tb_uid_t uid, tb_uid_t suid, int32_t value) {
    STagVal tag = {};
    tag.cid = kTagId;
    tag.type = TSDB_DATA_TYPE_INT;
    tag.i64 = value;
    ArrayOwner values(taosArrayInit(1, sizeof(STagVal)), taosArrayDestroy);
    if (values == nullptr) return terrno;
    if (taosArrayPush(values.get(), &tag) == nullptr) return terrno;
    STag*   raw = nullptr;
    int32_t code = tTagNew(values.get(), 0, 0, &raw);
    TagOwner tags(raw, tTagFree);
    if (code != 0) return code;
    const std::string name = "vc" + std::to_string(uid);
    SColRef           columnRef = {};
    columnRef.id = 2;
    SMetaEntry        child = {};
    child.version = ++version_;
    child.type = TSDB_VIRTUAL_CHILD_TABLE;
    child.uid = uid;
    child.name = const_cast<char*>(name.c_str());
    child.ctbEntry.suid = suid;
    child.ctbEntry.pTags = reinterpret_cast<uint8_t*>(tags.get());
    child.colRef.nCols = 1;
    child.colRef.pColRef = &columnRef;
    child.txnStatus = META_TXN_NORMAL;
    return metaHandleEntry2(vnode_.pMeta, &child);
  }

  CacheResult lookup(int32_t value, bool warmup = false) { return lookup(tagKey(value), warmup); }

  CacheResult lookup(const std::array<uint8_t, 16>& key, bool warmup = false) {
    CacheResult result;
    ArrayOwner  uids(taosArrayInit(4, sizeof(uint64_t)), taosArrayDestroy);
    if (uids == nullptr) {
      result.code = terrno;
      return result;
    }
    if (warmup) {
      result.code = metaWarmupStableTagFilterCache(&vnode_, kSuid, kCondition, sizeof(kCondition), key.data(),
                                                   key.size(), columns_.get(), uids.get(), &result.acquired);
    } else {
      result.code = metaStableTagFilterCacheGet(&vnode_, kSuid, kCondition, sizeof(kCondition), key.data(), key.size(),
                                                uids.get(), &result.acquired, &result.needWarmup, &result.missGeneration);
    }
    for (size_t i = 0; i < taosArrayGetSize(uids.get()); ++i) {
      result.uids.push_back(*static_cast<uint64_t*>(taosArrayGet(uids.get(), i)));
    }
    return result;
  }

  void expectHit(int32_t value, const std::vector<uint64_t>& expected, bool warmup = false) {
    const auto result = lookup(value, warmup);
    ASSERT_EQ(0, result.code);
    EXPECT_TRUE(result.acquired);
    EXPECT_EQ(expected, result.uids);
  }

  int32_t alterTagSchema() {
    SMetaEntry* entry = nullptr;
    int32_t     code = metaFetchEntryByUid(vnode_.pMeta, kSuid, &entry);
    if (code != 0) return code;
    SVCreateStbReq request = {};
    request.name = entry->name;
    request.suid = kSuid;
    request.schemaRow = entry->stbEntry.schemaRow;
    request.schemaTag = entry->stbEntry.schemaTag;
    ++request.schemaTag.version;
    request.schemaTag.pSchema = &tagSchema_;
    request.colCmpr = entry->colCmpr;
    code = metaAlterSuperTable(vnode_.pMeta, ++version_, &request);
    metaFetchEntryFree(&entry);
    return code;
  }

  SVnode     vnode_ = {};
  SSchema    tagSchema_ = {};
  int8_t     tagType_ = TSDB_DATA_TYPE_INT;
  int32_t    tagBytes_ = sizeof(int32_t);
  int64_t    version_ = 100;
  ArrayOwner columns_{nullptr, taosArrayDestroy};
  Stub       stub_;
  char       directory_[64] = "/tmp/tsdb-tag-cache-XXXXXX";
};

TEST(StreamWalGroupRefresh, PreservesUnpartitionedGroupWithoutValues) {
  for (bool requireAllVersions : {false, true}) {
    SStreamTriggerReaderInfo reader = {};
    reader.pendingGroupColRefresh = taosArrayInit(1, sizeof(int64_t));
    ASSERT_NE(nullptr, reader.pendingGroupColRefresh);
    int64_t gid = 0;
    ASSERT_NE(nullptr, taosArrayPush(reader.pendingGroupColRefresh, &gid));
    SArray* infos = nullptr;
    int32_t consumed = 0;
    ASSERT_EQ(0, vnodeTestAppendWalGroupRefresh(&reader, &infos, &consumed, requireAllVersions));
    EXPECT_EQ(1, consumed);
    ASSERT_EQ(requireAllVersions ? 1 : 0, taosArrayGetSize(infos));
    if (requireAllVersions) {
      const auto* info = static_cast<const SStreamGroupInfoWithId*>(taosArrayGet(infos, 0));
      EXPECT_EQ(0, info->gid);
      EXPECT_EQ(nullptr, info->gInfo);
    }
    taosArrayDestroy(infos);
    taosArrayDestroy(reader.pendingGroupColRefresh);
  }
}

TEST(StreamWalGroupRefresh, FixedChildIgnoresSiblingButKeepsOwnUnpartitionedRefresh) {
  for (int32_t tableType : {TD_CHILD_TABLE, TD_SUPER_TABLE}) {
    SStreamTriggerReaderInfo reader = {};
    reader.tableType = tableType;
    reader.suid = 100;
    reader.uid = 101;
    reader.pendingGroupColRefresh = taosArrayInit(1, sizeof(int64_t));
    SArray* tables = taosArrayInit(1, sizeof(STableKeyInfo));
    ASSERT_NE(nullptr, reader.pendingGroupColRefresh);
    ASSERT_NE(nullptr, tables);
    STableKeyInfo table = {};
    table.uid = 102;
    table.groupId = 0;
    ASSERT_NE(nullptr, taosArrayPush(tables, &table));
    ASSERT_EQ(0, vnodeTestQueueChangedGroupRefresh(&reader, tables));
    EXPECT_EQ(tableType == TD_CHILD_TABLE ? 0 : 1, taosArrayGetSize(reader.pendingGroupColRefresh));
    taosArrayClear(tables);
    taosArrayClear(reader.pendingGroupColRefresh);
    table.uid = reader.uid;
    ASSERT_NE(nullptr, taosArrayPush(tables, &table));
    ASSERT_EQ(0, vnodeTestQueueChangedGroupRefresh(&reader, tables));
    SArray* infos = nullptr;
    int32_t consumed = 0;
    ASSERT_EQ(0, vnodeTestAppendWalGroupRefresh(&reader, &infos, &consumed, true));
    ASSERT_EQ(1, consumed);
    ASSERT_EQ(1, taosArrayGetSize(infos));
    EXPECT_EQ(0, static_cast<const SStreamGroupInfoWithId*>(taosArrayGet(infos, 0))->gid);
    taosArrayDestroy(infos);
    taosArrayDestroy(tables);
    taosArrayDestroy(reader.pendingGroupColRefresh);
  }
}

TEST_F(MetaTagFilterCacheTest, TableEntryGenerationTracksMetadataMutations) {
  constexpr tb_uid_t uid = 800001;
  int64_t generation = atomic_load_64(&vnode_.pMeta->tableEntryGen);
  ASSERT_EQ(0, putChild(uid, 10));
  EXPECT_GT(atomic_load_64(&vnode_.pMeta->tableEntryGen), generation);
  generation = atomic_load_64(&vnode_.pMeta->tableEntryGen);
  ASSERT_EQ(0, putChild(uid, 20));
  EXPECT_GT(atomic_load_64(&vnode_.pMeta->tableEntryGen), generation);
  generation = atomic_load_64(&vnode_.pMeta->tableEntryGen);
  SMetaInfo entry = {};
  ASSERT_EQ(0, metaGetInfo(vnode_.pMeta, uid, &entry, nullptr));
  ++vnode_.state.applied;
  EXPECT_EQ(generation, atomic_load_64(&vnode_.pMeta->tableEntryGen));
  ASSERT_EQ(0, dropChild(uid));
  EXPECT_GT(atomic_load_64(&vnode_.pMeta->tableEntryGen), generation);
  ASSERT_EQ(0, putPendingChild(uid + 1, 30));
  generation = atomic_load_64(&vnode_.pMeta->tableEntryGen);
  ASSERT_EQ(0, commitPendingChildren());
  EXPECT_GT(atomic_load_64(&vnode_.pMeta->tableEntryGen), generation);
}

// Virtual-table metadata changes are attributed to the virtual super table they
// belong to, so rebuilding one element template no longer invalidates the cached
// vc_cols scans of the other templates living in the same vnode.
TEST_F(MetaTagFilterCacheTest, VtableGenerationIsScopedToTheChangedSuperTable) {
  ASSERT_EQ(0, createVirtualStb(kVstSuidA, "vst_a"));
  ASSERT_EQ(0, createVirtualStb(kVstSuidB, "vst_b"));
  SMeta*        pMeta = vnode_.pMeta;
  EXPECT_EQ(0, taosHashGetSize(pMeta->vtableSuidGen));
  const int64_t vnodeGen = metaGetVtableGen(pMeta);
  EXPECT_EQ(0, metaGetRegisteredVtableSuidGenFromVnode(&vnode_, kVstSuidA));
  EXPECT_EQ(0, taosHashGetSize(pMeta->vtableSuidGen));
  const int64_t changedBefore = metaGetVtableSuidGen(pMeta, kVstSuidA);
  const int64_t otherBefore = metaGetVtableSuidGen(pMeta, kVstSuidB);
  ASSERT_GT(changedBefore, 0);
  ASSERT_GT(otherBefore, 0);
  EXPECT_EQ(vnodeGen, changedBefore);
  EXPECT_EQ(vnodeGen, otherBefore);
  EXPECT_EQ(vnodeGen, metaGetVtableGen(pMeta));

  metaBumpVtableSuidGen(pMeta, kVstSuidA);
  EXPECT_GT(metaGetVtableSuidGen(pMeta, kVstSuidA), changedBefore);
  EXPECT_EQ(otherBefore, metaGetVtableSuidGen(pMeta, kVstSuidB));

  // A change that cannot be tied to one super table still invalidates every suid.
  metaBumpVtableGen(pMeta);
  EXPECT_GT(metaGetRegisteredVtableSuidGenFromVnode(&vnode_, kVstSuidB), otherBefore);
}

// The attribution rule itself: a vnode-wide bump is only used when the changed entry cannot be
// tied to one virtual super table. A virtual child drop tombstone carries no suid, so it has to
// fall back to the floor and invalidate every super table.
TEST_F(MetaTagFilterCacheTest, VtableGenAttributionFollowsTheEntryType) {
  ASSERT_EQ(0, createVirtualStb(kVstSuidA, "vst_a"));
  ASSERT_EQ(0, createVirtualStb(kVstSuidB, "vst_b"));
  SMeta*        pMeta = vnode_.pMeta;
  const int64_t changed = kVstSuidA;
  const int64_t other = kVstSuidB;
  const int64_t changedBefore = metaGetVtableSuidGen(pMeta, changed);
  const int64_t otherBefore = metaGetVtableSuidGen(pMeta, other);

  SMetaEntry child = {};
  child.type = TSDB_VIRTUAL_CHILD_TABLE;
  child.uid = 800101;
  child.ctbEntry.suid = changed;
  metaBumpVtableGenForEntry(pMeta, &child);
  EXPECT_GT(metaGetVtableSuidGen(pMeta, changed), changedBefore);
  EXPECT_EQ(otherBefore, metaGetVtableSuidGen(pMeta, other));

  SMetaEntry vst = {};
  vst.type = TSDB_SUPER_TABLE;
  vst.uid = other;
  TABLE_SET_VIRTUAL(vst.flags);
  metaBumpVtableGenForEntry(pMeta, &vst);
  EXPECT_GT(metaGetVtableSuidGen(pMeta, other), otherBefore);

  // A virtual normal table can be referenced from other super tables: unattributable, so the floor moves.
  const int64_t afterVst = metaGetVtableSuidGen(pMeta, changed);
  SMetaEntry    vnodeTable = {};
  vnodeTable.type = TSDB_VIRTUAL_NORMAL_TABLE;
  vnodeTable.uid = 800102;
  metaBumpVtableGenForEntry(pMeta, &vnodeTable);
  EXPECT_GT(metaGetVtableSuidGen(pMeta, changed), afterVst);

  SMetaEntry tombstone = {};
  tombstone.type = -TSDB_VIRTUAL_CHILD_TABLE;
  tombstone.uid = 800101;
  const int64_t afterNormal = metaGetVtableSuidGen(pMeta, changed);
  metaBumpVtableGenForEntry(pMeta, &tombstone);
  EXPECT_GT(metaGetVtableSuidGen(pMeta, other), afterNormal);
}

// Dropping a virtual child invalidates only its own super table: the drop tombstone has no suid,
// so metaHandleVirtualChildTableDrop has to attribute the bump from the entries it fetched.
TEST_F(MetaTagFilterCacheTest, VirtualChildDropInvalidatesOnlyItsSuperTable) {
  ASSERT_EQ(0, createVirtualStb(kVstSuidA, "vst_a"));
  ASSERT_EQ(0, createVirtualStb(kVstSuidB, "vst_b"));
  ASSERT_EQ(0, putVirtualChild(kVcUidA, kVstSuidA, 11));

  const int64_t genA = metaGetVtableSuidGen(vnode_.pMeta, kVstSuidA);
  const int64_t genB = metaGetVtableSuidGen(vnode_.pMeta, kVstSuidB);

  SMetaEntry drop = {};
  drop.version = ++version_;
  drop.type = -TSDB_VIRTUAL_CHILD_TABLE;
  drop.uid = kVcUidA;
  ASSERT_EQ(0, metaHandleEntry2(vnode_.pMeta, &drop));

  EXPECT_GT(metaGetVtableSuidGen(vnode_.pMeta, kVstSuidA), genA);
  EXPECT_EQ(genB, metaGetVtableSuidGen(vnode_.pMeta, kVstSuidB));
}

TEST_F(MetaTagFilterCacheTest, InlineCommitOfVirtualChildDropKeepsOtherSuperTableGeneration) {
  ASSERT_EQ(0, createVirtualStb(kVstSuidA, "vst_a"));
  ASSERT_EQ(0, createVirtualStb(kVstSuidB, "vst_b"));
  ASSERT_EQ(0, putVirtualChild(kVcUidA, kVstSuidA, 11));
  ASSERT_EQ(0, vnodeTxnEnsureEntry(&vnode_, kTxnId, version_ + 1));

  SMeta* pMeta = vnode_.pMeta;
  std::string name = "vc" + std::to_string(kVcUidA);
  SVDropTbReq drop = {};
  drop.name = &name[0];
  drop.uid = kVcUidA;
  drop.suid = kVstSuidA;
  drop.txnId = kTxnId;
  drop.isVirtual = true;
  ASSERT_EQ(0, metaDropTable2(pMeta, ++version_, &drop));
  ASSERT_EQ(0, vnodeTxnTrackTable(&vnode_, kTxnId, kVcUidA));
  const int64_t genA = metaGetVtableSuidGen(pMeta, kVstSuidA);
  const int64_t genB = metaGetVtableSuidGen(pMeta, kVstSuidB);

  atomic_store_8(&vnode_.vacuumRunning, 1);
  const int32_t code = commitPendingChildren();
  atomic_store_8(&vnode_.vacuumRunning, 0);
  EXPECT_EQ(0, code);
  EXPECT_GT(metaGetVtableSuidGen(pMeta, kVstSuidA), genA);
  EXPECT_EQ(genB, metaGetVtableSuidGen(pMeta, kVstSuidB));
}

TEST_F(MetaTagFilterCacheTest, VirtualChildTxnStatusInvalidatesOnlyItsSuperTable) {
  ASSERT_EQ(0, createVirtualStb(kVstSuidA, "vst_a"));
  ASSERT_EQ(0, createVirtualStb(kVstSuidB, "vst_b"));
  ASSERT_EQ(0, putVirtualChild(kVcUidA, kVstSuidA, 11));
  const int64_t originalVersion = version_;
  ASSERT_EQ(0, putVirtualChild(kVcUidA, kVstSuidA, 12));

  SMeta* pMeta = vnode_.pMeta;
  const int64_t genA = metaGetVtableSuidGen(pMeta, kVstSuidA);
  const int64_t genB = metaGetVtableSuidGen(pMeta, kVstSuidB);
  ASSERT_EQ(0, metaMarkTableTxnStatus(pMeta, kVcUidA, kTxnId, META_TXN_PRE_ALTER, originalVersion));
  const int64_t preparedGenA = metaGetVtableSuidGen(pMeta, kVstSuidA);
  EXPECT_GT(preparedGenA, genA);
  EXPECT_EQ(genB, metaGetVtableSuidGen(pMeta, kVstSuidB));

  ASSERT_EQ(0, metaMarkTableTxnStatus(pMeta, kVcUidA, 0, META_TXN_NORMAL, -1));
  EXPECT_GT(metaGetVtableSuidGen(pMeta, kVstSuidA), preparedGenA);
  EXPECT_EQ(genB, metaGetVtableSuidGen(pMeta, kVstSuidB));
}

TEST_F(MetaTagFilterCacheTest, VirtualSuperTableDropReclaimsGenerationAndCache) {
  ASSERT_EQ(0, createVirtualStb(kVstSuidA, "vst_a"));
  ASSERT_EQ(0, createVirtualStb(kVstSuidB, "vst_b"));
  SMeta* pMeta = vnode_.pMeta;
  SStorageAPI storageApi = {};
  initStorageAPI(&storageApi);
  const auto getRegisteredGeneration = storageApi.metaFn.getRegisteredVtableSuidGen;
  ASSERT_NE(nullptr, storageApi.metaFn.getVtableSuidGen);
  ASSERT_NE(nullptr, storageApi.metaFn.getVtableGenForAll);
  ASSERT_NE(nullptr, getRegisteredGeneration);
  const int64_t genA = storageApi.metaFn.getVtableSuidGen(&vnode_, kVstSuidA);
  const int64_t genB = storageApi.metaFn.getVtableSuidGen(&vnode_, kVstSuidB);
  const int64_t floor = storageApi.metaFn.getVtableGenForAll(&vnode_);
  const uint64_t fp[2] = {1, 2};
  auto unref = stStreamVcColsCacheUnref;
  std::unique_ptr<SStreamVcColsCache, decltype(unref)> pinned(
      stStreamVcColsCacheAcquireChecked(TD_VID(&vnode_), kVstSuidA, fp, genA, floor, &vnode_, getRegisteredGeneration),
      unref);
  std::unique_ptr<SStreamVcColsCache, decltype(unref)> other(
      stStreamVcColsCacheAcquireChecked(TD_VID(&vnode_), kVstSuidB, fp, genB, floor, &vnode_, getRegisteredGeneration),
      unref);
  ASSERT_NE(pinned, nullptr);
  ASSERT_NE(other, nullptr);
  auto* empty = taosArrayInit(1, POINTER_BYTES);
  ASSERT_NE(empty, nullptr);
  stStreamVcColsCacheCommit(pinned.get(), empty, stStreamVcColsCacheGetGeneration(pinned.get()), 0);
  ASSERT_TRUE(stStreamVcColsCacheIsValid(pinned.get()));

  SMetaEntry drop = {};
  drop.version = ++version_;
  drop.type = -TSDB_SUPER_TABLE;
  drop.uid = kVstSuidA;
  ASSERT_EQ(0, metaHandleEntry2(pMeta, &drop));
  EXPECT_FALSE(stStreamVcColsCacheIsValid(pinned.get()));
  EXPECT_EQ(1, taosHashGetSize(pMeta->vtableSuidGen));
  EXPECT_EQ(0, getRegisteredGeneration(&vnode_, kVstSuidA));
  EXPECT_EQ(0, metaGetVtableSuidGen(pMeta, kVstSuidA));
  EXPECT_EQ(genB, metaGetVtableSuidGen(pMeta, kVstSuidB));
  metaBumpVtableSuidGen(pMeta, kVstSuidA);
  EXPECT_EQ(1, taosHashGetSize(pMeta->vtableSuidGen));
  void*& readLockSeam = *seamSlot(gTdSeam_metaRLock, "gTdSeam_metaRLock");
  void* const savedReadLockSeam = readLockSeam;
  readLockSeam = reinterpret_cast<void*>(+[](SMeta* meta) {
    ADD_FAILURE() << "Cache generation revalidation acquired the metadata read lock";
    bypassSeam(*seamSlot(gTdSeam_metaRLock, "gTdSeam_metaRLock"), [&] {
      metaRLock(meta);
      return 0;
    });
  });
  std::unique_ptr<SStreamVcColsCache, decltype(unref)> stale(
      stStreamVcColsCacheAcquireChecked(TD_VID(&vnode_), kVstSuidA, fp, genA, floor, &vnode_, getRegisteredGeneration),
      unref);
  readLockSeam = savedReadLockSeam;
  EXPECT_EQ(stale, nullptr);
  std::unique_ptr<SStreamVcColsCache, decltype(unref)> surviving(
      stStreamVcColsCacheAcquireChecked(TD_VID(&vnode_), kVstSuidB, fp, genB, floor, &vnode_, getRegisteredGeneration),
      unref);
  EXPECT_EQ(other.get(), surviving.get());
  stStreamVcColsCacheCleanupVg(TD_VID(&vnode_));
}

TEST_F(MetaTagFilterCacheTest, LazyTransactionCommitInvalidatesHistoryValidationGeneration) {
  for (int32_t index = 0; index <= TSDB_TXN_INLINE_THRESHOLD; ++index) {
    ASSERT_EQ(0, putPendingChild(800001 + index, index));
  }
  int64_t generation = metaGetVtableGen(vnode_.pMeta);
  atomic_store_8(&vnode_.vacuumRunning, 1);
  int32_t code = commitPendingChildren();
  atomic_store_8(&vnode_.vacuumRunning, 0);
  ASSERT_EQ(0, code);
  EXPECT_GT(metaGetVtableGen(vnode_.pMeta), generation);
}

TEST_F(MetaTagFilterCacheTest, TableNameLookupPreservesUidIndexAllocationFailure) {
  constexpr uint64_t uid = 800001;
  ASSERT_EQ(0, putChild(uid, 1));
  char name[TSDB_TABLE_FNAME_LEN + VARSTR_HEADER_SIZE] = {};
  ASSERT_EQ(0, metaGetTableNameByUid(&vnode_, uid, name, 0));

  {
    Stub stub;
    stub.set(tdbTbGet, +[](TTB*, const void*, int, void**, int*) -> int {
      return terrno = TSDB_CODE_OUT_OF_MEMORY;
    });
    EXPECT_EQ(TSDB_CODE_OUT_OF_MEMORY, metaGetTableNameByUid(&vnode_, uid, name, 0));
  }

  EXPECT_EQ(0, metaGetTableNameByUid(&vnode_, uid, name, 0));
  EXPECT_EQ(TSDB_CODE_PAR_TABLE_NOT_EXIST, metaGetTableNameByUid(&vnode_, uid + 1, name, 0));
}

TEST_F(MetaTagFilterCacheTest, VersionedBatchTagsDoNotScanTheVersionRangePerUid) {
  constexpr uint64_t firstUid = 800001;
  constexpr int32_t count = 257;  // Cross 128-UID lock-slice boundaries.
  for (int32_t i = 0; i < count; ++i) {
    ASSERT_EQ(0, putChild(firstUid + i, 1));
  }
  const int64_t batchVersion = version_ + 1;
  ArrayOwner tags(taosArrayInit(count, sizeof(STUidTagInfo)), destroyVersionTagList);
  ASSERT_NE(nullptr, tags);
  for (int32_t i = 0; i < count; ++i) {
    // A bulk SET TAG gives every updated child the same WAL version.
    version_ = batchVersion - 1;
    ASSERT_EQ(0, putChild(firstUid + i, i + 10));
    STUidTagInfo info = {};
    info.uid = firstUid + i;
    ASSERT_NE(nullptr, taosArrayPush(tags.get(), &info));
  }

  // The existing cursor failure hook must remain unused on exact-version hits.
  failCursorSeek = true;
  ASSERT_EQ(0, metaGetTableTagsByUidsVersion(&vnode_, kSuid, tags.get(), batchVersion, 0));
  EXPECT_TRUE(failCursorSeek);
  failCursorSeek = false;
  for (int32_t i = 0; i < count; ++i) {
    auto* info = static_cast<STUidTagInfo*>(taosArrayGet(tags.get(), i));
    ASSERT_NE(nullptr, info->pTagVal);
    expectIntTagValue(info->pTagVal, i + 10);
  }
}

TEST_F(MetaTagFilterCacheTest, MissingExactVersionFallsBackWithoutReadingFutureTags) {
  constexpr uint64_t uid = 800001;
  ASSERT_EQ(0, putChild(uid, 1));
  const int64_t oldVersion = version_;
  ASSERT_EQ(0, putChild(uid + 1, 2));
  const int64_t betweenVersion = version_;
  ASSERT_EQ(0, putChild(uid, 3));
  ArrayOwner tags(taosArrayInit(1, sizeof(STUidTagInfo)), destroyVersionTagList);
  ASSERT_NE(nullptr, tags);
  STUidTagInfo info = {};
  info.uid = uid;
  ASSERT_NE(nullptr, taosArrayPush(tags.get(), &info));

  for (int64_t version : {oldVersion, betweenVersion, int64_t(-1)}) {
    SCOPED_TRACE(version);
    ASSERT_EQ(0, metaGetTableTagsByUidsVersion(&vnode_, kSuid, tags.get(), version, 0));
    auto* result = static_cast<STUidTagInfo*>(taosArrayGet(tags.get(), 0));
    ASSERT_NE(nullptr, result->pTagVal);
    expectIntTagValue(result->pTagVal, version == -1 ? 3 : 1);
    taosMemoryFreeClear(result->pTagVal);
  }
}

TEST_F(MetaTagFilterCacheTest, VersionedReaderDoesNotScanWhenLaterBatchIsAlreadyApplied) {
  constexpr uint64_t firstUid = 800001;
  constexpr int32_t count = 257;
  for (int32_t i = 0; i < count; ++i) {
    ASSERT_EQ(0, putChild(firstUid + i, 1));
  }
  const int64_t batchVersion = version_ + 1;
  for (int32_t i = 0; i < count; ++i) {
    version_ = batchVersion - 1;
    ASSERT_EQ(0, putChild(firstUid + i, i + 10));
  }
  for (int32_t i = 0; i < count; ++i) {
    version_ = batchVersion;
    ASSERT_EQ(0, putChild(firstUid + i, i + 1000));
  }

  SMetaReader reader = {};
  metaReaderDoInit(&reader, vnode_.pMeta, META_READER_NOLOCK, 0);
  std::unique_ptr<SMetaReader, decltype(&metaReaderClear)> cleanup(&reader, metaReaderClear);
  failCursorSeek = true;
  for (int32_t i = 0; i < count; ++i) {
    ASSERT_EQ(0, metaReaderGetTableEntryByVersionUid(&reader, batchVersion, firstUid + i));
    EXPECT_EQ(batchVersion, reader.me.version);
    expectIntTagValue(reader.me.ctbEntry.pTags, i + 10);
  }
  EXPECT_TRUE(failCursorSeek);
  failCursorSeek = false;
}

TEST_F(MetaTagFilterCacheTest, VersionedReaderFallsBackWithoutReadingFutureTags) {
  constexpr uint64_t uid = 800001;
  ASSERT_EQ(0, putChild(uid, 1));
  const int64_t oldVersion = version_;
  ASSERT_EQ(0, putChild(uid + 1, 2));
  const int64_t betweenVersion = version_;
  ASSERT_EQ(0, putChild(uid, 3));

  SMetaReader reader = {};
  metaReaderDoInit(&reader, vnode_.pMeta, META_READER_NOLOCK, 0);
  std::unique_ptr<SMetaReader, decltype(&metaReaderClear)> cleanup(&reader, metaReaderClear);
  for (int64_t version : {oldVersion, betweenVersion, int64_t(-1)}) {
    SCOPED_TRACE(version);
    ASSERT_EQ(0, metaReaderGetTableEntryByVersionUid(&reader, version, uid));
    expectIntTagValue(reader.me.ctbEntry.pTags, version == -1 ? 3 : 1);
  }
  EXPECT_EQ(TSDB_CODE_PAR_TABLE_NOT_EXIST,
            metaReaderGetTableEntryByVersionUid(&reader, oldVersion - 1, uid));
}

TEST_F(MetaTagFilterCacheTest, HistoryVersionsShareFallbackScanAcrossTables) {
  constexpr tb_uid_t firstUid = 800001;
  for (int32_t count : {257, 1025, 4097}) {
    SCOPED_TRACE(count);
    std::vector<int64_t> expectedVersions;
    std::unique_ptr<SHashObj, decltype(&taosHashCleanup)> versions(
        taosHashInit(count, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), true, HASH_NO_LOCK), taosHashCleanup);
    ASSERT_NE(nullptr, versions);
    for (int32_t table = 0; table < count; ++table) {
      tb_uid_t uid = firstUid + table;
      ASSERT_EQ(0, putChild(uid, table + 10));
      expectedVersions.push_back(version_);
      int64_t unresolved = -1;
      ASSERT_EQ(0, taosHashPut(versions.get(), &uid, sizeof(uid), &unresolved, sizeof(unresolved)));
    }
    const int64_t historyVersion = ++version_;
    for (int32_t table = 0; table < count; ++table) {
      ASSERT_EQ(0, putChild(firstUid + table, table + 10000));
    }
    versionCursorSeeks = 0;
    versionCursorReads = 0;
    versionCursorMoves = 0;
    ASSERT_EQ(0, metaGetTableVersions(vnode_.pMeta, historyVersion, versions.get()));
    EXPECT_LE(versionCursorSeeks, count / 127 + 2);
    EXPECT_GT(versionCursorSeeks, 1);
    EXPECT_LE(versionCursorReads, count + count / 127 + 3);
    EXPECT_LE(versionCursorMoves, count + count / 127 + 3);
    SMetaReader reader = {};
    metaReaderDoInit(&reader, vnode_.pMeta, META_READER_NOLOCK, 0);
    std::unique_ptr<SMetaReader, decltype(&metaReaderClear)> cleanup(&reader, metaReaderClear);
    failCursorSeek = true;
    for (int32_t table = 0; table < count; ++table) {
      tb_uid_t uid = firstUid + table;
      const auto* resolved = static_cast<const int64_t*>(taosHashGet(versions.get(), &uid, sizeof(uid)));
      ASSERT_NE(nullptr, resolved);
      ASSERT_EQ(expectedVersions[table], *resolved);
      ASSERT_EQ(0, metaReaderGetTableEntryByVersionUid(&reader, *resolved, uid));
      expectIntTagValue(reader.me.ctbEntry.pTags, table + 10);
    }
    EXPECT_TRUE(failCursorSeek);
    failCursorSeek = false;
  }
}

TEST_F(MetaTagFilterCacheTest, HistoryVersionsKeepExactHitsAndPropagateSeekFailures) {
  constexpr tb_uid_t uid = 800001;
  ASSERT_EQ(0, putChild(uid, 1));
  const int64_t originalVersion = version_;
  const int64_t historyVersion = ++version_;
  ASSERT_EQ(0, putChild(uid, 2));
  std::unique_ptr<SHashObj, decltype(&taosHashCleanup)> versions(
      taosHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), true, HASH_NO_LOCK), taosHashCleanup);
  ASSERT_NE(nullptr, versions);
  int64_t unresolved = -1;
  ASSERT_EQ(0, taosHashPut(versions.get(), &uid, sizeof(uid), &unresolved, sizeof(unresolved)));
  failCursorSeek = true;
  ASSERT_EQ(0, metaGetTableVersions(vnode_.pMeta, originalVersion, versions.get()));
  EXPECT_TRUE(failCursorSeek);
  EXPECT_EQ(TSDB_CODE_OUT_OF_MEMORY, metaGetTableVersions(vnode_.pMeta, historyVersion, versions.get()));
  EXPECT_FALSE(failCursorSeek);
  ASSERT_EQ(0, metaGetTableVersions(vnode_.pMeta, historyVersion, versions.get()));
  EXPECT_EQ(originalVersion, *static_cast<int64_t*>(taosHashGet(versions.get(), &uid, sizeof(uid))));
  EXPECT_EQ(TSDB_CODE_PAR_TABLE_NOT_EXIST, metaGetTableVersions(vnode_.pMeta, originalVersion - 1, versions.get()));
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, metaGetTableVersions(vnode_.pMeta, -1, versions.get()));
}

TEST_F(MetaTagFilterCacheTest, HistoryVersionsSeparateRequestsKeepHistoricalValues) {
  constexpr tb_uid_t firstUid = 800001;
  for (int32_t count : {33, 129, 257}) {
    SCOPED_TRACE(count);
    std::vector<int64_t> expected;
    for (int32_t table = 0; table < count; ++table) {
      ASSERT_EQ(0, putChild(firstUid + table, table));
      expected.push_back(version_);
    }
    const int64_t historyVersion = ++version_;
    for (int32_t table = 0; table < count; ++table) ASSERT_EQ(0, putChild(firstUid + table, -1));
    versionCursorSeeks = versionCursorReads = versionCursorMoves = 0;
    for (int32_t table = 0; table < count; ++table) {
      std::unique_ptr<SHashObj, decltype(&taosHashCleanup)> versions(
          taosHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), true, HASH_NO_LOCK), taosHashCleanup);
      ASSERT_NE(nullptr, versions);
      tb_uid_t uid = firstUid + table;
      int64_t unresolved = -1;
      ASSERT_EQ(0, taosHashPut(versions.get(), &uid, sizeof(uid), &unresolved, sizeof(unresolved)));
      ASSERT_EQ(0, metaGetTableVersions(vnode_.pMeta, historyVersion, versions.get()));
      EXPECT_EQ(expected[table], *static_cast<int64_t*>(taosHashGet(versions.get(), &uid, sizeof(uid))));
    }
    printf("history tags separate requests: tables=%d reads=%d moves=%d seeks=%d\n",
           count, versionCursorReads, versionCursorMoves, versionCursorSeeks);
  }
}

class StateHistoryTagReaderTest : public MetaTagFilterCacheTest {
 protected:
  void SetUp() override {
    MetaTagFilterCacheTest::SetUp();
    reader_.pTask = &task_;
    reader_.pVnode = &vnode_;
    ASSERT_EQ(0, initStreamTableListInfo(&reader_.tableList, UIDMAP_SINGLE));
  }

  void TearDown() override {
    taosHashCleanup(reader_.pStateHistoryTagVersions);
    taosHashCleanup(reader_.pWalTagVersions);
    taosHashCleanup(reader_.pStateHistoryValidation);
    taosArrayDestroy(reader_.pStateHistoryGroups);
    qStreamDestroyTableInfo(&reader_.tableList);
    MetaTagFilterCacheTest::TearDown();
  }

  void addTable(tb_uid_t uid) { ASSERT_EQ(0, qStreamSetTableList(&reader_.tableList, uid, uid)); }

  int32_t cacheHistoryTags(tb_uid_t uid, int64_t version) {
    initStorageAPI(&reader_.storageApi);
    tExprNode expression = {};
    expression._function.functionId = fmGetFuncId("tbname");
    expression._function.functionType = FUNCTION_TYPE_TBNAME;
    SExprInfo tag = {};
    tag.pExpr = &expression;
    tag.base.resSchema.type = TSDB_DATA_TYPE_VARCHAR;
    tag.base.resSchema.bytes = 64;
    reader_.pExprInfoTriggerTag = &tag;
    reader_.numOfExprTriggerTag = 1;
    int32_t code = vnodeTestCacheHistoryTags(&reader_, uid, version);
    reader_.pExprInfoTriggerTag = nullptr;
    reader_.numOfExprTriggerTag = 0;
    return code;
  }

  SStreamTriggerReaderInfo reader_ = {};
  SStreamReaderTask task_ = {};
};

TEST_F(StateHistoryTagReaderTest, WalVersionsShareScanAcrossDifferentDataVersions) {
  constexpr tb_uid_t firstUid = 800001;
  for (int32_t count : {257, 1025, 4097}) {
    SCOPED_TRACE(count);
    taosHashCleanup(reader_.pWalTagVersions);
    reader_.pWalTagVersions = nullptr;
    qStreamClearTableInfo(&reader_.tableList);
    std::vector<int64_t> original;
    std::vector<int64_t> dataVersions;
    std::vector<int64_t> changed;
    for (int32_t table = 0; table < count; ++table) {
      ASSERT_EQ(0, putChild(firstUid + table, table));
      original.push_back(version_);
      addTable(firstUid + table);
    }
    const int64_t floor = version_;
    for (int32_t table = 0; table < count; ++table) dataVersions.push_back(++version_);
    const int64_t batchVersion = version_ + 1;
    for (int32_t table = 0; table < count; ++table) {
      version_ = batchVersion - 1;
      ASSERT_EQ(0, putChild(firstUid + table, table + 1));
      changed.push_back(version_);
    }
    ++version_;
    for (int32_t table = 0; table < count; ++table) ASSERT_EQ(0, putChild(firstUid + table, table + 2));
    vnode_.state.applied = version_;
    versionCursorSeeks = versionCursorReads = versionCursorMoves = 0;
    for (int32_t table = count - 1; table >= 0; --table) {
      int64_t resolved = -1;
      ASSERT_EQ(0, vnodeGetWalTagVersion(&vnode_, &reader_, dataVersions[table], floor, firstUid + table, &resolved));
      EXPECT_EQ(original[table], resolved);
      ASSERT_EQ(0, vnodeGetWalTagVersion(&vnode_, &reader_, changed[table] + 1, floor, firstUid + table, &resolved));
      EXPECT_EQ(changed[table], resolved);
    }
    EXPECT_LE(versionCursorReads, 3 * count + (3 * count + 126) / 127 + 2);
    int64_t versionBytes = 0;
    auto** versions = static_cast<SArray**>(taosHashIterate(reader_.pWalTagVersions, nullptr));
    while (versions != nullptr) {
      versionBytes += sizeof(SArray) + (*versions)->capacity * (*versions)->elemSize;
      versions = static_cast<SArray**>(taosHashIterate(reader_.pWalTagVersions, versions));
    }
    EXPECT_EQ(versionBytes, reader_.walTagVersionDataBytes);
    EXPECT_LE(versionCursorSeeks, (3 * count + 126) / 127 + 1);
    int32_t reads = versionCursorReads;
    for (int32_t table = 0; table < count; ++table) {
      int64_t resolved = -1;
      ASSERT_EQ(0, vnodeGetWalTagVersion(&vnode_, &reader_, dataVersions[table], floor, firstUid + table, &resolved));
      EXPECT_EQ(original[table], resolved);
    }
    EXPECT_EQ(reads, versionCursorReads);
  }
}

TEST_F(StateHistoryTagReaderTest, WalVersionCacheDoesNotPublishAnUnappliedBatchHorizon) {
  constexpr tb_uid_t uid = 800001;
  addTable(uid);
  addTable(uid + 1);
  ASSERT_EQ(0, putChild(uid, 1));
  ASSERT_EQ(0, putChild(uid + 1, 2));
  int64_t dataVersion = ++version_;
  vnode_.state.applied = dataVersion;
  ASSERT_EQ(0, putChild(uid, 3));
  int64_t batchVersion = version_;
  int64_t resolved = -1;
  ASSERT_EQ(0, vnodeGetWalTagVersion(&vnode_, &reader_, dataVersion, dataVersion, uid, &resolved));
  EXPECT_EQ(dataVersion, reader_.walTagMaxVersion);
  version_ = batchVersion - 1;
  ASSERT_EQ(0, putChild(uid + 1, 4));
  vnode_.state.applied = batchVersion;
  ASSERT_EQ(0, putChild(uid + 1, 5));
  ASSERT_EQ(0, vnodeGetWalTagVersion(&vnode_, &reader_, batchVersion, dataVersion, uid + 1, &resolved));
  EXPECT_EQ(batchVersion, resolved);
  EXPECT_EQ(batchVersion, reader_.walTagMaxVersion);
}

TEST_F(StateHistoryTagReaderTest, WalVersionRefreshFailurePreservesCacheAndRetentionBaseline) {
  constexpr tb_uid_t uid = 800001;
  addTable(uid);
  ASSERT_EQ(0, putChild(uid, 1));
  int64_t original = version_;
  int64_t firstData = ++version_;
  ASSERT_EQ(0, putChild(uid, 2));
  int64_t second = version_;
  vnode_.state.applied = version_;
  int64_t resolved = -1;
  ASSERT_EQ(0, vnodeGetWalTagVersion(&vnode_, &reader_, firstData, firstData, uid, &resolved));
  EXPECT_EQ(original, resolved);
  SHashObj* saved = reader_.pWalTagVersions;
  int64_t secondData = ++version_;
  ASSERT_EQ(0, putChild(uid, 3));
  vnode_.state.applied = version_;
  failCursorSeek = true;
  EXPECT_EQ(TSDB_CODE_OUT_OF_MEMORY,
            vnodeGetWalTagVersion(&vnode_, &reader_, secondData, secondData, uid, &resolved));
  EXPECT_EQ(saved, reader_.pWalTagVersions);
  ASSERT_EQ(0, vnodeGetWalTagVersion(&vnode_, &reader_, secondData, secondData, uid, &resolved));
  EXPECT_EQ(second, resolved);
  EXPECT_EQ(secondData, reader_.walTagMinVersion);
  auto** history = static_cast<SArray**>(taosHashGet(reader_.pWalTagVersions, &uid, sizeof(uid)));
  ASSERT_NE(nullptr, history);
  EXPECT_EQ(2, taosArrayGetSize(*history));
  ASSERT_EQ(0, vnodeGetWalTagVersion(&vnode_, &reader_, firstData, firstData, uid, &resolved));
  EXPECT_EQ(original, resolved);
}

TEST_F(StateHistoryTagReaderTest, WalVersionMissingMembersAndErrorsDoNotPublishPartialCache) {
  constexpr tb_uid_t uid = 800001;
  addTable(uid);
  addTable(uid + 1);
  ASSERT_EQ(0, putChild(uid, 1));
  int64_t original = version_;
  int64_t dataVersion = ++version_;
  ASSERT_EQ(0, putChild(uid, 2));
  vnode_.state.applied = version_;
  for (int32_t failure : {0, 1}) {
    versionCursorReads = versionCursorMoves = 0;
    versionReadFailureAt = failure == 0 ? 2 : -1;
    versionMoveFailureAt = failure == 1 ? 2 : -1;
    int64_t resolved = -1;
    EXPECT_EQ(TSDB_CODE_OUT_OF_MEMORY,
              vnodeGetWalTagVersion(&vnode_, &reader_, dataVersion, dataVersion, uid, &resolved));
    EXPECT_EQ(nullptr, reader_.pWalTagVersions);
  }
  versionReadFailureAt = versionMoveFailureAt = -1;
  int64_t resolved = -1;
  ASSERT_EQ(0, vnodeGetWalTagVersion(&vnode_, &reader_, dataVersion, dataVersion, uid, &resolved));
  EXPECT_EQ(original, resolved);
  EXPECT_EQ(TSDB_CODE_PAR_TABLE_NOT_EXIST,
            vnodeGetWalTagVersion(&vnode_, &reader_, dataVersion, dataVersion, uid + 1, &resolved));
  EXPECT_EQ(TSDB_CODE_PAR_TABLE_NOT_EXIST,
            vnodeGetWalTagVersion(&vnode_, &reader_, original - 1, 0, uid, &resolved));
}

TEST_F(StateHistoryTagReaderTest, WalVersionsDiscardRolledBackPhysicalVersion) {
  constexpr tb_uid_t uid = 800001;
  addTable(uid);
  ASSERT_EQ(0, putChild(uid, 1));
  const int64_t original = version_;
  const int64_t earlyData = ++version_;
  ASSERT_EQ(0, putChild(uid, 2));
  ASSERT_EQ(0, metaMarkTableTxnStatus(vnode_.pMeta, uid, kTxnId, META_TXN_PRE_ALTER, original));
  const int64_t dataVersion = ++version_;
  vnode_.state.applied = dataVersion;
  int64_t resolved = -1;
  ASSERT_EQ(0, vnodeGetWalTagVersion(&vnode_, &reader_, earlyData, earlyData, uid, &resolved));
  EXPECT_EQ(original, resolved);
  ASSERT_EQ(0, metaRollbackAlterTable(vnode_.pMeta, uid, original));
  ASSERT_EQ(0, vnodeGetWalTagVersion(&vnode_, &reader_, dataVersion, earlyData, uid, &resolved));
  EXPECT_EQ(original, resolved);
  ASSERT_EQ(0, putChild(uid, 3));
  vnode_.state.applied = version_;
  ASSERT_EQ(0, vnodeGetWalTagVersion(&vnode_, &reader_, dataVersion, earlyData, uid, &resolved));
  EXPECT_EQ(original, resolved);
}

TEST_F(StateHistoryTagReaderTest, HistoryVersionsDiscardRolledBackPreloadedVersion) {
  constexpr tb_uid_t firstUid = 800001;
  constexpr tb_uid_t alteredUid = 800002;
  addTable(firstUid);
  addTable(alteredUid);
  ASSERT_EQ(0, putChild(firstUid, 1));
  ASSERT_EQ(0, putChild(alteredUid, 1));
  const int64_t original = version_;
  ASSERT_EQ(0, putChild(alteredUid, 2));
  ASSERT_EQ(0, metaMarkTableTxnStatus(vnode_.pMeta, alteredUid, kTxnId, META_TXN_PRE_ALTER, original));
  const int64_t historyVersion = ++version_;
  vnode_.state.applied = historyVersion;
  int64_t resolved = -1;
  ASSERT_EQ(0, vnodeGetStateHistoryTagVersion(&vnode_, &reader_, historyVersion, firstUid, &resolved));
  ASSERT_EQ(0, metaRollbackAlterTable(vnode_.pMeta, alteredUid, original));
  ASSERT_EQ(0, vnodeGetStateHistoryTagVersion(&vnode_, &reader_, historyVersion, alteredUid, &resolved));
  EXPECT_EQ(original, resolved);
}

TEST_F(StateHistoryTagReaderTest, HistoryVersionBuildRetriesConcurrentMetadataChange) {
  constexpr tb_uid_t uid = 800001;
  addTable(uid);
  ASSERT_EQ(0, putChild(uid, 1));
  const int64_t original = version_;
  const int64_t historyVersion = ++version_;
  onMetaUnlock = [&] { ASSERT_EQ(0, putChild(uid, 2)); };
  stub_.set(metaULock, unlockMetaThenMutate);
  int64_t resolved = -1;
  ASSERT_EQ(0, vnodeGetStateHistoryTagVersion(&vnode_, &reader_, historyVersion, uid, &resolved));
  EXPECT_EQ(original, resolved);
  EXPECT_EQ(atomic_load_64(&vnode_.pMeta->tableEntryGen), reader_.stateHistoryTagGeneration);
  ASSERT_EQ(0, vnodeGetStateHistoryTagVersion(&vnode_, &reader_, historyVersion, uid, &resolved));
  EXPECT_EQ(original, resolved);
}

TEST_F(StateHistoryTagReaderTest, HistoryVersionBuildFallsBackDuringContinuousMetadataChanges) {
  constexpr tb_uid_t uid = 800001;
  addTable(uid);
  ASSERT_EQ(0, putChild(uid, 1));
  const int64_t original = version_;
  const int64_t historyVersion = ++version_;
  int32_t changes = 0;
  std::function<void()> changeUnrelatedTable = [&] {
    ASSERT_EQ(0, putChild(uid + 1, ++changes));
    if (changes < 8) onMetaUnlock = changeUnrelatedTable;
  };
  onMetaUnlock = changeUnrelatedTable;
  stub_.set(metaULock, unlockMetaThenMutate);
  int64_t resolved = -1;
  ASSERT_EQ(0, vnodeGetStateHistoryTagVersion(&vnode_, &reader_, historyVersion, uid, &resolved));
  EXPECT_EQ(original, resolved);
  EXPECT_LE(changes, 3);
  EXPECT_EQ(nullptr, reader_.pStateHistoryTagVersions);
  onMetaUnlock = nullptr;
  ASSERT_EQ(0, vnodeGetStateHistoryTagVersion(&vnode_, &reader_, historyVersion, uid, &resolved));
  EXPECT_EQ(original, resolved);
  EXPECT_EQ(atomic_load_64(&vnode_.pMeta->tableEntryGen), reader_.stateHistoryTagGeneration);
}

TEST_F(StateHistoryTagReaderTest, HistoryFallbackPreservesPendingPhysicalVersionAndCursorError) {
  constexpr tb_uid_t uid = 800001;
  addTable(uid);
  ASSERT_EQ(0, putChild(uid, 1));
  const int64_t original = version_;
  ASSERT_EQ(0, putChild(uid, 2));
  const int64_t pending = version_;
  ASSERT_EQ(0, metaMarkTableTxnStatus(vnode_.pMeta, uid, kTxnId, META_TXN_PRE_ALTER, original));
  const int64_t historyVersion = ++version_;
  ASSERT_EQ(0, putChild(uid, 3));
  for (bool failFallback : {false, true}) {
    int32_t changes = 0;
    std::function<void()> mutate = [&] {
      ASSERT_EQ(0, putChild(uid + 1, ++changes));
      if (failFallback && changes == 4) failCursorSeek = true;
      if (changes < 8) onMetaUnlock = mutate;
    };
    onMetaUnlock = mutate;
    stub_.set(metaULock, unlockMetaThenMutate);
    int64_t resolved = -1;
    EXPECT_EQ(failFallback ? TSDB_CODE_OUT_OF_MEMORY : 0,
              vnodeGetStateHistoryTagVersion(&vnode_, &reader_, historyVersion, uid, &resolved));
    if (!failFallback) EXPECT_EQ(pending, resolved);
    EXPECT_EQ(6, changes);
    EXPECT_EQ(nullptr, reader_.pStateHistoryTagVersions);
    onMetaUnlock = nullptr;
  }
}

TEST_F(StateHistoryTagReaderTest, StrictHistoryReadSurvivesRollbackCleanupAndIntermediateVersions) {
  constexpr tb_uid_t uid = 800001;
  addTable(uid);
  ASSERT_EQ(0, putChild(uid, 1));
  const int64_t original = version_;
  ASSERT_EQ(0, putChild(uid, 2));
  const int64_t intermediate = version_;
  ASSERT_EQ(0, metaMarkTableTxnStatus(vnode_.pMeta, uid, kTxnId, META_TXN_PRE_ALTER, original));
  ASSERT_EQ(0, putChild(uid, 3));
  const int64_t selected = version_;
  ASSERT_EQ(0, metaMarkTableTxnStatus(vnode_.pMeta, uid, kTxnId, META_TXN_PRE_ALTER, original));
  ASSERT_EQ(0, metaRollbackAlterTable(vnode_.pMeta, uid, original));
  for (bool laterAlter : {false, true}) {
    if (laterAlter) ASSERT_EQ(0, putChild(uid, 4));
    ASSERT_EQ(0, cacheHistoryTags(uid, laterAlter ? intermediate : selected));
    SMetaReader reader = {};
    metaReaderDoInit(&reader, vnode_.pMeta, META_READER_LOCK, 0);
    std::unique_ptr<SMetaReader, decltype(&metaReaderClear)> cleanup(&reader, metaReaderClear);
    ASSERT_EQ(0, vnodeTestReadHistoryTagEntry(&reader, laterAlter ? intermediate : selected, uid));
    EXPECT_EQ(original, reader.me.version);
    expectIntTagValue(reader.me.ctbEntry.pTags, 1);
  }
}

TEST_F(StateHistoryTagReaderTest, HistoryTagCacheUsesBaselineTransactionVisibility) {
  constexpr tb_uid_t uid = 800001;
  ASSERT_EQ(0, putChild(uid, 1));
  const int64_t original = version_;
  ASSERT_EQ(0, putChild(uid, 2));
  const int64_t physical = version_;
  ASSERT_EQ(0, metaMarkTableTxnStatus(vnode_.pMeta, uid, kTxnId, META_TXN_PRE_ALTER, original));
  ASSERT_EQ(0, metaTxnIdxUpsert(vnode_.pMeta, uid, kTxnId, META_TXN_PRE_ALTER, original));
  for (int8_t status : {TXN_META_NONE, TXN_META_COMMITTED, TXN_META_ROLLEDBACK}) {
    SCOPED_TRACE(status);
    STxnMetaVal value = {};
    value.status = status;
    ASSERT_EQ(0, metaTxnMetaUpsert(vnode_.pMeta, kTxnId, &value));
    ASSERT_EQ(0, taosHashPut(vnode_.pTxnMetaCache, &kTxnId, sizeof(kTxnId), &status, sizeof(status)));
    ASSERT_EQ(0, cacheHistoryTags(uid, physical));
    SMetaReader reader = {};
    metaReaderDoInit(&reader, vnode_.pMeta, META_READER_LOCK, 0);
    std::unique_ptr<SMetaReader, decltype(&metaReaderClear)> cleanup(&reader, metaReaderClear);
    ASSERT_EQ(0, metaReaderGetTableEntryByVersionUid(&reader, physical, uid));
    const int64_t baselineVersion = reader.me.version;
    ASSERT_EQ(0, vnodeTestReadHistoryTagEntry(&reader, physical, uid));
    EXPECT_EQ(baselineVersion, reader.me.version);
    expectIntTagValue(reader.me.ctbEntry.pTags, status == TXN_META_COMMITTED ? 2 : 1);
  }
  ASSERT_EQ(0, metaRollbackAlterTable(vnode_.pMeta, uid, original));
  ASSERT_EQ(0, metaTxnIdxDelete(vnode_.pMeta, uid));
  ASSERT_EQ(0, metaTxnMetaDelete(vnode_.pMeta, kTxnId));
  ASSERT_EQ(0, taosHashRemove(vnode_.pTxnMetaCache, &kTxnId, sizeof(kTxnId)));
  EXPECT_EQ(0, cacheHistoryTags(uid, physical));
  EXPECT_EQ(TSDB_CODE_WAL_LOG_NOT_EXIST, cacheHistoryTags(uid, original - 1));
  ASSERT_EQ(0, dropChild(uid));
  EXPECT_EQ(TSDB_CODE_WAL_LOG_NOT_EXIST, cacheHistoryTags(uid, physical));
}

TEST_F(StateHistoryTagReaderTest, HistoryTagCacheRejectsCommittedParentDropBeforeChildCleanup) {
  constexpr tb_uid_t uid = 800001;
  ASSERT_EQ(0, putChild(uid, 1));
  const int64_t physical = version_;
  ASSERT_EQ(0, metaTxnIdxUpsert(vnode_.pMeta, kSuid, kTxnId, META_TXN_PRE_DROP, -1));
  vnode_.txnPendingCount = 1;
  for (int8_t status : {TXN_META_NONE, TXN_META_ROLLEDBACK, TXN_META_COMMITTED}) {
    SCOPED_TRACE(status);
    STxnMetaVal value = {};
    value.status = status;
    ASSERT_EQ(0, metaTxnMetaUpsert(vnode_.pMeta, kTxnId, &value));
    ASSERT_EQ(0, taosHashPut(vnode_.pTxnMetaCache, &kTxnId, sizeof(kTxnId), &status, sizeof(status)));
    EXPECT_EQ(status == TXN_META_COMMITTED ? TSDB_CODE_WAL_LOG_NOT_EXIST : 0,
              cacheHistoryTags(uid, physical));
  }
}

TEST_F(StateHistoryTagReaderTest, HistoryMemberValidationRejectsCommittedParentDropWithoutTags) {
  constexpr tb_uid_t uid = 800001;
  ASSERT_EQ(0, putChild(uid, 1));
  addTable(uid);
  reader_.tableList.version = 1;
  initStorageAPI(&reader_.storageApi);
  std::unique_ptr<SArray, decltype(&taosArrayDestroy)> groups(taosArrayInit(1, sizeof(int64_t)), taosArrayDestroy);
  ASSERT_NE(nullptr, groups);
  ASSERT_NE(nullptr, taosArrayPush(groups.get(), &uid));
  ASSERT_EQ(0, vnodeTestValidateStateHistoryMembers(&reader_, version_, groups.get(), 1));
  ASSERT_EQ(0, metaTxnIdxUpsert(vnode_.pMeta, kSuid, kTxnId, META_TXN_PRE_DROP, -1));
  vnode_.txnPendingCount = 1;
  for (int8_t status : {TXN_META_NONE, TXN_META_ROLLEDBACK, TXN_META_COMMITTED}) {
    SCOPED_TRACE(status);
    STxnMetaVal value = {};
    value.status = status;
    ASSERT_EQ(0, metaTxnMetaUpsert(vnode_.pMeta, kTxnId, &value));
    ASSERT_EQ(0, taosHashPut(vnode_.pTxnMetaCache, &kTxnId, sizeof(kTxnId), &status, sizeof(status)));
    atomic_add_fetch_64(&vnode_.pMeta->tableEntryGen, 1);
    EXPECT_EQ(status == TXN_META_COMMITTED ? TSDB_CODE_WAL_LOG_NOT_EXIST : 0,
              vnodeTestValidateStateHistoryMembers(&reader_, version_, nullptr, 1));
  }
}

TEST_F(StateHistoryTagReaderTest, FailedCursorMoveDoesNotPublishMissingVersions) {
  constexpr tb_uid_t uid = 800001;
  addTable(uid);
  addTable(uid + 1);
  ASSERT_EQ(0, putChild(uid, 1));
  const int64_t dataVersion = ++version_;
  ASSERT_EQ(0, putChild(uid, 2));
  vnode_.state.applied = version_;
  versionMoveError = TSDB_CODE_FAILED;
  versionCursorMoves = 0;
  versionMoveFailureAt = 1;
  int64_t resolved = -1;
  EXPECT_EQ(TSDB_CODE_FAILED, vnodeGetWalTagVersion(&vnode_, &reader_, dataVersion, dataVersion, uid, &resolved));
  EXPECT_EQ(nullptr, reader_.pWalTagVersions);
  versionMoveError = TSDB_CODE_OUT_OF_MEMORY;
  versionMoveFailureAt = -1;
  EXPECT_EQ(0, vnodeGetWalTagVersion(&vnode_, &reader_, dataVersion, dataVersion, uid, &resolved));
}

TEST_F(StateHistoryTagReaderTest, FirstRequestsShareScanAndRebuildAfterReaderRecreation) {
  constexpr tb_uid_t firstUid = 800001;
  for (int32_t count : {129, 257, 1025, 4097}) {
    SCOPED_TRACE(count);
    taosHashCleanup(reader_.pStateHistoryTagVersions);
    reader_.pStateHistoryTagVersions = nullptr;
    qStreamClearTableInfo(&reader_.tableList);
    std::vector<int64_t> expected;
    for (int32_t table = 0; table < count; ++table) {
      ASSERT_EQ(0, putChild(firstUid + table, table));
      expected.push_back(version_);
      addTable(firstUid + table);
    }
    const int64_t historyVersion = ++version_;
    for (int32_t table = 0; table < count; ++table) ASSERT_EQ(0, putChild(firstUid + table, -1));
    for (int32_t rebuild = 0; rebuild < 2; ++rebuild) {
      taosHashCleanup(reader_.pStateHistoryTagVersions);
      reader_.pStateHistoryTagVersions = nullptr;
      versionCursorSeeks = versionCursorReads = versionCursorMoves = 0;
      for (int32_t table = count - 1; table >= 0; --table) {
        int64_t resolved = -1;
        ASSERT_EQ(0, vnodeGetStateHistoryTagVersion(&vnode_, &reader_, historyVersion, firstUid + table, &resolved));
        EXPECT_EQ(expected[table], resolved);
      }
      EXPECT_LE(versionCursorReads, count + count / 127 + 3);
      EXPECT_LE(versionCursorMoves, count + count / 127 + 3);
      EXPECT_EQ(count, taosHashGetSize(reader_.pStateHistoryTagVersions));
      printf("history reader: tables=%d rebuild=%d reads=%d moves=%d seeks=%d\n",
             count, rebuild, versionCursorReads, versionCursorMoves, versionCursorSeeks);
      const int32_t reads = versionCursorReads;
      const int32_t moves = versionCursorMoves;
      failCursorSeek = true;
      for (int32_t table = 0; table < count; ++table) {
        int64_t resolved = -1;
        ASSERT_EQ(0, vnodeGetStateHistoryTagVersion(&vnode_, &reader_, historyVersion, firstUid + table, &resolved));
        EXPECT_EQ(expected[table], resolved);
      }
      EXPECT_EQ(reads, versionCursorReads);
      EXPECT_EQ(moves, versionCursorMoves);
      EXPECT_TRUE(failCursorSeek);
      failCursorSeek = false;
    }
  }
}

TEST_F(StateHistoryTagReaderTest, FailedWarmupRetriesAndVersionSwitchPublishesAtomically) {
  constexpr tb_uid_t firstUid = 800001;
  constexpr int32_t count = 257;
  std::vector<int64_t> original;
  std::vector<int64_t> updated;
  for (int32_t table = 0; table < count; ++table) {
    ASSERT_EQ(0, putChild(firstUid + table, table));
    original.push_back(version_);
    addTable(firstUid + table);
  }
  const int64_t oldHistory = ++version_;
  for (int32_t table = 0; table < count; ++table) {
    ASSERT_EQ(0, putChild(firstUid + table, table + 1000));
    updated.push_back(version_);
  }
  const int64_t newHistory = ++version_;
  for (int32_t table = 0; table < count; ++table) ASSERT_EQ(0, putChild(firstUid + table, -1));
  for (int32_t failure = 0; failure < 3; ++failure) {
    versionCursorSeeks = versionCursorReads = versionCursorMoves = 0;
    versionReadFailureAt = failure == 0 ? 140 : -1;
    versionMoveFailureAt = failure == 1 ? 140 : -1;
    versionSeekFailureAt = failure == 2 ? 2 : -1;
    int64_t resolved = -1;
    EXPECT_EQ(TSDB_CODE_OUT_OF_MEMORY,
              vnodeGetStateHistoryTagVersion(&vnode_, &reader_, oldHistory, firstUid, &resolved));
    EXPECT_EQ(nullptr, reader_.pStateHistoryTagVersions);
    versionReadFailureAt = versionMoveFailureAt = versionSeekFailureAt = -1;
    ASSERT_EQ(0, vnodeGetStateHistoryTagVersion(&vnode_, &reader_, oldHistory, firstUid, &resolved));
    EXPECT_EQ(original[0], resolved);
    taosHashCleanup(reader_.pStateHistoryTagVersions);
    reader_.pStateHistoryTagVersions = nullptr;
  }
  int64_t resolved = -1;
  ASSERT_EQ(0, vnodeGetStateHistoryTagVersion(&vnode_, &reader_, oldHistory, firstUid, &resolved));
  SHashObj* originalCache = reader_.pStateHistoryTagVersions;
  failCursorSeek = true;
  EXPECT_EQ(TSDB_CODE_OUT_OF_MEMORY,
            vnodeGetStateHistoryTagVersion(&vnode_, &reader_, newHistory, firstUid, &resolved));
  EXPECT_EQ(originalCache, reader_.pStateHistoryTagVersions);
  EXPECT_EQ(oldHistory, reader_.stateHistoryTagVersion);
  ASSERT_EQ(0, vnodeGetStateHistoryTagVersion(&vnode_, &reader_, oldHistory, firstUid, &resolved));
  EXPECT_EQ(original[0], resolved);
  for (int32_t table = 0; table < count; ++table) {
    ASSERT_EQ(0, vnodeGetStateHistoryTagVersion(&vnode_, &reader_, newHistory, firstUid + table, &resolved));
    EXPECT_EQ(updated[table], resolved);
  }
  ASSERT_EQ(0, vnodeGetStateHistoryTagVersion(&vnode_, &reader_, oldHistory, firstUid, &resolved));
  EXPECT_EQ(original[0], resolved);
}

TEST_F(StateHistoryTagReaderTest, UnrelatedMissingTablesAndMembershipChangesStayIsolated) {
  constexpr tb_uid_t validUid = 800001;
  constexpr tb_uid_t droppedUid = 800002;
  constexpr tb_uid_t absentUid = 800003;
  constexpr tb_uid_t futureUid = 800004;
  constexpr tb_uid_t addedUid = 800005;
  ASSERT_EQ(0, putChild(validUid, 1));
  const int64_t validVersion = version_;
  ASSERT_EQ(0, putChild(droppedUid, 2));
  ASSERT_EQ(0, putChild(addedUid, 3));
  const int64_t addedVersion = version_;
  const int64_t historyVersion = ++version_;
  ASSERT_EQ(0, putChild(futureUid, 4));
  ASSERT_EQ(0, dropChild(droppedUid));
  ASSERT_EQ(0, putChild(validUid, 10));
  ASSERT_EQ(0, putChild(addedUid, 30));
  for (tb_uid_t uid : {validUid, droppedUid, absentUid, futureUid}) addTable(uid);
  int64_t resolved = -1;
  ASSERT_EQ(0, vnodeGetStateHistoryTagVersion(&vnode_, &reader_, historyVersion, validUid, &resolved));
  EXPECT_EQ(validVersion, resolved);
  for (tb_uid_t uid : {droppedUid, absentUid, futureUid}) {
    EXPECT_EQ(TSDB_CODE_WAL_LOG_NOT_EXIST,
              vnodeGetStateHistoryTagVersion(&vnode_, &reader_, historyVersion, uid, &resolved));
  }
  addTable(addedUid);
  ASSERT_EQ(0, qStreamRemoveTableList(&reader_.tableList, absentUid));
  ASSERT_EQ(0, vnodeGetStateHistoryTagVersion(&vnode_, &reader_, historyVersion, addedUid, &resolved));
  EXPECT_EQ(addedVersion, resolved);
  const int64_t* absentVersion = static_cast<const int64_t*>(
      taosHashGet(reader_.pStateHistoryTagVersions, &absentUid, sizeof(absentUid)));
  ASSERT_NE(nullptr, absentVersion);
  EXPECT_LT(*absentVersion, 0);
  ASSERT_EQ(0, vnodeGetStateHistoryTagVersion(&vnode_, &reader_, historyVersion, validUid, &resolved));
  EXPECT_EQ(validVersion, resolved);
  EXPECT_EQ(TSDB_CODE_INVALID_PARA,
            vnodeGetStateHistoryTagVersion(&vnode_, &reader_, -1, validUid, &resolved));
}

TEST_F(StateHistoryTagReaderTest, RemovedHistoryMembersShareFirstRequestScan) {
  constexpr tb_uid_t firstUid = 800001;
  constexpr int32_t count = 257;
  std::vector<int64_t> expected;
  for (int32_t table = 0; table < count; ++table) {
    ASSERT_EQ(0, putChild(firstUid + table, table));
    expected.push_back(version_);
    addTable(firstUid + table);
  }
  reader_.tableList.version = 1;
  const int64_t historyVersion = ++version_;
  for (int32_t table = 0; table < count; ++table) {
    ASSERT_EQ(0, putChild(firstUid + table, -1));
    ASSERT_EQ(0, qStreamRemoveTableListAtVersion(&reader_.tableList, firstUid + table, version_));
    if (table % 2 == 0) {
      addTable(firstUid + table);
      auto* added = static_cast<SStreamTableKeyInfo*>(
          taosArrayGetP(reader_.tableList.pTableList, taosArrayGetSize(reader_.tableList.pTableList) - 1));
      added->addedVersion = version_;
    }
  }
  versionCursorSeeks = versionCursorReads = versionCursorMoves = 0;
  for (int32_t table = 0; table < count; ++table) {
    STableKeyInfo* members = nullptr;
    int32_t size = 0;
    ASSERT_EQ(0, qStreamGetHistoryTableList(&reader_, firstUid + table, historyVersion, &members, &size));
    ASSERT_EQ(1, size);
    ASSERT_EQ(firstUid + table, members[0].uid);
    taosMemoryFree(members);
    int64_t resolved = -1;
    ASSERT_EQ(0, vnodeGetStateHistoryTagVersion(&vnode_, &reader_, historyVersion, firstUid + table, &resolved));
    EXPECT_EQ(expected[table], resolved);
  }
  EXPECT_EQ(count, taosHashGetSize(reader_.pStateHistoryTagVersions));
  EXPECT_LE(versionCursorReads, count + count / 127 + 3);
  EXPECT_LE(versionCursorSeeks, count / 127 + 2);
}

TEST_F(StateHistoryTagReaderTest, ConcurrentFirstRequestsPublishOneCache) {
  constexpr tb_uid_t firstUid = 800001;
  constexpr int32_t count = 257;
  std::vector<int64_t> expected;
  for (int32_t table = 0; table < count; ++table) {
    ASSERT_EQ(0, putChild(firstUid + table, table));
    expected.push_back(version_);
    addTable(firstUid + table);
  }
  const int64_t historyVersion = ++version_;
  for (int32_t table = 0; table < count; ++table) ASSERT_EQ(0, putChild(firstUid + table, -1));
  versionCursorSeeks = versionCursorReads = versionCursorMoves = 0;
  auto readTables = [&](bool reverse) {
    for (int32_t step = 0; step < count; ++step) {
      int32_t table = reverse ? count - step - 1 : step;
      int64_t resolved = -1;
      EXPECT_EQ(0, vnodeGetStateHistoryTagVersion(&vnode_, &reader_, historyVersion, firstUid + table, &resolved));
      EXPECT_EQ(expected[table], resolved);
    }
  };
  auto reverse = std::async(std::launch::async, readTables, true);
  readTables(false);
  reverse.get();
  EXPECT_LE(versionCursorReads, count + count / 127 + 3);
  EXPECT_LE(versionCursorSeeks, count / 127 + 2);
}

TEST_F(StateHistoryTagReaderTest, CachedVersionsKeepPendingTransactionVisibility) {
  constexpr tb_uid_t alteredUid = 800001;
  constexpr tb_uid_t createdUid = 800002;
  ASSERT_EQ(0, putChild(alteredUid, 1));
  const int64_t originalVersion = version_;
  ASSERT_EQ(0, vnodeTxnEnsureEntry(&vnode_, kTxnId, version_ + 1));
  ASSERT_EQ(0, putChild(alteredUid, 2));
  ASSERT_EQ(0, metaMarkTableTxnStatus(vnode_.pMeta, alteredUid, kTxnId, META_TXN_PRE_ALTER, originalVersion));
  ASSERT_EQ(0, metaTxnIdxUpsert(vnode_.pMeta, alteredUid, kTxnId, META_TXN_PRE_ALTER, originalVersion));
  ASSERT_EQ(0, vnodeTxnTrackTable(&vnode_, kTxnId, alteredUid));
  ASSERT_EQ(0, putPendingChild(createdUid, 3));
  const int64_t historyVersion = ++version_;
  addTable(alteredUid);
  addTable(createdUid);
  for (tb_uid_t uid : {alteredUid, createdUid}) {
    for (int64_t txnId : {int64_t{0}, kTxnId, int64_t{99}}) {
      int64_t resolved = -1;
      ASSERT_EQ(0, vnodeGetStateHistoryTagVersion(&vnode_, &reader_, historyVersion, uid, &resolved));
      SMetaReader metaReader = {};
      metaReaderDoInit(&metaReader, vnode_.pMeta, META_READER_LOCK, txnId);
      std::unique_ptr<SMetaReader, decltype(&metaReaderClear)> cleanup(&metaReader, metaReaderClear);
      int32_t code = metaReaderGetTableEntryByVersionUid(&metaReader, resolved, uid);
      if (uid == createdUid && txnId != kTxnId) {
        EXPECT_EQ(TSDB_CODE_PAR_TABLE_NOT_EXIST, code);
      } else {
        ASSERT_EQ(0, code);
        expectIntTagValue(metaReader.me.ctbEntry.pTags, uid == createdUid ? 3 : (txnId == kTxnId ? 2 : 1));
      }
    }
  }
}

TEST_F(MetaTagFilterCacheTest, HistoryVersionsMixExactLatestAndSharedVersionBoundaries) {
  constexpr tb_uid_t firstUid = 800001;
  for (int32_t count : {127, 128, 129, 257}) {
    SCOPED_TRACE(count);
    std::unique_ptr<SHashObj, decltype(&taosHashCleanup)> versions(
        taosHashInit(count, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), true, HASH_NO_LOCK), taosHashCleanup);
    ASSERT_NE(nullptr, versions);
    const int64_t batchVersion = version_ + 1;
    for (int32_t table = 0; table < count; ++table) {
      version_ = batchVersion - 1;
      tb_uid_t uid = firstUid + table;
      ASSERT_EQ(0, putChild(uid, table));
      int64_t unresolved = -1;
      ASSERT_EQ(0, taosHashPut(versions.get(), &uid, sizeof(uid), &unresolved, sizeof(unresolved)));
    }
    const int64_t historyVersion = ++version_;
    version_ = historyVersion - 1;
    ASSERT_EQ(0, putChild(firstUid, 999));
    for (int32_t table = 0; table < count - 1; ++table) {
      ASSERT_EQ(0, putChild(firstUid + table, -100));
    }
    versionCursorSeeks = versionCursorReads = versionCursorMoves = 0;
    ASSERT_EQ(0, metaGetTableVersions(vnode_.pMeta, historyVersion, versions.get()));
    EXPECT_LE(versionCursorReads, count + count / 127 + 4);
    for (int32_t table = 0; table < count; ++table) {
      tb_uid_t uid = firstUid + table;
      const auto* resolved = static_cast<int64_t*>(taosHashGet(versions.get(), &uid, sizeof(uid)));
      ASSERT_NE(nullptr, resolved);
      EXPECT_EQ(table == 0 ? historyVersion : batchVersion, *resolved);
      SMetaReader reader = {};
      metaReaderDoInit(&reader, vnode_.pMeta, META_READER_LOCK, 0);
      std::unique_ptr<SMetaReader, decltype(&metaReaderClear)> cleanup(&reader, metaReaderClear);
      ASSERT_EQ(0, metaReaderGetTableEntryByVersionUid(&reader, *resolved, uid));
      expectIntTagValue(reader.me.ctbEntry.pTags, table == 0 ? 999 : table);
    }
  }
}

TEST_F(MetaTagFilterCacheTest, HistoryVersionsHandleEmptyMissingAndDroppedTables) {
  std::unique_ptr<SHashObj, decltype(&taosHashCleanup)> versions(
      taosHashInit(2, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), true, HASH_NO_LOCK), taosHashCleanup);
  ASSERT_NE(nullptr, versions);
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, metaGetTableVersions(vnode_.pMeta, version_, nullptr));
  failCursorSeek = true;
  EXPECT_EQ(0, metaGetTableVersions(vnode_.pMeta, version_, versions.get()));
  EXPECT_TRUE(failCursorSeek);
  failCursorSeek = false;
  constexpr tb_uid_t uid = 800001;
  int64_t unresolved = -1;
  ASSERT_EQ(0, taosHashPut(versions.get(), &uid, sizeof(uid), &unresolved, sizeof(unresolved)));
  EXPECT_EQ(TSDB_CODE_PAR_TABLE_NOT_EXIST, metaGetTableVersions(vnode_.pMeta, version_, versions.get()));
  ASSERT_EQ(0, putChild(uid, 1));
  const int64_t historyVersion = version_;
  ASSERT_EQ(0, metaGetTableVersions(vnode_.pMeta, historyVersion, versions.get()));
  EXPECT_EQ(historyVersion, *static_cast<int64_t*>(taosHashGet(versions.get(), &uid, sizeof(uid))));
  ASSERT_EQ(0, dropChild(uid));
  EXPECT_EQ(TSDB_CODE_PAR_TABLE_NOT_EXIST, metaGetTableVersions(vnode_.pMeta, historyVersion, versions.get()));
  ASSERT_EQ(0, taosThreadRwlockTryWrlock(&vnode_.pMeta->lock));
  EXPECT_EQ(0, taosThreadRwlockUnlock(&vnode_.pMeta->lock));
}

TEST_F(MetaTagFilterCacheTest, HistoryVersionsResolvedEntryKeepsTransactionVisibility) {
  constexpr tb_uid_t uid = 800001;
  ASSERT_EQ(0, putChild(uid, 1));
  const int64_t originalVersion = version_;
  ASSERT_EQ(0, vnodeTxnEnsureEntry(&vnode_, kTxnId, version_ + 1));
  ASSERT_EQ(0, putChild(uid, 2));
  const int64_t dirtyVersion = version_;
  ASSERT_EQ(0, metaMarkTableTxnStatus(vnode_.pMeta, uid, kTxnId, META_TXN_PRE_ALTER, originalVersion));
  ASSERT_EQ(0, metaTxnIdxUpsert(vnode_.pMeta, uid, kTxnId, META_TXN_PRE_ALTER, originalVersion));
  ASSERT_EQ(0, vnodeTxnTrackTable(&vnode_, kTxnId, uid));
  std::unique_ptr<SHashObj, decltype(&taosHashCleanup)> versions(
      taosHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), true, HASH_NO_LOCK), taosHashCleanup);
  ASSERT_NE(nullptr, versions);
  int64_t unresolved = -1;
  ASSERT_EQ(0, taosHashPut(versions.get(), &uid, sizeof(uid), &unresolved, sizeof(unresolved)));
  for (int64_t requested : {originalVersion, dirtyVersion, dirtyVersion + 1}) {
    ASSERT_EQ(0, metaGetTableVersions(vnode_.pMeta, requested, versions.get()));
    const int64_t resolved = *static_cast<int64_t*>(taosHashGet(versions.get(), &uid, sizeof(uid)));
    EXPECT_EQ((std::min)(requested, dirtyVersion), resolved);
    for (int64_t txnId : {int64_t{0}, kTxnId, int64_t{99}}) {
      SMetaReader reader = {};
      metaReaderDoInit(&reader, vnode_.pMeta, META_READER_LOCK, txnId);
      std::unique_ptr<SMetaReader, decltype(&metaReaderClear)> cleanup(&reader, metaReaderClear);
      ASSERT_EQ(0, metaReaderGetTableEntryByVersionUid(&reader, resolved, uid));
      expectIntTagValue(reader.me.ctbEntry.pTags, requested >= dirtyVersion && txnId == kTxnId ? 2 : 1);
    }
  }
}

TEST_F(MetaTagFilterCacheTest, HistoryVersionsResumeAfterBoundaryEntryRemoval) {
  constexpr tb_uid_t firstUid = 800001;
  constexpr int32_t count = 257;
  std::unique_ptr<SHashObj, decltype(&taosHashCleanup)> versions(
      taosHashInit(count, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), true, HASH_NO_LOCK), taosHashCleanup);
  ASSERT_NE(nullptr, versions);
  const int64_t batchVersion = version_ + 1;
  for (int32_t table = 0; table < count; ++table) {
    version_ = batchVersion - 1;
    tb_uid_t uid = firstUid + table;
    ASSERT_EQ(0, putChild(uid, table));
    int64_t unresolved = -1;
    ASSERT_EQ(0, taosHashPut(versions.get(), &uid, sizeof(uid), &unresolved, sizeof(unresolved)));
  }
  const int64_t historyVersion = ++version_;
  for (int32_t table = 0; table < count; ++table) ASSERT_EQ(0, putChild(firstUid + table, -1));
  bool removed = false;
  STbDbKey boundary = {};
  boundary.version = batchVersion;
  boundary.uid = firstUid + count - 127;
  versionCursorSeeks = versionCursorReads = versionCursorMoves = 0;
  std::function<void()> removeBetweenSlices;
  removeBetweenSlices = [&] {
    if (versionCursorSeeks == 0) {
      onMetaUnlock = removeBetweenSlices;
      return;
    }
    removed = true;
    EXPECT_EQ(128, versionCursorReads);
    metaWLock(vnode_.pMeta);
    int32_t code = tdbTbDelete(vnode_.pMeta->pTbDb, &boundary, sizeof(boundary), vnode_.pMeta->txn);
    metaULock(vnode_.pMeta);
    ASSERT_EQ(0, code);
  };
  onMetaUnlock = removeBetweenSlices;
  *seamSlot(gTdSeam_metaULock, "gTdSeam_metaULock") = reinterpret_cast<void*>(&unlockMetaThenMutate);
  ASSERT_EQ(0, metaGetTableVersions(vnode_.pMeta, historyVersion, versions.get()));
  EXPECT_TRUE(removed);
  EXPECT_LE(versionCursorReads, count + count / 127 + 4);
  for (int32_t table = 0; table < count; ++table) {
    tb_uid_t uid = firstUid + table;
    EXPECT_EQ(batchVersion, *static_cast<int64_t*>(taosHashGet(versions.get(), &uid, sizeof(uid))));
  }
}

TEST_F(MetaTagFilterCacheTest, HistoryVersionsBoundScanWithInterleavedUnrelatedVersions) {
  constexpr tb_uid_t firstUid = 800001;
  constexpr int32_t count = 129;
  for (int32_t noise : {1, 4, 16}) {
    SCOPED_TRACE(noise);
    std::unique_ptr<SHashObj, decltype(&taosHashCleanup)> versions(
        taosHashInit(count, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), true, HASH_NO_LOCK), taosHashCleanup);
    ASSERT_NE(nullptr, versions);
    std::vector<int64_t> expected;
    for (int32_t table = 0; table < count; ++table) {
      tb_uid_t uid = firstUid + table;
      ASSERT_EQ(0, putChild(uid, -1));
      ASSERT_EQ(0, putChild(uid, table));
      expected.push_back(version_);
      for (int32_t update = 0; update < noise; ++update) {
        ASSERT_EQ(0, putChild(firstUid + count + table, update));
      }
      int64_t unresolved = -1;
      ASSERT_EQ(0, taosHashPut(versions.get(), &uid, sizeof(uid), &unresolved, sizeof(unresolved)));
    }
    const int64_t historyVersion = ++version_;
    for (int32_t table = 0; table < count; ++table) ASSERT_EQ(0, putChild(firstUid + table, -2));
    versionCursorSeeks = versionCursorReads = versionCursorMoves = 0;
    const int64_t started = taosGetTimestampUs();
    ASSERT_EQ(0, metaGetTableVersions(vnode_.pMeta, historyVersion, versions.get()));
    const int32_t records = count * (noise + 2);
    EXPECT_LE(versionCursorReads, records + records / 127 + 3);
    EXPECT_GE(versionCursorReads, count * (noise + 1));
    printf("history tags: tables=%d noise=%d reads=%d moves=%d seeks=%d elapsed_us=%" PRId64 "\n",
           count, noise, versionCursorReads, versionCursorMoves, versionCursorSeeks, taosGetTimestampUs() - started);
    for (int32_t table = 0; table < count; ++table) {
      tb_uid_t uid = firstUid + table;
      EXPECT_EQ(expected[table], *static_cast<int64_t*>(taosHashGet(versions.get(), &uid, sizeof(uid))));
    }
  }
}

TEST_F(MetaTagFilterCacheTest, HistoryVersionsReleaseLockForUpdatesAndRetryPartialFailures) {
  constexpr tb_uid_t firstUid = 800001;
  constexpr int32_t count = 257;
  std::unique_ptr<SHashObj, decltype(&taosHashCleanup)> versions(
      taosHashInit(count, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), true, HASH_NO_LOCK), taosHashCleanup);
  ASSERT_NE(nullptr, versions);
  std::vector<int64_t> expected;
  for (int32_t table = 0; table < count; ++table) {
    tb_uid_t uid = firstUid + table;
    ASSERT_EQ(0, putChild(uid, table));
    expected.push_back(version_);
    int64_t unresolved = -1;
    ASSERT_EQ(0, taosHashPut(versions.get(), &uid, sizeof(uid), &unresolved, sizeof(unresolved)));
  }
  const int64_t historyVersion = ++version_;
  for (int32_t table = 0; table < count; ++table) ASSERT_EQ(0, putChild(firstUid + table, -1));
  for (int32_t failure : {0, 1, 2}) {
    SCOPED_TRACE(failure);
    versionCursorSeeks = versionCursorReads = versionCursorMoves = 0;
    versionReadFailureAt = failure == 0 ? 140 : -1;
    versionMoveFailureAt = failure == 1 ? 140 : -1;
    versionSeekFailureAt = failure == 2 ? 2 : -1;
    EXPECT_EQ(TSDB_CODE_OUT_OF_MEMORY, metaGetTableVersions(vnode_.pMeta, historyVersion, versions.get()));
    versionReadFailureAt = versionMoveFailureAt = versionSeekFailureAt = -1;
    EXPECT_EQ(0, taosThreadRwlockTryWrlock(&vnode_.pMeta->lock));
    EXPECT_EQ(0, taosThreadRwlockUnlock(&vnode_.pMeta->lock));
    ASSERT_EQ(0, metaGetTableVersions(vnode_.pMeta, historyVersion, versions.get()));
    for (int32_t table = 0; table < count; ++table) {
      tb_uid_t uid = firstUid + table;
      EXPECT_EQ(expected[table], *static_cast<int64_t*>(taosHashGet(versions.get(), &uid, sizeof(uid))));
    }
  }
  bool updated = false;
  versionCursorSeeks = versionCursorReads = versionCursorMoves = 0;
  std::function<void()> updateBetweenSlices;
  updateBetweenSlices = [&] {
    if (versionCursorSeeks == 0) {
      onMetaUnlock = updateBetweenSlices;
      return;
    }
    updated = true;
    ASSERT_EQ(0, putChild(firstUid, 12345));
  };
  onMetaUnlock = updateBetweenSlices;
  *seamSlot(gTdSeam_metaULock, "gTdSeam_metaULock") = reinterpret_cast<void*>(&unlockMetaThenMutate);
  ASSERT_EQ(0, metaGetTableVersions(vnode_.pMeta, historyVersion, versions.get()));
  EXPECT_TRUE(updated);
  for (int32_t table = 0; table < count; ++table) {
    tb_uid_t uid = firstUid + table;
    EXPECT_EQ(expected[table], *static_cast<int64_t*>(taosHashGet(versions.get(), &uid, sizeof(uid))));
  }
}

TEST_F(MetaTagFilterCacheTest, VersionedReaderExactHitKeepsPendingCreateVisibility) {
  constexpr uint64_t uid = 800001;
  ASSERT_EQ(0, putPendingChild(uid, 1));
  const int64_t pendingVersion = version_;
  ASSERT_EQ(0, putChild(uid, 2, false, false, kTxnId));
  auto readPending = [&](int64_t txnId) {
    SMetaReader reader = {};
    metaReaderDoInit(&reader, vnode_.pMeta, META_READER_NOLOCK, txnId);
    std::unique_ptr<SMetaReader, decltype(&metaReaderClear)> cleanup(&reader, metaReaderClear);
    return metaReaderGetTableEntryByVersionUid(&reader, pendingVersion, uid);
  };
  EXPECT_EQ(TSDB_CODE_PAR_TABLE_NOT_EXIST, readPending(0));
  EXPECT_EQ(0, readPending(kTxnId));
  // Keep the pending records until vacuum so the exact historical hit must
  // honor the finalized transaction marker instead of inline promotion.
  for (int32_t i = 1; i <= TSDB_TXN_INLINE_THRESHOLD; ++i) {
    ASSERT_EQ(0, putPendingChild(uid + i, 1));
  }
  vnode_.vacuumRunning = 1;
  ASSERT_EQ(0, commitPendingChildren());
  ASSERT_EQ(TXN_META_COMMITTED, metaGetTxnMetaStatus(vnode_.pMeta, kTxnId));
  EXPECT_EQ(0, readPending(0));
  ASSERT_EQ(TSDB_TXN_INLINE_THRESHOLD + 1,
            vnodeTxnVacuumBatch(&vnode_, TSDB_TXN_INLINE_THRESHOLD + 1));
  vnode_.vacuumRunning = 0;
}

// Batch meta txn: a child's tag changed by an uncommitted txn (PRE_ALTER) is read-your-own-writes for that txn
// only; every other reader, including non-txn readers (txnId 0), is redirected to the pre-alter value.
TEST_F(MetaTagFilterCacheTest, PreAlterTagIsVisibleToOwnerTxnOnly) {
  constexpr uint64_t uid = 800001;
  constexpr int64_t  kOtherTxnId = 99;
  ASSERT_EQ(0, putChild(uid, 1));
  const int64_t origVersion = version_;
  ASSERT_EQ(0, vnodeTxnEnsureEntry(&vnode_, kTxnId, version_ + 1));
  ASSERT_EQ(0, putChild(uid, 2));  // the in-place (dirty) new tag value
  ASSERT_EQ(0, metaTxnIdxUpsert(vnode_.pMeta, uid, kTxnId, META_TXN_PRE_ALTER, origVersion));
  ASSERT_EQ(0, vnodeTxnTrackTable(&vnode_, kTxnId, uid));
  ASSERT_TRUE(metaHasPendingTxnEntries(vnode_.pMeta));

  auto readByVersionApi = [&](int64_t txnId, int32_t expected) {
    ArrayOwner tags(taosArrayInit(1, sizeof(STUidTagInfo)), destroyVersionTagList);
    ASSERT_NE(nullptr, tags);
    STUidTagInfo info = {};
    info.uid = uid;
    ASSERT_NE(nullptr, taosArrayPush(tags.get(), &info));
    ASSERT_EQ(0, metaGetTableTagsByUidsVersion(&vnode_, kSuid, tags.get(), -1, txnId));
    auto* got = static_cast<STUidTagInfo*>(taosArrayGet(tags.get(), 0));
    ASSERT_NE(nullptr, got->pTagVal);
    expectIntTagValue(got->pTagVal, expected);
  };
  auto readByCursorApi = [&](int64_t txnId, int32_t expected) {
    ArrayOwner tags(taosArrayInit(1, sizeof(STUidTagInfo)), destroyVersionTagList);
    ASSERT_NE(nullptr, tags);
    ASSERT_EQ(0, metaGetTableTags(&vnode_, kSuid, tags.get(), txnId));
    ASSERT_EQ(1, taosArrayGetSize(tags.get()));
    auto* got = static_cast<STUidTagInfo*>(taosArrayGet(tags.get(), 0));
    ASSERT_NE(nullptr, got->pTagVal);
    expectIntTagValue(got->pTagVal, expected);
  };

  readByVersionApi(kTxnId, 2);      // the altering txn sees its own write
  readByVersionApi(0, 1);           // non-txn reader sees the committed value
  readByVersionApi(kOtherTxnId, 1); // another txn sees the committed value
  readByCursorApi(kTxnId, 2);
  readByCursorApi(0, 1);
  readByCursorApi(kOtherTxnId, 1);
}

// Batch meta txn: what each by-uid reader entry returns for one table, to one reader. The three entries must agree
// (they share metaApplyTxnVisibility), so every visibility test asks all three the same question.
struct ByUidVisibility {
  int32_t byUid;
  int32_t byVersionUid;
  int32_t byUidCache;
};

static ByUidVisibility readByUidEntries(SVnode* pVnode, int64_t readerTxnId, int64_t version, tb_uid_t uid) {
  auto open = [&](SMetaReader* reader) { metaReaderDoInit(reader, pVnode->pMeta, META_READER_NOLOCK, readerTxnId); };
  ByUidVisibility out = {};
  {
    SMetaReader reader = {};
    open(&reader);
    out.byUid = metaReaderGetTableEntryByUid(&reader, uid);
    metaReaderClear(&reader);
  }
  {
    SMetaReader reader = {};
    open(&reader);
    out.byVersionUid = metaReaderGetTableEntryByVersionUid(&reader, version, uid);
    metaReaderClear(&reader);
  }
  {
    SMetaReader reader = {};
    open(&reader);
    out.byUidCache = metaReaderGetTableEntryByUidCache(&reader, uid);
    metaReaderClear(&reader);
  }
  return out;
}

static void expectAllEntries(const ByUidVisibility& got, int32_t expected, const char* what) {
  EXPECT_EQ(expected, got.byUid) << what << ": metaReaderGetTableEntryByUid";
  EXPECT_EQ(expected, got.byVersionUid) << what << ": metaReaderGetTableEntryByVersionUid";
  EXPECT_EQ(expected, got.byUidCache) << what << ": metaReaderGetTableEntryByUidCache";
}

// A table the txn dropped (PRE_DROP, not committed) is gone for that txn and still there for everyone else, through
// every by-uid entry. After the txn commits it is gone for everyone.
TEST_F(MetaTagFilterCacheTest, PreDropIsInvisibleToOwnerTxnOnly) {
  constexpr tb_uid_t uid = 810001;
  constexpr int64_t  kOtherTxnId = 99;
  ASSERT_EQ(0, putChild(uid, 1));
  const int64_t version = version_;
  ASSERT_EQ(0, vnodeTxnEnsureEntry(&vnode_, kTxnId, version_ + 1));
  ASSERT_EQ(0, metaMarkTableTxnStatus(vnode_.pMeta, uid, kTxnId, META_TXN_PRE_DROP, -1));
  ASSERT_EQ(0, metaTxnIdxUpsert(vnode_.pMeta, uid, kTxnId, META_TXN_PRE_DROP, -1));
  ASSERT_EQ(0, vnodeTxnTrackTable(&vnode_, kTxnId, uid));

  expectAllEntries(readByUidEntries(&vnode_, kTxnId, version, uid), TSDB_CODE_PAR_TABLE_NOT_EXIST, "owner txn");
  expectAllEntries(readByUidEntries(&vnode_, 0, version, uid), 0, "non-txn reader");
  expectAllEntries(readByUidEntries(&vnode_, kOtherTxnId, version, uid), 0, "another txn");
}

// A table created by a txn that has since ROLLED BACK is invisible to everybody, the creating txn's own reader
// included. (metaReaderGetTableEntryByVersionUid used to lack this check.)
TEST_F(MetaTagFilterCacheTest, PreCreateOfRolledBackTxnIsInvisibleToEveryone) {
  constexpr tb_uid_t uid = 810101;
  ASSERT_EQ(0, putPendingChild(uid, 1));
  const int64_t version = version_;

  // before the outcome is known: only the creating txn sees it
  expectAllEntries(readByUidEntries(&vnode_, kTxnId, version, uid), 0, "creator, txn open");
  expectAllEntries(readByUidEntries(&vnode_, 0, version, uid), TSDB_CODE_PAR_TABLE_NOT_EXIST, "non-txn, txn open");

  // record the outcome the way the lazy ROLLBACK does: a finalized marker, with the entry not yet vacuumed
  int8_t rolledBack = TXN_META_ROLLEDBACK;
  ASSERT_EQ(0, taosHashPut(vnode_.pTxnMetaCache, &kTxnId, sizeof(kTxnId), &rolledBack, sizeof(rolledBack)));
  ASSERT_EQ(TXN_META_ROLLEDBACK, metaGetTxnMetaStatus(vnode_.pMeta, kTxnId));

  expectAllEntries(readByUidEntries(&vnode_, kTxnId, version, uid), TSDB_CODE_PAR_TABLE_NOT_EXIST,
                   "creator, txn rolled back");
  expectAllEntries(readByUidEntries(&vnode_, 0, version, uid), TSDB_CODE_PAR_TABLE_NOT_EXIST,
                   "non-txn, txn rolled back");
}

// The children a super table change must reach: PRE_CREATE children are skipped for a non-txn caller and for another
// txn, and included for the txn that created them. For the physical drop of the super table every child belongs to
// it, whoever may see it (includeAllPreCreate).
TEST_F(MetaTagFilterCacheTest, ChildListIncludesPendingChildrenOfTheSameTxnOnly) {
  constexpr tb_uid_t kCommitted = 820001, kPending1 = 820002, kPending2 = 820003;
  constexpr int64_t  kOtherTxnId = 99;
  ASSERT_EQ(0, putChild(kCommitted, 0));
  ASSERT_EQ(0, putPendingChild(kPending1, 1));
  ASSERT_EQ(0, putPendingChild(kPending2, 2));
  ASSERT_TRUE(metaHasPendingTxnEntries(vnode_.pMeta));

  auto childrenFor = [&](int64_t txnId, bool includeAll = false) {
    SArray* list = nullptr;
    EXPECT_EQ(0, metaGetChildUidsOfSuperTableTxn(vnode_.pMeta, kSuid, txnId, includeAll, &list));
    std::vector<uint64_t> uids;
    for (size_t i = 0; list != nullptr && i < taosArrayGetSize(list); ++i) {
      uids.push_back(*static_cast<tb_uid_t*>(taosArrayGet(list, i)));
    }
    taosArrayDestroy(list);
    std::sort(uids.begin(), uids.end());
    return uids;
  };

  EXPECT_EQ((std::vector<uint64_t>{kCommitted, kPending1, kPending2}), childrenFor(kTxnId));
  EXPECT_EQ((std::vector<uint64_t>{kCommitted}), childrenFor(0));
  EXPECT_EQ((std::vector<uint64_t>{kCommitted}), childrenFor(kOtherTxnId));

  // the physical drop of the super table: all of them, for any caller
  const std::vector<uint64_t> all{kCommitted, kPending1, kPending2};
  EXPECT_EQ(all, childrenFor(0, true));
  EXPECT_EQ(all, childrenFor(kTxnId, true));
  EXPECT_EQ(all, childrenFor(kOtherTxnId, true));

  // the non-txn entry point keeps its old contract
  SArray* plain = nullptr;
  ASSERT_EQ(0, metaGetChildUidsOfSuperTable(vnode_.pMeta, kSuid, &plain));
  EXPECT_EQ(1, taosArrayGetSize(plain));
  taosArrayDestroy(plain);
}

// A child created and dropped inside one txn (PRE_CREATE_DROP) is gone for every reader, the txn itself included, so a
// super table change must not reach it. Only the physical drop of the super table (includeAllPreCreate) still lists it,
// because the entry has not been vacuumed yet and must go with its super table.
TEST_F(MetaTagFilterCacheTest, PreCreateDropChildIsListedOnlyForPhysicalStbDrop) {
  constexpr tb_uid_t kCommitted = 821001, kCreatedAndDropped = 821002;
  constexpr int64_t  kOtherTxnId = 99;
  ASSERT_EQ(0, putChild(kCommitted, 0));
  ASSERT_EQ(0, putPendingChild(kCreatedAndDropped, 1));
  ASSERT_EQ(0, metaTxnIdxUpsert(vnode_.pMeta, kCreatedAndDropped, kTxnId, META_TXN_PRE_CREATE_DROP, -1));
  ASSERT_TRUE(metaHasPendingTxnEntries(vnode_.pMeta));

  auto childrenFor = [&](int64_t txnId, bool includeAll) {
    SArray* list = nullptr;
    EXPECT_EQ(0, metaGetChildUidsOfSuperTableTxn(vnode_.pMeta, kSuid, txnId, includeAll, &list));
    std::vector<uint64_t> uids;
    for (size_t i = 0; list != nullptr && i < taosArrayGetSize(list); ++i) {
      uids.push_back(*static_cast<tb_uid_t*>(taosArrayGet(list, i)));
    }
    taosArrayDestroy(list);
    std::sort(uids.begin(), uids.end());
    return uids;
  };

  const std::vector<uint64_t> committedOnly{kCommitted};
  EXPECT_EQ(committedOnly, childrenFor(kTxnId, false)) << "the txn that created and dropped it";
  EXPECT_EQ(committedOnly, childrenFor(kOtherTxnId, false)) << "another txn";
  EXPECT_EQ(committedOnly, childrenFor(0, false)) << "non-txn caller";

  const std::vector<uint64_t> all{kCommitted, kCreatedAndDropped};
  EXPECT_EQ(all, childrenFor(0, true)) << "physical drop of the super table";
  EXPECT_EQ(all, childrenFor(kTxnId, true)) << "physical drop of the super table, same txn";
}

// The owner txn's PRE_DROP hides the table from that txn only while the txn is open. Once the txn is ROLLED BACK and the
// vacuum has not normalised the entry yet, ROLLBACK has restored the table: it must be visible again, to the owner's
// reader too (a request in flight that still carries the txnId).
TEST_F(MetaTagFilterCacheTest, PreDropOfRolledBackTxnIsVisibleAgainToOwnerTxn) {
  constexpr tb_uid_t uid = 810201;
  ASSERT_EQ(0, putChild(uid, 1));
  const int64_t version = version_;
  ASSERT_EQ(0, vnodeTxnEnsureEntry(&vnode_, kTxnId, version_ + 1));
  ASSERT_EQ(0, metaMarkTableTxnStatus(vnode_.pMeta, uid, kTxnId, META_TXN_PRE_DROP, -1));
  ASSERT_EQ(0, metaTxnIdxUpsert(vnode_.pMeta, uid, kTxnId, META_TXN_PRE_DROP, -1));
  ASSERT_EQ(0, vnodeTxnTrackTable(&vnode_, kTxnId, uid));

  // txn open: gone for the owner, still there for everyone else
  expectAllEntries(readByUidEntries(&vnode_, kTxnId, version, uid), TSDB_CODE_PAR_TABLE_NOT_EXIST, "owner, txn open");
  expectAllEntries(readByUidEntries(&vnode_, 0, version, uid), 0, "non-txn, txn open");

  // record the outcome the way the lazy ROLLBACK does: a finalized marker, with the entry not yet vacuumed
  int8_t rolledBack = TXN_META_ROLLEDBACK;
  ASSERT_EQ(0, taosHashPut(vnode_.pTxnMetaCache, &kTxnId, sizeof(kTxnId), &rolledBack, sizeof(rolledBack)));
  ASSERT_EQ(TXN_META_ROLLEDBACK, metaGetTxnMetaStatus(vnode_.pMeta, kTxnId));

  expectAllEntries(readByUidEntries(&vnode_, kTxnId, version, uid), 0, "owner, txn rolled back");
  expectAllEntries(readByUidEntries(&vnode_, 0, version, uid), 0, "non-txn, txn rolled back");
}

class MetaVarTagFilterCacheTest : public MetaTagFilterCacheTest, public ::testing::WithParamInterface<int8_t> {
 protected:
  void SetUp() override {
    tagType_ = GetParam();
    tagBytes_ = 8 * (tagType_ == TSDB_DATA_TYPE_NCHAR ? TSDB_NCHAR_SIZE : 1) + VARSTR_HEADER_SIZE;
    MetaTagFilterCacheTest::SetUp();
  }
};

TEST_P(MetaVarTagFilterCacheTest, WiderTagSchemaKeepsOldAndNewPlansOnTheSameMapping) {
  uint32_t wideText[] = {'p', '1'};
  uint8_t  text[] = {'p', '1'};
  STagVal  tag = {};
  tag.cid = kTagId;
  tag.type = tagType_;
  tag.pData = tagType_ == TSDB_DATA_TYPE_NCHAR ? reinterpret_cast<uint8_t*>(wideText) : text;
  tag.nData = tagType_ == TSDB_DATA_TYPE_NCHAR ? sizeof(wideText) : 2;
  ASSERT_EQ(0, putChildTag(800001, tag));
  ASSERT_EQ(0, putChildTag(800002, tag));
  auto key = [&]() {
    std::vector<uint8_t> bytes(sizeof(kTagId) + sizeof(tag.nData) + tag.nData, 0);
    memcpy(bytes.data(), &kTagId, sizeof(kTagId));
    memcpy(bytes.data() + sizeof(kTagId), &tag.nData, sizeof(tag.nData));
    memcpy(bytes.data() + sizeof(kTagId) + sizeof(tag.nData), tag.pData, tag.nData);
    T_MD5_CTX context = {};
    tMD5Init(&context);
    tMD5Update(&context, bytes.data(), bytes.size());
    tMD5Final(&context);
    std::array<uint8_t, 16> digest = {};
    memcpy(digest.data(), context.digest, digest.size());
    return digest;
  };
  const auto oldPlanKey = key();
  const auto before = lookup(oldPlanKey, true);
  ASSERT_EQ(0, before.code);
  ASSERT_TRUE(before.acquired);
  ASSERT_EQ((std::vector<uint64_t>{800001, 800002}), before.uids);

  tagSchema_.bytes = (tagSchema_.bytes - VARSTR_HEADER_SIZE) * 2 + VARSTR_HEADER_SIZE;
  ASSERT_EQ(0, alterTagSchema());
  const auto after = lookup(key());
  ASSERT_EQ(0, after.code);
  EXPECT_TRUE(after.acquired);
  EXPECT_EQ((std::vector<uint64_t>{800001, 800002}), after.uids);
  const auto oldPlan = lookup(oldPlanKey);
  ASSERT_EQ(0, oldPlan.code);
  EXPECT_TRUE(oldPlan.acquired);
  EXPECT_EQ((std::vector<uint64_t>{800001, 800002}), oldPlan.uids);
  ASSERT_EQ(0, metaStableTagFilterCacheDropSTable(vnode_.pMeta, kSuid));
  const auto rebuilt = lookup(oldPlanKey, true);
  ASSERT_EQ(0, rebuilt.code);
  EXPECT_TRUE(rebuilt.acquired);
  EXPECT_EQ((std::vector<uint64_t>{800001, 800002}), rebuilt.uids);
  const auto newPlan = lookup(key());
  ASSERT_EQ(0, newPlan.code);
  EXPECT_TRUE(newPlan.acquired);
  EXPECT_EQ((std::vector<uint64_t>{800001, 800002}), newPlan.uids);
}

INSTANTIATE_TEST_SUITE_P(VariableTags, MetaVarTagFilterCacheTest,
                         ::testing::Values(TSDB_DATA_TYPE_VARCHAR, TSDB_DATA_TYPE_VARBINARY, TSDB_DATA_TYPE_NCHAR));

TEST_F(MetaTagFilterCacheTest, RenameTagPreservesCompleteMapping) {
  ASSERT_EQ(0, putChild(800001, 1));
  expectHit(1, {800001}, true);
  tstrncpy(tagSchema_.name, "renamed_pile_code", sizeof(tagSchema_.name));
  ASSERT_EQ(0, alterTagSchema());
  expectHit(1, {800001});
}

TEST_F(MetaTagFilterCacheTest, ColdMissingKeyStillNeedsWarmup) {
  const auto result = lookup(42);
  ASSERT_EQ(0, result.code);
  EXPECT_FALSE(result.acquired);
  EXPECT_TRUE(result.needWarmup);
  EXPECT_TRUE(result.uids.empty());
}

TEST_F(MetaTagFilterCacheTest, CompleteWarmupMakesMissingKeyAnEmptyHit) {
  ASSERT_EQ(0, putChild(800001, 1));
  expectHit(1, {800001}, true);
  expectHit(2, {});
  expectHit(3, {}, true);
}

TEST_F(MetaTagFilterCacheTest, EmptySuperTableHasCompleteEmptyMapping) {
  expectHit(1, {}, true);
  expectHit(2, {});
}

TEST_F(MetaTagFilterCacheTest, CursorReadFailureDoesNotPublishPartialMapping) {
  ASSERT_EQ(0, putChild(800001, 1));
  ASSERT_EQ(0, putChild(800002, 2));
  cursorNextBeforeFailure = 1;
  const auto failed = lookup(2, true);
  EXPECT_EQ(TSDB_CODE_OUT_OF_MEMORY, failed.code);
  EXPECT_FALSE(failed.acquired);
  const auto missing = lookup(2);
  EXPECT_FALSE(missing.acquired);
  EXPECT_TRUE(missing.needWarmup);
  expectHit(2, {800002}, true);
  expectHit(1, {800001});
}

TEST_F(MetaTagFilterCacheTest, CursorSeekFailureDoesNotPublishEmptyMapping) {
  ASSERT_EQ(0, putChild(800001, 1));
  failCursorSeek = true;
  const auto failed = lookup(1, true);
  EXPECT_EQ(TSDB_CODE_OUT_OF_MEMORY, failed.code);
  EXPECT_FALSE(failed.acquired);
  const auto missing = lookup(1);
  EXPECT_FALSE(missing.acquired);
  EXPECT_TRUE(missing.needWarmup);
  expectHit(1, {800001}, true);
}

TEST_F(MetaTagFilterCacheTest, CursorInitialAdjustmentFailurePreservesError) {
  ASSERT_EQ(0, putChild(800001, 1));
  failCursorAdjust = true;
  terrno = 0;
  SMCtbCursor* cursor = metaOpenCtbCursor(&vnode_, kSuid + 1, 1, 0);
  EXPECT_EQ(nullptr, cursor);
  EXPECT_EQ(TSDB_CODE_OUT_OF_MEMORY, terrno);
  metaCloseCtbCursor(cursor);
  expectHit(1, {800001}, true);
}

TEST_F(MetaTagFilterCacheTest, PendingCreateCannotBecomePermanentEmptyHitAfterCommit) {
  ASSERT_EQ(0, putPendingChild(800001, 1));
  ASSERT_TRUE(metaHasPendingTxnEntries(vnode_.pMeta));
  const auto pending = lookup(1, true);
  EXPECT_EQ(0, pending.code);
  EXPECT_FALSE(pending.acquired);
  EXPECT_TRUE(lookup(1).needWarmup);
  ASSERT_EQ(0, commitPendingChildren());
  ASSERT_FALSE(metaHasPendingTxnEntries(vnode_.pMeta));
  expectHit(1, {800001}, true);
  expectHit(2, {});
}

TEST_F(MetaTagFilterCacheTest, PendingCreatesRemainRetryableUntilLazyCommitVacuumCompletes) {
  ASSERT_EQ(0, putChild(800000, 0));
  for (int32_t value = 1; value <= 129; ++value) {
    ASSERT_EQ(0, putPendingChild(800000 + value, value));
  }
  EXPECT_FALSE(lookup(129, true).acquired);
  // Take the vacuum slot so the test can run the real batches synchronously.
  vnode_.vacuumRunning = 1;
  ASSERT_EQ(0, commitPendingChildren());
  ASSERT_EQ(TXN_META_COMMITTED, metaGetTxnMetaStatus(vnode_.pMeta, kTxnId));
  EXPECT_FALSE(lookup(129, true).acquired);
  ASSERT_EQ(129, vnodeTxnVacuumBatch(&vnode_, 256));
  vnode_.vacuumRunning = 0;
  ASSERT_FALSE(metaHasPendingTxnEntries(vnode_.pMeta));
  expectHit(129, {800129}, true);
  expectHit(0, {800000});
  expectHit(1, {800001});
}

TEST_F(MetaTagFilterCacheTest, WarmupAdmitsMappingLargerThanOrdinaryTagCacheLimit) {
  for (int32_t i = 0; i < 512; ++i) {
    ASSERT_EQ(0, putChild(800000 + i, i));
  }
  // 512 distinct digest/UID entries exceed 10 KiB but are far below 2 MiB.
  expectHit(0, {800000}, true);
  expectHit(511, {800511});
  expectHit(600, {});
}

TEST_F(MetaTagFilterCacheTest, WarmupRebuildsAcrossBatchBoundary) {
  constexpr int64_t kBatchTables = 8192;
  for (int64_t i = 0; i < kBatchTables; ++i) {
    ASSERT_EQ(0, putChild(800000 + i, i));
  }

  expectHit(0, {800000}, true);
  expectHit(kBatchTables - 1, {800000 + static_cast<uint64_t>(kBatchTables) - 1});
  expectHit(kBatchTables, {});
}

TEST_F(MetaTagFilterCacheTest, WarmupAcceptsTwoMiBAndFallsBackAboveTheLimit) {
  constexpr int64_t limit = 2 * 1024 * 1024;
  constexpr int64_t entryBytes = 16 + sizeof(SArray) + sizeof(int32_t) + sizeof(uint64_t);
  constexpr int32_t distinct = (limit / entryBytes) & ~1;
  constexpr int32_t duplicates = (limit - distinct * entryBytes) / sizeof(uint64_t);
  static_assert(distinct * entryBytes + duplicates * sizeof(uint64_t) == limit, "exact payload boundary");
  const auto ordinaryLimit = tsTagFilterResCacheSize;
  for (int32_t i = 0; i < distinct + duplicates; ++i) {
    ASSERT_EQ(0, putChild(800000 + i, i < distinct ? i : 0));
  }
  expectHit(distinct - 1, {800000 + static_cast<uint64_t>(distinct) - 1}, true);
  expectHit(distinct, {});

  ASSERT_EQ(0, putChild(900000, distinct));
  ASSERT_EQ(0, metaStableTagFilterCacheDropSTable(vnode_.pMeta, kSuid));
  const auto tooLarge = lookup(distinct, true);
  ASSERT_EQ(0, tooLarge.code);
  EXPECT_FALSE(tooLarge.acquired);
  const auto missing = lookup(distinct + 1);
  ASSERT_EQ(0, missing.code);
  EXPECT_FALSE(missing.acquired);
  EXPECT_FALSE(missing.needWarmup);
  EXPECT_EQ(ordinaryLimit, tsTagFilterResCacheSize);
}

TEST_F(MetaTagFilterCacheTest, WarmupReleasesMetaLockBetweenBatches) {
  constexpr int64_t kBatchTables = 8192;
  constexpr uint64_t kInsertedUid = 800100;
  for (int64_t i = 0; i <= kBatchTables; ++i) {
    uint64_t uid = 800000 + i;
    if (uid == kInsertedUid) {
      continue;
    }
    ASSERT_EQ(0, putChild(uid, i));
  }

  bool insertedDuringWarmup = false;
  onMetaUnlock = [&] {
    ASSERT_EQ(0, putChild(kInsertedUid, 999999));
    insertedDuringWarmup = true;
  };
  stub_.set(metaULock, unlockMetaThenMutate);

  const auto interrupted = lookup(0, true);
  ASSERT_EQ(0, interrupted.code);
  EXPECT_FALSE(interrupted.acquired);
  EXPECT_TRUE(interrupted.uids.empty());
  ASSERT_TRUE(insertedDuringWarmup);

  EXPECT_TRUE(lookup(999999).needWarmup);
  expectHit(999999, {kInsertedUid}, true);
}

TEST_F(MetaTagFilterCacheTest, WarmupDiscardsNullBucketAfterConcurrentSetTag) {
  constexpr uint64_t firstUid = 800000;
  for (int32_t index = 0; index < 8192; ++index) {
    ASSERT_EQ(0, putChild(firstUid + index, 1));
  }

  onMetaUnlock = [&] { ASSERT_EQ(0, putChild(firstUid, 0, true)); };
  stub_.set(metaULock, unlockMetaThenMutate);

  const auto nullKey = tagKey(0, true);
  const auto interrupted = lookup(nullKey, true);
  ASSERT_EQ(0, interrupted.code);
  EXPECT_FALSE(interrupted.acquired);
  EXPECT_TRUE(lookup(nullKey).needWarmup);
  const auto rebuilt = lookup(nullKey, true);
  ASSERT_EQ(0, rebuilt.code);
  EXPECT_TRUE(rebuilt.acquired);
  EXPECT_EQ((std::vector<uint64_t>{firstUid}), rebuilt.uids);
}

TEST_F(MetaTagFilterCacheTest, CursorResumeAfterBoundaryDropAvoidsDuplicatePredecessor) {
  constexpr int32_t kBoundary = 8192;
  constexpr uint64_t kFirstUid = 800000;
  for (int32_t index = 0; index <= kBoundary; ++index) {
    ASSERT_EQ(0, putChild(kFirstUid + index, index));
  }
  std::unique_ptr<SMCtbCursor, decltype(&metaCloseCtbCursor)> cursor(
      metaOpenCtbCursor(&vnode_, kSuid, 1, 0), metaCloseCtbCursor);
  ASSERT_NE(nullptr, cursor);
  tb_uid_t uid = 0;
  for (int32_t index = 0; index < kBoundary; ++index) {
    ASSERT_EQ(0, metaCtbCursorNextChecked(cursor.get(), &uid));
    ASSERT_EQ(kFirstUid + index, uid);
  }
  metaPauseCtbCursor(cursor.get());
  ASSERT_EQ(0, dropChild(uid));
  forceSuccessorResume = true;
  successorResumeUid = uid;
  ASSERT_EQ(0, metaResumeCtbCursor(cursor.get(), 0));
  ASSERT_TRUE(forcedSuccessorResume);
  ASSERT_EQ(0, metaCtbCursorNextChecked(cursor.get(), &uid));
  ASSERT_EQ(kFirstUid + kBoundary, uid);
}

TEST_F(MetaTagFilterCacheTest, WarmupAbortsWhenPendingTransactionAppearsBetweenBatches) {
  constexpr int64_t kBatchTables = 8192;
  constexpr uint64_t kPendingUid = 800000 + kBatchTables;
  for (int64_t i = 0; i < kBatchTables; ++i) {
    ASSERT_EQ(0, putChild(800000 + i, i));
  }

  onMetaUnlock = [&] {
    ASSERT_EQ(0, putPendingChild(kPendingUid, 999999));
  };
  stub_.set(metaULock, unlockMetaThenMutate);

  const auto pending = lookup(0, true);
  EXPECT_EQ(0, pending.code);
  EXPECT_FALSE(pending.acquired);
  EXPECT_FALSE(lookup(999999).acquired);
}

TEST_F(MetaTagFilterCacheTest, MetadataInsertAtUnlockCannotBeOverwrittenByWarmupPublication) {
  ASSERT_EQ(0, putChild(800001, 1));
  bool inserted = false;
  onMetaUnlock = [&] {
    ASSERT_EQ(0, putChild(800002, 2));
    inserted = true;
  };
  // Deterministically run the real metadata writer at the first lock release
  // during warmup. Previously this was between map construction and publication.
  stub_.set(metaULock, unlockMetaThenMutate);
  expectHit(1, {800001}, true);
  ASSERT_TRUE(inserted);
  expectHit(2, {800002});
}

TEST_F(MetaTagFilterCacheTest, CompleteMappingTracksInsertUpdateNullAndDrop) {
  ASSERT_EQ(0, putChild(800001, 1));
  ASSERT_EQ(0, putChild(800003, 0, true));
  expectHit(1, {800001}, true);
  const auto nullKey = tagKey(0, true);
  EXPECT_TRUE(lookup(nullKey).acquired);
  EXPECT_EQ((std::vector<uint64_t>{800003}), lookup(nullKey).uids);
  ASSERT_EQ(0, putChild(800002, 2));
  expectHit(2, {800002});
  ASSERT_EQ(0, putChild(800002, 3));
  expectHit(2, {});
  expectHit(3, {800002});
  ASSERT_EQ(0, putChild(800002, 0, true));
  expectHit(3, {});
  EXPECT_EQ((std::vector<uint64_t>{800003, 800002}), lookup(nullKey).uids);
  ASSERT_EQ(0, dropChild(800003));
  EXPECT_EQ((std::vector<uint64_t>{800002}), lookup(nullKey).uids);
  ASSERT_EQ(0, putChild(800002, 1));
  expectHit(1, {800001, 800002});
  EXPECT_TRUE(lookup(nullKey).acquired);
  EXPECT_TRUE(lookup(nullKey).uids.empty());
  ASSERT_EQ(0, dropChild(800001));
  expectHit(1, {800002});
  ASSERT_EQ(0, dropChild(800002));
  expectHit(1, {});
}

TEST_F(MetaTagFilterCacheTest, UpdatingChildKeepsNullBucketVisibleAtCacheUnlock) {
  constexpr uint64_t uid = 800001;
  const auto nullKey = tagKey(0, true);
  ASSERT_EQ(0, putChild(uid, 0, true));
  ASSERT_EQ((std::vector<uint64_t>{uid}), lookup(nullKey, true).uids);

  static Stub* lockStub = nullptr;
  static TdThreadRwlock* cacheLock = nullptr;
  static std::function<void()> afterCacheUnlock;
  lockStub = &stub_;
  cacheLock = nullptr;
  static int32_t (*const unlock)(TdThreadRwlock*) = [](TdThreadRwlock* lock) -> int32_t {
    lockStub->reset(taosThreadRwlockUnlock);
    const int32_t code = taosThreadRwlockUnlock(lock);
    if (cacheLock == nullptr) cacheLock = lock;
    if (lock == cacheLock && afterCacheUnlock) afterCacheUnlock();
    lockStub->set(taosThreadRwlockUnlock, unlock);
    return code;
  };

  stub_.set(taosThreadRwlockUnlock, unlock);
  const auto before = lookup(nullKey);
  stub_.reset(taosThreadRwlockUnlock);
  ASSERT_TRUE(before.acquired);
  ASSERT_NE(nullptr, cacheLock);

  int checks = 0;
  afterCacheUnlock = [&] {
    ++checks;
    const auto during = lookup(nullKey);
    EXPECT_EQ(0, during.code);
    EXPECT_TRUE(during.acquired);
    EXPECT_EQ((std::vector<uint64_t>{uid}), during.uids);
  };
  stub_.set(taosThreadRwlockUnlock, unlock);
  const int32_t code = putChild(uid, 0, true);
  stub_.reset(taosThreadRwlockUnlock);
  afterCacheUnlock = nullptr;
  lockStub = nullptr;
  cacheLock = nullptr;

  ASSERT_EQ(0, code);
  EXPECT_EQ(1, checks);
  EXPECT_EQ((std::vector<uint64_t>{uid}), lookup(nullKey).uids);
}

TEST_F(MetaTagFilterCacheTest, LateIndividualFillCannotPolluteCompleteMapping) {
  ASSERT_EQ(0, putChild(800001, 1));
  expectHit(1, {800001}, true);
  ArrayOwner uids(taosArrayInit(1, sizeof(uint64_t)), taosArrayDestroy);
  ASSERT_NE(nullptr, uids);
  const uint64_t staleUid = 800002;
  ASSERT_NE(nullptr, taosArrayPush(uids.get(), &staleUid));
  SArray* columns = taosArrayDup(columns_.get(), nullptr);
  ASSERT_NE(nullptr, columns);
  const auto    key = tagKey(2);
  bool          cacheable = false;
  const int32_t code = metaStableTagFilterCachePut(&vnode_, kSuid, kCondition, sizeof(kCondition), key.data(),
                                                   key.size(), uids.get(), &columns,
                                                   atomic_load_64(&vnode_.pMeta->tableEntryGen), &cacheable);
  taosArrayDestroy(columns);
  ASSERT_EQ(0, code);
  EXPECT_TRUE(cacheable);
  expectHit(2, {});
}

TEST_F(MetaTagFilterCacheTest, LateNullFillDoesNotOverwriteConcurrentSetTag) {
  constexpr uint64_t uid = 800001;
  ASSERT_EQ(0, putChild(uid, 1));
  const auto key = tagKey(0, true);
  const auto miss = lookup(key);
  ASSERT_EQ(0, miss.code);
  ASSERT_FALSE(miss.acquired);

  ArrayOwner uids(taosArrayInit(1, sizeof(uint64_t)), taosArrayDestroy);
  ASSERT_NE(nullptr, uids);
  ASSERT_EQ(0, putChild(uid, 0, true));
  SArray* columns = taosArrayDup(columns_.get(), nullptr);
  ASSERT_NE(nullptr, columns);
  bool cacheable = true;
  const int32_t code = metaStableTagFilterCachePut(&vnode_, kSuid, kCondition, sizeof(kCondition), key.data(),
                                                  key.size(), uids.get(), &columns, miss.missGeneration, &cacheable);
  taosArrayDestroy(columns);
  ASSERT_EQ(0, code);
  EXPECT_FALSE(cacheable);
  EXPECT_FALSE(lookup(key).acquired);

  const auto refreshed = lookup(key, true);
  ASSERT_EQ(0, refreshed.code);
  EXPECT_TRUE(refreshed.acquired);
  EXPECT_EQ((std::vector<uint64_t>{uid}), refreshed.uids);
}

TEST_F(MetaTagFilterCacheTest, FailedUidAppendInvalidatesIncompleteCachedResults) {
  for (uint64_t uid = 800001; uid <= 800004; ++uid) {
    ASSERT_EQ(0, putChild(uid, 1));
  }
  expectHit(1, {800001, 800002, 800003, 800004}, true);
  // The metadata writer succeeds even when its optional cache update fails.
  ASSERT_EQ(0, putChild(800005, 1, false, true));
  ASSERT_TRUE(uidAppendFailed);
  const auto existing = lookup(1);
  ASSERT_EQ(0, existing.code);
  EXPECT_FALSE(existing.acquired);
  const auto missing = lookup(2);
  ASSERT_EQ(0, missing.code);
  EXPECT_FALSE(missing.acquired);
  expectHit(1, {800001, 800002, 800003, 800004, 800005}, true);
}

TEST_F(MetaTagFilterCacheTest, FailedNewKeyInsertInvalidatesCompleteMapping) {
  ASSERT_EQ(0, putChild(800001, 1));
  expectHit(1, {800001}, true);
  ASSERT_EQ(0, putChild(800002, 2, false, true));
  ASSERT_TRUE(uidAppendFailed);
  const auto result = lookup(2);
  ASSERT_EQ(0, result.code);
  EXPECT_FALSE(result.acquired);
  expectHit(2, {800002}, true);
  expectHit(1, {800001});
}

// Single-JSON-tag SET TAG persists the client-supplied blob verbatim and re-reads it with
// tTagGet on every later query, so a forged STag header (self-declared len/nTag disagreeing
// with the bytes actually transmitted) must be rejected before it can reach the meta store.
// Regression for the metaUpdateTableJsonTagValue write-path guard (TS-7114608840, engine
// common/block finding 225 write side).
TEST_F(MetaTagFilterCacheTest, JsonTagSetTagRejectsForgedBlobHeader) {
  constexpr tb_uid_t kJsonSuid = 700002;
  constexpr col_id_t kJsonTagId = 101;

  SSchema rows[2] = {};
  rows[0].type = TSDB_DATA_TYPE_TIMESTAMP;
  rows[0].colId = 1;
  rows[0].bytes = sizeof(int64_t);
  tstrncpy(rows[0].name, "ts", sizeof(rows[0].name));
  rows[1].type = TSDB_DATA_TYPE_INT;
  rows[1].colId = 2;
  rows[1].bytes = sizeof(int32_t);
  tstrncpy(rows[1].name, "v", sizeof(rows[1].name));

  SSchema jtag = {};
  jtag.type = TSDB_DATA_TYPE_JSON;
  jtag.colId = kJsonTagId;
  jtag.bytes = TSDB_MAX_TAGS_LEN + VARSTR_HEADER_SIZE;
  tstrncpy(jtag.name, "j", sizeof(jtag.name));

  SVCreateStbReq stReq = {};
  stReq.name = const_cast<char*>("json_st");
  stReq.suid = kJsonSuid;
  stReq.colCmpred = 1;
  stReq.schemaRow.nCols = 2;
  stReq.schemaRow.pSchema = rows;
  stReq.schemaTag.nCols = 1;
  stReq.schemaTag.pSchema = &jtag;
  SColCmpr cmp[2] = {};
  for (int i = 0; i < 2; ++i) {
    cmp[i].id = rows[i].colId;
    cmp[i].alg = createDefaultColCmprByType(rows[i].type);
  }
  stReq.colCmpr.nCols = 2;
  stReq.colCmpr.pColCmpr = cmp;
  ASSERT_EQ(0, metaCreateSuperTable(vnode_.pMeta, ++version_, &stReq));

  // child table of json_st with a valid (empty) JSON tag blob
  constexpr uint64_t uid = 800101;
  const std::string  name = "json_c" + std::to_string(uid);
  STag               emptyTag = {};
  emptyTag.flags = TD_TAG_JSON;
  emptyTag.len = sizeof(STag);
  emptyTag.nTag = 0;
  SMetaEntry child = {};
  child.version = ++version_;
  child.type = TSDB_CHILD_TABLE;
  child.uid = uid;
  child.name = const_cast<char*>(name.c_str());
  child.ctbEntry.suid = kJsonSuid;
  child.ctbEntry.pTags = reinterpret_cast<uint8_t*>(&emptyTag);
  ASSERT_EQ(0, metaHandleEntry2(vnode_.pMeta, &child));

  // a valid single-entry JSON tag blob, and a heap copy we can forge
  SArray* values = taosArrayInit(1, sizeof(STagVal));
  ASSERT_NE(nullptr, values);
  STagVal tv = {};
  tv.pKey = const_cast<char*>("k");
  tv.type = TSDB_DATA_TYPE_JSON;
  const char* json = "{\"k\":1}";
  tv.pData = reinterpret_cast<uint8_t*>(const_cast<char*>(json));
  tv.nData = strlen(json);
  ASSERT_NE(nullptr, taosArrayPush(values, &tv));
  STag* goodTag = nullptr;
  ASSERT_EQ(0, tTagNew(values, 0, 1, &goodTag));
  taosArrayDestroy(values);
  const uint32_t goodLen = goodTag->len;
  ASSERT_GT(goodLen, sizeof(STag));
  ASSERT_EQ(0, tTagValidate(goodTag, goodLen));  // sanity: the generated blob is well-formed

  auto setJsonTag = [&](STag* blob, uint32_t blobLen) -> int32_t {
    SArray* tags = taosArrayInit(1, sizeof(SUpdatedTagVal));
    if (tags == nullptr) {
      return terrno != TSDB_CODE_SUCCESS ? terrno : TSDB_CODE_OUT_OF_MEMORY;
    }
    SUpdatedTagVal upd = {};
    upd.tagName = const_cast<char*>("j");
    upd.colId = kJsonTagId;
    upd.tagType = TSDB_DATA_TYPE_JSON;
    upd.pTagVal = reinterpret_cast<uint8_t*>(blob);
    upd.nTagVal = blobLen;
    if (taosArrayPush(tags, &upd) == nullptr) {
      taosArrayDestroy(tags);
      return terrno != TSDB_CODE_SUCCESS ? terrno : TSDB_CODE_OUT_OF_MEMORY;
    }
    SUpdateTableTagVal table = {};
    table.tbName = const_cast<char*>(name.c_str());
    table.tags = tags;
    SArray* tables = taosArrayInit(1, sizeof(SUpdateTableTagVal));
    if (tables == nullptr) {
      taosArrayDestroy(tags);
      return terrno != TSDB_CODE_SUCCESS ? terrno : TSDB_CODE_OUT_OF_MEMORY;
    }
    if (taosArrayPush(tables, &table) == nullptr) {
      taosArrayDestroy(tags);
      taosArrayDestroy(tables);
      return terrno != TSDB_CODE_SUCCESS ? terrno : TSDB_CODE_OUT_OF_MEMORY;
    }
    SVAlterTbReq req = {};
    req.action = TSDB_ALTER_TABLE_UPDATE_MULTI_TABLE_TAG_VAL;
    req.tables = tables;
    int32_t code = metaAlterTable(vnode_.pMeta, ++version_, &req, nullptr);
    taosArrayDestroy(tags);
    taosArrayDestroy(tables);
    return code;
  };

  // a well-formed blob passes
  EXPECT_EQ(0, setJsonTag(goodTag, goodLen));

  // forged: header claims len=INT16_MAX while only goodLen bytes were transmitted
  std::vector<uint8_t> forgedLenBuf(reinterpret_cast<uint8_t*>(goodTag), reinterpret_cast<uint8_t*>(goodTag) + goodLen);
  STag*                forgedLen = reinterpret_cast<STag*>(forgedLenBuf.data());
  forgedLen->len = INT16_MAX;
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, setJsonTag(forgedLen, goodLen));

  // forged: nTag=100 makes the idx[] array run past the transmitted bytes
  std::vector<uint8_t> forgedNtBuf(reinterpret_cast<uint8_t*>(goodTag), reinterpret_cast<uint8_t*>(goodTag) + goodLen);
  STag*                forgedNt = reinterpret_cast<STag*>(forgedNtBuf.data());
  forgedNt->nTag = 100;
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, setJsonTag(forgedNt, goodLen));

  // forged: an unknown flag bit is rejected
  std::vector<uint8_t> forgedFlBuf(reinterpret_cast<uint8_t*>(goodTag), reinterpret_cast<uint8_t*>(goodTag) + goodLen);
  STag*                forgedFl = reinterpret_cast<STag*>(forgedFlBuf.data());
  forgedFl->flags |= static_cast<int8_t>(0x01);
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, setJsonTag(forgedFl, goodLen));

  tTagFree(goodTag);
}

// SET TAG on a fixed-width tag must reject a value whose length differs from the type's width: the length comes from
// the request and is otherwise used to copy into / compare against an 8-byte value.
TEST_F(MetaTagFilterCacheTest, SetTagRejectsWrongFixedWidthValue) {
  constexpr uint64_t uid = 900001;
  ASSERT_EQ(0, putChild(uid, 1));
  const std::string name = "p" + std::to_string(uid);

  auto setTag = [&](uint32_t nVal) -> int32_t {
    std::vector<uint8_t> value(64, 0x7f);
    SUpdatedTagVal       upd = {};
    upd.tagName = const_cast<char*>("pile_code");
    upd.colId = kTagId;
    upd.tagType = TSDB_DATA_TYPE_INT;
    upd.pTagVal = value.data();
    upd.nTagVal = nVal;
    SArray* tags = taosArrayInit(1, sizeof(SUpdatedTagVal));
    SArray* tables = taosArrayInit(1, sizeof(SUpdateTableTagVal));
    if (tags == nullptr || tables == nullptr) return TSDB_CODE_OUT_OF_MEMORY;
    taosArrayPush(tags, &upd);
    SUpdateTableTagVal table = {};
    table.tbName = const_cast<char*>(name.c_str());
    table.tags = tags;
    taosArrayPush(tables, &table);
    SVAlterTbReq req = {};
    req.action = TSDB_ALTER_TABLE_UPDATE_MULTI_TABLE_TAG_VAL;
    req.tables = tables;
    int32_t code = metaAlterTable(vnode_.pMeta, ++version_, &req, nullptr);
    taosArrayDestroy(tags);
    taosArrayDestroy(tables);
    return code;
  };

  EXPECT_EQ(TSDB_CODE_INVALID_MSG, setTag(16));
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, setTag(2));
  EXPECT_EQ(0, setTag(sizeof(int32_t)));
}

}  // namespace

extern "C" int meteDecodeColRefEntry(SDecoder *pDecoder, SMetaEntry *pME);

// GHSA-hr67-c6c8-mwpx / TD-SEC-2026-032: meteDecodeColRefEntry allocates
// nCols * sizeof(SColRef) via tDecoderMalloc, which now rejects sizes that
// would truncate (int32 width) or wrap before allocating. A virtual table's
// column-reference wrapper carrying a huge nCols (zigzag i32) must fail
// decoding instead of getting a truncated allocation that the per-column
// loop then writes past.
TEST(MetaColRefDecodeOverflow, RejectsOversizedNCols) {
  std::array<uint8_t, 32> buf = {};
  SEncoder                encoder = {};
  tEncoderInit(&encoder, buf.data(), (uint32_t)buf.size());
  ASSERT_EQ(tStartEncode(&encoder), 0);
  // 2^28 decodes to a huge SColRef count; sizeof(SColRef) * nCols overflows
  // INT32_MAX and must be rejected by tDecoderMalloc rather than truncated.
  ASSERT_EQ(tEncodeI32v(&encoder, (int32_t)(1 << 28)), 0);
  ASSERT_EQ(tEncodeI32v(&encoder, 0), 0);  // version
  tEndEncode(&encoder);
  int32_t size = encoder.pos;
  tEncoderClear(&encoder);

  SMetaEntry entry = {};
  SDecoder   decoder = {};
  tDecoderInit(&decoder, buf.data(), size);
  // The encoder used tStartEncode/tEndEncode, so the buffer carries a 4-byte length
  // prefix. Consume it with the matching tStartDecode before reading the fields,
  // mirroring the production metaDecodeEntryImpl path.
  ASSERT_EQ(tStartDecode(&decoder), 0);
  int32_t code = meteDecodeColRefEntry(&decoder, &entry);
  EXPECT_NE(code, 0);
  EXPECT_EQ(entry.colRef.pColRef, nullptr);
  tDecoderClear(&decoder);
}

// ---- batch meta txn: the tag filter caches of a super table whose children a txn changed go with the txn ----
// The stable tag filter cache is maintained by the meta writes themselves, i.e. when a txn statement runs. Once the
// txn's outcome is in place every cached result of the touched super table is dropped (inline COMMIT / ROLLBACK:
// after the last entry; lazy COMMIT / ROLLBACK: at finalize, for every super table), so no state of the txn survives
// in it and the next reader rebuilds from what is visible then.

namespace {
int32_t rollbackTxn(SVnode* pVnode, int64_t* pVersion) {
  SVTxnRollbackReq req = {};
  req.txnId = kTxnId;
  std::array<char, 128> buffer = {};
  const int32_t         len = tSerializeSVTxnRollbackReq(buffer.data(), buffer.size(), &req);
  if (len < 0) return len;
  return vnodeProcessTxnRollbackReq(pVnode, ++(*pVersion), buffer.data(), len, nullptr);
}
}  // namespace

TEST_F(MetaTagFilterCacheTest, InlineCommitDropsStableTagCacheOfTouchedSuperTable) {
  ASSERT_EQ(0, putChild(800001, 1));
  expectHit(1, {800001}, true);  // complete mapping built before the txn

  ASSERT_EQ(0, putPendingChild(800002, 1));  // the txn's write already reached the cached mapping
  ASSERT_EQ(0, commitPendingChildren());
  ASSERT_FALSE(metaHasPendingTxnEntries(vnode_.pMeta));

  const auto dropped = lookup(1);
  EXPECT_EQ(0, dropped.code);
  EXPECT_FALSE(dropped.acquired);  // gone with the txn
  EXPECT_TRUE(dropped.needWarmup);
  expectHit(1, {800001, 800002}, true);  // rebuilt from what is committed now
}

TEST_F(MetaTagFilterCacheTest, InlineRollbackDropsStableTagCacheOfUndoneTagChange) {
  constexpr uint64_t uid = 800001;
  const auto nullKey = tagKey(0, true);
  ASSERT_EQ(0, putChild(uid, 1));
  expectHit(1, {uid}, true);

  const int64_t origVersion = version_;
  ASSERT_EQ(0, vnodeTxnEnsureEntry(&vnode_, kTxnId, version_ + 1));
  ASSERT_EQ(0, putChild(uid, 0, true));
  // as the txn machinery does after the ALTER: mark the entry itself and the txn index
  ASSERT_EQ(0, metaMarkTableTxnStatus(vnode_.pMeta, uid, kTxnId, META_TXN_PRE_ALTER, origVersion));
  ASSERT_EQ(0, metaTxnIdxUpsert(vnode_.pMeta, uid, kTxnId, META_TXN_PRE_ALTER, origVersion));
  ASSERT_EQ(0, vnodeTxnTrackTable(&vnode_, kTxnId, uid));
  const auto pending = lookup(nullKey);
  EXPECT_EQ(0, pending.code);
  EXPECT_FALSE(pending.acquired);
  EXPECT_FALSE(pending.needWarmup);
  EXPECT_TRUE(pending.uids.empty());

  ASSERT_EQ(0, rollbackTxn(&vnode_, &version_));
  ASSERT_FALSE(metaHasPendingTxnEntries(vnode_.pMeta));

  const auto dropped = lookup(1);
  EXPECT_EQ(0, dropped.code);
  EXPECT_FALSE(dropped.acquired);
  expectHit(1, {uid}, true);
  const auto restored = lookup(nullKey);
  EXPECT_EQ(0, restored.code);
  EXPECT_TRUE(restored.acquired);
  EXPECT_TRUE(restored.uids.empty());
}

TEST_F(MetaTagFilterCacheTest, SetTagCanRollBackAfterOldCacheKeyAllocationFails) {
  constexpr uint64_t uid = 800001;
  const auto nullKey = tagKey(0, true);
  ASSERT_EQ(0, putChild(uid, 0, true));
  const auto warmed = lookup(nullKey, true);
  ASSERT_EQ(0, warmed.code);
  ASSERT_TRUE(warmed.acquired);
  ASSERT_EQ((std::vector<uint64_t>{uid}), warmed.uids);

  const int64_t original = version_;
  ASSERT_EQ(0, vnodeTxnEnsureEntry(&vnode_, kTxnId, version_ + 1));
  ASSERT_EQ(0, vnodeTxnTrackAlter(&vnode_, kTxnId, uid, original));
  static Stub* allocStub = nullptr;
  static bool failed = false;
  static void* (*const callocWithFailure)(int64_t, int64_t) = [](int64_t count, int64_t bytes) -> void* {
    allocStub->reset(taosMemCalloc);
    if (count == 1 && bytes == sizeof(col_id_t)) {
      failed = true;
      terrno = TSDB_CODE_OUT_OF_MEMORY;
      return nullptr;
    }
    void* result = taosMemCalloc(count, bytes);
    allocStub->set(taosMemCalloc, callocWithFailure);
    return result;
  };
  allocStub = &stub_;
  failed = false;
  stub_.set(taosMemCalloc, callocWithFailure);
  const int32_t code = putChild(uid, 2);
  stub_.reset(taosMemCalloc);
  allocStub = nullptr;

  ASSERT_TRUE(failed);
  const auto dropped = lookup(nullKey);
  EXPECT_EQ(0, dropped.code);
  EXPECT_FALSE(dropped.acquired);
  EXPECT_TRUE(dropped.needWarmup);
  ASSERT_EQ(0, code);
  ASSERT_EQ(0, metaMarkTableTxnStatus(vnode_.pMeta, uid, kTxnId, META_TXN_PRE_ALTER, original));
  ASSERT_EQ(0, metaTxnIdxUpsert(vnode_.pMeta, uid, kTxnId, META_TXN_PRE_ALTER, original));
  ASSERT_EQ(0, rollbackTxn(&vnode_, &version_));
  const auto rebuilt = lookup(nullKey, true);
  EXPECT_EQ(0, rebuilt.code);
  EXPECT_TRUE(rebuilt.acquired);
  EXPECT_EQ((std::vector<uint64_t>{uid}), rebuilt.uids);
  expectHit(2, {});
}

TEST_F(MetaTagFilterCacheTest, SetTagCanRollBackAfterNewNullCacheKeyAllocationFails) {
  constexpr uint64_t uid = 800001;
  const auto nullKey = tagKey(0, true);
  ASSERT_EQ(0, putChild(uid, 1));
  expectHit(1, {uid}, true);

  const int64_t original = version_;
  ASSERT_EQ(0, vnodeTxnEnsureEntry(&vnode_, kTxnId, version_ + 1));
  ASSERT_EQ(0, vnodeTxnTrackAlter(&vnode_, kTxnId, uid, original));
  static Stub* allocStub = nullptr;
  static bool failed = false;
  static void* (*const callocWithFailure)(int64_t, int64_t) = [](int64_t count, int64_t bytes) -> void* {
    allocStub->reset(taosMemCalloc);
    if (count == 1 && bytes == sizeof(col_id_t)) {
      failed = true;
      terrno = TSDB_CODE_OUT_OF_MEMORY;
      return nullptr;
    }
    void* result = taosMemCalloc(count, bytes);
    allocStub->set(taosMemCalloc, callocWithFailure);
    return result;
  };
  allocStub = &stub_;
  failed = false;
  stub_.set(taosMemCalloc, callocWithFailure);
  const int32_t code = putChild(uid, 0, true);
  stub_.reset(taosMemCalloc);
  allocStub = nullptr;

  EXPECT_TRUE(failed);
  EXPECT_EQ(0, code);
  if (code == 0) {
    ASSERT_EQ(0, metaMarkTableTxnStatus(vnode_.pMeta, uid, kTxnId, META_TXN_PRE_ALTER, original));
    ASSERT_EQ(0, metaTxnIdxUpsert(vnode_.pMeta, uid, kTxnId, META_TXN_PRE_ALTER, original));
  }
  ASSERT_EQ(0, rollbackTxn(&vnode_, &version_));
  expectHit(1, {uid}, true);
  const auto restored = lookup(nullKey);
  EXPECT_EQ(0, restored.code);
  EXPECT_TRUE(restored.acquired);
  EXPECT_TRUE(restored.uids.empty());
}

TEST_F(MetaTagFilterCacheTest, StrictHistoryTagReadSurvivesInlineRollbackAndRejectsDeletedMember) {
  constexpr uint64_t uid = 800001;
  ASSERT_EQ(0, putChild(uid, 1));
  const int64_t original = version_;
  ASSERT_EQ(0, vnodeTxnEnsureEntry(&vnode_, kTxnId, version_ + 1));
  ASSERT_EQ(0, putChild(uid, 2));
  ASSERT_EQ(0, metaMarkTableTxnStatus(vnode_.pMeta, uid, kTxnId, META_TXN_PRE_ALTER, original));
  ASSERT_EQ(0, putChild(uid, 3));
  ASSERT_EQ(0, metaMarkTableTxnStatus(vnode_.pMeta, uid, kTxnId, META_TXN_PRE_ALTER, original));
  ASSERT_EQ(0, metaTxnIdxUpsert(vnode_.pMeta, uid, kTxnId, META_TXN_PRE_ALTER, original));
  ASSERT_EQ(0, vnodeTxnTrackTable(&vnode_, kTxnId, uid));
  ASSERT_EQ(0, rollbackTxn(&vnode_, &version_));
  const int64_t horizon = ++version_;
  ASSERT_EQ(0, putChild(uid, 4));
  {
    SMetaReader reader = {};
    metaReaderDoInit(&reader, vnode_.pMeta, META_READER_LOCK, 0);
    std::unique_ptr<SMetaReader, decltype(&metaReaderClear)> cleanup(&reader, metaReaderClear);
    ASSERT_EQ(0, vnodeTestReadHistoryTagEntry(&reader, horizon, uid));
    EXPECT_EQ(original, reader.me.version);
    expectIntTagValue(reader.me.ctbEntry.pTags, 1);
  }
  ASSERT_EQ(0, dropChild(uid));
  SMetaReader reader = {};
  metaReaderDoInit(&reader, vnode_.pMeta, META_READER_LOCK, 0);
  std::unique_ptr<SMetaReader, decltype(&metaReaderClear)> cleanup(&reader, metaReaderClear);
  EXPECT_EQ(TSDB_CODE_NOT_FOUND, vnodeTestReadHistoryTagEntry(&reader, horizon, uid));
}

TEST_F(MetaTagFilterCacheTest, CommitVacuumKeepsBaselineTagVisibility) {
  constexpr uint64_t uid = 800001;
  ASSERT_EQ(0, putChild(uid, 1));
  const int64_t original = version_;
  ASSERT_EQ(0, vnodeTxnEnsureEntry(&vnode_, kTxnId, version_ + 1));
  ASSERT_EQ(0, putChild(uid, 2));
  const int64_t intermediate = version_;
  ASSERT_EQ(0, metaMarkTableTxnStatus(vnode_.pMeta, uid, kTxnId, META_TXN_PRE_ALTER, original));
  const int64_t horizon = ++version_;
  ASSERT_EQ(0, putChild(uid, 3));
  ASSERT_EQ(0, metaMarkTableTxnStatus(vnode_.pMeta, uid, kTxnId, META_TXN_PRE_ALTER, original));
  ASSERT_EQ(0, metaTxnIdxUpsert(vnode_.pMeta, uid, kTxnId, META_TXN_PRE_ALTER, original));
  ASSERT_EQ(0, vnodeTxnTrackTable(&vnode_, kTxnId, uid));
  for (uint64_t child = uid + 1; child <= uid + 128; ++child) ASSERT_EQ(0, putPendingChild(child, 0));
  vnode_.vacuumRunning = 1;
  ASSERT_EQ(0, commitPendingChildren());
  for (bool vacuumed : {false, true}) {
    if (vacuumed) ASSERT_EQ(129, vnodeTxnVacuumBatch(&vnode_, 256));
    SMetaReader reader = {};
    metaReaderDoInit(&reader, vnode_.pMeta, META_READER_LOCK, 0);
    std::unique_ptr<SMetaReader, decltype(&metaReaderClear)> cleanup(&reader, metaReaderClear);
    ASSERT_EQ(0, metaReaderGetTableEntryByVersionUid(&reader, horizon, uid));
    const int64_t baselineVersion = reader.me.version;
    const int32_t expectedTag = vacuumed ? 1 : 2;
    EXPECT_EQ(vacuumed ? original : intermediate, baselineVersion);
    expectIntTagValue(reader.me.ctbEntry.pTags, expectedTag);
    ASSERT_EQ(0, vnodeTestReadHistoryTagEntry(&reader, horizon, uid));
    EXPECT_EQ(baselineVersion, reader.me.version);
    expectIntTagValue(reader.me.ctbEntry.pTags, expectedTag);
  }
  vnode_.vacuumRunning = 0;
}

TEST_F(MetaTagFilterCacheTest, LazyFinalizeDropsEveryStableTagCacheAtOnce) {
  ASSERT_EQ(0, putChild(800000, 0));
  expectHit(0, {800000}, true);
  for (int32_t value = 1; value <= 129; ++value) {  // above the inline threshold: lazy finalize + vacuum
    ASSERT_EQ(0, putPendingChild(800000 + value, 0));
  }
  vnode_.vacuumRunning = 1;  // keep the vacuum from running: the drop must not wait for it
  ASSERT_EQ(0, commitPendingChildren());
  ASSERT_EQ(TXN_META_COMMITTED, metaGetTxnMetaStatus(vnode_.pMeta, kTxnId));

  const auto dropped = lookup(0);
  EXPECT_EQ(0, dropped.code);
  EXPECT_FALSE(dropped.acquired);  // dropped at finalize, before any vacuum batch

  ASSERT_EQ(129, vnodeTxnVacuumBatch(&vnode_, 256));
  vnode_.vacuumRunning = 0;
  ASSERT_FALSE(metaHasPendingTxnEntries(vnode_.pMeta));
  std::vector<uint64_t> all;
  for (uint64_t uid = 800000; uid <= 800129; ++uid) all.push_back(uid);
  expectHit(0, all, true);
}

TEST_F(MetaTagFilterCacheTest, ClearHelpersToleratePresentAndAbsentEntries) {
  ASSERT_EQ(0, putChild(800001, 1));
  expectHit(1, {800001}, true);
  EXPECT_EQ(0, metaTagFilterCachesClearSuid(vnode_.pMeta, kSuid + 1));  // nothing cached for it: fine
  EXPECT_TRUE(lookup(1).acquired);
  EXPECT_EQ(0, metaTagFilterCachesClearSuid(vnode_.pMeta, kSuid));
  EXPECT_FALSE(lookup(1).acquired);
  EXPECT_EQ(0, metaTagFilterCachesClearSuid(vnode_.pMeta, kSuid));  // twice: fine

  expectHit(1, {800001}, true);
  EXPECT_EQ(0, metaTagFilterCachesClearAll(vnode_.pMeta));
  EXPECT_FALSE(lookup(1).acquired);
  EXPECT_EQ(0, metaTagFilterCachesClearAll(vnode_.pMeta));  // empty caches: fine
}
