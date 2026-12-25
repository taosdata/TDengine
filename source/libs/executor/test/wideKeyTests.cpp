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

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <set>
#include <vector>

#include "../../test/scopedTempDir.h"
#include "executorInt.h"
#include "executil.h"
#include "operator.h"
#include "querytask.h"
#include "tglobal.h"

namespace {

static_assert(sizeof(SHashKey128) == 16, "XXH3 digest must fit the index");

TEST(WideKey, EmptyTagSlotsFollowTablesAcrossSortAndClear) {
  std::unique_ptr<STableListInfo, decltype(&tableListDestroy)> list(
      tableListCreate(), tableListDestroy);
  ASSERT_NE(nullptr, list);
  constexpr int32_t count = 4097;
  list->numEmptyGroups = count;
  list->pEmptyGroupSlot = static_cast<uint32_t*>(
      taosMemoryCalloc(count, sizeof(uint32_t)));
  list->pEmptyGroupBitmap = static_cast<uint8_t*>(
      taosMemoryCalloc((count + 7) / 8, sizeof(uint8_t)));
  ASSERT_NE(nullptr, list->pEmptyGroupSlot);
  ASSERT_NE(nullptr, list->pEmptyGroupBitmap);
  for (int32_t i = 0; i < count; ++i) {
    STableKeyInfo table = {};
    table.uid = i + 1;
    table.groupId = i % 17;
    list->pEmptyGroupSlot[i] = count - i - 1;
    ASSERT_NE(nullptr, taosArrayPush(list->pTableList, &table));
  }
  ASSERT_EQ(0, sortTableGroup(list.get()));
  ASSERT_EQ(17, list->numOfOuputGroups);
  int32_t index = 0;
  for (int32_t group = 0; group < 17; ++group) {
    ASSERT_EQ(index, list->groupOffset[group]);
    for (int32_t i = group; i < count; i += 17) {
      auto* table = tableListGetInfo(list.get(), index);
      ASSERT_NE(nullptr, table);
      ASSERT_EQ(i + 1, table->uid);
      ASSERT_EQ(count - i - 1, list->pEmptyGroupSlot[index]);
      ++index;
    }
  }
  tableListClear(list.get());
  EXPECT_EQ(nullptr, list->pEmptyGroupSlot);
  EXPECT_EQ(nullptr, list->pEmptyGroupBitmap);
  EXPECT_EQ(0u, list->numEmptyGroups);
}

TEST(WideKey, EncodedLengthExcludesOnlyTheGroupPrefix) {
  std::vector<char> bytes(1105776, 'x');
  for (bool group : {false, true}) {
    const size_t prefix = group ? sizeof(uint64_t) : 0;
    for (size_t len : {1, 15, 16, 17, 23, 24, 25, 2048, 1105768}) {
      SCOPED_TRACE(len);
      SCompactHashKey key{};
      auto bucket = group ? taosPrefixedKeyHash : taosCompactKeyHash;
      const size_t total = prefix + len;
      ASSERT_EQ(taosEncodeHashKey(bytes.data(), total, prefix, &key), 0);
      const auto* data = static_cast<const char*>(key.data);
      if (len < 16) {
        EXPECT_EQ(data, bytes.data());
        EXPECT_EQ(key.len, total);
        if (group) {
          auto hash = taosHash128(bytes.data(), total);
          EXPECT_EQ(bucket(data, key.len), static_cast<uint32_t>(hash.lo));
        } else {
          EXPECT_EQ(bucket(data, key.len), MurmurHash3_32(data, total));
        }
      } else {
        auto hash = taosHash128(bytes.data(), total);
        ASSERT_EQ(key.len, prefix + 16);
        EXPECT_EQ(memcmp(data, bytes.data(), prefix), 0);
        EXPECT_EQ(memcmp(data + prefix, &hash, sizeof(hash)), 0);
        EXPECT_EQ(bucket(data, key.len), static_cast<uint32_t>(hash.lo));
      }
    }
  }
  SCompactHashKey key{};
  for (size_t len : {size_t(0), SIZE_MAX}) {
    EXPECT_NE(taosEncodeHashKey(bytes.data(), len, 0, &key), 0);
  }
  EXPECT_NE(taosEncodeHashKey(nullptr, 16, 0, &key), 0);
  EXPECT_NE(taosEncodeHashKey(bytes.data(), 7, sizeof(uint64_t), &key), 0);
  EXPECT_NE(taosEncodeHashKey(bytes.data(), 8, sizeof(uint64_t), &key), 0);
  EXPECT_NE(taosEncodeHashKey(bytes.data(), 32, 9, &key), 0);
  EXPECT_NE(taosEncodeHashKey(bytes.data(), 16, 0, nullptr), 0);
}

TEST(WideKey, NarrowGroupKeysCompareBeyondTheBucketBitsAfterResize) {
  std::unique_ptr<SSHashObj, decltype(&tSimpleHashCleanup)> table(
      tSimpleHashInit(4, taosPrefixedKeyHash), tSimpleHashCleanup);
  ASSERT_NE(table, nullptr);
  // These bodies collide in the low 32 bits of XXH3 with upstream ID 0.
  const char bodies[][7] = {"156977", "180550"};
  constexpr uint32_t bodyLen = sizeof(bodies[0]) - 1;
  constexpr uint32_t keyLen = sizeof(uint64_t) + bodyLen;
  alignas(uint64_t) char buf[keyLen + 1] = {};
  char* key = buf + 1;
  for (uint32_t len = 0; len < sizeof(uint64_t); ++len) {
    EXPECT_EQ(taosPrefixedKeyHash(key, len), taosFastHash(key, len));
  }
  auto hash = taosHash128(key, sizeof(uint64_t));
  EXPECT_EQ(taosPrefixedKeyHash(key, sizeof(uint64_t)),
            static_cast<uint32_t>(hash.lo));
  for (int round = 0; round < 2; ++round) {
    for (uint64_t i = 0; i < 64; ++i) {
      const uint64_t prefix = i / 2;
      memcpy(key, &prefix, sizeof(prefix));
      memcpy(key + sizeof(prefix), bodies[i % 2], bodyLen);
      if (prefix == 0) {
        ASSERT_EQ(taosPrefixedKeyHash(key, keyLen), 0xbdabf4f6u);
      }
      if (round == 0) {
        ASSERT_EQ(tSimpleHashPut(table.get(), key, keyLen, &i, sizeof(i)), 0);
      } else {
        void* value = tSimpleHashGet(table.get(), key, keyLen);
        ASSERT_NE(value, nullptr);
        EXPECT_EQ(memcmp(value, &i, sizeof(i)), 0);
      }
    }
    EXPECT_EQ(tSimpleHashGetSize(table.get()), 64);
  }
}

TEST(WideKey, ExactThresholdCannotAliasAnotherKeysDigest) {
  const unsigned char raw[] = {0, 14, 0, 0x27, 8, 0x48, 0, 0, 0,
                               0, 0, 0, 0, 0, 0, 0, 0};
  auto digest = taosHash128(raw, sizeof(raw));
  EXPECT_EQ(digest.lo, UINT64_C(0x6cf88ec44b000d00));
  EXPECT_EQ(digest.hi, UINT64_C(0xe38485a9c9ae4f36));
  SCompactHashKey a{}, b{};
  ASSERT_EQ(taosEncodeHashKey(&digest, sizeof(digest), 0, &a), 0);
  ASSERT_EQ(taosEncodeHashKey(raw, sizeof(raw), 0, &b), 0);
  ASSERT_EQ(a.len, 16u);
  ASSERT_EQ(b.len, 16u);
  EXPECT_NE(memcmp(a.data, b.data, 16), 0);
}

TEST(WideKey, BothTablesCompareBeyondTheBucketBitsAfterResize) {
  std::unique_ptr<SSHashObj, decltype(&tSimpleHashCleanup)> simple(
      tSimpleHashInit(4, taosCompactKeyHash), tSimpleHashCleanup);
  std::unique_ptr<SHashObj, decltype(&taosHashCleanup)> hash(
      taosHashInit(4, taosCompactKeyHash, true, HASH_NO_LOCK), taosHashCleanup);
  ASSERT_NE(simple, nullptr);
  ASSERT_NE(hash, nullptr);
  for (int round = 0; round < 2; ++round) {
    for (uint64_t i = 1; i <= 64; ++i) {
      SHashKey128 key{42, i};
      char buf[17];
      memcpy(buf + 1, &key, 16);
      ASSERT_EQ(taosCompactKeyHash(buf + 1, 16), 42u);
      ASSERT_EQ(tSimpleHashPut(simple.get(), buf + 1, 16, &i, sizeof(i)), 0);
      ASSERT_EQ(taosHashPut(hash.get(), buf + 1, 16, &i, sizeof(i)), 0);
    }
    EXPECT_EQ(tSimpleHashGetSize(simple.get()), 64);
    EXPECT_EQ(taosHashGetSize(hash.get()), 64);
    for (uint64_t i = 1; i <= 64; ++i) {
      SHashKey128 key{42, i};
      for (void* p : {tSimpleHashGet(simple.get(), &key, 16),
                      taosHashGet(hash.get(), &key, 16)}) {
        ASSERT_NE(p, nullptr);
        EXPECT_EQ(memcmp(p, &i, sizeof(i)), 0);
      }
    }
  }
}

TEST(WideKey, EqualDigestsAreScopedToTheUpstreamGroup) {
  std::unique_ptr<SSHashObj, decltype(&tSimpleHashCleanup)> table(
      tSimpleHashInit(4, taosPrefixedKeyHash), tSimpleHashCleanup);
  ASSERT_NE(table, nullptr);
  char raw[40] = {};
  SCompactHashKey a{}, b{};
  ASSERT_EQ(taosEncodeHashKey(raw, sizeof(raw), sizeof(uint64_t), &a), 0);
  int value = 5;
  ASSERT_EQ(tSimpleHashPut(table.get(), a.data, a.len, &value, sizeof(value)),
            0);
  raw[8] = 1;
  ASSERT_EQ(taosEncodeHashKey(raw, sizeof(raw), sizeof(uint64_t), &b), 0);
  EXPECT_EQ(tSimpleHashGet(table.get(), b.data, b.len), nullptr);
  // Force both halves of the digest to collide for different raw keys.
  memcpy(b.bytes + 8, a.bytes + 8, sizeof(SHashKey128));
  EXPECT_NE(tSimpleHashGet(table.get(), b.data, b.len), nullptr);
  b.bytes[0] = 1;
  EXPECT_EQ(tSimpleHashGet(table.get(), b.data, b.len), nullptr);
}

TEST(WideKey, GroupLookupStoresTheOriginalOutputIdOnlyWhenNeeded) {
  ScopedTestTempDir dir;
  ASSERT_EQ(dir.code, 0);
  struct RestoreTemp {
    SDiskSpace space = tsTempSpace;
    char path[PATH_MAX]{};
    RestoreTemp() { tstrncpy(path, tsTempDir, sizeof(path)); }
    ~RestoreTemp() {
      tsTempSpace = space;
      tstrncpy(tsTempDir, path, PATH_MAX);
    }
  } restore;
  tstrncpy(tsTempDir, dir.path, PATH_MAX);
  tsTempSpace.size.avail = 1024 * 1024;
  SExecTaskInfo task{};
  char name[] = "wide-key";
  task.id.str = name;
  task.execModel = OPTR_EXEC_MODEL_BATCH;
  for (auto mode : {AGG_INDEX_GROUP, AGG_INDEX_MERGED_GROUP, AGG_INDEX_RAW,
                    AGG_INDEX_PARTITION_GROUP}) {
    SAggSupporter sup{};
    struct Cleanup {
      SAggSupporter* sup;
      ~Cleanup() { cleanupAggSup(sup); }
    } cleanup{&sup};
    sup.indexMode = mode;
    SExprSupp expr{};
    auto reset = [&]() {
      return resetAggSup(&expr, &sup, &task, nullptr, nullptr, 128, name,
                         nullptr, nullptr);
    };
    ASSERT_EQ(reset(), 0);
    ASSERT_EQ(sup.indexMode, mode);
    SResultRowInfo rows{};
    initResultRowInfo(&rows);
    char body[64] = "group-key";
    std::multiset<uint64_t> expectedIds;
    for (uint64_t upstream : {0, 17}) {
      for (int len : {15, 16, 17, 64}) {
        SCOPED_TRACE(len);
        bool partitioned = mode == AGG_INDEX_PARTITION_GROUP;
        uint64_t id = partitioned ? upstream : calcGroupId(body, len);
        expectedIds.insert(mode == AGG_INDEX_MERGED_GROUP ? 0 : id);
        auto lookup = [&]() {
          return doSetResultOutBufByKey(sup.pResultBuf, &rows, body, len, true,
                                        upstream, &task, false, &sup, false);
        };
        auto* first = lookup();
        ASSERT_NE(first, nullptr);
        ASSERT_EQ(lookup(), first);
        alignas(uint64_t) char raw[128] = {};
        SET_RES_WINDOW_KEY(raw, body, len, upstream);
        size_t keyLen = sizeof(upstream) + len;
        bool wide = len >= 16 && mode != AGG_INDEX_RAW;
        if (wide) {
          auto digest = taosHash128(raw, keyLen);
          memcpy(raw + sizeof(upstream), &digest, sizeof(digest));
          keyLen = 24;
        } else if (mode == AGG_INDEX_RAW) {
          uint64_t prefix = calcGroupId(raw, keyLen);
          memcpy(raw, &prefix, sizeof(prefix));
        }
        void* entry = tSimpleHashGet(sup.pResultRowHashTable, raw, keyLen);
        ASSERT_NE(entry, nullptr);
        auto* pos = static_cast<SResultRowPosition*>(entry);
        EXPECT_EQ(pos->pageId, first->pageId);
        EXPECT_EQ(pos->offset, static_cast<int32_t>(first->offset));
        size_t storedLen = 0;
        char* key = static_cast<char*>(tSimpleHashGetKey(entry, &storedLen));
        ASSERT_EQ(storedLen, keyLen);
        EXPECT_EQ(memcmp(key, raw, keyLen), 0);
        if (partitioned || (wide && mode == AGG_INDEX_GROUP)) {
          ASSERT_EQ(tSimpleHashGetDataLen(entry), sizeof(SResKeyPos));
          auto addr = reinterpret_cast<std::uintptr_t>(entry);
          ASSERT_EQ(addr % alignof(SResKeyPos), 0u);
          ASSERT_EQ((addr + offsetof(SResKeyPos, groupId)) % alignof(uint64_t),
                    0u);
          EXPECT_EQ(static_cast<SResKeyPos*>(entry)->groupId, id);
        } else {
          EXPECT_EQ(tSimpleHashGetDataLen(entry), sizeof(*pos));
        }
      }
    }
    EXPECT_EQ(tSimpleHashGetSize(sup.pResultRowHashTable), 8);
    SGroupResInfo cursor{};
    std::multiset<uint64_t> actualIds;
    for (size_t i = 0; i < expectedIds.size(); ++i) {
      SSDataBlock block{};
      block.info.capacity = 1;
      doCopyToSDataBlockByHash(&task, &block, &expr, sup.pResultBuf, &cursor,
                               sup.pResultRowHashTable, 1,
                               mode == AGG_INDEX_MERGED_GROUP,
                               sup.resultRowSize);
      ASSERT_EQ(block.info.rows, 1);
      actualIds.insert(block.info.id.groupId);
    }
    EXPECT_EQ(actualIds, expectedIds);
    ASSERT_EQ(reset(), 0);
    EXPECT_EQ(sup.indexMode, mode);
    EXPECT_EQ(tSimpleHashGetSize(sup.pResultRowHashTable), 0);
  }
}

}  // namespace
