// Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>
//
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This program is free software: you can use, redistribute, and/or modify
// it under the terms of the GNU Affero General Public License, version 3
// or later ("AGPL"), as published by the Free Software Foundation.
//
// This program is distributed in the hope that it will be useful, but WITHOUT
// ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
// FITNESS FOR A PARTICULAR PURPOSE.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program. If not, see <http://www.gnu.org/licenses/>.

#include <gtest/gtest.h>

#include <cstdlib>
#include <vector>

#include "taoserror.h"
#include "tsimplehash.h"

namespace {

constexpr size_t kMiB = 1U << 20;
bool forbidHash;
int freedValues;

uint32_t sameBucket(const char *, uint32_t) {
  if (forbidHash) {
    ADD_FAILURE() << "Unexpected hash callback for unrepresentable node size";
    std::abort();
  }
  return 0;
}

void checkFreedValue(void *data) {
  EXPECT_EQ(*static_cast<char *>(data), 'v');
  ++freedValues;
}

class SimpleHashTest : public ::testing::Test {
 protected:
  void SetUp() override {
    forbidHash = false;
    freedValues = 0;
    table = tSimpleHashInit(4, sameBucket);
    ASSERT_NE(table, nullptr);
  }

  void TearDown() override { tSimpleHashCleanup(table); }

  SSHashObj *table = nullptr;
};

TEST_F(SimpleHashTest, RoundTripAcrossKeyLengthBoundary) {
  const size_t lengths[] = {kMiB - 1, kMiB, kMiB + 1, 1105776};
  for (size_t len : lengths) {
    SCOPED_TRACE(len);
    std::vector<char> key(len, 'k');
    uintptr_t value = 1;
    ASSERT_EQ(tSimpleHashPut(table, key.data(), len, &value, sizeof(value)), 0);
    void *data = tSimpleHashGet(table, key.data(), len);
    ASSERT_NE(data, nullptr);
    EXPECT_EQ(reinterpret_cast<uintptr_t>(data) % alignof(uintptr_t), 0U);
    EXPECT_EQ(*static_cast<uintptr_t *>(data), value);

    ++value;
    ASSERT_EQ(tSimpleHashPut(table, key.data(), len, &value, sizeof(value)), 0);
    EXPECT_EQ(tSimpleHashGetSize(table), 1);
    EXPECT_EQ(*static_cast<uintptr_t *>(data), value);

    int32_t iter = 0;
    ASSERT_EQ(tSimpleHashIterate(table, nullptr, &iter), data);
    size_t storedLen = 0;
    void *stored = tSimpleHashGetKey(data, &storedLen);
    ASSERT_EQ(storedLen, len);
    EXPECT_EQ(memcmp(stored, key.data(), len), 0);
    ASSERT_EQ(tSimpleHashRemove(table, key.data(), len), 0);
    EXPECT_EQ(tSimpleHashGetSize(table), 0);
  }
}

TEST_F(SimpleHashTest, InternedKeysSurviveCollisionsAndResize) {
  std::vector<char> key(kMiB + 1, 'a');
  const void *first = nullptr;
  const void *second = nullptr;
  const void *stored = nullptr;
  bool inserted = false;

  ASSERT_EQ(tSimpleHashGetOrPutKey(table, key.data(), key.size(), &first,
                                  &inserted), 0);
  ASSERT_TRUE(inserted);
  EXPECT_EQ(reinterpret_cast<uintptr_t>(first) % alignof(void *), 0U);
  key.back() = 'b';
  ASSERT_EQ(tSimpleHashGetOrPutKey(table, key.data(), key.size(), &second,
                                  &inserted), 0);
  ASSERT_TRUE(inserted);
  ASSERT_NE(first, second);
  for (char c = 'a'; c <= 'c'; ++c) {
    ASSERT_EQ(tSimpleHashGetOrPutKey(table, &c, 1, &stored, &inserted), 0);
    ASSERT_TRUE(inserted);
  }

  ASSERT_EQ(tSimpleHashGetOrPutKey(table, key.data(), key.size(), &stored,
                                  &inserted), 0);
  EXPECT_FALSE(inserted);
  EXPECT_EQ(stored, second);
  ASSERT_EQ(tSimpleHashRemove(table, key.data(), key.size()), 0);
  key.back() = 'a';
  EXPECT_EQ(tSimpleHashGet(table, key.data(), key.size()), first);
  EXPECT_EQ(tSimpleHashGetSize(table), 4);
}

TEST_F(SimpleHashTest, UpdatesPreserveTheStoredValueCapacity) {
  std::vector<char> key(kMiB, 'k');
  const char value[] = "abcd";
  ASSERT_EQ(tSimpleHashPut(table, key.data(), key.size(), value, 4), 0);
  void *data = tSimpleHashGet(table, key.data(), key.size());
  ASSERT_NE(data, nullptr);
  size_t keyLen = 0;
  void *stored = tSimpleHashGetKey(data, &keyLen);

  EXPECT_EQ(tSimpleHashPut(table, key.data(), key.size(), value, 5),
            TSDB_CODE_INVALID_PARA);
  ASSERT_EQ(tSimpleHashGet(table, key.data(), key.size()), data);
  EXPECT_EQ(memcmp(data, "abcd", 4), 0);
  ASSERT_EQ(tSimpleHashPut(table, key.data(), key.size(), "xy", 2), 0);
  EXPECT_EQ(memcmp(data, "xycd", 4), 0);
  ASSERT_EQ(tSimpleHashPut(table, key.data(), key.size(), "wxyz", 4), 0);
  EXPECT_EQ(memcmp(data, "wxyz", 4), 0);
  EXPECT_EQ(tSimpleHashGetSize(table), 1);
  EXPECT_EQ(tSimpleHashGetKey(data, &keyLen), stored);
  ASSERT_EQ(keyLen, key.size());
  EXPECT_EQ(memcmp(stored, key.data(), keyLen), 0);
}

TEST_F(SimpleHashTest, ValueOffsetsAndPrefixAccounting) {
  const size_t emptySize = tSimpleHashGetMemSize(table);
  const size_t sizes[][2] = {
      {3, 3}, {kMiB - 1, 4095}, {1, 4096}, {kMiB, 3}};
  for (const auto &sizesForNode : sizes) {
    std::vector<char> key(sizesForNode[0], 'k');
    std::vector<char> value(sizesForNode[1], 'v');
    tSimpleHashSetFreeFp(table, checkFreedValue);
    ASSERT_EQ(tSimpleHashPut(table, key.data(), key.size(), value.data(),
                            value.size()), 0);
    void *data = tSimpleHashGet(table, key.data(), key.size());
    ASSERT_NE(data, nullptr);
    EXPECT_EQ(memcmp(data, value.data(), value.size()), 0);
    size_t len = 0;
    void *stored = tSimpleHashGetKey(data, &len);
    EXPECT_EQ(len, key.size());
    EXPECT_EQ(stored, static_cast<char *>(data) + value.size());
    size_t prefix = key.size() == 3 ? 0 : sizeof(SHNodeLengths);
    EXPECT_EQ(tSimpleHashGetMemSize(table), emptySize + sizeof(SHNode) +
                                                prefix);
    tSimpleHashClear(table);
    EXPECT_EQ(tSimpleHashGetMemSize(table), emptySize);
  }
  EXPECT_EQ(freedValues, 4);
}

TEST_F(SimpleHashTest, IterationRemovesOnlyTheMatchingLength) {
  std::vector<char> key(kMiB, 'k');
  char value = 'v';
  tSimpleHashSetFreeFp(table, checkFreedValue);
  ASSERT_EQ(tSimpleHashPut(table, key.data(), 1, &value, 1), 0);
  ASSERT_EQ(tSimpleHashPut(table, key.data(), key.size(), &value, 1), 0);

  int32_t iter = 0;
  void *current = tSimpleHashIterate(table, nullptr, &iter);
  ASSERT_EQ(tSimpleHashIterateRemove(table, key.data(), 1, &current, &iter), 0);
  ASSERT_EQ(tSimpleHashGet(table, key.data(), 1), nullptr);
  ASSERT_NE(tSimpleHashGet(table, key.data(), key.size()), nullptr);
  EXPECT_EQ(freedValues, 1);
  tSimpleHashCleanup(table);
  table = nullptr;
  EXPECT_EQ(freedValues, 2);
}

TEST_F(SimpleHashTest, RejectsUnrepresentableSizesBeforeHashing) {
  const char key = 'k';
  ASSERT_EQ(tSimpleHashPut(table, &key, 1, nullptr, 0), 0);
  const size_t total = tSimpleHashGetMemSize(table);
  const size_t maxKey = INT32_MAX - sizeof(SHNode) - sizeof(SHNodeLengths);

  forbidHash = true;
  for (size_t len : {maxKey + 1, size_t(INT32_MAX), SIZE_MAX}) {
    EXPECT_EQ(tSimpleHashPut(table, &key, len, nullptr, 0),
              TSDB_CODE_INVALID_PARA);
    EXPECT_EQ(tSimpleHashGet(table, &key, len), nullptr);
    EXPECT_EQ(tSimpleHashRemove(table, &key, len), TSDB_CODE_INVALID_PARA);
    void *current = nullptr;
    int32_t iter = 0;
    EXPECT_EQ(tSimpleHashIterateRemove(table, &key, len, &current, &iter),
              TSDB_CODE_FAILED);
  }
  EXPECT_EQ(tSimpleHashPut(table, &key, 1, nullptr, SIZE_MAX),
            TSDB_CODE_INVALID_PARA);
  EXPECT_EQ(tSimpleHashPut(table, &key, maxKey, nullptr, 1),
            TSDB_CODE_INVALID_PARA);
  EXPECT_EQ(tSimpleHashGetSize(table), 1);
  EXPECT_EQ(tSimpleHashGetMemSize(table), total);
  forbidHash = false;
  EXPECT_NE(tSimpleHashGet(table, &key, 1), nullptr);
}

}  // namespace
