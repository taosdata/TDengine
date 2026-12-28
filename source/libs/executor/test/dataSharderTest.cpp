// Copyright (c) 2026 TAOS Data, Inc.
//
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// Regression tests for value-range shard routing: signed integer range keys must compare in
// signed order for every previous-shard hint, and unsigned/double keys keep unsigned order.

#include <gtest/gtest.h>

#include <cstdint>
#include <cstring>

#include "taos.h"

extern "C" int32_t dsTestRangeFindShard(const int64_t* pBounds, int32_t count, uint64_t key,
                                        int32_t hint, int8_t keyType);

namespace {

uint64_t doubleOrderKey(double value) {
  uint64_t bits = 0;
  memcpy(&bits, &value, sizeof(bits));
  return (bits & 0x8000000000000000ULL) ? ~bits : (bits | 0x8000000000000000ULL);
}

}  // namespace

TEST(DataSharderRangeOrder, signedIntegerBoundsAreOrderedForEveryHint) {
  // Raw signed bounds -2, 1, 3 define shards (-inf,-2), [-2,1), [1,3), [3,+inf).
  const int64_t bounds[] = {-2, 1, 3};
  const struct {
    int64_t key;
    int32_t shard;
  } cases[] = {
      {-100, 0}, {-4, 0}, {-3, 0}, {-2, 1}, {-1, 1}, {0, 1},
      {1, 2}, {2, 2}, {3, 3}, {4, 3}, {100, 3},
  };
  for (int8_t type : {TSDB_DATA_TYPE_INT, TSDB_DATA_TYPE_BIGINT, TSDB_DATA_TYPE_TIMESTAMP}) {
    for (const auto& item : cases) {
      for (int32_t hint = -1; hint <= 3; ++hint) {
        EXPECT_EQ(item.shard, dsTestRangeFindShard(bounds, 3, (uint64_t)item.key, hint, type))
            << "type=" << (int)type << " key=" << item.key << " hint=" << hint;
      }
    }
  }
}

TEST(DataSharderRangeOrder, unsignedIntegerBoundsUseUnsignedOrder) {
  const int64_t bounds[] = {1, 3, 10};
  const struct {
    uint64_t key;
    int32_t shard;
  } cases[] = {
      {0, 0}, {1, 1}, {2, 1}, {3, 2}, {9, 2}, {10, 3}, {100, 3},
  };
  for (int8_t type : {TSDB_DATA_TYPE_UTINYINT, TSDB_DATA_TYPE_USMALLINT,
                      TSDB_DATA_TYPE_UINT, TSDB_DATA_TYPE_UBIGINT}) {
    for (const auto& item : cases) {
      for (int32_t hint = -1; hint <= 3; ++hint) {
        EXPECT_EQ(item.shard, dsTestRangeFindShard(bounds, 3, item.key, hint, type))
            << "type=" << (int)type << " key=" << item.key << " hint=" << hint;
      }
    }
  }
}

TEST(DataSharderRangeOrder, doubleEncodedBoundsStayUnsignedOrdered) {
  const int64_t bounds[] = {(int64_t)doubleOrderKey(-2.0), (int64_t)doubleOrderKey(1.5),
                            (int64_t)doubleOrderKey(4.0)};
  const struct {
    double key;
    int32_t shard;
  } cases[] = {
      {-10.0, 0}, {-2.0, 1}, {-1.9, 1}, {0.0, 1}, {1.5, 2},
      {3.9, 2}, {4.0, 3}, {100.0, 3},
  };
  for (const auto& item : cases) {
    uint64_t key = doubleOrderKey(item.key);
    for (int32_t hint = -1; hint <= 3; ++hint) {
      EXPECT_EQ(item.shard, dsTestRangeFindShard(bounds, 3, key, hint, TSDB_DATA_TYPE_DOUBLE))
          << "key=" << item.key << " hint=" << hint;
    }
  }
}

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
