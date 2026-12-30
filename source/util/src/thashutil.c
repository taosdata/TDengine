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

#define _DEFAULT_SOURCE
#include "taoserror.h"
#include "tcompare.h"
#include "tutil.h"
#include "thash.h"
#include "types.h"
// Keep XXH3 private to avoid resolving shared symbols from fast-lzma2.
#define XXH_NO_STDLIB
#define XXH_INLINE_ALL
#include "xxhash.h"

SHashKey128 taosHash128(const void *data, size_t len) {
  XXH128_hash_t hash = XXH3_128bits(data, len);
  return (SHashKey128){hash.low64, hash.high64};
}

int32_t taosEncodeHashKey(const void *raw, size_t len, size_t prefixLen,
                          SCompactHashKey *key) {
  if (!raw || !key || len <= prefixLen || len > INT32_MAX ||
      (prefixLen != 0 && prefixLen != sizeof(uint64_t))) {
    return TSDB_CODE_INVALID_PARA;
  }

  // Encode the boundary itself so a raw key can never alias a digest.
  if (len - prefixLen < TAOS_COMPACT_KEY_BYTES) {
    key->data = raw;
    key->len = len;
  } else {
    SHashKey128 hash = taosHash128(raw, len);
    if (prefixLen) memcpy(key->bytes, raw, prefixLen);
    memcpy(key->bytes + prefixLen, &hash, sizeof(hash));
    key->data = key->bytes;
    key->len = prefixLen + sizeof(hash);
  }
  return TSDB_CODE_SUCCESS;
}

static uint32_t compactDigestBucket(const char *data) {
  uint64_t lo = 0;
  memcpy(&lo, data, sizeof(lo));
  return (uint32_t)lo;
}

uint32_t taosCompactKeyHash(const char *data, uint32_t len) {
  if (len == TAOS_COMPACT_KEY_BYTES) return compactDigestBucket(data);
  return MurmurHash3_32(data, len);
}

uint32_t taosPrefixedKeyHash(const char *data, uint32_t len) {
  if (len < sizeof(uint64_t)) return taosFastHash(data, len);
  if (len == sizeof(uint64_t) + TAOS_COMPACT_KEY_BYTES) {
    return compactDigestBucket(data + sizeof(uint64_t));
  }
  return (uint32_t)taosHash128(data, len).lo;
}

#ifndef __has_attribute
#define __has_attribute(x) 0
#endif

#if defined(WINDOWS)
#define TAOS_NO_SANITIZE_ADDR_UB
#elif defined(__clang__) && __has_attribute(no_sanitize)
#define TAOS_NO_SANITIZE_ADDR_UB __attribute__((no_sanitize("address", "undefined")))
#elif defined(__GNUC__) && !defined(__clang__)
#if (__GNUC__ > 4) || ((__GNUC__ == 4) && (__GNUC_MINOR__ >= 9))
#define TAOS_NO_SANITIZE_ADDR_UB __attribute__((no_sanitize_address, no_sanitize_undefined))
#elif (__GNUC__ == 4) && (__GNUC_MINOR__ >= 8)
#define TAOS_NO_SANITIZE_ADDR_UB __attribute__((no_sanitize_address))
#else
#define TAOS_NO_SANITIZE_ADDR_UB
#endif
#else
#define TAOS_NO_SANITIZE_ADDR_UB
#endif

#define ROTL32(x, r) ((x) << (r) | (x) >> (32u - (r)))

#define DLT  (FLT_COMPAR_TOL_FACTOR * FLT_EPSILON)
#define BASE 1000

#define FMIX32(h)      \
  do {                 \
    (h) ^= (h) >> 16;  \
    (h) *= 0x85ebca6b; \
    (h) ^= (h) >> 13;  \
    (h) *= 0xc2b2ae35; \
    (h) ^= (h) >> 16;  \
  } while (0)

uint32_t taosFastHash(const char *key, uint32_t len) {
  uint32_t result = 0x55555555;
  for (uint32_t i = 0; i < len; i++) {
    result ^= (uint8_t)key[i];
    result = ROTL32(result, 5);
  }
  return result;
}

uint32_t taosDJB2Hash(const char *key, uint32_t len) {
  uint32_t hash = 5381;
  for (uint32_t i = 0; i < len; i++) {
    hash = ((hash << 5) + hash) + (uint8_t)key[i]; /* hash * 33 + c */
  }
  return hash;
}

uint32_t MurmurHash3_32(const char *key, uint32_t len) {
  const uint8_t *data = (const uint8_t *)key;
  const int32_t  nblocks = len >> 2u;

  uint32_t h1 = 0x12345678;

  const uint32_t c1 = 0xcc9e2d51;
  const uint32_t c2 = 0x1b873593;

  for (int32_t i = 0; i < nblocks; ++i) {
    uint32_t k1;
    memcpy(&k1, data + (size_t)i * sizeof(k1), sizeof(k1));

    k1 *= c1;
    k1 = ROTL32(k1, 15u);
    k1 *= c2;

    h1 ^= k1;
    h1 = ROTL32(h1, 13u);
    h1 = h1 * 5 + 0xe6546b64;
  }

  const uint8_t *tail = (data + nblocks * 4);

  uint32_t k1 = 0;

  switch (len & 3u) {
    case 3:
      k1 ^= tail[2] << 16;
    case 2:
      k1 ^= tail[1] << 8;
    case 1:
      k1 ^= tail[0];
      k1 *= c1;
      k1 = ROTL32(k1, 15u);
      k1 *= c2;
      h1 ^= k1;
  };

  h1 ^= len;

  FMIX32(h1);

  return h1;
}

uint64_t MurmurHash3_64(const char *key, uint32_t len) {
  const uint64_t m = 0x87c37b91114253d5;
  const int      r = 47;
  uint32_t       seed = 0x12345678;
  uint64_t       h = seed ^ (len * m);
  const uint8_t *data = (const uint8_t *)key;
  const uint8_t *end = data + (len - (len & 7));

  while (data != end) {
#ifndef NO_UNALIGNED_ACCESS
    uint64_t k = *((uint64_t *)data);
#else
    uint64_t k = 0;
    memcpy(&k, data, sizeof(uint64_t));
#endif
    k *= m;
    k ^= k >> r;
    k *= m;
    h ^= k;
    h *= m;
    data += 8;
  }

  switch (len & 7) {
    case 7:
      h ^= (uint64_t)data[6] << 48; /* fall-thru */
    case 6:
      h ^= (uint64_t)data[5] << 40; /* fall-thru */
    case 5:
      h ^= (uint64_t)data[4] << 32; /* fall-thru */
    case 4:
      h ^= (uint64_t)data[3] << 24; /* fall-thru */
    case 3:
      h ^= (uint64_t)data[2] << 16; /* fall-thru */
    case 2:
      h ^= (uint64_t)data[1] << 8; /* fall-thru */
    case 1:
      h ^= (uint64_t)data[0];
      h *= m; /* fall-thru */
  };

  h ^= h >> r;
  h *= m;
  h ^= h >> r;
  return h;
}

uint32_t taosIntHash_32(const char *key, uint32_t UNUSED_PARAM(len)) { return *(uint32_t *)key; }
uint32_t taosIntHash_16(const char *key, uint32_t UNUSED_PARAM(len)) { return *(uint16_t *)key; }
uint32_t taosIntHash_8(const char *key, uint32_t UNUSED_PARAM(len)) { return *(uint8_t *)key; }


TAOS_NO_SANITIZE_ADDR_UB
uint32_t taosFloatHash(const char *key, uint32_t UNUSED_PARAM(len)) {
  float f = GET_FLOAT_VAL(key);
  if (isnan(f)) {
    return 0x7fc00000;
  }

  if (FLT_EQUAL(f, 0.0)) {
    return 0;
  }
  if (fabs(f) < FLT_MAX / BASE - DLT) {
    uint32_t t = (uint32_t)(round(BASE * (f + DLT)));
    return t;
  } else {
    return 0x7fc00000;
  }
}
uint32_t taosDoubleHash(const char *key, uint32_t UNUSED_PARAM(len)) {
  double f = GET_DOUBLE_VAL(key);
  if (isnan(f)) {
    return 0x7fc00000;
  }

  if (DBL_EQUAL(f, 0.0)) {
    return 0;
  }
  if (fabs(f) < DBL_MAX / BASE - DLT) {
    uint64_t bits;
    memcpy(&bits, &f, sizeof(double));
    return (uint32_t)(bits ^ (bits >> 32));
  } else {
    return 0x7fc00000;
  }
}
uint32_t taosIntHash_64(const char *key, uint32_t UNUSED_PARAM(len)) {
  uint64_t val = taosGetUInt64Aligned((uint64_t *)key);

  uint64_t hash = val >> 16U;
  hash += (val & 0xFFFFU);

  return (uint32_t)hash;
}

_hash_fn_t taosGetDefaultHashFunction(int32_t type) {
  _hash_fn_t fn = NULL;
  switch (type) {
    case TSDB_DATA_TYPE_TIMESTAMP:
    case TSDB_DATA_TYPE_UBIGINT:
    case TSDB_DATA_TYPE_BIGINT:
      fn = taosIntHash_64;
      break;
    case TSDB_DATA_TYPE_BINARY:
    case TSDB_DATA_TYPE_VARBINARY:
    case TSDB_DATA_TYPE_NCHAR:
    case TSDB_DATA_TYPE_GEOMETRY:
    case TSDB_DATA_TYPE_BLOB:
      fn = MurmurHash3_32;
      break;
    case TSDB_DATA_TYPE_UINT:
    case TSDB_DATA_TYPE_INT:
      fn = taosIntHash_32;
      break;
    case TSDB_DATA_TYPE_SMALLINT:
    case TSDB_DATA_TYPE_USMALLINT:
      fn = taosIntHash_16;
      break;
    case TSDB_DATA_TYPE_BOOL:
    case TSDB_DATA_TYPE_UTINYINT:
    case TSDB_DATA_TYPE_TINYINT:
      fn = taosIntHash_8;
      break;
    case TSDB_DATA_TYPE_FLOAT:
      fn = taosFloatHash;
      break;
    case TSDB_DATA_TYPE_DOUBLE:
      fn = taosDoubleHash;
      break;
    default:
      fn = taosIntHash_32;
      break;
  }

  return fn;
}

int32_t taosFloatEqual(const void *a, const void *b, size_t UNUSED_PARAM(sz)) {
  // getComparFunc(TSDB_DATA_TYPE_FLOAT, -1) will always get function compareFloatVal, which will never be NULL.
  return getComparFunc(TSDB_DATA_TYPE_FLOAT, -1)(a, b);
}

int32_t taosDoubleEqual(const void *a, const void *b, size_t UNUSED_PARAM(sz)) {
  // getComparFunc(TSDB_DATA_TYPE_DOUBLE, -1) will always get function compareDoubleVal, which will never be NULL.
  return getComparFunc(TSDB_DATA_TYPE_DOUBLE, -1)(a, b);
}

int32_t taosDecimalEqual(const void* a, const void* b, size_t UNUSED_PARAM(sz)) {
  return 0;
}

_equal_fn_t taosGetDefaultEqualFunction(int32_t type) {
  _equal_fn_t fn = NULL;
  switch (type) {
    case TSDB_DATA_TYPE_FLOAT:
      fn = taosFloatEqual;
      break;
    case TSDB_DATA_TYPE_DOUBLE:
      fn = taosDoubleEqual;
      break;
    case TSDB_DATA_TYPE_DECIMAL64:
    case TSDB_DATA_TYPE_DECIMAL:
      fn = memcmp;
      break;
    default:
      fn = memcmp;
      break;
  }
  return fn;
}
