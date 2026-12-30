/*
 * Copyright (c) 2023 TAOS Data, Inc. <jhtao@taosdata.com>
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

#define ALLOW_FORBID_FUNC
#include <gtest/gtest.h>
#include <stdlib.h>
#include <tcompression.h>
#include <chrono>
#include <random>
#include "ttypes.h"
#include "tdataformat.h"

TEST(utilTest, DISABLED_decompress_ts_test) {
  {
    tsSIMDEnable = 1;
    tsAVX2Supported = 1;
  }

  int64_t tsList[10] = {1700000000, 1700000100, 1700000200, 1700000300, 1700000400,
                        1700000500, 1700000600, 1700000700, 1700000800, 1700000900};

  char*   pOutput[10 * sizeof(int64_t)] = {0};
  int32_t len = tsCompressTimestamp(tsList, sizeof(tsList), sizeof(tsList) / sizeof(tsList[0]), pOutput, 10,
                                    ONE_STAGE_COMP, NULL, 0);

  char* decompOutput[10 * 8] = {0};

  tsDecompressTimestamp(pOutput, len, 10, decompOutput, sizeof(int64_t) * 10, ONE_STAGE_COMP, NULL, 0);

  for (int32_t i = 0; i < 10; ++i) {
    std::cout << ((int64_t*)decompOutput)[i] << std::endl;
  }

#ifdef __AVX512VL__
  memset(decompOutput, 0, 10 * 8);
  tsDecompressTimestampAvx512(reinterpret_cast<const char* const>(pOutput), len, 10,
                              reinterpret_cast<char* const>(decompOutput), false);

  for (int32_t i = 0; i < 10; ++i) {
    std::cout << ((int64_t*)decompOutput)[i] << std::endl;
  }
#endif

  ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
  tsList[0] = 1286;
  tsList[1] = 1124;
  tsList[2] = 2681;
  tsList[3] = 2823;

  len = tsCompressTimestamp(tsList, sizeof(tsList), sizeof(tsList) / sizeof(tsList[0]), pOutput, 4, ONE_STAGE_COMP,
                            NULL, 0);

  decompOutput[4 * 8] = {0};
  tsDecompressTimestamp(pOutput, len, 4, decompOutput, sizeof(int64_t) * 4, ONE_STAGE_COMP, NULL, 0);

  for (int32_t i = 0; i < 4; ++i) {
    std::cout << ((int64_t*)decompOutput)[i] << std::endl;
  }

  ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
  int64_t tsList1[7] = {1700000000, 1700000000, 1700000000, 1700000000, 1700000000, 1700000000, 1700000900};
  int32_t len1 = tsCompressTimestamp(tsList1, sizeof(tsList1), sizeof(tsList1) / sizeof(tsList1[0]), pOutput, 7,
                                     ONE_STAGE_COMP, NULL, 0);

#ifdef __AVX512VL__
  memset(decompOutput, 0, 10 * 8);
  tsDecompressTimestampAvx512(reinterpret_cast<const char* const>(pOutput), len1, 7,
                              reinterpret_cast<char* const>(decompOutput), false);

  for (int32_t i = 0; i < 7; ++i) {
    std::cout << ((int64_t*)decompOutput)[i] << std::endl;
  }
#endif

  ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
  int64_t tsList2[1] = {1700000000};
  int32_t len2 = tsCompressTimestamp(tsList2, sizeof(tsList2), sizeof(tsList2) / sizeof(tsList2[0]), pOutput, 1,
                                     ONE_STAGE_COMP, NULL, 0);

#ifdef __AVX512VL__
  memset(decompOutput, 0, 10 * 8);
  tsDecompressTimestampAvx512(reinterpret_cast<const char* const>(pOutput), len2, 1,
                              reinterpret_cast<char* const>(decompOutput), false);

  for (int32_t i = 0; i < 1; ++i) {
    std::cout << ((int64_t*)decompOutput)[i] << std::endl;
  }
#endif
}

TEST(utilTest, DISABLED_decompress_perf_test) {
  int32_t num = 10000;

  int64_t* pList = static_cast<int64_t*>(taosMemoryCalloc(num, sizeof(int64_t)));
  int64_t  iniVal = 1700000000;

  uint32_t v = 100;

  for (int32_t i = 0; i < num; ++i) {
    iniVal += taosRandR(&v) % 10;
    pList[i] = iniVal;
  }

  char*   px = static_cast<char*>(taosMemoryMalloc(num * sizeof(int64_t)));
  int32_t len = tsCompressTimestamp(pList, num * sizeof(int64_t), num, px, num, ONE_STAGE_COMP, NULL, 0);

  char* pOutput = static_cast<char*>(taosMemoryMalloc(num * sizeof(int64_t)));

  int64_t st = taosGetTimestampUs();
  for (int32_t k = 0; k < 10000; ++k) {
    tsDecompressTimestamp(px, len, num, pOutput, sizeof(int64_t) * num, ONE_STAGE_COMP, NULL, 0);
  }

  int64_t el1 = taosGetTimestampUs() - st;
  std::cout << "soft decompress elapsed time:" << el1 << " us" << std::endl;

  memset(pOutput, 0, num * sizeof(int64_t));
  st = taosGetTimestampUs();
#ifdef __AVX512VL__
  for (int32_t k = 0; k < 10000; ++k) {
    tsDecompressTimestampAvx512(px, len, num, pOutput, false);
  }
#endif

  int64_t el2 = taosGetTimestampUs() - st;
  std::cout << "SIMD decompress elapsed time:" << el2 << " us" << std::endl;

  taosMemoryFree(pList);
  taosMemoryFree(pOutput);
  taosMemoryFree(px);
}

void setColEncode(uint32_t* compress, uint8_t l1) {
  *compress &= 0x00FFFFFF;
  *compress |= (l1 << 24);
  return;
}
void setColCompress(uint32_t* compress, uint16_t l2) {
  *compress &= 0xFF0000FF;
  *compress |= (l2 << 8);
  return;
}
void setColLevel(uint32_t* compress, uint8_t level) {
  *compress &= 0xFFFFFF00;
  *compress |= level;
  return;
}

void compressImplTest(void* pVal, int8_t type, int32_t sz, uint32_t cmprAlg) {
  {
    int64_t* pList = (int64_t*)pVal;
    int32_t  num = sz;

    int64_t bytes = 0;  // tDataTypeDescriptor[TSDB_DATA_TYPE_TIMESTAMP].
    char*   px = static_cast<char*>(taosMemoryMalloc(num * sizeof(int64_t)));
    char*   pBuf = static_cast<char*>(taosMemoryMalloc(num * sizeof(int64_t) + 64));

    int32_t len = tsCompressTimestamp2(pList, num * sizeof(int64_t), num, px, num * sizeof(int64_t) + 64, cmprAlg, pBuf,
                                       num * sizeof(int64_t) + 64);
    printf("compresess size: %d, actual size: %d\n", len, (int32_t)(num * sizeof(int64_t)));
    char* pOutput = static_cast<char*>(taosMemoryCalloc(1, num * sizeof(int64_t) + 64));
    memset(pBuf, 0, num * sizeof(int64_t) + 64);

    int32_t size = tsDecompressTimestamp2(px, len, num, pOutput, sizeof(int64_t) * num + 64, cmprAlg, pBuf,
                                          num * sizeof(int64_t) + 64);
    for (int i = 0; i < num; i++) {
      int64_t val = *(int64_t*)(pOutput + i * sizeof(int64_t));
      ASSERT_EQ(val, pList[i]);
    }
    taosMemoryFree(px);
    taosMemoryFree(pBuf);
    taosMemoryFree(pOutput);
  }
}

const char* alg[] = {"disabled", "lz4", "zlib", "zstd", "tsz", "xz"};
const char* end[] = {"disabled", "simppe8b", "delta", "test", "test"};
void        compressImplTestByAlg(void* pVal, int8_t type, int32_t num, uint32_t cmprAlg) {
  {
    tDataTypeCompress compres = tDataCompress[type];
    int32_t           bytes = compres.bytes * num;

    int32_t externalSize = bytes + 64;
    char*   px = static_cast<char*>(taosMemoryMalloc(externalSize));
    char*   pBuf = static_cast<char*>(taosMemoryMalloc(externalSize));

    DEFINE_VAR(cmprAlg)
    int32_t len = compres.compFunc(pVal, bytes, num, px, externalSize, cmprAlg, pBuf, externalSize);
    printf("encode:%s, compress alg:%s, type:%s, compresess size: %d, actual size: %d, ratio: %f\n", end[l1], alg[l2],
                  compres.name, len, bytes, (float)len / bytes);
    char* pOutput = static_cast<char*>(taosMemoryCalloc(1, externalSize));
    memset(pBuf, 0, externalSize);
    int32_t size = compres.decompFunc(px, len, num, pOutput, externalSize, cmprAlg, pBuf, externalSize);

    ASSERT_EQ(size, bytes);
    taosMemoryFree(px);
    taosMemoryFree(pBuf);
    taosMemoryFree(pOutput);
    // taosMemoryFree(pVal);
  }
}
int32_t fillDataByData(char* pBuf, void* pData, int32_t nBytes) {
  memcpy(pBuf, pData, nBytes);
  return 0;
}
void* genCompressData(int32_t type, int32_t num, bool order) {
  tDataTypeDescriptor desc = tDataTypes[type];

  int32_t cnt = num * (desc.bytes);

  char*    pBuf = (char*)taosMemoryCalloc(1, cnt);
  char*    p = pBuf;
  uint32_t v = taosGetTimestampMs();
  int64_t  iniVal = 0;
  for (int32_t i = 0; i < num; i++) {
    int64_t d = taosRandR(&v);
    if (type == TSDB_DATA_TYPE_BOOL) {
      int8_t val = d % 2;
      fillDataByData(p, &val, desc.bytes);
    } else if (type == TSDB_DATA_TYPE_TINYINT) {
      int8_t val = d % INT8_MAX;
      fillDataByData(p, &val, desc.bytes);
    } else if (type == TSDB_DATA_TYPE_SMALLINT) {
      int16_t val = d % INT8_MAX;
      fillDataByData(p, &val, desc.bytes);
    } else if (type == TSDB_DATA_TYPE_INT) {
      int32_t val = d % INT8_MAX;
      fillDataByData(p, &val, desc.bytes);
    } else if (type == TSDB_DATA_TYPE_BIGINT) {
      int64_t val = d % INT8_MAX;
      fillDataByData(p, &val, desc.bytes);
    }
    p += desc.bytes;
  }
  return pBuf;
}
void* genCompressData_float(int32_t type, int32_t num, bool order) {
  tDataTypeDescriptor desc = tDataTypes[type];

  int32_t cnt = num * (desc.bytes);

  char*    pBuf = (char*)taosMemoryCalloc(1, cnt);
  char*    p = pBuf;
  uint32_t v = taosGetTimestampMs();
  int64_t  iniVal = 0;
  for (int32_t i = 0; i < num; i++) {
    int64_t d = taosRandR(&v);
    if (type == TSDB_DATA_TYPE_FLOAT) {
      float f = d * 1.0 / 3;
      fillDataByData(p, &f, desc.bytes);
    } else if (type == TSDB_DATA_TYPE_DOUBLE) {
      double f = d * 1.0 / 3;
      fillDataByData(p, &f, desc.bytes);
    }
    // if (type == TSDB_DATA_TYPE_BOOL) {
    //   int8_t val = d % 2;
    //   fillDataByData(p, &val, desc.bytes);
    // } else if (type == TSDB_DATA_TYPE_TINYINT) {
    //   int8_t val = d % INT8_MAX;
    //   fillDataByData(p, &val, desc.bytes);
    // } else if (type == TSDB_DATA_TYPE_SMALLINT) {
    //   int16_t val = d % INT8_MAX;
    //   fillDataByData(p, &val, desc.bytes);
    // } else if (type == TSDB_DATA_TYPE_INT) {
    //   int32_t val = d % INT8_MAX;
    //   fillDataByData(p, &val, desc.bytes);
    // } else if (type == TSDB_DATA_TYPE_BIGINT) {
    //   int64_t val = d % INT8_MAX;
    //   fillDataByData(p, &val, desc.bytes);
    // }
    p += desc.bytes;
  }
  return pBuf;
}
TEST(utilTest, DISABLED_compressAlg) {
  int32_t  num = 4096;
  int64_t* pList = static_cast<int64_t*>(taosMemoryCalloc(num, sizeof(int64_t)));
  int64_t  iniVal = 17000;

  uint32_t v = 100;

  for (int32_t i = 0; i < num; ++i) {
    iniVal += i;
    pList[i] = iniVal;
  }
  printf("ordered data\n");
  {
    uint32_t cmprAlg = 0;
    setColCompress(&cmprAlg, 1);
    setColEncode(&cmprAlg, 1);

    compressImplTest((void*)pList, 0, num, cmprAlg);
  }

  {
    uint32_t cmprAlg = 0;
    setColCompress(&cmprAlg, 2);
    setColEncode(&cmprAlg, 1);

    compressImplTest((void*)pList, 0, num, cmprAlg);
  }
  {
    uint32_t cmprAlg = 0;
    setColCompress(&cmprAlg, 3);
    setColEncode(&cmprAlg, 1);

    compressImplTest((void*)pList, 0, num, cmprAlg);
  }
  {
    uint32_t cmprAlg = 0;
    setColCompress(&cmprAlg, 1);
    // setColEncode(&cmprAlg, 1);

    compressImplTest((void*)pList, 0, num, cmprAlg);
  }

  {
    uint32_t cmprAlg = 0;
    setColCompress(&cmprAlg, 2);
    // setColEncode(&cmprAlg, 1);

    compressImplTest((void*)pList, 0, num, cmprAlg);
  }
  {
    uint32_t cmprAlg = 0;
    setColCompress(&cmprAlg, 3);
    // setColEncode(&cmprAlg, 1);

    compressImplTest((void*)pList, 0, num, cmprAlg);
  }

  printf("unoreder data\n");
  for (int32_t i = 0; i < num; ++i) {
    iniVal = taosRandR(&v);
    pList[i] = iniVal;
  }
  {
    uint32_t cmprAlg = 0;
    setColCompress(&cmprAlg, 1);
    setColEncode(&cmprAlg, 1);

    compressImplTest((void*)pList, 0, num, cmprAlg);
  }
  {
    uint32_t cmprAlg = 0;
    setColCompress(&cmprAlg, 2);
    setColEncode(&cmprAlg, 1);

    compressImplTest((void*)pList, 0, num, cmprAlg);
  }
  {
    uint32_t cmprAlg = 0;
    setColCompress(&cmprAlg, 3);
    setColEncode(&cmprAlg, 1);

    compressImplTest((void*)pList, 0, num, cmprAlg);
  }
  printf("unoreder data, no encode\n");
  {
    uint32_t cmprAlg = 0;
    setColCompress(&cmprAlg, 1);
    // setColEncode(&cmprAlg, 0);

    compressImplTest((void*)pList, 0, num, cmprAlg);
  }
  {
    uint32_t cmprAlg = 0;
    setColCompress(&cmprAlg, 2);
    // setColEncode(&cmprAlg, 1);

    compressImplTest((void*)pList, 0, num, cmprAlg);
  }
  {
    uint32_t cmprAlg = 0;
    setColCompress(&cmprAlg, 3);
    // setColEncode(&cmprAlg, 1);

    compressImplTest((void*)pList, 0, num, cmprAlg);
  }
  taosMemoryFree(pList);

  {
    for (int8_t type = 2; type <= 5; type++) {
      printf("------summary, type: %s-------\n", tDataTypes[type].name);
      char* p = (char*)genCompressData(type, num, 0);
      for (int8_t i = 1; i <= 3; i++) {
        uint32_t cmprAlg = 0;
        setColCompress(&cmprAlg, i);
        setColEncode(&cmprAlg, 2);
        compressImplTestByAlg(p, type, num, cmprAlg);
      }
      {
        uint32_t cmprAlg = 0;
        setColCompress(&cmprAlg, 5);
        setColEncode(&cmprAlg, 2);
        compressImplTestByAlg(p, type, num, cmprAlg);
      }
      taosMemoryFree(p);
      printf("-------------");
    }
  }
  // bool
  for (int8_t type = 1; type <= 1; type++) {
    printf("------summary, type: %s-------\n", tDataTypes[type].name);
    char* p = (char*)genCompressData(type, num, 0);
    for (int8_t i = 1; i <= 3; i++) {
      uint32_t cmprAlg = 0;
      setColCompress(&cmprAlg, i);
      setColEncode(&cmprAlg, 4);
      compressImplTestByAlg(p, type, num, cmprAlg);
    }
    {
      uint32_t cmprAlg = 0;
      setColCompress(&cmprAlg, 5);
      setColEncode(&cmprAlg, 4);
      compressImplTestByAlg(p, type, num, cmprAlg);
    }
    taosMemoryFree(p);
    printf("-------------");
  }
  // float/double
  float    fPresion = 1E-8;
  double   dPresion = 1E-16;
  uint32_t maxRange = 500;                      // max quantization intervals
  uint32_t curRange = 100;                      // current quantization intervals
  bool     ifAdtFse = false;                    // ADT-FSE algorithom or original huffman algorithom
  char     compressor[32] = "ZSTD_COMPRESSOR";  // ZSTD_COMPRESSOR or GZIP_COMPRESSOR

  tsCompressInit((char*)"float|double", fPresion, dPresion, maxRange, curRange, ifAdtFse, compressor);
  for (int8_t type = 6; type <= 7; type++) {
    printf("------summary, type: %s-------\n", tDataTypes[type].name);
    char* p = (char*)genCompressData_float(type, num, 0);
    for (int8_t i = 1; i <= 3; i++) {
      uint32_t cmprAlg = 0;
      setColCompress(&cmprAlg, i);
      setColEncode(&cmprAlg, 3);
      setColLevel(&cmprAlg, 1);
      compressImplTestByAlg(p, type, num, cmprAlg);
    }
    {
      //   uint32_t cmprAlg = 0;
      //   setColCompress(&cmprAlg, 4);
      //   setColEncode(&cmprAlg, 3);
      //   compressImplTestByAlg(p, type, num, cmprAlg);
      // }
      // taosMemoryFree(p);
      // printf("-------------");
    }
    taosMemoryFree(p);
  }
}

static uint32_t decompressRandomSeed;

static void refreshSeed() {
  decompressRandomSeed = std::random_device()();
  std::cout << "Refresh random seed to " << decompressRandomSeed << "\n";
}

#ifdef __GNUC__
template <typename T>
static std::vector<typename std::enable_if<std::is_integral<T>::value, T>::type> utilTestRandomData(int32_t n, T min,
                                                                                                    T max) {
  std::mt19937   gen(decompressRandomSeed);
  std::vector<T> data(n);

  std::uniform_int_distribution<T> dist(min, max);
  for (auto& v : data) v = dist(gen);
  return data;
}

template <typename T>
static std::vector<typename std::enable_if<std::is_floating_point<T>::value, T>::type> utilTestRandomData(int32_t n,
                                                                                                          T       min,
                                                                                                          T       max) {
  std::mt19937   gen(decompressRandomSeed);
  std::vector<T> data(n);

  std::uniform_real_distribution<T> dist(min, max);
  for (auto& v : data) v = dist(gen);
  return data;
}
#else
template <typename T>
static std::vector<T> utilTestRandomData(int32_t n, T min, T max) {
  std::vector<T> data(n);

  for (int32_t i = 0; i < n; ++i) {
    data[i] = (i & 0x1) ? min : max;
  }
  return data;
}
#endif

template <typename F>
static double measureRunTime(const F& func, int32_t nround = 1) {
  auto start = std::chrono::high_resolution_clock::now();
  for (int32_t i = 0; i < nround; ++i) {
    func();
  }
  auto end = std::chrono::high_resolution_clock::now();
  auto duration = std::chrono::duration_cast<std::chrono::microseconds>(end - start).count();
  return duration / 1000.0;
}

template <typename F>
struct DataTypeSupportAvx {
  static const bool value = false;
};

template <>
struct DataTypeSupportAvx<float> {
  static const bool value = true;
};

template <>
struct DataTypeSupportAvx<double> {
  static const bool value = true;
};

template <typename T, typename CompF, typename DecompF>
static void decompressBasicTest(size_t dataSize, const CompF& compress, const DecompF& decompress, T min, T max) {
  auto              origData = utilTestRandomData(dataSize, min, max);
  const int32_t     nEle = static_cast<int32_t>(origData.size());
  const int32_t     nBytes = static_cast<int32_t>(origData.size() * sizeof(origData[0]));
  std::vector<char> compData(nBytes + 1);
  const int32_t     compressedSize =
      compress(origData.data(), nBytes, nEle, compData.data(), nBytes + 1, ONE_STAGE_COMP, nullptr, 0);
  ASSERT_GT(compressedSize, 0);
  ASSERT_LE(compressedSize, nBytes + 1);
  decltype(origData) decompData(origData.size());

  // test simple implementation without SIMD instructions
  tsAVX2Supported = 0;
  int32_t cnt =
      decompress(compData.data(), compressedSize, nEle, decompData.data(), nBytes, ONE_STAGE_COMP, nullptr, 0);
  ASSERT_EQ(cnt, nBytes);
  EXPECT_EQ(origData, decompData);

  taosGetSystemInfo();
  if (DataTypeSupportAvx<T>::value && tsAVX2Supported) {
    // test AVX2 implementation
    cnt = decompress(compData.data(), compressedSize, nEle, decompData.data(), nBytes, ONE_STAGE_COMP, nullptr, 0);
    ASSERT_EQ(cnt, nBytes);
    EXPECT_EQ(origData, decompData);
  }
}

template <typename T, typename CompF, typename DecompF>
static void decompressPerfTest(const char* typname, const CompF& compress, const DecompF& decompress, T min, T max) {
  constexpr size_t  DATA_SIZE = 1 * 1024 * 1024;
  constexpr int32_t NROUND = 1000;
  auto              origData = utilTestRandomData(DATA_SIZE, min, max);
  const int32_t     nEle = static_cast<int32_t>(origData.size());
  const int32_t     nBytes = static_cast<int32_t>(origData.size() * sizeof(origData[0]));
  std::vector<char> compData(nBytes + 1);
  const int32_t     compressedSize =
      compress(origData.data(), nBytes, nEle, compData.data(), nBytes + 1, ONE_STAGE_COMP, nullptr, 0);
  ASSERT_GT(compressedSize, 0);
  ASSERT_LE(compressedSize, nBytes + 1);
  if (compData[0] == 1) std::cout << "NOT COMPRESSED!\n";
  std::cout << "Original size: " << nBytes << "; Compressed size: " << compressedSize
            << "; Compression ratio: " << 1.0 * nBytes / compressedSize << "\n";
  decltype(origData) decompData(origData.size());

  tsAVX2Supported = 0;
  ASSERT_EQ(decompress(compData.data(), compressedSize, nEle, decompData.data(), nBytes, ONE_STAGE_COMP, nullptr, 0),
            nBytes);
  ASSERT_EQ(origData, decompData);
  auto ms = measureRunTime(
      [&]() {
        decompress(compData.data(), compressedSize, nEle, decompData.data(), nBytes, ONE_STAGE_COMP, nullptr, 0);
      },
      NROUND);
  std::cout << "Decompression of " << NROUND * DATA_SIZE << " " << typname << " without SIMD costs " << ms
            << " ms, avg speed: " << NROUND * DATA_SIZE * 1000 / ms << " tuples/s\n";

  taosGetSystemInfo();
  if (DataTypeSupportAvx<T>::value && tsAVX2Supported) {
    ms = measureRunTime(
        [&]() {
          decompress(compData.data(), compressedSize, nEle, decompData.data(), nBytes, ONE_STAGE_COMP, nullptr, 0);
        },
        NROUND);
    std::cout << "Decompression of " << NROUND * DATA_SIZE << " " << typname << " using AVX2 costs " << ms
              << " ms, avg speed: " << NROUND * DATA_SIZE * 1000 / ms << " tuples/s\n";
  }
}

#define RUN_PERF_TEST(typname, comp, decomp, min, max)             \
  do {                                                             \
    refreshSeed();                                                 \
    decompressPerfTest<typname>(#typname, comp, decomp, min, max); \
  } while (0)

TEST(utilTest, decompressTinyintBasic) {
  refreshSeed();
  for (int32_t r = 1; r <= 4096; ++r) {
    decompressBasicTest<int8_t>(r, tsCompressTinyint, tsDecompressTinyint, 0, 100);
  }
}

TEST(utilTest, decompressTinyintPerf) { RUN_PERF_TEST(int8_t, tsCompressTinyint, tsDecompressTinyint, 0, 100); }

TEST(utilTest, decompressSmallintBasic) {
  refreshSeed();
  for (int32_t r = 1; r <= 4096; ++r) {
    decompressBasicTest<int16_t>(r, tsCompressSmallint, tsDecompressSmallint, 0, 10000);
  }
}

TEST(utilTest, decompressSmallintPerf) { RUN_PERF_TEST(int16_t, tsCompressSmallint, tsDecompressSmallint, 0, 10000); }

TEST(utilTest, decompressIntBasic) {
  refreshSeed();
  for (int32_t r = 1; r <= 4096; ++r) {
    decompressBasicTest<int32_t>(r, tsCompressInt, tsDecompressInt, 0, 1000000);
  }
}

TEST(utilTest, decompressIntPerf) { RUN_PERF_TEST(int32_t, tsCompressInt, tsDecompressInt, 0, 1000000); }

TEST(utilTest, decompressBigintBasic) {
  refreshSeed();
  for (int32_t r = 1; r <= 4096; ++r) {
    decompressBasicTest<int64_t>(r, tsCompressBigint, tsDecompressBigint, 0, 1000000000L);
  }
}

TEST(utilTest, decompressBigintPerf) { RUN_PERF_TEST(int64_t, tsCompressBigint, tsDecompressBigint, 0, 1000000000L); }

TEST(utilTest, decompressFloatBasic) {
  refreshSeed();
  for (int32_t r = 1; r <= 4096; ++r) {
    decompressBasicTest<float>(r, tsCompressFloat, tsDecompressFloat, 0, 99999);
  }
}

TEST(utilTest, decompressFloatPerf) { RUN_PERF_TEST(float, tsCompressFloat, tsDecompressFloat, 0, 99999); }

TEST(utilTest, decompressDoubleBasic) {
  refreshSeed();
  for (int32_t r = 1; r <= 4096; ++r) {
    decompressBasicTest<double>(r, tsCompressDouble, tsDecompressDouble, 0, 9999999999);
  }
}

TEST(utilTest, decompressDoublePerf) { RUN_PERF_TEST(double, tsCompressDouble, tsDecompressDouble, 0, 9999999999); }

TEST(utilTest, decompressDoubleBss) {
  const int32_t lengths[] = {1, 2, 3, 4, 5, 6, 7, 8, 9, 4095, 4096, 4097};
  const uint64_t patterns[] = {
      UINT64_C(0x0000000000000000), UINT64_C(0x8000000000000000), UINT64_C(0x3ff0000000000000),
      UINT64_C(0xbff0000000000000), UINT64_C(0x7fefffffffffffff), UINT64_C(0x0010000000000000),
      UINT64_C(0x7ff0000000000000), UINT64_C(0xfff0000000000000), UINT64_C(0x7ff8000000000042),
      UINT64_C(0x7ff0000000000042),
  };
  uint32_t cmprAlg = 0;
  SET_COMPRESS(L1_BSS, L2_DISABLED, L2_LVL_DISABLED, cmprAlg);

  taosGetSystemInfo();
  const char simdEnable = tsSIMDEnable;
  const char avx2Supported = tsAVX2Supported;

  for (int32_t length : lengths) {
    std::vector<double> input(length);
    for (int32_t i = 0; i < length; ++i) {
      uint64_t bits = patterns[i % (sizeof(patterns) / sizeof(patterns[0]))];
      if (i >= static_cast<int32_t>(sizeof(patterns) / sizeof(patterns[0]))) {
        bits ^= UINT64_C(0x9e3779b97f4a7c15) * i;
      }
      memcpy(&input[i], &bits, sizeof(input[i]));
    }

    const int32_t nBytes = length * DOUBLE_BYTES;
    std::vector<char> compressed(nBytes + 1);
    ASSERT_EQ(tsCompressDouble2(input.data(), nBytes, length, compressed.data(), static_cast<int32_t>(compressed.size()),
                                cmprAlg, nullptr, 0),
              nBytes);

    std::vector<char> scalar(nBytes);
    tsSIMDEnable = 0;
    ASSERT_EQ(tsDecompressDouble2(compressed.data(), nBytes, length, scalar.data(), nBytes, cmprAlg, nullptr, 0), nBytes);
    EXPECT_EQ(0, memcmp(input.data(), scalar.data(), nBytes));

    std::vector<char> unsupported(nBytes);
    tsSIMDEnable = 1;
    tsAVX2Supported = 0;
    ASSERT_EQ(tsDecompressDouble2(compressed.data(), nBytes, length, unsupported.data(), nBytes, cmprAlg, nullptr, 0),
              nBytes);
    EXPECT_EQ(0, memcmp(scalar.data(), unsupported.data(), nBytes));

    if (avx2Supported) {
      std::vector<char> simd(nBytes);
      tsSIMDEnable = 1;
      tsAVX2Supported = avx2Supported;
      ASSERT_EQ(tsDecompressDouble2(compressed.data(), nBytes, length, simd.data(), nBytes, cmprAlg, nullptr, 0), nBytes);
      EXPECT_EQ(0, memcmp(scalar.data(), simd.data(), nBytes));
    }
  }

  tsSIMDEnable = simdEnable;
  tsAVX2Supported = avx2Supported;
}


TEST(utilTest, decompressTimestampBasic) {
  refreshSeed();
  for (int32_t r = 1; r <= 4096; ++r) {
    decompressBasicTest<int64_t>(r, tsCompressTimestamp, tsDecompressTimestamp, 0, 1000000000L);
  }
}

TEST(utilTest, decompressTimestampPerf) {
  refreshSeed();
  decompressPerfTest<int64_t>("timestamp", tsCompressTimestamp, tsDecompressTimestamp, 0, 1000000000L);
}

// On Windows only LZ4 is available as the second-stage compressor, but the column metadata still
// records the configured algorithm (zlib/zstd/xz). Such data therefore carries an LZ4 payload while
// its metadata claims another algorithm. Decompressing it elsewhere must fall back to LZ4 instead of
// failing. These tests emulate that situation: compress with LZ4, then decompress while pretending
// the metadata says zlib/zstd/xz.

TEST(utilTest, decompressStringLz4FallbackForWindowsData) {
  const int32_t     nBytes = 4096;
  const char        pattern[] = "abcdefgh";
  std::vector<char> input(nBytes);
  for (int32_t i = 0; i < nBytes; ++i) input[i] = pattern[i % (sizeof(pattern) - 1)];

  std::vector<char> compressed(nBytes + 64);
  std::vector<char> compBuf(nBytes + 64);

  // Actual payload is LZ4 (as written by Windows), regardless of the configured algorithm.
  uint32_t cmprAlgLz4 = 0;
  SET_COMPRESS(L1_DISABLED, L2_LZ4, L2_LVL_MEDIUM, cmprAlgLz4);
  int32_t clen = tsCompressString2(input.data(), nBytes, nBytes, compressed.data(),
                                   static_cast<int32_t>(compressed.size()), cmprAlgLz4, compBuf.data(),
                                   static_cast<int32_t>(compBuf.size()));
  ASSERT_GT(clen, 0);
  // Ensure the payload is actually compressed (indicator 1), so the recorded algorithm genuinely
  // fails and the LZ4 fallback path is exercised.
  ASSERT_EQ(compressed[0], 1);

  // xz is covered separately via tDecompressData (decompressDataXzFallbackOverLz4Payload): FL2 can
  // return 0 / a wrong positive length for an LZ4 payload, which only the caller that knows
  // originalSize can robustly reject.
  const uint8_t l2Algs[] = {L2_ZLIB, L2_ZSTD};
  for (uint8_t l2 : l2Algs) {
    uint32_t cmprAlgMeta = 0;
    SET_COMPRESS(L1_DISABLED, l2, L2_LVL_MEDIUM, cmprAlgMeta);

    std::vector<char> output(nBytes, 0);
    std::vector<char> decBuf(nBytes + 64);
    int32_t dlen = tsDecompressString2(compressed.data(), clen, nBytes, output.data(), nBytes, cmprAlgMeta,
                                       decBuf.data(), static_cast<int32_t>(decBuf.size()));
    ASSERT_EQ(dlen, nBytes) << "l2 algorithm " << static_cast<int>(l2) << " must fall back to lz4";
    EXPECT_EQ(input, output) << "l2 algorithm " << static_cast<int>(l2);
  }
}

TEST(utilTest, decompressIntTwoStageLz4FallbackForWindowsData) {
  const int32_t        num = 4096;
  std::vector<int32_t> input(num);
  // Constant values give simple8b a highly compressible L1 payload, so the L2 payload is actually
  // LZ4-compressed (indicator 1) and the fallback branch is truly exercised.
  for (int32_t i = 0; i < num; ++i) input[i] = 12345;

  const int32_t     nBytes = num * static_cast<int32_t>(sizeof(int32_t));
  std::vector<char> compressed(nBytes + 64);
  std::vector<char> compBuf(nBytes + 64);

  // Two-stage path: L1 simple8b + L2 LZ4 (the combination Windows actually produces).
  uint32_t cmprAlgLz4 = 0;
  SET_COMPRESS(L1_SIMPLE_8B, L2_LZ4, L2_LVL_MEDIUM, cmprAlgLz4);
  int32_t clen = tsCompressInt2(input.data(), nBytes, num, compressed.data(),
                                static_cast<int32_t>(compressed.size()), cmprAlgLz4, compBuf.data(),
                                static_cast<int32_t>(compBuf.size()));
  ASSERT_GT(clen, 0);
  // Must be genuinely LZ4-compressed; otherwise the raw branch would succeed and mask the fallback.
  ASSERT_EQ(compressed[0], 1);

  const uint8_t l2Algs[] = {L2_ZLIB, L2_ZSTD};
  for (uint8_t l2 : l2Algs) {
    uint32_t cmprAlgMeta = 0;
    SET_COMPRESS(L1_SIMPLE_8B, l2, L2_LVL_MEDIUM, cmprAlgMeta);

    std::vector<int32_t> output(num, 0);
    std::vector<char>    decBuf(nBytes + 64);
    int32_t dlen = tsDecompressInt2(compressed.data(), clen, num, output.data(), nBytes, cmprAlgMeta, decBuf.data(),
                                    static_cast<int32_t>(decBuf.size()));
    ASSERT_EQ(dlen, nBytes) << "l2 algorithm " << static_cast<int>(l2) << " must fall back to lz4";
    EXPECT_EQ(input, output) << "l2 algorithm " << static_cast<int>(l2);
  }
}

// A genuinely corrupt payload must still fail: the fallback is best-effort, not a bypass of the
// integrity check. Truncating an LZ4 payload makes both the recorded algorithm and LZ4 fail.
TEST(utilTest, decompressLz4FallbackStillFailsOnCorruptData) {
  const int32_t     nBytes = 4096;
  std::vector<char> compressed(nBytes + 64);
  std::vector<char> compBuf(nBytes + 64);
  std::vector<char> input(nBytes, 'A');

  uint32_t cmprAlgLz4 = 0;
  SET_COMPRESS(L1_DISABLED, L2_LZ4, L2_LVL_MEDIUM, cmprAlgLz4);
  int32_t clen = tsCompressString2(input.data(), nBytes, nBytes, compressed.data(),
                                   static_cast<int32_t>(compressed.size()), cmprAlgLz4, compBuf.data(),
                                   static_cast<int32_t>(compBuf.size()));
  ASSERT_GT(clen, 1);
  ASSERT_EQ(compressed[0], 1);

  // Corrupt the payload while keeping the indicator byte, so both zstd and LZ4 reject it.
  std::vector<char> corrupt(compressed.begin(), compressed.begin() + clen);
  for (int32_t i = 1; i < clen; ++i) corrupt[i] = static_cast<char>(0xFF);

  uint32_t cmprAlgMeta = 0;
  SET_COMPRESS(L1_DISABLED, L2_ZSTD, L2_LVL_MEDIUM, cmprAlgMeta);

  std::vector<char> output(nBytes, 0);
  std::vector<char> decBuf(nBytes + 64);
  int32_t dlen = tsDecompressString2(corrupt.data(), clen, nBytes, output.data(), nBytes, cmprAlgMeta, decBuf.data(),
                                     static_cast<int32_t>(decBuf.size()));
  // A failed decompress must not be reported as success. After the LZ4 fallback also fails, the
  // original (possibly 0) result is returned, so require a non-positive length: a 0 from both
  // decoders must not be mistaken for a valid empty result.
  EXPECT_LE(dlen, 0) << "corrupt data must not be reported as successfully decompressed";
}

// fast-lzma2 (xz) can return 0 or a wrong positive length instead of an error for an LZ4 payload.
// tDecompressData knows originalSize, so it must reject such a result and recover via LZ4.
TEST(utilTest, decompressDataXzFallbackOverLz4Payload) {
  const int32_t sizes[] = {64, 100, 128, 256, 512, 1024, 2048, 4096, 8000};
  for (int32_t nBytes : sizes) {
    // Highly compressible payload so the LZ4 codec definitely compresses it (indicator 1); otherwise
    // the xz raw branch would succeed directly and the fallback branch would never run.
    std::vector<char> input(nBytes, 'A');

    std::vector<char> compressed(nBytes + 64);
    std::vector<char> compBuf(nBytes + 64);
    uint32_t          lz4Alg = 0;
    SET_COMPRESS(L1_DISABLED, L2_LZ4, L2_LVL_MEDIUM, lz4Alg);
    int32_t clen = tsCompressString2(input.data(), nBytes, nBytes, compressed.data(),
                                     static_cast<int32_t>(compressed.size()), lz4Alg, compBuf.data(),
                                     static_cast<int32_t>(compBuf.size()));
    ASSERT_GT(clen, 0) << "nBytes=" << nBytes;
    // Must be a real LZ4-compressed payload, otherwise the fallback branch is never exercised.
    ASSERT_EQ(compressed[0], 1) << "nBytes=" << nBytes;

    uint32_t xzAlg = 0;
    SET_COMPRESS(L1_DISABLED, L2_XZ, L2_LVL_MEDIUM, xzAlg);

    SCompressInfo info = {};
    info.dataType      = TSDB_DATA_TYPE_VARCHAR;
    info.cmprAlg       = xzAlg;
    info.originalSize  = nBytes;
    info.compressedSize = clen;

    std::vector<char> output(nBytes + 64, 0);
    int32_t rc = tDecompressData(compressed.data(), &info, output.data(), static_cast<int32_t>(output.size()), nullptr);
    ASSERT_EQ(rc, 0) << "nBytes=" << nBytes;
    EXPECT_EQ(0, memcmp(input.data(), output.data(), nBytes)) << "nBytes=" << nBytes;
  }
}

// Negative path: xz metadata over genuinely corrupt (non-LZ4) data must fail, not be recovered.
TEST(utilTest, decompressDataXzRejectsCorruptPayload) {
  const int32_t nBytes = 1024;

  // A payload whose indicator byte claims "compressed" but whose body is neither valid LZ4 nor xz.
  std::vector<char> corrupt(64);
  corrupt[0] = 1;
  for (size_t i = 1; i < corrupt.size(); ++i) corrupt[i] = static_cast<char>(0xFF);

  uint32_t xzAlg = 0;
  SET_COMPRESS(L1_DISABLED, L2_XZ, L2_LVL_MEDIUM, xzAlg);

  SCompressInfo info = {};
  info.dataType      = TSDB_DATA_TYPE_VARCHAR;
  info.cmprAlg       = xzAlg;
  info.originalSize  = nBytes;
  info.compressedSize = static_cast<int32_t>(corrupt.size());

  std::vector<char> output(nBytes + 64, 0);
  int32_t rc = tDecompressData(corrupt.data(), &info, output.data(), static_cast<int32_t>(output.size()), nullptr);
  EXPECT_NE(rc, 0) << "corrupt xz payload must not be reported as successfully decompressed";
}

// Deterministically exercise the tDecompressData guard for decompressedSize == 0: a valid zlib
// stream that decodes to 0 bytes must not be mistaken for a 1024-byte block. The guard retries with
// LZ4, which fails here, so tDecompressData must return an error instead of accepting the 0.
TEST(utilTest, decompressDataRejectsZeroLengthResult) {
  const int32_t nBytes = 1024;
  // indicator 1 + the canonical empty zlib stream (compress2 of 0 bytes).
  unsigned char emptyZlib[] = {0x01, 0x78, 0x9C, 0x03, 0x00, 0x00, 0x00, 0x00, 0x01};

  uint32_t zlibAlg = 0;
  SET_COMPRESS(L1_DISABLED, L2_ZLIB, L2_LVL_MEDIUM, zlibAlg);

  SCompressInfo info = {};
  info.dataType       = TSDB_DATA_TYPE_VARCHAR;
  info.cmprAlg        = zlibAlg;
  info.originalSize   = nBytes;
  info.compressedSize = static_cast<int32_t>(sizeof(emptyZlib));

  std::vector<char> output(nBytes + 64, 0);
  int32_t rc = tDecompressData(emptyZlib, &info, output.data(), static_cast<int32_t>(output.size()), nullptr);
  EXPECT_NE(rc, 0) << "a 0-byte zlib result must not be accepted as a valid block";
}

// An indicator other than 0/1 must be rejected without entering the LZ4 fallback.
TEST(utilTest, decompressDataRejectsInvalidIndicator) {
  const int32_t nBytes = 1024;
  std::vector<char> bad(16, 0);
  bad[0] = 2;  // invalid indicator

  uint32_t xzAlg = 0;
  SET_COMPRESS(L1_DISABLED, L2_XZ, L2_LVL_MEDIUM, xzAlg);

  SCompressInfo info = {};
  info.dataType       = TSDB_DATA_TYPE_VARCHAR;
  info.cmprAlg        = xzAlg;
  info.originalSize   = nBytes;
  info.compressedSize = static_cast<int32_t>(bad.size());

  std::vector<char> output(nBytes + 64, 0);
  int32_t rc = tDecompressData(bad.data(), &info, output.data(), static_cast<int32_t>(output.size()), nullptr);
  EXPECT_NE(rc, 0) << "an invalid indicator must be rejected without entering the LZ4 fallback";
}

// Two-stage (L1 simple8b + L2) through tDecompressData with a fixed-width type (bytes > 1), so the
// element-count derivation (originalSize / bytes) matches real block data.
TEST(utilTest, decompressDataIntTwoStageLz4Fallback) {
  const int32_t        num = 4096;
  std::vector<int32_t> input(num);
  for (int32_t i = 0; i < num; ++i) input[i] = 12345;

  const int32_t     nBytes = num * static_cast<int32_t>(sizeof(int32_t));
  std::vector<char> compressed(nBytes + 64);
  std::vector<char> compBuf(nBytes + 64);

  uint32_t lz4Alg = 0;
  SET_COMPRESS(L1_SIMPLE_8B, L2_LZ4, L2_LVL_MEDIUM, lz4Alg);
  int32_t clen = tsCompressInt2(input.data(), nBytes, num, compressed.data(),
                                static_cast<int32_t>(compressed.size()), lz4Alg, compBuf.data(),
                                static_cast<int32_t>(compBuf.size()));
  ASSERT_GT(clen, 0);
  ASSERT_EQ(compressed[0], 1);  // must be a real LZ4 payload, otherwise the fallback is not exercised

  // Record zstd (deterministically errors on the LZ4 payload) to exercise the two-stage fallback.
  uint32_t zstdAlg = 0;
  SET_COMPRESS(L1_SIMPLE_8B, L2_ZSTD, L2_LVL_MEDIUM, zstdAlg);

  SCompressInfo info = {};
  info.dataType       = TSDB_DATA_TYPE_INT;
  info.cmprAlg        = zstdAlg;
  info.originalSize   = nBytes;
  info.compressedSize = clen;

  std::vector<int32_t> output(num, 0);
  int32_t rc = tDecompressData(compressed.data(), &info, output.data(), nBytes, nullptr);
  ASSERT_EQ(rc, 0);
  EXPECT_EQ(input, output);
}
